package tx

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	intencoding "github.com/jolynch/tx/internal/filexfer/encoding"
	intftcp "github.com/jolynch/tx/internal/filexfer/ftcp"
	"github.com/jolynch/tx/internal/filexfer/store"
)

// parseManifestReference is the buffered parser the streaming one replaced,
// kept as the oracle FuzzParseManifestStream checks it against.
func parseManifestReference(raw []byte) (*Manifest, error) {
	reader := bufio.NewReader(bytes.NewReader(raw))
	manifest := &Manifest{wireBytes: int64(len(raw))}
	// Pre-allocate based on newline count — an upper bound on entry count that
	// avoids repeated growslice doublings (and the GC pauses they trigger) for
	// large manifests.
	capacityHint := bytes.Count(raw, []byte{'\n'})
	manifest.Entries = make([]ManifestEntry, 0, capacityHint)
	seenHeader := false
	seenIDs := make(map[uint64]struct{}, capacityHint)
	var prevPath string
	var prevMtime string
	var lastID uint64
	haveLastID := false
	rootSeen := false

	for {
		line, err := reader.ReadString('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("read manifest line: %w", err)
		}
		line = strings.TrimRight(line, "\r\n")
		// Only the line terminator is stripped from what the parsers see:
		// path tokens are length-prefixed, so trimming spaces would eat bytes
		// the prefix already counted and break names with trailing whitespace.
		// The space-trimmed copy is used solely to classify the line.
		// Leading whitespace is still tolerated; only the trailing side was
		// destructive.
		trimmed := strings.TrimSpace(line)
		parseLine := strings.TrimLeft(line, " \t")
		if trimmed != "" && !strings.HasPrefix(trimmed, "#") {
			if strings.HasPrefix(trimmed, "FM/1 ") {
				hdr, parseErr := intencoding.ParseManifestHeader(parseLine)
				if parseErr != nil {
					return nil, parseErr
				}
				if !seenHeader {
					manifest.TransferID = hdr.TransferID
					manifest.Root = hdr.Root
					manifest.Mode = hdr.Mode
					manifest.LinkMbps = hdr.LinkMbps
					manifest.Concurrency = hdr.Concurrency
					manifest.DeadlineMS = hdr.DeadlineMS
					seenHeader = true
				} else if manifest.TransferID != hdr.TransferID || (hdr.Root != "" && manifest.Root != hdr.Root) || manifest.Mode != hdr.Mode || manifest.LinkMbps != hdr.LinkMbps || manifest.Concurrency != hdr.Concurrency {
					return nil, errors.New("manifest chunk header mismatch")
				}
				prevPath = ""
				prevMtime = ""
			} else {
				if !seenHeader {
					return nil, errors.New("manifest entry before header")
				}
				raw, nextPath, nextMtime, parseErr := intencoding.ParseManifestEntry(parseLine, prevPath, prevMtime)
				if parseErr != nil {
					return nil, parseErr
				}
				entry := ManifestEntry{
					Type:       raw.Type,
					ID:         raw.ID,
					Size:       raw.Size,
					Mtime:      raw.Mtime,
					Mode:       raw.Mode,
					Path:       raw.Path,
					LinkTarget: raw.LinkTarget,
					LinkPath:   raw.LinkPath,
					PageCache:  raw.PageCache,
				}
				if entry.ID == intencoding.RootFileID && entry.Type == intencoding.EntryTypeDir && filepath.IsAbs(entry.Path) {
					if _, exists := seenIDs[entry.ID]; exists {
						return nil, fmt.Errorf("duplicate manifest id: %d", entry.ID)
					}
					if strings.TrimSpace(manifest.Root) != "" && manifest.Root != filepath.Clean(entry.Path) {
						return nil, errors.New("manifest root entry/header mismatch")
					}
					manifest.Root = filepath.Clean(entry.Path)
					manifest.rootEntry = entry
					rootSeen = true
					seenIDs[entry.ID] = struct{}{}
					lastID = entry.ID
					haveLastID = true
					prevPath = nextPath
					prevMtime = nextMtime
					continue
				}
				if !rootSeen && strings.TrimSpace(manifest.Root) == "" {
					return nil, errors.New("manifest missing root entry")
				}
				if _, exists := seenIDs[entry.ID]; exists {
					return nil, fmt.Errorf("duplicate manifest id: %d", entry.ID)
				}
				if haveLastID && entry.ID <= lastID {
					return nil, fmt.Errorf("manifest ids must be increasing: prev=%d curr=%d", lastID, entry.ID)
				}
				seenIDs[entry.ID] = struct{}{}
				lastID = entry.ID
				haveLastID = true
				manifest.Entries = append(manifest.Entries, entry)
				prevPath = nextPath
				prevMtime = nextMtime
			}
		}
		if errors.Is(err, io.EOF) {
			break
		}
	}

	if !seenHeader {
		return nil, errors.New("manifest missing header")
	}
	if strings.TrimSpace(manifest.Root) == "" {
		return nil, errors.New("manifest missing root entry")
	}

	sort.Slice(manifest.Entries, func(i, j int) bool { return manifest.Entries[i].ID < manifest.Entries[j].ID })
	manifest.Size() // warm cache
	return manifest, nil
}

// FuzzParseManifestStream checks the streaming parser against the buffered
// reference: the same manifest or the same error for any input, read in one
// piece or one byte at a time and with a line buffer small enough to split
// lines. The entries OnEntry sees are the manifest's entries, each once.
func FuzzParseManifestStream(f *testing.F) {
	base := &Manifest{
		TransferID: "tx-fuzz", Root: "/remote", Mode: "fast", LinkMbps: 100, Concurrency: 2,
		Entries: []ManifestEntry{
			{Type: 'D', ID: 1, Mode: 0o755, Path: "d", LinkTarget: -1},
			{Type: 'F', ID: 2, Size: 5, Mtime: 1000, Mode: 0o644, Path: "d/a.txt", LinkTarget: -1},
			{Type: 'F', ID: 3, Size: 7, Mtime: 2000, Mode: 0o644, Path: "d/" + strings.Repeat("long", 20), LinkTarget: -1},
			{Type: 'S', ID: 4, Mode: 0o777, Path: "link", LinkTarget: -1, LinkPath: "d/a.txt"},
			{Type: 'H', ID: 5, Mode: 0o644, Path: "hard", LinkTarget: 2},
		},
	}
	raw, err := MarshalManifest(base)
	if err != nil {
		f.Fatal(err)
	}
	lines := strings.SplitAfter(string(raw), "\n")
	f.Add(raw, false)
	f.Add(raw, true)
	// Root entry after other entries, which splits them into two runs.
	f.Add([]byte(lines[0]+lines[2]+lines[1]+strings.Join(lines[3:], "")), true)
	// A repeated entry, a repeated root, a decreasing ID, a second header.
	f.Add([]byte(strings.Join(lines[:4], "")+lines[3]), false)
	f.Add([]byte(strings.Join(lines, "")+lines[1]), false)
	f.Add([]byte(lines[0]+lines[1]+lines[3]+lines[2]), false)
	f.Add([]byte(strings.Join(lines[:3], "")+lines[0]+strings.Join(lines[3:], "")), true)
	f.Add([]byte("# comment\r\n\n"+strings.TrimSuffix(string(raw), "\n")), true)
	f.Add([]byte(lines[1]), false)
	f.Fuzz(func(t *testing.T, data []byte, small bool) {
		want, wantErr := parseManifestReference(data)
		var seen []ManifestEntry
		p := newManifestParser(func(e ManifestEntry) { seen = append(seen, e) })
		var r io.Reader = bytes.NewReader(data)
		if small {
			p.readBuf = 16
			r = iotest.OneByteReader(r)
		}
		if err := p.consume(r); err != nil {
			t.Fatalf("consume: %v", err)
		}
		got, gotErr := p.finish()
		if (wantErr == nil) != (gotErr == nil) || (wantErr != nil && wantErr.Error() != gotErr.Error()) {
			t.Fatalf("error = %v, want %v", gotErr, wantErr)
		}
		if wantErr != nil {
			return
		}
		if got.TransferID != want.TransferID || got.Root != want.Root || got.Mode != want.Mode ||
			got.LinkMbps != want.LinkMbps || got.Concurrency != want.Concurrency || got.DeadlineMS != want.DeadlineMS ||
			!reflect.DeepEqual(got.rootEntry, want.rootEntry) || got.wireBytes != want.wireBytes {
			t.Fatalf("header = %+v, want %+v", got, want)
		}
		if len(got.Entries) != len(want.Entries) {
			t.Fatalf("%d entries, want %d", len(got.Entries), len(want.Entries))
		}
		for i := range want.Entries {
			if !reflect.DeepEqual(got.Entries[i], want.Entries[i]) {
				t.Fatalf("entry %d = %+v, want %+v", i, got.Entries[i], want.Entries[i])
			}
		}
		sort.Slice(seen, func(i, j int) bool { return seen[i].ID < seen[j].ID })
		if len(seen) != len(want.Entries) {
			t.Fatalf("OnEntry saw %d entries, want %d", len(seen), len(want.Entries))
		}
		for i := range seen {
			if !reflect.DeepEqual(seen[i], want.Entries[i]) {
				t.Fatalf("OnEntry entry %d = %+v, want %+v", i, seen[i], want.Entries[i])
			}
		}
	})
}

// generatedManifest writes a manifest of n regular files to w line by line,
// so no copy of the whole body ever exists, and returns its size.
func generatedManifest(t testing.TB, w io.Writer, n int) int64 {
	t.Helper()
	cw := &countingWriter{w: w}
	bw := bufio.NewWriter(cw)
	bw.WriteString(intencoding.FormatManifestHeader(intencoding.ManifestHeader{TransferID: "tx-gen", Mode: "fast", LinkMbps: 100, Concurrency: 4}) + "\n")
	prevPath, prevMtime := "", ""
	write := func(e intencoding.ManifestEntry) {
		line, path, mtime, err := intencoding.MarshalManifestEntry(e, prevPath, prevMtime)
		if err != nil {
			t.Fatal(err)
		}
		prevPath, prevMtime = path, mtime
		bw.WriteString(line + "\n")
	}
	write(intencoding.ManifestEntry{Type: 'D', ID: intencoding.RootFileID, Mode: 0o755, Path: "/remote", LinkTarget: -1})
	for i := 1; i <= n; i++ {
		write(intencoding.ManifestEntry{Type: 'F', ID: uint64(i), Size: 16 << 10, Mtime: 1_700_000_000_000_000_000 + int64(i)*7919,
			Mode: 0o644, Path: fmt.Sprintf("dir/file-%07d.bin", i), LinkTarget: -1})
	}
	if err := bw.Flush(); err != nil {
		t.Fatal(err)
	}
	return cw.n
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

// TestParseManifestStreamReadsAheadBoundedly checks the parser hands an entry
// to OnEntry after reading no more than its line buffer past that entry,
// rather than reading the body to its end first.
func TestParseManifestStreamReadsAheadBoundedly(t *testing.T) {
	pr, pw := io.Pipe()
	go func() {
		generatedManifest(t, pw, 50_000)
		pw.Close()
	}()
	var read atomic.Int64
	src := readerFunc(func(p []byte) (int, error) {
		n, err := pr.Read(p)
		read.Add(int64(n))
		return n, err
	})
	var firstAt int64 = -1
	p := newManifestParser(func(ManifestEntry) {
		if firstAt < 0 {
			firstAt = read.Load()
		}
	})
	if err := p.consume(src); err != nil {
		t.Fatal(err)
	}
	m, err := p.finish()
	if err != nil {
		t.Fatal(err)
	}
	if firstAt < 0 || firstAt > 2*manifestReadBufferBytes {
		t.Fatalf("first entry arrived after %d of %d bytes, want at most %d", firstAt, m.wireBytes, 2*manifestReadBufferBytes)
	}
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

// TestGetManifestDoesNotHoldRawBody fetches a 100,000-entry manifest over a
// real listener and checks the heap at the last entry, while the body is
// still being read, exceeds the finished manifest's by much less than the
// body's size. A client that buffered the body and then parsed it would hold
// at least the whole decoded body at that point.
func TestGetManifestDoesNotHoldRawBody(t *testing.T) {
	const n = 100_000
	var rawSize atomic.Int64
	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		if req.Verb != intftcp.VerbTXFER {
			return fmt.Errorf("unexpected verb %v", req.Verb)
		}
		// Small frames keep the server's own buffers out of the measurement.
		cw := intencoding.NewFramedBodyWriter(out, "none", 64<<10, 0)
		rawSize.Store(generatedManifest(t, cw, n))
		if err := cw.Close(); err != nil {
			return err
		}
		_, err := io.WriteString(out, "OK\r\n")
		return err
	})
	defer srv.Close()
	client := NewClient(srv.URL)
	defer client.Close()
	heap := func() int64 {
		runtime.GC()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		return int64(ms.HeapAlloc)
	}
	var count int
	var atLast int64
	resp, err := client.GetManifest(context.Background(), GetManifestRequest{
		Directory: "/remote", Mode: "fast", LinkMbps: 100, Concurrency: 4, Comp: "none",
		OnEntry: func(ManifestEntry) {
			if count++; count == n {
				atLast = heap()
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	after := heap()
	if len(resp.Manifest.Entries) != n {
		t.Fatalf("%d entries, want %d", len(resp.Manifest.Entries), n)
	}
	runtime.KeepAlive(resp.Manifest)
	raw := rawSize.Load()
	if extra := atLast - after; extra > raw/4 {
		t.Fatalf("heap at the last entry exceeds the parsed manifest's by %d bytes, want under a quarter of the %d byte body", extra, raw)
	}
}

// gatedDeps holds the manifest walk at entry gateID until the client
// releases it, by passing the walk's file-state updates through a relay that
// stops there. The walk's update channel then fills and the walk itself
// stops, mid-directory.
type gatedDeps struct {
	intftcp.Deps
	gateID   uint64
	release  chan struct{}
	timedOut atomic.Bool
}

func (d *gatedDeps) RegisterTransferFileState(id string, updates <-chan store.TransferFileStateUpdate, state uint8) <-chan struct{} {
	relay := make(chan store.TransferFileStateUpdate)
	go func() {
		defer close(relay)
		for u := range updates {
			if u.FileID == d.gateID {
				select {
				case <-d.release:
				case <-time.After(20 * time.Second):
					d.timedOut.Store(true)
				}
			}
			relay <- u
		}
	}()
	return d.Deps.RegisterTransferFileState(id, relay, state)
}

// TestGetManifestReceivesEntriesWhileServerWalks runs TXFER against a real
// server whose walk is held mid-directory until the client has an entry. A
// server that sent nothing until its walk finished, or a client that parsed
// nothing until the body ended, would deadlock until the gate's timeout.
func TestGetManifestReceivesEntriesWhileServerWalks(t *testing.T) {
	root := t.TempDir()
	const files = 8000
	dir := filepath.Join(root, "flat")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for i := range files {
		f, err := os.Create(filepath.Join(dir, fmt.Sprintf("file-%05d", i)))
		if err != nil {
			t.Fatal(err)
		}
		f.Close()
	}
	st := store.NewStore()
	t.Cleanup(st.Close)
	deps := &gatedDeps{Deps: intftcp.NewRuntimeDeps(st, intftcp.WithRoot(root)), gateID: files / 2, release: make(chan struct{})}
	addr := startRealKeepAliveServer(t, intftcp.ServerOptions{Deps: deps})
	client := NewClient(addr)
	defer client.Close()
	var got int
	resp, err := client.GetManifest(context.Background(), GetManifestRequest{
		Directory: "/", Mode: "fast", LinkMbps: 100, Concurrency: 4,
		OnEntry: func(ManifestEntry) {
			if got++; got == 1 {
				close(deps.release)
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if deps.timedOut.Load() {
		t.Fatal("the client held no entry while the server's walk was paused")
	}
	if len(resp.Manifest.Entries) != files+1 {
		t.Fatalf("%d entries, want %d", len(resp.Manifest.Entries), files+1)
	}
	paths := make([]string, 0, files)
	for _, e := range resp.Manifest.Entries {
		if e.Type == intencoding.EntryTypeFile {
			paths = append(paths, e.Path)
		}
	}
	slices.Sort(paths)
	if len(slices.Compact(paths)) != files {
		t.Fatalf("manifest lists %d distinct files, want %d", len(paths), files)
	}
}

// TestLoadManifestStreamsLargeFile round-trips a manifest larger than one
// zstd window and one line buffer through SaveManifest and the streaming
// LoadManifest.
func TestLoadManifestStreamsLargeFile(t *testing.T) {
	var buf bytes.Buffer
	generatedManifest(t, &buf, 200_000)
	m, err := parseManifest(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"m.server.zst", "m.plain"} {
		path := filepath.Join(t.TempDir(), name)
		if err := SaveManifest(path, m); err != nil {
			t.Fatal(err)
		}
		loaded, err := LoadManifest(path)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if ManifestFingerprint(loaded) != ManifestFingerprint(m) || len(loaded.Entries) != len(m.Entries) {
			t.Fatalf("%s: round trip changed the manifest", name)
		}
	}
	if _, err := LoadManifest(filepath.Join(t.TempDir(), "missing.zst")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("LoadManifest(missing) = %v, want ErrNotExist", err)
	}
}
