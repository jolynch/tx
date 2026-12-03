package ftcp

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jolynch/tx/internal/aead"
	"github.com/jolynch/tx/internal/filexfer/encoding"
	"github.com/jolynch/tx/internal/filexfer/store"
	"github.com/jolynch/tx/internal/pagecache"
	"github.com/zeebo/xxh3"
)

// sequentialSYNC is the SYNC handler as it ran before its walk overlapped
// the request body: read and verify the body, create the transfer, then
// walk and emit. Equivalence tests hold the overlapped handler to it.
func sequentialSYNC(_ context.Context, req Request, in io.Reader, out io.Writer, deps Deps, onTransferCreated func(string), maxBodyBytes int64) error {
	parsed, err := parseSYNCRequest(req)
	if err != nil {
		return err
	}
	root, err := resolveUnderRoot(deps.Root(), parsed.Directory)
	if err != nil {
		return err
	}
	isDir, err := validatePath(root)
	if err != nil {
		return protocolErr{code: "UNPROCESSABLE", message: err.Error()}
	}
	if !isDir {
		return protocolErr{code: "UNPROCESSABLE", message: "sync requires a directory, not a file"}
	}

	// Read the framed old-manifest body from the input stream and parse it.
	// The body is capped because the index built from it has to be held whole:
	// the walk below consults it for every path on disk.
	oldManifestReader := encoding.NewFramedBodyReader(requestBodySource(in), encoding.FramedBodyReaderOpts{
		MaxLogicalBytes: maxBodyBytes,
	})
	// One decoded buffer serves the parser and the end check, so bytes after
	// the manifest's terminator cannot hide in a second read-ahead buffer.
	manifest := bufio.NewReader(oldManifestReader)
	pathIndex, parseErr := readOldManifest(manifest)
	if parseErr == nil {
		parseErr = expectDecodedEnd(manifest)
	}
	if parseErr != nil {
		return protocolErr{code: "BAD_REQUEST", message: fmt.Sprintf("invalid old manifest: %s", parseErr)}
	}
	if err := completeRequest(in); err != nil {
		return err
	}

	transferID, err := newManifestTransfer(deps, root, parsed.Directory, parsed.manifestHints, onTransferCreated)
	if err != nil {
		return err
	}
	keep := false
	defer func() {
		if !keep {
			deps.DeleteTransfer(transferID)
		}
	}()

	// FM/1 and RM lines flow through FX/1 + FXT/1 frames with per-frame
	// compression, matching TXFER's response framing.
	cw := encoding.NewFramedBodyWriter(out, parsed.Comp, encoding.DefaultBodyChunkSize, encoding.DefaultBodyFlushInterval).RampFrom(encoding.DefaultBodyRampBytes)
	e := newManifestEmitter(cw, deps, transferID, root, 1000)
	defer e.close()

	// restoreBatch accumulates {path, decoded snapshot} pairs from the
	// walk when cache-map=recv is set. After the walk completes the
	// whole slice is handed to a server-side producer goroutine so the
	// SYNC handler never blocks on the bounded restore-pool channel.
	var restoreBatch []pagecache.TouchEntry

	// acks holds the F entries the client's old manifest agrees with and
	// will therefore not re-fetch. After the walk they are acknowledged so
	// the transfer's Done count tracks the deltas the client will ACK.
	var acks []AckEntry

	if err := e.start(parsed.manifestHints); err != nil {
		return manifestErr(err)
	}
	err = deps.WalkTree(root, func(result encoding.WalkResult) error {
		entry := result.Entry
		// Mark in pathIndex that this path still exists on disk.
		matched, isMatch := pathIndex[xxh3.Hash128([]byte(entry.Path))]
		if isMatch {
			matched.seen = true
		}

		// This mirrors the client's entryMatcher check for regular
		// files: identical size, mtime, and mode mean the client already
		// has the file and will skip it.
		if entry.Type == encoding.EntryTypeFile && isMatch &&
			matched.size == entry.Size && matched.mtime == entry.Mtime && matched.mode == entry.Mode {
			acks = append(acks, AckEntry{TxferID: transferID, FileID: e.nextID, AckBytes: entry.Size})
		}

		// Attach pc:<hex> per the echo-vs-probe rule when a cache map was
		// requested. Only F entries carry residency.
		if entry.Type == encoding.EntryTypeFile && parsed.CacheMap != "none" {
			fullPath := result.FullPath
			if fullPath == "" {
				fullPath = filepath.Clean(filepath.Join(root, entry.Path))
			}
			switch parsed.CacheMap {
			case "send":
				if blob := probeAndEncodePageCache(fullPath); len(blob) > 0 {
					entry.PageCache = blob
				}
			case "recv":
				if isMatch && matched.size == entry.Size && len(matched.pcBlob) > 0 {
					// Echo client's snapshot on the response and remember
					// the {path, decoded entry} pair so a producer
					// goroutine can drain the batch into the worker pool
					// after the walk finishes.
					entry.PageCache = matched.pcBlob
					ce := &pagecache.CacheEntry{}
					if err := encoding.DecodePageCacheEntry(matched.pcBlob, ce); err == nil && !ce.Empty() {
						restoreBatch = append(restoreBatch, pagecache.TouchEntry{Path: fullPath, Entry: ce})
					}
				} else if blob := probeAndEncodePageCache(fullPath); len(blob) > 0 {
					// New-on-disk file (or size drift); attach the server's
					// current view so the client can replay it.
					entry.PageCache = blob
				}
			}
		}
		return e.emit(entry)
	})
	if err != nil {
		return manifestErr(err)
	}

	// Emit RM lines for old paths no longer on disk.
	// Use the old manifest's fileID — client resolves IDs to paths locally.
	for _, old := range pathIndex {
		if old.seen {
			continue
		}
		if _, err := fmt.Fprintf(cw, "RM %d\n", old.fileID); err != nil {
			if isBrokenPipe(err) {
				return nil
			}
			return err
		}
	}

	if err := cw.Close(); err != nil {
		if isBrokenPipe(err) {
			return nil
		}
		return protocolErr{code: "INTERNAL", message: "flush manifest frames: " + err.Error()}
	}
	if len(restoreBatch) > 0 {
		deps.EnqueueCacheRestoreBatch(transferID, restoreBatch)
	}
	// Drain the file-state goroutine before auto-acking so the slots
	// the acks index into have been populated with their FileSize.
	e.close()
	if len(acks) > 0 {
		deps.AcknowledgeTransferFiles(acks)
	}
	deps.ClipTransfer(transferID)
	// Zero-delta SYNC: Done == NumFiles right now, so this fires the
	// transfer-complete log and the exit-after wrapper restarts the
	// shutdown timer. For a delta SYNC this is a no-op; the trailing
	// SEND+ACK cycle will hit the same path from ack.go.
	deps.MaybeLogTransferComplete(transferID)
	keep = true
	return nil
}

// restoreRecordingDeps records the paths of every cache-restore batch.
type restoreRecordingDeps struct {
	Deps
	mu    sync.Mutex
	paths []string
}

func (d *restoreRecordingDeps) EnqueueCacheRestoreBatch(_ string, items []pagecache.TouchEntry) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, it := range items {
		d.paths = append(d.paths, it.Path)
	}
}

func (d *restoreRecordingDeps) restored() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Sorted(slices.Values(d.paths))
}

// syncTransferState is the part of a SYNC's transfer that the response and
// its auto-ACKs determine.
type syncTransferState struct {
	NumEntries, NumFiles int
	TotalSize, DoneSize  int64
	Done                 uint64
	StateCounts          [store.TransferStateMissing + 1]int
	State                []uint8
	EntryType            []byte
	FileSize, AckedSize  []int64
}

func transferStateOf(t *testing.T, deps Deps, id string) syncTransferState {
	t.Helper()
	tr, ok := deps.GetTransfer(id)
	if !ok {
		t.Fatalf("transfer %s missing", id)
	}
	return syncTransferState{
		NumEntries: tr.NumEntries, NumFiles: tr.NumFiles, TotalSize: tr.TotalSize, DoneSize: tr.DoneSize,
		Done: tr.Done, StateCounts: tr.StateCounts, State: tr.State, EntryType: tr.EntryType,
		FileSize: tr.FileSize, AckedSize: tr.AckedSize,
	}
}

// countingWalker wraps a walk and counts the walks still running, so a
// test can tell that every walk goroutine returned.
type countingWalker struct {
	walk    encoding.Walker
	active  atomic.Int64
	started atomic.Int64
}

func (c *countingWalker) Walk(root string, fn func(encoding.WalkResult) error) error {
	c.started.Add(1)
	c.active.Add(1)
	defer c.active.Add(-1)
	return c.walk(root, fn)
}

func (c *countingWalker) waitIdle(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for c.active.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%d SYNC walks still running", c.active.Load())
		}
		time.Sleep(time.Millisecond)
	}
}

// endlessWalk yields file entries until fn fails.
func endlessWalk(_ string, fn func(encoding.WalkResult) error) error {
	for i := uint64(1); ; i++ {
		e := encoding.ManifestEntry{Type: encoding.EntryTypeFile, ID: i, Path: "f" + strconv.FormatUint(i, 10), LinkTarget: -1}
		if err := fn(encoding.WalkResult{Entry: e}); err != nil {
			return err
		}
	}
}

// slowReader returns at most n bytes per read and yields between reads, so
// the walk runs ahead of the body.
type slowReader struct {
	r io.Reader
	n int
}

func (s *slowReader) Read(p []byte) (int, error) {
	runtime.Gosched()
	if len(p) > s.n {
		p = p[:s.n]
	}
	return s.r.Read(p)
}

// syncWireRequest is a SYNC command line and its framed old-manifest body.
func syncWireRequest(t *testing.T, root, oldManifest, cacheMap string) (string, []byte) {
	t.Helper()
	line := fmt.Sprintf("SYNC %d:%s mode=fast link-mbps=1000 concurrency=8 comp=none cache-map=%s\r\n", len(root), root, cacheMap)
	return line, frameOldManifest(t, oldManifest)
}

// readSYNCWireResponse reads a framed SYNC response and its OK line.
func readSYNCWireResponse(t *testing.T, r io.Reader) string {
	t.Helper()
	br, ok := r.(*bufio.Reader)
	if !ok {
		br = bufio.NewReader(r)
	}
	body, err := io.ReadAll(encoding.NewFramedBodyReader(br, encoding.FramedBodyReaderOpts{}))
	if err != nil {
		t.Fatalf("read SYNC body: %v", err)
	}
	if ok := readLineOrFatal(t, br, "SYNC terminator"); ok != "OK" {
		t.Fatalf("SYNC ended with %q, want OK", ok)
	}
	return string(body)
}

// syncTestTreePath is the path of file i in buildSyncTestTree's tree.
func syncTestTreePath(i int) string {
	return fmt.Sprintf("d%02d/s%d/f%05d.txt", i%23, i%3, i)
}

// buildSyncTestTree writes files spread over nested directories.
func buildSyncTestTree(t *testing.T, root string, files int) {
	t.Helper()
	for i := range files {
		writeTestFile(t, root, syncTestTreePath(i), strings.Repeat("x", i%97))
	}
}

// TestServeSYNCMatchesSequential runs SYNC over a real listener, plaintext
// and Noise, with a walk buffer far smaller than the tree, and checks the
// response, the auto-ACKed files, and the cache restores against the
// sequential handler. Every walk goroutine must return.
func TestServeSYNCMatchesSequential(t *testing.T) {
	const files = 2600
	root := t.TempDir()
	buildSyncTestTree(t, root, files)
	// The old manifest carries page-cache blobs, so cache-map=recv echoes.
	oldManifest, _ := runTXFER(t, realDeps(t, "/"), root, "cache-map=send")
	for i := 0; i < files; i += 26 {
		rel := syncTestTreePath(i)
		switch (i / 26) % 3 {
		case 0:
			if err := os.Remove(filepath.Join(root, rel)); err != nil {
				t.Fatal(err)
			}
		case 1:
			writeTestFile(t, root, rel, "changed")
		default:
			writeTestFile(t, root, rel+".new", "new")
		}
	}
	if err := os.Symlink("d00", filepath.Join(root, "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(filepath.Join(root, syncTestTreePath(1)), filepath.Join(root, "hard")); err != nil {
		t.Fatal(err)
	}

	for _, cacheMap := range []string{"none", "send", "recv"} {
		ref := &restoreRecordingDeps{Deps: realDeps(t, "/")}
		req, err := ParseRequest([]byte(fmt.Sprintf("SYNC %q mode=fast link-mbps=1000 concurrency=8 comp=none cache-map=%s", root, cacheMap)))
		if err != nil {
			t.Fatal(err)
		}
		var refOut bytes.Buffer
		var refID string
		if err := sequentialSYNC(context.Background(), req, bytes.NewReader(frameOldManifest(t, oldManifest)), &refOut, ref, func(id string) { refID = id }, defaultMaxSyncBodyBytes); err != nil {
			t.Fatalf("sequential SYNC: %v", err)
		}
		want := stripTransferID(unframeManifestWire(t, refOut.Bytes()))
		wantState := transferStateOf(t, ref, refID)
		if cacheMap == "recv" && len(ref.restored()) == 0 {
			t.Log("sequential SYNC restored nothing: no page-cache residency to echo")
		}

		for _, auth := range []bool{false, true} {
			t.Run(fmt.Sprintf("cache-map=%s/auth=%v", cacheMap, auth), func(t *testing.T) {
				walker := &countingWalker{walk: encoding.WalkManifestEntries}
				st := store.NewStore()
				t.Cleanup(st.Close)
				deps := &restoreRecordingDeps{Deps: NewRuntimeDeps(st, WithWalker(walker.Walk))}
				opts := ServerOptions{Deps: deps, KeepAliveTimeout: 5 * time.Second, syncWalkBufferBytes: 2048}
				line, body := syncWireRequest(t, root, oldManifest, cacheMap)
				half := len(body) / 2
				var raw string
				if auth {
					opts.RequireAuth = true
					addr, pub := authServer(t, opts)
					kp, _ := clientKey(t)
					s, err := noiseDial(t, addr, aead.ClientConfig{Mode: aead.ModeAge, Cipher: aead.AlgorithmAES, Static: kp, ServerKey: pub})
					if err != nil {
						t.Fatal(err)
					}
					w := s.Writer(false)
					// Half the body, then a pause: the walk fills its buffer
					// while the request is unfinished.
					if _, err := io.WriteString(w, line); err != nil {
						t.Fatal(err)
					}
					if _, err := w.Write(body[:half]); err != nil {
						t.Fatal(err)
					}
					if err := w.Flush(); err != nil {
						t.Fatal(err)
					}
					time.Sleep(20 * time.Millisecond)
					if _, err := w.Write(body[half:]); err != nil {
						t.Fatal(err)
					}
					if err := w.End(); err != nil {
						t.Fatal(err)
					}
					mr, err := s.Reader()
					if err != nil {
						t.Fatal(err)
					}
					raw = readSYNCWireResponse(t, mr)
				} else {
					conn, br := dialKeepAliveServer(t, opts)
					if _, err := io.WriteString(conn, line); err != nil {
						t.Fatal(err)
					}
					if _, err := conn.Write(body[:half]); err != nil {
						t.Fatal(err)
					}
					time.Sleep(20 * time.Millisecond)
					if _, err := conn.Write(body[half:]); err != nil {
						t.Fatal(err)
					}
					raw = readSYNCWireResponse(t, br)
				}
				if got := stripTransferID(raw); got != want {
					t.Fatalf("SYNC response differs from the sequential handler (%d vs %d bytes)\n%s", len(got), len(want), firstDiff(got, want))
				}
				walker.waitIdle(t)
				list := st.ListTransfers()
				if len(list) != 1 {
					t.Fatalf("SYNC left %d transfers, want 1", len(list))
				}
				if got := transferStateOf(t, deps, list[0].ID); !reflect.DeepEqual(got, wantState) {
					t.Fatalf("transfer state differs from the sequential handler:\ngot  done=%d doneSize=%d counts=%v\nwant done=%d doneSize=%d counts=%v",
						got.Done, got.DoneSize, got.StateCounts, wantState.Done, wantState.DoneSize, wantState.StateCounts)
				}
				if got, want := deps.restored(), ref.restored(); !slices.Equal(got, want) {
					t.Fatalf("restored %d paths, sequential restored %d", len(got), len(want))
				}
			})
		}
	}
}

// firstDiff describes the first line where got and want differ.
func firstDiff(got, want string) string {
	g, w := strings.Split(got, "\n"), strings.Split(want, "\n")
	for i := 0; i < len(g) || i < len(w); i++ {
		var gl, wl string
		if i < len(g) {
			gl = g[i]
		}
		if i < len(w) {
			wl = w[i]
		}
		if gl != wl {
			return fmt.Sprintf("line %d:\ngot  %q\nwant %q", i, gl, wl)
		}
	}
	return "no differing line"
}

// waitPeerClosed waits for the server to close conn.
func waitPeerClosed(t *testing.T, conn net.Conn) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	_, err := io.Copy(io.Discard, conn)
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		t.Fatal("server held an abandoned SYNC open")
	}
}

// TestServeSYNCAbandonedRequestStopsWalk leaves a SYNC request unfinished in
// several ways over a real listener. Each must end its walk, create no
// transfer, and leave the server serving, with no goroutine left behind.
func TestServeSYNCAbandonedRequestStopsWalk(t *testing.T) {
	root := t.TempDir()
	const idle = 300 * time.Millisecond
	line, body := syncWireRequest(t, root, oneFileOldManifest(t, "a"), "none")

	type abandon struct {
		name string
		run  func(t *testing.T, conn net.Conn, s *aead.Session)
	}
	plain := []abandon{
		{"close after the line", func(_ *testing.T, conn net.Conn, _ *aead.Session) {
			_, _ = io.WriteString(conn, line)
			time.Sleep(20 * time.Millisecond)
			_ = conn.Close()
		}},
		{"close mid-body", func(_ *testing.T, conn net.Conn, _ *aead.Session) {
			_, _ = io.WriteString(conn, line)
			_, _ = conn.Write(body[:len(body)/2])
			time.Sleep(20 * time.Millisecond)
			_ = conn.Close()
		}},
		{"stall mid-body", func(t *testing.T, conn net.Conn, _ *aead.Session) {
			_, _ = io.WriteString(conn, line)
			_, _ = conn.Write(body[:len(body)/2])
			waitPeerClosed(t, conn)
		}},
	}
	noise := []abandon{
		{"stall mid-body", func(t *testing.T, conn net.Conn, s *aead.Session) {
			w := s.Writer(false)
			_, _ = io.WriteString(w, line)
			_, _ = w.Write(body[:len(body)/2])
			_ = w.Flush()
			waitPeerClosed(t, conn)
		}},
		{"stall before END", func(t *testing.T, conn net.Conn, s *aead.Session) {
			w := s.Writer(false)
			_, _ = io.WriteString(w, line)
			_, _ = w.Write(body)
			_ = w.Flush()
			waitPeerClosed(t, conn)
		}},
		{"close before END", func(_ *testing.T, conn net.Conn, s *aead.Session) {
			w := s.Writer(false)
			_, _ = io.WriteString(w, line)
			_, _ = w.Write(body)
			_ = w.Flush()
			time.Sleep(20 * time.Millisecond)
			_ = conn.Close()
		}},
		{"trailing byte before END", func(t *testing.T, conn net.Conn, s *aead.Session) {
			w := s.Writer(false)
			_, _ = io.WriteString(w, line)
			_, _ = w.Write(body)
			_, _ = w.Write([]byte("x"))
			_ = w.End()
			waitPeerClosed(t, conn)
		}},
	}

	for _, auth := range []bool{false, true} {
		walker := &countingWalker{walk: endlessWalk}
		st := store.NewStore()
		t.Cleanup(st.Close)
		opts := ServerOptions{Deps: NewRuntimeDeps(st, WithWalker(walker.Walk)), KeepAliveTimeout: idle, syncWalkBufferBytes: 4096}
		var addr string
		var cfg aead.ClientConfig
		cases := plain
		if auth {
			opts.RequireAuth = true
			var pub [32]byte
			addr, pub = authServer(t, opts)
			kp, _ := clientKey(t)
			cfg = aead.ClientConfig{Mode: aead.ModeAge, Cipher: aead.AlgorithmAES, Static: kp, ServerKey: pub}
			cases = noise
		} else {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			go func() { _ = Serve(ln, opts) }()
			t.Cleanup(func() { _ = ln.Close() })
			addr = ln.Addr().String()
		}
		baseline := runtime.NumGoroutine()
		for _, tc := range cases {
			t.Run(fmt.Sprintf("auth=%v/%s", auth, tc.name), func(t *testing.T) {
				before := walker.started.Load()
				var s *aead.Session
				var conn net.Conn
				var err error
				if auth {
					s, conn, err = noiseDialConn(t, addr, cfg)
				} else {
					conn, err = net.Dial("tcp", addr)
				}
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = conn.Close() })
				tc.run(t, conn, s)
				_ = conn.Close()
				deadline := time.Now().Add(10 * time.Second)
				for walker.started.Load() == before && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
				if walker.started.Load() == before {
					t.Fatal("SYNC never started its walk")
				}
				walker.waitIdle(t)
				if n := len(st.ListTransfers()); n != 0 {
					t.Fatalf("abandoned SYNC left %d transfers", n)
				}
			})
		}
		// The server still serves a command.
		if auth {
			s, err := noiseDial(t, addr, cfg)
			if err != nil {
				t.Fatal(err)
			}
			if lines, err := noiseCommand(t, s, heartbeat); err != nil || lines[len(lines)-1] != "OK" {
				t.Fatalf("PROBE after abandoned SYNCs = (%q, %v)", lines, err)
			}
			_ = s.Close()
		} else {
			conn, err := net.Dial("tcp", addr)
			if err != nil {
				t.Fatal(err)
			}
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
			if _, err := io.WriteString(conn, "STATUS\r\n"); err != nil {
				t.Fatal(err)
			}
			drainSTATUSList(t, bufio.NewReader(conn))
			_ = conn.Close()
		}
		// Connection goroutines return once their sockets close.
		deadline := time.Now().Add(10 * time.Second)
		for runtime.NumGoroutine() > baseline {
			if time.Now().After(deadline) {
				buf := make([]byte, 1<<20)
				t.Fatalf("goroutines: %d, baseline %d\n%s", runtime.NumGoroutine(), baseline, buf[:runtime.Stack(buf, true)])
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
}

var errSynthWalk = errors.New("synthetic walk failed")

// oneFileOldManifest is a valid old manifest naming one file at path.
func oneFileOldManifest(t *testing.T, path string) string {
	t.Helper()
	line, _, _, err := encoding.MarshalManifestEntry(encoding.ManifestEntry{
		Type: encoding.EntryTypeFile, ID: 1, Size: 2, Mtime: 1, Mode: 0o644, Path: path, LinkTarget: -1,
	}, "", "")
	if err != nil {
		t.Fatal(err)
	}
	return encoding.FormatManifestHeader(encoding.ManifestHeader{TransferID: "old", Mode: "fast", LinkMbps: 1, Concurrency: 1}) + "\n" + line + "\n"
}

// walkErrorCase runs SYNC through both handlers with a walker that waits
// for gate, yields n entries, and fails, and returns their errors. With
// bodyAfterWalkEnds, the overlapped handler gets its body only once the
// walk has returned.
func walkErrorCase(t *testing.T, n int, gate func(store.Interface), bodyAfterWalkEnds bool) (got, want error) {
	t.Helper()
	root := t.TempDir()
	walk := func(st store.Interface) encoding.Walker {
		return func(_ string, fn func(encoding.WalkResult) error) error {
			if gate != nil {
				gate(st)
			}
			for i := 1; i <= n; i++ {
				e := encoding.ManifestEntry{Type: encoding.EntryTypeFile, ID: uint64(i), Size: int64(i), Path: "f" + strconv.Itoa(i), LinkTarget: -1}
				if err := fn(encoding.WalkResult{Entry: e}); err != nil {
					return err
				}
			}
			return errSynthWalk
		}
	}
	old := oneFileOldManifest(t, "f2")
	req := parseSYNCTestRequest(t, root)

	refStore := store.NewStore()
	t.Cleanup(refStore.Close)
	refDeps := NewRuntimeDeps(refStore, WithWalker(walk(refStore)))
	want = sequentialSYNC(context.Background(), req, bytes.NewReader(frameOldManifest(t, old)), io.Discard, refDeps, nil, defaultMaxSyncBodyBytes)
	if n := len(refStore.ListTransfers()); n != 0 {
		t.Fatalf("sequential SYNC left %d transfers", n)
	}

	st := store.NewStore()
	t.Cleanup(st.Close)
	cw := &countingWalker{walk: walk(st)}
	deps := NewRuntimeDeps(st, WithWalker(cw.Walk))
	pr, pw := io.Pipe()
	done := make(chan error, 1)
	go func() {
		done <- handleSYNCWithInput(context.Background(), req, pr, io.Discard, deps, nil, syncLimits{maxBodyBytes: defaultMaxSyncBodyBytes, walkBufferBytes: 512})
	}()
	if bodyAfterWalkEnds {
		deadline := time.Now().Add(10 * time.Second)
		for cw.started.Load() == 0 || cw.active.Load() != 0 {
			if time.Now().After(deadline) {
				t.Fatal("walk did not end before the body")
			}
			time.Sleep(time.Millisecond)
		}
	}
	body := frameOldManifest(t, old)
	go func() {
		_, _ = pw.Write(body)
		_ = pw.Close()
	}()
	select {
	case got = <-done:
	case <-time.After(10 * time.Second):
		buf := make([]byte, 1<<20)
		t.Fatalf("SYNC with a failing walk did not return\n%s", buf[:runtime.Stack(buf, true)])
	}
	cw.waitIdle(t)
	if n := len(st.ListTransfers()); n != 0 {
		t.Fatalf("SYNC with a failing walk left %d transfers", n)
	}
	return got, want
}

// TestHandleSYNCWalkErrorMatchesSequential fails the walk before the body
// arrives, while a full buffer holds it back, and after the transfer
// exists. The handler must fail as the sequential one does.
func TestHandleSYNCWalkErrorMatchesSequential(t *testing.T) {
	waitForTransfer := func(st store.Interface) {
		deadline := time.Now().Add(10 * time.Second)
		for len(st.ListTransfers()) == 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
	}
	for _, tc := range []struct {
		name      string
		n         int
		gate      func(store.Interface)
		afterWalk bool
	}{
		{"immediately, before the body", 0, nil, true},
		{"after a few entries, before the body", 3, nil, true},
		{"behind a full buffer", 200, nil, false},
		{"after the transfer exists", 50, waitForTransfer, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, want := walkErrorCase(t, tc.n, tc.gate, tc.afterWalk)
			if want == nil || got == nil || got.Error() != want.Error() {
				t.Fatalf("SYNC error = %v, sequential = %v", got, want)
			}
			var perr protocolErr
			if !errors.As(got, &perr) || perr.code != "BAD_REQUEST" || perr.message != errSynthWalk.Error() {
				t.Fatalf("SYNC error = %#v, want BAD_REQUEST %q", got, errSynthWalk)
			}
		})
	}
}

// synthSyncTree is a generated walk and an old manifest that agrees with
// part of it.
type synthSyncTree struct {
	entries []encoding.ManifestEntry
	old     string
}

// genSynthSyncTree generates n walk entries of every type and an old
// manifest with unchanged, changed, retyped, missing, and extra entries.
// blob, when not nil, is a valid page-cache blob for old entries to carry.
func genSynthSyncTree(t *testing.T, rng *rand.Rand, root string, n int, blob []byte) synthSyncTree {
	t.Helper()
	var tree synthSyncTree
	var files []uint64
	for i := range n {
		id := uint64(i + 1)
		e := encoding.ManifestEntry{
			Type: encoding.EntryTypeFile, ID: id, Path: fmt.Sprintf("d%d/e%d", rng.Intn(4), i),
			Size: int64(rng.Intn(4)) * 1000, Mtime: 1_700_000_000_000_000_000 + int64(rng.Intn(3)),
			Mode: []os.FileMode{0o644, 0o600}[rng.Intn(2)], LinkTarget: -1,
		}
		switch r := rng.Intn(10); {
		case r == 0:
			e.Type, e.Size, e.Mode = encoding.EntryTypeDir, 0, 0o755|os.ModeDir
		case r == 1:
			e.Type, e.Size, e.LinkPath = encoding.EntryTypeSymlink, 0, "t"+strconv.Itoa(rng.Intn(5))
			e.Mode = 0o777 | os.ModeSymlink
		case r == 2 && len(files) > 0:
			e.Type, e.Size, e.Mtime = encoding.EntryTypeHard, 0, 0
			e.LinkTarget = int64(files[rng.Intn(len(files))])
		default:
			files = append(files, id)
		}
		tree.entries = append(tree.entries, e)
	}

	var old []encoding.ManifestEntry
	if rng.Intn(2) == 0 {
		old = append(old, encoding.ManifestEntry{Type: encoding.EntryTypeDir, ID: encoding.RootFileID, Path: root, Mode: 0o755 | os.ModeDir, LinkTarget: -1})
	}
	ids := rng.Perm(n + 16)
	for i, e := range tree.entries {
		o := e
		o.ID = uint64(ids[i] + 1)
		switch rng.Intn(8) {
		case 0:
			continue
		case 1:
			o.Size++
		case 2:
			o.Mtime++
		case 3:
			o.Mode ^= 0o040
		case 4:
			if o.Type == encoding.EntryTypeFile {
				o.Type, o.Size, o.Mode = encoding.EntryTypeDir, 0, 0o755|os.ModeDir
			}
		}
		if o.Type == encoding.EntryTypeFile && blob != nil && rng.Intn(2) == 0 {
			o.PageCache = blob
		}
		old = append(old, o)
	}
	for i := range rng.Intn(6) {
		old = append(old, encoding.ManifestEntry{Type: encoding.EntryTypeFile, ID: uint64(n + 17 + i), Path: fmt.Sprintf("gone/g%d", i), Size: 1, LinkTarget: -1})
	}
	var b strings.Builder
	b.WriteString(encoding.FormatManifestHeader(encoding.ManifestHeader{TransferID: "old", Mode: "fast", LinkMbps: 1, Concurrency: 1}) + "\n")
	prevPath, prevMtime := "", ""
	for _, e := range old {
		line, p, m, err := encoding.MarshalManifestEntry(e, prevPath, prevMtime)
		if err != nil {
			t.Fatalf("marshal old entry %+v: %v", e, err)
		}
		b.WriteString(line + "\n")
		prevPath, prevMtime = p, m
	}
	tree.old = b.String()
	return tree
}

// syncWalkPageCacheBlob is a valid page-cache blob, or nil when this
// platform reports no residency.
func syncWalkPageCacheBlob(tb testing.TB) []byte {
	tb.Helper()
	path := filepath.Join(tb.TempDir(), "resident")
	if err := os.WriteFile(path, bytes.Repeat([]byte("r"), 64<<10), 0o644); err != nil {
		tb.Fatal(err)
	}
	if _, err := os.ReadFile(path); err != nil {
		tb.Fatal(err)
	}
	return probeAndEncodePageCache(path)
}

// FuzzSYNCMatchesSequential holds the overlapped SYNC handler to the
// sequential one over generated walks, old manifests, walk buffer sizes,
// body pacing, cache-map modes, and walk failures: the same error, or the
// same response, auto-ACKs, and cache restores.
func FuzzSYNCMatchesSequential(f *testing.F) {
	f.Add(uint64(1), uint16(40), uint16(512), int16(-1), uint8(0), uint8(7))
	f.Add(uint64(2), uint16(300), uint16(0), int16(-1), uint8(2), uint8(1))
	f.Add(uint64(3), uint16(120), uint16(300), int16(60), uint8(1), uint8(64))
	f.Add(uint64(4), uint16(0), uint16(1), int16(0), uint8(0), uint8(1))
	f.Add(uint64(5), uint16(2100), uint16(4096), int16(-1), uint8(2), uint8(200))
	root := f.TempDir()
	blob := syncWalkPageCacheBlob(f)
	f.Fuzz(func(t *testing.T, seed uint64, n uint16, bufBytes uint16, errAt int16, mode uint8, chunk uint8) {
		n %= 2500
		rng := rand.New(rand.NewSource(int64(seed)))
		tree := genSynthSyncTree(t, rng, root, int(n), blob)
		walk := func(_ string, fn func(encoding.WalkResult) error) error {
			for i, e := range tree.entries {
				if i == int(errAt) {
					return errSynthWalk
				}
				if err := fn(encoding.WalkResult{Entry: e}); err != nil {
					return err
				}
			}
			if int(errAt) == len(tree.entries) {
				return errSynthWalk
			}
			return nil
		}
		cacheMap := []string{"none", "send", "recv"}[mode%3]
		req, err := ParseRequest([]byte(fmt.Sprintf("SYNC %q mode=fast link-mbps=1000 concurrency=8 comp=none cache-map=%s", root, cacheMap)))
		if err != nil {
			t.Fatal(err)
		}
		body := frameOldManifest(t, tree.old)

		type result struct {
			deps *restoreRecordingDeps
			st   *store.Store
			out  []byte
			id   string
			err  error
		}
		run := func(in io.Reader, handler func(Deps, io.Reader, io.Writer, func(string)) error) result {
			st := store.NewStore()
			t.Cleanup(st.Close)
			r := result{st: st, deps: &restoreRecordingDeps{Deps: NewRuntimeDeps(st, WithWalker(walk))}}
			var out bytes.Buffer
			r.err = handler(r.deps, in, &out, func(id string) { r.id = id })
			r.out = out.Bytes()
			return r
		}
		ref := run(bytes.NewReader(body), func(d Deps, in io.Reader, out io.Writer, cb func(string)) error {
			return sequentialSYNC(context.Background(), req, in, out, d, cb, defaultMaxSyncBodyBytes)
		})
		got := run(&slowReader{r: bytes.NewReader(body), n: int(chunk) + 1}, func(d Deps, in io.Reader, out io.Writer, cb func(string)) error {
			return handleSYNCWithInput(context.Background(), req, in, out, d, cb, syncLimits{maxBodyBytes: defaultMaxSyncBodyBytes, walkBufferBytes: int64(bufBytes)})
		})

		if walkFails := errAt >= 0 && int(errAt) <= len(tree.entries); !walkFails && ref.err != nil {
			t.Fatalf("sequential SYNC failed without a walk failure: %v", ref.err)
		}
		if (got.err == nil) != (ref.err == nil) || (got.err != nil && got.err.Error() != ref.err.Error()) {
			t.Fatalf("SYNC error = %v, sequential = %v", got.err, ref.err)
		}
		if got.err != nil {
			if a, b := len(got.st.ListTransfers()), len(ref.st.ListTransfers()); a != 0 || b != 0 {
				t.Fatalf("failed SYNC left %d transfers, sequential %d", a, b)
			}
			return
		}
		g, w := stripTransferID(unframeManifestWire(t, got.out)), stripTransferID(unframeManifestWire(t, ref.out))
		if g != w {
			t.Fatalf("SYNC response differs from the sequential handler\n%s", firstDiff(g, w))
		}
		if a, b := transferStateOf(t, got.deps, got.id), transferStateOf(t, ref.deps, ref.id); !reflect.DeepEqual(a, b) {
			t.Fatalf("transfer state differs: done %d/%d doneSize %d/%d", a.Done, b.Done, a.DoneSize, b.DoneSize)
		}
		if a, b := got.deps.restored(), ref.deps.restored(); !slices.Equal(a, b) {
			t.Fatalf("restored %v, sequential restored %v", a, b)
		}
	})
}
