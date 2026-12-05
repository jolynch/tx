package tx

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	intencoding "github.com/jolynch/tx/internal/filexfer/encoding"
)

// oracleMarshalManifest is an independent FM/1 encoder for the tests: the
// whole-manifest encoder as it stood before manifestWriter, which
// marshalManifest is now built on. It shares only the per-line
// MarshalManifestEntry with the code under test.
func oracleMarshalManifest(manifest *Manifest) ([]byte, error) {
	entries := append([]ManifestEntry(nil), manifest.Entries...)
	sort.Slice(entries, func(i, j int) bool { return entries[i].ID < entries[j].ID })
	var b strings.Builder
	b.WriteString(intencoding.FormatManifestHeader(intencoding.ManifestHeader{
		TransferID:  manifest.TransferID,
		Mode:        strings.ToLower(strings.TrimSpace(manifest.Mode)),
		LinkMbps:    manifest.LinkMbps,
		Concurrency: manifest.Concurrency,
		DeadlineMS:  manifest.DeadlineMS,
	}))
	b.WriteByte('\n')
	root := intencoding.ManifestEntry{
		Type: intencoding.EntryTypeDir, ID: intencoding.RootFileID, Mode: 0o755,
		Path: filepath.Clean(manifest.Root), LinkTarget: -1,
	}
	if manifest.rootEntry.Path != "" {
		root.Mode = manifest.rootEntry.Mode
		root.Mtime = manifest.rootEntry.Mtime
		root.Path = filepath.Clean(manifest.rootEntry.Path)
	}
	line, prevPath, prevMtime, err := intencoding.MarshalManifestEntry(root, "", "")
	if err != nil {
		return nil, err
	}
	b.WriteString(line)
	b.WriteByte('\n')
	seen := map[uint64]bool{intencoding.RootFileID: true}
	for _, e := range entries {
		if seen[e.ID] {
			return nil, fmt.Errorf("duplicate manifest id: %d", e.ID)
		}
		seen[e.ID] = true
		line, prevPath, prevMtime, err = intencoding.MarshalManifestEntry(intencoding.ManifestEntry{
			Type: e.Type, ID: e.ID, Size: e.Size, Mtime: e.Mtime, Mode: e.Mode, Path: e.Path,
			LinkTarget: e.LinkTarget, LinkPath: e.LinkPath, PageCache: e.PageCache,
		}, prevPath, prevMtime)
		if err != nil {
			return nil, err
		}
		b.WriteString(line)
		b.WriteByte('\n')
	}
	return []byte(b.String()), nil
}

// genStreamManifest returns a manifest header and entries in increasing ID
// order: every entry type, paths that share prefixes with their
// predecessors, mtimes that share digits, modes up to 0o7777, symlink
// targets, hard links, and page-cache blobs.
func genStreamManifest(rng *rand.Rand, n int) *Manifest {
	m := &Manifest{
		TransferID:  fmt.Sprintf("tx-%d", rng.Uint32()),
		Root:        "/src/" + strings.Repeat("r", rng.IntN(40)),
		Mode:        []string{LoadStrategyFast, LoadStrategyGentle, " FAST "}[rng.IntN(3)],
		LinkMbps:    rng.Int64N(100_000),
		Concurrency: 1 + rng.IntN(64),
		DeadlineMS:  rng.Int64N(3) * rng.Int64N(1_000_000),
	}
	if rng.IntN(3) == 0 {
		m.rootEntry = ManifestEntry{Type: intencoding.EntryTypeDir, Mode: os0(rng), Mtime: rng.Int64N(1 << 50), Path: m.Root + "/"}
	}
	dirs := []string{""}
	id := uint64(0)
	mtime := int64(1_700_000_000_000_000_000)
	for i := 0; i < n; i++ {
		id += 1 + uint64(rng.IntN(3))
		mtime += rng.Int64N(1 << uint(rng.IntN(40)+1))
		dir := dirs[rng.IntN(len(dirs))]
		name := fmt.Sprintf("%s%s-%d", dir, strings.Repeat("n", rng.IntN(20)), i)
		e := ManifestEntry{ID: id, Mtime: mtime, Mode: os0(rng), Path: name, LinkTarget: -1}
		switch rng.IntN(6) {
		case 0:
			e.Type = intencoding.EntryTypeDir
			dirs = append(dirs, name+"/")
		case 1:
			e.Type = intencoding.EntryTypeSymlink
			e.LinkPath = strings.Repeat("../t", rng.IntN(30))
		case 2:
			if id > 1 {
				e.Type = intencoding.EntryTypeHard
				e.LinkTarget = rng.Int64N(int64(id-1)) + 1
				break
			}
			fallthrough
		default:
			if rng.IntN(2) == 0 {
				e.Type = intencoding.EntryTypeFile
			}
			e.Size = rng.Int64N(1 << uint(rng.IntN(40)+1))
			if rng.IntN(4) == 0 {
				e.PageCache = make([]byte, 1+rng.IntN(64))
				for j := range e.PageCache {
					e.PageCache[j] = byte(rng.Uint32())
				}
			}
		}
		m.Entries = append(m.Entries, e)
	}
	return m
}

func os0(rng *rand.Rand) os.FileMode { return os.FileMode(rng.Uint32N(0o10000)) }

// streamManifest writes m's header and then entries, in the order given,
// through a manifestWriter with limit, and returns what reached w and the
// first error.
func streamManifest(m *Manifest, entries []ManifestEntry, limit int64) ([]byte, error) {
	var buf bytes.Buffer
	mw := newManifestWriter(&buf, limit)
	if err := mw.header(m); err != nil {
		return buf.Bytes(), err
	}
	for _, e := range entries {
		if err := mw.entry(e); err != nil {
			return buf.Bytes(), err
		}
	}
	return buf.Bytes(), nil
}

// FuzzManifestWriterMatchesOracle checks the streaming FM/1 writer against
// an independent whole-manifest encoder. Entries in increasing ID order
// stream to exactly the oracle's bytes, as does marshalManifest. Shuffled
// or repeated IDs fail at the first entry whose ID does not increase, with
// only the lines before it written. Under a byte limit the writer fails
// with errManifestTooLarge exactly when the oracle's bytes exceed it, and
// writes only whole lines that fit.
func FuzzManifestWriterMatchesOracle(f *testing.F) {
	f.Add(uint64(1), uint16(0), uint8(0), uint32(0))
	f.Add(uint64(2), uint16(40), uint8(0), uint32(0))
	f.Add(uint64(3), uint16(300), uint8(1), uint32(0))
	f.Add(uint64(4), uint16(300), uint8(2), uint32(2000))
	f.Add(uint64(5), uint16(80), uint8(3), uint32(100))
	f.Add(uint64(6), uint16(5), uint8(0), uint32(1))
	f.Fuzz(func(t *testing.T, seed uint64, n uint16, disorder uint8, limit uint32) {
		rng := rand.New(rand.NewPCG(seed, 0x5eed))
		m := genStreamManifest(rng, int(n%600))
		want, err := oracleMarshalManifest(m)
		if err != nil {
			t.Fatalf("oracle: %v", err)
		}
		got, err := marshalManifest(m)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("marshalManifest differs from the oracle (err %v):\n got %q\nwant %q", err, got, want)
		}

		entries := append([]ManifestEntry(nil), m.Entries...)
		// badAt is the index of the first entry whose ID does not
		// increase, -1 for none.
		badAt := -1
		switch disorder % 4 {
		case 1: // a duplicate ID
			if len(entries) > 0 {
				i := rng.IntN(len(entries))
				dup := entries[i]
				dup.Path += "-dup"
				entries = append(entries[:i+1], append([]ManifestEntry{dup}, entries[i+1:]...)...)
			}
		case 2: // two entries swapped
			if len(entries) > 1 {
				i := rng.IntN(len(entries) - 1)
				entries[i], entries[i+1] = entries[i+1], entries[i]
			}
		case 3: // an entry with the root's ID
			if len(entries) > 0 {
				entries[rng.IntN(len(entries))].ID = intencoding.RootFileID
			}
		}
		prev := intencoding.RootFileID
		for i, e := range entries {
			if e.ID <= prev {
				badAt = i
				break
			}
			prev = e.ID
		}

		streamed, err := streamManifest(m, entries, 0)
		if badAt < 0 {
			if err != nil || !bytes.Equal(streamed, want) {
				t.Fatalf("streamed manifest differs from the oracle (err %v):\n got %q\nwant %q", err, streamed, want)
			}
		} else {
			if err == nil || !strings.Contains(err.Error(), "manifest id") {
				t.Fatalf("entry %d with ID %d after %d: want an ID order error, got %v", badAt, entries[badAt].ID, prev, err)
			}
			wantPrefix, _ := oracleMarshalManifest(&Manifest{
				TransferID: m.TransferID, Root: m.Root, Mode: m.Mode, LinkMbps: m.LinkMbps,
				Concurrency: m.Concurrency, DeadlineMS: m.DeadlineMS, rootEntry: m.rootEntry,
				Entries: entries[:badAt],
			})
			if !bytes.Equal(streamed, wantPrefix) {
				t.Fatalf("an ID order error at entry %d left %q written, want %q", badAt, streamed, wantPrefix)
			}
		}

		if badAt >= 0 {
			return
		}
		// A manifest exactly at the limit fits; one byte less does not.
		if _, err := streamManifest(m, m.Entries, int64(len(want))); err != nil {
			t.Fatalf("%d byte manifest at a %d byte limit: %v", len(want), len(want), err)
		}
		if _, err := streamManifest(m, m.Entries, int64(len(want)-1)); !errors.Is(err, errManifestTooLarge) {
			t.Fatalf("%d byte manifest under a %d byte limit: got %v", len(want), len(want)-1, err)
		}
		if limit == 0 {
			return
		}
		lim := int64(limit) % int64(len(want)+64)
		if lim == 0 {
			lim = 1
		}
		streamed, err = streamManifest(m, m.Entries, lim)
		over := int64(len(want)) > lim
		if over != errors.Is(err, errManifestTooLarge) || (!over && err != nil) {
			t.Fatalf("%d byte manifest under a %d byte limit: got %v", len(want), lim, err)
		}
		if int64(len(streamed)) > lim && over {
			t.Fatalf("writer wrote %d bytes past its %d byte limit", len(streamed), lim)
		}
		if !bytes.HasPrefix(want, streamed) || (len(streamed) > 0 && streamed[len(streamed)-1] != '\n') {
			t.Fatalf("writer under a limit wrote %q, not whole lines of %q", streamed, want)
		}
	})
}
