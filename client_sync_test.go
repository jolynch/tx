package tx

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"filippo.io/age"
	intencoding "github.com/jolynch/tx/internal/filexfer/encoding"
)

// span is when a walk ran.
type span struct{ start, end time.Time }

// overlap is how long a and b ran together.
func (a span) overlap(b span) time.Duration {
	lo, hi := a.start, a.end
	if b.start.After(lo) {
		lo = b.start
	}
	if b.end.Before(hi) {
		hi = b.end
	}
	return max(hi.Sub(lo), 0)
}

// A streamed SYNC over a Noise session, whose writer batches records, must
// send its command line before its body, so the server's walk of its
// source starts before the client's walk of its destination yields its
// first entry, and the two walks run together.
func TestSyncManifestOldEntriesOverlapsWalksOverNoise(t *testing.T) {
	root := t.TempDir()
	for i := range 40 {
		p := filepath.Join(root, fmt.Sprintf("d%d/f%d", i%4, i))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(p), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	var mu sync.Mutex
	var server span
	slowWalk := func(dir string, fn func(intencoding.WalkResult) error) error {
		start := time.Now()
		defer func() {
			mu.Lock()
			server = span{start, time.Now()}
			mu.Unlock()
		}()
		return intencoding.WalkManifestEntries(dir, func(r intencoding.WalkResult) error {
			time.Sleep(3 * time.Millisecond)
			return fn(r)
		})
	}
	id, err := age.GenerateX25519Identity()
	if err != nil {
		t.Fatal(err)
	}
	s := startSyncTestServer(t, root, slowWalk, id)
	c := s.client(t, true)

	const entries = 100
	var client span
	startedFirst := false
	resp, err := c.SyncManifest(syncTestCtx(t), syncRequest(syncOldHeader(), func(yield func(ManifestEntry) error) error {
		client.start = time.Now()
		defer func() { client.end = time.Now() }()
		// The server has the command line once it is flushed; nothing
		// of the body has to arrive first.
		deadline := time.Now().Add(3 * time.Second)
		for s.started.Load() == 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		startedFirst = s.started.Load() > 0
		for i := range entries {
			time.Sleep(2 * time.Millisecond)
			if err := yield(ManifestEntry{Type: intencoding.EntryTypeFile, ID: uint64(i + 1), Mode: 0o644, Path: fmt.Sprintf("old/%d", i), LinkTarget: -1}); err != nil {
				return err
			}
		}
		return nil
	}))
	if err != nil {
		t.Fatalf("SyncManifest: %v", err)
	}
	if !startedFirst {
		t.Fatal("the server's walk had not started 3s after the SYNC command line was written, before any body entry")
	}
	if got := len(resp.RemovedPaths); got != entries {
		t.Fatalf("SYNC removed %d paths, want the %d old entries", got, entries)
	}
	if got := len(resp.OldManifest.Entries); got != entries {
		t.Fatalf("response carries %d old entries, want %d", got, entries)
	}
	mu.Lock()
	srv := server
	mu.Unlock()
	shorter := min(client.end.Sub(client.start), srv.end.Sub(srv.start))
	if ov := client.overlap(srv); ov < shorter/2 {
		t.Fatalf("client walk %v and server walk %v overlap %v, want at least half of %v",
			client.end.Sub(client.start), srv.end.Sub(srv.start), ov, shorter)
	}
}
