package filexfercli

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jolynch/tx"
	"github.com/jolynch/tx/internal/filexfer/encoding"
	intftcp "github.com/jolynch/tx/internal/filexfer/ftcp"
	"github.com/jolynch/tx/internal/filexfer/store"
)

// startCLISyncServer serves src over loopback through walk (nil walks the
// filesystem). requireAuth refuses plaintext, so every request runs over
// a Noise session.
func startCLISyncServer(t *testing.T, src string, walk encoding.Walker, requireAuth bool) string {
	t.Helper()
	st := store.NewStore()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deps := intftcp.NewRuntimeDeps(st, intftcp.WithRoot(src))
	if walk != nil {
		deps = intftcp.NewRuntimeDeps(st, intftcp.WithRoot(src), intftcp.WithWalker(walk))
	}
	served := make(chan error, 1)
	go func() {
		served <- intftcp.Serve(ln, intftcp.ServerOptions{Deps: deps, KeepAliveTimeout: time.Minute, RequireAuth: requireAuth})
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		if err := <-served; err != nil {
			t.Error(err)
		}
		st.Close()
	})
	return ln.Addr().String()
}

// copyForSync copies the server's tree to dst and saves the server
// manifest a later sync's prior manifest takes its header from, as a
// copy's TXFER would.
func copyForSync(t *testing.T, addr, src, dst string, extra ...string) {
	t.Helper()
	args := append([]string{"copy", "-y", "--skip-fsync", "--progress=false", "--concurrency=2"}, extra...)
	args = append(args, "tx://"+addr+"/", dst)
	var stdout, stderr bytes.Buffer
	if code := RunCLI(args, &stdout, &stderr); code != 0 {
		t.Fatalf("copy exit %d:\n%s", code, stderr.String())
	}
	if got, want := treeState(t, dst), treeState(t, src); !reflect.DeepEqual(got, want) {
		t.Fatalf("copy left %v, want %v", got, want)
	}
	ps, err := newTxState(dst)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(ps.StateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := tx.SaveManifest(ps.ServerManifestPath, &tx.Manifest{
		TransferID: "copied", Root: src, Mode: tx.LoadStrategyFast, LinkMbps: 1000, Concurrency: 2,
	}); err != nil {
		t.Fatal(err)
	}
}

// startedWalk is the filesystem walk slowed by a fixed wait per entry,
// counting the walks that have started and recording when each ran.
type startedWalk struct {
	timedWalk
	started atomic.Int64
}

func (w *startedWalk) walk(root string, fn func(encoding.WalkResult) error) error {
	w.started.Add(1)
	return w.timedWalk.walk(root, fn)
}

// waitingWalk is a slowed destination walk that, before yielding its
// first entry, waits for the server to start the walk of the same round:
// its nth walk waits for the server's walk number base+n. It counts the
// walks whose first entry the server's walk did not precede.
type waitingWalk struct {
	timedWalk
	server *startedWalk
	base   int64
	walks  atomic.Int64
	late   atomic.Int64
}

func (w *waitingWalk) walk(root string, fn func(encoding.WalkResult) error) error {
	want := w.base + w.walks.Add(1)
	first := true
	return w.timedWalk.walk(root, func(r encoding.WalkResult) error {
		if first {
			first = false
			deadline := time.Now().Add(3 * time.Second)
			for w.server.started.Load() < want && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if w.server.started.Load() < want {
				w.late.Add(1)
			}
		}
		return fn(r)
	})
}

// TestRunSyncOverlapsWalksOverNoise syncs over Noise sessions, which
// batch records, with both walks slowed. The SYNC command line must reach
// the server before the body does, so in every round the server's walk
// starts before the client's walk yields its first entry, and the two
// walks run together. The destination must end up equal to the source.
func TestRunSyncOverlapsWalksOverNoise(t *testing.T) {
	src := t.TempDir()
	for d := range 3 {
		for f := range 8 {
			writeLocalTestFile(t, filepath.Join(src, fmt.Sprintf("d%d/sub/f%d.txt", d, f)), []byte(fmt.Sprintf("file %d/%d", d, f)))
		}
	}
	server := &startedWalk{timedWalk: timedWalk{perEntry: 3 * time.Millisecond}}
	addr := startCLISyncServer(t, src, server.walk, true)
	dst := filepath.Join(t.TempDir(), "dst")
	copyForSync(t, addr, src, dst, "--encrypt=aes")

	client := &waitingWalk{timedWalk: timedWalk{perEntry: 3 * time.Millisecond}, server: server, base: server.started.Load()}
	writeLocalTestFile(t, filepath.Join(src, "d1/sub/new.txt"), []byte("new"))
	writeLocalTestFile(t, filepath.Join(src, "d2/sub/f3.txt"), []byte("changed, and longer"))
	if err := os.Remove(filepath.Join(src, "d0/sub/f5.txt")); err != nil {
		t.Fatal(err)
	}
	server.take()
	var stderr bytes.Buffer
	code := runSync(addr, syncArgs{
		sourceDir: "/", targetDir: dst, noSync: true, yes: true,
		probeBytes: defaultCLIProbeBytes, walk: client.walk,
		auth: clientAuth{encMode: "aes"},
	}, io.Discard, &stderr)
	if code != 0 {
		t.Fatalf("runSync exit %d:\n%s", code, stderr.String())
	}
	if got, want := treeState(t, dst), treeState(t, src); !reflect.DeepEqual(got, want) {
		t.Fatalf("sync left %v, want %v\n%s", got, want, stderr.String())
	}
	if n := client.late.Load(); n != 0 {
		t.Fatalf("in %d round(s) the server's walk had not started when the client's walk yielded its first entry:\n%s", n, stderr.String())
	}
	cs, ss := client.take(), server.take()
	if len(cs) < 2 || len(cs) != len(ss) {
		t.Fatalf("%d client walks and %d server walks, want one of each per round and at least two rounds:\n%s", len(cs), len(ss), stderr.String())
	}
	for i := range cs {
		lo, hi := cs[i][0], cs[i][1]
		if ss[i][0].After(lo) {
			lo = ss[i][0]
		}
		if ss[i][1].Before(hi) {
			hi = ss[i][1]
		}
		shorter := min(cs[i][1].Sub(cs[i][0]), ss[i][1].Sub(ss[i][0]))
		if overlap := hi.Sub(lo); overlap < shorter/2 {
			t.Fatalf("round %d: client walk %v and server walk %v overlap %v, want at least half of %v",
				i, cs[i][1].Sub(cs[i][0]), ss[i][1].Sub(ss[i][0]), overlap, shorter)
		}
	}
}

// TestRunSyncRemovesNestedTreesInOneRound removes nested trees from the
// source whose names sort around their parents ("a", "a-b", "a.b", "a/b"),
// a deep chain, a symlink to a directory, and a destination-only file
// inside a removed directory. The server lists removals in no set order,
// so the first round must still remove each directory's entries before
// the directory, leaving the destination equal to the source without a
// second round; a later sync finds nothing to do.
func TestRunSyncRemovesNestedTreesInOneRound(t *testing.T) {
	src := t.TempDir()
	keep := []string{"keep/a", "keep/z.txt", "b/x"}
	gone := []string{
		"a/f", "a/b/f", "a/b/c/d/e/f/g/h/deep.txt", "a/b-c/f", "a/b.c/f", "a/b/c-d/f",
		"a-b/f", "a-b/a/f", "a.b/f", "a.b/a.b/f", "a0/f", "a/b/a", "a/a/a/a",
		"zz/yy/xx/f",
	}
	for _, p := range append(append([]string(nil), keep...), gone...) {
		writeLocalTestFile(t, filepath.Join(src, p), []byte(p))
	}
	for _, d := range []string{"a/empty", "a-b/empty/empty", "a.b/c"} {
		if err := os.MkdirAll(filepath.Join(src, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for link, target := range map[string]string{"a/ln": "b", "ln-a": "a/b", "a-b/ln": "../a"} {
		if err := os.Symlink(target, filepath.Join(src, link)); err != nil {
			t.Fatal(err)
		}
	}
	addr := startCLISyncServer(t, src, nil, false)
	dst := filepath.Join(t.TempDir(), "dst")
	copyForSync(t, addr, src, dst)

	for _, p := range []string{"a", "a-b", "a.b", "a0", "ln-a", "zz"} {
		if err := os.RemoveAll(filepath.Join(src, p)); err != nil {
			t.Fatal(err)
		}
	}
	writeLocalTestFile(t, filepath.Join(dst, "a/b/c/only-here.txt"), []byte("stale"))

	syncOnce := func() string {
		t.Helper()
		var stderr bytes.Buffer
		code := runSync(addr, syncArgs{
			sourceDir: "/", targetDir: dst, noSync: true, yes: true, probeBytes: defaultCLIProbeBytes,
		}, io.Discard, &stderr)
		out := stderr.String()
		if code != 0 {
			t.Fatalf("runSync exit %d:\n%s", code, out)
		}
		if got, want := treeState(t, dst), treeState(t, src); !reflect.DeepEqual(got, want) {
			t.Fatalf("sync left %v, want %v\n%s", got, want, out)
		}
		if strings.Contains(out, "sync: rm ") {
			t.Fatalf("sync failed to remove paths:\n%s", out)
		}
		return out
	}
	out := syncOnce()
	if !regexp.MustCompile(`sync-delta\[0\]:.* rm\[ *[1-9]`).MatchString(out) {
		t.Fatalf("first round removed nothing:\n%s", out)
	}
	if strings.Contains(out, "sync-delta[1]") {
		t.Fatalf("sync took more than one round to converge:\n%s", out)
	}
	if out := syncOnce(); !strings.Contains(out, "converged, nothing to do") || strings.Contains(out, "sync-delta[1]") {
		t.Fatalf("a second sync did not converge at once:\n%s", out)
	}
}

// timedWalk is the filesystem walk slowed by a fixed wait per entry, as
// a walk of cold metadata is, recording when each walk ran.
type timedWalk struct {
	perEntry time.Duration
	mu       sync.Mutex
	spans    [][2]time.Time
}

func (w *timedWalk) walk(root string, fn func(encoding.WalkResult) error) error {
	start := time.Now()
	defer func() {
		w.mu.Lock()
		w.spans = append(w.spans, [2]time.Time{start, time.Now()})
		w.mu.Unlock()
	}()
	return encoding.WalkManifestEntries(root, func(r encoding.WalkResult) error {
		time.Sleep(w.perEntry)
		return fn(r)
	})
}

// take returns the spans recorded since the last take.
func (w *timedWalk) take() [][2]time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := w.spans
	w.spans = nil
	return out
}

// treeState lists every entry under root with its type, mode, and
// content, for comparing two trees.
func treeState(t *testing.T, root string) map[string]string {
	t.Helper()
	out := map[string]string{}
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, p)
		if rel == "." {
			return nil
		}
		if d.IsDir() && d.Name() == ".tx" {
			return filepath.SkipDir
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		desc := info.Mode().String()
		switch {
		case info.Mode().IsRegular():
			b, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			desc += " " + string(b)
		case info.Mode()&os.ModeSymlink != 0:
			target, err := os.Readlink(p)
			if err != nil {
				return err
			}
			desc += " -> " + target
		}
		out[rel] = desc
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// TestRunSyncOverlapsWalksOnNestedTree copies a nested tree over a real
// server, changes the source and destination, and syncs with both walks
// slowed. In every SYNC round the client's walk of its destination must
// run alongside the server's walk of its source, and the destination must
// end up equal to the source. Later syncs, converged and not, must work
// the same way.
func TestRunSyncOverlapsWalksOnNestedTree(t *testing.T) {
	src := t.TempDir()
	for d := range 4 {
		for f := range 6 {
			writeLocalTestFile(t, filepath.Join(src, fmt.Sprintf("d%d/sub%d/f%d.txt", d, d%2, f)), []byte(fmt.Sprintf("file %d/%d", d, f)))
		}
	}
	if err := os.Symlink("d0/sub0/f0.txt", filepath.Join(src, "link")); err != nil {
		t.Fatal(err)
	}
	server := &timedWalk{perEntry: 4 * time.Millisecond}
	client := &timedWalk{perEntry: 4 * time.Millisecond}
	st := store.NewStore()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() {
		served <- intftcp.Serve(ln, intftcp.ServerOptions{
			Deps:             intftcp.NewRuntimeDeps(st, intftcp.WithRoot(src), intftcp.WithWalker(server.walk)),
			KeepAliveTimeout: time.Minute,
		})
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		if err := <-served; err != nil {
			t.Error(err)
		}
		st.Close()
	})
	dst := filepath.Join(t.TempDir(), "dst")
	var stdout, stderr bytes.Buffer
	if code := RunCLI([]string{"copy", "-y", "--skip-fsync", "--progress=false", "--concurrency=2", "tx://" + ln.Addr().String() + "/", dst}, &stdout, &stderr); code != 0 {
		t.Fatalf("copy exit %d:\n%s", code, stderr.String())
	}
	if got, want := treeState(t, dst), treeState(t, src); !reflect.DeepEqual(got, want) {
		t.Fatalf("copy left %v, want %v", got, want)
	}

	// A finished copy removes its state, and a sync without a saved server
	// manifest has no transfer ID for its prior manifest's header, so save
	// one as a copy's TXFER would.
	ps, err := newTxState(dst)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(ps.StateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := tx.SaveManifest(ps.ServerManifestPath, &tx.Manifest{
		TransferID: "copied", Root: src, Mode: tx.LoadStrategyFast, LinkMbps: 1000, Concurrency: 2,
	}); err != nil {
		t.Fatal(err)
	}

	syncOnce := func(t *testing.T) string {
		t.Helper()
		server.take()
		client.take()
		var stderr bytes.Buffer
		code := runSync(ln.Addr().String(), syncArgs{
			sourceDir: "/", targetDir: dst, noSync: true, yes: true,
			probeBytes: defaultCLIProbeBytes, walk: client.walk,
		}, io.Discard, &stderr)
		if code != 0 {
			t.Fatalf("runSync exit %d:\n%s", code, stderr.String())
		}
		if got, want := treeState(t, dst), treeState(t, src); !reflect.DeepEqual(got, want) {
			t.Fatalf("sync left %v, want %v\n%s", got, want, stderr.String())
		}
		cs, ss := client.take(), server.take()
		if len(cs) == 0 || len(cs) != len(ss) {
			t.Fatalf("%d client walks and %d server walks, want one of each per round:\n%s", len(cs), len(ss), stderr.String())
		}
		for i := range cs {
			lo, hi := cs[i][0], cs[i][1]
			if ss[i][0].After(lo) {
				lo = ss[i][0]
			}
			if ss[i][1].Before(hi) {
				hi = ss[i][1]
			}
			shorter := min(cs[i][1].Sub(cs[i][0]), ss[i][1].Sub(ss[i][0]))
			if overlap := hi.Sub(lo); overlap < shorter/2 {
				t.Fatalf("round %d: client walk %v and server walk %v overlap %v, want at least half of %v",
					i, cs[i][1].Sub(cs[i][0]), ss[i][1].Sub(ss[i][0]), overlap, shorter)
			}
		}
		return stderr.String()
	}

	// New files in a new nested directory and an old one, two files that
	// changed, two the source removed, and one only the destination has.
	writeLocalTestFile(t, filepath.Join(src, "d9/deep/er/new.txt"), []byte("new"))
	writeLocalTestFile(t, filepath.Join(src, "d1/sub1/f9.txt"), []byte("new too"))
	writeLocalTestFile(t, filepath.Join(src, "d2/sub0/f1.txt"), []byte("changed, and longer"))
	writeLocalTestFile(t, filepath.Join(src, "d3/sub1/f2.txt"), []byte("changed, and longer too"))
	for _, p := range []string{"d0/sub0/f5.txt", "d1/sub1/f4.txt"} {
		if err := os.Remove(filepath.Join(src, p)); err != nil {
			t.Fatal(err)
		}
	}
	writeLocalTestFile(t, filepath.Join(dst, "d0/only-here.txt"), []byte("stale"))
	out := syncOnce(t)
	if newFiles, stale := syncDeltaCounts(t, out); newFiles != "5" || stale != "5" {
		t.Fatalf("first sync delta new=%s stale=%s, want new=5 stale=5 (two files and three directories whose entries changed):\n%s", newFiles, stale, out)
	}
	if !regexp.MustCompile(`sync-delta\[0\]:.* rm\[ *3\]`).MatchString(out) {
		t.Fatalf("first sync did not remove 3 paths:\n%s", out)
	}

	out = syncOnce(t)
	if !strings.Contains(out, "converged, nothing to do") {
		t.Fatalf("second sync did not converge at once:\n%s", out)
	}

	writeLocalTestFile(t, filepath.Join(src, "d9/deep/later.txt"), []byte("later"))
	if err := os.RemoveAll(filepath.Join(src, "d3")); err != nil {
		t.Fatal(err)
	}
	syncOnce(t)
}

// hookWalk is the filesystem walk, counting its walks and running before,
// when set, with the walk's number ahead of each walk.
type hookWalk struct {
	calls  atomic.Int64
	before func(n int64)
}

func (w *hookWalk) walk(root string, fn func(encoding.WalkResult) error) error {
	n := w.calls.Add(1)
	if w.before != nil {
		w.before(n)
	}
	return encoding.WalkManifestEntries(root, fn)
}

// writeSyncVerifyTree writes a small source tree: four files under d/, one
// at the root, and a symlink.
func writeSyncVerifyTree(t *testing.T, src string) {
	t.Helper()
	for i := range 4 {
		writeLocalTestFile(t, filepath.Join(src, fmt.Sprintf("d/f%d.txt", i)), []byte(fmt.Sprintf("file %d", i)))
	}
	writeLocalTestFile(t, filepath.Join(src, "top.txt"), []byte("top"))
	if err := os.Symlink("top.txt", filepath.Join(src, "link")); err != nil {
		t.Fatal(err)
	}
}

// TestRunSyncOutcome checks what runSync records in its outcome: no
// liveMatch when round 0 converges on a supplied prior manifest; only
// notConverged when the rounds repeat or run out; the converging round's
// manifest when the source changes again between rounds, or a file is
// marked changed while being sent with its entry unchanged; only declined
// when the user answers no; and the converging round's manifest when a
// round converges on a walk after a round that downloaded.
func TestRunSyncOutcome(t *testing.T) {
	newEnv := func(t *testing.T, server *hookWalk) (src, dst, addr string) {
		src = t.TempDir()
		writeSyncVerifyTree(t, src)
		var walk encoding.Walker
		if server != nil {
			walk = server.walk
		}
		addr = startCLISyncServer(t, src, walk, false)
		dst = filepath.Join(t.TempDir(), "dst")
		copyForSync(t, addr, src, dst, "--verify=none")
		return src, dst, addr
	}
	run := func(addr, dst string, prior *tx.Manifest, walks *hookWalk, yes bool) (int, *syncOutcome, string) {
		outcome := &syncOutcome{}
		var stderr bytes.Buffer
		code := runSync(addr, syncArgs{
			sourceDir: "/", targetDir: dst, noSync: true, yes: yes,
			probeBytes: defaultCLIProbeBytes, walk: walks.walk,
			initialOldManifest: prior, logPrefix: "copy-converge", outcome: outcome,
		}, io.Discard, &stderr)
		return code, outcome, stderr.String()
	}

	t.Run("saved", func(t *testing.T) {
		_, dst, addr := newEnv(t, nil)
		prior, err := scanLocalDir(dst, &tx.Manifest{TransferID: "copied", Root: "/", Mode: tx.LoadStrategyFast, LinkMbps: 1000, Concurrency: 2})
		if err != nil {
			t.Fatal(err)
		}
		walks := &hookWalk{}
		code, outcome, stderr := run(addr, dst, prior, walks, true)
		if code != 0 || !strings.Contains(stderr, "converged, nothing to do") {
			t.Fatalf("runSync exit %d:\n%s", code, stderr)
		}
		if n := walks.calls.Load(); n != 0 {
			t.Fatalf("runSync walked the destination %d times, want 0:\n%s", n, stderr)
		}
		if *outcome != (syncOutcome{}) {
			t.Fatalf("outcome = %+v after converging on a supplied manifest, want zero", *outcome)
		}
	})

	// In "repeat" the destination cannot keep top.txt's mode: it resets
	// before every walk, so round 1 finds round 0's differences against an
	// unchanged source entry. In "source-changes" top.txt changes on the
	// source before every walk, so no round repeats the last one and the
	// rounds run out.
	for _, tc := range []struct {
		name          string
		sourceChanges bool
		wantMsg       string
		rounds        int64
	}{
		{name: "repeat", wantMsg: "round 1 found the same 1 differences as round 0; stopping", rounds: 2},
		{name: "source-changes", sourceChanges: true, wantMsg: "has not converged after 3 sync rounds", rounds: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := &hookWalk{}
			src, dst, addr := newEnv(t, server)
			walks := &hookWalk{}
			if tc.sourceChanges {
				server.before = func(n int64) {
					if err := os.WriteFile(filepath.Join(src, "top.txt"), []byte(strings.Repeat("y", int(n))), 0o644); err != nil {
						t.Error(err)
					}
				}
			} else {
				walks.before = func(int64) {
					if err := os.Chmod(filepath.Join(dst, "top.txt"), 0o600); err != nil {
						t.Error(err)
					}
				}
			}
			code, outcome, stderr := run(addr, dst, nil, walks, true)
			if code != 1 || !strings.Contains(stderr, tc.wantMsg) {
				t.Fatalf("runSync exit %d, want 1 with %q:\n%s", code, tc.wantMsg, stderr)
			}
			if n := walks.calls.Load(); n != tc.rounds {
				t.Fatalf("runSync ran %d rounds, want %d:\n%s", n, tc.rounds, stderr)
			}
			if want := (syncOutcome{notConverged: true}); *outcome != want {
				t.Fatalf("outcome = %+v, want %+v", *outcome, want)
			}
		})
	}

	// A file that changes on the source again after round 0 fetched it, as
	// one that changed while being sent does, shows up in round 1 with new
	// attributes. That is progress, not a repeat: round 1 fetches it again
	// and round 2 converges.
	t.Run("source-changes-once", func(t *testing.T) {
		server := &hookWalk{}
		src, dst, addr := newEnv(t, server)
		top := filepath.Join(src, "top.txt")
		writeLocalTestFile(t, top, []byte("changed once"))
		base := server.calls.Load()
		server.before = func(n int64) {
			if n != base+2 {
				return
			}
			if err := os.WriteFile(top, []byte("changed twice, and longer"), 0o644); err != nil {
				t.Error(err)
			}
		}
		walks := &hookWalk{}
		code, outcome, stderr := run(addr, dst, nil, walks, true)
		if code != 0 {
			t.Fatalf("runSync exit %d, want 0:\n%s", code, stderr)
		}
		if n := walks.calls.Load(); n != 3 {
			t.Fatalf("runSync ran %d rounds, want 3:\n%s", n, stderr)
		}
		for _, round := range []string{"0", "1"} {
			if !regexp.MustCompile(`sync-delta\[` + round + `\]: new\[ *0 \(0 B\)\] stale\[ *1 `).MatchString(stderr) {
				t.Fatalf("round %s did not find top.txt stale:\n%s", round, stderr)
			}
		}
		if outcome.notConverged || outcome.declined || outcome.liveMatch == nil {
			t.Fatalf("outcome = %+v, want only liveMatch:\n%s", *outcome, stderr)
		}
		if got, want := treeState(t, dst), treeState(t, src); !reflect.DeepEqual(got, want) {
			t.Fatalf("sync left %v, want %v\n%s", got, want, stderr)
		}
	})

	// A file the server reports changed while being sent can keep its
	// manifest entry, as after a chown, which moves only its ctime. Round 1
	// then finds round 0's differences exactly, but the mark is progress:
	// round 1 fetches the file again and round 2 converges.
	t.Run("marked-while-sent", func(t *testing.T) {
		payload := []byte("hello")
		entry := buildTestManifestEntry(1, int64(len(payload)), 100, 0o644, "a.txt")
		var sends atomic.Int64
		srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
			switch req.Verb {
			case intftcp.VerbPROBE:
				return writeCLIProbeResponse(req, out)
			case intftcp.VerbSYNC:
				return writeSyncResponse(out, fmt.Sprintf("txsync-marked-%d", sends.Load()), []string{entry}, nil)
			case intftcp.VerbSEND:
				// Only the first send reports a change; its metadata matches
				// the manifest entry either way.
				meta := &tx.FileTrailerMetadata{Size: int64(len(payload)), MtimeNS: 100, Mode: "0644", Changed: sends.Add(1) == 1}
				_, err := io.WriteString(out, buildCLIFrameWithMetadata(1, payload, 0, meta))
				return err
			case intftcp.VerbACK:
				_, err := io.WriteString(out, "OK\r\n")
				return err
			default:
				return fmt.Errorf("unexpected verb: %v", req.Verb)
			}
		})
		defer srv.Close()
		dst := filepath.Join(t.TempDir(), "dst")
		writeLocalTestFile(t, filepath.Join(dst, "a.txt"), []byte("stale"))
		ps, err := newTxState(dst)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(ps.StateDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := tx.SaveManifest(ps.ServerManifestPath, &tx.Manifest{
			TransferID: "copied", Root: "/remote", Mode: tx.LoadStrategyFast, LinkMbps: 1000, Concurrency: 1,
		}); err != nil {
			t.Fatal(err)
		}

		walks := &hookWalk{}
		outcome := &syncOutcome{}
		var stderrBuf bytes.Buffer
		code := runSync(srv.URL, syncArgs{
			sourceDir: "/remote", targetDir: dst, noSync: true, yes: true,
			probeBytes: defaultCLIProbeBytes, walk: walks.walk, outcome: outcome,
		}, io.Discard, &stderrBuf)
		stderr := stderrBuf.String()
		if code != 0 || strings.Contains(stderr, "stopping") {
			t.Fatalf("runSync exit %d, want 0 without stopping:\n%s", code, stderr)
		}
		if n := sends.Load(); n != 2 {
			t.Fatalf("runSync sent a.txt %d times, want 2:\n%s", n, stderr)
		}
		if n := walks.calls.Load(); n != 3 {
			t.Fatalf("runSync ran %d rounds, want 3:\n%s", n, stderr)
		}
		for _, round := range []string{"0", "1"} {
			if !regexp.MustCompile(`sync-delta\[` + round + `\]: new\[ *0 \(0 B\)\] stale\[ *1 `).MatchString(stderr) {
				t.Fatalf("round %s did not find a.txt stale:\n%s", round, stderr)
			}
		}
		if !strings.Contains(stderr, "1 file changed on the source while being sent") {
			t.Fatalf("round 0 did not mark a.txt:\n%s", stderr)
		}
		if outcome.notConverged || outcome.declined || outcome.liveMatch == nil {
			t.Fatalf("outcome = %+v, want only liveMatch:\n%s", *outcome, stderr)
		}
		info, err := os.Stat(filepath.Join(dst, "a.txt"))
		if err != nil {
			t.Fatal(err)
		}
		if got, err := os.ReadFile(filepath.Join(dst, "a.txt")); err != nil || !bytes.Equal(got, payload) || info.ModTime().UnixNano() != 100 {
			t.Fatalf("a.txt = %q mtime %d (%v), want %q mtime 100", got, info.ModTime().UnixNano(), err, payload)
		}
	})

	t.Run("declined", func(t *testing.T) {
		src, dst, addr := newEnv(t, nil)
		writeLocalTestFile(t, filepath.Join(src, "d/new.txt"), []byte("new"))
		withSyncPromptTestInput(t, "n\n", true)
		code, outcome, stderr := run(addr, dst, nil, &hookWalk{}, false)
		if code != 0 || !strings.Contains(stderr, "aborted") {
			t.Fatalf("runSync exit %d, want 0 after aborting:\n%s", code, stderr)
		}
		if want := (syncOutcome{declined: true}); *outcome != want {
			t.Fatalf("outcome = %+v, want %+v", *outcome, want)
		}
		if _, err := os.Stat(filepath.Join(dst, "d/new.txt")); !os.IsNotExist(err) {
			t.Fatalf("declined sync fetched d/new.txt: %v", err)
		}
	})

	t.Run("live-after-download", func(t *testing.T) {
		src, dst, addr := newEnv(t, nil)
		if err := os.Remove(filepath.Join(src, "d/f3.txt")); err != nil {
			t.Fatal(err)
		}
		writeLocalTestFile(t, filepath.Join(src, "d/f1.txt"), []byte("changed, and longer"))
		walks := &hookWalk{}
		code, outcome, stderr := run(addr, dst, nil, walks, true)
		if code != 0 {
			t.Fatalf("runSync exit %d:\n%s", code, stderr)
		}
		if n := walks.calls.Load(); n != 2 {
			t.Fatalf("runSync walked the destination %d times, want 2:\n%s", n, stderr)
		}
		live := outcome.liveMatch
		if live == nil {
			t.Fatalf("liveMatch is nil after a round converged on its walk:\n%s", stderr)
		}
		ps, err := newTxState(dst)
		if err != nil {
			t.Fatal(err)
		}
		saved, err := tx.LoadManifest(ps.ServerManifestPath)
		if err != nil {
			t.Fatal(err)
		}
		if live.TransferID == "" || live.TransferID == saved.TransferID {
			t.Fatalf("liveMatch transfer %q, want the converging round's, not the downloading round's %q", live.TransferID, saved.TransferID)
		}
		local, err := scanLocalDir(dst, live)
		if err != nil {
			t.Fatal(err)
		}
		if delta := compareManifestEntries(local, live); len(delta.newFiles)+len(delta.staleFiles)+len(delta.removedPaths) != 0 {
			t.Fatalf("destination differs from liveMatch: %+v", delta)
		}
		var paths []string
		for _, e := range live.Entries {
			paths = append(paths, e.Path)
		}
		slices.Sort(paths)
		if want := []string{"d", "d/f0.txt", "d/f1.txt", "d/f2.txt", "link", "top.txt"}; !reflect.DeepEqual(paths, want) {
			t.Fatalf("liveMatch paths %v, want %v", paths, want)
		}
	})
}
