package filexfercli

import (
	"bytes"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jolynch/tx"
	"github.com/jolynch/tx/internal/filexfer/encoding"
	intftcp "github.com/jolynch/tx/internal/filexfer/ftcp"
	"github.com/jolynch/tx/internal/filexfer/store"
	"github.com/jolynch/tx/internal/pagecache"
)

// useDestinationWalk makes w the destination walk for the rest of the test.
func useDestinationWalk(t *testing.T, w *hookWalk) {
	t.Helper()
	prev := destinationWalk
	destinationWalk = w.walk
	t.Cleanup(func() { destinationWalk = prev })
}

// runVerifiedCopy copies the server's tree to dst with extra flags and
// returns the exit code.
func runVerifiedCopy(addr, dst string, stderr io.Writer, extra ...string) int {
	args := append([]string{"copy", "-y", "--skip-fsync", "--progress=false", "--concurrency=2"}, extra...)
	args = append(args, "tx://"+addr+"/", dst)
	return RunCLI(args, io.Discard, stderr)
}

// convergeWatch is a stderr buffer that records how many destination walks
// had started when the closing SYNC reported that it converged.
type convergeWatch struct {
	mu    sync.Mutex
	buf   bytes.Buffer
	walks *hookWalk
	at    int64
}

func (w *convergeWatch) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if bytes.Contains(p, []byte("copy-converge: remote and local converged")) {
		w.at = w.walks.calls.Load()
	}
	return w.buf.Write(p)
}

func (w *convergeWatch) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

// TestRunCLICopyVerifyMetaReusesConvergedWalk copies with --verify meta.
// The closing SYNC must walk the destination while it runs, and
// verify-meta must reuse the round that converged rather than walk the
// destination again, still reporting the right counts.
func TestRunCLICopyVerifyMetaReusesConvergedWalk(t *testing.T) {
	src := t.TempDir()
	writeSyncVerifyTree(t, src)
	addr := startCLISyncServer(t, src, nil, false)
	dst := filepath.Join(t.TempDir(), "dst")
	walks := &hookWalk{}
	useDestinationWalk(t, walks)
	stderr := &convergeWatch{walks: walks}
	if code := runVerifiedCopy(addr, dst, stderr, "--verify=meta"); code != 0 {
		t.Fatalf("copy exit %d:\n%s", code, stderr)
	}
	if n := walks.calls.Load(); n != 1 {
		t.Fatalf("copy walked the destination %d times, want 1:\n%s", n, stderr)
	}
	if stderr.at != 1 {
		t.Fatalf("%d destination walks had started when the closing SYNC converged, want 1 (its own):\n%s", stderr.at, stderr)
	}
	if want := "copy-verify-meta: [ok] total=7 files=5 hardlinks=0 symlinks=1 dirs=1\n"; !strings.Contains(stderr.String(), want) {
		t.Fatalf("stderr lacks %q:\n%s", want, stderr)
	}
	if got, want := treeState(t, dst), treeState(t, src); !reflect.DeepEqual(got, want) {
		t.Fatalf("copy left %v, want %v", got, want)
	}
}

// TestRunCLICopyVerifyMetaRepairsLocalDrift changes the destination after
// the transfer, just before the closing SYNC walks it: a file's mtime and
// another's mode drift, a file disappears, and a stray file appears. The
// closing SYNC must repair all of it, so verification passes and the
// destination equals the source.
func TestRunCLICopyVerifyMetaRepairsLocalDrift(t *testing.T) {
	src := t.TempDir()
	writeSyncVerifyTree(t, src)
	addr := startCLISyncServer(t, src, nil, false)
	dst := filepath.Join(t.TempDir(), "dst")
	walks := &hookWalk{before: func(n int64) {
		if n != 1 {
			return
		}
		old := time.Unix(1_000_000, 0)
		if err := os.Chtimes(filepath.Join(dst, "d/f0.txt"), old, old); err != nil {
			t.Error(err)
		}
		if err := os.Chmod(filepath.Join(dst, "d/f1.txt"), 0o600); err != nil {
			t.Error(err)
		}
		if err := os.Remove(filepath.Join(dst, "d/f2.txt")); err != nil {
			t.Error(err)
		}
		if err := os.WriteFile(filepath.Join(dst, "stray.txt"), []byte("stray"), 0o644); err != nil {
			t.Error(err)
		}
	}}
	useDestinationWalk(t, walks)
	var stderr bytes.Buffer
	if code := runVerifiedCopy(addr, dst, &stderr, "--verify=full"); code != 0 {
		t.Fatalf("copy exit %d:\n%s", code, stderr.String())
	}
	if got, want := treeState(t, dst), treeState(t, src); !reflect.DeepEqual(got, want) {
		t.Fatalf("copy left %v, want %v\n%s", got, want, stderr.String())
	}
	for _, want := range []string{
		"copy-verify-meta: [ok] total=7 files=5 hardlinks=0 symlinks=1 dirs=1\n",
		"copy-verify-data: [ok] files=5/5",
	} {
		if !strings.Contains(stderr.String(), want) {
			t.Fatalf("stderr lacks %q:\n%s", want, stderr.String())
		}
	}
	if !regexp.MustCompile(`sync-delta\[0\]: new\[ *1 .* rm\[ *1\]`).MatchString(stderr.String()) {
		t.Fatalf("closing SYNC's round 0 did not see the drift:\n%s", stderr.String())
	}
	// Round 0 repairs the drift and round 1 converges on its own walk.
	if n := walks.calls.Load(); n != 2 {
		t.Fatalf("copy walked the destination %d times, want 2:\n%s", n, stderr.String())
	}
}

// TestRunCLICopyConvergeWithoutVerifyMetaSendsSavedManifest copies with
// --verify none and --cache-load, which runs the closing SYNC without
// verify-meta. Its round 0 sends the saved manifest, so the copy never
// walks the destination.
func TestRunCLICopyConvergeWithoutVerifyMetaSendsSavedManifest(t *testing.T) {
	src := t.TempDir()
	writeSyncVerifyTree(t, src)
	addr := startCLISyncServer(t, src, nil, false)
	dst := filepath.Join(t.TempDir(), "dst")
	walks := &hookWalk{}
	useDestinationWalk(t, walks)
	var stderr bytes.Buffer
	if code := runVerifiedCopy(addr, dst, &stderr, "--verify=none", "--cache-load=full"); code != 0 {
		t.Fatalf("copy exit %d:\n%s", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "copy-converge: remote and local converged") {
		t.Fatalf("closing SYNC did not converge:\n%s", stderr.String())
	}
	if n := walks.calls.Load(); n != 0 {
		t.Fatalf("copy walked the destination %d times, want 0:\n%s", n, stderr.String())
	}
	if strings.Contains(stderr.String(), "copy-verify-meta") {
		t.Fatalf("copy ran verify-meta under --verify none:\n%s", stderr.String())
	}
}

// TestRunCLICopyVerifyDataUsesConvergedManifest changes the source after
// the transfer and before the closing SYNC, so the manifest the SYNC
// converges on differs from the one the transfer saved, and verifies every
// byte against the server. In "same", the destination already holds the
// change, so round 0 converges and nothing refreshes the saved manifest;
// in "fetched", the SYNC downloads the change first.
func TestRunCLICopyVerifyDataUsesConvergedManifest(t *testing.T) {
	for _, tc := range []struct {
		name      string
		alsoDst   bool
		wantWalks int64
		wantDelta string
	}{
		{name: "same", alsoDst: true, wantWalks: 1, wantDelta: `sync-delta\[0\]: new\[ *0 \(0 B\)\] stale\[ *0 \(0 B\)\] same\[ *6\] rm\[ *0\]`},
		{name: "fetched", alsoDst: false, wantWalks: 2, wantDelta: `sync-delta\[0\]: new\[ *0 \(0 B\)\] stale\[ *2 .* rm\[ *1\]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := t.TempDir()
			writeSyncVerifyTree(t, src)
			dst := filepath.Join(t.TempDir(), "dst")
			changed := make(chan struct{})
			// The server's second walk is the closing SYNC's: change the
			// source (and, in "same", the destination) before it reads.
			server := &hookWalk{before: func(n int64) {
				if n != 2 {
					return
				}
				defer close(changed)
				stamp := time.Unix(1_700_000_000, 0)
				roots := []string{src}
				if tc.alsoDst {
					roots = append(roots, dst)
				}
				for _, root := range roots {
					if err := os.Remove(filepath.Join(root, "d/f3.txt")); err != nil {
						t.Error(err)
					}
					p := filepath.Join(root, "d/f1.txt")
					if err := os.WriteFile(p, []byte("file 1, changed and longer"), 0o644); err != nil {
						t.Error(err)
					}
					for _, q := range []string{p, filepath.Join(root, "d")} {
						if err := os.Chtimes(q, stamp, stamp); err != nil {
							t.Error(err)
						}
					}
				}
			}}
			addr := startCLISyncServer(t, src, server.walk, false)
			// The closing SYNC's destination walk waits for the change.
			walks := &hookWalk{before: func(n int64) {
				if n != 1 {
					return
				}
				select {
				case <-changed:
				case <-time.After(10 * time.Second):
					t.Error("the closing SYNC's destination walk started before the source changed")
				}
			}}
			useDestinationWalk(t, walks)
			var stderr bytes.Buffer
			if code := runVerifiedCopy(addr, dst, &stderr, "--verify=full"); code != 0 {
				t.Fatalf("copy exit %d:\n%s", code, stderr.String())
			}
			if got, want := treeState(t, dst), treeState(t, src); !reflect.DeepEqual(got, want) {
				t.Fatalf("copy left %v, want %v\n%s", got, want, stderr.String())
			}
			if !regexp.MustCompile(tc.wantDelta).MatchString(stderr.String()) {
				t.Fatalf("stderr lacks %q:\n%s", tc.wantDelta, stderr.String())
			}
			for _, want := range []string{
				"copy-verify-meta: [ok] total=6 files=4 hardlinks=0 symlinks=1 dirs=1\n",
				"copy-verify-data: [ok] files=4/4",
			} {
				if !strings.Contains(stderr.String(), want) {
					t.Fatalf("stderr lacks %q:\n%s", want, stderr.String())
				}
			}
			if n := walks.calls.Load(); n != tc.wantWalks {
				t.Fatalf("copy walked the destination %d times, want %d:\n%s", n, tc.wantWalks, stderr.String())
			}
		})
	}
}

// TestRunCLICopyConvergeFailureStillVerifies keeps the closing SYNC from
// converging. In "repeat" the source's top.txt changes mode once, before
// the closing SYNC's first walk, and the destination resets the file's
// mode before every walk, as a destination that cannot keep a mode would:
// round 1 finds round 0's differences against an unchanged source entry
// and stops. In "source-changes" top.txt changes on the source before
// every walk, so no round repeats the last one and the rounds run out.
// Under --verify full the copy must still run verify-meta and data
// verification, then exit with the convergence failure's code; without
// verify-meta it must stop at the failure.
func TestRunCLICopyConvergeFailureStillVerifies(t *testing.T) {
	for _, tc := range []struct {
		name          string
		sourceChanges bool
		flags         []string
		wantMsg       string
		wantVerify    []string
	}{
		{
			name: "repeat", flags: []string{"--verify=full"},
			wantMsg: "copy-converge: round 1 found the same 1 differences as round 0; stopping\n",
			wantVerify: []string{
				"copy-verify-meta: [fail] mismatch new=0 (0 B) stale=1 ",
				"copy-verify-data: [ok] files=5/5",
			},
		},
		{
			name: "source-changes", sourceChanges: true, flags: []string{"--verify=full"},
			wantMsg: "copy-converge: remote has not converged after 3 sync rounds\n",
			wantVerify: []string{
				"copy-verify-meta: [ok] total=7 files=5 hardlinks=0 symlinks=1 dirs=1\n",
				"copy-verify-data: [ok] files=5/5",
			},
		},
		{
			name: "repeat-cache-load-only", flags: []string{"--verify=none", "--cache-load=full"},
			wantMsg: "copy-converge: round 1 found the same 1 differences as round 0; stopping\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := t.TempDir()
			writeSyncVerifyTree(t, src)
			dst := filepath.Join(t.TempDir(), "dst")
			// The server's first walk is the transfer's; the rest are the
			// closing SYNC's.
			server := &hookWalk{before: func(n int64) {
				if n < 2 {
					return
				}
				p := filepath.Join(src, "top.txt")
				if !tc.sourceChanges {
					if n == 2 {
						if err := os.Chmod(p, 0o600); err != nil {
							t.Error(err)
						}
					}
					return
				}
				if err := os.WriteFile(p, []byte(strings.Repeat("x", int(n))), 0o644); err != nil {
					t.Error(err)
				}
			}}
			addr := startCLISyncServer(t, src, server.walk, false)
			if !tc.sourceChanges {
				useDestinationWalk(t, &hookWalk{before: func(int64) {
					if err := os.Chmod(filepath.Join(dst, "top.txt"), 0o644); err != nil {
						t.Error(err)
					}
				}})
			}
			var stderr bytes.Buffer
			code := runVerifiedCopy(addr, dst, &stderr, tc.flags...)
			if code != 1 {
				t.Fatalf("copy exit %d, want 1:\n%s", code, stderr.String())
			}
			out := stderr.String()
			if !strings.Contains(out, tc.wantMsg) {
				t.Fatalf("stderr lacks %q:\n%s", tc.wantMsg, out)
			}
			for _, line := range tc.wantVerify {
				if !strings.Contains(out, line) {
					t.Fatalf("stderr lacks %q:\n%s", line, out)
				}
			}
			if tc.wantVerify == nil && strings.Contains(out, "copy-verify") {
				t.Fatalf("copy verified after the convergence failure without verify-meta:\n%s", out)
			}
		})
	}
}

// TestRunCLICopyConvergeErrorSkipsVerify fails the closing SYNC's walk on
// the server. That failure is not a destination the SYNC could not
// repair, so the copy must exit without verifying.
func TestRunCLICopyConvergeErrorSkipsVerify(t *testing.T) {
	src := t.TempDir()
	writeSyncVerifyTree(t, src)
	var walks atomic.Int64
	addr := startCLISyncServer(t, src, func(root string, fn func(encoding.WalkResult) error) error {
		if walks.Add(1) >= 2 {
			return fmt.Errorf("injected walk failure")
		}
		return encoding.WalkManifestEntries(root, fn)
	}, false)
	dst := filepath.Join(t.TempDir(), "dst")
	var stderr bytes.Buffer
	if code := runVerifiedCopy(addr, dst, &stderr, "--verify=full"); code == 0 {
		t.Fatalf("copy exit 0, want a failure:\n%s", stderr.String())
	}
	out := stderr.String()
	if !strings.Contains(out, "sync failed") {
		t.Fatalf("closing SYNC did not fail:\n%s", out)
	}
	if strings.Contains(out, "copy-verify") {
		t.Fatalf("copy verified after the closing SYNC failed:\n%s", out)
	}
}

// TestRunCLICopyCacheLoadSendsSavedManifest copies with --cache-load and
// --verify meta. The closing SYNC must send the saved manifest, whose
// page-cache snapshots cache-map=recv restores from, rather than walk the
// destination; verify-meta then walks it once.
func TestRunCLICopyCacheLoadSendsSavedManifest(t *testing.T) {
	src := t.TempDir()
	writeSyncVerifyTree(t, src)
	addr := startCLISyncServer(t, src, nil, false)
	dst := filepath.Join(t.TempDir(), "dst")
	walks := &hookWalk{}
	useDestinationWalk(t, walks)
	stderr := &convergeWatch{walks: walks}
	if code := runVerifiedCopy(addr, dst, stderr, "--verify=meta", "--cache-load=full"); code != 0 {
		t.Fatalf("copy exit %d:\n%s", code, stderr)
	}
	if !strings.Contains(stderr.String(), "copy-converge: remote and local converged") {
		t.Fatalf("closing SYNC did not converge:\n%s", stderr)
	}
	if stderr.at != 0 {
		t.Fatalf("%d destination walks had started when the closing SYNC converged, want 0:\n%s", stderr.at, stderr)
	}
	if n := walks.calls.Load(); n != 1 {
		t.Fatalf("copy walked the destination %d times, want 1 (verify-meta's):\n%s", n, stderr)
	}
	if want := "copy-verify-meta: [ok] total=7 files=5 hardlinks=0 symlinks=1 dirs=1\n"; !strings.Contains(stderr.String(), want) {
		t.Fatalf("stderr lacks %q:\n%s", want, stderr)
	}
}

// TestRunCLICopyDeclinedSyncKeepsLocalFiles copies into an existing
// destination that holds a file the source lacks, from a source whose
// top.txt changed since the saved manifest, and the user declines the data
// phase's changes. The copy must stop there and exit 0: no closing SYNC
// makes the changes anyway, and no verify fails on them. The local-only
// file and the old top.txt stay, and the copy's .tx state is removed.
func TestRunCLICopyDeclinedSyncKeepsLocalFiles(t *testing.T) {
	src := t.TempDir()
	writeSyncVerifyTree(t, src)
	addr := startCLISyncServer(t, src, nil, false)
	dst := filepath.Join(t.TempDir(), "dst")
	var first bytes.Buffer
	if code := runVerifiedCopy(addr, dst, &first, "--verify=none"); code != 0 {
		t.Fatalf("copy exit %d:\n%s", code, first.String())
	}
	// Leave the state a copy that matched the source would leave behind.
	ps, err := newTxState(dst)
	if err != nil {
		t.Fatal(err)
	}
	saved, err := scanLocalDir(dst, &tx.Manifest{TransferID: "copied", Root: src, Mode: tx.LoadStrategyFast, LinkMbps: 1000, Concurrency: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := ps.ensureStateDir(); err != nil {
		t.Fatal(err)
	}
	if err := tx.SaveManifest(ps.ServerManifestPath, saved); err != nil {
		t.Fatal(err)
	}
	extra := filepath.Join(dst, "d/local-only.txt")
	writeLocalTestFile(t, extra, []byte("keep me"))
	writeLocalTestFile(t, filepath.Join(src, "top.txt"), []byte("top, changed on the source"))

	withSyncPromptTestInput(t, "n\n", true)
	var stderr bytes.Buffer
	code := RunCLI([]string{"copy", "--skip-fsync", "--progress=false", "--concurrency=2", "--verify=full", "tx://" + addr + "/", dst}, io.Discard, &stderr)
	out := stderr.String()
	if code != 0 || !strings.Contains(out, "aborted") {
		t.Fatalf("copy exit %d, want 0 after a prompt and abort:\n%s", code, out)
	}
	for path, want := range map[string]string{extra: "keep me", filepath.Join(dst, "top.txt"): "top"} {
		if b, err := os.ReadFile(path); err != nil || string(b) != want {
			t.Fatalf("%s after a declined sync: %q, %v, want %q\n%s", path, b, err, want, out)
		}
	}
	for _, unwanted := range []string{"copy-converge", "copy-verify"} {
		if strings.Contains(out, unwanted) {
			t.Fatalf("copy ran %s after a declined sync:\n%s", unwanted, out)
		}
	}
	// No later run may resume or report the declined copy.
	if _, err := os.Stat(ps.StateDir); !os.IsNotExist(err) {
		t.Fatalf("state %s survived a declined sync: %v\n%s", ps.StateDir, err, out)
	}
}

// TestRunCLICopyStalledWalkFallsBackToSavedManifest stalls the closing
// SYNC's walk of the destination past the server's idle timeout, which
// fails that SYNC. The copy must converge once more on the saved manifest
// and let verify-meta walk the destination itself.
func TestRunCLICopyStalledWalkFallsBackToSavedManifest(t *testing.T) {
	src := t.TempDir()
	writeSyncVerifyTree(t, src)
	st := store.NewStore()
	const idle = time.Second
	addr := serveCLIDeps(t, st, intftcp.NewRuntimeDeps(st, intftcp.WithRoot(src)), idle)
	walks := &hookWalk{before: func(n int64) {
		if n == 1 {
			time.Sleep(5 * idle)
		}
	}}
	useDestinationWalk(t, walks)
	dst := filepath.Join(t.TempDir(), "dst")
	var stderr bytes.Buffer
	if code := runVerifiedCopy(addr, dst, &stderr, "--verify=meta"); code != 0 {
		t.Fatalf("copy exit %d:\n%s", code, stderr.String())
	}
	out := stderr.String()
	for _, want := range []string{"sync failed: ", "copy-converge: retrying with the saved manifest", "copy-converge: remote and local converged"} {
		if !strings.Contains(out, want) {
			t.Fatalf("output lacks %q:\n%s", want, out)
		}
	}
	if n := walks.calls.Load(); n != 2 {
		t.Fatalf("copy walked the destination %d times, want 2 (the stalled SYNC and verify-meta):\n%s", n, out)
	}
	if got, want := treeState(t, dst), treeState(t, src); !reflect.DeepEqual(got, want) {
		t.Fatalf("copy left %v, want %v", got, want)
	}
}

// serveCLIDeps serves deps over loopback, waiting at most idle for a peer's
// next bytes, until the test ends, then closes st.
func serveCLIDeps(tb testing.TB, st *store.Store, deps intftcp.Deps, idle time.Duration) string {
	tb.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatal(err)
	}
	served := make(chan error, 1)
	go func() {
		served <- intftcp.Serve(ln, intftcp.ServerOptions{Deps: deps, KeepAliveTimeout: idle})
	}()
	tb.Cleanup(func() {
		_ = ln.Close()
		if err := <-served; err != nil {
			tb.Error(err)
		}
		st.Close()
	})
	return ln.Addr().String()
}

// restoreDeps records the page-cache restore batches the server's SYNC
// handler enqueues.
type restoreDeps struct {
	intftcp.Deps
	mu      sync.Mutex
	batches [][]pagecache.TouchEntry
}

func (d *restoreDeps) EnqueueCacheRestoreBatch(txferID string, items []pagecache.TouchEntry) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.batches = append(d.batches, slices.Clone(items))
}

func (d *restoreDeps) restored() [][]pagecache.TouchEntry {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.batches)
}

// residencySnapshots returns the encoded page-cache residency of each
// regular file writeSyncVerifyTree wrote under src, keyed by full path. It
// skips the test when a file has no resident pages to snapshot.
func residencySnapshots(t *testing.T, src string) map[string][]byte {
	t.Helper()
	if !pagecache.TouchSupported() {
		t.Skip("page-cache residency is not supported on this platform")
	}
	paths := []string{filepath.Join(src, "top.txt")}
	for i := range 4 {
		paths = append(paths, filepath.Join(src, fmt.Sprintf("d/f%d.txt", i)))
	}
	out := make(map[string][]byte, len(paths))
	for _, path := range paths {
		var ce pagecache.CacheEntry
		if err := ce.Load(path); err != nil || ce.Empty() {
			t.Skipf("%s has no resident pages to snapshot: %v", path, err)
		}
		blob, err := encoding.EncodePageCacheEntry(&ce)
		if err != nil {
			t.Fatal(err)
		}
		out[path] = blob
	}
	return out
}

// restoredSnapshots encodes a restore batch's entries, keyed by full path.
func restoredSnapshots(t *testing.T, items []pagecache.TouchEntry) map[string][]byte {
	t.Helper()
	out := make(map[string][]byte, len(items))
	for _, item := range items {
		blob, err := encoding.EncodePageCacheEntry(item.Entry)
		if err != nil {
			t.Fatal(err)
		}
		out[item.Path] = blob
	}
	return out
}

// TestRunCLICopyCacheLoadRestoresServerPageCache copies into a fresh
// destination with --cache-load at each --verify level. The closing SYNC
// must carry the TXFER's page-cache snapshots back to the server, which
// enqueues one restore batch naming every source file with the residency
// the TXFER reported.
func TestRunCLICopyCacheLoadRestoresServerPageCache(t *testing.T) {
	for _, verify := range []string{"none", "meta", "50%data", "full"} {
		t.Run(verify, func(t *testing.T) {
			src := t.TempDir()
			writeSyncVerifyTree(t, src)
			// Probe before the copy, as the TXFER does; reading the files
			// afterward cannot evict their pages.
			want := residencySnapshots(t, src)
			st := store.NewStore()
			deps := &restoreDeps{Deps: intftcp.NewRuntimeDeps(st, intftcp.WithRoot(src))}
			addr := serveCLIDeps(t, st, deps, time.Minute)
			dst := filepath.Join(t.TempDir(), "dst")
			var stderr bytes.Buffer
			if code := runVerifiedCopy(addr, dst, &stderr, "--verify="+verify, "--cache-load=full"); code != 0 {
				t.Fatalf("copy exit %d:\n%s", code, stderr.String())
			}
			batches := deps.restored()
			if len(batches) != 1 {
				t.Fatalf("server enqueued %d restore batches, want 1:\n%s", len(batches), stderr.String())
			}
			if got := restoredSnapshots(t, batches[0]); !reflect.DeepEqual(got, want) {
				t.Fatalf("restore batch %v, want %v:\n%s", got, want, stderr.String())
			}
		})
	}
}

// latencyWalk walks a real tree with encoding.WalkManifestEntries and
// waits its drive's read latency as syncWalker does: one read for the
// root, one per directory, and one per syncInodesPerBlock entries. It
// counts its walks and totals their time, including any time the walk's
// consumer holds it up.
type latencyWalk struct {
	drive atomic.Pointer[syncDrive]
	seed  atomic.Uint64
	calls atomic.Int64
	busy  atomic.Int64
}

// reset starts a run on drive d whose latency samples begin at seed.
func (w *latencyWalk) reset(d syncDrive, seed uint64) {
	w.drive.Store(&d)
	w.seed.Store(seed)
	w.calls.Store(0)
	w.busy.Store(0)
}

func (w *latencyWalk) walk(root string, fn func(encoding.WalkResult) error) error {
	start := time.Now()
	defer func() { w.busy.Add(int64(time.Since(start))) }()
	w.calls.Add(1)
	lat := syncLatency{dist: w.drive.Load().dist, r: rand.New(rand.NewPCG(w.seed.Add(1), 0x1a7))}
	lat.read()
	n := 0
	return encoding.WalkManifestEntries(root, func(r encoding.WalkResult) error {
		if n%syncInodesPerBlock == 0 {
			lat.read()
		}
		n++
		if r.Entry.Type == encoding.EntryTypeDir {
			lat.read()
		}
		return fn(r)
	})
}

// BenchmarkCopyVerify runs one tx recv copy per op of a generated nested
// tree of TX_BENCH_COPY_FILES files (default 16Ki, up to 16 KiB each) into
// an empty destination in the test's temporary directory, then removes the
// copy. It runs at --verify none, meta, and full. The server's walks of the
// source wait the src drive's read latency, and the client's walks of the
// destination wait the dst drive's; see syncDrive.
//
// The model charges cold latency to every walk: to the closing SYNC's walk
// of a source the TXFER walked moments before, and to a destination the
// copy just wrote, which a real page cache would mostly serve warm. The
// gp3/gp3 and i4i/i4i cases are therefore the cold-cache bound, and
// src=gp3/dst=warm, a destination whose metadata is still cached from the
// copy's own writes, is closer to a typical copy.
//
// copy-ns/op is the copy's wall time, without the removal; compare versions
// by it alone. dst-walks/op and src-walks/op count the client's
// destination walks and the server's TXFER and SYNC walks, and the
// matching -ns/op metrics total their time. A walk's time includes any
// time its consumer holds it up, such as a destination walk streaming into
// a SYNC request body.
func BenchmarkCopyVerify(b *testing.B) {
	files := 16 << 10
	if raw := os.Getenv("TX_BENCH_COPY_FILES"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			b.Fatalf("invalid TX_BENCH_COPY_FILES %q", raw)
		}
		files = n
	}
	base := b.TempDir()
	src := filepath.Join(base, "src")
	if err := os.Mkdir(src, 0o755); err != nil {
		b.Fatal(err)
	}
	writeGenTree(b, src, genSyncTree(syncTreeSeed, files))
	drives := make(map[string]syncDrive, len(syncDrives))
	for _, d := range syncDrives {
		drives[d.name] = d
	}
	logOut := log.Writer()
	b.Cleanup(func() { log.SetOutput(logOut) })
	log.SetOutput(io.Discard)
	server := &latencyWalk{}
	st := store.NewStore()
	addr := serveCLIDeps(b, st, intftcp.NewRuntimeDeps(st, intftcp.WithRoot(src), intftcp.WithWalker(server.walk)), time.Minute)
	client := &latencyWalk{}
	prev := destinationWalk
	destinationWalk = client.walk
	b.Cleanup(func() { destinationWalk = prev })
	for _, verify := range []string{"none", "meta", "full"} {
		// A copy that converges in one round walks the destination once,
		// in its closing SYNC or in verify-meta, and the source twice.
		wantDstWalks, wantSrcWalks := int64(1), int64(2)
		if verify == "none" {
			wantDstWalks, wantSrcWalks = 0, 1
		}
		for _, pair := range [][2]string{{"warm", "warm"}, {"gp3", "gp3"}, {"i4i", "i4i"}, {"gp3", "warm"}} {
			name := fmt.Sprintf("verify=%s/src=%s/dst=%s", verify, pair[0], pair[1])
			b.Run(name, func(b *testing.B) {
				server.reset(drives[pair[0]], 1<<32)
				client.reset(drives[pair[1]], 0)
				var wall time.Duration
				for i := 0; b.Loop(); i++ {
					dst := filepath.Join(base, fmt.Sprintf("dst-%d", i))
					dstWalks, srcWalks := client.calls.Load(), server.calls.Load()
					var stderr bytes.Buffer
					start := time.Now()
					code := RunCLI([]string{"copy", "-y", "--skip-fsync", "--progress=false",
						"--concurrency=8", "--verify=" + verify, "tx://" + addr + "/", dst}, io.Discard, &stderr)
					wall += time.Since(start)
					if code != 0 {
						b.Fatalf("copy exit %d:\n%s", code, stderr.String())
					}
					dstWalks, srcWalks = client.calls.Load()-dstWalks, server.calls.Load()-srcWalks
					if dstWalks != wantDstWalks || srcWalks != wantSrcWalks {
						b.Fatalf("copy walked the destination %d times and the source %d, want %d and %d:\n%s",
							dstWalks, srcWalks, wantDstWalks, wantSrcWalks, stderr.String())
					}
					if err := os.RemoveAll(dst); err != nil {
						b.Fatal(err)
					}
					for _, t := range st.ListTransfers() {
						st.DeleteTransfer(t.ID)
					}
				}
				n := float64(b.N)
				b.ReportMetric(float64(wall)/n, "copy-ns/op")
				b.ReportMetric(float64(client.calls.Load())/n, "dst-walks/op")
				b.ReportMetric(float64(client.busy.Load())/n, "dst-walk-ns/op")
				b.ReportMetric(float64(server.calls.Load())/n, "src-walks/op")
				b.ReportMetric(float64(server.busy.Load())/n, "src-walk-ns/op")
			})
		}
	}
}
