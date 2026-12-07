package filexfercli

import (
	"bytes"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"runtime/metrics"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jolynch/tx"
	"github.com/jolynch/tx/internal/faults"
	"github.com/jolynch/tx/internal/filexfer/encoding"
	intftcp "github.com/jolynch/tx/internal/filexfer/ftcp"
	"github.com/jolynch/tx/internal/filexfer/store"
	"github.com/jolynch/tx/internal/stats"
)

// The in-memory sync runs runSync against a real FTCP server over loopback.
// Both walks, the client's of its destination and the server's of its
// source, read a synthetic nested tree instead of a filesystem, so the run
// measures the sync's own pipeline: walks, manifest encoding and parsing,
// the server's index, and the delta. A drive setting adds the latency a
// walk of cold metadata waits for, as sleeps, so the two walks could
// overlap as they would on two hosts.

// syncTreeSeed fixes every generated tree, so runs compare.
const syncTreeSeed = 1

// syncFilesPerDir is the mean number of files in a directory.
const syncFilesPerDir = 32

// syncInodesPerBlock is how many inodes one inode-table read returns: a
// 4 KiB block of 256-byte ext4 inodes.
const syncInodesPerBlock = 16

// syncDir is one directory of a generated tree.
type syncDir struct {
	name    string
	depth   int
	subdirs []int
	files   int
	prefix  string
	ext     string
}

var (
	syncDirWords  = []string{"src", "lib", "data", "cache", "logs", "shard", "user", "build", "assets", "tmp", "2026-11-28", "v1"}
	syncFileWords = []string{"part-", "img_", "log.", "chunk", "", "obj-", "rec_"}
	syncFileExts  = []string{".dat", ".json", ".jpg", ".parquet", "", ".gz", ".txt"}
)

// genSyncTree returns a nested tree of about files entries, in the order
// encoding.WalkManifestEntries yields a real one: depth first, with each
// directory's children in name order. Directory count, depth, and width
// vary as in real trees: most directories hold a few dozen files, a few
// hold thousands, and a few chains run deep. About 1% of files are
// symlinks and 0.5% are hard links.
func genSyncTree(seed uint64, files int) []encoding.ManifestEntry {
	r := rand.New(rand.NewPCG(seed, 0x5eed))
	nDirs := max(1, files/syncFilesPerDir)
	dirs := []syncDir{{}}
	addDir := func(parent int) int {
		i := len(dirs)
		name := fmt.Sprintf("%s_d%d", syncDirWords[r.IntN(len(syncDirWords))], len(dirs[parent].subdirs))
		dirs = append(dirs, syncDir{name: name, depth: dirs[parent].depth + 1})
		dirs[parent].subdirs = append(dirs[parent].subdirs, i)
		return i
	}
	for len(dirs) < nDirs {
		parent := r.IntN(len(dirs))
		for dirs[parent].depth >= 10 {
			parent = r.IntN(len(dirs))
		}
		if r.IntN(200) == 0 {
			// A deep chain, such as a vendored package tree.
			for range 8 + r.IntN(13) {
				parent = addDir(parent)
			}
			continue
		}
		addDir(parent)
	}

	weights := make([]float64, len(dirs))
	var sum float64
	for i := range weights {
		w := math.Exp(r.NormFloat64() * 1.2)
		if r.IntN(500) == 0 {
			w *= 100 // a wide directory
		}
		weights[i] = w
		sum += w
	}
	assigned := 0
	for i := range dirs {
		dirs[i].files = int(float64(files) * weights[i] / sum)
		dirs[i].prefix = syncFileWords[r.IntN(len(syncFileWords))]
		dirs[i].ext = syncFileExts[r.IntN(len(syncFileExts))]
		assigned += dirs[i].files
	}
	for ; assigned < files; assigned++ {
		dirs[r.IntN(len(dirs))].files++
	}

	entries := make([]encoding.ManifestEntry, 0, files+len(dirs))
	const baseMtime = int64(1_780_000_000) * 1e9
	var lastFileID int64 = -1
	type child struct {
		name string
		dir  int // index into dirs, or -1 for a file
	}
	var emit func(d int, prefix string)
	emit = func(d int, prefix string) {
		children := make([]child, 0, len(dirs[d].subdirs)+dirs[d].files)
		for _, sub := range dirs[d].subdirs {
			children = append(children, child{name: dirs[sub].name, dir: sub})
		}
		for i := range dirs[d].files {
			children = append(children, child{name: fmt.Sprintf("%s%05d%s", dirs[d].prefix, i, dirs[d].ext), dir: -1})
		}
		slices.SortFunc(children, func(a, b child) int { return strings.Compare(a.name, b.name) })
		for _, c := range children {
			e := encoding.ManifestEntry{
				ID:         uint64(len(entries) + 1),
				Path:       prefix + c.name,
				Mtime:      baseMtime + r.Int64N(1e17),
				Mode:       0o644,
				LinkTarget: -1,
			}
			switch kind := r.IntN(200); {
			case c.dir >= 0:
				e.Type, e.Mode = encoding.EntryTypeDir, 0o755
			case kind < 2:
				e.Type, e.Mode = encoding.EntryTypeSymlink, 0o777
				e.LinkPath = "../" + c.name
			case kind == 2 && lastFileID > 0:
				e.Type, e.Mtime, e.LinkTarget = encoding.EntryTypeHard, 0, lastFileID
			default:
				e.Type = encoding.EntryTypeFile
				e.Size = r.Int64N(16<<10 + 1)
				lastFileID = int64(e.ID)
			}
			entries = append(entries, e)
			if c.dir >= 0 {
				emit(c.dir, e.Path+"/")
			}
		}
	}
	emit(0, "")
	return entries
}

// syncDelta derives a destination from src and makes src's changed files
// real under srcRoot, where SEND reads them. Of the regular files no hard
// link names: 0.5% are stale in the destination, 0.5% are missing from it
// (new), and 0.5% gain a destination-only sibling (removed). The
// destination is numbered afresh, as a scan of it would be.
func syncDelta(tb testing.TB, src []encoding.ManifestEntry, srcRoot string) (outSrc, dst []encoding.ManifestEntry, removed int) {
	tb.Helper()
	r := rand.New(rand.NewPCG(syncTreeSeed, 0xde17a))
	linked := make(map[int64]bool)
	for _, e := range src {
		if e.Type == encoding.EntryTypeHard {
			linked[e.LinkTarget] = true
		}
	}
	outSrc = slices.Clone(src)
	dst = make([]encoding.ManifestEntry, 0, len(src))
	newID := make(map[uint64]uint64, len(src))
	content := make([]byte, 16<<10)
	materialize := func(e *encoding.ManifestEntry) {
		full := filepath.Join(srcRoot, filepath.FromSlash(e.Path))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			tb.Fatal(err)
		}
		if err := os.WriteFile(full, content[:e.Size], 0o644); err != nil {
			tb.Fatal(err)
		}
		info, err := os.Stat(full)
		if err != nil {
			tb.Fatal(err)
		}
		e.Size, e.Mtime, e.Mode = info.Size(), info.ModTime().UnixNano(), encoding.NormalizeManifestMode(info.Mode())
	}
	for i := range outSrc {
		e := &outSrc[i]
		kind := -1
		if e.Type == encoding.EntryTypeFile && !linked[int64(e.ID)] {
			kind = r.IntN(200)
		}
		switch kind {
		case 0: // stale
			materialize(e)
			old := *e
			old.Mtime--
			newID[e.ID] = uint64(len(dst) + 1)
			dst = append(dst, old)
		case 1: // new
			materialize(e)
		case 2: // removed: a sibling only the destination has
			newID[e.ID] = uint64(len(dst) + 1)
			dst = append(dst, *e)
			extra := *e
			extra.Path += ".rm"
			dst = append(dst, extra)
			removed++
		default:
			newID[e.ID] = uint64(len(dst) + 1)
			dst = append(dst, *e)
		}
	}
	for i := range dst {
		dst[i].ID = uint64(i + 1)
		if dst[i].Type == encoding.EntryTypeHard {
			dst[i].LinkTarget = int64(newID[uint64(dst[i].LinkTarget)])
		}
	}
	return outSrc, dst, removed
}

// writeGenTree creates entries under root, with file contents cut from one
// 16 KiB buffer.
func writeGenTree(tb testing.TB, root string, entries []encoding.ManifestEntry) {
	tb.Helper()
	content := make([]byte, 16<<10)
	byID := make(map[int64]string, len(entries))
	for _, e := range entries {
		full := filepath.Join(root, filepath.FromSlash(e.Path))
		byID[int64(e.ID)] = full
		var err error
		switch e.Type {
		case encoding.EntryTypeDir:
			err = os.Mkdir(full, 0o755)
		case encoding.EntryTypeSymlink:
			err = os.Symlink(e.LinkPath, full)
		case encoding.EntryTypeHard:
			err = os.Link(byID[e.LinkTarget], full)
		default:
			err = os.WriteFile(full, content[:e.Size], 0o644)
		}
		if err != nil {
			tb.Fatal(err)
		}
	}
}

// syncDrive is the latency a walk of cold metadata waits for: one read per
// directory and one per syncInodesPerBlock entries. warm waits for none.
type syncDrive struct {
	name string
	dist *stats.Beta
}

var syncDrives = func() []syncDrive {
	drives := []syncDrive{{name: "warm"}}
	for _, name := range []string{"gp3", "i4i"} {
		d, ok := faults.Preset(name)
		if !ok {
			panic("missing drive preset " + name)
		}
		b := d.Beta()
		drives = append(drives, syncDrive{name: name, dist: &b})
	}
	return drives
}()

// syncLatency sleeps for sampled read latencies. It sleeps once the owed
// time reaches a millisecond and carries any oversleep forward, so short
// waits add up to their sampled total without a timer per read.
type syncLatency struct {
	dist *stats.Beta
	r    *rand.Rand
	owed time.Duration
}

func (l *syncLatency) read() {
	if l.dist == nil {
		return
	}
	l.owed += time.Duration(l.dist.Sample(l.r) * float64(time.Second))
	if l.owed < time.Millisecond {
		return
	}
	start := time.Now()
	time.Sleep(l.owed)
	l.owed -= time.Since(start)
}

// syncWalker walks one generated tree as encoding.WalkManifestEntries
// walks a directory, and totals the time its walks take.
type syncWalker struct {
	entries []encoding.ManifestEntry
	drive   syncDrive
	seed    uint64
	busy    atomic.Int64
}

func (w *syncWalker) walk(root string, fn func(encoding.WalkResult) error) error {
	start := time.Now()
	defer func() { w.busy.Add(int64(time.Since(start))) }()
	lat := syncLatency{dist: w.drive.dist, r: rand.New(rand.NewPCG(w.seed, 0x1a7))}
	lat.read() // the root's directory
	prefix := filepath.Clean(root) + "/"
	for i, e := range w.entries {
		if i%syncInodesPerBlock == 0 {
			lat.read()
		}
		if e.Type == encoding.EntryTypeDir {
			lat.read()
		}
		if err := fn(encoding.WalkResult{Entry: e, FullPath: prefix + e.Path}); err != nil {
			return err
		}
	}
	return nil
}

// syncBenchEnv is a server whose walks read src and a destination whose
// walks read dst.
type syncBenchEnv struct {
	addr     string
	srcRoot  string
	dstRoot  string
	src, dst []encoding.ManifestEntry
	server   atomic.Pointer[syncWalker]
	store    *store.Store
	// want is the sync-delta line the run must print.
	want string
}

func startSyncBenchEnv(tb testing.TB, files int, delta bool) *syncBenchEnv {
	tb.Helper()
	base := tb.TempDir()
	env := &syncBenchEnv{srcRoot: filepath.Join(base, "src"), dstRoot: filepath.Join(base, "dst")}
	for _, dir := range []string{env.srcRoot, env.dstRoot} {
		if err := os.Mkdir(dir, 0o755); err != nil {
			tb.Fatal(err)
		}
	}
	env.src = genSyncTree(syncTreeSeed, files)
	env.dst = env.src
	removed := 0
	if delta {
		env.src, env.dst, removed = syncDelta(tb, env.src, env.srcRoot)
	}
	env.want = syncDeltaLine(env.src, env.dst, removed)

	logOut := log.Writer()
	tb.Cleanup(func() { log.SetOutput(logOut) })
	log.SetOutput(io.Discard)
	env.store = store.NewStore()
	tb.Cleanup(env.store.Close)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatal(err)
	}
	served := make(chan error, 1)
	tb.Cleanup(func() {
		_ = ln.Close()
		if err := <-served; err != nil {
			tb.Error(err)
		}
	})
	walk := func(root string, fn func(encoding.WalkResult) error) error {
		return env.server.Load().walk(root, fn)
	}
	go func() {
		served <- intftcp.Serve(ln, intftcp.ServerOptions{
			Deps:             intftcp.NewRuntimeDeps(env.store, intftcp.WithWalker(walk)),
			KeepAliveTimeout: time.Minute,
		})
	}()
	env.addr = ln.Addr().String()
	return env
}

// syncDeltaLine is the start of the sync-delta line runSync prints for a
// sync of dst against src: the counts the client computes, and the removals
// the server reports.
func syncDeltaLine(src, dst []encoding.ManifestEntry, removed int) string {
	byPath := make(map[string]encoding.ManifestEntry, len(dst))
	for _, e := range dst {
		byPath[e.Path] = e
	}
	match := newEntryMatcher(syncTxEntries(dst), syncTxEntries(src))
	var newFiles, stale, same uint64
	var newBytes, staleBytes int64
	for _, e := range src {
		old, ok := byPath[e.Path]
		switch {
		case !ok:
			newFiles++
			newBytes += e.Size
		case match.matches(syncTxEntry(old), syncTxEntry(e)):
			same++
		default:
			stale++
			staleBytes += e.Size
		}
	}
	return fmt.Sprintf("sync-delta[0]: new[%s (%s)] stale[%s (%s)] same[%s] rm[%s] ",
		encoding.HumanCount(newFiles, 6), encoding.HumanBytes(newBytes),
		encoding.HumanCount(stale, 6), encoding.HumanBytes(staleBytes),
		encoding.HumanCount(same, 6), encoding.HumanCount(uint64(removed), 6))
}

// syncTxEntry is e as scanLocalDir records it.
func syncTxEntry(e encoding.ManifestEntry) tx.ManifestEntry {
	return tx.ManifestEntry{
		Type: e.Type, ID: e.ID, Size: e.Size, Mtime: e.Mtime, Mode: e.Mode,
		Path: e.Path, LinkTarget: e.LinkTarget, LinkPath: e.LinkPath,
	}
}

func syncTxEntries(entries []encoding.ManifestEntry) []tx.ManifestEntry {
	out := make([]tx.ManifestEntry, len(entries))
	for i, e := range entries {
		out[i] = syncTxEntry(e)
	}
	return out
}

// syncRun is what one sync cost.
type syncRun struct {
	wall, client, server time.Duration
	peakHeap             uint64
}

// run syncs once and checks that the sync saw exactly the delta it should.
func (e *syncBenchEnv) run(tb testing.TB, drive syncDrive, seed uint64) syncRun {
	tb.Helper()
	ps, err := newTxState(e.dstRoot)
	if err != nil {
		tb.Fatal(err)
	}
	if err := os.RemoveAll(ps.StateDir); err != nil {
		tb.Fatal(err)
	}
	// The saved server manifest a copy's TXFER leaves, whose header the
	// sync reuses. Its entries are not read, as in a sync of an existing
	// destination.
	if err := tx.SaveManifest(ps.ServerManifestPath, &tx.Manifest{
		TransferID: "bench", Root: e.srcRoot, Mode: tx.LoadStrategyFast, LinkMbps: 10_000, Concurrency: 8,
	}); err != nil {
		tb.Fatal(err)
	}
	for _, t := range e.store.ListTransfers() {
		e.store.DeleteTransfer(t.ID)
	}
	client := &syncWalker{entries: e.dst, drive: drive, seed: seed}
	server := &syncWalker{entries: e.src, drive: drive, seed: seed + 1}
	e.server.Store(server)
	var stderr bytes.Buffer
	cfg := syncArgs{
		sourceDir:  e.srcRoot,
		targetDir:  e.dstRoot,
		noSync:     true,
		skipWrite:  true,
		yes:        true,
		probeBytes: defaultCLIProbeBytes,
		walk:       client.walk,
	}
	heap := startHeapSampler()
	start := time.Now()
	code := runSync(e.addr, cfg, io.Discard, &stderr)
	wall := time.Since(start)
	peak := heap.stop()
	if code != 0 {
		tb.Fatalf("runSync exited %d:\n%s", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), e.want) {
		tb.Fatalf("sync delta differs; want a line starting %q:\n%s", e.want, stderr.String())
	}
	return syncRun{wall: wall, client: time.Duration(client.busy.Load()), server: time.Duration(server.busy.Load()), peakHeap: peak}
}

// heapSampler records the largest live heap seen while it runs.
type heapSampler struct {
	stopCh chan struct{}
	done   sync.WaitGroup
	peak   uint64
}

func startHeapSampler() *heapSampler {
	h := &heapSampler{stopCh: make(chan struct{})}
	sample := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	read := func() {
		metrics.Read(sample)
		h.peak = max(h.peak, sample[0].Value.Uint64())
	}
	h.done.Add(1)
	go func() {
		defer h.done.Done()
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		for {
			read()
			select {
			case <-h.stopCh:
				read()
				return
			case <-tick.C:
			}
		}
	}()
	return h
}

func (h *heapSampler) stop() uint64 {
	close(h.stopCh)
	h.done.Wait()
	return h.peak
}

// BenchmarkSyncInMemory runs one sync per op of a generated nested tree of
// TX_BENCH_SYNC_FILES files (default 64Ki) against a destination that:
//
//   - converged: already matches, as at the end of a copy;
//   - delta: differs in 1.5% of its files, which are fetched;
//   - small: matches, at 4Ki files.
//
// drive=warm walks with no wait; gp3 and i4i wait their drive's read
// latency per directory and per 16 entries. client-walk-ns/op and
// server-walk-ns/op are each side's walk; excess-ns/op is the wall time
// beyond the longer walk, which a sync that overlapped everything else with
// the walks would bring near zero. peak-heap-B is the process's largest
// live heap, both sides together.
func BenchmarkSyncInMemory(b *testing.B) {
	files := 64 << 10
	if raw := os.Getenv("TX_BENCH_SYNC_FILES"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			b.Fatalf("invalid TX_BENCH_SYNC_FILES %q", raw)
		}
		files = n
	}
	for _, c := range []struct {
		name  string
		files int
		delta bool
	}{
		{"converged", files, false},
		{"delta", files, true},
		{"small", 4 << 10, false},
	} {
		b.Run(c.name, func(b *testing.B) {
			env := startSyncBenchEnv(b, c.files, c.delta)
			for _, drive := range syncDrives {
				b.Run("drive="+drive.name, func(b *testing.B) {
					var total syncRun
					for i := 0; b.Loop(); i++ {
						run := env.run(b, drive, uint64(i)*2)
						total.wall += run.wall
						total.client += run.client
						total.server += run.server
						total.peakHeap = max(total.peakHeap, run.peakHeap)
					}
					n := float64(b.N)
					b.ReportMetric(float64(total.client)/n, "client-walk-ns/op")
					b.ReportMetric(float64(total.server)/n, "server-walk-ns/op")
					b.ReportMetric(max(0, float64(total.wall-max(total.client, total.server)))/n, "excess-ns/op")
					b.ReportMetric(float64(total.peakHeap), "peak-heap-B")
				})
			}
		})
	}
}

// FuzzManifestDeltaRenumbered compares a generated tree with a destination
// copy of it that numbers its entries differently, as a scan of the
// destination does: an extra destination-only file shifts every later ID.
// Only the planted differences may show: the extra file as removed, and,
// when retarget is odd, one hard link pointed at another file as stale.
func FuzzManifestDeltaRenumbered(f *testing.F) {
	f.Add(uint64(1), uint16(500), uint16(0), uint16(0))
	f.Add(uint64(2), uint16(1500), uint16(40), uint16(7))
	f.Fuzz(func(t *testing.T, seed uint64, files, extraAt, retarget uint16) {
		src := genSyncTree(seed, int(files%2000)+1)
		// No generated name starts with '~', so this path is the destination's alone.
		extra := encoding.ManifestEntry{Type: encoding.EntryTypeFile, Path: "~only-in-dst", Mode: 0o644, LinkTarget: -1}
		dst := slices.Insert(slices.Clone(src), int(extraAt)%(len(src)+1), extra)
		newID := make(map[int64]uint64, len(dst))
		for i := range dst {
			if dst[i].Path != extra.Path {
				newID[int64(dst[i].ID)] = uint64(i + 1)
			}
			dst[i].ID = uint64(i + 1)
		}
		var links []int
		for i := range dst {
			if dst[i].Type == encoding.EntryTypeHard {
				dst[i].LinkTarget = int64(newID[dst[i].LinkTarget])
				links = append(links, i)
			}
		}
		wantStale := ""
		if retarget%2 == 1 && len(links) > 0 {
			l := links[int(retarget/2)%len(links)]
			for _, e := range dst {
				if e.Type == encoding.EntryTypeFile && e.Path != extra.Path && int64(e.ID) != dst[l].LinkTarget {
					dst[l].LinkTarget = int64(e.ID)
					wantStale = dst[l].Path
					break
				}
			}
		}

		delta := compareManifestEntries(&tx.Manifest{Entries: syncTxEntries(dst)}, &tx.Manifest{Entries: syncTxEntries(src)})
		if len(delta.newFiles) != 0 {
			t.Fatalf("%d new entries, want none: first %q", len(delta.newFiles), delta.newFiles[0].Path)
		}
		if !slices.Equal(delta.removedPaths, []string{extra.Path}) {
			t.Fatalf("removed %q, want only %q", delta.removedPaths, extra.Path)
		}
		var stale []string
		for _, e := range delta.staleFiles {
			stale = append(stale, e.Path)
		}
		want := []string{}
		if wantStale != "" {
			want = []string{wantStale}
		}
		if !slices.Equal(stale, want) && len(stale)+len(want) > 0 {
			t.Fatalf("stale %q, want %q", stale, want)
		}
	})
}

// TestSyncTreeWalksLikeFilesystem builds a generated tree on disk and checks
// that the filesystem walk yields the same entries in the same order, so the
// benchmark's synthetic walks stand in for real ones.
func TestSyncTreeWalksLikeFilesystem(t *testing.T) {
	entries := genSyncTree(syncTreeSeed, 3000)
	root := t.TempDir()
	writeGenTree(t, root, entries)
	var got []encoding.ManifestEntry
	if err := encoding.WalkManifestEntries(root, func(r encoding.WalkResult) error {
		got = append(got, r.Entry)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(got) != len(entries) {
		t.Fatalf("walk found %d entries, want %d", len(got), len(entries))
	}
	var dirs, maxDepth, links, symlinks int
	for i, want := range entries {
		g := got[i]
		if g.ID != want.ID || g.Type != want.Type || g.Path != want.Path || g.Size != want.Size ||
			g.LinkTarget != want.LinkTarget || g.LinkPath != want.LinkPath {
			t.Fatalf("entry %d: walk found %+v, want %+v", i, g, want)
		}
		switch want.Type {
		case encoding.EntryTypeDir:
			dirs++
		case encoding.EntryTypeHard:
			links++
		case encoding.EntryTypeSymlink:
			symlinks++
		}
		maxDepth = max(maxDepth, strings.Count(want.Path, "/"))
	}
	if dirs < 10 || maxDepth < 3 || links == 0 || symlinks == 0 {
		t.Fatalf("tree is too plain: %d dirs, depth %d, %d hard links, %d symlinks", dirs, maxDepth, links, symlinks)
	}
}

// syncDeltaCounts returns the new and stale counts of the first sync-delta
// line in a copy's output.
func syncDeltaCounts(t *testing.T, stderr string) (newFiles, stale string) {
	t.Helper()
	for line := range strings.Lines(stderr) {
		if !strings.HasPrefix(line, "sync-delta[0]: ") {
			continue
		}
		field := func(name string) string {
			i := strings.Index(line, name+"[")
			if i < 0 {
				t.Fatalf("no %s in %q", name, line)
			}
			rest := strings.TrimLeft(line[i+len(name)+1:], " ")
			return strings.TrimSpace(rest[:strings.IndexAny(rest, "( ]")])
		}
		return field("new"), field("stale")
	}
	t.Fatalf("no sync-delta line in:\n%s", stderr)
	return "", ""
}

// sameInode reports whether two paths name one inode.
func sameInode(t *testing.T, a, b string) bool {
	t.Helper()
	ai, err := os.Stat(a)
	if err != nil {
		t.Fatal(err)
	}
	bi, err := os.Stat(b)
	if err != nil {
		t.Fatal(err)
	}
	return os.SameFile(ai, bi)
}

// TestRunCLICopySyncHardLinksRenumbered copies a tree with hard links over
// a real server, then syncs a destination whose scan numbers its entries
// differently from the source: an extra file, then a missing one. No hard
// link may be fetched again. A hard link retargeted at the source must be,
// and so must a link whose target's content changed.
func TestRunCLICopySyncHardLinksRenumbered(t *testing.T) {
	src := t.TempDir()
	for _, name := range []string{"a", "b", "c", "d", "m1", "m2", "m3"} {
		writeLocalTestFile(t, filepath.Join(src, name), []byte("content of "+name))
	}
	for link, target := range map[string]string{"x-link-a": "a", "z-link-c": "c"} {
		if err := os.Link(filepath.Join(src, target), filepath.Join(src, link)); err != nil {
			t.Fatal(err)
		}
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	st := store.NewStore()
	served := make(chan error, 1)
	go func() {
		served <- intftcp.Serve(ln, intftcp.ServerOptions{Deps: intftcp.NewRuntimeDeps(st, intftcp.WithRoot(src))})
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		if err := <-served; err != nil {
			t.Error(err)
		}
		st.Close()
	})
	dst := filepath.Join(t.TempDir(), "dst")
	copyOnce := func(t *testing.T) string {
		t.Helper()
		var stdout, stderr bytes.Buffer
		code := RunCLI([]string{"copy", "-y", "--skip-fsync", "--progress=false", "--concurrency=2", "--verify=full", "tx://" + ln.Addr().String() + "/", dst}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("copy exit %d:\n%s", code, stderr.String())
		}
		return stderr.String()
	}
	checkLinks := func(t *testing.T, links map[string]string) {
		t.Helper()
		for link, target := range links {
			if !sameInode(t, filepath.Join(dst, link), filepath.Join(dst, target)) {
				t.Errorf("%s is not a hard link to %s", link, target)
			}
			want, err := os.ReadFile(filepath.Join(src, target))
			if err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(filepath.Join(dst, link))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				t.Errorf("%s holds %q, want %q", link, got, want)
			}
		}
	}
	links := map[string]string{"x-link-a": "a", "z-link-c": "c"}
	copyOnce(t)
	checkLinks(t, links)

	for _, tc := range []struct {
		name      string
		change    func(t *testing.T)
		wantNew   string
		wantStale string
	}{
		{"extra destination file", func(t *testing.T) {
			writeLocalTestFile(t, filepath.Join(dst, "a0-extra"), []byte("only here"))
		}, "0", "0"},
		{"missing destination file", func(t *testing.T) {
			if err := os.Remove(filepath.Join(dst, "b")); err != nil {
				t.Fatal(err)
			}
		}, "1", "0"},
		{"retargeted source link", func(t *testing.T) {
			if err := os.Remove(filepath.Join(src, "x-link-a")); err != nil {
				t.Fatal(err)
			}
			if err := os.Link(filepath.Join(src, "d"), filepath.Join(src, "x-link-a")); err != nil {
				t.Fatal(err)
			}
			links["x-link-a"] = "d"
		}, "0", "1"},
		{"changed link target", func(t *testing.T) {
			// Writing in place keeps the source inode, so z-link-c sees it too.
			if err := os.WriteFile(filepath.Join(src, "c"), []byte("new, longer content of c"), 0o644); err != nil {
				t.Fatal(err)
			}
		}, "0", "1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.change(t)
			out := copyOnce(t)
			gotNew, gotStale := syncDeltaCounts(t, out)
			if gotNew != tc.wantNew || gotStale != tc.wantStale {
				t.Errorf("sync delta new=%s stale=%s, want new=%s stale=%s:\n%s", gotNew, gotStale, tc.wantNew, tc.wantStale, out)
			}
			checkLinks(t, links)
			if _, err := os.Stat(filepath.Join(dst, "a0-extra")); !os.IsNotExist(err) {
				t.Errorf("destination-only file survived the sync: %v", err)
			}
		})
	}
}

// TestSyncDifferences checks the key that tells runSync a round repeated
// the last one: the order of entries does not matter, nor does an entry's
// ID, which each manifest numbers anew, so a hard link compares by its
// target's path; any change to a new or stale entry's source attributes
// does, as does the kind of difference; removed paths compare by path
// alone.
func TestSyncDifferences(t *testing.T) {
	file := tx.ManifestEntry{Type: encoding.EntryTypeFile, ID: 3, Size: 10, Mtime: 100, Mode: 0o644, Path: "d/f", LinkTarget: -1}
	link := tx.ManifestEntry{Type: encoding.EntryTypeSymlink, ID: 4, Mtime: 100, Mode: 0o777, Path: "d/l", LinkTarget: -1, LinkPath: "f"}
	hard := tx.ManifestEntry{Type: encoding.EntryTypeHard, ID: 5, Size: 10, Mtime: 100, Mode: 0o644, Path: "d/h", LinkTarget: 3}
	targets := map[uint64]string{3: "d/f"}
	base := syncDifferences([]tx.ManifestEntry{file, link, hard}, []tx.ManifestEntry{file, hard}, []string{"a", "b"}, targets)

	if got := syncDifferences([]tx.ManifestEntry{hard, link, file}, []tx.ManifestEntry{hard, file}, []string{"b", "a"}, targets); got != base {
		t.Fatalf("reordered differences %+v, want %+v", got, base)
	}
	// The next manifest numbers every entry differently; the hard link's
	// target keeps its path under its new ID.
	renumbered, relinked, rehard := file, link, hard
	renumbered.ID, relinked.ID, rehard.ID, rehard.LinkTarget = 30, 40, 50, 30
	renumbered.PageCache = []byte{1}
	renumberedTargets := map[uint64]string{30: "d/f"}
	if got := syncDifferences([]tx.ManifestEntry{renumbered, relinked, rehard}, []tx.ManifestEntry{renumbered, rehard}, []string{"a", "b"}, renumberedTargets); got != base {
		t.Fatalf("renumbered differences %+v, want %+v", got, base)
	}
	// A LinkTarget on an entry that is not a hard link is not an attribute.
	stray := file
	stray.LinkTarget = 7
	if got := syncDifferences([]tx.ManifestEntry{stray, link, hard}, []tx.ManifestEntry{stray, hard}, []string{"a", "b"}, targets); got != base {
		t.Fatalf("a file's LinkTarget changed the differences: %+v, want %+v", got, base)
	}
	// A hard link retargeted to another path differs, new or stale, whether
	// its target ID changed or not.
	for name, retarget := range map[string]struct {
		id      int64
		targets map[uint64]string
	}{
		"same-id":  {3, map[uint64]string{3: "d/g"}},
		"other-id": {8, map[uint64]string{3: "d/f", 8: "d/g"}},
	} {
		moved := hard
		moved.LinkTarget = retarget.id
		if got := syncDifferences([]tx.ManifestEntry{file, link, moved}, []tx.ManifestEntry{file, hard}, []string{"a", "b"}, retarget.targets); got == base {
			t.Errorf("new hard link retargeted (%s), differences still %+v", name, got)
		}
		if got := syncDifferences([]tx.ManifestEntry{file, link, hard}, []tx.ManifestEntry{file, moved}, []string{"a", "b"}, retarget.targets); got == base {
			t.Errorf("stale hard link retargeted (%s), differences still %+v", name, got)
		}
	}

	for name, change := range map[string]func(e *tx.ManifestEntry){
		"type":      func(e *tx.ManifestEntry) { e.Type = encoding.EntryTypeDir },
		"size":      func(e *tx.ManifestEntry) { e.Size++ },
		"mtime":     func(e *tx.ManifestEntry) { e.Mtime++ },
		"mode":      func(e *tx.ManifestEntry) { e.Mode = 0o600 },
		"link-path": func(e *tx.ManifestEntry) { e.LinkPath = "g" },
		"path":      func(e *tx.ManifestEntry) { e.Path = "d/g" },
	} {
		changed := file
		change(&changed)
		if got := syncDifferences([]tx.ManifestEntry{changed, link, hard}, []tx.ManifestEntry{file, hard}, []string{"a", "b"}, targets); got == base {
			t.Errorf("new entry's %s changed, differences still %+v", name, got)
		}
		if got := syncDifferences([]tx.ManifestEntry{file, link, hard}, []tx.ManifestEntry{changed, hard}, []string{"a", "b"}, targets); got == base {
			t.Errorf("stale entry's %s changed, differences still %+v", name, got)
		}
	}

	// The same entry new in one round and stale in the next is not a
	// repeat, and a removed path never equals an entry at that path.
	if syncDifferences([]tx.ManifestEntry{file}, nil, nil, nil) == syncDifferences(nil, []tx.ManifestEntry{file}, nil, nil) {
		t.Fatal("a new entry and the same entry stale compare equal")
	}
	if syncDifferences(nil, nil, []string{"d/f"}, nil) == syncDifferences([]tx.ManifestEntry{file}, nil, nil, nil) {
		t.Fatal("a removed path equals a new entry at that path")
	}
	// With the counts equal, swapping which entry is new and which stale
	// still differs, and so does moving a byte between path and link path.
	if syncDifferences([]tx.ManifestEntry{file}, []tx.ManifestEntry{link}, nil, nil) == syncDifferences([]tx.ManifestEntry{link}, []tx.ManifestEntry{file}, nil, nil) {
		t.Fatal("swapping the new and stale entries compares equal")
	}
	ab, a := link, link
	ab.Path, ab.LinkPath = "ab", ""
	a.Path, a.LinkPath = "a", "b"
	if syncDifferences([]tx.ManifestEntry{ab}, nil, nil, nil) == syncDifferences([]tx.ManifestEntry{a}, nil, nil, nil) {
		t.Fatal("moving a byte from the path to the link path compares equal")
	}
	if got := syncDifferences(nil, nil, []string{"a", "c"}, nil); got == syncDifferences(nil, nil, []string{"a", "b"}, nil) {
		t.Fatalf("different removed paths compare equal: %+v", got)
	}
}
