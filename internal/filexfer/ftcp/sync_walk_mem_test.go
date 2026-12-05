package ftcp

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"runtime/metrics"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
	"weak"

	"github.com/jolynch/tx/internal/bufpool"
	"github.com/jolynch/tx/internal/filexfer/encoding"
	"github.com/jolynch/tx/internal/filexfer/store"
	"github.com/jolynch/tx/internal/pagecache"
)

// fixedChunkBytes is the accounted size of a full chunk of fixedWalker
// entries.
var fixedChunkBytes = uniformChunkBytes(len("f000000000"))

// uniformChunkBytes is the accounted size of a full chunk of entries that
// each carry b bytes: every record, and every block the chunk fills, whole.
func uniformChunkBytes(b int) int64 {
	chunk := int64(syncWalkChunk)
	var blocks int64
	switch {
	case b == 0:
	case b > syncWalkBlockBytes:
		blocks = chunk * syncWalkBlockFor(b)
	default:
		perBlock := int64(syncWalkBlockBytes / b)
		blocks = (chunk + perBlock - 1) / perBlock * syncWalkBlockBytes
	}
	return chunk*syncWalkEntryOverhead + blocks
}

// chunkRef is a weak reference to a buffered chunk, which tells whether
// anything still holds it after a GC.
type chunkRef = weak.Pointer[walkChunk]

// heldEntriesLocked counts the entries the walk has buffered. The caller
// holds w.mu.
func (w *syncWalk) heldEntriesLocked() int {
	n := 0
	if w.cur != nil {
		n = len(w.cur.recs)
	}
	for _, c := range w.full {
		n += len(c.recs)
	}
	return n
}

// bufferedEntriesLocked decodes the entries the walk has buffered, oldest
// first. The caller holds w.mu.
func (w *syncWalk) bufferedEntriesLocked() []encoding.ManifestEntry {
	var out []encoding.ManifestEntry
	for _, c := range w.full {
		out = c.decode(out)
	}
	if w.cur != nil {
		out = w.cur.decode(out)
	}
	return out
}

// chunkRefsLocked takes weak references to the chunks the walk holds. The
// caller holds w.mu.
func (w *syncWalk) chunkRefsLocked() []chunkRef {
	var refs []chunkRef
	for _, c := range w.full {
		refs = append(refs, weak.Make(c))
	}
	if w.cur != nil {
		refs = append(refs, weak.Make(w.cur))
	}
	return refs
}

// TestSyncWalkDrainedEarlyBufferFreesChunks fills an early walk buffer of
// many chunks, lowers the cap to the stream cap, and drains it as the
// handler does until the handler would release its early-walk slot. The
// handler then stalls on the chunk it holds while the walk refills up to
// the stream cap. Every chunk the handler took and no longer holds must
// then be unreachable, apart from the walk's few spare chunks: the walk
// may keep no memory that grows with its early buffer.
func TestSyncWalkDrainedEarlyBufferFreesChunks(t *testing.T) {
	const streamChunks = 2
	streamCap := streamChunks * fixedChunkBytes
	for _, earlyChunks := range []int64{8, 64} {
		t.Run(fmt.Sprintf("%d early chunks", earlyChunks), func(t *testing.T) {
			walker := &fixedWalker{started: make(chan struct{}), exited: make(chan struct{})}
			deps, _ := walkerDeps(t, walker.walk)
			w := startSyncWalk(context.Background(), deps, "/", earlyChunks*fixedChunkBytes, nil)
			t.Cleanup(w.stop)
			waitStable(t, "the early walk", walker.yielded.Load)
			if got, want := w.buffered(), (earlyChunks-1)*fixedChunkBytes; got < want {
				t.Fatalf("early walk buffered %d bytes, want at least %d", got, want)
			}

			w.stream(streamCap)
			w.mu.Lock()
			taken := make(map[chunkRef]struct{})
			for _, ref := range w.chunkRefsLocked() {
				taken[ref] = struct{}{}
			}
			w.mu.Unlock()
			var batch []encoding.ManifestEntry
			for {
				var err error
				batch, err = w.take(batch)
				if err != nil || len(batch) == 0 {
					t.Fatalf("take ended with %d entries: %v", len(batch), err)
				}
				if w.buffered() <= streamCap {
					break // the handler releases its slot here
				}
			}
			// The handler stalls emitting batch; the walk refills to the
			// stream cap.
			waitStable(t, "the streaming walk", walker.yielded.Load)

			w.mu.Lock()
			free := len(w.free)
			held := len(w.full)
			if w.cur != nil {
				held++
			}
			buffered := w.bytes
			w.mu.Unlock()
			if free > syncWalkFreeChunks {
				t.Errorf("walk keeps %d spare chunks after draining, want at most %d", free, syncWalkFreeChunks)
			}
			if buffered > streamCap+fixedEntryBytes {
				t.Errorf("walk buffered %d bytes after stream(%d)", buffered, streamCap)
			}
			// The chunks the walk holds may be reused ones the handler took.
			// The handler holds a decoded slice, not a chunk. Blocks go back
			// to bufpool, whose pool the weak references cannot see; the
			// heap test covers them.
			limit := syncWalkFreeChunks + held
			runtime.GC()
			live := 0
			for ref := range taken {
				if ref.Value() != nil {
					live++
				}
			}
			runtime.KeepAlive(batch)
			if live > limit {
				t.Fatalf("%d of %d chunks taken from a %d-chunk early buffer are still reachable; want at most %d (%d spare, %d buffered)",
					live, len(taken), earlyChunks, limit, syncWalkFreeChunks, held)
			}
		})
	}
}

// heapLiveBytes is the live heap after a full GC.
func heapLiveBytes() int64 {
	runtime.GC()
	runtime.GC()
	s := []metrics.Sample{{Name: "/gc/heap/live:bytes"}}
	metrics.Read(s)
	return int64(s[0].Value.Uint64())
}

// TestHandleSYNCDrainedEarlyBufferHeap fills a large early walk buffer,
// lets the client read until the handler drains it to the stream cap and
// releases its early-walk slot, and then stops reading. The heap the
// stalled SYNC holds must then be bounded by the stream cap and a few
// chunks, not by the early buffer. The store keeps no per-file state, so
// the heap measures the SYNC's own buffers.
func TestHandleSYNCDrainedEarlyBufferHeap(t *testing.T) {
	const early = 32 << 20
	// The stream cap, the handler's chunk, the walk's partial and spare
	// chunks, the response writer's frame buffer, which grows to hold a
	// whole body chunk while the client stalls, and 1 MiB of slack.
	chunkMem := int64(syncWalkChunk) * syncWalkEntryOverhead
	bound := syncWalkStreamBytes + (syncWalkFreeChunks+3)*chunkMem + 2*encoding.DefaultBodyChunkSize + 1<<20
	if bound > early/2 {
		t.Fatalf("bound %d is too close to the %d-byte early buffer", bound, early)
	}

	base := heapLiveBytes()
	slots := make(chan struct{}, 1)
	s := startStalledSYNC(t, stalledSYNCOpts{slots: slots, early: early, discardState: true})
	s.fillEarly(t)
	s.send(t, -1)
	waitClosed(t, s.out.stalled, "the response to stall")
	if n := len(slots); n != 1 {
		t.Fatalf("%d slots held with the early buffer full, want 1", n)
	}
	// Read the response a little at a time, only while the handler waits
	// on the client, until the slot is released, so the walk runs as
	// little as possible past the early buffer.
	deadline := time.Now().Add(30 * time.Second)
	for len(slots) > 0 {
		if time.Now().After(deadline) || !s.running() {
			t.Fatalf("slot never released: SYNC running %v, err %v", s.running(), s.err)
		}
		if s.out.blocked() {
			s.out.resume(256 << 10)
		}
		time.Sleep(time.Millisecond)
	}
	waitStable(t, "the stalled SYNC", s.walker.yielded.Load, s.emitted.Load)
	if !s.running() {
		t.Fatalf("stalled SYNC returned: %v", s.err)
	}
	held := heapLiveBytes() - base
	runtime.KeepAlive(s)
	t.Logf("stalled SYNC holds %d bytes of heap after draining a %d-byte early buffer (bound %d)", held, early, bound)
	if held > bound {
		t.Fatalf("stalled SYNC holds %d bytes of heap after its slot was released, want at most %d; early buffer %d",
			held, bound, early)
	}
}

// gatedWalker yields its entries and then waits for gate before the walk
// ends, counting the entries fn took.
type gatedWalker struct {
	entries []encoding.ManifestEntry
	gate    chan struct{}
	yielded atomic.Int64
	exited  chan struct{}
}

func (w *gatedWalker) walk(_ string, fn func(encoding.WalkResult) error) error {
	defer close(w.exited)
	for _, e := range w.entries {
		if err := fn(encoding.WalkResult{Entry: e}); err != nil {
			return err
		}
		w.yielded.Add(1)
	}
	<-w.gate
	return nil
}

// randomPathEntries returns n file entries whose paths are pathLen random
// letters, which front coding cannot shorten.
func randomPathEntries(n, pathLen int, seed int64) []encoding.ManifestEntry {
	const letters = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	rng := rand.New(rand.NewSource(seed))
	entries := make([]encoding.ManifestEntry, n)
	for i := range entries {
		p := make([]byte, pathLen)
		for j := range p {
			p[j] = letters[rng.Intn(len(letters))]
		}
		entries[i] = encoding.ManifestEntry{Type: encoding.EntryTypeFile, ID: uint64(i + 1), Path: string(p), LinkTarget: -1}
	}
	return entries
}

// TestHandleSYNCEarlyChunkKeepsSlotUntilEmitted fills one whole chunk
// before the request ends, with entries large enough that the chunk alone
// is several times the stream cap, and stops reading the response while
// the handler emits it. Taking that chunk empties the walk's buffer, but
// the handler still holds the chunk, so it must keep its early-walk slot.
// It must release the slot once it has emitted the chunk, while the
// response is still open and the walk still running.
func TestHandleSYNCEarlyChunkKeepsSlotUntilEmitted(t *testing.T) {
	for _, tc := range []struct {
		name      string
		streamCap int64 // syncLimits.streamBufferBytes; 0 is the default
		pathLen   int
	}{
		{"64 KiB stream cap", 64 << 10, 200},
		{"default stream cap", 0, 2048},
	} {
		t.Run(tc.name, func(t *testing.T) {
			streamCap := cmp.Or(tc.streamCap, syncWalkStreamBytes)
			walker := &gatedWalker{
				entries: randomPathEntries(syncWalkChunk, tc.pathLen, 1),
				gate:    make(chan struct{}),
				exited:  make(chan struct{}),
			}
			var chunkBytes int64
			for i := range walker.entries {
				chunkBytes += syncWalkEntryBytes(&walker.entries[i])
			}
			if chunkBytes < 2*streamCap {
				t.Fatalf("a %d-byte chunk is too close to the %d-byte stream cap", chunkBytes, streamCap)
			}
			// The response's first frame is DefaultBodyRampBytes, so the
			// handler stalls partway through the chunk.
			if lineBytes := int64(syncWalkChunk * tc.pathLen); lineBytes < 2*encoding.DefaultBodyRampBytes {
				t.Fatalf("the chunk's %d bytes of manifest lines do not outlast the first frame", lineBytes)
			}

			st := store.NewStore()
			t.Cleanup(st.Close)
			var emitted atomic.Int64
			deps := emitCountDeps{Deps: NewRuntimeDeps(st, WithRoot("/"), WithWalker(walker.walk)), emitted: &emitted, discard: true}
			slots := make(chan struct{}, 1)
			limits := syncLimits{
				maxBodyBytes:      defaultMaxSyncBodyBytes,
				walkBufferBytes:   4 * chunkBytes,
				streamBufferBytes: tc.streamCap,
				earlyWalks:        slots,
			}
			out := newStallWriter(0)
			pr, pw := io.Pipe()
			done := make(chan error, 1)
			req := parseSYNCTestRequest(t, t.TempDir())
			go func() {
				done <- handleSYNCWithInput(context.Background(), req, pr, out, deps, nil, limits)
			}()
			ended := false
			gateOpen := false
			openGate := func() {
				if !gateOpen {
					gateOpen = true
					close(walker.gate)
				}
			}
			t.Cleanup(func() {
				out.disconnect()
				_ = pw.Close()
				openGate()
				if !ended {
					<-done
				}
			})

			// The whole chunk is buffered before the request ends.
			deadline := time.Now().Add(10 * time.Second)
			for walker.yielded.Load() < syncWalkChunk {
				if time.Now().After(deadline) {
					t.Fatalf("early walk buffered %d of %d entries", walker.yielded.Load(), syncWalkChunk)
				}
				time.Sleep(time.Millisecond)
			}
			if n := len(slots); n != 1 {
				t.Fatalf("%d slots held by an early walk, want 1", n)
			}
			if _, err := pw.Write(frameOldManifest(t, oneFileOldManifest(t, "a"))); err != nil {
				t.Fatal(err)
			}
			waitClosed(t, out.stalled, "the response to stall")
			waitStable(t, "the stalled SYNC", emitted.Load)
			// emitted counts the root's entry.
			if e := emitted.Load() - 1; e <= 0 || e >= syncWalkChunk {
				t.Fatalf("handler stalled after emitting %d of the chunk's %d entries, want partway", e, syncWalkChunk)
			}
			if n := len(slots); n != 1 {
				t.Fatalf("handler holding a %d-byte early chunk (stream cap %d) released its slot after emitting %d of %d entries",
					chunkBytes, streamCap, emitted.Load()-1, syncWalkChunk)
			}

			// Once the client reads on, the handler emits the chunk and
			// waits on the walk with nothing buffered, so the slot is free
			// while the response is still open.
			out.resume(1 << 30)
			deadline = time.Now().Add(10 * time.Second)
			for emitted.Load()-1 < syncWalkChunk || len(slots) != 0 {
				if time.Now().After(deadline) {
					t.Fatalf("after emitting %d of %d entries, %d slots held", emitted.Load()-1, syncWalkChunk, len(slots))
				}
				select {
				case err := <-done:
					ended = true
					t.Fatalf("SYNC returned before its walk ended: %v", err)
				default:
				}
				time.Sleep(time.Millisecond)
			}
			openGate()
			err := <-done
			ended = true
			if err != nil {
				t.Fatalf("SYNC: %v", err)
			}
			waitClosed(t, walker.exited, "the walk to end")
		})
	}
}

// retainWalker yields n file entries whose memory lies outside what their
// lengths show: each carries a fresh page-cache blob of blobLen bytes in
// blobCap of capacity, as EncodePageCacheEntry once returned, and, when
// rootLen > 0, a Path of pathLen random letters that is a substring of a
// fresh FullPath under a root of rootLen bytes, as WalkManifestEntries
// returns it. It then waits for gate.
type retainWalker struct {
	n, pathLen, rootLen int
	blobLen, blobCap    int
	gate                chan struct{}
	yielded             atomic.Int64
	exited              chan struct{}
}

func newRetainWalker(n, pathLen, rootLen, blobLen, blobCap int) *retainWalker {
	return &retainWalker{
		n: n, pathLen: pathLen, rootLen: rootLen, blobLen: blobLen, blobCap: blobCap,
		gate: make(chan struct{}), exited: make(chan struct{}),
	}
}

// entryBytes is the memory each entry takes once buffered. The buffer
// copies the path and blob bytes, so neither the blob's spare capacity nor
// the full path behind the path stays reachable; the heap checks confirm
// it.
func (w *retainWalker) entryBytes() int64 {
	return syncWalkEntryOverhead + int64(w.pathLen+w.blobLen)
}

func (w *retainWalker) walk(_ string, fn func(encoding.WalkResult) error) error {
	defer close(w.exited)
	const letters = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	rng := rand.New(rand.NewSource(int64(w.n)))
	root := strings.Repeat("r", w.rootLen)
	name := make([]byte, w.pathLen)
	for i := range w.n {
		for j := range name {
			name[j] = letters[rng.Intn(len(letters))]
		}
		r := encoding.WalkResult{Entry: encoding.ManifestEntry{
			Type: encoding.EntryTypeFile, ID: uint64(i + 1), Size: 1, Mode: 0o644, LinkTarget: -1,
		}}
		if w.rootLen > 0 {
			r.FullPath = root + "/" + string(name)
			r.Entry.Path = r.FullPath[w.rootLen+1:]
		} else {
			r.Entry.Path = string(name)
		}
		if w.blobCap > 0 {
			blob := make([]byte, w.blobLen, w.blobCap)
			rng.Read(blob)
			r.Entry.PageCache = blob
		}
		if err := fn(r); err != nil {
			return err
		}
		w.yielded.Add(1)
	}
	<-w.gate
	return nil
}

// retainCases are walkers whose entries retain far more than their
// lengths show. Each yields well past the entries its cap admits, so a
// walk that counted lengths would buffer several times its cap.
var retainCases = []struct {
	name   string
	walker func() *retainWalker
	// streamCap is syncLimits.streamBufferBytes. It is below the default
	// so that a walk counting lengths fills it before the walker ends.
	streamCap int64
}{
	// 4 KiB of capacity behind 64 bytes, as the encoder returned for the
	// bitmap of a 128 MiB file with few pages resident.
	{"page-cache capacity", func() *retainWalker { return newRetainWalker(32768, 16, 0, 64, 4<<10) }, 256 << 10},
	// 32-byte paths inside 1000-byte full paths.
	{"path within full path", func() *retainWalker { return newRetainWalker(65536, 32, 1000, 0, 0) }, 256 << 10},
}

// TestSyncWalkBufferCountsRetainedBytes fills a walk's buffer with entries
// that retain more than their lengths, and never takes from it. The
// number of entries buffered must follow the memory they retain, and so
// must the heap: at most the cap and a chunk array.
func TestSyncWalkBufferCountsRetainedBytes(t *testing.T) {
	const walkCap = 1 << 20
	for _, tc := range retainCases {
		t.Run(tc.name, func(t *testing.T) {
			walker := tc.walker()
			perEntry := walker.entryBytes()
			want := walkCap / perEntry
			// Block tails the buffer counts: a whole block per chunk at
			// most, and the tail each full block leaves.
			b := walker.pathLen + walker.blobLen
			tailPerEntry := (syncWalkBlockBytes+syncWalkChunk-1)/syncWalkChunk + (b+syncWalkBlockBytes/b-1)/(syncWalkBlockBytes/b)
			least := walkCap / (perEntry + int64(tailPerEntry))
			if int64(walker.n) < 4*want {
				t.Fatalf("walker yields %d entries, too close to the %d the cap admits", walker.n, want)
			}
			deps, _ := walkerDeps(t, walker.walk)
			base := heapLiveBytes()
			w := startSyncWalk(context.Background(), deps, "/", walkCap, nil)
			t.Cleanup(func() {
				close(walker.gate)
				w.stop()
			})
			waitStable(t, "the walk", walker.yielded.Load)
			y := walker.yielded.Load()
			if y > want || y < least {
				t.Errorf("walk buffered %d entries retaining %d bytes each under a %d-byte cap, want %d to %d", y, perEntry, int64(walkCap), least, want)
			}
			held := heapLiveBytes() - base
			runtime.KeepAlive(w)
			bound := int64(walkCap) + int64(syncWalkChunk)*syncWalkEntryOverhead + 512<<10
			t.Logf("%d entries buffered, %d bytes of heap (bound %d)", y, held, bound)
			if held > bound {
				t.Fatalf("walk of %d entries holds %d bytes of heap under a %d-byte cap, want at most %d", y, held, int64(walkCap), bound)
			}
		})
	}
}

// startRetainSYNC runs a cache-map=send SYNC of root through walk, whose
// client sends the whole request and reads none of the response. The walk
// starts after the request ends, so it buffers only under streamCap (0
// selects the default). It returns the count of entries the handler has
// emitted, including the root's. onCleanup, when set, runs after the
// client disconnects and before the handler is awaited.
func startRetainSYNC(t *testing.T, root string, walk encoding.Walker, streamCap int64, onCleanup func()) *atomic.Int64 {
	t.Helper()
	st := store.NewStore()
	t.Cleanup(st.Close)
	emitted := new(atomic.Int64)
	deps := emitCountDeps{Deps: NewRuntimeDeps(st, WithRoot("/"), WithWalker(walk)), emitted: emitted, discard: true}
	slots := make(chan struct{}, 1)
	slots <- struct{}{}
	limits := syncLimits{maxBodyBytes: defaultMaxSyncBodyBytes, streamBufferBytes: streamCap, earlyWalks: slots}
	req, err := ParseRequest([]byte(fmt.Sprintf(`SYNC %q mode=fast link-mbps=1000 concurrency=8 comp=none cache-map=send`, root)))
	if err != nil {
		t.Fatalf("ParseRequest: %v", err)
	}
	body := frameOldManifest(t, oneFileOldManifest(t, "a"))
	out := newStallWriter(0)
	done := make(chan error, 1)
	go func() {
		done <- handleSYNCWithInput(context.Background(), req, bytes.NewReader(body), out, deps, nil, limits)
	}()
	t.Cleanup(func() {
		out.disconnect()
		if onCleanup != nil {
			onCleanup()
		}
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("SYNC handler did not return")
		}
	})
	waitClosed(t, out.stalled, "the response to stall")
	select {
	case err := <-done:
		t.Fatalf("SYNC returned before its client read anything: %v", err)
	default:
	}
	return emitted
}

// stalledSYNCHeapBound is the most heap a SYNC that stalled on its first
// response frame may hold with its walk buffer at streamCap: that buffer,
// the chunk the handler holds decoded, which was filled under the same cap
// and whose slice of 1024 entries takes about 104 KiB, the walk's record
// arrays and the unused tail of its current block, the response's first
// frame, and 1 MiB of slack.
func stalledSYNCHeapBound(streamCap int64) int64 {
	chunkMem := int64(syncWalkChunk) * syncWalkEntryOverhead
	decoded := int64(syncWalkChunk) * int64(unsafe.Sizeof(encoding.ManifestEntry{}))
	return 2*streamCap + (syncWalkFreeChunks+2)*chunkMem + decoded + syncWalkBlockBytes + 2*encoding.DefaultBodyRampBytes + 1<<20
}

// TestHandleSYNCStalledReaderCountsRetainedBytes runs a cache-map=send
// SYNC over a walker whose entries retain more than their lengths, and
// stops reading its response. The entries the walk has yielded and the
// handler has not emitted are at most the walk's buffer and the chunk the
// handler holds, each under the stream cap in retained bytes; the heap
// the stalled SYNC holds follows.
func TestHandleSYNCStalledReaderCountsRetainedBytes(t *testing.T) {
	for _, tc := range retainCases {
		t.Run(tc.name, func(t *testing.T) {
			walker := tc.walker()
			streamCap := tc.streamCap
			perEntry := walker.entryBytes()
			limit := 2*(streamCap/perEntry) + 2
			if int64(walker.n) < 4*limit {
				t.Fatalf("walker yields %d entries, too close to the %d the stream cap admits", walker.n, limit)
			}
			base := heapLiveBytes()
			emitted := startRetainSYNC(t, t.TempDir(), walker.walk, tc.streamCap, func() { close(walker.gate) })
			waitStable(t, "the stalled SYNC", walker.yielded.Load, emitted.Load)
			y, e := walker.yielded.Load(), emitted.Load()-1
			if y == int64(walker.n) {
				t.Fatalf("walk yielded all %d entries; the SYNC never stalled", y)
			}
			if held := y - e; held > limit {
				t.Errorf("stalled SYNC's walk yielded %d entries, handler emitted %d: %d held, retaining %d bytes each, want at most %d under a %d-byte stream cap",
					y, e, held, perEntry, limit, streamCap)
			}
			held := heapLiveBytes() - base
			bound := stalledSYNCHeapBound(streamCap)
			t.Logf("walk yielded %d entries, handler emitted %d; %d bytes of heap (bound %d)", y, e, held, bound)
			if held > bound {
				t.Fatalf("stalled SYNC holds %d bytes of heap, want at most %d under a %d-byte stream cap", held, bound, streamCap)
			}
		})
	}
}

// countingWalk walks dir as the server does, counting the entries fn took.
func countingWalk(yielded *atomic.Int64) encoding.Walker {
	return func(dir string, fn func(encoding.WalkResult) error) error {
		return encoding.WalkManifestEntries(dir, func(r encoding.WalkResult) error {
			if err := fn(r); err != nil {
				return err
			}
			yielded.Add(1)
			return nil
		})
	}
}

// TestHandleSYNCLongRootHoldsStreamCap syncs a real tree whose root is
// close to PATH_MAX and whose names are short, and stops reading the
// response. Every buffered entry's path keeps its whole full path alive,
// so the stalled SYNC must buffer proportionally fewer entries, and hold
// no more heap than the default stream cap allows. There are enough files
// that a walk counting only the names would fill that cap twice over. They
// sit in directories of 500, so the walk's listing of one directory stays
// small beside the buffer.
func TestHandleSYNCLongRootHoldsStreamCap(t *testing.T) {
	const (
		dirs    = 48
		perDir  = 500
		entries = dirs * (perDir + 1)
	)
	root := t.TempDir()
	for len(root) < 3880 {
		root = filepath.Join(root, strings.Repeat("d", min(200, 3880-len(root))))
	}
	for d := range dirs {
		dir := filepath.Join(root, fmt.Sprintf("s%02d", d))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		for i := range perDir {
			if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("f%03d", i)), nil, 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	// The shortest path, a directory's. The buffer copies paths, not the
	// full paths they share a root with.
	perEntry := syncWalkEntryOverhead + int64(len("s00"))
	limit := 2*(syncWalkStreamBytes/perEntry) + 2

	var yielded atomic.Int64
	base := heapLiveBytes()
	emitted := startRetainSYNC(t, root, countingWalk(&yielded), 0, nil)
	waitStable(t, "the stalled SYNC", yielded.Load, emitted.Load)
	y, e := yielded.Load(), emitted.Load()-1
	if y == entries {
		t.Fatalf("walk yielded all %d entries; the SYNC never stalled", y)
	}
	if held := y - e; held > limit {
		t.Errorf("stalled SYNC's walk yielded %d entries, handler emitted %d: %d held, retaining %d bytes each, want at most %d",
			y, e, held, perEntry, limit)
	}
	held := heapLiveBytes() - base
	bound := stalledSYNCHeapBound(syncWalkStreamBytes)
	t.Logf("%d-byte root: walk yielded %d entries, handler emitted %d; %d bytes of heap (bound %d)", len(root), y, e, held, bound)
	if held > bound {
		t.Fatalf("stalled SYNC under a %d-byte root holds %d bytes of heap, want at most %d", len(root), held, bound)
	}
}

// TestSyncWalkPageCacheBlobsFollowLength walks real sparse files of
// 1 GiB, each with one page resident, through the cache-map=send probe.
// Each residency bitmap is 32 KiB and compresses to a few bytes, so the
// walk's buffer must admit entries by the encoded length, not by the
// bitmap-sized buffer the encoder fills.
func TestSyncWalkPageCacheBlobsFollowLength(t *testing.T) {
	if !pagecache.TouchSupported() {
		t.Skip("page-cache residency is not supported on this platform")
	}
	const (
		files    = 256
		fileSize = 1 << 30
		walkCap  = 1 << 20
	)
	root := t.TempDir()
	page := bytes.Repeat([]byte{1}, os.Getpagesize())
	for i := range files {
		f, err := os.Create(filepath.Join(root, fmt.Sprintf("f%03d", i)))
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Truncate(fileSize); err != nil {
			t.Fatal(err)
		}
		if _, err := f.WriteAt(page, 0); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	var yielded atomic.Int64
	// The probe handleSYNCWithInput uses for cache-map=send.
	probe := func(r encoding.WalkResult) []byte {
		if r.Entry.Type != encoding.EntryTypeFile {
			return nil
		}
		return probeAndEncodePageCache(walkFullPath(root, &r))
	}
	deps, _ := walkerDeps(t, countingWalk(&yielded))
	w := startSyncWalk(context.Background(), deps, root, walkCap, probe)
	t.Cleanup(w.stop)
	waitStable(t, "the walk", yielded.Load)

	w.mu.Lock()
	entries := w.bufferedEntriesLocked()
	buffered := w.bytes
	w.mu.Unlock()
	withBlob, oversized := 0, 0
	for i := range entries {
		pc := entries[i].PageCache
		if len(pc) == 0 {
			continue
		}
		withBlob++
		if cap(pc) > 2*len(pc) {
			if oversized == 0 {
				t.Errorf("%s: page-cache blob of %d bytes has capacity %d", entries[i].Path, len(pc), cap(pc))
			}
			oversized++
		}
	}
	if oversized > 0 {
		t.Errorf("%d of %d buffered page-cache blobs have more than twice their length in capacity", oversized, withBlob)
	}
	if withBlob == 0 {
		t.Skip("no page-cache residency reported for freshly written pages")
	}
	if y := yielded.Load(); y != files {
		t.Fatalf("walk buffered %d of %d files (%d accounted bytes of a %d-byte cap); %d carried a page-cache blob",
			y, files, buffered, int64(walkCap), withBlob)
	}
}

// genWalkEntries returns n entries that cover what a walk can buffer:
// every entry type, mode bits up to 0o7777, empty and long paths, symlink
// targets, page-cache blobs from empty to well past syncWalkBlockBytes,
// and LinkTarget -1 or a file ID. big is the largest byte length one
// field may take.
func genWalkEntries(rng *rand.Rand, n, big int) []encoding.ManifestEntry {
	types := []byte{0, encoding.EntryTypeFile, encoding.EntryTypeDir, encoding.EntryTypeSymlink, encoding.EntryTypeHard, 0xff}
	length := func() int {
		switch rng.Intn(8) {
		case 0:
			return 0
		case 1:
			return rng.Intn(big + 1)
		case 2:
			// Around a block boundary.
			return max(0, syncWalkBlockBytes-8+rng.Intn(16))
		default:
			return rng.Intn(64)
		}
	}
	fill := func(n int, base byte) []byte {
		b := make([]byte, n)
		for i := range b {
			b[i] = base + byte(rng.Intn(26))
		}
		return b
	}
	out := make([]encoding.ManifestEntry, n)
	for i := range out {
		e := encoding.ManifestEntry{
			Type:       types[rng.Intn(len(types))],
			ID:         rng.Uint64(),
			Size:       rng.Int63() - rng.Int63(),
			Mtime:      rng.Int63() - rng.Int63(),
			Mode:       os.FileMode(rng.Intn(0o10000)),
			Path:       string(fill(length(), 'a')),
			LinkTarget: -1,
		}
		if rng.Intn(3) == 0 {
			e.LinkTarget = rng.Int63()
		}
		if rng.Intn(3) == 0 {
			e.LinkPath = string(fill(length(), 'A'))
		}
		if rng.Intn(3) == 0 {
			e.PageCache = fill(length(), 0)
		}
		out[i] = e
	}
	return out
}

// sameWalkEntry reports whether got carries want's fields exactly. A
// page-cache blob may come back nil for an empty one.
func sameWalkEntry(got, want *encoding.ManifestEntry) bool {
	return got.Type == want.Type && got.ID == want.ID && got.Size == want.Size &&
		got.Mtime == want.Mtime && got.Mode == want.Mode && got.Path == want.Path &&
		got.LinkTarget == want.LinkTarget && got.LinkPath == want.LinkPath &&
		bytes.Equal(got.PageCache, want.PageCache)
}

// cloneWalkEntries deep-copies entries, so later writes to their bytes
// cannot reach the copies.
func cloneWalkEntries(entries []encoding.ManifestEntry) []encoding.ManifestEntry {
	out := make([]encoding.ManifestEntry, len(entries))
	for i, e := range entries {
		e.Path = strings.Clone(e.Path)
		e.LinkPath = strings.Clone(e.LinkPath)
		e.PageCache = bytes.Clone(e.PageCache)
		out[i] = e
	}
	return out
}

// FuzzSyncWalkChunkRoundTrip checks the walk buffer's compact records: a
// chunk's entries decode to exactly the entries added, whatever their
// type, mode, lengths, or link target, and the decoded entries share no
// memory with the chunk. The chunk is then reset, its pooled blocks are
// taken back and overwritten, and it is refilled; the decoded entries must
// not change. Writing to a decoded blob must not reach the next decode.
func FuzzSyncWalkChunkRoundTrip(f *testing.F) {
	f.Add(uint64(1), uint16(0), uint32(0))
	f.Add(uint64(2), uint16(1), uint32(10))
	f.Add(uint64(3), uint16(300), uint32(200))
	f.Add(uint64(4), uint16(40), uint32(70_000))
	f.Add(uint64(5), uint16(syncWalkChunk), uint32(4096))
	f.Add(uint64(6), uint16(8), uint32(300_000))
	f.Fuzz(func(t *testing.T, seed uint64, n uint16, big uint32) {
		rng := rand.New(rand.NewSource(int64(seed)))
		count := int(n) % (syncWalkChunk + 1)
		limit := int(big % (1 << 19))
		if count*limit > 8<<20 {
			// Bound the chunk's memory to a few MiB per input.
			limit = (8 << 20) / max(count, 1)
		}
		entries := genWalkEntries(rng, count, limit)
		want := cloneWalkEntries(entries)

		c := &walkChunk{recs: make([]walkRec, 0, syncWalkChunk)}
		for i := range entries {
			if err := c.add(&entries[i]); err != nil {
				t.Fatalf("add entry %d: %v", i, err)
			}
		}
		// The walker may reuse its own buffers once fn returns.
		for i := range entries {
			for j := range entries[i].PageCache {
				entries[i].PageCache[j] = 0xEE
			}
		}
		got := c.decode(nil)
		again := c.decode(nil)
		if len(got) != len(want) {
			t.Fatalf("decoded %d entries, added %d", len(got), len(want))
		}
		for i := range got {
			if !sameWalkEntry(&got[i], &want[i]) {
				t.Fatalf("entry %d decoded as %s, added %s", i, describeWalkEntry(&got[i]), describeWalkEntry(&want[i]))
			}
			// A decoded blob belongs to its entry alone.
			for j := range got[i].PageCache {
				got[i].PageCache[j] ^= 0xFF
			}
		}
		for i := range again {
			if !sameWalkEntry(&again[i], &want[i]) {
				t.Fatalf("entry %d changed after an earlier decode's blob was written: %s", i, describeWalkEntry(&again[i]))
			}
		}

		// Return the blocks, take them back from the pool, and overwrite
		// them; then refill the chunk with other entries.
		c.reset()
		var held []*[]byte
		for _, size := range []int{syncWalkBlockBytes, syncWalkBlockBytes, 128 << 10, 256 << 10, 512 << 10} {
			for range 4 {
				p, err := bufpool.Get(size)
				if err != nil {
					t.Fatal(err)
				}
				for j := range *p {
					(*p)[j] = 0x5A
				}
				held = append(held, p)
			}
		}
		for _, p := range held {
			bufpool.Put(p)
		}
		refill := genWalkEntries(rng, count, limit)
		for i := range refill {
			if err := c.add(&refill[i]); err != nil {
				t.Fatalf("refill entry %d: %v", i, err)
			}
		}
		for i := range again {
			if !sameWalkEntry(&again[i], &want[i]) {
				t.Fatalf("entry %d changed once its chunk was reset and reused: %s", i, describeWalkEntry(&again[i]))
			}
		}
		next := c.decode(nil)
		for i := range next {
			if !sameWalkEntry(&next[i], &refill[i]) {
				t.Fatalf("reused chunk: entry %d decoded as %s, added %s", i, describeWalkEntry(&next[i]), describeWalkEntry(&refill[i]))
			}
		}
		c.reset()
	})
}

func describeWalkEntry(e *encoding.ManifestEntry) string {
	short := func(s string) string {
		if len(s) > 24 {
			return fmt.Sprintf("%q...(%d bytes)", s[:24], len(s))
		}
		return fmt.Sprintf("%q", s)
	}
	return fmt.Sprintf("{type %d id %d size %d mtime %d mode %o path %s link %s target %d blob %d bytes}",
		e.Type, e.ID, e.Size, e.Mtime, e.Mode, short(e.Path), short(e.LinkPath), e.LinkTarget, len(e.PageCache))
}

// TestSyncWalkChunkRoundTripsHugeEntry adds an entry larger than the
// largest pooled bucket, which takes a block of its own outside the pool,
// between two small entries, and checks all three decode intact and that
// reset releases the block without handing it to the pool.
func TestSyncWalkChunkRoundTripsHugeEntry(t *testing.T) {
	huge := bytes.Repeat([]byte("h"), bufpool.MaxBucket+3)
	entries := []encoding.ManifestEntry{
		{Type: encoding.EntryTypeFile, ID: 1, Mode: 0o4755, Path: "a", LinkTarget: -1},
		{Type: encoding.EntryTypeFile, ID: 2, Mode: 0o7777, Path: "big", PageCache: huge, LinkTarget: -1},
		{Type: encoding.EntryTypeSymlink, ID: 3, Mode: 0o777, Path: "c", LinkPath: "a", LinkTarget: -1},
	}
	c := &walkChunk{recs: make([]walkRec, 0, syncWalkChunk)}
	for i := range entries {
		if err := c.add(&entries[i]); err != nil {
			t.Fatalf("add entry %d: %v", i, err)
		}
	}
	got := c.decode(nil)
	for i := range entries {
		if !sameWalkEntry(&got[i], &entries[i]) {
			t.Fatalf("entry %d decoded as %s, added %s", i, describeWalkEntry(&got[i]), describeWalkEntry(&entries[i]))
		}
	}
	if want := syncWalkEntryOverhead + int64(len(huge)) + 3; syncWalkEntryBytes(&entries[1]) != want {
		t.Fatalf("a %d byte entry is accounted as %d bytes, want %d", len(huge)+3, syncWalkEntryBytes(&entries[1]), want)
	}
	c.reset()
	if len(c.blocks) != 0 || len(c.recs) != 0 {
		t.Fatalf("reset left %d blocks and %d records", len(c.blocks), len(c.recs))
	}
}
