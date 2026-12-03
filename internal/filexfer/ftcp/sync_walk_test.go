package ftcp

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jolynch/tx/internal/filexfer/encoding"
	"github.com/jolynch/tx/internal/filexfer/store"
)

// endlessWalker yields entries until fn fails, counting them, and closes
// started on its first call and exited when it returns.
type endlessWalker struct {
	started, exited chan struct{}
	yielded         atomic.Int64
	err             error
}

func newEndlessWalker() *endlessWalker {
	return &endlessWalker{started: make(chan struct{}), exited: make(chan struct{})}
}

func (w *endlessWalker) walk(_ string, fn func(encoding.WalkResult) error) error {
	close(w.started)
	defer close(w.exited)
	for i := uint64(1); ; i++ {
		e := encoding.ManifestEntry{Type: encoding.EntryTypeFile, ID: i, Path: "f" + strconv.FormatUint(i, 10), LinkTarget: -1}
		if err := fn(encoding.WalkResult{Entry: e}); err != nil {
			w.err = err
			return err
		}
		w.yielded.Add(1)
	}
}

// walkerDeps is realDeps rooted at "/" with walk in place of the
// filesystem walk.
func walkerDeps(t *testing.T, walk encoding.Walker) (Deps, *store.Store) {
	t.Helper()
	st := store.NewStore()
	t.Cleanup(st.Close)
	return NewRuntimeDeps(st, WithRoot("/"), WithWalker(walk)), st
}

func waitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func frameOldManifest(t *testing.T, manifest string) []byte {
	t.Helper()
	var body bytes.Buffer
	cw := encoding.NewFramedBodyWriter(&body, "none", encoding.DefaultBodyChunkSize, 0)
	if _, err := io.WriteString(cw, manifest); err != nil {
		t.Fatalf("frame old manifest: %v", err)
	}
	if err := cw.Close(); err != nil {
		t.Fatalf("close old manifest: %v", err)
	}
	return body.Bytes()
}

func parseSYNCTestRequest(t *testing.T, root string) Request {
	t.Helper()
	req, err := ParseRequest([]byte(fmt.Sprintf(`SYNC %q mode=fast link-mbps=1000 concurrency=8 comp=none`, root)))
	if err != nil {
		t.Fatalf("ParseRequest: %v", err)
	}
	return req
}

// TestHandleSYNCWalksWhileBodyArrives holds the old manifest back until the
// walk has started, so the handler must walk before the body ends. The
// response must match a SYNC whose body was already complete.
func TestHandleSYNCWalksWhileBodyArrives(t *testing.T) {
	root := t.TempDir()
	writeTestFile(t, root, "a.txt", "hello")
	writeTestFile(t, root, "sub/b.txt", "world")
	writeTestFile(t, root, "sub/c.txt", "!")
	oldManifest := runTXFERTest(t, root)
	want, _ := runSYNC(t, realDeps(t, "/"), root, oldManifest, "none", "")

	started := make(chan struct{})
	walk := func(dir string, fn func(encoding.WalkResult) error) error {
		close(started)
		return encoding.WalkManifestEntries(dir, fn)
	}
	deps, _ := walkerDeps(t, walk)

	pr, pw := io.Pipe()
	var out bytes.Buffer
	done := make(chan error, 1)
	go func() {
		done <- handleSYNCWithInput(context.Background(), parseSYNCTestRequest(t, root), pr, &out, deps, nil, syncLimits{maxBodyBytes: defaultMaxSyncBodyBytes})
	}()
	waitClosed(t, started, "the walk to start before the body")
	if _, err := pw.Write(frameOldManifest(t, oldManifest)); err != nil {
		t.Fatalf("write body: %v", err)
	}
	if err := pw.Close(); err != nil {
		t.Fatalf("close body: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("SYNC: %v", err)
	}
	got := unframeManifestWire(t, out.Bytes())
	if stripTransferID(got) != stripTransferID(want) {
		t.Fatalf("overlapped SYNC response differs\ngot:\n%s\nwant:\n%s", got, want)
	}
}

// stripTransferID drops the FM/1 header, whose transfer ID differs per run.
func stripTransferID(manifest string) string {
	if i := bytes.IndexByte([]byte(manifest), '\n'); i >= 0 {
		return sortRMLines(manifest[i+1:])
	}
	return manifest
}

// TestHandleSYNCBadBodyStopsWalk checks that a malformed old manifest stops
// a walk that is still running, writes nothing, and creates no transfer.
func TestHandleSYNCBadBodyStopsWalk(t *testing.T) {
	root := t.TempDir()
	w := newEndlessWalker()
	deps, st := walkerDeps(t, w.walk)

	pr, pw := io.Pipe()
	var out bytes.Buffer
	done := make(chan error, 1)
	go func() {
		done <- handleSYNCWithInput(context.Background(), parseSYNCTestRequest(t, root), pr, &out, deps, nil, syncLimits{maxBodyBytes: defaultMaxSyncBodyBytes, walkBufferBytes: 4096})
	}()
	waitClosed(t, w.started, "the walk to start")
	go func() {
		_, _ = pw.Write(frameOldManifest(t, "F 1 0 0 644 0:3:abc\n\n"))
		_ = pw.Close()
	}()
	err := <-done
	var perr protocolErr
	if !errors.As(err, &perr) || perr.code != "BAD_REQUEST" {
		t.Fatalf("SYNC error = %v, want BAD_REQUEST", err)
	}
	waitClosed(t, w.exited, "the walk to stop")
	if !errors.Is(w.err, errSyncWalkStopped) {
		t.Fatalf("walk ended with %v, want errSyncWalkStopped", w.err)
	}
	if out.Len() != 0 {
		t.Fatalf("SYNC wrote %d response bytes for a bad request", out.Len())
	}
	if got := st.ListTransfers(); len(got) != 0 {
		t.Fatalf("bad SYNC left %d transfers", len(got))
	}
}

// TestSyncWalkFullBufferBlocks checks that a full buffer holds the walk
// back until take drains it, and that every entry arrives once, in order.
func TestSyncWalkFullBufferBlocks(t *testing.T) {
	const total = 200
	var yielded atomic.Int64
	walk := func(_ string, fn func(encoding.WalkResult) error) error {
		for i := uint64(1); i <= total; i++ {
			if err := fn(encoding.WalkResult{Entry: encoding.ManifestEntry{ID: i, Path: "p"}}); err != nil {
				return err
			}
			yielded.Add(1)
		}
		return nil
	}
	deps, _ := walkerDeps(t, walk)
	// Room for two entries: the third push blocks.
	w := startSyncWalk(context.Background(), deps, "/", 2*(syncWalkEntryOverhead+1), nil)
	defer w.stop()

	deadline := time.Now().Add(10 * time.Second)
	for yielded.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond)
	if n := yielded.Load(); n != 2 {
		t.Fatalf("walk yielded %d entries into a two-entry buffer", n)
	}

	var batch []encoding.ManifestEntry
	next := uint64(1)
	for {
		var err error
		batch, err = w.take(batch)
		if err != nil {
			t.Fatalf("take: %v", err)
		}
		if len(batch) == 0 {
			break
		}
		for _, e := range batch {
			if e.ID != next {
				t.Fatalf("entry %d arrived, want %d", e.ID, next)
			}
			next++
		}
	}
	if next != total+1 {
		t.Fatalf("took %d entries, want %d", next-1, total)
	}
}

// TestSyncWalkCancel checks that cancelling the request's context ends a
// walk the handler is waiting on, with the context's error.
func TestSyncWalkCancel(t *testing.T) {
	w := newEndlessWalker()
	deps, _ := walkerDeps(t, w.walk)
	ctx, cancel := context.WithCancel(context.Background())
	walk := startSyncWalk(ctx, deps, "/", 1<<20, nil)
	defer walk.stop()

	var batch []encoding.ManifestEntry
	var err error
	if batch, err = walk.take(batch); err != nil || len(batch) == 0 {
		t.Fatalf("first take = %d entries, %v", len(batch), err)
	}
	cancel()
	for {
		batch, err = walk.take(batch)
		if err != nil || len(batch) == 0 {
			break
		}
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("walk ended with %v, want context.Canceled", err)
	}
	waitClosed(t, w.exited, "the walk to exit")
}

// errSynthPanic is the value a panicking test walk or probe panics with.
const errSynthPanic = "synthetic walk panic"

// TestSyncWalkProbePanicFailsWalk panics in the cache-map=send probe. The
// walk must end with an error rather than crash the process, and its
// goroutine must return.
func TestSyncWalkProbePanicFailsWalk(t *testing.T) {
	w := newEndlessWalker()
	deps, _ := walkerDeps(t, w.walk)
	var probed atomic.Int64
	probe := func(encoding.WalkResult) []byte {
		if probed.Add(1) == 5 {
			panic(errSynthPanic)
		}
		return nil
	}
	walk := startSyncWalk(context.Background(), deps, "/", 1<<20, probe)
	defer walk.stop()
	var batch []encoding.ManifestEntry
	var err error
	taken := 0
	for {
		batch, err = walk.take(batch)
		if err != nil || len(batch) == 0 {
			break
		}
		taken += len(batch)
	}
	if !errors.Is(err, errSyncWalkPanicked) {
		t.Fatalf("walk ended with %v, want errSyncWalkPanicked", err)
	}
	if taken != 4 {
		t.Fatalf("took %d entries before the panic, want 4", taken)
	}
	waitClosed(t, w.exited, "the walk to exit")
	waitClosed(t, walk.exited, "the walk goroutine to exit")
}

// stallEarlyBytes is the early walk buffer of the stalled-reader tests:
// several times syncWalkStreamBytes, so a walk that kept it after its
// request ended would buffer far more than the stream cap.
const stallEarlyBytes int64 = 4 << 20

// fixedEntryBytes is the accounted size of every fixedWalker entry.
var fixedEntryBytes = syncWalkEntryBytes(&encoding.ManifestEntry{Path: "f000000000"})

// fixedWalker yields file entries of one size until fn fails, counting
// the entries fn took. It closes started when the walk begins and waits
// for gate, when set, before its first entry.
type fixedWalker struct {
	gate            func()
	started, exited chan struct{}
	yielded         atomic.Int64
}

func (w *fixedWalker) walk(_ string, fn func(encoding.WalkResult) error) error {
	close(w.started)
	defer close(w.exited)
	if w.gate != nil {
		w.gate()
	}
	for i := uint64(1); ; i++ {
		e := encoding.ManifestEntry{Type: encoding.EntryTypeFile, ID: i, Path: fmt.Sprintf("f%09d", i), LinkTarget: -1}
		if err := fn(encoding.WalkResult{Entry: e}); err != nil {
			return err
		}
		w.yielded.Add(1)
	}
}

var errClientGone = errors.New("client gone")

// stallWriter is a SYNC client that reads allow response bytes and then
// stops reading: later writes block until resume allows more, or fail
// once disconnect is called.
type stallWriter struct {
	mu      sync.Mutex
	cond    sync.Cond
	allow   int64
	written int64
	gone    bool
	waiting bool          // a write is blocked
	stalled chan struct{} // closed when a write first blocks
}

func newStallWriter(allow int64) *stallWriter {
	w := &stallWriter{allow: allow, stalled: make(chan struct{})}
	w.cond.L = &w.mu
	return w
}

func (w *stallWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for !w.gone && w.written+int64(len(p)) > w.allow {
		select {
		case <-w.stalled:
		default:
			close(w.stalled)
		}
		w.waiting = true
		w.cond.Wait()
		w.waiting = false
	}
	if w.gone {
		return 0, errClientGone
	}
	w.written += int64(len(p))
	return len(p), nil
}

func (w *stallWriter) resume(n int64) {
	w.mu.Lock()
	w.allow += n
	w.cond.Broadcast()
	w.mu.Unlock()
}

// blocked reports whether a write is waiting for resume.
func (w *stallWriter) blocked() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.waiting
}

func (w *stallWriter) disconnect() {
	w.mu.Lock()
	w.gone = true
	w.cond.Broadcast()
	w.mu.Unlock()
}

// emitCountDeps counts the entries the SYNC handler has emitted, through
// the file-state updates its manifest emitter sends.
type emitCountDeps struct {
	Deps
	emitted *atomic.Int64
	// discard drops the updates instead of recording them in the store,
	// so the store holds no per-file state.
	discard bool
}

func (d emitCountDeps) RegisterTransferFileState(id string, updates <-chan TransferFileStateUpdate, state uint8) <-chan struct{} {
	if d.discard {
		done := make(chan struct{})
		go func() {
			defer close(done)
			for range updates {
				d.emitted.Add(1)
			}
		}()
		return done
	}
	fwd := make(chan TransferFileStateUpdate, cap(updates))
	go func() {
		defer close(fwd)
		for u := range updates {
			d.emitted.Add(1)
			fwd <- u
		}
	}()
	return d.Deps.RegisterTransferFileState(id, fwd, state)
}

// stalledSYNC runs handleSYNCWithInput over a fixedWalker, with its body
// written through a pipe and its response going to a stallWriter.
type stalledSYNC struct {
	walker  *fixedWalker
	emitted atomic.Int64
	early   int64 // early walk buffer
	out     *stallWriter
	body    []byte
	sent    int
	pw      *io.PipeWriter
	done    chan error
	err     error
	ended   bool
}

type stalledSYNCOpts struct {
	slots chan struct{}
	allow int64 // response bytes read before the client stops reading
	// gate holds the walk's first entry until the request has ended, so
	// an early walk buffers nothing before stream.
	gate bool
	// early is the early walk buffer; 0 selects stallEarlyBytes.
	early int64
	// discardState keeps per-file state out of the store.
	discardState bool
}

func startStalledSYNC(t *testing.T, o stalledSYNCOpts) *stalledSYNC {
	t.Helper()
	root := t.TempDir()
	st := store.NewStore()
	t.Cleanup(st.Close)
	s := &stalledSYNC{
		walker: &fixedWalker{started: make(chan struct{}), exited: make(chan struct{})},
		out:    newStallWriter(o.allow),
		body:   frameOldManifest(t, oneFileOldManifest(t, "a")),
		done:   make(chan error, 1),
		early:  cmp.Or(o.early, stallEarlyBytes),
	}
	if o.gate {
		// The transfer exists once the request has ended and the walk's
		// cap has dropped.
		s.walker.gate = func() {
			deadline := time.Now().Add(10 * time.Second)
			for len(st.ListTransfers()) == 0 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
		}
	}
	deps := emitCountDeps{Deps: NewRuntimeDeps(st, WithRoot("/"), WithWalker(s.walker.walk)), emitted: &s.emitted, discard: o.discardState}
	pr, pw := io.Pipe()
	s.pw = pw
	req := parseSYNCTestRequest(t, root)
	limits := syncLimits{maxBodyBytes: defaultMaxSyncBodyBytes, walkBufferBytes: s.early, earlyWalks: o.slots}
	go func() {
		s.done <- handleSYNCWithInput(context.Background(), req, pr, s.out, deps, nil, limits)
	}()
	t.Cleanup(func() {
		s.out.disconnect()
		_ = pw.Close()
		s.wait(t)
	})
	return s
}

// send writes the body up to byte n, or all of it when n < 0.
func (s *stalledSYNC) send(t *testing.T, n int) {
	t.Helper()
	if n < 0 {
		n = len(s.body)
	}
	if _, err := s.pw.Write(s.body[s.sent:n]); err != nil {
		t.Fatalf("write SYNC body: %v", err)
	}
	s.sent = n
}

// wait waits for the handler to return and for its walk to end.
func (s *stalledSYNC) wait(t *testing.T) error {
	t.Helper()
	if !s.ended {
		select {
		case s.err = <-s.done:
		case <-time.After(10 * time.Second):
			t.Fatal("SYNC handler did not return")
		}
		s.ended = true
		select {
		case <-s.walker.started:
			waitClosed(t, s.walker.exited, "the walk to end")
		default:
		}
	}
	return s.err
}

func (s *stalledSYNC) running() bool {
	select {
	case err := <-s.done:
		s.err, s.ended = err, true
		return false
	default:
		return !s.ended
	}
}

// waitStable waits until every value has held still for a while.
func waitStable(t *testing.T, what string, vals ...func() int64) {
	t.Helper()
	sample := func() []int64 {
		out := make([]int64, len(vals))
		for i, v := range vals {
			out[i] = v()
		}
		return out
	}
	deadline := time.Now().Add(20 * time.Second)
	prev, since := sample(), time.Now()
	for time.Since(since) < 300*time.Millisecond {
		if time.Now().After(deadline) {
			t.Fatalf("%s never settled: %v", what, prev)
		}
		time.Sleep(10 * time.Millisecond)
		if cur := sample(); fmt.Sprint(cur) != fmt.Sprint(prev) {
			prev, since = cur, time.Now()
		}
	}
}

// fillEarly sends half of s's body, waits for its early walk to fill
// its early buffer, and returns how many entries it buffered.
func (s *stalledSYNC) fillEarly(t *testing.T) int64 {
	t.Helper()
	waitClosed(t, s.walker.started, "the walk to start before the body")
	s.send(t, len(s.body)/2)
	waitStable(t, "the early walk", s.walker.yielded.Load)
	y := s.walker.yielded.Load()
	if y*fixedEntryBytes < s.early-fixedEntryBytes {
		t.Fatalf("early walk stopped at %d entries, %d bytes of a %d-byte buffer", y, y*fixedEntryBytes, s.early)
	}
	return y
}

// TestHandleSYNCStalledReaderHoldsStreamCap sends a whole SYNC and stops
// reading its response. Once the request has ended, the walk may buffer
// no more than syncWalkStreamBytes beyond what the handler has taken (at
// most the entries it emitted plus the chunk it holds), not the early
// buffer: whether the walk started after the request, started early but
// buffered nothing before it ended, or filled the early buffer before it
// ended.
func TestHandleSYNCStalledReaderHoldsStreamCap(t *testing.T) {
	streamEntries := syncWalkStreamBytes / fixedEntryBytes
	if stallEarlyBytes/fixedEntryBytes < 2*(streamEntries+syncWalkChunk) {
		t.Fatalf("early buffer of %d entries is too close to the stream cap of %d", stallEarlyBytes/fixedEntryBytes, streamEntries)
	}
	check := func(t *testing.T, s *stalledSYNC) {
		t.Helper()
		waitClosed(t, s.out.stalled, "the response to stall")
		waitStable(t, "the stalled SYNC", s.walker.yielded.Load, s.emitted.Load)
		y, e := s.walker.yielded.Load(), s.emitted.Load()
		if y < streamEntries {
			t.Fatalf("walk stopped at %d entries, short of the %d-entry stream cap", y, streamEntries)
		}
		// e counts the root's entry, which the walk never yields.
		if held := y - (e - 1); held > streamEntries+syncWalkChunk+1 {
			t.Fatalf("stalled SYNC's walk yielded %d entries, handler emitted %d: up to %d buffered, stream cap %d entries plus a %d-entry chunk",
				y, e-1, held, streamEntries, syncWalkChunk)
		}
		if !s.running() {
			t.Fatalf("stalled SYNC returned: %v", s.err)
		}
	}

	t.Run("walk starts after the request", func(t *testing.T) {
		slots := make(chan struct{}, 1)
		slots <- struct{}{}
		s := startStalledSYNC(t, stalledSYNCOpts{slots: slots})
		select {
		case <-s.walker.started:
			t.Fatal("walk started early without a slot")
		case <-time.After(50 * time.Millisecond):
		}
		s.send(t, -1)
		check(t, s)
	})

	t.Run("early walk, request ends first", func(t *testing.T) {
		s := startStalledSYNC(t, stalledSYNCOpts{slots: make(chan struct{}, 1), gate: true})
		waitClosed(t, s.walker.started, "the walk to start before the body")
		s.send(t, -1)
		check(t, s)
	})

	t.Run("early walk fills its buffer before the request ends", func(t *testing.T) {
		s := startStalledSYNC(t, stalledSYNCOpts{slots: make(chan struct{}, 1)})
		before := s.fillEarly(t)
		s.send(t, -1)
		waitClosed(t, s.out.stalled, "the response to stall")
		waitStable(t, "the stalled SYNC", s.walker.yielded.Load, s.emitted.Load)
		// The handler took a few chunks before the client stopped reading,
		// leaving the buffer above the stream cap: the walk may not refill
		// what it took.
		if y, e := s.walker.yielded.Load(), s.emitted.Load(); y != before {
			t.Fatalf("walk yielded %d entries after its request ended with %d buffered (handler emitted %d)", y-before, before, e-1)
		}
	})
}

// TestHandleSYNCEarlyWalkSlotFollowsBuffer checks when a SYNC returns its
// early-walk slot. A SYNC whose response is still streaming returns it
// once the handler has drained the walk's buffer to the stream cap; one
// whose client stopped reading with the early buffer still full keeps it,
// so a fifth SYNC must not walk early; and every SYNC that ends returns
// its slot.
func TestHandleSYNCEarlyWalkSlotFollowsBuffer(t *testing.T) {
	// A client that reads drainBytes reads past every early entry: the
	// manifest lines of a full early buffer come to about 1 MiB.
	const drainBytes = 3 << 20
	fill := func(t *testing.T, slots chan struct{}, allow int64) *stalledSYNC {
		t.Helper()
		s := startStalledSYNC(t, stalledSYNCOpts{slots: slots, allow: allow})
		s.fillEarly(t)
		s.send(t, -1)
		waitClosed(t, s.out.stalled, "the response to stall")
		waitStable(t, "the stalled SYNC", s.walker.yielded.Load, s.emitted.Load)
		return s
	}
	drained := func(t *testing.T, s *stalledSYNC) {
		t.Helper()
		if buffered := s.walker.yielded.Load() - (s.emitted.Load() - 1); buffered*fixedEntryBytes > syncWalkStreamBytes+syncWalkChunk*fixedEntryBytes {
			t.Fatalf("SYNC that read %d bytes still has %d entries buffered", drainBytes, buffered)
		}
	}
	earlyWalk := func(t *testing.T, slots chan struct{}) *stalledSYNC {
		t.Helper()
		s := startStalledSYNC(t, stalledSYNCOpts{slots: slots})
		waitClosed(t, s.walker.started, "a SYNC to walk early")
		return s
	}

	t.Run("drained buffers return their slots mid-response", func(t *testing.T) {
		slots := make(chan struct{}, maxEarlySyncWalks)
		var syncs []*stalledSYNC
		for range maxEarlySyncWalks {
			s := fill(t, slots, drainBytes)
			drained(t, s)
			syncs = append(syncs, s)
		}
		for i, s := range syncs {
			if !s.running() {
				t.Fatalf("SYNC %d returned: %v", i, s.err)
			}
		}
		if n := len(slots); n != 0 {
			t.Fatalf("%d SYNCs whose buffers drained still hold slots", n)
		}
		fifth := earlyWalk(t, slots)
		if n := len(slots); n != 1 {
			t.Fatalf("%d slots held after a fifth SYNC began, want 1", n)
		}
		for _, s := range syncs {
			s.out.disconnect()
			if err := s.wait(t); err == nil || !strings.Contains(err.Error(), errClientGone.Error()) {
				t.Fatalf("disconnected SYNC returned %v", err)
			}
		}
		_ = fifth.pw.Close()
		_ = fifth.wait(t)
		if n := len(slots); n != 0 {
			t.Fatalf("%d slots held after every SYNC ended", n)
		}
	})

	t.Run("full buffers keep their slots", func(t *testing.T) {
		slots := make(chan struct{}, maxEarlySyncWalks)
		var syncs []*stalledSYNC
		for range maxEarlySyncWalks {
			syncs = append(syncs, fill(t, slots, 0))
		}
		if n := len(slots); n != maxEarlySyncWalks {
			t.Fatalf("%d slots held by %d SYNCs whose clients stopped reading with full buffers", n, maxEarlySyncWalks)
		}
		late := startStalledSYNC(t, stalledSYNCOpts{slots: slots})
		select {
		case <-late.walker.started:
			t.Fatal("fifth SYNC walked early while every slot was held")
		case <-time.After(100 * time.Millisecond):
		}
		late.send(t, -1)
		waitClosed(t, late.walker.started, "the fifth SYNC to walk after its request")
		waitClosed(t, late.out.stalled, "the fifth SYNC's response to stall")

		// A client that resumes reading drains the buffer, which returns
		// the slot while the response still streams.
		syncs[0].out.resume(drainBytes)
		waitStable(t, "the resumed SYNC", syncs[0].walker.yielded.Load, syncs[0].emitted.Load)
		drained(t, syncs[0])
		if !syncs[0].running() {
			t.Fatalf("resumed SYNC returned: %v", syncs[0].err)
		}
		if n := len(slots); n != maxEarlySyncWalks-1 {
			t.Fatalf("%d slots held after one SYNC drained its buffer, want %d", n, maxEarlySyncWalks-1)
		}
		// A client that disconnects returns its slot, and the late SYNC,
		// which never held one, returns none.
		late.out.disconnect()
		_ = late.wait(t)
		for i, s := range syncs[1:] {
			s.out.disconnect()
			if err := s.wait(t); err == nil || !strings.Contains(err.Error(), errClientGone.Error()) {
				t.Fatalf("disconnected SYNC returned %v", err)
			}
			if n, want := len(slots), maxEarlySyncWalks-2-i; n != want {
				t.Fatalf("%d slots held after %d stalled SYNCs disconnected, want %d", n, i+1, want)
			}
		}
		next := earlyWalk(t, slots)
		_ = next.pw.Close()
		_ = next.wait(t)
		syncs[0].out.disconnect()
		_ = syncs[0].wait(t)
		if n := len(slots); n != 0 {
			t.Fatalf("%d slots held after every SYNC ended", n)
		}
	})
}

// FuzzSyncWalkHandoff drives the walk buffer through generated
// interleavings: buffers smaller than one entry, entries larger than the
// buffer, a consumer faster or slower than the walk, and a walk that
// fails or a consumer that stops partway. The consumer may lower the cap
// with stream between takes, as the handler does once its request ends.
// Every entry must arrive once, in order, intact; the buffer must never
// hold more than its cap, or than the lowered cap after any push that
// follows stream, except for a single entry; and neither side may wait
// forever. The walk keeps at most syncWalkFreeChunks drained chunks.
func FuzzSyncWalkHandoff(f *testing.F) {
	f.Add(uint64(1), uint16(3000), uint16(0), uint8(0), uint16(0), uint16(0), uint16(0))
	f.Add(uint64(2), uint16(500), uint16(1), uint8(0), uint16(0), uint16(0), uint16(0))
	f.Add(uint64(3), uint16(2048), uint16(4096), uint8(1), uint16(1500), uint16(0), uint16(0))
	f.Add(uint64(4), uint16(1200), uint16(300), uint8(2), uint16(700), uint16(0), uint16(0))
	f.Add(uint64(5), uint16(1), uint16(200), uint8(5), uint16(0), uint16(0), uint16(0))
	f.Add(uint64(7), uint16(1200), uint16(300), uint8(5), uint16(700), uint16(0), uint16(0))
	f.Add(uint64(8), uint16(40), uint16(0), uint8(2), uint16(39), uint16(0), uint16(0))
	f.Add(uint64(6), uint16(0), uint16(0), uint8(1), uint16(0), uint16(0), uint16(0))
	// stream before the first take, as the handler calls it, and partway.
	f.Add(uint64(9), uint16(3000), uint16(8192), uint8(0), uint16(0), uint16(1), uint16(600))
	f.Add(uint64(10), uint16(3000), uint16(0), uint8(0), uint16(0), uint16(1), uint16(600))
	f.Add(uint64(11), uint16(3000), uint16(8192), uint8(0), uint16(0), uint16(1200), uint16(300))
	f.Add(uint64(12), uint16(2000), uint16(4096), uint8(2), uint16(1500), uint16(400), uint16(0))
	f.Add(uint64(13), uint16(2000), uint16(4096), uint8(1), uint16(1500), uint16(100), uint16(200))
	f.Add(uint64(14), uint16(3900), uint16(1000), uint8(12), uint16(0), uint16(1), uint16(600))
	f.Add(uint64(15), uint16(3900), uint16(3000), uint8(12), uint16(0), uint16(1500), uint16(5000))
	f.Fuzz(func(t *testing.T, seed uint64, n uint16, capBytes uint16, end uint8, at uint16, stream uint16, streamCap uint16) {
		n %= 4000
		rng := rand.New(rand.NewSource(int64(seed)))
		paths := make([]string, n)
		for i := range paths {
			size := rng.Intn(40)
			if rng.Intn(16) == 0 {
				// Larger than the whole buffer.
				size = int(capBytes) + rng.Intn(64)
			}
			paths[i] = strconv.Itoa(i) + "/" + strings.Repeat("p", size)
		}
		walkYield, takeYield := rng.Intn(4), rng.Intn(4)
		// Stop only once the walk waits on a full buffer, so stop must
		// wake it.
		parkBeforeStop := end/3%2 == 0
		// Lower the cap only once the walk waits on a full buffer, as when
		// the walk fills its early buffer before the request ends.
		parkBeforeStream := end/6%2 == 0
		// A wide buffer holds more than one chunk, so a take can leave
		// entries behind for a walk that stream must hold back.
		walkCap := int64(capBytes)
		if end/12%2 == 1 {
			walkCap *= 256
		}
		// The consumer lowers the cap to streamCap before its take once it
		// has taken streamAt entries; stream 0 never lowers it.
		streamAt := -1
		if stream > 0 {
			streamAt = int(stream-1) % (int(n) + 1)
		}
		failAt, stopAfter := -1, -1
		switch end % 3 {
		case 1:
			failAt = int(at) % (int(n) + 1)
		case 2:
			stopAfter = int(at) % (int(n) + 1)
		}

		var w *syncWalk
		ready := make(chan struct{})
		var overCap atomic.Value
		// lowered is the cap stream set, -1 until stream returns.
		var lowered atomic.Int64
		lowered.Store(-1)
		walkErr := make(chan error, 1)
		walk := func(_ string, fn func(encoding.WalkResult) error) error {
			<-ready // w is set
			err := func() error {
				for i, p := range paths {
					if i == failAt {
						return errSynthWalk
					}
					if walkYield > 0 && i%walkYield == 0 {
						runtime.Gosched()
					}
					// The cap this push must respect: the walk's cap before
					// it, which only falls, and any cap stream has set.
					w.mu.Lock()
					limit := w.cap
					w.mu.Unlock()
					if l := lowered.Load(); l >= 0 {
						limit = min(limit, l)
					}
					if err := fn(encoding.WalkResult{Entry: encoding.ManifestEntry{ID: uint64(i + 1), Path: p}}); err != nil {
						return err
					}
					w.mu.Lock()
					held := len(w.cur)
					for _, c := range w.full {
						held += len(c.entries)
					}
					if w.bytes > limit && held > 1 && overCap.Load() == nil {
						overCap.Store(fmt.Sprintf("entry %d: buffer holds %d entries in %d bytes, cap %d (stream set %d)", i+1, held, w.bytes, limit, lowered.Load()))
					}
					w.mu.Unlock()
				}
				if failAt == len(paths) {
					return errSynthWalk
				}
				return nil
			}()
			walkErr <- err
			return err
		}
		deps, _ := walkerDeps(t, walk)
		w = startSyncWalk(context.Background(), deps, "/", walkCap, nil)
		close(ready)

		// waitWalkParked waits briefly until the walk has finished or
		// cannot push its next entry, given the first pulled entries have
		// left the buffer.
		waitWalkParked := func(pulled int) {
			deadline := time.Now().Add(50 * time.Millisecond)
			for time.Now().Before(deadline) {
				w.mu.Lock()
				next := pulled + len(w.cur)
				for _, c := range w.full {
					next += len(c.entries)
				}
				parked := w.done
				if next < len(paths) && next != failAt {
					e := encoding.ManifestEntry{Path: paths[next]}
					parked = parked || w.bytes > 0 && w.bytes+syncWalkEntryBytes(&e) > w.cap
				}
				w.mu.Unlock()
				if parked {
					return
				}
				time.Sleep(20 * time.Microsecond)
			}
		}

		type result struct {
			taken, pulled int
			err           error
			fail          string
		}
		done := make(chan result, 1)
		go func() {
			var r result
			var batch []encoding.ManifestEntry
			defer func() { done <- r }()
			// The handler stops the walk on every return; a consumer that
			// stops partway does so with entries still buffered.
			defer func() {
				if parkBeforeStop && r.fail == "" && r.taken == stopAfter {
					waitWalkParked(r.pulled)
				}
				w.stop()
			}()
			// floor is the buffer's size after the last take once stream
			// has run. Above the lowered cap the walk may not push, so the
			// buffer may grow past floor only to the cap, or to one entry.
			var floor int64
			for r.taken != stopAfter {
				switch {
				case streamAt >= 0 && r.taken >= streamAt && lowered.Load() < 0:
					// The handler's walk has usually filled its buffer by
					// the time the request ends.
					if parkBeforeStream {
						waitWalkParked(r.pulled)
					}
					w.stream(int64(streamCap))
					lowered.Store(int64(streamCap))
					floor = w.buffered()
				case lowered.Load() >= 0:
					w.mu.Lock()
					held := len(w.cur)
					for _, c := range w.full {
						held += len(c.entries)
					}
					grew := w.bytes > floor && w.bytes > int64(streamCap) && held > 1
					size := w.bytes
					w.mu.Unlock()
					if grew {
						r.fail = fmt.Sprintf("after stream(%d), buffer grew from %d to %d bytes in %d entries", streamCap, floor, size, held)
						return
					}
				}
				batch, r.err = w.take(batch)
				w.mu.Lock()
				free := len(w.free)
				w.mu.Unlock()
				if free > syncWalkFreeChunks {
					r.fail = fmt.Sprintf("walk keeps %d spare chunks, want at most %d", free, syncWalkFreeChunks)
					return
				}
				if r.err != nil || len(batch) == 0 {
					return
				}
				if lowered.Load() >= 0 {
					floor = w.buffered()
				}
				r.pulled += len(batch)
				for _, e := range batch {
					if r.taken >= len(paths) || e.ID != uint64(r.taken+1) || e.Path != paths[r.taken] {
						r.fail = fmt.Sprintf("entry %d arrived as ID %d path %q", r.taken+1, e.ID, e.Path)
						return
					}
					r.taken++
					if r.taken == stopAfter {
						return
					}
					if takeYield > 0 && r.taken%takeYield == 0 {
						runtime.Gosched()
					}
				}
			}
		}()
		var r result
		select {
		case r = <-done:
		case <-time.After(8 * time.Second):
			buf := make([]byte, 1<<20)
			t.Fatalf("walk handoff hung\n%s", buf[:runtime.Stack(buf, true)])
		}
		if r.fail != "" {
			t.Fatal(r.fail)
		}
		select {
		case <-w.exited:
		case <-time.After(8 * time.Second):
			t.Fatal("walk goroutine did not exit")
		}
		if msg := overCap.Load(); msg != nil {
			t.Fatal(msg)
		}
		werr := <-walkErr
		switch {
		case stopAfter >= 0 && stopAfter < int(n):
			if r.taken != stopAfter || (werr != nil && !errors.Is(werr, errSyncWalkStopped)) {
				t.Fatalf("stopped after %d of %d entries: took %d, walk ended with %v", stopAfter, n, r.taken, werr)
			}
		case failAt >= 0:
			if r.taken != failAt || !errors.Is(r.err, errSynthWalk) {
				t.Fatalf("walk failing at %d: took %d entries, take ended with %v", failAt, r.taken, r.err)
			}
		default:
			if r.taken != int(n) || r.err != nil {
				t.Fatalf("took %d of %d entries, take ended with %v", r.taken, n, r.err)
			}
		}
	})
}
