package fsync

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jolynch/tx/internal/faults"
	"github.com/jolynch/tx/internal/filexfer/encoding"
	"github.com/jolynch/tx/internal/idset"
	"github.com/jolynch/tx/internal/sysio"
)

const (
	backgroundSyncMemoryCapPercent       = 80
	backgroundSyncMaxBatchFiles          = 4096
	backgroundSyncFallbackCapBytes int64 = 8 << 30
	// maxReportedSyncFailures caps the paths stop's error names; the
	// per-file stderr line names every one.
	maxReportedSyncFailures    = 20
	fsyncProgressCountWidth    = 6
	fsyncProgressBytesWidth    = 10
	fsyncProgressDurationWidth = 5
)

// The background fdatasync pool starts MinWorkers workers and adds one each
// time the queue head waits growDelay with no worker free, up to its cap.
// MaxWorkers is the default and largest cap; ext4 merges journal commits up
// to a few hundred concurrent callers.
const (
	MinWorkers = 4
	MaxWorkers = 256
)

// growDelay is about one fdatasync on a fast SSD: a head that waits longer
// means every worker is stuck on the disk, not merely between requests.
const growDelay = time.Millisecond

// ErrSyncFailed marks stop's error when a background fdatasync failed: those
// files may not be durable. ErrDrainIncomplete marks it when ctx ended the
// drain first, so the durability of the files still queued is unknown.
var (
	ErrSyncFailed      = errors.New("background fdatasync failed")
	ErrDrainIncomplete = errors.New("background fdatasync drain incomplete")
)

// markedError reads as msg and matches mark under errors.Is, so a sentinel
// classifies an error without adding its own text to the message.
type markedError struct {
	msg  string
	mark error
}

func (e *markedError) Error() string        { return e.msg }
func (e *markedError) Is(target error) bool { return target == e.mark }

// SyncWorker manages per-file durability work after writes complete.
type SyncWorker struct {
	background *backgroundSyncer
	inlineSync bool
	faults     *faults.Injector
}

// Option configures StartSyncWorker and SyncfsDir.
type Option func(*options)

type options struct {
	faults     *faults.Injector
	maxWorkers int
	// fdatasync replaces the gated fdatasync call; tests set it to observe
	// the pool's concurrency.
	fdatasync func(*faults.Injector, int) error
}

// WithFaults gates the worker's syscalls behind inj; nil, the default,
// disables fault injection.
func WithFaults(inj *faults.Injector) Option {
	return func(o *options) { o.faults = inj }
}

// WithMaxWorkers caps how many background fdatasync calls may run at once.
// Concurrent calls let the filesystem merge journal commits. n is clamped to
// [1, MaxWorkers]; the default is MaxWorkers. Inline and disabled modes
// ignore it.
func WithMaxWorkers(n int) Option {
	return func(o *options) { o.maxWorkers = n }
}

// withFdatasync replaces the gated fdatasync call; tests use it to observe
// the pool.
func withFdatasync(fn func(*faults.Injector, int) error) Option {
	return func(o *options) { o.fdatasync = fn }
}

// clampWorkers limits n to [1, MaxWorkers].
func clampWorkers(n int) int {
	return min(max(n, 1), MaxWorkers)
}

func applyOptions(opts []Option) options {
	o := options{maxWorkers: MaxWorkers, fdatasync: sysio.Fdatasync}
	for _, opt := range opts {
		opt(&o)
	}
	o.maxWorkers = clampWorkers(o.maxWorkers)
	return o
}

type SyncSnapshot struct {
	PendingBytes int64
	PendingFiles int64
	SyncedBytes  int64
	SyncedFiles  int64
}

// StartSyncWorker starts a background sync worker. The returned stop function
// must be called when the operation completes; it closes the enqueue path,
// drains pending syncs until either the worker finishes or ctx is canceled, and
// logs a summary to stderr. When ctx ends the drain, the workers close the
// descriptors still queued without syncing them, and stop still waits for
// the in-flight calls to return and every worker to exit. Stop returns an
// error wrapping ErrSyncFailed that names the files a background batch failed
// to sync. A file's ACK precedes its background sync, so this error is the
// only report of the failure. A drain that ctx cuts short warns, and returns
// ErrDrainIncomplete joined with every recorded failure, including those of
// the calls in flight at the cut.
//
// fsyncInterval controls behavior:
//   - 0: inline fdatasync (the sync callback blocks until fdatasync completes)
//   - >0: background batch fdatasync (enqueue to channel, batch every N bytes),
//     with a worker pool that grows under backlog up to WithMaxWorkers
//   - <0: no per-file fdatasync
//
// If noSync is true, all per-file syncing is disabled and stop is a no-op.
func StartSyncWorker(fsyncInterval int64, noSync bool, progressInterval time.Duration, stderr io.Writer, opts ...Option) (*SyncWorker, func(context.Context) error) {
	o := applyOptions(opts)
	worker := &SyncWorker{faults: o.faults}
	noop := func(context.Context) error { return nil }
	if noSync {
		return worker, noop
	}
	switch {
	case fsyncInterval == 0:
		worker.inlineSync = true
		return worker, noop
	case fsyncInterval > 0:
		worker.background = newBackgroundSyncer(fsyncInterval, stderr, o)
		return worker, func(ctx context.Context) error { return worker.background.stop(ctx, progressInterval, stderr) }
	default:
		return worker, noop
	}
}

// Unsynced returns how many distinct files background batches failed to
// sync. Stop reports them too; this count is for callers that check after it.
func (w *SyncWorker) Unsynced() int64 {
	if w == nil || w.background == nil {
		return 0
	}
	return w.background.unsynced.Load()
}

// Failed returns the IDs of the files whose background sync failed. Stop's
// error names only the first few paths; callers that repair the files use this
// full set. It holds IDs rather than paths so that a disk that fails every
// sync costs bits, not a string per file.
func (w *SyncWorker) Failed() idset.Set {
	if w == nil || w.background == nil {
		return idset.Set{}
	}
	return w.background.failedIDs()
}

// SyncOutput returns a sync callback for fd. The returned function is intended
// to run after all writes complete but before fd is closed.
//
// The state of fd at callback time is important: the file descriptor must still
// be valid and positioned at the final write offset for this output. offset
// must be the starting write offset for the same output segment, because the
// background sync path uses currentPosition-offset to account for written bytes.
// id is the output's file ID, which Failed reports if its background sync
// fails; path names it in stop's error and log line.
func (w *SyncWorker) SyncOutput(fd *os.File, offset int64, id uint64, path string) func() error {
	if w == nil || fd == nil {
		return func() error { return nil }
	}
	return func() error {
		if w.background != nil {
			dupFD, err := sysio.Dup(w.faults, int(fd.Fd()))
			if err != nil {
				return fdatasync(w.faults, int(fd.Fd()))
			}
			pos, _ := fd.Seek(0, io.SeekCurrent)
			written := pos - offset
			if written < 0 {
				written = 0
			}
			w.background.enqueue(dupFD, written, id, path)
			return nil
		}
		if w.inlineSync {
			return fdatasync(w.faults, int(fd.Fd()))
		}
		return nil
	}
}

// fdatasync syncs fd behind inj's gate.
func fdatasync(inj *faults.Injector, fd int) error {
	return sysio.Fdatasync(inj, fd)
}

// SyncfsDir issues a best-effort syncfs against dir and returns when either
// syncfs completes or ctx is done. It prints the outcome to stderr and
// returns an error carrying the same text when the sync failed, timed out,
// or was canceled, so a caller can record that durability is unconfirmed.
func SyncfsDir(ctx context.Context, dir string, progressInterval time.Duration, stderr io.Writer, opts ...Option) error {
	inj := applyOptions(opts).faults
	if ctx == nil {
		ctx = context.Background()
	}
	displayPath := dir
	if absPath, err := filepath.Abs(dir); err == nil {
		displayPath = absPath
	}
	fd, err := sysio.OpenDir(dir) //nolint:forbidigo // Durability setup; the syncfs gate runs below.
	if err != nil {
		msg := fmt.Sprintf("final-syncfs: [%s] open failed: %v", displayPath, err)
		fmt.Fprintln(stderr, msg)
		return errors.New(msg)
	}
	start := time.Now()
	done := make(chan error, 1)
	// The goroutine owns fd: closing it here on a timeout could let a late
	// syncfs run on a reused descriptor. The syncfs hook is read before it
	// starts, so a late goroutine cannot call a hook a later test installed.
	syncfs := loadSyncfsFunc()
	go func() {
		defer sysio.Close(fd)
		if err := inj.Sys(faults.SysSyncfs); err != nil {
			done <- err
			return
		}
		done <- syncfs(fd)
	}()
	finished := func(err error) error {
		elapsed := time.Since(start).Round(time.Millisecond)
		if err == nil {
			fmt.Fprintf(stderr, "final-syncfs: [%s] filesystem sync completed in %s\n", displayPath, elapsed)
			return nil
		}
		msg := fmt.Sprintf("final-syncfs: [%s] filesystem sync failed after %s: %v", displayPath, elapsed, err)
		fmt.Fprintln(stderr, msg)
		return errors.New(msg)
	}
	ended := func() error {
		elapsed := time.Since(start).Round(time.Millisecond)
		msg := fmt.Sprintf("final-syncfs: [%s] filesystem sync canceled after %s: %v", displayPath, elapsed, ctx.Err())
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			msg = fmt.Sprintf("final-syncfs: [%s] filesystem sync timed out after %s. Data may not yet be durable on disk", displayPath, elapsed)
		}
		fmt.Fprintln(stderr, "WARNING: "+msg)
		return errors.New(msg)
	}
	var tick <-chan time.Time
	if progressInterval > 0 {
		ticker := time.NewTicker(progressInterval)
		defer ticker.Stop()
		tick = ticker.C
	}
	for {
		select {
		case err := <-done:
			return finished(err)
		case <-ctx.Done():
			return ended()
		case <-tick:
			fmt.Fprintf(stderr, "final-syncfs: [%s] waiting %s outstanding=0 files\n", displayPath, time.Since(start).Round(time.Millisecond))
		}
	}
}

type syncfsFuncType func(int) error

var syncfsFunc atomic.Value

func init() {
	syncfsFunc.Store(syncfsFuncType(func(fd int) error {
		// SyncfsDir gates the call before reaching this test hook.
		return sysio.Syncfs(nil, fd)
	}))
}

func loadSyncfsFunc() syncfsFuncType {
	return syncfsFunc.Load().(syncfsFuncType)
}

// backgroundSyncer moves fdatasync off the download→ack critical path. A single
// reader goroutine drains dup'd file descriptors, forms batches, dedupes each
// batch by inode, and queues the distinct files for a pool of sync workers,
// without ever waiting for one. The pool grows under backlog and never
// shrinks. The byte threshold grows under backlog up to a fraction of system
// memory (8 GiB if unknown), and a batch closes at 4096 files.
type backgroundSyncer struct {
	ch   chan syncRequest
	work chan syncRequest // to the pool of sync workers
	done chan struct{}
	// abort closes when stop's ctx ends the drain; workers then close the
	// remaining descriptors without syncing them.
	abort     chan struct{}
	abortOnce sync.Once
	// Only run adds to wg and waits on it, after it closes work, so no Add
	// races the Wait. Only run writes started.
	wg         sync.WaitGroup
	maxWorkers int
	started    atomic.Int64
	fdatasync  func(*faults.Injector, int) error
	seen       map[fileKey]struct{} // dedupe's per-batch set, reused
	// logMu serializes stderr lines from the workers, the reader, and stop,
	// since stderr need not be safe for concurrent use.
	logMu         sync.Mutex
	baseThreshold int64
	maxThreshold  int64
	maxBatchFiles int
	synced        atomic.Int64
	syncedFiles   atomic.Int64
	abandoned     atomic.Int64 // files an aborted drain closed unsynced
	pendingBytes  atomic.Int64
	pendingFiles  atomic.Int64
	peakBytes     atomic.Int64
	peakFiles     atomic.Int64
	currentBatch  atomic.Int64
	peakBatch     atomic.Int64
	// unsynced counts the distinct files whose fdatasync failed; a split
	// file syncs one descriptor per window, so it can fail more than once.
	// failedPaths keeps the first maxReportedSyncFailures for stop's error.
	unsynced    atomic.Int64
	failedMu    sync.Mutex
	failed      idset.Set
	failedPaths []string
	faults      *faults.Injector
}

type fileKey struct{ dev, ino uint64 }

type syncRequest struct {
	fd   int
	size int64
	id   uint64
	path string
}

func newBackgroundSyncer(threshold int64, stderr io.Writer, o options) *backgroundSyncer {
	bs := &backgroundSyncer{
		faults:        o.faults,
		ch:            make(chan syncRequest, 1024),
		work:          make(chan syncRequest),
		done:          make(chan struct{}),
		abort:         make(chan struct{}),
		maxWorkers:    o.maxWorkers,
		fdatasync:     o.fdatasync,
		seen:          make(map[fileKey]struct{}),
		baseThreshold: threshold,
		maxThreshold:  maxAdaptiveThreshold(threshold),
		maxBatchFiles: backgroundSyncMaxBatchFiles,
	}
	bs.currentBatch.Store(threshold)
	bs.peakBatch.Store(threshold)
	go bs.run(bs.logWriter(stderr))
	return bs
}

// startWorker adds one worker that drains bs.work until run closes it,
// which run does only after its last batch. Only run calls it.
func (bs *backgroundSyncer) startWorker(stderr io.Writer) {
	bs.started.Add(1)
	bs.wg.Go(func() {
		for req := range bs.work {
			bs.syncOne(req, stderr)
		}
	})
}

// lockedWriter serializes writes to w under mu.
type lockedWriter struct {
	mu *sync.Mutex
	w  io.Writer
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

// logWriter returns stderr wrapped so the workers, the reader, and stop
// write whole lines without interleaving.
func (bs *backgroundSyncer) logWriter(stderr io.Writer) io.Writer {
	if stderr == nil {
		return io.Discard
	}
	return &lockedWriter{mu: &bs.logMu, w: stderr}
}

// run forms batches from bs.ch and feeds their distinct inodes to the
// workers through its own FIFO. It selects on both the next request and a
// free worker, so it never waits on a disk flush, and neither does
// SyncOutput. It starts min(MinWorkers, maxWorkers) workers and adds one
// whenever the queue head has waited growDelay for a worker, up to the cap.
//
// The backlog is unbounded: each queued file holds a dup'd descriptor until
// its sync finishes, so RLIMIT_NOFILE is the ceiling.
func (bs *backgroundSyncer) run(stderr io.Writer) {
	defer close(bs.done)
	for range min(MinWorkers, bs.maxWorkers) {
		bs.startWorker(stderr)
	}
	var batch, queue []syncRequest
	var batchBytes int64
	head := 0 // queue[head:] waits for a worker
	in, abort := bs.ch, bs.abort
	// grow is armed while a head waits and the pool is below its cap. A
	// handoff stops it, so it fires only for a head no worker took within
	// growDelay; new input does not re-arm it.
	grow := time.NewTimer(growDelay)
	grow.Stop()
	defer grow.Stop()
	armed := false
	for in != nil || head < len(queue) {
		var out chan<- syncRequest
		var next syncRequest
		if head < len(queue) {
			out, next = bs.work, queue[head]
		}
		canGrow := out != nil && bs.started.Load() < int64(bs.maxWorkers)
		switch {
		case canGrow && !armed:
			grow.Reset(growDelay)
			armed = true
		case !canGrow && armed:
			grow.Stop()
			armed = false
		}
		var growC <-chan time.Time
		if armed {
			growC = grow.C
		}
		select {
		case req, ok := <-in:
			if !ok {
				in = nil
				queue = bs.dedupe(batch, queue)
				batch = batch[:0]
				continue
			}
			batch = append(batch, req)
			batchBytes += req.size
			threshold := adaptiveThreshold(bs.baseThreshold, bs.pendingBytes.Load(), bs.maxThreshold)
			bs.updateBatchThreshold(threshold, stderr)
			if batchBytes >= threshold || len(batch) >= bs.maxBatchFiles {
				queue = bs.dedupe(batch, queue)
				bs.updateBatchThreshold(adaptiveThreshold(bs.baseThreshold, bs.pendingBytes.Load(), bs.maxThreshold), nil)
				batch = batch[:0]
				batchBytes = 0
			}
		case out <- next:
			if armed {
				// The next head starts its own wait.
				grow.Stop()
				armed = false
			}
			queue[head] = syncRequest{}
			head++
			queue, head = compactQueue(queue, head)
		case <-growC:
			// The new worker takes the head on the next pass.
			armed = false
			bs.startWorker(stderr)
		case <-abort:
			// stop gave up on the drain: close what still waits unsynced.
			abort = nil
			for _, req := range queue[head:] {
				bs.abandon(req)
			}
			clear(queue)
			queue, head = queue[:0], 0
		}
	}
	close(bs.work)
	bs.wg.Wait()
	// Reset currentBatch after all async workers drain so stop() reports the
	// steady-state threshold rather than the last backlog-inflated value.
	bs.updateBatchThreshold(adaptiveThreshold(bs.baseThreshold, bs.pendingBytes.Load(), bs.maxThreshold), nil)
}

// compactQueue reuses queue's backing array: it empties a drained queue, and
// moves the waiting tail to the front once the consumed head is the larger
// part, so the FIFO's memory tracks its backlog without allocating per
// request.
func compactQueue(queue []syncRequest, head int) ([]syncRequest, int) {
	if head == len(queue) {
		return queue[:0], 0
	}
	if head >= 1024 && 2*head >= len(queue) {
		n := copy(queue, queue[head:])
		clear(queue[n:])
		return queue[:n], 0
	}
	return queue, head
}

// dedupe appends each distinct inode of batch to queue and closes descriptors
// whose inode the batch already syncs. After an abort it closes them all
// unsynced.
func (bs *backgroundSyncer) dedupe(batch, queue []syncRequest) []syncRequest {
	clear(bs.seen)
	aborted := false
	select {
	case <-bs.abort:
		aborted = true
	default:
	}
	for _, req := range batch {
		if aborted {
			bs.abandon(req)
			continue
		}
		// Dedupe by inode when fstat works; without it, sync the descriptor
		// anyway rather than skip a file that may share no inode.
		dev, ino, statErr := sysio.FileID(bs.faults, req.fd)
		key := fileKey{dev, ino}
		if statErr == nil {
			if _, dup := bs.seen[key]; dup {
				// The inode's first descriptor syncs it.
				bs.finish(req)
				continue
			}
			bs.seen[key] = struct{}{}
		}
		queue = append(queue, req)
	}
	return queue
}

// syncOne syncs and closes one queued descriptor. After an abort it closes
// the descriptor without syncing it: stop has already reported that the
// drain ended early.
func (bs *backgroundSyncer) syncOne(req syncRequest, stderr io.Writer) {
	select {
	case <-bs.abort:
		bs.abandon(req)
		return
	default:
	}
	// No retry: after a failed fdatasync the kernel may have dropped the
	// dirty pages, so a second call can succeed without the data.
	if err := bs.fdatasync(bs.faults, req.fd); err != nil {
		bs.recordFailure(req.id, req.path)
		fmt.Fprintf(stderr, "background fdatasync: %s: %v\n", req.path, err)
	}
	bs.finish(req)
}

// abandon closes a descriptor that an aborted drain will not sync. It removes
// the file from the pending counts and counts it as abandoned, not synced.
func (bs *backgroundSyncer) abandon(req syncRequest) {
	sysio.Close(req.fd)
	bs.pendingBytes.Add(-req.size)
	bs.pendingFiles.Add(-1)
	bs.abandoned.Add(1)
}

func (bs *backgroundSyncer) finish(req syncRequest) {
	sysio.Close(req.fd)
	bs.pendingBytes.Add(-req.size)
	bs.pendingFiles.Add(-1)
	bs.synced.Add(req.size)
	bs.syncedFiles.Add(1)
}

func (bs *backgroundSyncer) recordFailure(id uint64, path string) {
	bs.failedMu.Lock()
	defer bs.failedMu.Unlock()
	if !bs.failed.Add(id) {
		return
	}
	bs.unsynced.Add(1)
	if len(bs.failedPaths) < maxReportedSyncFailures {
		bs.failedPaths = append(bs.failedPaths, path)
	}
}

// failedIDs returns a copy of the failed file IDs.
func (bs *backgroundSyncer) failedIDs() idset.Set {
	bs.failedMu.Lock()
	defer bs.failedMu.Unlock()
	return bs.failed.Clone()
}

// failedErr returns an error naming the files whose sync failed, or nil.
func (bs *backgroundSyncer) failedErr() error {
	bs.failedMu.Lock()
	defer bs.failedMu.Unlock()
	n := bs.failed.Len()
	if n == 0 {
		return nil
	}
	noun := "files"
	if n == 1 {
		noun = "file"
	}
	list := strings.Join(bs.failedPaths, ", ")
	if more := n - len(bs.failedPaths); more > 0 {
		list += fmt.Sprintf(", and %d more (see the background fdatasync lines above)", more)
	}
	return &markedError{msg: fmt.Sprintf("%d %s failed to sync and may not be durable: %s", n, noun, list), mark: ErrSyncFailed}
}

func (bs *backgroundSyncer) enqueue(fd int, size int64, id uint64, path string) {
	pendingBytes := bs.pendingBytes.Add(size)
	pendingFiles := bs.pendingFiles.Add(1)
	updateMaxAtomic(&bs.peakBytes, pendingBytes)
	updateMaxAtomic(&bs.peakFiles, pendingFiles)
	bs.ch <- syncRequest{fd: fd, size: size, id: id, path: path}
}

func (bs *backgroundSyncer) snapshot() SyncSnapshot {
	return SyncSnapshot{
		PendingBytes: bs.pendingBytes.Load(),
		PendingFiles: bs.pendingFiles.Load(),
		SyncedBytes:  bs.synced.Load(),
		SyncedFiles:  bs.syncedFiles.Load(),
	}
}

func (bs *backgroundSyncer) stop(ctx context.Context, progressInterval time.Duration, stderr io.Writer) error {
	if ctx == nil {
		ctx = context.Background()
	}
	stderr = bs.logWriter(stderr)
	close(bs.ch)
	start := time.Now()
	elapsed, err := waitForBackgroundSyncDrain(ctx, bs.done, bs.snapshot, progressInterval, stderr, start)
	if err != nil {
		bs.abortOnce.Do(func() { close(bs.abort) })
		snap := bs.snapshot()
		msg := fmt.Sprintf("background-fsync: drain canceled after %s: %v pending=%s/%d files synced=%s",
			elapsed.Round(time.Millisecond),
			err,
			encoding.HumanBytes(snap.PendingBytes),
			snap.PendingFiles,
			encoding.HumanBytes(snap.SyncedBytes))
		fmt.Fprintln(stderr, "WARNING: "+msg)
		// The syncs in flight finish and their workers exit; the queued
		// files are closed unsynced. A process cannot exit while a thread
		// is inside fdatasync, so this wait adds no new hang.
		<-bs.done
		return errors.Join(bs.failedErr(), &markedError{msg: msg, mark: ErrDrainIncomplete})
	}
	fmt.Fprintf(stderr, "background-fsync: drained in %s, synced=%s pending=%s/%d files peak=%s/%d files batch=%s peak-batch=%s cap=%s workers=%d\n",
		elapsed.Round(time.Millisecond),
		encoding.HumanBytes(bs.synced.Load()),
		encoding.HumanBytes(bs.pendingBytes.Load()),
		bs.pendingFiles.Load(),
		encoding.HumanBytes(bs.peakBytes.Load()),
		bs.peakFiles.Load(),
		encoding.HumanBytes(bs.currentBatch.Load()),
		encoding.HumanBytes(bs.peakBatch.Load()),
		encoding.HumanBytes(bs.maxThreshold),
		bs.started.Load())
	return bs.failedErr()
}

func waitForBackgroundSyncDrain(ctx context.Context, done <-chan struct{}, snapshot func() SyncSnapshot, progressInterval time.Duration, stderr io.Writer, start time.Time) (time.Duration, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if progressInterval <= 0 {
		select {
		case <-done:
			return time.Since(start), nil
		case <-ctx.Done():
			return time.Since(start), ctx.Err()
		}
	}
	ticker := time.NewTicker(progressInterval)
	defer ticker.Stop()
	prevSnap := snapshot()
	prevTime := start
	for {
		select {
		case <-done:
			return time.Since(start), nil
		case <-ctx.Done():
			return time.Since(start), ctx.Err()
		case <-ticker.C:
			snap := snapshot()
			now := time.Now()
			fmt.Fprintln(stderr, formatFsyncProgressLine(ctx, prevSnap, snap, prevTime, now))
			prevSnap = snap
			prevTime = now
		}
	}
}

func formatFsyncProgressLine(ctx context.Context, prev SyncSnapshot, snap SyncSnapshot, prevTime time.Time, now time.Time) string {
	doneFiles := clampInt64(snap.SyncedFiles, 0, snap.SyncedFiles+snap.PendingFiles)
	totalFiles := clampMinInt64(snap.SyncedFiles+snap.PendingFiles, 0)
	doneBytes := clampInt64(snap.SyncedBytes, 0, snap.SyncedBytes+snap.PendingBytes)
	totalBytes := clampMinInt64(snap.SyncedBytes+snap.PendingBytes, 0)

	var pctFiles float64
	if totalFiles > 0 {
		pctFiles = clampPercent(float64(doneFiles) * 100 / float64(totalFiles))
	}
	var pctBytes float64
	if totalBytes > 0 {
		pctBytes = clampPercent(float64(doneBytes) * 100 / float64(totalBytes))
	}

	etaDisplay := fixedWidthFsyncDurationNA()
	if remainingBytes := totalBytes - doneBytes; remainingBytes > 0 {
		if dt := now.Sub(prevTime).Seconds(); dt > 0 {
			rateBps := float64(snap.SyncedBytes-prev.SyncedBytes) / dt
			if rateBps > 0 {
				etaDisplay = fixedWidthFsyncDuration(time.Duration(float64(remainingBytes) / rateBps * float64(time.Second)))
			}
		}
	}
	budgetDisplay := fixedWidthFsyncDurationNA()
	if deadline, ok := ctx.Deadline(); ok {
		budgetDisplay = fixedWidthFsyncDuration(deadline.Sub(now))
	}

	return fmt.Sprintf(
		"fsync-progress:[%6s/%6s](%5.1f%%) [%s/%s](%5.1f%%) [eta:%s]@[budget:%s]",
		encoding.HumanCount(uint64(doneFiles), fsyncProgressCountWidth),
		encoding.HumanCount(uint64(totalFiles), fsyncProgressCountWidth),
		pctFiles,
		encoding.HumanBytesFixedWidth(doneBytes, fsyncProgressBytesWidth),
		encoding.HumanBytesFixedWidth(totalBytes, fsyncProgressBytesWidth),
		pctBytes,
		etaDisplay,
		budgetDisplay,
	)
}

func fixedWidthFsyncDuration(d time.Duration) string {
	return fmt.Sprintf("%*s", fsyncProgressDurationWidth, compactFsyncDuration(d))
}

func fixedWidthFsyncDurationNA() string {
	return fmt.Sprintf("%*s", fsyncProgressDurationWidth, "n/a")
}

func compactFsyncDuration(d time.Duration) string {
	if d <= 0 {
		return "0s"
	}
	seconds := d.Round(time.Second).Seconds()
	switch {
	case seconds < 60:
		return fmt.Sprintf("%.0fs", seconds)
	case seconds < 60*60:
		return fmt.Sprintf("%.1fm", seconds/60)
	case seconds < 24*60*60:
		return fmt.Sprintf("%.1fh", seconds/3600)
	case seconds < 7*24*60*60:
		return fmt.Sprintf("%.1fd", seconds/(24*3600))
	default:
		return fmt.Sprintf("%.1fw", seconds/(7*24*3600))
	}
}

func clampPercent(pct float64) float64 {
	if pct < 0 {
		return 0
	}
	if pct > 100 {
		return 100
	}
	return pct
}

func clampMinInt64(v int64, min int64) int64 {
	if v < min {
		return min
	}
	return v
}

func clampInt64(v int64, min int64, max int64) int64 {
	if max < min {
		max = min
	}
	if v < min {
		return min
	}
	if v > max {
		return max
	}
	return v
}

// updateBatchThreshold sets the batch threshold and, when stderr is
// non-nil, logs growth past the peak. Only the caller whose swap sets the
// threshold raises the peak, which starts equal to it, so a caller finding
// the threshold already set cannot raise the peak first and hide the log.
func (bs *backgroundSyncer) updateBatchThreshold(threshold int64, stderr io.Writer) {
	for {
		current := bs.currentBatch.Load()
		if current == threshold {
			return
		}
		if !bs.currentBatch.CompareAndSwap(current, threshold) {
			continue
		}
		peakUpdated := updateMaxAtomic(&bs.peakBatch, threshold)
		if threshold > current && peakUpdated && stderr != nil {
			fmt.Fprintf(stderr, "background-fsync: disk falling behind, growing batch threshold %s -> %s pending=%s cap=%s\n",
				encoding.HumanBytes(current),
				encoding.HumanBytes(threshold),
				encoding.HumanBytes(bs.pendingBytes.Load()),
				encoding.HumanBytes(bs.maxThreshold))
		}
		return
	}
}

// adaptiveThreshold returns the smallest power-of-two multiple of
// baseThreshold that is at least as large as pendingBytes, capped at
// maxThreshold and never below baseThreshold.
func adaptiveThreshold(baseThreshold int64, pendingBytes int64, maxThreshold int64) int64 {
	if baseThreshold <= 0 {
		return 0
	}
	if maxThreshold < baseThreshold {
		maxThreshold = baseThreshold
	}
	threshold := baseThreshold
	for threshold < pendingBytes && threshold < maxThreshold {
		if threshold > maxThreshold/2 {
			return maxThreshold
		}
		threshold *= 2
	}
	if threshold > maxThreshold {
		return maxThreshold
	}
	return threshold
}

func maxAdaptiveThreshold(baseThreshold int64) int64 {
	return maxAdaptiveThresholdForMemory(baseThreshold, systemMemoryBytes())
}

func maxAdaptiveThresholdForMemory(baseThreshold int64, mem int64) int64 {
	capBytes := backgroundSyncFallbackCapBytes
	if mem > 0 {
		capBytes = mem * backgroundSyncMemoryCapPercent / 100
	}
	if capBytes < baseThreshold {
		return baseThreshold
	}
	return capBytes
}

func systemMemoryBytes() int64 {
	total, err := sysio.TotalMemoryBytes()
	if err != nil || total == 0 || uint64(total) > uint64(^uint(0)>>1) {
		return 0
	}
	return total
}

func updateMaxAtomic(dst *atomic.Int64, candidate int64) bool {
	for {
		current := dst.Load()
		if candidate <= current {
			return false
		}
		if dst.CompareAndSwap(current, candidate) {
			return true
		}
	}
}
