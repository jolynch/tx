package fsync

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jolynch/tx/internal/faults"
)

// openFDs counts this process's open descriptors, or returns -1 where
// /proc/self/fd is unavailable.
func openFDs() int {
	ents, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return -1
	}
	return len(ents)
}

// waitForGoroutines waits up to 5s for the goroutine count to fall to want.
func waitForGoroutines(t *testing.T, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > want {
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<16)
			t.Fatalf("goroutines = %d, want %d:\n%s", runtime.NumGoroutine(), want, buf[:runtime.Stack(buf, true)])
		}
		time.Sleep(time.Millisecond)
	}
}

// syncDistinctFiles writes n distinct files through worker's background path.
func syncDistinctFiles(t *testing.T, worker *SyncWorker, n int) {
	t.Helper()
	if err := writeDistinctFiles(t.TempDir(), worker, n); err != nil {
		t.Fatal(err)
	}
}

// writeDistinctFiles is syncDistinctFiles for a goroutine other than the
// test's, which must not call t.Fatal.
func writeDistinctFiles(dir string, worker *SyncWorker, n int) error {
	for i := range n {
		path := fmt.Sprintf("%s/f-%03d", dir, i)
		f, err := os.Create(path)
		if err != nil {
			return err
		}
		_, err = f.WriteString("x")
		if err == nil {
			err = worker.SyncOutput(f, 0, uint64(i+1), path)()
		}
		f.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

// TestBackgroundSyncPoolGrowsUnderBacklog checks the pool's size. It starts
// min(MinWorkers, cap) workers and keeps that size while a worker is free,
// even across many files. Once every worker blocks in fdatasync with syncs
// queued, it grows one worker at a time to the cap and no further, however
// long the backlog. Stop then waits for every worker to exit.
func TestBackgroundSyncPoolGrowsUnderBacklog(t *testing.T) {
	if got := clampWorkers(0); got != 1 {
		t.Fatalf("clampWorkers(0) = %d, want 1", got)
	}
	if got := clampWorkers(MaxWorkers + 1); got != MaxWorkers {
		t.Fatalf("clampWorkers(%d) = %d, want %d", MaxWorkers+1, got, MaxWorkers)
	}
	if got := applyOptions(nil).maxWorkers; got != MaxWorkers {
		t.Fatalf("default cap = %d, want %d", got, MaxWorkers)
	}
	for _, maxWorkers := range []int{1, MinWorkers, 16, MaxWorkers} {
		t.Run(fmt.Sprint(maxWorkers), func(t *testing.T) {
			baseGoroutines := runtime.NumGoroutine()
			var block atomic.Bool
			release := make(chan struct{})
			var calls atomic.Int64
			hook := func(*faults.Injector, int) error {
				calls.Add(1)
				if block.Load() {
					<-release
				}
				return nil
			}
			// A one-byte threshold makes every file its own batch until a
			// backlog grows the threshold.
			worker, stop := StartSyncWorker(1, false, 0, io.Discard, WithMaxWorkers(maxWorkers), withFdatasync(hook))
			bs := worker.background
			dir := t.TempDir()

			// One file in flight at a time: a worker is always free.
			const freeFiles = 64
			for i := range freeFiles {
				sub := fmt.Sprintf("%s/free-%d", dir, i)
				if err := os.Mkdir(sub, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := writeDistinctFiles(sub, worker, 1); err != nil {
					t.Fatal(err)
				}
				for bs.syncedFiles.Load() < int64(i+1) {
					time.Sleep(10 * time.Microsecond)
				}
			}
			if got, want := bs.started.Load(), int64(min(MinWorkers, maxWorkers)); got != want {
				t.Fatalf("started = %d with a free worker, want %d", got, want)
			}

			// Every worker blocks. Stop flushes the held batch, so the whole
			// backlog queues behind the pool.
			block.Store(true)
			backlog := maxWorkers + 512
			syncDistinctFiles(t, worker, backlog)
			stopped := make(chan error, 1)
			go func() { stopped <- stop(context.Background()) }()
			for deadline := time.Now().Add(10 * time.Second); calls.Load() < int64(freeFiles+maxWorkers); {
				if time.Now().After(deadline) {
					close(release)
					t.Fatalf("%d blocked fdatasync calls, want %d", calls.Load()-freeFiles, maxWorkers)
				}
				time.Sleep(time.Millisecond)
			}
			// Give an over-eager pool time to pass the cap.
			time.Sleep(50 * time.Millisecond)
			if got, blocked := bs.started.Load(), calls.Load()-freeFiles; got != int64(maxWorkers) || blocked != int64(maxWorkers) {
				close(release)
				t.Fatalf("started = %d with %d blocked calls, want both at the cap %d", got, blocked, maxWorkers)
			}
			close(release)
			if err := <-stopped; err != nil {
				t.Fatalf("stop() = %v", err)
			}
			if got := calls.Load(); got != int64(freeFiles+backlog) {
				t.Fatalf("fdatasync calls = %d, want %d", got, freeFiles+backlog)
			}
			if got := bs.started.Load(); got != int64(maxWorkers) {
				t.Fatalf("started = %d after stop, want %d", got, maxWorkers)
			}
			waitForGoroutines(t, baseGoroutines)
		})
	}
}

// TestBackgroundSyncStopLeavesNothingRunning checks that stop leaves no worker
// goroutine or descriptor behind, both after a full drain and after ctx cuts
// the drain short while every worker is blocked in fdatasync.
func TestBackgroundSyncStopLeavesNothingRunning(t *testing.T) {
	for _, cut := range []bool{false, true} {
		t.Run(fmt.Sprintf("cut=%t", cut), func(t *testing.T) {
			baseGoroutines, baseFDs := runtime.NumGoroutine(), openFDs()
			release := make(chan struct{})
			var entered atomic.Int64
			hook := func(*faults.Injector, int) error {
				entered.Add(1)
				if cut {
					<-release
				}
				return nil
			}
			const workers, files = 4, 32
			worker, stop := StartSyncWorker(1, false, 0, io.Discard, WithMaxWorkers(workers), withFdatasync(hook))
			syncDistinctFiles(t, worker, files)
			var err error
			if cut {
				// Under backlog the reader holds a growing batch until stop
				// closes its channel, so stop runs first and is cut once
				// every worker is blocked in fdatasync.
				ctx, cancel := context.WithCancel(context.Background())
				stopped := make(chan error, 1)
				go func() { stopped <- stop(ctx) }()
				for entered.Load() < workers {
					time.Sleep(time.Millisecond)
				}
				cancel()
				// stop waits for the blocked calls, so release them once
				// it has aborted the drain.
				<-worker.background.abort
				select {
				case err := <-stopped:
					t.Fatalf("stop() = %v while every worker was blocked in fdatasync, want it to wait", err)
				case <-time.After(10 * time.Millisecond):
				}
				close(release)
				err = <-stopped
				if !errors.Is(err, ErrDrainIncomplete) {
					t.Fatalf("stop() = %v, want ErrDrainIncomplete", err)
				}
			} else if err = stop(context.Background()); err != nil {
				t.Fatalf("stop() = %v", err)
			}
			waitForGoroutines(t, baseGoroutines)
			if cut {
				// The calls in flight at the cut finish; the rest are
				// closed unsynced.
				if got := entered.Load(); got != workers {
					t.Fatalf("fdatasync calls = %d, want only the %d in flight at the cut", got, workers)
				}
			} else if got := entered.Load(); got != files {
				t.Fatalf("fdatasync calls = %d, want %d", got, files)
			}
			// Only files whose fdatasync ran count as synced; the rest are
			// closed and counted as abandoned.
			wantSynced := int64(files)
			if cut {
				wantSynced = workers
			}
			bs := worker.background
			if snap := bs.snapshot(); snap.PendingFiles != 0 || snap.SyncedFiles != wantSynced || bs.abandoned.Load() != files-wantSynced {
				t.Fatalf("snapshot = %+v abandoned=%d, want %d synced and the rest abandoned", snap, bs.abandoned.Load(), wantSynced)
			}
			if baseFDs >= 0 {
				if got := openFDs(); got > baseFDs {
					t.Fatalf("open descriptors = %d, want at most %d", got, baseFDs)
				}
			}
		})
	}
}

// TestBackgroundSyncEnqueueNeverBlocks holds every worker in fdatasync and
// enqueues more files than a full batch, the channel, and the pool hold
// together: each enqueue must still return, because the reader queues behind
// the pool instead of waiting on it. A byte threshold no test reaches makes
// the 4,096-file cap close the batch that fills the pool. Once released,
// every file syncs exactly once.
func TestBackgroundSyncEnqueueNeverBlocks(t *testing.T) {
	const workers = 4
	const files = backgroundSyncMaxBatchFiles + 1024 + workers + 500
	release := make(chan struct{})
	var calls atomic.Int64
	hook := func(*faults.Injector, int) error {
		calls.Add(1)
		<-release
		return nil
	}
	worker, stop := StartSyncWorker(1<<50, false, 0, io.Discard, WithMaxWorkers(workers), withFdatasync(hook))
	dir := t.TempDir()
	enqueued := make(chan error, 1)
	go func() { enqueued <- writeDistinctFiles(dir, worker, files) }()
	select {
	case err := <-enqueued:
		if err != nil {
			close(release)
			t.Fatal(err)
		}
	case <-time.After(30 * time.Second):
		close(release)
		t.Fatal("enqueue blocked while every worker was in fdatasync")
	}
	// Only the cap can have closed a batch, and its files fill the pool.
	for deadline := time.Now().Add(5 * time.Second); calls.Load() < workers; {
		if time.Now().After(deadline) {
			close(release)
			t.Fatalf("%d fdatasync calls in flight, want the capped batch to fill all %d workers", calls.Load(), workers)
		}
		time.Sleep(time.Millisecond)
	}
	if got := calls.Load(); got != workers {
		close(release)
		t.Fatalf("%d fdatasync calls in flight, want %d", got, workers)
	}
	close(release)
	if err := stop(context.Background()); err != nil {
		t.Fatalf("stop() = %v", err)
	}
	if got, snap := calls.Load(), worker.background.snapshot(); got != files || snap.SyncedFiles != files || snap.PendingFiles != 0 {
		t.Fatalf("fdatasync calls = %d, snapshot = %+v, want %d files synced once each", got, snap, files)
	}
}

// Behaviors FuzzBackgroundSyncPool gives each inode's fdatasync calls.
const (
	poolSyncInstant = iota
	poolSyncFail
	poolSyncBlock
)

// poolOutcome is what FuzzBackgroundSyncPool's fdatasync hook observed.
type poolOutcome struct {
	mu       sync.Mutex
	behavior map[uint64]int // inode -> poolSync*
	calls    map[uint64]int // inode -> fdatasync calls
	failed   map[uint64]bool
	inflight int
	peak     int
	badFD    error // a hook call on a descriptor that was not open
}

// FuzzBackgroundSyncPool drives the background pool through a random
// schedule: new files, descriptors that alias an inode (the same *os.File
// twice, or the path opened again), fdatasync calls that return at once,
// fail, or block until released, random caps (including ones WithMaxWorkers
// clamps), one batch or a batch per file, and four ways to stop: drain after
// releasing, drain while blocked, abort at once, and abort once a sync
// blocks. After the pool's reader exits it checks the pool never ran more
// syncs than its cap or started workers past it, that each enqueue returned
// while syncs were blocked, that a draining stop returned only after every
// sync finished, that each inode synced once per batch, that every dup'd
// descriptor was closed exactly once, that the counters and failed IDs
// agree with the hook, and that no goroutine remains.
func FuzzBackgroundSyncPool(f *testing.F) {
	f.Add(int8(0), uint8(0), []byte{0, 0, 3, 3, 4, 1})
	f.Add(int8(1), uint8(2), []byte{2, 2, 2, 2, 2, 2, 5, 3, 4, 6, 2, 2})
	f.Add(int8(2), uint8(3), []byte{2, 10, 18, 3, 11, 4, 12, 1, 9, 6, 0, 8})
	f.Add(int8(100), uint8(6), []byte{2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 7, 3, 4, 5, 5, 6})
	f.Add(int8(-5), uint8(4), []byte{2, 1, 0, 3, 4, 2, 2, 6, 2})
	f.Add(int8(5), uint8(1), []byte{0, 3, 11, 19, 4, 12, 20, 1, 9})
	f.Add(int8(3), uint8(7), []byte{2, 2, 2, 2, 2, 2, 2, 2, 6, 2, 2, 2, 2})
	// Abort while a full-cap pool grows behind blocked syncs.
	f.Add(int8(90), uint8(6), []byte{2, 6, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2})
	f.Fuzz(func(t *testing.T, capRaw int8, mode uint8, ops []byte) {
		if len(ops) > 64 {
			ops = ops[:64]
		}
		baseGoroutines, baseFDs := runtime.NumGoroutine(), openFDs()
		wantCap := clampWorkers(int(capRaw) * 3)
		oneBatch := mode&1 != 0
		stopMode := (mode >> 1) % 4
		threshold := int64(1)
		if oneBatch {
			threshold = 1 << 50
		}

		out := &poolOutcome{behavior: map[uint64]int{}, calls: map[uint64]int{}, failed: map[uint64]bool{}}
		releaseAll := make(chan struct{})
		gate := make(chan struct{})
		// blocked counts hooks inside the blocking select. held counts the
		// ones nothing has released yet: a gate send releases its hook
		// before that hook can decrement blocked, so the sender takes it out
		// of held.
		var blocked, held atomic.Int64
		var released sync.Once
		release := func() { released.Do(func() { close(releaseAll) }) }
		defer release()
		hook := func(_ *faults.Injector, fd int) error {
			var st syscall.Stat_t
			if err := syscall.Fstat(fd, &st); err != nil {
				out.mu.Lock()
				out.badFD = fmt.Errorf("fdatasync on descriptor %d: %v", fd, err)
				out.mu.Unlock()
				return nil
			}
			out.mu.Lock()
			out.inflight++
			out.peak = max(out.peak, out.inflight)
			out.calls[st.Ino]++
			behavior := out.behavior[st.Ino]
			if behavior == poolSyncFail {
				out.failed[st.Ino] = true
			}
			out.mu.Unlock()
			defer func() {
				out.mu.Lock()
				out.inflight--
				out.mu.Unlock()
			}()
			switch behavior {
			case poolSyncFail:
				return errors.New("injected fdatasync failure")
			case poolSyncBlock:
				blocked.Add(1)
				defer blocked.Add(-1)
				held.Add(1)
				select {
				case <-gate:
				case <-releaseAll:
					held.Add(-1)
				}
			}
			return nil
		}
		worker, stop := StartSyncWorker(threshold, false, 0, io.Discard, WithMaxWorkers(int(capRaw)*3), withFdatasync(hook))
		bs := worker.background
		if bs.maxWorkers != wantCap {
			t.Fatalf("cap = %d for WithMaxWorkers(%d), want %d", bs.maxWorkers, int(capRaw)*3, wantCap)
		}

		// Each inode's handles share its index as their file ID.
		type inode struct {
			path string
			ino  uint64
			size int64
		}
		var inodes []inode
		var handles []*os.File
		var totalBytes, enqueued int64
		defer func() {
			for _, h := range handles {
				h.Close()
			}
		}()
		dir := t.TempDir()
		enqueue := func(h *os.File, id int) error {
			pos, err := h.Seek(0, io.SeekCurrent)
			if err != nil {
				return err
			}
			totalBytes += pos
			enqueued++
			return worker.SyncOutput(h, 0, uint64(id), h.Name())()
		}
		schedule := func() error {
			for _, op := range ops {
				arg := int(op >> 3)
				switch op % 8 {
				case 0, 1, 2:
					if len(handles) >= 48 {
						continue
					}
					path := fmt.Sprintf("%s/f-%d", dir, len(inodes))
					h, err := os.Create(path)
					if err != nil {
						return err
					}
					handles = append(handles, h)
					if _, err := h.Write(make([]byte, 1+arg)); err != nil {
						return err
					}
					var st syscall.Stat_t
					if err := syscall.Fstat(int(h.Fd()), &st); err != nil {
						return err
					}
					out.mu.Lock()
					out.behavior[st.Ino] = int(op % 8)
					out.mu.Unlock()
					inodes = append(inodes, inode{path: path, ino: st.Ino, size: int64(1 + arg)})
					if err := enqueue(h, len(inodes)-1); err != nil {
						return err
					}
				case 3:
					// The same descriptor again: SyncOutput dups it.
					if len(inodes) == 0 {
						continue
					}
					i := arg % len(inodes)
					for _, h := range handles {
						if h.Name() == inodes[i].path {
							if err := enqueue(h, i); err != nil {
								return err
							}
							break
						}
					}
				case 4:
					// A second open file description of an existing inode.
					if len(inodes) == 0 || len(handles) >= 48 {
						continue
					}
					i := arg % len(inodes)
					h, err := os.OpenFile(inodes[i].path, os.O_RDWR, 0)
					if err != nil {
						return err
					}
					handles = append(handles, h)
					if _, err := h.Seek(0, io.SeekEnd); err != nil {
						return err
					}
					if err := enqueue(h, i); err != nil {
						return err
					}
				case 5:
					select {
					case gate <- struct{}{}:
						held.Add(-1)
					default:
					}
				case 6:
					// Trickle: let the unblocked work finish before the next op.
					for deadline := time.Now().Add(5 * time.Millisecond); time.Now().Before(deadline); {
						if bs.pendingFiles.Load() <= blocked.Load() {
							break
						}
						time.Sleep(50 * time.Microsecond)
					}
				case 7:
					runtime.Gosched()
				}
			}
			return nil
		}
		scheduled := make(chan error, 1)
		go func() { scheduled <- schedule() }()
		select {
		case err := <-scheduled:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			release()
			t.Fatalf("enqueue blocked for 5s with %d syncs blocked", blocked.Load())
		}

		awaitStop := func(stopped <-chan error) error {
			select {
			case err := <-stopped:
				return err
			case <-time.After(5 * time.Second):
				release()
				t.Fatalf("stop did not return within 5s of the release")
				return nil
			}
		}
		// inflight reads the hook's in-flight count while a stop may still
		// run.
		inflight := func() int {
			out.mu.Lock()
			defer out.mu.Unlock()
			return out.inflight
		}
		drain := stopMode < 2
		var stopErr error
		stopped := make(chan error, 1)
		switch stopMode {
		case 0:
			release()
			go func() { stopped <- stop(context.Background()) }()
			stopErr = awaitStop(stopped)
		case 1:
			go func() { stopped <- stop(context.Background()) }()
			early := false
			select {
			case stopErr = <-stopped:
				early = true
			case <-time.After(5 * time.Millisecond):
			}
			if n := inflight(); early && n != 0 {
				t.Fatalf("draining stop returned with %d fdatasync calls in flight", n)
			}
			release()
			if !early {
				stopErr = awaitStop(stopped)
			}
		case 2, 3:
			// An aborted stop still waits for the syncs in flight, so
			// release them once it has aborted the drain.
			ctx, cancel := context.WithCancel(context.Background())
			if stopMode == 2 {
				cancel()
			}
			go func() { stopped <- stop(ctx) }()
			for deadline := time.Now().Add(5 * time.Millisecond); stopMode == 3 && blocked.Load() == 0 && time.Now().Before(deadline); {
				time.Sleep(50 * time.Microsecond)
			}
			cancel()
			select {
			case <-bs.abort:
				// Blocked syncs stay blocked until the release, so an
				// aborted stop that returns now has not waited for them.
				if n := held.Load(); n > 0 {
					select {
					case <-stopped:
						t.Fatalf("aborted stop returned with %d fdatasync calls blocked", n)
					case <-time.After(time.Millisecond):
					}
				}
				release()
				stopErr = awaitStop(stopped)
			case stopErr = <-stopped:
				// The drain finished before the cancel.
			}
		}
		// Every stop, draining or aborted, returns only after the reader and
		// every worker exit.
		if n := inflight(); n != 0 {
			t.Fatalf("stop returned with %d fdatasync calls in flight", n)
		}
		select {
		case <-bs.done:
		default:
			t.Fatal("stop returned before the pool's reader exited")
		}
		release()

		// The reader waited for every worker, so the hook has returned for
		// good and out needs no lock from here on.
		if out.badFD != nil {
			t.Fatal(out.badFD)
		}
		started := bs.started.Load()
		if out.peak > wantCap || started > int64(wantCap) || started < int64(min(MinWorkers, wantCap)) {
			t.Fatalf("peak concurrent fdatasync = %d, started = %d, want both within [%d, %d]",
				out.peak, started, min(MinWorkers, wantCap), wantCap)
		}
		snap := bs.snapshot()
		abandoned := bs.abandoned.Load()
		if snap.PendingFiles != 0 || snap.PendingBytes != 0 || snap.SyncedFiles+abandoned != enqueued {
			t.Fatalf("snapshot = %+v abandoned = %d, want nothing pending and %d files synced or abandoned",
				snap, abandoned, enqueued)
		}
		var wantFailed []uint64
		for i, n := range inodes {
			if out.failed[n.ino] {
				wantFailed = append(wantFailed, uint64(i))
			}
		}
		var calls int
		for i, n := range inodes {
			c := out.calls[n.ino]
			calls += c
			if drain && c == 0 {
				t.Fatalf("inode of file %d never synced in a full drain", i)
			}
			if drain && oneBatch && len(handles) < backgroundSyncMaxBatchFiles && c != 1 {
				t.Fatalf("inode of file %d synced %d times in one batch, want once", i, c)
			}
		}
		if int64(calls) > snap.SyncedFiles {
			t.Fatalf("%d fdatasync calls, more than the %d files counted synced", calls, snap.SyncedFiles)
		}
		if drain {
			if abandoned != 0 || snap.SyncedBytes != totalBytes {
				t.Fatalf("drain abandoned %d files and synced %d bytes, want 0 and %d", abandoned, snap.SyncedBytes, totalBytes)
			}
			if len(wantFailed) == 0 && stopErr != nil {
				t.Fatalf("stop() = %v, want nil", stopErr)
			}
		}
		if drain && len(wantFailed) > 0 && !errors.Is(stopErr, ErrSyncFailed) {
			t.Fatalf("stop() = %v with %d failed files, want ErrSyncFailed", stopErr, len(wantFailed))
		}
		failed := worker.Failed()
		var gotFailed []uint64
		for i := range inodes {
			if failed.Has(uint64(i)) {
				gotFailed = append(gotFailed, uint64(i))
			}
		}
		if !slices.Equal(gotFailed, wantFailed) || worker.Unsynced() != int64(len(wantFailed)) {
			t.Fatalf("Failed() = %v Unsynced() = %d, want %v", gotFailed, worker.Unsynced(), wantFailed)
		}

		// Every dup'd descriptor is closed, and none twice: a second close
		// would have closed one of the handles, which all stay open, or a
		// later dup, whose fdatasync hook would have seen EBADF. The count
		// may fall below the baseline when an earlier test's goroutine (a
		// SyncfsDir that outlived its ctx) closes its descriptor meanwhile.
		if baseFDs >= 0 {
			if got, want := openFDs(), baseFDs+len(handles); got > want {
				t.Fatalf("open descriptors = %d with %d handles open, want at most %d", got, len(handles), want)
			}
		}
		for _, h := range handles {
			if _, _, errno := syscall.Syscall(syscall.SYS_FCNTL, h.Fd(), syscall.F_GETFD, 0); errno != 0 {
				t.Fatalf("handle %s descriptor %d closed under it: %v", h.Name(), h.Fd(), errno)
			}
		}
		for _, h := range handles {
			h.Close()
		}
		handles = nil
		waitForGoroutines(t, baseGoroutines)
	})
}

// TestBackgroundSyncAbortWaitsForInFlightSync cuts a drain short while a
// worker is blocked in fdatasync. The contract is that stop returns only
// after the in-flight sync finishes and its worker exits, so that no pool
// goroutine runs, and no descriptor is touched, once stop returns.
func TestBackgroundSyncAbortWaitsForInFlightSync(t *testing.T) {
	baseGoroutines := runtime.NumGoroutine()
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var returned atomic.Bool
	hook := func(*faults.Injector, int) error {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		returned.Store(true)
		return nil
	}
	worker, stop := StartSyncWorker(1, false, 0, io.Discard, WithMaxWorkers(1), withFdatasync(hook))
	// One file first: with more pending, the reader would hold a growing
	// batch until stop.
	syncDistinctFiles(t, worker, 1)
	<-entered
	syncDistinctFiles(t, worker, 2)
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- stop(ctx) }()
	cancel()
	var err error
	select {
	case err = <-stopped:
	case <-time.After(100 * time.Millisecond):
		// stop waits for the blocked sync, as the contract asks; let it
		// finish.
		close(release)
		err = <-stopped
		release = nil
	}
	if release != nil {
		inFlight := !returned.Load()
		close(release)
		<-worker.background.done
		if inFlight {
			t.Errorf("stop returned (%v) while a worker was still inside fdatasync; the pool's reader and worker outlived stop, and the worker closed its descriptor afterward", err)
		}
	}
	if !errors.Is(err, ErrDrainIncomplete) {
		t.Errorf("stop() = %v, want ErrDrainIncomplete", err)
	}
	waitForGoroutines(t, baseGoroutines)
}

// TestBackgroundSyncPoolStaysSmallWhenSyncsAreInstant queues a backlog behind
// fdatasync calls that return at once. The disk is never the bottleneck, so
// the pool should stay near MinWorkers: a worker that has been handed a
// request it will finish in nanoseconds is not a reason to start another.
func TestBackgroundSyncPoolStaysSmallWhenSyncsAreInstant(t *testing.T) {
	hook := func(*faults.Injector, int) error { return nil }
	worker, stop := StartSyncWorker(1, false, 0, io.Discard, withFdatasync(hook))
	// Enqueued at full speed, the files back up into one batch that stop
	// releases into the reader's queue all at once.
	syncDistinctFiles(t, worker, 2000)
	if err := stop(context.Background()); err != nil {
		t.Fatalf("stop() = %v", err)
	}
	if got, limit := worker.background.started.Load(), int64(4*MinWorkers); got > limit {
		t.Errorf("started %d workers for syncs that take no time, want at most %d", got, limit)
	}
}

// TestBackgroundSyncPoolGrowsWhileInputArrives blocks every worker behind a
// queued backlog and keeps enqueuing files faster than growDelay. New input
// must not restart the queue head's wait, or a steady stream would keep the
// pool from growing.
func TestBackgroundSyncPoolGrowsWhileInputArrives(t *testing.T) {
	const maxWorkers = 64
	release := make(chan struct{})
	var released sync.Once
	unblock := func() { released.Do(func() { close(release) }) }
	defer unblock()
	hook := func(*faults.Injector, int) error {
		<-release
		return nil
	}
	// A byte threshold no test reaches: only the file cap closes a batch, so
	// the queue stays empty, and the pool at MinWorkers, until it does.
	worker, stop := StartSyncWorker(1<<50, false, 0, io.Discard, WithMaxWorkers(maxWorkers), withFdatasync(hook))
	bs := worker.background
	syncDistinctFiles(t, worker, backgroundSyncMaxBatchFiles-1)
	if got := bs.started.Load(); got != MinWorkers {
		t.Fatalf("started = %d before any batch closed, want %d", got, MinWorkers)
	}
	// The next file closes the batch; the stream after it lands in the
	// reader's next batch while the queue head waits.
	dir := t.TempDir()
	deadline := time.Now().Add(50 * time.Millisecond)
	for i := 0; time.Now().Before(deadline); i++ {
		sub := fmt.Sprintf("%s/%d", dir, i)
		if err := os.Mkdir(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := writeDistinctFiles(sub, worker, 1); err != nil {
			t.Fatal(err)
		}
	}
	if got := bs.started.Load(); got <= MinWorkers {
		t.Errorf("started = %d after 50ms of input behind blocked workers, want more than %d", got, MinWorkers)
	}
	unblock()
	if err := stop(context.Background()); err != nil {
		t.Fatalf("stop() = %v", err)
	}
	if got := bs.started.Load(); got > maxWorkers {
		t.Fatalf("started = %d, want at most %d", got, maxWorkers)
	}
}
