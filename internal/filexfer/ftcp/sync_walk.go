package ftcp

import (
	"context"
	"errors"
	"log"
	"runtime/debug"
	"sync"
	"unsafe"

	"github.com/jolynch/tx/internal/filexfer/encoding"
)

// defaultSyncWalkBufferBytes caps the walk entries SYNC holds while its
// request body is still arriving. At about 150 bytes an entry it holds
// roughly 450k entries, so the walk of a large tree runs ahead of a slow
// body without blocking. The handler holds one more chunk while it emits.
const defaultSyncWalkBufferBytes int64 = 64 << 20

// syncWalkEntryOverhead is the accounted size of a ManifestEntry apart from
// its strings and page-cache blob.
const syncWalkEntryOverhead = int64(unsafe.Sizeof(encoding.ManifestEntry{}))

// syncWalkChunk is the number of entries in one buffer chunk. Chunks are
// fixed-size and reused, so the buffer's memory tracks its accounted bytes
// instead of a growing slice's doubled capacity.
const syncWalkChunk = 1024

// syncWalkFreeChunks is how many drained chunks a walk keeps for reuse.
// The walk and the handler trade at most a few chunks at a time, and
// keeping every chunk a large early buffer drained would hold that
// buffer's memory after it shrinks.
const syncWalkFreeChunks = 2

// syncWalkStreamBytes caps a walk's buffer once its request has ended. The
// handler then emits entries as they arrive, so a small buffer keeps the
// overlap. Once a SYNC has released its early slot, a client that stops
// reading the response pins at most this in the walk's buffer, a chunk the
// handler holds that was filled under this cap, the partly filled chunk
// array the walk is adding to, and syncWalkFreeChunks cleared chunk arrays,
// each array about 104 KiB; an entry larger than the cap adds itself.
const syncWalkStreamBytes int64 = 1 << 20

// maxEarlySyncWalks is how many SYNC walks one server lets buffer beyond
// syncWalkStreamBytes at once: walks that start before their requests end,
// until the handler has emitted every entry above that cap. Each may
// buffer up to its walk buffer, so a server holds at most about 256 MiB of
// early walk entries by default, however many clients stall before or
// after their request ends. A SYNC beyond the limit walks after its
// request ends, as if the overlap did not exist.
const maxEarlySyncWalks = 4

// syncLimits bounds the memory one SYNC request may hold.
type syncLimits struct {
	maxBodyBytes    int64 // decoded old-manifest body
	walkBufferBytes int64 // walk entries held before the body ends; 0 selects the default
	// streamBufferBytes is the walk's cap once the request has ended; 0
	// selects syncWalkStreamBytes. It never exceeds the early cap. Only
	// tests set it.
	streamBufferBytes int64
	// earlyWalks holds a slot for each walk running ahead of its request.
	// Nil lets every walk start early.
	earlyWalks chan struct{}
}

// tryEarlyWalk claims a slot for a walk that starts before its request
// ends, and returns the function that releases it.
func (l syncLimits) tryEarlyWalk() (release func(), ok bool) {
	if l.earlyWalks == nil {
		return func() {}, true
	}
	select {
	case l.earlyWalks <- struct{}{}:
		return func() { <-l.earlyWalks }, true
	default:
		return nil, false
	}
}

var errSyncWalkStopped = errors.New("sync walk stopped")

// errSyncWalkPanicked fails a SYNC whose walk panicked. The stack goes to
// the server log, not to the client.
var errSyncWalkPanicked = protocolErr{code: "INTERNAL", message: "sync walk failed"}

// syncWalk runs a SYNC walk in its own goroutine, so the walk overlaps
// reading the old manifest. Entries wait in a buffer capped by bytes until
// the handler has verified the whole request; a full buffer blocks the
// walk. The walk only reads the filesystem, so starting it before the
// request is complete changes no state.
type syncWalk struct {
	mu      sync.Mutex
	cond    sync.Cond
	cur     []encoding.ManifestEntry // chunk the walk is filling
	full    []walkChunk              // filled chunks, oldest first
	free    [][]encoding.ManifestEntry
	curSize int64 // accounted bytes in cur
	bytes   int64 // accounted bytes in cur and full
	cap     int64
	done    bool
	err     error
	stopped bool
	exited  chan struct{}
}

type walkChunk struct {
	entries []encoding.ManifestEntry
	size    int64
}

// startSyncWalk walks root through deps. probe, when non-nil, runs in the
// walk goroutine on each entry before it is buffered, and a non-empty
// result becomes the entry's page-cache blob. It returns the blob rather
// than taking the result's address, which would move every result to the
// heap.
func startSyncWalk(ctx context.Context, deps Deps, root string, capBytes int64, probe func(encoding.WalkResult) []byte) *syncWalk {
	if capBytes <= 0 {
		capBytes = defaultSyncWalkBufferBytes
	}
	w := &syncWalk{cap: capBytes, exited: make(chan struct{})}
	w.cond.L = &w.mu
	go func() {
		defer close(w.exited)
		// The connection's recover does not reach this goroutine, so a
		// panic in the walk or the probe fails this SYNC rather than the
		// server.
		defer func() {
			if r := recover(); r != nil {
				log.Printf("PANIC in SYNC walk of %s: %v\n%s", root, r, debug.Stack())
				w.finish(errSyncWalkPanicked)
			}
		}()
		err := deps.WalkTree(root, func(result encoding.WalkResult) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if probe != nil {
				if blob := probe(result); len(blob) > 0 {
					result.Entry.PageCache = blob
				}
			}
			// A walker's path is often a substring of its full path, which
			// it then keeps alive, so the full path's length is counted.
			n := syncWalkEntryBytes(&result.Entry)
			if extra := len(result.FullPath) - len(result.Entry.Path); extra > 0 {
				n += int64(extra)
			}
			return w.push(result.Entry, n)
		})
		w.finish(err)
	}()
	return w
}

// syncWalkEntryBytes is the memory e retains: its strings and the capacity,
// not the length, of its page-cache blob.
func syncWalkEntryBytes(e *encoding.ManifestEntry) int64 {
	return syncWalkEntryOverhead + int64(len(e.Path)+len(e.LinkPath)+cap(e.PageCache))
}

// push buffers e, which retains n accounted bytes.
func (w *syncWalk) push(e encoding.ManifestEntry, n int64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	// An entry larger than the cap still goes through once the buffer is
	// empty, so the walk never stalls on it.
	for w.bytes > 0 && w.bytes+n > w.cap && !w.stopped {
		w.cond.Wait()
	}
	if w.stopped {
		return errSyncWalkStopped
	}
	if w.cur == nil {
		if k := len(w.free); k > 0 {
			w.cur = w.free[k-1]
			w.free = w.free[:k-1]
		} else {
			w.cur = make([]encoding.ManifestEntry, 0, syncWalkChunk)
		}
	}
	// Only a buffer that was empty can have the handler waiting on it.
	wasEmpty := w.bytes == 0
	w.cur = append(w.cur, e)
	w.curSize += n
	w.bytes += n
	if len(w.cur) == syncWalkChunk {
		w.full = append(w.full, walkChunk{entries: w.cur, size: w.curSize})
		w.cur, w.curSize = nil, 0
	}
	if wasEmpty {
		w.cond.Broadcast()
	}
	return nil
}

func (w *syncWalk) finish(err error) {
	w.mu.Lock()
	w.done = true
	w.err = err
	w.cond.Broadcast()
	w.mu.Unlock()
}

// take returns the oldest buffered entries, waiting for at least one or
// the walk's end, and takes back prev, the chunk the previous take
// returned, for reuse. An empty result means the walk ended, with its error.
func (w *syncWalk) take(prev []encoding.ManifestEntry) ([]encoding.ManifestEntry, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if cap(prev) == syncWalkChunk {
		clear(prev)
		if len(w.free) < syncWalkFreeChunks {
			w.free = append(w.free, prev[:0])
		}
	}
	for len(w.full) == 0 && len(w.cur) == 0 && !w.done {
		w.cond.Wait()
	}
	var c walkChunk
	switch {
	case len(w.full) > 0:
		c = w.full[0]
		w.full[0] = walkChunk{}
		w.full = w.full[1:]
	case len(w.cur) > 0:
		c = walkChunk{entries: w.cur, size: w.curSize}
		w.cur, w.curSize = nil, 0
	default:
		return nil, w.err
	}
	w.bytes -= c.size
	w.cond.Broadcast()
	return c.entries, nil
}

// stream lowers the buffer's cap to capBytes once the request has ended.
// The walk then waits until the handler drains the buffer below it.
func (w *syncWalk) stream(capBytes int64) {
	w.mu.Lock()
	w.cap = min(w.cap, capBytes)
	w.mu.Unlock()
}

// buffered is the accounted bytes the walk has buffered and the handler has
// not taken.
func (w *syncWalk) buffered() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.bytes
}

// stop ends the walk at its next entry and waits for its goroutine.
func (w *syncWalk) stop() {
	w.mu.Lock()
	w.stopped = true
	w.cond.Broadcast()
	w.mu.Unlock()
	<-w.exited
}
