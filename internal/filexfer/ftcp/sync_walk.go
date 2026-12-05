package ftcp

import (
	"bytes"
	"context"
	"errors"
	"log"
	"os"
	"runtime/debug"
	"sync"
	"unsafe"

	"github.com/jolynch/tx/internal/bufpool"
	"github.com/jolynch/tx/internal/filexfer/encoding"
)

// defaultSyncWalkBufferBytes caps the walk entries SYNC holds while its
// request body is still arriving. Nothing drains the buffer before then, so
// it must hold every entry the server walks while the client walks and
// uploads its own side. At about 90 bytes an entry it holds roughly 1.4M
// entries. The handler holds one more chunk while it emits.
const defaultSyncWalkBufferBytes int64 = 128 << 20

// syncWalkEntryOverhead is the accounted size of a buffered entry apart
// from its path, link path, and page-cache bytes.
const syncWalkEntryOverhead = int64(unsafe.Sizeof(walkRec{}))

// syncWalkBlockBytes is the size of the blocks that hold buffered entries'
// bytes. A larger entry gets a block of its own. A block's unused tail is
// counted once no entry can use it, so the accounted bytes track the
// blocks themselves; a small block keeps that tail small.
const syncWalkBlockBytes = 16 << 10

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
// reading the response pins at most this in the walk's buffer, the decoded
// chunk the handler holds, which was filled under this cap, the unused
// tails of the chunk and block the walk is filling, and syncWalkFreeChunks
// record arrays of about 56 KiB each; an entry larger than the cap adds
// itself.
const syncWalkStreamBytes int64 = 1 << 20

// maxEarlySyncWalks is how many SYNC walks one server lets buffer beyond
// syncWalkStreamBytes at once: walks that start before their requests end,
// until the handler has emitted every entry above that cap. Each may
// buffer up to its walk buffer, so a server holds at most about 512 MiB of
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
//
// The buffer holds entries compactly: a fixed record per entry, with no
// pointers, and the entry's bytes copied into pooled blocks. The walker's
// own strings are not retained, and the root prefix a walker's path
// usually shares is not copied.
type syncWalk struct {
	mu      sync.Mutex
	cond    sync.Cond
	cur     *walkChunk   // chunk the walk is filling
	full    []*walkChunk // filled chunks, oldest first
	free    []*walkChunk // drained chunks with their record arrays
	bytes   int64        // accounted bytes in cur and full
	cap     int64
	done    bool
	err     error
	stopped bool
	exited  chan struct{}
}

// walkRec is one buffered entry. Its path, link path, and page-cache blob
// lie end to end in one of its chunk's blocks.
type walkRec struct {
	id         uint64
	size       int64
	mtime      int64
	linkTarget int64
	typeMode   uint32 // entry type in the top byte, mode bits below
	block      uint32
	off        uint32
	pathLen    uint32
	linkLen    uint32
	pcLen      uint32
}

// walkChunk holds up to syncWalkChunk records and the blocks their bytes
// occupy.
type walkChunk struct {
	recs   []walkRec
	blocks []*[]byte
	used   int   // bytes used in the last block
	size   int64 // accounted bytes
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
			return w.push(&result.Entry)
		})
		w.finish(err)
	}()
	return w
}

// syncWalkEntryBytes is the memory e takes once buffered: its record and
// its bytes, or for an entry too large to share a block, the whole block.
func syncWalkEntryBytes(e *encoding.ManifestEntry) int64 {
	return syncWalkEntryOverhead + syncWalkBlockFor(len(e.Path)+len(e.LinkPath)+len(e.PageCache))
}

// syncWalkBlockFor is the block space an entry of need bytes takes.
func syncWalkBlockFor(need int) int64 {
	switch {
	case need <= syncWalkBlockBytes:
		return int64(need)
	case need <= bufpool.MaxBucket:
		return int64(bufpool.BucketSize(int64(need)))
	default:
		return int64(need)
	}
}

// push buffers a copy of e.
func (w *syncWalk) push(e *encoding.ManifestEntry) error {
	need := len(e.Path) + len(e.LinkPath) + len(e.PageCache)
	w.mu.Lock()
	defer w.mu.Unlock()
	// An entry larger than the cap still goes through once the buffer is
	// empty, so the walk never stalls on it. The charge includes the tail
	// of a block the entry makes the chunk abandon, which depends on the
	// chunk the walk is filling, so it is taken again after each wait.
	n := syncWalkEntryBytes(e) + w.cur.tailCharge(need)
	for w.bytes > 0 && w.bytes+n > w.cap && !w.stopped {
		w.cond.Wait()
		n = syncWalkEntryBytes(e) + w.cur.tailCharge(need)
	}
	if w.stopped {
		return errSyncWalkStopped
	}
	c := w.cur
	if c == nil {
		if k := len(w.free); k > 0 {
			c = w.free[k-1]
			w.free = w.free[:k-1]
		} else {
			c = &walkChunk{recs: make([]walkRec, 0, syncWalkChunk)}
		}
		w.cur = c
	}
	if err := c.add(e); err != nil {
		return err
	}
	// Only a buffer that was empty can have the handler waiting on it.
	wasEmpty := w.bytes == 0
	if len(c.recs) == syncWalkChunk {
		w.full = append(w.full, c)
		w.cur = nil
	}
	c.size += n
	w.bytes += n
	if wasEmpty {
		w.cond.Broadcast()
	}
	return nil
}

// tailCharge is the block space that adding an entry of need bytes leaves
// unusable for good, beyond the entry's own bytes: the tail of the last
// block when the entry needs a new block, and, when the entry fills the
// chunk, the tail of the block it ends in. Charging both means a full
// chunk counts every one of its blocks whole. A nil chunk is a new one.
func (c *walkChunk) tailCharge(need int) int64 {
	recs, used, blocks := 0, 0, 0
	if c != nil {
		recs, used, blocks = len(c.recs), c.used, len(c.blocks)
	}
	var charge int64
	if need > 0 {
		switch {
		case need > syncWalkBlockBytes:
			// A block of its own, charged whole by syncWalkBlockFor; the
			// next entry starts a new block.
			if blocks > 0 && used < syncWalkBlockBytes {
				charge += int64(syncWalkBlockBytes - used)
			}
			used = syncWalkBlockBytes
		case blocks == 0 || used >= syncWalkBlockBytes || used+need > syncWalkBlockBytes:
			if blocks > 0 && used < syncWalkBlockBytes {
				charge += int64(syncWalkBlockBytes - used)
			}
			used, blocks = need, blocks+1
		default:
			used += need
		}
		if blocks == 0 {
			blocks = 1
		}
	}
	if recs+1 == syncWalkChunk && blocks > 0 && used < syncWalkBlockBytes {
		charge += int64(syncWalkBlockBytes - used)
	}
	return charge
}

// add appends e's record and copies its bytes into the chunk's blocks.
func (c *walkChunk) add(e *encoding.ManifestEntry) error {
	need := len(e.Path) + len(e.LinkPath) + len(e.PageCache)
	r := walkRec{
		id:         e.ID,
		size:       e.Size,
		mtime:      e.Mtime,
		linkTarget: e.LinkTarget,
		// Mode holds permission bits only (NormalizeManifestMode), well
		// within the low 24 bits.
		typeMode: uint32(e.Type)<<24 | uint32(e.Mode)&0xffffff,
		pathLen:  uint32(len(e.Path)),
		linkLen:  uint32(len(e.LinkPath)),
		pcLen:    uint32(len(e.PageCache)),
	}
	if need > 0 {
		var block []byte
		switch {
		case need > syncWalkBlockBytes:
			// A large entry takes a block of its own, which the next entry
			// does not share.
			var p *[]byte
			if need <= bufpool.MaxBucket {
				var err error
				if p, err = bufpool.Get(need); err != nil {
					return err
				}
			} else {
				b := make([]byte, need)
				p = &b
			}
			c.blocks = append(c.blocks, p)
			c.used = len(*p)
			block = *p
		case len(c.blocks) == 0 || c.used+need > syncWalkBlockBytes:
			p, err := bufpool.Get(syncWalkBlockBytes)
			if err != nil {
				return err
			}
			c.blocks = append(c.blocks, p)
			c.used = need
			block = *p
		default:
			r.off = uint32(c.used)
			block = (*c.blocks[len(c.blocks)-1])[c.used:]
			c.used += need
		}
		r.block = uint32(len(c.blocks) - 1)
		n := copy(block, e.Path)
		n += copy(block[n:], e.LinkPath)
		copy(block[n:], e.PageCache)
	}
	c.recs = append(c.recs, r)
	return nil
}

// decode appends the chunk's entries to dst. Each entry owns its strings
// and blob, so the chunk can be reused at once.
func (c *walkChunk) decode(dst []encoding.ManifestEntry) []encoding.ManifestEntry {
	for i := range c.recs {
		r := &c.recs[i]
		e := encoding.ManifestEntry{
			Type:       byte(r.typeMode >> 24),
			ID:         r.id,
			Size:       r.size,
			Mtime:      r.mtime,
			Mode:       os.FileMode(r.typeMode & 0xffffff),
			LinkTarget: r.linkTarget,
		}
		if n := int(r.pathLen) + int(r.linkLen) + int(r.pcLen); n > 0 {
			b := (*c.blocks[r.block])[r.off : int(r.off)+n]
			e.Path = string(b[:r.pathLen])
			if r.linkLen > 0 {
				e.LinkPath = string(b[r.pathLen : r.pathLen+r.linkLen])
			}
			if r.pcLen > 0 {
				e.PageCache = bytes.Clone(b[r.pathLen+r.linkLen:])
			}
		}
		dst = append(dst, e)
	}
	return dst
}

// reset returns the chunk's blocks to the pool and empties it.
func (c *walkChunk) reset() {
	for i, p := range c.blocks {
		bufpool.Put(p)
		c.blocks[i] = nil
	}
	c.blocks = c.blocks[:0]
	c.recs = c.recs[:0]
	c.used, c.size = 0, 0
}

func (w *syncWalk) finish(err error) {
	w.mu.Lock()
	w.done = true
	w.err = err
	w.cond.Broadcast()
	w.mu.Unlock()
}

// take returns the oldest buffered chunk's entries, waiting for at least one
// or the walk's end. It decodes them into prev's storage, which the previous
// take returned, so the handler reuses one slice. An empty result means the
// walk ended, with its error.
func (w *syncWalk) take(prev []encoding.ManifestEntry) ([]encoding.ManifestEntry, error) {
	w.mu.Lock()
	// A chunk the walk installed but put no record in is nothing to take:
	// an empty batch means the walk has ended.
	for (w.cur == nil || len(w.cur.recs) == 0) && len(w.full) == 0 && !w.done {
		w.cond.Wait()
	}
	var c *walkChunk
	switch {
	case len(w.full) > 0:
		c = w.full[0]
		w.full[0] = nil
		w.full = w.full[1:]
	case w.cur != nil && len(w.cur.recs) > 0:
		c = w.cur
		w.cur = nil
	default:
		err := w.err
		w.mu.Unlock()
		return nil, err
	}
	w.mu.Unlock()

	clear(prev)
	if cap(prev) < syncWalkChunk {
		prev = make([]encoding.ManifestEntry, 0, syncWalkChunk)
	}
	out := c.decode(prev[:0])
	// The chunk stays counted until its blocks are back in the pool, so
	// the walk cannot refill the buffer while both copies are live.
	size := c.size
	c.reset()
	w.mu.Lock()
	w.bytes -= size
	if len(w.free) < syncWalkFreeChunks {
		w.free = append(w.free, c)
	}
	w.cond.Broadcast()
	w.mu.Unlock()
	return out, nil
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
