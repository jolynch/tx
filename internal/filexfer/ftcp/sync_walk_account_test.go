package ftcp

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"
	"time"

	"github.com/jolynch/tx/internal/filexfer/encoding"
)

// newTestSyncWalk is a walk buffer with no walk goroutine, which a test
// drives by calling push, take, and finish itself.
func newTestSyncWalk(capBytes int64) *syncWalk {
	w := &syncWalk{cap: capBytes, exited: make(chan struct{})}
	w.cond.L = &w.mu
	close(w.exited)
	return w
}

// chunkMemory is the memory a chunk's records and blocks take: every
// record and every block, whole.
func chunkMemory(c *walkChunk) int64 {
	n := int64(len(c.recs)) * syncWalkEntryOverhead
	for _, p := range c.blocks {
		n += int64(len(*p))
	}
	return n
}

// chunkSlack is the part of a chunk's last block that no entry has used
// yet: the space a later entry of the chunk may still take, which the
// accounting has not charged.
func chunkSlack(c *walkChunk) int64 {
	if len(c.blocks) == 0 {
		return 0
	}
	last := *c.blocks[len(c.blocks)-1]
	if len(last) != syncWalkBlockBytes || c.used >= syncWalkBlockBytes {
		// A large entry's own block, or a full shared block.
		return 0
	}
	return int64(syncWalkBlockBytes - c.used)
}

// modelPushCharge is the accounted bytes pushing e onto chunk c should add,
// derived from the blocks c actually holds: e's record and its block
// space, the unused tail of c's last shared block when e cannot fit in it,
// and, when e fills the chunk, the unused tail of the block e ends in. A
// nil chunk is a new one.
func modelPushCharge(c *walkChunk, e *encoding.ManifestEntry) int64 {
	need := len(e.Path) + len(e.LinkPath) + len(e.PageCache)
	charge := syncWalkEntryOverhead + syncWalkBlockFor(need)
	var recs int
	var slack int64
	used := 0
	if c != nil {
		recs, slack, used = len(c.recs), chunkSlack(c), c.used
	}
	switch {
	case need == 0:
	case need > syncWalkBlockBytes:
		// A block of its own, charged whole; the shared block before it
		// is abandoned.
		charge += slack
		slack = 0
	case slack == 0 || used+need > syncWalkBlockBytes:
		charge += slack
		slack = int64(syncWalkBlockBytes - need)
	default:
		slack -= int64(need)
	}
	if recs+1 == syncWalkChunk {
		charge += slack
	}
	return charge
}

// checkWalkAccountingLocked checks w's accounted bytes against the memory
// its chunks hold. Each full chunk is accounted at exactly its records and
// its blocks, whole. The chunk the walk is filling is accounted at that
// less the unused tail of its last shared block, which is less than one
// block. The caller holds w.mu.
func checkWalkAccountingLocked(w *syncWalk) error {
	var sum int64
	for i, c := range w.full {
		if len(c.recs) != syncWalkChunk {
			return fmt.Errorf("full chunk %d holds %d records, want %d", i, len(c.recs), syncWalkChunk)
		}
		if mem := chunkMemory(c); c.size != mem {
			return fmt.Errorf("full chunk %d is accounted %d bytes, but its %d records and %d blocks take %d",
				i, c.size, len(c.recs), len(c.blocks), mem)
		}
		sum += c.size
	}
	if c := w.cur; c != nil {
		if len(c.recs) >= syncWalkChunk {
			return fmt.Errorf("current chunk holds %d records, a full chunk", len(c.recs))
		}
		mem, slack := chunkMemory(c), chunkSlack(c)
		if c.size+slack != mem {
			return fmt.Errorf("current chunk is accounted %d bytes with %d bytes of slack, but its %d records and %d blocks take %d",
				c.size, slack, len(c.recs), len(c.blocks), mem)
		}
		if slack >= syncWalkBlockBytes {
			return fmt.Errorf("current chunk leaves %d bytes uncharged, a whole block", slack)
		}
		sum += c.size
	}
	if w.bytes != sum {
		return fmt.Errorf("walk accounts %d bytes, its chunks %d", w.bytes, sum)
	}
	if w.bytes < 0 {
		return fmt.Errorf("walk accounts %d bytes", w.bytes)
	}
	return nil
}

// FuzzSyncWalkAccounting pushes and takes generated entries in one
// goroutine, taking first whenever a push would wait on the cap, and
// checks after every step that the walk's accounted bytes equal the memory
// its full chunks hold plus its current chunk's, apart from that chunk's
// unused tail, which stays under one block. The buffer may pass its cap
// only by a single entry pushed into an empty buffer. Every entry comes
// out once, in order, and once the walk ends and the buffer drains, it
// accounts 0 bytes.
func FuzzSyncWalkAccounting(f *testing.F) {
	f.Add(uint64(1), uint16(3000), uint32(0), uint8(0), uint16(0))
	f.Add(uint64(2), uint16(2100), uint32(64<<10), uint8(1), uint16(16))
	f.Add(uint64(3), uint16(1100), uint32(300<<10), uint8(2), uint16(4096))
	f.Add(uint64(4), uint16(2048), uint32(20<<10), uint8(3), uint16(1))
	f.Add(uint64(5), uint16(1500), uint32(1<<20), uint8(4), uint16(16383))
	f.Add(uint64(6), uint16(400), uint32(100), uint8(5), uint16(70<<10&0xffff))
	f.Fuzz(func(t *testing.T, seed uint64, n uint16, capBytes uint32, mode uint8, uniform uint16) {
		rng := rand.New(rand.NewSource(int64(seed)))
		count := int(n) % 4000
		walkCap := int64(capBytes % (4 << 20))
		if walkCap == 0 {
			walkCap = defaultSyncWalkBufferBytes
		}
		var entries []encoding.ManifestEntry
		switch mode % 3 {
		case 0:
			entries = genWalkEntries(rng, count, 40<<10)
		case 1:
			// Every entry the same length, so blocks fill exactly when the
			// length divides syncWalkBlockBytes, and chunks end at a block
			// boundary or just short of one.
			size := int(uniform) % (syncWalkBlockBytes + 64)
			entries = make([]encoding.ManifestEntry, count)
			for i := range entries {
				entries[i] = encoding.ManifestEntry{ID: uint64(i + 1), Path: strings.Repeat("u", size), LinkTarget: -1}
			}
		default:
			// Mostly small entries, with a few empty ones and a few that
			// need a block of their own.
			entries = make([]encoding.ManifestEntry, count)
			for i := range entries {
				size := rng.Intn(64)
				switch rng.Intn(32) {
				case 0:
					size = 0
				case 1:
					size = syncWalkBlockBytes + 1 + rng.Intn(80<<10)
				case 2:
					size = syncWalkBlockBytes - rng.Intn(4)
				}
				entries[i] = encoding.ManifestEntry{ID: uint64(i + 1), Path: strings.Repeat("m", size), LinkTarget: -1}
			}
		}
		takeEvery := 0
		if mode/3%2 == 1 {
			takeEvery = 1 + rng.Intn(1500)
		}

		w := newTestSyncWalk(walkCap)
		taken := 0
		var batch []encoding.ManifestEntry
		check := func(step string) {
			t.Helper()
			w.mu.Lock()
			err := checkWalkAccountingLocked(w)
			w.mu.Unlock()
			if err != nil {
				t.Fatalf("%s: %v", step, err)
			}
		}
		takeOne := func(step string) bool {
			t.Helper()
			var err error
			batch, err = w.take(batch)
			if err != nil {
				t.Fatalf("%s: take: %v", step, err)
			}
			for _, e := range batch {
				if taken >= len(entries) || !sameWalkEntry(&e, &entries[taken]) {
					t.Fatalf("%s: entry %d came out as %s", step, taken, describeWalkEntry(&e))
				}
				taken++
			}
			check(step + " take")
			return len(batch) > 0
		}
		for i := range entries {
			e := &entries[i]
			step := fmt.Sprintf("entry %d", i)
			// state is the buffer as push will find it: its accounted
			// bytes, the model's charge for e, and whether push has
			// already added e.
			state := func() (before, charge int64, added bool) {
				w.mu.Lock()
				defer w.mu.Unlock()
				return w.bytes, modelPushCharge(w.cur, e), taken+w.heldEntriesLocked() > i
			}
			before, charge, _ := state()
			pushed := make(chan error, 1)
			exact := false
			if before > 0 && before+charge > w.cap && rng.Intn(16) == 0 {
				// Let push find the buffer full: it must wait until takes
				// make room.
				go func() { pushed <- w.push(e) }()
				select {
				case err := <-pushed:
					t.Fatalf("%s: push did not wait with %d bytes buffered, %d more past the %d-byte cap (err %v)", step, before, charge, w.cap, err)
				case <-time.After(time.Millisecond):
				}
				for {
					before, charge, added := state()
					if added || before == 0 || before+charge <= w.cap {
						break
					}
					takeOne(step)
				}
			} else {
				for before > 0 && before+charge > w.cap {
					takeOne(step)
					before, charge, _ = state()
				}
				exact = true
				go func() { pushed <- w.push(e) }()
			}
			select {
			case err := <-pushed:
				if err != nil {
					t.Fatalf("%s: push: %v", step, err)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("%s: push waited although its %d bytes fit beside %d buffered under the %d-byte cap", step, charge, w.buffered(), w.cap)
			}
			check(step + " push")
			if got := w.buffered(); exact && got != before+charge {
				t.Fatalf("%s: push took the buffer from %d to %d bytes, want %d more", step, before, got, charge)
			}
			w.mu.Lock()
			after, held := w.bytes, w.heldEntriesLocked()
			w.mu.Unlock()
			if after > w.cap && held > 1 {
				t.Fatalf("entry %d: buffer holds %d entries in %d bytes, past its %d-byte cap", i, held, after, w.cap)
			}
			if takeEvery > 0 && (i+1)%takeEvery == 0 {
				takeOne(fmt.Sprintf("entry %d", i))
			}
		}
		w.finish(nil)
		for takeOne("drain") {
		}
		if taken != len(entries) {
			t.Fatalf("took %d of %d entries", taken, len(entries))
		}
		w.mu.Lock()
		defer w.mu.Unlock()
		if w.bytes != 0 || w.cur != nil || len(w.full) != 0 {
			t.Fatalf("drained walk accounts %d bytes in %d full chunks (current chunk %v)", w.bytes, len(w.full), w.cur != nil)
		}
		if len(w.free) > syncWalkFreeChunks {
			t.Fatalf("drained walk keeps %d spare chunks, want at most %d", len(w.free), syncWalkFreeChunks)
		}
		for _, c := range w.free {
			if len(c.recs) != 0 || len(c.blocks) != 0 || c.size != 0 {
				t.Fatalf("spare chunk holds %d records, %d blocks, %d accounted bytes", len(c.recs), len(c.blocks), c.size)
			}
		}
	})
}

// A chunk the walk installed without adding a record to it, as when an
// add fails, holds nothing to take. take must keep waiting for an entry or
// the walk's end rather than return an empty batch, which the handler
// reads as the end of the walk.
func TestSyncWalkTakeWaitsPastEmptyChunk(t *testing.T) {
	w := newTestSyncWalk(defaultSyncWalkBufferBytes)
	w.mu.Lock()
	w.cur = &walkChunk{recs: make([]walkRec, 0, syncWalkChunk)}
	w.mu.Unlock()

	type result struct {
		batch []encoding.ManifestEntry
		err   error
	}
	got := make(chan result, 1)
	go func() {
		b, err := w.take(nil)
		got <- result{b, err}
	}()
	select {
	case r := <-got:
		t.Fatalf("take returned %d entries (err %v) from an empty chunk while the walk was running", len(r.batch), r.err)
	case <-time.After(100 * time.Millisecond):
	}
	e := encoding.ManifestEntry{ID: 7, Path: "a/b", LinkTarget: -1}
	if err := w.push(&e); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-got:
		if r.err != nil || len(r.batch) != 1 || !sameWalkEntry(&r.batch[0], &e) {
			t.Fatalf("take returned %d entries, err %v; want the pushed entry", len(r.batch), r.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("take did not return the pushed entry")
	}
	if b := w.buffered(); b != 0 {
		t.Fatalf("buffer accounts %d bytes after its only entry was taken", b)
	}

	// An empty chunk at the walk's end yields the end, with its error.
	w.mu.Lock()
	w.cur = &walkChunk{recs: make([]walkRec, 0, syncWalkChunk)}
	w.mu.Unlock()
	w.finish(errSynthWalk)
	b, err := w.take(nil)
	if len(b) != 0 || err != errSynthWalk {
		t.Fatalf("take at the walk's end returned %d entries, err %v; want none and %v", len(b), err, errSynthWalk)
	}
}
