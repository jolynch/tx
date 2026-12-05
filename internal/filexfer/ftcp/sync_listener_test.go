package ftcp

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jolynch/tx/internal/filexfer/encoding"
	"github.com/jolynch/tx/internal/filexfer/store"
)

// rootWalkers sends each SYNC root's walk to its own countingWalker, so one
// server can hold walks that stall, fail, panic, and succeed.
type rootWalkers map[string]*countingWalker

func (r rootWalkers) Walk(root string, fn func(encoding.WalkResult) error) error {
	return r[root].Walk(root, fn)
}

// syncSlotServer is a plaintext server whose SYNC roots each have their
// own walk.
type syncSlotServer struct {
	addr    string
	st      *store.Store
	walkers rootWalkers
	// real is a directory tree walked from disk; want is the sequential
	// handler's response to realOld for it.
	real, realOld, want string
}

func newSyncSlotServer(t *testing.T, idle time.Duration, walks map[string]encoding.Walker) *syncSlotServer {
	t.Helper()
	// A walk buffer of 4 KiB fills at once, so an endless walk blocks
	// while it holds its slot.
	return newSyncSlotServerOpts(t, syncSlotServerOpts{idle: idle, walks: walks, walkBufferBytes: 4096})
}

type syncSlotServerOpts struct {
	idle            time.Duration
	walks           map[string]encoding.Walker
	walkBufferBytes int64
	// sndBuf, when > 0, is the send buffer of every accepted connection,
	// so the writes of a SYNC whose client stopped reading stall early.
	sndBuf int
}

func newSyncSlotServerOpts(t *testing.T, o syncSlotServerOpts) *syncSlotServer {
	t.Helper()
	s := &syncSlotServer{walkers: rootWalkers{}, real: t.TempDir()}
	buildSyncTestTree(t, s.real, 300)
	s.realOld = runTXFERTest(t, s.real)
	writeTestFile(t, s.real, syncTestTreePath(7), "changed")
	writeTestFile(t, s.real, "new.txt", "new")
	if err := os.Remove(filepath.Join(s.real, syncTestTreePath(9))); err != nil {
		t.Fatal(err)
	}
	req := parseSYNCTestRequest(t, s.real)
	var ref bytes.Buffer
	if err := sequentialSYNC(context.Background(), req, bytes.NewReader(frameOldManifest(t, s.realOld)), &ref, realDeps(t, "/"), nil, defaultMaxSyncBodyBytes); err != nil {
		t.Fatalf("sequential SYNC: %v", err)
	}
	s.want = stripTransferID(unframeManifestWire(t, ref.Bytes()))

	s.walkers[s.real] = &countingWalker{walk: encoding.WalkManifestEntries}
	for root, walk := range o.walks {
		s.walkers[root] = &countingWalker{walk: walk}
	}
	s.st = store.NewStore()
	t.Cleanup(s.st.Close)
	opts := ServerOptions{Deps: NewRuntimeDeps(s.st, WithWalker(s.walkers.Walk)), KeepAliveTimeout: o.idle, syncWalkBufferBytes: o.walkBufferBytes}
	var ln net.Listener
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if o.sndBuf > 0 {
		ln = sndBufListener{Listener: ln, size: o.sndBuf}
	}
	go func() { _ = Serve(ln, opts) }()
	t.Cleanup(func() { _ = ln.Close() })
	s.addr = ln.Addr().String()
	return s
}

func (s *syncSlotServer) dial(t *testing.T) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", s.addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(20 * time.Second))
	return conn
}

// waitStarted waits up to d for root's walker to have started more than
// before walks, and reports whether it did.
func (s *syncSlotServer) waitStarted(root string, before int64, d time.Duration) bool {
	deadline := time.Now().Add(d)
	for s.walkers[root].started.Load() <= before {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(time.Millisecond)
	}
	return true
}

// stall sends a SYNC of root with half its body and waits for its walk to
// start, so the walk holds an early-walk slot until conn ends.
func (s *syncSlotServer) stall(t *testing.T, root string) net.Conn {
	t.Helper()
	before := s.walkers[root].started.Load()
	conn := s.dial(t)
	line, body := syncWireRequest(t, root, oneFileOldManifest(t, "a"), "none")
	if _, err := io.WriteString(conn, line); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(body[:len(body)/2]); err != nil {
		t.Fatal(err)
	}
	if !s.waitStarted(root, before, 10*time.Second) {
		t.Fatalf("stalled SYNC of %s never started its walk", root)
	}
	return conn
}

// syncReal sends a SYNC of the real tree whose body pauses halfway until
// its walk starts, for at most pause. It reports whether the walk started
// before the rest of the body, and checks the response against the
// sequential handler.
func (s *syncSlotServer) syncReal(t *testing.T, pause time.Duration) (early bool) {
	t.Helper()
	before := s.walkers[s.real].started.Load()
	conn := s.dial(t)
	line, body := syncWireRequest(t, s.real, s.realOld, "none")
	if _, err := io.WriteString(conn, line); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(body[:len(body)/2]); err != nil {
		t.Fatal(err)
	}
	early = s.waitStarted(s.real, before, pause)
	if _, err := conn.Write(body[len(body)/2:]); err != nil {
		t.Fatal(err)
	}
	if got := stripTransferID(readSYNCWireResponse(t, bufio.NewReader(conn))); got != s.want {
		t.Fatalf("SYNC response differs from the sequential handler\n%s", firstDiff(got, s.want))
	}
	if !s.waitStarted(s.real, before, 0) {
		t.Fatal("SYNC answered without walking")
	}
	return early
}

// failSYNC sends a whole SYNC of root with the given framed body and
// returns everything the server writes before it closes the connection.
func (s *syncSlotServer) failSYNC(t *testing.T, root string, body []byte) string {
	t.Helper()
	conn := s.dial(t)
	line, _ := syncWireRequest(t, root, "", "none")
	if _, err := io.WriteString(conn, line); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(body); err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("read failed SYNC: %v", err)
	}
	return string(raw)
}

func waitGoroutines(t *testing.T, baseline int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for runtime.NumGoroutine() > baseline {
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<20)
			t.Fatalf("goroutines: %d, baseline %d\n%s", runtime.NumGoroutine(), baseline, buf[:runtime.Stack(buf, true)])
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// panicWalk yields n entries and panics, after waiting for gate when it is
// not nil.
func panicWalk(n *atomic.Int64, gate func()) encoding.Walker {
	return func(_ string, fn func(encoding.WalkResult) error) error {
		if gate != nil {
			gate()
		}
		for i := int64(1); i <= n.Load(); i++ {
			e := encoding.ManifestEntry{Type: encoding.EntryTypeFile, ID: uint64(i), Path: "f" + strconv.FormatInt(i, 10), LinkTarget: -1}
			if err := fn(encoding.WalkResult{Entry: e}); err != nil {
				return err
			}
		}
		panic(errSynthPanic)
	}
}

// TestServeSYNCWalkPanicFailsOnlyThatSYNC panics in the walk over a real
// listener: before the body, behind a full buffer, and while the response
// streams. Each SYNC must fail with an error or a closed connection and
// leave no transfer, and the server must keep serving, with its walks
// still starting early and no goroutine left behind.
func TestServeSYNCWalkPanicFailsOnlyThatSYNC(t *testing.T) {
	var n atomic.Int64
	gate := make(chan struct{})
	beforeBody, midResponse := t.TempDir(), t.TempDir()
	s := newSyncSlotServer(t, 5*time.Second, map[string]encoding.Walker{
		beforeBody:  panicWalk(&n, nil),
		midResponse: panicWalk(&n, func() { <-gate }),
	})
	body := frameOldManifest(t, oneFileOldManifest(t, "f2"))
	baseline := runtime.NumGoroutine()

	for _, tc := range []struct {
		name     string
		root     string
		entries  int64
		holdBody bool // send the body only once the walk has panicked
	}{
		{"before the body", beforeBody, 0, true},
		{"after a few entries, before the body", beforeBody, 3, true},
		{"behind a full buffer", beforeBody, 500, false},
		{"while the response streams", midResponse, 5000, false},
	} {
		// More panics than early-walk slots: a panic that kept its slot
		// would stop later SYNCs from walking early.
		for i := range maxEarlySyncWalks + 1 {
			t.Run(fmt.Sprintf("%s/%d", tc.name, i), func(t *testing.T) {
				n.Store(tc.entries)
				before := s.walkers[tc.root].started.Load()
				var raw string
				if tc.root == midResponse {
					// The walk waits until the transfer exists, so the
					// response has begun when it panics.
					go func() {
						deadline := time.Now().Add(10 * time.Second)
						for len(s.st.ListTransfers()) == 0 && time.Now().Before(deadline) {
							time.Sleep(time.Millisecond)
						}
						gate <- struct{}{}
					}()
					raw = s.failSYNC(t, tc.root, body)
				} else if !tc.holdBody {
					raw = s.failSYNC(t, tc.root, body)
				} else {
					conn := s.dial(t)
					line, _ := syncWireRequest(t, tc.root, "", "none")
					if _, err := io.WriteString(conn, line); err != nil {
						t.Fatal(err)
					}
					// Hold the body until the walk has panicked.
					if !s.waitStarted(tc.root, before, 10*time.Second) {
						t.Fatal("walk never started")
					}
					s.walkers[tc.root].waitIdle(t)
					if _, err := conn.Write(body); err != nil {
						t.Fatal(err)
					}
					b, err := io.ReadAll(conn)
					if err != nil {
						t.Fatal(err)
					}
					raw = string(b)
				}
				if strings.HasSuffix(raw, "OK\r\n") || strings.HasSuffix(raw, "OK\n") {
					t.Fatalf("SYNC with a panicking walk succeeded: %q", raw)
				}
				if tc.holdBody && !strings.Contains(raw, "ERR INTERNAL sync walk failed") {
					t.Fatalf("SYNC with a panicking walk answered %q", raw)
				}
				s.walkers[tc.root].waitIdle(t)
				deadline := time.Now().Add(10 * time.Second)
				for len(s.st.ListTransfers()) != 0 {
					if time.Now().After(deadline) {
						t.Fatalf("SYNC with a panicking walk left %d transfers", len(s.st.ListTransfers()))
					}
					time.Sleep(time.Millisecond)
				}
			})
		}
	}
	if !s.syncReal(t, 10*time.Second) {
		t.Fatal("SYNC after panicking walks did not walk early")
	}
	waitGoroutines(t, baseline)
}

// TestServeSYNCEarlyWalkSlots holds every early-walk slot with stalled
// SYNCs over a real listener. Another SYNC must not walk until its body
// ends and must still answer as the sequential handler does. Every way a
// SYNC ends must return its slot, so later SYNCs walk early again.
func TestServeSYNCEarlyWalkSlots(t *testing.T) {
	const idle = 2 * time.Second
	stallRoot, errRoot, panicRoot := t.TempDir(), t.TempDir(), t.TempDir()
	var none atomic.Int64
	s := newSyncSlotServer(t, idle, map[string]encoding.Walker{
		stallRoot: endlessWalk,
		errRoot:   func(string, func(encoding.WalkResult) error) error { return errSynthWalk },
		panicRoot: panicWalk(&none, nil),
	})
	baseline := runtime.NumGoroutine()
	goodBody := frameOldManifest(t, oneFileOldManifest(t, "a"))

	stallAll := func(t *testing.T) []net.Conn {
		t.Helper()
		var conns []net.Conn
		for range maxEarlySyncWalks {
			conns = append(conns, s.stall(t, stallRoot))
		}
		if s.syncReal(t, 200*time.Millisecond) {
			t.Fatalf("SYNC walked early while %d stalled SYNCs held every slot", maxEarlySyncWalks)
		}
		return conns
	}

	t.Run("full: closing the stalled SYNCs frees their slots", func(t *testing.T) {
		conns := stallAll(t)
		// A SYNC without a slot returns no slot of its own.
		if s.syncReal(t, 200*time.Millisecond) {
			t.Fatal("second SYNC walked early while every slot was held")
		}
		for _, c := range conns {
			_ = c.Close()
		}
		if !s.syncReal(t, 10*time.Second) {
			t.Fatal("SYNC did not walk early after the stalled SYNCs closed")
		}
	})

	t.Run("full: idle timeout frees the slots", func(t *testing.T) {
		conns := stallAll(t)
		for _, c := range conns {
			waitPeerClosed(t, c)
		}
		if !s.syncReal(t, 10*time.Second) {
			t.Fatal("SYNC did not walk early after the stalled SYNCs timed out")
		}
	})

	// Each way a SYNC ends, repeated past the slot count: a path that
	// leaked its slot would leave none for the check that follows.
	ends := []struct {
		name string
		run  func(t *testing.T)
	}{
		{"success", func(t *testing.T) {
			if !s.syncReal(t, 10*time.Second) {
				t.Fatal("SYNC did not walk early")
			}
		}},
		{"bad body", func(t *testing.T) {
			raw := s.failSYNC(t, stallRoot, frameOldManifest(t, "F 1 0 0 644 0:3:abc\n\n"))
			if !strings.Contains(raw, "ERR BAD_REQUEST invalid old manifest") {
				t.Fatalf("bad SYNC answered %q", raw)
			}
		}},
		{"closed mid-body", func(t *testing.T) {
			_ = s.stall(t, stallRoot).Close()
		}},
		{"walk error", func(t *testing.T) {
			if raw := s.failSYNC(t, errRoot, goodBody); !strings.Contains(raw, "ERR BAD_REQUEST "+errSynthWalk.Error()) {
				t.Fatalf("failing walk answered %q", raw)
			}
		}},
		{"walk panic", func(t *testing.T) {
			if raw := s.failSYNC(t, panicRoot, goodBody); !strings.Contains(raw, "ERR INTERNAL sync walk failed") {
				t.Fatalf("panicking walk answered %q", raw)
			}
		}},
	}
	for _, end := range ends {
		t.Run(end.name, func(t *testing.T) {
			transfers := len(s.st.ListTransfers())
			for range maxEarlySyncWalks + 1 {
				end.run(t)
			}
			for _, w := range s.walkers {
				w.waitIdle(t)
			}
			if !s.syncReal(t, 10*time.Second) {
				t.Fatalf("SYNC did not walk early after %d SYNCs ended by %s", maxEarlySyncWalks+1, end.name)
			}
			if end.name != "success" {
				if got := len(s.st.ListTransfers()); got != transfers+1 {
					t.Fatalf("%s SYNCs left %d transfers", end.name, got-transfers-1)
				}
			}
		})
	}
	for _, w := range s.walkers {
		w.waitIdle(t)
	}
	waitGoroutines(t, baseline)
}

// sndBufListener sets the send buffer of every connection it accepts.
type sndBufListener struct {
	net.Listener
	size int
}

func (l sndBufListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetWriteBuffer(l.size)
	}
	return conn, err
}

// dialSmallRcvBuf dials with a receive buffer of size set before the
// handshake, so the window a client that stops reading advertises stays
// small.
func (s *syncSlotServer) dialSmallRcvBuf(t *testing.T, size int) net.Conn {
	t.Helper()
	d := net.Dialer{Control: func(_, _ string, c syscall.RawConn) error {
		var serr error
		if err := c.Control(func(fd uintptr) {
			serr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, size)
		}); err != nil {
			return err
		}
		return serr
	}}
	conn, err := d.Dial("tcp", s.addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(20 * time.Second))
	return conn
}

// TestServeSYNCStalledReaderSlots runs every early-walk slot's SYNC over a
// real listener, with small socket buffers so the server's writes stall
// soon after a client stops reading. Clients that stop reading right
// after a request whose walk filled the early buffer keep their slots, so
// another SYNC walks only after its request. Once those clients have read
// enough of the response to drain their walks' buffers, they stop again
// mid-response, and their slots are free for another SYNC to walk early.
func TestServeSYNCStalledReaderSlots(t *testing.T) {
	stallRoot := t.TempDir()
	var yielded atomic.Int64
	countedWalk := func(_ string, fn func(encoding.WalkResult) error) error {
		for i := uint64(1); ; i++ {
			e := encoding.ManifestEntry{Type: encoding.EntryTypeFile, ID: i, Path: fmt.Sprintf("f%09d", i), LinkTarget: -1}
			if err := fn(encoding.WalkResult{Entry: e}); err != nil {
				return err
			}
			yielded.Add(1)
		}
	}
	s := newSyncSlotServerOpts(t, syncSlotServerOpts{
		idle:            20 * time.Second,
		walks:           map[string]encoding.Walker{stallRoot: countedWalk},
		walkBufferBytes: stallEarlyBytes,
		sndBuf:          4096,
	})
	baseline := runtime.NumGoroutine()

	var conns []net.Conn
	var bodies [][]byte
	for range maxEarlySyncWalks {
		before := s.walkers[stallRoot].started.Load()
		conn := s.dialSmallRcvBuf(t, 4096)
		line, body := syncWireRequest(t, stallRoot, oneFileOldManifest(t, "a"), "none")
		if _, err := io.WriteString(conn, line); err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Write(body[:len(body)/2]); err != nil {
			t.Fatal(err)
		}
		if !s.waitStarted(stallRoot, before, 10*time.Second) {
			t.Fatal("stalled SYNC never started its walk")
		}
		conns = append(conns, conn)
		bodies = append(bodies, body[len(body)/2:])
	}
	waitStable(t, "the early walks", yielded.Load)
	if full := int64(maxEarlySyncWalks) * (stallEarlyBytes*syncWalkChunk/fixedChunkBytes - syncWalkChunk); yielded.Load() < full {
		t.Fatalf("early walks buffered %d entries, want at least %d", yielded.Load(), full)
	}
	// End every request and read nothing.
	for i, conn := range conns {
		if _, err := conn.Write(bodies[i]); err != nil {
			t.Fatal(err)
		}
	}
	waitStable(t, "the stalled SYNCs", yielded.Load)
	if s.syncReal(t, 300*time.Millisecond) {
		t.Fatalf("SYNC walked early while %d SYNCs with full buffers held every slot", maxEarlySyncWalks)
	}

	// Read past every early entry, then stop again mid-response.
	for _, conn := range conns {
		if _, err := io.CopyN(io.Discard, conn, 3<<20); err != nil {
			t.Fatalf("read SYNC response: %v", err)
		}
	}
	waitStable(t, "the drained SYNCs", yielded.Load)
	if !s.syncReal(t, 10*time.Second) {
		t.Fatalf("SYNC did not walk early while %d drained SYNCs streamed", maxEarlySyncWalks)
	}

	for _, conn := range conns {
		_ = conn.Close()
	}
	for _, w := range s.walkers {
		w.waitIdle(t)
	}
	if !s.syncReal(t, 10*time.Second) {
		t.Fatal("SYNC did not walk early after the stalled SYNCs closed")
	}
	waitGoroutines(t, baseline)
}
