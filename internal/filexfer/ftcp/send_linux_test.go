//go:build linux

// Linux only: the benchmark reads from a memfd (unix.MemfdCreate), and the
// zero-copy path it compares is tee/splice. The _linux file name already
// implies this constraint; the line above states it where a reader sees it.

package ftcp

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jolynch/tx/internal/events"
	"github.com/jolynch/tx/internal/faults"
	"github.com/jolynch/tx/internal/filexfer/encoding"
	"github.com/jolynch/tx/internal/filexfer/limit"
	"github.com/jolynch/tx/internal/sysio"
	"github.com/zeebo/xxh3"
	"golang.org/x/sys/unix"
)

// BenchmarkSendFramePayload compares the zero-copy and buffered frame paths
// for one whole-file frame per op, the shape of a small-file SEND. The source
// is a memfd and the sink a loopback socket drained to io.Discard, so it
// measures per-frame CPU and syscalls without disk I/O.
func BenchmarkSendFramePayload(b *testing.B) {
	paths := []struct {
		name   string
		stream func(*os.File, *int64, frameStreamArgs) (frameStreamStats, error)
	}{
		{"zerocopy", streamFramePayloadZeroCopy},
		{"buffered", streamFramePayloadBuffered},
	}
	sizes := []struct {
		name string
		size int
	}{
		{"4KiB", 4 << 10},
		{"16KiB", 16 << 10},
		{"64KiB", 64 << 10},
		{"256KiB", 256 << 10},
		{"1MiB", 1 << 20},
		{"4MiB", 4 << 20},
	}
	for _, size := range sizes {
		src := memfdWithPayload(b, zeroCopyPayload(size.size))
		for _, path := range paths {
			b.Run(path.name+"/"+size.name, func(b *testing.B) {
				server, client := newTCPPair(b)
				defer server.Close()
				drained := make(chan struct{})
				go func() {
					defer close(drained)
					_, _ = io.Copy(io.Discard, client)
				}()
				frameSize := int64(size.size)
				md := encoding.FileFrameMetadata{Size: frameSize, Mode: "0644", UID: "0", GID: "0", User: "root", Group: "root"}
				b.SetBytes(frameSize)
				b.ReportAllocs()
				for b.Loop() {
					offset := int64(0)
					if _, err := path.stream(src, &offset, frameStreamArgs{
						Ctx:           context.Background(),
						FileID:        1,
						FrameSize:     frameSize,
						Comp:          "none",
						Mode:          loadStrategyFast,
						HeaderTS:      1,
						IsTerminal:    true,
						TerminalMD:    &md,
						WindowHasher:  xxh3.New128(),
						Output:        server,
						OutputTCPConn: server,
						PipeSizeBytes: desiredPipeSizeBytes(frameSize, frameSize),
					}); err != nil {
						b.Fatalf("stream frame: %v", err)
					}
				}
				b.StopTimer()
				_ = server.Close()
				<-drained
				_ = client.Close()
			})
		}
	}
}

func memfdWithPayload(b testing.TB, payload []byte) *os.File {
	b.Helper()
	fd, err := unix.MemfdCreate("tx-send-bench", 0)
	if err != nil {
		b.Skipf("memfd_create: %v", err)
	}
	f := os.NewFile(uintptr(fd), "tx-send-bench")
	b.Cleanup(func() { _ = f.Close() })
	if _, err := f.Write(payload); err != nil {
		b.Fatalf("write memfd: %v", err)
	}
	return f
}

// TestSendSyscallGates checks the SEND syscall sites that a short test
// transfer may not reach (poll waits only on a full socket, readahead runs in
// the background) each ask the injector's gate.
func TestSendSyscallGates(t *testing.T) {
	inj := faults.New(faults.Config{Seed: 1})
	src := memfdWithPayload(t, zeroCopyPayload(2<<20))
	defer src.Close()
	reached := func(sc faults.Syscall, name string) {
		t.Helper()
		if inj.Counts().Sys[sc] == 0 {
			t.Fatalf("%s skipped its gate", name)
		}
	}

	sc := faultZeroCopySyscalls(inj, zeroCopySyscalls{
		splice: func(int, *int64, int, *int64, int, int) (int64, error) { return 1, nil },
		tee:    func(int, int, int, int) (int64, error) { return 1, nil },
		poll:   func([]unix.PollFd, int) (int, error) { return 1, nil },
	})
	_, _ = sc.splice(0, nil, 0, nil, 1, 0)
	_, _ = sc.tee(0, 0, 1, 0)
	_, _ = sc.poll(nil, 0)
	reached(faults.SysSplice, "splice")
	reached(faults.SysTee, "tee")
	reached(faults.SysPoll, "poll")

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	// The default pipe is 64 KiB; a passing gate must still resize it.
	growPipeBestEffort(inj, r, 256<<10)
	reached(faults.SysFcntl, "F_SETPIPE_SZ")
	if size, err := unix.FcntlInt(r.Fd(), unix.F_GETPIPE_SZ, 0); err != nil || size != 256<<10 {
		t.Fatalf("pipe size %d (%v) after a passing gate, want %d", size, err, 256<<10)
	}

	tryAdviseSequential(inj, src, 0, 1<<20)
	reached(faults.SysFadvise, "fadvise")

	// A hint already queued is applied before the stop function returns.
	done := make(chan struct{})
	hints, stop := startFrameReadahead(inj, src, done)
	sendReadaheadHint(hints, readaheadHint{offset: 0, length: 1 << 20})
	stop()
	close(done)
	reached(faults.SysReadahead, "readahead")
}

// A failing gate must prevent the raw operation, including test-supplied
// operations. Short faults must change the request rather than the result.
func TestSendZeroCopyCallFaults(t *testing.T) {
	for _, kind := range []string{"splice", "tee", "poll"} {
		t.Run(kind+" fail", func(t *testing.T) {
			inj := faults.New(faults.Config{Seed: 1, Specs: map[faults.Family]string{faults.FamilySys: kind + ".fail=1"}})
			called := false
			sc := faultZeroCopySyscalls(inj, zeroCopySyscalls{
				splice: func(int, *int64, int, *int64, int, int) (int64, error) { called = true; return 7, nil },
				tee:    func(int, int, int, int) (int64, error) { called = true; return 7, nil },
				poll:   func([]unix.PollFd, int) (int, error) { called = true; return 7, nil },
			})
			var n int64
			var err error
			switch kind {
			case "splice":
				n, err = sc.splice(0, nil, 0, nil, 7, 0)
			case "tee":
				n, err = sc.tee(0, 0, 7, 0)
			case "poll":
				var count int
				count, err = sc.poll(nil, 0)
				n = int64(count)
			}
			if called || n != 0 || err == nil {
				t.Fatalf("failed %s gate: called=%v, n=%d, err=%v", kind, called, n, err)
			}
		})
	}
	for _, kind := range []string{"splice", "tee"} {
		t.Run(kind+" short", func(t *testing.T) {
			inj := faults.New(faults.Config{Seed: 1, Specs: map[faults.Family]string{faults.FamilySys: kind + ".short=1"}})
			const requested = 4096
			called := 0
			check := func(rfd, wfd, n, flags int) (int64, error) {
				called++
				if rfd != 11 || wfd != 12 || flags != unix.SPLICE_F_MOVE || n <= 0 || n >= requested {
					t.Fatalf("short %s forwarded (%d, %d, %d, %d)", kind, rfd, wfd, n, flags)
				}
				return int64(n), unix.EIO
			}
			roff, woff := int64(3), int64(5)
			sc := faultZeroCopySyscalls(inj, zeroCopySyscalls{
				splice: func(rfd int, ro *int64, wfd int, wo *int64, n int, flags int) (int64, error) {
					if ro != &roff || wo != &woff {
						t.Fatal("splice changed offset pointers")
					}
					return check(rfd, wfd, n, flags)
				},
				tee: check,
			})
			var n int64
			var err error
			if kind == "splice" {
				n, err = sc.splice(11, &roff, 12, &woff, requested, unix.SPLICE_F_MOVE)
			} else {
				n, err = sc.tee(11, 12, requested, unix.SPLICE_F_MOVE)
			}
			if called != 1 || n <= 0 || !errors.Is(err, unix.EIO) {
				t.Fatalf("short %s: calls=%d, n=%d, err=%v", kind, called, n, err)
			}
		})
	}
}

func TestKernelZeroCopyPollReadiness(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	sc := kernelZeroCopySyscalls()
	// An empty pipe is writable and has nothing to read. Checking both the
	// count and revents proves the default binding performs the actual poll.
	fds := []unix.PollFd{
		{Fd: int32(r.Fd()), Events: unix.POLLIN},
		{Fd: int32(w.Fd()), Events: unix.POLLOUT},
	}
	if n, err := sc.poll(fds, 0); n != 1 || err != nil || fds[0].Revents != 0 || fds[1].Revents != unix.POLLOUT {
		t.Fatalf("empty pipe poll = %d, %v, fds=%+v", n, err, fds)
	}
	if _, err := w.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	if n, err := sc.poll(fds[:1], 0); n != 1 || err != nil || fds[0].Revents != unix.POLLIN {
		t.Fatalf("readable pipe poll = %d, %v, fds=%+v", n, err, fds[:1])
	}
}

func TestSendZeroCopySetupFailure(t *testing.T) {
	src := memfdWithPayload(t, []byte("payload"))
	for _, sc := range []faults.Syscall{faults.SysPipe, faults.SysDup} {
		t.Run(sc.String(), func(t *testing.T) {
			inj := faults.New(faults.Config{Seed: 1, Specs: map[faults.Family]string{faults.FamilySys: sc.String() + ".fail=1"}})
			server, client := newTCPPair(t)
			defer server.Close()
			defer client.Close()
			var out bytes.Buffer
			offset := int64(0)
			hasher := xxh3.New128()
			stats, err := streamFramePayloadZeroCopy(src, &offset, frameStreamArgs{
				Ctx: context.Background(), FileID: 1, FrameSize: 7, Comp: "none", Mode: loadStrategyFast,
				HeaderTS: 1, IsTerminal: true, WindowHasher: hasher,
				Output: &out, OutputTCPConn: server, PipeSizeBytes: 4096, Faults: inj,
			})
			if err == nil || stats.WindowHashToken != "" || offset != 0 || out.Len() != 0 || hasher.Sum128() != xxh3.New128().Sum128() {
				t.Fatalf("setup failure emitted a frame: err=%v, stats=%+v, offset=%d, output=%q", err, stats, offset, out.Bytes())
			}
			if inj.Counts().Sys[sc] != 1 || inj.Counts().Sys[faults.SysSplice] != 0 {
				t.Fatalf("setup failure gate counts: %v", inj.Counts().Sys)
			}
			sys := inj.Counts().Sys
			if sc == faults.SysPipe && (sys[faults.SysDup] != 0 || sys[faults.SysFcntl] != 0) {
				t.Fatalf("failed source pipe continued setup: %v", sys)
			}
			if sc == faults.SysDup && (sys[faults.SysPipe] != 1 || sys[faults.SysFcntl] != 2) {
				t.Fatalf("failed dup continued setup: %v", sys)
			}
			if sc == faults.SysDup && !errors.Is(err, unix.EMFILE) {
				t.Fatalf("dup failure = %v; want EMFILE", err)
			}
			// Cleanup must leave the original connection owned by its caller.
			_ = client.SetReadDeadline(time.Now().Add(time.Second))
			if _, err := server.Write([]byte("x")); err != nil {
				t.Fatal(err)
			}
			var got [1]byte
			if _, err := io.ReadFull(client, got[:]); err != nil || got[0] != 'x' {
				t.Fatalf("original socket unusable after setup failure: %q, %v", got, err)
			}
		})
	}
}

func TestSendHintGuardsAndFailures(t *testing.T) {
	src := memfdWithPayload(t, []byte("payload"))
	for _, test := range []struct {
		name    string
		sc      faults.Syscall
		call    func(*faults.Injector, *os.File, int64, int64)
		minimum int64
	}{
		{"sequential", faults.SysFadvise, tryAdviseSequential, minSequentialAdviceBytes},
		{"readahead", faults.SysReadahead, tryReadAheadRange, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			inj := faults.New(faults.Config{Seed: 1, Specs: map[faults.Family]string{faults.FamilySys: test.sc.String() + ".fail=1"}})
			test.call(inj, nil, 0, test.minimum)
			test.call(inj, src, -1, test.minimum)
			test.call(inj, src, 0, test.minimum-1)
			if n := inj.Counts().Sys[test.sc]; n != 0 {
				t.Fatalf("invalid hint asked gate %d times", n)
			}
			test.call(inj, src, 0, test.minimum)
			if n := inj.Counts().Sys[test.sc]; n != 1 {
				t.Fatalf("minimum valid hint asked gate %d times; want 1", n)
			}
		})
	}
	t.Run("pipe resize", func(t *testing.T) {
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		defer w.Close()
		before, err := unix.FcntlInt(r.Fd(), unix.F_GETPIPE_SZ, 0)
		if err != nil {
			t.Fatal(err)
		}
		inj := faults.New(faults.Config{Seed: 1, Specs: map[faults.Family]string{faults.FamilySys: "fcntl.fail=1"}})
		growPipeBestEffort(inj, r, 0)
		if inj.Counts().Sys[faults.SysFcntl] != 0 {
			t.Fatal("zero size asked fcntl gate")
		}
		growPipeBestEffort(inj, r, before/2)
		after, err := unix.FcntlInt(r.Fd(), unix.F_GETPIPE_SZ, 0)
		if err != nil || after != before || inj.Counts().Sys[faults.SysFcntl] != 1 {
			t.Fatalf("failed resize changed pipe: before=%d after=%d err=%v counts=%v", before, after, err, inj.Counts().Sys)
		}
	})
}

func TestSendTCPByteCountsDirectionsAndFallback(t *testing.T) {
	server, client := newTCPPair(t)
	defer server.Close()
	defer client.Close()
	payload := []byte("one direction only")
	if _, err := client.Write(payload); err != nil {
		t.Fatal(err)
	}
	_ = server.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := io.ReadFull(server, make([]byte, len(payload))); err != nil {
		t.Fatal(err)
	}
	wrapped := faults.New(faults.Config{}).WrapConn(server, faults.Server)
	if received, sent := tcpByteCounts(wrapped); received < int64(len(payload)) || sent != 0 {
		t.Fatalf("reader counts = %d, %d; want received >= %d, sent = 0", received, sent, len(payload))
	}
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	server.Close()
	for _, conn := range []net.Conn{nil, a, server} {
		if received, sent := tcpByteCounts(conn); received != 0 || sent != 0 {
			t.Fatalf("unsupported/closed socket counts = %d, %d", received, sent)
		}
	}
}

func TestSendDuplicateConnFDOwnership(t *testing.T) {
	server, client := newTCPPair(t)
	defer server.Close()
	defer client.Close()
	fd, err := dupConnFD(server)
	if err != nil || fd < 0 {
		t.Fatalf("dupConnFD = %d, %v", fd, err)
	}
	defer unix.Close(fd)
	server.Close()
	// Closing Go's connection must not close the descriptor the SEND loop
	// owns. Returning the original socket descriptor would fail here.
	if n, err := unix.Write(fd, []byte("x")); n != 1 || err != nil {
		t.Fatalf("write through duplicate after source close = %d, %v", n, err)
	}
	_ = client.SetReadDeadline(time.Now().Add(time.Second))
	var got [1]byte
	if _, err := io.ReadFull(client, got[:]); err != nil || got[0] != 'x' {
		t.Fatalf("read through duplicate = %q, %v", got, err)
	}
	if fd, err := dupConnFD(server); fd != -1 || err == nil {
		t.Fatalf("closed connection dup = %d, %v; want -1, error", fd, err)
	}
}

func TestFTCPErrnoClassification(t *testing.T) {
	for _, test := range []struct {
		err        error
		brokenPipe bool
		directIO   bool
	}{
		{nil, false, false},
		{unix.EPIPE, true, false},
		{unix.ECONNRESET, true, false},
		{io.ErrClosedPipe, true, false},
		{net.ErrClosed, true, false},
		{unix.EINVAL, false, true},
		{unix.EIO, false, false},
		{io.EOF, false, false},
	} {
		for _, err := range []error{test.err, &os.PathError{Op: "test", Path: "/file", Err: test.err}} {
			if got := isBrokenPipe(err); got != test.brokenPipe {
				t.Errorf("isBrokenPipe(%v) = %v; want %v", err, got, test.brokenPipe)
			}
			if got := isDirectIOReadError(err); got != test.directIO {
				t.Errorf("isDirectIOReadError(%v) = %v; want %v", err, got, test.directIO)
			}
		}
	}
}

// TestSendSiteGateCounts checks the exact number of gate calls each SEND and
// CXSUM site makes, so a site that drops its gate cannot hide behind another
// site asking the same gate.
func TestSendSiteGateCounts(t *testing.T) {
	path := writeTempSendFile(t, zeroCopyPayload(64<<10))

	t.Run("zero-copy frame", func(t *testing.T) {
		inj := faults.New(faults.Config{Seed: 1})
		src, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer src.Close()
		server, client := newTCPPair(t)
		defer client.Close()
		drained := make(chan struct{})
		go func() {
			defer close(drained)
			_, _ = io.Copy(io.Discard, client)
		}()
		md := encoding.FileFrameMetadata{Size: 64 << 10, Mode: "0644"}
		offset := int64(0)
		_, err = streamFramePayloadZeroCopy(src, &offset, frameStreamArgs{
			Ctx: context.Background(), FileID: 1, FrameSize: 64 << 10, Comp: "none", Mode: loadStrategyFast,
			HeaderTS: 1, IsTerminal: true, TerminalMD: &md, WindowHasher: xxh3.New128(),
			Output: server, OutputTCPConn: server, PipeSizeBytes: 64 << 10, Faults: inj,
		})
		_ = server.Close()
		<-drained
		if err != nil {
			t.Fatal(err)
		}
		// Two pipes, each end resized, and one duplicated socket.
		sys := inj.Counts().Sys
		if sys[faults.SysPipe] != 2 || sys[faults.SysFcntl] != 4 || sys[faults.SysDup] != 1 ||
			sys[faults.SysSplice] < 2 || sys[faults.SysTee] < 1 {
			t.Fatalf("zero-copy frame gate counts %v", sys)
		}
	})

	t.Run("SEND item", func(t *testing.T) {
		inj := faults.New(faults.Config{Seed: 1})
		deps := &mockDeps{filePath: path}
		var out bytes.Buffer
		o := unbufferedSendOutput(&out)
		o.faults = inj
		if _, err := streamSendItem(context.Background(), o, deps, "tx1", sendItem{FileID: 1, Comp: "none", Path: path, Mode: loadStrategyFast},
			mustFileRef(t, deps, 1, path), defaultZeroCopyMinFrameBytes); err != nil {
			t.Fatal(err)
		}
		// Two fstats: one at open, one after the window's last read to check
		// the source did not change.
		c := inj.Counts()
		if c.Opens[faults.SiteSendOpen] != 1 || c.Sys[faults.SysFstat] != 2 || c.Reads[faults.SiteSendRead] != 1 {
			t.Fatalf("SEND item counts %+v", c)
		}
	})

	t.Run("CXSUM item", func(t *testing.T) {
		inj := faults.New(faults.Config{Seed: 1})
		deps := &mockDeps{filePath: path}
		req, err := ParseRequest([]byte(`CXSUM tx1`))
		if err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		ctx := faults.NewContext(context.Background(), inj)
		if err := handleCXSUMWithInput(ctx, req, framedItemBody(t, `fd=1 "/a" offset=0 size=5 algo=xxh128`), &out, deps); err != nil {
			t.Fatal(err)
		}
		c := inj.Counts()
		if c.Opens[faults.SiteCXSUMOpen] != 1 || c.Sys[faults.SysFstat] != 1 || c.Reads[faults.SiteCXSUMRead] != 1 {
			t.Fatalf("CXSUM item counts %+v", c)
		}
	})
}

// gateWaitWriter blocks its first write until inj has answered the gate sc,
// failing after a few seconds. SEND queues the readahead hint for the next
// frame before streaming the current one, so holding the first frame's write
// gives the readahead goroutine a hint it must apply.
type gateWaitWriter struct {
	inj     *faults.Injector
	sc      faults.Syscall
	waited  bool
	reached bool
}

func (w *gateWaitWriter) Write(p []byte) (int, error) {
	if !w.waited {
		w.waited = true
		deadline := time.Now().Add(5 * time.Second)
		for !w.reached && time.Now().Before(deadline) {
			w.reached = w.inj.Counts().Sys[w.sc] > 0
			time.Sleep(time.Millisecond)
		}
	}
	return len(p), nil
}

// TestSendItemReachesReadaheadGate checks SEND's frame readahead goes
// through the injector, by way of streamSendItem rather than the helper.
func TestSendItemReachesReadaheadGate(t *testing.T) {
	path := writeTempSendFile(t, zeroCopyPayload(int(3*defaultFileFrameLogicalSize)))
	inj := faults.New(faults.Config{Seed: 1})
	w := &gateWaitWriter{inj: inj, sc: faults.SysReadahead}
	out := unbufferedSendOutput(w)
	out.faults = inj
	deps := &mockDeps{filePath: path}
	if _, err := streamSendItem(context.Background(), out, deps, "tx1", sendItem{FileID: 1, Comp: "none", Path: path, Mode: loadStrategyFast},
		mustFileRef(t, deps, 1, path), defaultZeroCopyMinFrameBytes); err != nil {
		t.Fatal(err)
	}
	if !w.reached {
		t.Fatal("SEND readahead never reached its gate")
	}
}

// TestRefusalsHalfCloseThroughFaultWrapper checks a busy or diagnostic
// refusal on a wrapped socket still half-closes it, so the client reads EOF
// while the server is still draining the client's opening, as it does
// without the wrapper.
func TestRefusalsHalfCloseThroughFaultWrapper(t *testing.T) {
	inj := faults.New(faults.Config{Seed: 1})
	for name, refuse := range map[string]func(net.Conn){
		"busy":       func(c net.Conn) { refuseBusy(c, nil) },
		"diagnostic": func(c net.Conn) { writeDiagnostic(c, "ERR TEST refused", time.Now().Add(5*time.Second)) },
	} {
		t.Run(name, func(t *testing.T) {
			server, client := newTCPPair(t)
			defer server.Close() // writeDiagnostic leaves closing to its caller
			defer client.Close()
			done := make(chan struct{})
			go func() {
				defer close(done)
				refuse(inj.WrapConn(server, faults.Server))
			}()
			_ = client.SetReadDeadline(time.Now().Add(5 * time.Second))
			if _, err := io.ReadAll(client); err != nil {
				t.Fatal(err)
			}
			// A half-closed socket reaches EOF while the server drains for
			// up to busyDrainTimeout; a fully closed one only after.
			time.Sleep(busyDrainTimeout / 10)
			select {
			case <-done:
				t.Fatal("EOF arrived only when the server closed the connection")
			default:
			}
			<-done
		})
	}
}

// The server's --bwlimit paces a fast SEND's file data, through a plain
// writer and through a TCP socket. On the socket it also turns off zero-copy
// frames, which would bypass it. Every frame reaches the writer before the
// handler returns, so the OK line, or the ERR line of an item that fails
// after another was sent, follows the frames sent before it.
func TestHandleSENDFastBandwidthLimit(t *testing.T) {
	const size, rate, burst = 3 << 20, 16 << 20, 1 << 20
	// The burst goes out at once and the rest at the rate.
	const least = (size - burst) * time.Second / rate * 4 / 5
	data := make([]byte, size)
	rand.New(rand.NewSource(9)).Read(data)
	path := writeTempSendFile(t, data)
	req, err := ParseRequest([]byte("SEND tx1 mode=fast"))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		tcp   bool
		items []string
		ok    bool
	}{
		{"plain", false, []string{fmt.Sprintf("fd=1 %q comp=none", path)}, true},
		{"tcp", true, []string{fmt.Sprintf("fd=1 %q comp=none", path)}, true},
		{"error after a sent item", true, []string{fmt.Sprintf("fd=1 %q comp=none", path), fmt.Sprintf("fd=2 %q comp=none", path)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limiter, err := limit.NewLimiterFromBps(rate, burst)
			if err != nil {
				t.Fatal(err)
			}
			sink := events.NewSink()
			var mu sync.Mutex
			var paths []string
			sink.Subscribe(func(e events.Event) {
				for _, f := range e.Fields {
					if e.Name == "window" && f.Key == "send_path" {
						mu.Lock()
						paths = append(paths, f.Val.(string))
						mu.Unlock()
					}
				}
			})
			ctx := events.WithScope(context.Background(), events.Scope{Sink: sink, Conn: 1})
			deps := &mockDeps{filePath: path, missingIDs: map[uint64]bool{2: true}}
			var out io.Writer
			var plain bytes.Buffer
			var finish func(line string) []byte
			if tc.tcp {
				server, client := newTCPPair(t)
				received := make(chan []byte, 1)
				go func() {
					raw, _ := io.ReadAll(client)
					received <- raw
				}()
				out = server
				finish = func(line string) []byte {
					_, _ = io.WriteString(server, line)
					_ = server.Close()
					raw := <-received
					_ = client.Close()
					return raw
				}
			} else {
				out = &plain
				finish = func(line string) []byte {
					plain.WriteString(line)
					return plain.Bytes()
				}
			}
			start := time.Now()
			// A 64 KiB zero-copy minimum makes every frame eligible for it.
			err = handleSENDWithOptions(ctx, req, framedItemBody(t, tc.items...), out, deps, limiter, 64<<10, 25)
			elapsed := time.Since(start)
			line := "OK\r\n"
			if err != nil {
				line = "ERR NOT_FOUND\r\n"
			}
			if (err == nil) != tc.ok {
				t.Fatalf("handler error = %v, want ok=%v", err, tc.ok)
			}
			raw := finish(line)
			if elapsed < least {
				t.Fatalf("%d bytes at %d B/s took %v, under %v: the limiter did not pace them", size, rate, elapsed, least)
			}
			body, found := bytes.CutSuffix(raw, []byte(line))
			if !found {
				t.Fatalf("response does not end with its status line %q", line)
			}
			frames, err := decodeFrameStream(body)
			if err != nil {
				t.Fatalf("frames before the status line: %v", err)
			}
			var got []byte
			for _, f := range frames {
				got = append(got, f.Logical...)
			}
			if !bytes.Equal(got, data) {
				t.Fatalf("frames carried %d bytes, want the file's %d", len(got), len(data))
			}
			mu.Lock()
			defer mu.Unlock()
			for _, p := range paths {
				if p != sendPathBuffered {
					t.Fatalf("a limited frame took the %s path", p)
				}
			}
			if len(paths) == 0 {
				t.Fatal("no window events")
			}
		})
	}
}

// directIOTempDir returns a temporary directory whose filesystem accepts
// O_DIRECT, or skips the test. t.TempDir is often tmpfs, which rejects
// O_DIRECT at open, so /var/tmp is tried after it.
func directIOTempDir(t *testing.T) string {
	t.Helper()
	for _, parent := range []string{"", "/var/tmp"} {
		dir, err := os.MkdirTemp(parent, "tx-direct-io-")
		if err != nil {
			continue
		}
		t.Cleanup(func() { _ = os.RemoveAll(dir) })
		probe := filepath.Join(dir, "probe")
		if err := os.WriteFile(probe, make([]byte, 4096), 0o644); err != nil {
			continue
		}
		fd, err := os.OpenFile(probe, os.O_RDONLY|unix.O_DIRECT, 0)
		if err != nil {
			continue
		}
		_ = fd.Close()
		return dir
	}
	t.Skip("no temporary directory accepts O_DIRECT")
	return ""
}

// A gentle SEND opens its file with O_DIRECT, so a compressed frame reads
// contiguously into one buffer and an uncompressed one is staged. On kernels
// that reject an unaligned direct read with EINVAL, an unaligned tail makes
// the item reopen without direct I/O and resend that frame: after earlier
// frames, or as the window's first; newer kernels serve the tail directly.
// Each run checks the decoded bytes, every header's codec, offset, and size,
// and that the terminal trailer and the recorded hash cover exactly the
// window.
func TestSendItemDirectIOFramesAndFallback(t *testing.T) {
	dir := directIOTempDir(t)
	frame := int(defaultFileFrameLogicalSize)
	for _, size := range []int{
		2 * frame,       // aligned: O_DIRECT throughout
		2*frame + 1000,  // unaligned tail: falls back after two frames
		5000,            // unaligned single frame: falls back before any frame
		frame + 64<<10,  // aligned tail shorter than a frame
		3*frame + 4097,  // tail one byte past a page
		frame - 512 + 1, // unaligned, just under one frame
	} {
		data := wordyBytes(size)
		path := filepath.Join(dir, "f"+strconv.Itoa(size))
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
		want := encoding.FormatXXH128HashToken(xxh3.Hash128(data))
		for _, comp := range []string{"none", encoding.EncodingLz4, encoding.EncodingZstd} {
			for _, mode := range []string{loadStrategyGentle, loadStrategyFast} {
				deps := &mockDeps{filePath: path}
				var out bytes.Buffer
				sent, err := streamSendItem(context.Background(), unbufferedSendOutput(&out), deps, "tx1",
					sendItem{FileID: 1, Comp: comp, Path: path, Mode: mode},
					mustFileRef(t, deps, 1, path), zeroCopyOff)
				if err != nil {
					t.Fatalf("size %d %s %s: %v", size, comp, mode, err)
				}
				frames, err := decodeFrameStream(out.Bytes())
				if err != nil {
					t.Fatalf("size %d %s %s: %v", size, comp, mode, err)
				}
				var got []byte
				for i, f := range frames {
					if f.Header.Comp != comp || f.Header.Offset != int64(len(got)) || f.Header.Size != int64(len(f.Logical)) {
						t.Fatalf("size %d %s %s frame %d: header %+v after %d bytes, %d decoded", size, comp, mode, i, f.Header, len(got), len(f.Logical))
					}
					got = append(got, f.Logical...)
				}
				if !bytes.Equal(got, data) {
					t.Fatalf("size %d %s %s: decoded %d bytes that differ from the %d sent", size, comp, mode, len(got), len(data))
				}
				last := frames[len(frames)-1].Trailer
				if last.FileHashToken != want || sent.hash.HashToken != want || sent.hash.EndBytes != int64(size) {
					t.Fatalf("size %d %s %s: trailer hash %q, recorded %+v; want %q over %d bytes", size, comp, mode, last.FileHashToken, sent.hash, want, size)
				}
			}
		}
	}
}

// TestCheckSourceChanged checks that a window's terminal trailer flags a
// source whose size, mtime, or ctime moved after the window opened it, or
// that it cannot stat again, and leaves an unchanged one alone.
func TestCheckSourceChanged(t *testing.T) {
	for _, tc := range []struct {
		name    string
		inj     *faults.Injector
		modify  func(t *testing.T, path string, f *os.File)
		changed bool
	}{
		{"unchanged", nil, func(*testing.T, string, *os.File) {}, false},
		{"grew", nil, func(t *testing.T, _ string, f *os.File) {
			if _, err := f.WriteAt([]byte("more"), 5); err != nil {
				t.Fatal(err)
			}
		}, true},
		{"rewritten, mtime restored", nil, func(t *testing.T, path string, f *os.File) {
			info, err := f.Stat()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.WriteAt([]byte("HELLO"), 0); err != nil {
				t.Fatal(err)
			}
			if err := os.Chtimes(path, info.ModTime(), info.ModTime()); err != nil {
				t.Fatal(err)
			}
		}, true},
		{"fstat fails", faults.New(faults.Config{Seed: 1, Specs: map[faults.Family]string{faults.FamilySys: "fstat.fail=1"}}), func(*testing.T, string, *os.File) {}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "f")
			if err := os.WriteFile(path, []byte("hello"), 0o644); err != nil {
				t.Fatal(err)
			}
			f, err := os.OpenFile(path, os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			info, err := f.Stat()
			if err != nil {
				t.Fatal(err)
			}
			open, ok := sysio.VersionOf(info)
			if !ok {
				t.Fatal("no stat result")
			}
			// Let a write land in a later timestamp tick than the open's.
			time.Sleep(10 * time.Millisecond)
			tc.modify(t, path, f)
			md := &encoding.FileFrameMetadata{Size: 5, MtimeNS: open.MtimeNS, Mode: "0644"}
			got := checkSourceChanged(frameStreamArgs{CheckChange: true, SourceFD: int(f.Fd()), OpenVersion: open, Faults: tc.inj}, md)
			if got.Changed != tc.changed {
				t.Fatalf("Changed = %v, want %v", got.Changed, tc.changed)
			}
			if !tc.changed && got != md {
				t.Fatal("an unchanged source must return the trailer metadata as is")
			}
			if md.Changed {
				t.Fatal("checkSourceChanged modified the caller's metadata")
			}
			line := string(appendMetadataTrailerTokens(nil, got))
			if strings.Contains(line, "meta:changed=1") != tc.changed {
				t.Fatalf("trailer tokens %q, want meta:changed=1 only when changed", line)
			}
		})
	}
}
