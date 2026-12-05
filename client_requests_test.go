package tx

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"filippo.io/age"
	"github.com/jolynch/tx/internal/aead"
	intencoding "github.com/jolynch/tx/internal/filexfer/encoding"
	intftcp "github.com/jolynch/tx/internal/filexfer/ftcp"
	"github.com/jolynch/tx/internal/filexfer/store"
	"github.com/zeebo/xxh3"
)

func testLimits(target, maxBytes int64) clientRequestLimits {
	return clientRequestLimits{target: target, max: maxBytes, maxSync: 1 << 30}
}

func TestRequestBatchBudgets(t *testing.T) {
	for _, limits := range []clientRequestLimits{testLimits(10, 20), testLimits(10, 10)} {
		encoded, visited, next := 0, 0, 0
		var seen [7]int
		err := visitEncodedRequests([]int{0, 1, 2, 3, 4, 5, 6}, limits, func(id int) ([]byte, error) {
			encoded++
			seen[id]++
			// Only one body plus at most one lookahead item may precede sending.
			if encoded > next+3 {
				t.Fatal("encoded later requests before sending")
			}
			return []byte("123456"), nil
		}, func(chunk requestChunk) error {
			if chunk.lo != next || chunk.hi <= next || int64(len(chunk.body)) > limits.max {
				t.Fatalf("invalid chunk: %+v", chunk)
			}
			if len(chunk.body) != 6*(chunk.hi-chunk.lo) {
				t.Fatal("body does not match targets")
			}
			next, visited = chunk.hi, visited+1
			return nil
		})
		for id, n := range seen {
			if n != 1 {
				t.Fatalf("item %d encoded %d times", id, n)
			}
		}
		if err != nil || next != 7 || visited < 2 {
			t.Fatalf("next=%d visits=%d err=%v", next, visited, err)
		}
	}
	if _, err := encodeRequest([]int{0, 1}, 11, func(int) ([]byte, error) { return []byte("123456"), nil }); err == nil {
		t.Fatal("single request exceeded its maximum")
	}
}

// End-to-end through a real in-process server: a metadata request covering more
// items than one body may carry must split, preserve order, and return the same
// results the unsplit path would. The count assertion is what proves splitting
// actually happened rather than one oversized request slipping through.
func TestGetEntryMetadataSplitsAndPreservesOrder(t *testing.T) {
	const files = 30
	dir := t.TempDir()
	paths := make(map[uint64]string, files)
	for i := 0; i < files; i++ {
		sub := filepath.Join(dir, fmt.Sprintf("dir-%04d", i))

		paths[uint64(i+1)] = sub
	}

	emptyHash := intencoding.FormatXXH128HashToken(xxh3.Hash128(nil))
	var mu sync.Mutex
	var sendRequests int
	var itemsSeen []uint64
	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		if req.Verb != intftcp.VerbSEND {
			return fmt.Errorf("unexpected verb %v", req.Verb)
		}
		mu.Lock()
		sendRequests++
		for _, item := range req.Params[1:] {
			var id uint64
			fmt.Sscanf(item["fid"], "%d", &id)
			itemsSeen = append(itemsSeen, id)
		}
		mu.Unlock()
		for _, item := range req.Params[1:] {
			var id uint64
			fmt.Sscanf(item["fid"], "%d", &id)
			if _, err := fmt.Fprintf(out,
				"FX/1 %d offset=0 size=0 wsize=0 comp=none ts=1\n"+
					"FXT/1 %d status=ok ts=1 file-hash=%s next=0 meta:size=0 meta:mtime_ns=1 "+
					"meta:mode=0755 meta:uid=0 meta:gid=0 meta:user=u meta:group=g\n",
				id, id, emptyHash); err != nil {
				return err
			}
		}
		_, err := io.WriteString(out, "OK\r\n")
		return err
	})
	defer srv.Close()

	c := NewClient(srv.URL)
	defer c.Close()
	// A small target forces several requests for this many items.
	c.cacheRequestLimits(128, 512, 1<<30)

	results, err := c.GetEntryMetadata(context.Background(), "tx1", paths)
	if err != nil {
		t.Fatalf("GetEntryMetadata: %v", err)
	}
	if len(results) != files {
		t.Fatalf("got %d results, want %d", len(results), files)
	}
	mu.Lock()
	defer mu.Unlock()
	if sendRequests < 2 {
		t.Fatalf("expected the request to split, saw %d SEND request(s)", sendRequests)
	}
	if len(itemsSeen) != files {
		t.Fatalf("server saw %d items, want %d", len(itemsSeen), files)
	}
	for i := 1; i < len(itemsSeen); i++ {
		if itemsSeen[i] <= itemsSeen[i-1] {
			t.Fatalf("item order broken across requests at %d: %d then %d", i, itemsSeen[i-1], itemsSeen[i])
		}
	}
}

// SYNC is never split, so an oversized prior manifest must be refused before it
// is transmitted. Asserting the handler never ran is the point: an error alone
// would also be satisfied by sending it and having the server reject it.
func TestSyncManifestPreflightRefusesBeforeSending(t *testing.T) {
	var reached atomic.Bool
	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		if req.Verb == intftcp.VerbSYNC {
			reached.Store(true)
		}
		return fmt.Errorf("handler should not have run")
	})
	defer srv.Close()

	c := NewClient(srv.URL)
	defer c.Close()
	c.cacheRequestLimits(4*1024, 64*1024, 2048) // tiny SYNC allowance

	manifest := &Manifest{TransferID: "tx1", Root: "/remote", Mode: LoadStrategyFast, Concurrency: 1}
	for i := 0; i < 500; i++ {
		manifest.Entries = append(manifest.Entries, ManifestEntry{
			Type: intencoding.EntryTypeFile, ID: uint64(i + 1), Size: 1, Mtime: 1, Mode: 0o644,
			Path: fmt.Sprintf("padded/path/to/file-%06d.bin", i), LinkTarget: -1,
		})
	}
	_, err := c.SyncManifest(context.Background(), SyncManifestRequest{
		Directory: "/remote", Mode: LoadStrategyFast, Concurrency: 1, OldManifest: manifest,
	})
	if err == nil {
		t.Fatal("an oversized prior manifest was sent")
	}
	if !strings.Contains(err.Error(), "SYNC limit") {
		t.Fatalf("expected the error to name the SYNC limit, got %v", err)
	}
	if reached.Load() {
		t.Fatal("the manifest was transmitted; the preflight check did not run first")
	}
}

// The framed request body travels inside the per-command AEAD stream, so
// splitting must behave identically under encryption. Runs against a real
// server rather than a stub: the point is that several encrypted request/
// response cycles work in sequence on the same client.
func TestGetEntryMetadataSplitsUnderEncryption(t *testing.T) {
	const dirs = 12
	root := t.TempDir()
	for i := 0; i < dirs; i++ {
		if err := os.MkdirAll(filepath.Join(root, fmt.Sprintf("dir-%04d", i)), 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
	}

	id, err := age.GenerateX25519Identity()
	if err != nil {
		t.Fatalf("generate identity: %v", err)
	}
	addr := startRealKeepAliveServer(t, intftcp.ServerOptions{
		ServerIdentity:   id,
		RootDir:          "/",
		KeepAliveTimeout: 5 * time.Second,
	})

	c := &Client{FileAddr: addr, EncryptMode: "auto"}
	defer c.Close()
	ctx := context.Background()

	manifest, err := c.GetManifest(ctx, GetManifestRequest{
		Directory: root, Mode: LoadStrategyFast, Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("GetManifest: %v", err)
	}

	paths := make(map[uint64]string)
	for _, e := range manifest.Manifest.Entries {
		if e.Type == intencoding.EntryTypeDir {
			paths[e.ID] = filepath.Join(root, filepath.FromSlash(e.Path))
		}
	}
	if len(paths) < dirs {
		t.Fatalf("manifest listed %d directories, want at least %d", len(paths), dirs)
	}

	// Force several requests. The unsplit body for this many items is well
	// above this target.
	c.cacheRequestLimits(128, 512, 1<<30)

	results, err := c.GetEntryMetadata(ctx, manifest.Manifest.TransferID, paths)
	if err != nil {
		t.Fatalf("GetEntryMetadata over AEAD: %v", err)
	}
	if len(results) != len(paths) {
		t.Fatalf("got %d results, want %d", len(results), len(paths))
	}
	for id := range paths {
		if results[id] == nil {
			t.Fatalf("missing metadata for id %d", id)
		}
	}
}

func TestProbeRequestLimitValidation(t *testing.T) {
	base := "PROBE cpu=1 cts0=0 sts0=0 sts1=0 probe-bytes=1 "
	defaults := defaultClientRequestLimits()
	if defaults.target != 8<<20 || defaults.max != 64<<20 || defaults.maxSync != 1<<30 {
		t.Fatalf("defaults: %+v", defaults)
	}
	for _, tc := range []struct {
		fields string
		want   clientRequestLimits
	}{
		{"", defaults},
		{"max-request-bytes=100", testLimits(100, 100)},
		{"target-request-bytes=999999999 max-request-bytes=999999999", testLimits(64<<20, 64<<20)},
	} {
		p, err := parseProbeResponseLine(base + tc.fields)
		if err != nil {
			t.Fatal(err)
		}
		if p.TargetRequestBytes != tc.want.target || p.MaxRequestBytes != tc.want.max || p.MaxSyncRequestBytes != tc.want.maxSync {
			t.Fatalf("fields=%q response=%+v", tc.fields, p)
		}
	}
	for _, key := range []string{"target-request-bytes", "max-request-bytes", "max-sync-request-bytes"} {
		for _, value := range []string{"", "0", "-1", "garbage", "9223372036854775808"} {
			if _, err := parseProbeResponseLine(base + key + "=" + value); err == nil {
				t.Fatalf("accepted %s=%s", key, value)
			}
		}
	}
}

func TestSENDBodyBudgetBeforeDial(t *testing.T) {
	var dials int
	dialErr := errors.New("reached dial")
	c := NewClient("unused:1", WithContextDialer(func(context.Context, string) (net.Conn, error) { dials++; return nil, dialErr }))
	defer c.Close()
	body := []byte("123456")
	for _, maximum := range []int64{0, -1, 5, intencoding.MaxRequestBytes + 1} {
		_, err := c.fetchFileBatchBodyTCP(context.Background(), "tid", encodedRequest{body: body, maxBytes: maximum})
		if err == nil || dials != 0 {
			t.Fatalf("max=%d err=%v dials=%d", maximum, err, dials)
		}
	}
	request := encodedRequest{body: body, maxBytes: 6}
	c.cacheRequestLimits(1, 1, 1<<30)
	_, err := c.fetchFileBatchBodyTCP(context.Background(), "tid", request)
	if !errors.Is(err, dialErr) || dials != 1 {
		t.Fatalf("captured budget changed: err=%v dials=%d", err, dials)
	}
}

func TestChecksumBatchResponseLifecycle(t *testing.T) {
	for _, timeout := range []time.Duration{0, 50 * time.Millisecond} {
		t.Run(timeout.String(), func(t *testing.T) {
			var requests atomic.Int64
			srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
				if req.Verb != intftcp.VerbCXSUM {
					return fmt.Errorf("unexpected verb %v", req.Verb)
				}
				requests.Add(1)
				_, err := io.WriteString(out, "FX/1 1 offset=0 size=0 wsize=0 comp=none ts=1\n")
				if timeout > 0 {
					_, _ = io.Copy(io.Discard, out.(io.Reader))
				}
				return err
			})
			defer srv.Close()
			var conn *closeCountConn
			c := NewClient(srv.URL, WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
				raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
				if err != nil {
					return nil, err
				}
				conn = &closeCountConn{Conn: raw}
				return conn, nil
			}))
			defer c.Close()
			stop := errors.New("stop consuming")
			calls := 0
			err := c.VisitChecksumBatches(context.Background(), GetChecksumRequest{TransferID: "tid", Targets: []ChecksumTarget{{FileID: 1, FullPath: "/a"}, {FileID: 2, FullPath: "/b"}}}, ChecksumBatchOptions{TargetRequestBytes: 1, RequestTimeout: timeout}, func(targets []ChecksumTarget, response GetChecksumResponse) error {
				calls++
				if len(targets) != 1 || targets[0].FileID != 1 {
					t.Fatalf("unexpected batch: %+v", targets)
				}
				if timeout > 0 {
					_, err := io.Copy(io.Discard, response.Reader)
					return err
				}
				return stop
			})
			if err == nil || (timeout == 0 && !errors.Is(err, stop)) || calls != 1 || requests.Load() != 1 || conn == nil || conn.closes.Load() == 0 {
				t.Fatalf("err=%v calls=%d requests=%d conn=%v", err, calls, requests.Load(), conn)
			}
		})
	}
}

// TestChecksumBatchRequestLimits checks how VisitChecksumBatches splits
// targets under the limits a server advertises: a request grows to the soft
// target but never past the maximum, and a single target over the maximum
// fails before any request is sent.
func TestChecksumBatchRequestLimits(t *testing.T) {
	targets := make([]ChecksumTarget, 30)
	for i := range targets {
		targets[i] = ChecksumTarget{FileID: uint64(i + 1), FullPath: "/" + strings.Repeat("p", 30), Size: 4096}
	}
	for _, tc := range []struct {
		name            string
		target, maximum int64
		wantErr         bool
	}{
		{name: "soft target", target: 180, maximum: 400},
		{name: "hard maximum", target: 180, maximum: 180},
		{name: "oversized target", target: 1, maximum: 1, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests atomic.Int64
			srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
				requests.Add(1)
				_, err := io.WriteString(out, "FX/1 1 offset=0 size=0 wsize=0 comp=none ts=1\nFXT/1 1 status=ok ts=1 next=0\nOK\r\n")
				return err
			})
			defer srv.Close()
			c := NewClient(srv.URL)
			defer c.Close()
			c.cacheRequestLimits(tc.target, tc.maximum, 1<<30)
			var sizes []int64
			var visited int
			err := c.VisitChecksumBatches(context.Background(), GetChecksumRequest{TransferID: "tid", Targets: targets}, ChecksumBatchOptions{},
				func(batch []ChecksumTarget, resp GetChecksumResponse) error {
					var size int64
					for _, target := range batch {
						item, err := checksumTargetItemBytes(target)
						if err != nil {
							return err
						}
						size += int64(len(item))
					}
					sizes = append(sizes, size)
					visited += len(batch)
					_, err := io.Copy(io.Discard, resp.Reader)
					return err
				})
			if tc.wantErr {
				if err == nil || requests.Load() != 0 {
					t.Fatalf("err = %v, requests = %d; want an error before any request", err, requests.Load())
				}
				return
			}
			if err != nil || visited != len(targets) || len(sizes) < 2 {
				t.Fatalf("err = %v, visited %d of %d targets in %d requests", err, visited, len(targets), len(sizes))
			}
			for i, size := range sizes {
				if size > tc.maximum {
					t.Fatalf("request %d is %d bytes, over the maximum %d", i, size, tc.maximum)
				}
				// Only the last request may stop short of the soft target.
				if tc.maximum > tc.target && i < len(sizes)-1 && size < tc.target {
					t.Fatalf("request %d is %d bytes, below the soft target %d", i, size, tc.target)
				}
			}
		})
	}
}

// TestChecksumResponseTimeout pins the deadline to the bytes requested, not
// the number of targets, so a batch of many small files cannot stretch it.
func TestChecksumResponseTimeout(t *testing.T) {
	const per = 30 * time.Second
	small := make([]ChecksumTarget, 1024)
	for i := range small {
		small[i].Size = 4 << 10
	}
	for _, tc := range []struct {
		name    string
		targets []ChecksumTarget
		want    time.Duration
	}{
		{name: "many small targets", targets: small, want: per},
		{name: "four slots", targets: []ChecksumTarget{{Size: 4 << 20}, {Size: 4 << 20}, {Size: 4 << 20}, {Size: 4 << 20}}, want: 4 * per},
		{name: "partial unit rounds up", targets: []ChecksumTarget{{Size: 4<<20 + 1}}, want: 2 * per},
		{name: "unsized target", targets: []ChecksumTarget{{}}, want: per},
	} {
		if got := checksumResponseTimeout(per, tc.targets); got != tc.want {
			t.Errorf("%s: checksumResponseTimeout = %s, want %s", tc.name, got, tc.want)
		}
	}
}

// A consumer may stop at the OK line; the batch must still fail when the
// authenticated response then lacks its END or carries bytes past it.
func TestChecksumBatchReportsUnreadResponseEnd(t *testing.T) {
	const body = "FX/1 5 offset=0 size=3 wsize=3 comp=none ts=1\n" + "abc" + "FXT/1 5 status=ok ts=1 next=0\n" + "OK\r\n"
	for _, tc := range []struct {
		name    string
		finish  func(w *aead.MessageWriter)
		wantErr bool
	}{
		{"END", func(w *aead.MessageWriter) { _ = w.End() }, false},
		{"no END", func(w *aead.MessageWriter) { _ = w.Flush() }, true},
		{"bytes after OK", func(w *aead.MessageWriter) { _, _ = io.WriteString(w, "X"); _ = w.End() }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr := noiseScriptServer(t, func(w *aead.MessageWriter) {
				_, _ = io.WriteString(w, body)
				tc.finish(w)
			})
			c := NewClient(addr, WithEncryptMode("chacha20"))
			defer c.Close()
			err := c.VisitChecksumBatches(context.Background(), GetChecksumRequest{TransferID: "tx1", Targets: []ChecksumTarget{{FileID: 5, FullPath: "/tmp/a", Size: 3}}}, ChecksumBatchOptions{}, func(_ []ChecksumTarget, response GetChecksumResponse) error {
				_, err := io.ReadFull(response.Reader, make([]byte, len(body)))
				return err
			})
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, want error %v", err, tc.wantErr)
			}
		})
	}
}

// syncTestServer is a real FTCP server for SYNC tests. Its walks are
// counted, so a test can tell that none outlives its request, and its
// connections note when the client closes them.
type syncTestServer struct {
	addr    string
	store   *store.Store
	walks   atomic.Int64 // walks running
	started atomic.Int64 // walks started
	eofs    atomic.Int64 // connections whose reads found the client gone
}

// eofConn counts a read that finds the client gone.
type eofConn struct {
	net.Conn
	s    *syncTestServer
	once sync.Once
}

func (c *eofConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if err != nil {
		c.once.Do(func() { c.s.eofs.Add(1) })
	}
	return n, err
}

type eofListener struct {
	net.Listener
	s *syncTestServer
}

func (l eofListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &eofConn{Conn: c, s: l.s}, nil
}

// startSyncTestServer serves root. walk replaces the filesystem walk when
// non-nil; identity makes the server take Noise sessions.
func startSyncTestServer(t *testing.T, root string, walk intencoding.Walker, identity *age.X25519Identity) *syncTestServer {
	t.Helper()
	s := &syncTestServer{store: store.NewStore()}
	t.Cleanup(s.store.Close)
	if walk == nil {
		walk = intencoding.WalkManifestEntries
	}
	counted := func(root string, fn func(intencoding.WalkResult) error) error {
		s.started.Add(1)
		s.walks.Add(1)
		defer s.walks.Add(-1)
		return walk(root, fn)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	opts := intftcp.ServerOptions{
		Deps:             intftcp.NewRuntimeDeps(s.store, intftcp.WithRoot(root), intftcp.WithWalker(counted)),
		KeepAliveTimeout: 5 * time.Second,
	}
	if identity != nil {
		opts.ServerIdentity = identity
	}
	go func() { _ = intftcp.Serve(eofListener{Listener: ln, s: s}, opts) }()
	t.Cleanup(func() { _ = ln.Close() })
	s.addr = ln.Addr().String()
	return s
}

// client returns a client of s, over Noise when noise is set. Its pools,
// once a probe grants keep-alive, hold one connection each, so a test can
// tell whether a connection went back to its pool.
func (s *syncTestServer) client(t *testing.T, noise bool) *Client {
	t.Helper()
	opts := []ClientOption{WithConcurrency(1)}
	if noise {
		opts = append(opts, WithEncryptMode("auto"))
	}
	c := NewClient(s.addr, opts...)
	t.Cleanup(func() { c.Close() })
	return c
}

// waitFor polls cond until it holds or a few seconds pass.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// assertSyncLeftNothing checks that a failed SYNC left no transfer and no
// walk running on s.
func (s *syncTestServer) assertSyncLeftNothing(t *testing.T) {
	t.Helper()
	waitFor(t, "the server's walk to stop", func() bool { return s.walks.Load() == 0 })
	if ts := s.store.ListTransfers(); len(ts) != 0 {
		t.Fatalf("a failed SYNC left %d transfer(s): %+v", len(ts), ts)
	}
}

// endlessSlowWalk yields entries until its consumer stops it, slowly
// enough to hold little memory.
func endlessSlowWalk(_ string, fn func(intencoding.WalkResult) error) error {
	for i := 0; ; i++ {
		time.Sleep(100 * time.Microsecond)
		e := intencoding.ManifestEntry{Type: intencoding.EntryTypeFile, ID: uint64(i + 1), Mode: 0o644, Path: fmt.Sprintf("f/%d", i), LinkTarget: -1}
		if err := fn(intencoding.WalkResult{Entry: e}); err != nil {
			return err
		}
	}
}

func syncOldHeader() *Manifest {
	return &Manifest{TransferID: "old", Root: "/remote", Mode: LoadStrategyFast, LinkMbps: 100, Concurrency: 2}
}

func syncRequest(old *Manifest, entries func(func(ManifestEntry) error) error) SyncManifestRequest {
	return SyncManifestRequest{Directory: "/", OldManifest: old, OldEntries: entries, Mode: LoadStrategyFast, LinkMbps: 100, Concurrency: 2}
}

func yieldAll(entries []ManifestEntry) func(func(ManifestEntry) error) error {
	return func(yield func(ManifestEntry) error) error {
		for _, e := range entries {
			if err := yield(e); err != nil {
				return err
			}
		}
		return nil
	}
}

// A SYNC body streamed from OldEntries must carry exactly the bytes an
// independent whole-manifest encoder produces for the same header and
// entries: front coding, the root entry, and every entry type included.
// The fake server decodes the framed body and keeps it.
func TestSyncManifestOldEntriesSendsOracleBytes(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	bodies := make(chan []byte, 1)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			br := bufio.NewReader(conn)
			line, _ := br.ReadString('\n')
			body := []byte("not a SYNC: " + line)
			if strings.HasPrefix(line, "SYNC ") {
				body, err = io.ReadAll(intencoding.NewFramedBodyReader(br, intencoding.FramedBodyReaderOpts{MaxLogicalBytes: 1 << 30}))
				if err != nil {
					body = []byte("read error: " + err.Error())
				}
			}
			bodies <- body
			_, _ = io.WriteString(conn, "ERR INTERNAL captured\r\n")
			conn.Close()
		}
	}()

	c := NewClient(ln.Addr().String())
	defer c.Close()
	for seed := uint64(0); seed < 12; seed++ {
		rng := rand.New(rand.NewPCG(seed, 7))
		m := genStreamManifest(rng, []int{0, 1, 50, 3000}[seed%4])
		want, err := oracleMarshalManifest(m)
		if err != nil {
			t.Fatal(err)
		}
		header := &Manifest{
			TransferID: m.TransferID, Root: m.Root, Mode: m.Mode, LinkMbps: m.LinkMbps,
			Concurrency: m.Concurrency, DeadlineMS: m.DeadlineMS, rootEntry: m.rootEntry,
		}
		_, err = c.SyncManifest(syncTestCtx(t), SyncManifestRequest{
			Directory: "/", OldManifest: header, OldEntries: yieldAll(m.Entries),
			Mode: LoadStrategyFast, LinkMbps: 1, Concurrency: 1,
		})
		if err == nil || !strings.Contains(err.Error(), "captured") {
			t.Fatalf("seed %d: want the fake server's error, got %v", seed, err)
		}
		got := <-bodies
		if !bytes.Equal(got, want) {
			t.Fatalf("seed %d: streamed body differs from the oracle:\n got %q\nwant %q", seed, got, want)
		}
	}
}

// A streamed SYNC must give the same result as one sent from a manifest in
// memory, in plaintext and over Noise, and must return what it sent as
// OldManifest. A second streamed SYNC on the same client must work too.
func TestSyncManifestOldEntriesMatchesInMemory(t *testing.T) {
	src := t.TempDir()
	for _, name := range []string{"a.txt", "b/c.txt", "b/d/e.txt", "same.txt"} {
		p := filepath.Join(src, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(name), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	info, err := os.Stat(filepath.Join(src, "same.txt"))
	if err != nil {
		t.Fatal(err)
	}
	old := []ManifestEntry{
		{Type: intencoding.EntryTypeFile, ID: 1, Size: 1, Mtime: 1, Mode: 0o644, Path: "a.txt", LinkTarget: -1},
		{Type: intencoding.EntryTypeFile, ID: 4, Size: 2, Mtime: 2, Mode: 0o600, Path: "gone.txt", LinkTarget: -1},
		{Type: intencoding.EntryTypeSymlink, ID: 5, Mode: 0o777, Path: "gone-link", LinkPath: "a.txt", LinkTarget: -1},
		{Type: intencoding.EntryTypeFile, ID: 9, Size: info.Size(), Mtime: info.ModTime().UnixNano(), Mode: 0o644, Path: "same.txt", LinkTarget: -1},
	}
	id, err := age.GenerateX25519Identity()
	if err != nil {
		t.Fatal(err)
	}
	for _, noise := range []bool{false, true} {
		t.Run(fmt.Sprintf("noise=%v", noise), func(t *testing.T) {
			var identity *age.X25519Identity
			if noise {
				identity = id
			}
			s := startSyncTestServer(t, src, nil, identity)
			c := s.client(t, noise)
			ctx := context.Background()
			if _, err := c.ProbeLink(ctx, ProbeRequest{ProbeBytes: 1}); err != nil {
				t.Fatalf("ProbeLink: %v", err)
			}
			inMem := syncOldHeader()
			inMem.Entries = old
			want, err := c.SyncManifest(ctx, syncRequest(inMem, nil))
			if err != nil {
				t.Fatalf("in-memory SYNC: %v", err)
			}
			if want.OldManifest != inMem {
				t.Fatalf("in-memory SYNC returned OldManifest %+v, want the request's", want.OldManifest)
			}
			for round := 0; round < 2; round++ {
				got, err := c.SyncManifest(ctx, syncRequest(syncOldHeader(), yieldAll(old)))
				if err != nil {
					t.Fatalf("streamed SYNC %d: %v", round, err)
				}
				slices.Sort(got.RemovedPaths)
				slices.Sort(want.RemovedPaths)
				if !slices.Equal(got.RemovedPaths, want.RemovedPaths) || len(got.RemovedPaths) != 2 {
					t.Fatalf("streamed SYNC removed %v, in-memory removed %v", got.RemovedPaths, want.RemovedPaths)
				}
				if !reflect.DeepEqual(syncedEntries(got.Manifest), syncedEntries(want.Manifest)) {
					t.Fatalf("streamed SYNC manifest %+v, in-memory %+v", got.Manifest.Entries, want.Manifest.Entries)
				}
				sent := got.OldManifest
				if sent == nil || sent.TransferID != "old" || sent.Root != "/remote" || sent.Concurrency != 2 ||
					!reflect.DeepEqual(sent.Entries, old) {
					t.Fatalf("OldManifest is %+v, want the header with %+v", sent, old)
				}
			}
		})
	}
}

// syncedEntries is m's root and entries, without its transfer ID, which
// differs per SYNC.
func syncedEntries(m *Manifest) []ManifestEntry {
	out := []ManifestEntry{{Path: m.Root}}
	return append(out, m.Entries...)
}

// The point of OldEntries is that the server walks its source while the
// client walks its destination. The server's walk must therefore start
// while the producer is still yielding a modest destination, in plaintext
// and over Noise, not only once the body ends.
func TestSyncManifestOldEntriesStartsServerWalkEarly(t *testing.T) {
	id, err := age.GenerateX25519Identity()
	if err != nil {
		t.Fatal(err)
	}
	for _, noise := range []bool{false, true} {
		t.Run(fmt.Sprintf("noise=%v", noise), func(t *testing.T) {
			var identity *age.X25519Identity
			if noise {
				identity = id
			}
			s := startSyncTestServer(t, t.TempDir(), nil, identity)
			c := s.client(t, noise)
			var startedAt atomic.Int64
			startedAt.Store(-1)
			const entries = 500
			_, err := c.SyncManifest(syncTestCtx(t), syncRequest(syncOldHeader(), func(yield func(ManifestEntry) error) error {
				for i := 0; i < entries; i++ {
					// A destination walk reads metadata as it goes.
					time.Sleep(200 * time.Microsecond)
					if startedAt.Load() < 0 && s.started.Load() > 0 {
						startedAt.Store(int64(i))
					}
					if err := yield(ManifestEntry{Type: intencoding.EntryTypeFile, ID: uint64(i + 1), Mode: 0o644, Path: fmt.Sprintf("d/%d", i), LinkTarget: -1}); err != nil {
						return err
					}
				}
				return nil
			}))
			if err != nil {
				t.Fatalf("SyncManifest: %v", err)
			}
			if at := startedAt.Load(); at < 0 || at > entries/2 {
				t.Fatalf("the server's walk started after the client yielded %d of %d entries (-1: after the body ended)", at, entries)
			}
		})
	}
}

// A producer that fails partway through the body fails the SYNC with its
// error. The connection must close rather than return to the pool, and
// the server must neither create a transfer nor keep walking.
func TestSyncManifestOldEntriesProducerError(t *testing.T) {
	id, err := age.GenerateX25519Identity()
	if err != nil {
		t.Fatal(err)
	}
	errProducer := errors.New("destination walk failed")
	for _, noise := range []bool{false, true} {
		t.Run(fmt.Sprintf("noise=%v", noise), func(t *testing.T) {
			var identity *age.X25519Identity
			if noise {
				identity = id
			}
			var endless atomic.Bool
			s := startSyncTestServer(t, t.TempDir(), func(root string, fn func(intencoding.WalkResult) error) error {
				if endless.Load() {
					return endlessSlowWalk(root, fn)
				}
				return intencoding.WalkManifestEntries(root, fn)
			}, identity)
			c := s.client(t, noise)
			ctx := context.Background()
			if _, err := c.ProbeLink(ctx, ProbeRequest{ProbeBytes: 1}); err != nil {
				t.Fatalf("ProbeLink: %v", err)
			}
			// A SYNC that succeeds returns its connection to the pool.
			waitFor(t, "the control pool to fill", func() bool {
				p := c.tcpPool(poolControl)
				return p != nil && len(p.ready) > 0 && p.refilling.Load() == 0
			})
			few := []ManifestEntry{{Type: intencoding.EntryTypeFile, ID: 1, Mode: 0o644, Path: "x", LinkTarget: -1}}
			if _, err := c.SyncManifest(ctx, syncRequest(syncOldHeader(), yieldAll(few))); err != nil {
				t.Fatalf("SyncManifest: %v", err)
			}
			reused := c.MetricSnapshot().ConnectionReuseCount
			if reused == 0 {
				t.Fatal("a successful SYNC did not return its connection to the pool")
			}
			for _, tr := range s.store.ListTransfers() {
				s.store.DeleteTransfer(tr.ID)
			}
			endless.Store(true)
			eofs := s.eofs.Load()
			_, err := c.SyncManifest(ctx, syncRequest(syncOldHeader(), func(yield func(ManifestEntry) error) error {
				// Fail once the server is reading the body, which over
				// Noise takes a full first frame.
				for i := 0; s.walks.Load() == 0; i++ {
					if i == 1_000_000 {
						return errors.New("the server's walk never started")
					}
					if err := yield(ManifestEntry{Type: intencoding.EntryTypeFile, ID: uint64(i + 1), Mode: 0o644, Path: fmt.Sprintf("dst/file-%06d", i), LinkTarget: -1}); err != nil {
						return err
					}
				}
				return errProducer
			}))
			if !errors.Is(err, errProducer) {
				t.Fatalf("SyncManifest returned %v, want the producer's error", err)
			}
			if got := c.MetricSnapshot().ConnectionReuseCount; got != reused {
				t.Fatalf("the failed SYNC returned its connection to the pool (reuse count %d -> %d)", reused, got)
			}
			waitFor(t, "the client to close the failed connection", func() bool { return s.eofs.Load() > eofs })
			s.assertSyncLeftNothing(t)
			endless.Store(false)
			if _, err := c.SyncManifest(ctx, syncRequest(syncOldHeader(), yieldAll(few))); err != nil {
				t.Fatalf("SyncManifest after a failed one: %v", err)
			}
		})
	}
}

// A streamed body that grows past the SYNC limit fails with the limit
// error, and the producer learns of it from yield. A body exactly at the
// limit goes through.
func TestSyncManifestOldEntriesLimit(t *testing.T) {
	s := startSyncTestServer(t, t.TempDir(), nil, nil)
	c := s.client(t, false)
	old := syncOldHeader()
	for i := 0; i < 500; i++ {
		old.Entries = append(old.Entries, ManifestEntry{
			Type: intencoding.EntryTypeFile, ID: uint64(i + 1), Size: 1, Mtime: 1, Mode: 0o644,
			Path: fmt.Sprintf("padded/path/to/file-%06d.bin", i), LinkTarget: -1,
		})
	}
	body, err := oracleMarshalManifest(old)
	if err != nil {
		t.Fatal(err)
	}
	size := int64(len(body))

	c.cacheRequestLimits(4<<10, 64<<10, size)
	resp, err := c.SyncManifest(syncTestCtx(t), syncRequest(syncOldHeader(), yieldAll(old.Entries)))
	if err != nil {
		t.Fatalf("a %d byte body at a %d byte limit failed: %v", size, size, err)
	}
	if len(resp.RemovedPaths) != len(old.Entries) {
		t.Fatalf("SYNC at the limit removed %d paths, want %d", len(resp.RemovedPaths), len(old.Entries))
	}
	for _, tr := range s.store.ListTransfers() {
		s.store.DeleteTransfer(tr.ID)
	}

	for _, limit := range []int64{size - 1, size / 2, 64} {
		c.cacheRequestLimits(4<<10, 64<<10, limit)
		var yielded int
		var yieldErr error
		_, err := c.SyncManifest(syncTestCtx(t), syncRequest(syncOldHeader(), func(yield func(ManifestEntry) error) error {
			for _, e := range old.Entries {
				if yieldErr = yield(e); yieldErr != nil {
					return yieldErr
				}
				yielded++
			}
			return nil
		}))
		if err == nil || !strings.Contains(err.Error(), "SYNC limit") {
			t.Fatalf("limit %d: want the SYNC limit error, got %v", limit, err)
		}
		if limit >= 200 && (yieldErr == nil || yielded == len(old.Entries)) {
			t.Fatalf("limit %d: producer yielded %d of %d entries and yield returned %v", limit, yielded, len(old.Entries), yieldErr)
		}
		s.assertSyncLeftNothing(t)
	}
}

// Entries out of ID order, repeated, or reusing the root's ID fail the
// SYNC before the server sees a complete body.
func TestSyncManifestOldEntriesRejectsIDOrder(t *testing.T) {
	s := startSyncTestServer(t, t.TempDir(), endlessSlowWalk, nil)
	c := s.client(t, false)
	entry := func(id uint64) ManifestEntry {
		return ManifestEntry{Type: intencoding.EntryTypeFile, ID: id, Mode: 0o644, Path: fmt.Sprintf("f%d", id), LinkTarget: -1}
	}
	for _, tc := range []struct {
		ids  []uint64
		want string
	}{
		{[]uint64{1, 3, 2}, "manifest ids must be increasing: prev=3 curr=2"},
		{[]uint64{1, 2, 2}, "duplicate manifest id: 2"},
		{[]uint64{0}, "duplicate manifest id: 0"},
		{[]uint64{5, 6, 7, 1}, "manifest ids must be increasing: prev=7 curr=1"},
	} {
		var entries []ManifestEntry
		for _, id := range tc.ids {
			entries = append(entries, entry(id))
		}
		_, err := c.SyncManifest(syncTestCtx(t), syncRequest(syncOldHeader(), yieldAll(entries)))
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("IDs %v: want %q, got %v", tc.ids, tc.want, err)
		}
		s.assertSyncLeftNothing(t)
	}
}

// Cancelling the context mid-body fails the SYNC with the cancellation,
// and yield tells the producer to stop.
func TestSyncManifestOldEntriesCancel(t *testing.T) {
	s := startSyncTestServer(t, t.TempDir(), endlessSlowWalk, nil)
	c := s.client(t, false)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	const most = 2_000_000
	var yielded int
	var yieldErr error
	var cancelled time.Time
	done := make(chan error, 1)
	go func() {
		_, err := c.SyncManifest(ctx, syncRequest(syncOldHeader(), func(yield func(ManifestEntry) error) error {
			for i := 0; i < most; i++ {
				if i == 100 {
					for s.walks.Load() == 0 {
						time.Sleep(time.Millisecond)
					}
					cancel()
					cancelled = time.Now()
				}
				if yieldErr = yield(ManifestEntry{Type: intencoding.EntryTypeFile, ID: uint64(i + 1), Mode: 0o644, Path: fmt.Sprintf("d/%d", i), LinkTarget: -1}); yieldErr != nil {
					return yieldErr
				}
				yielded++
			}
			return nil
		}))
		done <- err
	}()
	var err error
	select {
	case err = <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("SyncManifest did not return after its context was cancelled")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("SyncManifest returned %v, want context.Canceled", err)
	}
	if yieldErr == nil || yielded == most {
		t.Fatalf("producer yielded %d entries after cancellation without an error", yielded)
	}
	if d := time.Since(cancelled); d > 3*time.Second {
		t.Fatalf("SYNC took %v after cancellation", d)
	}
	s.assertSyncLeftNothing(t)
}

// syncTestCtx bounds a SYNC, so a request the server never finishes fails
// the test instead of hanging it.
func syncTestCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}
