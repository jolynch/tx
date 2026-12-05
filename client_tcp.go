package tx

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jolynch/tx/internal/events"
	"github.com/jolynch/tx/internal/faults"
	intencoding "github.com/jolynch/tx/internal/filexfer/encoding"
	ftcp "github.com/jolynch/tx/internal/filexfer/ftcp"
	intlimit "github.com/jolynch/tx/internal/filexfer/limit"
	"github.com/jolynch/tx/internal/metrics"
	"github.com/jolynch/tx/internal/sysio"
	"github.com/jolynch/tx/internal/utils"
)

const maxTCPLineBytes = 4 * 1024 * 1024

// maxResponseBodyBytes caps server-supplied framed responses at the same size
// as the server's SYNC manifest limit.
const maxResponseBodyBytes int64 = 1 << 30

type probeResponse struct {
	ServerCPU           int
	ServerIODepth       int
	GentleCPUPct        int
	GentleBWPct         int
	CTS0                int64
	CTS1                int64
	STS0                int64
	STS1                int64
	ProbeBytes          int64
	ServerWmemBytes     int64
	LimiterBps          int64
	KeepAliveMS         int64
	TargetRequestBytes  int64
	MaxRequestBytes     int64
	MaxSyncRequestBytes int64
}

type managedTCPConnCloser struct {
	client *Client
	conn   net.Conn
	pool   *tcpConnPool

	reusable atomic.Bool
	closed   atomic.Bool
	// stopWatch, set by watch, ends the cancellation watch and reports
	// whether cancellation closed the connection.
	stopWatch func() bool
}

// watch closes the connection if ctx is cancelled before Close, unblocking
// any read or write on it; Close then releases rather than recycles it.
func (c *managedTCPConnCloser) watch(ctx context.Context) {
	c.stopWatch = watchManagedTCPConnContext(ctx, c.conn)
}

// cancelErr reports err as the context's cancellation when the watch closed
// the connection under it.
func cancelErr(ctx context.Context, err error) error {
	if err != nil && ctx.Err() != nil {
		return fmt.Errorf("%w: %w", context.Cause(ctx), err)
	}
	return err
}

func (c *managedTCPConnCloser) markReusable() {
	if c == nil {
		return
	}
	c.reusable.Store(true)
}

// Close recycles the connection when it was marked reusable, otherwise
// releases it. It acts exactly once; later calls are no-ops returning nil, as
// idempotent io.Closer semantics allow. A caller that loses the race with a
// concurrent Close therefore returns before the connection is actually closed,
// and does not observe the closing caller's error.
//
// Deliberately closure-free: a sync.Once here makes Close leak its receiver
// (the closure passed to doSlow captures it), which forces the guard onto the
// heap and costs an allocation per command on the synchronous command paths
// that hold it as a stack value.
func (c *managedTCPConnCloser) Close() error {
	if c == nil {
		return nil
	}
	if c.closed.Swap(true) {
		return nil
	}
	if c.stopWatch != nil && c.stopWatch() {
		return c.client.releaseManagedTCPConn(c.conn, c.pool)
	}
	if c.reusable.Load() {
		return c.client.recycleManagedTCPConn(c.conn, c.pool)
	}
	return c.client.releaseManagedTCPConn(c.conn, c.pool)
}

// checksumStream passes a CXSUM response through to its caller while
// tracking the FX/1 frame structure. Close recycles the connection only when
// the caller read through the terminal OK line, nothing followed it, and the
// request context did not cancel the read. Any other ending (an ERR line, a
// malformed or short response, a cancelled request, or a caller that stopped
// early) leaves the connection at an unknown boundary, so Close releases it.
type checksumStream struct {
	br      *bufio.Reader
	pending []byte // current line, not yet handed to the caller
	payload int64  // payload bytes left in the current frame
	trailer bool   // the next line is the current frame's trailer
	status  bool   // a status line ended the response
	ok      bool   // that status line was OK
	ended   bool   // an authenticated response's END was checked
	err     error  // sticky read error

	fileID uint64 // file id of the current frame, for the trailer check

	// timeout is the read deadline the caller set on the connection for the
	// whole response, or zero. ctx is the request's context.
	timeout time.Duration
	ctx     context.Context

	closer    *managedTCPConnCloser
	stopWatch func() bool
	end       func()

	once     sync.Once
	closeErr error
}

func newChecksumStream(ctx context.Context, br *bufio.Reader, firstLine []byte, timeout time.Duration, closer *managedTCPConnCloser, stopWatch func() bool, end func()) (*checksumStream, error) {
	s := &checksumStream{ctx: ctx, br: br, timeout: timeout, closer: closer, stopWatch: stopWatch, end: end}
	if err := s.accept(firstLine); err != nil {
		return nil, err
	}
	return s, nil
}

// accept classifies one response line and queues it for the caller.
func (s *checksumStream) accept(line []byte) error {
	trimmed := strings.TrimRight(string(line), "\r\n")
	switch {
	case s.trailer:
		version, rest := intencoding.NextFXToken(trimmed)
		if id, _ := intencoding.NextFXToken(rest); version != "FXT/1" || id != strconv.FormatUint(s.fileID, 10) {
			return fmt.Errorf("CXSUM frame trailer does not match file %d: %q", s.fileID, trimmed)
		}
		s.trailer = false
	case strings.HasPrefix(trimmed, "FX/1 "):
		meta, err := parseFXHeader(trimmed)
		if err != nil {
			return err
		}
		s.payload = meta.WireSize
		s.fileID = meta.FileID
		s.trailer = true
	case isStatusLine(trimmed):
		s.status = true
		_, s.ok = parseOKStatusLine(trimmed)
	default:
		return fmt.Errorf("unexpected CXSUM response line: %q", trimmed)
	}
	s.pending = line
	return nil
}

func (s *checksumStream) Read(p []byte) (int, error) {
	for {
		switch {
		case len(s.pending) > 0:
			n := copy(p, s.pending)
			s.pending = s.pending[n:]
			return n, nil
		case s.err != nil:
			return 0, s.err
		case s.payload > 0:
			n, err := s.br.Read(p[:min(int64(len(p)), s.payload)])
			s.payload -= int64(n)
			if errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			s.err = s.wrapReadErr(err)
			return n, s.err
		case s.status:
			// An authenticated response reaches EOF only at its END.
			if err := s.finish(); err != nil {
				return 0, err
			}
			return 0, io.EOF
		}
		line, err := utils.ReadLineLimit(s.br, maxTCPLineBytes)
		if err != nil {
			if errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			s.err = fmt.Errorf("read CXSUM response: %w", s.wrapReadErr(err))
			continue
		}
		if err := s.accept(line); err != nil {
			s.err = err
		}
	}
}

// finish checks, once, that an authenticated OK response ended at its END.
func (s *checksumStream) finish() error {
	if !s.ok || s.ended || noiseSessionOf(s.closer.conn) == nil {
		return nil
	}
	s.ended = true
	if err := finishResponse(s.closer.conn, s.br); err != nil {
		s.err = s.wrapReadErr(err)
	}
	return s.err
}

// wrapReadErr names an expired response deadline.
func (s *checksumStream) wrapReadErr(err error) error {
	return checksumReadErr(s.ctx, s.timeout, err)
}

// checksumReadErr names why a response read failed. Cancelling ctx expires
// the deadline and closes the connection, so once ctx is done any read error
// is reported as the cancellation.
func checksumReadErr(ctx context.Context, timeout time.Duration, err error) error {
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		return fmt.Errorf("%w: %w", context.Cause(ctx), err)
	case timeout > 0 && errors.Is(err, os.ErrDeadlineExceeded):
		return fmt.Errorf("CXSUM response not complete within %s: %w", timeout, err)
	}
	return err
}

func (s *checksumStream) Close() error {
	if s == nil {
		return nil
	}
	s.once.Do(func() {
		// An authenticated response must end at its END even when the caller
		// consumed the status line without another Read; the check runs
		// before the cancellation watch stops, under the response deadline,
		// or responseEndTimeout when there is none.
		deadlineSet := s.timeout > 0
		if s.ok && len(s.pending) == 0 && !s.ended && s.err == nil && noiseSessionOf(s.closer.conn) != nil {
			if !deadlineSet {
				_ = s.closer.conn.SetReadDeadline(time.Now().Add(responseEndTimeout))
				deadlineSet = true
			}
			_ = s.finish()
		}
		cancelled := s.stopWatch()
		if s.ok && len(s.pending) == 0 && s.br.Buffered() == 0 && s.err == nil && !cancelled {
			// A pooled connection must not carry the response deadline.
			if !deadlineSet || s.closer.conn.SetReadDeadline(time.Time{}) == nil {
				s.closer.markReusable()
			}
		}
		s.closeErr = s.closer.Close()
		// A read error, such as a malformed trailer or a missing END, is
		// reported again here so a caller checking only Close sees it.
		if s.err != nil {
			s.closeErr = s.err
		}
		if s.end != nil {
			s.end()
		}
	})
	return s.closeErr
}

// probeKeepAliveSessionConn sends a zero-payload keep-alive PROBE on conn and
// reads the full response. Callers decide whether the probe is pool warm-up
// negotiation or a scheduled heartbeat and record metrics accordingly.
func (c *Client) probeKeepAliveSessionConn(conn net.Conn, state tcpAuthState) (bool, int64, error) {
	timeout := keepAliveHeartbeatTimeout
	if c.heartbeatTimeout > 0 {
		timeout = c.heartbeatTimeout
	}
	_ = conn.SetDeadline(time.Now().Add(timeout))
	defer func() { _ = conn.SetDeadline(time.Time{}) }()
	start := time.Now()
	cmd := fmt.Sprintf("PROBE cpu=%d probe-bytes=0 cts0=%d keep-alive=auto", runtime.NumCPU(), start.UnixMilli())
	br, err := c.sendAndReadTCP(conn, state, cmd)
	if err != nil {
		return false, 0, err
	}
	line, err := readTCPLine(br, maxTCPLineBytes)
	if err != nil {
		return false, 0, err
	}
	if err := parseErrControlFrame(c.metrics(), line); err != nil {
		return false, 0, err
	}
	resp, err := parseProbeResponseLine(line)
	if err != nil {
		return false, 0, err
	}
	if _, err := readTCPStatus(c.metrics(), br); err != nil {
		return false, 0, err
	}
	if err := finishResponse(conn, br); err != nil {
		return false, 0, err
	}
	rttMillis := time.Since(start).Milliseconds()
	if resp.KeepAliveMS > 0 {
		c.keepAliveMS.Store(resp.KeepAliveMS)
		return true, rttMillis, nil
	}
	return false, rttMillis, nil
}

// newManagedTCPReadCloser hands a connection's lifecycle to the caller: the
// returned ReadCloser owns closer, which recycles or releases the connection
// exactly once. Callers pass in the same guard they used for their error
// paths, so a connection is never owned by two guards.
func newManagedTCPReadCloser(reader io.Reader, closer *managedTCPConnCloser) io.ReadCloser {
	return &readerWithCloser{
		Reader: reader,
		Closer: closer,
	}
}

// watchManagedTCPConnContext closes conn when ctx ends. The returned stop
// function reports whether that happened, so a caller never recycles a
// connection the context closed.
func watchManagedTCPConnContext(ctx context.Context, conn net.Conn) func() bool {
	if ctx == nil || conn == nil || ctx.Done() == nil {
		// A context that can never be cancelled needs no watch.
		return func() bool { return false }
	}
	done := make(chan struct{})
	stopCancel := context.AfterFunc(ctx, func() {
		_ = conn.SetDeadline(time.Now())
		_ = conn.Close()
		close(done)
	})
	var once sync.Once
	var cancelled bool
	return func() bool {
		once.Do(func() {
			if !stopCancel() {
				// Join cancellation before the connection can change owners.
				<-done
				cancelled = true
			}
		})
		return cancelled
	}
}

func (c *Client) dialTCP(ctx context.Context) (net.Conn, error) {
	if c == nil {
		return nil, errors.New("nil client")
	}
	addr := strings.TrimSpace(c.FileAddr)
	if addr == "" {
		return nil, errors.New("missing file listener address")
	}
	dialer := c.contextDialer
	c.metrics().IncDial()
	start := time.Now()
	if err := c.faults.DialErr(ctx); err != nil {
		c.metrics().IncRequestError()
		return nil, err
	}
	var conn net.Conn
	var err error
	if dialer == nil {
		d := net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
		conn, err = d.DialContext(ctx, "tcp", addr) //nolint:forbidigo // DialErr above; WrapConn below gates connection IO.
	} else {
		conn, err = dialer(ctx, addr)
	}
	if err != nil {
		c.metrics().IncRequestError()
		return nil, err
	}
	// Socket options are best-effort, so an injected setsockopt failure
	// skips them as a real one would.
	if tc, ok := conn.(*net.TCPConn); ok && c.faults.Sys(faults.SysSetsockopt) == nil {
		_ = tc.SetNoDelay(true)
		_ = sysio.SetTCPUserTimeout(tc, ftcp.DeadPeerTimeout)
		if c.SocketReadBufferBytes > 0 {
			_ = tc.SetReadBuffer(c.SocketReadBufferBytes)
		}
	}
	conn = c.faults.WrapConn(conn, faults.Client)
	c.noteDial(ctx, conn, start)
	return conn, nil
}

func makeLenToken(raw string) string {
	return strconv.Itoa(len(raw)) + ":" + raw
}

// parseErrControlFrame returns the error an ERR line carries, counting it in
// m, or nil for any other line.
func parseErrControlFrame(m *metrics.ClientMetrics, line string) error {
	code, msg, ok := parseErrControlPayload(line)
	if !ok {
		return nil
	}
	m.IncRequestError()
	return controlFrameError{Code: code, Message: msg}
}

type controlFrameError struct {
	Code    string
	Message string
}

func (e controlFrameError) Error() string {
	if strings.TrimSpace(e.Message) == "" {
		return e.Code
	}
	return strings.TrimSpace(e.Code + " " + e.Message)
}

func parseErrControlPayload(line string) (code string, message string, ok bool) {
	msg := strings.TrimSpace(line)
	if msg == "" {
		return "", "", false
	}
	if strings.HasPrefix(msg, "ERR ") {
		rest := strings.TrimSpace(strings.TrimPrefix(msg, "ERR "))
		if rest == "" {
			return "ERR", "", true
		}
		code, message, hasMessage := strings.Cut(rest, " ")
		if !hasMessage {
			return strings.TrimSpace(code), "", true
		}
		return strings.TrimSpace(code), strings.TrimSpace(message), true
	}
	return "", "", false
}

func parseOKStatusLine(line string) (message string, ok bool) {
	trimmed := strings.TrimSpace(line)
	if trimmed == "OK" {
		return "", true
	}
	if strings.HasPrefix(trimmed, "OK ") {
		return strings.TrimSpace(strings.TrimPrefix(trimmed, "OK ")), true
	}
	return "", false
}

func isStatusLine(line string) bool {
	if _, ok := parseOKStatusLine(line); ok {
		return true
	}
	_, _, ok := parseErrControlPayload(line)
	return ok
}

func readTCPLine(br *bufio.Reader, maxBytes int) (string, error) {
	line, err := utils.ReadLineLimit(br, maxBytes)
	if err != nil {
		return "", err
	}
	return string(utils.TrimLineTerminator(line)), nil
}

func writeTCPLine(w io.Writer, line string) error {
	_, err := io.WriteString(w, line+"\r\n")
	return err
}

func (c *Client) sendTCPCommand(conn net.Conn, state tcpAuthState, payload string) error {
	w, closeRequest, err := c.newTCPRequestWriter(conn, state)
	if err != nil {
		return err
	}
	if err := writeTCPLine(w, payload); err != nil {
		_ = closeRequest()
		return err
	}
	return closeRequest()
}

// sendAndReadTCP sends a command on the connection and returns a buffered
// reader for the (possibly decrypted) response stream.
func (c *Client) sendAndReadTCP(conn net.Conn, state tcpAuthState, cmd string) (*bufio.Reader, error) {
	if err := c.sendTCPCommand(conn, state, cmd); err != nil {
		return nil, err
	}
	responseReader, err := c.responseReaderForTCP(conn, state)
	if err != nil {
		return nil, err
	}
	return bufio.NewReader(responseReader), nil
}

// itemWriter accumulates `fd=<id> <path> [key=value...]` lines for a framed
// request body. Building the lines separately from framing them keeps the item
// grammar readable at each call site.
type itemWriter struct {
	buf bytes.Buffer
	err error
}

// begin starts an item. Paths are rejected if they contain a line break: the
// body is newline-delimited, and the receiver splits on '\n' before consulting
// the path's length prefix, so such a path would be re-read as a second item.
func (w *itemWriter) begin(fileID uint64, path string) {
	if w.err != nil {
		return
	}
	if strings.TrimSpace(path) == "" {
		w.err = errors.New("missing full path")
		return
	}
	if utils.ContainsLineBreak(path) {
		w.err = fmt.Errorf("path contains a line break: %q", path)
		return
	}
	if w.buf.Len() > 0 {
		w.buf.WriteByte('\n')
	}
	w.buf.WriteString("fd=")
	w.buf.Write(strconv.AppendUint(w.buf.AvailableBuffer(), fileID, 10))
	w.buf.WriteByte(' ')
	// makeLenToken's <len>:<path>, appended in place.
	w.buf.Write(strconv.AppendInt(w.buf.AvailableBuffer(), int64(len(path)), 10))
	w.buf.WriteByte(':')
	w.buf.WriteString(path)
}

func (w *itemWriter) field(key string, value string) {
	if w.err != nil {
		return
	}
	w.buf.WriteByte(' ')
	w.buf.WriteString(key)
	w.buf.WriteByte('=')
	w.buf.WriteString(value)
}

func (w *itemWriter) fieldInt(key string, value int64) {
	w.field(key, "")
	if w.err == nil {
		w.buf.Write(strconv.AppendInt(w.buf.AvailableBuffer(), value, 10))
	}
}

func (w *itemWriter) bytes() ([]byte, error) {
	if w.err != nil {
		return nil, w.err
	}
	if w.buf.Len() == 0 {
		return nil, errors.New("no items")
	}
	w.buf.WriteByte('\n')
	return w.buf.Bytes(), nil
}

// sendTCPCommandWithBody writes a command line followed by its framed request
// body. Both travel through one request writer because on encrypted sessions
// the server reads them through a single per-command AEAD stream.
func (c *Client) sendTCPCommandWithBody(conn net.Conn, state tcpAuthState, cmd string, body []byte) error {
	dst, closeRequest, err := c.newTCPRequestWriter(conn, state)
	if err != nil {
		return err
	}
	if err := writeTCPLine(dst, cmd); err != nil {
		_ = closeRequest()
		return err
	}
	bw := intencoding.NewFramedBodyWriter(dst, intencoding.EncodingZstd, intencoding.DefaultBodyChunkSize, 0)
	if _, err := bw.Write(body); err != nil {
		_ = closeRequest()
		return err
	}
	if err := bw.Close(); err != nil {
		_ = closeRequest()
		return err
	}
	return closeRequest()
}

// sendAndReadTCPWithBody is sendAndReadTCP for verbs whose arguments ride in a
// framed body rather than on the command line.
func (c *Client) sendAndReadTCPWithBody(conn net.Conn, state tcpAuthState, cmd string, body []byte) (*bufio.Reader, error) {
	if err := c.sendTCPCommandWithBody(conn, state, cmd, body); err != nil {
		return nil, err
	}
	responseReader, err := c.responseReaderForTCP(conn, state)
	if err != nil {
		return nil, err
	}
	return bufio.NewReader(responseReader), nil
}

func (c *Client) getManifestTCP(ctx context.Context, request GetManifestRequest) (_ GetManifestResponse, err error) {
	conn, state, pool, err := c.acquireManagedTCPConn(ctx, poolControl)
	if err != nil {
		return GetManifestResponse{}, err
	}
	closer := managedTCPConnCloser{client: c, conn: conn, pool: pool}
	defer closer.Close()
	closer.watch(ctx)
	defer func() { err = cancelErr(ctx, err) }()

	comp := request.Comp
	if comp == "" {
		comp = intencoding.EncodingZstd
	}
	cmd := "TXFER " + makeLenToken(request.Directory)
	if request.Verbose {
		cmd += " verbose=1"
	}
	cmd += " mode=" + request.Mode
	cmd += " link-mbps=" + strconv.FormatInt(request.LinkMbps, 10)
	cmd += " concurrency=" + strconv.Itoa(request.Concurrency)
	if request.DeadlineMS > 0 {
		cmd += " deadline-ms=" + strconv.FormatInt(request.DeadlineMS, 10)
	}
	cacheMap := strings.ToLower(strings.TrimSpace(request.CacheMap))
	if cacheMap != "" && cacheMap != "none" {
		cmd += " cache-map=" + cacheMap
	}
	cmd += " comp=" + comp
	br, err := c.sendAndReadTCP(conn, state, cmd)
	if err != nil {
		return GetManifestResponse{}, fmt.Errorf("TXFER: %w", err)
	}

	mr := intencoding.NewFramedBodyReader(br, intencoding.FramedBodyReaderOpts{
		MaxLogicalBytes: maxResponseBodyBytes,
		OnServerError:   c.metrics().IncRequestError,
		RawSink:         request.RawSink,
		OnFrame: func(s intencoding.FrameStats) {
			if request.ManifestProgress == nil {
				return
			}
			select {
			case request.ManifestProgress <- ManifestProgressUpdate{
				FrameIndex:   s.FrameIndex,
				WireBytes:    s.WireBytes,
				LogicalBytes: s.LogicalBytes,
				TotalWire:    s.TotalWire,
				TotalLogical: s.TotalLogical,
				Terminal:     s.Terminal,
			}:
			default:
			}
		},
	})
	// Parse while the body streams: entries reach OnEntry as their frames
	// arrive, and the decoded body is never held whole. An invalid line stops
	// parsing but not reading, so the status line still decides which error
	// wins, as it would for a buffered body.
	parser := newManifestParser(request.OnEntry)
	if err := parser.consume(mr); err != nil {
		return GetManifestResponse{}, fmt.Errorf("read TXFER manifest: %w", err)
	}
	statusLine, err := readTCPLine(br, maxTCPLineBytes)
	if err != nil {
		return GetManifestResponse{}, fmt.Errorf("read TXFER status: %w", err)
	}
	if _, ok := parseOKStatusLine(statusLine); !ok {
		if err := parseErrControlFrame(c.metrics(), statusLine); err != nil {
			return GetManifestResponse{}, err
		}
		return GetManifestResponse{}, fmt.Errorf("unexpected TXFER terminator: %q", statusLine)
	}
	if err := finishResponse(conn, br); err != nil {
		return GetManifestResponse{}, fmt.Errorf("TXFER: %w", err)
	}
	closer.markReusable()
	manifest, err := parser.finish()
	if err != nil {
		return GetManifestResponse{}, err
	}
	return GetManifestResponse{Manifest: manifest}, nil
}

func (c *Client) syncManifestTCP(ctx context.Context, request SyncManifestRequest) (_ SyncManifestResponse, err error) {
	limit := c.currentRequestLimits().maxSync
	// SYNC is never split — the server indexes the prior manifest as a
	// whole — so a manifest above the limit can only be refused. A manifest
	// held in memory is marshaled and checked before dialing, so the server
	// never sees a SYNC whose body cannot arrive. Streamed entries are
	// counted as they are written; past the limit the request stops
	// unfinished and its connection closes, which ends the server's side.
	var oldManifestBytes []byte
	if request.OldEntries != nil {
		if err := validateManifestHeader(request.OldManifest); err != nil {
			return SyncManifestResponse{}, fmt.Errorf("write old manifest: %w", err)
		}
	} else {
		var err error
		oldManifestBytes, err = marshalManifest(request.OldManifest)
		if err != nil {
			return SyncManifestResponse{}, fmt.Errorf("marshal old manifest: %w", err)
		}
		if int64(len(oldManifestBytes)) > limit {
			return SyncManifestResponse{}, syncLimitErr(int64(len(oldManifestBytes)), limit)
		}
	}

	conn, state, pool, err := c.acquireManagedTCPConn(ctx, poolControl)
	if err != nil {
		return SyncManifestResponse{}, err
	}
	closer := managedTCPConnCloser{client: c, conn: conn, pool: pool}
	defer closer.Close()
	closer.watch(ctx)
	defer func() { err = cancelErr(ctx, err) }()

	comp := request.Comp
	if comp == "" {
		comp = intencoding.EncodingZstd
	}

	// Send SYNC command line.
	cmd := "SYNC " + makeLenToken(request.Directory) +
		" mode=" + request.Mode +
		" link-mbps=" + strconv.FormatInt(request.LinkMbps, 10) +
		" concurrency=" + strconv.Itoa(request.Concurrency)
	if request.DeadlineMS > 0 {
		cmd += " deadline-ms=" + strconv.FormatInt(request.DeadlineMS, 10)
	}
	cmd += " comp=" + comp
	cacheMap := strings.ToLower(strings.TrimSpace(request.CacheMap))
	if cacheMap != "" && cacheMap != "none" {
		cmd += " cache-map=" + cacheMap
	}
	// The command line and the framed manifest body must travel in the same
	// AEAD stream on encrypted sessions (the server reads both through one
	// per-command decrypt reader), mirroring how sendTCPProbe carries the
	// probe payload.
	requestDst, closeRequest, err := c.newTCPRequestWriter(conn, state)
	if err != nil {
		return SyncManifestResponse{}, err
	}
	if err := writeTCPLine(requestDst, cmd); err != nil {
		_ = closeRequest()
		return SyncManifestResponse{}, fmt.Errorf("send SYNC: %w", err)
	}
	// The command line starts the server's walk, so it goes out now rather
	// than waiting in an encrypted session's record batch for the body.
	if f, ok := requestDst.(interface{ Flush() error }); ok {
		if err := f.Flush(); err != nil {
			return SyncManifestResponse{}, fmt.Errorf("send SYNC: %w", err)
		}
	}

	// Send the old manifest as an FX/1 + FXT/1 framed stream — mirrors TXFER's
	// response framing so the server can validate the body chunk-by-chunk.
	// Entries are written as they are produced. On any failure the request
	// is left unfinished and the connection closes, so the server never sees
	// a complete body.
	// Small first frames let the server index a streamed manifest while the
	// walk producing it runs.
	requestWriter := intencoding.NewFramedBodyWriter(requestDst, comp, intencoding.DefaultBodyChunkSize, intencoding.DefaultBodyFlushInterval).RampFrom(intencoding.DefaultBodyRampBytes)
	oldManifest, oldByID, err := writeSyncOldManifest(requestWriter, request, oldManifestBytes, limit)
	if err != nil {
		return SyncManifestResponse{}, err
	}
	if err := requestWriter.Close(); err != nil {
		return SyncManifestResponse{}, fmt.Errorf("flush old manifest frames: %w", err)
	}
	if err := closeRequest(); err != nil {
		return SyncManifestResponse{}, fmt.Errorf("finalize SYNC request stream: %w", err)
	}

	// Read response: framed FM/1 + interleaved RM lines, then verb OK.
	responseReader, err := c.responseReaderForTCP(conn, state)
	if err != nil {
		return SyncManifestResponse{}, fmt.Errorf("initialize SYNC response stream: %w", err)
	}
	br := bufio.NewReader(responseReader)
	mr := intencoding.NewFramedBodyReader(br, intencoding.FramedBodyReaderOpts{
		MaxLogicalBytes: maxResponseBodyBytes,
		OnServerError:   c.metrics().IncRequestError,
	})

	// Manifest lines go to the parser as they arrive; RM lines are resolved
	// against the old manifest. Neither the body nor its manifest lines are
	// held whole.
	parser := newManifestParser(nil)
	var rmPaths []string

	deframed := bufio.NewReader(mr)
	for {
		line, readErr := deframed.ReadString('\n')
		if len(line) > 0 {
			trimmed := strings.TrimRight(line, "\r\n")
			if strings.HasPrefix(trimmed, "RM ") {
				fileID, parseErr := strconv.ParseUint(strings.TrimSpace(trimmed[3:]), 10, 64)
				if parseErr != nil {
					return SyncManifestResponse{}, fmt.Errorf("parse RM line: %w", parseErr)
				}
				path, ok := oldByID[fileID]
				if !ok {
					return SyncManifestResponse{}, fmt.Errorf("RM fileID %d not in old manifest", fileID)
				}
				rmPaths = append(rmPaths, path)
			} else if trimmed != "" {
				parser.addWire(len(trimmed) + 1)
				parser.line(trimmed)
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return SyncManifestResponse{}, fmt.Errorf("read SYNC response: %w", readErr)
		}
	}

	statusLine, err := readTCPLine(br, maxTCPLineBytes)
	if err != nil {
		return SyncManifestResponse{}, fmt.Errorf("read SYNC status: %w", err)
	}
	if _, ok := parseOKStatusLine(statusLine); !ok {
		if err := parseErrControlFrame(c.metrics(), statusLine); err != nil {
			return SyncManifestResponse{}, err
		}
		return SyncManifestResponse{}, fmt.Errorf("unexpected SYNC terminator: %q", statusLine)
	}
	if err := finishResponse(conn, br); err != nil {
		return SyncManifestResponse{}, fmt.Errorf("SYNC: %w", err)
	}
	closer.markReusable()

	manifest, parseErr := parser.finish()
	if parseErr != nil {
		return SyncManifestResponse{}, parseErr
	}
	return SyncManifestResponse{
		Manifest:     manifest,
		RemovedPaths: rmPaths,
		OldManifest:  oldManifest,
	}, nil
}

func syncLimitErr(size, limit int64) error {
	return fmt.Errorf("prior manifest is %d bytes, above the server's %d byte SYNC limit", size, limit)
}

// writeSyncOldManifest writes request's prior manifest to w and returns it
// with an index from file ID to path, for resolving RM lines. A manifest
// held in memory arrives already marshaled as raw. Streamed entries are
// written as they come and collected into a new manifest with the
// request's header.
func writeSyncOldManifest(w io.Writer, request SyncManifestRequest, raw []byte, limit int64) (*Manifest, map[uint64]string, error) {
	if request.OldEntries == nil {
		if _, err := w.Write(raw); err != nil {
			return nil, nil, fmt.Errorf("write old manifest: %w", err)
		}
		old := request.OldManifest
		oldByID := make(map[uint64]string, len(old.Entries))
		for _, e := range old.Entries {
			oldByID[e.ID] = e.Path
		}
		return old, oldByID, nil
	}
	old := &Manifest{
		TransferID:  request.OldManifest.TransferID,
		Root:        request.OldManifest.Root,
		Mode:        request.OldManifest.Mode,
		LinkMbps:    request.OldManifest.LinkMbps,
		Concurrency: request.OldManifest.Concurrency,
		DeadlineMS:  request.OldManifest.DeadlineMS,
		rootEntry:   request.OldManifest.rootEntry,
	}
	mw := newManifestWriter(w, limit)
	wrap := func(err error) error {
		if errors.Is(err, errManifestTooLarge) {
			return fmt.Errorf("prior manifest passed the server's %d byte SYNC limit after %d entries", limit, len(old.Entries))
		}
		return fmt.Errorf("write old manifest: %w", err)
	}
	if err := mw.header(request.OldManifest); err != nil {
		return nil, nil, wrap(err)
	}
	oldByID := make(map[uint64]string)
	var writeErr error
	err := request.OldEntries(func(e ManifestEntry) error {
		if writeErr != nil {
			return writeErr
		}
		if err := mw.entry(e); err != nil {
			writeErr = wrap(err)
			return writeErr
		}
		old.Entries = append(old.Entries, e)
		oldByID[e.ID] = e.Path
		return nil
	})
	if writeErr != nil {
		return nil, nil, writeErr
	}
	if err != nil {
		return nil, nil, fmt.Errorf("produce old manifest: %w", err)
	}
	old.Size() // warm the size cache, as a scan does
	return old, oldByID, nil
}

// fetchFileBatchTCP builds the request body for targets and issues one SEND.
// Callers that have already encoded a body — the download worker, which splits
// on encoded length — use fetchFileBatchBodyTCP instead so nothing is encoded
// twice.
func (c *Client) fetchFileBatchTCP(
	ctx context.Context,
	txferID string,
	targets []FetchFileTarget,
) (io.ReadCloser, error) {
	body, err := encodeRequest(targets, c.currentRequestLimits().max, fetchTargetItemBytes)
	if err != nil {
		return nil, err
	}
	return c.fetchFileBatchBodyTCP(ctx, txferID, body)
}

// fetchFileBatchBodyTCP issues one SEND for an already-encoded item body.
func (c *Client) fetchFileBatchBodyTCP(
	ctx context.Context,
	txferID string,
	body encodedRequest,
) (io.ReadCloser, error) {
	if txferID == "" {
		return nil, errors.New("missing transfer id")
	}
	if len(body.body) == 0 {
		return nil, errors.New("missing file targets")
	}
	if err := body.validate(); err != nil {
		return nil, err
	}
	conn, state, pool, err := c.acquireManagedTCPConn(ctx, poolData)
	if err != nil {
		return nil, err
	}
	// Pointer guard: ownership passes to the returned ReadCloser on success,
	// so it must outlive this call.
	closer := &managedTCPConnCloser{client: c, conn: conn, pool: pool}
	// Cancelling ctx closes the connection, ending any read the stream is
	// blocked in, including the wait for an authenticated END; Close then
	// releases the connection rather than recycling it.
	closer.watch(ctx)
	c.emitReqStart(ctx, "SEND", txferID, conn, body.body)
	cmd := "SEND " + txferID + " mode=" + normalizeLoadStrategy(c.LoadStrategy)
	br, err := c.sendAndReadTCPWithBody(conn, state, cmd, body.body)
	if err != nil {
		_ = closer.Close()
		return nil, fmt.Errorf("SEND batch: %w", err)
	}
	firstLine, err := readSENDFirstLine(c.metrics(), br)
	if err != nil {
		_ = closer.Close()
		return nil, err
	}
	return newManagedTCPReadCloser(io.MultiReader(strings.NewReader(firstLine), br), closer), nil
}

func readTCPStatus(m *metrics.ClientMetrics, br *bufio.Reader) (string, error) {
	line, err := readTCPLine(br, maxTCPLineBytes)
	if err != nil {
		return "", err
	}
	if err := parseErrControlFrame(m, line); err != nil {
		return "", err
	}
	message, ok := parseOKStatusLine(line)
	if !ok {
		return "", fmt.Errorf("unexpected response: %s", strings.TrimSpace(line))
	}
	return message, nil
}

// readStreamFirstLine reads and validates the first line of a streaming
// response (SEND, CXSUM). Returns the raw first line (including trailing
// newline) for prefixing back onto the stream, or an error if the server
// sent ERR or an unexpected OK.
func readStreamFirstLine(m *metrics.ClientMetrics, br *bufio.Reader, verb string) (string, error) {
	line, err := utils.ReadLineLimit(br, maxTCPLineBytes)
	if err != nil {
		return "", fmt.Errorf("read %s response: %w", verb, err)
	}
	firstLine := string(line)
	trimmed := strings.TrimRight(firstLine, "\r\n")
	if err := parseErrControlFrame(m, trimmed); err != nil {
		return "", err
	}
	if _, ok := parseOKStatusLine(trimmed); ok {
		return "", fmt.Errorf("unexpected OK response for %s", verb)
	}
	return firstLine, nil
}

// readSENDFirstLine reads the first line of a SEND streaming response,
// wrapping NOT_FOUND errors as ErrFileMissing.
func readSENDFirstLine(m *metrics.ClientMetrics, br *bufio.Reader) (string, error) {
	firstLine, err := readStreamFirstLine(m, br, "SEND")
	if err != nil {
		var controlErr controlFrameError
		if errors.As(err, &controlErr) && strings.EqualFold(controlErr.Code, "NOT_FOUND") {
			return "", fmt.Errorf("%w: %w", ErrFileMissing, &fileMissingError{Status: 404, Body: strings.TrimSpace(controlErr.Message)})
		}
		return "", err
	}
	return firstLine, nil
}

// probeTimeoutFloor bounds a probe's dial and handshake, and then each read
// or write of the exchange: a probe fails once its peer makes no progress
// for this long, however long the whole exchange takes. Writes go in pieces
// of probeWriteBytes and return about as fast as bytes leave
// (probeNotSentLowat), and an encrypted read counts each part of a record,
// so a socket still moving bytes makes progress. Concurrent probes
// share one link, so a bound on the total would fail a slow but working one.
// Without a bound, a peer that stalls mid-probe hangs the caller, whose
// context is often Background.
var probeTimeoutFloor = 30 * time.Second

const (
	// probeNotSentLowat caps the probe upload's bytes queued but not yet
	// sent, so the response deadline starts about when the upload has left
	// rather than when it entered the kernel's send buffer. It is
	// best-effort: on a transport without a TCP socket underneath, or when
	// the option fails, the response deadline starts at the last local
	// write, and a slow link can fail the probe.
	probeNotSentLowat = 16 << 10
	// probeWriteBytes is the piece of a plaintext probe upload that one
	// write deadline covers; aead's progressWriteBytes does the same for an
	// encrypted one. Both stay at or below probeNotSentLowat, so each piece
	// is accepted as bytes leave.
	probeWriteBytes = 16 << 10
)

func (c *Client) probeTCP(ctx context.Context, req ProbeRequest, probeBytes int64) (resp probeResponse, err error) {
	if probeBytes <= 0 {
		return probeResponse{}, errors.New("probe bytes must be > 0")
	}
	// When ctx ends, the connection is closed under the read, which reports
	// only that; name the cancellation behind it.
	defer func() {
		if err != nil && ctx.Err() != nil && !errors.Is(err, ctx.Err()) {
			err = fmt.Errorf("%w: %w", ctx.Err(), err)
		}
	}()
	dialCtx, cancelDial := context.WithTimeout(ctx, probeTimeoutFloor)
	conn, state, err := c.dialAndAuth(dialCtx)
	cancelDial()
	if err != nil {
		return probeResponse{}, err
	}
	defer conn.Close()
	defer watchManagedTCPConnContext(ctx, conn)()
	if tc := tcpConnOf(conn); tc != nil && c.faults.Sys(faults.SysSetsockopt) == nil {
		_ = sysio.SetTCPNotSentLowat(tc, probeNotSentLowat)
	}
	if sess := noiseSessionOf(conn); sess != nil {
		sess.SetReadProgressDeadline(probeTimeoutFloor)
	}

	cts0 := time.Now().UnixMilli()
	localCPU := runtime.NumCPU()
	cmd := fmt.Sprintf("PROBE cpu=%d probe-bytes=%d cts0=%d", localCPU, probeBytes, cts0)
	if !c.DisableKeepAlive {
		cmd += " keep-alive=auto"
	}
	if txferID := strings.TrimSpace(req.TransferID); txferID != "" {
		cmd += " txferid=" + txferID
		if req.ObservedLinkMbps > 0 {
			cmd += " obs-link-mbps=" + strconv.FormatInt(req.ObservedLinkMbps, 10)
		}
	}
	if err := c.sendTCPProbe(conn, state, cmd, probeBytes, probeTimeoutFloor); err != nil {
		return probeResponse{}, fmt.Errorf("send PROBE: %w", err)
	}

	responseReader, err := c.responseReaderForTCP(conn, state)
	if err != nil {
		return probeResponse{}, fmt.Errorf("initialize PROBE response stream: %w", err)
	}
	capture := &firstReadTimestampReader{reader: &progressDeadlineReader{r: responseReader, conn: conn, d: probeTimeoutFloor}}
	br := bufio.NewReader(capture)
	line, err := readTCPLine(br, maxTCPLineBytes)
	if err != nil {
		return probeResponse{}, fmt.Errorf("read PROBE response line: %w", err)
	}
	if err := parseErrControlFrame(c.metrics(), line); err != nil {
		return probeResponse{}, err
	}
	probeResp, err := parseProbeResponseLine(line)
	if err != nil {
		return probeResponse{}, err
	}
	if probeResp.ProbeBytes != probeBytes {
		return probeResponse{}, fmt.Errorf("probe byte mismatch: sent=%d got=%d", probeBytes, probeResp.ProbeBytes)
	}
	if _, err := io.CopyN(io.Discard, br, probeResp.ProbeBytes); err != nil {
		return probeResponse{}, fmt.Errorf("read PROBE payload: %w", err)
	}
	if _, err := readTCPStatus(c.metrics(), br); err != nil {
		return probeResponse{}, fmt.Errorf("read PROBE status: %w", err)
	}
	if err := finishResponse(conn, br); err != nil {
		return probeResponse{}, fmt.Errorf("PROBE: %w", err)
	}
	probeResp.CTS1 = capture.FirstTS()
	if probeResp.CTS1 == 0 {
		probeResp.CTS1 = time.Now().UnixMilli()
	}
	if probeResp.KeepAliveMS > 0 {
		c.keepAliveMS.Store(probeResp.KeepAliveMS)
	}
	return probeResp, nil
}

// sendTCPProbe writes the PROBE request, giving each piece of it d to
// leave.
func (c *Client) sendTCPProbe(conn net.Conn, state tcpAuthState, cmd string, probeBytes int64, d time.Duration) error {
	w, closeRequest, err := c.newTCPRequestWriter(conn, state)
	if err != nil {
		return err
	}
	if sess := noiseSessionOf(conn); sess != nil {
		sess.SetWriteProgressDeadline(d)
	} else {
		w = &progressDeadlineWriter{w: w, conn: conn, d: d}
	}
	if err := writeTCPLine(w, cmd); err != nil {
		_ = closeRequest()
		return err
	}
	if _, err := io.CopyN(w, rand.Reader, probeBytes); err != nil {
		_ = closeRequest()
		return err
	}
	return closeRequest()
}

// tcpConnOf returns the TCP connection under conn's wrappers, or nil.
func tcpConnOf(conn net.Conn) *net.TCPConn {
	for {
		switch c := conn.(type) {
		case *net.TCPConn:
			return c
		case *noiseConn:
			conn = c.Conn
		case interface{ Unwrap() net.Conn }:
			conn = c.Unwrap()
		default:
			return nil
		}
	}
}

// progressDeadlineReader and progressDeadlineWriter re-arm conn's read or
// write deadline to d before each read and each probeWriteBytes written, so
// a stream fails only when its peer stops making progress.
type progressDeadlineReader struct {
	r    io.Reader
	conn net.Conn
	d    time.Duration
}

func (p *progressDeadlineReader) Read(b []byte) (int, error) {
	_ = p.conn.SetReadDeadline(time.Now().Add(p.d))
	return p.r.Read(b)
}

type progressDeadlineWriter struct {
	w    io.Writer
	conn net.Conn
	d    time.Duration
}

func (p *progressDeadlineWriter) Write(b []byte) (int, error) {
	written := 0
	for len(b) > 0 {
		n := min(len(b), probeWriteBytes)
		_ = p.conn.SetWriteDeadline(time.Now().Add(p.d))
		m, err := p.w.Write(b[:n])
		written += m
		if err != nil {
			return written, err
		}
		b = b[n:]
	}
	return written, nil
}

type firstReadTimestampReader struct {
	reader io.Reader
	first  int64
}

func (r *firstReadTimestampReader) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	if n > 0 && r.first == 0 {
		r.first = time.Now().UnixMilli()
	}
	return n, err
}

func (r *firstReadTimestampReader) FirstTS() int64 {
	if r == nil {
		return 0
	}
	return r.first
}

func parseProbeResponseLine(line string) (probeResponse, error) {
	req, err := ftcp.ParseRequest([]byte(strings.TrimSpace(line)))
	if err != nil {
		return probeResponse{}, fmt.Errorf("parse PROBE response: %w", err)
	}
	if req.Verb != ftcp.VerbPROBE || len(req.Params) != 1 {
		return probeResponse{}, errors.New("invalid PROBE response")
	}
	p := req.Params[0]
	serverCPU, err := strconv.Atoi(strings.TrimSpace(p["cpu"]))
	if err != nil || serverCPU <= 0 {
		return probeResponse{}, errors.New("invalid PROBE response cpu")
	}
	cts0, err := strconv.ParseInt(strings.TrimSpace(p["cts0"]), 10, 64)
	if err != nil || cts0 < 0 {
		return probeResponse{}, errors.New("invalid PROBE response cts0")
	}
	sts0, err := strconv.ParseInt(strings.TrimSpace(p["sts0"]), 10, 64)
	if err != nil || sts0 < 0 {
		return probeResponse{}, errors.New("invalid PROBE response sts0")
	}
	sts1, err := strconv.ParseInt(strings.TrimSpace(p["sts1"]), 10, 64)
	if err != nil || sts1 < 0 {
		return probeResponse{}, errors.New("invalid PROBE response sts1")
	}
	probeBytes, err := strconv.ParseInt(strings.TrimSpace(p["probe-bytes"]), 10, 64)
	if err != nil || probeBytes < 0 {
		return probeResponse{}, errors.New("invalid PROBE response probe-bytes")
	}
	ioDepth, _ := strconv.Atoi(strings.TrimSpace(p["io-depth"]))
	if ioDepth <= 0 {
		ioDepth = 1
	}
	gentleCPUPct, _ := strconv.Atoi(strings.TrimSpace(p["gentle-cpu-pct"]))
	gentleCPUPct = intlimit.NormalizeGentleCPUPct(gentleCPUPct)
	gentleBWPct, _ := strconv.Atoi(strings.TrimSpace(p["gentle-bw-pct"]))
	gentleBWPct = intlimit.NormalizeGentleBWPct(gentleBWPct)
	wmemBytes, _ := strconv.ParseInt(strings.TrimSpace(p["wmem"]), 10, 64)
	if wmemBytes < 0 {
		wmemBytes = 0
	}
	limiterBps, _ := strconv.ParseInt(strings.TrimSpace(p["limiter-bps"]), 10, 64)
	if limiterBps < 0 {
		limiterBps = 0
	}
	keepAliveMS, _ := strconv.ParseInt(strings.TrimSpace(p["keep-alive-ms"]), 10, 64)
	if keepAliveMS < 0 {
		keepAliveMS = 0
	}
	parseRequestLimit := func(key string, fallback int64) (int64, error) {
		raw, ok := p[key]
		if !ok {
			return fallback, nil
		}
		value, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
		if err != nil || value <= 0 {
			return 0, fmt.Errorf("invalid PROBE response %s", key)
		}
		return value, nil
	}
	targetRequestBytes, err := parseRequestLimit("target-request-bytes", intencoding.DefaultTargetRequestBytes)
	if err != nil {
		return probeResponse{}, err
	}
	maxRequestBytes, err := parseRequestLimit("max-request-bytes", intencoding.MaxRequestBytes)
	if err != nil {
		return probeResponse{}, err
	}
	maxSyncRequestBytes, err := parseRequestLimit("max-sync-request-bytes", intencoding.DefaultMaxSyncRequestBytes)
	if err != nil {
		return probeResponse{}, err
	}
	maxRequestBytes = min(maxRequestBytes, intencoding.MaxRequestBytes)
	targetRequestBytes = min(targetRequestBytes, maxRequestBytes)
	return probeResponse{
		ServerCPU:           serverCPU,
		ServerIODepth:       ioDepth,
		GentleCPUPct:        gentleCPUPct,
		GentleBWPct:         gentleBWPct,
		CTS0:                cts0,
		STS0:                sts0,
		STS1:                sts1,
		ProbeBytes:          probeBytes,
		ServerWmemBytes:     wmemBytes,
		LimiterBps:          limiterBps,
		KeepAliveMS:         keepAliveMS,
		TargetRequestBytes:  targetRequestBytes,
		MaxRequestBytes:     maxRequestBytes,
		MaxSyncRequestBytes: maxSyncRequestBytes,
	}, nil
}

func (c *Client) acknowledgeFileProgressTCP(ctx context.Context, request AcknowledgeFileProgressRequest, ackToken string) (AcknowledgeFileProgressResponse, error) {
	return c.acknowledgeFileProgressBatchTCP(ctx, []acknowledgeFileProgressCommand{
		{request: request, ackToken: ackToken},
	})
}

func (c *Client) acknowledgeFileProgressBatchTCP(ctx context.Context, commands []acknowledgeFileProgressCommand) (AcknowledgeFileProgressResponse, error) {
	err := visitEncodedRequests(commands, c.currentRequestLimits(), acknowledgeItemBytes, func(chunk requestChunk) error {
		// A duplicated ACK reaches the server once more, first. Its error
		// is ignored: the ACK that follows is the one whose result counts,
		// and a server that is not idempotent fails it (docs/IDEAS.md).
		if c.faults.DupRequest() {
			_, _ = c.acknowledgeFileProgressGroupTCP(ctx, commands[chunk.lo:chunk.hi], chunk.encodedRequest)
		}
		_, err := c.acknowledgeFileProgressGroupTCP(ctx, commands[chunk.lo:chunk.hi], chunk.encodedRequest)
		return err
	})
	return AcknowledgeFileProgressResponse{}, err
}

func (c *Client) acknowledgeFileProgressGroupTCP(ctx context.Context, commands []acknowledgeFileProgressCommand, body encodedRequest) (_ AcknowledgeFileProgressResponse, err error) {
	if len(commands) == 0 {
		return AcknowledgeFileProgressResponse{}, errors.New("missing ack requests")
	}
	txferID := strings.TrimSpace(commands[0].request.TransferID)
	if txferID == "" {
		return AcknowledgeFileProgressResponse{}, errors.New("missing transfer id")
	}
	for _, ack := range commands {
		if ack.request.TransferID != txferID {
			return AcknowledgeFileProgressResponse{}, errors.New("ack requests must share transfer id")
		}
	}
	if err := body.validate(); err != nil {
		return AcknowledgeFileProgressResponse{}, err
	}
	conn, state, pool, err := c.acquireManagedTCPConn(ctx, poolControl)
	if err != nil {
		return AcknowledgeFileProgressResponse{}, err
	}
	closer := managedTCPConnCloser{client: c, conn: conn, pool: pool}
	defer closer.Close()
	closer.watch(ctx)
	defer func() { err = cancelErr(ctx, err) }()

	rt := c.beginReq("ACK", txferID)
	if rt != nil {
		c.emitReqStart(withReqTrace(ctx, rt), "ACK", txferID, conn, body.body)
	}
	resp, err := c.ackOnConn(conn, state, txferID, body)
	if err == nil {
		closer.markReusable()
	}
	if rt != nil {
		rt.end(c, err)
		var delta int64
		for _, cmd := range commands {
			delta += max(cmd.request.DeltaBytes, 0)
		}
		attempt, _ := ctx.Value(ackAttemptKey{}).(int)
		ok := err == nil
		c.sink().Emit("ack", txferID, events.F("files", len(commands)), events.F("bytes", delta),
			events.Dur("dur", time.Since(rt.start)), events.F("attempt", max(attempt, 1)), events.F("ok", ok))
	}
	return resp, err
}

func (c *Client) ackOnConn(conn net.Conn, state tcpAuthState, txferID string, body encodedRequest) (AcknowledgeFileProgressResponse, error) {
	br, err := c.sendAndReadTCPWithBody(conn, state, "ACK "+txferID, body.body)
	if err != nil {
		return AcknowledgeFileProgressResponse{}, fmt.Errorf("ACK: %w", err)
	}
	if _, err := readTCPStatus(c.metrics(), br); err != nil {
		return AcknowledgeFileProgressResponse{}, fmt.Errorf("read ACK response: %w", err)
	}
	if err := finishResponse(conn, br); err != nil {
		return AcknowledgeFileProgressResponse{}, fmt.Errorf("ACK: %w", err)
	}
	return AcknowledgeFileProgressResponse{}, nil
}

func (c *Client) getStatusTCP(ctx context.Context, request GetStatusRequest) (_ GetStatusResponse, err error) {
	conn, state, pool, err := c.acquireManagedTCPConn(ctx, poolControl)
	if err != nil {
		return GetStatusResponse{}, err
	}
	closer := managedTCPConnCloser{client: c, conn: conn, pool: pool}
	defer closer.Close()
	closer.watch(ctx)
	defer func() { err = cancelErr(ctx, err) }()

	br, err := c.sendAndReadTCP(conn, state, "STATUS "+request.TransferID)
	if err != nil {
		return GetStatusResponse{}, fmt.Errorf("STATUS: %w", err)
	}
	message, err := readTCPStatus(c.metrics(), br)
	if err != nil {
		return GetStatusResponse{}, fmt.Errorf("read STATUS response: %w", err)
	}
	if err := finishResponse(conn, br); err != nil {
		return GetStatusResponse{}, fmt.Errorf("STATUS: %w", err)
	}
	closer.markReusable()
	if strings.TrimSpace(message) == "" {
		return GetStatusResponse{}, errors.New("missing STATUS JSON payload")
	}
	var status TransferStatus
	if err := json.NewDecoder(strings.NewReader(message)).Decode(&status); err != nil {
		return GetStatusResponse{}, fmt.Errorf("decode transfer status: %w", err)
	}
	return GetStatusResponse{Status: &status}, nil
}

func (c *Client) listStatusesTCP(ctx context.Context, request ListStatusesRequest) (_ ListStatusesResponse, err error) {
	conn, state, pool, err := c.acquireManagedTCPConn(ctx, poolControl)
	if err != nil {
		return ListStatusesResponse{}, err
	}
	closer := managedTCPConnCloser{client: c, conn: conn, pool: pool}
	defer closer.Close()
	closer.watch(ctx)
	defer func() { err = cancelErr(ctx, err) }()

	br, err := c.sendAndReadTCP(conn, state, "STATUS")
	if err != nil {
		return ListStatusesResponse{}, fmt.Errorf("STATUS list: %w", err)
	}
	// One framed body carrying a JSON object per line, then the verb-level OK.
	body := intencoding.NewFramedBodyReader(br, intencoding.FramedBodyReaderOpts{
		MaxLogicalBytes: maxResponseBodyBytes,
		OnServerError:   c.metrics().IncRequestError,
	})
	var statuses []TransferStatus
	bodyReader := bufio.NewReader(body)
	for i := 0; ; i++ {
		line, lineErr := utils.ReadLineLimit(bodyReader, maxTCPLineBytes)
		trimmed := strings.TrimSpace(string(utils.TrimLineTerminator(line)))
		if trimmed != "" {
			var s TransferStatus
			if jsonErr := json.Unmarshal([]byte(trimmed), &s); jsonErr != nil {
				return ListStatusesResponse{}, fmt.Errorf("decode STATUS entry %d: %w", i, jsonErr)
			}
			statuses = append(statuses, s)
		}
		if lineErr != nil {
			if errors.Is(lineErr, io.EOF) {
				break
			}
			return ListStatusesResponse{}, fmt.Errorf("read STATUS entry %d: %w", i, lineErr)
		}
	}
	statusLine, err := readTCPLine(br, maxTCPLineBytes)
	if err != nil {
		return ListStatusesResponse{}, fmt.Errorf("read STATUS terminator: %w", err)
	}
	if _, ok := parseOKStatusLine(statusLine); !ok {
		if ctrlErr := parseErrControlFrame(c.metrics(), statusLine); ctrlErr != nil {
			return ListStatusesResponse{}, ctrlErr
		}
		return ListStatusesResponse{}, fmt.Errorf("unexpected STATUS terminator: %q", statusLine)
	}
	if err := finishResponse(conn, br); err != nil {
		return ListStatusesResponse{}, fmt.Errorf("STATUS list: %w", err)
	}
	closer.markReusable()
	return ListStatusesResponse{Statuses: statuses}, nil
}

func (c *Client) getChecksumTCP(ctx context.Context, request GetChecksumRequest) (io.ReadCloser, error) {
	body, err := encodeRequest(request.Targets, c.currentRequestLimits().max, checksumTargetItemBytes)
	if err != nil {
		return nil, err
	}
	return c.getChecksumBodyTCP(ctx, request.TransferID, body, 0)
}

// checksumTimeoutUnitBytes is the hashing work one ChecksumBatchOptions
// HashTimeout covers: the largest range the verifier requests.
const checksumTimeoutUnitBytes = 4 << 20

// checksumResponseTimeout sizes a response's deadline to the hashing it asks
// for: perUnit for each started checksumTimeoutUnitBytes of all targets
// together, and at least perUnit.
func checksumResponseTimeout(perUnit time.Duration, targets []ChecksumTarget) time.Duration {
	var bytes int64
	for _, t := range targets {
		bytes += t.Size
	}
	return perUnit * time.Duration(max(1, (bytes+checksumTimeoutUnitBytes-1)/checksumTimeoutUnitBytes))
}

func (c *Client) getChecksumBodyTCP(ctx context.Context, transferID string, body encodedRequest, timeout time.Duration) (io.ReadCloser, error) {
	if err := body.validate(); err != nil {
		return nil, err
	}
	conn, state, pool, err := c.acquireManagedTCPConn(ctx, poolData)
	if err != nil {
		return nil, err
	}
	stopWatch := watchManagedTCPConnContext(ctx, conn)
	closer := &managedTCPConnCloser{client: c, conn: conn, pool: pool}
	rt := c.beginReq("CXSUM", transferID)
	if rt != nil {
		c.emitReqStart(withReqTrace(ctx, rt), "CXSUM", transferID, conn, body.body)
	}
	if timeout > 0 {
		// One deadline for the whole response, set before sending: an
		// encrypted response's reader reads its header as soon as it is
		// created, and its frames arrive only as 64 KiB AEAD chunks fill.
		_ = conn.SetReadDeadline(time.Now().Add(timeout))
	}
	fail := func(err error) (io.ReadCloser, error) {
		stopWatch()
		_ = closer.Close()
		rt.end(c, err)
		return nil, err
	}
	br, err := c.sendAndReadTCPWithBody(conn, state, "CXSUM "+transferID, body.body)
	if err != nil {
		return fail(fmt.Errorf("CXSUM: %w", checksumReadErr(ctx, timeout, err)))
	}
	firstLine, err := readStreamFirstLine(c.metrics(), br, "CXSUM")
	if err != nil {
		return fail(checksumReadErr(ctx, timeout, err))
	}
	var end func()
	if rt != nil {
		// The caller reads the checksum stream; the request ends when it
		// closes it.
		end = func() { rt.end(c, nil) }
	}
	stream, err := newChecksumStream(ctx, br, []byte(firstLine), timeout, closer, stopWatch, end)
	if err != nil {
		return fail(err)
	}
	return stream, nil
}
