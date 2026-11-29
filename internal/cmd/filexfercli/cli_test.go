package filexfercli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"filippo.io/age"
	"github.com/jolynch/tx"
	"github.com/jolynch/tx/internal/aead"
	"github.com/jolynch/tx/internal/events"
	"github.com/jolynch/tx/internal/faults"
	intfilexfer "github.com/jolynch/tx/internal/filexfer"
	"github.com/jolynch/tx/internal/filexfer/encoding"
	intftcp "github.com/jolynch/tx/internal/filexfer/ftcp"
	"github.com/jolynch/tx/internal/filexfer/store"
	"github.com/jolynch/tx/internal/fsync"
	"github.com/jolynch/tx/internal/pagecache"
	"github.com/jolynch/tx/internal/txstats"
	"github.com/zeebo/xxh3"
)

type ftcpTestServer struct {
	URL      string
	listener net.Listener
	wg       sync.WaitGroup
	mu       sync.Mutex
	conns    map[net.Conn]struct{}
}

func (s *ftcpTestServer) Close() {
	if s == nil {
		return
	}
	if s.listener != nil {
		_ = s.listener.Close()
	}
	s.mu.Lock()
	for conn := range s.conns {
		_ = conn.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
}

func newFTCPTestServer(t *testing.T, handler func(intftcp.Request, io.Writer) error) *ftcpTestServer {
	return newFTCPTestServerWithIdentity(t, nil, handler)
}

func newFTCPTestServerWithIdentity(t *testing.T, serverID *age.X25519Identity, handler func(intftcp.Request, io.Writer) error) *ftcpTestServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	s := &ftcpTestServer{URL: ln.Addr().String(), listener: ln, conns: make(map[net.Conn]struct{})}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			s.conns[conn] = struct{}{}
			s.mu.Unlock()
			s.wg.Add(1)
			go func(c net.Conn) {
				defer s.wg.Done()
				defer func() {
					_ = c.Close()
					s.mu.Lock()
					delete(s.conns, c)
					s.mu.Unlock()
				}()
				serveFTCPConn(c, serverID, handler)
			}(conn)
		}
	}()
	return s
}

func serveFTCPConn(conn net.Conn, serverID *age.X25519Identity, handler func(intftcp.Request, io.Writer) error) {
	br := bufio.NewReader(conn)
	rawFirst, err := br.ReadString('\n')
	if err != nil {
		return
	}
	firstLine := strings.TrimRight(rawFirst, "\r\n")

	out := io.Writer(conn)
	closeOut := func() error { return nil }
	if strings.HasPrefix(firstLine, "AUTH ") {
		if serverID == nil {
			_, _ = io.WriteString(conn, "ERR NOT_AUTHORIZED no server identity\r\n")
			return
		}
		if firstLine == "AUTH key "+aead.PrefaceVersion {
			_, _ = io.WriteString(conn, "OK "+string(aead.RecommendedCipher())+" "+serverID.Recipient().String()+"\r\n")
			return
		}
		// One authenticated command per connection, from any client key.
		kp, kpErr := aead.KeyPairFromIdentity(serverID)
		if kpErr != nil {
			return
		}
		sess, _, hsErr := aead.ServerHandshake(conn, br, []byte(rawFirst), aead.ServerConfig{Static: kp, AnyKey: true})
		if hsErr != nil {
			var diag *aead.DiagnosticError
			if errors.As(hsErr, &diag) {
				_, _ = io.WriteString(conn, diag.Line+"\r\n")
			}
			return
		}
		defer sess.Close()
		mr, mrErr := sess.Reader()
		if mrErr != nil {
			return
		}
		br = bufio.NewReader(mr)
		w := sess.Writer(false)
		out, closeOut = w, w.End
		if firstLine, err = readFTCPLine(br); err != nil {
			return
		}
	}
	cmdReq, err := intftcp.ParseRequest([]byte(firstLine))
	if err != nil {
		_, _ = io.WriteString(out, "ERR BAD_REQUEST "+err.Error()+"\r\n")
		_ = closeOut()
		return
	}
	if cmdReq.Verb == intftcp.VerbPROBE && len(cmdReq.Params) > 0 {
		n, convErr := strconv.ParseInt(strings.TrimSpace(cmdReq.Params[0]["probe-bytes"]), 10, 64)
		if convErr != nil || n < 0 {
			_, _ = io.WriteString(out, "ERR BAD_REQUEST invalid probe-bytes\r\n")
			_ = closeOut()
			return
		}
		if n > 0 {
			if _, drainErr := io.CopyN(io.Discard, br, n); drainErr != nil {
				_, _ = io.WriteString(out, "ERR BAD_REQUEST invalid probe payload\r\n")
				_ = closeOut()
				return
			}
		}
	}
	if cmdReq.Verb == intftcp.VerbSYNC {
		mr := encoding.NewFramedBodyReader(br, encoding.FramedBodyReaderOpts{})
		if _, drainErr := io.Copy(io.Discard, mr); drainErr != nil {
			_, _ = io.WriteString(out, "ERR BAD_REQUEST invalid sync manifest\r\n")
			_ = closeOut()
			return
		}
	}
	// SEND, ACK, and CXSUM carry their per-file items in a framed request body,
	// which must be drained before anything is written back: the real server
	// keeps the exchange strictly request-then-response, and a fake that
	// replied early would deadlock or break the pipe.
	if intftcp.VerbHasRequestItems(cmdReq.Verb) {
		items, itemErr := intftcp.ReadRequestItems(br, cmdReq.Verb)
		if itemErr != nil {
			_, _ = io.WriteString(out, "ERR BAD_REQUEST "+itemErr.Error()+"\r\n")
			_ = closeOut()
			return
		}
		cmdReq.Params = mergeCLIRequestItems(cmdReq.Verb, cmdReq.Params, items)
	}
	if handled, handleErr := maybeWriteCLIRootMetadataOnlySEND(cmdReq, out); handled {
		if handleErr != nil {
			_, _ = io.WriteString(out, "ERR INTERNAL "+handleErr.Error()+"\r\n")
		}
		_ = closeOut()
		return
	}

	if err := handler(cmdReq, out); err != nil {
		_, _ = io.WriteString(out, "ERR INTERNAL "+err.Error()+"\r\n")
	}
	_ = closeOut()
}

// mergeCLIRequestItems folds a framed body's items back into Request.Params so
// the test handlers below can read a whole request from one place, copying
// transfer-level fields from the command line onto each item.
func mergeCLIRequestItems(verb intftcp.Verb, header []map[string]string, items []map[string]string) []map[string]string {
	if len(header) == 0 {
		return items
	}
	txferID := header[0]["txferid"]
	mode := header[0]["mode"]
	for _, item := range items {
		if txferID != "" {
			item["txferid"] = txferID
		}
		if verb == intftcp.VerbSEND && mode != "" {
			item["mode"] = mode
		}
	}
	if verb == intftcp.VerbACK {
		return items
	}
	return append(header, items...)
}

func maybeWriteCLIRootMetadataOnlySEND(req intftcp.Request, out io.Writer) (bool, error) {
	if req.Verb != intftcp.VerbSEND || len(req.Params) != 2 {
		return false, nil
	}
	if req.Params[1]["fid"] != strconv.FormatUint(tx.RootFileID, 10) {
		return false, nil
	}
	if err := writeCLIMetadataFrame(out, tx.RootFileID, 100, "0755"); err != nil {
		return true, err
	}
	_, err := io.WriteString(out, "OK\r\n")
	return true, err
}

func readFTCPLine(br *bufio.Reader) (string, error) {
	line, err := br.ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimRight(line, "\r\n"), nil
}

func xxh128HexCLI(data []byte) string {
	h := xxh3.Hash128(data).Bytes()
	return hex.EncodeToString(h[:])
}

func buildCLIFrame(fileID uint64, body []byte, offset int64) string {
	return buildCLIFrameWithMetadata(fileID, body, offset, nil)
}

func testOwnershipMetadata(size int64, mtimeNS int64, mode string) *tx.FileTrailerMetadata {
	return &tx.FileTrailerMetadata{
		Size:    size,
		MtimeNS: mtimeNS,
		Mode:    mode,
		UID:     strconv.Itoa(os.Getuid()),
		GID:     strconv.Itoa(os.Getgid()),
	}
}

func writeCLIMetadataFrame(out io.Writer, fileID uint64, mtimeNS int64, mode string) error {
	_, err := io.WriteString(out, buildCLIFrameWithMetadata(fileID, nil, 0, testOwnershipMetadata(0, mtimeNS, mode)))
	return err
}

func buildCLIFrameWithMetadata(fileID uint64, body []byte, offset int64, meta *tx.FileTrailerMetadata) string {
	xsum := xxh128HexCLI(body)
	header := fmt.Sprintf(
		"FX/1 %d offset=%d size=%d wsize=%d comp=none hash=xxh128:%s ts=1000\n",
		fileID,
		offset,
		len(body),
		len(body),
		xsum,
	)
	trailerParts := []string{
		fmt.Sprintf("FXT/1 %d", fileID),
		"status=ok",
		"ts=1001",
		"next=0",
		fmt.Sprintf("file-hash=xxh128:%s", xsum),
	}
	if meta != nil {
		if meta.Size > 0 {
			trailerParts = append(trailerParts, fmt.Sprintf("meta:size=%d", meta.Size))
		}
		if meta.MtimeNS > 0 {
			trailerParts = append(trailerParts, fmt.Sprintf("meta:mtime_ns=%d", meta.MtimeNS))
		}
		if meta.Mode != "" {
			trailerParts = append(trailerParts, "meta:mode="+meta.Mode)
		}
		if meta.UID != "" {
			trailerParts = append(trailerParts, "meta:uid="+meta.UID)
		}
		if meta.GID != "" {
			trailerParts = append(trailerParts, "meta:gid="+meta.GID)
		}
		if meta.Changed {
			trailerParts = append(trailerParts, "meta:changed=1")
		}
	}
	trailerPrefix := strings.Join(trailerParts, " ")
	h := xxh3.New()
	_, _ = h.Write([]byte(header))
	_, _ = h.Write(body)
	_, _ = h.Write([]byte(trailerPrefix))
	return fmt.Sprintf("%s%s%s hash=xxh64:%016x\n", header, string(body), trailerPrefix, h.Sum64())
}

func withVerifyBudgetGracePeriod(t *testing.T, d time.Duration) {
	t.Helper()
	prev := verifyBudgetGracePeriod
	verifyBudgetGracePeriod = d
	t.Cleanup(func() {
		verifyBudgetGracePeriod = prev
	})
}

func writeChecksumFrame(out io.Writer, fileID uint64, offset int64, size int64, hash string) error {
	_, err := encoding.WriteFrame(out, encoding.WriteArgs{
		FileID:     fileID,
		Offset:     offset,
		Size:       size,
		WSize:      0,
		Comp:       "none",
		HeaderHash: hash,
		HeaderTS:   1000,
		TrailerTS:  1001,
		FileHashes: []string{hash},
		Next:       0,
	})
	return err
}

// writeChecksumOK ends a fake CXSUM response the way the real server does.
func writeChecksumOK(out io.Writer) error {
	_, err := io.WriteString(out, "OK\r\n")
	return err
}

func checksumTokenForRange(data []byte, offset int64, size int64) string {
	return encoding.FormatXXH128HashToken(xxh3.Hash128(data[offset : offset+size]))
}

func parseOptionalInt64(raw string) (int64, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, nil
	}
	return strconv.ParseInt(raw, 10, 64)
}

func checksumTargetsFromRequest(t *testing.T, req intftcp.Request) []tx.ChecksumTarget {
	t.Helper()
	targets := make([]tx.ChecksumTarget, 0, len(req.Params)-1)
	for _, item := range req.Params[1:] {
		fileID, err := strconv.ParseUint(item["fid"], 10, 64)
		if err != nil {
			t.Fatalf("parse fid: %v", err)
		}
		offset, err := parseOptionalInt64(item["offset"])
		if err != nil {
			t.Fatalf("parse offset: %v", err)
		}
		size, err := parseOptionalInt64(item["size"])
		if err != nil {
			t.Fatalf("parse size: %v", err)
		}
		targets = append(targets, tx.ChecksumTarget{
			FileID:   fileID,
			FullPath: item["path"],
			Offset:   offset,
			Size:     size,
			Algo:     item["algo"],
		})
	}
	return targets
}

// setupTxState creates the .tx directory structure for tests and writes
// a manifest (and optional progress) file. Returns the target directory path.
func setupTxState(t *testing.T, tmp string, manifestRaw string, progressRaw string) string {
	t.Helper()
	targetDir := filepath.Join(tmp, "dst")
	stateDir := filepath.Join(tmp, ".tx", "dst")
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		t.Fatalf("mkdir .tx: %v", err)
	}
	serverManifestPath := filepath.Join(stateDir, "manifest.server.zst")
	if manifestRaw != "" {
		// Parse and re-save via SaveManifest so the on-disk format matches
		// what production writes (zstd-compressed FM/1).
		m, err := tx.ParseManifest([]byte(manifestRaw))
		if err != nil {
			t.Fatalf("parse seed manifest: %v", err)
		}
		if err := tx.SaveManifest(serverManifestPath, m); err != nil {
			t.Fatalf("save manifest.server.zst: %v", err)
		}
	}
	if progressRaw != "" {
		// If the test seeded a non-fingerprinted progress body and a manifest
		// is present, automatically prepend the correct fingerprint header so
		// the runStart/runResumeRefresh validation accepts the progress.
		body := progressRaw
		if manifestRaw != "" && !strings.Contains(progressRaw, progressFingerprintHeaderPrefix) {
			m, err := tx.LoadManifest(serverManifestPath)
			if err != nil {
				t.Fatalf("load seeded manifest: %v", err)
			}
			body = fmt.Sprintf("%s%s\n%s", progressFingerprintHeaderPrefix, tx.ManifestFingerprint(m), progressRaw)
		}
		if err := os.WriteFile(filepath.Join(stateDir, "manifest.progress"), []byte(body), 0o644); err != nil {
			t.Fatalf("write progress: %v", err)
		}
	}
	return targetDir
}

func withSyncPromptTestInput(t *testing.T, input string, isTerminal bool) {
	t.Helper()
	prevInput := syncPromptInput
	prevIsTerminal := syncPromptIsTerminal
	syncPromptInput = strings.NewReader(input)
	syncPromptIsTerminal = func() bool { return isTerminal }
	t.Cleanup(func() {
		syncPromptInput = prevInput
		syncPromptIsTerminal = prevIsTerminal
	})
}

func writeCLIProbeResponse(req intftcp.Request, out io.Writer) error {
	cts0 := req.Params[0]["cts0"]
	n, err := strconv.Atoi(req.Params[0]["probe-bytes"])
	if err != nil || n < 0 {
		return fmt.Errorf("invalid probe-bytes: %q", req.Params[0]["probe-bytes"])
	}
	if _, err := io.WriteString(out, fmt.Sprintf("PROBE cpu=24 io-depth=1 cts0=%s sts0=10 sts1=11 probe-bytes=%d gentle-cpu-pct=25 gentle-bw-pct=25\n", cts0, n)); err != nil {
		return err
	}
	if n > 0 {
		if _, err := out.Write(make([]byte, n)); err != nil {
			return err
		}
	}
	_, err = io.WriteString(out, "OK\r\n")
	return err
}

func buildTestManifestRaw(transferID string, entries []string) string {
	root := "/remote"
	lines := []string{
		fmt.Sprintf("FM/1 %s mode=fast link-mbps=1000 concurrency=1", transferID),
		fmt.Sprintf("D0 0 0:100 0755 0:%d:%s", len(root), root),
	}
	lines = append(lines, entries...)
	lines = append(lines, "")
	return strings.Join(lines, "\n")
}

func buildTestManifestEntry(id uint64, size int64, mtime int64, mode os.FileMode, path string) string {
	return fmt.Sprintf("F%d %d 0:%d %s 0:%d:%s", id, size, mtime, encoding.FormatManifestMode(mode), len(path), path)
}

func buildTestDirManifestEntry(id uint64, mtime int64, mode os.FileMode, path string) string {
	return fmt.Sprintf("D%d 0 0:%d %s 0:%d:%s", id, mtime, encoding.FormatManifestMode(mode), len(path), path)
}

func buildTestHardlinkManifestEntry(id uint64, targetID uint64, mode os.FileMode, path string) string {
	return fmt.Sprintf("H%d 0 0:%d %s 0:%d:%s", id, targetID, encoding.FormatManifestMode(mode), len(path), path)
}

func buildTestSymlinkManifestEntry(id uint64, mtime int64, mode os.FileMode, path string, target string) string {
	return fmt.Sprintf("S%d 0 0:%d %s 0:%d:%s %d:%s", id, mtime, encoding.FormatManifestMode(mode), len(path), path, len(target), target)
}

func buildTestManifestEntryFromDisk(t *testing.T, fullPath string, relPath string, id uint64) string {
	t.Helper()
	info, err := os.Stat(fullPath)
	if err != nil {
		t.Fatalf("stat %s: %v", fullPath, err)
	}
	return buildTestManifestEntry(id, info.Size(), info.ModTime().UnixNano(), info.Mode(), relPath)
}

// writeManifestResponse emits a raw FM/1 manifest body wrapped in
// FX/1+FXT/1 streaming frames (file_id=0), matching the live TXFER
// wire format. Used by fake TXFER servers in tests.
func writeManifestResponse(out io.Writer, manifestRaw string) error {
	cw := encoding.NewFramedBodyWriter(out, encoding.EncodingZstd, 32, 0)
	if _, err := io.WriteString(cw, manifestRaw); err != nil {
		return err
	}
	return cw.Close()
}

func writeSyncResponse(out io.Writer, transferID string, entries []string, removedIDs []uint64) error {
	cw := encoding.NewFramedBodyWriter(out, encoding.EncodingZstd, 32, 0)
	if _, err := io.WriteString(cw, buildTestManifestRaw(transferID, entries)); err != nil {
		return err
	}
	for _, id := range removedIDs {
		if _, err := io.WriteString(cw, fmt.Sprintf("RM %d\n", id)); err != nil {
			return err
		}
	}
	if err := cw.Close(); err != nil {
		return err
	}
	_, err := io.WriteString(out, "OK\r\n")
	return err
}

func newUnexpectedVerbFTCPTestServer(t *testing.T) *ftcpTestServer {
	t.Helper()
	return newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		return fmt.Errorf("unexpected verb: %v", req.Verb)
	})
}

func TestRunCLITransferAndGet(t *testing.T) {
	tmp := t.TempDir()
	targetDir := filepath.Join(tmp, "dst")
	manifestRaw := strings.Join([]string{
		"FM/1 txcli mode=fast link-mbps=1000 concurrency=8",
		"D0 0 0:100 0755 0:7:/remote",
		"F1 5 0:100 0644 0:5:a.txt",
		"",
	}, "\n")
	fileBody := []byte("hello")

	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			cts0 := req.Params[0]["cts0"]
			n, err := strconv.Atoi(req.Params[0]["probe-bytes"])
			if err != nil || n < 0 {
				return fmt.Errorf("invalid probe-bytes: %q", req.Params[0]["probe-bytes"])
			}
			if _, err := io.WriteString(out, fmt.Sprintf("PROBE cpu=24 io-depth=1 cts0=%s sts0=10 sts1=11 probe-bytes=%d gentle-cpu-pct=25 gentle-bw-pct=25\n", cts0, n)); err != nil {
				return err
			}
			if n > 0 {
				if _, err := out.Write(make([]byte, n)); err != nil {
					return err
				}
			}
			_, err = io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbTXFER:
			dir := req.Params[0]["directory"]
			switch dir {
			case "/remote":
				if got := req.Params[0]["mode"]; got != tx.LoadStrategyFast {
					return fmt.Errorf("unexpected mode: %q", got)
				}
				if err := writeManifestResponse(out, manifestRaw); err != nil {
					return err
				}
			case "/remote/a.txt":
				singleManifest := "FM/1 txget mode=fast link-mbps=0 concurrency=8\nD0 0 0:100 0755 0:7:/remote\nF1 5 0:100 0644 0:5:a.txt\n"
				if err := writeManifestResponse(out, singleManifest); err != nil {
					return err
				}
			default:
				return fmt.Errorf("unexpected directory: %q", dir)
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbSEND:
			_, err := io.WriteString(out, buildCLIFrame(1, fileBody, 0))
			return err
		case intftcp.VerbACK:
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	serverManifestPath := filepath.Join(tmp, ".tx", "dst", "manifest.server.zst")
	code := runTransferCLI(srv.URL, []string{"-s", "/remote", targetDir}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("transfer: expected 0, got %d stderr=%s", code, stderr.String())
	}
	if _, err := os.Stat(serverManifestPath); err != nil {
		t.Fatalf("manifest.server.zst not written: %v", err)
	}
	serverManifestRaw, err := os.ReadFile(serverManifestPath)
	if err != nil {
		t.Fatalf("read manifest.server.zst: %v", err)
	}
	if frames := bytes.Count(serverManifestRaw, []byte{0x28, 0xb5, 0x2f, 0xfd}); frames < 2 {
		t.Fatalf("manifest.server.zst should preserve streamed zstd frames, got %d zstd frame(s)", frames)
	}
	if _, err := tx.LoadManifest(serverManifestPath); err != nil {
		t.Fatalf("load streamed manifest.server.zst: %v", err)
	}

	stdout.Reset()
	stderr.Reset()
	code = RunCLI([]string{"get", "--progress=false", "-a", "1KiB", "tx://" + srv.URL + "/remote/a.txt", filepath.Join(targetDir, "a.txt")}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("get: expected 0, got %d stderr=%s", code, stderr.String())
	}
	got, err := os.ReadFile(filepath.Join(targetDir, "a.txt"))
	if err != nil {
		t.Fatalf("read output: %v", err)
	}
	if string(got) != "hello" {
		t.Fatalf("unexpected output: %q", string(got))
	}
}

func TestRunCLIGetSkipWriteDiscardsOutput(t *testing.T) {
	payload := []byte("hello")
	singleManifest := "FM/1 txdevnull mode=fast link-mbps=0 concurrency=8\nD0 0 0:100 0755 0:7:/remote\nF1 5 0:100 0644 0:5:a.txt\n"
	var sawAck atomic.Bool

	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbTXFER:
			if err := writeManifestResponse(out, singleManifest); err != nil {
				return err
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbSEND:
			_, err := io.WriteString(out, buildCLIFrame(1, payload, 0))
			return err
		case intftcp.VerbACK:
			sawAck.Store(true)
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	code := RunCLI([]string{"get", "--skip-write", "--progress=false", "-a", "1KiB", "tx://" + srv.URL + "/remote/a.txt"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("get skip-write: expected 0, got %d stderr=%s", code, stderr.String())
	}
	if !sawAck.Load() {
		t.Fatalf("expected ACK request")
	}
	if !strings.Contains(stdout.String(), "  path: "+os.DevNull) {
		t.Fatalf("expected file metrics path %q, got: %s", os.DevNull, stdout.String())
	}
}

func TestRunCLIGetCacheLoadRequestsAndTouchesHint(t *testing.T) {
	payload := []byte("hello")
	var cacheEntry pagecache.CacheEntry
	if err := cacheEntry.SetPageBits([]byte{0x01}, 1); err != nil {
		t.Fatalf("SetPageBits: %v", err)
	}
	pageCacheBlob, err := encoding.EncodePageCacheEntry(&cacheEntry)
	if err != nil {
		t.Fatalf("EncodePageCacheEntry: %v", err)
	}
	pageCacheToken := encoding.EncodePageCacheToken(pageCacheBlob)
	singleManifest := fmt.Sprintf(
		"FM/1 txpreservecache mode=fast link-mbps=0 concurrency=8\nD0 0 0:100 0755 0:7:/remote\nF1 %d 0:100 0644 0:5:a.txt %s\n",
		len(payload),
		pageCacheToken,
	)
	var sawCacheMap atomic.Bool

	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbTXFER:
			if req.Params[0]["cache-map"] == "send" {
				sawCacheMap.Store(true)
			}
			if err := writeManifestResponse(out, singleManifest); err != nil {
				return err
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbSEND:
			_, err := io.WriteString(out, buildCLIFrame(1, payload, 0))
			return err
		case intftcp.VerbACK:
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	tmp := t.TempDir()
	outputPath := filepath.Join(tmp, "a.txt")
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	code := RunCLI([]string{"get", "--cache-load=full", "--progress=false", "-a", "1KiB", "tx://" + srv.URL + "/remote/a.txt", outputPath}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("get cache-load: expected 0, got %d stderr=%s", code, stderr.String())
	}
	if !sawCacheMap.Load() {
		t.Fatalf("expected TXFER cache-map=send")
	}
	if pagecache.TouchSupported() && !strings.Contains(stderr.String(), "cache-touch: [ok] warmed=1/1") {
		t.Fatalf("expected cache-touch warming output, got: %s", stderr.String())
	}
}

func TestRunCLIGetProgressFileWritesStatusAndPct(t *testing.T) {
	payload := []byte("hello")
	singleManifest := "FM/1 txprogress mode=fast link-mbps=0 concurrency=8\nD0 0 0:100 0755 0:7:/remote\nF1 5 0:100 0644 0:5:a.txt\n"

	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbTXFER:
			if err := writeManifestResponse(out, singleManifest); err != nil {
				return err
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbSEND:
			_, err := io.WriteString(out, buildCLIFrame(1, payload, 0))
			return err
		case intftcp.VerbACK:
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	tmp := t.TempDir()
	progressPath := filepath.Join(tmp, "progress.txt")
	outputPath := filepath.Join(tmp, "a.txt")

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	code := RunCLI([]string{
		"get", "--progress=false",
		"--progress-path", progressPath,
		"--progress-interval", "1h",
		"tx://" + srv.URL + "/remote/a.txt",
		outputPath,
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("get with progress file: expected 0, got %d stderr=%s", code, stderr.String())
	}

	raw, err := os.ReadFile(progressPath)
	if err != nil {
		t.Fatalf("read progress file: %v", err)
	}
	wantStatus := intfilexfer.FormatProgressStatusLine("client", "", 1, 1, int64(len(payload)), int64(len(payload)))
	want := wantStatus + "\n"
	if got := string(raw); got != want {
		t.Fatalf("unexpected progress file contents:\n got=%q\nwant=%q", got, want)
	}
}

func TestRunCLITransferWithEncryptAuto(t *testing.T) {
	tmp := t.TempDir()
	targetDir := filepath.Join(tmp, "dst")
	manifestRaw := strings.Join([]string{
		"FM/1 txenccli mode=fast link-mbps=1000 concurrency=8",
		"D0 0 0:100 0755 0:7:/remote",
		"F1 5 2:0 0644 0:5:a.txt",
		"",
	}, "\n")

	serverID, err := age.GenerateX25519Identity()
	if err != nil {
		t.Fatalf("generate server identity: %v", err)
	}
	srv := newFTCPTestServerWithIdentity(t, serverID, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			cts0 := req.Params[0]["cts0"]
			n, err := strconv.Atoi(req.Params[0]["probe-bytes"])
			if err != nil || n < 0 {
				return fmt.Errorf("invalid probe-bytes: %q", req.Params[0]["probe-bytes"])
			}
			if _, err := io.WriteString(out, fmt.Sprintf("PROBE cpu=24 io-depth=1 cts0=%s sts0=10 sts1=11 probe-bytes=%d gentle-cpu-pct=25 gentle-bw-pct=25\n", cts0, n)); err != nil {
				return err
			}
			if n > 0 {
				if _, err := out.Write(make([]byte, n)); err != nil {
					return err
				}
			}
			_, err = io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbTXFER:
			if err := writeManifestResponse(out, manifestRaw); err != nil {
				return err
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	code := runTransferCLI(srv.URL, []string{"-s", "/remote", "--encrypt", "auto", targetDir}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("transfer: expected 0, got %d stderr=%s", code, stderr.String())
	}
	serverManifestPath := filepath.Join(tmp, ".tx", "dst", "manifest.server.zst")
	gotManifest, err := tx.LoadManifest(serverManifestPath)
	if err != nil {
		t.Fatalf("load manifest.server.zst: %v", err)
	}
	wantManifest, err := tx.ParseManifest([]byte(manifestRaw))
	if err != nil {
		t.Fatalf("parse expected manifest: %v", err)
	}
	if tx.ManifestFingerprint(gotManifest) != tx.ManifestFingerprint(wantManifest) {
		t.Fatalf("manifest fingerprints differ after decrypted persist")
	}
}

func TestRunCLITransferWithEncryptAES(t *testing.T) {
	tmp := t.TempDir()
	targetDir := filepath.Join(tmp, "dst")
	manifestRaw := strings.Join([]string{
		"FM/1 txaescli mode=fast link-mbps=1000 concurrency=8",
		"D0 0 0:100 0755 0:7:/remote",
		"F1 5 2:0 0644 0:5:a.txt",
		"",
	}, "\n")

	serverID, err := age.GenerateX25519Identity()
	if err != nil {
		t.Fatalf("generate server identity: %v", err)
	}
	srv := newFTCPTestServerWithIdentity(t, serverID, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			cts0 := req.Params[0]["cts0"]
			n, err := strconv.Atoi(req.Params[0]["probe-bytes"])
			if err != nil || n < 0 {
				return fmt.Errorf("invalid probe-bytes: %q", req.Params[0]["probe-bytes"])
			}
			if _, err := io.WriteString(out, fmt.Sprintf("PROBE cpu=24 io-depth=1 cts0=%s sts0=10 sts1=11 probe-bytes=%d gentle-cpu-pct=25 gentle-bw-pct=25\n", cts0, n)); err != nil {
				return err
			}
			if n > 0 {
				if _, err := out.Write(make([]byte, n)); err != nil {
					return err
				}
			}
			_, err = io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbTXFER:
			if err := writeManifestResponse(out, manifestRaw); err != nil {
				return err
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	code := runTransferCLI(srv.URL, []string{"-s", "/remote", "--encrypt", "aes", targetDir}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("transfer: expected 0, got %d stderr=%s", code, stderr.String())
	}
	serverManifestPath := filepath.Join(tmp, ".tx", "dst", "manifest.server.zst")
	gotManifest, err := tx.LoadManifest(serverManifestPath)
	if err != nil {
		t.Fatalf("load manifest.server.zst: %v", err)
	}
	wantManifest, err := tx.ParseManifest([]byte(manifestRaw))
	if err != nil {
		t.Fatalf("parse expected manifest: %v", err)
	}
	if tx.ManifestFingerprint(gotManifest) != tx.ManifestFingerprint(wantManifest) {
		t.Fatalf("manifest fingerprints differ after decrypted persist")
	}
}

func TestRunCLIStartDownloadsAll(t *testing.T) {
	tmp := t.TempDir()
	manifestRaw := strings.Join([]string{
		"FM/1 txstart mode=gentle link-mbps=700 concurrency=3",
		"D0 0 0:100 0755 0:7:/remote",
		"F1 5 0:100 0644 0:5:a.txt",
		"F2 4 0:101 0644 0:5:b.txt",
		"",
	}, "\n")
	targetDir := setupTxState(t, tmp, manifestRaw, "")

	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbSEND:
			for _, p := range req.Params[1:] {
				if got := p["mode"]; got != tx.LoadStrategyGentle {
					return fmt.Errorf("expected SEND mode=%s, got %q", tx.LoadStrategyGentle, got)
				}
			}
			for _, p := range req.Params[1:] {
				switch p["fid"] {
				case "1":
					if _, err := io.WriteString(out, buildCLIFrame(1, []byte("hello"), 0)); err != nil {
						return err
					}
				case "2":
					if _, err := io.WriteString(out, buildCLIFrame(2, []byte("test"), 0)); err != nil {
						return err
					}
				default:
					return fmt.Errorf("unexpected fid: %q", p["fid"])
				}
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbACK:
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	code := runStartCLI(srv.URL, []string{"--concurrency", "2", "--ack-every", "1KiB", targetDir}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("start: expected 0, got %d stderr=%s", code, stderr.String())
	}
	out := stderr.String()
	if !strings.Contains(out, "mode: [gentle]") ||
		!strings.Contains(out, "concurrency: 2 (override from --concurrency") ||
		!strings.Contains(out, "    window: ") ||
		!strings.Contains(out, "    batch-per-window: ") ||
		!strings.Contains(out, "server: 24 cpu, 1 io-depth") ||
		!strings.Contains(out, "25% gentle-bw") {
		t.Fatalf("missing start plan output: %s", out)
	}
	// After start, staging dir is renamed to target dir.
	for _, p := range []string{"a.txt", "b.txt"} {
		if _, err := os.Stat(filepath.Join(targetDir, p)); err != nil {
			t.Fatalf("missing output %s: %v", p, err)
		}
	}
}

// TestOpenDownloadOutputFromZeroEmptiesFile checks that a write from offset
// 0 replaces whatever the destination held, now that it truncates only a
// non-empty file instead of opening with O_TRUNC.
func TestOpenDownloadOutputFromZeroEmptiesFile(t *testing.T) {
	syncWorker, stopSync := fsync.StartSyncWorker(-1, true, time.Second, io.Discard)
	defer stopSync(context.Background())
	for _, tc := range []struct {
		name string
		prev []byte // nil: no file
	}{
		{"missing", nil},
		{"empty", []byte{}},
		{"shorter", []byte("x")},
		{"longer", []byte("previous contents, longer than the new ones")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dest := filepath.Join(t.TempDir(), "f.bin")
			if tc.prev != nil {
				if err := os.WriteFile(dest, tc.prev, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			entry := tx.ManifestEntry{ID: 1, Size: 3, Path: "f.bin"}
			w, syncFn, err := openDownloadOutput(entry, 0, dest, nil, syncWorker, nil)
			if err != nil {
				t.Fatalf("openDownloadOutput: %v", err)
			}
			if _, err := io.WriteString(w, "new"); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			if err := syncFn(); err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(dest)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != "new" {
				t.Fatalf("contents = %q, want %q", got, "new")
			}
		})
	}
}

func TestPartialSplitDownloadPersistsAndResumesWithoutRedownloading(t *testing.T) {
	tmp := t.TempDir()
	outRoot := filepath.Join(tmp, "dst")
	progressPath := filepath.Join(tmp, ".tx", "dst", "manifest.progress")
	payload := []byte("abcdefghijklmno")
	manifest := &tx.Manifest{
		TransferID:  "txpartialresume",
		Root:        "/remote",
		Mode:        tx.LoadStrategyFast,
		LinkMbps:    1000,
		Concurrency: 1,
		Entries: []tx.ManifestEntry{
			{ID: 1, Size: int64(len(payload)), Path: "big.bin"},
		},
	}
	destPath := filepath.Join(outRoot, "big.bin")

	runDownload := func(t *testing.T, srvURL string, state map[uint64]tx.ManifestProgress) error {
		t.Helper()
		applyProgressStateToManifest(manifest, state)
		progressUpdates := make(chan tx.DownloadProgressUpdate, 32)
		stopProgress, persistProgressAck, markMetadataDone := startProgressWriter(progressPath, tx.ManifestFingerprint(manifest), state, progressUpdates, nil, io.Discard)
		defer stopProgress()
		syncWorker, stopSync := fsync.StartSyncWorker(-1, true, time.Second, io.Discard)
		defer stopSync(context.Background())
		client := tx.NewClient(srvURL, tx.WithFileRequestWindowBytes(15))
		defer client.Close()
		resp, err := downloadManifestFiles(manifestDownloadConfig{
			Client:             client,
			Manifest:           manifest,
			Entries:            manifest.Entries,
			Concurrency:        1,
			BatchMaxBytes:      5,
			SplitWindowWorkers: 3,
			ProgressUpdates:    progressUpdates,
			OutputWriter: func(entry tx.ManifestEntry, offset int64) (io.WriteCloser, func() error, error) {
				w, syncFn, err := openDownloadOutput(entry, offset, resolveDownloadDestinationPath(entry, outRoot, ""), nil, syncWorker, nil)
				if err != nil {
					return nil, nil, err
				}
				return w, syncFn, nil
			},
			OnFileDone: func(evt tx.StartFileDoneEvent) {
				persistProgressAck(evt.File.Meta.FileID, manifest.Entries[0].Size)
				markMetadataDone(evt.File.Meta.FileID)
			},
		})
		if err == nil && len(resp.Errors) > 0 {
			err = resp.Errors[0]
		}
		return err
	}

	firstAcked := make(chan struct{})
	var firstAckOnce sync.Once
	var firstAckMu sync.Mutex
	var firstAckTokens []string
	firstSrv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbSEND:
			target := req.Params[len(req.Params)-1]
			offset, err := parseOptionalInt64(target["offset"])
			if err != nil {
				return fmt.Errorf("parse offset: %w", err)
			}
			if offset == 0 {
				_, err := io.WriteString(out, buildCLIFrame(1, payload[:5], 0)+"OK\r\n")
				return err
			}
			select {
			case <-firstAcked:
			case <-time.After(5 * time.Second):
				return fmt.Errorf("timed out waiting for first split-window ACK before offset %d interruption", offset)
			}
			return fmt.Errorf("intentional interruption at offset %d", offset)
		case intftcp.VerbACK:
			firstAckMu.Lock()
			firstAckTokens = append(firstAckTokens, req.Params[0]["ack-token"])
			firstAckMu.Unlock()
			firstAckOnce.Do(func() { close(firstAcked) })
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	err := runDownload(t, firstSrv.URL, map[uint64]tx.ManifestProgress{})
	firstSrv.Close()
	if err == nil {
		t.Fatal("expected first download to fail after the first persisted split window")
	}
	firstAckMu.Lock()
	gotFirstAckTokens := append([]string(nil), firstAckTokens...)
	firstAckMu.Unlock()
	if len(gotFirstAckTokens) != 1 || !strings.HasPrefix(gotFirstAckTokens[0], "5@") {
		t.Fatalf("expected one ACK at byte 5 before interruption, got %v (err=%v)", gotFirstAckTokens, err)
	}
	state, err := loadProgressState(progressPath)
	if err != nil {
		t.Fatalf("load progress after interruption: %v", err)
	}
	if got := state[1].AckBytes; got != 5 {
		t.Fatalf("expected persisted resume offset 5, got %d", got)
	}
	partial, err := os.ReadFile(destPath)
	if err != nil {
		t.Fatalf("read partial output: %v", err)
	}
	if string(partial) != "abcde" {
		t.Fatalf("unexpected partial output: %q", partial)
	}

	var resumedOffsetsMu sync.Mutex
	var resumedOffsets []int64
	secondSrv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbSEND:
			target := req.Params[len(req.Params)-1]
			offset, err := parseOptionalInt64(target["offset"])
			if err != nil {
				return fmt.Errorf("parse offset: %w", err)
			}
			resumedOffsetsMu.Lock()
			resumedOffsets = append(resumedOffsets, offset)
			resumedOffsetsMu.Unlock()
			if offset == 0 {
				return fmt.Errorf("resume re-requested already persisted bytes")
			}
			size, err := parseOptionalInt64(target["size"])
			if err != nil {
				return fmt.Errorf("parse size: %w", err)
			}
			_, err = io.WriteString(out, buildCLIFrame(1, payload[offset:offset+size], offset)+"OK\r\n")
			return err
		case intftcp.VerbACK:
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer secondSrv.Close()
	err = runDownload(t, secondSrv.URL, state)
	if err != nil {
		t.Fatalf("resume download failed: %v", err)
	}
	resumedOffsetsMu.Lock()
	resumedOffsets = append([]int64(nil), resumedOffsets...)
	resumedOffsetsMu.Unlock()
	sort.Slice(resumedOffsets, func(i, j int) bool { return resumedOffsets[i] < resumedOffsets[j] })
	if got, want := fmt.Sprint(resumedOffsets), "[5 10]"; got != want {
		t.Fatalf("unexpected resumed SEND offsets: got=%s want=%s", got, want)
	}
	complete, err := os.ReadFile(destPath)
	if err != nil {
		t.Fatalf("read resumed output: %v", err)
	}
	if string(complete) != string(payload) {
		t.Fatalf("unexpected resumed output: %q", complete)
	}
}

func TestRunCLIStartPrintsResumeProgress(t *testing.T) {
	tmp := t.TempDir()
	manifestRaw := strings.Join([]string{
		"FM/1 txstartresume mode=fast link-mbps=700 concurrency=1",
		"D0 0 0:100 0755 0:7:/remote",
		"F1 10 0:100 0644 0:5:a.txt",
		"",
	}, "\n")
	targetDir := setupTxState(t, tmp, manifestRaw, "1 5 0\n")
	stagingDir := filepath.Join(tmp, ".tx", "dst", "remote")
	if err := os.MkdirAll(stagingDir, 0o755); err != nil {
		t.Fatalf("mkdir staging: %v", err)
	}
	if err := os.WriteFile(filepath.Join(stagingDir, "a.txt"), []byte("hello"), 0o644); err != nil {
		t.Fatalf("write partial staging file: %v", err)
	}

	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbSEND:
			target := req.Params[len(req.Params)-1]
			if got := target["offset"]; got != "5" {
				return fmt.Errorf("expected resume offset 5, got %q", got)
			}
			if got := target["size"]; got != "5" {
				return fmt.Errorf("expected resume size 5, got %q", got)
			}
			_, err := io.WriteString(out, buildCLIFrame(1, []byte("world"), 5)+"OK\r\n")
			return err
		case intftcp.VerbACK:
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	code := runStartCLI(srv.URL, []string{"--progress=false", "--skip-fsync", "--concurrency", "1", "--ack-every", "1KiB", targetDir}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("start resume: expected 0, got %d\nstdout=%s\nstderr=%s", code, stdout.String(), stderr.String())
	}
	errText := stderr.String()
	if !strings.Contains(errText, "copy-resume: resuming 1 file(s), 5 B/10 B already copied") ||
		!strings.Contains(errText, "copy-resume:   id=1 done=5 B/10 B (50.0%)") ||
		strings.Contains(errText, "copy-resume: skipping") ||
		strings.Contains(errText, "path=a.txt") {
		t.Fatalf("missing resume progress output: %s", errText)
	}
	got, err := os.ReadFile(filepath.Join(targetDir, "a.txt"))
	if err != nil {
		t.Fatalf("read resumed file: %v", err)
	}
	if string(got) != "helloworld" {
		t.Fatalf("unexpected resumed file contents: %q", got)
	}
}

func TestRunCLIStartPrintsSkippedResumeProgress(t *testing.T) {
	tmp := t.TempDir()
	manifestRaw := strings.Join([]string{
		"FM/1 txstartskipresume mode=fast link-mbps=700 concurrency=1",
		"D0 0 0:100 0755 0:7:/remote",
		"F1 5 0:100 0644 0:5:a.txt",
		"F2 10 0:101 0644 0:5:b.txt",
		"",
	}, "\n")
	targetDir := setupTxState(t, tmp, manifestRaw, "1 5 1\n2 5 0\n")
	stagingDir := filepath.Join(tmp, ".tx", "dst", "remote")
	if err := os.MkdirAll(stagingDir, 0o755); err != nil {
		t.Fatalf("mkdir staging: %v", err)
	}
	if err := os.WriteFile(filepath.Join(stagingDir, "a.txt"), []byte("hello"), 0o644); err != nil {
		t.Fatalf("write complete staging file: %v", err)
	}
	if err := os.WriteFile(filepath.Join(stagingDir, "b.txt"), []byte("hello"), 0o644); err != nil {
		t.Fatalf("write partial staging file: %v", err)
	}

	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbSEND:
			target := req.Params[len(req.Params)-1]
			if got := target["fid"]; got != "2" {
				return fmt.Errorf("expected SEND for fid=2 only, got %q", got)
			}
			if got := target["offset"]; got != "5" {
				return fmt.Errorf("expected resume offset 5, got %q", got)
			}
			_, err := io.WriteString(out, buildCLIFrame(2, []byte("world"), 5)+"OK\r\n")
			return err
		case intftcp.VerbACK:
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	code := runStartCLI(srv.URL, []string{"--progress=false", "--skip-fsync", "--concurrency", "1", "--ack-every", "1KiB", targetDir}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("start skip resume: expected 0, got %d\nstdout=%s\nstderr=%s", code, stdout.String(), stderr.String())
	}
	errText := stderr.String()
	if !strings.Contains(errText, "copy-resume: skipping 1 file(s), 5 B already copied") ||
		!strings.Contains(errText, "copy-resume: resuming 1 file(s), 5 B/10 B already copied") ||
		!strings.Contains(errText, "copy-resume:   id=2 done=5 B/10 B (50.0%)") {
		t.Fatalf("missing skip/resume progress output: %s", errText)
	}
}

func TestRunCLIStartUsesManifestConcurrencyDefault(t *testing.T) {
	tmp := t.TempDir()
	manifestRaw := strings.Join([]string{
		"FM/1 txstartdefault mode=fast link-mbps=1200 concurrency=5",
		"D0 0 0:100 0755 0:7:/remote",
		"F1 5 0:100 0644 0:5:a.txt",
		"",
	}, "\n")
	targetDir := setupTxState(t, tmp, manifestRaw, "")

	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbSEND:
			if got := req.Params[1]["mode"]; got != tx.LoadStrategyFast {
				return fmt.Errorf("expected SEND mode=%s, got %q", tx.LoadStrategyFast, got)
			}
			if _, err := io.WriteString(out, buildCLIFrame(1, []byte("hello"), 0)); err != nil {
				return err
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbACK:
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	code := runStartCLI(srv.URL, []string{"--ack-every", "1KiB", targetDir}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("start: expected 0, got %d stderr=%s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "sync-conn-fallbacks=") {
		t.Fatalf("expected sync fallback count in start summary, got %q", stdout.String())
	}
	out := stderr.String()
	if !strings.Contains(out, "mode: [fast]") ||
		!strings.Contains(out, "concurrency: 5") ||
		!strings.Contains(out, "    window: ") ||
		!strings.Contains(out, "    batch-per-window: ") ||
		!strings.Contains(out, "server: 24 cpu, 1 io-depth") {
		t.Fatalf("missing default start plan output: %s", out)
	}
}

func TestRunCLIStartDiscardSkipsTargetMutationAndLocalManifest(t *testing.T) {
	tmp := t.TempDir()
	manifestRaw := strings.Join([]string{
		"FM/1 txdiscard mode=fast link-mbps=700 concurrency=1",
		"D0 0 0:100 0755 0:7:/remote",
		"F1 5 0:100 0644 0:5:a.txt",
		"",
	}, "\n")
	targetDir := setupTxState(t, tmp, manifestRaw, "")
	if err := os.MkdirAll(targetDir, 0o755); err != nil {
		t.Fatalf("mkdir target: %v", err)
	}
	keepPath := filepath.Join(targetDir, "keep.txt")
	if err := os.WriteFile(keepPath, []byte("keep"), 0o644); err != nil {
		t.Fatalf("write keep file: %v", err)
	}
	var sawAck atomic.Bool

	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbSEND:
			if _, err := io.WriteString(out, buildCLIFrame(1, []byte("hello"), 0)); err != nil {
				return err
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbACK:
			sawAck.Store(true)
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return nil
		}
	})
	defer srv.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	code := runStartCLI(srv.URL, []string{"--discard", "--progress=false", "--ack-every", "1KiB", targetDir}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("start --discard: expected 0, got %d stderr=%s", code, stderr.String())
	}
	if !sawAck.Load() {
		t.Fatalf("expected ACK request")
	}
	gotKeep, err := os.ReadFile(keepPath)
	if err != nil {
		t.Fatalf("read keep file: %v", err)
	}
	if string(gotKeep) != "keep" {
		t.Fatalf("unexpected keep file contents: %q", gotKeep)
	}
	if _, err := os.Stat(filepath.Join(targetDir, "a.txt")); !os.IsNotExist(err) {
		t.Fatalf("expected discarded output to be absent, stat err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(tmp, ".tx", "dst", "manifest.zst")); !os.IsNotExist(err) {
		t.Fatalf("expected local manifest to be absent, stat err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(tmp, ".tx", "dst", "manifest.progress")); !os.IsNotExist(err) {
		t.Fatalf("expected progress state to be removed, stat err=%v", err)
	}
}

func TestRunCLIStartDiscardSkipsCompletedMetadataRefresh(t *testing.T) {
	tmp := t.TempDir()
	manifestRaw := strings.Join([]string{
		"FM/1 txdiscardrefresh mode=fast link-mbps=700 concurrency=1",
		"D0 0 0:100 0755 0:7:/remote",
		"F1 5 0:100 0644 0:5:a.txt",
		"",
	}, "\n")
	targetDir := setupTxState(t, tmp, manifestRaw, "1 5 0\n")

	srv := newUnexpectedVerbFTCPTestServer(t)
	defer srv.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	code := runStartCLI(srv.URL, []string{
		"--discard",
		"--progress=false",
		"--ack-every", "1KiB",
		targetDir,
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("start --discard completed refresh: expected 0, got %d stderr=%s", code, stderr.String())
	}
	if _, err := os.Stat(filepath.Join(tmp, ".tx", "dst", "manifest.progress")); !os.IsNotExist(err) {
		t.Fatalf("expected progress state to be removed, stat err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(targetDir, "a.txt")); !os.IsNotExist(err) {
		t.Fatalf("expected discarded output to be absent, stat err=%v", err)
	}
}

func TestRunCLIStartDirectoryOnlyDoesNotTransfer(t *testing.T) {
	t.Run("write", func(t *testing.T) {
		tmp := t.TempDir()
		manifestRaw := buildTestManifestRaw("txdironly", []string{
			buildTestDirManifestEntry(1, 100, 0o750, "sub"),
		})
		targetDir := setupTxState(t, tmp, manifestRaw, "")

		rootFID := strconv.FormatUint(tx.RootFileID, 10)
		srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
			switch req.Verb {
			case intftcp.VerbSEND:
				for _, p := range req.Params[1:] {
					switch p["fid"] {
					case rootFID:
						if err := writeCLIMetadataFrame(out, tx.RootFileID, 200, "0755"); err != nil {
							return err
						}
					case "1":
						if err := writeCLIMetadataFrame(out, 1, 100, "0750"); err != nil {
							return err
						}
					default:
						return fmt.Errorf("unexpected SEND fid: %q", p["fid"])
					}
				}
				_, err := io.WriteString(out, "OK\r\n")
				return err
			default:
				return fmt.Errorf("unexpected verb: %v", req.Verb)
			}
		})
		defer srv.Close()

		var stdout bytes.Buffer
		var stderr bytes.Buffer
		code := runStartCLI(srv.URL, []string{"--progress=false", targetDir}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("start directory-only: expected 0, got %d stderr=%s", code, stderr.String())
		}

		subPath := filepath.Join(targetDir, "sub")
		info, err := os.Stat(subPath)
		if err != nil {
			t.Fatalf("stat sub: %v", err)
		}
		if !info.IsDir() {
			t.Fatalf("sub should be a directory")
		}
		if perm := info.Mode().Perm(); perm != 0o750 {
			t.Fatalf("sub mode: got %o, want 0750", perm)
		}
	})

	t.Run("discard", func(t *testing.T) {
		tmp := t.TempDir()
		manifestRaw := buildTestManifestRaw("txdironlydiscard", []string{
			buildTestDirManifestEntry(1, 100, 0o750, "sub"),
		})
		targetDir := setupTxState(t, tmp, manifestRaw, "")

		srv := newUnexpectedVerbFTCPTestServer(t)
		defer srv.Close()

		var stdout bytes.Buffer
		var stderr bytes.Buffer
		code := runStartCLI(srv.URL, []string{"--discard", "--progress=false", targetDir}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("start directory-only discard: expected 0, got %d stderr=%s", code, stderr.String())
		}
		if _, err := os.Stat(filepath.Join(targetDir, "sub")); !os.IsNotExist(err) {
			t.Fatalf("expected discard mode to skip directory creation, stat err=%v", err)
		}
	})
}

func TestRunCLIStartHardlinkDedup(t *testing.T) {
	tmp := t.TempDir()
	// F1: regular file "a.txt" (5 bytes), H2: hardlink "b.txt" → file id 1
	// H entry: mtime field carries target file ID (1), size=0
	manifestRaw := strings.Join([]string{
		"FM/1 txhl mode=fast link-mbps=700 concurrency=1",
		"D0 0 0:100 0755 0:7:/remote",
		"F1 5 0:100 0644 0:5:a.txt",
		"H2 0 0:1 0644 0:5:b.txt",
		"",
	}, "\n")
	targetDir := setupTxState(t, tmp, manifestRaw, "")

	var sentFIDs []string
	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbSEND:
			for _, p := range req.Params[1:] {
				sentFIDs = append(sentFIDs, p["fid"])
				switch p["fid"] {
				case "1":
					if _, err := io.WriteString(out, buildCLIFrame(1, []byte("hello"), 0)); err != nil {
						return err
					}
				default:
					return fmt.Errorf("unexpected SEND fid: %q (hardlink should not be sent)", p["fid"])
				}
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbACK:
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	code := runStartCLI(srv.URL, []string{"--concurrency", "1", "--ack-every", "1KiB", targetDir}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("start: expected 0, got %d\nstdout=%s\nstderr=%s", code, stdout.String(), stderr.String())
	}

	// Only file 1 should have been sent — not the hardlink.
	if len(sentFIDs) != 1 || sentFIDs[0] != "1" {
		t.Fatalf("expected SEND for fid=1 only, got %v", sentFIDs)
	}

	// Both files should exist.
	aPath := filepath.Join(targetDir, "a.txt")
	bPath := filepath.Join(targetDir, "b.txt")
	aInfo, err := os.Stat(aPath)
	if err != nil {
		t.Fatalf("stat a.txt: %v", err)
	}
	bInfo, err := os.Stat(bPath)
	if err != nil {
		t.Fatalf("stat b.txt: %v", err)
	}

	// Both should have the same content.
	aData, _ := os.ReadFile(aPath)
	bData, _ := os.ReadFile(bPath)
	if string(aData) != "hello" || string(bData) != "hello" {
		t.Fatalf("content mismatch: a=%q b=%q", aData, bData)
	}

	// They should share the same inode (hardlinked).
	aSys := aInfo.Sys().(*syscall.Stat_t)
	bSys := bInfo.Sys().(*syscall.Stat_t)
	if aSys.Ino != bSys.Ino {
		t.Errorf("expected hardlink (same inode), a.ino=%d b.ino=%d", aSys.Ino, bSys.Ino)
	}
}

func TestRunCLIStartSymlinks(t *testing.T) {
	tmp := t.TempDir()
	// F1: regular file "a.txt" (5 bytes), S2: symlink "link.txt" → "a.txt"
	manifestRaw := strings.Join([]string{
		"FM/1 txsym mode=fast link-mbps=700 concurrency=1",
		"D0 0 0:100 0755 0:7:/remote",
		"F1 5 0:100 0644 0:5:a.txt",
		"S2 0 0:100 0777 0:8:link.txt 5:a.txt",
		"",
	}, "\n")
	targetDir := setupTxState(t, tmp, manifestRaw, "")

	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbSEND:
			for _, p := range req.Params[1:] {
				switch p["fid"] {
				case "1":
					if _, err := io.WriteString(out, buildCLIFrame(1, []byte("hello"), 0)); err != nil {
						return err
					}
				default:
					return fmt.Errorf("unexpected SEND fid: %q (symlink should not be sent)", p["fid"])
				}
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbACK:
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	code := runStartCLI(srv.URL, []string{"--concurrency", "1", "--ack-every", "1KiB", targetDir}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("start: expected 0, got %d\nstdout=%s\nstderr=%s", code, stdout.String(), stderr.String())
	}

	// a.txt should exist as a regular file.
	aPath := filepath.Join(targetDir, "a.txt")
	if _, err := os.Stat(aPath); err != nil {
		t.Fatalf("stat a.txt: %v", err)
	}

	// link.txt should be a symlink pointing to "a.txt".
	linkPath := filepath.Join(targetDir, "link.txt")
	target, err := os.Readlink(linkPath)
	if err != nil {
		t.Fatalf("readlink link.txt: %v", err)
	}
	if target != "a.txt" {
		t.Errorf("symlink target: got %q, want %q", target, "a.txt")
	}
}

func TestRunCLIStartDirectories(t *testing.T) {
	tmp := t.TempDir()
	// D1: directory "sub" with mode 0750, F2: file "sub/a.txt" (5 bytes)
	// Path front-coding: prev="sub", "3:6:/a.txt" → prefix 3 chars of "sub" + "/a.txt" = "sub/a.txt"
	manifestRaw := strings.Join([]string{
		"FM/1 txdir mode=fast link-mbps=700 concurrency=1",
		"D0 0 0:100 0755 0:7:/remote",
		"D1 0 0:100 0750 0:3:sub",
		"F2 5 1:00 0644 3:6:/a.txt",
		"",
	}, "\n")
	targetDir := setupTxState(t, tmp, manifestRaw, "")
	rootFID := strconv.FormatUint(tx.RootFileID, 10)
	rootMeta := testOwnershipMetadata(0, 200, "0755")
	dirMeta := testOwnershipMetadata(0, 100, "1750")

	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbSEND:
			for _, p := range req.Params[1:] {
				switch p["fid"] {
				case "2":
					if _, err := io.WriteString(out, buildCLIFrame(2, []byte("hello"), 0)); err != nil {
						return err
					}
				case rootFID:
					if _, err := io.WriteString(out, buildCLIFrameWithMetadata(tx.RootFileID, nil, 0, rootMeta)); err != nil {
						return err
					}
				case "1":
					if _, err := io.WriteString(out, buildCLIFrameWithMetadata(1, nil, 0, dirMeta)); err != nil {
						return err
					}
				default:
					return fmt.Errorf("unexpected SEND fid: %q", p["fid"])
				}
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbACK:
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	code := runStartCLI(srv.URL, []string{"--concurrency", "1", "--ack-every", "1KiB", targetDir}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("start: expected 0, got %d\nstdout=%s\nstderr=%s", code, stdout.String(), stderr.String())
	}

	// sub/ should exist with mode 0750.
	subPath := filepath.Join(targetDir, "sub")
	info, err := os.Stat(subPath)
	if err != nil {
		t.Fatalf("stat sub: %v", err)
	}
	if !info.IsDir() {
		t.Fatalf("sub should be a directory")
	}
	if mode := info.Mode() & (os.ModePerm | os.ModeSetuid | os.ModeSetgid | os.ModeSticky); mode != os.ModeSticky|0o750 {
		t.Errorf("sub mode: got %o, want 1750", mode)
	}
	if info.ModTime().UnixNano() != dirMeta.MtimeNS {
		t.Errorf("sub mtime: got %d, want %d", info.ModTime().UnixNano(), dirMeta.MtimeNS)
	}

	// sub/a.txt should exist.
	if _, err := os.Stat(filepath.Join(subPath, "a.txt")); err != nil {
		t.Fatalf("stat sub/a.txt: %v", err)
	}
}

func TestRunCLIStartMixedManifestTypes(t *testing.T) {
	tmp := t.TempDir()
	payload := []byte("hello")
	manifestRaw := buildTestManifestRaw("txmixed-start", []string{
		buildTestDirManifestEntry(1, 100, 0o750, "sub"),
		buildTestManifestEntry(2, int64(len(payload)), 100, 0o644, "sub/a.txt"),
		buildTestHardlinkManifestEntry(3, 2, 0o644, "sub/b.txt"),
		buildTestSymlinkManifestEntry(4, 100, 0o777, "sub/link.txt", "a.txt"),
	})
	targetDir := setupTxState(t, tmp, manifestRaw, "")
	meta := testOwnershipMetadata(int64(len(payload)), 100, "0644")
	rootFID := strconv.FormatUint(tx.RootFileID, 10)
	rootMeta := testOwnershipMetadata(0, 300, "0755")
	dirMeta := testOwnershipMetadata(0, 200, "0750")

	var sentFIDs []string
	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbSEND:
			for _, p := range req.Params[1:] {
				sentFIDs = append(sentFIDs, p["fid"])
				switch p["fid"] {
				case "2":
					if _, err := io.WriteString(out, buildCLIFrameWithMetadata(2, payload, 0, meta)); err != nil {
						return err
					}
				case rootFID:
					if _, err := io.WriteString(out, buildCLIFrameWithMetadata(tx.RootFileID, nil, 0, rootMeta)); err != nil {
						return err
					}
				case "1":
					if _, err := io.WriteString(out, buildCLIFrameWithMetadata(1, nil, 0, dirMeta)); err != nil {
						return err
					}
				default:
					return fmt.Errorf("unexpected SEND fid: %q", p["fid"])
				}
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbACK:
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	code := runStartCLI(srv.URL, []string{"--concurrency", "1", "--ack-every", "1KiB", targetDir}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("start mixed types: expected 0, got %d\nstdout=%s\nstderr=%s", code, stdout.String(), stderr.String())
	}
	if !slices.Contains(sentFIDs, "1") || !slices.Contains(sentFIDs, "0") || !slices.Contains(sentFIDs, rootFID) {
		t.Fatalf("expected SENDs for file, dir, and root metadata, got %v", sentFIDs)
	}

	subPath := filepath.Join(targetDir, "sub")
	info, err := os.Stat(subPath)
	if err != nil {
		t.Fatalf("stat sub: %v", err)
	}
	if !info.IsDir() {
		t.Fatalf("sub should be a directory")
	}
	if perm := info.Mode().Perm(); perm != 0o750 {
		t.Fatalf("sub mode: got %o, want 0750", perm)
	}
	if info.ModTime().UnixNano() != dirMeta.MtimeNS {
		t.Fatalf("sub mtime: got %d, want %d", info.ModTime().UnixNano(), dirMeta.MtimeNS)
	}

	aPath := filepath.Join(subPath, "a.txt")
	bPath := filepath.Join(subPath, "b.txt")
	linkPath := filepath.Join(subPath, "link.txt")
	aData, err := os.ReadFile(aPath)
	if err != nil {
		t.Fatalf("read a.txt: %v", err)
	}
	if string(aData) != string(payload) {
		t.Fatalf("unexpected a.txt contents: %q", aData)
	}
	bData, err := os.ReadFile(bPath)
	if err != nil {
		t.Fatalf("read b.txt: %v", err)
	}
	if string(bData) != string(payload) {
		t.Fatalf("unexpected b.txt contents: %q", bData)
	}
	aInfo, err := os.Stat(aPath)
	if err != nil {
		t.Fatalf("stat a.txt: %v", err)
	}
	bInfo, err := os.Stat(bPath)
	if err != nil {
		t.Fatalf("stat b.txt: %v", err)
	}
	aStat := aInfo.Sys().(*syscall.Stat_t)
	bStat := bInfo.Sys().(*syscall.Stat_t)
	if aStat.Ino != bStat.Ino {
		t.Fatalf("expected hardlink inode match, got %d vs %d", aStat.Ino, bStat.Ino)
	}
	target, err := os.Readlink(linkPath)
	if err != nil {
		t.Fatalf("readlink link.txt: %v", err)
	}
	if target != "a.txt" {
		t.Fatalf("symlink target: got %q, want %q", target, "a.txt")
	}
}

func TestStartTransferProbeReporterIncludesTransferTelemetry(t *testing.T) {
	oldInterval := transferProbeRefreshInterval
	transferProbeRefreshInterval = 5 * time.Millisecond
	defer func() { transferProbeRefreshInterval = oldInterval }()

	var probeCount atomic.Int64
	var firstTransferID atomic.Value
	var firstObserved atomic.Int64

	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		if req.Verb != intftcp.VerbPROBE {
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
		probeCount.Add(1)
		firstTransferID.CompareAndSwap(nil, req.Params[0]["txferid"])
		if probeCount.Load() == 1 {
			obs, _ := strconv.ParseInt(strings.TrimSpace(req.Params[0]["obs-link-mbps"]), 10, 64)
			firstObserved.Store(obs)
		}
		cts0 := req.Params[0]["cts0"]
		n, err := strconv.Atoi(req.Params[0]["probe-bytes"])
		if err != nil {
			return err
		}
		if _, err := io.WriteString(out, fmt.Sprintf("PROBE cpu=24 io-depth=8 cts0=%s sts0=10 sts1=11 probe-bytes=%d wmem=4096 gentle-cpu-pct=25 gentle-bw-pct=25\n", cts0, n)); err != nil {
			return err
		}
		if n > 0 {
			if _, err := out.Write(make([]byte, n)); err != nil {
				return err
			}
		}
		_, err = io.WriteString(out, "OK\r\n")
		return err
	})
	defer srv.Close()

	client := tx.NewClient(srv.URL)
	defer client.Close()
	ctx, cancel := context.WithCancel(context.Background())
	pr := startTransferProbeReporter(ctx, client, "txprobe", tx.LoadStrategyFast, 1024, 700)
	defer pr.stop()
	defer cancel()

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if probeCount.Load() > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if probeCount.Load() == 0 {
		t.Fatalf("expected at least one probe refresh")
	}
	gotTxferID, _ := firstTransferID.Load().(string)
	if gotTxferID != "txprobe" {
		t.Fatalf("unexpected transfer id: %q", gotTxferID)
	}
	if firstObserved.Load() != 700 {
		t.Fatalf("unexpected initial observed link mbps: %d", firstObserved.Load())
	}
	if got := pr.linkMbps.Load(); got <= 0 {
		t.Fatalf("expected probe reporter to retain link mbps, got %d", got)
	}
	if got := pr.lastProbeUnixS.Load(); got <= 0 {
		t.Fatalf("expected probe reporter to retain last probe timestamp, got %d", got)
	}
}

func TestFormatProbeRateSuffixUsesServerLimiter(t *testing.T) {
	now := time.Unix(200, 0)
	var probe probeReporter
	probe.limiterBps.Store(100 * 1024 * 1024)
	probe.linkMbps.Store(9000)
	probe.lastProbeUnixS.Store(now.Add(-2 * time.Second).Unix())

	got := formatProbeRateSuffix(now, 25*1024*1024, &probe)
	if got != " (25% of limit=100.00 MiB/s @  2s)" {
		t.Fatalf("unexpected limiter suffix: %q", got)
	}
}

func TestFormatProbeRateSuffixFallsBackToLinkBandwidth(t *testing.T) {
	now := time.Unix(300, 0)
	var probe probeReporter
	probe.linkMbps.Store(800)
	probe.lastProbeUnixS.Store(now.Add(-10 * time.Second).Unix())

	got := formatProbeRateSuffix(now, 50*1_000_000, &probe)
	if got != " (50% of link=95.37 MiB/s @ 10s)" {
		t.Fatalf("unexpected link suffix: %q", got)
	}
}

func TestFormatProbeRateSuffixClampsLinkFallbackTo100Pct(t *testing.T) {
	now := time.Unix(320, 0)
	var probe probeReporter
	probe.linkMbps.Store(800)
	probe.lastProbeUnixS.Store(now.Add(-3 * time.Second).Unix())

	got := formatProbeRateSuffix(now, 400*1_000_000, &probe)
	if got != " (100% of link=95.37 MiB/s @  3s)" {
		t.Fatalf("unexpected clamped link suffix: %q", got)
	}
}

func TestFormatStartBatchCause(t *testing.T) {
	const mib = int64(1 << 20)
	tests := []struct {
		name string
		plan tx.BatchSizePlan
		want string
	}{
		{
			name: "window",
			plan: tx.BatchSizePlan{
				BatchMaxBytes:  32 * mib,
				ConcBatchBytes: 32 * mib,
				FloorBytes:     16 * mib,
			},
			want: "window",
		},
		{
			name: "bw-probe",
			plan: tx.BatchSizePlan{
				BatchMaxBytes:  4 * mib,
				ConcBatchBytes: 32 * mib,
				BwCeilBytes:    4 * mib,
				FloorBytes:     1 * mib,
			},
			want: "bw-probe",
		},
		{
			name: "bw-probe raised to socket size",
			plan: tx.BatchSizePlan{
				BatchMaxBytes:  16 * mib,
				ConcBatchBytes: 32 * mib,
				BwCeilBytes:    4 * mib,
				FloorBytes:     16 * mib,
			},
			want: "bw-probe, raised to socket size",
		},
		{
			name: "floor",
			plan: tx.BatchSizePlan{
				BatchMaxBytes:  16 * mib,
				ConcBatchBytes: 8 * mib,
				FloorBytes:     16 * mib,
			},
			want: "floor",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := formatStartBatchCause(tt.plan); got != tt.want {
				t.Fatalf("formatStartBatchCause() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestFormatStartBatchWindowLine(t *testing.T) {
	const mib = int64(1 << 20)
	got := formatStartBatchWindowLine(512*mib, tx.BatchSizePlan{
		PerFileWorkers: 24,
		ConcBatchBytes: 32 * mib,
	})
	want := "    window: 512.00 MiB / 24 per-file-workers = 32.00 MiB"
	if got != want {
		t.Fatalf("formatStartBatchWindowLine() = %q, want %q", got, want)
	}
}

func TestFormatStartBatchProbeLine(t *testing.T) {
	const mib = int64(1 << 20)

	t.Run("active", func(t *testing.T) {
		got := formatStartBatchProbeLine(1001, 96, tx.BatchSizePlan{
			ConcBatchBytes: 32 * mib,
			BwCeilBytes:    4 * mib,
		})
		want := "    bw-probe: 1001 MiB/s / 96 conc / 2 = 4.00 MiB"
		if got != want {
			t.Fatalf("formatStartBatchProbeLine() = %q, want %q", got, want)
		}
	})

	t.Run("inactive", func(t *testing.T) {
		got := formatStartBatchProbeLine(1001, 96, tx.BatchSizePlan{
			ConcBatchBytes: 32 * mib,
			BwCeilBytes:    32 * mib,
		})
		if got != "" {
			t.Fatalf("expected inactive bw-probe line to be hidden, got %q", got)
		}
	})
}

func TestFixedWidthHumanDurationKeepsShortDurationsAligned(t *testing.T) {
	short := fixedWidthHumanDuration(2 * time.Second)
	longer := fixedWidthHumanDuration(10 * time.Second)
	minute := fixedWidthHumanDuration(62 * time.Second)

	if short != "  2s" {
		t.Fatalf("unexpected short duration: %q", short)
	}
	if longer != " 10s" {
		t.Fatalf("unexpected longer duration: %q", longer)
	}
	if minute != "1m2s" {
		t.Fatalf("unexpected minute duration: %q", minute)
	}
	if len(short) != len(longer) || len(longer) != len(minute) {
		t.Fatalf("expected fixed-width durations, got lens %d %d %d", len(short), len(longer), len(minute))
	}
}

func TestFixedWidthETAKeepsDurationsAligned(t *testing.T) {
	short := fixedWidthETA(57 * time.Second)
	minute := fixedWidthETA(74 * time.Second)

	if short != "  57s" {
		t.Fatalf("unexpected short eta: %q", short)
	}
	if minute != " 1.2m" {
		t.Fatalf("unexpected minute eta: %q", minute)
	}
	if len(short) != 5 || len(minute) != 5 {
		t.Fatalf("expected 5-char eta fields, got %d and %d", len(short), len(minute))
	}
}

func TestFixedWidthETANA(t *testing.T) {
	if got := fixedWidthETANA(); got != "  n/a" {
		t.Fatalf("unexpected n/a eta: %q", got)
	}
	if len(fixedWidthETANA()) != 5 {
		t.Fatalf("expected 5-char n/a eta field, got %d", len(fixedWidthETANA()))
	}
}

func TestFormatCacheProgressLine(t *testing.T) {
	pageSize := int64(pagecache.PageSize())
	memField := func(pages int64) string {
		return encoding.HumanBytesFixedWidth(pages*pageSize, cacheProgressBytesWidth)
	}
	naBytes := fmt.Sprintf("%*s", cacheProgressBytesWidth, "n/a")
	naDur := fmt.Sprintf("%*s", cacheProgressDurationWidth, "n/a")

	for _, tc := range []struct {
		name  string
		tag   string
		state cacheProgressState
		want  string
	}{
		{
			name: "both-budgets-periodic",
			tag:  "cache-progress:",
			state: cacheProgressState{
				filesTouched: 10, totalFiles: 100,
				bytesTouched: 1 * 1024 * 1024, totalBytes: 10 * 1024 * 1024,
				pagesTouched: 1000, pageBudget: 10000,
				elapsed: 5 * time.Second, timeBudget: 30 * time.Second,
			},
			want: fmt.Sprintf(
				"cache-progress:[    10/   100]( 10.0%%) [  1.00 MiB/ 10.00 MiB]( 10.0%%) budget[   5s/  30s][%s/%s]",
				memField(1000), memField(10000),
			),
		},
		{
			name: "no-budgets-final-ok",
			tag:  "cache-touch:[ok]",
			state: cacheProgressState{
				filesTouched: 5, totalFiles: 5,
				bytesTouched: 0, totalBytes: 0,
				pagesTouched: 200, pageBudget: 0,
				elapsed: 2 * time.Second, timeBudget: 0,
			},
			want: fmt.Sprintf(
				"cache-touch:[ok][     5/     5](100.0%%) [       0 B/       0 B](  0.0%%) budget[   2s/%s][%s/%s]",
				naDur, memField(200), naBytes,
			),
		},
		{
			name: "page-budget-only-partial",
			tag:  "cache-touch:[partial-ok]",
			state: cacheProgressState{
				filesTouched: 50, totalFiles: 100,
				bytesTouched: 5 * 1024 * 1024, totalBytes: 10 * 1024 * 1024,
				pagesTouched: 7500, pageBudget: 10000,
				elapsed: 30 * time.Second, timeBudget: 0,
			},
			want: fmt.Sprintf(
				"cache-touch:[partial-ok][    50/   100]( 50.0%%) [  5.00 MiB/ 10.00 MiB]( 50.0%%) budget[  30s/%s][%s/%s]",
				naDur, memField(7500), memField(10000),
			),
		},
		{
			name: "time-budget-only",
			tag:  "cache-progress:",
			state: cacheProgressState{
				filesTouched: 1, totalFiles: 10,
				bytesTouched: 512, totalBytes: 5120,
				pagesTouched: 4, pageBudget: -1,
				elapsed: 10 * time.Second, timeBudget: 60 * time.Second,
			},
			want: fmt.Sprintf(
				"cache-progress:[     1/    10]( 10.0%%) [     512 B/  5.00 KiB]( 10.0%%) budget[  10s/ 1.0m][%s/%s]",
				memField(4), naBytes,
			),
		},
		{
			name: "overrun-clamped",
			tag:  "cache-touch:[partial-ok]",
			state: cacheProgressState{
				filesTouched: 100, totalFiles: 100,
				bytesTouched: 10 * 1024 * 1024, totalBytes: 10 * 1024 * 1024,
				pagesTouched: 12000, pageBudget: 10000,
				elapsed: 35 * time.Second, timeBudget: 30 * time.Second,
			},
			want: fmt.Sprintf(
				"cache-touch:[partial-ok][   100/   100](100.0%%) [ 10.00 MiB/ 10.00 MiB](100.0%%) budget[  35s/  30s][%s/%s]",
				memField(12000), memField(10000),
			),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := formatCacheProgressLine(tc.tag, tc.state)
			if got != tc.want {
				t.Fatalf("formatCacheProgressLine\n  got:  %q\n  want: %q", got, tc.want)
			}
		})
	}
}

func TestFormatCacheVerifyLine(t *testing.T) {
	pageSize := int64(pagecache.PageSize())
	memField := func(pages int64) string {
		return encoding.HumanBytesFixedWidth(pages*pageSize, cacheProgressBytesWidth)
	}
	for _, tc := range []struct {
		name  string
		probe pagecache.ChunkProbeResult
		want  string
	}{
		{
			name: "full-honor",
			probe: pagecache.ChunkProbeResult{
				SampledChunks: 25600, PlannedChunks: 25600,
				ExpectedPages: 4_200_000, HonoredPages: 4_200_000,
			},
			want: fmt.Sprintf(
				"cache-verify:[ok][ 25600/ 25600 chunks](100.0%% honored) [%s/%s]",
				memField(4_200_000), memField(4_200_000),
			),
		},
		{
			name: "partial-honor",
			probe: pagecache.ChunkProbeResult{
				SampledChunks: 25600, PlannedChunks: 25600,
				ExpectedPages: 4_200_000, HonoredPages: 3_100_000,
			},
			want: fmt.Sprintf(
				"cache-verify:[ok][ 25600/ 25600 chunks]( 73.8%% honored) [%s/%s]",
				memField(3_100_000), memField(4_200_000),
			),
		},
		{
			name: "partial-budget-expired",
			probe: pagecache.ChunkProbeResult{
				SampledChunks: 12345, PlannedChunks: 25600,
				ExpectedPages: 2_200_000, HonoredPages: 1_500_000,
				Partial: true,
			},
			want: fmt.Sprintf(
				"cache-verify:[partial-ok][ 12345/ 25600 chunks]( 68.2%% honored) [%s/%s]",
				memField(1_500_000), memField(2_200_000),
			),
		},
		{
			name: "zero-expected",
			probe: pagecache.ChunkProbeResult{
				SampledChunks: 5, PlannedChunks: 5,
				ExpectedPages: 0, HonoredPages: 0,
			},
			want: fmt.Sprintf(
				"cache-verify:[ok][     5/     5 chunks](  0.0%% honored) [%s/%s]",
				memField(0), memField(0),
			),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := formatCacheVerifyLine(tc.probe)
			if got != tc.want {
				t.Fatalf("formatCacheVerifyLine\n  got:  %q\n  want: %q", got, tc.want)
			}
		})
	}
}

func TestCompactETAUsesFractionalUnitsEarly(t *testing.T) {
	tests := []struct {
		in   time.Duration
		want string
	}{
		{in: 59 * time.Second, want: "59s"},
		{in: 74 * time.Second, want: "1.2m"},
		{in: 95 * time.Minute, want: "1.6h"},
		{in: 36 * time.Hour, want: "1.5d"},
		{in: 15 * 24 * time.Hour, want: "2.1w"},
	}
	for _, tt := range tests {
		if got := compactETA(tt.in); got != tt.want {
			t.Fatalf("compactETA(%s) = %q, want %q", tt.in, got, tt.want)
		}
		if len(tt.want) > 5 {
			t.Fatalf("test case %q exceeds 5 chars", tt.want)
		}
	}
}

func TestVerbosityFromFlags(t *testing.T) {
	tests := []struct {
		name     string
		progress bool
		verbose  bool
		want     int
	}{
		{name: "quiet", progress: false, verbose: false, want: 0},
		{name: "progress", progress: true, verbose: false, want: 1},
		{name: "verbose", progress: false, verbose: true, want: 2},
		{name: "verbose wins", progress: true, verbose: true, want: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := verbosityFromFlags(tt.progress, tt.verbose); got != tt.want {
				t.Fatalf("verbosityFromFlags(%v, %v) = %d, want %d", tt.progress, tt.verbose, got, tt.want)
			}
		})
	}
}

func TestParseCacheLoadFlag(t *testing.T) {
	tests := []struct {
		raw         string
		wantEnable  bool
		wantBudget  time.Duration
		wantErrPart string
	}{
		{raw: "none"},
		{raw: "full", wantEnable: true},
		{raw: "120s", wantEnable: true, wantBudget: 120 * time.Second},
		{raw: "5m", wantEnable: true, wantBudget: 5 * time.Minute},
		{raw: "0s", wantErrPart: "--cache-load duration must be > 0"},
		{raw: "-1s", wantErrPart: "--cache-load duration must be > 0"},
		{raw: "meta", wantErrPart: "unsupported --cache-load value"},
	}
	for _, tt := range tests {
		gotEnable, gotBudget, err := parseCacheLoadFlag(tt.raw)
		if tt.wantErrPart != "" {
			if err == nil || !strings.Contains(err.Error(), tt.wantErrPart) {
				t.Fatalf("parseCacheLoadFlag(%q) err = %v, want containing %q", tt.raw, err, tt.wantErrPart)
			}
			continue
		}
		if err != nil {
			t.Fatalf("parseCacheLoadFlag(%q): %v", tt.raw, err)
		}
		if gotEnable != tt.wantEnable || gotBudget != tt.wantBudget {
			t.Fatalf("parseCacheLoadFlag(%q) = (%v, %s), want (%v, %s)", tt.raw, gotEnable, gotBudget, tt.wantEnable, tt.wantBudget)
		}
	}
}

func TestPrintTransferErrors(t *testing.T) {
	buildErrors := func(n int) []error {
		errs := make([]error, 0, n)
		for i := 1; i <= n; i++ {
			errs = append(errs, fmt.Errorf("boom-%d", i))
		}
		return errs
	}

	t.Run("no errors", func(t *testing.T) {
		var buf bytes.Buffer
		printTransferErrors(&buf, nil, "start", nil, 1)
		if got := buf.String(); got != "" {
			t.Fatalf("expected no output, got %q", got)
		}
	})

	t.Run("prints first five and summary when not verbose", func(t *testing.T) {
		var buf bytes.Buffer
		printTransferErrors(&buf, nil, "start", buildErrors(7), 1)
		got := buf.String()
		for i := 1; i <= 5; i++ {
			want := fmt.Sprintf("start error: boom-%d\n", i)
			if !strings.Contains(got, want) {
				t.Fatalf("expected output to contain %q, got %q", want, got)
			}
		}
		if strings.Contains(got, "start error: boom-6\n") || strings.Contains(got, "start error: boom-7\n") {
			t.Fatalf("expected output to truncate after five errors, got %q", got)
		}
		if !strings.Contains(got, "start failed with 7 errors\n") {
			t.Fatalf("expected summary line, got %q", got)
		}
	})

	t.Run("prints all when verbose", func(t *testing.T) {
		var buf bytes.Buffer
		printTransferErrors(&buf, nil, "sync", buildErrors(6), 2)
		got := buf.String()
		for i := 1; i <= 6; i++ {
			want := fmt.Sprintf("sync error: boom-%d\n", i)
			if !strings.Contains(got, want) {
				t.Fatalf("expected output to contain %q, got %q", want, got)
			}
		}
		if strings.Contains(got, "sync failed with 6 errors\n") {
			t.Fatalf("did not expect summary line in verbose mode, got %q", got)
		}
	})
}

func TestHumanBytesFixedWidthUsesPerValueUnits(t *testing.T) {
	zero := encoding.HumanBytesFixedWidth(0, fixedWidthProgressBytesWidth)
	mid := encoding.HumanBytesFixedWidth(492_340_000, fixedWidthProgressBytesWidth)
	done := encoding.HumanBytesFixedWidth(1_950_000_000, fixedWidthProgressBytesWidth)
	totalFormatted := encoding.HumanBytesFixedWidth(20_174_499_881, fixedWidthProgressBytesWidth)

	if zero != "       0 B" {
		t.Fatalf("unexpected zero progress bytes: %q", zero)
	}
	if mid != "469.53 MiB" || done != "  1.82 GiB" || totalFormatted != " 18.79 GiB" {
		t.Fatalf("unexpected fixed-width byte values: %q %q %q", mid, done, totalFormatted)
	}
}

func TestEffectiveModeLinkMbpsScalesGentleBandwidth(t *testing.T) {
	if got := effectiveModeLinkMbps(tx.LoadStrategyGentle, 8400, 25); got != 2100 {
		t.Fatalf("expected gentle link mbps 2100, got %d", got)
	}
	if got := effectiveModeLinkMbps(tx.LoadStrategyFast, 8400, 25); got != 8400 {
		t.Fatalf("expected fast link mbps 8400, got %d", got)
	}
}

func TestFormatProbeRateSuffixOmitsWhenNoProbeData(t *testing.T) {
	if got := formatProbeRateSuffix(time.Unix(400, 0), 10, &probeReporter{}); got != "" {
		t.Fatalf("expected empty suffix without probe data, got %q", got)
	}
}

// TestRunCLISync* tests have been removed: the runSyncCLI entry point is
// gone now that tx recv sync isn't a real CLI subcommand. The convergence
// loop they covered is now exercised through copy via the end-of-copy
// SYNC; see TestRunCLICopyConverge* below.

// TestRunCLICopyConvergeNoDrift drives the happy path: copy finishes, the
// closing SYNC (triggered by the default --verify=meta) reports zero
// drift, and copy exits 0 after one convergence round.
func TestRunCLICopyConvergeNoDrift(t *testing.T) {
	tmp := t.TempDir()
	targetDir := filepath.Join(tmp, "dst")
	payload := []byte("hello")
	entry := buildTestManifestEntry(1, int64(len(payload)), 100, 0o644, "a.txt")
	manifestRaw := buildTestManifestRaw("txcopy-converge-clean", []string{entry})
	meta := &tx.FileTrailerMetadata{Size: int64(len(payload)), MtimeNS: 100, Mode: "0644"}

	var syncCalls atomic.Int64
	var lastSyncCacheMap atomic.Value
	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbTXFER:
			if err := writeManifestResponse(out, manifestRaw); err != nil {
				return err
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbSYNC:
			syncCalls.Add(1)
			lastSyncCacheMap.Store(req.Params[0]["cache-map"])
			return writeSyncResponse(out, "txcopy-converge-clean", []string{entry}, nil)
		case intftcp.VerbSEND:
			_, err := io.WriteString(out, buildCLIFrameWithMetadata(1, payload, 0, meta))
			return err
		case intftcp.VerbACK:
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	var stdout, stderr bytes.Buffer
	code := RunCLI([]string{"copy", "--progress=false", "--verify=meta", "tx://" + srv.URL + "/remote", targetDir}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("copy converge no-drift: expected 0, got %d stderr=%s", code, stderr.String())
	}
	if got := syncCalls.Load(); got != 1 {
		t.Fatalf("expected exactly one closing SYNC, got %d", got)
	}
	if got, _ := lastSyncCacheMap.Load().(string); got != "" {
		t.Fatalf("expected closing SYNC to omit cache-map (only --verify was set), got %q", got)
	}
	if !strings.Contains(stderr.String(), "copy-converge: remote and local converged") {
		t.Fatalf("expected convergence-success line, got: %s", stderr.String())
	}
}

// TestRunCLICopySourceChangedRefetches checks what a copy does with a file
// the server reports changed while being sent: with the closing SYNC it
// fetches the file again in the same run and exits 0; without it, it marks
// the file stale and exits 1; a get, which keeps no state, exits 1.
func TestRunCLICopySourceChangedRefetches(t *testing.T) {
	payload := []byte("hello")
	entry := buildTestManifestEntry(1, int64(len(payload)), 100, 0o644, "a.txt")
	for _, tc := range []struct {
		name     string
		args     func(url, dst string) []string
		wantCode int
		wantMsg  string
		// refetched: the file ends with the source's mtime, not a stale one.
		refetched bool
	}{
		{"copy with closing sync", func(url, dst string) []string {
			return []string{"copy", "--progress=false", "--skip-fsync", "--verify=meta", "tx://" + url + "/remote", dst}
		}, 0, "copy: 1 file changed on the source while being sent; marked to fetch again", true},
		{"copy without verify", func(url, dst string) []string {
			return []string{"copy", "--progress=false", "--skip-fsync", "--verify=none", "tx://" + url + "/remote", dst}
		}, 1, "rerun the copy to fetch them again", false},
		{"get", func(url, dst string) []string {
			return []string{"get", "--progress=false", "--skip-fsync", "tx://" + url + "/remote/a.txt", filepath.Join(dst, "a.txt")}
		}, 1, "changed on the source while being sent", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dst := filepath.Join(t.TempDir(), "dst")
			if tc.name == "get" {
				if err := os.MkdirAll(dst, 0o755); err != nil {
					t.Fatal(err)
				}
			}
			manifestRaw := buildTestManifestRaw("txcopy-changed", []string{entry})
			var sends atomic.Int64
			srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
				switch req.Verb {
				case intftcp.VerbPROBE:
					return writeCLIProbeResponse(req, out)
				case intftcp.VerbTXFER:
					if err := writeManifestResponse(out, manifestRaw); err != nil {
						return err
					}
					_, err := io.WriteString(out, "OK\r\n")
					return err
				case intftcp.VerbSYNC:
					return writeSyncResponse(out, "txcopy-changed", []string{entry}, nil)
				case intftcp.VerbSEND:
					// Only the first send of the file reports a change.
					meta := &tx.FileTrailerMetadata{Size: int64(len(payload)), MtimeNS: 100, Mode: "0644", Changed: sends.Add(1) == 1}
					_, err := io.WriteString(out, buildCLIFrameWithMetadata(1, payload, 0, meta))
					return err
				case intftcp.VerbACK:
					_, err := io.WriteString(out, "OK\r\n")
					return err
				default:
					return fmt.Errorf("unexpected verb: %v", req.Verb)
				}
			})
			defer srv.Close()
			var stdout, stderr bytes.Buffer
			code := RunCLI(tc.args(srv.URL, dst), &stdout, &stderr)
			if code != tc.wantCode {
				t.Fatalf("exit %d, want %d: %s", code, tc.wantCode, stderr.String())
			}
			if !strings.Contains(stderr.String(), tc.wantMsg) {
				t.Fatalf("stderr lacks %q: %s", tc.wantMsg, stderr.String())
			}
			info, err := os.Stat(filepath.Join(dst, "a.txt"))
			if err != nil {
				t.Fatal(err)
			}
			if got := info.ModTime().UnixNano() == 100; got != tc.refetched {
				t.Fatalf("a.txt mtime %d: refetched = %v, want %v (sends %d)", info.ModTime().UnixNano(), got, tc.refetched, sends.Load())
			}
		})
	}
}

// TestRunCLICopyConvergeCacheMapSendsRecv asserts that --cache-load makes
// the closing SYNC carry cache-map=recv so the server can restore its
// page cache.
func TestRunCLICopyConvergeCacheMapSendsRecv(t *testing.T) {
	tmp := t.TempDir()
	targetDir := filepath.Join(tmp, "dst")
	payload := []byte("hello")
	entry := buildTestManifestEntry(1, int64(len(payload)), 100, 0o644, "a.txt")
	manifestRaw := buildTestManifestRaw("txcopy-converge-cache", []string{entry})
	meta := &tx.FileTrailerMetadata{Size: int64(len(payload)), MtimeNS: 100, Mode: "0644"}

	var sawCacheMapRecv atomic.Bool
	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbTXFER:
			if err := writeManifestResponse(out, manifestRaw); err != nil {
				return err
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbSYNC:
			if req.Params[0]["cache-map"] == "recv" {
				sawCacheMapRecv.Store(true)
			}
			return writeSyncResponse(out, "txcopy-converge-cache", []string{entry}, nil)
		case intftcp.VerbSEND:
			_, err := io.WriteString(out, buildCLIFrameWithMetadata(1, payload, 0, meta))
			return err
		case intftcp.VerbACK:
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	var stdout, stderr bytes.Buffer
	code := RunCLI([]string{"copy", "--progress=false", "--verify=none", "--cache-load=full", "tx://" + srv.URL + "/remote", targetDir}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("copy converge cache-load: expected 0, got %d stderr=%s", code, stderr.String())
	}
	if !sawCacheMapRecv.Load() {
		t.Fatalf("expected closing SYNC to carry cache-map=recv when --cache-load=full")
	}
}

// TestRunCLICopyConvergeFailsAfterMaxRounds asserts that a server which
// keeps returning drift on every SYNC eventually causes copy to fail with
// a "remote has not converged" message after maxSyncRounds attempts.
func TestRunCLICopyConvergeFailsAfterMaxRounds(t *testing.T) {
	tmp := t.TempDir()
	targetDir := filepath.Join(tmp, "dst")
	payload := []byte("hello")
	entry := buildTestManifestEntry(1, int64(len(payload)), 100, 0o644, "a.txt")
	manifestRaw := buildTestManifestRaw("txcopy-converge-noconv", []string{entry})
	meta := &tx.FileTrailerMetadata{Size: int64(len(payload)), MtimeNS: 100, Mode: "0644"}

	var syncCalls atomic.Int64
	driftPayload := []byte("drift")
	driftMeta := &tx.FileTrailerMetadata{Size: int64(len(driftPayload)), MtimeNS: 200, Mode: "0644"}

	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbTXFER:
			if err := writeManifestResponse(out, manifestRaw); err != nil {
				return err
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbSYNC:
			// Each SYNC declares a brand-new file the client doesn't have.
			n := syncCalls.Add(1)
			driftEntry := buildTestManifestEntry(uint64(1+n), int64(len(driftPayload)), 200+n, 0o644,
				fmt.Sprintf("drift-%d.txt", n))
			return writeSyncResponse(out, "txcopy-converge-noconv",
				[]string{entry, driftEntry}, nil)
		case intftcp.VerbSEND:
			// Serve either the original or any drift file requested.
			for _, p := range req.Params[1:] {
				switch p["fid"] {
				case "1":
					if _, err := io.WriteString(out, buildCLIFrameWithMetadata(1, payload, 0, meta)); err != nil {
						return err
					}
				default:
					fid, _ := strconv.ParseUint(p["fid"], 10, 64)
					if _, err := io.WriteString(out, buildCLIFrameWithMetadata(fid, driftPayload, 0, driftMeta)); err != nil {
						return err
					}
				}
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbACK:
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	var stdout, stderr bytes.Buffer
	code := RunCLI([]string{"copy", "--progress=false", "--verify=meta", "tx://" + srv.URL + "/remote", targetDir}, &stdout, &stderr)
	if code == 0 {
		t.Fatalf("copy should fail when the remote never converges, stderr=%s", stderr.String())
	}
	if !strings.Contains(stderr.String(), "remote has not converged") {
		t.Fatalf("expected 'remote has not converged' message, got: %s", stderr.String())
	}
	if got := syncCalls.Load(); got != int64(maxSyncRounds) {
		t.Fatalf("expected exactly %d SYNC rounds, got %d", maxSyncRounds, got)
	}
}

func TestRunCLICopyStartPath(t *testing.T) {
	tmp := t.TempDir()
	targetDir := filepath.Join(tmp, "dst")
	payload := []byte("hello")
	entry := buildTestManifestEntry(1, int64(len(payload)), 100, 0o644, "new.txt")
	manifestRaw := buildTestManifestRaw("txcopy-start", []string{entry})
	meta := &tx.FileTrailerMetadata{Size: int64(len(payload)), MtimeNS: 100, Mode: "0644"}

	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbTXFER:
			if err := writeManifestResponse(out, manifestRaw); err != nil {
				return err
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbSYNC:
			return writeSyncResponse(out, "txcopy-start", []string{entry}, nil)
		case intftcp.VerbSEND:
			_, err := io.WriteString(out, buildCLIFrameWithMetadata(1, payload, 0, meta))
			return err
		case intftcp.VerbACK:
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	code := RunCLI([]string{"copy", "--progress=false", "tx://" + srv.URL + "/remote", targetDir}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("copy start path: expected 0, got %d stderr=%s", code, stderr.String())
	}
	got, err := os.ReadFile(filepath.Join(targetDir, "new.txt"))
	if err != nil {
		t.Fatalf("read copied file: %v", err)
	}
	if string(got) != string(payload) {
		t.Fatalf("unexpected copied file: %q", got)
	}
	if _, err := os.Stat(filepath.Join(tmp, ".tx", "dst")); !os.IsNotExist(err) {
		t.Fatalf("expected copy to remove state dir, stat err=%v", err)
	}
}

func TestRunCLICopySyncPath(t *testing.T) {
	tmp := t.TempDir()
	targetDir := filepath.Join(tmp, "dst")
	if err := os.MkdirAll(targetDir, 0o755); err != nil {
		t.Fatalf("mkdir target: %v", err)
	}
	payload := []byte("hello")
	entry := buildTestManifestEntry(1, int64(len(payload)), 100, 0o644, "new.txt")
	manifestRaw := buildTestManifestRaw("txcopy-sync", []string{entry})
	meta := &tx.FileTrailerMetadata{Size: int64(len(payload)), MtimeNS: 100, Mode: "0644"}
	withSyncPromptTestInput(t, "", false)
	// SEND waits for the first STATUS so the progress poller always gets to
	// print before the download finishes.
	statusServed := make(chan struct{})
	var statusOnce sync.Once

	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbSTATUS:
			defer statusOnce.Do(func() { close(statusServed) })
			_, err := io.WriteString(out, `OK {"transfer_id":"txcopy-sync","directory":"/remote","num_files":1,"total_size":5,"done":0,"done_size":0,"percent_files":0.0,"percent_bytes":0.0,"download_status":{"started":1,"running":0,"done":0,"missing":0}}`+"\r\n")
			return err
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbTXFER:
			if err := writeManifestResponse(out, manifestRaw); err != nil {
				return err
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbSYNC:
			if got := req.Params[0]["directory"]; got != "/remote" {
				return fmt.Errorf("unexpected sync directory: %q", got)
			}
			return writeSyncResponse(out, "txcopy-sync", []string{entry}, nil)
		case intftcp.VerbSEND:
			select {
			case <-statusServed:
			case <-time.After(5 * time.Second):
				return errors.New("SEND arrived without a STATUS poll")
			}
			_, err := io.WriteString(out, buildCLIFrameWithMetadata(1, payload, 0, meta))
			return err
		case intftcp.VerbACK:
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	code := RunCLI([]string{"copy", "tx://" + srv.URL + "/remote", targetDir}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("copy sync path: expected 0, got %d stderr=%s", code, stderr.String())
	}
	got, err := os.ReadFile(filepath.Join(targetDir, "new.txt"))
	if err != nil {
		t.Fatalf("read synced file: %v", err)
	}
	if string(got) != string(payload) {
		t.Fatalf("unexpected synced file: %q", got)
	}
	if _, err := os.Stat(filepath.Join(tmp, ".tx", "dst")); !os.IsNotExist(err) {
		t.Fatalf("expected copy to remove state dir, stat err=%v", err)
	}
	for _, want := range []string{"sync-plan[0]:\n", "  concurrency: ", "txfer-progress:["} {
		if !strings.Contains(stderr.String(), want) {
			t.Fatalf("expected %q in sync output, got:\n%s", want, stderr.String())
		}
	}
}

func TestRunCLICopySetgidDirectories(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("requires Linux directory setgid inheritance")
	}
	for _, existing := range []bool{false, true} {
		t.Run(fmt.Sprintf("existing=%v", existing), func(t *testing.T) {
			src := t.TempDir()
			writeLocalTestFile(t, filepath.Join(src, "plain", "nested", "data"), []byte("hello"))
			writeLocalTestFile(t, filepath.Join(src, "shared", "data"), []byte("shared"))
			if err := os.Chmod(filepath.Join(src, "shared"), os.ModeSetgid|0o755); err != nil {
				t.Fatal(err)
			}
			parent := t.TempDir()
			if err := os.Chmod(parent, os.ModeSetgid|0o775); err != nil {
				t.Fatal(err)
			}
			dst := filepath.Join(parent, "dst")
			if existing {
				if err := os.MkdirAll(filepath.Join(dst, "plain", "nested"), 0o755); err != nil {
					t.Fatal(err)
				}
				info, err := os.Stat(filepath.Join(dst, "plain", "nested"))
				if err != nil || info.Mode()&os.ModeSetgid == 0 {
					t.Fatalf("expected inherited setgid: info=%v err=%v", info, err)
				}
			}
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			st := store.NewStore()
			served := make(chan error, 1)
			go func() {
				served <- intftcp.Serve(ln, intftcp.ServerOptions{
					Deps: intftcp.NewRuntimeDeps(st, intftcp.WithRoot(src)),
				})
			}()
			t.Cleanup(func() {
				_ = ln.Close()
				if err := <-served; err != nil {
					t.Error(err)
				}
				st.Close()
			})
			var stdout, stderr bytes.Buffer
			code := RunCLI([]string{"copy", "-y", "--skip-fsync", "--progress=false", "--concurrency=2", "--verify=full", "tx://" + ln.Addr().String() + "/", dst}, &stdout, &stderr)
			if code != 0 {
				t.Errorf("copy exit %d:\n%s", code, stderr.String())
			}
			if strings.Contains(stderr.String(), "sync: truncate") {
				t.Errorf("sync tried to truncate a directory:\n%s", stderr.String())
			}
			for _, rel := range []string{".", "plain", "plain/nested", "shared"} {
				want, err := os.Stat(filepath.Join(src, rel))
				if err != nil {
					t.Fatal(err)
				}
				got, err := os.Stat(filepath.Join(dst, rel))
				if err != nil {
					t.Fatal(err)
				}
				if got.Mode() != want.Mode() || !got.ModTime().Equal(want.ModTime()) {
					t.Errorf("%s: got mode=%s mtime=%v, want mode=%s mtime=%v", rel, got.Mode(), got.ModTime(), want.Mode(), want.ModTime())
				}
			}
			for _, check := range []string{"copy-verify-meta: [ok]", "copy-verify-data: [ok]"} {
				if !strings.Contains(stderr.String(), check) {
					t.Errorf("missing %q:\n%s", check, stderr.String())
				}
			}
		})
	}
}

// TestRunCLICopyResumeFromPriorStateUnchanged verifies that when an
// interrupted copy left a populated .tx/<dst>/ but no LOCAL_DST, a
// subsequent `tx recv copy` invocation refreshes the manifest via SYNC,
// preserves the saved progress, and resumes downloads at the persisted
// per-file offsets instead of starting from zero.
func TestRunCLICopyResumeFromPriorStateUnchanged(t *testing.T) {
	tmp := t.TempDir()
	payload := []byte("helloworld")
	const partial = 5
	entry := buildTestManifestEntry(1, int64(len(payload)), 100, 0o644, "a.txt")
	manifestRaw := buildTestManifestRaw("txcopy-resume", []string{entry})
	// Seed prior state: manifest.server, manifest.progress (auto-fingerprinted
	// by setupTxState), and a partially-written staging file.
	targetDir := setupTxState(t, tmp, manifestRaw, "1 5 0\n")
	stagingDir := filepath.Join(tmp, ".tx", "dst", "remote")
	if err := os.MkdirAll(stagingDir, 0o755); err != nil {
		t.Fatalf("mkdir staging: %v", err)
	}
	if err := os.WriteFile(filepath.Join(stagingDir, "a.txt"), payload[:partial], 0o644); err != nil {
		t.Fatalf("write partial staging file: %v", err)
	}
	meta := &tx.FileTrailerMetadata{Size: int64(len(payload)), MtimeNS: 100, Mode: "0644"}

	var sawTXFER bool
	var sawSYNC bool
	var sendOffset int64 = -1
	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbTXFER:
			sawTXFER = true
			return fmt.Errorf("resume path must not call TXFER")
		case intftcp.VerbSYNC:
			sawSYNC = true
			return writeSyncResponse(out, "txcopy-resume2", []string{entry}, nil)
		case intftcp.VerbSEND:
			target := req.Params[len(req.Params)-1]
			off, err := parseOptionalInt64(target["offset"])
			if err != nil {
				return fmt.Errorf("parse offset: %w", err)
			}
			sendOffset = off
			_, err = io.WriteString(out, buildCLIFrameWithMetadata(1, payload[off:], off, meta))
			return err
		case intftcp.VerbACK:
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	var stdout, stderr bytes.Buffer
	code := RunCLI([]string{"copy", "--progress=false", "tx://" + srv.URL + "/remote", targetDir}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("copy resume: expected 0, got %d stderr=%s", code, stderr.String())
	}
	if sawTXFER {
		t.Fatalf("resume path called TXFER, expected SYNC only")
	}
	if !sawSYNC {
		t.Fatalf("resume path did not call SYNC")
	}
	if sendOffset != partial {
		t.Fatalf("expected SEND offset=%d, got %d", partial, sendOffset)
	}
	got, err := os.ReadFile(filepath.Join(targetDir, "a.txt"))
	if err != nil {
		t.Fatalf("read resumed file: %v", err)
	}
	if string(got) != string(payload) {
		t.Fatalf("unexpected resumed file: %q", got)
	}
	if !strings.Contains(stderr.String(), "copy-resume-delta:") ||
		!strings.Contains(stderr.String(), "copy-resume-state:") {
		t.Fatalf("missing copy-resume summary lines: %s", stderr.String())
	}
}

// TestRunCLICopyResumeFromPriorStateChangedFile verifies that when the
// server reports a file with a different mtime than what we saved progress
// for, the saved progress is dropped and the file restarts from offset 0.
func TestRunCLICopyResumeFromPriorStateChangedFile(t *testing.T) {
	tmp := t.TempDir()
	payload := []byte("helloworld!!")
	priorEntry := buildTestManifestEntry(1, 10, 100, 0o644, "a.txt")
	priorManifestRaw := buildTestManifestRaw("txcopy-resume", []string{priorEntry})
	targetDir := setupTxState(t, tmp, priorManifestRaw, "1 5 0\n")
	stagingDir := filepath.Join(tmp, ".tx", "dst", "remote")
	if err := os.MkdirAll(stagingDir, 0o755); err != nil {
		t.Fatalf("mkdir staging: %v", err)
	}
	if err := os.WriteFile(filepath.Join(stagingDir, "a.txt"), []byte("hello"), 0o644); err != nil {
		t.Fatalf("write partial staging file: %v", err)
	}

	// SYNC response advertises a different size+mtime, so the prior progress
	// entry should not be carried forward.
	newEntry := buildTestManifestEntry(1, int64(len(payload)), 200, 0o644, "a.txt")
	meta := &tx.FileTrailerMetadata{Size: int64(len(payload)), MtimeNS: 200, Mode: "0644"}

	var sendOffset int64 = -1
	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbSYNC:
			return writeSyncResponse(out, "txcopy-resume2", []string{newEntry}, nil)
		case intftcp.VerbSEND:
			target := req.Params[len(req.Params)-1]
			off, err := parseOptionalInt64(target["offset"])
			if err != nil {
				return fmt.Errorf("parse offset: %w", err)
			}
			sendOffset = off
			_, err = io.WriteString(out, buildCLIFrameWithMetadata(1, payload[off:], off, meta))
			return err
		case intftcp.VerbACK:
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	var stdout, stderr bytes.Buffer
	code := RunCLI([]string{"copy", "--progress=false", "tx://" + srv.URL + "/remote", targetDir}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("copy resume changed: expected 0, got %d stderr=%s", code, stderr.String())
	}
	if sendOffset != 0 {
		t.Fatalf("expected SEND offset=0 for changed file, got %d", sendOffset)
	}
	if !strings.Contains(stderr.String(), "stale[     1") {
		t.Fatalf("expected copy-resume to report one stale file, got: %s", stderr.String())
	}
}

// TestRunCLICopyResumeRemovedPathDropsStaging verifies that when the
// server's SYNC response includes RM lines, any partial staging bytes
// for those paths are removed and no SEND is issued for them.
func TestRunCLICopyResumeRemovedPathDropsStaging(t *testing.T) {
	tmp := t.TempDir()
	keptPayload := []byte("kept!")
	keepEntry := buildTestManifestEntry(1, int64(len(keptPayload)), 100, 0o644, "keep.txt")
	rmEntry := buildTestManifestEntry(2, 5, 100, 0o644, "gone.txt")
	priorManifestRaw := buildTestManifestRaw("txcopy-rm", []string{keepEntry, rmEntry})
	// Seed progress for both files.
	targetDir := setupTxState(t, tmp, priorManifestRaw, "1 5 1\n2 3 0\n")
	stagingDir := filepath.Join(tmp, ".tx", "dst", "remote")
	if err := os.MkdirAll(stagingDir, 0o755); err != nil {
		t.Fatalf("mkdir staging: %v", err)
	}
	if err := os.WriteFile(filepath.Join(stagingDir, "keep.txt"), keptPayload, 0o644); err != nil {
		t.Fatalf("write keep staging: %v", err)
	}
	if err := os.WriteFile(filepath.Join(stagingDir, "gone.txt"), []byte("xxx"), 0o644); err != nil {
		t.Fatalf("write gone staging: %v", err)
	}

	keepMeta := &tx.FileTrailerMetadata{Size: int64(len(keptPayload)), MtimeNS: 100, Mode: "0644"}

	var sentPaths []string
	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbSYNC:
			// New manifest: only keep.txt remains; gone.txt is removed (RM 2).
			return writeSyncResponse(out, "txcopy-rm2", []string{keepEntry}, []uint64{2})
		case intftcp.VerbSEND:
			target := req.Params[len(req.Params)-1]
			path := target["path"]
			sentPaths = append(sentPaths, path)
			_, err := io.WriteString(out, buildCLIFrameWithMetadata(1, keptPayload, 0, keepMeta))
			return err
		case intftcp.VerbACK:
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	var stdout, stderr bytes.Buffer
	code := RunCLI([]string{"copy", "--progress=false", "--verify=none", "tx://" + srv.URL + "/remote", targetDir}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("copy resume rm: expected 0, got %d stderr=%s", code, stderr.String())
	}
	for _, p := range sentPaths {
		if strings.Contains(p, "gone.txt") {
			t.Fatalf("server received SEND for removed path: %v", sentPaths)
		}
	}
	if !strings.Contains(stderr.String(), "rm[     1]") {
		t.Fatalf("expected copy-resume to report one removed file, got: %s", stderr.String())
	}
	if _, err := os.Stat(filepath.Join(stagingDir, "gone.txt")); !os.IsNotExist(err) {
		t.Fatalf("expected staging gone.txt to be removed, stat err=%v", err)
	}
}

// TestRunCLICopyCleanWipesStateDir verifies that --clean removes the
// .tx/<dst>/ state directory in addition to LOCAL_DST, forcing a full
// transfer via TXFER (not SYNC) even when a prior interrupted run left
// state behind.
func TestRunCLICopyCleanWipesStateDir(t *testing.T) {
	tmp := t.TempDir()
	payload := []byte("hello")
	entry := buildTestManifestEntry(1, int64(len(payload)), 100, 0o644, "new.txt")
	priorManifestRaw := buildTestManifestRaw("txcopy-prior", []string{entry})
	targetDir := setupTxState(t, tmp, priorManifestRaw, "1 3 0\n")
	stagingDir := filepath.Join(tmp, ".tx", "dst", "remote")
	if err := os.MkdirAll(stagingDir, 0o755); err != nil {
		t.Fatalf("mkdir staging: %v", err)
	}
	if err := os.WriteFile(filepath.Join(stagingDir, "new.txt"), []byte("xxx"), 0o644); err != nil {
		t.Fatalf("write staging: %v", err)
	}

	freshManifestRaw := buildTestManifestRaw("txcopy-fresh", []string{entry})
	meta := &tx.FileTrailerMetadata{Size: int64(len(payload)), MtimeNS: 100, Mode: "0644"}

	var sawTXFER, sawSYNC bool
	var sendOffset int64 = -1
	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbTXFER:
			sawTXFER = true
			if err := writeManifestResponse(out, freshManifestRaw); err != nil {
				return err
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbSYNC:
			sawSYNC = true
			return fmt.Errorf("--clean must not call SYNC for resume")
		case intftcp.VerbSEND:
			target := req.Params[len(req.Params)-1]
			off, err := parseOptionalInt64(target["offset"])
			if err != nil {
				return fmt.Errorf("parse offset: %w", err)
			}
			sendOffset = off
			_, err = io.WriteString(out, buildCLIFrameWithMetadata(1, payload, 0, meta))
			return err
		case intftcp.VerbACK:
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	var stdout, stderr bytes.Buffer
	// --verify=none suppresses the end-of-copy convergence SYNC; the test
	// here is about the resume path, not convergence.
	code := RunCLI([]string{"copy", "--progress=false", "--verify=none", "--clean", "tx://" + srv.URL + "/remote", targetDir}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("copy --clean: expected 0, got %d stderr=%s", code, stderr.String())
	}
	if sawSYNC {
		t.Fatalf("--clean should bypass SYNC")
	}
	if !sawTXFER {
		t.Fatalf("--clean should call TXFER")
	}
	if sendOffset != 0 {
		t.Fatalf("expected SEND offset=0 after --clean, got %d", sendOffset)
	}
}

// TestRunCLICopyResumeFingerprintMismatch verifies that a manifest.progress
// file with a fingerprint that does not match the prior manifest is
// discarded with a warning, and downloads restart from offset 0.
func TestRunCLICopyResumeFingerprintMismatch(t *testing.T) {
	tmp := t.TempDir()
	payload := []byte("helloworld")
	entry := buildTestManifestEntry(1, int64(len(payload)), 100, 0o644, "a.txt")
	priorManifestRaw := buildTestManifestRaw("txcopy-fpmismatch", []string{entry})
	// Hand-craft a progress file with a clearly-wrong fingerprint header so
	// setupTxState's auto-fingerprint logic does not overwrite it.
	rawProgress := progressFingerprintHeaderPrefix + "deadbeefdeadbeefdeadbeefdeadbeef\n1 5 0\n"
	targetDir := setupTxState(t, tmp, priorManifestRaw, rawProgress)
	stagingDir := filepath.Join(tmp, ".tx", "dst", "remote")
	if err := os.MkdirAll(stagingDir, 0o755); err != nil {
		t.Fatalf("mkdir staging: %v", err)
	}
	if err := os.WriteFile(filepath.Join(stagingDir, "a.txt"), payload[:5], 0o644); err != nil {
		t.Fatalf("write staging: %v", err)
	}
	meta := &tx.FileTrailerMetadata{Size: int64(len(payload)), MtimeNS: 100, Mode: "0644"}

	var sendOffset int64 = -1
	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbSYNC:
			return writeSyncResponse(out, "txcopy-fpmismatch2", []string{entry}, nil)
		case intftcp.VerbSEND:
			target := req.Params[len(req.Params)-1]
			off, err := parseOptionalInt64(target["offset"])
			if err != nil {
				return fmt.Errorf("parse offset: %w", err)
			}
			sendOffset = off
			_, err = io.WriteString(out, buildCLIFrameWithMetadata(1, payload, 0, meta))
			return err
		case intftcp.VerbACK:
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	var stdout, stderr bytes.Buffer
	code := RunCLI([]string{"copy", "--progress=false", "tx://" + srv.URL + "/remote", targetDir}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("copy fingerprint mismatch: expected 0, got %d stderr=%s", code, stderr.String())
	}
	if sendOffset != 0 {
		t.Fatalf("expected SEND offset=0 after fingerprint mismatch, got %d", sendOffset)
	}
	if !strings.Contains(stderr.String(), "fingerprint mismatch") {
		t.Fatalf("expected fingerprint-mismatch warning, got: %s", stderr.String())
	}
}

// TestManifestFingerprintIgnoresHeader verifies that ManifestFingerprint
// hashes only entries — header fields (TransferID, LinkMbps, etc.) that
// vary per protocol call do not affect the fingerprint.
func TestManifestFingerprintIgnoresHeader(t *testing.T) {
	base := &tx.Manifest{
		TransferID:  "tid-A",
		Root:        "/remote",
		Mode:        tx.LoadStrategyFast,
		LinkMbps:    1000,
		Concurrency: 4,
		Entries: []tx.ManifestEntry{
			{ID: 0, Size: 10, Mtime: 100, Mode: 0o644, Path: "a.txt"},
			{ID: 1, Size: 20, Mtime: 200, Mode: 0o644, Path: "b.txt"},
			{Type: encoding.EntryTypeHard, ID: 2, Mode: 0o644, Path: "a-hard.txt", LinkTarget: 0},
		},
	}
	mutated := &tx.Manifest{
		TransferID:  "tid-B-different",
		Root:        "/remote",
		Mode:        tx.LoadStrategyGentle,
		LinkMbps:    9999,
		Concurrency: 1,
		DeadlineMS:  5000,
		Entries: []tx.ManifestEntry{
			// Same entries with different IDs (SYNC reassigns IDs).
			{ID: 42, Size: 10, Mtime: 100, Mode: 0o644, Path: "a.txt"},
			{ID: 43, Size: 20, Mtime: 200, Mode: 0o644, Path: "b.txt"},
			{Type: encoding.EntryTypeHard, ID: 44, Mode: 0o644, Path: "a-hard.txt", LinkTarget: 42},
		},
	}
	if got := tx.ManifestFingerprint(base); got != tx.ManifestFingerprint(mutated) {
		t.Fatalf("fingerprint should be stable across header / ID changes\n base=%s\n  mut=%s", got, tx.ManifestFingerprint(mutated))
	}
	// Mutating an entry changes the fingerprint.
	changed := &tx.Manifest{
		TransferID: "tid-A",
		Entries: []tx.ManifestEntry{
			{ID: 0, Size: 11, Mtime: 100, Mode: 0o644, Path: "a.txt"},
			{ID: 1, Size: 20, Mtime: 200, Mode: 0o644, Path: "b.txt"},
		},
	}
	if tx.ManifestFingerprint(base) == tx.ManifestFingerprint(changed) {
		t.Fatalf("fingerprint should change when an entry's size changes")
	}
}

func TestRunCLICopySkipFetchVerifyMeta(t *testing.T) {
	tmp := t.TempDir()
	targetDir := filepath.Join(tmp, "dst")
	if err := os.MkdirAll(targetDir, 0o755); err != nil {
		t.Fatalf("mkdir target: %v", err)
	}
	destPath := filepath.Join(targetDir, "same.txt")
	if err := os.WriteFile(destPath, []byte("hello"), 0o644); err != nil {
		t.Fatalf("write local file: %v", err)
	}
	if err := os.Chtimes(destPath, time.Unix(0, 100), time.Unix(0, 100)); err != nil {
		t.Fatalf("chtimes local file: %v", err)
	}
	info, err := os.Stat(destPath)
	if err != nil {
		t.Fatalf("stat local file: %v", err)
	}
	subDir := filepath.Join(targetDir, "sub")
	if err := os.MkdirAll(subDir, 0o750); err != nil {
		t.Fatalf("mkdir subdir: %v", err)
	}
	dirMtime := time.Unix(0, 90)
	if err := os.Chtimes(subDir, dirMtime, dirMtime); err != nil {
		t.Fatalf("chtimes subdir: %v", err)
	}
	manifestRaw := buildTestManifestRaw("txcopy-verify", []string{
		buildTestDirManifestEntry(1, dirMtime.UnixNano(), 0o750, "sub"),
		buildTestManifestEntry(2, info.Size(), info.ModTime().UnixNano(), info.Mode(), "same.txt"),
	})
	if err := os.Chmod(targetDir, 0o755); err != nil {
		t.Fatalf("chmod target: %v", err)
	}
	rootInfo, err := os.Stat(targetDir)
	if err != nil {
		t.Fatalf("stat target root: %v", err)
	}
	rootFID := strconv.FormatUint(tx.RootFileID, 10)

	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbTXFER:
			if err := writeManifestResponse(out, manifestRaw); err != nil {
				return err
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbSEND:
			for _, p := range req.Params[1:] {
				switch p["fid"] {
				case rootFID:
					if err := writeCLIMetadataFrame(out, tx.RootFileID, rootInfo.ModTime().UnixNano(), "0755"); err != nil {
						return err
					}
				case "1":
					if err := writeCLIMetadataFrame(out, 1, dirMtime.UnixNano(), "0750"); err != nil {
						return err
					}
				default:
					return fmt.Errorf("unexpected SEND fid: %q", p["fid"])
				}
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	code := RunCLI([]string{"copy", "--skip-fetch", "--verify", "meta", "tx://" + srv.URL + "/remote", targetDir}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("copy skip-fetch verify-meta: expected 0, got %d stderr=%s", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "copy-verify-meta: [ok] total=2 files=1 hardlinks=0 symlinks=0 dirs=1") {
		t.Fatalf("expected verify output, got stdout=%s stderr=%s", stdout.String(), stderr.String())
	}
	if _, err := os.Stat(filepath.Join(tmp, ".tx", "dst")); err != nil {
		t.Fatalf("expected skip-fetch copy to preserve state dir, stat err=%v", err)
	}
}

func TestRunCLICopyMixedManifestTypesConverges(t *testing.T) {
	tmp := t.TempDir()
	targetDir := filepath.Join(tmp, "dst")
	withSyncPromptTestInput(t, "", false)

	payload := []byte("hello")
	manifestEntries := []string{
		buildTestDirManifestEntry(1, 100, 0o750, "sub"),
		buildTestManifestEntry(2, int64(len(payload)), 100, 0o644, "sub/a.txt"),
		buildTestHardlinkManifestEntry(3, 2, 0o644, "sub/b.txt"),
		buildTestSymlinkManifestEntry(4, 100, 0o777, "sub/link.txt", "a.txt"),
	}
	manifestRaw := buildTestManifestRaw("txcopy-mixed", manifestEntries)
	meta := testOwnershipMetadata(int64(len(payload)), 100, "0644")
	rootFID := strconv.FormatUint(tx.RootFileID, 10)

	var sendCount atomic.Int64
	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbTXFER:
			if err := writeManifestResponse(out, manifestRaw); err != nil {
				return err
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbSYNC:
			return writeSyncResponse(out, "txcopy-mixed", manifestEntries, nil)
		case intftcp.VerbSEND:
			for _, p := range req.Params[1:] {
				switch p["fid"] {
				case "2":
					sendCount.Add(1)
					if _, err := io.WriteString(out, buildCLIFrameWithMetadata(2, payload, 0, meta)); err != nil {
						return err
					}
				case rootFID:
					if err := writeCLIMetadataFrame(out, tx.RootFileID, 100, "0755"); err != nil {
						return err
					}
				case "1":
					if err := writeCLIMetadataFrame(out, 1, 100, "0750"); err != nil {
						return err
					}
				default:
					return fmt.Errorf("unexpected SEND fid: %q", p["fid"])
				}
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbACK:
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	code := RunCLI([]string{"copy", "--progress=false", "tx://" + srv.URL + "/remote", targetDir}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("copy mixed first run: expected 0, got %d stderr=%s", code, stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	code = RunCLI([]string{"copy", "--progress=false", "--verify", "meta", "tx://" + srv.URL + "/remote", targetDir}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("copy mixed second run: expected 0, got %d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if got := sendCount.Load(); got != 1 {
		t.Fatalf("expected exactly one SEND across both runs, got %d", got)
	}
	if !strings.Contains(stderr.String(), "copy-verify-meta: [ok] total=4 files=1 hardlinks=1 symlinks=1 dirs=1") {
		t.Fatalf("expected verify-meta output, got stdout=%s stderr=%s", stdout.String(), stderr.String())
	}

	subPath := filepath.Join(targetDir, "sub")
	info, err := os.Stat(subPath)
	if err != nil {
		t.Fatalf("stat sub: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o750 {
		t.Fatalf("sub mode: got %o, want 0750", perm)
	}
	aPath := filepath.Join(subPath, "a.txt")
	bPath := filepath.Join(subPath, "b.txt")
	linkPath := filepath.Join(subPath, "link.txt")
	aInfo, err := os.Stat(aPath)
	if err != nil {
		t.Fatalf("stat a.txt: %v", err)
	}
	bInfo, err := os.Stat(bPath)
	if err != nil {
		t.Fatalf("stat b.txt: %v", err)
	}
	aStat := aInfo.Sys().(*syscall.Stat_t)
	bStat := bInfo.Sys().(*syscall.Stat_t)
	if aStat.Ino != bStat.Ino {
		t.Fatalf("expected hardlink inode match, got %d vs %d", aStat.Ino, bStat.Ino)
	}
	target, err := os.Readlink(linkPath)
	if err != nil {
		t.Fatalf("readlink link.txt: %v", err)
	}
	if target != "a.txt" {
		t.Fatalf("symlink target: got %q, want %q", target, "a.txt")
	}
}

func TestRunCLICopyMetadataApplyWarningStillRunsVerifyData(t *testing.T) {
	tmp := t.TempDir()
	targetDir := filepath.Join(tmp, "dst")
	payload := []byte("hello")
	entry := buildTestManifestEntry(1, int64(len(payload)), 100, 0o644, "a.txt")
	manifestRaw := buildTestManifestRaw("txcopy-metawarn", []string{entry})
	fileMeta := &tx.FileTrailerMetadata{
		Size:    int64(len(payload)),
		MtimeNS: 100,
		Mode:    "0644",
		UID:     "not-a-number",
		GID:     strconv.Itoa(os.Getgid()),
	}
	rootFID := strconv.FormatUint(tx.RootFileID, 10)

	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbTXFER:
			if err := writeManifestResponse(out, manifestRaw); err != nil {
				return err
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbSYNC:
			return writeSyncResponse(out, "txcopy-metawarn", []string{entry}, nil)
		case intftcp.VerbSEND:
			for _, p := range req.Params[1:] {
				switch p["fid"] {
				case "1":
					if _, err := io.WriteString(out, buildCLIFrameWithMetadata(1, payload, 0, fileMeta)); err != nil {
						return err
					}
				case rootFID:
					if err := writeCLIMetadataFrame(out, tx.RootFileID, 100, "0755"); err != nil {
						return err
					}
				default:
					return fmt.Errorf("unexpected SEND fid: %q", p["fid"])
				}
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbACK:
			_, err := io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbCXSUM:
			for _, target := range checksumTargetsFromRequest(t, req) {
				if target.FileID != 1 {
					return fmt.Errorf("unexpected checksum fid: %d", target.FileID)
				}
				hash := checksumTokenForRange(payload, target.Offset, target.Size)
				if err := writeChecksumFrame(out, target.FileID, target.Offset, target.Size, hash); err != nil {
					return err
				}
			}
			return writeChecksumOK(out)
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	code := RunCLI([]string{"copy", "--progress=false", "--skip-fsync", "--verify", "full", "tx://" + srv.URL + "/remote", targetDir}, &stdout, &stderr)
	if code == 0 {
		t.Fatalf("copy should fail when metadata mirroring fails\nstdout=%s\nstderr=%s", stdout.String(), stderr.String())
	}
	errText := stderr.String()
	if strings.Contains(errText, "start error:") {
		t.Fatalf("metadata apply failure should be summarized at copy end, got: %s", errText)
	}
	if !strings.Contains(errText, "copy-verify-meta: [fail]") {
		t.Fatalf("expected verify-meta failure line, got: %s", errText)
	}
	if !strings.Contains(errText, "copy-verify-data: [ok]") {
		t.Fatalf("expected verify-data line after metadata failure, got: %s", errText)
	}
	if !strings.Contains(errText, "WARN copy: metadata apply") || !strings.Contains(errText, "a.txt") {
		t.Fatalf("expected final metadata warning with file path, got: %s", errText)
	}
}

func TestRunCLICopySendFailureReturnsNonzero(t *testing.T) {
	tmp := t.TempDir()
	targetDir := filepath.Join(tmp, "dst")
	manifestRaw := buildTestManifestRaw("txcopy-sendfail", []string{
		buildTestManifestEntry(1, 5, 100, 0o644, "a.txt"),
	})

	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbTXFER:
			if err := writeManifestResponse(out, manifestRaw); err != nil {
				return err
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		case intftcp.VerbSEND:
			return fmt.Errorf("intentional SEND failure")
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	statsPath := filepath.Join(t.TempDir(), "stats.json")
	code := RunCLI([]string{"copy", "--progress=false", "--verify", "none", "--stats", statsPath, "tx://" + srv.URL + "/remote", targetDir}, &stdout, &stderr)
	if code == 0 {
		t.Fatalf("copy should fail when SEND fails\nstdout=%s\nstderr=%s", stdout.String(), stderr.String())
	}
	if !strings.Contains(stderr.String(), "start error:") || !strings.Contains(stderr.String(), "intentional SEND failure") {
		t.Fatalf("expected SEND failure to be reported, got: %s", stderr.String())
	}
	// --stats names the failure, not whatever cleanup printed last.
	data, err := os.ReadFile(statsPath)
	if err != nil {
		t.Fatal(err)
	}
	var st txstats.Client
	if err := json.Unmarshal(data, &st); err != nil {
		t.Fatal(err)
	}
	if st.Status != "error" || !strings.HasPrefix(st.Error, "start failed with") || !strings.Contains(st.Error, "intentional SEND failure") {
		t.Fatalf("stats error = %q", st.Error)
	}
}

// startRealCLIServer runs the real FTCP server over root. A zero exitAfter
// keeps it alive until cleanup; otherwise it exits after transfer inactivity.
func startRealCLIServer(t *testing.T, root string, exitAfter time.Duration) (string, *store.Store, <-chan struct{}) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	st := store.NewStore()
	t.Cleanup(st.Close)
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		_ = intftcp.Serve(ln, intftcp.ServerOptions{
			Deps:      intftcp.NewRuntimeDeps(st, intftcp.WithRoot(root)),
			ExitAfter: exitAfter,
		})
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		<-exited
	})
	return ln.Addr().String(), st, exited
}

// TestRunCLIVerifyNamesEveryCorruptFileAndRerunRepairs flips one byte in two
// destination files, keeping size and mtime, so only data verification can
// see them. --verify full must fail and name both files. A later copy without
// verification must then fetch both again: the failed verify leaves a mark
// that the metadata comparison of the next run sees.
func TestRunCLIVerifyNamesEveryCorruptFileAndRerunRepairs(t *testing.T) {
	src := t.TempDir()
	files := map[string][]byte{}
	for i, size := range []int{3 << 10, 200 << 10, 1 << 20, 64 << 10, 5 << 10} {
		data := make([]byte, size)
		for j := range data {
			data[j] = byte(j*31 + i*7 + j>>8)
		}
		name := fmt.Sprintf("f%d.bin", i)
		if i == 3 {
			name = filepath.Join("sub", name)
		}
		files[name] = data
		writeLocalTestFile(t, filepath.Join(src, name), data)
	}
	addr, _, _ := startRealCLIServer(t, src, 0)
	dst := filepath.Join(t.TempDir(), "dst")
	remote := "tx://" + addr + "/"
	run := func(extra ...string) (int, string) {
		args := append([]string{"copy", "-y", "--progress=false", "--skip-fsync"}, extra...)
		var stdout, stderr bytes.Buffer
		code := RunCLI(append(args, remote, dst), &stdout, &stderr)
		return code, stderr.String()
	}
	if code, stderr := run("--verify", "none"); code != 0 {
		t.Fatalf("first copy exit %d: %s", code, stderr)
	}

	corrupt := []string{"f1.bin", filepath.Join("sub", "f3.bin")}
	for _, name := range corrupt {
		path := filepath.Join(dst, name)
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		data[len(data)/2] ^= 0xff
		if err := os.WriteFile(path, data, info.Mode().Perm()); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, info.ModTime(), info.ModTime()); err != nil {
			t.Fatal(err)
		}
	}

	code, stderr := run("--verify", "full")
	if code != 1 {
		t.Fatalf("verify full exit %d, want 1: %s", code, stderr)
	}
	for _, name := range corrupt {
		if !strings.Contains(stderr, name) {
			t.Fatalf("verify failure does not name %s: %s", name, stderr)
		}
	}

	if code, stderr := run("--verify", "none"); code != 0 {
		t.Fatalf("repair copy exit %d: %s", code, stderr)
	}
	for name, want := range files {
		got, err := os.ReadFile(filepath.Join(dst, name))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("%s differs from its source after the rerun (err %v)", name, err)
		}
	}
}

func TestRunCLICopyEmptyFilesCompleteEndToEnd(t *testing.T) {
	src := t.TempDir()
	mtime := time.Unix(1_700_000_000, 0)
	files := map[string]string{"empty.txt": "", "nested/empty.txt": "", "data.txt": "hello"}
	for rel, body := range files {
		full := filepath.Join(src, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		if err := os.WriteFile(full, []byte(body), 0o640); err != nil {
			t.Fatalf("write %s: %v", rel, err)
		}
		if err := os.Chtimes(full, mtime, mtime); err != nil {
			t.Fatalf("chtimes %s: %v", rel, err)
		}
	}

	for _, skipWrite := range []bool{false, true} {
		t.Run(fmt.Sprintf("skip-write=%v", skipWrite), func(t *testing.T) {
			addr, st, exited := startRealCLIServer(t, src, 100*time.Millisecond)
			dst := filepath.Join(t.TempDir(), "dst")
			args := []string{"copy", "--progress=false", "--verify", "none"}
			if skipWrite {
				args = append(args, "--skip-write")
			}
			args = append(args, "tx://"+addr+"/", dst)

			var stdout, stderr bytes.Buffer
			codeCh := make(chan int, 1)
			go func() { codeCh <- RunCLI(args, &stdout, &stderr) }()
			select {
			case code := <-codeCh:
				if code != 0 {
					t.Fatalf("copy exit code %d\nstderr=%s", code, stderr.String())
				}
			case <-time.After(10 * time.Second):
				t.Fatal("copy did not finish within 10s")
			}

			select {
			case <-exited:
			case <-time.After(5 * time.Second):
				for _, tr := range st.ListTransfers() {
					t.Logf("transfer %s: done=%d/%d complete=%v states=%v", tr.ID, tr.Done, tr.NumFiles, tr.CompleteLogged, tr.State)
				}
				t.Fatal("server never completed the transfer, so --exit-after never fired")
			}
			for _, tr := range st.ListTransfers() {
				if !tr.CompleteLogged || tr.Done != uint64(tr.NumFiles) {
					t.Fatalf("transfer %s: done=%d/%d complete=%v", tr.ID, tr.Done, tr.NumFiles, tr.CompleteLogged)
				}
			}

			if skipWrite {
				if _, err := os.Stat(dst); !os.IsNotExist(err) {
					t.Fatalf("--skip-write created the destination: %v", err)
				}
				return
			}
			for rel, body := range files {
				info, err := os.Stat(filepath.Join(dst, rel))
				if err != nil {
					t.Fatalf("stat %s: %v", rel, err)
				}
				if info.Size() != int64(len(body)) || info.Mode().Perm() != 0o640 || !info.ModTime().Equal(mtime) {
					t.Fatalf("%s: size=%d mode=%v mtime=%v", rel, info.Size(), info.Mode().Perm(), info.ModTime())
				}
			}
		})
	}
}

// writeCLIStatusList frames STATUS list entries the way the server does.
func writeCLIStatusList(out io.Writer, entries ...string) error {
	bw := encoding.NewFramedBodyWriter(out, encoding.EncodingZstd, encoding.DefaultBodyChunkSize, 0)
	for _, entry := range entries {
		if _, err := io.WriteString(bw, entry+"\n"); err != nil {
			return err
		}
	}
	if err := bw.Close(); err != nil {
		return err
	}
	_, err := io.WriteString(out, "OK\r\n")
	return err
}

func TestRunCLIStatus(t *testing.T) {
	t.Run("list-all", func(t *testing.T) {
		srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
			if req.Verb != intftcp.VerbSTATUS {
				return fmt.Errorf("unexpected verb: %v", req.Verb)
			}
			// A bare STATUS answers with a framed body of one JSON object
			// per line, then the verb-level OK.
			return writeCLIStatusList(out, `{"transfer_id":"abc","directory":"/r","num_files":10,"total_size":1000,"done":3,"done_size":200,"percent_files":30.0,"percent_bytes":20.0,"download_status":{"started":5,"running":2,"done":3,"missing":0}}`)
		})
		defer srv.Close()

		var stdout bytes.Buffer
		var stderr bytes.Buffer
		code := RunCLI([]string{"status", "--all", srv.URL}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("status list-all: expected 0, got %d stderr=%s", code, stderr.String())
		}
		output := stdout.String()
		if !strings.Contains(output, "[abc]") {
			t.Fatalf("expected transfer ID in output: %s", output)
		}
		if !strings.Contains(output, "source=[/r]") {
			t.Fatalf("expected source directory in output: %s", output)
		}
	})

	t.Run("poll-complete", func(t *testing.T) {
		srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
			if req.Verb != intftcp.VerbSTATUS {
				return fmt.Errorf("unexpected verb: %v", req.Verb)
			}
			_, err := io.WriteString(out, `OK {"transfer_id":"done1","directory":"/d","num_files":2,"total_size":500,"done":2,"done_size":500,"percent_files":100.0,"percent_bytes":100.0,"download_status":{"started":0,"running":0,"done":2,"missing":0}}`+"\r\n")
			return err
		})
		defer srv.Close()

		var stdout bytes.Buffer
		var stderr bytes.Buffer
		code := RunCLI([]string{"status", "--tid", "done1", srv.URL}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("status poll: expected 0, got %d stderr=%s", code, stderr.String())
		}
		if !strings.Contains(stdout.String(), "transfer complete:") {
			t.Fatalf("expected completion output: %s", stdout.String())
		}
	})
}

func TestRunCLIUsageErrors(t *testing.T) {
	var stdout bytes.Buffer
	var stderr bytes.Buffer

	if code := RunCLI([]string{}, &stdout, &stderr); code != 2 {
		t.Fatalf("expected usage exit 2, got %d", code)
	}
	if code := RunCLI([]string{"bogus"}, &stdout, &stderr); code != 2 {
		t.Fatalf("expected usage exit 2 for unknown cmd, got %d", code)
	}
	// get requires at least a REMOTE_SRC
	if code := RunCLI([]string{"get"}, &stdout, &stderr); code != 2 {
		t.Fatalf("expected usage exit 2 for missing REMOTE_SRC on get, got %d", code)
	}
	// A schemeless or file:// source is now a local (daemonless) copy; a
	// nonexistent source fails with exit 1, not the old "not implemented" 2.
	if code := RunCLI([]string{"get", "/no/such/tx/local/src/xyz"}, &stdout, &stderr); code != 1 {
		t.Fatalf("expected exit 1 for nonexistent local get source, got %d", code)
	}
	if code := RunCLI([]string{"get", "file:///no/such/tx/local/src/xyz"}, &stdout, &stderr); code != 1 {
		t.Fatalf("expected exit 1 for nonexistent file:// get source, got %d", code)
	}
	if code := RunCLI([]string{"copy", "/no/such/tx/local/src/xyz", "/tmp/tx-local-dst-xyz"}, &stdout, &stderr); code != 1 {
		t.Fatalf("expected exit 1 for nonexistent local copy source, got %d", code)
	}
	stderr.Reset()
	if code := RunCLI([]string{"transfer", "--directory", "/tmp"}, &stdout, &stderr); code != 2 {
		t.Fatalf("expected usage exit 2 for removed transfer command, got %d", code)
	}
	if !strings.Contains(stderr.String(), "unknown command: transfer") {
		t.Fatalf("expected unknown transfer command, got: %s", stderr.String())
	}
	stderr.Reset()
	if code := RunCLI([]string{"start", "--probe-size", "bad"}, &stdout, &stderr); code != 2 {
		t.Fatalf("expected usage exit 2 for removed start command, got %d", code)
	}
	if !strings.Contains(stderr.String(), "unknown command: start") {
		t.Fatalf("expected unknown start command, got: %s", stderr.String())
	}
	stderr.Reset()
	if code := RunCLI([]string{"sync", "/tmp/dst"}, &stdout, &stderr); code != 2 {
		t.Fatalf("expected usage exit 2 for removed sync command, got %d", code)
	}
	if !strings.Contains(stderr.String(), "unknown command: sync") {
		t.Fatalf("expected unknown sync command, got: %s", stderr.String())
	}
	stderr.Reset()
	if code := runCopyCLI([]string{"--help"}, &stdout, &stderr); code != 0 {
		t.Fatalf("expected copy help exit 0, got %d", code)
	}
	copyHelp := stderr.String()
	if !strings.Contains(copyHelp, `--clean`) || !strings.Contains(copyHelp, `(default false)`) {
		t.Fatalf("expected bool default in copy help, got: %s", copyHelp)
	}
	if !strings.Contains(copyHelp, `--concurrency int`) || !strings.Contains(copyHelp, `(default 0)`) {
		t.Fatalf("expected int default in copy help, got: %s", copyHelp)
	}
	if !strings.Contains(copyHelp, `--progress-interval string`) {
		t.Fatalf("expected progress-interval in copy help, got: %s", copyHelp)
	}
	lines := strings.Split(copyHelp, "\n")
	for _, line := range lines {
		if len(line) > 88 {
			t.Fatalf("expected copy help to wrap at 88 chars, got %d: %q", len(line), line)
		}
	}
	if !strings.Contains(copyHelp, "--verify string") {
		t.Fatalf("expected --verify string in copy help, got: %s", copyHelp)
	}
	if !strings.Contains(copyHelp, "--cache-load string") {
		t.Fatalf("expected --cache-load string in copy help, got: %s", copyHelp)
	}
	if strings.Contains(copyHelp, "--preserve-cache") || strings.Contains(copyHelp, "--with-cache-map") || strings.Contains(copyHelp, "--with-page-map") {
		t.Fatalf("expected old cache flags to be absent from copy help, got: %s", copyHelp)
	}
	stderr.Reset()
	if code := runCopyCLI([]string{"--preserve-cache", "tx://127.0.0.1:1/remote", "/tmp/dst"}, &stdout, &stderr); code != 2 {
		t.Fatalf("expected usage exit 2 for removed --preserve-cache flag, got %d", code)
	}
	if !strings.Contains(stderr.String(), "flag provided but not defined: -preserve-cache") {
		t.Fatalf("expected removed --preserve-cache flag error, got: %s", stderr.String())
	}
	stderr.Reset()
	if code := runCopyCLI([]string{"--with-cache-map", "tx://127.0.0.1:1/remote", "/tmp/dst"}, &stdout, &stderr); code != 2 {
		t.Fatalf("expected usage exit 2 for removed --with-cache-map flag, got %d", code)
	}
	if !strings.Contains(stderr.String(), "flag provided but not defined: -with-cache-map") {
		t.Fatalf("expected removed --with-cache-map flag error, got: %s", stderr.String())
	}
	stderr.Reset()
	if code := runCopyCLI([]string{"--with-page-map", "tx://127.0.0.1:1/remote", "/tmp/dst"}, &stdout, &stderr); code != 2 {
		t.Fatalf("expected usage exit 2 for removed --with-page-map flag, got %d", code)
	}
	if !strings.Contains(stderr.String(), "flag provided but not defined: -with-page-map") {
		t.Fatalf("expected removed --with-page-map flag error, got: %s", stderr.String())
	}
	stderr.Reset()
	if code := runCopyCLI([]string{"--compress", "bogus", "tx://127.0.0.1:1/remote", "/tmp/dst"}, &stdout, &stderr); code != 2 {
		t.Fatalf("expected usage exit 2 for invalid --compress, got %d", code)
	}
	if !strings.Contains(stderr.String(), "invalid --compress: unsupported --compress value") {
		t.Fatalf("expected invalid --compress error, got: %s", stderr.String())
	}
	stderr.Reset()
	if code := runCopyCLI([]string{"--comp", "lz4", "tx://127.0.0.1:1/remote", "/tmp/dst"}, &stdout, &stderr); code != 2 {
		t.Fatalf("expected usage exit 2 for removed --comp flag, got %d", code)
	}
	if !strings.Contains(stderr.String(), "flag provided but not defined: -comp") {
		t.Fatalf("expected removed --comp flag error, got: %s", stderr.String())
	}
	stderr.Reset()
	if code := runCopyCLI([]string{"--per-file", "tx://127.0.0.1:1/remote", "/tmp/dst"}, &stdout, &stderr); code != 2 {
		t.Fatalf("expected usage exit 2 for removed --per-file flag, got %d", code)
	}
	if !strings.Contains(stderr.String(), "flag provided but not defined: -per-file") {
		t.Fatalf("expected removed --per-file flag error, got: %s", stderr.String())
	}
	stderr.Reset()
	if code := runCopyCLI([]string{"--probe-bytes", "1B", "tx://127.0.0.1:1/remote", "/tmp/dst"}, &stdout, &stderr); code != 2 {
		t.Fatalf("expected usage exit 2 for removed --probe-bytes flag, got %d", code)
	}
	if !strings.Contains(stderr.String(), "flag provided but not defined: -probe-bytes") {
		t.Fatalf("expected removed --probe-bytes flag error, got: %s", stderr.String())
	}
	stderr.Reset()
	if code := runCopyCLI([]string{"--probe-size", "bad", "tx://127.0.0.1:1/remote", "/tmp/dst"}, &stdout, &stderr); code != 2 {
		t.Fatalf("expected usage exit 2 for invalid --probe-size, got %d", code)
	}
	if !strings.Contains(stderr.String(), "invalid --probe-size") {
		t.Fatalf("expected invalid --probe-size error, got: %s", stderr.String())
	}
	stderr.Reset()
	if code := runCopyCLI([]string{"--progress-interval", "bad", "tx://127.0.0.1:1/remote", "/tmp/dst"}, &stdout, &stderr); code != 2 {
		t.Fatalf("expected usage exit 2 for invalid --progress-interval, got %d", code)
	}
	if !strings.Contains(stderr.String(), "invalid --progress-interval") {
		t.Fatalf("expected invalid --progress-interval error, got: %s", stderr.String())
	}
	stderr.Reset()
	if code := runCopyCLI([]string{"--cache-load", "0s", "tx://127.0.0.1:1/remote", "/tmp/dst"}, &stdout, &stderr); code != 2 {
		t.Fatalf("expected usage exit 2 for invalid --cache-load, got %d", code)
	}
	if !strings.Contains(stderr.String(), "invalid --cache-load") {
		t.Fatalf("expected invalid --cache-load error, got: %s", stderr.String())
	}
	stderr.Reset()
	if code := runCopyCLI([]string{"--mode", "gentle", "--cache-load", "full", "tx://127.0.0.1:1/remote", "/tmp/dst"}, &stdout, &stderr); code != 2 {
		t.Fatalf("expected usage exit 2 for gentle cache-load combo, got %d", code)
	}
	if !strings.Contains(stderr.String(), "--cache-load cannot be used with --mode gentle") {
		t.Fatalf("expected invalid gentle/cache-load combo error, got: %s", stderr.String())
	}
	stderr.Reset()
	if code := runCopyCLI([]string{"--verify", "5%data", "--skip-fetch", "tx://127.0.0.1:1/remote", "/tmp/dst"}, &stdout, &stderr); code != 2 {
		t.Fatalf("expected usage exit 2 for invalid verify/skip-fetch combo, got %d", code)
	}
	if !strings.Contains(stderr.String(), "--verify N%data/full cannot be used with --skip-fetch or --skip-write") {
		t.Fatalf("expected invalid verify data error, got: %s", stderr.String())
	}
	stderr.Reset()
	if code := runCopyCLI([]string{"--verify", "0s", "tx://127.0.0.1:1/remote", "/tmp/dst"}, &stdout, &stderr); code != 2 {
		t.Fatalf("expected usage exit 2 for zero duration verify, got %d", code)
	}
	if !strings.Contains(stderr.String(), "invalid --verify") {
		t.Fatalf("expected invalid --verify error for 0s, got: %s", stderr.String())
	}
	stderr.Reset()
	if code := runCopyCLI([]string{"--verify", "30s", "--skip-fetch", "tx://127.0.0.1:1/remote", "/tmp/dst"}, &stdout, &stderr); code != 2 {
		t.Fatalf("expected usage exit 2 for verify duration with skip-fetch, got %d", code)
	}
	if !strings.Contains(stderr.String(), "--verify N%data/full cannot be used with --skip-fetch or --skip-write") {
		t.Fatalf("expected invalid verify/skip-fetch combo error, got: %s", stderr.String())
	}
	stderr.Reset()
	if code := RunCLI([]string{"get", "/abs/path/that/does/not/exist/xyz"}, &stdout, &stderr); code != 1 {
		t.Fatalf("expected exit 1 for nonexistent local get source, got %d", code)
	}
	stderr.Reset()
	if code := RunCLI([]string{"help"}, &stdout, &stderr); code != 0 {
		t.Fatalf("expected help exit 0, got %d", code)
	}
	if !strings.Contains(stderr.String(), "  copy") || strings.Contains(stderr.String(), "\n  transfer") || strings.Contains(stderr.String(), "\n  start") || strings.Contains(stderr.String(), "\n  sync") {
		t.Fatalf("expected top-level help to mention copy only, got: %s", stderr.String())
	}
}

func TestVerboseProgressReporterIncludesAckedBytes(t *testing.T) {
	var stderr bytes.Buffer
	reporter := newVerboseProgressReporter(&stderr)
	t0 := time.Unix(0, 0)

	reporter.ReportUpdate(tx.DownloadProgressUpdate{
		FileID:      42,
		CopiedBytes: 20,
		TargetBytes: 100,
		UpdateTime:  t0,
	})
	reporter.ReportUpdate(tx.DownloadProgressUpdate{
		FileID:      42,
		AckBytes:    10,
		TargetBytes: 100,
		UpdateTime:  t0.Add(500 * time.Millisecond),
	})
	reporter.ReportUpdate(tx.DownloadProgressUpdate{
		FileID:      42,
		CopiedBytes: 40,
		TargetBytes: 100,
		UpdateTime:  t0.Add(1 * time.Second),
	})

	lines := strings.Split(strings.TrimSpace(stderr.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 progress lines, got %d: %q", len(lines), stderr.String())
	}
	if got := lines[0]; !strings.Contains(got, "file progress[42]: 20% bytes=") || !strings.Contains(got, "20 B/") || !strings.Contains(got, "[       0 B]") {
		t.Fatalf("unexpected first progress line: %q", got)
	}
	if got := lines[1]; !strings.Contains(got, "file progress[42]: 40% bytes=") || !strings.Contains(got, "40 B/") || !strings.Contains(got, "[      10 B]") {
		t.Fatalf("unexpected second progress line: %q", got)
	}
	for _, line := range lines {
		if strings.Contains(line, "tid=") {
			t.Fatalf("progress line should not include tid: %q", line)
		}
	}
}

func TestVerboseProgressReporterTimeCadenceAndCompletion(t *testing.T) {
	var stderr bytes.Buffer
	reporter := newVerboseProgressReporter(&stderr)
	t0 := time.Unix(0, 0)

	reporter.ReportUpdate(tx.DownloadProgressUpdate{
		FileID:      7,
		CopiedBytes: 5,
		TargetBytes: 100,
		UpdateTime:  t0,
	})
	reporter.ReportUpdate(tx.DownloadProgressUpdate{
		FileID:      7,
		CopiedBytes: 10,
		TargetBytes: 100,
		UpdateTime:  t0.Add(2 * time.Second),
	})
	reporter.ReportUpdate(tx.DownloadProgressUpdate{
		FileID:      7,
		CopiedBytes: 100,
		TargetBytes: 100,
		UpdateTime:  t0.Add(3 * time.Second),
	})

	lines := strings.Split(strings.TrimSpace(stderr.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 progress lines, got %d: %q", len(lines), stderr.String())
	}
	if got := lines[0]; !strings.Contains(got, "file progress[7]: 10% ") {
		t.Fatalf("expected timed 10%% line, got %q", got)
	}
	if got := lines[1]; !strings.Contains(got, "file progress[7]: 100% ") {
		t.Fatalf("expected final 100%% line, got %q", got)
	}
}

func TestVerboseProgressReporterConcurrentUse(t *testing.T) {
	var stderr bytes.Buffer
	reporter := newVerboseProgressReporter(&stderr)
	start := time.Unix(0, 0)

	var wg sync.WaitGroup
	runFile := func(fileID uint64) {
		defer wg.Done()
		for pct := int64(20); pct <= 100; pct += 20 {
			copied := pct
			reporter.ReportUpdate(tx.DownloadProgressUpdate{
				FileID:      fileID,
				CopiedBytes: copied,
				TargetBytes: 100,
				UpdateTime:  start.Add(time.Duration(copied) * time.Millisecond),
			})
			reporter.ReportUpdate(tx.DownloadProgressUpdate{
				FileID:      fileID,
				AckBytes:    copied / 2,
				TargetBytes: 100,
				UpdateTime:  start.Add(time.Duration(copied)*time.Millisecond + 500*time.Microsecond),
			})
		}
	}

	wg.Add(2)
	go runFile(1)
	go runFile(2)
	wg.Wait()

	out := stderr.String()
	if !strings.Contains(out, "file progress[1]: ") {
		t.Fatalf("expected fd=1 progress lines, got %q", out)
	}
	if !strings.Contains(out, "file progress[2]: ") {
		t.Fatalf("expected fd=2 progress lines, got %q", out)
	}
}

func TestProgressTotalsCountsResumedBaseline(t *testing.T) {
	entries := []tx.ManifestEntry{
		// Fully complete file from a prior run.
		{ID: 0, Size: 100, Type: encoding.EntryTypeFile, Progress: tx.ManifestProgress{AckBytes: 100, MetadataDone: true}},
		// Partial file (12% acked, no metadata yet).
		{ID: 1, Size: 50, Type: encoding.EntryTypeFile, Progress: tx.ManifestProgress{AckBytes: 6}},
		// Untouched file.
		{ID: 2, Size: 200, Type: encoding.EntryTypeFile},
		// Non-file entries should be ignored entirely.
		{ID: 3, Size: 999, Type: encoding.EntryTypeDir},
		{ID: 4, Size: 999, Type: encoding.EntryTypeSymlink},
	}
	totalBytes, totalFiles, priorBytes, priorFiles := progressTotals(entries)
	if totalBytes != 350 {
		t.Errorf("totalBytes: got %d want 350", totalBytes)
	}
	if totalFiles != 3 {
		t.Errorf("totalFiles: got %d want 3", totalFiles)
	}
	if priorBytes != 106 {
		t.Errorf("priorBytes: got %d want 106", priorBytes)
	}
	if priorFiles != 1 {
		t.Errorf("priorFiles: got %d want 1", priorFiles)
	}
}

func TestProgressTotalsClampsOutOfRangeAckBytes(t *testing.T) {
	entries := []tx.ManifestEntry{
		// AckBytes negative — should clamp to 0.
		{ID: 0, Size: 10, Type: encoding.EntryTypeFile, Progress: tx.ManifestProgress{AckBytes: -5}},
		// AckBytes > Size — should clamp to Size and count as copied for the
		// resume baseline even if metadata still needs refresh.
		{ID: 1, Size: 10, Type: encoding.EntryTypeFile, Progress: tx.ManifestProgress{AckBytes: 999}},
	}
	totalBytes, totalFiles, priorBytes, priorFiles := progressTotals(entries)
	if totalBytes != 20 || totalFiles != 2 {
		t.Errorf("totals: got bytes=%d files=%d, want bytes=20 files=2", totalBytes, totalFiles)
	}
	if priorBytes != 10 {
		t.Errorf("priorBytes: got %d want 10 (0 + clamp 10)", priorBytes)
	}
	if priorFiles != 1 {
		t.Errorf("priorFiles: got %d want 1", priorFiles)
	}
}

// TestCollectPendingManifestWorkAgreesWithProgressTotals pins that every
// regular file is either prior work or pending, never both or neither, which
// is what validateResumeProgressTotals checks. A fresh empty file must be
// pending (it still needs SEND to create it and ACK to count it), even with
// noWrite; one whose metadata is done is prior work.
func TestCollectPendingManifestWorkAgreesWithProgressTotals(t *testing.T) {
	file := func(id uint64, size int64, ack int64, metaDone bool) tx.ManifestEntry {
		return tx.ManifestEntry{ID: id, Size: size, Type: encoding.EntryTypeFile, Progress: tx.ManifestProgress{AckBytes: ack, MetadataDone: metaDone}}
	}
	entries := []tx.ManifestEntry{
		file(1, 0, 0, false), // fresh empty file
		file(2, 0, 0, true),  // resumed empty file, already done
		file(3, 5, 0, false),
		file(4, 5, 5, true),
		file(5, 5, 5, false), // bytes done, metadata refresh pending
	}
	for _, noWrite := range []bool{false, true} {
		refresh := func(tx.ManifestEntry) error { return nil }
		pending, completed := collectPendingManifestWork(entries, noWrite, nil, refresh, nil)
		totalBytes, totalFiles, priorBytes, priorFiles := progressTotals(entries)
		if err := validateResumeProgressTotals(entries, pending, totalBytes, totalFiles, priorBytes, priorFiles); err != nil {
			t.Fatalf("noWrite=%v: %v", noWrite, err)
		}
		if uint64(completed) != priorFiles {
			t.Fatalf("noWrite=%v: completed=%d priorFiles=%d", noWrite, completed, priorFiles)
		}
		if !slices.ContainsFunc(pending.files, func(e tx.ManifestEntry) bool { return e.ID == 1 }) {
			t.Fatalf("noWrite=%v: fresh empty file is not pending: %+v", noWrite, pending.files)
		}
	}
}

type signalWriter struct {
	mu    sync.Mutex
	buf   bytes.Buffer
	wrote chan struct{}
	once  sync.Once
}

func newSignalWriter() *signalWriter {
	return &signalWriter{wrote: make(chan struct{})}
}

func (w *signalWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	n, err := w.buf.Write(p)
	w.once.Do(func() { close(w.wrote) })
	return n, err
}

func (w *signalWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

func TestVerboseStatusPollingUsesResumeFileBaseline(t *testing.T) {
	var statusCalls atomic.Int64
	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		if req.Verb != intftcp.VerbSTATUS {
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
		statusCalls.Add(1)
		_, err := io.WriteString(out, `OK {"transfer_id":"txresume","directory":"/r","num_files":10011,"total_size":500,"done":0,"done_size":0,"percent_files":0.0,"percent_bytes":0.0,"download_status":{"started":10011,"running":0,"done":0,"missing":0}}`+"\r\n")
		return err
	})
	defer srv.Close()

	client := tx.NewClient(srv.URL)
	defer client.Close()

	var copied atomic.Int64
	copied.Store(5 << 30)
	var doneFiles atomic.Uint64
	doneFiles.Store(4347)
	stderr := newSignalWriter()
	stop := startVerboseStatusPolling("txresume", client, &copied, 18<<30, &doneFiles, 10011, nil, stderr)

	select {
	case <-stderr.wrote:
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("timed out waiting for status progress; status calls=%d", statusCalls.Load())
	}
	stop()
	got := stderr.String()
	if !strings.Contains(got, "txfer-progress:[  4347/ 10011]") {
		t.Fatalf("expected resume file baseline in status progress, got: %s", got)
	}
	if !strings.Contains(got, "[  5.00 GiB/ 18.00 GiB]") {
		t.Fatalf("expected resume byte baseline in status progress, got: %s", got)
	}
}

// TestRunCLIStartProgressFileShowsResumedBytes guards against the bug where a
// partially-resumed transfer reported progress as 0% → (1-priorPct)% instead of
// priorPct% → 100%. The test forces a paced transfer so the progress writer's
// ticker fires mid-flight, then asserts every emitted progress line shows
// bytes.done >= priorBytes (i.e. progress never drops below the resume baseline).
func TestRunCLIStartProgressFileShowsResumedBytes(t *testing.T) {
	tmp := t.TempDir()
	manifestRaw := strings.Join([]string{
		"FM/1 txstartprogressresume mode=fast link-mbps=700 concurrency=1",
		"D0 0 0:100 0755 0:7:/remote",
		"F1 10 0:100 0644 0:5:a.txt",
		"",
	}, "\n")
	targetDir := setupTxState(t, tmp, manifestRaw, "1 5 0\n")
	stagingDir := filepath.Join(tmp, ".tx", "dst", "remote")
	if err := os.MkdirAll(stagingDir, 0o755); err != nil {
		t.Fatalf("mkdir staging: %v", err)
	}
	if err := os.WriteFile(filepath.Join(stagingDir, "a.txt"), []byte("hello"), 0o644); err != nil {
		t.Fatalf("write partial staging file: %v", err)
	}

	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbSEND:
			// Slow the response so the 1ms progress ticker fires at least once
			// before the final stop write forces 100%.
			time.Sleep(50 * time.Millisecond)
			_, err := io.WriteString(out, buildCLIFrame(1, []byte("world"), 5)+"OK\r\n")
			return err
		case intftcp.VerbACK:
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()

	progressPath := filepath.Join(tmp, "progress.txt")
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	code := runStartCLI(srv.URL, []string{
		"--progress=false",
		"--skip-fsync",
		"--concurrency", "1",
		"--ack-every", "1KiB",
		"--progress-path", progressPath,
		"--progress-interval", "1ms",
		targetDir,
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("start resume with progress file: expected 0, got %d\nstderr=%s", code, stderr.String())
	}

	raw, err := os.ReadFile(progressPath)
	if err != nil {
		t.Fatalf("read progress file: %v", err)
	}
	lines := strings.Split(strings.TrimRight(string(raw), "\n"), "\n")
	if len(lines) == 0 {
		t.Fatalf("empty progress file")
	}
	for i, line := range lines {
		if !strings.Contains(line, `"total":10`) {
			t.Errorf("line %d: expected bytes total=10, got %s", i, line)
		}
		// Pull bytes.done out of the JSON manually — simple substring check
		// avoids importing encoding/json just to assert >= 5.
		marker := `"bytes":{"done":`
		idx := strings.Index(line, marker)
		if idx < 0 {
			t.Fatalf("line %d: missing bytes.done: %s", i, line)
		}
		rest := line[idx+len(marker):]
		end := strings.IndexByte(rest, ',')
		if end < 0 {
			t.Fatalf("line %d: malformed bytes.done: %s", i, line)
		}
		done, err := strconv.ParseInt(rest[:end], 10, 64)
		if err != nil {
			t.Fatalf("line %d: parse bytes.done: %v", i, err)
		}
		if done < 5 {
			t.Errorf("line %d: bytes.done=%d should be >= 5 (resume baseline): %s", i, done, line)
		}
	}
}

// TestRunCLICopySharesOneClient runs the copy phases (transfer, start,
// converge, and metadata verification) and checks they share one client: the
// copy dials one pair of connection pools plus probes, where a client per
// phase would warm a pair of pools per phase. Data verification reuses the
// data pool, so its CXSUM requests add no dials.
func TestRunCLICopySharesOneClient(t *testing.T) {
	const concurrency = 4
	src := t.TempDir()
	for i := 0; i < 20; i++ {
		if err := os.WriteFile(filepath.Join(src, fmt.Sprintf("f%02d", i)), bytes.Repeat([]byte{byte(i)}, 4096), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	st := store.NewStore()
	t.Cleanup(st.Close)
	go func() {
		_ = intftcp.Serve(ln, intftcp.ServerOptions{
			Deps:             intftcp.NewRuntimeDeps(st, intftcp.WithRoot(src)),
			KeepAliveTimeout: 5 * time.Second,
		})
	}()
	t.Cleanup(func() { _ = ln.Close() })

	tmp := t.TempDir()
	statsPath := filepath.Join(tmp, "copy.json")
	var stdout, stderr bytes.Buffer
	if code := RunCLI([]string{"copy", "--progress=false", "--verify", "full", "--concurrency", strconv.Itoa(concurrency),
		"--stats", statsPath, "tx://" + ln.Addr().String() + "/", filepath.Join(tmp, "dst")}, &stdout, &stderr); code != 0 {
		t.Fatalf("copy exit %d: %s", code, stderr.String())
	}
	data, err := os.ReadFile(statsPath)
	if err != nil {
		t.Fatal(err)
	}
	var stats txstats.Client
	if err := json.Unmarshal(data, &stats); err != nil {
		t.Fatal(err)
	}
	// Two throughput probes (transfer and converge) fan out one connection
	// each plus one per server CPU, each later phase's discovery probe dials
	// one, and the two pools warm concurrency connections each.
	maxDials := int64(2*(runtime.NumCPU()+1) + 4 + 2*concurrency)
	if stats.Dials > maxDials {
		t.Fatalf("copy dialed %d connections, want at most %d: phases are not sharing one client", stats.Dials, maxDials)
	}
}

// TestRunCLIStatsEndToEnd runs copy and get with --stats against a real
// server writing its own --stats, and checks both sides describe the same
// transfers.
func TestRunCLIStatsEndToEnd(t *testing.T) {
	src := t.TempDir()
	for rel, body := range map[string]string{"a.txt": "hello", "sub/b.txt": strings.Repeat("x", 300_000), "sub/empty": ""} {
		full := filepath.Join(src, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	tmp := t.TempDir()
	sink := events.NewSink()
	serverStatsPath := filepath.Join(tmp, "server.jsonl")
	writer, err := txstats.NewServerWriter(serverStatsPath, sink)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	st := store.NewStore(store.WithEvents(sink))
	t.Cleanup(st.Close)
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = intftcp.Serve(ln, intftcp.ServerOptions{
			Deps:             intftcp.NewRuntimeDeps(st, intftcp.WithRoot(src)),
			Events:           sink,
			KeepAliveTimeout: time.Second,
		})
	}()
	addr := ln.Addr().String()

	run := func(args ...string) (int, string) {
		var stdout, stderr bytes.Buffer
		code := RunCLI(args, &stdout, &stderr)
		return code, stderr.String()
	}
	readClient := func(path string) txstats.Client {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var c txstats.Client
		if err := json.Unmarshal(data, &c); err != nil {
			t.Fatalf("parse %s: %v", data, err)
		}
		return c
	}

	copyStats := filepath.Join(tmp, "copy.json")
	copyEvents := filepath.Join(tmp, "copy.events.jsonl")
	if code, stderr := run("copy", "--progress=false", "--verify", "none", "--stats", copyStats,
		"-p", copyEvents, "-f", "events", "tx://"+addr+"/", filepath.Join(tmp, "dst")); code != 0 {
		t.Fatalf("copy exit %d: %s", code, stderr)
	}
	evData, err := os.ReadFile(copyEvents)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]int{}
	var last map[string]any
	for _, line := range strings.Split(strings.TrimSpace(string(evData)), "\n") {
		var e map[string]any
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			t.Fatalf("events line %q: %v", line, err)
		}
		seen[e["ev"].(string)]++
		last = e
	}
	if seen["run_start"] != 1 || seen["window"] == 0 || seen["file_done"] != 3 || seen["manifest_end"] == 0 || last["ev"] != "run_end" || last["status"] != "ok" {
		t.Fatalf("copy events %v, last %v", seen, last)
	}
	getStats := filepath.Join(tmp, "get.json")
	if code, stderr := run("get", "--progress=false", "--stats", getStats, "tx://"+addr+"/sub/b.txt", filepath.Join(tmp, "b.txt")); code != 0 {
		t.Fatalf("get exit %d: %s", code, stderr)
	}
	missStats := filepath.Join(tmp, "miss.json")
	if code, _ := run("get", "--progress=false", "--stats", missStats, "tx://"+addr+"/nope", filepath.Join(tmp, "nope")); code == 0 {
		t.Fatal("get of a missing file succeeded")
	}
	_ = ln.Close()
	<-served
	if err := writer.Close("test"); err != nil {
		t.Fatal(err)
	}

	cp := readClient(copyStats)
	if cp.Status != "ok" || cp.TID == "" || cp.Files != 3 || cp.Bytes != 300_005 || cp.LogicalBytes != 300_005 {
		t.Fatalf("copy stats %+v", cp)
	}
	if cp.Phases.Probe <= 0 || cp.Phases.Manifest <= 0 || cp.Phases.Data <= 0 || cp.Dials == 0 || len(cp.Windows) == 0 {
		t.Fatalf("copy stats missing phases or counters: %+v", cp)
	}
	gt := readClient(getStats)
	if gt.Status != "ok" || gt.TID == "" || gt.TID == cp.TID || gt.Bytes != 300_000 {
		t.Fatalf("get stats %+v", gt)
	}
	miss := readClient(missStats)
	if miss.Status != "error" || miss.TID != "" || miss.RequestErrors == 0 || !strings.Contains(miss.Error, "does not exist") {
		t.Fatalf("failed get stats %+v", miss)
	}

	data, err := os.ReadFile(serverStatsPath)
	if err != nil {
		t.Fatal(err)
	}
	recs := map[string]map[string]txstats.ServerRecord{}
	var process *txstats.ServerRecord
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var r txstats.ServerRecord
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("parse %q: %v", line, err)
		}
		if r.Rec == txstats.RecProcess {
			process = &r
			continue
		}
		if recs[r.TID] == nil {
			recs[r.TID] = map[string]txstats.ServerRecord{}
		}
		recs[r.TID][r.Rec] = r
	}
	if start := recs[cp.TID][txstats.RecStart]; start.Path != "/" {
		t.Fatalf("copy start record %+v", start)
	}
	end := recs[cp.TID][txstats.RecEnd]
	if end.Complete == nil || !*end.Complete || end.Files != 3 || end.Bytes != 300_005 || end.LogicalBytes != 300_005 || len(end.SendPath) == 0 {
		t.Fatalf("copy end record %+v", end)
	}
	if start := recs[gt.TID][txstats.RecStart]; start.Path != "/sub/b.txt" {
		t.Fatalf("get start record should carry the file name: %+v", start)
	}
	if process == nil || process.ConnsAccepted == 0 || process.PeakConns == 0 || process.Transfers != 2 || process.Exit != "test" {
		t.Fatalf("process record %+v", process)
	}
}

func TestRootErrorSkipsCancellations(t *testing.T) {
	canceled := fmt.Errorf("batch first-id=1: dial tcp: %w", context.Canceled)
	opCanceled := errors.New("batch first-id=2: dial tcp 1.2.3.4:3453: operation was canceled")
	root := errors.New("batch first-id=3: dial tcp 1.2.3.4:3453: connect: cannot assign requested address")
	if got := rootError([]error{canceled, opCanceled, root}); got != root {
		t.Fatalf("rootError = %v", got)
	}
	if got := rootError([]error{opCanceled}); got != opCanceled {
		t.Fatalf("all-canceled rootError = %v", got)
	}
}

func TestClientAuthFlagPrecedence(t *testing.T) {
	tokenA := strings.Repeat("a", 40)
	tokenB := strings.Repeat("b", 40)
	envToken := strings.Repeat("e", 40)
	dir := t.TempDir()
	fileA := filepath.Join(dir, "a.token")
	if err := os.WriteFile(fileA, []byte(tokenA+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	badFile := filepath.Join(dir, "bad.token")
	if err := os.WriteFile(badFile, []byte(tokenA+"\n"+tokenB+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	keys := t.TempDir()
	server, _ := age.GenerateX25519Identity()
	serverFile := filepath.Join(dir, "server.age")
	if err := os.WriteFile(serverFile, []byte(server.Recipient().String()+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Only TX_AUTH_TOKEN is set; resolve also reads the TX_FAULTS_* variables.
	env := func(v string, set bool) func(string) (string, bool) {
		return func(key string) (string, bool) {
			if key != envAuthToken {
				return "", false
			}
			return v, set
		}
	}
	for _, tc := range []struct {
		name    string
		flags   clientAuthFlags
		env     func(string) (string, bool)
		tokens  []string
		encMode string
		age     bool
		server  string // the required server recipient
		wantErr bool
	}{
		{name: "nothing is plaintext", env: env("", false), encMode: ""},
		{name: "encrypt alone uses an in-memory key", flags: clientAuthFlags{encrypt: "aes"}, env: env("", false), encMode: "aes"},
		{name: "tokens keep their order", flags: clientAuthFlags{tokens: []string{tokenB, tokenA}}, env: env(envToken, true), tokens: []string{tokenB, tokenA}, encMode: "auto"},
		{name: "token file", flags: clientAuthFlags{tokenFiles: []string{fileA}}, env: env("", false), tokens: []string{tokenA}, encMode: "auto"},
		{name: "environment token", env: env(envToken, true), tokens: []string{envToken}, encMode: "auto"},
		{name: "--keys suppresses the environment", flags: clientAuthFlags{keysDir: keys}, env: env(envToken, true), age: true, encMode: "auto"},
		{name: "--encrypt none suppresses the environment", flags: clientAuthFlags{encrypt: "none"}, env: env(envToken, true), encMode: ""},
		{name: "token plus keys", flags: clientAuthFlags{tokens: []string{tokenA}, keysDir: keys}, env: env("", false), tokens: []string{tokenA}, age: true, encMode: "auto"},
		{name: "server recipient", flags: clientAuthFlags{encrypt: "auto", serverRecipient: server.Recipient().String()}, env: env("", false), encMode: "auto", server: server.Recipient().String()},
		{name: "server recipient file", flags: clientAuthFlags{encrypt: "auto", serverRecipientFile: serverFile}, env: env("", false), encMode: "auto", server: server.Recipient().String()},
		{name: "token with server recipient", flags: clientAuthFlags{tokens: []string{tokenA}, serverRecipient: server.Recipient().String()}, env: env("", false), tokens: []string{tokenA}, encMode: "auto", server: server.Recipient().String()},
		{name: "token and token file", flags: clientAuthFlags{tokens: []string{tokenA}, tokenFiles: []string{fileA}}, env: env("", false), wantErr: true},
		{name: "none with a token", flags: clientAuthFlags{encrypt: "none", tokens: []string{tokenA}}, env: env("", false), wantErr: true},
		{name: "empty environment", env: env("", true), wantErr: true},
		{name: "short token", flags: clientAuthFlags{tokens: []string{"short"}}, env: env("", false), wantErr: true},
		{name: "recipient as token", flags: clientAuthFlags{tokens: []string{server.Recipient().String()}}, env: env("", false), wantErr: true},
		{name: "two-line token file", flags: clientAuthFlags{tokenFiles: []string{badFile}}, env: env("", false), wantErr: true},
		{name: "server recipient implies encryption", flags: clientAuthFlags{serverRecipient: server.Recipient().String()}, env: env("", false), encMode: "auto", server: server.Recipient().String()},
		{name: "server recipient with encrypt none", flags: clientAuthFlags{encrypt: "none", serverRecipient: server.Recipient().String()}, env: env("", false), wantErr: true},
		{name: "server recipient and file", flags: clientAuthFlags{encrypt: "auto", serverRecipient: server.Recipient().String(), serverRecipientFile: serverFile}, env: env("", false), wantErr: true},
		{name: "server private key as recipient", flags: clientAuthFlags{encrypt: "auto", serverRecipient: server.String()}, env: env("", false), wantErr: true},
		{name: "bad encrypt", flags: clientAuthFlags{encrypt: "des"}, env: env("", false), wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.flags.resolve(tc.env)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("resolve accepted %+v", tc.flags)
				}
				for _, secret := range []string{tokenA, tokenB, envToken} {
					if strings.Contains(err.Error(), secret) {
						t.Fatalf("error echoes a token: %v", err)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("resolve: %v", err)
			}
			if got.encMode != tc.encMode || strings.Join(got.tokens, ",") != strings.Join(tc.tokens, ",") || (got.ageIdentity != "") != tc.age ||
				got.serverRecipient != tc.server {
				t.Fatalf("resolve = %+v", got)
			}
		})
	}
}

// precreateTree writes a source tree with nested directories, empty files,
// and files of several sizes, and returns each file's contents by path.
func precreateTree(t *testing.T, src string) map[string][]byte {
	t.Helper()
	mtime := time.Unix(1_700_000_000, 0)
	files := map[string][]byte{}
	for i := range 150 {
		var data []byte
		switch i % 5 {
		case 1:
			data = []byte(fmt.Sprintf("file %d", i))
		case 2:
			data = patternBytes(70<<10 + i)
		}
		name := fmt.Sprintf("flat/f%03d", i)
		if i%7 == 0 {
			name = fmt.Sprintf("a/b/c%d/f%03d", i%3, i)
		}
		files[name] = data
	}
	for name, data := range files {
		full := filepath.Join(src, filepath.FromSlash(name))
		writeLocalTestFile(t, full, data)
		if err := os.Chmod(full, 0o640); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(full, mtime, mtime); err != nil {
			t.Fatal(err)
		}
	}
	return files
}

func checkPrecreateTree(t *testing.T, dst string, files map[string][]byte) {
	t.Helper()
	for name, want := range files {
		full := filepath.Join(dst, filepath.FromSlash(name))
		got, err := os.ReadFile(full)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("%s: %d bytes (err %v), want %d", name, len(got), err, len(want))
		}
		info, err := os.Stat(full)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0o640 || !info.ModTime().Equal(time.Unix(1_700_000_000, 0)) {
			t.Fatalf("%s: mode %v mtime %v, want the source's", name, info.Mode().Perm(), info.ModTime())
		}
	}
}

var precreateLine = regexp.MustCompile(`txfer-precreate: created=(\d+) existed=(\d+) failed=(\d+) skipped=(\d+)`)

// precreateCounts returns the counts of the txfer-precreate line, or nil
// when the run did not pre-create.
func precreateCounts(t *testing.T, stderr string) []int {
	t.Helper()
	m := precreateLine.FindStringSubmatch(stderr)
	if m == nil {
		return nil
	}
	var counts []int
	for _, v := range m[1:] {
		n, err := strconv.Atoi(v)
		if err != nil {
			t.Fatal(err)
		}
		counts = append(counts, n)
	}
	return counts
}

// noPrecreators fails if a pre-create goroutine is still running.
func noPrecreators(t *testing.T) {
	t.Helper()
	buf := make([]byte, 1<<20)
	if stacks := string(buf[:runtime.Stack(buf, true)]); strings.Contains(stacks, "(*precreator).work") {
		t.Fatalf("a pre-create goroutine outlived the manifest fetch:\n%s", stacks)
	}
}

// TestRunCLICopyPrecreatesDestination copies a fresh tree from a real server
// and checks the pre-created files end up with their source contents and
// metadata, through both a plain run and one whose every pre-create open
// fails, which the data path must make up for.
// TestRunCLICopyRepairsStaleRoot checks that a copy into a destination whose
// files all match still repairs a root directory whose mode or mtime drifted,
// as a run whose directory metadata step failed leaves it. The root is not
// among the manifest's entries, so the delta alone never sees it.
func TestRunCLICopyRepairsStaleRoot(t *testing.T) {
	for _, env := range []string{faults.EnvSeed, faults.EnvProfile, faults.EnvNet, faults.EnvMsg, faults.EnvDisk, faults.EnvSys} {
		t.Setenv(env, "")
	}
	src := t.TempDir()
	if err := os.WriteFile(filepath.Join(src, "a.txt"), []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}
	srcTime := time.Unix(1_600_000_000, 0)
	if err := os.Chtimes(src, srcTime, srcTime); err != nil {
		t.Fatal(err)
	}
	addr, _, _ := startRealCLIServer(t, src, 0)
	dst := filepath.Join(t.TempDir(), "dst")
	copyArgs := []string{"copy", "-y", "--progress=false", "--skip-fsync", "--verify", "meta", "tx://" + addr + "/", dst}
	var stdout, stderr bytes.Buffer
	if code := RunCLI(copyArgs, &stdout, &stderr); code != 0 {
		t.Fatalf("first copy exit %d: %s", code, stderr.String())
	}
	for _, tc := range []struct {
		name  string
		drift func(t *testing.T)
	}{
		{"mtime", func(t *testing.T) {
			if err := os.Chtimes(dst, time.Now(), time.Now()); err != nil {
				t.Fatal(err)
			}
		}},
		{"mode", func(t *testing.T) {
			if err := os.Chmod(dst, 0o700); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.drift(t)
			stdout.Reset()
			stderr.Reset()
			if code := RunCLI(copyArgs, &stdout, &stderr); code != 0 {
				t.Fatalf("copy after root drift exit %d: %s", code, stderr.String())
			}
			if !strings.Contains(stderr.String(), "reapplied the root directory's mode and mtime") {
				t.Fatalf("copy did not report repairing the root: %s", stderr.String())
			}
			want, err := os.Lstat(src)
			if err != nil {
				t.Fatal(err)
			}
			got, err := os.Lstat(dst)
			if err != nil {
				t.Fatal(err)
			}
			if !got.ModTime().Equal(want.ModTime()) || got.Mode() != want.Mode() {
				t.Fatalf("root is mode %v mtime %v, want mode %v mtime %v", got.Mode(), got.ModTime(), want.Mode(), want.ModTime())
			}
		})
	}
}

func TestRunCLICopyPrecreatesDestination(t *testing.T) {
	for _, env := range []string{faults.EnvSeed, faults.EnvProfile, faults.EnvNet, faults.EnvMsg, faults.EnvDisk, faults.EnvSys} {
		t.Setenv(env, "")
	}
	src := t.TempDir()
	files := precreateTree(t, src)
	addr, _, _ := startRealCLIServer(t, src, 0)
	for _, tc := range []struct {
		name string
		disk string
	}{
		{"clean", ""},
		{"every pre-create fails", "open.eio=1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.disk != "" {
				t.Setenv(faults.EnvSeed, "1")
				t.Setenv(faults.EnvDisk, tc.disk)
			}
			dst := filepath.Join(t.TempDir(), "dst")
			var stdout, stderr bytes.Buffer
			code := RunCLI([]string{"copy", "--progress=false", "--skip-fsync", "--verify", "none", "tx://" + addr + "/", dst}, &stdout, &stderr)
			if code != 0 {
				t.Fatalf("copy exit %d: %s", code, stderr.String())
			}
			noPrecreators(t)
			checkPrecreateTree(t, dst, files)
			counts := precreateCounts(t, stderr.String())
			if counts == nil {
				t.Fatalf("a fresh copy did not pre-create: %s", stderr.String())
			}
			// Counts are created, existed, failed, skipped. Entries still
			// queued when the manifest ends are skipped, so only a lower
			// bound on the work done holds.
			if tc.disk == "" && (counts[0] == 0 || counts[2] != 0) {
				t.Fatalf("pre-create counts %v, want some created and none failed", counts)
			}
			if tc.disk != "" && counts[2] == 0 {
				t.Fatalf("pre-create counts %v, want the injected open failures", counts)
			}
		})
	}
}

// TestRunCLICopyPrecreateSkipsResume checks that a resume, which refreshes
// its manifest with SYNC, never pre-creates, and that its partial staging file
// still holds its bytes when the data phase asks for the rest.
func TestRunCLICopyPrecreateSkipsResume(t *testing.T) {
	tmp := t.TempDir()
	payload := []byte("helloworld")
	const partial = 5
	entry := buildTestManifestEntry(1, int64(len(payload)), 100, 0o644, "a.txt")
	targetDir := setupTxState(t, tmp, buildTestManifestRaw("txcopy-resume", []string{entry}), "1 5 0\n")
	staged := filepath.Join(tmp, ".tx", "dst", "remote", "a.txt")
	writeLocalTestFile(t, staged, payload[:partial])
	meta := &tx.FileTrailerMetadata{Size: int64(len(payload)), MtimeNS: 100, Mode: "0644"}
	var stagedAtSend []byte
	srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
		switch req.Verb {
		case intftcp.VerbPROBE:
			return writeCLIProbeResponse(req, out)
		case intftcp.VerbSYNC:
			return writeSyncResponse(out, "txcopy-resume2", []string{entry}, nil)
		case intftcp.VerbSEND:
			stagedAtSend, _ = os.ReadFile(staged)
			_, err := io.WriteString(out, buildCLIFrameWithMetadata(1, payload[partial:], partial, meta))
			return err
		case intftcp.VerbACK:
			_, err := io.WriteString(out, "OK\r\n")
			return err
		default:
			return fmt.Errorf("unexpected verb: %v", req.Verb)
		}
	})
	defer srv.Close()
	var stdout, stderr bytes.Buffer
	if code := RunCLI([]string{"copy", "--progress=false", "tx://" + srv.URL + "/remote", targetDir}, &stdout, &stderr); code != 0 {
		t.Fatalf("copy resume exit %d: %s", code, stderr.String())
	}
	if counts := precreateCounts(t, stderr.String()); counts != nil {
		t.Fatalf("a resume pre-created files: %v", counts)
	}
	if !bytes.Equal(stagedAtSend, payload[:partial]) {
		t.Fatalf("staging file held %q at SEND, want the partial %q", stagedAtSend, payload[:partial])
	}
	if got, err := os.ReadFile(filepath.Join(targetDir, "a.txt")); err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("resumed file = %q (err %v), want %q", got, err, payload)
	}
}

// TestRunCLICopyPrecreateFailedManifestCleansUp checks that a manifest that
// fails after some entries arrived, whether it turns invalid or the server
// ends it with an error, stops every pre-create goroutine and leaves no
// pre-created file for the next run to find.
func TestRunCLICopyPrecreateFailedManifestCleansUp(t *testing.T) {
	var entries []string
	for i := range 200 {
		entries = append(entries, buildTestManifestEntry(uint64(i+1), 5, 100, 0o644, fmt.Sprintf("f%03d", i)))
	}
	for _, tc := range []struct {
		name string
		body func(io.Writer) error
	}{
		{"invalid manifest", func(out io.Writer) error {
			// A repeated ID after valid entries fails validation.
			bad := append(append([]string(nil), entries...), buildTestManifestEntry(3, 5, 100, 0o644, "dup"))
			if err := writeManifestResponse(out, buildTestManifestRaw("tx-bad", bad)); err != nil {
				return err
			}
			_, err := io.WriteString(out, "OK\r\n")
			return err
		}},
		{"server error mid-manifest", func(out io.Writer) error {
			cw := encoding.NewFramedBodyWriter(out, encoding.EncodingZstd, 512, 0)
			if _, err := io.WriteString(cw, buildTestManifestRaw("tx-cut", entries)); err != nil {
				return err
			}
			// Frames went out; end the body with an error instead of its
			// terminal frame.
			_, err := io.WriteString(out, "ERR INTERNAL walk failed\r\n")
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			targetDir := filepath.Join(tmp, "dst")
			srv := newFTCPTestServer(t, func(req intftcp.Request, out io.Writer) error {
				switch req.Verb {
				case intftcp.VerbPROBE:
					return writeCLIProbeResponse(req, out)
				case intftcp.VerbTXFER:
					return tc.body(out)
				default:
					return fmt.Errorf("unexpected verb: %v", req.Verb)
				}
			})
			defer srv.Close()
			var stdout, stderr bytes.Buffer
			if code := RunCLI([]string{"copy", "--progress=false", "tx://" + srv.URL + "/remote", targetDir}, &stdout, &stderr); code == 0 {
				t.Fatalf("copy of a failed manifest exit 0: %s", stderr.String())
			}
			noPrecreators(t)
			if precreateCounts(t, stderr.String()) == nil {
				t.Fatalf("copy did not pre-create: %s", stderr.String())
			}
			staging := filepath.Join(tmp, ".tx", "dst", "remote")
			if _, err := os.Stat(staging); !os.IsNotExist(err) {
				t.Fatalf("staging directory survives a failed manifest: %v", err)
			}
			if _, err := os.Stat(filepath.Join(tmp, ".tx", "dst", "manifest.server.zst")); !os.IsNotExist(err) {
				t.Fatalf("a failed manifest was saved: %v", err)
			}
		})
	}
}

// TestPrecreatorNeverClobbers checks the pre-creator's own guards: it will not
// start in a root that already exists, and in its own root it leaves existing
// files untouched, refuses paths that leave the root, and creates parents a
// file's directory entry has not made yet.
func TestPrecreatorNeverClobbers(t *testing.T) {
	existing := t.TempDir()
	if p := startPrecreate(existing, nil); p != nil {
		p.close()
		t.Fatal("pre-create started in a root that already existed")
	}
	root := filepath.Join(t.TempDir(), "stage")
	p := startPrecreate(root, nil)
	if p == nil {
		t.Fatal("pre-create did not start in a fresh root")
	}
	writeLocalTestFile(t, filepath.Join(root, "kept"), []byte("data"))
	for i, path := range []string{"kept", "../escape", "deep/er/new", "new"} {
		p.create(precreateJob{id: uint64(i + 1), path: path})
	}
	p.close()
	if got, err := os.ReadFile(filepath.Join(root, "kept")); err != nil || string(got) != "data" {
		t.Fatalf("existing file = %q (err %v), want it untouched", got, err)
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(root), "escape")); !os.IsNotExist(err) {
		t.Fatalf("pre-create wrote outside its root: %v", err)
	}
	for _, path := range []string{"deep/er/new", "new"} {
		if info, err := os.Stat(filepath.Join(root, filepath.FromSlash(path))); err != nil || info.Size() != 0 {
			t.Fatalf("%s not pre-created empty: %v", path, err)
		}
	}
	if created, existed, failed, _ := p.counts(); created != 2 || existed != 1 || failed != 1 {
		t.Fatalf("counts created=%d existed=%d failed=%d, want 2, 1, 1", created, existed, failed)
	}
}

// TestRunCLICopyFreshRemovesStaleStaging leaves a staging directory with no
// saved server manifest, as a copy killed during its manifest fetch does,
// holding a stray empty file and a directory where a source file belongs.
// A fresh copy must not carry either into the destination.
func TestRunCLICopyFreshRemovesStaleStaging(t *testing.T) {
	src := t.TempDir()
	files := precreateTree(t, src)
	addr, _, _ := startRealCLIServer(t, src, 0)
	tmp := t.TempDir()
	dst := filepath.Join(tmp, "dst")
	staging := filepath.Join(tmp, ".tx", "dst", "remote")
	writeLocalTestFile(t, filepath.Join(staging, "stray"), nil)
	if err := os.MkdirAll(filepath.Join(staging, "flat", "f001"), 0o755); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	if code := RunCLI([]string{"copy", "--progress=false", "--skip-fsync", "--verify", "none", "tx://" + addr + "/", dst}, &stdout, &stderr); code != 0 {
		t.Fatalf("copy exit %d: %s", code, stderr.String())
	}
	checkPrecreateTree(t, dst, files)
	var got []string
	if err := filepath.WalkDir(dst, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(dst, path)
		got = append(got, filepath.ToSlash(rel))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if len(got) != len(files) {
		t.Fatalf("destination holds %d files, want the source's %d: %v", len(got), len(files), got)
	}
}
