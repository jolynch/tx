package ftcp

import (
	"bytes"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/jolynch/tx/internal/filexfer/encoding"
	"github.com/jolynch/tx/internal/filexfer/limit"
	"github.com/jolynch/tx/internal/filexfer/policy"
	"github.com/jolynch/tx/internal/filexfer/store"
	"github.com/jolynch/tx/internal/pagecache"
)

type ackCall struct {
	fileID   uint64
	ackBytes int64
}

// realDeps returns Deps backed by a real, isolated store — for tests that
// need genuine store semantics (ACK verification, the server loop) rather
// than a fake. The store is closed and discarded with the test, so nothing
// leaks into other tests.
func realDeps(t *testing.T, root string) Deps {
	t.Helper()
	st := store.NewStore()
	t.Cleanup(st.Close)
	return NewRuntimeDeps(st, WithRoot(root))
}

// mockDeps is the single Deps test double for this package. Handler tests
// configure the input fields they care about and assert on the recorded
// call fields; every method records unconditionally, so a test asserting a
// count of zero is still meaningful.
//
// Tests that need real store semantics use realDeps above — see ack_test.go
// and server_test.go.
type mockDeps struct {
	// Inputs.
	filePath   string           // GetFileRef and OpenFileRef serve this file when non-empty
	missingIDs map[uint64]bool  // GetFileRef reports these file IDs as not found
	openErrors map[uint64]error // OpenFileRef returns these errors by file ID
	entryType  byte
	transfer   Transfer // returned by GetTransfer and GetTransferSummary when transferOK
	transferOK bool

	// ReportTransferObservedLink return values.
	reportReturn   TransferObservedLinkUpdate
	reportReturnOK bool

	// Recorded calls.
	setHintsCalls    int
	setHintsTxID     string
	setHintsMode     string
	setHintsMbps     int64
	setHintsConc     int
	cacheRestoreCh   []pagecache.TouchEntry
	cacheRestoreCall int
	cacheRestoreTxID string
	ackCalls         []ackCall
	completeCalls    int
	progressCalls    int
	getTransferCalls int // full per-file clones; per-request paths must not call it
	windowHashEnd    int64
	windowHash       string
	setStateCalls    int
	setWindowCalls   int
	stateBatches     int         // SetTransferFilesState calls
	windowBatches    int         // SetTransferFileWindowHashes calls
	rates            RateSummary // counts of the windows RecordTransferWindows saw
	ratedFiles       []uint64    // the distinct files rates.Files counted
	chains           map[uint64]*policy.FileChain
	chainCalls       int        // FileCompressionChains calls
	chainCreates     int        // chains FileCompressionChains created
	refBatches       int        // GetFileRefs calls
	openFileCalls    int        // OpenFileRef calls
	openedFiles      []*os.File // files OpenFileRef opened, to check they close
	verifyBatches    int        // VerifyTransferFileWindowHashes calls
	reportTxferID    string
	reportObserved   int64
	reportBWPct      int
	reportBurst      int64
	reportEMAAlpha   float64
	reportCalled     bool
}

func (m *mockDeps) NewTransfer(string, int, int64, ...store.TransferOption) (Transfer, error) {
	return Transfer{ID: "tx123"}, nil
}

func (m *mockDeps) DeleteTransfer(string) bool { return true }

func (m *mockDeps) RegisterTransferFileState(string, <-chan TransferFileStateUpdate, uint8) <-chan struct{} {
	done := make(chan struct{})
	close(done)
	return done
}

func (m *mockDeps) ClipTransfer(string) bool { return true }

func (m *mockDeps) GetTransfer(string) (Transfer, bool) {
	m.getTransferCalls++
	return m.transfer, m.transferOK
}

func (m *mockDeps) GetTransferSummary(string) (Transfer, bool) { return m.transfer, m.transferOK }

func (m *mockDeps) ListTransfers() []Transfer { return nil }

func (m *mockDeps) SetTransferHints(txferID string, mode string, linkMbps int64, concurrency int) bool {
	m.setHintsCalls++
	m.setHintsTxID = txferID
	m.setHintsMode = mode
	m.setHintsMbps = linkMbps
	m.setHintsConc = concurrency
	return true
}

func (m *mockDeps) GetTransferGentleLimiter(string, int64, int, int64) *limit.Limiter {
	return nil
}

func (m *mockDeps) ReportTransferObservedLink(txferID string, observedLinkMbps int64, gentleBWPct int, burstBytes int64, emaAlpha float64) (TransferObservedLinkUpdate, bool) {
	m.reportCalled = true
	m.reportTxferID = txferID
	m.reportObserved = observedLinkMbps
	m.reportBWPct = gentleBWPct
	m.reportBurst = burstBytes
	m.reportEMAAlpha = emaAlpha
	return m.reportReturn, m.reportReturnOK
}

func (m *mockDeps) GetTransferLimiterBps(string) int64 { return 0 }

// GetFileRefs resolves each lookup as GetFileRef does.
func (m *mockDeps) GetFileRefs(txferID string, lookups []FileLookup) ([]FileRef, []error) {
	m.refBatches++
	refs := make([]FileRef, len(lookups))
	errs := make([]error, len(lookups))
	for i, l := range lookups {
		refs[i], errs[i] = m.GetFileRef(txferID, l.FileID, l.Path)
	}
	return refs, errs
}

// OpenFileRef opens the served file.
func (m *mockDeps) OpenFileRef(ref FileRef) (*os.File, error) {
	m.openFileCalls++
	if err := m.openErrors[ref.FileID]; err != nil {
		return nil, err
	}
	if m.filePath == "" {
		return nil, nil
	}
	fd, err := os.Open(m.filePath)
	if err == nil {
		m.openedFiles = append(m.openedFiles, fd)
	}
	return fd, err
}

func (m *mockDeps) GetFileRef(txferID string, fileID uint64, fullPathRaw string) (FileRef, error) {
	if m.missingIDs[fileID] {
		return FileRef{}, &FileLookupError{Code: http.StatusNotFound, Msg: "file not found"}
	}
	if m.filePath == "" {
		return FileRef{}, nil
	}
	info, err := os.Stat(m.filePath)
	if err != nil {
		return FileRef{}, err
	}
	return m.fileRef(txferID, fileID, info.Size()), nil
}

func (m *mockDeps) fileRef(txferID string, fileID uint64, size int64) FileRef {
	return FileRef{
		TransferID: txferID,
		FileID:     fileID,
		Path:       m.filePath,
		Directory:  filepath.Dir(m.filePath),
		FileSize:   size,
		EntryType:  m.entryType,
	}
}

func (m *mockDeps) SetTransferFileState(string, uint64, uint8) bool {
	m.setStateCalls++
	return true
}

func (m *mockDeps) SetTransferFileWindowHash(_ string, _ uint64, endBytes int64, hashToken string) bool {
	m.setWindowCalls++
	m.windowHashEnd = endBytes
	m.windowHash = hashToken
	return true
}

// SetTransferFilesState counts each file as one state change, as
// SetTransferFileState does.
func (m *mockDeps) SetTransferFilesState(_ string, fileIDs []uint64, _ uint8) bool {
	m.stateBatches++
	m.setStateCalls += len(fileIDs)
	return true
}

// SetTransferFileWindowHashes records each hash as SetTransferFileWindowHash
// does, so windowHash holds the last one.
func (m *mockDeps) SetTransferFileWindowHashes(txferID string, hashes []WindowHash) bool {
	m.windowBatches++
	for _, h := range hashes {
		m.SetTransferFileWindowHash(txferID, h.FileID, h.EndBytes, h.HashToken)
	}
	return true
}

// RecordTransferWindows records the hashes as SetTransferFileWindowHashes
// does, the compression updates, counting each in compSaves, and the rates
// in rates, counting each rated file once as the store does.
func (m *mockDeps) RecordTransferWindows(txferID string, rec WindowRecords) bool {
	hashes := rec.Hashes
	m.rates.Windows += rec.Rates.Windows
	for _, id := range rec.RatedFiles {
		if !slices.Contains(m.ratedFiles, id) {
			m.ratedFiles = append(m.ratedFiles, id)
			m.rates.Files++
		}
	}
	m.rates.Sampled += rec.Rates.Sampled
	m.rates.Kernel.N += rec.Rates.Kernel.N
	m.rates.User.N += rec.Rates.User.N
	c := &m.rates.Bottlenecks
	c.Unknown += rec.Rates.Bottlenecks.Unknown
	c.Sender += rec.Rates.Bottlenecks.Sender
	c.Network += rec.Rates.Bottlenecks.Network
	c.Receiver += rec.Rates.Bottlenecks.Receiver
	return m.SetTransferFileWindowHashes(txferID, hashes)
}

// FileCompressionChains keeps per-file chains in a map and counts its calls
// and the chains it creates.
func (m *mockDeps) FileCompressionChains(_ string, reqs []ChainRequest) {
	m.chainCalls++
	for _, create := range [2]bool{true, false} {
		for i := range reqs {
			r := &reqs[i]
			if r.Create != create {
				continue
			}
			r.Chain = m.chains[r.FileID]
			if r.Chain == nil && create {
				if m.chains == nil {
					m.chains = make(map[uint64]*policy.FileChain)
				}
				r.Chain = new(policy.FileChain)
				m.chains[r.FileID] = r.Chain
				m.chainCreates++
			}
		}
	}
}

func (m *mockDeps) VerifyTransferFileWindowHash(string, uint64, int64, string) bool { return true }

func (m *mockDeps) VerifyTransferFileWindowHashes(_ string, hashes []WindowHash) []bool {
	m.verifyBatches++
	ok := make([]bool, len(hashes))
	for i := range ok {
		ok[i] = true
	}
	return ok
}

func (m *mockDeps) AcknowledgeTransferFiles(entries []AckEntry) bool {
	for _, e := range entries {
		m.ackCalls = append(m.ackCalls, ackCall{fileID: e.FileID, ackBytes: e.AckBytes})
	}
	return true
}

func (m *mockDeps) SetTransferPageCache(string, uint64, []byte) bool { return true }

func (m *mockDeps) SetTransferDeadline(string, int64) bool           { return false }
func (m *mockDeps) RecordTransferFirstSend(string) (time.Time, bool) { return time.Time{}, false }
func (m *mockDeps) MarkTransferTooSlow(string) bool                  { return false }
func (m *mockDeps) MaybeLogTransferProgress(string)                  { m.progressCalls++ }
func (m *mockDeps) MaybeLogTransferComplete(string) bool {
	m.completeCalls++
	return false
}
func (m *mockDeps) Root() string { return "/" }

func (m *mockDeps) WalkTree(root string, fn func(encoding.WalkResult) error) error {
	return encoding.WalkManifestEntries(root, fn)
}

func (m *mockDeps) EnqueueCacheRestoreBatch(txferID string, items []pagecache.TouchEntry) {
	m.cacheRestoreCh = append(m.cacheRestoreCh, items...)
	m.cacheRestoreCall++
	m.cacheRestoreTxID = txferID
}

// framedItemBody encodes item lines as an FX/1 + FXT/1 request body, the way a
// client sends the per-file arguments for SEND, ACK, and CXSUM. Handler tests
// pair it with a header-only Request.
func framedItemBody(t *testing.T, items ...string) *bytes.Reader {
	t.Helper()
	var buf bytes.Buffer
	w := encoding.NewFramedBodyWriter(&buf, encoding.EncodingZstd, encoding.DefaultBodyChunkSize, 0)
	for _, item := range items {
		if _, err := io.WriteString(w, item+"\n"); err != nil {
			t.Fatalf("write item %q: %v", item, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close framed body: %v", err)
	}
	return bytes.NewReader(buf.Bytes())
}

// parseOneSENDItem is the test shorthand for "parse this command line plus this
// single item body", replacing the old single-call parseSENDRequest.
func parseOneSENDItem(t *testing.T, cmd string, item string) (sendItem, error) {
	t.Helper()
	req, err := ParseRequest([]byte(cmd))
	if err != nil {
		t.Fatalf("ParseRequest(%q) failed: %v", cmd, err)
	}
	header, err := parseSENDHeader(req)
	if err != nil {
		return sendItem{}, err
	}
	raw, err := readItemBody(framedItemBody(t, item), sendItemKeys, "SEND")
	if err != nil {
		return sendItem{}, err
	}
	if len(raw) != 1 {
		t.Fatalf("expected exactly one item, got %d", len(raw))
	}
	return parseSENDItem(raw[0], header.Mode)
}

// readItemBody is a test shim over the production pair readRequestItemBody +
// visitItemBody, kept so the item-grammar tests read as a single call.
// Production handlers use the pair directly, which is the point: they retain
// one bounded buffer rather than a map per item.
func readItemBody(in io.Reader, allowed map[string]bool, verb string) ([]map[string]string, error) {
	body, err := readRequestItemBody(in, verb)
	if err != nil {
		return nil, err
	}
	defer body.Release()
	var items []map[string]string
	err = visitItemBody(body.Bytes(), allowed, verb, func(item map[string]string) error {
		items = append(items, maps.Clone(item))
		return nil
	})
	return items, err
}
