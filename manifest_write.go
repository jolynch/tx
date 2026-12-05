package tx

import (
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sort"
	"strings"

	intencoding "github.com/jolynch/tx/internal/filexfer/encoding"
)

// errManifestTooLarge reports that a streamed manifest passed its writer's
// byte limit.
var errManifestTooLarge = errors.New("manifest above byte limit")

// manifestWriter writes an FM/1 manifest one line at a time: the header and
// root entry, then entries in increasing ID order, front-coding each path
// and mtime against the line before it. It counts the bytes it writes and
// fails once they pass limit, when limit is positive.
type manifestWriter struct {
	w         io.Writer
	limit     int64
	written   int64
	prevPath  string
	prevMtime string
	prevID    uint64
	buf       []byte
}

func newManifestWriter(w io.Writer, limit int64) *manifestWriter {
	return &manifestWriter{w: w, limit: limit}
}

// header validates manifest's header fields and writes the header line and
// the root entry. It ignores manifest.Entries.
func (mw *manifestWriter) header(manifest *Manifest) error {
	if err := validateManifestHeader(manifest); err != nil {
		return err
	}
	hdr := intencoding.FormatManifestHeader(intencoding.ManifestHeader{
		TransferID:  manifest.TransferID,
		Mode:        strings.ToLower(strings.TrimSpace(manifest.Mode)),
		LinkMbps:    manifest.LinkMbps,
		Concurrency: manifest.Concurrency,
		DeadlineMS:  manifest.DeadlineMS,
	})
	return mw.headerLine(hdr, manifest)
}

// validateManifestHeader checks the header fields a manifest needs to be
// written.
func validateManifestHeader(manifest *Manifest) error {
	if manifest == nil {
		return errors.New("nil manifest")
	}
	if strings.TrimSpace(manifest.TransferID) == "" {
		return errors.New("manifest transfer id is required")
	}
	mode := strings.ToLower(strings.TrimSpace(manifest.Mode))
	if mode != LoadStrategyFast && mode != LoadStrategyGentle {
		return errors.New("manifest mode must be fast or gentle")
	}
	if manifest.LinkMbps < 0 {
		return errors.New("manifest link mbps must be >= 0")
	}
	if manifest.Concurrency <= 0 {
		return errors.New("manifest concurrency must be > 0")
	}
	if strings.TrimSpace(manifest.Root) == "" {
		return errors.New("manifest root is required")
	}
	return nil
}

func (mw *manifestWriter) headerLine(hdr string, manifest *Manifest) error {
	if err := mw.writeLine(hdr); err != nil {
		return err
	}
	rootEntry := ManifestEntry{
		Type:       intencoding.EntryTypeDir,
		ID:         intencoding.RootFileID,
		Mode:       0o755,
		Path:       filepath.Clean(manifest.Root),
		LinkTarget: -1,
	}
	if manifest.rootEntry.Path != "" {
		rootEntry = manifest.rootEntry
		rootEntry.Type = intencoding.EntryTypeDir
		rootEntry.ID = intencoding.RootFileID
		rootEntry.Size = 0
		rootEntry.Path = filepath.Clean(rootEntry.Path)
		rootEntry.LinkTarget = -1
	}
	rootEntry.LinkPath = ""
	rootEntry.PageCache = nil
	if err := mw.write(rootEntry); err != nil {
		return err
	}
	mw.prevID = intencoding.RootFileID
	return nil
}

// entry writes one entry. IDs must increase from line to line.
func (mw *manifestWriter) entry(e ManifestEntry) error {
	if e.ID <= mw.prevID {
		if e.ID == mw.prevID {
			return fmt.Errorf("duplicate manifest id: %d", e.ID)
		}
		return fmt.Errorf("manifest ids must be increasing: prev=%d curr=%d", mw.prevID, e.ID)
	}
	if err := mw.write(e); err != nil {
		return err
	}
	mw.prevID = e.ID
	return nil
}

func (mw *manifestWriter) write(e ManifestEntry) error {
	line, nextPath, nextMtime, err := intencoding.MarshalManifestEntry(intencoding.ManifestEntry{
		Type:       e.Type,
		ID:         e.ID,
		Size:       e.Size,
		Mtime:      e.Mtime,
		Mode:       e.Mode,
		Path:       e.Path,
		LinkTarget: e.LinkTarget,
		LinkPath:   e.LinkPath,
		PageCache:  e.PageCache,
	}, mw.prevPath, mw.prevMtime)
	if err != nil {
		return err
	}
	if err := mw.writeLine(line); err != nil {
		return err
	}
	mw.prevPath = nextPath
	mw.prevMtime = nextMtime
	return nil
}

func (mw *manifestWriter) writeLine(line string) error {
	mw.written += int64(len(line)) + 1
	if mw.limit > 0 && mw.written > mw.limit {
		return errManifestTooLarge
	}
	mw.buf = append(append(mw.buf[:0], line...), '\n')
	_, err := mw.w.Write(mw.buf)
	return err
}

// marshalManifest encodes manifest whole, with its entries sorted by ID.
func marshalManifest(manifest *Manifest) ([]byte, error) {
	if manifest == nil {
		return nil, errors.New("nil manifest")
	}
	var b strings.Builder
	mw := newManifestWriter(&b, 0)
	if err := mw.header(manifest); err != nil {
		return nil, err
	}
	entries := append([]ManifestEntry(nil), manifest.Entries...)
	sort.Slice(entries, func(i, j int) bool { return entries[i].ID < entries[j].ID })
	for _, e := range entries {
		if err := mw.entry(e); err != nil {
			return nil, err
		}
	}
	return []byte(b.String()), nil
}
