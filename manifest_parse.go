package tx

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sort"
	"strings"

	intencoding "github.com/jolynch/tx/internal/filexfer/encoding"
)

// manifestReadBufferBytes sizes the line reader of a streaming manifest parse.
// A longer line is assembled in a growing scratch buffer instead.
const manifestReadBufferBytes = 64 << 10

// manifestParser validates FM/1 lines one at a time and appends each entry as
// it arrives, so a caller never holds the raw body. After the first invalid
// line it keeps the error and ignores the rest, so the caller can still drain
// the response to its status line.
type manifestParser struct {
	m *Manifest
	// onEntry, when set, sees each entry once it passes validation. The
	// manifest as a whole may still fail later.
	onEntry func(ManifestEntry)
	err     error

	seenHeader bool
	rootSeen   bool
	prevPath   string
	prevMtime  string
	lastID     uint64
	haveLastID bool
	// readBuf overrides manifestReadBufferBytes; tests shrink it to reach
	// the long-line path.
	readBuf int
	// preRoot is len(m.Entries) when the root entry arrived. The entries
	// before and after it each have increasing IDs, so seen can binary
	// search them instead of keeping a set.
	preRoot int
}

func newManifestParser(onEntry func(ManifestEntry)) *manifestParser {
	return &manifestParser{m: &Manifest{}, onEntry: onEntry}
}

// parseManifest parses a manifest held in memory.
func parseManifest(raw []byte) (*Manifest, error) {
	p := newManifestParser(nil)
	if err := p.consume(bytes.NewReader(raw)); err != nil {
		return nil, fmt.Errorf("read manifest line: %w", err)
	}
	return p.finish()
}

// consume feeds every line of r to the parser and returns the first read error
// other than io.EOF. It reads r to its end even after a line fails to
// validate, so the stream behind it can be finished.
func (p *manifestParser) consume(r io.Reader) error {
	size := manifestReadBufferBytes
	if p.readBuf > 0 {
		size = p.readBuf
	}
	br := bufio.NewReaderSize(r, size)
	var long []byte
	inLong := false
	for {
		chunk, err := br.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			if p.err == nil {
				long = append(long, chunk...)
			}
			inLong = true
			p.m.wireBytes += int64(len(chunk))
			continue
		}
		p.m.wireBytes += int64(len(chunk))
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		line := chunk
		if inLong {
			long = append(long, chunk...)
			line = long
		}
		if p.err == nil && len(line) > 0 {
			p.line(string(line))
		}
		long, inLong = long[:0], false
		if err != nil {
			return nil
		}
	}
}

// addWire counts n bytes of the manifest's wire encoding that reached the
// parser some other way than consume.
func (p *manifestParser) addWire(n int) { p.m.wireBytes += int64(n) }

// line validates one FM/1 line, terminator included or not. After an error it
// does nothing.
func (p *manifestParser) line(line string) {
	if p.err != nil {
		return
	}
	p.err = p.parseLine(line)
}

func (p *manifestParser) parseLine(line string) error {
	line = strings.TrimRight(line, "\r\n")
	// Strip only the line terminator: path tokens are length-prefixed, so
	// trimming trailing spaces would break names that end in whitespace.
	// The space-trimmed copy only classifies the line.
	trimmed := strings.TrimSpace(line)
	if trimmed == "" || strings.HasPrefix(trimmed, "#") {
		return nil
	}
	parseLine := strings.TrimLeft(line, " \t")
	m := p.m
	if strings.HasPrefix(trimmed, "FM/1 ") {
		hdr, err := intencoding.ParseManifestHeader(parseLine)
		if err != nil {
			return err
		}
		if !p.seenHeader {
			m.TransferID = hdr.TransferID
			m.Root = hdr.Root
			m.Mode = hdr.Mode
			m.LinkMbps = hdr.LinkMbps
			m.Concurrency = hdr.Concurrency
			m.DeadlineMS = hdr.DeadlineMS
			p.seenHeader = true
		} else if m.TransferID != hdr.TransferID || (hdr.Root != "" && m.Root != hdr.Root) || m.Mode != hdr.Mode || m.LinkMbps != hdr.LinkMbps || m.Concurrency != hdr.Concurrency {
			return errors.New("manifest chunk header mismatch")
		}
		p.prevPath = ""
		p.prevMtime = ""
		return nil
	}
	if !p.seenHeader {
		return errors.New("manifest entry before header")
	}
	raw, nextPath, nextMtime, err := intencoding.ParseManifestEntry(parseLine, p.prevPath, p.prevMtime)
	if err != nil {
		return err
	}
	entry := ManifestEntry{
		Type:       raw.Type,
		ID:         raw.ID,
		Size:       raw.Size,
		Mtime:      raw.Mtime,
		Mode:       raw.Mode,
		Path:       raw.Path,
		LinkTarget: raw.LinkTarget,
		LinkPath:   raw.LinkPath,
		PageCache:  raw.PageCache,
	}
	if entry.ID == intencoding.RootFileID && entry.Type == intencoding.EntryTypeDir && filepath.IsAbs(entry.Path) {
		if p.seen(entry.ID) {
			return fmt.Errorf("duplicate manifest id: %d", entry.ID)
		}
		if strings.TrimSpace(m.Root) != "" && m.Root != filepath.Clean(entry.Path) {
			return errors.New("manifest root entry/header mismatch")
		}
		m.Root = filepath.Clean(entry.Path)
		m.rootEntry = entry
		p.rootSeen = true
		p.preRoot = len(m.Entries)
		p.lastID = entry.ID
		p.haveLastID = true
		p.prevPath = nextPath
		p.prevMtime = nextMtime
		return nil
	}
	if !p.rootSeen && strings.TrimSpace(m.Root) == "" {
		return errors.New("manifest missing root entry")
	}
	if p.seen(entry.ID) {
		return fmt.Errorf("duplicate manifest id: %d", entry.ID)
	}
	if p.haveLastID && entry.ID <= p.lastID {
		return fmt.Errorf("manifest ids must be increasing: prev=%d curr=%d", p.lastID, entry.ID)
	}
	p.lastID = entry.ID
	p.haveLastID = true
	m.Entries = append(m.Entries, entry)
	p.prevPath = nextPath
	p.prevMtime = nextMtime
	if p.onEntry != nil {
		p.onEntry(entry)
	}
	return nil
}

// seen reports whether id already appeared in the manifest. It binary
// searches each increasing run of IDs; a new highest ID, the common case,
// costs two comparisons.
func (p *manifestParser) seen(id uint64) bool {
	if p.rootSeen && id == p.m.rootEntry.ID {
		return true
	}
	entries := p.m.Entries
	if !p.rootSeen {
		return idInRun(entries, id)
	}
	return idInRun(entries[:p.preRoot], id) || idInRun(entries[p.preRoot:], id)
}

func idInRun(run []ManifestEntry, id uint64) bool {
	if len(run) == 0 || id > run[len(run)-1].ID {
		return false
	}
	i := sort.Search(len(run), func(i int) bool { return run[i].ID >= id })
	return i < len(run) && run[i].ID == id
}

// finish applies the whole-manifest checks and returns the manifest.
func (p *manifestParser) finish() (*Manifest, error) {
	if p.err != nil {
		return nil, p.err
	}
	if !p.seenHeader {
		return nil, errors.New("manifest missing header")
	}
	m := p.m
	if strings.TrimSpace(m.Root) == "" {
		return nil, errors.New("manifest missing root entry")
	}
	// Entries are already in order unless a root entry split them into two
	// runs.
	if p.preRoot > 0 {
		sort.Slice(m.Entries, func(i, j int) bool { return m.Entries[i].ID < m.Entries[j].ID })
	}
	m.Size() // warm cache
	return m, nil
}
