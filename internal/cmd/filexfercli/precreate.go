package filexfercli

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	tx "github.com/jolynch/tx"
	"github.com/jolynch/tx/internal/faults"
	"github.com/jolynch/tx/internal/filexfer/encoding"
	"github.com/jolynch/tx/internal/utils"
)

const (
	// precreateWorkers is how many goroutines create files. A directory
	// admits one create at a time, and eight reach that rate.
	precreateWorkers = 8
	// precreateQueue bounds waiting entries. A full queue drops the entry
	// rather than block the manifest reader.
	precreateQueue = 8192
)

// precreator creates empty files and directories in a fresh staging root
// while the manifest streams, so data-phase opens do not contend for each
// directory's create lock. It is best effort: the data path creates anything
// it missed. It works only in a root it created and uses O_EXCL, so it never
// touches existing data.
type precreator struct {
	root string
	inj  *faults.Injector
	jobs chan precreateJob
	stop chan struct{}
	wg   sync.WaitGroup

	created, existed, failed, dropped atomic.Int64
}

type precreateJob struct {
	id   uint64
	path string // relative, slash-separated, as in the manifest
	dir  bool
}

// startPrecreate creates root and starts the creators. It returns nil if
// root already exists or cannot be made, since another run may own it.
func startPrecreate(root string, inj *faults.Injector) *precreator {
	root = filepath.Clean(root)
	if err := os.MkdirAll(filepath.Dir(root), 0o755); err != nil {
		return nil
	}
	if err := os.Mkdir(root, 0o755); err != nil {
		return nil
	}
	p := &precreator{
		root: root,
		inj:  inj,
		jobs: make(chan precreateJob, precreateQueue),
		stop: make(chan struct{}),
	}
	for range precreateWorkers {
		p.wg.Go(p.work)
	}
	return p
}

// onEntry queues entry for creation without blocking; GetManifest calls it
// as each entry is parsed.
func (p *precreator) onEntry(entry tx.ManifestEntry) {
	var dir bool
	switch entry.Type {
	case 0, encoding.EntryTypeFile:
	case encoding.EntryTypeDir:
		dir = true
	default:
		return
	}
	select {
	case p.jobs <- precreateJob{id: entry.ID, path: entry.Path, dir: dir}:
	default:
		p.dropped.Add(1)
	}
}

// close stops the creators and waits for them; entries still queued are
// skipped. It must be called once the manifest fetch ends, however it ends.
func (p *precreator) close() {
	close(p.stop)
	p.wg.Wait()
	p.dropped.Add(int64(len(p.jobs)))
}

// discard removes the root after a failed fetch, whose entries may come from
// a manifest that never validated.
func (p *precreator) discard() error {
	return os.RemoveAll(p.root)
}

func (p *precreator) work() {
	for {
		// Check stop first so a full queue cannot keep a creator running
		// after close.
		select {
		case <-p.stop:
			return
		default:
		}
		select {
		case <-p.stop:
			return
		case job := <-p.jobs:
			p.create(job)
		}
	}
}

func (p *precreator) create(job precreateJob) {
	target := filepath.Join(p.root, filepath.FromSlash(job.path))
	if target == p.root || !utils.PathWithinRoot(p.root, target) {
		p.failed.Add(1)
		return
	}
	var err error
	if job.dir {
		err = p.mkdir(target)
	} else {
		err = p.createFile(job.id, target)
	}
	switch {
	case err == nil:
		p.created.Add(1)
	case errors.Is(err, fs.ErrExist):
		p.existed.Add(1)
	default:
		p.failed.Add(1)
	}
}

func (p *precreator) mkdir(target string) error {
	err := os.Mkdir(target, 0o755)
	if errors.Is(err, fs.ErrNotExist) {
		// The parent's job has not run yet: make the parents and retry.
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		err = os.Mkdir(target, 0o755)
	}
	return err
}

func (p *precreator) createFile(id uint64, target string) error {
	if err := p.inj.OpenErr(faults.SitePrecreate, id, 0); err != nil {
		return err
	}
	f, err := p.openExcl(target)
	if errors.Is(err, fs.ErrNotExist) {
		// The parent directory's job has not run yet: make it here, once.
		if mkErr := os.MkdirAll(filepath.Dir(target), 0o755); mkErr != nil {
			return mkErr
		}
		f, err = p.openExcl(target)
	}
	if err != nil {
		return err
	}
	return f.Close()
}

func (p *precreator) openExcl(target string) (*os.File, error) {
	// O_EXCL never opens an existing name or follows a symlink.
	return os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o666) //nolint:forbidigo // Empty pre-create, gated by OpenErr(SitePrecreate) in createFile; it writes no data.
}

// counts returns how many entries were created, already existed, failed, and
// were skipped.
func (p *precreator) counts() (created, existed, failed, skipped int64) {
	return p.created.Load(), p.existed.Load(), p.failed.Load(), p.dropped.Load()
}
