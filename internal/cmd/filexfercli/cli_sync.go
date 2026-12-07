package filexfercli

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zeebo/xxh3"

	"github.com/jolynch/tx"
	"github.com/jolynch/tx/internal/filexfer"
	"github.com/jolynch/tx/internal/filexfer/encoding"
	"github.com/jolynch/tx/internal/fsync"
	"github.com/jolynch/tx/internal/txstats"
)

type syncArgs struct {
	sourceDir           string
	targetDir           string
	auth                clientAuth
	concurrency         int
	concurrencyExplicit bool
	ackEvery            int64
	compress            string
	noSync              bool
	fsyncInterval       int64
	skipWrite           bool
	verbosity           int
	yes                 bool
	probeBytes          int64
	traceFile           string
	progressTargets     []filexfer.ProgressTarget
	progressInterval    time.Duration
	metadataFailures    *metadataFailureCollector
	// sourceChanges marks files whose source changed while being sent;
	// nil makes the phase use its own.
	sourceChanges *sourceChangeMarker
	stats         *txstats.Recorder
	// client is the copy's shared client; nil makes the phase build its own.
	client *tx.Client

	// initialOldManifest, when non-nil, is used as the round-0 oldManifest
	// supplied to SyncManifest instead of scanning the local target dir.
	// End-of-copy convergence sets this to the saved server manifest
	// unless it walks the destination.
	initialOldManifest *tx.Manifest
	// cacheMap is forwarded to SyncManifest.CacheMap on every round.
	// Empty / "none" disables cache-map exchange; "recv" asks the server
	// to restore its page cache from the supplied pc:<hex> snapshots.
	cacheMap string
	// walk replaces the walk of the target directory; nil walks the
	// filesystem. Benchmarks use it to walk a synthetic tree.
	walk encoding.Walker
	// logPrefix labels the convergence / progress log lines. Defaults to
	// "sync"; copy's end-of-transfer call sets "copy-converge" so the
	// origin is clear.
	logPrefix string
	// outcome, when non-nil, receives what the run proved about the target.
	outcome *syncOutcome
}

// syncOutcome records how runSync ended, for callers that act on it.
type syncOutcome struct {
	// liveMatch is the server manifest of a round that converged against a
	// walk of the target taken during that round, so the target matched it
	// entry for entry, by the comparison verify-meta makes. It is nil when
	// the run ended otherwise: on a saved prior manifest, without
	// converging, or with an error.
	liveMatch *tx.Manifest
	// declined is set when the user answered no at the prompt, leaving the
	// target as it was.
	declined bool
	// notConverged is set when the rounds kept finding differences: they
	// ran out, or one found the same differences as the round before.
	notConverged bool
	// walkFailed is set when a SYNC that streamed a walk of the target
	// failed, as when a directory read stalls past the server's idle
	// timeout.
	walkFailed bool
}

// syncDigest fingerprints a round's differences, so consecutive rounds can
// be compared in constant memory. sum adds each difference's 128-bit hash,
// so the order of the differences does not matter.
type syncDigest struct {
	newFiles, staleFiles, removed int
	sum                           [2]uint64
}

// syncDifferences fingerprints a round's new, stale, and removed paths. A
// new or stale path carries its source entry's type, size, mtime, mode,
// symlink path, and hard link target, so a file that changed on the source
// between rounds is not a repeat. targets maps the manifest's hard link
// target IDs to their paths (hardLinkTargets), since each manifest numbers
// its entries afresh.
func syncDifferences(newFiles, staleFiles []tx.ManifestEntry, rmPaths []string, targets map[uint64]string) syncDigest {
	d := syncDigest{newFiles: len(newFiles), staleFiles: len(staleFiles), removed: len(rmPaths)}
	var buf []byte
	add := func() {
		h := xxh3.Hash128(buf)
		d.sum[0] += h.Lo
		d.sum[1] += h.Hi
	}
	str := func(s string) {
		buf = binary.AppendUvarint(buf, uint64(len(s)))
		buf = append(buf, s...)
	}
	entry := func(op byte, e tx.ManifestEntry) {
		var target string
		if e.Type == encoding.EntryTypeHard && e.LinkTarget >= 0 {
			target = targets[uint64(e.LinkTarget)]
		}
		buf = append(buf[:0], op, e.Type)
		buf = binary.LittleEndian.AppendUint64(buf, uint64(e.Size))
		buf = binary.LittleEndian.AppendUint64(buf, uint64(e.Mtime))
		buf = binary.LittleEndian.AppendUint32(buf, uint32(e.Mode))
		str(e.Path)
		str(target)
		str(e.LinkPath)
		add()
	}
	for _, e := range newFiles {
		entry('+', e)
	}
	for _, e := range staleFiles {
		entry('~', e)
	}
	for _, p := range rmPaths {
		buf = append(buf[:0], '-')
		str(p)
		add()
	}
	return d
}

func confirmSyncProceed(stderr io.Writer, newCount int, staleCount int, rmCount int) bool {
	if !syncPromptIsTerminal() {
		return true
	}

	defaultYes := rmCount == 0 && (newCount > 0 || staleCount > 0)
	prompt := "[y/N]"
	if defaultYes {
		prompt = "[Y/n]"
	}
	fmt.Fprintf(stderr, "proceed? %s: ", prompt)

	scanner := bufio.NewScanner(syncPromptInput)
	if !scanner.Scan() {
		fmt.Fprintln(stderr, "aborted")
		return false
	}
	answer := strings.ToLower(strings.TrimSpace(scanner.Text()))
	if answer == "" {
		if defaultYes {
			return true
		}
		fmt.Fprintln(stderr, "aborted")
		return false
	}
	if strings.HasPrefix(answer, "y") {
		return true
	}
	fmt.Fprintln(stderr, "aborted")
	return false
}

func runSync(serverURL string, cfg syncArgs, stdout io.Writer, stderr io.Writer) (code int) {
	if cfg.sourceChanges == nil {
		cfg.sourceChanges = &sourceChangeMarker{}
	}
	if cfg.outcome == nil {
		cfg.outcome = &syncOutcome{}
	}
	logPrefix := cfg.logPrefix
	if logPrefix == "" {
		logPrefix = "sync"
	}
	outputMu := &sync.Mutex{}
	stdout = &synchronizedWriter{mu: outputMu, w: stdout}
	stderr = &synchronizedWriter{mu: outputMu, w: stderr}
	stopTracing := startTracing(cfg.traceFile, stderr)
	defer stopTracing()
	ps, err := newTxState(cfg.targetDir)
	if err != nil {
		fmt.Fprintf(stderr, "invalid target directory: %v\n", err)
		return 2
	}
	fmt.Fprintf(stderr, "%s-state: >(%s) <(%s)\n", logPrefix, ps.ManifestPath, ps.TargetDir)

	outRoot := ps.TargetDir

	// serverManifest is the latest server state.
	var serverManifest *tx.Manifest
	// Each round has its own sync worker. File IDs belong to the manifest
	// that issued them: every SYNC numbers its entries afresh, so a failed ID
	// is meaningful only against the round's manifest. finishRound drains the
	// current round's worker and resolves its failed IDs against that round's
	// entries, so no round's IDs meet another round's manifest and only one
	// round's entries stay referenced. The drain is serial: a copy with
	// downloads waits for its fsync backlog before the convergence round's
	// scan, probe, and SYNC.
	var (
		roundWorker  *fsync.SyncWorker
		roundStop    func(context.Context) error
		roundEntries []tx.ManifestEntry
		syncFailed   bool
	)
	// finishRound reports how many files failed to sync in the round, after
	// marking them. The caller stops: refetching them in this run would only
	// repeat the failing syncs.
	finishRound := func() (failedFiles int) {
		if roundStop == nil {
			return 0
		}
		stopCtx, cancelStop := context.WithTimeout(context.Background(), defaultFsyncTimeout)
		defer cancelStop()
		if err := roundStop(stopCtx); err != nil {
			if finishSyncError(stderr, cfg.stats, err, nil, 0) != 0 {
				syncFailed = true
			}
			// Mark the files stale so the next run fetches them again; their
			// size, mtime, and mode would otherwise match. A skip-write run
			// wrote nothing.
			if !cfg.skipWrite {
				failed := roundWorker.Failed()
				failedFiles = failed.Len()
				markEntriesForRefetch(stderr, logPrefix+"-fsync", ps.TargetDir, &failed, roundEntries)
			}
		}
		roundWorker, roundStop, roundEntries = nil, nil, nil
		return failedFiles
	}
	// stopOnSyncFailure finishes the current round and reports whether files
	// failed to sync, after printing why the run stops.
	stopOnSyncFailure := func() bool {
		n := finishRound()
		if n == 0 {
			return false
		}
		noun := "files"
		if n == 1 {
			noun = "file"
		}
		fmt.Fprintf(stderr, "%s: destination failed to sync %d %s; they are marked to fetch again on the next run, and the copy did not finish converging\n", logPrefix, n, noun)
		return true
	}
	defer func() {
		finishRound()
		if syncFailed && code == 0 {
			code = 1
		}
		if !cfg.noSync {
			syncCtx, cancel := context.WithTimeout(context.Background(), defaultSyncfsTimeout)
			defer cancel()
			if err := fsync.SyncfsDir(syncCtx, filepath.Dir(ps.TargetDir), cfg.progressInterval, stderr, fsync.WithFaults(cfg.auth.faults)); err != nil {
				cfg.stats.Warn(err.Error())
			}
		}
	}()

	// Load server manifest once for metadata (Root, Mode, Concurrency, etc.).
	var serverManifestErr error
	serverManifest, serverManifestErr = tx.LoadManifest(ps.ServerManifestPath)
	if serverManifestErr != nil {
		if cfg.sourceDir == "" {
			fmt.Fprintf(stderr, "load server manifest failed (run transfer first, or provide -s): %v\n", serverManifestErr)
			return 1
		}
		// No server manifest yet; use minimal defaults and rely on -s.
		serverManifest = &tx.Manifest{Mode: tx.LoadStrategyFast, Concurrency: 48, LinkMbps: 1000}
	}

	syncSourceDir := cfg.sourceDir
	if syncSourceDir == "" {
		syncSourceDir = serverManifest.Root
	}
	if syncSourceDir == "" {
		fmt.Fprintln(stderr, "sync requires --source-directory (or -s) when manifest.server has no root")
		return 2
	}
	loadStrategy, err := resolveLoadStrategy(serverManifest.Mode)
	if err != nil {
		fmt.Fprintf(stderr, "invalid manifest mode: %v\n", err)
		return 1
	}

	var (
		lastDifferences syncDigest
		lastMarks       int64
	)
	for round := 0; round < maxSyncRounds; round++ {
		if stopOnSyncFailure() {
			return 1
		}
		// The prior manifest handed to SyncManifest: the caller's saved
		// manifest for round 0 when it passes one, otherwise a walk of the
		// target dir that SYNC sends as it goes, alongside the server's.
		oldManifest := manifestHeaderOf(serverManifest)
		var oldEntries func(yield func(tx.ManifestEntry) error) error
		if round == 0 && cfg.initialOldManifest != nil {
			oldManifest = cfg.initialOldManifest
		} else {
			oldEntries = localDirEntries(cfg.walk, ps.TargetDir)
		}

		// Probe link bandwidth.
		client, closeClient := phaseClient(cfg.client, serverURL, append(cfg.auth.options(), tx.WithLoadStrategy(loadStrategy), tx.WithComp(cfg.compress), tx.WithClientMetrics(cfg.stats.ClientMetrics()), tx.WithEventSink(cfg.stats.EventSink()), tx.WithConcurrency(cfg.concurrency))...)
		defer closeClient()
		probeResult, err := client.ProbeLink(context.Background(), tx.ProbeRequest{
			ProbeBytes:   cfg.probeBytes,
			LoadStrategy: loadStrategy,
		})
		if err != nil {
			fmt.Fprintf(stderr, "probe failed: %v\n", err)
			return 1
		}
		batchPlan := tx.ExplainBatchMaxBytes(
			probeResult.SuggestedConcurrency,
			client.WindowConcurrency,
			client.FileRequestWindowBytes,
			probeResult.ServerSendBufBytes,
			effectiveModeLinkMbps(loadStrategy, probeResult.LinkMbps, probeResult.GentleBWPct),
		)
		batchSize := batchPlan.BatchMaxBytes

		// SYNC: send old manifest, receive new manifest + removed paths.
		syncResp, err := client.SyncManifest(context.Background(), tx.SyncManifestRequest{
			Directory:   syncSourceDir,
			OldManifest: oldManifest,
			OldEntries:  oldEntries,
			Mode:        loadStrategy,
			LinkMbps:    probeResult.LinkMbps,
			Concurrency: probeResult.SuggestedConcurrency,
			CacheMap:    cfg.cacheMap,
		})
		if err != nil {
			cfg.outcome.walkFailed = oldEntries != nil
			failf(stderr, cfg.stats, "sync failed: %v", err)
			return 1
		}
		newManifest := syncResp.Manifest
		oldManifest = syncResp.OldManifest

		// Compute delta: new, stale, unchanged, removed.
		oldByPath := make(map[string]tx.ManifestEntry, len(oldManifest.Entries))
		for _, e := range oldManifest.Entries {
			oldByPath[e.Path] = e
		}
		match := newEntryMatcher(oldManifest.Entries, newManifest.Entries)
		var newFiles, staleFiles []tx.ManifestEntry
		var sameFiles int
		var newBytes, staleBytes int64
		for i := range newManifest.Entries {
			entry := newManifest.Entries[i]
			if old, ok := oldByPath[entry.Path]; ok {
				if match.matches(old, entry) {
					// The merged manifest below shares newManifest.Entries, so
					// this carries the progress into it.
					newManifest.Entries[i].Progress = tx.ManifestProgress{AckBytes: entry.Size, MetadataDone: true}
					sameFiles++
				} else {
					staleFiles = append(staleFiles, entry)
					staleBytes += entry.Size
				}
			} else {
				newFiles = append(newFiles, entry)
				newBytes += entry.Size
			}
		}
		rmPaths := syncResp.RemovedPaths
		newCount := encoding.HumanCount(uint64(len(newFiles)), 6)
		staleCount := encoding.HumanCount(uint64(len(staleFiles)), 6)
		unchangedCount := encoding.HumanCount(uint64(sameFiles), 6)
		rmCount := encoding.HumanCount(uint64(len(rmPaths)), 6)

		oldMem, _ := oldManifest.Size()
		newMem, newDisk := newManifest.Size()
		fmt.Fprintf(stderr,
			"sync-manifests[%d]: local %d files [mem=%s], remote %d files [mem=%s, disk=%s]\n",
			round,
			len(oldManifest.Entries), encoding.HumanBytes(oldMem),
			len(newManifest.Entries), encoding.HumanBytes(newMem),
			encoding.HumanBytes(newDisk),
		)
		fmt.Fprintf(stderr,
			"sync-delta[%d]: new[%s (%s)] stale[%s (%s)] same[%s] rm[%s] link=%s srv-conc=(%d cpu * %d io = %d) batch=%s\n",
			round,
			newCount, encoding.HumanBytes(newBytes),
			staleCount, encoding.HumanBytes(staleBytes),
			unchangedCount,
			rmCount,
			formatProbeLinkSummary(probeResult),
			probeResult.ServerCPU, probeResult.ServerIODepth, probeResult.SuggestedConcurrency,
			encoding.HumanBytes(batchSize),
		)

		if len(newFiles) == 0 && len(staleFiles) == 0 && len(rmPaths) == 0 {
			// The root is not among the manifest's entries, so the delta
			// never compares it, and its metadata is applied only after a
			// round that has work. A run that failed that step would leave
			// the root wrong for every later run.
			if !cfg.skipWrite && rootMetadataStale(outRoot, newManifest) {
				if errs := applyRemoteDirectoryMetadata(context.Background(), client, newManifest, nil, outRoot); len(errs) > 0 {
					printTransferErrors(stderr, cfg.stats, "sync", errs, cfg.verbosity)
					return 1
				}
				fmt.Fprintf(stderr, "%s: reapplied the root directory's mode and mtime\n", logPrefix)
			}
			if oldEntries != nil {
				cfg.outcome.liveMatch = newManifest
			}
			fmt.Fprintf(stderr, "%s: remote and local converged, nothing to do\n", logPrefix)
			return 0
		}

		// A round that finds exactly what the last one repaired made no
		// progress, as when the target cannot keep a file's mode or mtime;
		// another round would download the same files again. A file marked
		// changed while being sent (a chown, say) can keep its manifest
		// entry, so a round after any such mark is never a repeat.
		differences := syncDifferences(newFiles, staleFiles, rmPaths, match.remoteTargets)
		marks := cfg.sourceChanges.count()
		if round > 0 && marks == lastMarks && differences == lastDifferences {
			cfg.outcome.notConverged = true
			fmt.Fprintf(stderr, "%s: round %d found the same %d differences as round %d; stopping\n", logPrefix, round, differences.newFiles+differences.staleFiles+differences.removed, round-1)
			return 1
		}
		lastDifferences, lastMarks = differences, marks

		// Prompt for confirmation on the first round only.
		if round == 0 && !cfg.yes && !cfg.skipWrite {
			if !confirmSyncProceed(stderr, len(newFiles), len(staleFiles), len(rmPaths)) {
				cfg.outcome.declined = true
				return 0
			}
		}

		// Build merged manifest; unchanged entries already carry their progress.
		mergedManifest := &tx.Manifest{
			TransferID:  newManifest.TransferID,
			Root:        newManifest.Root,
			Mode:        newManifest.Mode,
			LinkMbps:    newManifest.LinkMbps,
			Concurrency: newManifest.Concurrency,
			Entries:     newManifest.Entries,
		}

		// Update server manifest with the latest server state for next round / future commands.
		if err := tx.SaveManifest(ps.ServerManifestPath, mergedManifest); err != nil {
			fmt.Fprintf(stderr, "save server manifest failed: %v\n", err)
			return 1
		}
		serverManifest = mergedManifest
		syncWorker, stopSync := fsync.StartSyncWorker(cfg.fsyncInterval, cfg.noSync, cfg.progressInterval, stderr,
			fsync.WithFaults(cfg.auth.faults), fsync.WithMaxWorkers(tx.MaxSyncWorkers(probeResult, loadStrategy)))
		roundWorker, roundStop, roundEntries = syncWorker, stopSync, mergedManifest.Entries

		// Always delete removed files to converge. The server lists them in
		// no order; reverse lexical order removes a directory's entries
		// before the directory, which os.Remove needs.
		if !cfg.skipWrite {
			slices.Sort(rmPaths)
			slices.Reverse(rmPaths)
			for _, rmPath := range rmPaths {
				localPath := filepath.Join(outRoot, filepath.FromSlash(rmPath))
				if err := os.Remove(localPath); err != nil && !os.IsNotExist(err) {
					fmt.Fprintf(stderr, "sync: rm %s: %v\n", localPath, err)
				}
			}
			// Truncate stale regular files. Non-file entries are recreated or
			// have their metadata applied after the file downloads.
			for _, entry := range staleFiles {
				if entry.Type != 0 && entry.Type != encoding.EntryTypeFile {
					continue
				}
				localPath := filepath.Join(outRoot, filepath.FromSlash(entry.Path))
				if err := os.Truncate(localPath, 0); err != nil && !os.IsNotExist(err) {
					fmt.Fprintf(stderr, "sync: truncate %s: %v\n", localPath, err)
				}
			}
		}

		// Build progress state for merged manifest.
		mergedProgress := make(map[uint64]tx.ManifestProgress, len(mergedManifest.Entries))
		for _, e := range mergedManifest.Entries {
			if e.Progress.AckBytes > 0 || e.Progress.MetadataDone {
				mergedProgress[e.ID] = e.Progress
			}
		}
		applyProgressStateToManifest(mergedManifest, mergedProgress)
		printResumeProgress(stderr, "copy-resume", mergedManifest.Entries)

		markCompleted := func(entry tx.ManifestEntry) {
			mergedProgress[entry.ID] = tx.ManifestProgress{
				AckBytes:     entry.Size,
				MetadataDone: true,
			}
		}
		pendingWork, _ := collectPendingManifestWork(mergedManifest.Entries, cfg.skipWrite, markCompleted, nil, nil)

		if !pendingWork.hasAny() {
			if cfg.skipWrite {
				fmt.Fprintln(stderr, "sync: skip-write, no downloads needed")
				return 0
			}
			fmt.Fprintln(stderr, "sync: no downloads needed")
			continue
		}

		effectiveConcurrency := mergedManifest.Concurrency
		if cfg.concurrencyExplicit {
			effectiveConcurrency = cfg.concurrency
		}
		if len(pendingWork.files) > 0 {
			printTransferPlan(stderr, fmt.Sprintf("%s-plan[%d]", logPrefix, round), transferPlanInput{
				Probe:               probeResult,
				LinkMbps:            probeResult.LinkMbps,
				LoadStrategy:        loadStrategy,
				Manifest:            mergedManifest,
				Concurrency:         effectiveConcurrency,
				ConcurrencyExplicit: cfg.concurrencyExplicit,
				BatchPlan:           batchPlan,
				WindowBytes:         client.FileRequestWindowBytes,
			})
		}

		progressUpdates := make(chan tx.DownloadProgressUpdate, 1024)
		entryByID := manifestEntriesByID(mergedManifest)
		var onProgressUpdate func(tx.DownloadProgressUpdate)
		if cfg.verbosity >= 2 {
			progressReporter := newVerboseProgressReporter(stderr)
			onProgressUpdate = progressReporter.ReportUpdate
		}
		forwardProgress := func(update tx.DownloadProgressUpdate) {
			if onProgressUpdate != nil {
				onProgressUpdate(update)
			}
		}
		mergedFingerprint := tx.ManifestFingerprint(mergedManifest)
		stopProgress, persistProgressAck, markMetadataDonePersisted := startProgressWriter(ps.ProgressPath, mergedFingerprint, mergedProgress, progressUpdates, forwardProgress, stderr)
		persistFileDone := func(fileID uint64, ackBytes int64) {
			persistProgressAck(fileID, ackBytes)
		}
		markMetadataDone := func(fileID uint64) {
			markMetadataDonePersisted(fileID)
		}

		totalAllBytes, totalAllFiles, priorBytes, priorFiles := progressTotals(mergedManifest.Entries)
		var totalCopied atomic.Int64
		totalCopied.Store(priorBytes)
		var doneFiles atomic.Uint64
		doneFiles.Store(priorFiles)
		outputWriter := func(entry tx.ManifestEntry, offset int64) (io.WriteCloser, func() error, error) {
			destPath := resolveDownloadDestinationPath(entry, outRoot, "")
			if cfg.skipWrite {
				destPath = os.DevNull
			}
			w, syncFn, err := openDownloadOutput(entry, offset, destPath, nil, syncWorker, cfg.auth.faults)
			if err != nil {
				return nil, nil, err
			}
			return &countingWriter{Writer: w, total: &totalCopied}, syncFn, nil
		}

		startAll := time.Now()
		var completed int64
		var totalTransferred int64
		var failures []error
		var failuresMu sync.Mutex

		recordFailure := func(err error) {
			if err == nil {
				return
			}
			failuresMu.Lock()
			failures = append(failures, err)
			failuresMu.Unlock()
		}
		changedBefore := cfg.sourceChanges.count()
		startResp, err := downloadManifestFiles(manifestDownloadConfig{
			Client:             client,
			Manifest:           mergedManifest,
			Entries:            pendingWork.files,
			Concurrency:        effectiveConcurrency,
			BatchMaxBytes:      batchSize,
			SplitWindowWorkers: batchPlan.SplitWindowWorkers,
			ProgressUpdates:    progressUpdates,
			OutputWriter:       outputWriter,
			OnFileDone: func(evt tx.StartFileDoneEvent) {
				entry, ok := entryByID[evt.File.Meta.FileID]
				if !ok {
					err := fmt.Errorf("id=%d metadata apply failed: file id not in manifest", evt.File.Meta.FileID)
					if cfg.metadataFailures != nil {
						cfg.metadataFailures.add("metadata apply", encoding.EntryTypeFile, "", err)
					} else {
						recordFailure(err)
					}
					return
				}
				destPath := resolveDownloadDestinationPath(entry, outRoot, "")
				if cfg.skipWrite {
					destPath = os.DevNull
				}
				if err := applyDownloadedTrailerMetadata(destPath, evt.File.Meta.TrailerMetadata); err != nil {
					err = fmt.Errorf("id=%d metadata apply failed: %w", evt.File.Meta.FileID, err)
					if cfg.metadataFailures != nil {
						cfg.metadataFailures.add("metadata apply", entry.Type, destPath, err)
					} else {
						recordFailure(err)
					}
					return
				}
				if !cfg.skipWrite {
					cfg.sourceChanges.markIfChanged(stderr, logPrefix, destPath, entry.Mtime, evt.File.Meta.TrailerMetadata)
				}
				persistFileDone(evt.File.Meta.FileID, entry.Size)
				markMetadataDone(evt.File.Meta.FileID)
				if cfg.verbosity >= 2 {
					printStartFileSummary(stdout, evt.File.Meta.FileID, destPath, evt.File.Meta, evt.File.LocalFileHash, evt.File.WindowChecksumPassed, evt.File.WindowChecksumTotal, evt.Elapsed)
				}
			},
			TotalCopied:      &totalCopied,
			DoneFiles:        &doneFiles,
			ProgressTargets:  cfg.progressTargets,
			ProgressInterval: cfg.progressInterval,
			Stderr:           stderr,
			Verbosity:        cfg.verbosity,
			TransferID:       mergedManifest.TransferID,
			TransferMode:     mergedManifest.Mode,
			ProbeBytes:       cfg.probeBytes,
			ObservedLinkMbps: mergedManifest.LinkMbps,
			StatusTotalBytes: totalAllBytes,
			StatusTotalFiles: totalAllFiles,
			StatusPolling:    true,
		})
		if err != nil {
			stopProgress()
			applyProgressStateToManifest(mergedManifest, mergedProgress)
			fmt.Fprintf(stderr, "sync download failed: %v\n", err)
			return 1
		}
		cfg.sourceChanges.report(stderr, logPrefix, changedBefore)
		if len(pendingWork.files) > 0 {
			completed += int64(startResp.Downloaded)
			totalTransferred += startResp.TransferredBytes
			for _, startErr := range startResp.Errors {
				recordFailure(startErr)
			}
		}
		stopProgress()
		applyProgressStateToManifest(mergedManifest, mergedProgress)
		// Apply non-file entries after all file data has been downloaded.
		if !cfg.skipWrite {
			for _, nfErr := range applyNonFileEntries(mergedManifest.Entries, pendingWork.hardlinks, pendingWork.symlinks, pendingWork.dirs, outRoot) {
				recordFailure(nfErr)
			}
			_, _, _, allDirs := separateEntriesByType(mergedManifest.Entries)
			for _, metaErr := range applyRemoteDirectoryMetadata(context.Background(), client, mergedManifest, allDirs, outRoot) {
				if cfg.metadataFailures != nil {
					cfg.metadataFailures.add("metadata apply", encoding.EntryTypeDir, "", metaErr)
				} else {
					recordFailure(metaErr)
				}
			}
		}

		failuresMu.Lock()
		finalFailures := append([]error(nil), failures...)
		failuresMu.Unlock()
		printTransferErrors(stderr, cfg.stats, "sync", finalFailures, cfg.verbosity)

		elapsedAll := time.Since(startAll)
		overallSpeed := 0.0
		if elapsedAll > 0 {
			overallSpeed = float64(totalTransferred) / elapsedAll.Seconds()
		}
		fmt.Fprintf(stderr,
			"sync complete[%d]: tid=%s downloaded=%d failed=%d transferred=%s speed=%s elapsed=%s sync-conn-fallbacks=%d\n",
			round,
			mergedManifest.TransferID,
			completed,
			len(finalFailures),
			encoding.HumanBytes(totalTransferred),
			encoding.HumanRate(overallSpeed),
			elapsedAll.Round(time.Millisecond),
			client.MetricSnapshot().SyncConnectionCount,
		)
		if len(finalFailures) > 0 {
			return 1
		}
		if cfg.skipWrite || len(pendingWork.files) == 0 {
			return 0
		}
	}

	if stopOnSyncFailure() {
		return 1
	}
	cfg.outcome.notConverged = true
	fmt.Fprintf(stderr, "%s: remote has not converged after %d sync rounds\n", logPrefix, maxSyncRounds)
	return 1
}

// rootMetadataStale reports whether the directory at root differs in mode or
// mtime from the transfer root in remote. A root it cannot stat is not
// stale here: the sync's other steps report that.
func rootMetadataStale(root string, remote *tx.Manifest) bool {
	want, ok := remote.RootEntry()
	if !ok {
		return false
	}
	info, err := os.Lstat(root)
	if err != nil || !info.IsDir() {
		return false
	}
	if encoding.NormalizeManifestMode(info.Mode()) != want.Mode {
		return true
	}
	return want.Mtime != 0 && info.ModTime().UnixNano() != want.Mtime
}
