package filexfercli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jolynch/tx"
	"github.com/jolynch/tx/internal/cliflags"
	"github.com/jolynch/tx/internal/events"
	"github.com/jolynch/tx/internal/filexfer"
	"github.com/jolynch/tx/internal/filexfer/encoding"
	"github.com/jolynch/tx/internal/fsync"
	"github.com/jolynch/tx/internal/pagecache"
	"github.com/jolynch/tx/internal/txstats"
)

func runGetCLI(args []string, stdout io.Writer, stderr io.Writer) (code int) {
	cf := cliflags.New("get")
	cf.SetOutput(stderr)
	cf.FlagSet().Usage = func() {
		fmt.Fprintln(stderr, "usage: tx recv get [flags] REMOTE_SRC [LOCAL_DST]")
		fmt.Fprintln(stderr)
		fmt.Fprintln(stderr, "Download a single file. REMOTE_SRC is tx://host:port/abs/path (for example")
		fmt.Fprintln(stderr, "tx://1.2.3.4:3453/srv/big.tar); host:port may be omitted to use 127.0.0.1:3453.")
		fmt.Fprintln(stderr, "A local path (file:///abs/path, /abs/path, or relative) copies one file locally")
		fmt.Fprintln(stderr, "via copy_file_range. LOCAL_DST defaults to the file's basename in the current")
		fmt.Fprintln(stderr, "directory.")
		fmt.Fprintln(stderr)
		cf.PrintDefaults(stderr)
	}
	var authFlags clientAuthFlags
	var compressRaw string
	var ackEveryRaw string
	var skipWrite bool
	var skipFsync bool
	var fsyncIntervalRaw string
	var concurrency int
	var verbose bool
	var progress bool
	var deadlineRaw string
	var traceFile string
	var progressFilePaths []string
	var progressFormats []string
	var progressIntervalRaw string
	var cacheLoadRaw string
	var cacheLoadEnabled bool
	var cacheLoadBudget time.Duration
	var statsPath string
	authFlags.register(cf)
	cf.StringVar(&compressRaw, "", "compress", "", "Compression algorithm: adapt|none|lz4|zstd (default: adapt)")
	cf.IntVar(&concurrency, "", "concurrency", 0, "Parallel download workers and data connections (0=auto)")
	cf.BoolVar(&skipWrite, "", "skip-write", false, "Do not write the file; fetch to discard instead")
	cf.BoolVar(&skipFsync, "", "skip-fsync", false, "Acknowledge writes without fdatasync")
	fsyncIntervalRaw = "512MiB"
	cf.StringVar(&fsyncIntervalRaw, "", "fsync-interval", fsyncIntervalRaw, "Background fsync batch threshold; 0=inline fdatasync, -1=syncfs-only at exit")
	cf.BoolVar(&progress, "", "progress", true, "Show transfer progress every 2s")
	cf.BoolVar(&verbose, "v", "verbose", false, "Per-file progress output")
	cf.StringSliceVar(&progressFilePaths, "p", "progress-path", "Progress output target; repeatable, use - for stdout")
	cf.StringSliceVar(&progressFormats, "f", "progress-format", "Progress format: json|int|events; 1 applies to all targets, or one per target (default json)")
	cf.StringVar(&progressIntervalRaw, "", "progress-interval", "1s", "Progress write interval (e.g. 500ms, 10s)")
	cacheLoadRaw = "none"
	cf.StringVar(&cacheLoadRaw, "", "cache-load", cacheLoadRaw, "Load downloaded file into page cache after success: none|full|<duration> (default none)")
	ackEveryRaw = encoding.HumanBytes(defaultCLIAckEveryBytes)
	cf.StringVar(&ackEveryRaw, "a", "ack-every", ackEveryRaw, "Bytes between progress acks; e.g. 1B, 4KiB, 8MiB")
	cf.StringVar(&deadlineRaw, "", "deadline", "", "Transfer deadline (e.g. 60s, 5m)")
	cf.StringVar(&traceFile, "", "trace", "", "Write runtime/trace output to this file")
	cf.StringVar(&statsPath, "", "stats", "", "Write a JSON statistics object for this run to this file at exit")
	if err := cf.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}
	eventTargets := resolveEventTargets(progressFilePaths, progressFormats)
	var sink *events.Sink
	if len(eventTargets) > 0 {
		sink = events.NewSink()
		interval, _ := time.ParseDuration(progressIntervalRaw)
		defer events.StartTargetWriter(sink, events.Header{Side: "c"}, interval, eventTargets).Stop()
	}
	stats := txstats.NewRecorder(statsPath, "get", sink)
	if stats != nil {
		lastErr := newLastLineWriter(stderr)
		stderr = lastErr
		defer func() {
			if err := stats.Finish(code, lastErr.Last()); err != nil {
				fmt.Fprintf(lastErr, "write --stats: %v\n", err)
			}
		}()
	}
	stopTracing := startTracing(traceFile, stderr)
	defer stopTracing()
	if cf.NArg() < 1 || cf.NArg() > 2 {
		fmt.Fprintln(stderr, "get requires REMOTE_SRC and an optional LOCAL_DST")
		return 2
	}
	src, err := parseSource(cf.Arg(0))
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	var serverURL, remotePath string
	if src.IsLocal {
		remotePath = src.LocalPath
	} else {
		serverURL = src.HostPort
		remotePath = src.ServerPath
	}
	localDst := cf.Arg(1)
	{
		enabled, budget, err := parseCacheLoadFlag(cacheLoadRaw)
		if err != nil {
			fmt.Fprintf(stderr, "invalid --cache-load: %v\n", err)
			return 2
		}
		cacheLoadEnabled = enabled
		cacheLoadBudget = budget
	}
	progressInterval, err := time.ParseDuration(progressIntervalRaw)
	if err != nil {
		fmt.Fprintf(stderr, "invalid --progress-interval: %v\n", err)
		return 2
	}
	progressTargets, err := cliflags.ResolveProgressTargets(progressFilePaths, progressFormats)
	if err != nil {
		fmt.Fprintf(stderr, "invalid --progress-path/--progress-format: %v\n", err)
		return 2
	}
	ackEvery, err := encoding.ParseByteSize(ackEveryRaw)
	if err != nil || ackEvery <= 0 {
		fmt.Fprintf(stderr, "invalid --ack-every: %v\n", err)
		return 2
	}
	var fsyncInterval int64
	if fsyncIntervalRaw == "-1" {
		fsyncInterval = -1
	} else {
		fsyncInterval, err = encoding.ParseByteSize(fsyncIntervalRaw)
		if err != nil {
			fmt.Fprintf(stderr, "invalid --fsync-interval: %v\n", err)
			return 2
		}
		if fsyncInterval < 0 {
			fmt.Fprintln(stderr, "--fsync-interval must be >= 0 or -1")
			return 2
		}
	}
	compress, err := resolveCompress(compressRaw)
	if err != nil {
		fmt.Fprintf(stderr, "invalid --compress: %v\n", err)
		return 2
	}
	var deadlineMS int64
	if deadlineRaw != "" {
		d, dErr := time.ParseDuration(deadlineRaw)
		if dErr != nil || d <= 0 {
			fmt.Fprintf(stderr, "invalid --deadline: %v\n", dErr)
			return 2
		}
		deadlineMS = d.Milliseconds()
	}

	// Resolve output path: LOCAL_DST overrides, default is basename in cwd.
	outputPath := strings.TrimSpace(localDst)
	if outputPath == "" {
		outputPath = filepath.Base(remotePath)
	}
	if skipWrite {
		outputPath = os.DevNull
	}
	stats.Begin(outputPath)

	if src.IsLocal {
		return runLocalGetCLI(localGetArgs{
			srcPath:          src.LocalPath,
			outputPath:       outputPath,
			skipFsync:        skipFsync,
			cacheLoadEnabled: cacheLoadEnabled,
			cacheLoadBudget:  cacheLoadBudget,
			progressInterval: progressInterval,
			stats:            stats,
		}, stdout, stderr)
	}

	// Remote only: a local copy never reads TX_AUTH_TOKEN or loads keys.
	auth, err := resolveClientAuth(authFlags, stderr)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	if auth.faults != nil {
		defer pagecache.SetFaults(auth.faults)()
	}
	effectiveConcurrency := tx.DefaultClientConcurrency()
	if concurrency > 0 {
		effectiveConcurrency = concurrency
	}

	client := tx.NewClient(serverURL, append(auth.options(), tx.WithLoadStrategy(tx.LoadStrategyFast), tx.WithComp(compress), tx.WithClientMetrics(stats.ClientMetrics()), tx.WithEventSink(stats.EventSink()), tx.WithConcurrency(concurrency))...)
	defer client.Close()

	// Fetch manifest for the single file (skip full probe).
	fmt.Fprintf(stderr, "get(addr=[%s], path=[%s])\n", serverURL, remotePath)
	stats.Phase("manifest")
	manifestResp, err := client.GetManifest(context.Background(), tx.GetManifestRequest{
		Directory:   remotePath,
		Mode:        tx.LoadStrategyFast,
		LinkMbps:    0,
		Concurrency: effectiveConcurrency,
		DeadlineMS:  deadlineMS,
		CacheMap:    cacheMapValue(cacheLoadEnabled),
	})
	if err != nil {
		failf(stderr, stats, "get failed: %v", err)
		return 1
	}
	manifest := manifestResp.Manifest
	if len(manifest.Entries) != 1 {
		failf(stderr, stats, "get failed: expected single file manifest, got %d entries", len(manifest.Entries))
		return 1
	}
	entry := manifest.Entries[0]
	stats.SetTID(manifest.TransferID)
	stats.AddFiles(countRegularFiles(manifest.Entries), entry.Size)
	fmt.Fprintf(stderr, "get-manifest: tid=%s file=%s size=%s\n", manifest.TransferID, entry.Path, encoding.HumanBytes(entry.Size))

	// Mini-probe to detect server send buffer and compute batch size.
	stats.Phase("probe")
	var miniProbe tx.ProbeResponse
	if probe, probeErr := client.ProbeLink(context.Background(), tx.ProbeRequest{ProbeBytes: 1}); probeErr == nil {
		miniProbe = probe
	}
	batchPlan := tx.ExplainBatchMaxBytes(
		miniProbe.SuggestedConcurrency,
		client.WindowConcurrency,
		client.FileRequestWindowBytes,
		miniProbe.ServerSendBufBytes,
		miniProbe.LinkMbps,
	)
	batchSize := batchPlan.BatchMaxBytes
	transferCtx, cancelTransfer := context.WithCancel(context.Background())
	defer cancelTransfer()
	probeInfo := startTransferProbeReporter(transferCtx, client, manifest.TransferID, tx.LoadStrategyFast, defaultCLIProbeBytes, miniProbe.LinkMbps)
	defer probeInfo.stop()

	start := time.Now()
	progressUpdates := make(chan tx.DownloadProgressUpdate, 128)
	var onProgressUpdate func(tx.DownloadProgressUpdate)
	if verbose {
		progressReporter := newVerboseProgressReporter(stderr)
		onProgressUpdate = progressReporter.ReportUpdate
	}
	forwardProgress := func(update tx.DownloadProgressUpdate) {
		if onProgressUpdate != nil {
			onProgressUpdate(update)
		}
	}
	// Use a no-op progress writer (no .tx state for single-file get).
	go func() {
		for update := range progressUpdates {
			forwardProgress(update)
		}
	}()

	syncWorker, stopSync := fsync.StartSyncWorker(fsyncInterval, skipFsync, progressInterval, stderr,
		fsync.WithFaults(auth.faults))
	defer func() {
		stopCtx, cancelStop := context.WithTimeout(context.Background(), defaultFsyncTimeout)
		if err := stopSync(stopCtx); err != nil {
			code = finishSyncError(stderr, stats, err, nil, code)
		}
		cancelStop()
		if !skipFsync && outputPath != "-" && outputPath != os.DevNull {
			syncCtx, cancel := context.WithTimeout(context.Background(), defaultSyncfsTimeout)
			defer cancel()
			if err := fsync.SyncfsDir(syncCtx, filepath.Dir(outputPath), progressInterval, stderr, fsync.WithFaults(auth.faults)); err != nil {
				stats.Warn(err.Error())
			}
		}
	}()

	var totalCopied atomic.Int64
	var stopStatusPolling func()
	if verbosityFromFlags(progress, verbose) >= 1 {
		stopStatusPolling = startVerboseStatusPolling(manifest.TransferID, client, &totalCopied, entry.Size, nil, 1, probeInfo, stderr)
		defer stopStatusPolling()
	}
	outputWriter := func(me tx.ManifestEntry, offset int64) (io.WriteCloser, func() error, error) {
		w, syncFn, wErr := openDownloadOutput(me, offset, outputPath, stdout, syncWorker, auth.faults)
		if wErr != nil {
			return nil, nil, wErr
		}
		return &countingWriter{Writer: w, total: &totalCopied}, syncFn, nil
	}
	if len(progressTargets) > 0 {
		totalBytes := entry.Size
		stopProgressFile := filexfer.StartProgressFileWriter(context.Background(), progressTargets, progressInterval, func() filexfer.ProgressStatus {
			copied := totalCopied.Load()
			if totalBytes > 0 && copied > totalBytes {
				copied = totalBytes
			}
			doneFiles := uint64(0)
			if totalBytes <= 0 || copied >= totalBytes {
				doneFiles = 1
			}
			return filexfer.ProgressStatus{
				Source:     "client",
				DoneFiles:  doneFiles,
				TotalFiles: 1,
				DoneBytes:  copied,
				TotalBytes: totalBytes,
			}
		})
		defer func() { stopProgressFile(err == nil) }()
	}

	stats.Phase("data")
	downloadBatchResp, err := client.GetFiles(transferCtx, tx.GetFilesRequest{
		Manifest:           manifest,
		FileIDs:            []uint64{entry.ID},
		BatchMaxBytes:      batchSize,
		SplitWindowWorkers: batchPlan.SplitWindowWorkers,
		OutputWriter:       outputWriter,
		ProgressUpdates:    progressUpdates,
	})
	elapsed := time.Since(start)
	stats.Phase("finalize")
	if err != nil {
		failf(stderr, stats, "get failed: %v", err)
		return 1
	}
	if len(downloadBatchResp.Files) != 1 {
		failf(stderr, stats, "get failed: expected one downloaded file, got %d", len(downloadBatchResp.Files))
		return 1
	}
	downloadResp := downloadBatchResp.Files[0]
	if err := applyDownloadedTrailerMetadata(outputPath, downloadResp.Meta.TrailerMetadata); err != nil {
		failf(stderr, stats, "get failed: %v", err)
		return 1
	}
	if meta := downloadResp.Meta.TrailerMetadata; meta != nil && meta.Changed {
		// A get keeps no state to fetch the file again from, so it marks
		// the file stale for a later copy and fails.
		if !isDiscardDestination(outputPath) {
			_ = invalidateForRefetch(outputPath, entry.Mtime)
		}
		failf(stderr, stats, "get failed: %s changed on the source while being sent; run the get again", outputPath)
		return 1
	}
	if cacheLoadEnabled {
		touchGetCache(outputPath, entry, cacheLoadBudget, stderr)
	}
	printFileMetrics(stdout, manifest.TransferID, entry.ID, outputPath, downloadResp.Meta, downloadResp.LocalFileHash, elapsed)
	return 0
}

func touchGetCache(outputPath string, entry tx.ManifestEntry, cacheLoadBudget time.Duration, stderr io.Writer) {
	if !pagecache.TouchSupported() || outputPath == "-" || outputPath == os.DevNull || len(entry.PageCache) == 0 {
		return
	}
	ce := &pagecache.CacheEntry{}
	if err := encoding.DecodePageCacheEntry(entry.PageCache, ce); err != nil || ce.Empty() {
		return
	}
	budget := pagecache.SystemPageBudget(pagecache.TouchCacheReserveBytes)
	ctx := context.Background()
	cancel := func() {}
	if cacheLoadBudget > 0 {
		ctx, cancel = context.WithTimeout(ctx, cacheLoadBudget)
	}
	defer cancel()
	start := time.Now()
	summary, touchErr := pagecache.TouchEntries(ctx, func(yield func(pagecache.TouchEntry) bool) {
		yield(pagecache.TouchEntry{Path: outputPath, Entry: ce})
	}, budget, 1)
	status := "[ok]"
	budgetPart := ""
	if errors.Is(touchErr, context.DeadlineExceeded) {
		status = "[partial-ok]"
		budgetPart = fmt.Sprintf(" budget=%s", cacheLoadBudget)
	}
	errPart := ""
	if summary.OpenErrors+summary.AdviseErrors+summary.ReadErrors > 0 {
		errPart = fmt.Sprintf(" errs=open=%d/advise=%d/read=%d",
			summary.OpenErrors, summary.AdviseErrors, summary.ReadErrors)
	}
	fmt.Fprintf(stderr,
		"cache-touch: %s warmed=%d/1 budget-pages=%d total-pages=%d%s elapsed=%s%s\n",
		status, summary.Touched, budget, ce.NumResidentPages(), budgetPart, time.Since(start).Round(time.Millisecond), errPart,
	)
}
