package filexfercli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jolynch/tx"
	"github.com/jolynch/tx/internal/cliflags"
	"github.com/jolynch/tx/internal/events"
	"github.com/jolynch/tx/internal/filexfer"
	"github.com/jolynch/tx/internal/filexfer/encoding"
	"github.com/jolynch/tx/internal/pagecache"
	"github.com/jolynch/tx/internal/txstats"
)

// parseVerifyFlag parses the --verify flag value into (verifyMeta, dataSamplePct, budget, error).
//
//	none    → false, 0,   0
//	meta    → true,  0,   0
//	N%data  → true,  N,   0     (1-100)
//	full    → true,  100, 0
//	<dur>   → true,  100, dur   (e.g. 30s, 5m — meta + 100% data with time budget)
func parseVerifyFlag(raw string) (bool, int, time.Duration, error) {
	s := strings.TrimSpace(raw)
	switch s {
	case "none":
		return false, 0, 0, nil
	case "meta":
		return true, 0, 0, nil
	case "full":
		return true, 100, 0, nil
	}
	if strings.HasSuffix(s, "%data") {
		numStr := strings.TrimSuffix(s, "%data")
		n, err := strconv.Atoi(numStr)
		if err != nil || n < 1 || n > 100 {
			return false, 0, 0, fmt.Errorf("invalid data sample percent %q; must be 1-100", numStr)
		}
		return true, n, 0, nil
	}
	if d, err := time.ParseDuration(s); err == nil {
		if d <= 0 {
			return false, 0, 0, fmt.Errorf("--verify duration must be > 0")
		}
		return true, 100, d, nil
	}
	return false, 0, 0, fmt.Errorf("unsupported --verify value %q (supported: none, meta, N%%data, full, <duration>)", s)
}

func parseCacheLoadFlag(raw string) (bool, time.Duration, error) {
	s := strings.TrimSpace(raw)
	switch s {
	case "none":
		return false, 0, nil
	case "full":
		return true, 0, nil
	}
	if d, err := time.ParseDuration(s); err == nil {
		if d <= 0 {
			return false, 0, fmt.Errorf("--cache-load duration must be > 0")
		}
		return true, d, nil
	}
	return false, 0, fmt.Errorf("unsupported --cache-load value %q (supported: none, full, <duration>)", s)
}

type copyCLIConfig struct {
	remoteSrc string
	localDst  string
	authFlags clientAuthFlags
	// auth is resolved from authFlags once and shared by every phase.
	auth                clientAuth
	compressRaw         string
	modeRaw             string
	concurrency         int
	ackEveryRaw         string
	probeSizeRaw        string
	deadlineRaw         string
	traceFile           string
	progressFilePaths   []string
	progressFormats     []string
	progressIntervalRaw string
	clean               bool
	skipFetch           bool
	skipWrite           bool
	skipFsync           bool
	fsyncIntervalRaw    string
	verifyRaw           string
	verifyMeta          bool
	verifyDataSamplePct int
	verifyBudget        time.Duration
	cacheLoadRaw        string
	cacheLoadEnabled    bool
	cacheLoadBudget     time.Duration
	verbose             bool
	progress            bool
	yes                 bool
	statsPath           string
	stats               *txstats.Recorder
	// client is the copy's shared client; nil makes the phase build its own.
	client *tx.Client
	// verifyFrameSize overrides the sampled slot size (0 is 4 MiB); only
	// tests set it.
	verifyFrameSize int64
}

// cacheMapValue maps the boolean "did the caller enable --cache-load?"
// onto the TXFER cache-map wire value. Centralized so the CLI keeps a
// single source of truth.
func cacheMapValue(cacheLoad bool) string {
	if cacheLoad {
		return "send"
	}
	return "none"
}

func cleanupCopyState(targetDir string, stderr io.Writer) int {
	ps, err := newTxState(targetDir)
	if err != nil {
		fmt.Fprintf(stderr, "invalid target directory: %v\n", err)
		return 1
	}
	if err := os.RemoveAll(ps.StateDir); err != nil && !os.IsNotExist(err) {
		fmt.Fprintf(stderr, "remove state directory failed: %v\n", err)
		return 1
	}
	_ = os.Remove(filepath.Dir(ps.StateDir))
	return 0
}

func runCopyCLI(args []string, stdout io.Writer, stderr io.Writer) (code int) {
	cf := cliflags.New("copy")
	cf.SetOutput(stderr)
	cf.FlagSet().Usage = func() {
		fmt.Fprintln(stderr, "usage: tx recv copy [flags] REMOTE_SRC LOCAL_DST")
		fmt.Fprintln(stderr)
		fmt.Fprintln(stderr, "REMOTE_SRC is tx://host:port/abs/path (for example tx://1.2.3.4:3453/srv/data);")
		fmt.Fprintln(stderr, "host:port may be omitted (tx:///srv/data) to use 127.0.0.1:3453. A local path")
		fmt.Fprintln(stderr, "(file:///abs/path, /abs/path, or relative) does a daemonless same-machine copy")
		fmt.Fprintln(stderr, "via copy_file_range (fast mode only).")
		fmt.Fprintln(stderr)
		fmt.Fprintln(stderr, "Copy REMOTE_SRC from the remote to LOCAL_DST on the local machine.")
		fmt.Fprintln(stderr)
		fmt.Fprintln(stderr, "Behavior:")
		fmt.Fprintln(stderr, "  - If LOCAL_DST does not exist and no prior .tx/<dst>/ state: full transfer")
		fmt.Fprintln(stderr, "  - If LOCAL_DST does not exist but .tx/<dst>/ exists: resume via SYNC")
		fmt.Fprintln(stderr, "  - If LOCAL_DST exists: diff remote and send deltas")
		fmt.Fprintln(stderr, "  - --clean removes LOCAL_DST and .tx/<dst>/, then forces a clean transfer")
		fmt.Fprintln(stderr, "  - --skip-fetch fetches and writes manifest state only; no start/sync")
		fmt.Fprintln(stderr, "  - --skip-write fetches bodies to a discard sink and never mutates LOCAL_DST")
		fmt.Fprintf(stderr, "  - --verify=MODE post-copy verification: none|meta|N%%data|full|<dur>\n")
		fmt.Fprintln(stderr)
		cf.PrintDefaults(stderr)
	}
	cfg := copyCLIConfig{
		ackEveryRaw:         encoding.HumanBytes(defaultCLIAckEveryBytes),
		probeSizeRaw:        encoding.HumanBytes(defaultCLIProbeBytes),
		progressIntervalRaw: "1s",
		fsyncIntervalRaw:    "512MiB",
		cacheLoadRaw:        "none",
		progress:            true,
	}
	cf.BoolVar(&cfg.clean, "", "clean", false, "Remove LOCAL_DST first, then force a clean transfer")
	cf.BoolVar(&cfg.skipFetch, "", "skip-fetch", false, "Fetch and persist remote manifest state only; do not start or sync files")
	cf.BoolVar(&cfg.skipWrite, "", "skip-write", false, "Do not mutate LOCAL_DST; fetch file bodies to discard instead of writing them")
	cf.BoolVar(&cfg.skipFsync, "", "skip-fsync", false, "Acknowledge writes without fdatasync")
	cf.StringVar(&cfg.fsyncIntervalRaw, "", "fsync-interval", cfg.fsyncIntervalRaw, "Background fsync batch threshold; 0=inline fdatasync, -1=syncfs-only at exit")
	cf.StringVar(&cfg.verifyRaw, "", "verify", "meta", "Integrity checks after copy: none|meta|N%data|full|<duration> (default meta)")
	cf.StringVar(&cfg.cacheLoadRaw, "", "cache-load", cfg.cacheLoadRaw, "Mirror sender page cache after success: none|full|<duration> (default none)")
	cf.StringVar(&cfg.modeRaw, "", "mode", tx.LoadStrategyFast, "Server read strategy: fast|gentle")
	cfg.authFlags.register(cf)
	cf.StringVar(&cfg.compressRaw, "", "compress", "", "Compression algorithm: adapt|none|lz4|zstd (default: adapt)")
	cf.IntVar(&cfg.concurrency, "", "concurrency", 0, "Parallel download / verification workers and data connections (0=adapt from server)")
	cf.BoolVar(&cfg.progress, "", "progress", true, "Show transfer progress every 2s")
	cf.BoolVar(&cfg.verbose, "v", "verbose", false, "Per-file progress output")
	cf.StringSliceVar(&cfg.progressFilePaths, "p", "progress-path", "Progress output target; repeatable, use - for stdout")
	cf.StringSliceVar(&cfg.progressFormats, "f", "progress-format", "Progress format: json|int|events; 1 applies to all targets, or one per target (default json)")
	cf.StringVar(&cfg.progressIntervalRaw, "", "progress-interval", cfg.progressIntervalRaw, "Progress write interval (e.g. 500ms, 10s)")
	cf.BoolVar(&cfg.yes, "y", "yes", false, "Skip confirmation prompt on sync paths")
	cf.StringVar(&cfg.ackEveryRaw, "a", "ack-every", cfg.ackEveryRaw, "Bytes between progress acks; e.g. 1B, 4KiB, 8MiB")
	cf.StringVar(&cfg.probeSizeRaw, "", "probe-size", cfg.probeSizeRaw, "Probe payload size; e.g. 1B, 4KiB, 8MiB")
	cf.StringVar(&cfg.deadlineRaw, "", "deadline", "", "Transfer deadline (e.g. 60s, 5m)")
	cf.StringVar(&cfg.traceFile, "", "trace", "", "Write runtime/trace output to this file")
	cf.StringVar(&cfg.statsPath, "", "stats", "", "Write a JSON statistics object for this run to this file at exit")
	if err := cf.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}
	eventTargets := resolveEventTargets(cfg.progressFilePaths, cfg.progressFormats)
	var sink *events.Sink
	if len(eventTargets) > 0 {
		sink = events.NewSink()
		interval, _ := time.ParseDuration(cfg.progressIntervalRaw)
		// Registered before the stats defer so it runs after it: the final
		// write includes run_end.
		defer events.StartTargetWriter(sink, events.Header{Side: "c"}, interval, eventTargets).Stop()
	}
	if cfg.stats = txstats.NewRecorder(cfg.statsPath, "copy", sink); cfg.stats != nil {
		lastErr := newLastLineWriter(stderr)
		stderr = lastErr
		defer func() {
			if err := cfg.stats.Finish(code, lastErr.Last()); err != nil {
				fmt.Fprintf(lastErr, "write --stats: %v\n", err)
			}
		}()
	}
	if cf.NArg() != 2 {
		fmt.Fprintln(stderr, "copy requires exactly two positional arguments: REMOTE_SRC LOCAL_DST")
		return 2
	}
	src, err := parseSource(cf.Arg(0))
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	cfg.localDst = cf.Arg(1)
	cfg.stats.Begin(cfg.localDst)
	if src.IsLocal {
		cfg.remoteSrc = src.LocalPath
	} else {
		cfg.remoteSrc = src.ServerPath
	}
	{
		meta, dataPct, budget, err := parseVerifyFlag(cfg.verifyRaw)
		if err != nil {
			fmt.Fprintf(stderr, "invalid --verify: %v\n", err)
			return 2
		}
		cfg.verifyMeta = meta
		cfg.verifyDataSamplePct = dataPct
		cfg.verifyBudget = budget
	}
	{
		enabled, budget, err := parseCacheLoadFlag(cfg.cacheLoadRaw)
		if err != nil {
			fmt.Fprintf(stderr, "invalid --cache-load: %v\n", err)
			return 2
		}
		cfg.cacheLoadEnabled = enabled
		cfg.cacheLoadBudget = budget
	}
	// If --verify=<dur> was passed but --cache-load lacks an explicit
	// duration, inherit the verify deadline so the touch pass and the
	// post-touch cache-verify pass share the same overall budget.
	if cfg.cacheLoadEnabled && cfg.cacheLoadBudget == 0 && cfg.verifyBudget > 0 {
		cfg.cacheLoadBudget = cfg.verifyBudget
	}
	if cfg.verifyDataSamplePct > 0 && (cfg.skipFetch || cfg.skipWrite) {
		fmt.Fprintf(stderr, "--verify N%%data/full cannot be used with --skip-fetch or --skip-write\n")
		return 2
	}
	if cfg.verifyMeta && cfg.skipWrite {
		fmt.Fprintln(stderr, "--verify meta cannot be used with --skip-write")
		return 2
	}
	if src.IsLocal {
		return runLocalCopyCLI(src.LocalPath, cfg.localDst, cfg, stdout, stderr)
	}
	serverURL := src.HostPort
	auth, err := resolveClientAuth(cfg.authFlags, stderr)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	cfg.auth = auth
	if auth.faults != nil {
		defer pagecache.SetFaults(auth.faults)()
	}
	compress, err := resolveCompress(cfg.compressRaw)
	if err != nil {
		fmt.Fprintf(stderr, "invalid --compress: %v\n", err)
		return 2
	}
	loadStrategy, err := resolveLoadStrategy(cfg.modeRaw)
	if err != nil {
		fmt.Fprintf(stderr, "invalid --mode: %v\n", err)
		return 2
	}
	if loadStrategy == tx.LoadStrategyGentle && cfg.cacheLoadEnabled {
		fmt.Fprintln(stderr, "--cache-load cannot be used with --mode gentle")
		return 2
	}
	probeBytes, err := encoding.ParseByteSize(cfg.probeSizeRaw)
	if err != nil || probeBytes <= 0 {
		fmt.Fprintf(stderr, "invalid --probe-size: %v\n", err)
		return 2
	}
	ackEvery, err := encoding.ParseByteSize(cfg.ackEveryRaw)
	if err != nil || ackEvery <= 0 {
		fmt.Fprintf(stderr, "invalid --ack-every: %v\n", err)
		return 2
	}
	var fsyncInterval int64
	if cfg.fsyncIntervalRaw == "-1" {
		fsyncInterval = -1
	} else {
		fsyncInterval, err = encoding.ParseByteSize(cfg.fsyncIntervalRaw)
		if err != nil {
			fmt.Fprintf(stderr, "invalid --fsync-interval: %v\n", err)
			return 2
		}
		if fsyncInterval < 0 {
			fmt.Fprintln(stderr, "--fsync-interval must be >= 0 or -1")
			return 2
		}
	}
	progressInterval, err := time.ParseDuration(cfg.progressIntervalRaw)
	if err != nil {
		fmt.Fprintf(stderr, "invalid --progress-interval: %v\n", err)
		return 2
	}
	progressTargets, err := cliflags.ResolveProgressTargets(cfg.progressFilePaths, cfg.progressFormats)
	if err != nil {
		fmt.Fprintf(stderr, "invalid --progress-path/--progress-format: %v\n", err)
		return 2
	}
	var deadlineMS int64
	if cfg.deadlineRaw != "" {
		d, err := time.ParseDuration(cfg.deadlineRaw)
		if err != nil {
			fmt.Fprintf(stderr, "invalid --deadline: %v\n", err)
			return 2
		}
		if d <= 0 {
			fmt.Fprintln(stderr, "--deadline must be > 0")
			return 2
		}
		deadlineMS = d.Milliseconds()
	}

	// One client serves every phase, so its connection pools warm once, during
	// the probe and manifest walk, rather than per phase.
	cfg.client = tx.NewClient(serverURL, append(auth.options(), tx.WithLoadStrategy(loadStrategy), tx.WithComp(compress), tx.WithClientMetrics(cfg.stats.ClientMetrics()), tx.WithEventSink(cfg.stats.EventSink()), tx.WithConcurrency(cfg.concurrency))...)
	defer cfg.client.Close()

	localExists := pathExists(cfg.localDst)
	if cfg.verifyMeta && cfg.skipFetch && !localExists {
		fmt.Fprintln(stderr, "--verify with --skip-fetch requires an existing LOCAL_DST")
		return 2
	}
	ps, err := newTxState(cfg.localDst)
	if err != nil {
		fmt.Fprintf(stderr, "invalid local destination: %v\n", err)
		return 2
	}
	if cfg.clean && !cfg.skipFetch {
		if err := os.RemoveAll(cfg.localDst); err != nil && !os.IsNotExist(err) {
			fmt.Fprintf(stderr, "remove local destination failed: %v\n", err)
			return 1
		}
		if err := os.RemoveAll(ps.StateDir); err != nil && !os.IsNotExist(err) {
			fmt.Fprintf(stderr, "remove state directory failed: %v\n", err)
			return 1
		}
		_ = os.Remove(filepath.Dir(ps.StateDir))
		localExists = false
	}
	hasPriorState := pathExists(ps.ServerManifestPath)
	metadataFailures := &metadataFailureCollector{}
	sourceChanges := &sourceChangeMarker{}
	copyVerbosity := verbosityFromFlags(cfg.progress, cfg.verbose)

	transferCfg := transferArgs{
		sourceDir:    cfg.remoteSrc,
		targetDir:    cfg.localDst,
		auth:         auth,
		loadStrategy: loadStrategy,
		probeBytes:   probeBytes,
		verbosity:    0,
		deadlineMS:   deadlineMS,
		cacheLoad:    cfg.cacheLoadEnabled,
		stats:        cfg.stats,
		client:       cfg.client,
	}
	// Resume path: prior .tx/<dst>/manifest.server exists from an interrupted
	// run, and the user has not re-created LOCAL_DST. Refresh via SYNC and
	// carry progress forward instead of re-fetching the whole manifest.
	useResume := hasPriorState && !localExists && !cfg.skipFetch
	freshCopy := !hasPriorState && !localExists && !cfg.skipFetch
	if freshCopy {
		// Staging without a saved server manifest holds no resumable state,
		// only leftovers of a killed run that would be renamed into place.
		if err := os.RemoveAll(ps.StagingDir); err != nil {
			fmt.Fprintf(stderr, "remove stale staging directory failed: %v\n", err)
			return 1
		}
	}
	// Pre-create only for a fresh copy: resumes and deltas have existing
	// files, and --skip-write and --skip-fetch write none.
	transferCfg.precreate = freshCopy && !cfg.skipWrite
	if useResume {
		if code := runResumeRefresh(serverURL, transferCfg, stderr); code != 0 {
			return code
		}
	} else {
		if code := runTransfer(serverURL, transferCfg, stdout, stderr); code != 0 {
			return code
		}
	}

	if cfg.skipFetch {
		if cfg.verifyMeta {
			return verifyCopy(serverURL, cfg, nil, stdout, stderr)
		}
		return 0
	}

	cfg.stats.Phase("data")
	// dataSync is what the data phase's sync, into an existing destination,
	// learned.
	var dataSync syncOutcome
	if localExists {
		syncCfg := syncArgs{
			sourceDir:           cfg.remoteSrc,
			targetDir:           cfg.localDst,
			auth:                auth,
			concurrency:         cfg.concurrency,
			concurrencyExplicit: cfg.concurrency > 0,
			ackEvery:            ackEvery,
			compress:            compress,
			noSync:              cfg.skipFsync,
			fsyncInterval:       fsyncInterval,
			skipWrite:           cfg.skipWrite,
			verbosity:           copyVerbosity,
			yes:                 cfg.yes,
			probeBytes:          probeBytes,
			traceFile:           cfg.traceFile,
			progressTargets:     progressTargets,
			progressInterval:    progressInterval,
			metadataFailures:    metadataFailures,
			sourceChanges:       sourceChanges,
			stats:               cfg.stats,
			client:              cfg.client,
			outcome:             &dataSync,
		}
		if code := runSync(serverURL, syncCfg, stdout, stderr); code != 0 {
			printMetadataMirrorWarnings(stderr, "copy", metadataFailures.snapshot(), copyVerbosity)
			return code
		}
		if dataSync.declined {
			// The user chose to leave the destination as it is; a closing
			// SYNC or verify would change or fail it regardless. Drop the
			// state, so no later run resumes or reports the declined copy.
			return cleanupCopyState(cfg.localDst, stderr)
		}
	} else {
		startCfg := startArgs{
			targetDir:           cfg.localDst,
			auth:                auth,
			verbosity:           copyVerbosity,
			concurrency:         cfg.concurrency,
			concurrencyExplicit: cfg.concurrency > 0,
			ackEvery:            ackEvery,
			compress:            compress,
			noSync:              cfg.skipFsync,
			fsyncInterval:       fsyncInterval,
			discard:             cfg.skipWrite,
			deadlineMS:          deadlineMS,
			traceFile:           cfg.traceFile,
			progressTargets:     progressTargets,
			progressInterval:    progressInterval,
			metadataFailures:    metadataFailures,
			sourceChanges:       sourceChanges,
			stats:               cfg.stats,
			client:              cfg.client,
		}
		if code := runStart(serverURL, startCfg, stdout, stderr); code != 0 {
			printMetadataMirrorWarnings(stderr, "copy", metadataFailures.snapshot(), copyVerbosity)
			return code
		}
	}

	cfg.stats.Phase("finalize")
	// When --verify or --cache-load is requested, run an end-of-copy SYNC
	// to detect drift the server tree may have accumulated mid-transfer.
	// The same loop also carries the cache-map=recv snapshot back when the
	// caller asked for cache-load. Up to maxSyncRounds attempts; copy
	// fails if the remote still has differences after the cap.
	needConverge := cfg.cacheLoadEnabled ||
		cfg.verifyMeta || cfg.verifyDataSamplePct > 0 || cfg.verifyBudget > 0
	exitCode := 0
	var converged syncOutcome
	if needConverge {
		// The closing SYNC walks the destination when verify-meta would walk
		// it anyway. It sends the saved manifest instead when --cache-load
		// needs that manifest's page-cache snapshots.
		liveWalk := cfg.verifyMeta && !cfg.cacheLoadEnabled
		if code := runEndOfCopyConvergence(
			serverURL, cfg,
			auth,
			ackEvery, compress, fsyncInterval, probeBytes,
			progressTargets, progressInterval,
			metadataFailures, sourceChanges,
			liveWalk, &converged,
			stdout, stderr,
		); code != 0 {
			if !cfg.verifyMeta || !converged.notConverged {
				return code
			}
			// The closing SYNC could not repair the destination, as when a
			// file's metadata will not apply. Verify anyway, so the run
			// reports what differs and still checks the data.
			exitCode = code
		}
	} else if n := sourceChanges.count(); n > 0 {
		// Without the closing SYNC nothing fetches the marked files in this
		// run, so the destination is known wrong until the next one.
		fmt.Fprintf(stderr, "copy: %d files changed on the source while being sent; rerun the copy to fetch them again\n", n)
		return 1
	}

	if cfg.verifyMeta {
		if code := verifyCopy(serverURL, cfg, converged.liveMatch, stdout, stderr); code != 0 && exitCode == 0 {
			exitCode = code
		}
	}
	metadataWarnings := metadataFailures.snapshot()
	if len(metadataWarnings) > 0 {
		printMetadataMirrorWarnings(stderr, "copy", metadataWarnings, copyVerbosity)
		if exitCode == 0 {
			exitCode = 1
		}
	}
	if exitCode != 0 {
		return exitCode
	}

	// Only touch and cleanup if success
	if cfg.cacheLoadEnabled {
		touchCopyCache(cfg, progressInterval, stderr)
	}
	if code := cleanupCopyState(cfg.localDst, stderr); code != 0 {
		return code
	}
	return 0
}

// cacheProgressState holds the counters and budgets formatCacheProgressLine
// renders. Budgets <= 0 indicate "unknown / unlimited" and cause their
// denominator slot to render as `n/a`.
type cacheProgressState struct {
	filesTouched int64
	totalFiles   int64
	bytesTouched int64
	totalBytes   int64
	pagesTouched int64
	pageBudget   int64
	elapsed      time.Duration
	timeBudget   time.Duration
}

const (
	cacheProgressCountWidth    = 6
	cacheProgressBytesWidth    = 10
	cacheProgressDurationWidth = 5
)

// formatCacheProgressLine renders one progress / summary line in the same
// bracketed style as fsync-progress, ending with a `budget[time/time][mem/mem]`
// block. The status (`[ok]` / `[partial-ok]`) is baked into tag for the final
// summary; the periodic line passes tag="cache-progress:".
func formatCacheProgressLine(tag string, s cacheProgressState) string {
	filesTouched := max(s.filesTouched, int64(0))
	totalFiles := max(s.totalFiles, int64(0))
	bytesTouched := max(s.bytesTouched, int64(0))
	totalBytes := max(s.totalBytes, int64(0))

	var pctFiles, pctBytes float64
	if totalFiles > 0 {
		pctFiles = clampCachePercent(float64(filesTouched) * 100 / float64(totalFiles))
	}
	if totalBytes > 0 {
		pctBytes = clampCachePercent(float64(bytesTouched) * 100 / float64(totalBytes))
	}

	elapsedField := fixedWidthCacheDuration(s.elapsed)
	timeBudgetField := fixedWidthCacheDurationNA()
	if s.timeBudget > 0 {
		timeBudgetField = fixedWidthCacheDuration(s.timeBudget)
	}

	pageSize := int64(pagecache.PageSize())
	memUsedField := encoding.HumanBytesFixedWidth(max(s.pagesTouched, int64(0))*pageSize, cacheProgressBytesWidth)
	memBudgetField := fixedWidthCacheBytesNA()
	if s.pageBudget > 0 {
		memBudgetField = encoding.HumanBytesFixedWidth(s.pageBudget*pageSize, cacheProgressBytesWidth)
	}

	return fmt.Sprintf(
		"%s[%s/%s](%5.1f%%) [%s/%s](%5.1f%%) budget[%s/%s][%s/%s]",
		tag,
		encoding.HumanCount(uint64(filesTouched), cacheProgressCountWidth),
		encoding.HumanCount(uint64(totalFiles), cacheProgressCountWidth),
		pctFiles,
		encoding.HumanBytesFixedWidth(bytesTouched, cacheProgressBytesWidth),
		encoding.HumanBytesFixedWidth(totalBytes, cacheProgressBytesWidth),
		pctBytes,
		elapsedField,
		timeBudgetField,
		memUsedField,
		memBudgetField,
	)
}

func fixedWidthCacheDuration(d time.Duration) string {
	return fmt.Sprintf("%*s", cacheProgressDurationWidth, compactETA(d))
}

func fixedWidthCacheDurationNA() string {
	return fmt.Sprintf("%*s", cacheProgressDurationWidth, "n/a")
}

func fixedWidthCacheBytesNA() string {
	return fmt.Sprintf("%*s", cacheProgressBytesWidth, "n/a")
}

func clampCachePercent(pct float64) float64 {
	if pct < 0 {
		return 0
	}
	if pct > 100 {
		return 100
	}
	return pct
}

// runEndOfCopyConvergence drives a closing SYNC loop against the server,
// repairing any drift the response reveals. When --cache-load is on, the
// SYNC carries cache-map=recv so the server also restores its page cache
// from the saved snapshot. Returns 0 on convergence (within
// maxSyncRounds) and non-zero with a "remote has not converged" log line
// otherwise.
//
// With liveWalk, every round walks the destination into its SYNC,
// alongside the server's walk, and outcome records a round that converged
// on that walk so verify-meta need not walk the destination again.
// Otherwise round 0 sends the saved manifest, which needs no walk.
func runEndOfCopyConvergence(
	serverURL string,
	cfg copyCLIConfig,
	auth clientAuth,
	ackEvery int64,
	compress string,
	fsyncInterval int64,
	probeBytes int64,
	progressTargets []filexfer.ProgressTarget,
	progressInterval time.Duration,
	metadataFailures *metadataFailureCollector,
	sourceChanges *sourceChangeMarker,
	liveWalk bool,
	outcome *syncOutcome,
	stdout io.Writer,
	stderr io.Writer,
) int {
	ps, err := newTxState(cfg.localDst)
	if err != nil {
		fmt.Fprintf(stderr, "copy-converge: skip (%v)\n", err)
		return 0
	}
	saved, err := tx.LoadManifest(ps.ServerManifestPath)
	if err != nil {
		fmt.Fprintf(stderr, "copy-converge: skip (load manifest: %v)\n", err)
		return 0
	}
	cacheMap := "none"
	if cfg.cacheLoadEnabled {
		cacheMap = "recv"
	}
	syncCfg := syncArgs{
		sourceDir:           cfg.remoteSrc,
		targetDir:           cfg.localDst,
		auth:                auth,
		concurrency:         cfg.concurrency,
		concurrencyExplicit: cfg.concurrency > 0,
		ackEvery:            ackEvery,
		compress:            compress,
		noSync:              cfg.skipFsync,
		fsyncInterval:       fsyncInterval,
		skipWrite:           cfg.skipWrite,
		verbosity:           verbosityFromFlags(cfg.progress, cfg.verbose),
		yes:                 true, // never prompt — convergence is automatic
		probeBytes:          probeBytes,
		traceFile:           cfg.traceFile,
		progressTargets:     progressTargets,
		progressInterval:    progressInterval,
		metadataFailures:    metadataFailures,
		sourceChanges:       sourceChanges,
		client:              cfg.client,
		initialOldManifest:  saved,
		cacheMap:            cacheMap,
		logPrefix:           "copy-converge",
		outcome:             outcome,
	}
	if liveWalk {
		syncCfg.initialOldManifest = nil
	}
	if sourceChanges.count() > 0 {
		// The saved manifest says the marked files match; compare against
		// the destination instead, so this SYNC fetches them again.
		syncCfg.initialOldManifest = nil
	}
	return runSync(serverURL, syncCfg, stdout, stderr)
}

// touchCopyCache decodes per-file page-cache hints from the just-fetched
// manifest and issues posix_fadvise(WILLNEED) for each file, oldest-mtime
// first, up to a system-RAM-derived page budget. No-op on platforms where
// (*pagecache.CacheEntry).Touch isn't backed by real syscalls.
//
// Decoding happens lazily inside the TouchEntries yield closure so that the
// decompressed bitmaps for un-touched candidates never accumulate in memory,
// and so we never allocate a parallel slice of joined path strings — those
// are constructed only at the moment of yielding.
func touchCopyCache(cfg copyCLIConfig, progressInterval time.Duration, stderr io.Writer) {
	if !pagecache.TouchSupported() {
		return
	}
	ps, err := newTxState(cfg.localDst)
	if err != nil {
		fmt.Fprintf(stderr, "cache-touch: skip (%v)\n", err)
		return
	}
	manifest, err := tx.LoadManifest(ps.ServerManifestPath)
	if err != nil {
		fmt.Fprintf(stderr, "cache-touch: skip (load manifest: %v)\n", err)
		return
	}

	var candidateIndexes []int
	var totalBytes int64
	for i := range manifest.Entries {
		e := &manifest.Entries[i]
		if e.Type != encoding.EntryTypeFile || len(e.PageCache) == 0 {
			continue
		}
		candidateIndexes = append(candidateIndexes, i)
		totalBytes += e.Size
	}
	if len(candidateIndexes) == 0 {
		return
	}
	sort.Slice(candidateIndexes, func(i, j int) bool {
		return manifest.Entries[candidateIndexes[i]].Mtime < manifest.Entries[candidateIndexes[j]].Mtime
	})
	totalFiles := int64(len(candidateIndexes))

	budget := pagecache.SystemPageBudget(pagecache.TouchCacheReserveBytes)
	ctx := context.Background()
	cancel := func() {}
	if cfg.cacheLoadBudget > 0 {
		ctx, cancel = context.WithTimeout(ctx, cfg.cacheLoadBudget)
	}
	defer cancel()

	start := time.Now()
	var filesTouched, bytesTouched, pagesTouched int64
	lastProgress := start
	snapshot := func() cacheProgressState {
		return cacheProgressState{
			filesTouched: filesTouched,
			totalFiles:   totalFiles,
			bytesTouched: bytesTouched,
			totalBytes:   totalBytes,
			pagesTouched: pagesTouched,
			pageBudget:   budget,
			elapsed:      time.Since(start),
			timeBudget:   cfg.cacheLoadBudget,
		}
	}
	// Sample size scales with the total warmable bytes: ~10% of the chunks
	// the manifest covers. Big files contribute more chunks than small ones
	// so the retained sample is weighted by file size rather than file count.
	chunkSizeBytes := int64(pagecache.DefaultChunkSamplePages) * int64(pagecache.PageSize())
	totalChunks := (totalBytes + chunkSizeBytes - 1) / chunkSizeBytes
	sampleCap := int(float64(totalChunks) * pagecache.DefaultChunkSampleRate)
	if sampleCap < pagecache.MinChunkSampleCap {
		sampleCap = pagecache.MinChunkSampleCap
	}
	sampler := pagecache.NewChunkSampler(sampleCap, pagecache.DefaultChunkSamplePages)

	// Wipe the slate first: evict whatever pages the writer left in the page
	// cache for every transferred regular file. Without this step, the
	// receiver's cache state is the writer's "I just wrote these" plus our
	// WILLNEED additions — not the sender's snapshot we're trying to
	// reproduce. Use the same ctx so a tight --cache-load budget covers
	// evict + touch together.
	evict, _ := pagecache.EvictPaths(ctx, func(yield func(string) bool) {
		for i := range manifest.Entries {
			e := &manifest.Entries[i]
			if e.Type != encoding.EntryTypeFile {
				continue
			}
			if !yield(filepath.Join(ps.TargetDir, e.Path)) {
				return
			}
		}
	}, 0)
	if evict.Evicted+evict.Errors > 0 {
		fmt.Fprintf(stderr, "cache-evict: evicted=%d errors=%d\n", evict.Evicted, evict.Errors)
	}

	touchSummary, touchErr := pagecache.TouchEntries(ctx, func(yield func(pagecache.TouchEntry) bool) {
		for _, idx := range candidateIndexes {
			e := &manifest.Entries[idx]
			ce := &pagecache.CacheEntry{}
			if err := encoding.DecodePageCacheEntry(e.PageCache, ce); err != nil || ce.Empty() {
				continue
			}
			pages := int64(ce.NumResidentPages())
			te := pagecache.TouchEntry{
				Path:  filepath.Join(ps.TargetDir, e.Path),
				Entry: ce,
			}
			if !yield(te) {
				return
			}
			sampler.Observe(te)
			filesTouched++
			bytesTouched += e.Size
			pagesTouched += pages

			now := time.Now()
			if progressInterval > 0 && now.Sub(lastProgress) >= progressInterval {
				fmt.Fprintln(stderr, formatCacheProgressLine("cache-progress:", snapshot()))
				lastProgress = now
			}
		}
	}, budget, 0)

	status := "[ok]"
	if errors.Is(touchErr, context.DeadlineExceeded) {
		status = "[partial-ok]"
	}
	tag := "cache-touch:" + status
	if touchSummary.OpenErrors+touchSummary.AdviseErrors+touchSummary.ReadErrors > 0 {
		tag += fmt.Sprintf("[errs=open=%d/advise=%d/read=%d]",
			touchSummary.OpenErrors, touchSummary.AdviseErrors, touchSummary.ReadErrors)
	}
	fmt.Fprintln(stderr, formatCacheProgressLine(tag, snapshot()))

	// Reprobe runs against whatever fraction of the cache-load budget is
	// still on the clock. If the budget is already gone there's no time to
	// verify; skip entirely. The user already saw cache-touch:[partial-ok].
	reprobeCtx := context.Background()
	if cfg.cacheLoadBudget > 0 {
		remaining := cfg.cacheLoadBudget - time.Since(start)
		if remaining <= 0 {
			return
		}
		var reprobeCancel context.CancelFunc
		reprobeCtx, reprobeCancel = context.WithTimeout(reprobeCtx, remaining)
		defer reprobeCancel()
	}
	probe := pagecache.ReprobeChunks(reprobeCtx, sampler.Samples())
	if probe.SampledChunks > 0 || probe.Partial {
		fmt.Fprintln(stderr, formatCacheVerifyLine(probe))
	}
}

// formatCacheVerifyLine renders the post-touch verification line in the same
// bracketed style as cache-progress / cache-touch. Status is [ok] or
// [partial-ok] (the latter when the remaining cache-load budget expired
// mid-reprobe). The first bracket is SampledChunks/PlannedChunks; the
// percentage in parens is the kernel honor rate; the second bracket is
// honored/expected pages expressed as bytes.
func formatCacheVerifyLine(probe pagecache.ChunkProbeResult) string {
	status := "[ok]"
	if probe.Partial {
		status = "[partial-ok]"
	}
	var honorPct float64
	if probe.ExpectedPages > 0 {
		honorPct = clampCachePercent(float64(probe.HonoredPages) * 100 / float64(probe.ExpectedPages))
	}
	pageSize := int64(pagecache.PageSize())
	return fmt.Sprintf(
		"cache-verify:%s[%s/%s chunks](%5.1f%% honored) [%s/%s]",
		status,
		encoding.HumanCount(uint64(max(probe.SampledChunks, 0)), cacheProgressCountWidth),
		encoding.HumanCount(uint64(max(probe.PlannedChunks, 0)), cacheProgressCountWidth),
		honorPct,
		encoding.HumanBytesFixedWidth(probe.HonoredPages*pageSize, cacheProgressBytesWidth),
		encoding.HumanBytesFixedWidth(probe.ExpectedPages*pageSize, cacheProgressBytesWidth),
	)
}

func countManifestEntryTypes(entries []tx.ManifestEntry) (files, hardlinks, symlinks, dirs int) {
	for _, entry := range entries {
		switch entry.Type {
		case encoding.EntryTypeHard:
			hardlinks++
		case encoding.EntryTypeSymlink:
			symlinks++
		case encoding.EntryTypeDir:
			dirs++
		default:
			files++
		}
	}
	return
}

// verifyCopy runs verify-meta and then data verification. liveMatch, when
// non-nil, is the manifest of a closing SYNC round that converged on a walk
// of the destination taken during the round (syncOutcome.liveMatch). That
// round made verify-meta's entry comparison, so verifyCopy does not walk the
// destination again. It verifies against liveMatch rather than the saved
// manifest, since liveMatch is the newer view of the source, and its SYNC
// registered it as a transfer the server answers CXSUM and metadata for.
func verifyCopy(serverURL string, cfg copyCLIConfig, liveMatch *tx.Manifest, stdout io.Writer, stderr io.Writer) int {
	ps, err := newTxState(cfg.localDst)
	if err != nil {
		fmt.Fprintf(stderr, "invalid target directory: %v\n", err)
		return 2
	}
	var delta manifestDelta
	serverManifest := liveMatch
	if serverManifest == nil {
		serverManifest, err = tx.LoadManifest(ps.ServerManifestPath)
		if err != nil {
			fmt.Fprintf(stderr, "load server manifest failed: %v\n", err)
			return 1
		}
		localManifest, err := scanLocalDir(ps.TargetDir, serverManifest)
		if err != nil {
			fmt.Fprintf(stderr, "scan local directory failed: %v\n", err)
			return 1
		}
		delta = compareManifestEntries(localManifest, serverManifest)
	}
	metaFailed := false
	if len(delta.newFiles) > 0 || len(delta.staleFiles) > 0 || len(delta.removedPaths) > 0 {
		fmt.Fprintf(
			stderr,
			"copy-verify-meta: [fail] mismatch new=%d (%s) stale=%d (%s) rm=%d\n",
			len(delta.newFiles),
			encoding.HumanBytes(delta.newBytes),
			len(delta.staleFiles),
			encoding.HumanBytes(delta.staleBytes),
			len(delta.removedPaths),
		)
		metaFailed = true
	} else if err := verifyCopyRemoteMetadata(serverURL, cfg, serverManifest, ps.TargetDir); err != nil {
		fmt.Fprintf(stderr, "copy-verify-meta: [fail] %v\n", err)
		metaFailed = true
	} else {
		files, hardlinks, symlinks, dirs := countManifestEntryTypes(serverManifest.Entries)
		fmt.Fprintf(
			stderr,
			"copy-verify-meta: [ok] total=%d files=%d hardlinks=%d symlinks=%d dirs=%d\n",
			len(serverManifest.Entries),
			files,
			hardlinks,
			symlinks,
			dirs,
		)
	}
	return finishDataVerify(stderr, "copy-verify-data", cfg, metaFailed, func() (verifyDataResult, error) {
		return verifyCopyDataSamples(serverURL, cfg, serverManifest, stderr)
	})
}

func verifyCopyRemoteMetadata(serverURL string, cfg copyCLIConfig, manifest *tx.Manifest, targetDir string) error {
	if manifest == nil {
		return errors.New("missing manifest")
	}
	client, closeClient := phaseClient(cfg.client, serverURL, append(cfg.auth.options(), tx.WithClientMetrics(cfg.stats.ClientMetrics()), tx.WithEventSink(cfg.stats.EventSink()))...)
	defer closeClient()
	probeCtx, cancel := context.WithTimeout(context.Background(), verifyChecksumRequestTimeout)
	_, err := client.ProbeLink(probeCtx, tx.ProbeRequest{ProbeBytes: 1})
	cancel()
	if err != nil {
		return fmt.Errorf("probe metadata request limits: %w", err)
	}

	var dirs []tx.ManifestEntry
	for _, entry := range manifest.Entries {
		if entry.Type == encoding.EntryTypeDir {
			dirs = append(dirs, entry)
		}
	}
	labels := make(map[uint64]string, len(manifest.Entries)+1)
	localPaths := make(map[uint64]string, len(manifest.Entries)+1)
	labels[tx.RootFileID] = "."
	localPaths[tx.RootFileID] = targetDir
	for _, entry := range dirs {
		labels[entry.ID] = entry.Path
		localPaths[entry.ID] = filepath.Join(targetDir, filepath.FromSlash(entry.Path))
	}
	metaByID, err := client.GetEntryMetadata(context.Background(), manifest.TransferID, directoryMetadataPaths(manifest, dirs))
	if err != nil {
		return fmt.Errorf("remote metadata fetch failed: %w", err)
	}
	for fileID, meta := range metaByID {
		label := labels[fileID]
		if err := verifyLocalPathMetadata(label, localPaths[fileID], meta); err != nil {
			return err
		}
	}
	return nil
}

func verifyLocalPathMetadata(label string, path string, remote *tx.FileTrailerMetadata) error {
	if remote == nil {
		return fmt.Errorf("%s: missing remote metadata", label)
	}
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("%s: stat local path: %w", label, err)
	}
	local := encoding.CollectFileFrameMetadata(path, info)
	if remote.Mode != "" && remote.Mode != local.Mode {
		return fmt.Errorf("%s: mode mismatch local=%s remote=%s", label, local.Mode, remote.Mode)
	}
	if remote.MtimeNS > 0 && remote.MtimeNS != local.MtimeNS {
		return fmt.Errorf("%s: mtime mismatch local=%d remote=%d", label, local.MtimeNS, remote.MtimeNS)
	}
	if remote.UID != "" && remote.UID != local.UID {
		return fmt.Errorf("%s: uid mismatch local=%s remote=%s", label, local.UID, remote.UID)
	}
	if remote.GID != "" && remote.GID != local.GID {
		return fmt.Errorf("%s: gid mismatch local=%s remote=%s", label, local.GID, remote.GID)
	}
	return nil
}
