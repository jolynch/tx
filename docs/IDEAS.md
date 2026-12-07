# Ideas

Work worth doing later. Each entry says what to change and why, so it can be
picked up cold. Add ideas you find while working on something else here
instead of widening the current change; remove an entry when it ships.

## Bugs

- **A SYNC without a saved manifest has no transfer ID.** `runSync`'s
  fallback `serverManifest` (`cli_sync.go`, used with `-s` and no saved
  `.tx/` manifest) has no `TransferID` or `Root`, so every SYNC on that
  path fails with "manifest transfer id is required".
- **A plaintext client still writing a SYNC body sees a broken pipe.**
  When the server refuses SYNC up front (UNPROCESSABLE for a missing
  source), it closes without reading the body, so a client still writing
  gets "broken pipe" instead of the server's error. Noise sessions drain
  the request and report the error. A streamed walk widens the window.
- **A stalled destination walk fails a streamed SYNC.** The client writes
  its walk into the SYNC body, and `filepath.WalkDir` reads a whole
  directory before yielding any of it, so a directory read longer than the
  server's idle timeout ends the request with a broken pipe. A copy's
  closing SYNC then converges once more on the saved manifest, at the cost
  of a second walk in verify-meta, though a later round of that retry walks
  again and can stall the same way; `tx recv sync` fails. Empty
  non-terminal FX/1 frames, sent after the first data frame, could keep
  the body alive, or the client could buffer the walk when it stalls.
- **A destination that cannot hold metadata refetches once.** A sync round
  that compares against a walk of the destination, as copy's closing SYNC
  does under `--verify meta`, downloads a file again whenever its mode or
  mtime differs. When the destination cannot keep them (a failed metadata
  apply, or a filesystem without mode bits or with coarse mtimes), the next
  round finds the same differences and the run stops, after downloading
  those files a second time. A round could repair only the metadata of a
  file whose size matches and whose source is unchanged since the saved
  manifest, or skip files `metadataFailures` recorded.
- **Some `--cache-load` copies restore no page cache.** The server
  restores only from the `pc:` snapshots in the old manifest of a closing
  SYNC's round 0. A copy into an existing destination whose sync has work
  saves its merged manifest over the TXFER's, and a resumed copy saves the
  manifest of its refresh SYNC; neither carries snapshots, so the closing
  SYNC restores nothing. Those SYNCs could request `cache-map=send` and
  keep the snapshots they return.
- **A walk holds each directory's whole listing.** `filepath.WalkDir`
  reads and sorts every directory before its first callback, so TXFER and
  SYNC walks hold a directory's full `ReadDir` result, outside the SYNC
  walk buffer's accounting. Since SYNC walks before its request is valid, a
  bad request on a directory of millions of entries also waits for that
  read before its error reply. A walk that reads directories in batches
  would bound both.
- **A resume keys hard links without their target.** `makeStableEntryKey`
  (`internal/cmd/filexfercli/cli_transfer.go`) builds the key that carries
  progress across a resume from path, type, size, mtime, mode, and symlink
  target, but not a hard link's target. A link retargeted on the source
  between runs keeps its saved progress and may never point at its new
  target. Add the target's path, resolved within each manifest, as the sync
  delta's `entryMatcher` does. Unconfirmed whether a link's progress is
  saved before an interruption.
- **A resume does not compare split windows across runs.** Windows a resume
  skips, because an earlier run received them, report no version, so a
  writer that changes the file between runs and restores its size and mtime
  leaves a mix of old and new windows. Keeping each received window's
  `meta:ctime_ns` in the `.tx/` progress state and comparing it with the
  resumed windows would close this.
- **Some recovery losses of chained windows go uncharged.** A validation
  frame whose decision is skipped because another window holds the chain
  is never charged its validation loss, and a claimed check frame whose
  window exits on an error goes back to the chain uncharged. Both
  undercharge the recovery budget slightly. Charging them from the
  window's view of the policy, as `settleCheckFrame` does for lost check
  frames, would close the gap.
- **A background-sync growth can go unlogged.** After dispatching a batch,
  `backgroundSyncer.run` updates the threshold with a nil `stderr`
  (`internal/fsync/fsync.go`). When pending bytes grew meanwhile, that call
  raises the threshold and the peak silently, and the next logging call
  finds the threshold already set. Pass `stderr` there too.
- **Trailer user and group names can corrupt the line.** The server turns
  spaces in `meta:user` and `meta:group` into `_`, but passes other bytes
  through: a `\n` ends the trailer early, and a `\r` either stays inside the
  name or, at the end of the line, is trimmed silently. Escape or reject them.
- **Cancelled split downloads can leave their initial output writer open.**
  `downloadWindows` opens the writer before acquiring a SEND slot and
  launching the first window. Cancellation at either step leaves it open.
  Guard ownership until the first window takes it, closing an unclaimed
  writer on every exit.
- **`tx recv get` drops flags for local sources.** The local branch in
  `cli_get.go` builds `localGetArgs` and silently discards `--compress`,
  `--encrypt`, `--auth-token`, `--auth-token-file`, `--keys`,
  `--require-server-recipient`, `--require-server-recipient-file`,
  `--ack-every`, `--deadline`, and `--concurrency`. Warn like `tx recv copy` does (`warnIgnoredLocalFlags`), or
  reject them.
- **A long-lived client keeps a stale server key.** `resolveTCPAuthState`
  discovers the server key once per client. After the server restarts with a
  new key (the default when its keys directory is missing or read-only), every
  handshake fails as `server rejected authentication` until the client is
  recreated. On a refusal from a client that does not require the server's
  recipient, re-discover once, and retry if the key changed. Pools copy the
  auth state, so the key must be shared by pointer, as `tokenPref` is.
- **A budgeted `--verify` always checks the same files first.** The seed
  spreads samples within each file, but `verifyCursor` takes files in manifest
  order, so a run that keeps hitting its budget re-checks the start of the tree
  and never reaches the end. Walk the file list with the seeded coprime step
  as well, but only under a budget, so `--verify full` stays sequential.
- **Unconfirmed durability exits 0.** A background drain that
  `defaultFsyncTimeout` cuts short, and a failed or timed-out final `syncfs`,
  are `--stats` warnings, not failures. With `--fsync-interval -1`, `syncfs`
  is the only durability signal. Decide whether either should fail the run,
  and report the files whose durability is unknown. `tx-bench report` and
  the `run_end` event do not show the warnings yet. A sync-path copy drains
  its sync worker after every round, so a drain the timeout cuts short can
  leave that round's worker syncing while the next round runs, and failures
  it records afterwards are never marked for refetch.
- **Bytes changed after hashing pass without `--verify`.** The server hashes
  what it read and the client hashes the buffer before writing it, so a
  flipped read on the server (`read.flip`) or a lost or flipped write on the
  client (`write.lost`, `write.flip`) leaves a file marked done with wrong
  bytes. `--verify` reports them and marks the files stale, so the next run
  fetches them again; a run without it exits 0 with the wrong bytes.
  Closing that gap means rereading what the client wrote before the ACK,
  for example with `O_DIRECT` so the reread reaches the device rather than
  the page cache, which costs a second pass over every byte; the server's
  side needs a second read or a checksum from below the page cache.
- **A revived file can make a logged transfer incomplete again.** A file
  acknowledged missing (`-1`) counts as finished, so a transfer whose last
  pending file hits a transient `ENOENT` logs `txfer-complete` and emits
  `transfer_done` before a later round delivers that file. Completion is
  logged once, so `--stats` and the event timeline end at the early
  completion. A late split-window ACK that the server applies after the
  client's `-1` can also revive a file the client gave up on, leaving the
  transfer incomplete until a resume. Hold completion while the client may
  still retry a missing file, or emit a second record.
- **`StartFromManifest` reports nothing for batches it never starts.** When
  its context ends, it stops submitting batches and returns without an
  error for the files they held, so a caller that checks only `Errors`
  takes an unfinished transfer for a finished one. Report the context's
  error, or count the skipped files as failed.
- **A trickling peer can hold a connection.** The server's read progress
  deadline re-arms on every read, so a peer that sends one byte just inside
  the idle timeout keeps a command line or request body open for as long as
  its size allows. Cap the total time to read one command line.
- **Heartbeats run every half window, not every quarter.** `takeStale`
  probes a session only when its age reaches the interval, but a session
  probed at one tick is a round trip younger than that at the next, so it is
  skipped. At an `--idle-timeout` of about 200ms or less, sessions can die
  between heartbeats. Compare against the previous tick. The heartbeat loop
  also keeps running after keep-alive is withdrawn, and re-enqueues a
  session whose probe came back without a grant; discard it instead.
- **Requests without keep-alive dial inline.** A pool without keep-alive no
  longer pre-dials, since its single-use connections cannot be heartbeated,
  so every SEND, ACK, and CXSUM pays a dial, and a Noise handshake when
  encrypted. `BenchmarkTransferInMemoryModes` puts it at +6.5% wall time
  for encrypted 4 KiB files, with CPU per GiB unchanged, and within noise
  for plaintext or 1 MiB files. If it matters, pre-dial at most a few
  connections and evict any older than a fraction of the server's idle
  timeout.
- **The cost-ratio benchmark never uses the pools.** `startMemTransfer`
  builds its client after the probe, so `BenchmarkTransferInMemory` and
  `TestTransferCostRatio` dial every request directly, and their `+ka` modes
  measure no keep-alive. `BenchmarkTransferInMemoryModes` probes first;
  move the cost grid onto it.
- **Fast-mode probes open one connection per server CPU.** `probeLink` runs
  `probeParallel` with no cap, so a probe to a 192-core server uploads
  192 MiB at the default probe size. Cap the fan-out, for example at 16, if
  the measurement holds up.
- **Measure the probe's send-queue cap on a fast link.** Probe connections
  set `TCP_NOTSENT_LOWAT` to 16 KiB, so on a 10 Gbps link the writer is
  woken every few microseconds of data, and sealing an encrypted batch no
  longer overlaps sending. Probe throughput may read low there, hardest for
  the single-connection `probeLinear`. Loopback shows no difference; A/B it
  between two hosts, and raise the cap (any value that drains well within
  30s works) if it costs throughput.
- **A buffering proxy hides probe progress.** The probe client's writes
  keep pace with the bytes its peer acknowledges, so a proxy that
  acknowledges the whole upload early, then forwards it slower than 30s
  allows, fails a working probe. Only the server sees that progress; a
  client allowance sized by the bytes in flight would cover it.
- **Request-body errors leak internal text onto the wire.** A stalled ACK
  body is answered `ERR BAD_REQUEST invalid ACK request body: read frame
  payload: read tcp <addr>->...: i/o timeout`, which carries socket addresses
  and Go error strings. Map read errors to a fixed message, and log the
  detail on the server.
- **`StartFromManifest` ignores its entries' progress.** It passes only file
  IDs to `GetFiles`, which looks each entry up in `Manifest`, so
  `StartFromManifestRequest.Entries[i].Progress` never takes effect and a
  caller that sets it there restarts every file from 0. Resume from the
  request's entries, or document that progress belongs on the manifest.
- **A stale SEND handler can overwrite a newer window's hash.** `Serve`
  does not join its handlers, and a client that gives up on a SEND and
  retries it on a new connection can race the old handler, which records
  its window hash when it finishes. With an unchanged source the hashes
  match; if the file changed between the two reads, the client's ACK fails
  with `CONFLICT`. That is loud, not silent, but a server could drop a
  window's hash recorded by a SEND whose connection has already closed.
- **A replayed ACK fails with `CONFLICT`.** The first ACK of a window
  consumes its recorded hash, so the same ACK sent again cannot verify and
  the server answers `CONFLICT window ack hash token mismatch`. When an ACK's
  response is lost and `retryAck` resends it, the client reports a failed
  batch whose files the server already counted as done. Accept an ACK that
  matches a file's acknowledged state as a no-op. MSG `dup` and
  `lose-response` faults reproduce it.
- **One fault in a SEND batch discards the whole batch's progress.** The
  client ACKs a batch only after reading its entire response, so a failure
  at file 30 of 40 leaves files 1 to 29 written but unacknowledged, and the
  next round downloads all 40 again. Under a steady per-file fault rate, a
  large batch of small files can stop making progress. ACK the files read
  before the failure.
- **A relative chroot breaks TXFER and SYNC.** `tx send tree ./data` keeps
  the root relative (`WithRoot` only cleans it), and `validatePath` rejects
  any path that is not absolute, so every TXFER and SYNC fails with
  `UNPROCESSABLE path must be an absolute path`. Make the root absolute in
  `WithRoot` or in `main`, then drop the `filepath.Abs` workaround in
  `encodeManifest`. `TestEncodeManifestEmitsPageCacheWithRelativeRoot` calls
  `encodeManifest` directly, bypassing `validatePath`, so it suggests
  relative chroots work when they do not.
- **Manifest errors carry the wrong code.** TXFER and SYNC report a failed
  stat, walk, or write while building the manifest as `BAD_REQUEST`, and
  SYNC's `RM` lines return the raw error, which `writeErrFrame` renders as
  `ERR ERR <msg>`. Neither is a client error; report them as `INTERNAL`,
  which also changes the `cmd_end` event's `err`.
- **Repair within the same run.** A verify mismatch marks the file and exits
  1, and the next run fetches it. The run could instead refetch and reverify
  the mismatching files before it exits.

## Performance

- **`runSync` loads the saved manifest for its header.** It decodes the
  whole `.tx/` server manifest to read a few header fields, even when the
  caller already loaded it as `initialOldManifest`. It could take the header
  from that manifest, or read only the header.
- **A closing SYNC that repairs only non-file entries walks twice.** When a
  live-walk round's only work is directories, symlinks, or hard links, it
  repairs them and returns without a confirming round, so verify-meta walks
  the destination again. The round could record its manifest as the
  converged view once every repair applied.
- **A copy into an existing destination walks it twice.** With `--verify
  meta`, the data phase's sync ends on a round that converged on a walk of
  the destination, then the closing SYNC walks it again. Passing the data
  phase's `syncOutcome.liveMatch` to verify-meta, and skipping the closing
  SYNC when the data phase converged moments earlier, would save that walk.
- **Bound the fsync backlog below the descriptor limit.** Each file queued
  for fdatasync holds a dup'd descriptor, so a slow disk can reach
  `RLIMIT_NOFILE` and fail the next open or dial. Past a fraction of the
  limit, `SyncOutput` could sync inline instead, slowing the download rather
  than failing it.
- **Sync a split file once, through its earliest descriptor.** Each window
  of a split file enqueues its own descriptor, and batch dedupe keeps the
  first one in the batch, which may have opened after an earlier window's
  writeback failed. fdatasync reports a writeback error only to descriptors
  opened before it, so that error can be lost. Holding a dup of the file's
  first descriptor and syncing it once, after the last window, fixes that and
  replaces one sync per window with one per file.
- **Start a SYNC's downloads while the walk streams.** The client computes
  the delta only once the whole SYNC response has arrived. New and stale
  entries could start downloading from `OnEntry` as the server's walk finds
  them, with only removals waiting for the end of the walk.
- **Feed the fdatasync pool per file.** Batching now only delays the pool:
  workers idle while the next batch fills. Handing each file over on arrival,
  deduped against queued and in-flight inodes, would start syncs sooner.
  Measure on `ssd-small`.

- **Build `Manifest.EntryByID`'s index once.** Every connection builds its
  own at the start of the data phase (client.go): about 93 times, 0.6 to
  0.8 core-s, for a 131k-entry manifest. Use a `sync.Once` or build it at
  parse time.
- **Read large directories in batches during the manifest walk.**
  `filepath.WalkDir` reads and sorts a whole directory before yielding: about
  0.1 s for 131k files. `File.ReadDir(n)` batches would stream sooner, at the
  cost of name order within a directory, which FM/1 and SYNC do not need.
- **Stream the page-cache pre-pass.** With `cache-map=send`,
  `pagecache.LoadDirectory` scans the whole tree before the first manifest
  entry. Probing each file as the walk reaches it would remove that delay.
- **Let pre-creation finish its queue.** Pre-creation stops when the manifest
  fetch ends, skipping queued entries, and drops entries when its queue is
  full. Draining into the data phase could create more files ahead of their
  data. Measure on `ssd-small`.
- **Stream the manifest writes too.** `SaveManifest`, and SYNC's encoding
  of a saved old manifest, marshal the whole manifest at once. Writing
  through `manifestWriter`, as SYNC already does for a walked destination,
  would drop both full copies.
- **Classify SYNC entries as they arrive.** `runSync` sorts response
  entries into new, stale, and unchanged after the whole response, which
  takes a few percent of a converged 512Ki sync's tail. A
  `SyncManifestRequest.OnEntry` hook would overlap it with parsing.

- **A SEND frame's offset escapes to the heap.** `go build -gcflags=-m
  ./internal/filexfer/ftcp/` reports `moved to heap: frameOffset` in
  `streamSendWindow` (send.go), one allocation per frame, because the
  frame streamers take `&frameOffset`. The terminal frame's metadata (`md`)
  and `maxWSizeHint` escape too, once per window, which for small files
  is once per file. Returning the next offset
  in `frameStreamStats` instead of through a pointer would keep them on the
  stack; lock it in with an allocation test over a multi-frame window.
- **Let socket buffers autotune.** The client sets `SO_RCVBUF` to
  `max(rmem_max, 4 MiB)` (`client_tcp.go`, default from
  `MaxSocketReadBufferBytes`), and the server sets `SO_SNDBUF`
  (`ftcp/server.go`). On Linux an explicit size is capped at
  `rmem_max` or `wmem_max`, doubled, and turns off autotuning, which
  otherwise grows the buffer up to `tcp_rmem[2]` or `tcp_wmem[2]`. On a
  stock kernel that leaves a 416 KiB receive window against a 6 MiB
  autotuning limit: about 400 MiB/s on a 1 ms path, 20 MiB/s on 20 ms.
  Leave both unset by default, keeping `WithSocketReadBufferBytes` as an
  opt-in, and measure two hosts with a `netem` delay. Buffer sizing from
  `MaxSocketReadBufferBytes` elsewhere is unrelated.
- **Bound the per-file compression state.** Entries for files that never
  complete live until the transfer is reaped, about 150 to 300 B per file. A
  client that sends a tiny first window of each of many large files and never
  ACKs can grow the map to the file count. A cap on entries, or a stored-at
  time that expires old ones, would bound it.
- **Measure the compression policy on real links.** The background-sample
  cadence (every eighth frame, four winning samples), the sequential test's
  margins (3% with 2.5 standard errors, 6% at the 16-sample cap), the 8-frame
  validation with its 10% restore threshold, and the backoff (24 to 256
  frames, up to 4,096 when costly) in `internal/filexfer/policy` were tuned in
  a simulator with uniform jitter up to ±30% and heavy-tailed noise (lognormal
  σ up to 0.5 and 1-3% stalled frames), not on real links. Check them on
  burst-credit and disk-bound instances, and check that a 256 KiB sample
  compressed on one goroutine predicts a fast-mode frame's cost, since fast
  mode compresses a frame's blocks in parallel. CLOUD.md supplies candidate
  rates directly from its hardware model and assumes fair turns for sample
  slots; it does not replay Go's estimator, validation, and window scheduling.
  Validate its 9–17-second response to the network clamp with those parts
  together, including all 16 or 64 data connections. Policy properties cover
  noisy cost shifts, but do not measure worker contention or socket delivery.

- **The policy prices a frame as prepare plus write.** Behind a send buffer,
  the kernel sends one frame while the next compresses, so a frame really
  takes nearer the larger of the two, and background predictions undervalue
  CPU-heavy codecs.
  - The gap rarely decides the codec. Across 300 random regimes in the
    policy sim behind buffers of one to eight frames (`sndbuf`), pricing by
    prepare plus write picks a mode over 10% slower than the best in 7, or
    about 2%. Mean efficiency against each mode's steady time, max(prepare,
    write), is 0.95–0.98, and most of the loss comes from absorbed frames
    and checks, not this gap.
  - A learned overlap did not help: each connection estimated the hidden
    share of the smaller part, as floored minus raw write over min(prepare,
    floored write), and predictions used prepare + write − overlap ×
    min(prepare, write). Mean efficiency moved from 0.976 to 0.978 behind
    one frame and from 0.949 to 0.938 behind eight.
  - In near-ties, checks measure the overlap that samples miss, so the
    adopted codec alternates; `FuzzBackgroundSendBuffer` seed
    `"00007212200"` shows none and lz4 trading places every episode.
  - A sim buffer counts wire bytes, so behind a disk that binds logical
    bytes it holds many compressed frames and takes hundreds of frames to
    fill. Measure such regimes at steady state, or charge the bytes still
    queued at the end.
- **Without `TCP_INFO`, disk-bound paths over-compress.** The receiver
  class is the only way the policy recognizes a receiver disk. On a socket
  without it, background samples predict that compression shortens the
  write and adopt zstd, and checks win none back, about six changes per
  1,000 frames. The fuzzers model the class, so these need `costsOnly`;
  repros for `FuzzCompressionPolicyStationary`: `"\xeb0012A1011"`,
  `"\xeb0011A1000"`, `"2101020020"`, and `"7\".1020020"`.
- **A receive window below the bandwidth-delay product reads as a slow
  receiver.** Its window holds the sender back although the receiver drains
  at once. The policy drops to none on entering the receiver class, then
  lets upward samples find a codec that delivers half its predicted gain.
  Behind a disk each adoption that gained nothing doubles the wait, up to
  4,096 frames, which costs 0.05% of uniform-noise stationary efficiency
  and 0.4% under heavy noise in `TestPolicyNoiseCalibration`. Behind a
  window, 512 MiB files reach 0.90 of the oracle against 0.94 on an
  unclamped network (`TestPolicyCloudScenarios`), and where codecs gain
  under 15% noise can refute them as a disk would, leaving runs of about
  1,000 frames in none (`TestPolicyCompressesBehindSmallWindow`). A path that turns from a disk into a window
  without leaving the class keeps the disk's backoff. A receiver report
  would separate them: the client could time its socket reads against its
  disk writes (`timedWriter`, always on) and send the split as an optional
  key on its next SEND command line, which ignores unknown keys. ACK's
  `recv-ms` and `sync-ms` cannot serve: the server drops them, they arrive
  per file after the batch on the control connection, and under background
  fsync `sync-ms` times only the queueing. `tcpi_snd_wnd` does not separate
  the cases either: on loopback a slow reader kept advertising its full
  window.
- **A receiver bound by decoding can trade codecs.** Its window holds the
  sender back under zstd, so the policy drops to none, where the network
  may bind instead; upward samples then win zstd back after `initialGap`.
  The sims model no receiver CPU, so this is untested.
- **zstd never steps down to lz4 directly.** Checks test only none, so a
  zstd home that lz4 would beat by 1.5 times or more stays in zstd while
  zstd still beats none. A check of lz4 from zstd fixed that, but behind a
  two-frame send buffer it adopted lz4 on a near-tie by prepare plus write,
  where overlap made zstd 40% faster, and its checks cost more than the
  send-buffer budget allows. Repros: `FuzzBackgroundThroughput`
  `"A20120010020A01000"`, `"X0009000000090000001922010"`, and
  `"ɀ0720222020200100"` (zstd stays),
  and `FuzzBackgroundSendBuffer` `"00200X0200"` and `"00201X0211"` (an lz4
  check adopts lz4). Pricing codecs by overlapped time would let samples
  compare lz4 with zstd from a zstd home.
- **Validation can pass a codec a buffer flatters.** A send buffer of B
  frames can absorb a check's frames and the first validation frames, which
  lowers the 10-frame validation mean by up to about B/10. Behind three or
  more frames, a codec about a quarter slower can pass the 10% bar, and
  samples priced without overlap never undo it. `FuzzBackgroundSendBuffer`
  covers buffers of up to two frames for this reason. Repros, with the
  buffer byte read modulo 9 rather than 3: `"20007A02210120000"` (3 frames,
  lz4 truly faster than none) and `"\xeb8207A2022"` (2 frames, heavy noise).
- **A young baseline can roll back a correct switch.** A file's first frames
  can land in an empty send buffer, so the uncompressed baseline starts far
  below its true cost. Its average admits each frame at no more than twice
  itself, so it rises at most 1.25 times per frame, and a background winner
  adopted within a few frames can fail validation against it. In the sim,
  none's baseline was 12 ms against a true 125 ms at frame 7, and lz4 was
  restored for 15 frames before being adopted again (`"00000X0000"`, 3-frame
  buffer). An unclipped mean until the baseline is seeded fixes this, but
  needs a counter `FileCompression` has no room for.
- **Heavy noise forces repeated checks.** A detected cost change starts a
  check without waiting for the budget once fresh timings confirm it, and
  heavy-tailed noise confirms often: `TestPolicyNoiseCalibration` counts
  about 2.2 checks per 1,000 steady frames under heavy noise, 2.0 of them
  forced, against 0.6 under uniform noise. They cost only about 0.2% of
  the time, and raising the evidence they need (a z floor of 1.5 to 2.5)
  lowered efficiency: under heavy noise, checks also rescue the policy from
  codecs it adopted on noise. Where one losing none frame costs hundreds of
  lz4 frames (`"\xffA00A22220"`, lz4 ratio 225), throughput still averages
  0.64 of the best, mostly from the first, unpaid check.
- **Checks win without a margin.** A check candidate wins once the mean of
  two or more frames is under the bar, so under heavy noise about 0.24
  checks per 1,000 frames adopt a codec at least 10% slower, which
  validation then has to restore. Requiring the mean to clear the bar by
  one standard error before the last frame cut that to 0.18 but lowered
  efficiency in every noise class, so the bar stays as it is.
- **Validation underweights a long check.** A winning check seeds
  validation with its frames' mean weighted as `recoveryCheckFrames` frames,
  though the check can send up to `maxCheckFrames`. Its good frames count
  for less than they measured, which makes the early restore slightly too
  eager. Storing the check's frame count takes a byte, which fits
  `FileCompression`'s 128-byte limit (124 bytes now).
- **Files under 28 MiB never check.** A check episode needs
  `RecoveryFrames` (7 frames, 28 MiB) left in the file, so small files and
  each file's last 28 MiB keep their codec, which background samples and
  validation still correct.
- **Near-ties cost a steady 0.4–0.8%.** In stationary regimes, the time
  spent in a codec under 1.1 times slower than the best costs 0.4–0.8% at
  every noise level `TestPolicyNoiseCalibration` measures. Telling a 5%
  difference from noise at these frame counts needs far more frames than a
  comparison or check sends.
- **The fuzzers' path model leaves read speed free.** `clampedPath` limits
  how fast a segment's path can rise, but not the sender's read speed,
  which can still rise 16 times between segments.
- **Validation cannot tell a stall from returned write work.** One frame
  over `validateStall` times the replaced codec's cost may be a stall that
  costs every codec the same, or write time a send buffer absorbed earlier.
  Validation counts it in full, so a stall can fail a much cheaper codec.
  A sampled codec is then retried after `initialGap`; a check's winner
  waits for the recovery budget to repay the check's start, about 100
  frames, and the stalled frame charges at most four of the replaced
  codec's frames, so returned buffer work in one large frame is charged
  only that much. Under heavy noise
  counting such frames costs about 0.03% of stationary efficiency over
  capping them.
  Telling them apart needs the bytes buffered at each flush. Several stalls
  in one validation still fail a codec many times faster and back it off
  for 256 frames. Two fixes measured worse: validating on, up to 16
  frames, while the mean is within two standard errors of the bar let slightly slower codecs pass
  (heavy-noise stationary efficiency 0.9868 to 0.9813), and retrying soon
  when the frames under four times the predicted cost pass retried slower
  codecs (0.9846). Repro: `\xeb00\x8401A00210`.
- **A check's baseline rarely corrects a noisy average.** In fast mode,
  ordinary frames can leave their bytes buffered, so home's average omits
  wire time the check's flushed frames include. The faster baseline frame
  replaces the average only past a noise bound, so a stall cannot raise the
  bar, which keeps slower codecs from winning but misses real ones: with
  60% omitted and 0.3 jitter, a truly faster candidate wins about 24% of
  checks against 71% with an exact bar (47% against 84% at 0.1 jitter).
  More baseline frames when the first two clear the bound would recover
  some of that at no cost otherwise.
- **Large files sent as small windows rarely get samples.** A file's
  windows share one policy chain, so its frames advance one policy however
  many windows are in flight. In `TestSendConcurrentSmallWindowsAdapt`
  (64 one-frame windows, 8 in flight, a 20 ns/byte link) the file switches
  at about frame 25 and sends about 80% of its second half compressed.
  Codec samples bound adaptation:
  - Sample slots (`sendSampleSlots`, a quarter of GOMAXPROCS, at least two)
    stay held until the frame that requested the sample ends, which on a
    shared slow link is the longest step. In tx-bench local with
    `--bwlimit 50MiB`, 4 files of 57 to 117 MiB as 8 MiB windows on 16
    connections on 4 CPUs, each frame takes about 1.2 s, and 6 or 7 of 44
    adaptive windows got a sample; one file of four switched in one run of
    three. With 8 slots and 4 workers (GOMAXPROCS=32) two files switched
    to zstd; releasing a slot and its input copy when the sample finishes,
    so a waiting result holds neither, raised samples to 22 and switched
    one file. `TestSendSamplingWorkerAndResultBudgets` currently requires
    a waiting result to keep its slot.
  - A window's background sample is abandoned when the window ends. Unless
    the sample finishes during the window, the window never uses it. In
    memxfer's 1 MiB windows over loopback, 94 windows used no sample.
    Waiting a bounded time (about the last sample's cost) for a running
    sample before such a window ends would fix it.
  - A sample taken for a frame whose decision is skipped, because another
    window holds the chain or the chain's codec has moved on, is discarded
    though its CPU is already spent. Holding it for the window's next fed
    frame, or handing it to the chain, would keep it.
  - Windows in flight commit to their codec when their frame starts, so a
    switch reaches the wire W frames late. A check claims its frames from
    the chain, so it has at most four none frames in flight.
- **Mix a codec with none when CPU binds.** When a codec is CPU-bound below
  what the wire could carry, sending part of the traffic uncompressed fills
  the idle wire. In the CLOUD.md model of lz4-compressed segment files on
  i4i.4xlarge after the network clamp, zstd -1 alone delivers 1,418 MiB/s;
  a mix sending about 74% as zstd -1 and the rest uncompressed delivers
  about 1,770 MiB/s. The policy picks one codec per frame, so a mix would
  need per-connection codec shares or a CPU-aware home.
- **Resolve the remaining large-file CPU gap.** Warm tmpfs AES-GCM copies
  (4 GiB, 128 MiB files, 12 CPUs per peer) use about 2% more sender CPU
  than `9a4c4fd` (eight paired ABBA comparisons; 95% interval +0.75% to
  +3.15%). Wall-time intervals include zero. A direct comparison with the
  starting sampler patch found no added recovery overhead. Profile sampling
  work before further tuning. Keep separate worker and result budgets:
  completed results must not hold codec workers, and two streams must still
  gather enough evidence to switch.
- **PROBE payload costs a fifth of the sender's CPU.** `handlePROBEWithInput`
  sends its link-probe bytes from `crypto/rand`. In a profile of
  `tx send tree` copying two 128 MiB files over loopback without keep-alive,
  `runtime.vgetrandom` under that copy took about 210 ms of the sender's
  0.6 s of CPU per transfer, in this branch and at `aeac9f2` alike. The
  probe needs incompressible bytes, not secret ones: a fixed random buffer
  filled once, or `math/rand/v2` ChaCha8, would do.
- **Persistent sample workers.** Each background sample starts a goroutine
  (`go j.run()` in `send_sampling.go`), its one allocation. The goroutine
  count is already bounded by the sample slots and the sender never waits,
  so the cost is one allocation and about 1 µs per sample, against
  milliseconds of codec work. Long-lived workers fed by a channel would
  remove it and let a test lock the full sample cycle at zero allocations.
  The lifecycle tests block a worker through the `measure` hook, so they
  would need a private pool.
- **A rising kernel rate resets comparisons.** Early in a SEND the kernel's
  maximum rises from slow-start readings, so the charged write time of home's
  frames falls, from 190 ms to 108 ms per 4 MiB in one memxfer run. The
  regime check reads that as a path change about a dozen frames later and
  restarts the comparison. Re-anchoring home's cost when the rate estimate
  rises would avoid the reset.
- **Short files never compress under `adapt`.** A switch needs four winning
  samples of the file's own data, plus a frame to send in the new codec.
  A fresh connection also needs four baseline frames. Files of at most
  16 MiB cannot adapt, even on a slow link. Many small files bundled into
  one SEND could share
  a policy for the whole request.
- **Bound batch lookup metadata.** SEND and CXSUM resolve all request items
  together to avoid per-file transfer locking. Their lookup and reference arrays
  add peak memory beyond the decoded body limit, especially for many tiny items.
  Measure dense requests and consider bounded lookup chunks if that memory cost
  outweighs the extra lock acquisitions.
- **Choose checksum workers by average work size.** Evaluate a fixed pool on
  both the verifier and CXSUM server, chosen once per batch/request from average
  requested range size: four workers at 4 KiB, three at 16 KiB, two at 64 KiB,
  and one at 256 KiB or larger. Pass reusable work objects that own their
  buffer, file/range, hasher, and result index. Keep transfer connection counts
  unchanged and bound queued work and bytes. Preserve file grouping, ordered
  results/errors, cancellation, and cleanup. Workers read and hash their owned
  ranges. The cached profiles in [VERIFY.md](bench/VERIFY.md) identify per-file
  overhead; worker scheduling may cost more than it saves there.
- **Observed-link probes compete with the transfer.** The fast-mode limiter
  fix removes the unused limiter, but repeated throughput probes still compete
  with SEND and make observed-link rates noisy. Measure probe scheduling before
  using those samples for more tuning.
- **zstd helpers return a release closure.** `CompressZstdPooled` and
  `DecompressZstdN` in `codec.go` return `out.Release`, a method value that
  allocates per call. Returning the `*bufpool.Growing` and letting the
  caller call `Release` would remove it. `NewGrowing` still allocates its
  `Growing`; reaching zero needs a caller-owned `Growing` reset per chunk.
- **Probes bypass the pools.** `probeTCP` dials directly, and a fast-mode
  throughput probe opens one connection per server CPU, in both the transfer
  and converge phases of `tx recv copy`. Probe over pooled connections, or
  once per client.
- **Framed-body zstd buffer churn.** `CompressZstdPooled` reallocates about
  8 MiB of encoder history and decoder block whenever GC empties the pool:
  about 60% of the bytes allocated during a small-file `--verify full`.
- **Per-file verification overhead.** CXSUM still opens and stats every item,
  and the client's `ReadString` allocates each frame's header and trailer
  line: response parsing is still about 4% of CPU. The cached profiles in
  [VERIFY.md](bench/VERIFY.md#profiling-findings) support testing a Linux
  `unix.Open`/`os.NewFile` helper to skip failed regular-file poller setup. Keep
  close-on-exec, EINTR handling, cleanup, and error mapping; measure real paths
  because the memfd server duplicates descriptors instead of opening paths.
- **Explicit concurrency one opens two pooled connections.** `ProbeLink`
  clamps explicit `WithConcurrency(1)` to two. The verifier stays at one worker;
  the benchmark reports the actual pool size separately.
- **Server I/O depth defaults disagree.** CLI defaults to four, but a
  zero-valued server option advertises eight. Unify these separately.
- **Copy into an existing destination walks the source twice.** `runCopyCLI`
  runs `runTransfer` (`PROBE` + full `TXFER` walk) before `runSync`, which
  probes again and sends `SYNC`, a second walk. `runSync` uses only the
  `TXFER` manifest's header fields (root, mode, link, concurrency) before the
  `SYNC` result replaces it. Skip the `TXFER` when `LOCAL_DST` exists, except
  under `--skip-fetch`, and reuse the first probe.
- **Per-file cost of small files.** `tx-bench local --profile small` on
  tmpfs, pinned to 4 cores, copies 4–64 KiB files at about 5.5 client and 4
  sender core-s/GiB, against under 1 for 16 MiB files. The in-memory
  `make bench-throughput` puts tx's own share at 5–9.5x the CPU of 16 MiB
  files for the same bytes (4 KiB files); the goal is 1x. In its profile, ACK
  handling is about 12% of CPU (client and server together) and client
  trailer parsing about 5%. CPU profiles of the tx-bench run show what is
  left:
  - Receiver: creating output files is about 22% (`MkdirAll` 5% of it), and
    applying trailer metadata (chmod, chown, utimes) about 16%. Create files
    with their final mode, skip chown when the owner already matches, and
    remember directories already created.
  - Receiver: zstd-compressing each ACK body is about 5%; small ACK bodies
    may not need compression.
  - The transfer lock still caps throughput past about 8 CPUs: 4 KiB
    files peak near 640 MiB/s at 8 CPUs and fall to about 500 at 24. SEND
    and ACK take it once per request, but at 24 CPUs each SEND carries
    only about 20 files, so its exclusive side is still taken thousands of
    times a second. In a block profile, `SetTransferFilesState` (SEND's
    Running mark) is 45% of blocked time and `AcknowledgeTransferFiles`
    17.5%, and each waits for readers to drain. Two fixes, best together:
    - Make SENDs and ACKs larger. Batches are cut by bytes only and split
      greedily into one group per free SEND slot. Cap files per batch so
      there are a few times more batches than slots, and split a batch
      only when it is larger than an even share.
    - Take no exclusive lock per request: keep per-file state and
      `StateCounts` in atomics, and the TTL as an atomic deadline, so the
      transfer lock guards only registration and deletion.
  - CPU per GiB grows with available cores even though the work does not,
    mostly because of the host, not tx. On a Ryzen AI 9 HX 370 (4 Zen5 and
    8 Zen5c cores, two threads each), firmware drops core clocks from about
    4.9 GHz with one busy core to about 1.7 GHz with four or more, whatever
    the governor, so core-s/GiB triples while cycles per GiB stay roughly
    flat. Rows above the 12 physical cores add SMT, and unpinned
    `THROUGHPUT_CPUS` rows also use cores outside GOMAXPROCS for kernel
    loopback work. A single grid cell can vary by 45% between runs, so judge
    a change with interleaved A/B runs on pinned cores, not one grid.
  - About 25 allocations per 4 KiB file remain. `CollectFileFrameMetadata`
    formats mode, uid, and gid as strings (4 per file); `streamSendWindow`
    moves its frame offset and metadata to the heap (see "A SEND frame's
    offset escapes to the heap"); the client
    reads each frame's header and trailer with `ReadString`, which also has
    no length bound; and `buildAckToken` builds each ACK token as a string
    before copying it into the request body.

- **The frame core budget ignores other CPU work.** It counts only encoder
  goroutines, so a slow frame can take 4 lz4 goroutines while hashing,
  sockets, and the receiver keep every core busy. At 4 CPUs on
  `BenchmarkTransferInMemoryCompressed/lz4/16MiB`, one frame in 256 got 4
  goroutines and took 204 ms against about 34 ms narrow. Throughput and
  CPU per GiB did not change, so it only adds latency outliers. A cheap
  measure of CPU saturation, such as runnable goroutines, could gate wide
  grants.

- **Cheap data that compresses can stay wide on an overloaded host.** On a
  host loaded well past its core count, scheduling delays a wide frame's
  goroutines enough that a frame of zero-filled data reads as slow after
  `FrameWidth` scales its wall time by the encoder's speedup, so the window
  stays wide. Frames that do not shrink, such as random data, are exempt,
  but zeros shrink. With a zero-filled window appended to
  `TestStreamSendItemWidensOnlySlowCompression`, the lz4 subtest failed 1
  of 18 runs at a load of 34 on 24 CPUs. The cost is extra CPU on a host
  that has none to spare. The CPU-saturation gate above would cover this
  too.

- **zstd frame width alternates for data between about 1.06 and
  2 GiB/s.** `frameSpeedup` assumes 1.8x for a wide zstd frame where text
  measures 3.4x on 4 goroutines. A narrow frame of such data reads as slow
  and a wide one as fast, so widths alternate 1, 4, 1, 4. Text with
  embedded random regions measured 1.27 and 1.68 GiB/s per core. The
  alternating frame costs add noise to the policy's inputs. Hysteresis in
  `FrameWidth` would settle it.

- **The compression policy does not account for wide frames.**
  `predictedFrame` (`policy/background.go`) subtracts the current codec's
  single-goroutine sample cost from `PrepareLatency`, which holds a wide
  frame's wall time, so with zstd wide the result clamps to
  `ReadLatency`. Upward predictions use zstd's single-goroutine sample, so
  adaptive mode rarely picks zstd where wide zstd would win, and the wide
  zstd speedup reaches only forced-zstd transfers.

- **The zstd ratio guard misses lossy frames among ordinary ones.**
  `FrameWidth` compares a wide zstd frame with the window's last narrow
  frame, which holds other data. When every second or third frame repeats
  far back (ratio 20 narrow, 5 wide) and the rest is text at 3.5, a lossy
  wide frame beats 3/4 of a text reference, so most go wide: at period 3,
  1252 of 1365 lossy frames went wide and wire bytes rose to 1.22x of
  narrow, against 1.24x all-wide. Disk images and tars of mixed trees can
  look like this. Re-encoding a sampled frame narrow, to compare it with
  its own wide encoding, would compare like with like for some extra CPU.

- **A zstd file of one frame never compresses wide.** A window's first
  zstd frame is narrow, since it sets the ratio that wide frames must keep,
  so a 1–4 MiB file sent as one window compresses on one goroutine even on
  an idle host. A process-wide reference ratio, or a hint that holds only
  when recent windows kept their ratio wide, could let first frames widen
  again.

- **A wide zstd frame allocates about 35 times.** Each `Close` stops the
  concurrent-block workers, so the next frame re-creates their channels,
  goroutines, and job structs. The narrow path allocates nothing, and no
  test pins the wide count. A frame encoder that keeps its workers between
  frames, if the library allows it, would remove them.

- **A failed wide frame leaks its encoder's workers.** When `Write` fails,
  `appendStream` skips `Close`, and the dropped zstd encoder's job workers
  stay blocked. Only an internal encode error or a recovered panic reaches
  this path. Closing the encoder before dropping it would fix it.

## Security

- **Credentials carry no scope.** Any allowlisted token or age key can list
  and read every transfer the server holds. Bind a transfer to the credential
  that created it, or allow per-credential roots, if operators need isolation.
- **Per-source connection limits.** `MaxUnauthenticatedConns` bounds sockets
  that have not finished a handshake, but one host can still fill it, and an
  any-key server spends X25519 work on every opening. A per-address cap or
  rate limit would stop a single host from filling the global cap.
- **Rate-limit the legacy AUTH log line.** Any unauthenticated peer can make
  the server log `legacy AUTH from <addr>` once per connection; the admission
  cap bounds concurrent connections, not their rate. Log once per address per
  interval, or count and summarize.
- **Check credential file permissions.** The server key file and token files
  load even when group or others can read them. Warn, as ssh does, when a
  private key or token file has group or other permission bits set.
- **Record the proven client key.** In token mode and on any-key servers the
  server accepts any key it can verify and records nothing about it. Logging
  the credential ID or a key fingerprint in connection events would give
  operators a stable identity to audit.
- **Rediscover a changed server key.** A client caches the discovered server
  key, so after a server with an ephemeral key restarts, every new connection
  fails until the client restarts. Rediscovering once after a refusal before
  message 2, unless the key is pinned, would recover without weakening pins.

## Testing

- **The direct-I/O EINVAL fallback is untested.** `streamSendItem` reopens a
  file without `O_DIRECT` when a direct read fails with `EINVAL`, both
  mid-window and on the first frame with the window hasher reset. Linux 7.0
  on ext4 accepts unaligned `O_DIRECT` reads, so
  `TestSendItemDirectIOFramesAndFallback` reaches that branch only on older
  kernels. An `EINVAL` read fault in `internal/faults` would cover it
  everywhere.
- **`TestAdaptiveUnderRateFaults/slow_link` flakes under load.** In a full
  `go test ./...` it once compressed 25% of bytes against its 30% floor; alone
  it compresses 50%. Its files go as one window each, so the share depends on
  how soon CPU-starved samples land. Repro: run `go test ./...` and look for
  `compressed 25% of bytes, want 30% to 100%`.
- **`FuzzBackgroundThroughput` can exceed the heavy-noise share.** Input
  `"Z,0222120007202020"` compresses 31.1% of frames where none would be 1.5
  times faster, against `simHeavyOverShare` of 25%, while finishing 4.6%
  faster than sending uncompressed. Over all 256 values of byte 1, the sim
  seed, 2 fail (also `0x4b`, 36.7%); the seed `"Z00222120007202020"` passes.
  It fails as far back as 1dc72fa. Repro: save the input under
  `internal/filexfer/policy/testdata/fuzz/FuzzBackgroundThroughput/` and run
  `go test -run=FuzzBackgroundThroughput ./internal/filexfer/policy`.
- **`TestSendSamplingDiscoversZstdPastLz4/1-frame_windows` flakes.** It
  fails with "zstd was never discovered" in about 1 run in 10 in isolation,
  with or without shared window chains (3 of 30 and 2 of 30). A likely
  cause: a one-frame window uses a sample only when it finishes inside the
  frame, so slow samples leave zstd untried. Repro:
  `go test -run 'TestSendSamplingDiscoversZstdPastLz4/1-frame_windows' -count=30 ./internal/filexfer/ftcp/`.
- **No test catches an admission permit released twice.** A connection's
  permit release is idempotent, but nothing checks that one connection
  cannot free another's slot. A second release after FINISH passes every
  ftcp test. A test would hold one idle socket, complete a handshake, open a
  second idle socket, and expect the next handshake to be refused.
- **The policy sim does not model a fast response's buffer.** Recovery
  checks flush fast responses so home and candidates are timed to the same
  point, but the sim times every frame completely, so its fuzzers cannot
  reach the cases where they differ: one-frame windows whose bytes leave
  only at the request's end, long responses that pay for drains as they
  stream, and output earlier items left buffered. Byte-accounting tests in
  `send_sampling_test.go` and table tests in `policy_test.go` cover the
  known cases; a buffer in the sim would let the fuzzers search for others.
- **CI could buy more fuzzing with the time sharding freed.** Each fuzz
  suite runs on its own runner, so the slowest suite sets CI's wall time,
  and the faster suites and the pbt jobs (about 2 minutes of fuzzing each)
  have room to spare. Raising `PBTTIME`, or `FUZZTIME_LONG` for the smaller
  suites, would explore further without slowing the pipeline.
- **Fuzz jobs rebuild race binaries from a cold cache.** Every CI job shares
  one setup-go cache key, which a fast job such as `lint` usually saves, so
  each fuzz job compiles its targets from scratch: about 9s per target.
  Per-suite cache keys would save a minute or two per job.
- **Fuzz registration is a convention, not a check.** A lint step could diff
  every `func Fuzz*` against the Makefile's fuzz lines, and every
  `fuzz-long-*` target against `FUZZ_LONG_SUITES`, and fail on one that is
  missing. On a CI fuzz failure, uploading `testdata/fuzz/` as an
  artifact would make the repro one download.

- **No fault slows a link per byte.** NET `delay` sleeps per read and write
  call, and a buffered 4 MiB frame is one write, so it barely slows a bulk
  copy, and compressing a frame does not reduce its delay. Zero-copy frames
  also bypass the connection wrapper. `TestAdaptiveUnderRateFaults` uses
  the server's `--bwlimit` in gentle mode for a slow link instead.
  - A NET `throttle` kind would model slow links in fast mode: decided per
    connection at `WrapConn`, its drawn duration the time per MiB.
    `faults.Conn.Write` paces 64 KiB chunks against a next-free time, with
    the existing `sleep` honoring deadlines and `Close`, and
    `ZeroCopyConn` returns nil for a throttled connection.
  - The risk is the swarm budget: pbt-faults inputs must stay within about
    9s, so swarm draws need a floor near 16 MiB/s.
- **`TestProbeTCPSucceedsThroughThrottledLink` fails under load.** In a full
  `go test -race ./...` run it can fail with `authenticate: context deadline
  exceeded` about 200 ms in, at its 200 ms trickle floor; it passes alone.
  The authentication deadline leaves no margin over the floor when the
  machine is busy. Give the handshake a margin above the floor, or make the
  test's throttle independent of scheduling delay.
- **The mock never drains file-state updates.**
  `mockDeps.RegisterTransferFileState` never reads its channel, so a
  mock-backed TXFER or SYNC over more entries than the channel holds (1000)
  deadlocks. Drain it into a slice the tests can check.
- **Report listener setup failures in authentication tests.**
  `TestServeRejectsInvalidAllowlist` ignores a `net.Listen` error and then
  uses the nil listener. It panics when loopback sockets are unavailable;
  fail at setup with the listen error instead.
- **Page-cache tests do not check advisory syscall arguments.** The gate
  tests pass if `touchPages` uses `FADV_DONTNEED` instead of `FADV_WILLNEED`.
  Check advice, offsets, and lengths with syscall interception. Exact
  residency assertions can fail under unrelated kernel eviction, and
  `WILLNEED` schedules reads asynchronously.
- **Benchmark varied filesystem layouts.** The generated `mixed` dataset used
  by `TestBenchAcceptance` has nonempty regular files in three flat part
  directories. Add a seeded layout profile with nested and empty directories,
  zero-byte files, symlinks, and hardlink groups, and verify the copied tree
  with the existing oracle. Keep its results separate from the current
  profile so historical throughput comparisons retain the same workload.
- **Fault-injection properties.** `make pbt-faults` fuzzes whole transfers
  and CLI copies under swarms of faults (FAULTS.md). Still missing: server
  restarts and client crashes mid-transfer, which would test the
  `.tx/` state and durability claims; a property input that varies the
  zero-copy threshold, which `ServerOptions` does not expose; reaching the
  page-cache `readahead` and `mincore` sites, which no property's copies
  call; more DISK and SYS faults in `TestTreeCopyUnderFaults`, whose small
  trees give low rates few operations to hit; and merging `internal/benchio`
  into `internal/faults`.
- **A tx-bench harness test is load-sensitive.** One full `go test ./...` run
  failed `internal/bench/harness`'s
  `TestLocalReadOnlyImportedDirectoryStartsFreshRuns...` with "1 of 2
  measured runs failed", and it passed on an immediate rerun. Find what the
  measured run depends on that load can starve.
- **`TestUpdateBatchThresholdConcurrentGrowthLogsOnce` is flaky.** About 1
  run in 20 fails with "timed out waiting for first growth log" under
  `-race`, already at commit c480f1e, so the growth log is sometimes never
  written within its one-second wait. Find which interleaving skips it.
- **A lost response logs negative byte counts.** After MSG `lose-response`
  resets the socket, `tcpByteCounts` returns zeros, so `cmd_end` reports
  `req_bytes` and `resp_bytes` as zero minus the counts at the command's
  start. Clamp the deltas or read the counts before the reset.
- **Verify reads share one fault key.** The client's source and destination
  verify reads both use `SiteVerifyRead` with the same file ID and offset,
  so the destination read takes attempt 1 at the source's offset. Give the
  destination its own site.
- **Wrapper-held bytes hide from the liveness peek.** Bytes a NET `dup`
  holds in `faults.Conn` are invisible to `sessionConnAlive`'s `MSG_PEEK`,
  so a pooled connection holding them is reused where a real duplicate
  would show in the peek and evict it. A pbt-faults failure that needs this
  may be the wrapper's, not tx's.
- **SYS errnos are per syscall, not per call site.** `splice.fail` picks
  `EINTR` or `EIO` at every splice, so the zero-copy loop never sees an
  injected `EAGAIN` and reaches `waitSocketWritable` only on a real one.
  `EAGAIN` is real only at the splice into the nonblocking socket, not the
  one from the file, so it needs an errno set per call site.
- **Fault shims do not reach all filesystem IO.** TXFER and
  SYNC walk the tree with `filepath.WalkDir` and `Lstat`, and the client
  writes `.tx/` manifests and progress through `os` directly. Faulting them
  needs a filesystem seam on a per-file path, so measure its cost first.
  Local copies gate `copy_file_range`, but their opens, buffered fallback,
  and stdout reads do not use DISK gates.
- **Untested failure paths.** `mapLookupError` (every `ACK`, `CXSUM`, and
  `SEND` file-lookup failure), `checkTransferDeadline` (gentle-mode
  `TOO_SLOW`), and `EnqueueCacheRestoreBatch` have no
  coverage, and `internal/cliflags` and `internal/metrics` have no tests.
- **CLI tests reimplement the server.** `serveFTCPConn` in `cli_test.go`
  reimplements AUTH handling, `PROBE`, and `SYNC` framing instead of running
  `ftcp.Serve` against a fake `Deps`, so protocol changes must be mirrored by
  hand.

- **tx-bench never runs the sender's default `--exit-after`.** The harness
  always passes `--exit-after never`, so it skipped the `exitAfterDeps` path
  that once cloned the whole transfer per ACKed file. Run with the default,
  or add a small-file acceptance case with `--exit-after 60s`.

## Code health

- **The suite records no build provenance.** `suite.json` names no tx SHA,
  dirty state, or Go version; the private workflow adds `environment.json`,
  but a manual run has nothing. The suite also passes `GOMAXPROCS`, `GODEBUG`,
  and `GOEXPERIMENT` through to its children without recording them. Record
  `go version -m` of the built `tx` and those variables in `suite.json`.
- **Make expands `$` in suite paths.** `BENCH_SUITE_DATA_ROOT`, `BENCH_SUITE_OUT`,
  and `THROUGHPUT_OUT` are exported make variables, so make expands a `$` in
  their values before the recipe sees them. Spaces work. Read them with
  `$(value ...)` or pass them through the environment only.
- **Killing a suite copy's process group misses `tx recv copy`.** The
  harness starts each tx in its own process group, and `tx recv copy` has
  no stdin lifeline, so it survives a SIGKILL of `tx-bench local` and keeps
  writing to the scratch destination until it finishes. After a copy
  timeout the suite moves on, so the orphan can contend with the next SSD
  case it times. It holds the workspace lock fd, so the next suite cannot
  start meanwhile. Give it a
  lifeline, or have the harness forward the kill.
- **Suite children outside the SSD cases can outlive a killed suite.**
  `Pdeathsig` reaches only the direct child; a SIGKILLed suite leaves `go
  test` binaries and `make` grandchildren running. They do not touch the
  workspace, but they load the machine until they finish.

- **The IO lint has known gaps.** forbidigo matches calls by name, so it cannot
  see a method reached through an embedded `*os.File` or `net.Dialer`, or
  through an interface such as `interface{ Sync() error }`, or an open through
  an `fs.FS` obtained some other way. golangci-lint analyzes only `GOOS=linux`
  files, so `_other.go` files go unchecked. A call through an interface, such
  as `http.DefaultTransport.RoundTrip`, escapes it too, and a nil injector
  passed to a sysio function (`sysio.Fdatasync(nil, fd)`) skips every gate
  and lints clean. Stdlib methods that make a cataloged syscall are not banned
  either: `(*net.TCPConn).SetNoDelay` and the buffer setters (setsockopt),
  `(*net.TCPConn).File` (dup), and `io.Copy` between two files
  (copy_file_range). forbidigo covers only the data-path packages, not
  `internal/filexfer` or `internal/filexfer/encoding`, where the manifest walk
  lives. The lint guards against raw IO added by accident; review still has to
  catch these.
- **A full filesystem boundary needs a file wrapper.** sysio gates raw
  calls, but `*os.File` still exposes reads, writes, syncs, and descriptors.
  A wrapped file type could enforce DISK and SYS gates across those paths.
  Measure its cost before extending the boundary.
- **Unify injector plumbing.** The injector travels through client and
  server options, request contexts, `fsync.WithFaults`, and the process-wide
  `pagecache.SetFaults`. Give each server or client one explicit owner so
  independent instances can inject faults without sharing page-cache state.
- **The pool's liveness peek allocates on every borrow.** `sysio.PeekAlive`'s
  closure, byte buffer, and result escape to the heap: 3 allocations per
  borrow. Pass them through a small reusable struct, and lock the path in with
  a zero-allocation test.
- **`client_pool_test.go` is past the size rule.** It holds about 1,500
  lines. Fold the pool's overlapping unit cases into `FuzzTCPConnPool`, then
  split what remains by area: acquire and return, heartbeats, and refills.

- **Transfer states start at 1.** `defaultTransferTTL` opens the `iota`
  block in `store.go`, so `TransferStateStarted` is 1 and `Missing` is 4,
  against the rule that keeps unrelated constants out of `iota` blocks. Give
  the states their own block, and check what reads the numeric values.
- **`internal/aead/session_test.go` is past the size rule.** It holds about
  1,300 lines. Split it by area: handshake, record framing and batching, and
  the progress deadlines.
- **`store_test.go` is past the size rule.** It holds about 1,700 lines.
  Fold overlapping state-transition cases into `FuzzStoreStateCounts` and
  `FuzzAckMissingRevival`, then split by area.

- **Split the oversized files.** `client.go` (about 3,850 lines: options,
  manifest model, download orchestration, probe math, ACK plumbing),
  `cli.go` (about 2,200), and `client_tcp.go` (about 1,500: pool, auth,
  verbs) mix several concerns, as do `cli_test.go` and `client_test.go`.
  Split along those seams; the 2026-05 split of `cli.go` into per-command
  files is the model.
- **Pass hints to `NewTransfer`.** `newManifestTransfer` creates a
  transfer, then sets its hints and deadline in two more calls, so
  `onCreated` and STATUS can see a transfer with no hints yet. A
  `store.WithHints` option would set them before the transfer is published,
  including the `observedEMA` seed. `SetTransferHints` and
  `SetTransferDeadline` would then leave `store.Interface`, since this is
  their only production caller. It would also stop a failed
  `SetTransferHints` from leaking the transfer, which `newManifestTransfer`
  returns before the caller defers `DeleteTransfer`.
- **TXFER stores page-cache maps nothing reads.** With `cache-map=send`,
  `attachPageCache` calls `SetTransferPageCache` for each file, which takes
  the transfer lock per file and keeps every blob, but only tests read
  `Transfer.PageCache`; SYNC sends the same maps without storing them.
  Remove the field and `SetTransferPageCache`, or give the stored maps a
  reader.
- **Short forms for common auth flags.** The client has `-t` for
  `--auth-token` and `-k` for `--keys`, but `tx send tree` has no short form
  for `--require-auth-token`, the usual way to start an authenticated
  server. `-t` is free there and would mirror the client.
