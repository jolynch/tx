# Architecture

`tx` is designed to fully saturate modern cloud hardware - SSD, network, and CPU
- during file transfers. Four capabilities make this possible: adaptive
concurrency, adaptive compression, background durability, and lightweight
verification.

The architecture sits on top of the FTCP command protocol documented in
[docs/ftcp/OVERVIEW.md](../ftcp/OVERVIEW.md). Operator-facing command behavior
and flags live in [docs/pub/CLI.md](../pub/CLI.md).

Mode-specific transfer ordering and source-side load goals are described in
[TRANSFER.md](./TRANSFER.md), including the difference between `fast` and
`gentle` transfer/sync paths.

## Concurrency

A single TCP connection cannot fill a 25 Gbps NIC, and a single thread cannot
keep an NVMe SSD busy. `tx` solves both problems with a probe → plan → execute
pipeline that auto-tunes parallelism to match the hardware on both ends.

### Probe

Before any data moves, the client runs a two-phase `PROBE`:

1. **Discovery** — a 1-byte probe measures round-trip latency and retrieves
   server capabilities: CPU count, IO depth per CPU, socket buffer sizes, and
   the server's gentle-mode budgets.

2. **Throughput** — a configurable payload probe (default 1 MiB) measures
   actual link bandwidth. In fast mode the client fans out `server-cpu`
   parallel probe connections to measure aggregate throughput; in gentle mode
   it runs sequential samples.

From these measurements the client computes:

- **Link speed** (Mbps) — rounded to the nearest 100 Mbps.
- **Suggested concurrency** — `server_cpus × io_depth` in fast mode (default
  IO depth is 4), or a server-advertised percentage of CPUs in gentle mode.
  Clamped to `[2, 256]`.
- **Suggested cipher** — resolved from `AUTH key noise-v1` discovery if
  encryption is enabled: AES-GCM only when both the client accelerates it and
  the server recommends it, ChaCha20-Poly1305 otherwise.

### Connection pool

Once the probe completes, the client opens two independent connection pools:
one for large (potentially slow) data transfers, and one for quick commands.

| Pool    | Commands                         | Size                                  |
|---------|----------------------------------|---------------------------------------|
| data    | `SEND`, `CXSUM`                  | at most `concurrency`                 |
| control | `ACK`, `STATUS`, `TXFER`, `SYNC` | `concurrency`, grows during a burst   |

`concurrency` is the probe's suggestion, or `--concurrency` when set, clamped
to `[2, 256]`. Both pools work the same way and differ only in growth:

- **Warm.** With keep-alive, each pool opens `concurrency` connections up
  front, during the probe, so the first `SEND` and `ACK` requests find a
  connection ready. Without it, a connection serves one command and cannot
  be heartbeated, and the server closes one that sends nothing for its idle
  timeout, so the pools dial on demand instead.
- **Most recently used first.** Idle connections form a stack. A borrower
  always gets the most recently used one, so steady traffic reuses the same
  connections and the unused ones sink to the bottom.
- **Scale down.** When the server grants keep-alive, once per heartbeat
  interval (one quarter of the keep-alive window: 15s at the default 60s), a
  pool that has been used keeps the most connections it had in use at once
  during that interval, plus `.25x` buffer for bursts, and at least one. It closes
  the rest from the bottom of the stack. For example, 90 open connections with
  at most 40 in use shrink to 50. Because borrowers take from the top, this
  never closes a connection that steady traffic is about to reuse.
- **Grow.** A pool below its size dials on demand. The data pool never grows
  past `concurrency`: when every data connection is busy, a `SEND` waits for
  one to come back. A transfer is scheduled so that this does not happen; see
  [Parallel execution](#parallel-execution). The control pool dials past
  `concurrency` during a burst and keeps up to `concurrency` idle afterwards.

`tx recv copy` uses one client for all its phases (transfer, data, converge,
and verification), so the pools warm once.

Every pooled connection has already completed the Noise handshake and
`FINISH` when the client encrypts. When the
server grants keep-alive (negotiated on the discovery probe via
`keep-alive=auto` / `keep-alive-ms`), pooled connections are long-lived
sessions: each is upgraded with a zero-payload keep-alive PROBE when dialed, and
a connection whose response was cleanly consumed returns to its pool instead of
being closed. Reused connections skip the TCP and Noise handshakes, keep their
session keys, and keep their congestion window warm across batches. Two guardrails keep silently dead
connections out of the pools: once per quarter of the granted idle window, a
background loop heartbeats each pooled connection idle for that long with a
zero-payload PROBE round trip (a failed heartbeat closes the connection and
starts a replacement, and borrowers peek for a pending EOF before reuse), and
the server independently reaps connections that send nothing for the keep-alive
window (`--idle-timeout`, default 60s). Both ends set `TCP_USER_TIMEOUT` to
30s, so the kernel closes a connection whose sent data goes unacknowledged
that long, or whose peer stops reading that long, and the work on it fails
and is retried. `tx recv get` to stdout cannot resume, so a consumer that
pauses for 30s fails it.

Against servers without keep-alive, a connection is closed after one use and
the next request dials its own. When a kept-alive response is not read through
its terminal `OK` line (an `ERR`, a malformed or truncated stream, a cancelled
request, or a caller that stops early), the connection is closed and a
background goroutine opens and authenticates a replacement. Replacements
restore a pool only to the size it last scaled to, and fill a slot the
closed connection freed, so they never push a pool past its size or undo a
scale-down.

A `CXSUM` response is checked as it streams: frame trailers must match their
header's file ID, and lines are bounded like every other response. The
client's `ChecksumBatchOptions.HashTimeout` sets one read deadline for the
whole response: that long per started 4 MiB of hashing the request asks for
in total, set before the request is sent. There is no per-read re-arming:
the server buffers frames, 64 KiB at a time in plaintext and in whole records
on an authenticated connection, where it flushes finished checksums as a short
record at a frame boundary at most every 250 ms, so progress arrives steadily
rather than only when records fill. The wait for a pool connection does not
count against it. A timed-out
connection is closed, not pooled.

### Windowing and batching

The probe results feed a planning step that sizes the unit of work each TCP
connection handles. The goal is fixed-size batches: whether a batch contains
many small files or a single slice of a large file, each TCP connection does
roughly the same amount of work.

**Batch size.** The client computes a batch size from the probe:

```
perFileWorkers = suggestedConcurrency / windowConcurrency
batchMaxBytes  = windowBytes / perFileWorkers          (rounded up to power-of-2 MiB)
```

The default window is 512 MiB with a window concurrency of 4. On a 24-CPU server
in fast mode (IO depth 4), suggested concurrency is 96, giving
`perFileWorkers = 24` and a batch size of ~32 MiB. The result is capped at half a second of
per-connection link bandwidth, then clamped: the floor is the larger of the
server and client socket buffers (no point making a batch smaller than what the
OS has already allocated for the connection), and the ceiling is the window
size.

**Small files → packed batches.** The manifest is walked in order and files are
packed into batches until the next file would exceed `batchMaxBytes`. A batch
of 1000 tiny files and a batch containing one 32 MiB file are the same unit of
work. Each becomes one multi-file `SEND` request, or several in parallel when
SEND slots are free (see [Parallel execution](#parallel-execution));
metadata-heavy batches can require several requests on the same worker.
This avoids the per-connection overhead that makes small-file transfers slow in
tools that open one connection per file.

**Request memory.** PROBE separately advertises `target-request-bytes` (8 MiB)
and `max-request-bytes` (64 MiB). These count encoded metadata before
compression, including line terminators, rather than the file content scheduled
by a work batch. SEND groups, directory metadata, ACK lists, and CLI checksum
batches split at the target without exceeding the maximum. Work-size overrides
do not override these limits. Direct `GetChecksum` calls remain single requests.

The server verifies one bounded request body and parses its entries once into
compact ordered records. All entries are validated before processing, and the
decoded body is released before applying the records. Invalid or truncated ACK
requests apply no acknowledgments; earlier successful requests remain applied
when a later request fails. Records, frame buffers, and bounded decoder history
are additional memory, so the request limit is not a total heap limit. Many
short entries can require more record storage than their encoded payload.

Logical transport frames remain 4 MiB, independently of request and work sizes.
SYNC has its own `max-sync-request-bytes` advertisement (1 GiB by default) and
is checked before transmission, without splitting the manifest.

**Large files → split windows.** When a single file exceeds `batchMaxBytes`,
it is split into windows of that size. Each window is downloaded on its own TCP
connection, in parallel when SEND slots are free, with the number of
concurrent windows capped by `windowBytes / batchMaxBytes`. The pieces are written to the correct offsets in
the output file and acknowledged independently. This means a 1 GB file on a
fast link is not bottlenecked by a single TCP stream — it is sliced into
parallel chunks that saturate the NIC.

**Gentle mode scaling.** When concurrency is low (gentle mode defaults to 25%
of server CPUs), the planner detects that there are not enough slots for both
window concurrency and per-file parallelism. It reduces window concurrency to
match suggested concurrency, giving all slots to concurrent file downloads
rather than splitting individual files. This keeps the batch size large and
avoids fragmenting work on a resource-constrained server.

### Parallel execution

With batches planned and the pools warm, `concurrency` workers each take a
batch and issue `SEND` requests. A transfer holds at most one SEND slot per
data connection, so it never issues a `SEND` that would wait for a connection.
Each worker:

1. Waits for one SEND slot, then takes any other slots free at that moment
   to split the batch into parallel `SEND` requests, or the large file into
   parallel windows. A batch never waits for extra slots, so splits use only
   idle capacity, such as when other workers are acknowledging or the
   transfer is near its end.
2. Borrows a pre-authenticated connection from the data pool for each slot.
3. Sends a `SEND` command requesting one or more file windows, reads the
   `FX/1` frame stream, and writes frames to disk.
4. Returns each connection to the data pool and frees its slot.
5. Sends a batched `ACK` confirming received windows on a control
   connection.

Because every worker has its own TCP connection, there is no head-of-line
blocking: a slow file on one connection does not stall transfers on the others.
On the server side, each fast-mode `SEND` handler uses `fadvise(SEQUENTIAL)`
for windows of 128 KiB or more (smaller ones fit the kernel's default
readahead) and background `readahead(2)` to prefetch the next frame into the
page cache while the current frame is being written to the socket. When
encryption and compression are off, the output is a raw TCP socket, and the
frame is at least 1 MiB, the server uses a zero-copy `splice`/`tee` path that
moves file data from the page cache to the NIC without copying through
userspace. Smaller frames go through a 64 KiB buffer per response, so many
small files share one write syscall.

The net effect is that disk reads, compression, network writes, and disk writes
on the receiver all overlap — keeping SSD, CPU, and NIC busy simultaneously.

### Manifest streaming and pre-creation

The manifest streams end to end. The server writes each entry as
`filepath.WalkDir` reaches it, and the TXFER and SYNC framed bodies ramp
their frames from 64 KiB, doubling to the 4 MiB chunk, so the first entries
leave within a few KiB instead of after a full chunk or the 2-second flush
interval. With `cache-map=send`, the page-cache pass over the whole tree still
runs before the walk.

The client parses the body as it arrives (`manifestParser`): it validates
each line, appends the entry, and hands it to `GetManifestRequest.OnEntry`
while the rest still streams. It never holds the decoded body; it holds one
64 KiB line buffer and the frame being decoded, and `RawSink` writes the
compressed frames to `manifest.server.zst.tmp`, which is renamed into place
only after the body and status line validate. `LoadManifest` decodes and
parses from the file the same way.

A directory admits one create at a time, so the hundreds of data connections
of a small-file copy into one directory spin on its lock. A fresh `tx recv
copy` therefore pre-creates empty regular files and directories while the
manifest streams: `OnEntry` queues each entry without blocking (8,192 slots;
a full queue drops the entry), and 8 goroutines, the measured knee, create
them with `O_CREAT|O_EXCL` behind the `OpenErr(SitePrecreate)` gate. The pool
stops and is waited on when the fetch ends; queued entries are skipped. It
runs only in a staging directory that the run itself created, never on a
resume, an in-place delta, `--skip-write`, or `--skip-fetch`, and a failed
fetch removes that directory. A fetch that is killed cannot clean up, so a
fresh copy, one with no saved server manifest, first removes any staging
directory it finds: without that manifest the directory holds no resumable
state. The data path opens outputs as before: on tmpfs under Linux 7.0, 131,072
reopens of existing files by 200 goroutines cost the same with and without
`O_CREAT`, so an `O_CREAT` open of an existing name does not contend for the
directory. A file the pool
skipped is created there. Resume takes its offsets from progress state, which
a pre-create never writes, so an empty pre-created file is never taken for
transferred bytes.

## Adaptive Compression

With `--compress adapt`, the sender chooses compression per frame to maximize
logical throughput. Compression helps when it saves more network time than it
costs in CPU, but it cannot improve a receiver disk bottleneck.
[Cloud transfer limits](CLOUD.md) illustrates how these limits can change
during a cloud copy.

### Frame-level adaptation

Files stream as 4 MiB frames. The policy measures each frame's logical bytes
over its prepare and write time. Prepare includes disk reads, hashing, and
compression; write includes sending and flushing the frame.

Buffered writes can return before bytes reach the receiver. To avoid mistaking
buffer space for network bandwidth, the policy also uses the kernel reported
TCP delivery rate when available, falling back to a rate estimated from the connection's writes. Measured backpressure still captures a path that slows
down. Delivery estimates and sample coverage appear in `txfer-rate` logs and `--stats`.

### Bottleneck class

A slow receiver disk and a slow network both block the sender's writes, so
frame times alone cannot tell them apart. The same `TCP_INFO` reads also
return how long the socket was busy and how much of that time the
receiver's window held it back. Over a span of at least 50 ms, the
connection names its bottleneck:

| Reading | Class | Policy |
|---|---|---|
| Receive window held back at least half of 30 ms or more busy time | receiver | Drop to none on entering it. |
| Busy less than half the span | sender | Decide on frame costs. |
| Otherwise | network | Decide on frame costs. |

The rows apply in order, and the thresholds span three jiffies of the kernel's
slowest clock. A slow receiver disk writes the same logical bytes under any
codec, so fewer wire bytes cannot shorten its writes, and compressing only
spends CPU, even when the sender also leaves the socket idle. A receive window
below the path's bandwidth-delay product reads the same, though there fewer
wire bytes do shorten the writes. So the policy drops to none when a
connection enters the receiver class, and lets upward samples resume. Under
the receiver class a sampled codec validates only if it delivers at least half
the gain its samples predicted, which a window clamp's shorter writes do and a
disk's do not. A codec that gained nothing doubles the wait before the next
adoption, up to 4,096 frames, and leaving the class ends that backoff; one
that gained less than half, as a window clamp can under noise, is retried
after 24 frames, doubling up to 256.

A class takes effect when two spans in a row show it, and it stays with the
connection across files. A sender or network class describes only the codec
it was read under, so the policy leaves those to frame costs: upward samples
already price the CPU, and checks of cheaper codecs on real frames find a
sender that cannot keep up. A new connection reports the last class any
connection in the process reached, for up to 2 s after it was reached, until
it has two spans of its own, since without keep-alive every SEND arrives on
a new connection. On a socket without `TCP_INFO`, the policy decides on
frame costs alone and cannot tell a receiver disk from the network. The
server's `txfer-progress` and `txfer-rate` lines and `--stats` report each
class's share of the frames, and `txfer-frame` lines name the class at
each codec switch.

### Background sampling

Workers test lz4 and zstd level 1 on samples of up to 256 KiB from bytes already
read. They measure compression cost and ratio without rereading files or
sending upward trials on the wire. Zstd is tested even when lz4 gains nothing,
so the policy can detect data that benefits only from stronger compression
such as that already compressed with lz4.

Sampling measures codecs the current frames cannot show: an lz4 stream tests
only zstd. Separate limits bound codec workers and pending results, so a
result waiting for its frame does not hold a worker. SEND never waits for
either. Files and windows must have enough time left to use a result.
Admission includes scheduling delays in sample latency,
and workers skip remaining codecs when their window ends. Bounded retries
prevent a stale latency estimate from closing sampling permanently.

Uncompressed files back off sampling when neither codec can repay its CPU
cost. A change in frame cost reopens sampling; periodic samples also detect
changed data. Thread CPU time keeps preemption out of measured codec costs.

The stream keeps its current codec while the policy compares estimated
throughput. Repeated wins justify a switch; normal frame timings then validate
it and restore the previous codec if it proves slower. The policy backs off
after losing comparisons and explores again when throughput or compressibility
changes.

Compressed streams also check none on real frames, the usual answer when a
codec stops paying. A codec between home and none is reached from none by
background samples, which price its encode time; a check of lz4 from zstd
would run behind send buffers that flatter it. Each episode first sends two
frames of the current codec, flushed as the check's are. The faster of them
replaces the codec's average cost as the bar only when it is higher by more
than noise explains and the average has at least 16 frames behind it: ordinary
frames that left their bytes buffered made the average too low, while ones
that paid for their drains as they streamed did not, and a stall can slow a
frame but not speed it up. A cheaper codec wins when the mean of its check
frames, at least two, is at least 3% faster than the bar. As in an upward
trial, that mean counts its greatest frame at most twice the mean of the
others, so one stall cannot decide a check after its first frame. It loses
once that mean is slower than the bar by two standard errors of home's noise,
or after four frames whose mean is not 3% faster, so one noisy frame cannot
end a check the codec is winning. Eight normal frames then validate the switch
and can restore the previous codec. Validation compares the mean raw time of
every frame since the switch, check frames included, so a send buffer that
absorbs the first frames cannot hide their cost. A stall can still fail a much
cheaper codec, so a sampled codec whose validation fails with a frame over
four times the previous codec's cost is retried after 24 frames, doubling
while it keeps failing, rather than after the full 256. In a check's
validation, such a frame charges the recovery budget as four of the previous
codec's frames. A fast response flushes its buffer after each baseline, check,
and validation frame, rather than only when the request ends, so all of them
are timed to the same point. Output already buffered drains first, untimed, so
each flush times one frame's bytes. An episode sends at most 16 MiB
uncompressed and needs 28 MiB left in the file. All of a server's connections
share a budget of about 1% of steady-state frame time for unsuccessful checks,
so neither new connections nor new files get unpaid checks. A starting check
charges the budget one frame in advance, which keeps most other connections
from starting checks before its losses are known; it does not make checks
exclusive. Detected cost changes, including 10% drift for eight home
observations, allow an earlier check when fresh home timings confirm the
change, without forgiving earlier losses. The confirmation needs more evidence
the costlier the failed checks behind it, and more on an early frame: it is
asked again on each frame until home has 16 observations. An unconfirmed
change keeps their backoff. An adopted codec whose validated cost is more than
twice from what it won at also allows an early check, as do validated writes
more than 1.5 times from the write per wire byte it won at, or encode time
more than twice from the encode time it won at: the path or the data changed
while it validated, or the estimate missed a bottleneck. Upward exploration
stays in the background and resumes as soon as a check wins.

### Policy state

Each file keeps its codec and learned policy across windows. The windows of
a file sent in several share one chain of that state, so their frames
advance one policy in the order they finish, as one stream's frames would,
however many windows are in flight. A SEND resolves its windows' chains in
one store call. A window holds its chain only to decide a frame: a `TryLock`
takes it, nothing waits for it, and no I/O or allocation happens under it.
A window skips a frame's decision when it finds the chain held, when the
frame used a codec the chain has since left, or when the chain runs a
recovery check or its validation that the frame was not timed for; it then
sends its next frame in the chain's codec and measurement. A window whose
start finds the chain held sends its first frame from a fresh state in the
chain's steady codec, home's while a check runs; that frame's decision
follows the same rules, and the window follows the chain from then on. A check has at most `policy.MaxCheckFrames` frames in its
candidate codec in flight: when one starts, the chain holds that many check
frames, and a window sends the candidate only on a frame it claims. Windows
without one send home's codec, unmeasured. A claimed frame that the check
never observes is charged to the recovery budget and goes back to the
chain, so the check still finishes. Frames commit to a
codec when they start, so a switch reaches the wire only after the frames
already in flight. State is released when the file finishes or its transfer
is removed.

Connections share their uncompressed link estimate with new files, so each
file need not relearn the same baseline. Compression ratios and codec evidence
stay with the file, since different files can compress differently.

A file's policy is in one of three phases. While steady, it observes its
current codec and runs background comparisons. A check sends a cheaper codec
on real frames. Validation measures a codec the policy adopted, from a
comparison or a check, and can restore the previous one. A check requested
during validation waits for it to end.

### Compression ladder

The policy chooses among three codecs and can skip lz4 when zstd wins directly:

```mermaid
flowchart LR
    none["none (starting mode)"] -->|Upgrade| lz4["lz4"]
    lz4 -->|Upgrade| zstd["zstd (level 1)"]
    none -->|Background evidence| zstd
    zstd -->|Downgrade| lz4
    lz4 -->|Downgrade| none
```

Every file starts at `none`. On slow networks, compressible data can exceed
network line rate in logical bytes. Incompressible data stays uncompressed,
with occasional background samples to detect changes. Use
`--compress none|lz4|zstd` to force a codec and skip adaptation.

### Frame encoding

SEND reads a compressed frame whole, then compresses it once with
`encoding.AppendCompressedFrame` into a `bufpool` buffer sized by
`MaxEncodedFrameSizeBytes`, which for a 4 MiB frame is the 4 MiB + 64 KiB
frame bucket. Encoders come from pools kept per codec and
concurrency, so a frame builds no encoder.

A frame compresses on one goroutine unless the previous frame of the same
window and codec compressed below 2 GiB/s on one goroutine
(`encoding.FrameWidth`, in `frame_width.go` with the budget below). A
window's first lz4 frame follows the process's last lz4 frame, so a file
sent as one window still goes wide when its data is slow.

A window's first zstd frame is narrow: it sets the ratio the window's wide
zstd frames must keep, so a file of one zstd frame never compresses wide. A
wide zstd frame finds matches only within 256 KiB, and across jobs only
within the previous job's last 32 KiB, so data that repeats farther apart,
such as duplicate files in an archive, can compress several times worse
wide. A wide zstd frame that compresses by more than 1/4 worse than the
window's last narrow one sends the next frame narrow, to measure the ratio
next to it. A second loss in a row keeps the window's zstd frames narrow
for 16 frames, and each loss on the wide frame that ends such a run doubles
it, up to 256. Since a window can span a whole file whose data changes, a
run of 16 wide zstd frames also sends one narrow frame to refresh the
ratio. With every frame slow, 86% of a 1 GiB tar of source, binaries, and
documentation goes wide, for 0.75% more wire bytes than narrow. The guard
compares a wide frame with a neighboring narrow one, so it assumes
neighboring frames compress alike; it misses lossy frames interleaved with
ordinary ones.

A wide frame's time counts as its wall time times a speedup at or below
the encoder's measured one, so a window of fast data that one misjudged
frame widened narrows again after its next frame. A frame that did not
shrink always counts as fast, since a loaded host can stretch a wide
frame's wall time past the threshold. One goroutine reads its input in
place and allocates nothing, and its cost matches the policy's single-core
samples. Random and zero-filled data compress far faster than 2 GiB/s, so
extra goroutines would only add overhead to them.

A slow frame may take more goroutines from a process-wide budget of
GOMAXPROCS encoder goroutines: up to 4, at most one per 1 MiB of input. A
wide zstd frame compresses concurrent blocks with a 256 KiB window, so each
1 MiB of input is a separate job. Each frame takes one goroutine without
waiting and the rest only if they are free. Fast mode runs at least one
connection per core, so under load nearly every frame stays on one
goroutine, while a frame compressing on an otherwise idle host finishes
sooner. Gentle mode always uses one.

## Verification

`tx` verifies integrity in two layers:

- **Post-copy metadata verification** checks size, mtime, mode, and link
  targets after every copy by default.
- **Optional sampled data verification** extends that with checksum comparison
  of selected byte ranges using `CXSUM`.

For operators, the main CLI modes are:

- `--verify meta`
- `--verify N%data`
- `--verify full`
- `--verify <duration>`

The detailed design and current implementation live in
[VERIFICATION.md](./VERIFICATION.md), including the deterministic sampling
algorithm, partial-success behavior (`[partial-ok]`), and the relationship
between `SEND`, `ACK`, and `CXSUM`.

## Durability

Naive transfer tools call `fdatasync` inline after every file write, which
serializes disk flushes and stalls the download pipeline. On cloud NVMe,
inline fdatasync per file costs 1–5 ms; for a million small files that adds
15–80 minutes of pure sync overhead. Skipping fsync entirely risks data loss
on crash. `tx` solves this with a three-layer durability strategy controlled
by `--fsync-interval` (default 512 MiB).

### Background batch fdatasync (default)

After each file's writes complete, the file descriptor is `dup()`'d and enqueued
to a background channel along with its written byte count. A reader goroutine
accumulates requests; when the accumulated bytes reach the threshold (512 MiB by
default, raised under backlog) or 4096 files, it takes the batch and:

1. Groups requests by `(dev, ino)` via `fstat` — hardlinked files are synced
   once. A descriptor whose `fstat` fails is synced on its own.
2. Queues each unique inode for a pool of workers that call `fdatasync` and
   close the descriptor. The reader never waits for a worker.

Concurrent `fdatasync` calls let ext4 merge journal commits, so a pool syncs
small files far faster than one caller. The pool starts with 4 workers and
adds one each time the next queued file waits 1 ms with no free worker, up to
its cap: 256 in fast mode, and the gentle connection budget (at least 4) in
gentle mode (`tx.MaxSyncWorkers`). It sizes itself from the receiver's own
disk, not the sender's probe, and never shrinks. Stop always waits for every
worker to exit; if the stop timeout cuts the drain short, the syncs in flight
finish and the queued files are closed unsynced.

The download and ACK path never blocks on disk flushes, so a file's ACK
precedes its sync. The backlog is unbounded: each queued file holds a dup'd
descriptor, so `RLIMIT_NOFILE` is the ceiling. A failed `fdatasync` is not
retried, since after an `EIO` the kernel may have dropped the dirty pages and
a second call can succeed without the data. Instead, `tx recv copy` and
`tx recv get` finish the transfer, then exit 1 and name the files that failed
to sync.

### Inline fdatasync

`--fsync-interval 0` switches to inline mode: each file blocks on `fdatasync`
immediately after its writes complete. This gives per-file durability
guarantees at the cost of throughput.

### Syncfs-only

`--fsync-interval -1` skips per-file fdatasync entirely and relies on the
final filesystem sync.

### Final syncfs

After all downloads complete and the background batcher drains, `tx` calls
`syncfs` on the target filesystem with a 10-second timeout. This catches any
writes the OS hasn't flushed yet. A failed or timed-out `syncfs`, like a
background drain that its timeout cuts short, leaves durability unconfirmed:
it prints a warning and adds it to `--stats` `warnings`, but does not change
the exit code. `--skip-fsync` disables both per-file and final syncing.
