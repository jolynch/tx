# tx — Agent Guide

Canonical working rules and architecture summary. `CLAUDE.md` points here.

## Documentation map

Start at the [docs index](docs/README.md), then open only the reference needed:

- [Architecture](docs/arch/OVERVIEW.md): concurrency, connection pooling,
  compression, verification, and durability.
- [Cloud transfer limits](docs/arch/CLOUD.md): modeled AWS copies where the
  bottleneck moves mid-transfer, and the scripts that draw their figures.
- [Transfer modes](docs/arch/TRANSFER.md): fast/gentle copy and sync behavior.
- [Verification](docs/arch/VERIFICATION.md): metadata/data integrity, sampling,
  ACK validation, and failure semantics.
- [Fault injection](docs/arch/FAULTS.md): the network, disk, and syscall shims,
  their cost when disabled, the fault catalog, and the `TX_FAULTS_*`
  variables.
- [FTCP protocol](docs/ftcp/OVERVIEW.md): transport, AUTH, commands, and responses.
- [FTCP authentication specification](docs/ftcp/AUTH.md): server key discovery,
  the Noise handshake, admission, and the encrypted record layer.
- [FM/1 manifests](docs/ftcp/MANIFEST.md) and
  [FX/1 frames](docs/ftcp/FRAMING.md): exact wire formats and parsing rules.
- [CLI reference](docs/pub/CLI.md): commands, flags, workflows, and `.tx/` state.
- [tx-bench](docs/bench/OVERVIEW.md): two-host benchmark harness, dataset
  oracle, cache warming, and traces.
- [Ideas](docs/IDEAS.md): future work, by kind.

## Code standards

### Testing

- Iterate with unit tests (`go test ./that/pkg`, `make unit`), and run
  `make acceptance` when a change needs it; it is slower. Run the benchmark
  targets (`make bench`, `make bench-acceptance`, `make bench-throughput`)
  only at the end, before committing or merging: they saturate the machine's
  CPU, disk, and network.
- Ask before saturating the development machine. That includes benchmark
  targets, artificial load (`yes`, stress tools, busy loops), and long,
  parallel, or high-`-count` test and fuzz runs. Pass this rule on to any
  agent you delegate test runs to.
- Prefer Go fuzz tests (`FuzzX`) for invariants and input variation; use unit
  tests for awkward properties, known regressions, exact protocol errors,
  timing/expiry, and goroutine lifecycle. Models: `FuzzCommonPrefixLen` in
  `internal/utils/strings_test.go` and `FuzzSync` in
  `internal/filexfer/ftcp/sync_test.go`.
- **Register every fuzz test in the Makefile, in `fuzz-short`, a `fuzz-long-*`
  suite, or `pbt-faults`.**
  Verify its package path and confirm `go test -fuzz=X` reports a real `execs:`
  count; unmatched targets exit successfully without fuzzing.
  - `fuzz-short` — property tests standing in for unit tests: one function or
    invariant over a small input space. Everything interesting turns up in the
    first few seconds. Models: `FuzzCommonPrefixLen`, `FuzzRoundTrip`.
  - `fuzz-long` — end-to-end properties driving the whole system, which keep
    reaching new states the longer they run. Model: `FuzzSync`, which walks
    TXFER → modify → SYNC and checks the result against the real filesystem.
    It has three suites, which CI runs as separate jobs: `fuzz-long-policy`
    (compression policy and its distributions), `fuzz-long-wire` (protocol,
    framing, and FTCP handlers), and `fuzz-long-state` (pool, store,
    verification, and tooling). Add a test to the suite of its area, and
    split a suite whose CI job grows well past 5 minutes. CI builds its job
    matrix from `FUZZ_LONG_SUITES` and `PBT_SUITES` (`make ci-matrix`), so a
    new suite or pbt target needs no workflow change.
  - Classify a new fuzz test by measuring, not guessing. Probe it for 10s:
    `go test -run=^$ -fuzz=FuzzX -fuzztime=10s ./that/pkg`, and watch
    `new interesting:`. Still finding new coverage at 10s → `fuzz-long`, where
    CI gives it 30s to keep exploring. Saturated well before 10s → leave it in
    `fuzz-short` at 5s, since more time buys nothing. Re-probe when a test's
    scope changes.
  - Each Makefile fuzz line runs through `scripts/fuzz`
    (`$(FUZZ) [-race] PACKAGE TARGET DURATION DEADLINE`). It ends fuzzing with
    SIGINT rather than `-fuzztime`, whose expiry Go can misreport as a
    `context deadline exceeded` failure, and it fails a target that fuzzes
    nothing.
  - `pbt-faults` — fault-injection properties (pbt-faults), which drive whole
    transfers under the `internal/faults` catalog. Model:
    `FuzzMemTransferUnderFaults`. They begin with `faults.SkipUnlessPBT`, so
    they run only under `make pbt-faults`, and they sit outside `acceptance`
    because they fail when they find a bug. CI's `fault-injection` jobs run
    each target in `PBT_SUITES` with `PBT_EXCLUDE=known`, which leaves out
    the kinds in `PBT_KNOWN` (empty now): add a kind there while its bug is
    open, and remove it once fixed, so CI keeps it fixed. The kinds in
    `faults.UndetectedKinds()` have a verify-backed contract: without
    `--verify` they may leave wrong bytes in the files they fired on, and
    with it the next run repairs them. Go's fuzzer stops any input past 10s
    without a message, so hold each input to one deadline of about 9s, with
    each step reporting its own overrun first; a property that cannot bound
    its steps that tightly sweeps seeds in a plain test instead, as
    `TestTreeCopyUnderFaults` does. Record each failure in IDEAS.md with
    its repro line, keeping a failing input as an `f.Add` seed since the
    repository ignores fuzz corpora. A property stays in `pbt-faults` once it
    passes: its swarms keep exploring under budgets longer than `fuzz-long`
    gives, and its CI job keeps every fixed kind fixed.
  - The tiers are a budget, not a ranking. Fuzzing exists to discover
    interesting behavior, not to finish quickly: a test that keeps finding new
    states is the better test. Never narrow one to make it fit `fuzz-short`.
- Cover key flows with real-listener integration tests. Models:
  `client_test.go` and `internal/cmd/filexfercli/cli_test.go`.
- Add tests to an existing package test file rather than opening a new one per
  feature; a module should not accumulate a dozen small `x_feature_test.go`
  files. Past ~1000 lines, first consolidate overlapping cases into fuzz tests.
  If it is still oversized, split along functional boundaries — one file per
  coherent area of behavior — never one per feature.
- Keep one shared fake per package. FTCP uses `mockDeps` in
  `internal/filexfer/ftcp/mockdeps_test.go`; update it whenever `Deps` changes.

### Go and repository conventions

- Completion requires clean `gofmt`, `go vet ./...`, and `go test ./...`; run
  `-race` for packages involving goroutines.
- A check that the race detector distorts (allocation counts, `sync.Pool`
  reuse, timing) sits behind a `race` or `!race` build constraint, usually
  through the `raceEnabled` flag of a `raceflag_race_test.go` and
  `raceflag_norace_test.go` pair. `make unit` reruns every package with a
  race-constrained test file without `-race`, so the check still runs in CI.
- When you find a bug, performance idea, or test gap outside the current task,
  add it to [IDEAS.md](docs/IDEAS.md) instead of widening the change.
- Commit only when the maintainer asks, with their git identity and
  signing and no AI attribution trailers. Otherwise leave finished work
  staged (`git add`) for review. Do not amend, squash, rebase, or otherwise
  rewrite existing commits unless the maintainer asks and then confirms
  when you name the exact commits and what the rewrite will change.
- Raw data-path syscalls live in `internal/sysio`. Opens and dials on the
  data path need a fault gate and a `//nolint:forbidigo` reason naming it.
  Sanctioned ungated calls must explain the exception in that reason.
  `make lint` enforces the syscall boundary and requires reasons at
  sanctioned calls.
- Avoid allocating on hot paths: per record, frame, file, item, or command.
  Prefer fixed-size buffers held in a long-lived struct, or reuse from an
  existing pool, to a fresh `make` or `new` per call:
  - `internal/bufpool`: size-bucketed byte buffers (4 KiB to 64 MiB, with
    64 KiB, 128 KiB, and 256 KiB the common I/O sizes, and `FrameBucket`,
    4 MiB + 64 KiB, for a compressed 4 MiB frame). `Get`/`Put` pool a
    `*[]byte` and allocate nothing; `Put` each pointer exactly once, after
    its last use. `Growing` sizes a buffer by bytes actually received.
  - `internal/aead`: takes its record buffers from `bufpool` (`Get`/`Put`)
    and clears any plaintext in them before `Put`.
  - `internal/filexfer/encoding/codec.go`: pooled zstd encoders and decoders
    and lz4 readers. `frame_codec.go`: pooled lz4 and zstd data-frame
    encoders, one pool per codec and concurrency, which
    `AppendCompressedFrame` draws from; `frame_width.go` chooses each
    frame's concurrency under a GOMAXPROCS core budget.
  - `internal/filexfer/ftcp`: `sendOutputBufferPool` (`send_output.go`) and
    `sendChainsPool` (`send_chain.go`).
  - `Client`: `acquireLineReader` and `acquireScratchBuffer`.

  Reuse `bufpool` before adding a pool; a new one stores pointers
  (`*[]byte`), not slices, so `Put` does not allocate. Watch for hidden
  allocations: closures that capture variables, method
  values, and values converted to interfaces escape to the heap. Lock in a
  zero-allocation path with a test, as `TestRecordPathDoesNotAllocate` does,
  or with `b.ReportAllocs()` in its benchmark.
- Prefer option structs or functional options to long positional argument
  lists, especially repeated types.
- Keep unrelated constants out of `iota` blocks to avoid shifting values.
- Keep source files below ~1000 lines; split by responsibility.
- Mirror every CLI flag change in the [CLI reference](docs/pub/CLI.md).
- Update this architecture summary when layout, protocol, or package ownership
  changes.

### Writing

- Write all prose (docs, comments, help text, commit messages, PR
  descriptions) in the style of the
  [Microsoft Writing Style Guide](https://learn.microsoft.com/en-us/style-guide/welcome/):
  plain, direct, active voice, and no longer than the reader needs.
- Avoid filler and AI-sounding phrasing: no preambles, recaps of what was just
  said, hedging stacks, or words like "seamless", "robust", "comprehensive",
  or "leverage".
- Describe the current state: briefly what it is and why. Do not narrate how
  it got there ("we first tried X, then switched to Y"); history belongs in
  git. Mention a rejected alternative only when it is the obvious choice a
  reader would otherwise expect, and say briefly why it was not taken.
- Write byte sizes and rates in binary units: KiB, MiB, GiB, MiB/s. "MB" is
  ambiguous, and many readers take it to mean MiB. Bit rates stay decimal
  (Mbps, Gbps). Go benchmarks report decimal MB/s; convert before quoting.
- Align Markdown tables: pad every cell to its column's widest cell, so
  each row of a table has the same length and its pipes line up, and
  match the separator row (`|---|`) to those widths. Keep the table's
  existing column alignment markers. Shorten a cell rather than let one
  row stretch the whole table.
- Commit messages: use an imperative subject of 60 characters or fewer.
  Add a body only when needed for key context about what changed and why;
  keep it to a few sentences, separated from the subject by a blank line,
  and wrap at 72 columns. Omit per-file inventories and change-by-change lists.
- PR descriptions: four short sections, a few sentences each — **Problem**,
  **Proposal**, **Rejected alternatives**, and **Verification**.

```sh
make lint         # golangci-lint: raw IO stays behind the fault gates
make lint-check   # proves each lint rule fires and each exclusion holds (~3 min, several cores)
make test         # build + unit + acceptance
make unit         # go test -race ./..., then race-gated packages without it
make fuzz-short   # unit-test replacements; 5s each
make fuzz-long    # whole-system properties, 30s each; fuzz-long-* runs one suite
make acceptance   # fuzz-short, then fuzz-long
make pbt-faults   # fault-injection properties; fail when they find a bug
make bench        # Go microbenchmarks; pre-commit only (pegs the machine)
make bench-acceptance        # tx-bench end to end on a 5GiB dataset (BENCH_SIZE)
make bench-acceptance-dials  # dial budget of that run
make bench-throughput        # in-memory copy; CPU count x file size grids, plain and AES

go test ./...
go test ./internal/filexfer/...
go test -run TestRunCLI ./internal/cmd/filexfercli/
go test -bench=. ./internal/bench/
go run ./cmd/tx-bench local -s 256MiB -n 1
```

## Dev team

When the maintainer asks for a dev team, ask whether to run it **fast** or
**efficient**, then run these roles. Each role after the spec is a
fresh-context subagent that receives only the spec, the relevant file
paths, and (for review) the diff, never the conversation transcript. A role
that needs something missing from the spec reports it as a spec gap.
Every role works in small, self-contained steps and keeps its progress on
disk (the spec, a short status note, staged changes), so an interrupted
role resumes from its last step instead of starting over.

1. **Spec.** The orchestrating agent writes a specification: the problem,
   the required behavior, its invariants and failure modes, the files and
   packages involved, the tests that prove it, and what is out of scope.
2. **Spec review.** A reviewer checks that a fresh implementer could build
   it from the spec alone: missing context, ambiguity, untestable claims,
   and conflicts with this guide. The orchestrator revises until none
   remain. For a major change (a protocol, on-disk format, or hot-path
   change, or one spanning several packages), the maintainer then reviews
   the spec before implementation starts.
3. **Implement.** An implementer builds the spec and runs the unit tests of
   the packages it touched.
4. **Verify.** A verifier writes tests from the spec before reading the
   implementation, favoring more concise property-based tests (fuzz), then
   runs them against it and tries to break it. A failing test is triaged
   against the spec: either the implementation or the test is wrong.
5. **Review.** Reviewers read the spec and the diff through three lenses:
   - *Conciseness*: shorter, clearer code; no dead code or needless
     abstraction.
   - *Correctness*: matches the spec, and the code is correct (races,
     error paths, limits, resource lifetimes).
   - *Performance*: hot paths avoid allocation and use efficient
     algorithms when practical, and hot-path changes are measured for
     regressions.

Reviewers and the verifier rank each finding: **P0** breaks correctness,
safety, or the spec; **P1** is a real bug, missing test, or hot-path
regression; **P2** is everything else. The implementer fixes findings,
keeping its context, and the verifier and reviewers re-check only the new
diff. Iterate until no P0 or P1 findings remain; list the P2s for the
maintainer. If a P0 or P1 survives three rounds, or a fix reopens one,
stop and bring it to the maintainer. Run the
benchmark and long fuzz targets once, at the end, and only with the
maintainer's go-ahead (see Testing).

- **Fast**: at most 4 concurrent agents. The verifier writes its tests
  while the implementer works, independent packages may get their own
  implementers, and one reviewer runs per lens.
- **Efficient**: one subagent at a time, and a single reviewer covers all
  three lenses.
- **Small changes** (one package, a few dozen lines, no protocol or
  hot-path change) skip the spec review and the verifier: write a short
  spec, implement, and run one review. Say when you take this path.

## Architecture

### Map

- Root package (`client.go`, `client_tcp.go`, `client_pool.go`): public
  `tx.Client`, requests, responses, metrics, TCP transport, and the data and
  control connection pools. `manifest_parse.go` parses FM/1 manifests as
  they stream and hands each entry to `GetManifestRequest.OnEntry`;
  `manifest_write.go` writes them a line at a time, which lets
  `SyncManifestRequest.OldEntries` stream a destination walk into SYNC.
- `cmd/tx`: binary entry point for `send` and `recv`.
- `cmd/tx-bench`: the benchmark harness binary (`prep`, `remote send-tree`,
  `remote recv-copy`, `local`, `report`, `suite`); see the tx-bench docs.
- `internal/cmd/filexfercli`: recv-side copy/get/status orchestration, remote
  transfers, resume/sync, and daemonless local copies. `precreate.go`
  creates a fresh copy's empty files while the manifest streams.
- `internal/cliflags`: shared flags, short/long aliases, repeatable strings,
  and progress target resolution.
- `internal/filexfer/ftcp`: server, parser, FTCP handlers, and `Deps` boundary.
- `internal/filexfer/encoding`: FM/1 manifests, FX/1 frames (`body_frame.go`
  provides `FramedBodyWriter`/`FramedBodyReader`, the generic framed-body
  codec), codecs, formats, page-cache hints, and shared transfer types.
- `internal/filexfer/store`: transfer state and TTL reaping; `interface.go`
  holds the `Interface` contract consumers depend on.
- `internal/filexfer/{policy,limit}`: adaptive compression and rate limiting.
- `internal/benchio`: optional read-latency injection for the verification
  microbenchmark; production readers pass through unchanged.
- `internal/faults`: the fault-injection shims and catalog. A nil
  `*Injector` (the default) returns every connection, reader, writer, and
  syscall function unchanged. `ServerOptions.Faults`, `tx.WithFaults`, and
  `fsync.WithFaults` take one; `tx` builds one from `TX_FAULTS_*`.
  `pagecache.SetFaults` holds the page-cache package's injector process-wide.
  Every injected duration is a beta distribution from `internal/stats`.
  `Swarm` draws random fault sets, and the `PBT*` helpers serve the
  pbt-faults property tests (`make pbt-faults`).
- `internal/sysio`: the raw system calls of the data path. Each one the
  fault catalog can fault sits behind its gate: those functions take the
  injector first. `make lint` rejects
  `syscall` and `golang.org/x/sys/unix` imports elsewhere, outside the
  harnesses, and raw opens, pipes, syncs, and dials in the data-path packages
  without a `//nolint:forbidigo` reason naming their gate or explaining an
  ungated exception. Test files, fault shims, harnesses, signal setup, and
  the events target writer are exempt from the import rule. The events
  writer cannot import sysio because faults depends on events.
- `internal/stats`: the beta distribution, its fits from a mean and a
  percentile or from two percentiles, and its sampler.
- `internal/memxfer`: whole transfers between a real server and client in one
  process, with memfds for files on both sides, for fault-injection tests.
  `Env.Restart` reruns both over the same state, and `Env.Verify` runs the
  CLI's data verification (`filexfercli.VerifyCopy`) against the memfds.
- `internal/bufpool`: size-bucketed reusable byte buffers for per-request I/O,
  plus `Growing`, whose buffer tracks bytes actually received rather than a
  size a peer declared.
- `internal/aead`: the Noise handshake and record layer (`Session`,
  `MessageWriter`, `MessageReader`, `FinishMessage`), credentials and the
  typed allowlist, and age key decoding. flynn/noise runs only the handshake
  and stays inside the package; the record layer owns its AEAD, nonce counter,
  and REKEY, and allocates nothing per record.
- `internal/idset`: a set of file IDs, a bitset for dense IDs that falls back
  to a sorted slice for sparse ones. Failure paths (`fsync.SyncWorker.Failed`,
  verify mismatches) keep IDs rather than a path per file; look paths up in
  the manifest when marking or reporting.
- `internal/{pagecache,fsync,sampler,utils,metrics}`:
  cache restore, fsync batching, sampling, network/string helpers, and metrics.
  The fsync batcher feeds a pool of `fdatasync` workers that starts at 4 and
  grows by one each time the queue head waits 1 ms for a worker, up to
  `tx.MaxSyncWorkers` (256 fast, the gentle budget gentle); it never blocks
  the data path, and stop waits for every worker.
- `internal/events`: the nil-safe event `Sink`, its JSON-lines encoding, and
  the `events` progress-target writer. `internal/txstats` writes `--stats`.
- `internal/bench`: Go microbenchmarks only (tests). `internal/bench/dataset`
  generates, imports, and verifies datasets and sets page-cache state;
  `internal/bench/harness` supervises forked tx processes for each tx-bench
  command, and `suite` defines the published workloads (bump a kind's
  revision constant when the harness changes how that kind measures);
  `internal/bench/report` owns the metrics schema, the report, and trace
  analysis.
- The [documentation map](#documentation-map) links the authoritative design,
  wire-format, and CLI references.

### Protocol

FTCP is a line protocol documented in the
[protocol reference](docs/ftcp/OVERVIEW.md):

```text
VERB args...\r\n -> optional framed body -> OK [msg]\r\n | ERR <code> <msg>\r\n
PROBE -> TXFER (FM/1 manifest) -> SEND (FX/1 frames) -> ACK -> STATUS
```

- **Any body that grows with the transfer is framed.** Command lines carry
  headers only, so their length never depends on how many files a request
  covers. `SEND`/`ACK`/`CXSUM` send their per-file item lists as FX/1 request
  bodies; `TXFER`/`SYNC` and the `STATUS` list use framed response bodies. A
  request body is always read in full before any response byte is written,
  which is what keeps the exchange from deadlocking against itself.
- PROBE advertises `target-request-bytes` (8 MiB), `max-request-bytes`
  (64 MiB), and `max-sync-request-bytes` (configured; 1 GiB default). These
  limit decoded request metadata, independently of file-content window/batch
  work budgets and ordinary 4 MiB transport frames. Clients use those defaults
  without a probe and split SEND/ACK and CLI checksum batches accordingly.
- SEND/ACK/CXSUM verify a bounded decoded body, then parse and validate once
  into compact ordered records. The body is released before records are applied;
  temporary per-item maps are not retained. Record storage is additional to the
  payload budget, with no independent item-count cap. ACK validation precedes
  application within each request; separate requests are not atomic.
- Per-frame wire and logical caps are unconditional, cumulative checks avoid
  integer overflow, and zstd decoder window/memory limits bound internal
  allocations. Premature frame EOF is an error, never successful completion.
  Payload limits exclude additional frame and decoder working buffers.
- Paths/blobs are quoted or length-prefixed (`<len>:<bytes>`), and may not
  contain `\n` or `\r` — readers split on `\n` before consulting the length
  prefix, so encoders reject line breaks rather than emit an ambiguous stream.
- Optional first-line `AUTH`: `AUTH key noise-v1` discovers the server's age key
  (the bare legacy `AUTH key` gets an upgrade message);
  `AUTH noise-v1 <token|age> <cipher> <tag>` starts a Noise `IK` (age) or
  `IKpsk0` (token) handshake, so the server proves its key and the client its
  own key, and token mode also proves the token. The client's first record is
  `FINISH`, and nothing is dispatched before it verifies. After that, each
  command and response is one Noise message ending in an authenticated `END`
  record, under one pair of cipher states for the connection's life. Every
  server accepts AUTH; `RequireAuth` rejects plaintext, and allowlisted tokens
  (`AllowedAuthTokens`) or client recipients (`AllowedClientRecipients`)
  restrict who may authenticate.
- Request and response completion is checked through the outermost parser
  buffer: a request must reach its `END` before it changes state
  (`completeRequest`), and a response before its connection is recycled
  (`finishResponse`).
- Connections are normally single-command. `PROBE keep-alive=auto` can grant
  `keep-alive-ms`; the client then pools sessions, heartbeats at one quarter of
  the window, checks pooled connections before reuse, and evicts dead ones.
  Server idle timeout defaults to 60s (`0` disables keep-alive); every
  command and request read, plaintext or authenticated, waits at most that
  long (60s when disabled) for the peer's next bytes, from accept or
  `FINISH`, so a client keeps idle connections only as heartbeated sessions.
  Heartbeats do not count toward `--exit-after` activity. Client and server
  sockets set `TCP_USER_TIMEOUT` to `ftcp.DeadPeerTimeout` (30s), so a peer
  that is dead or stops reading that long fails the work on its connection,
  to be retried.

### Server and state

`ftcp.Serve` dispatches parsed requests to handlers shaped like
`(ctx, Request, io.Writer, Deps)`. `Deps` embeds `store.Interface` and adds the
concerns that are not the store's business (`Root`,
`EnqueueCacheRestoreBatch`, and `WalkTree`, the TXFER and SYNC walk);
`runtimeDeps` embeds the store, so store methods are promoted rather than
forwarded. Build it with
`NewRuntimeDeps(st, WithRoot(...), WithPool(...))` — `WithWalker` replaces the
filesystem walk for benchmarks — and the store is a required
argument because there is no process-wide fallback. `Serve` creates and closes
one when `ServerOptions.Deps` is nil, exactly as it does the restore pool.
`ServerOptions.Events` (also handed to that store via `store.WithEvents`)
turns on the event timeline: the store emits `transfer_start`/`transfer_done`
and keeps each transfer's requested path; the server emits connection,
command, file, window, and ACK events. A nil sink costs one nil check.

- `TXFER` emits a directory or single-file manifest, then `ClipTransfer` seals
  the file count.
- `SEND` reads its item list from the framed request body, marks every item
  Running, validates files through `Deps`, streams adaptively compressed FX/1
  windows through a 64 KiB response buffer (sendfile for frames of at least
  1 MiB), and records the window hashes for ACK checks before its OK or ERR
  line.
  `ACK` and `CXSUM` read the same bounded body shape through the shared
  iterator.
- `STATUS <tid>` returns one JSON status; bare `STATUS` returns a framed body of
  one JSON object per line. Completed transfers remain listed until TTL expiry,
  which counts from the transfer's last forward progress.
- FM/1 front-codes paths/mtimes. FX/1 frames carry file ID, codec, offsets,
  sizes, and checksum; zstd/lz4 decoders are pooled.
- `CompressionPolicy` selects zstd, lz4, or identity per frame to maximize
  logical throughput, using bounded background lz4/zstd samples and observed
  frame costs. Upward comparisons stay in the background; bounded checks on
  real frames let measured throughput select a cheaper codec. Its sampled
  controller (`DecideSampled`) is the only entry point, with steady, check,
  and validate phases; the policy sim drives it as SEND does.

`Store` is a `sync.Map` of transfers with **no process-wide instance**:
whoever runs a server owns one and closes it. Each transfer has an RWMutex
over its state and separate mutexes for window hashes and for the map of
multi-window files' adaptive compression chains (`policy.FileChain`). SEND
resolves its windows' chains in one `FileCompressionChains` call per
request: a window takes its file's chain only when another window precedes
or follows it, and creates it only when another follows. Its decided frames
then share the chain with the file's other windows through a hold that
never blocks (`TryHold`), without the store's locks; a check has at
most `policy.MaxCheckFrames` frames in its candidate codec in flight,
claimed from the chain (`ClaimCheckFrame`) and returned when the check
missed them. SEND applies its
window hashes and its delivery-rate summary (`RecordTransferWindows`) under
one lock acquisition per request; the summary becomes the completion log's
`txfer-rate` line. A chain is dropped when its file is Done or Missing, and
when the transfer is deleted or reaped. Per-file state is
`Started -> Running -> Done` (or `Missing` for 404, which a later ACK of its
bytes revives, since an `ENOENT` can be transient), and `StateCounts` keeps
per-state totals current so status needs no scan.
- **Hot paths are O(1) per file.** Per-request and per-file code uses
  `GetTransferSummary` (scalars only), never `GetTransfer`, which copies every
  per-file slice.
- **Take the transfer lock once per request, not once per file.** Every
  connection of a transfer shares its lock, so per-file acquisitions
  serialize the whole copy. SEND marks its items Running and its directories
  Done (`SetTransferFilesState`) and records their window hashes
  (`SetTransferFileWindowHashes`) in one call each, and ACK applies a whole
  request under one lock.
- **No I/O under the transfer lock.** Format log lines under the lock and
  write them after releasing it.

`NewStore` owns a reap
goroutine and **must be closed**. The TTL restarts only on forward progress
(the manifest walk registers new entries or finishes, acknowledged bytes grow,
a file is counted, a file state advances), never on reads or repeated
requests. It does not refresh during a single SEND window or post-completion
CXSUM verification. Expiry happens only in that goroutine, not lazily during
reads; `WithTTL` shortens the window so tests can reach it.
`store.Interface` is the consumer contract — methods on `*Store` outside it
have no production caller and exist for the store's own tests or benchmarks.

### Client

`Client` is a config struct, not an interface. Principal mappings:

| Method                                     | FTCP operation                       |
|--------------------------------------------|--------------------------------------|
| `GetManifest`                              | `TXFER`                              |
| `GetFiles` / `AcknowledgeFileProgress`     | `SEND` / `ACK`                       |
| `GetStatus` / `ListStatuses`               | `STATUS <tid>` / `STATUS`            |
| `GetChecksum`, `ProbeLink`, `SyncManifest` | `CXSUM`, `PROBE`, `SYNC`             |
| `StartFromManifest`                        | batched `SEND` + `ACK` orchestration |
| `Close`, `MetricSnapshot`                  | pool release, metrics snapshot       |

`VisitChecksumBatches` builds one bounded request at a time and owns each
response reader until its synchronous consumer returns. Direct `GetChecksum`
remains a single request. Encoded request bodies carry their captured maximum;
SEND checks that budget before acquiring a connection.

`client_auth.go` resolves credentials once per client (`resolveTCPAuthState`),
discovers the server key once, and authenticates each dial
(`dialAndAuthWithState`): token candidates in order with the last success
first, `ERR BUSY` retried with backoff, at most 16 handshakes in flight. The
session belongs to the connection (`noiseConn`). Without an identity the
client generates one in-memory key pair. `WithContextDialer` supplies custom
connections. `client_pool.go`
keeps two TCP pools that never share connections, one for SEND/CXSUM and one
for ACK/STATUS/TXFER/SYNC. With keep-alive, both open the concurrency
(`WithConcurrency`, else the probe's suggestion) up front; without it they
dial on demand. They lend the most recently used idle connection,
and once per heartbeat interval scale down to peak use plus a quarter. Only the
control pool grows past its size; a full data pool makes callers wait. Refills
restore a pool only to the size it last scaled to, and the data pool's
open-connection slots cap it at its size. `StartFromManifest` gives a transfer
at most one SEND slot per data connection and splits batches and large files
only into free slots, so its SENDs never wait for a connection. `tx recv copy`
shares one client across its phases. Dials made because a pool had no idle
connection increment `SyncConnectionCount`; without keep-alive, connections are
single-use, and every request's dial increments it. Add counters in `internal/metrics`; exported `tx.ClientMetrics`
aliases the snapshot type. `tx.ClientMetricCounters` is the shared counter set
for `WithClientMetrics`. `tx.NewClientEventSink` and `tx.ClientEvent` make
`WithEventSink` usable outside this module for the client event timeline
(connections, requests, files, windows, ACKs, retries). `TransferStatus`
mirrors STATUS JSON.

### CLI

- `tx send tree [--listen addr] [CHROOT]` starts the server. Listen defaults to
  `127.0.0.1:3453`; chroot defaults to cwd.
- `tx recv copy REMOTE_SRC DST` downloads directories with probe, manifest,
  parallel SEND/ACK, optional verification, and resumable `.tx/` state.
- `tx recv get REMOTE_SRC DST` downloads one file without probe or `.tx/` state.
- Remote sources use `tx://[host:port]/abs/path`; omitted host uses the default.
  `file://`, absolute, and relative local sources use daemonless
  `copy_file_range`: no `.tx/`, fast mode only. New directory destinations are
  staged then renamed; existing ones receive an in-place delta. Additions
  proceed automatically; overwrite/removal prompts unless `-y`.
- `tx recv status [REMOTE_HOST] [LOCAL_DST]` reads the local server manifest and
  combines server/client progress. `--tid` is server-only; `--all` lists active
  transfers. Host and destination have the defaults above and cwd respectively.
- `--stats PATH` (send tree, recv copy, recv get) writes machine-readable
  statistics, and `-f events` writes every event as JSON lines; tx-bench
  drives both. SIGTERM stops `tx send tree` cleanly, flushing them.

### Test-specific guidance

- FTCP handler tests pass a fake `Request`, `bytes.Buffer`, and shared
  `mockDeps`. Use `realDeps` whenever asserting store state (including ACK hash
  validation or server-loop behavior), not merely recorded calls.
- CLI end-to-end tests run `RunCLI` against a minimal in-process
  `net.Listener` FTCP server; extend that pattern for complete flows.
- tx-bench integration tests in `internal/bench/harness` build `tx` once in
  `TestMain` and run `local` against tiny generated datasets (rand only, so
  nothing downloads Silesia).
- `acceptance_test.go` in the same package forks the real `tx-bench` binaries
  on a `BENCH_SIZE` dataset (default 5GiB, about 2.5x that in free disk). It
  is skipped unless `TX_BENCH_ACCEPTANCE_SIZE` is set and runs in its own CI
  job.
- Benchmarks cover AEAD, codec pools, manifest prefix encoding, store
  operations, and an in-memory client-server copy under `internal/bench`.
  That copy also backs `TestTransferCostRatio` (`make bench-throughput`, its
  own CI job), which is skipped unless `TX_BENCH_THROUGHPUT_SIZE` is set.
  `BenchmarkSyncInMemory` (`internal/cmd/filexfercli`) syncs generated nested
  trees, with both walks waiting a drive's read latency; the suite runs it
  as the `sync` case.
  Benchmarks that must reach unexported functions — request splitting and
  body parsing — live in their own package instead, and every package
  carrying benchmarks is listed in the Makefile's `bench` target, which is
  the single registry.
