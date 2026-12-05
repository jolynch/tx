# tx — Agent Guide

Working rules and a short architecture summary. `CLAUDE.md` points here.
Open the detailed references only when a task needs them.

## Documentation map

Start at the [docs index](docs/README.md). Most used:

- [Code map](docs/dev/CODE.md): package ownership, hot-path buffer pools,
  and the server, store, client, and CLI internals.
- [Testing](docs/dev/TESTING.md): fuzz tiers, `pbt-faults`, and the test
  harnesses of each area.
- [Architecture](docs/arch/OVERVIEW.md): concurrency, pooling, compression,
  verification, and durability; also [transfer modes](docs/arch/TRANSFER.md),
  [verification](docs/arch/VERIFICATION.md), [faults](docs/arch/FAULTS.md),
  and [cloud limits](docs/arch/CLOUD.md).
- [FTCP protocol](docs/ftcp/OVERVIEW.md), [auth](docs/ftcp/AUTH.md),
  [FM/1 manifests](docs/ftcp/MANIFEST.md), and
  [FX/1 frames](docs/ftcp/FRAMING.md).
- [CLI reference](docs/pub/CLI.md), [tx-bench](docs/bench/OVERVIEW.md), and
  [ideas](docs/IDEAS.md).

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
- **Register every fuzz test in the Makefile**, in `fuzz-short`, a
  `fuzz-long-*` suite, or `pbt-faults`, and confirm `go test -fuzz=X`
  reports a real `execs:` count. Classify it by probing for 10s, not by
  guessing; [Testing](docs/dev/TESTING.md) has the tiers and the rules for
  fault-injection properties. Never narrow a fuzz test to fit a faster
  tier.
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
  Hold fixed-size buffers in a long-lived struct or reuse an existing pool,
  `internal/bufpool` first; the [code map](docs/dev/CODE.md#hot-path-buffers)
  lists the pools. Watch for closures, method values, and interface
  conversions that escape to the heap, and lock in a zero-allocation path
  with a test or `b.ReportAllocs()`.
- Prefer option structs or functional options to long positional argument
  lists, especially repeated types.
- Keep unrelated constants out of `iota` blocks to avoid shifting values.
- Keep source files below ~1000 lines; split by responsibility.
- Mirror every CLI flag change in the [CLI reference](docs/pub/CLI.md).
- Update the [code map](docs/dev/CODE.md) and the summary below when layout,
  protocol, or package ownership changes.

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

### Commands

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

See the [code map](docs/dev/CODE.md) for each package's detail.

- Root package: public `tx.Client` (a config struct), TCP transport, auth,
  and two connection pools that never share connections: data
  (SEND/CXSUM) and control (ACK/STATUS/TXFER/SYNC).
- `cmd/tx`, `cmd/tx-bench`: binaries. `internal/cmd/filexfercli`: recv-side
  copy/get/status, resume/sync, and daemonless local copies.
- `internal/filexfer/ftcp`: server, parser, and handlers behind the `Deps`
  boundary. `encoding`: FM/1 manifests, FX/1 frames, and codecs. `store`:
  transfer state and TTL reaping, consumed through `store.Interface`.
  `policy`, `limit`: adaptive compression and rate limiting.
- `internal/faults`, `internal/sysio`, `internal/memxfer`: fault injection,
  the gated data-path syscalls, and in-process transfers for fault tests.
- `internal/aead`: the Noise handshake and the allocation-free record layer.
- `internal/bench`: microbenchmarks; `dataset`, `harness`, `report` serve
  tx-bench.

FTCP is a line protocol: `VERB args...\r\n`, an optional framed body, then
`OK` or `ERR <code> <msg>`. A transfer runs
`PROBE -> TXFER -> SEND -> ACK -> STATUS`. Invariants that every change must
keep:

- **Any body that grows with the transfer is framed**, and a request body is
  read in full before any response byte is written.
- Paths and blobs never contain `\n` or `\r`; encoders reject them.
- A request changes state only after it reaches its `END`.
- **No process-wide store.** Whoever runs a server owns its `Store` and
  closes it; `NewStore` starts a reap goroutine.
- **Hot paths are O(1) per file**: use `GetTransferSummary`, never
  `GetTransfer`, in per-request and per-file code.
- **Take the transfer lock once per request, not once per file**, and do
  no I/O under it.
- Handler tests use the shared `mockDeps`, or `realDeps` when asserting store
  state.
