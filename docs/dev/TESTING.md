# Testing

Detail behind the testing rules in [AGENTS.md](../../AGENTS.md): the fuzz
tiers, fault-injection properties, and the test harnesses of each area.

## Fuzz tiers

Register every fuzz test in the Makefile, in `fuzz-short`, a `fuzz-long-*`
suite, or `pbt-faults`. Verify its package path and confirm `go test -fuzz=X`
reports a real `execs:` count; unmatched targets exit successfully without
fuzzing.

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

## Harnesses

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
  as the `sync` case. `BenchmarkCopyVerify` runs whole copies of such a
  tree at `--verify` none, meta, and full, with the same simulated walks.
  Benchmarks that must reach unexported functions — request splitting and
  body parsing — live in their own package instead, and every package
  carrying benchmarks is listed in the Makefile's `bench` target, which is
  the single registry.
