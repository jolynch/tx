# tx performance history

Latest: [6dfb3fc](https://github.com/jolynch/tx/commit/6dfb3fcee085213e294a65c8ea89e644b7dc96f7) (2026-12-05).

One point per `main` merge: the median, with repeats as dots and min–max whiskers. Red and green lines mark sustained shifts. A dotted line means the machine changed. A changed benchmark starts a new series, so only its current definition is plotted.

## Shifts

| Commits | Worse | Better |
|---|---|---|
| [87a9f71…f3f1606](https://github.com/jolynch/tx/compare/87a9f71fa7e5262189a30476d4db6d16462303c2...f3f160638db28ec7e88569d12c83d7412e345b75) | +11% [SyncInMemory/delta/drive=gp3](#sync) peak-heap-B |  |
| [8dee167…87a9f71](https://github.com/jolynch/tx/compare/8dee16719feefed3255048334616e4fe9661a22d...87a9f71fa7e5262189a30476d4db6d16462303c2) | +361% [SyncInMemory/delta/drive=warm](#sync) client-walk-ns/op | -97% [SyncInMemory/delta/drive=gp3](#sync) excess-ns/op<br>-77% [SyncInMemory/delta/drive=i4i](#sync) excess-ns/op<br>-67% [SyncInMemory/small/drive=i4i](#sync) excess-ns/op<br>+4 more |
| [89c702a…fb9e1c0](https://github.com/jolynch/tx/compare/89c702ad1e5fe26163625d58a2a057331255aa52...fb9e1c0eecf516f76a44bfa60568ba613fec7f0b) | +5% [none/4cpu/4KiB](#transfer) core-s/GiB |  |
| [2efad04…65f8b71](https://github.com/jolynch/tx/compare/2efad04fae5f6be4fadca355bb48605721f4c803...65f8b71d500fcab8834dbf35c2fd1ddf36a851db) |  | +106% [Small files](#end-to-end-copy-suites-throughput) MiB/s |
| [ebbd9ce…2efad04](https://github.com/jolynch/tx/compare/ebbd9ce9372d365b6d27f6ba30dfb9a428d9fa67...2efad04fae5f6be4fadca355bb48605721f4c803) | +65% [Mixed files](#end-to-end-copy-suites-copy-and-verification-times) verify time | -50% [Small files](#end-to-end-copy-suites-copy-and-verification-times) copy time |
| [e950e02…f3baa70](https://github.com/jolynch/tx/compare/e950e02191b33e21aea343138a4e22df4c6ceb0a...f3baa709d02e5dd64216f71138fd674a87df2375) |  | +141% [AppendCompressedFrame/zstd/auto](#ciphers-and-codecs) MiB/s<br>-81% [AppendCompressedFrame/zstd/auto](#ciphers-and-codecs) allocs/op<br>+81% [TransferInMemoryCompressedFew/zstd](#compressed-transfer) MiB/s<br>+1 more |
| [b85f279…e950e02](https://github.com/jolynch/tx/compare/b85f279acae5f7268e10a2eb3a08603afee646c7...e950e02191b33e21aea343138a4e22df4c6ceb0a) |  | +45% [WrapDecompressedReader/zstd](#ciphers-and-codecs) MiB/s<br>+17% [TransferInMemoryCompressed/zstd/1MiB](#compressed-transfer) MiB/s<br>+16% [TransferInMemoryCompressed/zstd/16MiB](#compressed-transfer) MiB/s<br>+3 more |
| [aeb3456…e41b895](https://github.com/jolynch/tx/compare/aeb3456be5c1c8744cfee8437b6a7e18c0650d73...e41b89511b79e11f6e37f787f1bd0a2a8983b4c5) | +5% [ServePlaintextACKBody](#control-path) B/op |  |
| [1dc72fa…aeb3456](https://github.com/jolynch/tx/compare/1dc72fa086e85cdfe39c6359bd1ce4463800e7db...aeb3456be5c1c8744cfee8437b6a7e18c0650d73) |  | +297% [WrapDecompressedReader/lz4](#ciphers-and-codecs) MiB/s<br>-33% [WrapDecompressedReader/lz4](#ciphers-and-codecs) allocs/op |

## End-to-End Copy Suites

Median and range across measured copies.

| Workload | Throughput (MiB/s) | Copy time | Verification time | Most-used codec by frame count |
| --- | --- | --- | --- | --- |
| Compressible files | 59.7 (56.2–69.7) | 206 s (176–219) | 0.454 s (0.4–0.563) | none (71.0%) |
| Large files | 2,974 (2,943–3,008) | 13.8 s (13.6–13.9) | 6.81 s (6.76–6.81) | none (100.0%) |
| Mixed files | 1,509 (1,440–2,296) | 21.7 s (14.3–22.8) | 9.76 s (5.98–9.94) | none (100.0%) |
| Small files | 710 (709–713) | 2.88 s (2.87–2.89) | 0.579 s (0.555–0.585) | none (100.0%) |

## End-to-End Copy Suites, throughput

![End-to-End Copy Suites, throughput](ssd-throughput.png)

<details><summary>Commands</summary>

~~~bash
git checkout 6dfb3fcee085213e294a65c8ea89e644b7dc96f7
GOFLAGS= GOWORK=off go build -o ./tx ./cmd/tx
GOFLAGS= GOWORK=off go build -o ./tx-bench ./cmd/tx-bench
DATA=/path/on/the/drive/under/test  # remove the -dst trees between runs

# ssd-compressible: Compressible files
./tx-bench prep --size 12GiB --mix silesia=100%@128MiB..1GiB --seed 1 --check "$DATA/ssd-compressible-src"
./tx-bench local --tx ./tx --auth off --cache-warm 0% --require-cold-cache 10% --expect 97fe88a9a8b1a364 --oracle full -w 0 -n 3 --send-arg=--bwlimit --send-arg=50MiB "$DATA/ssd-compressible-src" "$DATA/ssd-compressible-dst"

# ssd-large: Large files
./tx-bench prep --size 40GiB --mix rand=100%@2GiB --seed 1 --check "$DATA/ssd-large-src"
./tx-bench local --tx ./tx --auth off --cache-warm 0% --require-cold-cache 10% --expect 1a2eca0ea833af19 --oracle full -w 0 -n 3 "$DATA/ssd-large-src" "$DATA/ssd-large-dst"

# ssd-mixed: Mixed files
./tx-bench prep --size 32GiB --mix rand=25%@4KiB..256KiB,rand=25%@1GiB,silesia=50%@128MiB..1GiB --seed 1 --check "$DATA/ssd-mixed-src"
./tx-bench local --tx ./tx --auth off --cache-warm 0% --require-cold-cache 10% --expect 641292361748a31d --oracle full -w 0 -n 3 "$DATA/ssd-mixed-src" "$DATA/ssd-mixed-dst"

# ssd-small: Small files
./tx-bench prep --size 2GiB --mix rand=100%@16KiB --seed 1 --check "$DATA/ssd-small-src"
./tx-bench local --tx ./tx --auth off --cache-warm 0% --require-cold-cache 10% --expect 44c4cc0c5b8e9dc2 --oracle full -w 0 -n 3 "$DATA/ssd-small-src" "$DATA/ssd-small-dst"
~~~

</details>

## End-to-End Copy Suites, copy and verification times

![End-to-End Copy Suites, copy and verification times](ssd-timings.png)

Same commands as [End-to-End Copy Suites, throughput](#end-to-end-copy-suites-throughput).

## Transfer

![Transfer](transfer-throughput.png)
![Transfer](transfer-cpu.png)
![Transfer](transfer-ratio.png)

<details><summary>Commands</summary>

~~~bash
git checkout 6dfb3fcee085213e294a65c8ea89e644b7dc96f7

# transfer
TX_BENCH_THROUGHPUT_MIN_WALL=5s make bench-throughput THROUGHPUT_SIZE=256MiB THROUGHPUT_CPUS=4,16 THROUGHPUT_ENCRYPT=none,aes,chacha20
~~~

</details>

## Ciphers and codecs

![Ciphers and codecs](codecs.png)

<details><summary>Commands</summary>

~~~bash
git checkout 6dfb3fcee085213e294a65c8ea89e644b7dc96f7

# cipher
go test '-run=^$' -cpu=8 -benchmem -benchtime=1s -count=3 '-bench=^Benchmark(Encrypt|Decrypt)Throughput$/^1MiB$/^(aesgcm|chacha20poly1305)$' ./internal/aead

# codec
go test '-run=^$' -cpu=8 -benchmem -benchtime=1s -count=3 '-bench=^BenchmarkWrapDecompressedReader$/^(zstd|lz4)$' ./internal/bench

# frame-codec
go test '-run=^$' -cpu=8 -benchmem -benchtime=1s -count=3 '-bench=^BenchmarkAppendCompressedFrame$/^(lz4|zstd)$/^(c1|auto)$' ./internal/bench
~~~

</details>

## Control path

![Control path](control-path.png)

<details><summary>Commands</summary>

~~~bash
git checkout 6dfb3fcee085213e294a65c8ea89e644b7dc96f7

# ack
go test '-run=^$' -cpu=8 -benchmem -benchtime=1s -count=3 '-bench=^BenchmarkServePlaintextACKBody$' ./internal/filexfer/ftcp

# ack-store
go test '-run=^$' -cpu=8 -benchmem -benchtime=1s -count=3 '-bench=^BenchmarkTransferStoreAckBatch$' ./internal/bench

# request
go test '-run=^$' -cpu=8 -benchmem -benchtime=1s -count=3 '-bench=^BenchmarkRequestRecords$/^(short-paths|long-paths)$' ./internal/filexfer/ftcp

# split
go test '-run=^$' -cpu=8 -benchmem -benchtime=1s -count=3 '-bench=^BenchmarkSplitEncodedRequests$/^(short-paths|long-paths)$' .
~~~

</details>

## Handshake

![Handshake](handshake.png)

<details><summary>Commands</summary>

~~~bash
git checkout 6dfb3fcee085213e294a65c8ea89e644b7dc96f7

# handshake
go test '-run=^$' -cpu=8 -benchmem -benchtime=1s -count=3 '-bench=^BenchmarkHandshake$/^(token|age)$/^(aes|chacha20)$' ./internal/aead
~~~

</details>

## Sender frames

![Sender frames](sender-frames.png)

<details><summary>Commands</summary>

~~~bash
git checkout 6dfb3fcee085213e294a65c8ea89e644b7dc96f7

# frames
go test '-run=^$' -cpu=8 -benchmem -benchtime=1s -count=3 '-bench=^BenchmarkSendFramePayload$/^(zerocopy|buffered)$/^(4KiB|1MiB)$' ./internal/filexfer/ftcp
~~~

</details>

## Sync

![Sync](sync.png)

<details><summary>Commands</summary>

~~~bash
git checkout 6dfb3fcee085213e294a65c8ea89e644b7dc96f7

# sync
TX_BENCH_SYNC_FILES=524288 go test '-run=^$' -cpu=8 -benchmem -benchtime=1s -count=3 '-bench=^BenchmarkSyncInMemory$' -timeout=25m0s ./internal/cmd/filexfercli
~~~

</details>

## Compressed transfer

![Compressed transfer](transfer-compressed.png)

Commands for transfer-compressed were not recorded; see [Reproduce the workloads](#reproduce-the-workloads).

## Verification

![Verification](verification.png)

<details><summary>Commands</summary>

~~~bash
git checkout 6dfb3fcee085213e294a65c8ea89e644b7dc96f7

# verify
TX_VERIFY_BYTES=268435456 TX_VERIFY_CONCURRENCY=4 TX_VERIFY_IO_DEPTH=4 TX_VERIFY_IO_LATENCY='' go test '-run=^$' -cpu=8 -benchmem -benchtime=1s -count=3 '-bench=^BenchmarkVerifyInMemory$/^(4KiB|1MiB|16MiB)$/^cpus=8$/^c=4$' ./internal/cmd/filexfercli
~~~

</details>

## Reproduce the workloads

Print the commands from the measured checkout.

~~~bash
git checkout 6dfb3fcee085213e294a65c8ea89e644b7dc96f7
make bench-suite-commands BENCH_SUITE=full
~~~

<details><summary>How shifts are detected</summary>

Flagged when the 8 measured commits before and after don't overlap and their medians differ by at least 5% and 4× the median absolute deviation. Needs three commits after; never spans a dotted line.

</details>

