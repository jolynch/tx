# FTCP Protocol

This document defines the TCP file-transfer command protocol implemented by tx.

The [FTCP authentication specification](AUTH.md) is the authoritative wire
reference for `AUTH`: server key discovery, the Noise handshake, `FINISH`, and
the encrypted record layer. This document summarizes it under [AUTH](#auth).

## Transport

- Listener: `tx send tree --listen` (default `127.0.0.1:3453`)
- By default one connection serves one command (optionally preceded by
  `AUTH`) and the server closes after completion (or on error)
- A `PROBE` carrying `keep-alive=auto` upgrades its connection to a kept-alive
  session that serves multiple commands (see [Keep-Alive](#keep-alive))

## Line Protocol

All commands are single lines terminated by `\r\n`.

- Request line: `<VERB> <args...>\r\n`
- Optional command-specific payload bytes (depends on command semantics)
- Response status line:
  - `OK\r\n`
  - `OK <message>\r\n`
  - `ERR <code> <message>\r\n`

For `TXFER`, `SEND`, and `CXSUM`, the payload interval is a streaming body
(`FM/1` for `TXFER`, `FX/1` for `SEND`/`CXSUM`) between the request line and
the terminal response status line. `PROBE` also has a request payload and
response payload body.

## Request and Response Bodies

**Any body that grows with the size of the transfer is framed.** A command line
carries headers only — a verb, at most one path, and a few short options — so
its length never depends on how many files a request covers.

Framed bodies are FX/1 + FXT/1 streams carrying `file_id=0`, the same wire
grammar as the TXFER response (see [FRAMING.md](./FRAMING.md)). They are
self-delimiting via the terminal `next=0` frame, carry per-chunk and cumulative
integrity hashes, and compress per frame.

| Verb            | Request body            | Response body              |
|-----------------|-------------------------|----------------------------|
| `TXFER`         | —                       | framed `FM/1`              |
| `SYNC`          | framed prior `FM/1`     | framed `FM/1` + `RM` lines |
| `SEND`          | framed item list        | `FX/1` file frames         |
| `ACK`           | framed item list        | —                          |
| `CXSUM`         | framed item list        | `FX/1` checksum frames     |
| `STATUS` (list) | —                       | framed JSON lines          |
| `STATUS <tid>`  | —                       | one `OK <json>` line       |
| `PROBE`         | `probe-bytes` raw bytes | `probe-bytes` raw bytes    |
| `AUTH`          | —                       | —                          |

A request body is always read in full before the server writes any response
byte. This keeps the exchange strictly request-then-response: a server that
answered items as it read them would be writing while the client was still
writing, and once both socket buffers filled neither side could progress.

### Size limits

Request size and transfer work size are separate budgets:

- **Request bytes** count decoded SEND/ACK/CXSUM body metadata (paths, IDs,
  ranges, and options), including line terminators. `TargetRequestBytes` is a
  soft 8 MiB client batching target; `MaxRequestBytes` is a hard 64 MiB server
  limit. These bound the payload retained while validating one request.
- **Window/batch work bytes** count file contents scheduled for transfer.
  Existing probe-derived tuning and client overrides still apply. A SEND batch
  ends at its work budget or request target, whichever comes first. Empty files
  consume request bytes even though they contribute no file-data work.
- **Frame bytes** describe transport chunks, normally 4 MiB before compression.
  One request or work batch can span multiple frames.

| Limit                 | Value                                    | Scope                                 |
|-----------------------|------------------------------------------|---------------------------------------|
| Command line          | 64 KiB                                   | Headers only.                         |
| Item line in a body   | 8 KiB                                    | One path plus options.                |
| Frame wire payload    | socket receive limit clamped to 8–64 MiB | One compressed frame.                 |
| Frame logical size    | socket receive limit clamped to 8–64 MiB | One decoded frame.                    |
| SEND/ACK/CXSUM body   | 64 MiB decoded                           | Whole request, including blank lines. |
| Response body, client | 1 GiB decoded                            | Whole manifest or STATUS response.    |
| SYNC prior manifest   | 1 GiB decoded by default                 | `ServerOptions.MaxSyncBodyBytes`.     |
| PROBE payload         | 32 MiB                                   | Client-chosen, length-declared.       |

There is no separate item-count limit. The server verifies the complete framed
body, counts nonblank lines to size record storage, then parses and validates
each entry once. It retains compact ordered records, discards temporary maps,
and releases the decoded body before processing those records. ACK records
retain file IDs, acknowledgment progress, and, until the store checks them in
one pass, each item's path and hash token.

Record storage can exceed the encoded payload size, especially for many short
entries. Body and records coexist during validation; frame and decoder working
buffers are additional memory. The payload limit is not a total heap limit.
Buffers up to 64 MiB are supported, but only capacities up to 32 MiB are retained
in the reusable buffer pool.

The client splits file SEND, directory metadata SEND, and ACK requests at the
advertised request target, allowing the final complete item to cross the soft
target but never the hard maximum. CLI checksum batches use the same budget;
a direct `GetChecksum` call remains one request and fails locally if oversized. `VisitChecksumBatches`
encodes and sends each bounded request once. Its callback consumes the supplied
response synchronously; the client closes the reader afterward and stops on the
first request or callback error. Successful earlier batches remain complete.
`ChecksumBatchOptions` can tighten the target and set a per-request timeout;
zero values use the advertised target and parent-context deadline. Each call
captures one limit snapshot, which stays attached to its encoded request bodies.
A single SEND may request hundreds of MiB of file contents while its request body
occupies only a few hundred bytes.

SYNC remains one operation. The server starts walking the tree when the command
line arrives and indexes the prior manifest while the walk runs. Walked entries
wait in a buffer until the request ends: at its authenticated END, or at the
body's terminal frame for a plaintext request. The buffer accounts up to 128
MiB, about 1.4M entries in a compact form, and a full buffer pauses the walk.
Only then does the server create the transfer and stream the response, comparing
each entry against the index. Once the request ends, the buffer shrinks to 1
MiB. At most four SYNC walks per server hold more than that at once, from before
their requests end until the response has emitted every entry above it; another
SYNC walks after its request ends. So beyond those four, a client that stops
reading the response pins about 2 MiB of walk entries, plus at most one entry
larger than that, apart from the prior manifest's index and the response
writer's buffer. Its separately advertised limit lets a client refuse a prior
manifest it holds in memory before transmitting it; a client that streams its
prior manifest from a walk counts the bytes as it sends and abandons the request
at the limit. A streamed body also waits on the client's walk, so a pause in
that walk longer than the server's idle timeout (60s by default) fails the
request.

CLI checksum verification also retains its local 3 MiB soft latency target and
1024-sample batch cap; advertised request limits may tighten these. Fresh
verification clients use a discovery-only PROBE to learn the limits.

Oversized request bodies produce `ERR BAD_REQUEST <reason>` and close the
connection. Clients check advertised limits before sending to avoid encountering
this while still writing a request.

**A frame header's declared sizes are bounded before they are used.** `wsize`
and `size` are attacker-controlled and bound buffer growth, so both are
checked against the per-frame caps above before the payload is read and before
it is decompressed — never by decoding first and comparing afterwards. The
per-frame bounds are unconditional: a reader that asks for no cumulative cap
still gets them, because the reader that forgets is the one that needs them.

Cumulative checks subtract rather than add (`size > cap - offset`) so that a
declared size near `int64` maximum cannot overflow the comparison and wrap into
appearing under the cap.

Per-frame caps are the kernel's socket receive limit
(`/proc/sys/net/core/rmem_max`) clamped into [8 MiB, 64 MiB]. **Host tuning may
only make the bound tighter.** A socket buffer is a throughput setting; this
ceiling bounds how much memory one peer can make the process commit, so a box
configured for a high bandwidth-delay product does not thereby grant a peer a
larger allocation. The 8 MiB floor is required in the other direction: a 4 MiB
chunk of incompressible data encodes to more than 4 MiB, while a common tuned
`rmem_max` is exactly 4 MiB, so clamping purely downward would leave a server
rejecting its own frames.

**A permitted declaration is not a licence to allocate it.** Readers size their
buffers from the bytes that actually arrive, growing through a pooled size
ladder, so a short payload naming the largest permitted size does not allocate
that entire size. Decoder history has its own frame-aligned cap. Bounding the
declaration alone would leave a peer free to drive the
allocator without ever exceeding a limit.

## Connection Flow

```mermaid
sequenceDiagram
    participant Client
    participant Server
    Client->>Server: Connect
    opt Authentication
        Client->>Server: AUTH noise-v1 preface and handshake
        Server-->>Client: Handshake reply
        Client->>Server: FINISH
    end
    loop Each command (one, unless PROBE granted keep-alive)
        Client->>Server: TXFER / SYNC / SEND / ACK / CXSUM / STATUS / PROBE
        Server-->>Client: Response (optional body), then OK or ERR
    end
    Note over Client,Server: Either side closes: the server after one command without keep-alive, or after the idle timeout
```

1. Client connects.
2. Client sends either:
   - a plaintext command line (`TXFER|SYNC|SEND|ACK|CXSUM|STATUS|PROBE`), or
   - an `AUTH noise-v1` preface and handshake, then commands as encrypted
     Noise messages.
3. Server writes the response: plaintext, or one encrypted message ending in
   an authenticated `END` record.
4. Server closes the connection unless PROBE granted keep-alive.

With `--require-auth`, or any allowlist entry (`--require-auth-token[-file]`
or `--require-client-recipient[-file]`), plaintext commands are rejected with
`ERR NOT_AUTHORIZED missing AUTH`.

## Keep-Alive

One TCP connection per command pays a fresh TCP handshake (and a Noise
handshake, when encrypted) per batch and restarts TCP slow-start every time. A client may
instead request connection reuse via PROBE:

- **Request**: any `PROBE` may carry `keep-alive=auto`.
- **Grant**: when keep-alive is enabled server-side, the PROBE response line
  carries `keep-alive-ms=<n>` — the idle window in milliseconds. Old servers
  ignore the request key and old clients ignore the grant token, so the
  exchange is backward compatible in both directions.
- After the grant, the server keeps the connection open after each
  successful command and reads the next command from it. Authenticated
  sessions keep one pair of Noise cipher states for the connection's life;
  each command and each response is one message ending in an authenticated
  `END` record, and pooled commands perform no further key exchange.
- Any handler error still writes `ERR ...` and closes the connection.

Three guardrails keep silently dead connections from lingering:

1. **Client heartbeats**: clients probe every idle kept-alive connection at
   one quarter of the granted window (`keep-alive-ms / 4`) with a minimal
   probe (`PROBE cpu=<n> probe-bytes=0 cts0=<ms> keep-alive=auto`) — a
   zero-payload round trip that both proves the server end is alive and
   takes a fresh latency sample. A failed heartbeat evicts the connection
   from the client's pool, and borrowers additionally peek for a pending
   EOF before reusing a pooled connection.
2. **Server idle reaping**: the server closes a kept-alive connection that
   receives no bytes for the keep-alive window (`--idle-timeout`, default
   60s; `0` disables keep-alive entirely). Every connection, plaintext or
   authenticated, reads under this deadline, 60s when keep-alive is
   disabled, from accept (from `FINISH` when authenticated): it bounds the
   wait for the first command, the time between commands, and the time
   between bytes or records of a request, so a silent peer or one that
   stalls mid-request is cut off. A client therefore keeps an idle
   connection only as a heartbeated keep-alive session; without keep-alive
   it dials per request. Every completed
   command — heartbeats included — extends the connection by a fresh
   window, but heartbeats do not count as activity for `--exit-after`, so a
   lingering idle client cannot block server shutdown.
3. **Unacknowledged data**: client and server sockets set
   `TCP_USER_TIMEOUT` to 30s, so the kernel closes a connection whose sent
   data goes unacknowledged that long, or whose peer keeps its receive
   window closed that long. A dead peer, or one that stops reading for 30s
   (a suspended `tx`, a stalled stdout consumer), then fails the work on the
   connection, which is retried, rather than holding it until a longer
   deadline. A side that is only receiving notices a dead peer through
   keepalive probes, after about 60s.

## Token Encoding

Most args are plain space-delimited tokens.

Path/blob arguments use one of:

- quoted text: `"..."` (supports escapes like `\"` and `\\`)
- length-prefixed bytes: `<len>:<bytes>`

For this line protocol, token bytes cannot span command newlines.
Lengths count bytes and must fit the remaining input. The command and item
line limits bound path tokens independently of filesystem path limits.

## AUTH

`AUTH` is only valid as a connection's first line. Every server answers it;
the server flags decide whether it is required and which credentials it
accepts:

| Server configuration                                                                   | Plaintext clients | AUTH clients                                                                          |
|----------------------------------------------------------------------------------------|-------------------|---------------------------------------------------------------------------------------|
| No flags                                                                               | Accepted          | Age mode with any client key, after proof of its private key                          |
| `--require-auth`                                                                       | Rejected          | Age mode with any client key, after proof of its private key                          |
| Allowlist entries (`--require-auth-token[-file]`, `--require-client-recipient[-file]`) | Rejected          | Token mode with an allowed token, or age mode with an allowed recipient's private key |

The [FTCP authentication specification](./AUTH.md) defines the protocol. In
brief:

- **Discovery:** `AUTH key noise-v1\r\n` on its own connection returns
  `OK <aes|chacha20> <server-age-recipient>\r\n`. The bare legacy `AUTH key`
  gets `ERR UNSUPPORTED_AUTH client predates noise-v1; upgrade tx`.
- **Handshake:** `AUTH noise-v1 <token|age> <aes|chacha20> <credential-tag>\r\n`
  is followed at once by Noise message 1 (`IK`, or `IKpsk0` in token mode).
  The server answers with message 2 or one plaintext `ERR` diagnostic. The
  client's first record is an empty `FINISH`, and the server dispatches
  nothing before it verifies it.
- **Records:** every command and response is then one message of records
  ending in an authenticated `END`, each
  `uint16-BE length || kind || AEAD(payload, ad = length || kind)`.
- **Admission:** at most `MaxUnauthenticatedConns` (default 1024) connections
  may be unauthenticated at once; any more get `ERR BUSY`.

## TXFER

Creates a transfer and streams a manifest.

### Request

`TXFER <path> mode=<fast|gentle> link-mbps=<int> concurrency=<int> [verbose=<0|1|true|false>] [deadline-ms=<int>] [cache-map=none|send] [comp=none|zstd]`

- `<path>` must be quoted or length-prefixed.
- `<path>` is resolved under the server root (`CHROOT`). A path that
  lexically leaves the root via `..` is rejected with
  `ERR UNPROCESSABLE path must be within server root` before anything is
  stat-ed; symlinks inside the root are followed. The resolved path
  must exist and be readable; a file yields a single-file manifest.
- `mode`, `link-mbps`, and `concurrency` are required.
- `link-mbps` must be `>= 0`.
- `concurrency` must be `> 0`.
- `verbose=1|true` turns off front-coding: every entry has `prefix_len` 0.
- `cache-map` selects whether per-file page-cache residency is exchanged.
  `none` (default) sends no hints. `send` asks the server to attach a
  `pc:<hex>` trailing token to each F entry (see [MANIFEST.md](./MANIFEST.md));
  Linux-only on the server, no-op on other platforms. `recv` is **not**
  accepted on TXFER (TXFER has no client-supplied body to carry a map);
  see SYNC for the recv direction. Legacy boolean values (`1`, `true`,
  `0`, `false`) are rejected, as is any value but `none` with `mode=gentle`.
- `comp` selects the per-frame wire compression. Supported values are `none`
  (literal FM/1 bytes per frame) and `zstd` (each frame is an independent
  zstd frame). Default is `zstd`. The framing is unconditional — `comp` only
  affects per-frame compression, not whether framing is present.
- unknown `key=value` options are rejected with `ERR BAD_REQUEST` (unlike
  `SEND` and `PROBE`, which ignore unknown keys).

### Response

The response is **always** a sequence of paired FX/1 + FXT/1 frames carrying
`file_id=0` (a reserved sentinel meaning "the manifest stream"), terminated
by the verb-level `OK\r\n` line. Each `FX/1` header is followed by exactly
`wsize` bytes of payload, then the matching `FXT/1` trailer.

```
FX/1 0 offset=<chunk-start> size=<logical> wsize=<wire> comp=<none|zstd> hash=xxh128:<chunk-content> ts=<ms>\n
<wire bytes>
FXT/1 0 status=ok ts=<ms> [file-hash=xxh128:<full-manifest>] next=<next-offset|0> hash=xxh64:<frame-line>\n
... repeat ...
OK\r\n
```

Per-chunk details:

- `offset` — cumulative logical bytes of FM/1 emitted before this chunk.
- `size` — logical (uncompressed) bytes in this chunk.
- `wsize` — wire bytes following the header newline. For `comp=none`,
  `wsize == size`. For `comp=zstd`, `wsize` is the compressed-frame length.
- `comp` — `none` or `zstd`. Each `zstd` frame is independent and
  self-contained; concatenated wire payloads form a multi-frame zstd
  archive that decodes to the full FM/1.
- `hash` in the header — xxh128 of this chunk's logical bytes.
- `hash` at the end of the trailer — xxh64 of the line (header + payload
  + trailer prefix), for wire/control corruption detection.
- `file-hash` on the trailer — cumulative xxh128 of the entire manifest's
  logical bytes; **present only on the terminal trailer** (the one with
  `next=0`). Clients validate this once at end-of-stream.

Manifest clients validate all three integrity layers: the per-chunk logical
hash, the full frame/control checksum, and the terminal cumulative logical
hash. This is intentionally stricter than SEND file-frame validation because
the manifest is control data for the rest of the transfer.

Chunks are produced by the server on a streaming basis: a frame flushes
when either ~4 MiB of logical bytes have accumulated or ~2 s has passed
since the last frame, whichever comes first. This lets clients display
real-time progress even when walking large directory trees.

The last frame has `next=0`. A manifest is never empty: it always holds the
`FM/1` header and `D0`.

The wire payloads (concatenated, without the FX/1/FXT/1 headers) form a
standalone multi-frame zstd archive when `comp=zstd` — clients may tee
those bytes directly to a `.zst` file on disk while a parallel decoder
parses the manifest in memory. This `RawSink` path is the compressed
persistence path; clients do not need to retain both compressed and decoded
manifest copies in memory.

## SYNC

Resume-aware manifest refresh. The client sends a prior FM/1 manifest as the
request body, and the server returns a fresh FM/1 manifest plus `RM` lines
naming files that existed in the prior manifest but are no longer on disk.
The server retains no state across SYNC calls — all knowledge of the prior
manifest comes from the client-supplied body.

### Request

`SYNC <path> mode=<fast|gentle> link-mbps=<int> concurrency=<int> [deadline-ms=<int>] [comp=none|zstd] [cache-map=none|send|recv]`

- `<path>` must be quoted or length-prefixed.
- `<path>` is resolved under the server root (`CHROOT`). A path that
  lexically leaves the root via `..` is rejected with
  `ERR UNPROCESSABLE path must be within server root` before anything is
  stat-ed; symlinks inside the root are followed. The resolved path
  must be a readable directory.
- `mode`, `link-mbps`, and `concurrency` are required.
- `link-mbps` must be `>= 0`.
- `concurrency` must be `> 0`.
- `comp` selects the per-frame wire compression for the **response** stream.
  Supported values are `none` and `zstd`; default is `zstd`. The request
  body's framing is unconditional, and each request frame is self-describing
  via its `comp=` header — the request body may use any supported codec
  independently of the request-line `comp`.
- `cache-map` controls page-cache residency exchange:
  - `none` (default): no `pc:<hex>` activity.
  - `send`: server attaches a fresh `pc:<hex>` token to each F entry in
    the response, snapshotting the server's current residency. The
    request body's `pc:<hex>` tokens (if any) are ignored.
  - `recv`: the request body's `pc:<hex>` tokens are the snapshot the
    server should converge its page cache to. For each matching F entry
    (path-hash and size both match an entry already on disk) the server
    enqueues a fire-and-forget restore task — `posix_fadvise(DONTNEED)`
    on the whole file followed by `posix_fadvise(WILLNEED)` + a
    synchronous mmap+read for the resident pages in the snapshot. The
    work runs asynchronously on a server-tied worker pool; the response
    is not delayed by it. The response **echoes** the client's
    `pc:<hex>` blob on each matching F entry and falls back to a fresh
    server-side probe for new-on-disk entries. No-op on non-Linux
    platforms.
  - Any value but `none` is rejected with `mode=gentle`.
- unknown `key=value` options are rejected with `ERR BAD_REQUEST`.

### Request body

The request line is followed by an FX/1 + FXT/1 framed stream carrying the
prior FM/1 manifest (`file_id=0`, same framing rules as TXFER's response
described below). The terminal frame (`next=0` with the cumulative
`file-hash`) signals end-of-body — there is no separate terminator.

The body's cumulative logical size is capped (1 GiB by default). Unlike the
item bodies, this one cannot be consumed incrementally: the server must hold
the whole prior manifest indexed before it can compare or emit any walked
entry, so the cap bounds that index. A body past the cap is rejected before
its frames are decompressed.

The server hashes each path in the supplied manifest with xxh3-128 and
indexes the entries by that hash. The actual path strings are discarded;
only `(size, mtime, mode, fileID)` are retained per hash.

### Response

The response is a sequence of paired FX/1 + FXT/1 frames carrying `file_id=0`,
followed by the verb-level `OK\r\n` line. Each frame's logical payload is a
mix of FM/1 lines and `RM <fileID>` lines (one per byte stream — they are
interleaved at line granularity but each line is whole).

```
FX/1 0 offset=<chunk-start> size=<logical> wsize=<wire> comp=<none|zstd> hash=xxh128:<chunk-content> ts=<ms>\n
<wire bytes>
FXT/1 0 status=ok ts=<ms> [file-hash=xxh128:<full-body>] next=<next-offset|0> hash=xxh64:<frame-line>\n
... repeat ...
OK\r\n
```

After decompression and concatenation, the logical body has the structure:

```
FM/1 <txferid> mode=<mode> link-mbps=<n> concurrency=<n> [deadline-ms=<n>]\n
D0 ... <root entry>\n
F1 ... <file entry>\n
...
RM <old-fileID>\n
RM <old-fileID>\n
...
```

The integrity model is identical to TXFER (per-chunk xxh128, per-frame xxh64,
cumulative xxh128 on the terminal trailer). See [TXFER](#txfer) for the
per-chunk details.

The `<fileID>` in `RM` lines refers to the **prior manifest's** file IDs (the
ones the client supplied in the request body). Because the server retains no
path strings from the request, clients must keep their own `fileID → path`
index from the manifest they uploaded and resolve `RM` IDs locally.

The last frame has `next=0`. An empty tree still returns the `FM/1` header
and `D0`.

## SEND

Streams one or more file windows as `FX/1` frames. Directory entries use the
same command for metadata-only responses.

### Request

Command line:

`SEND <txferid> [mode=<fast|gentle>]`

Followed by a framed request body of one item per line:

```
fd=<fid> <path> [offset=<n>] [size=<n>] [comp=<name>] [<unknown key=value>...]\n
fd=<fid> <path> ...\n
```

- `mode` is transfer-level and appears once on the command line; it defaults to
  `fast` and applies to every item.
- each body line is one file block.
- required per line: `fd`, `path`.
- `offset` defaults to `0`.
- `size` defaults to `0` (means "from offset to EOF").
- `comp` defaults to `adapt`.
- accepted compression values: `adapt`, `none`, `identity`, `lz4`, `zstd`.
- accepted load strategy values: `fast`, `gentle`.
- `identity` is normalized to `none`.
- in `adapt`, server may emit different per-frame `comp` values as it adjusts compression.
- unknown compression values are rejected with `ERR UNSUPPORTED_COMP ...`.
- each `<path>` is quoted or length-prefixed, and may not contain `\n` or `\r`.
- directory entries must request `offset=0` and omit `size`; they return one
  empty frame plus terminal metadata trailer.
- the transfer root is manifest entry `D0` and may be requested for metadata
  with `fid=0` and the root path itself.
- unknown `key=value` fields are ignored.

### Response

- Continuous `FX/1` stream for all tuples, in request order (see [FRAMING.md](./FRAMING.md)).
- Terminal status line after stream: `OK` or `ERR ...`.

## ACK

Acknowledges file progress/window completion.

### Request

Command line:

`ACK <txferid>`

Followed by a framed request body of one item per line:

```
fd=<fid> <path> ack-token=<token> [delta-bytes=<n>] [recv-ms=<n>] [sync-ms=<n>] [<unknown key=value>...]\n
fd=<fid> <path> ...\n
```

- each body line is one ack block.
- required per line: `fd`, `path`, `ack-token`.
- telemetry fields default to `0` when omitted.
- unknown `key=value` fields are ignored.
- every item and the complete body framing are validated before any ACK is
  applied. A truncated body or invalid later token applies no ACKs. Separate
  successful ACK requests remain applied if a subsequent request fails; this
  is not a transaction across requests or concurrent store changes.
- `delta-bytes`, `recv-ms`, and `sync-ms` report the receiver's newly written
  bytes, download time, and fsync time. The server validates them but does not
  currently act on them. They are retained because they are the natural input
  for a receiver-aware compression policy: `CompressionPolicy` today sees only
  the server's own read and write latencies, so it can tell that compressing is
  expensive to send but not that the receiver is the bottleneck.

`ack-token` forms:

- missing file: `-1`
- positive progress: `<ack-bytes>@<server-ts>@<hash-token>`

Rules:

- non-`-1` ack must include hash token.
- hash is validated against stored window hash at ack offset.
- `-1` marks the file missing. A missing file is counted as finished, but an
  `ENOENT` can be transient, so a later hash-validated ack for it applies as
  for any running file and counts it again once its bytes are all
  acknowledged.

### Response

- `OK` / `OK <message>` / `ERR ...`

## CXSUM

Streams checksum frames for one or more requested file ranges.

### Request

Command line:

`CXSUM <txferid>`

Followed by a framed request body of one range per line:

```
fd=<fid> <path> [offset=<n>] [size=<n>] [algo=<name>[,<name>]]\n
fd=<fid> <path> ...\n
```

- `<path>` is quoted or length-prefixed.
- a file id may appear on multiple lines to request multiple ranges of it.
- `offset` defaults to `0`.
- omitted `size` means checksum through EOF.
- `algo` defaults to `xxh128`. Accepted values are `xxh128`, `xxh64`, and
  `none`; a comma-separated list (`algo=xxh128,xxh64`) emits one `file-hash`
  token per algorithm on the range's trailer, and `algo=none` emits none.

### Response

- `FX/1` frame stream (one zero-payload frame per requested range, in request order)
- terminal status line: `OK` or `ERR ...`

The server resolves all file references together, then opens and checksums ranges
in request order. A lookup, open, or checksum error ends the response after
exactly the successful frames preceding that item.

## STATUS

Returns transfer status JSON. Two forms:

- `STATUS <txferid>` — single transfer lookup
- `STATUS` (no argument) — list all transfers, including completed ones until TTL expiry

### Request

`STATUS [<txferid>]`

### Response

- failure: `ERR <code> <message>`

**Single transfer** (`STATUS <txferid>`):

- success: `OK <json>`

```json
{
  "transfer_id": "string",
  "directory": "string",
  "num_entries": 0,
  "num_files": 0,
  "total_size": 0,
  "done": 0,
  "done_size": 0,
  "percent_files": 0,
  "percent_bytes": 0,
  "download_status": {
    "started": 0,
    "running": 0,
    "done": 0,
    "missing": 0
  }
}
```

**List all** (`STATUS`):

- success: a framed response body carrying one transfer status JSON object per
  line (same schema above), terminated by the verb-level `OK\r\n` line. An
  empty list is a single terminal frame with `size=0` and no lines.

## PROBE

Latency/throughput probe used before `TXFER` so the client can send transfer hints.
Clients may continue probing every 10s during an active transfer to refresh the
server's observed link estimate for gentle limiting.

### Request

`PROBE cpu=<client-cpu> probe-bytes=<n> cts0=<unix-ms> [txferid=<id>] [obs-link-mbps=<int>] [keep-alive=auto]`

- request line is followed by exactly `probe-bytes` raw bytes.
- the client gives the dial and handshake 30s, then each 16 KiB written and
  each read of the exchange 30s to make progress, counting the bytes of a
  record still arriving. It caps the upload's unsent bytes at 16 KiB
  (`TCP_NOTSENT_LOWAT`), so its writes keep pace with the link and the wait
  for the response starts about when the upload has left. A probe cut short
  fails instead of waiting forever, while a slow one completes.
- `probe-bytes` must be `<= 32 MiB`; `0` is valid and makes the probe a pure
  latency round trip (the keep-alive heartbeat form).
- `txferid` is optional and scopes periodic reprobe updates to an existing transfer.
- `obs-link-mbps` is optional and reports the client's last measured link bandwidth.
  When provided, the server uses it to refresh the per-transfer observed link estimate
  for gentle limiting.
- `keep-alive=auto` requests server-tuned connection reuse — like `comp` and
  cipher resolution, the client asks and the server picks the idle window,
  echoing it via `keep-alive-ms` (see [Keep-Alive](#keep-alive)). `auto` is
  the only accepted value; others are rejected with `ERR BAD_REQUEST`.

### Response

- first line (ends in `\n`, not `\r\n`):
  - `PROBE cpu=<server-cpu> io-depth=<int> cts0=<echo-client-cts0> sts0=<unix-ms> sts1=<unix-ms> probe-bytes=<n> wmem=<bytes> gentle-cpu-pct=<int> gentle-bw-pct=<int> limiter-bps=<bytes/sec> target-request-bytes=<bytes> max-request-bytes=<bytes> max-sync-request-bytes=<bytes> [keep-alive-ms=<int>]`
- `io-depth`, `wmem`, and `limiter-bps` are always present; `limiter-bps` is `0`
  when no per-transfer limiter applies. `keep-alive-ms` is the only conditional
  field.
- `target-request-bytes` and `max-request-bytes` advertise the soft target and
  hard maximum for decoded SEND/ACK/CXSUM metadata bodies: 8 MiB and 64 MiB.
  `max-sync-request-bytes` advertises the configured prior-manifest limit.
- Clients without these fields, or without a prior probe, use 8 MiB, 64 MiB,
  and 1 GiB respectively. Present values must be positive integers. Clients
  cap the effective request maximum at their own 64 MiB ceiling and clamp
  the target to that maximum. Each request uses a snapshot of these limits.
- File-content work-size overrides do not override request acceptance limits.
- then exactly `probe-bytes` raw bytes.
- terminal status line: `OK` or `ERR ...`.
- `gentle-cpu-pct` is the server-advertised CPU budget clients use when computing
  gentle suggested concurrency.
- `gentle-bw-pct` is the server-advertised share of observed link bandwidth used
  to derive gentle transfer rate limits.
- `keep-alive-ms` is present only when the request carried `keep-alive=auto`
  and the server granted it; the connection is now a kept-alive session
  (see [Keep-Alive](#keep-alive)).
- `PROBE` traffic itself is not rate-limited.

Clients send a 1-byte discovery probe, then 1 MiB throughput probes (`cpu`
in parallel in fast mode, 3 in sequence in gentle mode), and pass the
resulting link estimate, mode, and concurrency to `TXFER`.
