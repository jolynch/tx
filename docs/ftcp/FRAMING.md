# Filexfer Framing Specification (FX/1)

This document defines the wire framing for fast efficient
file transfers over plain TCP sockets.

## Scope

- Transport: a plain TCP stream, or the plaintext of an authenticated Noise
  session (see [Inside an authenticated session](#inside-an-authenticated-session)).
- This framing carries per-file transfer messages after a manifest has been
  exchanged out of band, and it also carries **request and response bodies** for
  the command protocol — any body whose size grows with the transfer. See
  [OVERVIEW.md](./OVERVIEW.md#request-and-response-bodies) for which verbs use
  which bodies.
- `file_id` is the manifest entry ID; `0` is the root `D0`. Framed bodies
  (manifest streams, request item lists, and the `STATUS` list response) also
  use `file_id=0`, meaning "a byte stream, not a file".

## Frame Structure

Each file transfer response frame is:

1. Header line (ASCII, UTF-8 safe)
2. Raw payload bytes
3. Trailer line (ASCII, UTF-8 safe)

Header and trailer lines are terminated by `\n`.

### Header Line

Format:

```text
FX/1 <file_id> <properties...>
```

- `FX/1`: protocol version token.
- `<file_id>`: manifest-relative file ID (unsigned integer).
- `<properties...>`: space-separated `property=value` tokens.

### Trailer Line

Format:

```text
FXT/1 <file_id> status=ok ts=<unix_ms> [file-hash=<algo>:<value>] next=<offset> [meta:*=...] [hash=xxh64:<value>]
```

- `status=<code>`: required. Receivers reject any trailer whose status is
  not `ok`.
- `ts=<unix_ms>`: required server timestamp (unix milliseconds) when the
  trailer is emitted.
- `file-hash=<algo>:<value>`: authoritative checksum token for the served
  request window; emitted on the final trailer of a window. Current
  implementation emits `file-hash=xxh128:<hex32>`.
- `next=<offset>`: the offset the following frame starts at
  (`offset + size`). The final trailer uses `next=0` as a terminal marker.
- `meta:*=<value>`: file metadata tokens on `SEND` and `CXSUM` final trailers
  (see [TCP Command Contract](#tcp-command-contract)).
- `hash=<algo>:<value>`: whole-frame checksum, always the last token when
  present. Computed as XXH3-64 (labeled `xxh64`) over the header line, the
  payload bytes, and the trailer bytes preceding ` hash=`. Emitted on
  framed-body and `CXSUM` frames; **not** emitted on `SEND` file frames, which
  rely on the window `file-hash` plus `ACK` validation instead.

### Example

```text
FX/1 12 offset=0 size=1048576 wsize=262144 comp=zstd ts=1736000000000
<262144 payload bytes>
FXT/1 12 status=ok ts=1736000000421 file-hash=xxh128:9f12ab... next=0 meta:size=1048576 meta:mtime_ns=1735771234000000000 meta:mode=0644 meta:uid=1000 meta:gid=1000 meta:user=jolynch meta:group=jolynch
```

## Header Properties

Properties are ASCII and case-sensitive.

### Required

- `comp=<mode>`: compression mode.
- `offset=<n>`: byte offset within the logical file where payload data belongs.
- `size=<n>`: number of original (logical, uncompressed) bytes represented by this frame.
- `wsize=<n>`: number of payload bytes on the wire for this frame.
- `ts=<unix_ms>`: server timestamp (unix milliseconds) when this frame header is emitted.

### Optional

- `hash=<algo>:<value>`: per-chunk checksum of this frame's logical
  (decompressed) bytes. Emitted on framed-body frame headers (`xxh128`) and
  `CXSUM` frame headers (the first requested algorithm, or `none:0`); not
  emitted on `SEND` file frames. At most one `hash` token per header.
- `max-wsize=<bytes>`: server hint for maximum wire payload bytes per frame for this response window.
  - Emitted on the first frame of each requested window.
  - Current bucket algorithm is ceiling in `{1,2,4,8,16,32,64} MiB`.

## Compression

`comp` allowed values:

- `none`
- `zstd`
- `lz4`

Receiver behavior:

- `none`: write bytes directly.
- `zstd` or `lz4`: decompress before writing to destination offset.

Pooled zstd decoders bound both history window and decoder memory to the
effective frame ceiling, including after reuse. Output grows incrementally and
must match the declared logical size; the output bound alone does not bound
decoder history.

`SEND` data frames carry no zstd or lz4 checksum: the receiver verifies each
window against `file-hash`. Framed bodies (manifests, request items, `STATUS`
lists) keep it, because a client may store TXFER frames as-is.

## Parsing Rules

- Maximum header/trailer line bytes: 4 MiB (defensive limit; a real header or
  trailer is a few hundred bytes). Enforced as bytes arrive, not after
  buffering the line.
- Unknown properties are ignored.
- Missing required fields (`comp`, `offset`, `size`, `wsize`, `ts`) reject frame.
- Invalid `file_id` reject frame.
- Invalid numeric value formats reject frame.
- `size` and `wsize` beyond the receiver's per-frame caps reject the frame
  **before** the payload is read or decompressed. Both values are supplied by
  the peer and each sizes an allocation, so neither may be decoded first and
  checked afterwards. See [OVERVIEW.md](./OVERVIEW.md#size-limits).
- Header must be exactly one line; no multi-line property blocks.
- Header and trailer tokens are separated by one or more spaces (0x20), and
  spaces before the first token or after the last are ignored. No other byte
  separates tokens.

## Semantics

- `mtime`, mode/permissions, and full-file `size` are manifest properties, not framing properties.
- `offset` allows resumable/partial writes.
- `size` is the logical uncompressed bytes covered by this frame.
- `wsize` is the exact payload byte count that follows the header newline.
- For `comp=none`, `size` must equal `wsize`, except in `CXSUM` frames: they
  carry no payload (`wsize=0`, and receivers reject any other value), and
  `size` is the length of the checksummed range.
- For `comp=zstd|lz4`, decompressed bytes must equal `size`.
- Trailer `hash=<algo>:<value>` is required on framed-body and `CXSUM`
  frames. Receivers reject a frame whose hash is missing or wrong, so a
  corrupted `CXSUM` response fails rather than reporting a wrong range
  checksum.

## Error Handling

Receiver must close the TCP connection on framing errors:

- malformed version token
- malformed property syntax
- invalid numeric conversion
- payload shorter/longer than declared `wsize`
- decompressed segment length not equal to declared `size`
- trailer `status` other than `ok`
- EOF before the terminal trailer and its cumulative hash have been verified

Framed body readers report premature EOF as `io.ErrUnexpectedEOF`. Normal EOF
means verified completion. A request that exactly fills its byte budget must
still read and verify the terminal frame; a limiting reader must not fabricate
successful completion at that boundary.

Receiver should emit protocol error code in logs with offending `file_id` when available.

## Versioning

- `FX/1` is the current version.
- Breaking framing changes require new token (`FX/2`).
- New optional properties are backward-compatible within `FX/1`.

## TCP Command Contract

The command protocol is line-based:

- command line: `<VERB> <args...>\r\n`
- status line:
  - `OK\r\n`
  - `OK <message>\r\n`
  - `ERR <code> <message>\r\n`

The full command grammar (`AUTH`, `TXFER`, `SYNC`, `SEND`, `ACK`, `CXSUM`,
`STATUS`, `PROBE`), including path/blob token encoding, is specified in
[OVERVIEW.md](./OVERVIEW.md). This section covers only how `SEND` and
`TXFER` responses use FX/1 framing.

`SEND` takes a framed request body listing the files to send (one item per
line; see [OVERVIEW.md](./OVERVIEW.md#send)) and returns one or more `FX/1`
frame triplets, then a terminal status line:

1. `FX/1` header line
2. `wsize` payload bytes (raw or compressed per `comp`)
3. `FXT/1` trailer line
4. `OK` or `ERR ...` status line

The server repeats these triplets until each requested window is complete.
Default logical frame size cap is `4 MiB`.

Directory `SEND` requests are metadata-only. For a manifest directory entry,
the server emits exactly one empty frame:

```text
FX/1 <file_id> offset=0 size=0 wsize=0 comp=none ts=<unix_ms>
FXT/1 <file_id> status=ok ts=<unix_ms> file-hash=xxh128:<empty-hash> next=0 meta:size=0 meta:mtime_ns=<n> meta:mode=<octal07777> meta:uid=<uid> meta:gid=<gid> meta:user=<user> meta:group=<group>
```

The transfer root is queried the same way as manifest entry `D0`, using
`file_id=0`; the path token is the manifest root path itself.
Directory/root metadata frames are not acknowledged as copied payload bytes.

For `SEND` responses, header properties are emitted in this order:
`offset`, `size`, `wsize`, `comp`, optional `max-wsize`, then `ts`.
`SEND` file-frame headers carry no `hash` token.
Current implementation supports adaptive compression and may vary `comp` per frame.

Current trailer shape for `SEND` (no whole-frame `hash` token; see
[Trailer Line](#trailer-line)):

```text
FXT/1 <file_id> status=ok ts=<unix_ms> [file-hash=<algo>:<value>] next=<offset> [meta:*=...]
```

`next` is the offset that the following frame starts at (`offset + size`).
The final trailer uses `next=0` as a terminal marker.

`file-hash` is emitted on final trailer as the checksum token for the served request window.
The final trailer also includes file metadata tokens:
`meta:size`, `meta:mtime_ns`, `meta:mode`, `meta:uid`, `meta:gid`, `meta:user`, `meta:group`.
A `SEND` final trailer adds `meta:changed=1` when the source's size, mtime,
or ctime moved between the window's open and its last read, or the server
could not stat it again. `meta:mtime_ns` then carries the new mtime. The
window's bytes may mix two versions, so the client marks the file to fetch
again. Clients that do not know the token ignore it.
A `SEND` final trailer for a window that covers only part of the file adds
`meta:ctime_ns=<ns>`, the ctime the window opened the source at. With
`meta:size` and `meta:mtime_ns`, also taken at open, it names the version
the window read. A client that finds two windows of one file naming
different versions treats the file as changed, since a change between two
windows falls outside each window's own check. A whole-file window omits
the token, and a client compares only the windows that carry it.

`TXFER` returns the manifest body as a sequence of `FX/1` + `FXT/1` frames
that reuse the same wire grammar as `SEND`, with `file_id=0` reserved as a
sentinel meaning "the manifest byte stream". `wsize`-bounded payload bytes
(decompressed when `comp=zstd`) concatenate to form the FM/1 manifest.
The terminal trailer carries `next=0`; the final verb-level `OK\r\n`
follows it. Manifest trailers do not carry `meta:*` tokens (no analog).
Manifest clients validate the FX/1 `hash=xxh128:<chunk>` over each decoded
logical chunk, the FXT/1 `hash=xxh64:<frame>` over header + wire payload +
trailer prefix, and the terminal `file-hash=xxh128:<manifest>` over the full
decoded FM/1 stream. This is intentionally stricter than SEND file-frame
validation because the manifest is transfer control data.
Clients may use `meta:mode`, `meta:uid`, and `meta:gid` to mirror ownership/permissions
only after payload integrity verification succeeds.

`file-hash=<algo>:<value>` on terminal trailer is the authoritative per-window
checksum token. Current implementation emits `file-hash=xxh128:<hex32>`.

`max-wsize` is a first-frame hint only. Clients may use it to pre-size a reusable
frame buffer, but they may cap allocation (current client default cap is `64 MiB`)
and still stream larger frames in multiple reads.

## Inside an authenticated session

On an authenticated connection, FX/1 frames, FM/1 manifests, and status lines
are unchanged; they are the plaintext of Noise records, each
`uint16-BE length || kind || AEAD(payload)` (see [AUTH.md](./AUTH.md#records)).
One response is nested like this:

```
Noise message (DATA records ... END record)
  FX/1 header / payload / FXT/1 trailer   repeated; next=0 ends the framed body
  OK or ERR status line                   ends the command's response grammar
authenticated END                         ends the message
```

Each layer ends separately, and a reader checks them from the inside out:

1. **Decoded FM termination**: a manifest body ends at its terminator line;
   nothing may follow it in the decoded bytes.
2. **Verified FX termination**: the framed body ends at the trailer whose
   `next` is 0, after its hashes verify.
3. **Terminal response status**: the command's `OK` or `ERR` line follows the
   frames.
4. **Authenticated END**: the message ends exactly after the status line. A
   client recycles the connection only after reading `END` through its
   outermost parser buffer, and an `END` without the terminal status is an
   error.

Record boundaries carry no meaning for the framing above: frames may span
records, and a writer may flush a short record at a completed frame or
progress point.
