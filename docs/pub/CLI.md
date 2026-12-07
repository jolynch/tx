# File Transfer CLI

## Quick Reference

```text
$ tx --help
usage: tx <command> [options]

Commands:
  send       File transfer server
  recv       File transfer client

Run 'tx <command> --help' for command-specific options.
```

### `tx send`

```text
$ tx send --help
usage: tx send <command> [options]

Commands:
  tree       Offer a tree (directory) via a FTCP server

Run 'tx send <command> --help' for command-specific options.
```

#### `tx send tree`

```text
$ tx send tree --help
usage: tx send tree [--listen <addr>] [options] [CHROOT]

Offer a tree (directory) via a FTCP server.

  CHROOT    server root directory (default: current working directory); requests cannot
            leave it, symlinks inside it are followed

Options:
      --listen string                         Listen address (host:port) (default
                                              "127.0.0.1:3453")
  -b, --bwlimit string                        Server-wide rate limit for file data sent
                                              in SEND responses (e.g. 100MiB, 1000mbps)
                                              (default "")
      --bwlimit-burst string                  Rate limit burst size (default "1MiB")
      --gentle-cpu string                     Percent of server CPUs advertised for
                                              gentle concurrency (default "25%")
      --gentle-bw string                      Percent of observed link bandwidth used
                                              for gentle limiting (default "25%")
  -k, --keys string                           Age keys directory (default
                                              "/var/lib/tx/keys")
      --require-auth                          Require AUTH before commands; with no
                                              allowlist, accept any client that proves
                                              its own age private key (default false)
      --require-auth-token string             Allowlisted secret token; repeatable;
                                              implies --require-auth. Prefer
                                              --require-auth-token-file: values here are
                                              visible in the process list (default "")
      --require-auth-token-file string        File holding one allowlisted secret token;
                                              repeatable; implies --require-auth
                                              (default "")
      --require-client-recipient string       Allowlisted client age recipient (public
                                              key); the client must prove its private
                                              key; repeatable; implies --require-auth
                                              (default "")
      --require-client-recipient-file string  File holding one allowlisted client age
                                              recipient; repeatable; implies
                                              --require-auth (default "")
      --target-io-depth int                   Target IO depth per CPU advertised in
                                              PROBE (default 4)
      --disable-zero-copy                     Force buffered send path (for
                                              benchmarking) (default false)
      --exit-after string                     Exit duration after transfer completes;
                                              'never' to run forever (e.g. 5s, 1m)
                                              (default "60s")
      --idle-timeout string                   Close kept-alive connections idle for this
                                              duration, and any connection that sends
                                              nothing or stalls mid-request this long (60s
                                              if 0); 0 disables keep-alive (e.g. 10s, 1m)
                                              (default "60s")
      --trace string                          Write runtime/trace output to this file
                                              (default "")
  -p, --progress-path string                  Progress output target; repeatable, use -
                                              for stdout (default "")
  -f, --progress-format string                Progress format: json|int|events; 1
                                              applies to all targets, or one per target
                                              (default json)
      --progress-interval string              Progress write interval (e.g. 500ms, 10s)
                                              (default "1s")
      --stats string                          Write JSON-lines transfer and process
                                              statistics to this file (default "")
      --exit-with string                      Shut down cleanly, as on SIGTERM, when
                                              this ends: none|stdin. stdin exits when
                                              stdin (a pipe or socket) closes, tying tx
                                              to whoever holds it (default "none")
```

### `tx recv`

```text
$ tx recv --help
usage: tx recv <command> [options]

Commands:
  copy       Copy REMOTE_SRC to LOCAL_DST
  status     Query and monitor transfer progress
  get        Download a single remote file

REMOTE_SRC is tx://host:port/abs/path (for example tx://1.2.3.4:3453/srv/data);
host:port may be omitted to use the default server address below.
State is stored in <local-dst>/../.tx/ (manifest, progress, staging).
Default status server address: 127.0.0.1:3453
Run 'tx recv <command> --help' for command-specific options.
```

#### `tx recv copy`

```text
$ tx recv copy --help
usage: tx recv copy [flags] REMOTE_SRC LOCAL_DST

REMOTE_SRC is tx://host:port/abs/path (for example tx://1.2.3.4:3453/srv/data);
host:port may be omitted (tx:///srv/data) to use 127.0.0.1:3453. A local path
(file:///abs/path, /abs/path, or relative) does a daemonless same-machine copy
via copy_file_range (fast mode only).

Copy REMOTE_SRC from the remote to LOCAL_DST on the local machine.

Behavior:
  - If LOCAL_DST does not exist and no prior .tx/<dst>/ state: full transfer
  - If LOCAL_DST does not exist but .tx/<dst>/ exists: resume via SYNC
  - If LOCAL_DST exists: diff remote and send deltas
  - --clean removes LOCAL_DST and .tx/<dst>/, then forces a clean transfer
  - --skip-fetch fetches and writes manifest state only; no start/sync
  - --skip-write fetches bodies to a discard sink and never mutates LOCAL_DST
  - --verify=MODE post-copy verification: none|meta|N%data|full|<dur>

Options:
      --clean                                 Remove LOCAL_DST first, then force a clean
                                              transfer (default false)
      --skip-fetch                            Fetch and persist remote manifest state
                                              only; do not start or sync files (default
                                              false)
      --skip-write                            Do not mutate LOCAL_DST; fetch file bodies
                                              to discard instead of writing them
                                              (default false)
      --skip-fsync                            Acknowledge writes without fdatasync
                                              (default false)
      --fsync-interval string                 Background fsync batch threshold; 0=inline
                                              fdatasync, -1=syncfs-only at exit (default
                                              "512MiB")
      --verify string                         Integrity checks after copy:
                                              none|meta|N%data|full|<duration> (default
                                              meta)
      --cache-load string                     Mirror sender page cache after success:
                                              none|full|<duration> (default none)
      --mode string                           Server read strategy: fast|gentle (default
                                              "fast")
      --encrypt string                        Encryption: none|auto|aes|chacha20
                                              (default: none, or auto with a credential)
  -k, --keys string                           Age keys directory holding this client's
                                              identity; selects age authentication
                                              without a token (default "")
  -t, --auth-token string                     Auth token candidate, tried in order;
                                              repeatable. Prefer --auth-token-file:
                                              values here are visible in the process
                                              list (default "")
      --auth-token-file string                File holding one auth token candidate,
                                              tried in order; repeatable (default "")
      --require-server-recipient string       Server age recipient (public key) the
                                              server must prove it holds; refuses any
                                              other server (default "")
      --require-server-recipient-file string  File holding the server age recipient the
                                              server must prove it holds (default "")
      --compress string                       Compression algorithm: adapt|none|lz4|zstd
                                              (default: adapt)
      --concurrency int                       Parallel download / verification workers
                                              and data connections (0=adapt from server)
                                              (default 0)
      --progress                              Show transfer progress every 2s (default
                                              true)
  -v, --verbose                               Per-file progress output (default false)
  -p, --progress-path string                  Progress output target; repeatable, use -
                                              for stdout (default "")
  -f, --progress-format string                Progress format: json|int|events; 1
                                              applies to all targets, or one per target
                                              (default json)
      --progress-interval string              Progress write interval (e.g. 500ms, 10s)
                                              (default "1s")
  -y, --yes                                   Skip confirmation prompt on sync paths
                                              (default false)
  -a, --ack-every string                      Bytes between progress acks; e.g. 1B,
                                              4KiB, 8MiB (default "128.00 MiB")
      --probe-size string                     Probe payload size; e.g. 1B, 4KiB, 8MiB
                                              (default "1.00 MiB")
      --deadline string                       Transfer deadline (e.g. 60s, 5m) (default
                                              "")
      --trace string                          Write runtime/trace output to this file
                                              (default "")
      --stats string                          Write a JSON statistics object for this
                                              run to this file at exit (default "")
```

#### `tx recv get`

```text
$ tx recv get --help
usage: tx recv get [flags] REMOTE_SRC [LOCAL_DST]

Download a single file. REMOTE_SRC is tx://host:port/abs/path (for example
tx://1.2.3.4:3453/srv/big.tar); host:port may be omitted to use 127.0.0.1:3453.
A local path (file:///abs/path, /abs/path, or relative) copies one file locally
via copy_file_range. LOCAL_DST defaults to the file's basename in the current
directory.

Options:
      --encrypt string                        Encryption: none|auto|aes|chacha20
                                              (default: none, or auto with a credential)
  -k, --keys string                           Age keys directory holding this client's
                                              identity; selects age authentication
                                              without a token (default "")
  -t, --auth-token string                     Auth token candidate, tried in order;
                                              repeatable. Prefer --auth-token-file:
                                              values here are visible in the process
                                              list (default "")
      --auth-token-file string                File holding one auth token candidate,
                                              tried in order; repeatable (default "")
      --require-server-recipient string       Server age recipient (public key) the
                                              server must prove it holds; refuses any
                                              other server (default "")
      --require-server-recipient-file string  File holding the server age recipient the
                                              server must prove it holds (default "")
      --compress string                       Compression algorithm: adapt|none|lz4|zstd
                                              (default: adapt)
      --concurrency int                       Parallel download workers and data
                                              connections (0=auto) (default 0)
      --skip-write                            Do not write the file; fetch to discard
                                              instead (default false)
      --skip-fsync                            Acknowledge writes without fdatasync
                                              (default false)
      --fsync-interval string                 Background fsync batch threshold; 0=inline
                                              fdatasync, -1=syncfs-only at exit (default
                                              "512MiB")
      --progress                              Show transfer progress every 2s (default
                                              true)
  -v, --verbose                               Per-file progress output (default false)
  -p, --progress-path string                  Progress output target; repeatable, use -
                                              for stdout (default "")
  -f, --progress-format string                Progress format: json|int|events; 1
                                              applies to all targets, or one per target
                                              (default json)
      --progress-interval string              Progress write interval (e.g. 500ms, 10s)
                                              (default "1s")
      --cache-load string                     Load downloaded file into page cache after
                                              success: none|full|<duration> (default
                                              none)
  -a, --ack-every string                      Bytes between progress acks; e.g. 1B,
                                              4KiB, 8MiB (default "128.00 MiB")
      --deadline string                       Transfer deadline (e.g. 60s, 5m) (default
                                              "")
      --trace string                          Write runtime/trace output to this file
                                              (default "")
      --stats string                          Write a JSON statistics object for this
                                              run to this file at exit (default "")
```

#### `tx recv status`

```text
$ tx recv status --help
usage: tx recv status [--tid <id>] [--all] [REMOTE_HOST] [LOCAL_DST]

Query and monitor transfer progress. REMOTE_HOST is host:port (default
127.0.0.1:3453); LOCAL_DST defaults to the current directory.

Modes:
  status [host] [dst]    Discover transfer from dst's .tx/ state and poll
  status --tid <id>      Poll a transfer by ID (server-side progress only)
  status --all [host]    List all active transfers on the server

Options:
      --tid string                            Transfer ID (default "")
      --all                                   List all active transfers on REMOTE_HOST
                                              (default false)
      --encrypt string                        Encryption: none|auto|aes|chacha20
                                              (default: none, or auto with a credential)
  -k, --keys string                           Age keys directory holding this client's
                                              identity; selects age authentication
                                              without a token (default "")
  -t, --auth-token string                     Auth token candidate, tried in order;
                                              repeatable. Prefer --auth-token-file:
                                              values here are visible in the process
                                              list (default "")
      --auth-token-file string                File holding one auth token candidate,
                                              tried in order; repeatable (default "")
      --require-server-recipient string       Server age recipient (public key) the
                                              server must prove it holds; refuses any
                                              other server (default "")
      --require-server-recipient-file string  File holding the server age recipient the
                                              server must prove it holds (default "")
```

---

## Detailed Behavior

### Copy Workflow

`copy` is the main entry point for directory transfers.

Behavior:

- if `LOCAL_DST` does not exist and no prior `.tx/<dst>/` state is present,
  `copy` performs a full transfer into a staging directory and then renames it
  into place. While the manifest streams, it creates empty files in staging
  ahead of their data and reports a `txfer-precreate:` line. It first removes
  a staging directory that has no saved server manifest, so do not run two
  fresh copies into the same destination at once.
- if `LOCAL_DST` does not exist but `.tx/<dst>/` is present from a previous
  interrupted run, `copy` resumes: it refreshes the manifest from the server via
  `SYNC` (sending the prior `manifest.server.zst` as the old manifest), carries any
  saved progress forward by stable file identity (path + size + mtime + mode +
  link target) for unchanged files, and resumes downloads from their last
  acknowledged offsets
- if `LOCAL_DST` already exists, `copy` switches to sync mode and applies the
  delta needed to converge the local tree to the remote tree, in up to 3
  rounds; it stops early when a round finds the same differences, with the
  same source entries, as the round before
- `--clean` removes both `LOCAL_DST` and the `.tx/<dst>/` state directory before
  starting, forcing a fresh transfer with no resume
- `--skip-write` requires `--verify none`; `--skip-fetch` allows only `none` or
  `meta`
- successful non-`--skip-fetch` runs clean up `.tx` after they finish

`copy` validates a `manifest.progress` file against the manifest it was written
for via an `xxh3-128` fingerprint header; if the on-disk progress does not match
the current manifest fingerprint, the saved progress is discarded with a warning
and files restart from offset zero.

When `--verify` is set to any non-`none` value (including the default `meta`) or
`--cache-load` is set, `copy` issues a closing `SYNC` to detect drift the server
tree may have accumulated mid-transfer, repairs any new/changed/removed files the
response reveals, and retries up to 3 rounds. It fails with
`remote has not converged` if differences remain after the cap. With
`--verify meta` or stronger, every round compares against a walk of `LOCAL_DST`
that runs alongside the server's, so the closing `SYNC` also repairs local
drift without prompting: it fetches local files that differ and removes local
files the source lacks. verify-meta then reuses a converged round instead of
walking `LOCAL_DST` again. With `--cache-load`, round 0 compares against the
saved manifest instead. A copy into an existing destination whose sync prompt
is declined skips the closing `SYNC` and verification. With
`--cache-load`, the closing `SYNC` also carries `cache-map=recv` so the server
can converge its page cache back to the pre-transfer snapshot.

A file the server reports changed while being sent is marked to fetch again:
the closing `SYNC` fetches it in the same run, `copy --verify none` exits 1
so a rerun fetches it, and `get` exits 1.

A sync that finds every file current still checks the destination root and
reapplies its mode and mtime if they differ from the source's, so a run whose
directory metadata step failed is repaired by the next one.

Common examples:

```bash
tx recv copy tx://1.2.3.4:3453/srv/data /var/lib/tx/data
tx recv copy --clean tx://1.2.3.4:3453/srv/data /var/lib/tx/data
tx recv copy --mode gentle tx://1.2.3.4:3453/srv/data /var/lib/tx/data
tx recv copy --verify meta tx://1.2.3.4:3453/srv/data /var/lib/tx/data
tx recv copy --verify 5%data tx://1.2.3.4:3453/srv/data /var/lib/tx/data
tx recv copy --verify 30s tx://1.2.3.4:3453/srv/data /var/lib/tx/data
tx recv copy --deadline 30m tx://1.2.3.4:3453/srv/data /var/lib/tx/data
```

### Convergence Workflow

`copy` is designed so you can rerun the same command until the local tree is
fully consistent with the remote tree.

Typical pattern:

1. Run a bounded first pass:

   ```bash
   tx recv copy --deadline 30m --mode gentle tx://1.2.3.4:3453/srv/data /var/lib/tx/data
   ```

2. Run the same command again in fast mode to get deltas:

   ```bash
   tx recv copy tx://1.2.3.4:3453/srv/data /var/lib/tx/data
   ```

3. Keep rerunning until the sync phase reports:

   ```text
   sync: remote and local converged, nothing to do
   ```

Why this works:

- the first run creates `LOCAL_DST`
- later runs see an existing destination and take the sync path instead of the
  clean start path
- sync only downloads new or stale files and removes remote-missing files when
  needed

Metadata verification runs by default after every copy. To also sample data,
add `--verify 5%data`, use `--verify full` to check every byte, or pass a
duration such as `--verify 30s` to run full data verification under a time
budget.

A failed data verify exits 1, gives the count of mismatching files and up to
eight of their paths, and sets each one's mtime to Unix epoch 0 (Unix 4s when
the source mtime is within 2s of the epoch, and a day past the source mtime
when the filesystem clamps that back to it). The next `tx recv copy` sees a
stale file and fetches it again. A file whose background `fdatasync` failed
gets the same mark after the copy finishes, so a rerun fetches it again
instead of trusting its matching metadata. If the copy fails before the
staging rename, the file's resume progress is dropped instead, so the rerun
fetches it again. When a sync-path copy (an existing destination) has files
fail to sync in a round, it marks them, runs no further round, and exits 1
saying the destination failed to sync N files. If dropping the resume
progress fails, the copy removes its progress file, so the rerun fetches
every file again. Marking is best-effort: a failure prints a warning and does
not change the exit code.

### Send Server Examples

```bash
tx send tree                                       # serve cwd on default addr
tx send tree /srv/data                              # serve /srv/data
tx send tree --listen 0.0.0.0:4000 /srv/data       # custom addr + chroot
tx send tree --require-auth /srv/data               # AUTH required; any client key
tx send tree --bwlimit 100MiB /srv/data             # rate limit file data sent
```

### Authentication and encryption

Every server accepts encrypted (`AUTH`) clients; the server flags decide
whether authentication is required and which credentials it accepts. See the
[FTCP authentication specification](../ftcp/AUTH.md) for the wire format.

| Server                                                                                 | Plaintext clients | Encrypted clients                                                    |
|----------------------------------------------------------------------------------------|-------------------|----------------------------------------------------------------------|
| No flags                                                                               | Accepted          | Any client key, after proof of its private key                       |
| `--require-auth`                                                                       | Rejected          | Any client key, after proof of its private key                       |
| Allowlist entries (`--require-auth-token[-file]`, `--require-client-recipient[-file]`) | Rejected          | An allowed token, or the private key for an allowed client recipient |

The server allowlist has two typed lists, and any entry implies
`--require-auth`:

- `--require-auth-token` and `--require-auth-token-file` take secret tokens.
  A token must be 16–4096 visible ASCII characters; generate one with
  `openssl rand -hex 32`. A hand-chosen token needs at least 64 random bits
  (16 random hex characters); with a short token, the client should require
  the server recipient. A value beginning with `age1` or `AGE-SECRET-KEY-`
  fails startup rather than becoming a token.
- `--require-client-recipient` and `--require-client-recipient-file` take
  client age recipients (public keys, `age1...`). The client must prove the
  matching private key. A private key in this list fails startup.

```bash
# Any client may encrypt; plaintext still works.
tx send tree /srv/data
tx recv copy --encrypt auto tx://host:3453/srv/data ./data

# Require AUTH from any client that proves its own key.
tx send tree --require-auth /srv/data
tx recv copy --encrypt auto tx://host:3453/srv/data ./data

# Allow two token clients and one age client.
tx send tree --require-auth-token-file ./a.token --require-auth-token-file ./b.token \
  --require-client-recipient "$ALICE_AGE_RECIPIENT" /srv/data
tx recv copy --auth-token-file ./a.token tx://host:3453/srv/data ./data
tx recv copy --keys ./alice-keys tx://host:3453/srv/data ./data

# Also require the server's own key, as printed at its startup.
tx recv copy --auth-token-file ./a.token \
  --require-server-recipient-file ./server.age tx://host:3453/srv/data ./data
```

Client credential precedence:

- `--auth-token` or `--auth-token-file` (not both) give token candidates, tried
  in order on a fresh connection each; later connections start with the one
  that succeeded. To rotate, list the new token before the old one.
- `--keys DIR` loads the age identity in `DIR/key`, creating one (mode 0600)
  when the directory exists without it; a missing directory is an error. It
  selects age authentication without a token, and supplies the key a token
  client proves with one.
- `TX_AUTH_TOKEN` supplies one token only when none of the above is given and
  `--encrypt` is not `none`. Local copies never read it.
- Without `--keys`, the client generates one in-memory key pair and uses it
  whenever it encrypts. `--encrypt auto|aes|chacha20` alone encrypts with it.
- A credential, or `--require-server-recipient`, defaults `--encrypt` to
  `auto`; `--encrypt none` with either is an error.

Direct values on the command line are visible in the process list; prefer
token files. A credential file (`--auth-token-file`,
`--require-auth-token-file`, and the recipient `-file` flags) holds exactly one
entry, optionally followed by one LF or CRLF, with no other lines and no
surrounding whitespace. Logs and errors never contain tokens or private keys.

`--require-server-recipient age1...` (or `--require-server-recipient-file`)
requires the server to prove the private key of that recipient, its public
key. Without it, an active attacker can substitute its own key during
discovery: against an any-key server this lets it read and alter the
transfer. It combines with `--auth-token`: a token proves only that the
server is one of the token's holders, so another holder could impersonate
the server, and an attacker who substitutes its key could test guesses of a
short token offline. Requiring the server recipient closes both. The server
prints its recipient at startup. The key persists across restarts when the
keys directory holds one or can store a new one. When the default directory
is missing or not writable, the server uses an ephemeral key; any other
missing or unwritable `--keys` directory fails startup.

`auto` selects AES-GCM only when this machine accelerates AES and the server
recommends it, and ChaCha20-Poly1305 otherwise; use `--encrypt chacha20` for a
server without AES acceleration.

Each new connection costs one handshake round trip; pooled connections reuse
their session keys. With keep-alive off (server `--idle-timeout 0`), every
command pays that round trip.

Upgrading from earlier releases, which used an encrypted bearer-token blob:

- Encrypted clients and servers must upgrade together. Earlier clients fail
  at key discovery with `UNSUPPORTED_AUTH client predates noise-v1; upgrade
  tx`, and the server logs `legacy AUTH from <addr>` for each attempt. New
  clients fail against earlier servers, which reject the versioned discovery
  line.
- Earlier clients that do not encrypt keep working against a server without
  auth flags.
- Bare `--require-auth` no longer generates a token: it accepts any client
  that proves its own key. A deployment that relied on the generated token
  must allowlist it, or other entries, explicitly before upgrading.
- `--require-auth-token` takes only secret tokens. Allow a client age
  recipient with `--require-client-recipient`; an `age1...` value in
  `--require-auth-token` now fails startup.
- Tokens of 16 or more characters, including those earlier releases
  generated (16 hex characters), still work. Shorter tokens must be
  reissued.

### Transfer Strategies: `fast` and `gentle`

The transfer layer supports two load strategies:

- `fast`: maximize throughput and finish as quickly as possible
- `gentle`: reduce pressure on the source side and trade peak throughput for
  lower impact

Use `fast` when:

- the source host is dedicated to the transfer
- you want the shortest wall-clock time
- transient read or CPU pressure is acceptable

Use `gentle` when:

- the source host is shared with other work
- you want a lower-impact first pass
- you expect to converge over multiple runs instead of finishing in one shot

`copy` selects the strategy with `--mode fast|gentle`.

### Local (daemonless) copy

When `REMOTE_SRC` is a local path instead of a `tx://` URL, `copy` and `get`
skip the network entirely and copy files in-kernel with `copy_file_range(2)`,
which becomes a metadata-only reflink on copy-on-write filesystems (btrfs, XFS):

```bash
tx recv copy /srv/data /srv/data.copy             # bare path
tx recv copy file:///srv/data /backup/data        # file:// scheme
tx recv copy ./build /tmp/build-snapshot          # relative path
tx recv get  /srv/big.tar /tmp/big.tar            # single file
```

Local copies:

- only support `fast` mode (`--mode gentle` is rejected); the "probe" is just
  the local CPU count (io-depth x cores) used to size copy workers
- when the destination does not exist, copy the tree into a sibling staging
  directory, then atomically rename it into place; `get` writes its file directly
- when the destination already exists, bring it in line with the source via an
  in-place delta (the local analogue of the remote sync): new files are added,
  changed files overwritten, and files no longer in the source removed. A delta
  of only new files proceeds automatically; a delta that overwrites or removes
  prompts for confirmation (skip it with `-y/--yes`, or non-interactively).
  `--clean` removes the destination first to force a fresh copy instead.
- honor `--verify` (meta compares source vs destination; `N%data`/`full` sample
  and compare content hashes), `--skip-write`, `--skip-fsync`, `--concurrency`,
  `--progress*`, and `--cache-load`
- with `--cache-load`, replicate the source files' page-cache residency onto the
  new files (there is no network send-back — the local process is both ends)
- ignore wire-only flags (`--encrypt`, `--auth-token`, `--compress`,
  `--probe-size`, `--ack-every`) with no effect

`.tx/` state (resume, persisted manifests) is not used for local copies — they
are fast and simply re-run.

### Event Timelines (`-f events`)

`-f events` is a progress format for `tx send tree`, `tx recv copy`, and
`tx recv get`. Instead of one snapshot per tick it writes every event (connections,
commands and requests, files, windows, fsyncs, ACKs, retries) as JSON lines,
each stamped with when it happened; the event schema is in
[Trace](../bench/TRACE.md). It pairs with the other formats through the usual
one-format-per-target rule, for example `-p progress.json -p events.jsonl -f json
-f events`.

- `--progress-interval` sets how often buffered events are written, not their
  timestamp resolution.
- Nothing is skipped silently. A target that cannot be opened (a FIFO with no
  reader) keeps its events until a later write succeeds. If 1 MiB of encoded
  events builds up first, the oldest are dropped and a `dropped` event with
  their count takes their place.
- The final write happens at exit, after the last event, so the file is
  complete when the process ends.

### Statistics (`--stats`)

`--stats PATH` writes machine-readable statistics. It changes nothing else
about a run, and costs nothing when absent.

**`tx send tree`** truncates `PATH` at startup and appends one JSON object per
line:

| `rec`     | When                                                      | Fields                                                                                                                                                                                                                                                                                         |
|-----------|-----------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `start`   | A TXFER or SYNC creates a transfer                        | `tid`, `path` (the requested path, including a single file's name), `t`                                                                                                                                                                                                                        |
| `end`     | The transfer completes, or at exit for one that never did | `tid`, `path`, `complete`, `files`, `bytes`, `logical_bytes` and `wire_bytes` of the windows sent, `windows` per codec, `send_path` (`sendfile` or `buffered`) per window, `dur_ns`, and, for a completed transfer, `rates` when an adaptive window reached the compression policy (see below) |
| `process` | At exit                                                   | `conns_accepted`, `peak_conns`, `heartbeats` (keep-alive PROBEs), `transfers`, `exit` (`sigterm`, `sigint`, or `exit-after`)                                                                                                                                                                   |

`rates` totals the adaptive windows whose frames reached the compression
policy: `files` (counted on their window at offset 0), `windows`, `sampled`
(windows that used a background codec sample), and for `kernel` (the TCP
delivery rate) and `userspace` (the rate the server's own writes showed) the
`n`, `min_bps`, `max_bps`, and `sum_bps` of each window's last reading.
`userspace_over_kernel_sum` and `_n` give their mean ratio where a window
had both. `bottleneck_frames` counts the windows' frames by the bottleneck
class their connection's `TCP_INFO` reported: `unknown`, `sender`,
`network`, and `receiver`. The server also logs these at completion, after
`txfer-complete`, as a `txfer-rate` line, whose `bottleneck=` field gives
each class's share of the frames, such as `[net 92% rcv  6% snd  2%]`, in
three characters each (`99+` for all, `<1%` for a trace), and whose
`frames=` field counts those frames. Frames of no known class count only
toward the total. The server's `txfer-progress` lines end
with the same bracket for the frames sent since the previous line, and
`txfer-frame` lines name the class with `bottleneck=` when the codec
switches.

`t` is unix nanoseconds. SIGTERM and SIGINT stop the server cleanly: the
listener closes, progress targets get their final write, and the `end` and
`process` records are written before the process exits.

`--exit-with MODE` ties `tx send tree`'s lifetime to something outside it,
with the same clean shutdown when that ends. The default, `none`, ties it to
nothing: tx runs until signaled or `--exit-after` fires. `stdin` shuts down
when stdin closes (`exit` is `exit-with:stdin`). A process that holds the
write end of tx's stdin, and never writes to it, ties tx to its own lifetime,
since the kernel closes the pipe however that process dies; over ssh, stdin is
the ssh channel, so the tie reaches across hosts. tx refuses to start with
`--exit-with stdin` unless stdin is a pipe or socket, since `/dev/null`, a
terminal, or a file would mean exiting at once or never. The flag takes a
mode so further ties (a process ID, an inherited descriptor) can be added
without a new flag. It combines with `--exit-after`; whichever fires first
wins.

**`tx recv copy`** and **`tx recv get`** write one JSON object at exit:
`command`, `tid`, `status` (`ok` or `error`), `error` (the failure that ended
the run, for example `start failed with 748 errors; first: ...`, or the last
line written to stderr when no step reported one), `warnings` (up to 8
conditions that did not fail the run, such as a final `syncfs` that failed or
timed out, or a background fsync drain cut short), `exit_code`, `start`, `end`,
`wall_ns`, `phases_ns` (`probe`, `manifest`, `data`, `finalize`), `files` and
`bytes` requested, `logical_bytes` and `wire_bytes` received, `windows` per
codec, and the connection counters `dials`, `sync_fallbacks`, `reuses`,
`heartbeats`, `heartbeat_failures`, `ack_retries`, and `request_errors` (failed
dials plus ERR responses). `sync_fallbacks` counts the dials made because a
connection pool had no idle connection to lend. A run that fails before its
manifest arrives has no `tid`.

## State Directory

State is stored in `<LOCAL_DST>/../.tx/<basename of LOCAL_DST>/`:

- `manifest.server.zst`: the last remote manifest snapshot (zstd-compressed FM/1)
- `manifest.zst`: the local manifest after a successful write (zstd-compressed FM/1)
- `manifest.progress`: resumable progress state
- `remote/`: start-phase staging directory

The manifest files are standalone zstd archives — `zstdcat` works on them.

## Notes

- `TX_FAULTS_SEED`, `TX_FAULTS_PROFILE`, `TX_FAULTS_NET`, `TX_FAULTS_MSG`,
  `TX_FAULTS_DISK`, and `TX_FAULTS_SYS` turn on fault injection in
  `tx send tree` and every `tx recv` command, for testing only. Each run that
  sets one prints a warning with the line that reproduces it, and an invalid
  value stops the command. See [Fault Injection](../arch/FAULTS.md) for the
  catalog and syntax, for example
  `TX_FAULTS_PROFILE=bad-day TX_FAULTS_NET='reset=0.01'`.

- `REMOTE_SRC` is a `tx://host:port/abs/path` URL; its path component must be
  absolute on the remote server (host:port may be omitted to use 127.0.0.1:3453)
- `REMOTE_SRC` may instead be a local path (`file:///abs/path`, `/abs/path`, or
  a relative path) for a daemonless same-machine copy via `copy_file_range`; see
  "Local (daemonless) copy" above
- `LOCAL_DST` is local filesystem state on the client machine
- human-readable byte sizes are accepted for flags such as `--ack-every`,
  `--probe-size`, `--bwlimit`
- a successful sync prompt is skipped automatically when no local mutations are
  needed
