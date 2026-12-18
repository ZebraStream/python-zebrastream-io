# Command-line interface

The `zebrastream` command is installed as an optional extra:

```bash
pip install zebrastream-io[cli]
```

It has two subcommands: `write` sends stdin, or a producer command given after
`--`, to a stream; `read` writes a stream to stdout, or pipes it into a consumer
command given after `--`. Global options go before the subcommand:
`-n/--config-name` and `-f/--config-file` select a configuration file, and
`-l/--log-level` (`error`, `warn`, `info`, `debug`; default `error`) sets log
output on stderr. See the [README](../README.md) for usage examples.

For the protocol behind these options, see
[the Connect handshake](connect-handshake.md),
[params and decisions](params-and-decisions.md), and
[error handling](error-handling.md).

## Params, reply and templated commands

A *wait* is the Connect request the CLI sends to find or wait for its peer. The
peer may attach a small map of string parameters to its wait and a reply map to
its accept.

Both `read` and `write` accept three repeatable, long-only options:

- `--param KEY=VALUE` sends `KEY=VALUE` with each Connect wait (split at the
  first `=`).
- `--accept-param KEY=REGEX` accepts a peer only when its wait param `KEY`
  matches `REGEX` in full (`re.ASCII`, `fullmatch`). Every declared key must
  match; a missing key is validated as the empty string and undeclared peer
  keys are ignored unless `--reject-unknown-params` is set. Values must also be
  at most 4096 UTF-8 bytes and free of control and invisible characters (NUL,
  CR/LF, ESC, bidi and similar).
- `--reply KEY=TEMPLATE` sends `KEY=TEMPLATE` in the accept reply (split at
  the first `=`).

Keys use the protocol grammar `[a-z0-9._-]{1,64}` and may not start with the
reserved `zs.` prefix. A missing `=`, an invalid or reserved key, or a
duplicate key exits with code 2 before any network use.

The same three maps can be set in the config file under `params`,
`accept_params` and `reply` (each a mapping of strings to strings), or in the
environment as `ZEBRASTREAM_PARAMS__KEY`, `ZEBRASTREAM_ACCEPT_PARAMS__KEY` and
`ZEBRASTREAM_REPLY__KEY`. The tables are merged per key; precedence is CLI >
environment > config file.

Values must be strings: quote YAML values that YAML would otherwise parse as
numbers, booleans or null (for example `"0123"` or `"yes"`). The config loader
(confuse) converts environment values as YAML and lowercases environment names
into keys, so write keys in lowercase; quotes stay part of an environment
value (`ZEBRASTREAM_PARAMS__K='"0123"'` arrives as the 6-character `"0123"`)
and an empty environment value becomes `None`. Pass such values with
`--param`, `--accept-param` or `--reply` instead. Keys containing `.` or `-`
are valid, but shells reject such names in ordinary assignments; set them with
`env 'ZEBRASTREAM_PARAMS__MY-KEY=value' zebrastream ...`. A non-string value
exits with code 2 and a hint naming the CLI option to use.

The filters and templates are validated (including the wait-body cap and regex
syntax) before any network use; any failure exits with code 2. A static
`--reply` that would exceed the 4096-byte request body cap even with empty
placeholder values is rejected at startup (exit 2) instead of rejecting every
peer.

### Rejection, strict params and auto-confirm

`--reject-unknown-params` (config `reject_unknown_params`, environment
`ZEBRASTREAM_REJECT_UNKNOWN_PARAMS=true`; precedence CLI > environment > config
file) rejects any peer that sends a parameter key not declared with
`--accept-param`. Keys with the reserved `zs.` prefix are ignored. With no
`--accept-param`, every non-`zs.` peer key is rejected. The text sent to the
peer stays `params not accepted`; the local warning names only the first
undeclared key when it matches the declared-key grammar (sanitized) and never
a value; an invalid or over-long key is reported with fixed text.

`--auto-confirm` (config `auto_confirm`, environment
`ZEBRASTREAM_AUTO_CONFIRM=true`; precedence CLI > environment > config file)
opens the stream with `auto_confirm=True` (wire `confirm=auto`), saving the
decision round trip; it installs no `decide` callback. It exits with code 2
when any accept rule, reply template (from any source) or
`--reject-unknown-params` is configured, because decisions need the manual
round trip; `--param` is allowed.

Boolean options (`--auto-confirm`, `--reject-unknown-params`) can only be
switched on from the command line. In the config file or environment they
accept `true`/`false`, `yes`/`no`, `on`/`off` and `1`/`0` (case-insensitive
for the words); a config `auto_confirm: true` can therefore be turned off with
`ZEBRASTREAM_AUTO_CONFIRM=false` (or `0`), which is useful when a config file
otherwise enables it. Any other value exits with code 2.

A policy rejection sends the fixed message `params not accepted` (peer values
are never echoed), waits 1 s and waits for the next peer. Policy rejections
keep waiting within the single `connect_timeout`; without a timeout they wait
indefinitely. A peer that rejects or withdraws ends the command with exit code
1.

### Templates

Reply values and command arguments are templates. Command arguments are always
parsed as templates (previous releases ran commands verbatim):

- `${key}` is replaced with the validated value of a key declared with
  `--accept-param`; placeholders are allowed in every command position,
  including `argv[0]` and inside strings passed to `sh -c`. An undeclared
  `${name}` is a startup error (exit 2) whose message mentions the `$${`
  escape, as is a malformed `${`. Templates are validated in every mode, so an
  undeclared placeholder is an error even without `--accept-param`.
- `$${` produces a literal `${`, so write shell variables in `sh -c` as
  `$${HOME}`, and a literal `$${` as `$$${`. The escape applies even when no
  accept rule is declared. A literal `$` directly before a value cannot be
  written (`$$${a}` renders `$${a}`).
- Any other `$` is literal, so `awk '{print $1}'` keeps working.
- `--reply` values use the same placeholder rules and can only reference keys
  declared with `--accept-param`.
- Substitution happens per argument after `shlex.split` for a config
  `command` (or per argument given after `--`), and the process is started
  without a shell.
- The regex is the only gate on a value: the policy does not reject a rendered
  value that starts with `-`. For a value used as a positional argument, start
  its regex with a letter, digit or `/`, and put `--` before positional
  placeholders.

Worked example: the reader accepts only writers whose `table` param matches
`^[a-z_]{1,32}$`, replies with `status=ok`, and runs `tee` with the validated
value substituted into the output file name:

```bash
zebrastream read -s /orders --access-token "$TOKEN" \
    --accept-param 'table=^[a-z_]{1,32}$' \
    --reply 'status=ok' \
    -- tee -- '${table}.csv'
```

The same options work on `write`: `--param` sends the writer's params, while
`--accept-param` and `--reply` run on the reader's offer, and a config or CLI
command can use `${key}` in its arguments.

**Caveats for `--accept-param`.** The regex filter checks syntax, not safety.
These programs and features re-parse their input or interpret it a second time,
so they rely on the regex alone. A command running `sh -c` with a peer value is
safe only if the regex is strict:

| Program or feature | Why the regex is all there is |
|---|---|
| `sh -c`, `ssh host CMD`, `su -c` | The value becomes shell or remote command text; safe only if the regex is strict |
| `xargs`, `find -exec sh -c` | Re-parses values as arguments/commands |
| `python -c` | The value becomes Python source |
| awk program text | The value is parsed as an awk program |
| `env`, `sudo`, `nice`, `timeout`, `nohup`, `python ${script}`, `sh ${script}` | A later argument is run as a program; placeholders are allowed in every position, including `argv[0]` |
| `date +FMT`, `tail +N`, `@file` | Values starting with `+` or `@` are special to some programs |
| Path traversal (`../`, absolute paths) | The regex is the only check on path values |

- Bound repetition and avoid nested quantifiers in regexes. A catastrophic
  regex blocks the whole process, network loop included, until it finishes;
  Ctrl-C interrupts it only on the main thread. Even with `re.ASCII`, `.` and
  negated character classes match non-ASCII characters.
- A missing declared key is validated as the empty string, so a `*` or `?`
  regex also accepts an empty argument (`rm -rf -- /data/${dir}` becomes
  `/data/`); prefer `+` or bounded repetition such as `{1,N}`.
- Put `--` before positional placeholders; a rendered value starting with `-`
  is not rejected, so make the regex for a positional value start with a
  letter, digit or `/`.
- Validate values for the consumer that will parse them (SQL parameters, fixed
  argument positions, allowlists); do not build a re-parsed program from a peer
  value.

### Diagnostics

Diagnostics go to stderr; stdout carries only stream data.

- After connect, the accepted peer's `params` and `reply` are logged at INFO
  as `peer param KEY=VALUE` / `peer reply KEY=VALUE`. Keys and values are
  sanitized and bounded for terminal output, and each map is capped at 32
  entries (the remainder is summarized). The default log level is `error`, so
  pass `--log-level info` to see them.
- A `PeerRejectedError` or `PeerDeclinedTransferError` also logs the peer's
  reply map at INFO as `peer reply KEY=VALUE`, sanitized and capped the same
  way.
- Each policy rejection is logged at WARNING as `Rejected a peer offer:
  <reason>`, where the reason is fixed text naming only a declared key (for
  example `param 'table' not accepted`) or, in strict mode, only the first
  undeclared key when it matches the declared-key grammar (for example
  `undeclared param 'extra' not accepted`; an invalid or over-long key yields
  `undeclared param with an invalid key not accepted`); peer values are never
  logged for a rejection. Use `--log-level warn` or `info` to see the warning.
- `-t/--connect-timeout` expiry exits with code 4; when a policy rejected
  offers, the message reports how many (`Policy rejected N peer offer(s).`).

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Success |
| 1 | Generic failure, including a peer that rejected or withdrew (`PeerRejectedError`), a peer that declined the transfer (`PeerDeclinedTransferError`), a missing config file, connection failure, Ctrl-C, or another unexpected error |
| 2 | Usage error: bad option value, missing or mismatched config `mode`, missing stream path, invalid key/regex/template (including an undeclared placeholder), non-string/non-boolean config value, body over cap, `--auto-confirm` conflict |
| 3 | Authentication error (`AuthenticationError`), or no access token configured |
| 4 | Connect timeout (`ConnectionTimeoutError`); includes the rejected-peer count when a policy was active |
| 5 | Peer disconnected mid-transfer or never arrived (`PeerDisconnectedError`, `PeerNotArrivedError`) |
| 6 | Producer command exited non-zero (write mode) |
| 7 | Consumer command exited non-zero (read mode) |

## Configuration files

Named configuration files use the `.yaml` extension and are stored in
`~/.config/zebrastream/streams/`. Select one with `--config-name NAME`, or
specify an explicit path with `--config-file PATH`. When both are provided,
`--config-file` takes precedence.

A config file must include a `mode` field (`read` or `write`) that matches the
subcommand used; a missing or mismatched `mode` exits with code 2. If
`stream_path` is included, the `-s/--stream-path` CLI option can be omitted. An
optional `command` defines the producer (write mode) or consumer (read mode)
command; commands provided via the CLI (`--` syntax) take precedence over
config commands.

### Full example

```yaml
# ~/.config/zebrastream/streams/my-feed.yaml
# Use with: zebrastream --config-name my-feed read

# Required: must match the subcommand (read or write)
mode: read

# Stream path (optional if provided on command line)
stream_path: /userspace/project/my-stream

# Access token — prefer ZEBRASTREAM_ACCESS_TOKEN env var to keep it out of the file
access_token: YOUR_ACCESS_TOKEN

# Log level (optional, global; default: error)
# log_level: info

# Producer/consumer command (optional)
# For write mode: producer command that generates data
# For read mode: consumer command that processes data
# Omit to use stdin (write) or stdout (read) instead
# command: tar -xz -C /output

# Passphrase for symmetric end-to-end encryption (optional)
# Both sender and receiver must use the same passphrase
# Prefer ZEBRASTREAM_PASSPHRASE env var
# passphrase: your-secret-passphrase

# Encryption mode (optional, write mode only, requires passphrase)
# "age-rt": variable-size chunks, suitable for real-time streaming (default when passphrase is set)
# "age":    standard age v1 format, fixed 64 KiB blocks — NOT suitable for real-time use
# encryption_mode: age-rt

# Content-Type header (optional, write mode only)
# content_type: application/octet-stream

# Automatic flush delay in seconds (optional, write mode only)
# Set to 0 for instant flush on every write (low-latency)
# Set to 1+ for timer-based flushing (balances latency and efficiency)
# Omit or comment out to disable automatic flushing
# auto_flush_delay: 5

# Unbuffered output (optional, read mode only, default: false)
# When true, disables output buffering for real-time streaming
# Useful for log tailing and interactive output
# unbuffered_output: true

# Unbuffered input (optional, write mode only, default: false)
# When true, reads stdin immediately without buffering
# unbuffered_input: true

# Override Connect API URL (optional, defaults to ZebraStream cloud)
# An opaque endpoint prefix; the client appends the stream path to it
# connect_url: https://connect.zebrastream.io/v0

# Connection timeout in seconds (optional, default: no timeout)
# Bounds waiting for a peer only; a received offer is still accepted,
# and its decision is not bound by this deadline
# connect_timeout: 30

# Keepalive interval while waiting for a peer (optional, default: 30)
# Seconds between server heartbeats; clamped to 10-300 by the server
# Set to 0 to disable keepalive and automatic reconnect
# keepalive_interval: 30

# Connect wait params sent with each wait (optional; values must be strings)
# params:
#   table: orders

# Accept a peer only when its param matches the regex in full (optional)
# Declares keys usable as '${key}' in reply values and command arguments
# accept_params:
#   table: '^[a-z_]{1,32}$'

# Reply map sent when accepting (optional; values are templates and quoted
# values such as "0123" or "yes" stay strings)
# reply:
#   status: ok

# Reject peers that send undeclared parameter keys (optional, default: false)
# Reserved 'zs.' keys are ignored; cannot be combined with auto_confirm
# Boolean values: true/false, yes/no, on/off, 1/0 (CLI can only switch on;
# env ZEBRASTREAM_REJECT_UNKNOWN_PARAMS=false overrides a true here)
# reject_unknown_params: true

# Skip the decision round trip (optional, default: false)
# Cannot be combined with accept_params, reply or reject_unknown_params
# Boolean values: true/false, yes/no, on/off, 1/0 (CLI can only switch on;
# env ZEBRASTREAM_AUTO_CONFIRM=false overrides a true here)
# auto_confirm: true
```

### Command examples

```yaml
# Producer config - backup database to stream
# ~/.config/zebrastream/streams/db-backup.yaml
mode: write
stream_path: /backups/postgres/production
command: pg_dump mydb
```

```yaml
# Consumer config - extract tarball from stream
# ~/.config/zebrastream/streams/deploy.yaml
mode: read
stream_path: /releases/app/latest
command: tar -xz -C /var/www/app
```

Usage with a command in config:

```bash
# Uses pg_dump command from config
zebrastream --config-name db-backup write

# Override config command with CLI
zebrastream --config-name db-backup write -- pg_dumpall

# Omit command to use stdin instead
cat local-file.txt | zebrastream --config-name db-backup write
```

For more details on configuration, authentication and advanced options:

```bash
zebrastream --help
zebrastream write --help
zebrastream read --help
```
