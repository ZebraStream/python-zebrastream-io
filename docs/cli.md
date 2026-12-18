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
[the Connect handshake](connect-handshake.md) and
[error handling](error-handling.md).

## Diagnostics

Diagnostics go to stderr; stdout carries only stream data.

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Success |
| 1 | Generic failure, including a peer that rejected or withdrew (`PeerRejectedError`), a peer that declined the transfer (`PeerDeclinedTransferError`), a missing config file, connection failure, Ctrl-C, or another unexpected error |
| 2 | Usage error: bad option value, missing or mismatched config `mode`, missing stream path |
| 3 | Authentication error (`AuthenticationError`), or no access token configured |
| 4 | Connect timeout (`ConnectionTimeoutError`) |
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
