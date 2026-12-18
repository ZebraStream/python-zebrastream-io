# zebrastream-io

Python IO interface for ZebraStream data streaming services.

> **Disclaimer:**  
> The code in this package is considered **pre-production quality**. APIs and functionality may change without notice. Use with caution in production environments.

## Features
- File-like synchronous interface for ZebraStream data streams
- Optional end-to-end encryption (age-rt for real-time, standard age for bulk)
- Peer parameters and an explicit accept/reject decision per connection
- Optional shared `EventLoopThread` for several synchronous streams
- Staged async interface (`zebrastream.io.aio`, subject to change)
- `zebrastream` command-line tool (optional extra)

## Installation

```bash
pip install zebrastream-io
pip install zebrastream-io[cli]   # with the command-line tool
```

Python 3.10 or newer is required. This version needs a ZebraStream service that
implements the redesigned Connect API; see the
[changelog](https://github.com/ZebraStream/python-zebrastream-io/blob/main/CHANGELOG.md)
for what changed.

## Usage

### Synchronous file-like interface

The synchronous interface is a familiar file-like API for reading from and
writing to ZebraStream data streams, so you can use standard Python file IO
without writing asynchronous code. `open()` waits for the peer, completes the
Connect handshake, and then streams data.

The `access_token` argument is your Connect API key. It is sent only as an
`Authorization: Bearer` header and is never logged. Tokens and URLs issued by
the service are credentials too: do not store or display them.

#### Producer

```python
import zebrastream.io.file as zsfile
import time

with zsfile.open(mode="w", stream_path="/my-stream", access_token=token) as f:
    f.write("Hello!")
    f.flush()  # force send buffer
    time.sleep(10)
    f.write("This is ZebraStream")
```

#### Consumer

```python
import zebrastream.io.file as zsfile

with zsfile.open(mode="r", stream_path="/my-stream", access_token=token) as f:
    for line in f:
        print(line, end="")
```

#### Real-time log streaming

For real-time applications like log streaming, use `auto_flush_delay` to
automatically flush buffered data:

```python
import zebrastream.io.file as zsfile

# Instant flush (0) - flushes immediately on every write (low-latency)
with zsfile.open(mode="w", stream_path="/alerts", access_token=token, auto_flush_delay=0) as f:
    f.write("CRITICAL: system down\n")  # Flushed immediately

# Timer-based flush (5 seconds) - balances latency and efficiency
with zsfile.open(mode="w", stream_path="/logs", access_token=token, auto_flush_delay=5) as f:
    for log_line in generate_logs():
        f.write(log_line + "\n")
        # Data is automatically flushed within 5 seconds
```

Use `auto_flush_delay=0` for alerts and metrics where every millisecond counts.
Use timer-based flushing (1+ seconds) for logs where you can tolerate a few
seconds of delay.

#### Connect timeout and keepalive

`connect_timeout` bounds *waiting for a peer only* (`ConnectionTimeoutError`
when it expires). While waiting, the client keeps the connection alive with
server heartbeats and reconnects automatically if it breaks; the interval is
`keepalive_interval` (default 30 seconds, `0` disables it). Details are in
[Connect handshake](https://github.com/ZebraStream/python-zebrastream-io/blob/main/docs/connect-handshake.md).

#### Errors

Failures are raised as `OSError` subclasses that match the underlying SDK
exception, with the original exception preserved in `__cause__`. For example,
an authentication failure is a `PermissionError`, an expired `connect_timeout`
a `TimeoutError`, and a peer that rejected the connection a
`ConnectionRefusedError`. The full mapping and the peer-related exceptions are
in [Error handling](https://github.com/ZebraStream/python-zebrastream-io/blob/main/docs/error-handling.md).

#### Peer parameters and decisions

Each peer may send a small string-to-string `params` map with its wait and a
`reply` map with its accept, and the other side can decide whether to accept the
match. Without a `decide` callable every peer is accepted.

```python
import zebrastream.io.file as zsfile
from zebrastream.io.file import Accept, Reject

ALLOWED_TABLES = {"orders", "customers"}

def decide(offer):
    # offer.peer_params is raw, untrusted peer text: validate before any use.
    table = offer.peer_params.get("table")
    if table not in ALLOWED_TABLES:
        return Reject("table not allowed")
    return Accept(reply={"table": table, "format": "csv"})

with zsfile.open(mode="rb", stream_path="/my-stream", access_token=token, decide=decide) as reader:
    print("writer params:", reader.peer_params)
    data = reader.read()

with zsfile.open(mode="wb", stream_path="/my-stream", access_token=token,
                 params={"table": "orders"}) as writer:
    print("reader replied:", writer.peer_reply)
    writer.write(b"id,total\n1,9.99\n")
```

Peer-supplied values are untrusted text: validate them and never treat them as
markup, paths or commands. See
[Params and decisions](https://github.com/ZebraStream/python-zebrastream-io/blob/main/docs/params-and-decisions.md)
for the `decide` contract, `auto_confirm` and validation guidance.

#### Sharing one event-loop thread

By default each synchronous stream runs on its own private event-loop thread.
For many streams, share one:

```python
import zebrastream.io.file as zsfile

with zsfile.EventLoopThread() as loop:
    with zsfile.open("wb", stream_path="/a", access_token=token, event_loop=loop) as out:
        with zsfile.open("rb", stream_path="/b", access_token=token, event_loop=loop) as src:
            out.write(src.read())
```

Closing, interpreter exit, fork behaviour and limits are described in
[EventLoopThread](https://github.com/ZebraStream/python-zebrastream-io/blob/main/docs/event-loop-thread.md).

### End-to-End Encryption

> **⚠️ Experimental:** End-to-end encryption support is currently experimental and subject to change.

ZebraStream supports passphrase-based end-to-end encryption using an encryption
scheme derived from [age](https://age-encryption.org/), a simple and secure file
encryption format. When encryption is enabled, data is encrypted on the sender
side before transmission and can only be decrypted by receivers with the correct
passphrase. Follow the general security descriptions of the age project.

Two encryption modes are available via the `encryption_mode` parameter, which is
required whenever `passphrase` is set in the Python API:

| Mode | Description | Real-time suitability |
|------|-------------|----------------------|
| `"age-rt"` | age-rt format — variable-size chunks, sends data as it becomes available | ✅ Suitable for real-time streaming |
| `"age"` | Standard age v1 format — fixed 64 KiB blocks | ⚠️ **Not suitable for real-time use** (see below) |

> **Standard age (`"age"`) and real-time streaming:** The standard age format
> requires each encrypted block to be exactly 64 KiB (the final block may be
> shorter). The writer must therefore accumulate a full 64 KiB of plaintext
> before it can encrypt and transmit a chunk, so `auto_flush_delay` and manual
> `flush()` calls have no effect on transmission timing. Use `"age-rt"` for
> real-time applications such as log streaming, alerts, or interactive
> pipelines. Use `"age"` only when compatibility with standard age tooling is
> required and real-time delivery is not needed (e.g. bulk file transfers).

```python
import zebrastream.io.file as zsfile
import time

# Producer - real-time streaming with encryption (age-rt mode)
with zsfile.open(mode="w", stream_path="/my-stream",
                 access_token=token,
                 passphrase="secret",
                 encryption_mode="age-rt") as f:
    f.write("This is")
    f.flush()      # data is transmitted immediately
    time.sleep(10)
    f.write("encrypted data")

# Producer - bulk transfer with standard age format
with zsfile.open(mode="w", stream_path="/my-stream",
                 access_token=token,
                 passphrase="secret",
                 encryption_mode="age") as f:
    with open("large-file.bin", "rb") as src:
        f.write(src.read())  # transmitted in 64 KiB blocks

# Consumer - decryption is automatic; both formats are detected
with zsfile.open(mode="r", stream_path="/my-stream",
                 access_token=token,
                 passphrase="secret") as f:
    for line in f:
        print(line)
```

### Async interface (unstable)

The staged async interface lives in the public module `zebrastream.io.aio`. It
runs on the asyncio event loop and is built on aiohttp, whose streaming
response API supports the long-lived Connect wait. It may change without notice
between releases. Future plans include stabilizing the API and exposing
standard async streaming interfaces such as asyncio `StreamReader` /
`StreamWriter`.

The handshake is exposed in stages: a `Connector` waits for a peer and returns
an `Offer`; deciding the offer returns an `Outcome`; the outcome's transfer
opens the data phase with `AsyncReader.open()` / `AsyncWriter.open()`. The
shortcuts `open_writer()` and `open_reader()` compose these stages for the
common case.

```python
import asyncio

from zebrastream.io.aio import open_reader, open_writer

async def produce():
    async with open_writer("/my-stream", access_token=token) as writer:
        await writer.write(b"Hello!")
        await writer.flush()
        await asyncio.sleep(10)
        await writer.write(b"This is ZebraStream")

async def consume():
    async with open_reader("/my-stream", access_token=token) as reader:
        while data := await reader.read_variable_block(4096):
            print(data.decode(), end="")
```

Params, replies, `decide`, the staged `Connector` / `Offer` / `Outcome` API and
`auto_confirm` are covered in
[Params and decisions](https://github.com/ZebraStream/python-zebrastream-io/blob/main/docs/params-and-decisions.md).

### Command-Line Interface

A `zebrastream` CLI is included as an optional extra for streaming data between
Unix pipelines and ZebraStream streams. The CLI serves as a **reference
implementation** showcasing the Python SDK's capabilities, with a focus on
**correctness and protocol compliance** rather than maximum performance.

```bash
pip install zebrastream-io[cli]
```

The CLI provides `write` and `read` subcommands with global options:

```bash
# Write from stdin
echo "Hello ZebraStream" | zebrastream write -s /my-stream

# Write from a producer command
zebrastream write -s /my-stream -- pg_dump mydb
zebrastream write --stream-path /my-stream -- sh -c "cat data.txt | gzip"

# Real-time log streaming with instant flush (low-latency)
zebrastream write -s /alerts -d 0 -- tail -f /var/log/critical.log

# Real-time log streaming with timer-based auto-flush (5 seconds)
zebrastream write -s /my-stream --auto-flush-delay 5 -- tail -f /var/log/app.log

# Encrypted real-time streaming (age-rt, default when passphrase is set)
zebrastream write -s /my-stream --passphrase secret -- tail -f /var/log/app.log

# Encrypted bulk transfer with standard age format (not real-time)
zebrastream write -s /my-stream --passphrase secret --encryption-mode age < large-file.bin

# Read to stdout
zebrastream read -s /my-stream > output.txt
zebrastream read --stream-path /my-stream | tar -xz

# Real-time log streaming with unbuffered output
zebrastream read -s /logs -u | grep ERROR

# Pipe into a consumer command
zebrastream read -s /my-stream -- tar -xz

# Global options (--log-level, --config-name, --config-file) come before the subcommand
zebrastream --log-level info write -s /my-stream --connect-timeout 30 < data.bin
zebrastream --config-name production read -s /my-stream | jq .

# Using environment variable for authentication
ZEBRASTREAM_ACCESS_TOKEN='your_token_here' zebrastream write -s /my-stream < file.txt
```

Reusable settings live in YAML config files, either named
(`~/.config/zebrastream/streams/<name>.yaml`, selected with `--config-name`) or
given explicitly with `--config-file`. A config file can also hold the command
to run:

```yaml
# ~/.config/zebrastream/streams/deploy.yaml
mode: read
stream_path: /releases/app/latest
command: tar -xz -C /var/www/app
```

```bash
zebrastream --config-name deploy read
```

Peer parameters, reply templates, `${key}` substitution in commands, exit codes
and the full config reference are in
[Command-line interface](https://github.com/ZebraStream/python-zebrastream-io/blob/main/docs/cli.md).
`zebrastream --help`, `zebrastream write --help` and `zebrastream read --help`
list all options.

## Documentation

- [ZebraStream documentation](https://help.zebrastream.io/)
- [Error handling](https://github.com/ZebraStream/python-zebrastream-io/blob/main/docs/error-handling.md)
- [Params and decisions](https://github.com/ZebraStream/python-zebrastream-io/blob/main/docs/params-and-decisions.md)
- [EventLoopThread](https://github.com/ZebraStream/python-zebrastream-io/blob/main/docs/event-loop-thread.md)
- [Command-line interface](https://github.com/ZebraStream/python-zebrastream-io/blob/main/docs/cli.md)
- [Connect handshake](https://github.com/ZebraStream/python-zebrastream-io/blob/main/docs/connect-handshake.md)
- [Changelog](https://github.com/ZebraStream/python-zebrastream-io/blob/main/CHANGELOG.md)
- [Contributing](https://github.com/ZebraStream/python-zebrastream-io/blob/main/CONTRIBUTING.md): development setup and tests

## License
MIT License. See [LICENSE](https://github.com/ZebraStream/python-zebrastream-io/blob/main/LICENSE) for details.

## See also
- [zebrastream-cli](https://github.com/zebrastream/zebrastream-cli): Command-line tools for ZebraStream cloud service
