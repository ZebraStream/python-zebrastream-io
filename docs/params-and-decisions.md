# Params, replies and decisions

During the Connect handshake each peer waits for a counterpart, receives an
offer, and accepts or rejects it. This page describes the optional `params`
map, the decision `reply` map and the `decide` callback on the synchronous and
async APIs, plus `auto_confirm`, which lets the server skip the decision round
trip. Wire details are in [Connect handshake](connect-handshake.md); the CLI
exposes the same features through `--param`, `--accept-param`, `--reply` and
`--auto-confirm` (see [CLI](cli.md)).

## Concepts

- **`params`** is a small string-to-string map sent with each Connect wait.
  It is visible to the peer before it consents, so never put secrets in it.
  Keys must be strings matching `[a-z0-9._-]{1,64}` and must not start with the
  reserved `zs.` prefix; values must be strings. The whole outbound JSON
  request body (keys, values and JSON syntax) is capped at 4096 bytes. Invalid
  input raises `ValueError` before any network use.
- **`reply`** is a string-to-string map carried by an accept or reject
  decision, with the same key grammar, `zs.` restriction and string values.
  The 4096-byte cap applies to the whole decision request body (including
  `message`, `retry_after` and `reply`). The peer reads an accepted or
  rejected reply as `peer_reply` (on the `Outcome`, the opened data object or
  `PeerRejectedError`).
- **`decide`** is a callback that receives each `Offer` and returns
  `Accept(reply=...)` or `Reject(message, retry_after=..., reply=...)`.
  Without `decide`, every offer is accepted with no reply. A reject's optional
  `message` is at most 512 UTF-8 bytes, `retry_after` is an integer from 0 to
  86400 (seconds, a hint for the peer), and `reply` is the map above.
- **Decision window (`E`).** The server reports the decision window `E` in
  seconds as `offer.expires_in` (typically 30 s); `offer.remaining()` is the
  time left to submit the first decision. After that the server abandons the
  offer and `accept()` raises the retryable `OfferLostError`.
- **Session loss.** An offer abandoned before a decision is recorded counts as
  a session loss; after five consecutive losses in one open, the next wait
  fails with `ConnectionFailedError`. A wait that lasted 30 seconds or proved
  itself with a heartbeat resets the count (see
  [Connect handshake](connect-handshake.md)).
- **Veto.** A peer vetoes the data phase by accepting with `transfer=False`
  (a Connect-only exchange); the dispatched `Outcome` then has `transfer is
  None` and no data phase follows. It is a normal result in the staged API,
  while the shortcuts raise `PeerDeclinedTransferError`.
- **Liveness-only offer.** An offer with no reject URL, returned to an
  `auto_confirm=True` wait when the peer has already accepted. It can only be
  accepted with a bare `accept()`; rejecting it is not possible.
- **Untrusted peer data.** `peer_params`, `peer_reply` and a peer's reject
  message are raw text from the other side; `PeerRejectedError` exposes them
  as `peer_message`, `peer_role`, `peer_params`, `peer_reply` and
  `retry_after`. Validate, escape and bound these values for the medium you
  display them in, and never treat them as markup, paths or commands.
- **Validation and injection.** A syntax check is not a sandbox: if a value
  later becomes part of a SQL query, a shell command, a prompt for a language
  model or another interpreted string, that consumer parses it again.
  Validate against a strict allowlist or full regex before use and re-check
  at the point of use: use parameterized SQL, pass shell commands as an
  argument list without a shell, and keep untrusted values out of program
  text. Bound repetition and avoid nested quantifiers in regular expressions:
  a catastrophic regex blocks the whole process, network loop included, until
  it finishes, and Ctrl-C interrupts it only on the main thread.

## Synchronous usage

`zebrastream.io.file.open()`, `open_cached()`, `Reader` and `Writer` accept
keyword-only `params=` and `decide=`. `Accept` and `Reject` are imported from
`zebrastream.io.file`. There is no `reply=` shortcut: return
`Accept(reply={...})` from `decide`. Without `decide`, every offer is accepted
with no reply. These calls also accept `event_loop=` to share a loop thread;
see [Event loop thread](event-loop-thread.md).

`decide` is a plain synchronous callable `Offer -> Accept | Reject`. It runs
on your calling thread while the open blocks. A non-callable, a coroutine
function or a callable with an async `__call__` raises `TypeError` before any
request. Annotate the parameter with `Offer` from `zebrastream.io.aio` (the
supported import path for type annotations), or leave it unannotated.

The callback sees a read-only `Offer`; use its read-only members
(`peer_params`, `peer_role`, `role`, `session`, `expires_in`, `remaining()`)
and do not call its async methods (`accept()`, `reject()`, `withdraw()`). It
must return within `offer.remaining()` seconds. Returning late loses the
offer: the wait restarts and counts one session loss, up to the session-loss
limit. Returning `Reject(...)` sends the reject, the rejected peer sees
`PeerRejectedError`, and the open pauses 1 s (`REJECT_REWAIT_DELAY`) before
waiting for the next offer within the same `connect_timeout`. A plain
exception raised by `decide` rejects the offer with the fixed message
`offer not accepted` and propagates unchanged; `KeyboardInterrupt` or
`SystemExit` withdraws the undecided offer and propagates. Returning an
awaitable or any value other than `Accept`/`Reject`, including `None`,
rejects the offer and raises `TypeError` (fail closed).

After a successful open, the accepted peer's maps are available as copies on
`Reader.peer_params`, `Reader.peer_reply`, `Writer.peer_params` and
`Writer.peer_reply`. They are snapshots taken at open time and stay readable
after close. In text mode (`open("r")` / `open("w")`) the returned wrapper
wraps the binary object, so read them from `f.buffer.peer_params` and
`f.buffer.peer_reply`. Both maps are raw, untrusted peer text.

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

def read():
    with zsfile.open(
        mode="rb",
        stream_path="/my-stream",
        access_token=token,
        decide=decide,
    ) as reader:
        print("writer params:", reader.peer_params)
        return reader.read()

def write():
    with zsfile.open(
        mode="wb",
        stream_path="/my-stream",
        access_token=token,
        params={"table": "orders"},
    ) as writer:
        print("reader replied:", writer.peer_reply)
        writer.write(b"id,total\n1,9.99\n")
```

## Async and staged usage

In `zebrastream.io.aio`, the shortcuts `open_reader()` and `open_writer()`
accept `params=` and a `decide` callable (sync or async). `Accept` and
`Reject` are imported from `zebrastream.io.aio`; `decide` may return
`Accept(reply=...)` or `Reject(...)` directly or return an awaitable of one.
Without `decide`, every offer is accepted with no reply. `params` and data
options are validated before the first wait, so a usage error sends nothing.

```python
import asyncio

from zebrastream.io.aio import Accept, Reject, open_reader, open_writer

ALLOWED_TABLES = {"orders", "customers"}

def decide(offer):
    # offer.peer_params is raw, untrusted peer text: validate, never interpolate
    if offer.peer_params.get("table") not in ALLOWED_TABLES:
        return Reject("table not allowed")
    return Accept(reply={"format": "csv"})

async def reader():
    async with open_reader("/my-stream", access_token=token, decide=decide) as r:
        return await r.read_all()

async def writer():
    async with open_writer("/my-stream", access_token=token, params={"table": "orders"}) as w:
        await w.write(b"id,total\n1,9.99\n")
```

A `Reject` sends the reject and the shortcuts pause 1 s (`REJECT_REWAIT_DELAY`)
before waiting for the next peer; the `connect_timeout` deadline spans these
waits. The rejected peer sees `PeerRejectedError` with the message and
`peer_reply`. An exception raised by `decide` rejects the offer with the
fixed message `offer not accepted` and propagates; a value other than
`Accept`/`Reject` does the same and raises `TypeError`.

Use the staged API directly when you need the peer's reply, want to decide on
your own schedule, or need a Connect-only exchange. `Connector` waits for a
peer and returns an `Offer`; `offer.accept()` returns the dispatched `Outcome`
and `offer.reject(...)` sends a reject. A `Connector` keeps one
`connect_timeout` deadline, the outage budget and the session-loss count
across waits. The outcome's maps are on `Outcome.peer_params` and
`Outcome.peer_reply`, and `Outcome.remaining()` is the time left to open the
data phase; the transfer token is single use (see
[Error handling](error-handling.md)).

```python
from zebrastream.io.aio import AsyncWriter, Connector

async def writer():
    conn = Connector("/my-stream", "write", access_token=token, params={"table": "orders"})
    async with await conn.wait() as offer:
        outcome = await offer.accept()
    print("reader replied:", outcome.peer_reply)
    if outcome.transfer is None:
        return  # the peer vetoed the transfer: a normal result here, not an error
    async with AsyncWriter.open(outcome) as w:
        await w.write(b"id,total\n1,9.99\n")
```

Rules for staged decisions:

- **Stay within the window.** `decide` or your own code between `wait()` and
  `accept()`/`reject()` must finish within `offer.remaining()` seconds. After
  that `accept()` raises the retryable `OfferLostError`, which counts as a
  session loss with back-off on the next `wait()` (the shortcuts retry it
  automatically, up to the session-loss limit).
- **One decision per offer.** A second `accept()`/`reject()` raises
  `OfferDecidedError`.
- **Leaving `async with offer`.** Exiting the block without a decision
  rejects the offer with `offer not accepted` (a liveness-only offer sends
  nothing; see `auto_confirm` below). An exception leaving the block while an
  accept is in flight withdraws the accept. `offer.withdraw()` is the explicit
  cancel: a held accept raises `WithdrawnError`, an undecided offer is
  released with a reject, and if dispatch already won the race the outcome
  stands. Plain task cancellation (`task.cancel()`, an `asyncio` timeout) only
  detaches: nothing is sent and the server expires the session.
- **Abort vs. stop in the data phase.** Leaving an `AsyncWriter` /
  `AsyncReader` block normally finishes the transfer (`stop()`); leaving it
  with an exception aborts it (`abort()`), and the peer sees a broken
  transfer.
- **Connect-only exchange.** `offer.accept(transfer=False)` asks for a
  Connect-only exchange (maps but no data phase). In the staged API,
  `offer.reject(message, retry_after=..., reply=...)` returns after sending
  the reject; call `wait()` again for the next peer.

## `auto_confirm`

`Connector.wait(auto_confirm=True)` and the `open_reader()` / `open_writer()`
shortcuts accept a keyword-only `auto_confirm` bool (default `False`). The
synchronous `open()`, `open_cached()`, `Reader` and `Writer` accept the same
option. `auto_confirm=True` sends the wire `confirm=auto` and tells the server
this peer's consent is implied, saving the decision round trip.

`auto_confirm` must be a `bool`; any other value raises `TypeError`.
`auto_confirm=True` cannot be combined with `decide`: a decision needs the
manual round trip, and a liveness-only offer cannot be rejected.
`Connector.wait()` raises `TypeError` immediately for a non-bool
`auto_confirm`. The shortcuts validate when their context manager is entered
and the synchronous facade at construction, still before any network use:
they raise `ValueError` for the combination and `TypeError` for a non-bool.

An `auto_confirm=True` wait can be answered in three ways:

1. **Dispatched outcome.** `wait()` returns an `Outcome` directly, including
   a Connect-only/veto outcome whose `transfer` is `None` (a normal result).
   The shortcuts open the data phase directly from a non-veto outcome and
   raise `PeerDeclinedTransferError` when `transfer` is `None`.
2. **Full offer.** A non-conforming server may send a full `Offer` instead of
   the dispatched outcome or liveness-only offer. The staged API can still
   decide it with `accept()`/`reject()`; the shortcuts and synchronous facade
   accept it with a bare accept.
3. **Liveness-only offer.** The peer already accepted, so the offer has no
   reject URL and `offer.liveness_only` is `True`. Only a bare `accept()` is
   allowed: a non-empty `reply` or `transfer=False` raises `ValueError` and
   leaves the offer undecided, and `reject()` raises `ValueError`.
   `withdraw()` or leaving `async with offer` undecided sends nothing; the
   session expires on its own.

A manual wait (`auto_confirm=False`) expects a full offer; a dispatched
outcome or a liveness-only offer from a non-conforming server is a protocol
error. The CLI exposes `--auto-confirm`; it exits with a usage error when
accept rules, reply templates or `--reject-unknown-params` are configured,
because those require the manual round trip (see [CLI](cli.md)).
