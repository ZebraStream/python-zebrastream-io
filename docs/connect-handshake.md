# Connect handshake

> This page describes the client-visible protocol behaviour, duplicates the upcoming Connect API protocol specification, and will be removed once that specification is published.

## Authentication

- The `access_token` argument is the Connect API key. It authorizes the long-lived wait and is sent only as `Authorization: Bearer`.
- A completed handshake issues a short-lived transfer token with the data URL. The token is used for exactly one data request. Before the request, the client checks the token's remaining lifetime: with 2 seconds or less left it fails with `ConnectionFailedError` instead of sending a request the server would reject. The only repeat is a Data API `429`: the server answers it before validating the token, so the same request may be sent again after `retry-after` while the token can still start within `transfer.expires_in`, capped at three repeats. A writer repeats only if no body bytes were sent, so an already-streamed body is never replayed. Apart from that repeat, a failed data request ends the dispatch and recovery is a fresh handshake.
- If the Data API rejects the token with `401` or `403`, the transfer fails immediately with `AuthenticationError`, raised by the read or write that hit it rather than by the open. There is no retry and no second handshake.
- Tokens are opaque bearer credentials: they are never logged, parsed, or placed in a URL.

See [error handling](error-handling.md) for the exception types and how the synchronous facade maps them.

## The Connect handshake

Every stream open runs one handshake before any data moves:

1. **Wait.** The client sends `POST {connect_url}{stream_path}:wait` with the query controls `mode=read|write` and `confirm=manual|auto` (default `manual`), optional `keepalive` and `timeout`, and `Accept-Encoding: identity`. With keepalive enabled the server holds the response open, streams whitespace heartbeats, then sends one JSON record; with keepalive disabled it sends the same record as a plain response.
2. **Match.** The server returns a `matched` offer carrying opaque decision URLs and a relative decision window `E` (`expires_in`), the time in seconds allowed to decide the offer. The first-arrived peer is offered immediately; the second is offered once the first has decided.
3. **Decision.** The client accepts with a body-less `PUT` to the offer's `accept.url`, using the URL exactly as issued, with no `Authorization` header and no redirects. The identical request is repeated after a transport failure or a retryable answer until `2 * E` after the first submission of that decision (at most `3 * E` after the offer). A held accept may legitimately stay silent for up to `E` plus the server grace.
4. **Outcome.** The accept's final answer is a `dispatched` outcome, either with a `transfer` (data URL and one-shot token) or without one (a Connect-only result). A `rejected` answer raises `PeerRejectedError`; a withdrawal by this client raises `WithdrawnError`.
5. **Transfer.** The client sends `GET` (reader) or `PUT` (writer) to the transfer URL byte for byte, with the token only in `Authorization: Bearer`. A writer's `PUT` also uses `Expect: 100-continue`.

The default wire `confirm` mode is `manual`. `auto_confirm=True` (wire `confirm=auto`) is available in the async staged API, the synchronous facade and the CLI (`--auto-confirm`). With `auto_confirm=True` the server answers a fresh wait with the `dispatched` outcome, saving the decision round trip, and a stale one with a liveness-only offer — an offer whose peer has already accepted, so it has no reject URL and can only be accepted with a bare accept. A non-conforming server may send a full offer instead. Without a `decide` callback (or CLI acceptance rules), the synchronous facade and the CLI accept every offer automatically: they send an accept, and the only reject they send is an explicit withdrawal of their own held accept.

Wait `params`, decision `reply` and an explicit accept/reject choice are available in the synchronous facade (`params=`/`decide=`), the CLI (`--param`, `--accept-param`, `--reply`) and the async API. See [params and decisions](params-and-decisions.md), [the CLI](cli.md) and [the README](../README.md).

`connect_timeout` bounds *waiting for a peer only*. It is the `connect_timeout` argument of `Connector`, `open_writer`, `open_reader` and the synchronous `zebrastream.io.file` API (`open`, `open_cached`, `Reader`, `Writer`), the `--connect-timeout` CLI option, and the `connect_timeout` config key. An offer that arrives within about two seconds after the deadline is still accepted; one that arrives later is not, and the open raises `ConnectionTimeoutError`. Once a match is accepted the decision is not bound by this deadline: a held accept may stay silent for the decision window plus the server grace, and repeats follow the horizon described above.

## Cancellation and lost sessions

Cancelling the open depends on *how* it is cancelled. An explicit application cancel after a full-offer accept — `Offer.withdraw()`, an exception leaving an `async with offer` block while its accept is in flight, the synchronous facade's abort path, or Ctrl-C during startup — withdraws the accept with a reject while the session is still open. The reject starts its own `2 * E` repeat horizon at its first submission, the held accept answers `409 withdrawn`, and the open raises `WithdrawnError`. If dispatch wins the race first, the accept's outcome stands and the reject answers `already-decided`. A liveness-only offer has no reject URL and cannot be withdrawn: the accept is simply detached.

Plain task cancellation (shutting the task down, an `asyncio` timeout or `task.cancel()`) is only a detach: no reject is sent, the decision stops repeating, and the session expires on its own. This client cannot resume a detached session. A `rejected` answer to a first decision means the counterpart rejected or withdrew before this peer decided; it raises `PeerRejectedError` with the peer's fields.

A wait answer lost before an offer cannot be replayed: the client starts a fresh wait, which replaces the abandoned waiter (newest wins per stream and role). If an offer was lost in transit, the server keeps that session in negotiation until it expires, so the next match can take up to about the decision window plus grace to arrive. During a decision, a transport failure repeats the identical request and does not lose the session. A **session loss** is an abandoned decision after a match, for example when the decision window elapsed, the `2 * E` horizon after the first submission passed, or the server reported `session-gone`, `peer-timeout` or `internal`. The decision is abandoned and the next wait starts after a jittered back-off that grows with the loss streak and is capped at 30 s, or after the server's `retry-after` when one is given; the shortcuts retry automatically, while the staged API raises `OfferLostError` and the caller calls `wait()` again. On the fifth consecutive session loss, the next wait fails with `ConnectionFailedError`; an offer that arrives after a wait that stayed healthy for 30 seconds or proved itself with a heartbeat resets the count.

## Security notes

- Decision URLs and transfer URLs are bearer capabilities. The SDK never logs them, the transfer token, or the Connect API key, and transport errors are scrubbed of URLs and bearer values.
- Do not persist, share or display these URLs or tokens. Transport is HTTPS, and the client refuses an insecure decision or transfer URL unless the configured Connect URL is itself plain HTTP (local development).
- Peer-supplied `message`, `params` and `reply` values are untrusted text. Escape and bound them for the medium you display them in, and never treat them as markup, paths or commands. A peer's `params` are visible before any consent, so do not put secrets in them.

## Keepalive and automatic reconnect

While a stream waits for its peer, the client keeps the Connect connection alive and uses server heartbeats to notice a dead connection. This is on by default with a 30-second interval. The interval is the `keepalive_interval` argument of `Connector`, `open_writer`, `open_reader` and the synchronous `zebrastream.io.file` API (`open`, `open_cached`, `Reader`, `Writer`), the `--keepalive-interval` CLI option, and the `keepalive_interval` config key. The server clamps it to 10–300 seconds and reports the effective value in the `zebrastream-keepalive` response header.

The client treats the connection as broken when no byte arrives for `2 × k + 5` seconds, where `k` is the effective interval from the `zebrastream-keepalive` response header (the server may raise or lower the requested value), and reconnects automatically. A reconnect re-registers the client as a waiter, so a peer arriving afterwards matches it even after a service restart.

### Reconnects and retries

Retries back off linearly with jitter (roughly 1 s, 2 s, 3 s, ...) or follow the server's retry hint, with a budget of 1800 seconds per outage. Before the first wait is established, only explicit hints are followed (a `503` or `429` with `retry-after`, or an `expired` answer proven to come from a server timeout cap), so a service that is down at startup fails at once. A wait nobody answered ends with `200 {"state":"expired"}`, which the client reports as a timeout; an earlier server timeout cap triggers a reconnect instead. The server may raise a very short `timeout` (below 5 s) to 5 s; the client then logs the adjustment and still ends the call at its own deadline.

Errors such as an invalid access token, path or parameter (`400`, `401`, `403`, `404`, `422`) fail immediately without a retry loop; a `404` without a known problem type means a wrong URL or routing and is never retried. `rejected` and `peer-timeout` are answered with `404` and are told apart by their problem `type`. A `429` is retried only when it carries `retry-after` or the wait was already established. On a wait, a `409` is final: another waiter of the same mode replaced this one, which usually means a second instance of the same application is running.

### Disabling keepalive

Set `keepalive_interval=0` (or `None`, or `--keepalive-interval 0`) to disable keepalive. There is then no heartbeat-based dead-connection detection and no automatic reconnect after a dropped wait, except when the server explicitly sends a retry hint (`retry-after`) or a server timeout cap. Decision repeats after a transport failure, and the shortcuts' retry after a lost decision, are unaffected by this setting. A long wait whose connection is silently dropped can hang until `connect_timeout` (or indefinitely when no timeout is set), so keepalive is recommended for waits that may outlast a proxy's idle timeout.

### Clients in other languages

For clients in other languages the rule is the same: read the effective interval from the `zebrastream-keepalive` response header, reset a read deadline on every received byte, and treat "no byte for `2k + 5` seconds" as a broken connection that must reconnect, where `k` is that interval (10–300 seconds). Without the header no heartbeats follow; use only an overall timeout.
