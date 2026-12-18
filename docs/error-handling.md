# Error handling

The staged async API raises the SDK exceptions listed on this page. The
synchronous file-like interface (`zebrastream.io.file.open`, `open_cached`,
`Reader` and `Writer`) translates SDK failures to matching stdlib `OSError`
subclasses, keeps the original SDK exception in `__cause__`, and prefixes the
message with the operation (for example `open failed: ...` or `read failed:
...`). Invalid local arguments (mode, path shape, keepalive interval) raise
`ValueError` before any network call and are not translated. For `params`,
`decide` and `auto_confirm`, including their validation errors, see
[Params, replies and decisions](params-and-decisions.md).

## Failure mapping in the synchronous facade

| Failure | SDK exception | `OSError` subclass |
|---|---|---|
| Connect or data authentication/authorization fails (`401`/`403`) | `AuthenticationError` | `PermissionError` |
| `connect_timeout` expires while waiting for a peer | `ConnectionTimeoutError` | `TimeoutError` |
| The peer rejected the match | `PeerRejectedError` | `ConnectionRefusedError` |
| This client withdrew its own accept with a reject | `WithdrawnError` | `ConnectionError` |
| The session completed without a transfer (peer veto: a peer accepted with `transfer=False`, or both asked for Connect-only) | `PeerDeclinedTransferError` | `ConnectionAbortedError` |
| The counterpart never opened its data request in time | `PeerNotArrivedError` | `TimeoutError` |
| The peer disconnected mid-transfer, upload | `PeerDisconnectedError` (phase `"upload"`) | `BrokenPipeError` |
| The peer disconnected mid-transfer, download | `PeerDisconnectedError` (phase `"download"`) | `ConnectionResetError` |
| Handshake failed: protocol or validation error, replaced waiter, too many consecutive session losses (offers abandoned before a decision was recorded), outage budget, expired token, or a `422` for a malformed stream address | `ConnectionFailedError` | `ConnectionError` |
| Malformed control data, or an upload or download failure | `ProtocolError`, `UploadError`, `DownloadError` | `OSError` |

Encryption and decryption failures (`EncryptionError`, `DecryptionError`,
`DataAuthenticationError`) and other SDK exceptions outside the mapped
connection and transfer set are not translated by the facade: read, write and
flush surface the SDK exception itself rather than an `OSError`. A
`ValueError` raised by the SDK (for example for an invalid option or a `400`
request rejection) also propagates unchanged.

## Peer did not arrive

If both peers were dispatched but the counterpart never opened its data
request in time, the open or transfer raises `PeerNotArrivedError` (mapped to
`TimeoutError`). Its `peer_role` names the peer that did not arrive. A reader
sees a `408` from its data `GET`, or a `404` whose JSON problem body has the
type `urn:zebrastream:problem:peer-timeout` (missing `writer`; any other `404`
means the data URL or deployment is wrong and raises `DownloadError`). A
writer sees a `200` whose final control line is `[STATE:WAITING_FOR_PEER]`
(missing `reader`). A `[STATE:WAITING_FOR_PEER]` line followed later by
`[STATE:TRANSFER_SUCCESSFUL]` is a normal success.

`PeerNotArrivedError` is a sibling of `PeerDisconnectedError`, not a subclass:
`PeerDisconnectedError` still means a transfer that broke after it started.

## Single-use transfer token

The transfer token is used for exactly one data request, and the transfer URL
is used exactly as received (it carries a signed `timeout`). Before sending
the request the client checks the token's remaining lifetime: with 2 seconds
or less left it fails with `ConnectionFailedError` without touching the wire.
A second request with the same token is rejected with `401`
(`AuthenticationError`, mapped to `PermissionError`); when the server detail
says the token was already used, the error carries a hint that the transfer
token is single-use and to start a new connection. After any failed transfer,
start a new connection.

Only a `429` (answered before the token is used) is repeated, after
`retry-after` (raised to at least 1 s) while the token still has enough
remaining lifetime, at most 3 times. A writer repeats only if no body bytes
were sent.

## Closing and state errors

`Writer.close()` still raises for peer errors because the upload finishes in
`close()`; `Reader.close()` ignores `PeerDisconnectedError` and
`PeerNotArrivedError`, which are surfaced by reads instead. Closing an
already-closed stream is a no-op and state errors during close are ignored.
Using a closed file raises `ValueError` (`I/O operation on closed file`), and a
`NotStartedError` for an operation on a stream that was not started surfaces
as a plain `OSError` (for example `write failed: stream not started`).

## Exceptions importable from `zebrastream.io`

The exception classes exported from the top-level `zebrastream.io` package:

- **Base:** `ZebraStreamError`
- **Connection:** `ZebraStreamConnectionError`, `ConnectionFailedError`,
  `ConnectionTimeoutError`, `AuthenticationError`, `PeerRejectedError`,
  `WithdrawnError`, `OfferLostError`, `PeerDeclinedTransferError`
- **Transfer:** `ZebraStreamTransferError`, `PeerDisconnectedError`,
  `PeerNotArrivedError`, `UploadError`, `DownloadError`, `ProtocolError`
- **State:** `ZebraStreamStateError`, `AlreadyStartedError`, `NotStartedError`,
  `OfferDecidedError`, `StreamClosedError`
- **Encryption:** `EncryptionError`, `DecryptionError`,
  `DataAuthenticationError`
