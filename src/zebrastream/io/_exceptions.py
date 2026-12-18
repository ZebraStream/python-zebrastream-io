"""
Exception hierarchy for zebrastream-io.

This module defines the core exception hierarchy used by AsyncReader and AsyncWriter.
File-like interfaces (Reader, Writer) translate these to stdlib exceptions for BinaryIO compatibility.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from typing import Any


def _rebuild_error(
    cls: type[BaseException],
    args: tuple[Any, ...],
    state: dict[str, Any],
) -> BaseException:
    """Rebuild an exception for ``pickle``/``copy`` without re-running ``__init__``.

    Several subclasses take keyword-only arguments, so the default
    ``BaseException.__reduce__`` (which re-invokes ``type(self)(*self.args)``)
    cannot reconstruct them.  Creating the instance directly and restoring its
    state keeps every field intact.
    """
    error = cls.__new__(cls)
    BaseException.__init__(error, *args)
    error.__dict__.update(state)
    return error


# ============================================================================
# Base Exception
# ============================================================================


class ZebraStreamError(Exception):
    """Base exception for all zebrastream errors.

    Attributes:
        message: Human-readable error message
        stream_path: The stream path involved (if applicable)
        original_error: Wrapped underlying exception (if any)
    """

    def __init__(
        self,
        message: str,
        stream_path: str | None = None,
        original_error: Exception | None = None,
    ):
        self.message = message
        self.stream_path = stream_path
        self.original_error = original_error
        super().__init__(message)

    def __reduce__(self) -> tuple[Any, tuple[Any, ...]]:
        """Round-trip through ``pickle``/``copy`` with every attribute intact.

        The default exception reduction re-invokes ``type(self)(*self.args)``,
        which fails for the subclasses whose constructors are keyword-only (or
        whose message is derived).  Rebuild from ``__new__`` plus the instance
        state instead.
        """
        return (_rebuild_error, (type(self), self.args, dict(self.__dict__)))


# ============================================================================
# Connection Exceptions
# ============================================================================


class ZebraStreamConnectionError(ZebraStreamError):
    """Base for connection establishment failures.

    Additional Attributes:
        connect_api_url: The connect API URL used
    """

    def __init__(
        self,
        message: str,
        stream_path: str | None = None,
        original_error: Exception | None = None,
        connect_api_url: str | None = None,
    ):
        super().__init__(message, stream_path, original_error)
        self.connect_api_url = connect_api_url


class ConnectionTimeoutError(ZebraStreamConnectionError):
    """Connection attempt timed out.

    Additional Attributes:
        timeout_seconds: The timeout value that was exceeded
        last_error: Last error observed before the deadline fired (if any)
        retries: Number of retries made before the deadline fired
    """

    def __init__(
        self,
        timeout_seconds: float | None,
        stream_path: str | None = None,
        *,
        last_error: Exception | None = None,
        retries: int = 0,
        detail: str | None = None,
        connect_api_url: str | None = None,
        original_error: Exception | None = None,
    ):
        if timeout_seconds is None:
            message = "Connection timed out"
        else:
            message = f"Connection timed out after {timeout_seconds:g}s"
        if stream_path:
            message += f" for stream '{stream_path}'"
        if retries:
            message += f" (after {retries} retries)"
        if detail:
            message += f": {detail}"
        elif last_error is not None:
            message += f": {last_error}"
        super().__init__(
            message,
            stream_path,
            original_error=original_error or last_error,
            connect_api_url=connect_api_url,
        )
        self.timeout_seconds = timeout_seconds
        self.last_error = last_error
        self.retries = retries
        self.detail = detail


class ConnectionFailedError(ZebraStreamConnectionError):
    """Connection failed after all retries exhausted.

    Additional Attributes:
        retries: Number of retry attempts made
        last_error: Last error that caused failure
        status: HTTP or envelope status that caused the failure (if any)
        error_code: Stable server error code (if any)
        detail: Public server detail message (if any)
    """

    def __init__(
        self,
        retries: int,
        last_error: Exception | None = None,
        *,
        status: int | None = None,
        error_code: str | None = None,
        detail: str | None = None,
        **kwargs: Any,
    ):
        if retries > 0:
            message = f"Connection failed after {retries} retries"
        else:
            message = "Connection failed"
        if error_code and status is not None:
            message += f": {error_code} ({status})"
        elif error_code:
            message += f": {error_code}"
        elif status is not None:
            message += f": HTTP {status}"
        elif last_error is not None:
            message += f": {last_error}"
        if detail and detail not in message:
            message += f": {detail}"
        super().__init__(message, original_error=last_error, **kwargs)
        self.retries = retries
        self.last_error = last_error
        self.status = status
        self.error_code = error_code
        self.detail = detail


class PeerRejectedError(ConnectionFailedError):
    """The peer rejected the match.

    Subclasses :class:`ConnectionFailedError` so existing CLI and file-interface
    exit/errno mapping applies.  ``peer_message`` is the optional, sanitized text
    the rejecting peer supplied (untrusted; never interpreted as markup).
    ``peer_params`` and ``peer_reply`` are the rejecting peer's maps, kept raw
    and untrusted; escape/bound them before display.  ``retry_after`` is the
    peer's hint in seconds and ``peer_role`` the rejecting peer's role.

    Additional Attributes:
        peer_message: Sanitized peer-supplied rejection text (if any)
        peer_role: Untrusted role claimed by the rejecting peer (if any)
        peer_params: Raw untrusted peer ``params`` map (possibly empty)
        peer_reply: Raw untrusted peer ``reply`` map (possibly empty)
        retry_after: Peer-suggested retry delay in seconds (if any)
    """

    def __init__(
        self,
        *,
        peer_message: str | None = None,
        peer_role: str | None = None,
        peer_params: dict[str, str] | None = None,
        peer_reply: dict[str, str] | None = None,
        retry_after: float | None = None,
        retries: int = 0,
        status: int | None = 404,
        detail: str | None = None,
        **kwargs: Any,
    ):
        message = detail or "peer rejected the connection"
        if peer_message and peer_message not in message:
            message = f"{message}: {peer_message}"
        if retry_after is not None and f"retry after {retry_after:g}" not in message:
            message = f"{message}; retry after {retry_after:g} s"
        super().__init__(
            retries,
            error_code="rejected",
            status=status,
            detail=message,
            **kwargs,
        )
        self.peer_message = peer_message
        self.peer_role = peer_role
        self.peer_params = dict(peer_params or {})
        self.peer_reply = dict(peer_reply or {})
        self.retry_after = retry_after


class WithdrawnError(ConnectionFailedError):
    """The client withdrew its own accept with a reject before dispatch.

    An explicit application cancel after a full-offer accept was sent withdraws
    the accept with a reject; the reject answers ``204`` and the
    counterpart sees ``rejected``.  This is a local, intentional outcome, not a
    peer rejection and not a transport failure.  It subclasses
    :class:`ConnectionFailedError` so existing CLI and file-interface exit/errno
    mapping applies.

    Additional Attributes:
        session_id: The withdrawn session, when known
    """

    def __init__(
        self,
        *,
        session_id: str | None = None,
        retries: int = 0,
        status: int | None = 204,
        detail: str | None = None,
        **kwargs: Any,
    ):
        message = detail or "the connection was withdrawn before it was established"
        if session_id and f"(session {session_id})" not in message:
            message = f"{message} (session {session_id})"
        super().__init__(
            retries,
            error_code="withdrawn",
            status=status,
            detail=message,
            **kwargs,
        )
        self.session_id = session_id


class OfferLostError(ConnectionFailedError):
    """The server abandoned an offer before the decision was recorded.

    Retryable: the session is gone, but the stream is not.  Call
    ``Connector.wait()`` again; the connector applies the back-off and counts
    the loss against its consecutive-loss limit.

    Additional Attributes:
        session_id: The abandoned Connect session id (if known)
    """

    def __init__(
        self,
        *,
        session_id: str | None = None,
        **kwargs: Any,
    ):
        kwargs.setdefault("retries", 0)
        super().__init__(**kwargs)
        self.session_id = session_id


class PeerDeclinedTransferError(ConnectionFailedError):
    """The peer vetoed the data transfer.

    The session completed successfully but carries no ``transfer``: an outcome
    without a transfer is a legitimate Connect-only result, not a failure of the
    handshake.  Subclasses :class:`ConnectionFailedError` so existing CLI and
    file-interface exit/errno mapping applies.

    The message is self-contained: it describes the veto (and the session when
    known) instead of the ``"Connection failed after N retries"`` wording that
    :class:`ConnectionFailedError` derives from its arguments, because nothing
    failed and there is no retry to report.

    ``peer_params`` and ``peer_reply`` are the peer's maps, kept raw and
    untrusted; escape/bound them before display.

    Additional Attributes:
        detail: Human-readable explanation (equal to the message)
        session_id: The completed session, when known
        peer_params: Raw untrusted peer ``params`` map (possibly empty)
        peer_reply: Raw untrusted peer ``reply`` map (possibly empty)
    """

    def __init__(
        self,
        *,
        session_id: str | None = None,
        peer_params: dict[str, str] | None = None,
        peer_reply: dict[str, str] | None = None,
        retries: int = 0,
        status: int | None = None,
        detail: str | None = None,
        last_error: Exception | None = None,
        **kwargs: Any,
    ):
        message = detail or ("the peer vetoed the data transfer; the session completed without one")
        if session_id and f"(session {session_id})" not in message:
            message = f"{message} (session {session_id})"
        # Skip ConnectionFailedError's message builder: its retry/last_error
        # suffix is meaningless for a session that completed successfully.
        if last_error is not None:
            kwargs.setdefault("original_error", last_error)
        ZebraStreamConnectionError.__init__(self, message, **kwargs)
        self.retries = retries
        self.last_error = last_error
        self.status = status
        self.error_code: str | None = None
        self.detail = message
        self.session_id = session_id
        self.peer_params = dict(peer_params or {})
        self.peer_reply = dict(peer_reply or {})


class AuthenticationError(ZebraStreamConnectionError):
    """Authentication or authorization failed.

    Additional Attributes:
        status_code: HTTP status code (401, 403)
        detail: Optional error text passed through from the API response body
    """

    def __init__(
        self,
        status_code: int,
        stream_path: str | None = None,
        detail: str | None = None,
        **kwargs: Any,
    ):
        message = f"Authentication failed with status {status_code}"
        if stream_path:
            message += f" for stream '{stream_path}'"
        if detail:
            message += f": {detail}"
        super().__init__(message, stream_path, **kwargs)
        self.status_code = status_code
        self.detail = detail


# ============================================================================
# Transfer Exceptions
# ============================================================================


class ZebraStreamTransferError(ZebraStreamError):
    """Base for data transfer failures.

    Additional Attributes:
        phase: "upload" or "download"
        bytes_transferred: Bytes successfully transferred before failure
    """

    def __init__(
        self,
        message: str,
        phase: str,
        bytes_transferred: int | None = None,
        **kwargs: Any,
    ):
        super().__init__(message, **kwargs)
        self.phase = phase
        self.bytes_transferred = bytes_transferred


class PeerDisconnectedError(ZebraStreamTransferError):
    """Peer disconnected prematurely during transfer.

    Additional Attributes:
        peer_role: "reader" or "writer" (who disconnected)
    """

    def __init__(
        self,
        peer_role: str,
        phase: str,
        **kwargs: Any,
    ):
        message = f"Peer {peer_role} disconnected during {phase}"
        super().__init__(message, phase, **kwargs)
        self.peer_role = peer_role


class PeerNotArrivedError(ZebraStreamTransferError):
    """The counterpart never opened its data request in time.

    Both peers were dispatched, but the missing peer did not reach the Data API
    endpoint before the server's arrival timeout.  A sibling of
    :class:`PeerDisconnectedError`, not a subclass: that one keeps meaning a
    transfer that broke *after* it started.

    Additional Attributes:
        peer_role: "reader" or "writer" (who did not arrive)
    """

    def __init__(
        self,
        peer_role: str,
        phase: str,
        **kwargs: Any,
    ):
        message = f"Peer {peer_role} did not arrive for {phase}"
        kwargs.setdefault("bytes_transferred", 0)
        super().__init__(message, phase, **kwargs)
        self.peer_role = peer_role


class UploadError(ZebraStreamTransferError):
    """Upload (PUT) operation failed."""

    def __init__(
        self,
        message: str,
        bytes_transferred: int | None = None,
        **kwargs: Any,
    ):
        super().__init__(message, phase="upload", bytes_transferred=bytes_transferred, **kwargs)


class DownloadError(ZebraStreamTransferError):
    """Download (GET) operation failed."""

    def __init__(
        self,
        message: str,
        bytes_transferred: int | None = None,
        **kwargs: Any,
    ):
        super().__init__(message, phase="download", bytes_transferred=bytes_transferred, **kwargs)


class ProtocolError(ZebraStreamTransferError):
    """Protocol violation (malformed control messages, unexpected responses).

    Additional Attributes:
        expected: Expected message/state
        actual: Actual message/state received
    """

    def __init__(
        self,
        message: str,
        phase: str,
        expected: str | None = None,
        actual: str | None = None,
        **kwargs: Any,
    ):
        super().__init__(message, phase, **kwargs)
        self.expected = expected
        self.actual = actual


# ============================================================================
# State Exceptions
# ============================================================================


class ZebraStreamStateError(ZebraStreamError):
    """Base for lifecycle/state management errors.

    Additional Attributes:
        current_state: Current state of the stream
        operation: Operation that was attempted
    """

    def __init__(
        self,
        message: str,
        current_state: str | None = None,
        operation: str | None = None,
        **kwargs: Any,
    ):
        super().__init__(message, **kwargs)
        self.current_state = current_state
        self.operation = operation


class AlreadyStartedError(ZebraStreamStateError):
    """Attempted to start an already-started stream."""

    def __init__(
        self,
        **kwargs: Any,
    ):
        super().__init__("Stream already started", current_state="started", operation="start", **kwargs)


class NotStartedError(ZebraStreamStateError):
    """Attempted operation on a not-yet-started stream."""

    def __init__(
        self,
        operation: str | None = None,
        **kwargs: Any,
    ):
        if operation:
            message = f"Stream not started (attempted: {operation})"
        else:
            message = "Stream not started"
        super().__init__(message, current_state="not_started", operation=operation, **kwargs)


class OfferDecidedError(ZebraStreamStateError):
    """Attempted a second decision (accept/reject/withdraw) on an offer."""

    def __init__(
        self,
        operation: str | None = None,
        current_state: str | None = None,
        **kwargs: Any,
    ):
        message = "Offer already decided"
        if operation:
            message += f" (attempted: {operation})"
        super().__init__(message, current_state=current_state or "decided", operation=operation, **kwargs)


class StreamClosedError(ZebraStreamStateError):
    """Attempted operation on a closed stream."""

    def __init__(
        self,
        operation: str | None = None,
        **kwargs: Any,
    ):
        if operation:
            message = f"Stream closed (attempted: {operation})"
        else:
            message = "Stream closed"
        super().__init__(message, current_state="closed", operation=operation, **kwargs)


# ============================================================================
# Encryption Exceptions
# ============================================================================


class EncryptionError(ZebraStreamError):
    """Encryption operation failed.

    Wraps age-rt encoding errors during upload.
    """


class DecryptionError(ZebraStreamError):
    """Decryption operation failed.

    Wraps age-rt decoding errors during download.
    This includes header parsing failures, truncation, and authentication failures.
    """


class DataAuthenticationError(DecryptionError):
    """Data authentication failed during decryption.

    Raised when age-rt chunk authentication fails, typically indicating:
    - Wrong decryption passphrase
    - Tampered/corrupted ciphertext
    - Protocol mismatch
    """
