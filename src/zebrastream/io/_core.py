# SPDX-License-Identifier: MIT
"""
Asynchronous ZebraStream I/O core implementation using aiohttp.
This module provides core asynchronous classes and functions for interacting with ZebraStream data streams
over HTTP using the ZebraStream Connect API (wait, offer, decision, outcome).
"""

from __future__ import annotations

# TODO: an asyncio.StreamWriter-compatible wrapper class for AsyncZebraStreamWriter
# TODO: an anyio.ByteStream-compatible wrapper class for AsyncZebraStreamWriter
import asyncio
import contextlib
import inspect
import json
import logging
import math
import random
import re
import time
import typing
import unicodedata
from dataclasses import dataclass, field
from datetime import timezone
from email.utils import parsedate_to_datetime
from enum import Enum

import aiohttp
import yarl
from age_rt import (
    CHUNK_SIZE,
    AgeAutoDecoder,
    AgeEncoder,
    AgeRTEncoder,
    AgeRTError,
    ChunkAuthenticationError,
    aiter_decode_chunks,
    aiter_encode_chunks,
)

from ._byte_buffer import AsyncByteBuffer
from ._exceptions import (
    AlreadyStartedError,
    AuthenticationError,
    ConnectionFailedError,
    ConnectionTimeoutError,
    DataAuthenticationError,
    DecryptionError,
    DownloadError,
    EncryptionError,
    NotStartedError,
    OfferDecidedError,
    OfferLostError,
    PeerDeclinedTransferError,
    PeerDisconnectedError,
    PeerNotArrivedError,
    PeerRejectedError,
    ProtocolError,
    StreamClosedError,
    UploadError,
    WithdrawnError,
    ZebraStreamError,
    ZebraStreamStateError,
)

logger = logging.getLogger(__name__)


# ============================================================================
# Secret handling: ensure access tokens never leak into log output
# ============================================================================

# Both the current spelling (``access_token=``) and the legacy pre1 spelling
# (``accesstoken=``) are capabilities; neither may reach a log.
_ACCESS_TOKEN_RE = re.compile(r"(access_?token=)[^&\s]*", flags=re.IGNORECASE)
_BEARER_RE = re.compile(r"(Bearer\s+)\S+")
_URL_RE = re.compile(r"https?://\S+")


def _scrub_secrets(text: str) -> str:
    """Redact URLs, ``access_token=``/``accesstoken=`` values and Bearer credentials.

    URLs are replaced first because Connect/Data URLs are capabilities that
    carry a token; the ``access_token=`` rule then covers tokens that appear
    outside a full URL (both spellings, case-insensitively), and Bearer covers
    ``Authorization`` values.
    """
    text = _URL_RE.sub("<url>", text)
    text = _ACCESS_TOKEN_RE.sub(r"\1<redacted>", text)
    return _BEARER_RE.sub(r"\1<redacted>", text)


class _TokenScrubbingFilter(logging.Filter):
    """Redact URLs, ``access_token=`` values and Bearer credentials in logs."""

    def filter(self, record: logging.LogRecord) -> bool:
        record.msg = _scrub_secrets(record.getMessage())
        record.args = None
        return True


logger.addFilter(_TokenScrubbingFilter())


# ============================================================================
# Data structures
# ============================================================================


@dataclass(frozen=True)
class ConnectSession:
    """Everything needed for one stream dispatch against the Data API.

    Created per token-acquisition attempt and never reused across attempts.
    The access token is treated as opaque and must not be logged or persisted.

    ``expires_in`` is relative seconds counted from ``received_at`` on a
    monotonic clock (``time.monotonic()``, which is also ``loop.time()`` in
    asyncio); use :meth:`remaining` rather than comparing it with wall-clock
    time.  The peer maps are untrusted text: they are kept raw here, and
    escaping/bounding them for a display medium is the caller's job.
    """

    stream_path: str
    url: str = field(repr=False)
    token: str = field(repr=False)
    expires_in: int
    received_at: float
    session_id: str = ""
    peer_params: dict[str, str] = field(default_factory=dict)
    peer_reply: dict[str, str] = field(default_factory=dict)

    def remaining(self, now: float | None = None) -> float:
        """Return the seconds left to start the data request, relative to *now*.

        ``now`` defaults to :func:`time.monotonic` and must come from the same
        monotonic clock as ``received_at``.  The result never goes below zero.
        """
        if now is None:
            now = time.monotonic()
        return max(0.0, self.expires_in - (now - self.received_at))


# Default ZebraStream Connect API URL (no trailing slash).  The configured URL
# is an opaque prefix: the client only appends the stream path to it.
DEFAULT_ZEBRASTREAM_CONNECT_API_URL = "https://connect.zebrastream.io/v0"

# Connect request tuning.  These are module-level so tests can patch the ones
# read at call time.  DEFAULT_KEEPALIVE_INTERVAL is captured as a default
# argument when the connector/shortcuts are defined, so patching it has no effect.
DEFAULT_KEEPALIVE_INTERVAL = 30
CONNECT_SOCK_CONNECT_TIMEOUT = 10
CONNECT_HEADER_TIMEOUT = 30
# The wait verb suffix.  Kept in one place because the server may still
# change the URL shape; join it as a plain string so ``:`` is sent
# literally, never percent-encoded.
_WAIT_VERB = ":wait"
KEEPALIVE_DEADLINE_SLACK = 5
# The client's own wait deadline is slightly longer than the
# ``timeout`` it sends, so the server's ``expired`` record (or an offer
# written right at the boundary) can still arrive before the client gives up.
WAIT_DEADLINE_SLACK = 2.0
RETRY_BACKOFF_STEP = 1.0
MIN_RECONNECT_INTERVAL = 1.0
MAX_FAILURE_DURATION = 1800
MAX_CONNECT_BODY_SIZE = 1 << 20

# Raw request-body cap for waits and decisions: the server accepts
# exactly this many bytes and answers 413 for one byte more.
MAX_REQUEST_BODY_BYTES = 4096

# Parameter-map key grammar: lowercase, 1..64 characters.
_PARAM_KEY_RE = re.compile(r"[a-z0-9._-]{1,64}\Z")


def _is_param_key(key: str) -> bool:
    """Return whether *key* matches the parameter-map key grammar."""
    return _PARAM_KEY_RE.fullmatch(key) is not None


def _check_param_key(key: str, what: str) -> None:
    """Validate one parameter-map key against the shared grammar."""
    if not _is_param_key(key):
        raise ValueError(f"{what} key {key!r} is invalid; expected [a-z0-9._-]{{1,64}}")
    if key.startswith("zs."):
        raise ValueError(f"{what} key {key!r} uses the reserved 'zs.' prefix")


# Connect liveness tuning.  A wait that lasted at least this many seconds
# (or proved the server healthy through a heartbeat) is not part of a
# back-to-back re-match streak, so it resets the session-loss counter.
# Module-level so tests can patch it.
HEALTHY_WAIT_SECONDS = 30

# Cap consecutive session losses per :class:`Connector` so a peer that
# keeps losing its dispatch cannot loop forever without a deadline.
MAX_SESSION_LOSSES = 5

# The session-loss back-off grows with the loss streak (linear,
# jittered) but never waits longer than this between fresh handshakes.  Module
# level so tests can patch it.  A server ``retry-after`` is never jittered and
# is not clamped to this cap (it may only run up to the remaining deadline).
SESSION_LOSS_BACKOFF_MAX = 30.0

# Connect decision (accept/reject) tuning.  Module-level so tests
# can patch them; _run_decision reads them at call time.
DECISION_REPEAT_BACKOFF_MIN = 0.5
DECISION_REPEAT_BACKOFF_MAX = 1.0
# Maximum extra repeats of a decision answered ``replaced`` before giving
# up: a newer identical request of this client normally holds the answer,
# so more than one or two repeats is a server-side anomaly.
DECISION_REPLACED_REPEATS = 2
DECISION_SOCK_CONNECT_TIMEOUT = 10
# The server alone decides how long a decision may block.  Clamp the offer's
# ``expires_in`` locally so a bogus or hostile value (for example one day)
# cannot give the decision a multi-day read timeout and horizon.  Module level
# so tests can patch it.
DECISION_WINDOW_MAX = 300
# The short, secret-free message a withdrawal reject carries.
WITHDRAWAL_MESSAGE = "cancelled"

# The data request must start before the
# transfer token expires, and the token is used for exactly one request.  This
# is the minimum remaining lifetime at which the request is still sent: with
# less than this margin the token would likely expire in transit and be
# rejected, so the client fails before touching the wire instead.  The data
# request is never retried; recovery is a fresh handshake.
TRANSFER_START_MARGIN = 2.0

# A Data API 429 is answered before the token is used, so the same
# request MAY be repeated with the same token after ``retry-after`` as long as
# it can still start within ``transfer.expires_in``.  The protocol requires
# neither of the following; both are conservative client choices: the repeats
# are capped so a pathological server cannot keep the dispatch alive, and a
# shorter ``retry-after`` is raised to a floor so ``0`` cannot become a busy loop.
DATA_429_MAX_RETRIES = 3
DATA_429_MIN_RETRY_AFTER = 1.0


def _data_429_retry_delay(
    session: ConnectSession,
    retry_after: str | None,
) -> float | None:
    """Return the delay for a retryable Data API 429, or ``None``.

    The token is single-use, so a repeat is allowed only when ``retry-after``
    leaves enough of ``transfer.expires_in`` for the request to still start.
    The remaining lifetime is measured on the monotonic
    clock from the outcome's receipt, never from a wall clock.  The floor is
    applied before that check so the wait never outlasts the token.
    """
    delay = _parse_retry_after(retry_after)
    if delay is None:
        return None
    delay = max(delay, DATA_429_MIN_RETRY_AFTER)
    if session.remaining() <= delay + TRANSFER_START_MARGIN:
        return None
    return delay


def _jitter() -> float:
    """Return a multiplicative retry-backoff jitter factor in ``[0.5, 1.5]``.

    Module-level so tests can patch it to a deterministic value (for example
    ``lambda: 1.0``).  A server-provided ``retry-after`` is never jittered.
    """
    return random.uniform(0.5, 1.5)


# Prefix of the problem ``type`` URN.
_PROBLEM_TYPE_PREFIX = "urn:zebrastream:problem:"
# The relay's Data API may report an absent counterpart as a ``404`` whose
# problem body carries this exact ``type`` (the older signal is a bare ``408``).
_PEER_TIMEOUT_PROBLEM_TYPE = f"{_PROBLEM_TYPE_PREFIX}peer-timeout"
# Peer/proxy-supplied problem codes and session ids are untrusted text: keep
# only the server's code grammar and a printable, bounded session id.
_PROBLEM_CODE_RE = re.compile(r"[a-z0-9-]{1,64}\Z")
_SESSION_ID_RE = re.compile(r"[\x21-\x7e]{1,128}\Z")

# Peer-supplied rejection text is untrusted and bounded.
_PEER_TEXT_LIMIT = 512
# Data API error bodies are untrusted: read only a small prefix and let at most
# a short, sanitized JSON ``detail`` reach an exception message.
_DATA_ERROR_BODY_LIMIT = 4096
_DATA_ERROR_DETAIL_LIMIT = 200
# Unicode categories dropped from peer text: controls, format characters
# (bidi overrides, zero-width), line/paragraph separators, private use,
# surrogates and unassigned code points.
_DROPPED_TEXT_CATEGORIES = frozenset({"Cc", "Cf", "Zl", "Zp", "Co", "Cs", "Cn"})

# ANSI escape sequences must be removed before the category filter: removing
# just the ESC (a ``Cc`` character) would leave the visible printable tail
# (for example ``[31m``) behind.  Handles CSI (``ESC [ ... final byte``),
# OSC (``ESC ] ... BEL`` or ``ESC \\``), other two-character escapes and a
# lone ESC.
_ANSI_ESCAPE_RE = re.compile(
    r"\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)"  # OSC ... BEL / ST
    r"|\x1b\[[0-?]*[ -/]*[@-~]"  # CSI ... final byte
    r"|\x1b[@-_]"  # two-character Fe escape
    r"|\x1b"  # lone ESC
)

_LEADING_WHITESPACE = b" \t\r\n"


# age encryption chunk size (64 KiB)
# The original age format uses fixed 64 KiB chunks for optimal encryption performance
AGE_CHUNK_SIZE = CHUNK_SIZE  # 65536 bytes (64 KiB)

# Minimum transfer buffer size (prevents deadlock when write_buffer_size=0)
# Set to AGE_CHUNK_SIZE to maintain efficient async operation
MIN_TRANSFER_BUFFER_SIZE = AGE_CHUNK_SIZE  # 65536 bytes


class _ConnectProtocolError(Exception):
    """Valid JSON with an unexpected shape. Final: never retried."""

    def __init__(self, detail: str, *, status: int | None = None) -> None:
        super().__init__(detail)
        self.detail = detail
        self.status = status


class _ConnectBodyError(Exception):
    """Empty, truncated, oversized or non-JSON response body."""


class _HeaderTimeout(Exception):
    """The response headers did not arrive within CONNECT_HEADER_TIMEOUT."""


class _HeartbeatMissed(Exception):
    """No body byte arrived within the keepalive read deadline."""


class _NetworkError(Exception):
    """Transport-level failure while reading the Connect response."""


class _ConnectStatusError(Exception):
    """The server answered with an error outcome."""


@dataclass(frozen=True)
class _Problem:
    """One Connect problem object (internal; never logged with credentials).

    ``type`` is the suffix after ``urn:zebrastream:problem:``, or ``None`` when
    the response did not come from Connect at all (proxy error page, plain HTTP
    status).  ``peer_message`` is sanitized untrusted peer text, and the
    ``peer_*`` maps are untrusted peer data; they are kept raw (only shape
    checked) and are populated only on ``rejected``.  Escaping/bounding them for
    a display medium is the caller's job.
    """

    type: str | None
    status: int
    detail: str | None = None
    field_errors: tuple[str, ...] = ()
    retry_after: float | None = None
    peer_message: str | None = None
    peer_role: str | None = None
    peer_params: dict[str, str] = field(default_factory=dict)
    peer_reply: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class _Offer:
    """A parsed ``matched`` offer from a wait.

    ``reject_url`` is ``None`` for a liveness-only offer: the peer answered it
    with a bare accept and there is nothing to reject.  ``expires_in`` is the
    decision window ``E`` in relative seconds, counted from receipt.
    """

    session: str
    role: str
    peer_role: str
    accept_url: str = field(repr=False)
    reject_url: str | None = field(repr=False)
    expires_in: int
    peer_params: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class _Transfer:
    """The data phase of a dispatched outcome."""

    url: str = field(repr=False)
    access_token: str = field(repr=False)
    expires_in: int


@dataclass(frozen=True)
class _Outcome:
    """A parsed ``dispatched`` record from a wait or a decision.

    ``transfer`` is ``None`` when no data phase follows (a veto or a
    Connect-only result); callers must branch on its presence, not on ``state``.
    Peer maps are untrusted text and are kept raw.
    """

    session: str
    role: str
    peer_params: dict[str, str] = field(default_factory=dict)
    peer_reply: dict[str, str] = field(default_factory=dict)
    transfer: _Transfer | None = None


@dataclass(frozen=True)
class _Expired:
    """An unanswered wait that the server reports as ``state: "expired"``.

    This replaces the old ``408 wait-timeout`` problem: the server answers a
    wait nobody answered with HTTP 200 and this record.  ``timeout_header`` is
    the ``zebrastream-timeout`` value the server actually used, read from the
    response headers or the mirrored body ``headers`` map (streamed answers).
    Only wait callers may receive it; a decision that reports ``expired`` is a
    protocol error.
    """

    status: int
    timeout_header: str | None = None


@dataclass(frozen=True)
class _WaitAnswer:
    """One parsed wait answer plus the timing the caller needs.

    ``received_at`` is the ``loop.time()`` captured immediately after the
    response body was read and before it was parsed: the decision window ``E``
    and any relative ``expires_in`` are counted from receipt, not from the
    later parse.  ``received_monotonic`` is the same instant on the
    :func:`time.monotonic` clock, which is the clock :class:`ConnectSession`
    and its consumers use, so a data-phase session never mixes two clocks.
    ``not_immediate_rematch`` says whether the wait lasted at least
    :data:`HEALTHY_WAIT_SECONDS` or proved liveness through heartbeats;
    both mean a following session loss is not part of a back-to-back streak.
    """

    answer: _Offer | _Outcome | _Problem | _Expired
    received_at: float
    received_monotonic: float
    sent_timeout: int | None
    not_immediate_rematch: bool


class _WaitAction(Enum):
    """What to do with one parsed wait problem."""

    FINAL = 1
    AUTH = 2
    REPLACED = 3
    REJECTED = 4
    RETRY = 5
    RETRY_HINTED = 6
    RECONNECT_CAP = 7
    TIMEOUT = 8


def _classify_wait_problem(
    answer: _Problem | _Expired,
    *,
    established: bool,
    sent_timeout: int | None = None,
    deadline_left: float | None = None,
) -> _WaitAction:
    """Map a wait problem or expired record to an action.

    ``established`` says whether a streamed wait was already established
    (HTTP 200 with ``zebrastream-keepalive``) during this attempt; before that,
    failures that are not clearly retryable are final.  ``sent_timeout`` is the
    ``timeout`` query value we sent, used to tell a server-side cap from our own
    deadline.  ``deadline_left`` is our remaining local deadline (``None`` when
    unbounded); an ``expired`` record that arrives without a
    ``zebrastream-timeout`` header while time remains proves a server cap too.
    """
    if isinstance(answer, _Expired):
        if _has_timeout_cap(answer, sent_timeout):
            return _WaitAction.RECONNECT_CAP
        if answer.timeout_header is None and deadline_left is not None and deadline_left > 0:
            return _WaitAction.RECONNECT_CAP
        return _WaitAction.TIMEOUT

    problem = answer
    ptype = problem.type
    if ptype is None:
        # Not a Connect problem: fall back to the HTTP status rules.
        status = problem.status
        if status in (401, 403):
            return _WaitAction.AUTH
        if status == 429:
            if problem.retry_after is not None:
                return _WaitAction.RETRY_HINTED
            return _WaitAction.RETRY if established else _WaitAction.FINAL
        if 500 <= status < 600:
            if not established:
                # A 503 with ``retry-after`` on the very first request means the
                # server is restarting: retry even though nothing was
                # established.
                if status == 503 and problem.retry_after is not None:
                    return _WaitAction.RETRY_HINTED
                return _WaitAction.FINAL
            return _WaitAction.RETRY_HINTED if problem.retry_after is not None else _WaitAction.RETRY
        # Everything else, including a 404 without a Connect problem type
        # (wrong URL or routing), is final: resending cannot help.
        return _WaitAction.FINAL

    if ptype == "replaced":
        # Newest-wins: stop this waiter, never re-wait automatically.
        return _WaitAction.REPLACED
    if ptype == "rejected":
        return _WaitAction.REJECTED
    if ptype in ("rate-limited", "unavailable"):
        if problem.retry_after is not None:
            return _WaitAction.RETRY_HINTED
        return _WaitAction.RETRY if established else _WaitAction.FINAL
    if ptype in ("unauthorized", "forbidden"):
        return _WaitAction.AUTH
    if ptype == "internal":
        # A bounded retry after establishment, final before it.
        if not established:
            return _WaitAction.FINAL
        return _WaitAction.RETRY_HINTED if problem.retry_after is not None else _WaitAction.RETRY
    if ptype in ("peer-timeout", "session-gone"):
        # Not normally seen on a wait, but if it is, start over.
        return _WaitAction.RETRY
    # invalid-request and unknown problem types are final.
    return _WaitAction.FINAL


class _DecisionAction(Enum):
    """What to do with one decision (accept/reject) answer.

    ``DONE`` and the ``REJECTED``/``ABANDON``/``FAIL_FINAL`` members all mean
    "stop repeating"; ``REPEAT`` and ``REPEAT_AFTER`` mean the same PUT should
    be sent again.  ``REPEAT_REPLACED`` is a bounded repeat: the request was
    superseded by a newer identical one of this client, so the same decision is
    repeated at most once or twice before giving up.
    """

    DONE = "done"
    REJECTED = "rejected"
    ABANDON = "abandon"
    FAIL_FINAL = "fail_final"
    REPEAT = "repeat"
    REPEAT_AFTER = "repeat_after"
    REPEAT_REPLACED = "repeat_replaced"


def _classify_decision_answer(
    answer: _Outcome | _Problem | None,
    *,
    kind: typing.Literal["accept", "reject"],
    http_status: int,
    wellformed: bool,
) -> _DecisionAction:
    """Map one decision answer to an action.

    ``kind`` is the decision that was sent.  ``answer`` is ``None`` for a
    transport failure, an :class:`_Outcome` for a ``200`` outcome, or a
    :class:`_Problem`.
    ``http_status`` is the status the transport actually observed and
    ``wellformed`` is the caller's :func:`_is_wellformed_problem` verdict; both
    are required so that no answer is trusted on shape alone.  The classifier
    additionally re-checks the body status against ``http_status``: a body that
    claims another status, or a problem the caller did not certify, is treated
    like a non-Connect response.

    Final answers stop repeating; ``REPEAT``/``REPEAT_AFTER`` mean resend the
    identical PUT within the ``2 * E`` horizon after its first submission.
    The table:

    ===============================  =========================================
    Answer                           Action
    ===============================  =========================================
    transport failure                ``REPEAT``
    ``_Outcome`` on an accept        ``DONE``
    ``_Outcome`` on a reject URL     ``REPEAT`` (invalid for that URL)
    ``204`` on a reject              ``DONE``
    ``204`` on an accept             ``REPEAT`` (never a valid accept answer)
    well-formed ``rejected``         ``REJECTED``
    well-formed ``session-gone``     ``ABANDON``
    well-formed ``peer-timeout``     ``ABANDON``
    well-formed ``internal``         ``ABANDON`` (final: fresh handshake)
    well-formed ``replaced``         ``REPEAT_REPLACED`` (bounded repeat)
    well-formed ``withdrawn``        ``FAIL_FINAL`` (accept withdrawn by own reject)
    well-formed ``rate-limited``     ``REPEAT_AFTER``/``REPEAT``
    well-formed ``unavailable``      ``REPEAT_AFTER``/``REPEAT``
    well-formed, other known final   ``FAIL_FINAL``
    well-formed, unknown type        ``FAIL_FINAL``
    non-Connect / not well-formed:   ``REPEAT_AFTER``/``REPEAT`` for ``429``,
      status-only rules                ``503`` and other ``5xx``; ``REPEAT``
                                       for a ``2xx`` without a usable record;
                                       ``FAIL_FINAL`` for everything else
                                       (``4xx`` other than ``429``, ``3xx``)
    ===============================  =========================================
    """
    if answer is None:
        return _DecisionAction.REPEAT
    if isinstance(answer, _Outcome):
        # An outcome is the accept's final answer; a reject never gets one.
        return _DecisionAction.DONE if kind == "accept" else _DecisionAction.REPEAT

    problem = answer

    if http_status == 204:
        # A successful reject (and its identical repeat) has no body; an
        # accept is never answered with a bare 204.
        return _DecisionAction.DONE if kind == "reject" else _DecisionAction.REPEAT

    ptype = problem.type
    # A "well-formed" problem is only trustworthy when it carries a Connect
    # type and its body status matches the status the transport observed.
    # Anything else falls back to the status-only rules.
    trusted = wellformed and ptype is not None and problem.status == http_status
    if not trusted:
        return _classify_decision_status(http_status, problem.retry_after)

    if ptype == "rejected":
        return _DecisionAction.REJECTED
    if ptype in ("session-gone", "peer-timeout", "internal"):
        # Final for this attempt, but the decision was not recorded: start a
        # fresh handshake instead of giving up.
        return _DecisionAction.ABANDON
    if ptype == "replaced":
        # Final for *that* request; the answer arrives on the newer one, so a
        # bounded repeat is safe.
        return _DecisionAction.REPEAT_REPLACED
    if ptype in ("rate-limited", "unavailable"):
        return _DecisionAction.REPEAT_AFTER if problem.retry_after is not None else _DecisionAction.REPEAT
    # Every other well-formed problem type (invalid-request, withdrawn, ...)
    # and unknown types are final.
    return _DecisionAction.FAIL_FINAL


def _classify_decision_status(status: int, retry_after: float | None) -> _DecisionAction:
    """Status-only decision rules for a non-Connect or untrusted answer.

    ``429``, ``503`` and other ``5xx`` are retryable (with the hint when one
    was sent); a ``2xx`` without a usable record is a truncated/invalid body and
    is retried; every other status (``4xx`` except ``429``, ``3xx``) stops the
    attempt.  In particular a ``404`` without a Connect
    problem type means the decision URL is wrong, so it is final, never
    repeated.
    """
    if status in (429, 503):
        return _DecisionAction.REPEAT_AFTER if retry_after is not None else _DecisionAction.REPEAT
    if 500 <= status < 600:
        return _DecisionAction.REPEAT
    if 200 <= status < 300:
        # A 2xx whose body was rejected for shape: a truncated or non-JSON
        # answer, i.e. a transport-level failure.
        return _DecisionAction.REPEAT
    return _DecisionAction.FAIL_FINAL


@dataclass(frozen=True)
class _DecisionDone:
    """A final decision answer.

    ``outcome`` is the ``dispatched`` record for an accept, or ``None`` for a
    successful reject.
    ``received_at`` is the ``time.monotonic`` capture of the response body's
    receipt (``None`` for a body-less 204), so a returned session measures its
    ``expires_in`` from the same clock the consumer uses.
    """

    outcome: _Outcome | None = None
    received_at: float | None = None


@dataclass(frozen=True)
class _DecisionRejected:
    """The other peer rejected the offer.

    ``problem`` is the well-formed ``rejected`` problem: ``peer_message``,
    ``peer_role``, ``peer_params`` and ``peer_reply`` are the untrusted peer
    fields and ``retry_after`` is the peer's hint.
    """

    problem: _Problem


@dataclass(frozen=True)
class _DecisionAbandon:
    """The decision was not recorded; the caller starts a fresh handshake.

    Used for ``session-gone``, ``peer-timeout``, a well-formed ``internal``
    failure, a first decision that arrives after ``E``, and a repeat loop that
    reached the ``2 * E`` horizon after its first submission.  ``reason``/
    ``detail`` are scrubbed and never contain response-body text from a
    non-Connect answer.
    """

    reason: str
    status: int | None = None
    error_code: str | None = None
    detail: str | None = None
    retry_after: float | None = None


@dataclass(frozen=True)
class _DecisionFailed:
    """A final client or server bug; the caller raises.

    Used for a final problem (``invalid-request``, ``payload-too-large``,
    ``unsupported-media-type``, ``already-decided``, ``withdrawn``, an unknown
    type), a non-Connect ``3xx``/``4xx`` answer, an unsafe decision URL, and an
    exhausted ``replaced`` repeat budget.
    """

    reason: str
    status: int | None = None
    error_code: str | None = None
    detail: str | None = None


@dataclass(frozen=True)
class _DecisionWithdrawn:
    """The client withdrew its own accept with a reject.

    An explicit application cancel after a full-offer accept was sent is not a
    plain detach: the client sends a reject to the offer's ``reject.url`` while
    the held accept may still be attached.  The reject answers ``204`` and the
    session ends as a reject by this peer; the counterpart sees ``rejected``.
    ``session`` is the withdrawn session id (safe to log) when known.
    """

    session: str = ""


@dataclass(frozen=True)
class _DecisionAttempt:
    """One decision PUT attempt's observed answer."""

    status: int | None
    answer: _Outcome | _Problem | None
    wellformed: bool
    transport_detail: str | None
    received_at: float | None


def _decision_problem_fields(
    problem: _Problem,
    *,
    wellformed: bool,
) -> tuple[str, int | None, str | None, str | None]:
    """Describe a decision problem for a result, without leaking body text.

    A well-formed Connect problem contributes its ``type`` and ``detail``; any
    other answer contributes only the HTTP status, because its body may be a
    proxy page or other unrelated text.
    """
    if not wellformed:
        return f"decision answered HTTP {problem.status}", problem.status, None, None
    detail = _problem_detail(problem)
    if problem.type == "withdrawn":
        # This client's own accept was withdrawn by a reject it sent: the answer
        # for the session belongs to that reject request.  Never
        # repeat the accept.
        return "accept withdrawn by own reject", problem.status, problem.type, detail
    if problem.type is not None:
        return f"decision answered {problem.type}", problem.status, problem.type, detail
    return f"decision answered HTTP {problem.status}", problem.status, None, detail


def _format_error_items(items: object) -> tuple[str, ...]:
    """Format validation error items as ``loc: type`` strings."""
    if not isinstance(items, list):
        return ()
    formatted: list[str] = []
    for item in items:
        if isinstance(item, dict):
            loc = item.get("loc")
            loc_text = ".".join(str(part) for part in loc) if isinstance(loc, list) else None
            type_text = item.get("type")
            if loc_text and isinstance(type_text, str):
                formatted.append(f"{loc_text}: {type_text}")
            elif loc_text:
                formatted.append(loc_text)
            elif isinstance(type_text, str):
                formatted.append(type_text)
        elif isinstance(item, str):
            formatted.append(item)
    return tuple(formatted)


def _format_detail(value: object) -> str | None:
    """Format an envelope or legacy ``detail`` member into a short message."""
    if isinstance(value, str):
        return value or None
    if isinstance(value, list):
        items = _format_error_items(value)
        return "; ".join(items) if items else None
    return None


def _decode_json_body(raw: bytes) -> object | None:
    """Decode one JSON value, skipping leading whitespace. ``None`` if invalid."""
    body = raw.lstrip(_LEADING_WHITESPACE)
    if not body:
        return None
    try:
        value: object = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None
    return value


def _sanitize_peer_text(text: str) -> str:
    """Strip ANSI escapes, control/format/invisible characters and bound peer text.

    Escape sequences are removed first so their printable tail never survives;
    the unicode category filter then drops controls, bidi overrides, separators
    and other invisible characters, and the result is bounded.
    """
    cleaned = _ANSI_ESCAPE_RE.sub("", text)
    cleaned = "".join(ch for ch in cleaned if unicodedata.category(ch) not in _DROPPED_TEXT_CATEGORIES)
    return cleaned[:_PEER_TEXT_LIMIT]


def _safe_detail(text: str) -> str:
    """Scrub, sanitize and bound untrusted detail text for an exception."""
    return _sanitize_peer_text(_scrub_secrets(text))[:_DATA_ERROR_DETAIL_LIMIT]


def _parse_retry_after(raw: str | None) -> float | None:
    """Parse ``Retry-After`` as delta-seconds or an HTTP date."""
    if raw is None:
        return None
    text = raw.strip()
    if not text:
        return None
    try:
        value = float(text)
    except ValueError:
        pass
    else:
        if math.isfinite(value):
            return max(0.0, value)
        return None
    try:
        moment = parsedate_to_datetime(text)
    except (TypeError, ValueError):
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return max(0.0, moment.timestamp() - time.time())


def _data_429_context(resp: aiohttp.ClientResponse) -> str:
    """Return a bounded, sanitized summary of the headers that explain a ``429``.

    ``Retry-After`` shows the server's back-off; ``Via``, ``Server`` and the
    request id show which hop answered.  Response headers are untrusted, so each
    value is sanitized and bounded before it reaches a log line or an exception
    message.  Empty when none of them is present.
    """
    parts = []
    for name in ("Retry-After", "Via", "Server", "X-Request-Id", "Fly-Request-Id"):
        value = resp.headers.get(name)
        if value:
            parts.append(f"{name.lower()}={_sanitize_peer_text(value)[:100]}")
    return "; ".join(parts)


def _lower_headers(value: object) -> dict[str, str]:
    if not isinstance(value, dict):
        return {}
    return {str(name).lower(): str(item) for name, item in value.items()}


def _str_str_dict(value: object, *, field_name: str) -> dict[str, str]:
    """Validate a ``dict[str, str]`` member, defaulting ``None`` to ``{}``."""
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise _ConnectProtocolError(f"Connect response has an invalid '{field_name}'")
    result: dict[str, str] = {}
    for key, item in value.items():
        if not isinstance(key, str) or not isinstance(item, str):
            raise _ConnectProtocolError(f"Connect response has an invalid '{field_name}'")
        result[key] = item
    return result


def _valid_int(value: object) -> int | None:
    """Return *value* when it is a JSON integer, never a ``bool``."""
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def _lenient_str_str_dict(value: object) -> dict[str, str]:
    """Return a received ``str -> str`` map, ignoring malformed entries.

    The values are untrusted peer text and are kept raw; escaping or bounding
    them for a display medium is the caller's job.
    """
    if not isinstance(value, dict):
        return {}
    return {key: item for key, item in value.items() if isinstance(key, str) and isinstance(item, str)}


def _problem_from_payload(
    data: dict[str, object],
    http_status: int,
    *,
    streamed: bool,
    headers: dict[str, str],
) -> _Problem:
    raw_type = data.get("type")
    assert isinstance(raw_type, str)
    if raw_type.startswith(_PROBLEM_TYPE_PREFIX):
        code = raw_type[len(_PROBLEM_TYPE_PREFIX) :]
        problem_type: str | None = code if _PROBLEM_CODE_RE.fullmatch(code) else "unknown"
    else:
        # Not a Connect problem URN: keep only the HTTP status knowledge so the
        # status-based rules apply (proxy error page, ``about:blank``, ...).
        problem_type = None
    raw_status = data.get("status")
    status = _valid_int(raw_status)
    if status is None:
        if streamed:
            # Invariant 7: the streamed body's status is authoritative.
            raise _ConnectProtocolError("Connect problem has an invalid 'status'", status=http_status)
        status = http_status

    body_headers = _lower_headers(data.get("headers"))
    # Streamed problems may mirror headers in the body, which is
    # authoritative because those headers cannot be sent late.  Non-streamed
    # problems keep the HTTP header first.
    if streamed:
        first_retry_after, second_retry_after = body_headers.get("retry-after"), headers.get("retry-after")
    else:
        first_retry_after, second_retry_after = headers.get("retry-after"), body_headers.get("retry-after")
    retry_after = _parse_retry_after(first_retry_after)
    if retry_after is None:
        retry_after = _parse_retry_after(second_retry_after)

    peer_message: str | None = None
    peer_role: str | None = None
    peer_params: dict[str, str] = {}
    peer_reply: dict[str, str] = {}
    if problem_type == "rejected":
        raw_message = data.get("message")
        if isinstance(raw_message, str):
            peer_message = _sanitize_peer_text(raw_message)
        peer = data.get("peer")
        if isinstance(peer, dict):
            raw_peer_role = peer.get("role")
            if isinstance(raw_peer_role, str):
                peer_role = raw_peer_role
            peer_params = _lenient_str_str_dict(peer.get("params"))
            peer_reply = _lenient_str_str_dict(peer.get("reply"))

    return _Problem(
        type=problem_type,
        status=status,
        detail=_format_detail(data.get("detail")),
        field_errors=_format_error_items(data.get("errors")),
        retry_after=retry_after,
        peer_message=peer_message,
        peer_role=peer_role,
        peer_params=peer_params,
        peer_reply=peer_reply,
    )


def _record_session(data: dict[str, object], role: str, noun: str) -> str:
    """Validate the shared role and session members of an offer or outcome."""
    raw_role = data.get("role")
    if raw_role != role:
        raise _ConnectProtocolError(f"Connect {noun} role does not match the requested role")
    session = data.get("session")
    if not isinstance(session, str) or not session:
        raise _ConnectProtocolError(f"Connect {noun} is missing 'session'")
    if not _SESSION_ID_RE.fullmatch(session):
        raise _ConnectProtocolError(f"Connect {noun} has an invalid 'session'")
    return session


def _parse_offer(data: dict[str, object], role: str) -> _Offer:
    """Parse a ``state: "matched"`` offer.

    ``reject`` is optional: its absence marks a liveness-only offer.
    """
    session = _record_session(data, role, "offer")
    expires_in = _valid_int(data.get("expires_in"))
    if expires_in is None or expires_in < 0:
        raise _ConnectProtocolError("Connect offer is missing a valid 'expires_in'")
    peer = data.get("peer")
    if not isinstance(peer, dict):
        raise _ConnectProtocolError("Connect offer is missing 'peer'")
    counterpart = "writer" if role == "reader" else "reader"
    if peer.get("role") != counterpart:
        raise _ConnectProtocolError("Connect offer peer role is not the opposite role")
    peer_params = _str_str_dict(peer.get("params"), field_name="peer.params")
    accept = data.get("accept")
    if not isinstance(accept, dict):
        raise _ConnectProtocolError("Connect offer is missing 'accept'")
    accept_url = accept.get("url")
    if not isinstance(accept_url, str) or not accept_url:
        raise _ConnectProtocolError("Connect offer is missing the accept URL")
    reject = data.get("reject")
    if reject is None:
        reject_url: str | None = None
    else:
        if not isinstance(reject, dict):
            raise _ConnectProtocolError("Connect offer has an invalid 'reject'")
        raw_reject_url = reject.get("url")
        if not isinstance(raw_reject_url, str) or not raw_reject_url:
            raise _ConnectProtocolError("Connect offer is missing the reject URL")
        reject_url = raw_reject_url
    return _Offer(
        session=session,
        role=role,
        peer_role=counterpart,
        accept_url=accept_url,
        reject_url=reject_url,
        expires_in=expires_in,
        peer_params=peer_params,
    )


def _parse_outcome(
    data: dict[str, object],
    role: str,
    expected_session: str | None = None,
) -> _Outcome:
    """Parse a ``state: "dispatched"`` outcome.

    ``transfer`` is optional; its absence is a successful Connect-only result.
    """
    session = _record_session(data, role, "outcome")
    if expected_session is not None and session != expected_session:
        raise _ConnectProtocolError("Connect outcome session does not match the offer")

    peer = data.get("peer")
    peer_dict = peer if isinstance(peer, dict) else {}
    peer_params = _str_str_dict(peer_dict.get("params"), field_name="peer.params")
    peer_reply = _str_str_dict(peer_dict.get("reply"), field_name="peer.reply")

    transfer_data = data.get("transfer")
    transfer: _Transfer | None
    if transfer_data is None:
        transfer = None
    else:
        if not isinstance(transfer_data, dict):
            raise _ConnectProtocolError("Connect outcome has an invalid 'transfer'")
        url = transfer_data.get("url")
        access_token = transfer_data.get("access_token")
        expires_in = _valid_int(transfer_data.get("expires_in"))
        if not isinstance(url, str) or not url:
            raise _ConnectProtocolError("Connect transfer is missing 'url'")
        if not isinstance(access_token, str) or not access_token:
            raise _ConnectProtocolError("Connect transfer is missing 'access_token'")
        if expires_in is None or expires_in < 0:
            raise _ConnectProtocolError("Connect transfer is missing a valid 'expires_in'")
        transfer = _Transfer(url=url, access_token=access_token, expires_in=expires_in)

    return _Outcome(
        session=session,
        role=role,
        peer_params=peer_params,
        peer_reply=peer_reply,
        transfer=transfer,
    )


def _parse_connect_body(
    data: object,
    http_status: int,
    *,
    streamed: bool,
    role: str,
    expected_session: str | None = None,
    headers: typing.Mapping[str, str] | None = None,
    allow_offer: bool = False,
) -> _Offer | _Outcome | _Problem | _Expired:
    """Parse one Connect wait/decision body into a typed record.

    There is no offer/outcome split: a wait may now yield either an offer or an
    outcome, so wait callers pass ``allow_offer=True``; decision callers leave
    the default and a ``matched`` record raises :class:`_ConnectProtocolError`.
    A wait answered ``state: "expired"`` also becomes an :class:`_Expired`
    record and is likewise only valid for wait callers.  Problem objects are
    branched on ``type`` (a suffix outside the problem code grammar becomes
    ``unknown``) and offers/outcomes on ``state``.  Unknown members are ignored.

    ``data`` is the decoded JSON value or ``None`` when the body was empty or
    not JSON.  A non-Connect response with HTTP >= 400 becomes a ``_Problem``
    with ``type=None`` so status-based rules apply.  Valid JSON in an
    unexpected shape raises :class:`_ConnectProtocolError` (final).
    """
    header_map = {str(name).lower(): str(value) for name, value in (headers or {}).items()}

    if isinstance(data, dict):
        raw_type = data.get("type")
        if isinstance(raw_type, str):
            return _problem_from_payload(data, http_status, streamed=streamed, headers=header_map)
        state = data.get("state")
        if state == "matched":
            if not allow_offer:
                raise _ConnectProtocolError(
                    "Connect response offered a match where an outcome was expected",
                    status=http_status,
                )
            return _parse_offer(data, role)
        if state == "dispatched":
            return _parse_outcome(data, role, expected_session)
        if state == "expired":
            if not allow_offer:
                raise _ConnectProtocolError(
                    "Connect response reported an expired wait where an outcome was expected",
                    status=http_status,
                )
            if http_status != 200:
                raise _ConnectProtocolError("Connect expired wait must have HTTP status 200", status=http_status)
            body_headers = _lower_headers(data.get("headers"))
            raw_status = _valid_int(data.get("status"))
            return _Expired(
                status=raw_status if raw_status is not None else http_status,
                timeout_header=(header_map.get("zebrastream-timeout") or body_headers.get("zebrastream-timeout")),
            )
        if state is not None:
            raise _ConnectProtocolError("Connect response has an unknown 'state'", status=http_status)

    if http_status != 200:
        return _Problem(
            type=None,
            status=http_status,
            retry_after=_parse_retry_after(header_map.get("retry-after")),
        )
    raise _ConnectProtocolError(
        "Connect response is missing 'state'" if isinstance(data, dict) else "Connect response was not a JSON object",
        status=http_status,
    )


def _is_wellformed_problem(
    content_type: str | None,
    data: object,
    http_status: int,
    streamed: bool,
) -> bool:
    """Return whether *data* is a well-formed Connect problem.

    A well-formed problem has the problem content type
    (``application/problem+json``, or ``application/json`` on a streamed wait),
    is a JSON object, has a ``type`` starting with the Connect problem URN, and
    — when not streamed — a body ``status`` equal to *http_status*.  This is a
    separate predicate from parsing: an intermediary can return any shape, and
    the caller must still be able to act on the HTTP status alone.
    """
    if not isinstance(data, dict):
        return False
    media_type = (content_type or "").split(";", 1)[0].strip().lower()
    if media_type != "application/problem+json" and not (streamed and media_type == "application/json"):
        return False
    raw_type = data.get("type")
    if not isinstance(raw_type, str) or not raw_type.startswith(_PROBLEM_TYPE_PREFIX):
        return False
    if not streamed:
        return data.get("status") == http_status
    return True


def _validate_param_map(params: typing.Mapping[str, str], *, field_name: str) -> dict[str, str]:
    """Validate one outbound parameter map.

    Minimal client-side validation only: ``str`` keys and values, the key
    grammar ``[a-z0-9._-]{1,64}`` and no reserved ``zs.`` prefix.  The server
    remains the authority for everything else.
    """
    result: dict[str, str] = {}
    for key, value in params.items():
        if not isinstance(key, str) or not isinstance(value, str):
            raise ValueError(f"{field_name} must map str keys to str values")
        _check_param_key(key, field_name)
        result[key] = value
    return result


def _encode_json(payload: str) -> bytes:
    """Encode serialized JSON as UTF-8, rejecting lone surrogates."""
    try:
        return payload.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError("JSON body contains a lone surrogate and cannot be encoded as UTF-8") from exc


def _build_wait_body(params: typing.Mapping[str, str] | None) -> bytes | None:
    """Serialize a wait body (``{"params": {...}}``), or ``None`` when empty.

    Compact JSON, UTF-8 and ``ensure_ascii=False``, so non-ASCII
    values cost their UTF-8 length rather than an escape sequence.  Values are
    opaque strings and are not altered; callers must not put secrets in them.
    """
    if not params:
        return None
    validated = _validate_param_map(params, field_name="params")
    payload = json.dumps({"params": validated}, separators=(",", ":"), ensure_ascii=False)
    return _check_body_cap(_encode_json(payload))


def _check_body_cap(raw: bytes, cap: int = MAX_REQUEST_BODY_BYTES) -> bytes:
    """Raise ``ValueError`` when *raw* exceeds *cap* bytes; return *raw*.

    A body of exactly *cap* bytes is accepted; one byte more is rejected.
    """
    if len(raw) > cap:
        raise ValueError(f"request body is {len(raw)} bytes, over the {cap}-byte cap")
    return raw


def _build_decision_body(
    kind: typing.Literal["accept", "reject"],
    reply: typing.Mapping[str, str] | None = None,
    transfer: bool | None = None,
    message: str | None = None,
    retry_after: int | None = None,
) -> bytes | None:
    """Serialize one decision body, or ``None`` for none.

    ``kind`` is ``"accept"`` or ``"reject"``.  Defaults are omitted: an absent or
    empty ``reply`` and ``transfer`` in its default ``True`` state produce no
    members, so a bare accept (and a liveness-only accept) is body-less, as required
    (``{}`` is invalid there).  A reject never carries ``transfer``.  A
    ``message`` is at most 512 UTF-8 bytes and ``retry_after`` is an integer in
    ``0..86400``; invalid values raise ``ValueError``.  A body over the request
    body cap raises ``ValueError``.
    """
    payload: dict[str, object] = {}
    if kind == "accept":
        if message is not None or retry_after is not None:
            raise ValueError("an accept decision has no 'message' or 'retry_after'")
        if transfer is not None and not isinstance(transfer, bool):
            raise ValueError("transfer must be a boolean or None")
    elif kind == "reject":
        if transfer is not None:
            raise ValueError("a reject decision must not carry 'transfer'")
        if message is not None:
            if not isinstance(message, str):
                raise ValueError("message must be a string")
            if len(message.encode("utf-8")) > 512:
                raise ValueError("message is over the 512-byte UTF-8 limit")
            payload["message"] = message
        if retry_after is not None:
            if isinstance(retry_after, bool) or not isinstance(retry_after, int):
                raise ValueError("retry_after must be an integer number of seconds")
            if not 0 <= retry_after <= 86400:
                raise ValueError("retry_after must be between 0 and 86400 seconds")
            payload["retry_after"] = retry_after
    else:
        raise ValueError(f"unknown decision kind {kind!r}; expected 'accept' or 'reject'")
    if reply:
        payload["reply"] = _validate_param_map(reply, field_name="reply")
    if kind == "accept" and transfer is False:
        payload["transfer"] = False
    if not payload:
        return None
    return _check_body_cap(_encode_json(json.dumps(payload, separators=(",", ":"), ensure_ascii=False)))


def _has_timeout_cap(problem: _Expired, sent_timeout: int | None) -> bool:
    """Return True when a wait timeout record carries evidence of a server cap."""
    raw = problem.timeout_header
    if raw is None:
        return False
    try:
        cap = float(raw)
    except (TypeError, ValueError):
        return False
    if not math.isfinite(cap):
        return False
    if sent_timeout is None:
        return True
    return cap < sent_timeout


def _server_url_allowed(url: str, connect_api_url: str) -> bool:
    """Check the accept/dispatch/transfer URL scheme.

    HTTPS is always allowed; plain HTTP only when the configured Connect API is
    itself plain HTTP (local development).
    """
    try:
        target_scheme = yarl.URL(url, encoded=True).scheme
        base_scheme = yarl.URL(connect_api_url).scheme
    except (TypeError, ValueError):
        return False
    if target_scheme == "https":
        return True
    return target_scheme == "http" and base_scheme == "http"


def _session_from_outcome(
    outcome: _Outcome,
    *,
    stream_path: str,
    connect_api_url: str,
    now: float,
) -> ConnectSession | None:
    """Build a :class:`ConnectSession` from a dispatched outcome (pure).

    ``now`` is the monotonic receipt time of the record (``time.monotonic()``,
    the clock the sync facade and other consumers compare against); every
    relative ``expires_in`` is measured from it.

    Returns ``None`` when the outcome has no ``transfer``: such an outcome is a
    successful Connect-only result (a veto or no data phase), not a failed
    handshake.  :class:`PeerDeclinedTransferError` for a missing transfer is
    raised by the shortcut opener (:func:`_open_staged`) before the data phase.
    A transfer URL must pass the scheme check before its token is trusted.
    """
    transfer = outcome.transfer
    if transfer is None:
        return None
    if not _server_url_allowed(transfer.url, connect_api_url):
        raise ConnectionFailedError(
            retries=0,
            detail="refusing to use an insecure or invalid transfer URL",
            stream_path=stream_path,
            connect_api_url=connect_api_url,
        )
    return ConnectSession(
        stream_path=stream_path,
        url=transfer.url,
        token=transfer.access_token,
        expires_in=transfer.expires_in,
        received_at=now,
        session_id=outcome.session,
        peer_params=dict(outcome.peer_params),
        peer_reply=dict(outcome.peer_reply),
    )


async def _read_data_error(resp: aiohttp.ClientResponse) -> tuple[str | None, str | None]:
    """Read a bounded prefix of a Data API error body once; return ``(type, detail)``.

    The Data API is status-based: an error body may be a JSON
    ``{"type": "...", "detail": "..."}`` object, but a proxy HTML page or any
    other non-JSON text is not a message.  Non-JSON bodies therefore contribute
    nothing.  Only a *string* ``type`` counts (compared verbatim by the
    caller; no prefix or suffix matching is done).  A JSON ``detail`` is
    scrubbed, stripped of control/format characters and truncated before it
    can reach an exception message.
    """
    raw = await resp.content.read(_DATA_ERROR_BODY_LIMIT)
    value = _decode_json_body(raw)
    if not isinstance(value, dict):
        return None, None
    error_type = value.get("type")
    if not isinstance(error_type, str):
        error_type = None
    detail = value.get("detail")
    if isinstance(detail, str):
        detail = _safe_detail(detail).strip() or None
    else:
        detail = None
    return error_type, detail


def _actionable_auth_detail(detail: str | None) -> str | None:
    """Explain a ``401`` that says the single-use token was already spent.

    A reused transfer token can only be recovered from with a fresh handshake;
    the client never retries the request itself.  The added hint is static text
    (the server detail is already sanitized and bounded).
    """
    if detail and "already used" in detail.lower():
        return f"{detail}; the transfer token is single-use, start a new connection"
    return detail


def _data_control_line(raw: bytes) -> str:
    """Decode, scrub and sanitize one Data API control line or log line."""
    text = raw.decode(errors="replace").strip()
    return _safe_detail(text)


def _check_transfer_start(session: ConnectSession, *, connect_api_url: str) -> None:
    """Refuse to start the data request when the token is about to expire.

    The request must start before ``transfer.expires_in``
    elapses.  The token is single-use, so sending a request that will
    be rejected in transit both wastes the token and cannot be retried.  With
    ``TRANSFER_START_MARGIN`` or less left, fail before touching the wire; the
    caller recovers with a fresh handshake.
    """
    if session.remaining() <= TRANSFER_START_MARGIN:
        raise ConnectionFailedError(
            retries=0,
            detail=("transfer token expired before the data request could start; start a new connection"),
            stream_path=session.stream_path,
            connect_api_url=connect_api_url,
        )


def _role_for_mode(mode: str) -> str:
    """Map a wait ``mode`` to this peer's own record role.

    ``mode=read`` means "I am the reader", so the record ``role`` is
    ``"reader"``; ``mode=write`` gives ``"writer"``.
    """
    try:
        return {"read": "reader", "write": "writer"}[mode]
    except KeyError:
        raise ValueError(f"invalid mode {mode!r}; expected 'read' or 'write'") from None


def _keepalive_deadline(effective: float) -> float:
    """Return the per-read deadline in seconds: ``2*effective + slack``."""
    return 2 * effective + KEEPALIVE_DEADLINE_SLACK


def _parse_effective_keepalive(raw: str) -> float:
    """Parse the authoritative ``zebrastream-keepalive`` header value."""
    try:
        effective = float(raw)
    except (TypeError, ValueError):
        raise _ConnectBodyError("invalid keepalive header") from None
    if not math.isfinite(effective) or effective <= 0:
        raise _ConnectBodyError("invalid keepalive header")
    return effective


def _abort_response(resp: aiohttp.ClientResponse) -> None:
    """Abort the response transport without a graceful close."""
    try:
        connection = resp.connection
        protocol = connection.protocol if connection is not None else None
        if protocol is not None:
            protocol.abort()
    except Exception:
        pass


def _describe_aiohttp_error(exc: BaseException) -> str:
    """Describe a transport error without echoing URLs or credentials.

    aiohttp exceptions commonly embed the request URL (and therefore the
    dispatch token) in ``str(exc)``, so only the type name plus host/os_error
    are used for them.  Any other text is scrubbed of URLs and credentials.
    """
    parts = [type(exc).__name__]
    host = getattr(exc, "host", None)
    if host:
        parts.append(str(host))
    os_error = getattr(exc, "os_error", None)
    if os_error is not None:
        parts.append(str(os_error))
    elif not isinstance(exc, aiohttp.ClientError):
        text = str(exc).strip()
        if text:
            parts.append(_scrub_secrets(text))
    return f"network error ({': '.join(parts)})"


def _no_retry_session(**kwargs: typing.Any) -> aiohttp.ClientSession:
    """Return a ``ClientSession`` without aiohttp's transparent re-send.

    aiohttp retries an idempotent GET/PUT once on a dropped connection
    (``ClientSession._retry_connection``).  For Connect/Data requests that is
    wrong: a decision must never be resent, and a data GET or PUT would replay
    the one-shot access token -- a PUT would even resend an empty body because
    its generator was already consumed.
    """
    session = aiohttp.ClientSession(**kwargs)
    setattr(session, "_retry_connection", False)
    return session


def _data_request_timeout() -> aiohttp.ClientTimeout:
    """Return the timeout for one Data API request.

    The transfer is unbounded in total and read time, but a connect attempt
    must not hang forever.  ``CONNECT_SOCK_CONNECT_TIMEOUT`` is read at call
    time so tests can patch it.
    """
    return aiohttp.ClientTimeout(
        total=None,
        sock_connect=CONNECT_SOCK_CONNECT_TIMEOUT,
        sock_read=None,
    )


def _decision_window(expires_in: int) -> int:
    """Return the clamped decision window ``min(max(1, expires_in), DECISION_WINDOW_MAX)``."""
    return min(max(1, expires_in), DECISION_WINDOW_MAX)


def _repeat_delay() -> float:
    """Return the short back-off between identical decision PUTs.

    Module-level so tests can patch it to a deterministic tiny value.
    """
    return random.uniform(DECISION_REPEAT_BACKOFF_MIN, DECISION_REPEAT_BACKOFF_MAX)


async def _send_decision_once(
    http_session: aiohttp.ClientSession,
    target: yarl.URL,
    *,
    offer: _Offer,
    headers: dict[str, str],
    body: bytes | None,
) -> _DecisionAttempt:
    """Send one decision PUT and return its observed answer.

    Transport failures are captured, not raised; task cancellation aborts the
    response and re-raises; the response is always closed.
    """
    resp: aiohttp.ClientResponse | None = None
    status: int | None = None
    content_type: str | None = None
    data: object = None
    answer: _Outcome | _Problem | None = None
    transport_detail: str | None = None
    # Relative lifetimes are counted from the body's
    # receipt on the ``time.monotonic`` clock (the clock of
    # ``ConnectSession.received_at``), never from a later parse or from
    # the ``loop.time`` used for local deadlines.
    body_received_at: float | None = None

    try:
        resp = await http_session.put(
            target,
            headers=headers,
            data=body,
            allow_redirects=False,
            # A body-less accept must carry no Content-Type at all; the
            # explicit header above covers a body when there is one.
            skip_auto_headers={"Content-Type"},
        )
        status = resp.status
        content_type = resp.headers.get("Content-Type")
        if status == 204:
            # A successful reject: no body to parse.
            answer = _Problem(type=None, status=204)
        else:
            # ``content.read(n)`` returns after the first buffered
            # chunk, not at the end of the body, so a well-formed
            # problem delivered in several writes would be decoded as
            # a partial/empty body.  Drain the body to EOF, bounded by
            # the same cap as the wait reader.
            raw = bytearray()
            oversized = False
            async for chunk in resp.content.iter_any():
                if not chunk:
                    continue
                raw.extend(chunk)
                if len(raw) > MAX_CONNECT_BODY_SIZE:
                    oversized = True
                    break
            body_received_at = time.monotonic()
            if oversized:
                transport_detail = "decision response body too large"
            else:
                data = _decode_json_body(bytes(raw)) if raw else None
                if 200 <= status < 300 and data is None:
                    # A truncated or non-JSON 2xx cannot prove the
                    # decision was consumed: transport-class.
                    transport_detail = (
                        "truncated or invalid JSON decision response body" if raw else "empty decision response body"
                    )
                else:
                    try:
                        # allow_offer=False: an offer raises
                        # _ConnectProtocolError, so only an outcome or
                        # a problem is returned here.
                        answer = typing.cast(
                            "_Outcome | _Problem",
                            _parse_connect_body(
                                data,
                                status,
                                streamed=False,
                                role=offer.role,
                                expected_session=offer.session,
                                allow_offer=False,
                                headers=dict(resp.headers.items()),
                            ),
                        )
                    except _ConnectProtocolError:
                        if 200 <= status < 300:
                            transport_detail = "decision response has an unexpected shape"
                        else:
                            # A non-2xx answer that is not a usable
                            # Connect record is handled by status only.
                            answer = _Problem(
                                type=None,
                                status=status,
                                retry_after=_parse_retry_after(resp.headers.get("Retry-After")),
                            )
    except asyncio.CancelledError:
        # Cancelling a held decision only detaches it; the
        # caller decides whether to repeat, so do neither here.
        if resp is not None:
            _abort_response(resp)
        raise
    except (aiohttp.ClientError, ConnectionError, asyncio.TimeoutError, OSError) as exc:
        transport_detail = _describe_aiohttp_error(exc)
    finally:
        if resp is not None:
            resp.close()

    wellformed = False
    if answer is None:
        # ``answer`` is ``None`` exactly on a transport failure: a failed parse
        # above either leaves a status-only problem or sets a transport
        # detail, and a 2xx without a record is a transport failure.
        assert transport_detail is not None
    else:
        assert status is not None
        wellformed = _is_wellformed_problem(content_type, data, status, streamed=False)
    return _DecisionAttempt(
        status=status,
        answer=answer,
        wellformed=wellformed,
        transport_detail=transport_detail,
        received_at=body_received_at,
    )


async def _run_decision(
    offer: _Offer,
    kind: typing.Literal["accept", "reject"],
    *,
    received_at: float,
    connect_api_url: str,
    body: bytes | None = None,
    withdrawal: bool = False,
) -> _DecisionDone | _DecisionRejected | _DecisionAbandon | _DecisionFailed:
    """Submit one decision and repeat the identical PUT until ``2 * E`` after
    its first submission (at most ``3 * E`` after the offer).

    ``kind`` is ``"accept"`` (``offer.accept_url``) or ``"reject"``
    (``offer.reject_url``); a reject of a liveness-only offer raises
    ``ValueError``, as does a body on a liveness-only accept.
    ``received_at`` is the monotonic ``loop.time()`` at which the offer body was
    received; ``E = min(max(1, offer.expires_in), DECISION_WINDOW_MAX)`` is
    counted from it for the "first decision within ``E``" rule.  The client
    clamps the window because the server alone would otherwise decide how long a
    decision may block.  The caller is responsible for building ``body`` with
    :func:`_build_decision_body`.

    ``withdrawal`` marks a reject that withdraws this client's own recorded
    accept.  It is a new decision: its repeat horizon still starts at its
    first submission, but the offer's original ``E`` window no longer gates it,
    because a client may change its mind later while the session is still open.

    Every request is the same PUT to the same URL with the same bytes: no
    parsing or rewriting of the URL, no added query members, no
    ``Authorization`` header, and redirects are never followed.  The answer is
    classified with :func:`_classify_decision_answer`;
    transport failures, ``429``/``503``/other ``5xx`` and untrusted answers are
    repeated, while a final answer stops.  A first decision after ``E`` has
    elapsed is not sent at all.

    The repeat horizon is ``2 * E`` after the *first submission* of this
    decision, not after the offer was received.  A late
    first decision (still within ``E``) can therefore keep repeating past
    ``2 * E`` after the offer, for at most ``3 * E`` after it.  The horizon only
    gates *starting* a repeat.  An in-flight PUT is never cancelled at the
    horizon: its read timeout of ``2 * E`` is the only bound,
    because a held accept can legitimately stay silent until about ``E`` plus the
    server grace.  A plain task cancellation re-raises without sending a reject
    or another repeat; there is no response object for a held accept
    that has not answered yet, and aiohttp closes the connection when the
    request task is cancelled.  An explicit application cancel is handled by
    :func:`_run_accepted_decision`, which withdraws the accept with a reject instead.

    The returned result is one of :class:`_DecisionDone`,
    :class:`_DecisionRejected`, :class:`_DecisionAbandon` (the caller starts a
    fresh handshake) or :class:`_DecisionFailed` (the caller raises).  No URL,
    token or exception object ever reaches a result or a log line.
    """
    if kind not in ("accept", "reject"):
        raise ValueError(f"unknown decision kind {kind!r}; expected 'accept' or 'reject'")
    url = offer.accept_url if kind == "accept" else offer.reject_url
    if url is None:
        raise ValueError("a liveness-only offer has no reject URL")
    if offer.reject_url is None and body is not None:
        raise ValueError("a liveness-only offer must be answered with a body-less accept")
    if not _server_url_allowed(url, connect_api_url):
        return _DecisionFailed("refusing to send a decision over an insecure or invalid URL")
    target = yarl.URL(url, encoded=True)

    window = _decision_window(offer.expires_in)
    if window != max(1, offer.expires_in):
        logger.warning(
            "Connect offer decision window %s s exceeds the client maximum; clamping to %s s",
            offer.expires_in,
            DECISION_WINDOW_MAX,
        )
    horizon = 2 * window
    loop = asyncio.get_running_loop()
    if not withdrawal and loop.time() - received_at >= window:
        # A first decision after ``E`` is not submitted at all; the
        # server would answer 410 session-gone, but there is no point sending
        # it.  A withdrawal is exempt: it is a new decision.
        return _DecisionAbandon("decision window elapsed before the decision was sent")
    # The repeat horizon is anchored at the first
    # submission of this decision, not at the offer's receipt.  Record it
    # before the first request so a late first decision can still repeat for
    # the full ``2 * E``.
    first_submit_at = loop.time()

    headers = {
        "Accept": "application/json, application/problem+json",
        "Accept-Encoding": "identity",
    }
    if body is not None:
        headers["Content-Type"] = "application/json"

    # Every decision PUT has a read timeout of ``2 * E``.  A held
    # accept is legitimately silent for up to ``E`` plus the server grace, so a
    # deadline derived from ``E`` alone would abort it.  ``connect_timeout``
    # never applies here.
    timeout = aiohttp.ClientTimeout(
        total=None,
        sock_connect=DECISION_SOCK_CONNECT_TIMEOUT,
        sock_read=2 * window,
    )
    http_session = _no_retry_session(timeout=timeout)

    attempts = 0
    replaced_repeats = 0
    last_status: int | None = None
    last_code: str | None = None
    last_detail: str | None = None

    def _abandon(reason: str, *, retry_after: float | None = None) -> _DecisionAbandon:
        return _DecisionAbandon(
            reason=_scrub_secrets(reason),
            status=last_status,
            error_code=last_code,
            detail=last_detail,
            retry_after=retry_after,
        )

    def _fail(reason: str) -> _DecisionFailed:
        return _DecisionFailed(
            reason=_scrub_secrets(reason),
            status=last_status,
            error_code=last_code,
            detail=last_detail,
        )

    try:
        while True:
            # The first PUT is already guarded by the ``window`` check above and
            # there is no await between the two, so only repeats need the
            # horizon gate here.  The horizon is ``2 * E`` after the first
            # submission, not after the offer.  It only
            # stops a repeat from starting; an in-flight request is bounded by
            # its own read timeout.
            if attempts > 0 and loop.time() - first_submit_at >= horizon:
                return _abandon("repeat horizon of 2*E after the first submission passed")

            attempts += 1
            logger.debug(
                "Connect decision %s (session %s, role %s, attempt %d)",
                kind,
                offer.session,
                offer.role,
                attempts,
            )

            attempt = await _send_decision_once(
                http_session,
                target,
                offer=offer,
                headers=headers,
                body=body,
            )
            status = attempt.status
            answer = attempt.answer
            reason = ""
            if answer is None:
                last_status = status
                last_code = None
                last_detail = _scrub_secrets(attempt.transport_detail) if attempt.transport_detail else None
                action = _classify_decision_answer(None, kind=kind, http_status=status or 0, wellformed=False)
            else:
                http_status = typing.cast(int, status)
                action = _classify_decision_answer(
                    answer,
                    kind=kind,
                    http_status=http_status,
                    wellformed=attempt.wellformed,
                )
                problem = answer if isinstance(answer, _Problem) else None
                if problem is not None:
                    reason, last_status, last_code, last_detail = _decision_problem_fields(
                        problem, wellformed=attempt.wellformed
                    )
                else:
                    last_status, last_code, last_detail = http_status, None, None
            logger.debug(
                "Connect decision %s answer (session %s, role %s, attempt %d): HTTP %s%s",
                kind,
                offer.session,
                offer.role,
                attempts,
                status if status is not None else "none",
                f" {last_code}" if last_code else "",
            )

            if action is _DecisionAction.DONE:
                outcome = answer if isinstance(answer, _Outcome) else None
                if outcome is not None:
                    logger.info(
                        "Connect decision %s dispatched (session %s, role %s)",
                        kind,
                        offer.session,
                        offer.role,
                    )
                return _DecisionDone(outcome, received_at=attempt.received_at)

            if action is _DecisionAction.REJECTED:
                assert isinstance(answer, _Problem)
                return _DecisionRejected(answer)

            if action is _DecisionAction.ABANDON:
                return _abandon(reason)

            if action is _DecisionAction.FAIL_FINAL:
                return _fail(reason)

            if action is _DecisionAction.REPEAT_REPLACED:
                replaced_repeats += 1
                if replaced_repeats > DECISION_REPLACED_REPEATS:
                    return _fail(f"{reason}; no newer request of this client is outstanding")
                await asyncio.sleep(_repeat_delay())
                continue

            if action is _DecisionAction.REPEAT_AFTER:
                retry_after = answer.retry_after if isinstance(answer, _Problem) else None
                delay = max(retry_after or 0.0, _repeat_delay())
                current = loop.time()
                if current - first_submit_at + delay >= horizon:
                    return _abandon(
                        f"retry-after of {delay:g} s would pass the 2*E horizon after the first submission",
                        retry_after=retry_after if retry_after is not None else delay,
                    )
                logger.debug(
                    "Connect decision %s (session %s, role %s): repeating in %.2f s",
                    kind,
                    offer.session,
                    offer.role,
                    delay,
                )
                await asyncio.sleep(delay)
                continue

            # _DecisionAction.REPEAT (transport failure, 204 on an accept, an
            # outcome on a reject URL, a non-final 5xx, ...).
            await asyncio.sleep(_repeat_delay())
            continue
    finally:
        await http_session.close()


async def _run_withdrawal(
    offer: _Offer,
    *,
    connect_api_url: str,
) -> _DecisionDone | _DecisionRejected | _DecisionAbandon | _DecisionFailed:
    """Send the withdrawal reject for an already-recorded accept.

    Used when the explicit-cancel path arrives after the held accept task has
    already been cancelled (for example the synchronous facade cancels the
    connect task from another thread).  The reject still withdraws the recorded
    accept while the session is open; its repeat horizon starts at this first
    submission.
    """
    body = _build_decision_body("reject", message=WITHDRAWAL_MESSAGE)
    return await _run_decision(
        offer,
        "reject",
        received_at=asyncio.get_running_loop().time(),
        connect_api_url=connect_api_url,
        body=body,
        withdrawal=True,
    )


async def _run_accepted_decision(
    offer: _Offer,
    *,
    received_at: float,
    connect_api_url: str,
    body: bytes | None,
    cancel_event: asyncio.Event,
) -> _DecisionDone | _DecisionRejected | _DecisionAbandon | _DecisionFailed | _DecisionWithdrawn:
    """Run the accept, withdrawing it when ``cancel_event`` is set.

    A full-offer accept can be held for about one decision window plus the server
    grace.  When ``cancel_event`` is set during that hold, the client withdraws
    the accept by sending a reject to ``offer.reject_url`` while the held accept stays
    attached: the reject answers ``204``, the held accept answers ``withdrawn``, and
    the counterpart gets ``rejected``.  The reject repeats on the same rules and
    with its own horizon (:func:`_run_decision`, ``withdrawal=True``).

    Whichever of dispatch and withdrawal reaches the server first wins.  If the
    accept yields an outcome, the reject answers ``already-decided`` and the
    outcome stands.  If the accept answers ``withdrawn``, the session result comes
    from the reject request.  A liveness-only offer has no reject URL: an
    explicit cancel simply detaches the held accept and returns
    :class:`_DecisionWithdrawn` without sending a reject.

    Plain task cancellation (shutdown, timeouts, ``asyncio`` cancel) never sets
    ``cancel_event``; both requests are cancelled and ``CancelledError`` is
    re-raised, so it stays a detach.  The event is always created by
    :class:`Offer`; it cannot arrive pre-set because the state transition to
    ``accepting`` happens synchronously before this coroutine starts.
    """
    accept_task = asyncio.create_task(
        _run_decision(
            offer,
            "accept",
            received_at=received_at,
            connect_api_url=connect_api_url,
            body=body,
        )
    )
    cancel_task = asyncio.create_task(cancel_event.wait())
    reject_task: asyncio.Task[_DecisionDone | _DecisionRejected | _DecisionAbandon | _DecisionFailed] | None = None
    try:
        await asyncio.wait({accept_task, cancel_task}, return_when=asyncio.FIRST_COMPLETED)

        if accept_task.done():
            # The accept already has its final answer (dispatch won): a
            # withdrawal is pointless.  Do not send a reject that could only
            # answer ``already-decided``.
            return accept_task.result()

        if offer.reject_url is None:
            # A liveness-only offer cannot be withdrawn.  Stop the held accept
            # (detach) and report the local cancel.
            accept_task.cancel()
            await asyncio.gather(accept_task, return_exceptions=True)
            return _DecisionWithdrawn(offer.session)

        reject_task = asyncio.create_task(
            _run_withdrawal(
                offer,
                connect_api_url=connect_api_url,
            )
        )
        # Keep the held accept in flight: the server answers it ``withdrawn`` (or,
        # if dispatch won, the accept already carries the outcome).
        accept_result = await accept_task
        reject_result = await reject_task

        if isinstance(accept_result, _DecisionDone) and accept_result.outcome is not None:
            # Dispatch won the race; the reject's ``already-decided`` is final.
            return accept_result
        if isinstance(reject_result, _DecisionDone):
            # The reject answered 204: the accept was withdrawn.
            return _DecisionWithdrawn(offer.session)
        if isinstance(accept_result, _DecisionFailed) and accept_result.error_code == "withdrawn":
            # The held accept proved the withdrawal; the session result is on the
            # reject request (for example ``session-gone`` after the session
            # ended, or a transport failure at the reject's horizon).
            return reject_result
        # The accept is the authoritative answer for anything else (for example
        # the counterpart rejected at the same time).
        return accept_result
    except asyncio.CancelledError:
        accept_task.cancel()
        pending: set[asyncio.Task[typing.Any]] = {accept_task}
        if reject_task is not None:
            reject_task.cancel()
            pending.add(reject_task)
        await asyncio.gather(*pending, return_exceptions=True)
        raise
    finally:
        if not cancel_task.done():
            cancel_task.cancel()


def _validate_keepalive_interval(value: int | None) -> bool:
    """Validate ``keepalive_interval`` and return whether heartbeats are on."""
    if value is None:
        return False
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("keepalive_interval must be a non-negative integer number of seconds, or None/0 to disable")
    if value < 0:
        raise ValueError("keepalive_interval must not be negative; use None or 0 to disable heartbeats")
    return value > 0


def _validate_stream_path(stream_path: str) -> None:
    """Apply the minimal client-side stream-address check.

    The server remains the authority for the full address grammar; the client
    only rejects addresses it cannot build a request from: empty, without a
    leading ``/`` or with a trailing ``/``.
    """
    if not isinstance(stream_path, str) or not stream_path:
        raise ValueError("stream_path must be a non-empty string")
    if not stream_path.startswith("/"):
        raise ValueError(f"stream_path {stream_path!r} must start with '/'")
    if stream_path.endswith("/"):
        raise ValueError(f"stream_path {stream_path!r} must not end with '/'")


async def _read_streamed_body(
    resp: aiohttp.ClientResponse,
    header_time: float,
    effective: float | None,
    on_healthy: typing.Callable[[], None],
) -> object | None:
    """Read one Connect body: optional heartbeat wait, then one JSON value.

    With an ``effective`` interval this is a streamed wait: leading whitespace
    heartbeats followed by one JSON object.  Without one (plain non-streamed
    response) the same reader is used with no read deadline.

    Returns the decoded JSON value, or ``None`` for an empty/non-JSON response
    that can only be described by its HTTP status (a proxy error page).  The
    caller parses the value with :func:`_parse_connect_body`, because the
    expected shape (offer vs dispatch) is only known there.
    """
    streamed = effective is not None
    deadline = None if effective is None else _keepalive_deadline(effective)
    iterator = resp.content.iter_any().__aiter__()
    buffer = bytearray()
    skipping_whitespace = True
    healthy_reported = False
    loop = asyncio.get_running_loop()

    def _completed_body() -> object | None:
        """Return the JSON value already buffered, if it parses completely."""
        if not buffer:
            return None
        return _decode_json_body(bytes(buffer))

    while True:
        try:
            if deadline is None:
                chunk = await iterator.__anext__()
            else:
                chunk = await asyncio.wait_for(iterator.__anext__(), timeout=deadline)
        except StopAsyncIteration:
            break
        except aiohttp.ServerTimeoutError as exc:
            raise _NetworkError(_describe_aiohttp_error(exc)) from None
        except asyncio.TimeoutError as exc:
            body = _completed_body()
            if body is not None:
                return body
            _abort_response(resp)
            raise _HeartbeatMissed(f"no heartbeat for {deadline:g} s") from exc
        except (aiohttp.ClientError, ConnectionError) as exc:
            # The body end may be lost even though the JSON value was delivered.
            body = _completed_body()
            if body is not None:
                return body
            raise _NetworkError(_describe_aiohttp_error(exc)) from None

        if not chunk:
            continue
        if effective is not None and not healthy_reported and loop.time() - header_time >= effective:
            healthy_reported = True
            on_healthy()
        data = bytes(chunk)
        if skipping_whitespace:
            data = data.lstrip(_LEADING_WHITESPACE)
            if not data:
                continue
            skipping_whitespace = False
        buffer.extend(data)
        if len(buffer) > MAX_CONNECT_BODY_SIZE:
            _abort_response(resp)
            raise _ConnectBodyError("response body too large")

    parsed = _completed_body()
    if parsed is not None:
        return parsed
    if not streamed and resp.status != 200:
        return None
    raise _ConnectBodyError("truncated or invalid JSON response body" if buffer else "empty response body")


def _problem_detail(problem: _Problem) -> str | None:
    """Describe a problem for an exception without echoing untrusted text.

    A non-Connect answer (``type is None``: a proxy error page or a plain
    HTTP status) contributes no body text at all; the caller reports its
    HTTP status instead.  For a typed Connect problem the whole joined
    ``detail`` and ``errors`` text is scrubbed of credentials and peer
    control/format characters and bounded as one message.
    """
    if problem.type is None:
        return None
    parts: list[str] = []
    if problem.detail:
        parts.append(problem.detail)
    parts.extend(problem.field_errors)
    text = _safe_detail("; ".join(parts))
    return text or None


def _problem_reason(problem: _Problem) -> str:
    reason = f"HTTP {problem.status}"
    if problem.type:
        reason += f" {problem.type}"
    return reason


def _compose_detail(reason: str, detail: str | None) -> str:
    """Put the decision's own reason in front of any server detail."""
    return f"{reason}: {detail}" if detail else reason


def _unexpected_error(
    exc: Exception,
    *,
    retries: int,
    last_error: Exception | None,
    stream_path: str,
    connect_api_url: str,
) -> ConnectionFailedError:
    """Map an unexpected exception to a :class:`ConnectionFailedError`."""
    logger.debug("Connect failed unexpectedly (%s)", type(exc).__name__)
    # Never store an aiohttp exception: its text (and the cause chain) can
    # embed the request URL, including a decision or transfer token.
    if last_error is not None:
        internal: Exception = last_error
    elif isinstance(exc, (aiohttp.ClientError, ConnectionError, OSError)):
        internal = _NetworkError(_describe_aiohttp_error(exc))
    else:
        internal = _NetworkError(_scrub_secrets(str(exc)) or type(exc).__name__)
    return ConnectionFailedError(
        retries=retries,
        last_error=internal,
        stream_path=stream_path,
        connect_api_url=connect_api_url,
    )


def _rejected_error(
    problem: _Problem,
    *,
    retries: int,
    last_error: Exception | None,
    stream_path: str,
    connect_api_url: str,
) -> PeerRejectedError:
    """Build a :class:`PeerRejectedError` from a ``rejected`` problem.

    Shared by the wait path (a problem answered on a wait) and the decision
    path (a held decision answered ``rejected``); both carry the same
    untrusted peer fields and optional ``retry_after`` hint.
    """
    return PeerRejectedError(
        peer_message=problem.peer_message,
        peer_role=problem.peer_role,
        peer_params=problem.peer_params,
        peer_reply=problem.peer_reply,
        retry_after=problem.retry_after,
        retries=retries,
        last_error=last_error,
        status=problem.status,
        detail=_problem_detail(problem),
        stream_path=stream_path,
        connect_api_url=connect_api_url,
    )


# ============================================================================
# Staged Connect API
# ============================================================================
#
# The Connect handshake as explicit stages: a Connector waits for a peer and
# yields an Offer (the ``matched`` record); deciding the offer yields an
# Outcome (the ``dispatched`` record); the outcome's transfer opens the data
# phase (AsyncReader.open / AsyncWriter.open).  open_reader / open_writer
# compose these stages for the common case.  Peer maps are untrusted raw text
# throughout; escaping/bounding them for a display medium is the caller's job.


# The fixed, secret-free message an undecided offer is rejected with when its
# context manager exits, or when a ``decide`` callable raises.
UNDECIDED_REJECT_MESSAGE = "offer not accepted"


@dataclass(frozen=True)
class Outcome:
    """A ``dispatched`` Connect record: the result of an accepted offer.

    ``transfer`` is ``None`` when no data phase follows (the peer vetoed the
    transfer, or both sides asked for a Connect-only exchange); that is a
    normal result here, not an error.  Otherwise it carries everything the data
    phase needs; pass the outcome to :meth:`AsyncReader.open` /
    :meth:`AsyncWriter.open` before :meth:`remaining` reaches zero.
    """

    stream_path: str
    session: str
    role: str
    peer_params: dict[str, str] = field(default_factory=dict)
    peer_reply: dict[str, str] = field(default_factory=dict)
    transfer: ConnectSession | None = field(default=None, repr=False)
    connect_api_url: str = DEFAULT_ZEBRASTREAM_CONNECT_API_URL
    # Single-use guard (a transfer token is used once): set to
    # ``[True]`` when a data object built by ``open()`` sends the data request.
    _consumed: list[bool] = field(default_factory=list, init=False, repr=False, compare=False)

    def remaining(self, now: float | None = None) -> float:
        """Seconds left to start the data request (``0.0`` without a transfer)."""
        if self.transfer is None:
            return 0.0
        return self.transfer.remaining(now)


def _public_outcome(
    outcome: _Outcome,
    *,
    stream_path: str,
    connect_api_url: str,
    received_at: float,
) -> Outcome:
    """Build the public :class:`Outcome` from a parsed ``_Outcome`` (pure).

    ``received_at`` is the monotonic receipt time of the record.  A record
    without a transfer yields an outcome with ``transfer=None``.
    """
    return Outcome(
        stream_path=stream_path,
        session=outcome.session,
        role=outcome.role,
        peer_params=dict(outcome.peer_params),
        peer_reply=dict(outcome.peer_reply),
        transfer=_session_from_outcome(
            outcome,
            stream_path=stream_path,
            connect_api_url=connect_api_url,
            now=received_at,
        ),
        connect_api_url=connect_api_url,
    )


class _OfferConnector(typing.Protocol):
    """The part of :class:`Connector` an :class:`Offer` relies on."""

    _role: str
    _connect_api_url: str
    _stream_path: str

    def _record_loss(
        self,
        *,
        reason: str,
        status: int | None = None,
        error_code: str | None = None,
        detail: str | None = None,
        retry_after: float | None = None,
    ) -> None: ...


_OfferResultT = typing.TypeVar("_OfferResultT")


class Offer:
    """A ``matched`` Connect record awaiting this peer's decision.

    Decide exactly once, within :meth:`remaining` seconds: :meth:`accept`,
    :meth:`reject`, or (while an accept is held) :meth:`withdraw` from another
    task.  A second decision raises :class:`OfferDecidedError`.

    Used as an async context manager, leaving the block undecided rejects the
    offer with :data:`UNDECIDED_REJECT_MESSAGE`; an exception while an accept
    is in flight withdraws it; a plain task cancellation only detaches (the
    server resolves the session).

    A liveness-only offer (:attr:`liveness_only`) is the answer to an auto
    wait when the peer has already accepted: there is nothing to reject.  It
    can only be accepted, and only with a bare :meth:`accept` (no ``reply`` or
    ``transfer``).  Leaving it undecided -- by :meth:`withdraw`, or by leaving
    ``async with offer`` without accepting -- sends nothing and lets the
    session expire.
    """

    def __init__(
        self,
        offer: _Offer,
        *,
        connector: _OfferConnector,
        received_at: float,
    ) -> None:
        self._offer = offer
        self._connector = connector
        self._received_at = received_at
        # undecided -> accepting -> decided (a reject goes straight to decided).
        self._state: typing.Literal["undecided", "accepting", "decided"] = "undecided"
        self._cancel_event = asyncio.Event()
        self._settled = asyncio.Event()
        # The accept task was cancelled after submission: its accept may be recorded.
        self._detached = False

    @property
    def session(self) -> str:
        return self._offer.session

    @property
    def role(self) -> str:
        return self._offer.role

    @property
    def peer_role(self) -> str:
        return self._offer.peer_role

    @property
    def liveness_only(self) -> bool:
        """Whether the peer already accepted and this offer has no reject URL.

        A liveness-only offer has nothing to reject: accept it with a bare
        :meth:`accept`, or leave it undecided and let the session expire.
        """
        return self._offer.reject_url is None

    @property
    def peer_params(self) -> dict[str, str]:
        """The peer's raw, untrusted wait ``params`` (a copy)."""
        return dict(self._offer.peer_params)

    @property
    def expires_in(self) -> int:
        """The decision window ``E`` in seconds: the raw server value.

        :meth:`remaining` clamps it to ``[1, DECISION_WINDOW_MAX]``.
        """
        return self._offer.expires_in

    def remaining(self, now: float | None = None) -> float:
        """Seconds left to submit the first decision (monotonic ``loop.time()``)."""
        if now is None:
            try:
                now = asyncio.get_running_loop().time()
            except RuntimeError:
                now = time.monotonic()
        window = _decision_window(self._offer.expires_in)
        return max(0.0, self._received_at + window - now)

    def _error_fields(self) -> dict[str, typing.Any]:
        return {
            "stream_path": self._connector._stream_path,
            "connect_api_url": self._connector._connect_api_url,
        }

    async def accept(self, *, reply: typing.Mapping[str, str] | None = None, transfer: bool = True) -> Outcome:
        """Accept the offer and return the dispatched :class:`Outcome`.

        ``reply`` is sent as the accept ``reply`` map (validated and
        cap-checked before the wire).  ``transfer=False`` asks for a
        Connect-only exchange.

        On a liveness-only offer (:attr:`liveness_only`) the accept must be
        body-less: passing ``reply`` or ``transfer=False`` raises
        ``ValueError`` and leaves the offer undecided.

        Raises:
            ValueError: Invalid ``reply``, non-bool ``transfer``, an over-cap
                body, or a non-bare accept of a liveness-only offer.
            OfferDecidedError: The offer was already decided.
            PeerRejectedError: The peer rejected the match.
            WithdrawnError: :meth:`withdraw` withdrew this accept.
            OfferLostError: The server abandoned the session (retryable).
            ConnectionFailedError: A final decision failure, or an unexpected
                error (mapped, never raw).
        """
        # Validate everything before the try: argument errors are the caller's
        # (ValueError) and must not be masked.  Inside the try, any other
        # exception -- including a ValueError raised by the network layer, whose
        # text could carry the decision URL -- is mapped to a scrubbed error.
        if self._state != "undecided":
            raise OfferDecidedError("accept", current_state=self._state)
        if not isinstance(transfer, bool):
            raise ValueError(f"transfer must be a bool, got {type(transfer).__name__}")
        if self._offer.reject_url is None and (reply or not transfer):
            if reply:
                _validate_param_map(reply, field_name="reply")
            raise ValueError(
                "a liveness-only offer must be accepted with a bare accept; reply and transfer are not allowed"
            )
        body = _build_decision_body("accept", reply=reply, transfer=None if transfer else False)
        return await self._mapped(self._accept(body))

    async def _mapped(self, awaitable: typing.Awaitable[_OfferResultT]) -> _OfferResultT:
        try:
            return await awaitable
        except ZebraStreamError:
            raise
        except Exception as exc:
            raise self._unexpected(exc) from None

    def _unexpected(self, exc: Exception) -> ConnectionFailedError:
        return _unexpected_error(exc, retries=0, last_error=None, **self._error_fields())

    def _failed_error(self, result: _DecisionFailed) -> ConnectionFailedError:
        return ConnectionFailedError(
            retries=0,
            status=result.status,
            error_code=result.error_code,
            detail=_compose_detail(result.reason, result.detail),
            **self._error_fields(),
        )

    async def _accept(self, body: bytes | None) -> Outcome:
        connector = self._connector
        fields = self._error_fields()
        self._state = "accepting"
        try:
            result = await _run_accepted_decision(
                self._offer,
                received_at=self._received_at,
                connect_api_url=connector._connect_api_url,
                body=body,
                cancel_event=self._cancel_event,
            )
        except asyncio.CancelledError:
            # A plain cancellation detaches; the accept may already be recorded.
            self._detached = True
            raise
        finally:
            self._state = "decided"
            self._settled.set()

        session_id = self._offer.session or None
        dispatched = isinstance(result, _DecisionDone) and result.outcome is not None
        if isinstance(result, _DecisionWithdrawn) or (self._cancel_event.is_set() and not dispatched):
            # An explicit withdraw never surfaces as a loss or a peer rejection.
            logger.info("Connect accept withdrawn locally (session %s)", self._offer.session)
            raise WithdrawnError(session_id=session_id, retries=0, **fields)
        if isinstance(result, _DecisionDone):
            outcome = result.outcome
            if outcome is None:
                raise ConnectionFailedError(
                    retries=0, detail="the accept was answered without a dispatched outcome", **fields
                )
            logger.info("Connect dispatched on decision (session %s)", outcome.session)
            return _public_outcome(
                outcome,
                stream_path=connector._stream_path,
                connect_api_url=connector._connect_api_url,
                received_at=(result.received_at if result.received_at is not None else time.monotonic()),
            )
        if isinstance(result, _DecisionRejected):
            raise _rejected_error(result.problem, retries=0, last_error=None, **fields)
        if isinstance(result, _DecisionAbandon):
            # The caller decides whether to wait again.
            detail = _compose_detail(result.reason, result.detail)
            logger.warning("Connect decision abandoned (%s)", result.reason)
            connector._record_loss(
                reason=result.reason,
                status=result.status,
                error_code=result.error_code,
                detail=detail,
                retry_after=result.retry_after,
            )
            raise OfferLostError(
                session_id=session_id,
                retries=0,
                status=result.status,
                error_code=result.error_code,
                detail=f"{detail}; the server abandoned the offer; call wait() again",
                **fields,
            )
        raise self._failed_error(result)

    async def reject(
        self,
        message: str | None = None,
        *,
        retry_after: int | None = None,
        reply: typing.Mapping[str, str] | None = None,
    ) -> None:
        """Reject the offer.

        A liveness-only offer has nothing to reject (:attr:`liveness_only`):
        this raises ``ValueError`` and the offer stays undecided; accept it
        instead.

        Raises:
            ValueError: Invalid ``message``/``retry_after``/``reply`` or an
                over-cap body, or a reject of a liveness-only offer.
            OfferDecidedError: The offer was already decided.
            ConnectionFailedError: A final decision failure, or an unexpected
                error (mapped, never raw).
        """
        # Validate everything before the try (see accept()).
        if self._state != "undecided":
            raise OfferDecidedError("reject", current_state=self._state)
        body = _build_decision_body("reject", reply=reply, message=message, retry_after=retry_after)
        if self._offer.reject_url is None:
            raise ValueError("a liveness-only offer has nothing to reject; accept it instead")
        await self._mapped(self._reject(body))

    async def _reject(self, body: bytes | None) -> None:
        connector = self._connector
        self._state = "decided"
        self._settled.set()
        result = await _run_decision(
            self._offer,
            "reject",
            received_at=self._received_at,
            connect_api_url=connector._connect_api_url,
            body=body,
        )
        if isinstance(result, _DecisionDone):
            return
        if isinstance(result, (_DecisionRejected, _DecisionAbandon)):
            # The session is gone or the peer rejected first: resolved either way.
            logger.debug("Reject of session %s found the session already resolved", self._offer.session)
            return
        raise self._failed_error(result)

    async def withdraw(self) -> None:
        """Withdraw this offer's decision (explicit application cancel).

        On a held accept, the pending :meth:`accept` raises
        :class:`WithdrawnError`.  On an undecided offer, the offer is marked
        decided (a later :meth:`accept` raises :class:`OfferDecidedError`) and
        the peer is released with a withdrawal reject.  If the accepting task
        was cancelled after submission, its possibly recorded accept is
        withdrawn the same way.  A no-op once the decision has resolved.

        A liveness-only offer (:attr:`liveness_only`) has nothing to reject:
        the peer already accepted.  An undecided liveness-only offer is marked
        decided without sending anything (the peer already accepted; leaving it
        undecided without accepting lets the session expire); a held accept is
        detached the same way with no reject.
        """
        send_reject = False
        if self._state == "undecided":
            self._state = "decided"
            self._settled.set()
            if self.liveness_only:
                # The peer already accepted: nothing to send, and leaving the
                # offer undecided lets the session expire.
                return
            send_reject = True
        elif self._state == "accepting":
            # _run_accepted_decision sends the withdrawal reject and the held
            # accept settles with WithdrawnError (or the dispatched outcome).
            self._cancel_event.set()
            await self._settled.wait()
        if not (send_reject or self._detached):
            return
        # Undecided, or the accepting task was cancelled (before or while we
        # waited): the accept may be recorded, so withdraw it with a reject.
        self._detached = False
        if self._offer.reject_url is None:
            # A liveness-only offer has no reject URL: nothing to send.
            return
        connector = self._connector
        try:
            await _run_withdrawal(
                self._offer,
                connect_api_url=connector._connect_api_url,
            )
        except Exception:
            logger.debug("Withdrawal of an offer failed", exc_info=True)

    async def __aenter__(self) -> Offer:
        return self

    async def __aexit__(self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: object) -> None:
        if exc_type is not None and issubclass(exc_type, asyncio.CancelledError):
            # Plain task cancellation detaches: no reject, the server resolves it.
            return
        if self._detached:
            # Detached by e.g. a ``wait_for`` timeout caught inside the block:
            # the accept may be recorded, so always withdraw it on exit.
            await self.withdraw()
            return
        if self._state == "accepting":
            # In flight: an error leaving the block withdraws the accept.
            if exc_type is not None:
                await self.withdraw()
            return
        if self._state != "undecided":
            return
        if self.liveness_only:
            # The peer already accepted: there is nothing to reject and no
            # request to send.  Leaving the offer undecided lets the session
            # expire; mark it decided so a later decision raises.
            await self.withdraw()
            return
        try:
            await self.reject(UNDECIDED_REJECT_MESSAGE)
        except Exception:
            if exc_type is None:
                raise
            logger.debug("Rejecting an undecided offer failed while another error propagates", exc_info=True)


@dataclass(frozen=True)
class _ReceivedOffer:
    """A parsed offer plus the ``loop.time()`` of its body's receipt."""

    offer: _Offer
    received_at: float


@dataclass(frozen=True)
class _ReceivedOutcome:
    """A dispatched outcome delivered on a wait, with its receipt time.

    ``received_at`` is on the ``time.monotonic`` clock (the clock the data
    phase's :meth:`ConnectSession.remaining` compares against).
    """

    outcome: _Outcome
    received_at: float


@dataclass(frozen=True)
class _PendingLoss:
    """A recorded session loss whose back-off the next wait applies."""

    reason: str
    status: int | None
    error_code: str | None
    detail: str | None
    delay: float | None


class Connector:
    """Waits for a peer on one stream and yields :class:`Offer` objects.

    Holds the state that spans several waits: one ``connect_timeout`` deadline
    (including reconnects), the outage budget, the consecutive session-loss
    counter and any pending back-off.  ``params`` is validated and cap-checked
    here, before any network call.  Those counters and the deadline are shared
    across waits regardless of their ``auto_confirm`` setting.
    """

    def __init__(
        self,
        stream_path: str,
        mode: typing.Literal["read", "write"],
        *,
        access_token: str | None = None,
        connect_timeout: int | None = None,
        connect_api_url: str | None = None,
        keepalive_interval: int | None = DEFAULT_KEEPALIVE_INTERVAL,
        params: typing.Mapping[str, str] | None = None,
    ) -> None:
        self._role = _role_for_mode(mode)
        _validate_stream_path(stream_path)
        self._keepalive_on = _validate_keepalive_interval(keepalive_interval)
        self._keepalive_requested = typing.cast(int, keepalive_interval) if self._keepalive_on else 0

        # Build the optional wait body once, before any network call.  Invalid
        # params and an over-cap body are SDK usage errors (ValueError), never
        # network failures, and must leave the wire untouched.
        self._wait_body = _build_wait_body(params)

        self._mode = mode
        self._stream_path = stream_path
        self._connect_timeout = connect_timeout
        self._connect_api_url = connect_api_url or DEFAULT_ZEBRASTREAM_CONNECT_API_URL
        self._wait_url = self._connect_api_url.rstrip("/") + stream_path + _WAIT_VERB

        self._request_headers: dict[str, str] = {
            "Accept": "application/json, application/problem+json",
            "Accept-Encoding": "identity",
        }
        if access_token:
            self._request_headers["Authorization"] = f"Bearer {access_token}"
        if self._wait_body is not None:
            self._request_headers["Content-Type"] = "application/json"

        # Never let aiohttp's default total=300 s apply to a long wait.  The wait is
        # bounded per attempt by the remaining overall deadline plus a small slack;
        # a decision has its own 2*E timeout inside _run_decision.
        self._request_timeout = aiohttp.ClientTimeout(total=None, sock_connect=CONNECT_SOCK_CONNECT_TIMEOUT)

        # Cross-wait state.  The deadline starts with the first wait (it needs
        # the running loop's clock) and then spans every following wait.
        self._deadline: float | None = None
        self._retry_count = 0
        self._last_error: Exception | None = None
        self._established = False
        self._outage_started: float | None = None
        self._keepalive_adjustment_logged = False
        self._timeout_adjustment_logged = False
        self._session_losses = 0
        self._pending_loss: _PendingLoss | None = None
        self._waiting = False

    @property
    def stream_path(self) -> str:
        return self._stream_path

    @typing.overload
    async def wait(self, *, auto_confirm: typing.Literal[False] = False) -> Offer: ...

    @typing.overload
    async def wait(self, *, auto_confirm: typing.Literal[True]) -> Offer | Outcome: ...

    @typing.overload
    async def wait(self, *, auto_confirm: bool) -> Offer | Outcome: ...

    async def wait(self, *, auto_confirm: bool = False) -> Offer | Outcome:
        """Wait for the next peer and return its offer or, with ``auto_confirm=True``, an outcome.

        ``auto_confirm`` is per-wait; the deadline, outage budget and loss
        counter are shared across waits regardless of mode.

        ``auto_confirm=False`` (the default) always yields a full
        :class:`Offer`; a dispatched outcome or a liveness-only offer from a
        non-conforming server is a protocol error.

        ``auto_confirm=True`` tells the server this peer's consent is implied,
        so the wait may be answered with a dispatched :class:`Outcome` directly
        (including a Connect-only/veto outcome whose ``transfer`` is ``None``),
        or with a full or liveness-only :class:`Offer`.

        Raises:
            TypeError: ``auto_confirm`` is not a ``bool``.
            ConnectionTimeoutError: The ``connect_timeout`` deadline expired.
            AuthenticationError: Authentication/authorization failed.
            PeerRejectedError: The peer rejected on the wait.
            ConnectionFailedError: The wait cannot complete (protocol error,
                replaced, exhausted outage budget, or too many session losses).
            ZebraStreamStateError: Another wait is already in progress.
        """
        if not isinstance(auto_confirm, bool):
            raise TypeError(f"auto_confirm must be a bool, not {auto_confirm!r}")
        if self._waiting:
            raise ZebraStreamStateError("a wait is already in progress", operation="wait")
        self._waiting = True
        try:
            answer = await self._wait_answer(auto_confirm)
        finally:
            self._waiting = False
        if isinstance(answer, _ReceivedOutcome):
            return self._outcome_from_wait(answer)
        assert isinstance(answer, _ReceivedOffer)
        return Offer(answer.offer, connector=self, received_at=answer.received_at)

    def _outcome_from_wait(self, received: _ReceivedOutcome) -> Outcome:
        """Convert an outcome delivered on a wait to the public :class:`Outcome`.

        Builds the same fields :meth:`Offer.accept` does.  A Connect-only or
        veto outcome (``transfer is None``) is a normal result here, never a
        raise.
        """
        return _public_outcome(
            received.outcome,
            stream_path=self._stream_path,
            connect_api_url=self._connect_api_url,
            received_at=received.received_at,
        )

    def _record_loss(
        self,
        *,
        reason: str,
        status: int | None = None,
        error_code: str | None = None,
        detail: str | None = None,
        retry_after: float | None = None,
    ) -> None:
        """Record a session lost after the offer (an abandoned decision).

        Called by :class:`Offer` before it raises :class:`OfferLostError`.  The
        next :meth:`wait` applies the back-off and counts the loss against
        ``MAX_SESSION_LOSSES``.
        """
        # The loss is the cause; an earlier wait error must not leak into the
        # exception the next wait may raise.
        self._last_error = None
        self._session_losses += 1
        self._pending_loss = _PendingLoss(
            reason=reason,
            status=status,
            error_code=error_code,
            detail=detail,
            delay=retry_after,
        )

    # -- internals ----------------------------------------------------------

    def _unexpected_error(self, exc: Exception) -> ConnectionFailedError:
        """Map an unexpected exception to a :class:`ConnectionFailedError`."""
        return _unexpected_error(
            exc,
            retries=self._retry_count,
            last_error=self._last_error,
            stream_path=self._stream_path,
            connect_api_url=self._connect_api_url,
        )

    def _timeout_error(
        self,
        detail: str | None = None,
        original_error: Exception | None = None,
    ) -> ConnectionTimeoutError:
        return ConnectionTimeoutError(
            timeout_seconds=self._connect_timeout,
            stream_path=self._stream_path,
            connect_api_url=self._connect_api_url,
            last_error=self._last_error,
            retries=self._retry_count,
            detail=detail,
            original_error=original_error,
        )

    def _remaining(self) -> float | None:
        if self._deadline is None:
            return None
        return self._deadline - asyncio.get_running_loop().time()

    def _mark_healthy(self) -> None:
        self._retry_count = 0
        self._outage_started = None

    def _failure(
        self,
        last_error: Exception | None,
        detail: str | None,
        *,
        status: int | None = None,
        error_code: str | None = None,
    ) -> ConnectionFailedError:
        return ConnectionFailedError(
            retries=self._retry_count,
            last_error=last_error,
            status=status,
            error_code=error_code,
            detail=detail,
            stream_path=self._stream_path,
            connect_api_url=self._connect_api_url,
        )

    def _rejected_error(self, problem: _Problem) -> PeerRejectedError:
        """Build a :class:`PeerRejectedError` from a ``rejected`` problem."""
        return _rejected_error(
            problem,
            retries=self._retry_count,
            last_error=self._last_error,
            stream_path=self._stream_path,
            connect_api_url=self._connect_api_url,
        )

    async def _open_response(self, session: aiohttp.ClientSession, query: dict[str, str]) -> aiohttp.ClientResponse:
        """Send one wait: ``POST`` + query controls + optional JSON body."""
        request = session.post(
            # The address grammar allows ``.``/``..`` path segments.  yarl normalises
            # them when it parses a plain string, which would address a
            # different stream, so build the URL encoded to keep the path
            # byte for byte.
            yarl.URL(self._wait_url, encoded=True),
            params=query,
            headers=self._request_headers,
            data=self._wait_body,
            allow_redirects=False,
            timeout=self._request_timeout,
            # a POST without a body would otherwise get aiohttp's automatic
            # ``Content-Type: application/octet-stream``.  The protocol requires a
            # body-less body to carry no Content-Type at all.
            skip_auto_headers={"Content-Type"},
        )
        try:
            if self._keepalive_on:
                return await asyncio.wait_for(request, CONNECT_HEADER_TIMEOUT)
            return await request
        except aiohttp.ServerTimeoutError as exc:
            raise _NetworkError(_describe_aiohttp_error(exc)) from None
        except asyncio.TimeoutError as exc:
            raise _HeaderTimeout(f"no response headers within {CONNECT_HEADER_TIMEOUT:g} s") from exc
        except (aiohttp.ClientError, ConnectionError) as exc:
            raise _NetworkError(_describe_aiohttp_error(exc)) from None

    async def _schedule_retry(
        self,
        *,
        reason: str,
        status: int | None = None,
        error_code: str | None = None,
        detail: str | None = None,
        counted: bool = True,
        delay: float | None = None,
        announce: bool = True,
    ) -> None:
        now = asyncio.get_running_loop().time()

        def _budget_detail(base: str | None) -> str:
            message = f"outage budget of {MAX_FAILURE_DURATION:g} s exhausted"
            return f"{base}; {message}" if base else message

        if counted:
            self._retry_count += 1
            if self._outage_started is None:
                self._outage_started = now
            elif now - self._outage_started >= MAX_FAILURE_DURATION:
                raise self._failure(self._last_error, _budget_detail(detail), status=status, error_code=error_code)
            if delay is None:
                delay = self._retry_count * RETRY_BACKOFF_STEP * _jitter()
        elif delay is None:
            delay = MIN_RECONNECT_INTERVAL
        delay = max(MIN_RECONNECT_INTERVAL, delay)
        remaining = self._remaining()
        if remaining is not None:
            if remaining <= 0:
                raise self._timeout_error(detail=detail)
            if delay >= remaining:
                # Sleeping this long would only leave time for one useless
                # request; report the deadline instead.
                raise self._timeout_error(
                    detail=(f"{reason}; the next retry needs {delay:.1f} s but only {remaining:.1f} s remain")
                )
        if counted and self._outage_started is not None:
            budget_left = MAX_FAILURE_DURATION - (now - self._outage_started)
            if delay >= budget_left:
                raise self._failure(self._last_error, _budget_detail(detail), status=status, error_code=error_code)
        if announce:
            label = "Connect wait lost" if self._established else "Connect attempt failed"
            logger.warning(
                "%s (%s), reconnecting in %.1f s (attempt %d)",
                label,
                reason,
                delay,
                self._retry_count,
            )
        await asyncio.sleep(delay)

    async def _apply_pending_loss(self) -> None:
        """Count a recorded session loss and sleep its back-off.

        The loss was already warned about by whoever recorded it, so this does
        not announce a second "Connect wait lost".
        """
        loss = self._pending_loss
        if loss is None:
            return
        self._pending_loss = None
        if self._session_losses >= MAX_SESSION_LOSSES:
            message = f"session lost {self._session_losses} times in a row"
            detail = f"{loss.detail}; {message}" if loss.detail else message
            raise self._failure(self._last_error, detail, status=loss.status, error_code=loss.error_code)
        delay = loss.delay
        if delay is None:
            # Grow the back-off with the loss streak.  _mark_healthy
            # resets ``retry_count`` on every offer, so keying the delay off it
            # would pin every loss at the floor.  Apply the jitter first and
            # then enforce the floor, so losses after the first are not a
            # constant wait at MIN_RECONNECT_INTERVAL.
            delay = max(
                MIN_RECONNECT_INTERVAL,
                self._session_losses * RETRY_BACKOFF_STEP * _jitter(),
            )
            delay = min(delay, SESSION_LOSS_BACKOFF_MAX)
        # A server ``retry-after`` is passed through unchanged (never jittered
        # or capped here); _schedule_retry still refuses one that cannot fit the
        # remaining deadline.
        await self._schedule_retry(
            reason=loss.reason,
            status=loss.status,
            error_code=loss.error_code,
            detail=loss.detail,
            delay=delay,
            announce=False,
        )

    async def _wait_once(
        self,
        session: aiohttp.ClientSession,
        remaining: float | None,
        auto_confirm: bool,
    ) -> _WaitAnswer:
        """Run one ``POST`` wait request and parse its answer.

        ``received_at`` is captured immediately after the body is read and
        before it is parsed, because the decision window and any relative
        ``expires_in`` are counted from receipt.  ``answer`` is the parsed
        record: an offer (full or liveness-only), an outcome delivered directly
        to an ``auto_confirm=True`` wait, an ``expired`` record for an unanswered wait,
        or a problem.  ``not_immediate_rematch`` says
        whether this wait lasted at least :data:`HEALTHY_WAIT_SECONDS` seconds
        or proved the server healthy through its heartbeats; both mean the next
        session loss is not a back-to-back re-match and resets the loss count.
        """
        loop = asyncio.get_running_loop()
        wait_started = loop.time()
        healthy_from_heartbeat = False

        def _on_healthy() -> None:
            nonlocal healthy_from_heartbeat
            healthy_from_heartbeat = True
            self._mark_healthy()

        query: dict[str, str] = {"mode": self._mode, "confirm": "auto" if auto_confirm else "manual"}
        if self._keepalive_on:
            query["keepalive"] = str(self._keepalive_requested)
        sent_timeout: int | None = None
        if remaining is not None:
            # The server-side ``timeout`` is the floor of the time
            # left, and the local attempt is bounded slightly *later*
            # (``WAIT_DEADLINE_SLACK``) so the server's ``expired`` record or a
            # boundary offer is not lost to a local race.
            sent_timeout = max(1, math.floor(remaining))
            query["timeout"] = str(sent_timeout)

        resp = await self._open_response(session, query)
        header_time = loop.time()
        # The server may raise a sub-5-second timeout to its floor; the value it
        # actually used is authoritative and is reported in this header.  Log
        # the adjustment once per Connector, never as an error.
        raw_timeout_header = resp.headers.get("zebrastream-timeout")
        if sent_timeout is not None and raw_timeout_header is not None and not self._timeout_adjustment_logged:
            try:
                effective_timeout = float(raw_timeout_header)
            except (TypeError, ValueError):
                effective_timeout = None
            if effective_timeout is not None and effective_timeout != sent_timeout:
                self._timeout_adjustment_logged = True
                logger.info(
                    "Connect server adjusted timeout from %s s to %s s",
                    sent_timeout,
                    raw_timeout_header,
                )
        streamed = False
        read_effective: float | None = None
        try:
            raw_keepalive = resp.headers.get("zebrastream-keepalive")
            if resp.status == 200 and raw_keepalive is not None:
                streamed = True
                effective = _parse_effective_keepalive(raw_keepalive)
                if not self._established:
                    self._established = True
                    logger.info("Connect wait established (keepalive %s s)", raw_keepalive)
                logger.debug(
                    "Connect keepalive effective=%s requested=%s timeout=%s",
                    effective,
                    self._keepalive_requested if self._keepalive_on else None,
                    resp.headers.get("zebrastream-timeout"),
                )
                if (
                    self._keepalive_on
                    and effective != float(self._keepalive_requested)
                    and not self._keepalive_adjustment_logged
                ):
                    self._keepalive_adjustment_logged = True
                    logger.warning(
                        "Connect server adjusted keepalive from %s s to %s s",
                        self._keepalive_requested,
                        effective,
                    )
                # A streamed wait that still arrives compressed can
                # have its heartbeat bytes buffered by a decompressing layer,
                # so the per-byte deadline would be meaningless.  Warn and read
                # without it; the overall deadline still bounds the attempt.
                content_encoding = resp.headers.get("Content-Encoding")
                if content_encoding:
                    logger.warning(
                        "Connect streamed wait arrived Content-Encoding=%s; "
                        "heartbeat deadline disabled for this response",
                        content_encoding,
                    )
                else:
                    read_effective = effective
            raw = await _read_streamed_body(resp, header_time, read_effective, _on_healthy)
            # Capture receipt before parsing; the decision window and every
            # relative ``expires_in`` are counted from this instant.  Keep a
            # second capture on the ``time.monotonic`` clock so a data-phase
            # session's ``remaining()`` never mixes clocks with ``loop.time()``.
            received_at = loop.time()
            received_monotonic = time.monotonic()
        except BaseException:
            # Cancellation or any other failure must not close the live TLS
            # transport gracefully, which can block the loop.
            _abort_response(resp)
            raise
        finally:
            response_headers = dict(resp.headers.items())
            status = resp.status
            resp.close()

        parsed = _parse_connect_body(
            raw,
            status,
            streamed=streamed,
            role=self._role,
            headers=response_headers,
            allow_offer=True,
        )
        # An immediate re-match (a wait that returned almost at once, with no
        # heartbeat proof of health) is part of a back-to-back failure streak;
        # anything slower is a fresh, healthy wait.
        not_immediate_rematch = healthy_from_heartbeat or (loop.time() - wait_started) >= HEALTHY_WAIT_SECONDS
        return _WaitAnswer(
            answer=parsed,
            received_at=received_at,
            received_monotonic=received_monotonic,
            sent_timeout=sent_timeout,
            not_immediate_rematch=not_immediate_rematch,
        )

    async def _wait_answer(
        self,
        auto_confirm: bool,
    ) -> _ReceivedOffer | _ReceivedOutcome:
        """Run the wait loop once for ``auto_confirm``.

        Returns the parsed offer with its receipt time, or the outcome record
        when the wait itself delivered a dispatched outcome (``auto_confirm=True``),
        so the caller can build a public :class:`Outcome` (including a
        Connect-only one without a transfer).  A pending recorded loss is
        applied first.
        """
        try:
            if self._deadline is None and self._connect_timeout is not None:
                self._deadline = asyncio.get_running_loop().time() + self._connect_timeout
            await self._apply_pending_loss()
            async with aiohttp.ClientSession() as session:
                return await self._wait_loop(session, auto_confirm)
        except (ConnectionTimeoutError, AuthenticationError, ConnectionFailedError):
            raise
        except Exception as exc:
            raise self._unexpected_error(exc) from None

    async def _wait_loop(
        self,
        session: aiohttp.ClientSession,
        auto_confirm: bool,
    ) -> _ReceivedOffer | _ReceivedOutcome:
        while True:
            remaining = self._remaining()
            if remaining is not None and remaining <= 0:
                raise self._timeout_error()

            try:
                # The local bound is the remaining deadline plus a small slack,
                # so the server's ``expired`` record or a boundary offer is not
                # cancelled by the client just before it arrives.
                wait = await asyncio.wait_for(
                    self._wait_once(session, remaining, auto_confirm),
                    None if remaining is None else remaining + WAIT_DEADLINE_SLACK,
                )
            except asyncio.TimeoutError as exc:
                logger.warning("Connect operation timed out after %s s", self._connect_timeout)
                raise self._timeout_error(
                    detail="the deadline expired while waiting for a peer",
                    original_error=exc,
                ) from exc
            except _ConnectProtocolError as exc:
                raise self._failure(exc, exc.detail, status=exc.status) from exc
            except (_HeaderTimeout, _ConnectBodyError, _HeartbeatMissed, _NetworkError) as exc:
                self._last_error = exc
                if self._established:
                    await self._schedule_retry(reason=str(exc), detail=str(exc))
                    continue
                failure_detail = str(exc)
                if isinstance(exc, _HeaderTimeout):
                    failure_detail = (
                        f"{failure_detail}; a buffering proxy may delay the response, try keepalive_interval=0"
                    )
                raise self._failure(exc, failure_detail) from exc

            answer = wait.answer

            if isinstance(answer, _Expired):
                # An unanswered wait.  A ``zebrastream-timeout`` header
                # below the timeout we sent (or its absence while our own
                # deadline has not passed) proves a server-side cap; then
                # re-wait with the time that is left, uncounted.  Otherwise
                # this is our genuine timeout.
                action = _classify_wait_problem(
                    answer,
                    established=self._established,
                    sent_timeout=wait.sent_timeout,
                    deadline_left=self._remaining(),
                )
                if action is _WaitAction.RECONNECT_CAP:
                    logger.info(
                        "Connect server timeout cap fired (%s s), reconnecting",
                        answer.timeout_header or "?",
                    )
                    await self._schedule_retry(
                        reason="server timeout cap",
                        counted=False,
                        announce=False,
                    )
                    continue
                self._last_error = _ConnectStatusError(f"HTTP {answer.status}")
                logger.warning("Connect API timed out (HTTP %s expired)", answer.status)
                raise self._timeout_error(original_error=self._last_error)

            if isinstance(answer, _Problem):
                action = _classify_wait_problem(answer, established=self._established)
                detail = _problem_detail(answer)
                reason = _problem_reason(answer)
                self._last_error = _ConnectStatusError(reason)

                if action is _WaitAction.AUTH:
                    raise AuthenticationError(
                        status_code=answer.status,
                        stream_path=self._stream_path,
                        connect_api_url=self._connect_api_url,
                        detail=detail,
                    )
                if action is _WaitAction.FINAL:
                    raise self._failure(self._last_error, detail, status=answer.status, error_code=answer.type)
                if action is _WaitAction.REPLACED:
                    replaced_detail = detail or "Connection replaced"
                    replaced_detail += " (a second concurrent instance of the same app may be waiting on this stream)"
                    raise self._failure(self._last_error, replaced_detail, status=409, error_code="replaced")
                if action is _WaitAction.REJECTED:
                    raise self._rejected_error(answer)

                # _WaitAction.RETRY or _WaitAction.RETRY_HINTED
                await self._schedule_retry(
                    reason=reason,
                    status=answer.status,
                    error_code=answer.type,
                    detail=detail,
                    delay=answer.retry_after if action is _WaitAction.RETRY_HINTED else None,
                )
                continue

            if isinstance(answer, _Outcome):
                if not auto_confirm:
                    # A manual wait is only ever answered with an offer; refuse
                    # before turning the outcome into a session.
                    raise self._failure(
                        None,
                        "protocol violation: the wait was answered with a dispatched outcome instead of an offer",
                    )
                # An outcome delivered on an auto_confirm=True wait has no decision
                # URL and cannot be fetched again.  Its relative expiry is
                # counted from the wait body's receipt.
                self._mark_healthy()
                logger.info("Connect dispatched on wait (session %s)", answer.session)
                return _ReceivedOutcome(outcome=answer, received_at=wait.received_monotonic)

            if not auto_confirm and answer.reject_url is None:
                # A manual wait is only ever answered with a full offer; a
                # liveness-only offer has no reject URL and cannot be answered
                # with a full decision either.
                raise self._failure(
                    None,
                    "protocol violation: the wait was answered with a liveness-only offer instead of a full offer",
                )

            # An offer that arrives within the deadline slack is still
            # handled (the local wait was bounded at
            # remaining + WAIT_DEADLINE_SLACK).  Only a match beyond that
            # slack is not accepted; this is the documented guarantee
            # even if the outer bound is bypassed or a late completion
            # races the deadline.
            still_left = self._remaining()
            if still_left is not None and still_left < -WAIT_DEADLINE_SLACK:
                raise self._timeout_error(detail="the deadline expired before the match could be accepted")

            # An arriving offer proves the server was reachable, so a
            # previous outage budget no longer applies.  Only a
            # back-to-back re-match keeps the consecutive-loss counter.
            self._mark_healthy()
            if wait.not_immediate_rematch:
                self._session_losses = 0
            logger.info("Connect matched (session %s)", answer.session)
            return _ReceivedOffer(offer=answer, received_at=wait.received_at)


@dataclass(frozen=True)
class Accept:
    """A ``decide`` result: accept the offer, optionally with a ``reply`` map."""

    reply: typing.Mapping[str, str] | None = None


@dataclass(frozen=True)
class Reject:
    """A ``decide`` result: reject the offer and wait for the next peer.

    ``message`` and ``retry_after`` are sent on the reject; ``reply`` is an
    optional parameter map sent as the reject ``reply`` (validated and
    cap-checked exactly like :meth:`Offer.reject`'s ``reply``).
    """

    message: str | None = None
    retry_after: int | None = None
    reply: typing.Mapping[str, str] | None = None


Decision = typing.Union[Accept, Reject]
Decide = typing.Callable[[Offer], typing.Union[Decision, typing.Awaitable[Decision]]]
_T = typing.TypeVar("_T")

# Minimum pause in seconds after a :class:`Reject` before the shortcuts wait
# for the next peer.  Avoids ping-pong with an eager peer that re-offers at
# once.  Read at call time.
REJECT_REWAIT_DELAY = 1.0


@contextlib.asynccontextmanager
async def _open_staged(
    stream_path: str,
    mode: typing.Literal["read", "write"],
    decide: Decide | None,
    open_data: typing.Callable[[Outcome], typing.AsyncContextManager[_T]],
    *,
    access_token: str | None,
    connect_timeout: int | None,
    connect_api_url: str | None,
    keepalive_interval: int | None,
    params: typing.Mapping[str, str] | None,
    validate: typing.Callable[[], object] | None = None,
    auto_confirm: bool = False,
    _offer_sink: typing.Callable[[Offer | None], None] | None = None,
) -> typing.AsyncIterator[_T]:
    """Shared body of :func:`open_reader` / :func:`open_writer`.

    ``validate`` runs before the first ``wait()`` so a usage error never
    follows network traffic; it raises on invalid data options.
    ``auto_confirm`` is validated when the context manager is entered, before
    any network use; ``True`` requires ``decide is None``.  ``_offer_sink``
    (private, for the sync wrapper's abort) receives each :class:`Offer`
    before ``decide`` runs and ``None`` once it is resolved (accepted,
    rejected or lost); it is not called for an :class:`Outcome` returned
    directly by an auto wait.
    """
    if not isinstance(auto_confirm, bool):
        raise TypeError(f"auto_confirm must be a bool, not {auto_confirm!r}")
    if auto_confirm and decide is not None:
        raise ValueError("a decision needs auto_confirm=False")
    conn = Connector(
        stream_path,
        mode,
        access_token=access_token,
        connect_timeout=connect_timeout,
        connect_api_url=connect_api_url,
        keepalive_interval=keepalive_interval,
        params=params,
    )
    if validate is not None:
        validate()
    outcome: Outcome | None = None
    while outcome is None:
        answer = await conn.wait(auto_confirm=auto_confirm)
        if isinstance(answer, Outcome):
            outcome = answer
            continue
        offer = answer
        if _offer_sink is not None:
            _offer_sink(offer)
        try:
            async with offer:
                decision = decide(offer) if decide is not None else Accept()
                if inspect.isawaitable(decision):
                    decision = await decision
                if isinstance(decision, Reject):
                    await offer.reject(decision.message, retry_after=decision.retry_after, reply=decision.reply)
                elif not isinstance(decision, Accept):
                    raise TypeError(f"decide must return Accept or Reject, not {type(decision).__name__}")
                else:
                    try:
                        outcome = await offer.accept(reply=decision.reply)
                    except OfferLostError:
                        continue
        finally:
            if _offer_sink is not None:
                _offer_sink(None)
        if isinstance(decision, Reject):
            await asyncio.sleep(REJECT_REWAIT_DELAY)
    if outcome.transfer is None:
        raise PeerDeclinedTransferError(
            session_id=outcome.session,
            peer_params=outcome.peer_params,
            peer_reply=outcome.peer_reply,
            stream_path=stream_path,
            connect_api_url=outcome.connect_api_url,
        )
    async with open_data(outcome) as data:
        yield data


def open_reader(
    stream_path: str,
    *,
    decide: Decide | None = None,
    access_token: str | None = None,
    connect_timeout: int | None = None,
    connect_api_url: str | None = None,
    keepalive_interval: int | None = DEFAULT_KEEPALIVE_INTERVAL,
    params: typing.Mapping[str, str] | None = None,
    block_size: int = 4096,
    passphrase: str | None = None,
    auto_confirm: bool = False,
    _offer_sink: typing.Callable[[Offer | None], None] | None = None,
) -> typing.AsyncContextManager[AsyncReader]:
    """Connect as the reader and open the data phase in one call.

    Loops ``Connector.wait()`` -> ``decide(offer)`` -> accept/reject until an
    offer is accepted, then opens :meth:`AsyncReader.open` on the outcome.
    ``decide`` may be sync or async; ``None`` accepts every offer with no reply.
    A :class:`Reject` rejects and waits again; an exception from ``decide``
    rejects with :data:`UNDECIDED_REJECT_MESSAGE` and propagates.
    ``access_token``, ``connect_timeout``, ``connect_api_url``,
    ``keepalive_interval`` and ``params`` are the :class:`Connector` options;
    ``block_size`` and ``passphrase`` are the :meth:`AsyncReader.open` data
    options.

    ``auto_confirm=True`` (default ``False``) lets the server skip the separate
    decision round trip, saving one round trip: a dispatched outcome from the
    wait opens the data phase directly, and a matched offer (including a
    liveness-only offer, whose peer already accepted) is accepted with a bare
    accept.  ``auto_confirm=True`` requires ``decide is None`` (a decision
    needs ``auto_confirm=False``; a liveness-only offer cannot be rejected);
    any non-bool value raises :class:`TypeError` when the context manager is
    entered, still before any network use.

    ``decide`` must return within the offer's decision window
    (``offer.remaining()``); otherwise the server abandons the offer, which
    counts as a session loss (back-off, maximum consecutive losses).  After a
    :class:`Reject` the loop pauses :data:`REJECT_REWAIT_DELAY` seconds
    (default 1.0) before waiting again, to avoid ping-pong with an eager peer.

    Raises:
        TypeError: ``auto_confirm`` is not a ``bool``, or ``decide`` returned
            neither :class:`Accept` nor :class:`Reject`.
        ValueError: ``auto_confirm=True`` is combined with ``decide``.
        PeerDeclinedTransferError: The accepted outcome has no transfer.
        Plus everything :meth:`Connector.wait` and :meth:`Offer.accept` raise
        (except :class:`OfferLostError`, which is retried).
    """
    return _open_staged(
        stream_path,
        "read",
        decide,
        lambda outcome: AsyncReader.open(outcome, block_size=block_size, passphrase=passphrase),
        validate=lambda: AsyncReader._check_options(block_size=block_size),
        access_token=access_token,
        connect_timeout=connect_timeout,
        connect_api_url=connect_api_url,
        keepalive_interval=keepalive_interval,
        params=params,
        auto_confirm=auto_confirm,
        _offer_sink=_offer_sink,
    )


def open_writer(
    stream_path: str,
    *,
    decide: Decide | None = None,
    access_token: str | None = None,
    connect_timeout: int | None = None,
    connect_api_url: str | None = None,
    keepalive_interval: int | None = DEFAULT_KEEPALIVE_INTERVAL,
    params: typing.Mapping[str, str] | None = None,
    content_type: str | None = None,
    passphrase: str | None = None,
    encryption_mode: typing.Literal["age-rt", "age"] | None = None,
    write_buffer_size: int = 65536,
    transfer_buffer_multiplier: int = 10,
    auto_flush_delay: int | None = None,
    auto_confirm: bool = False,
    _offer_sink: typing.Callable[[Offer | None], None] | None = None,
) -> typing.AsyncContextManager[AsyncWriter]:
    """Connect as the writer and open the data phase in one call.

    The writer counterpart of :func:`open_reader`; ``content_type``,
    ``passphrase``, ``encryption_mode``, ``write_buffer_size``,
    ``transfer_buffer_multiplier`` and ``auto_flush_delay`` are the
    :meth:`AsyncWriter.open` data options, validated before the first wait.
    ``decide`` must return within the offer's decision window
    (``offer.remaining()``), otherwise the server abandons the offer, which
    counts as a session loss; after a :class:`Reject` the loop pauses
    :data:`REJECT_REWAIT_DELAY` seconds before waiting again.

    ``auto_confirm=True`` (default ``False``) saves the separate decision round
    trip: a dispatched outcome from the wait opens the data phase directly and
    a matched offer (including a liveness-only offer) is accepted with a bare
    accept.  It requires ``decide is None`` (a decision needs
    ``auto_confirm=False``; a liveness-only offer cannot be rejected); any
    non-bool value raises :class:`TypeError` when the context manager is
    entered, still before any network use.
    """
    data_options: dict[str, typing.Any] = {
        "content_type": content_type,
        "passphrase": passphrase,
        "encryption_mode": encryption_mode,
        "write_buffer_size": write_buffer_size,
        "transfer_buffer_multiplier": transfer_buffer_multiplier,
        "auto_flush_delay": auto_flush_delay,
    }
    return _open_staged(
        stream_path,
        "write",
        decide,
        lambda outcome: AsyncWriter.open(outcome, **data_options),
        validate=lambda: AsyncWriter._check_options(**data_options),
        access_token=access_token,
        connect_timeout=connect_timeout,
        connect_api_url=connect_api_url,
        keepalive_interval=keepalive_interval,
        params=params,
        auto_confirm=auto_confirm,
        _offer_sink=_offer_sink,
    )


_EndpointT = typing.TypeVar("_EndpointT", bound="_AsyncDataEndpoint")


class _AsyncDataEndpoint:
    """Shared data-phase plumbing for :class:`AsyncWriter` and :class:`AsyncReader`.

    The constructor takes the decided :class:`Outcome` directly and validates
    its contract before any network use: the role must match the subclass
    mode, a transfer must exist, it must not have been used by another opened
    object (the token is single use), and its token must not be (about to be)
    expired.  :meth:`open` is the documented spelling that constructs an
    instance from an outcome.
    """

    _CONNECT_MODE: str
    _stream_path: str
    _connect_api_url: str
    _session: ConnectSession
    _open_guard: list[bool]
    is_started: bool
    _closed: bool

    def __init__(self, outcome: Outcome) -> None:
        role = _role_for_mode(self._CONNECT_MODE)
        if outcome.role != role:
            raise ValueError(f"outcome role {outcome.role!r} does not match this {role}; expected {role!r}")
        transfer = outcome.transfer
        if transfer is None:
            raise ValueError("outcome has no transfer: no data phase follows this connect record")
        if outcome._consumed:
            raise ValueError("outcome's transfer was already opened; a transfer token is single use")
        _check_transfer_start(transfer, connect_api_url=outcome.connect_api_url)
        self._session = transfer
        self._stream_path = outcome.stream_path
        self._connect_api_url = outcome.connect_api_url
        self._open_guard = outcome._consumed
        self.is_started = False
        self._closed = False

    @property
    def stream_path(self) -> str:
        """Return the stream path identifier."""
        return self._stream_path

    @property
    def peer_params(self) -> dict[str, str]:
        """The peer's raw, untrusted wait ``params`` (a copy)."""
        return dict(self._session.peer_params)

    @property
    def peer_reply(self) -> dict[str, str]:
        """The peer's raw, untrusted accept ``reply`` (a copy)."""
        return dict(self._session.peer_reply)

    def _check_open(self, operation: str) -> None:
        """Raise when the data object is closed or has not been started."""
        if self._closed:
            raise StreamClosedError(operation=operation, stream_path=self._stream_path)
        if not self.is_started:
            raise NotStartedError(operation=operation, stream_path=self._stream_path)

    def _start_transfer(self) -> None:
        """Start the subclass's data transfer task (hook)."""
        raise NotImplementedError

    async def start(self) -> None:
        """
        Start the data transfer for an object returned by :meth:`open`.

        The Connect phase already happened, so this only gates the single-use
        transfer token and starts the data task.

        Raises:
            AlreadyStartedError: If the object is already started.
            StreamClosedError: If the object was already stopped or aborted.
        """
        if self.is_started:
            raise AlreadyStartedError(stream_path=self._stream_path)
        if self._closed:
            raise StreamClosedError(operation="start", stream_path=self._stream_path)
        if self._open_guard:
            raise ValueError("outcome's transfer was already opened; a transfer token is single use")
        self._open_guard.append(True)
        self._start_transfer()
        self.is_started = True
        logger.debug("%s started", type(self).__name__)

    async def stop(self) -> None:
        raise NotImplementedError

    async def abort(self) -> None:
        raise NotImplementedError

    async def _raise_for_data_status(
        self,
        resp: aiohttp.ClientResponse,
        *,
        error_cls: type[UploadError] | type[DownloadError],
        action: str,
    ) -> None:
        """Raise the mapped error for a Data API error status, if *resp* has one."""
        if 300 <= resp.status < 400:
            raise error_cls(
                message=f"{action} failed: HTTP {resp.status} redirect not followed",
                stream_path=self._stream_path,
            )
        if resp.status == 401:
            _, detail = await _read_data_error(resp)
            raise AuthenticationError(
                status_code=401,
                stream_path=self._stream_path,
                connect_api_url=self._connect_api_url,
                detail=_actionable_auth_detail(detail),
            )
        if resp.status == 403:
            _, detail = await _read_data_error(resp)
            raise AuthenticationError(
                status_code=403,
                stream_path=self._stream_path,
                connect_api_url=self._connect_api_url,
                detail=detail,
            )
        if resp.status == 400:
            _, detail = await _read_data_error(resp)
            message = "Invalid request"
            if detail:
                message = f"{message}: {detail}"
            raise ValueError(message)
        if resp.status >= 400:
            reason = f" {resp.reason}" if resp.reason else ""
            raise error_cls(
                message=f"{action} failed: HTTP {resp.status}{reason}",
                stream_path=self._stream_path,
            )

    async def __aenter__(self: _EndpointT) -> _EndpointT:
        """
        Enter the async context manager, starting the data transfer.

        Returns:
            self
        """
        await self.start()
        return self

    async def __aexit__(self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: object) -> None:
        """
        Exit the async context manager.

        Calls :meth:`abort` if an exception is in flight, otherwise calls
        :meth:`stop` for a clean finish.
        """
        if exc_type is not None:
            await self.abort()
        else:
            await self.stop()


class AsyncWriter(_AsyncDataEndpoint):
    """
    An asynchronous writer for the data phase of an accepted Connect transfer.

    Instances are built by :meth:`open` from an :class:`Outcome` and used as an
    async context manager; there is no Connect step and no ``stream_path``
    constructor: the handshake already happened (through :class:`Connector` /
    :class:`Offer` or the :func:`open_writer` shortcut).  The object manages
    buffering and the upload task.

    Buffering Behavior:
        Data written via write() may be buffered internally for efficiency. This buffering can occur at multiple
        levels (text wrapper, internal queues, HTTP layer) and helps optimize network performance for bulk transfers.

        For applications requiring immediate data transmission (e.g., real-time logging, streaming), use one of:
        - auto_flush_delay=0 for instant flush on every write (lowest latency)
        - auto_flush_delay=N for time-based automatic flushing (N seconds)
        - Explicit flush() calls after write() for manual control

    Examples:
        # One-call shortcut (waits, decides, opens):
        async with open_writer("/alerts", access_token="token", auto_flush_delay=0) as writer:
            await writer.write(b"CRITICAL: system down\\n")  # Flushed immediately

        # From an already decided outcome:
        outcome = await offer.accept()
        async with AsyncWriter.open(outcome, auto_flush_delay=5) as writer:
            for log_line in log_stream:
                await writer.write(log_line)  # Auto-flushed within 5 seconds

        # Manual flush for precise control:
        async with AsyncWriter.open(outcome) as writer:
            await writer.write(b"event data\\n")
            await writer.flush()  # Explicit flush when needed
    """

    _CONNECT_MODE: str = "write"
    _content_type: str | None
    _write_buffer: bytearray
    write_buffer_size: int
    _transfer_buffer: AsyncByteBuffer
    _write_failed: bool
    _upload_task: asyncio.Task[None] | None
    _auto_flush_task: asyncio.Task[None] | None
    _eof_sent: bool
    _passphrase: str | None
    _auto_flush_delay: int | None
    _encryption_mode: typing.Literal["age-rt", "age"] | None

    @classmethod
    def open(
        cls,
        outcome: Outcome,
        *,
        content_type: str | None = None,
        passphrase: str | None = None,
        encryption_mode: typing.Literal["age-rt", "age"] | None = None,
        write_buffer_size: int = 65536,
        transfer_buffer_multiplier: int = 10,
        auto_flush_delay: int | None = None,
    ) -> AsyncWriter:
        """Return an AsyncWriter for the data phase of ``outcome`` (async context manager).

        Entering the context (or calling :meth:`start`) starts the data
        request; the Connect phase has already happened.  The keyword arguments
        are the data-phase options (see the class docstring).

        Raises:
            ValueError: ``outcome`` has the wrong role or no transfer, or an
                option is invalid.
            ValueError: also if the outcome's transfer was already used by
                another opened object (the token is single use; it is
                consumed when the data request starts).
            ConnectionFailedError: the transfer token is expired or about to
                expire (nothing was sent).
        """
        return cls(
            outcome,
            content_type=content_type,
            passphrase=passphrase,
            encryption_mode=encryption_mode,
            write_buffer_size=write_buffer_size,
            transfer_buffer_multiplier=transfer_buffer_multiplier,
            auto_flush_delay=auto_flush_delay,
        )

    @staticmethod
    def _check_options(
        *,
        content_type: str | None = None,
        passphrase: str | None = None,
        encryption_mode: typing.Literal["age-rt", "age"] | None = None,
        write_buffer_size: int = 65536,
        transfer_buffer_multiplier: int = 10,
        auto_flush_delay: int | None = None,
    ) -> None:
        """Validate the data options without allocating buffers (shortcut pre-check)."""
        if transfer_buffer_multiplier < 1:
            raise ValueError(f"transfer_buffer_multiplier must be >= 1, got {transfer_buffer_multiplier}")
        if auto_flush_delay is not None and auto_flush_delay < 0:
            raise ValueError(
                f"auto_flush_delay must be >= 0 (seconds) or None to disable, got {auto_flush_delay}. "
                "Use 0 for instant flush on every write, 1+ for timer-based flushing."
            )
        if encryption_mode is not None and encryption_mode not in {"age-rt", "age"}:
            raise ValueError(f"encryption_mode must be 'age-rt' or 'age', got {encryption_mode!r}")
        if passphrase is not None and encryption_mode is None:
            raise ValueError("encryption_mode must be specified when passphrase is set: use 'age-rt' or 'age'")

    def __init__(
        self,
        outcome: Outcome,
        *,
        content_type: str | None = None,
        passphrase: str | None = None,
        write_buffer_size: int = 65536,
        transfer_buffer_multiplier: int = 10,
        auto_flush_delay: int | None = None,
        encryption_mode: typing.Literal["age-rt", "age"] | None = None,
    ) -> None:
        """
        Initialize a data-phase ZebraStream writer for an accepted transfer.

        This constructor takes a decided :class:`Outcome`; build instances with
        :meth:`open` rather than calling it directly.  There are no Connect
        options here: the handshake is done by :class:`Connector` /
        :class:`Offer` or by :func:`open_writer`.

        Args:
            outcome (Outcome): The accepted outcome carrying the transfer.
            content_type (str, optional): Content-Type for the HTTP request.
            passphrase (str, optional): Passphrase for symmetric encryption.
                If provided, all data written will be encrypted using age-rt.
                If None (default), data is transmitted unencrypted.
            write_buffer_size (int, optional): Size threshold for automatic buffer flushing in bytes.
                Data is accumulated until the buffer reaches this size, then automatically flushed.
                Due to write accumulation, the buffer may temporarily exceed this size by up to
                the size of a single write (typically much less than 2x in practice).
                Default is 65536 (64 KiB). Set to 0 to disable buffering (each write goes directly to transfer buffer).
            transfer_buffer_multiplier (int, optional): Multiplier for transfer buffer size.
                Transfer buffer size = write_buffer_size × transfer_buffer_multiplier.
                Controls backpressure and memory usage. When buffer is full, write operations will block.
                Must be >= 1. Default is 10 (640 KiB transfer buffer for 64 KiB write buffer).
                Total memory: ~write_buffer_size × (1 + transfer_buffer_multiplier).
                Note: A minimum transfer buffer size is enforced to ensure async operation works correctly.
            auto_flush_delay (int, optional): Automatic flush delay in seconds.
                When set, buffered data is flushed at most N seconds after the first write
                following a flush. Set to 0 for instant flush on every write (disables write buffering).
                Set to 1+ for timer-based flushing. Set to None (default) to disable time-based flushing.
                Note: auto_flush_delay=0 is the most efficient instant-flush mechanism.
            encryption_mode (str, optional): Encryption algorithm when passphrase is set.
                Must be 'age-rt' (variable-size chunks, age-rt format) or 'age' (fixed 64 KiB
                blocks, standard age v1 format). Required if passphrase is provided; omit when
                not using encryption. With 'age', flush() moves data to the transfer buffer but
                network delivery only occurs once a full 64 KiB block has accumulated.
        """
        super().__init__(outcome)
        self._check_options(
            content_type=content_type,
            passphrase=passphrase,
            encryption_mode=encryption_mode,
            write_buffer_size=write_buffer_size,
            transfer_buffer_multiplier=transfer_buffer_multiplier,
            auto_flush_delay=auto_flush_delay,
        )
        self._content_type = content_type
        self._passphrase = passphrase
        self._encryption_mode = encryption_mode

        # Configure instant flush mode: auto_flush_delay=0 disables write buffering
        # This leverages existing size-check logic without additional overhead
        if auto_flush_delay == 0:
            self.write_buffer_size = 0
            self._auto_flush_delay = None  # No timer needed for instant flush
        else:
            self.write_buffer_size = write_buffer_size
            self._auto_flush_delay = auto_flush_delay

        self._write_buffer = bytearray()

        # Ensure minimum transfer buffer size to prevent deadlock when write_buffer_size=0
        transfer_size = max(MIN_TRANSFER_BUFFER_SIZE, self.write_buffer_size * transfer_buffer_multiplier)
        self._transfer_buffer = AsyncByteBuffer(transfer_size)
        self._write_failed = False
        self._eof_sent = False

        # Initialize attributes that are set later in start()
        self._upload_task: asyncio.Task[None] | None = None
        self._auto_flush_task: asyncio.Task[None] | None = None

    def _start_transfer(self) -> None:
        """Start the upload task to send data to the ZebraStream Data API."""
        self._upload_task = asyncio.create_task(self._upload())

    async def stop(self) -> None:
        """
        Stop the writer and wait for the upload task to finish.

        Flushes any remaining buffered data, sends EOF if not already sent, then waits for
        the upload task to complete. Any errors during stop (including PeerDisconnectedError)
        will be raised to indicate that the stream may not have been properly closed and data
        may not have been delivered.

        This method is idempotent and safe to call multiple times or even if
        start() was never called or didn't complete successfully.
        """
        if self._closed:
            logger.debug("AsyncWriter.stop() called but already closed")
            return

        if not self.is_started:
            logger.debug("AsyncWriter.stop() called but writer not started")

        logger.debug("Stopping AsyncWriter")

        # Send EOF if not already sent
        if not self._eof_sent:
            await self._cancel_auto_flush_timer()  # Cancel timer before flushing
            await self._flush()  # Flush any remaining buffered data
            self._transfer_buffer.close()  # Signal EOF to upload task
            self._eof_sent = True

        # Wait for upload task to complete
        # Note: We do NOT suppress PeerDisconnectedError or other errors here.
        # If an error occurs during stop, it indicates the stream was not properly
        # closed and the receiver may not have gotten all data.
        if self._upload_task is not None:
            try:
                await self._upload_task
            except asyncio.CancelledError:
                pass  # Expected during forced shutdown
            except Exception as e:
                if not self._write_failed:
                    logger.debug("Upload task failed: %s", e)
                    raise e
        self.is_started = False
        self._closed = True
        logger.debug("AsyncWriter stopped")

    async def abort(self) -> None:
        """
        Abort the writer immediately without sending EOF.

        Cancels the upload task in-flight so the HTTP PUT body terminates
        without a final chunk. The relay will see an incomplete upload and
        should signal an error to any waiting consumer.

        Call this instead of :meth:`stop` when the producer has failed and
        sending a clean EOF would be misleading to the consumer.

        This method is idempotent and safe to call multiple times or even if
        start() was never called.
        """
        if self._closed:
            logger.debug("AsyncWriter.abort() called but already closed")
            return

        logger.debug("Aborting AsyncWriter (no EOF will be sent)")

        await self._cancel_auto_flush_timer()  # Cancel timer before aborting

        if self._upload_task is not None:
            self._upload_task.cancel()
            try:
                await self._upload_task
            except (asyncio.CancelledError, Exception):
                pass

        self.is_started = False
        self._closed = True
        logger.debug("AsyncWriter aborted")

    async def write(self, data: bytes | None) -> None:
        """
        Write bytes to the ZebraStream data stream asynchronously.

        Data is accumulated in an internal buffer for efficiency. When the buffer reaches
        write_buffer_size bytes, it is automatically flushed to the transfer queue. For immediate
        transmission, call flush() after write().

        Args:
            data (bytes | None): The data to write. Pass None to signal EOF (end of stream).
        Raises:
            StreamClosedError: If the writer is closed.
            NotStartedError: If the writer is not started.
            UploadError: If the upload task failed.
        """
        self._check_open("write")
        # Check if the upload task has failed and propagate the exception
        if self._upload_task and self._upload_task.done():
            exc = self._upload_task.exception()
            if exc is not None:
                self._write_failed = True
                raise exc

        # Handle EOF signal: flush buffer, send EOF, then mark flag
        if data is None:
            await self._cancel_auto_flush_timer()  # Cancel timer before EOF
            await self._flush()
            self._transfer_buffer.close()
            self._eof_sent = True
            return

        # Accumulate data in buffer
        self._write_buffer.extend(data)

        # Start auto-flush timer on first write after flush (if enabled)
        self._start_auto_flush_timer()

        # Auto-flush when buffer reaches threshold
        if len(self._write_buffer) >= self.write_buffer_size:
            await self._flush()

    async def flush(self, wait_upload: bool = True) -> None:
        """
        Flush write buffer to transfer queue.

        Moves accumulated data from the internal buffer to the transfer queue.
        By default, waits for the upload task to consume the queued data (backpressure).

        Args:
            wait_upload (bool, optional): If True (default), waits for the upload task
                to consume all queued data. If False, returns immediately after queueing.

        Use the default (True) when you need confirmation that data has been handed off
        for transmission. Use False for fire-and-forget buffering with overlapped I/O.

        Examples::

            # Backpressure control (default):
            await writer.write(data)
            await writer.flush()  # Waits for upload task

            # Fire-and-forget:
            await writer.write(log_line)
            await writer.flush(wait_upload=False)  # Return immediately

            # Overlapped I/O:
            await writer.write(data)
            await writer.flush(wait_upload=False)  # Start upload
            result = await compute()  # Do other work
            await writer.flush()  # Sync point
        """
        await self._flush()
        if wait_upload:
            await self._drain()

    async def _flush(self) -> None:
        """Internal: Move write buffer to transfer buffer."""
        await self._cancel_auto_flush_timer()  # Cancel timer when flushing
        if not self._write_buffer:
            return
        try:
            await self._transfer_buffer.write(bytes(self._write_buffer))
        except ValueError:
            # Transfer buffer was force-closed (upload task died mid-write).
            # Re-raise the real upload error if available, otherwise re-raise ValueError.
            if self._upload_task is not None and self._upload_task.done() and not self._upload_task.cancelled():
                exc = self._upload_task.exception()
                if exc is not None:
                    self._write_failed = True
                    raise exc
            raise
        self._write_buffer.clear()

    async def _drain(self) -> None:
        """Internal: Wait for transfer buffer to be consumed by upload task."""
        await self._transfer_buffer.drain()

    def _start_auto_flush_timer(self) -> None:
        """Start auto-flush timer if enabled and not already running."""
        if self._auto_flush_delay is None:
            return  # Timer disabled
        if self._auto_flush_task is not None:
            return  # Timer already running
        self._auto_flush_task = asyncio.create_task(self._auto_flush_timer_loop())

    async def _cancel_auto_flush_timer(self) -> None:
        """Cancel auto-flush timer if running."""
        if self._auto_flush_task is None:
            return  # No timer running
        self._auto_flush_task.cancel()
        try:
            await self._auto_flush_task
        except asyncio.CancelledError:
            pass  # Expected when cancelling
        self._auto_flush_task = None

    async def _auto_flush_timer_loop(self) -> None:
        """Timer loop that flushes buffer after delay."""
        try:
            delay = self._auto_flush_delay
            if delay is None:
                return
            await asyncio.sleep(delay)
            await self._flush()
        finally:
            # Clear task reference when timer completes or is cancelled
            self._auto_flush_task = None

    async def _upload(self) -> None:
        # Select consume method and encoder class based on encryption mode
        consume = (
            self._transfer_buffer.consume_exact
            if self._encryption_mode == "age"
            else self._transfer_buffer.consume_available
        )
        encoder_cls = AgeEncoder if self._encryption_mode == "age" else AgeRTEncoder

        async def plaintext_chunks() -> typing.AsyncGenerator[bytes, None]:
            """Yield plaintext chunks from application writes."""
            while True:
                chunk = await consume(AGE_CHUNK_SIZE)
                if not chunk:  # EOF (buffer closed and empty)
                    break
                yield chunk

        # Wrap with encryption if passphrase provided
        if self._passphrase:
            # scrypt key derivation takes ~0.5 s; keep it off the event loop
            encoder = await asyncio.to_thread(encoder_cls.from_passphrase, self._passphrase)
            data_chunks = aiter_encode_chunks(plaintext_chunks(), encoder)
        else:
            data_chunks = plaintext_chunks()

        headers = {}
        if self._content_type:
            headers["Content-Type"] = self._content_type

        sent_bytes = 0

        async def wire_data() -> typing.AsyncIterator[bytes]:
            nonlocal sent_bytes
            async for chunk in data_chunks:
                sent_bytes += len(chunk)
                yield chunk

        try:
            session = self._session

            # Check the token's remaining
            # lifetime *before* opening the request.  The transfer token is
            # used for exactly one request and is never retried, so a request
            # that would arrive after expiry must not be sent at all.
            _check_transfer_start(session, connect_api_url=self._connect_api_url)

            # The dispatched URL is used exactly as issued: ``encoded=True`` stops
            # aiohttp/yarl from re-quoting or reordering its query.  The access
            # token travels only in the Authorization header.
            headers["Authorization"] = f"Bearer {session.token}"
            dispatch_url = yarl.URL(session.url, encoded=True)

            async with _no_retry_session() as http_session:
                rate_limit_retries = 0
                # The transfer is unbounded in total and read time, but a
                # connect attempt must not hang forever.  (A client
                # transfer-phase timeout is also suggested; not implemented.)
                while True:
                    sent_bytes = 0
                    async with http_session.put(
                        dispatch_url,
                        headers=headers,
                        data=wire_data(),
                        expect100=True,
                        allow_redirects=False,
                        timeout=_data_request_timeout(),
                    ) as resp:
                        if resp.status == 429:
                            # A Data API 429 is answered before the token is
                            # used.  The request may be repeated after
                            # ``retry-after`` within ``transfer.expires_in``, but
                            # only when no body bytes were sent.
                            # No other status may be repeated: notably a 401
                            # means the single-use token was already spent, so a
                            # repeat would only fail again.
                            delay = _data_429_retry_delay(session, resp.headers.get("Retry-After"))
                            if delay is not None and rate_limit_retries < DATA_429_MAX_RETRIES and sent_bytes == 0:
                                rate_limit_retries += 1
                                logger.warning(
                                    "Data API rate limited; repeating the PUT in %.1f s (attempt %d) [%s]",
                                    delay,
                                    rate_limit_retries,
                                    _data_429_context(resp),
                                )
                                await asyncio.sleep(delay)
                                continue
                            reason = f" {resp.reason}" if resp.reason else ""
                            context = _data_429_context(resp)
                            logger.warning(
                                "Data API rate limited; not repeating the PUT "
                                "(%d body chunk bytes already handed to the transport, "
                                "attempt %d) [%s]",
                                sent_bytes,
                                rate_limit_retries,
                                context,
                            )
                            detail = "the request body was already sent and cannot be replayed" if sent_bytes else None
                            message = f"Upload failed: HTTP 429{reason}"
                            if context:
                                message = f"{message} ({context})"
                            if detail:
                                message = f"{message}: {detail}"
                            raise UploadError(
                                message=message,
                                stream_path=self._stream_path,
                            )

                        await self._raise_for_data_status(resp, error_cls=UploadError, action="Upload")

                        # The writer response is a sequence of control lines whose
                        # *last non-empty* line is authoritative; a
                        # trailing blank line is not a state.  Every line is
                        # untrusted display text, so it is sanitized before it is
                        # logged or copied into an error.
                        final_line = ""
                        async for raw_line in resp.content:
                            line = _data_control_line(raw_line)
                            if not line:
                                continue
                            logger.debug("Server response: %s", line)
                            final_line = line
                            if line == "[ERROR:RECEIVER_PREMATURE_DISCONNECT]":
                                logger.warning("Receiver disconnected prematurely")
                                raise PeerDisconnectedError(
                                    peer_role="reader",
                                    phase="upload",
                                    stream_path=self._stream_path,
                                )

                    if final_line == "[STATE:WAITING_FOR_PEER]":
                        # The counterpart never arrived at the data endpoint.  A
                        # transient line is fine as long as a later line says the
                        # transfer succeeded; only the *final* line matters here.
                        raise PeerNotArrivedError(
                            peer_role="reader",
                            phase="upload",
                            stream_path=self._stream_path,
                        )

                    if final_line != "[STATE:TRANSFER_SUCCESSFUL]":
                        raise ProtocolError(
                            message="Server did not confirm successful transfer",
                            phase="upload",
                            expected="[STATE:TRANSFER_SUCCESSFUL]",
                            actual=final_line,
                            stream_path=self._stream_path,
                        )

                    # Success
                    return

        except (
            PeerDisconnectedError,
            PeerNotArrivedError,
            ProtocolError,
            AuthenticationError,
            ConnectionFailedError,
            UploadError,
            ValueError,
        ):
            # Re-raise our own exceptions and invalid-request errors
            raise
        except AgeRTError as e:
            # Wrap age-rt encryption errors
            raise EncryptionError(
                message=f"Encryption failed during upload: {e}",
                stream_path=self._stream_path,
                original_error=e,
            ) from e
        except aiohttp.ClientError as e:
            # Wrap aiohttp exceptions without echoing the dispatched URL
            raise UploadError(
                message=f"Upload failed: {_describe_aiohttp_error(e)}",
                stream_path=self._stream_path,
                original_error=e,
            ) from e
        except Exception as e:
            # Wrap any other exception
            raise UploadError(
                message=f"Upload failed unexpectedly: {_scrub_secrets(str(e))}",
                stream_path=self._stream_path,
                original_error=e,
            ) from e
        finally:
            # Closing the transfer buffer unblocks any concurrent _flush() / _drain()
            # calls waiting for buffer space or drain completion. This is idempotent.
            self._transfer_buffer.close()


class AsyncReader(_AsyncDataEndpoint):
    """
    An asynchronous reader for the data phase of an accepted Connect transfer.

    Instances are built by :meth:`open` from an :class:`Outcome` and used as an
    async context manager; there is no Connect step and no ``stream_path``
    constructor: the handshake already happened (through :class:`Connector` /
    :class:`Offer` or the :func:`open_reader` shortcut).  The object manages
    buffering and the download task.

    Examples:
        # One-call shortcut (waits, decides, opens):
        async with open_reader("/logs", access_token="token") as reader:
            while data := await reader.read_variable_block(4096):
                print(data.decode(), end="")

        # From an already decided outcome:
        outcome = await offer.accept()
        async with AsyncReader.open(outcome, block_size=1024) as reader:
            print(await reader.read_all())
    """

    _CONNECT_MODE: str = "read"

    _block_size: int
    _buffer: bytearray
    _read_event: asyncio.Event
    _download_task: asyncio.Task[None] | None
    _eof: bool
    _eof_consumed: bool
    _exception: Exception | None
    _passphrase: str | None

    @classmethod
    def open(
        cls,
        outcome: Outcome,
        *,
        block_size: int = 4096,
        passphrase: str | None = None,
    ) -> AsyncReader:
        """Return an AsyncReader for the data phase of ``outcome`` (async context manager).

        Entering the context (or calling :meth:`start`) starts the data
        request; the Connect phase has already happened.  The keyword arguments
        are the data-phase options (see the class docstring).

        Raises:
            ValueError: ``block_size`` is not positive, ``outcome`` has the
                wrong role or no transfer, or its transfer was already used by
                another opened object (the token is single use; it is consumed
                when the data request starts).
            ConnectionFailedError: the transfer token is expired or about to
                expire (nothing was sent).
        """
        return cls(outcome, block_size=block_size, passphrase=passphrase)

    @staticmethod
    def _check_options(*, block_size: int = 4096) -> None:
        """Validate the data options without allocating buffers (shortcut pre-check)."""
        if block_size <= 0:
            raise ValueError(f"block_size must be positive, got {block_size}")

    def __init__(
        self,
        outcome: Outcome,
        *,
        block_size: int = 4096,
        passphrase: str | None = None,
    ) -> None:
        """
        Initialize a data-phase ZebraStream reader for an accepted transfer.

        This constructor takes a decided :class:`Outcome`; build instances with
        :meth:`open` rather than calling it directly.  There are no Connect
        options here: the handshake is done by :class:`Connector` /
        :class:`Offer` or by :func:`open_reader`.

        Args:
            outcome (Outcome): The accepted outcome carrying the transfer.
            block_size (int, optional): Size of data blocks to read from the HTTP response stream.
                Smaller values (e.g., 1024) provide lower latency for real-time data like log lines.
                Larger values (e.g., 32768) provide better throughput for bulk data transfers.
                Default is 4096 bytes, which balances latency and throughput for most use cases.
            passphrase (str, optional): Passphrase for symmetric encryption.
                If provided, all data read will be decrypted using age-rt.
                If None (default), data is read unencrypted.
        """
        self._check_options(block_size=block_size)
        super().__init__(outcome)
        self._passphrase = passphrase
        self._block_size = block_size
        self._buffer = bytearray()
        self._read_event = asyncio.Event()
        self._eof = False
        self._eof_consumed = False
        self._exception = None

        # Initialize attributes that are set later in start()
        self._download_task: asyncio.Task[None] | None = None

    def _start_transfer(self) -> None:
        self._download_task = asyncio.create_task(self._download())

    async def stop(self) -> None:
        """
        Stop the reader and release resources.

        This method always cancels the download task and closes the connection.
        After cleanup, it validates that the protocol was followed correctly:
        - EOF must have been received from peer
        - EOF must have been consumed by application

        If protocol validation fails, ProtocolError is raised AFTER cleanup,
        ensuring no resource leaks even when protocol is violated.

        Note: aiohttp closes the HTTP connection immediately after consuming
        the response body, so canceling the download task doesn't affect
        connection state (connection is already closed). The validation ensures
        application followed the protocol correctly before calling stop().

        Raises:
            ProtocolError: If EOF not received or not consumed by application.
        """
        if self._closed:
            logger.debug("AsyncReader.stop() called but already closed")
            return

        if not self.is_started:
            logger.debug("AsyncReader.stop() called but reader not started")

        # Capture state before cancellation for validation
        eof_received = self._eof
        eof_consumed = self._eof_consumed

        logger.debug("Stopping AsyncReader (eof_received=%s, eof_consumed=%s)", eof_received, eof_consumed)

        # Always cancel download task (cleanup happens regardless of validation)
        if self._download_task is not None:
            self._download_task.cancel()
            try:
                await self._download_task
            except asyncio.CancelledError:
                pass

        self.is_started = False
        self._closed = True

        # Validate protocol after cleanup
        # If validation fails, resources are still cleaned up but error is raised
        if not eof_received:
            raise ProtocolError(
                message="EOF not received",
                phase="stop",
                stream_path=self._stream_path,
            )

        if not eof_consumed:
            raise ProtocolError(
                message="EOF not consumed",
                phase="stop",
                stream_path=self._stream_path,
            )

        logger.debug("AsyncReader stopped")

    async def read_fixed_block(self, n: int) -> bytes:
        """
        Read a fixed block of n bytes from the ZebraStream data stream asynchronously.

        This method attempts to read exactly n bytes. It will return fewer than n bytes
        (or zero bytes) only if the stream reaches EOF before n bytes are available.

        Args:
            n (int): Number of bytes to read. Must be > 0.
        Returns:
            bytes: The data read from the stream. Returns exactly n bytes unless EOF is
                   reached, in which case it returns all remaining bytes (possibly fewer
                   than n, or empty bytes if no data remains).
        Raises:
            StreamClosedError: If the reader is closed.
            NotStartedError: If the reader is not started.
            ValueError: If n <= 0.
            DownloadError: If an error occurs during reading.
        """
        self._check_open("read")
        if n <= 0:
            raise ValueError("n must be positive")

        await self._wait_until(lambda: len(self._buffer) >= n or self._eof)
        if not self._buffer and self._eof:
            return b""
        data = bytes(memoryview(self._buffer)[:n])
        del self._buffer[:n]
        return data

    async def read_variable_block(self, n: int) -> bytes:
        """
        Read up to n bytes of available data from the ZebraStream data stream asynchronously.

        This method returns immediately with whatever data is available, up to n bytes.
        When this method returns empty bytes (b''), it indicates EOF has been reached.
        This signals to the download task that the application has accepted the
        end of stream, allowing the connection to close cleanly.

        Args:
            n (int): Maximum number of bytes to read. Must be > 0.
        Returns:
            bytes: The data read from the stream. Returns up to n bytes of available data,
               or empty bytes if EOF is reached.
        Raises:
            StreamClosedError: If the reader is closed.
            NotStartedError: If the reader is not started.
            ValueError: If n <= 0.
            DownloadError: If an error occurs during reading.
        """
        self._check_open("read")
        if n <= 0:
            raise ValueError("n must be positive")

        # Wait until we have some data or reach EOF
        await self._wait_until(lambda: bool(self._buffer) or self._eof)

        # Check for exception one more time after waiting
        if self._exception:
            raise self._exception

        # If EOF reached with no data, mark as consumed
        if not self._buffer and self._eof:
            self._eof_consumed = True
            return b""

        data = bytes(memoryview(self._buffer)[:n])
        del self._buffer[:n]
        return data

    async def read_all(self) -> bytes:
        """
        Read all remaining data until EOF.

        This method consumes all data including EOF, marking the stream
        as fully consumed.

        Returns:
            bytes: All remaining data in the stream.
        Raises:
            StreamClosedError: If the reader is closed.
            NotStartedError: If the reader is not started.
            Exception: If an error occurs during reading.
        """
        self._check_open("read")
        # Wait until EOF is reached and all data is buffered
        await self._wait_until(lambda: self._eof)

        # Mark EOF as consumed
        self._eof_consumed = True

        # Return all buffered data
        if not self._buffer:
            return b""

        data = bytes(self._buffer)
        self._buffer.clear()
        return data

    async def _wait_until(self, predicate: typing.Callable[[], bool]) -> None:
        """Wait for data/EOF readiness, raising a stored download error first."""
        while not predicate():
            if self._exception is not None:
                raise self._exception
            await self._read_event.wait()
            self._read_event.clear()

    async def _download(self) -> None:
        """
        Download data from the stream.

        Consumes the HTTP response body and marks EOF when complete.
        Note: aiohttp closes the connection immediately after consuming
        the response body, so there is no way to keep the connection open
        until application consumes EOF. The _eof_consumed flag provides
        deterministic error detection in stop() but doesn't affect connection
        lifecycle.
        """
        # The Data API is status-based: the success body is an
        # opaque payload, so no content type is required or checked.
        try:
            session = self._session

            # See _check_transfer_start; the
            # request is sent at most once with this token, never retried.
            _check_transfer_start(session, connect_api_url=self._connect_api_url)

            # Send the access token only in the header and keep the dispatched
            # URL byte-for-byte (``encoded=True`` prevents re-quoting/reordering).
            request_headers = {"Authorization": f"Bearer {session.token}"}
            dispatch_url = yarl.URL(session.url, encoded=True)

            async with _no_retry_session() as http_session:
                rate_limit_retries = 0
                # The transfer is unbounded in total and read time, but a
                # connect attempt must not hang forever.  (A client
                # transfer-phase timeout is also suggested; not implemented.)
                while True:
                    async with http_session.get(
                        dispatch_url,
                        headers=request_headers,
                        allow_redirects=False,
                        timeout=_data_request_timeout(),
                    ) as resp:
                        if resp.status == 429:
                            # A Data API 429 is answered before the token is
                            # used; the identical request MAY be repeated after
                            # ``retry-after`` within ``transfer.expires_in``.
                            # No other status may be repeated:
                            # notably a 401 means the single-use token was
                            # already spent and needs a new handshake.
                            delay = _data_429_retry_delay(session, resp.headers.get("Retry-After"))
                            if delay is not None and rate_limit_retries < DATA_429_MAX_RETRIES:
                                rate_limit_retries += 1
                                logger.warning(
                                    "Data API rate limited; repeating the GET in %.1f s (attempt %d) [%s]",
                                    delay,
                                    rate_limit_retries,
                                    _data_429_context(resp),
                                )
                                await asyncio.sleep(delay)
                                continue
                            reason = f" {resp.reason}" if resp.reason else ""
                            context = _data_429_context(resp)
                            suffix = f" ({context})" if context else ""
                            raise DownloadError(
                                message=f"Download failed: HTTP 429{reason}{suffix}",
                                stream_path=self._stream_path,
                            )

                        if resp.status == 408:
                            # The counterpart never opened its data request: the
                            # Data API's defined "peer did not arrive" signal.
                            raise PeerNotArrivedError(
                                peer_role="writer",
                                phase="download",
                                stream_path=self._stream_path,
                            )

                        if resp.status == 404:
                            # The relay may report an absent writer as a 404
                            # whose problem body names ``peer-timeout``.  Only
                            # that exact type is the peer-absence signal; any
                            # other 404 means the dispatched URL or deployment
                            # is wrong and must not be mistaken for a timeout.
                            error_type, detail = await _read_data_error(resp)
                            if error_type == _PEER_TIMEOUT_PROBLEM_TYPE:
                                raise PeerNotArrivedError(
                                    peer_role="writer",
                                    phase="download",
                                    stream_path=self._stream_path,
                                )
                            reason = f" {resp.reason}" if resp.reason else ""
                            message = f"Download failed: HTTP 404{reason}"
                            if detail:
                                message = f"{message}: {detail}"
                            message = f"{message}; the data URL or deployment may be wrong"
                            raise DownloadError(
                                message=message,
                                stream_path=self._stream_path,
                            )

                        await self._raise_for_data_status(resp, error_cls=DownloadError, action="Download")

                        # Wrap with decryption if passphrase provided
                        raw_chunks = resp.content.iter_chunked(self._block_size)
                        if self._passphrase:
                            decoder = AgeAutoDecoder(passphrase=self._passphrase)
                            plaintext_chunks = aiter_decode_chunks(raw_chunks, decoder)
                        else:
                            plaintext_chunks = raw_chunks

                        # Consume all plaintext chunks.
                        # On cancellation, abort the transport before the CancelledError
                        # propagates through resp.__aexit__ / session.__aexit__.
                        # Without this, aiohttp calls transport.close() (graceful SSL
                        # shutdown) on the live connection, which waits for the peer to
                        # acknowledge the close_notify — causing the event-loop thread to
                        # hang when the relay is still alive.
                        try:
                            async for chunk in plaintext_chunks:
                                self._buffer.extend(chunk)
                                self._read_event.set()
                        except asyncio.CancelledError:
                            if resp.connection is not None and resp.connection.protocol is not None:
                                resp.connection.protocol.abort()
                            raise
                        except ChunkAuthenticationError as e:
                            logger.debug("Data authentication failed: %s", e)
                            raise DataAuthenticationError(
                                message=f"Decryption failed: {e}",
                                stream_path=self._stream_path,
                                original_error=e,
                            ) from e
                        except ValueError as e:
                            # age-rt can raise a bare ValueError (or UnicodeDecodeError)
                            # on malformed headers; only decrypted streams can get here
                            # from the decoder, so map it to a decryption failure.
                            if not self._passphrase:
                                raise
                            logger.debug("Decryption failed: %s", e)
                            raise DecryptionError(
                                message=f"Decryption failed: {e}",
                                stream_path=self._stream_path,
                                original_error=e,
                            ) from e

                        # Mark EOF and wake any waiting readers
                        self._eof = True
                        self._read_event.set()
                        logger.debug("EOF reached, all data buffered")

                        # Success
                        return

        except Exception as exc:
            # Never raise from the task: store the mapped error for read_* to surface.
            self._exception = self._download_error(exc)
        finally:
            # Always wake up waiting readers, even on exception or cancellation
            self._read_event.set()

    def _download_error(self, exc: Exception) -> Exception:
        """Map an exception from the download task to the error readers surface."""
        if isinstance(exc, (ZebraStreamError, ValueError)):
            return exc
        if isinstance(exc, AgeRTError):
            # Log at DEBUG — the exception is stored in self._exception and will be
            # raised at the read site, where the caller (e.g. CLI) logs at ERROR.
            logger.debug("Decryption failed: %s", exc)
            return DecryptionError(
                message=f"Decryption failed: {exc}",
                stream_path=self._stream_path,
                original_error=exc,
            )
        if isinstance(exc, aiohttp.ClientError):
            # Describe the transport failure without echoing the dispatched URL
            detail = _describe_aiohttp_error(exc)
            logger.debug("Download failed: %s", detail)
            return DownloadError(
                message=f"Download failed: {detail}",
                stream_path=self._stream_path,
                original_error=exc,
            )
        detail = _scrub_secrets(str(exc))
        logger.debug("Download failed unexpectedly: %s", detail)
        return DownloadError(
            message=f"Download failed unexpectedly: {detail}",
            stream_path=self._stream_path,
            original_error=exc,
        )

    async def abort(self) -> None:
        """
        Abort the reader immediately without protocol validation.

        Cancels the download task in-flight and returns without waiting for it
        to finish.  The stream manager then cancels its in-flight calls and
        releases its lease on the event-loop thread: a private loop is stopped
        and anyio cancels remaining tasks as part of its normal teardown, while
        a shared :class:`EventLoopThread` keeps running for other streams.

        Call this instead of :meth:`stop` when an exception is already
        propagating (e.g. :class:`KeyboardInterrupt`) and a fast exit is
        required.  Skips ``eof_received`` / ``eof_consumed`` validation.

        This method is idempotent and safe to call multiple times.
        """
        if self._closed:
            logger.debug("AsyncReader.abort() called but already closed")
            return

        logger.debug("Aborting AsyncReader (no validation)")

        if self._download_task is not None:
            # Do not await — the stream manager cancels in-flight calls and, for
            # a private loop, portal teardown cancels and joins remaining tasks.
            self._download_task.cancel()

        # Unblock any read call currently waiting on _read_event in the event
        # loop.  Without this, a private loop shutdown would wait indefinitely in
        # BlockingPortal.__aexit__ for a task parked on the event.
        if self._exception is None:
            self._exception = StreamClosedError(operation="read", stream_path=self._stream_path)
        self._read_event.set()

        self.is_started = False
        self._closed = True
        logger.debug("AsyncReader aborted")
