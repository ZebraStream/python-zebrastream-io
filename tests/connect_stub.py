# SPDX-License-Identifier: MIT
"""Stateful in-process Connect API stub for client tests.

The stub implements the server's wire behavior at the HTTP level, including the verb-suffixed routes
(``:wait``, ``:accept`` and ``:reject``).  It does not import anything from
``src``; tests drive it either through raw :class:`aiohttp` requests,
:meth:`ConnectStub.fetch` or :meth:`ConnectStub.peer`, which plays the
*other* peer of a handshake.

Routes
------

Connect routes carry a verb suffix: the verb is the part after the last ``:``
of the stream address.  A path-segment encoder turns ``:`` into ``%3A``; the
server decodes before routing, so ``%3A`` behaves like ``:``.

* ``POST {base}/v0{stream}:wait`` -- the wait.  Any other method answers
  ``405`` with ``Allow: POST``.
* ``PUT {base}/v0{stream}:accept`` and ``PUT {base}/v0{stream}:reject`` -- the
  decisions.  Any other method answers ``405`` with ``Allow: PUT``.  The verb
  selects the decision, so neither URL carries a ``decision`` member.
* The bare stream (no verb), an unknown verb, a wrong-case verb such as
  ``:Wait`` and a trailing ``/`` are no route: ``404`` ``invalid-request``,
  answered by routing before authentication.

Verbs are case-sensitive.  ``{stream}`` is ``{userspace}/{path}`` and its
segments never contain ``:``.

Scope of this module
--------------------

The stub implements both the **wait side** and the **decision side**
(``PUT`` on ``accept.url`` / ``reject.url``), the turn order (``T1`` is the
first peer, ``T2`` the second; tests use these names throughout),
held/detached/re-attached decisions, answer retention, the transfer veto and
the fast path for ``confirm=auto``.  See the decision section below for the
server model and the fault hooks for the client tests.

Wait side
---------

* The stream address must start with ``/``, use lowercase ``[a-z0-9._-]``
  segments and have no trailing ``/``.
* The wait is authenticated with ``Authorization: Bearer <key>`` only.  A
  missing or malformed header answers ``403 forbidden``; an unknown key
  answers ``401 unauthorized``.
* An optional body is a single JSON object ``{"params": {...}}``.  The
  raw-body cap (default 4096 bytes, :attr:`ConnectStub.body_cap`) is checked
  before the content type.  ``413``/``415``/``422`` never register a wait.
* Only ``mode``, ``timeout``, ``keepalive`` and ``confirm`` are accepted as
  query members.  ``confirm`` is ``manual`` (default) or ``auto``; the former
  ``ack`` member is unknown and answers ``422``, as do ``decision`` and
  ``access_token``.  Unknown, repeated or invalid members answer ``422``.
* Validation order: draining (``503``, ``:wait`` only, before a decision
  ``PUT``) first, then rate limiting, then routing/method and query/body
  validation, then authentication.
* Streamed waits answer HTTP 200 immediately, write one ``"\\n"`` at once, a
  heartbeat ``"\\n"`` every effective interval, then one JSON record.
  Non-streamed waits use the real HTTP status.
* Records use ``state: matched|dispatched`` and problems use
  ``urn:zebrastream:problem:<code>`` with ``title``/``status``/``detail``;
  ``422`` adds an ``errors`` list and streamed problems add a ``headers``
  member.
* ``confirm=manual|auto`` freshness is evaluated on the wait side: a fresh auto
  peer implies consent, a stale one receives a liveness-only offer (no
  ``reject``).  When every consent is implied and fresh the outcome is
  delivered on the waits.
* The waiting room is newest-wins per stream+role, the stream has a single
  negotiation slot, and a peer is silently requeued when the first peer never
  decides or its offer was lost.

The Data API relay (writer ``PUT`` / reader ``GET``) issues the transfer URL of
a dispatched outcome.  The URL carries a signed-looking ``timeout=30`` and
``sig`` query (it must be used verbatim), and the token is accepted as
``Authorization: Bearer`` or as an ``access_token`` query member.  A token is
**single-use**: a second request with the same token answers ``401`` with the
detail ``Access token already used`` (the one exception is a ``429`` injected
by :attr:`ConnectStub.data_rate_limit_first`, which is answered before the
token is spent).  A reader whose writer never arrives is answered with ``408``
after :attr:`ConnectStub.data_peer_wait` seconds.

Decision side
-------------

One :class:`_Decision` per peer is shared by that peer's accept and reject URL:

* A decision URL is ``{origin}/v0{stream}:accept?access_token=<token>``, or
  ``:reject`` with the same token.  ``access_token`` is the only query member;
  any other member (including the removed ``decision``) answers ``422``.  The
  verb selects accept or reject: a ``PUT`` on either URL dispatches to the
  decision handler, and a wait (``POST``) carrying ``access_token`` answers
  ``422``.
* A first accept is **held** (the request stays open and silent) until both
  peers have consented.  A reject answers ``204`` at once and ends the session.
* Repeating the same decision while it is held replaces the held request; the
  older connection gets ``409 replaced``.  Repeating it after the answer exists
  returns the stored answer with the same transfer token and the remaining
  ``expires_in``.  A different decision answers ``409 already-decided``.
  Unknown, expired or ended capabilities answer ``410 session-gone``.
* A reject after this peer's own recorded accept, while the session is still
  negotiating, **withdraws** it: the held accept answers ``409 withdrawn``, the
  reject answers ``204``, the counterpart gets ``rejected``, and a later repeat
  of the old accept answers ``409 already-decided``.
* Turn order is ``first`` (T1, older wait) then ``second`` (T2).  T2 is only
  offered after T1's decision; when T1 rejects, T2's wait ends ``404 rejected``.
  When T2 rejects, T1's held accept ends ``404 rejected``.
* Dispatch requires both consents and every explicit accept to be attached.  A
  dropped held connection is *detached*; a repeat reattaches it.  At the
  decision deadline an attached held request gets ``404 peer-timeout`` and a
  detached one gets a stored ``410 session-gone``.
* ``transfer`` is attached only when every recorded accept allows it.
  Answers are retained until shortly before the transfer token expires, or for
  about one decision window without a transfer.

Window arithmetic
-----------------

An offer advertises ``expires_in = max(1, ceil(accept_window))``.  The stub
therefore enforces ``max(accept_window, expires_in) + accept_grace`` as the
session deadline, so a decision submitted within the advertised ``E`` can never
answer ``410`` and a held T1 accept stays silent until ``E + grace``.  A
fractional ``accept_window`` remains usable for fast tests (the advertised
``E`` is rounded up); tests that need exact timing should use whole seconds.

Fault injection (decisions)
---------------------------

Per-request, one-shot actions (:attr:`ConnectStub.accept_action` or
:meth:`ConnectStub.queue_accept_action`):

* ``"drop_connection"`` -- read the request, then abort the connection without
  an answer (the decision is **not** processed).
* ``"process_then_drop"`` -- process and store the decision (and answer), then
  abort before answering; a repeat returns the stored answer with the same
  token.
* ``"http_500"`` -- well-formed Connect ``internal`` problem (HTTP 500).
* ``"http_500_html_forged"`` -- HTTP 500 ``text/html`` that mentions the
  ``urn:zebrastream:problem:internal`` text but is not a Connect problem.
* ``"http_502_forged_internal"`` -- ``application/problem+json`` with HTTP 502
  but body ``status`` 500 (not a well-formed Connect problem).
* ``"http_502_html"`` -- canned non-Connect ``502`` HTML body.
* ``"http_429_rate_limited"`` -- ``429`` with ``Retry-After: 1``.
* ``"http_503_unavailable"`` -- ``503`` with ``Retry-After: 1`` before
  evaluation.
* ``"http_204_on_accept"`` -- a bare ``204`` answering an accept (invalid: an
  accept always answers with an outcome or a problem).
* ``"replaced_on_only_request"`` -- a well-formed ``409 replaced`` to the
  client's only outstanding request (a transparent library retry); a repeat
  returns the real answer.
* ``"redirect_302"`` -- bare ``302`` with a ``Location`` header.
* ``"garbage_json"`` -- HTTP 200 with a non-JSON body (truncated JSON).

``stub.decision_fail_first = N`` answers the next ``N`` decision requests with
``stub.decision_fail_first_action`` (``"http_503_unavailable"`` by default).
:attr:`ConnectStub.decision_requests` records every decision request
(method, ``kind`` from the verb, lowercased headers with credential values
redacted, content type, the literal request target, body bytes, status and
outcome); :attr:`ConnectStub.decision_request_count` is its length.
"""

from __future__ import annotations

import asyncio
import contextlib
import http
import json
import math
import re
import secrets
import urllib.parse
from collections import deque
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Final, Literal

import aiohttp
from aiohttp import web
from aiohttp.test_utils import TestServer
from multidict import CIMultiDict, MultiDict

Role = Literal["reader", "writer"]
WaitMode = Literal["read", "write"]
ConfirmMode = Literal["manual", "auto"]

PROBLEM_PREFIX: Final = "urn:zebrastream:problem:"

#: One-shot wait action: abort the connection as soon as the wait is matched.
DROP_AFTER_MATCH: Final = "drop_after_match"
#: One-shot wait action: answer with a bare HTTP 302 (no Connect body).
REDIRECT_302: Final = "redirect_302"
#: Every string form accepted by :meth:`ConnectStub.queue_wait_action`.
_WAIT_ACTIONS: Final = frozenset({DROP_AFTER_MATCH, REDIRECT_302})

#: Decision-side fault actions understood by the PUT handler.
DECISION_DROP_CONNECTION: Final = "drop_connection"
DECISION_HTTP_500: Final = "http_500"
DECISION_HTTP_502_NON_CONNECT: Final = "http_502_html"
DECISION_HTTP_429: Final = "http_429_rate_limited"
DECISION_HTTP_503: Final = "http_503_unavailable"
DECISION_REDIRECT_302: Final = "redirect_302"
DECISION_GARBAGE_JSON: Final = "garbage_json"
#: Process and store the decision (and any answer), then abort before answering.
DECISION_PROCESS_THEN_DROP: Final = "process_then_drop"
#: HTTP 500 ``text/html`` that *mentions* the internal URN but is not a problem.
DECISION_HTTP_500_HTML_FORGED: Final = "http_500_html_forged"
#: ``application/problem+json`` whose body ``status`` (500) differs from HTTP 502.
DECISION_HTTP_502_FORGED_INTERNAL: Final = "http_502_forged_internal"
#: A bare HTTP 204 answering an accept (invalid: an accept never confirms receipt).
DECISION_HTTP_204_ON_ACCEPT: Final = "http_204_on_accept"
#: A well-formed ``replaced`` 409 to the client's only outstanding request.
DECISION_REPLACED_ON_ONLY_REQUEST: Final = "replaced_on_only_request"

#: Actions that first record the decision, then fail the response (the decision
#: is not consumed by the failure; a repeat observes the recorded state).
POST_EVAL_ACTIONS: Final = frozenset({DECISION_PROCESS_THEN_DROP, DECISION_REPLACED_ON_ONLY_REQUEST})

#: Decision-side fault actions (one-shot or the ``decision_fail_first`` hook).
ACCEPT_ACTIONS: Final = frozenset(
    {
        DECISION_DROP_CONNECTION,
        DECISION_HTTP_500,
        DECISION_HTTP_502_NON_CONNECT,
        DECISION_HTTP_429,
        DECISION_HTTP_503,
        DECISION_REDIRECT_302,
        DECISION_GARBAGE_JSON,
        DECISION_PROCESS_THEN_DROP,
        DECISION_HTTP_500_HTML_FORGED,
        DECISION_HTTP_502_FORGED_INTERNAL,
        DECISION_HTTP_204_ON_ACCEPT,
        DECISION_REPLACED_ON_ONLY_REQUEST,
    }
)

_PARAM_KEY_RE: Final = re.compile(r"[a-z0-9._-]{1,64}")
_STREAM_SEGMENT_RE: Final = re.compile(r"[a-z0-9._-]+")
_DIGITS_RE: Final = re.compile(r"\+?[0-9]+")

#: Query members accepted on a wait.
WAIT_QUERY_MEMBERS: Final = frozenset({"mode", "timeout", "keepalive", "confirm"})

_PROBLEM_TITLES: Final[dict[str, str]] = {
    "peer-timeout": "Not Found",
    "replaced": "Conflict",
    "rejected": "Not Found",
    "already-decided": "Conflict",
    "session-gone": "Gone",
    "payload-too-large": "Payload Too Large",
    "invalid-request": "Unprocessable Entity",
    "unauthorized": "Unauthorized",
    "forbidden": "Forbidden",
    "rate-limited": "Too Many Requests",
    "unavailable": "Service Unavailable",
    "unsupported-media-type": "Unsupported Media Type",
    "method-not-allowed": "Method Not Allowed",
    "internal": "Internal Server Error",
}

# ---------------------------------------------------------------------------
# Problems and small helpers
# ---------------------------------------------------------------------------


def problem(
    type: str,
    status: int,
    *,
    headers: Mapping[str, str] | None = None,
    detail: str | None = None,
    streamed: bool = False,
) -> WaitProblem:
    """Build a one-shot problem to answer a wait with.

    *type* may be a short name (``"rate-limited"``) or a full URN.  With
    ``streamed=True`` and ``keepalive > 0`` the problem is delivered as the
    terminal streamed object (HTTP 200 plus the problem body); otherwise the
    real HTTP status is used.
    """
    return WaitProblem(type=type, status=status, headers=dict(headers or {}), detail=detail, streamed=streamed)


@dataclass(frozen=True)
class WaitProblem:
    """One-shot problem injected for the next wait request."""

    type: str
    status: int
    headers: dict[str, str] = field(default_factory=dict)
    detail: str | None = None
    streamed: bool = False


def _problem_urn(name: str) -> str:
    if name.startswith("urn:"):
        return name
    return f"{PROBLEM_PREFIX}{name}"


def _problem_code(name: str) -> str:
    return name[len(PROBLEM_PREFIX) :] if name.startswith(PROBLEM_PREFIX) else name


def _problem_title(status: int, name: str) -> str:
    try:
        return http.HTTPStatus(status).phrase
    except ValueError:
        return _PROBLEM_TITLES.get(_problem_code(name), "Error")


def _problem_payload(
    name: str,
    status: int,
    *,
    detail: str | None = None,
    errors: list[dict[str, Any]] | None = None,
    headers: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "type": _problem_urn(name),
        "title": _problem_title(status, name),
        "status": status,
        "detail": detail or "",
    }
    if errors:
        payload["errors"] = errors
    if headers:
        payload["headers"] = dict(headers)
    return payload


def _expired_payload() -> dict[str, Any]:
    """The record for a wait nobody answered (HTTP 200, no problem)."""
    return {"status": 200, "state": "expired"}


def _error(loc: list[str], msg: str, type_: str) -> dict[str, Any]:
    """A Pydantic-shaped validation error that never echoes input."""
    return {"loc": loc, "msg": msg, "type": type_}


def _query_dict(query: MultiDict[str]) -> dict[str, list[str]]:
    return {key: query.getall(key) for key in query}


def _decode_json(status: int, body: bytes) -> dict[str, Any]:
    try:
        parsed = json.loads(body)
    except ValueError:
        return {"status": status, "body": body.decode("utf-8", "replace")}
    if isinstance(parsed, dict):
        return parsed
    return {"status": status, "body": parsed}


def _encode_json(payload: Any) -> bytes:
    """Compact JSON bytes, so a test can reason about the raw body cap."""
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


class _DuplicateKey(ValueError):
    """Raised while parsing a JSON object with a repeated key."""


def _pairs_no_duplicates(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    obj: dict[str, Any] = {}
    for key, value in pairs:
        if key in obj:
            raise _DuplicateKey(key)
        obj[key] = value
    return obj


def _reject_constant(value: str) -> Any:
    raise ValueError(f"non-finite JSON number: {value}")


def _check_utf8(value: str) -> None:
    """Reject lone surrogates and other values that cannot be UTF-8 encoded."""
    value.encode("utf-8")


#: Request headers whose value is never retained in a decision record.
_REDACTED_HEADERS: Final = frozenset({"authorization", "cookie"})


def _decision_headers(headers: Mapping[str, str]) -> dict[str, str]:
    """Lowercased request headers, with credential *values* redacted.

    The key stays present so a test can assert, for example, that a client sent
    no ``Authorization`` header (and not merely an empty one).
    """
    recorded: dict[str, str] = {}
    for name, value in headers.items():
        key = name.lower()
        recorded[key] = "<redacted>" if key in _REDACTED_HEADERS else value
    return recorded


# ---------------------------------------------------------------------------
# Request records
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class WaitRequestRecord:
    """A recorded wait request (as sent by the client)."""

    method: str
    stream: str
    path: str
    query: dict[str, list[str]]
    headers: dict[str, str]
    body: bytes
    params: dict[str, str]
    mode: str | None
    role: Role | None
    keepalive: int | None
    timeout: int | None
    confirm: str | None
    has_authorization: bool
    authorization_valid: bool
    streamed: bool
    effective_keepalive: float | None


@dataclass
class DecisionRequestRecord:
    """Every request to a decision capability; tokens are never stored.

    ``kind`` is the URL's verb (``"accept"``/``"reject"``).  ``outcome`` is a
    short server-side label such as ``"held"``, ``"outcome"``, ``"rejected"``,
    ``"already-decided"``, ``"session-gone"``, ``"invalid"``, ``"detached"`` or
    ``"fault"``.  The decision body fields (``reply``, ``transfer``, ``message``,
    ``retry_after``) are parsed after the capability resolves.

    ``headers`` is lowercased; the value of ``authorization``/``cookie`` is
    replaced by ``"<redacted>"`` while the key stays present.  ``content_type``
    is the raw request content type.  ``raw_url_path_and_query`` is the literal
    request target, so URL rewriting by the client is detectable — it therefore
    **contains the decision token** and must not be logged.
    """

    method: str
    kind: str | None
    role: Role | None
    session: str | None
    body: bytes
    headers: dict[str, str] = field(default_factory=dict)
    content_type: str | None = None
    raw_url_path_and_query: str = ""
    status: int | None = None
    outcome: str = "pending"
    fault: str | None = None
    reply: dict[str, str] = field(default_factory=dict)
    transfer: bool | None = None
    message: str | None = None
    retry_after: int | None = None
    has_authorization: bool = False


@dataclass(frozen=True)
class DataRequestRecord:
    """A recorded Data API request."""

    method: str
    raw_path: str
    path: str
    query: dict[str, list[str]]
    authorization: str | None
    body: bytes


@dataclass(frozen=True)
class RawResponse:
    """A fully-read response returned by :meth:`ConnectStub.fetch`."""

    status: int
    headers: CIMultiDict[str]
    body: bytes

    def json(self) -> Any:
        return json.loads(self.body)


# ---------------------------------------------------------------------------
# Internal state
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _WaitOutcome:
    payload: dict[str, Any]
    http_status: int
    headers: dict[str, str] = field(default_factory=dict)
    transfer_expires_at: float | None = None
    """Absolute monotonic deadline of a ``transfer`` token, if any."""


def _problem_outcome(
    name: str,
    status: int,
    detail: str | None = None,
    *,
    headers: Mapping[str, str] | None = None,
) -> _WaitOutcome:
    return _WaitOutcome(_problem_payload(name, status, detail=detail), status, dict(headers or {}))


@dataclass(eq=False)
class _HeldRequest:
    """One open decision request waiting for the answer of its session."""

    future: asyncio.Future[_WaitOutcome]


@dataclass
class _Decision:
    """Per-peer decision state shared by the accept and reject URLs."""

    kind: Literal["accept", "reject"]
    reply: dict[str, str] = field(default_factory=dict)
    transfer: bool = True
    message: str | None = None
    retry_after: int | None = None
    attached: bool = True
    implied: bool = False
    answer: _WaitOutcome | None = None
    signature: tuple[Any, ...] | None = None
    """Normalized identity of the decision (kind + normalized body)."""
    held: _HeldRequest | None = None
    retain_until: float | None = None
    requested_at: float = 0.0


@dataclass(eq=False)
class _Waiter:
    role: Role
    stream: str
    path: str
    seq: int
    params: dict[str, str]
    keepalive: float
    streamed: bool
    timeout: float | None
    confirm: ConfirmMode
    registered_at: float
    future: asyncio.Future[_WaitOutcome]
    drop_after_match: bool = False
    state: str = "waiting"
    session: _Session | None = None


@dataclass(eq=False)
class _Session:
    """One negotiation slot for a stream.

    ``first`` is T1 (older registration) and receives its offer at match time;
    ``second`` is T2, whose wait stays silent until T1's turn completes.
    ``decisions`` and ``decision_tokens`` are per-peer and shared by the
    accept and reject URLs of that peer.
    """

    id: str
    stream: str
    first: _Waiter
    second: _Waiter
    created_at: float
    expires_in: int
    peers: dict[Role, _Waiter] = field(default_factory=dict)
    peer_states: dict[Role, str] = field(default_factory=dict)
    offer_kinds: dict[Role, str | None] = field(default_factory=dict)
    decisions: dict[Role, _Decision | None] = field(default_factory=dict)
    decision_tokens: dict[Role, str] = field(default_factory=dict)
    decision_deadlines: dict[Role, float] = field(default_factory=dict)
    state: str = "negotiating"
    data_session: _DataSession | None = None
    transfer_expires_at: float | None = None
    retention_until: float | None = None

    def other(self, role: Role) -> Role:
        return "writer" if role == "reader" else "reader"


@dataclass(eq=False)
class _DataSession:
    id: str
    path: str
    reader_token: str
    writer_token: str
    expires: int
    signature: str
    writer_body: bytes | None = None
    writer_ready: asyncio.Event = field(default_factory=asyncio.Event)


class _DataTokenAlreadyUsed(Exception):
    """A single-use data token was presented a second time."""  # ---------------------------------------------------------------------------


# Client-side helpers
# ---------------------------------------------------------------------------


class StubWaitResponse:
    """An open (usually streamed) wait response with observed byte timing.

    Chunks are consumed by a background task as they arrive, so
    :meth:`first_chunk` and :attr:`chunks` expose the heartbeat behavior even
    though the response only ends with the terminal JSON object.
    """

    def __init__(self, response: aiohttp.ClientResponse, started: float) -> None:
        self.response = response
        self.status: int = response.status
        self.headers = response.headers
        self.started = started
        self.chunks: list[tuple[float, bytes]] = []
        self._first = asyncio.Event()
        self._finished = False
        self._task = asyncio.create_task(self._read())

    async def _read(self) -> None:
        loop = asyncio.get_running_loop()
        try:
            async for chunk in self.response.content.iter_any():
                if chunk:
                    self.chunks.append((loop.time() - self.started, chunk))
                    self._first.set()
        finally:
            self._finished = True
            self._first.set()

    @property
    def body(self) -> bytes:
        """All bytes observed so far."""
        return b"".join(chunk for _, chunk in self.chunks)

    @property
    def finished(self) -> bool:
        """Whether the response body has been read to EOF (or the read failed)."""
        return self._finished

    async def first_chunk(self) -> tuple[float, bytes]:
        """Return ``(seconds_since_open, bytes)`` for the first non-empty chunk."""
        await self._first.wait()
        return self.chunks[0] if self.chunks else (0.0, b"")

    async def json(self) -> dict[str, Any]:
        """Wait for EOF and parse the accumulated body as one JSON object."""
        await self._task
        parsed = json.loads(self.body)
        if not isinstance(parsed, dict):
            raise AssertionError(f"expected a JSON object, got {type(parsed).__name__}")
        return parsed

    async def close(self) -> None:
        if not self._task.done():
            self._task.cancel()
        try:
            await self._task
        except (asyncio.CancelledError, aiohttp.ClientError):
            pass
        self.response.close()


class StubPeer:
    """A raw client-side peer used by tests to play the other handshake side.

    All requests use :class:`aiohttp.ClientSession` directly with
    ``allow_redirects=False``.  A peer may be used to start a task that stays
    pending (a silent second-arrived wait).
    """

    def __init__(
        self,
        stub: ConnectStub,
        role: Role,
        path: str,
        *,
        keepalive: int = 0,
        timeout: int | None = None,
        confirm: ConfirmMode = "manual",
        params: Mapping[str, str] | None = None,
    ) -> None:
        self._stub = stub
        self.role: Role = role
        self.path = path
        self.keepalive = keepalive
        self.timeout = timeout
        self.confirm_mode: ConfirmMode = confirm
        self.params: dict[str, str] = dict(params or {})
        self.last_accept_status: int | None = None

    @property
    def wait_query(self) -> dict[str, str]:
        """The full wait query this peer sends."""
        query: dict[str, str] = {"mode": "read" if self.role == "reader" else "write"}
        if self.keepalive:
            query["keepalive"] = str(self.keepalive)
        if self.timeout is not None:
            query["timeout"] = str(self.timeout)
        if self.confirm_mode != "manual":
            query["confirm"] = self.confirm_mode
        return query

    async def open_wait(self) -> StubWaitResponse:
        """Issue the wait without waiting for a result (inspect headers/chunks)."""
        http = self._stub._client_session()
        url = self._stub.url_for(self.path) + ":wait"
        headers = {
            "Authorization": f"Bearer {self._stub.bearer_token}",
            "Accept-Encoding": "identity",
        }
        kwargs: dict[str, Any] = {"params": self.wait_query, "headers": headers, "allow_redirects": False}
        if self.params:
            kwargs["json"] = {"params": self.params}
        started = asyncio.get_running_loop().time()
        response = await http.post(url, **kwargs)
        return StubWaitResponse(response, started)

    async def wait(self) -> dict[str, Any]:
        """Issue the wait and return the parsed offer, outcome or problem object."""
        stream = await self.open_wait()
        try:
            return await stream.json()
        except asyncio.CancelledError:
            await stream.close()
            raise

    async def accept(
        self,
        offer: Mapping[str, Any],
        *,
        reply: Mapping[str, str] | None = None,
        transfer: bool | None = None,
        bodyless: bool | None = None,
    ) -> dict[str, Any]:
        """``PUT`` the offer's accept URL and return the parsed answer (blocks while held)."""
        response = await self.accept_response(offer, reply=reply, transfer=transfer, bodyless=bodyless)
        return _decode_json(response.status, response.body)

    async def accept_response(
        self,
        offer: Mapping[str, Any],
        *,
        reply: Mapping[str, str] | None = None,
        transfer: bool | None = None,
        bodyless: bool | None = None,
    ) -> RawResponse:
        """``PUT`` the offer's accept URL and return the complete response."""
        raw: bytes | None = None
        if bodyless is True:
            assert reply is None and transfer is None, "a body-less accept carries no members"
        elif bodyless is False or reply is not None or transfer is not None:
            payload: dict[str, Any] = {}
            if reply is not None:
                payload["reply"] = dict(reply)
            if transfer is not None:
                payload["transfer"] = transfer
            raw = _encode_json(payload)
        response = await self.put_decision(str(offer["accept"]["url"]), raw=raw)
        self.last_accept_status = response.status
        return response

    async def reject(
        self,
        offer: Mapping[str, Any],
        message: str | None = None,
        *,
        retry_after: int | None = None,
        reply: Mapping[str, str] | None = None,
    ) -> int:
        """``PUT`` the offer's reject URL; return the HTTP status (204 on success)."""
        response = await self.reject_response(offer, message, retry_after=retry_after, reply=reply)
        return response.status

    async def reject_response(
        self,
        offer: Mapping[str, Any],
        message: str | None = None,
        *,
        retry_after: int | None = None,
        reply: Mapping[str, str] | None = None,
    ) -> RawResponse:
        """``PUT`` the offer's reject URL and return the complete response."""
        payload: dict[str, Any] = {}
        if message is not None:
            payload["message"] = message
        if retry_after is not None:
            payload["retry_after"] = retry_after
        if reply is not None:
            payload["reply"] = dict(reply)
        raw = _encode_json(payload) if payload else None
        response = await self.put_decision(str(offer["reject"]["url"]), raw=raw)
        return response

    async def put_decision(
        self,
        url: str,
        *,
        raw: bytes | None = None,
        content_type: str | None = "application/json",
        headers: Mapping[str, str] | None = None,
    ) -> RawResponse:
        """Send one raw ``PUT`` to an opaque decision URL (no ``Authorization``)."""
        return await self.request_url("PUT", url, raw=raw, content_type=content_type, headers=headers)

    async def request_url(
        self,
        method: str,
        url: str,
        *,
        raw: bytes | None = None,
        content_type: str | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> RawResponse:
        """Send one raw request to *url* and read the whole answer."""
        merged: dict[str, str] = {"Accept-Encoding": "identity"}
        if content_type is not None:
            merged["Content-Type"] = content_type
        if headers:
            merged.update(headers)
        http = self._stub._client_session()
        async with http.request(
            method,
            url,
            data=raw,
            headers=merged,
            allow_redirects=False,
        ) as response:
            body = await response.read()
            return RawResponse(status=response.status, headers=CIMultiDict(response.headers), body=body)

    async def put_data(
        self,
        dispatch: Mapping[str, Any],
        body: bytes,
        *,
        bearer: bool = True,
        expect100: bool = False,
        query_token: bool = False,
    ) -> tuple[int, bytes]:
        """PUT *body* to the dispatched data URL (writer side)."""
        transfer = dispatch["transfer"]
        token = transfer["access_token"]
        url = transfer["url"]
        headers = {"Authorization": f"Bearer {token}"} if bearer and not query_token else {}
        params = {"access_token": token} if query_token else None
        http = self._stub._client_session()
        async with http.put(
            str(url),
            data=body,
            headers=headers,
            params=params,
            expect100=expect100,
            allow_redirects=False,
        ) as response:
            data = await response.read()
            return response.status, data

    async def get_data(
        self,
        dispatch: Mapping[str, Any],
        *,
        bearer: bool = True,
        query_token: bool = False,
    ) -> tuple[int, bytes]:
        """GET the dispatched data URL (reader side)."""
        transfer = dispatch["transfer"]
        token = transfer["access_token"]
        url = transfer["url"]
        headers = {"Authorization": f"Bearer {token}"} if bearer and not query_token else {}
        params = {"access_token": token} if query_token else None
        http = self._stub._client_session()
        async with http.get(str(url), headers=headers, params=params, allow_redirects=False) as response:
            data = await response.read()
            return response.status, data


# ---------------------------------------------------------------------------
# The stub
# ---------------------------------------------------------------------------


class ConnectStub:
    """In-process Connect pairing stub.

    See the module docstring for wire behavior, fault hooks and the
    :class:`StubPeer` helpers.
    """

    def __init__(
        self,
        *,
        accept_window: float = 30.0,
        accept_grace: float = 0.0,
        keepalive_min: float | None = None,
        keepalive_max: float = 300.0,
        body_cap: int = 4096,
        timeout_cap: float | None = None,
        min_timeout: float | None = None,
        transfer_lifetime: float = 600.0,
        retention_margin: float = 1.0,
        api_key: str | None = "stub-api-key",
    ) -> None:
        self.accept_window = accept_window
        """Decision window ``E`` in seconds.  Also the freshness horizon.

        Offers advertise ``max(1, ceil(accept_window))``; the enforced session
        deadline is ``max(accept_window, expires_in) + accept_grace`` (see
        :attr:`decision_window`).
        """
        self.accept_grace = accept_grace
        """Extra server grace after ``E`` before a decision deadline fires.

        The server uses 5 s; the stub defaults to 0 so tests stay fast.
        """
        self.keepalive_min = keepalive_min
        """Effective minimum heartbeat interval.

        When set below ``1.0`` the integer-second clamp is ignored and every
        streamed wait uses this value, so tests can run 0.2 s heartbeats.
        """
        self.keepalive_max = keepalive_max
        self.body_cap = body_cap
        """Raw wait-body cap in bytes (``413`` above it)."""
        self.timeout_cap = timeout_cap
        """Optional server cap for ``timeout`` (reported in ``zebrastream-timeout``)."""
        self.min_timeout = min_timeout
        """Optional server floor for ``timeout``; ``None`` keeps requests unchanged.

        Set to ``5`` to model the real server's sub-5-second floor without
        slowing tests that leave it unset.
        """
        self.transfer_lifetime = transfer_lifetime
        """Lifetime of an issued transfer token in seconds."""
        self.retention_margin = retention_margin
        """Answers with a transfer are retained until this many seconds before expiry."""
        self.api_key = api_key
        """The one accepted API key; ``None`` accepts any well-formed bearer token."""
        self.accept_action: str | None = None
        """One-shot decision-side fault (see the module docstring)."""
        self.decision_fail_first = 0
        """Answer this many decision requests with *decision_fail_first_action*."""
        self.decision_fail_first_action = DECISION_HTTP_503
        """Fault action used by :attr:`decision_fail_first`."""

        self.wait_requests: list[WaitRequestRecord] = []
        self.decision_requests: list[DecisionRequestRecord] = []
        """Every decision request with a redacted capability and its outcome."""
        self.data_requests: list[DataRequestRecord] = []
        self.data_token_uses: dict[str, int] = {}
        """How often each data access token was presented.

        A token is spent by its first authorized request; later presentations
        still increment the count but answer ``401``.
        """
        self.data_peer_wait = 10.0
        """Seconds a reader waits for an absent writer before answering ``408``."""
        self.data_rate_limit_first = 0
        """Answer this many data requests with ``429`` before authorizing.

        A rate-limited response does not consume the single-use token.
        """
        self.issued_tokens: list[str] = []
        """Every decision/data token minted, retained so tests can assert non-leakage."""

        self._wait_actions: deque[WaitProblem | str] = deque()
        self._accept_actions: deque[str] = deque()
        self._waiting: dict[tuple[str, Role], _Waiter] = {}
        """Waiting room: one waiter per stream+role, newest wins."""
        self._slots: dict[str, _Session] = {}
        """One negotiation slot per stream."""
        self._sessions: dict[str, _Session] = {}
        self._decision_states: dict[str, tuple[str, Role]] = {}
        """Decision token -> (session id, peer role)."""
        self._data_sessions: dict[str, _DataSession] = {}
        self._data_used: set[str] = set()
        """Tokens already spent by an authorized data request."""
        self._seq = 0
        self._tasks: set[asyncio.Task[None]] = set()
        self._http: aiohttp.ClientSession | None = None

        self.app = web.Application()
        self.app.router.add_route("*", "/v0", self._handle_connect)
        self.app.router.add_route("*", "/v0/{stream:[\\s\\S]*}", self._handle_connect)
        self.app.router.add_get("/data/{path:.*}", self._handle_data_read)
        self.app.router.add_put("/data/{path:.*}", self._handle_data_write)
        self.server = TestServer(self.app)

    # ------------------------------------------------------------------ setup

    async def __aenter__(self) -> ConnectStub:
        self._http = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=None, sock_read=None))
        # The peer helper must never retry on its own.
        setattr(self._http, "_retry_connection", False)
        await self.server.start_server()
        return self

    async def __aexit__(self, *exc: Any) -> None:
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        for task in tasks:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task
        self._tasks.clear()
        if self._http is not None:
            await self._http.close()
            self._http = None
        await self.server.close()

    # ------------------------------------------------------------- public API

    @property
    def connect_api_url(self) -> str:
        """Connect base URL including ``/v0``, e.g. ``http://127.0.0.1:12345/v0``."""
        return f"{self._origin}/v0"

    @property
    def origin(self) -> str:
        """The stub's scheme, host and port (no path)."""
        return self._origin

    @property
    def bearer_token(self) -> str:
        """The token client helpers send (any well-formed token when ``api_key`` is None)."""
        return self.api_key or "any-stub-key"

    @property
    def decision_request_count(self) -> int:
        """Number of requests that reached a decision capability route."""
        return len(self.decision_requests)

    @property
    def accept_requests(self) -> list[DecisionRequestRecord]:
        """Recorded accept decisions (a filtered view of :attr:`decision_requests`)."""
        return [record for record in self.decision_requests if record.kind == "accept" and record.session is not None]

    @property
    def reject_requests(self) -> list[DecisionRequestRecord]:
        """Recorded reject decisions (a filtered view of :attr:`decision_requests`)."""
        return [record for record in self.decision_requests if record.kind == "reject" and record.session is not None]

    def url_for(self, path: str) -> str:
        """Absolute stream URL (no verb suffix) for a path such as ``demo/stream``."""
        return f"{self.connect_api_url}/{path.lstrip('/')}"

    def peer(
        self,
        role: Role,
        path: str,
        *,
        keepalive: int = 0,
        timeout: int | None = None,
        confirm: ConfirmMode = "manual",
        params: Mapping[str, str] | None = None,
    ) -> StubPeer:
        """Create a raw client-side peer for the *other* side of a handshake."""
        if role not in ("reader", "writer"):
            raise ValueError("role must be 'reader' or 'writer'")
        return StubPeer(self, role, path, keepalive=keepalive, timeout=timeout, confirm=confirm, params=params)

    def queue_wait_action(self, action: WaitProblem | str) -> None:
        """Queue a one-shot wait fault for a later request."""
        if isinstance(action, str) and action not in _WAIT_ACTIONS:
            raise ValueError(f"unknown wait action: {action!r}")
        self._wait_actions.append(action)

    def queue_accept_action(self, action: str) -> None:
        """Queue a one-shot decision-side fault (see the module docstring)."""
        if action not in ACCEPT_ACTIONS:
            raise ValueError(f"unknown accept action: {action!r}")
        self._accept_actions.append(action)

    async def fetch(
        self,
        method: str,
        path: str,
        *,
        query: Mapping[str, Any] | Sequence[tuple[str, Any]] | None = None,
        headers: Mapping[str, str] | None = None,
        body: bytes | str | None = None,
        content_type: str | None = None,
        auth: bool = True,
    ) -> RawResponse:
        """Send one raw request to a Connect path and read the whole response.

        *path* is relative to ``/v0``; append the verb yourself
        (``demo/stream:wait``, ``demo/stream:accept``), or use
        :meth:`ConnectStub.peer` for waits.  *auth=False* omits
        ``Authorization``; pass a header via *headers* to test malformed
        credentials.
        """
        url = self.url_for(path) if path else f"{self.connect_api_url}/"
        merged: dict[str, str] = {"Accept-Encoding": "identity"}
        if auth:
            merged["Authorization"] = f"Bearer {self.bearer_token}"
        if headers:
            merged.update(headers)
        if content_type is not None:
            merged["Content-Type"] = content_type
            merged.pop("content-type", None)
        data = body.encode() if isinstance(body, str) else body
        http = self._client_session()
        async with http.request(
            method,
            url,
            params=query,
            headers=merged,
            data=data,
            allow_redirects=False,
        ) as response:
            raw = await response.read()
            return RawResponse(status=response.status, headers=CIMultiDict(response.headers), body=raw)

    # -------------------------------------------------------------- internals

    @property
    def _origin(self) -> str:
        return f"{self.server.scheme}://{self.server.host}:{self.server.port}"

    def _client_session(self) -> aiohttp.ClientSession:
        if self._http is None:
            raise RuntimeError("ConnectStub is not running; use 'async with'")
        return self._http

    def _spawn(self, coro: Any) -> asyncio.Task[None]:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    def _effective_keepalive(self, requested: int) -> float:
        if self.keepalive_min is not None and self.keepalive_min < 1.0:
            return float(self.keepalive_min)
        minimum = 10.0 if self.keepalive_min is None else float(self.keepalive_min)
        return min(max(float(requested), minimum), self.keepalive_max)

    def _effective_timeout(self, requested: int | None) -> float | None:
        if requested is None:
            return self.timeout_cap
        effective = float(requested)
        if self.timeout_cap is not None:
            effective = min(effective, self.timeout_cap)
        if self.min_timeout is not None:
            effective = max(effective, float(self.min_timeout))
        return effective

    @property
    def expires_in(self) -> int:
        """The configured decision window ``E`` in whole seconds (rounded up)."""
        return max(1, int(math.ceil(self.accept_window)))

    @property
    def decision_window(self) -> float:
        """The enforced decision window: at least the advertised whole-second ``E``.

        Offers advertise ``expires_in = max(1, ceil(accept_window))``.  A decision
        submitted within that advertised ``E`` must never answer ``410``, so the
        session deadline is ``max(accept_window, expires_in) + accept_grace``.
        Fractional ``accept_window`` values remain usable for fast tests;
        a test that needs exact timing should use whole seconds because the
        advertised ``E`` is rounded up.
        """
        return max(float(self.accept_window), float(self.expires_in))

    def _take_wait_action(self) -> WaitProblem | str | None:
        return self._wait_actions.popleft() if self._wait_actions else None

    def _take_accept_action(self) -> str | None:
        """Consume the next decision-side fault (one-shot queue or attribute)."""
        if self._accept_actions:
            return self._accept_actions.popleft()
        action, self.accept_action = self.accept_action, None
        return action

    def _is_fresh(self, waiter: _Waiter) -> bool:
        return asyncio.get_running_loop().time() - waiter.registered_at <= self.accept_window

    # --------------------------------------------------------- HTTP responses

    def _json_response(
        self, payload: Mapping[str, Any], status: int, *, content_type: str = "application/json"
    ) -> web.Response:
        response = web.Response(status=status, body=json.dumps(payload).encode(), content_type=content_type)
        response.headers["cache-control"] = "no-store"
        response.headers["referrer-policy"] = "no-referrer"
        return response

    def _problem_response(
        self,
        name: str,
        status: int,
        detail: str | None = None,
        *,
        errors: list[dict[str, Any]] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> web.Response:
        payload = _problem_payload(name, status, detail=detail, errors=errors)
        response = web.Response(
            status=status,
            body=json.dumps(payload).encode(),
            content_type="application/problem+json",
            headers=dict(headers or {}),
        )
        response.headers["cache-control"] = "no-store"
        response.headers["referrer-policy"] = "no-referrer"
        return response

    def _validation_response(self, errors: list[dict[str, Any]], detail: str = "Invalid request") -> web.Response:
        return self._problem_response("invalid-request", 422, detail, errors=errors)

    def _abort(self, request: web.Request) -> web.Response:
        transport = request.transport
        if transport is not None:
            transport.abort()
        return web.Response(status=499)

    def _no_route_response(self) -> web.Response:
        """A well-formed ``404 invalid-request`` for a path that is no route."""
        return self._problem_response("invalid-request", 404, "No such Connect route")

    def _wrong_method_response(self, allow: str) -> web.Response:
        """A well-formed ``405 invalid-request`` carrying the URL's own ``Allow``."""
        response = self._problem_response("invalid-request", 405, f"Only {allow} is allowed on this URL")
        response.headers["Allow"] = allow
        return response

    # -------------------------------------------------------------- routing

    async def _handle_connect(self, request: web.Request) -> web.StreamResponse:
        """Dispatch on the verb suffix after the last ``:`` of the stream tail.

        ``request.match_info`` is already percent-decoded, so ``%3A`` in the
        request target behaves like ``:``.  Stream segments never contain
        ``:``, so the suffix can never be part of the stream address.
        """
        tail, verb = _split_verb(request.match_info.get("stream", ""))
        if not tail or tail.endswith("/"):
            # An empty stream or a trailing slash is no route at all, with or
            # without a verb suffix.
            return self._no_route_response()
        if verb == "wait":
            if request.method != "POST":
                return self._wrong_method_response("POST")
            return await self._handle_wait(request, tail)
        if verb in ("accept", "reject"):
            if request.method != "PUT":
                return self._wrong_method_response("PUT")
            return await self._handle_decision_stub(request, verb)
        # The bare stream, an unknown or wrong-case verb and a trailing slash
        # are no route: answered before authentication.
        return self._no_route_response()

    # ------------------------------------------------------------- wait path

    async def _handle_wait(self, request: web.Request, tail: str) -> web.StreamResponse:
        stream = "/" + tail
        action = self._take_wait_action()
        raw_body = await request.read()
        content_type = request.headers.get("Content-Type")

        parsed = _ParsedWait.parse(
            stream=stream,
            query=request.query,
            raw_body=raw_body,
            content_type=content_type,
            body_cap=self.body_cap,
        )
        effective_keepalive = self._effective_keepalive(parsed.keepalive or 0) if (parsed.keepalive or 0) > 0 else None
        effective_timeout = self._effective_timeout(parsed.timeout)
        authorization_valid = self._authorization_valid(request)

        self.wait_requests.append(
            WaitRequestRecord(
                method=request.method,
                stream=stream,
                path=tail,
                query=_query_dict(request.query),
                headers=dict(request.headers),
                body=raw_body,
                params=dict(parsed.params),
                mode=parsed.mode,
                role=parsed.role,
                keepalive=parsed.keepalive,
                timeout=parsed.timeout,
                confirm=parsed.confirm,
                has_authorization="Authorization" in request.headers,
                authorization_valid=authorization_valid,
                streamed=(parsed.keepalive or 0) > 0,
                effective_keepalive=effective_keepalive,
            )
        )

        # The draining/rate-limit hook applies to waits only and comes first,
        # before ordinary validation: a test can simulate shutdown or a rate
        # limit.  A decision ``PUT`` never reaches this handler.
        if isinstance(action, WaitProblem):
            return await self._respond_injected(request, action, effective_keepalive, effective_timeout)
        if action == REDIRECT_302:
            return web.Response(status=302, headers={"Location": self.url_for(tail)})

        if parsed.failure is not None:
            return self._failure_response(parsed.failure)

        # Authentication, after parameters.
        if not authorization_valid:
            if not self._has_well_formed_bearer(request):
                return self._problem_response("forbidden", 403, "Missing or malformed bearer credential")
            return self._problem_response("unauthorized", 401, "Invalid or expired API key")

        # `timeout=0` is an immediate, non-matching poll: it must not displace
        # an existing waiter.
        if parsed.timeout == 0:
            outcome = _WaitOutcome(_expired_payload(), 200)
            if effective_keepalive is not None:
                return await self._write_stream(request, outcome, effective_keepalive, effective_timeout)
            response = self._json_response(outcome.payload, 200)
            if effective_timeout is not None:
                response.headers["zebrastream-timeout"] = _format_seconds(effective_timeout)
            return response

        self._seq += 1
        waiter = _Waiter(
            role=parsed.role,  # type: ignore[arg-type]
            stream=stream,
            path=tail,
            seq=self._seq,
            params=dict(parsed.params),
            keepalive=effective_keepalive or 0.0,
            streamed=effective_keepalive is not None,
            timeout=effective_timeout,
            confirm=parsed.confirm,  # type: ignore[arg-type]
            registered_at=asyncio.get_running_loop().time(),
            future=asyncio.get_running_loop().create_future(),
            drop_after_match=action == DROP_AFTER_MATCH,
        )
        self._register(waiter)
        try:
            if waiter.streamed:
                return await self._serve_stream(request, waiter, effective_timeout)
            return await self._serve_plain(request, waiter, effective_timeout)
        finally:
            self._leave(waiter)

    def _has_well_formed_bearer(self, request: web.Request) -> bool:
        header = request.headers.get("Authorization")
        if header is None:
            return False
        parts = header.split(" ")
        if len(parts) != 2 or parts[0].lower() != "bearer":
            return False
        token = parts[1]
        return bool(token) and not any(char.isspace() for char in token)

    def _authorization_valid(self, request: web.Request) -> bool:
        if not self._has_well_formed_bearer(request):
            return False
        if self.api_key is None:
            return True
        token = request.headers["Authorization"].split(" ", 1)[1]
        return secrets.compare_digest(token, self.api_key)

    def _failure_response(self, failure: _Failure) -> web.Response:
        return self._problem_response(failure.name, failure.status, failure.detail, errors=failure.errors)

    # --------------------------------------------------------------- serving

    async def _serve_plain(
        self,
        request: web.Request,
        waiter: _Waiter,
        timeout: float | None,
    ) -> web.StreamResponse:
        try:
            if timeout is None:
                outcome = await asyncio.shield(waiter.future)
            else:
                outcome = await asyncio.wait_for(asyncio.shield(waiter.future), timeout)
        except asyncio.TimeoutError:
            self._on_timeout(waiter)
            outcome = waiter.future.result()
        if waiter.drop_after_match and outcome.payload.get("state") == "matched":
            self._abort(request)
            self._on_delivery_failed(waiter)
            return web.Response(status=499)
        content_type = "application/problem+json" if self._is_problem(outcome.payload) else "application/json"
        response = self._json_response(outcome.payload, outcome.http_status, content_type=content_type)
        if timeout is not None:
            response.headers["zebrastream-timeout"] = _format_seconds(timeout)
        for name, value in outcome.headers.items():
            response.headers[name] = value
        return response

    async def _prepare_stream(
        self,
        request: web.Request,
        interval: float,
        timeout: float | None,
    ) -> web.StreamResponse:
        headers = {
            "zebrastream-keepalive": _format_seconds(interval),
            "cache-control": "no-store, no-transform",
            "referrer-policy": "no-referrer",
        }
        if timeout is not None:
            headers["zebrastream-timeout"] = _format_seconds(timeout)
        response = web.StreamResponse(status=200, headers=headers)
        response.content_type = "application/json"
        await response.prepare(request)
        return response

    async def _serve_stream(
        self,
        request: web.Request,
        waiter: _Waiter,
        timeout: float | None,
    ) -> web.StreamResponse:
        interval = waiter.keepalive
        response = await self._prepare_stream(request, interval, timeout)
        loop = asyncio.get_running_loop()
        deadline = waiter.registered_at + timeout if timeout is not None else None
        outcome: _WaitOutcome | None = None
        try:
            await response.write(b"\n")
            while not waiter.future.done():
                now = loop.time()
                if deadline is not None and now >= deadline:
                    self._on_timeout(waiter)
                    break
                slice_ = interval
                if deadline is not None:
                    slice_ = min(interval, max(0.0, deadline - now))
                    if slice_ <= 0:
                        self._on_timeout(waiter)
                        break
                try:
                    await asyncio.wait_for(asyncio.shield(waiter.future), slice_)
                except asyncio.TimeoutError:
                    if deadline is not None and loop.time() >= deadline:
                        self._on_timeout(waiter)
                        break
                    await response.write(b"\n")
            outcome = waiter.future.result()
            if waiter.drop_after_match and outcome.payload.get("state") == "matched":
                transport = request.transport
                if transport is not None:
                    transport.abort()
                self._on_delivery_failed(waiter)
                return response
            payload = self._stream_payload(outcome, timeout)
            await response.write(json.dumps(payload).encode())
            await response.write_eof()
        except (ConnectionResetError, RuntimeError):
            if outcome is not None and outcome.payload.get("state") == "matched":
                self._on_delivery_failed(waiter)
            return response
        return response

    def _stream_payload(self, outcome: _WaitOutcome, timeout: float | None) -> dict[str, Any]:
        payload = dict(outcome.payload)
        if not self._is_problem(payload) and payload.get("state") != "expired":
            return payload
        problem_headers: dict[str, str] = dict(payload.get("headers", {}))
        problem_headers.update(outcome.headers)
        if timeout is not None:
            problem_headers.setdefault("zebrastream-timeout", _format_seconds(timeout))
        if problem_headers:
            payload["headers"] = problem_headers
        return payload

    async def _write_stream(
        self,
        request: web.Request,
        outcome: _WaitOutcome,
        interval: float,
        timeout: float | None,
    ) -> web.StreamResponse:
        response = await self._prepare_stream(request, interval, timeout)
        await response.write(b"\n")
        await response.write(json.dumps(self._stream_payload(outcome, timeout)).encode())
        await response.write_eof()
        return response

    async def _respond_injected(
        self,
        request: web.Request,
        action: WaitProblem,
        interval: float | None,
        timeout: float | None,
    ) -> web.StreamResponse:
        payload = _problem_payload(
            action.type,
            action.status,
            detail=action.detail,
            headers=action.headers if (action.streamed and interval is not None) else None,
        )
        if action.streamed and interval is not None:
            outcome = _WaitOutcome(payload, action.status, headers=dict(action.headers))
            return await self._write_stream(request, outcome, interval, timeout)
        name = action.type
        return self._problem_response(
            name,
            action.status,
            action.detail,
            headers=action.headers,
        )

    @staticmethod
    def _is_problem(payload: Mapping[str, Any]) -> bool:
        return "type" in payload and str(payload.get("type", "")).startswith(PROBLEM_PREFIX)

    # ----------------------------------------------------- waiter registration

    def _register(self, waiter: _Waiter) -> None:
        key = (waiter.stream, waiter.role)
        if waiter.stream in self._slots:
            # Peers in a negotiation slot cannot be replaced; a newer
            # same-role wait waits in the waiting room instead.
            existing = self._waiting.get(key)
            if existing is not None and existing is not waiter:
                self._replace(existing)
            waiter.state = "waiting"
            self._waiting[key] = waiter
            return

        existing = self._waiting.get(key)
        if existing is not None and existing is not waiter:
            self._replace(existing)
        waiter.state = "waiting"
        self._waiting[key] = waiter
        self._try_match(waiter.stream)

    def _replace(self, waiter: _Waiter) -> None:
        """Newest wins in the waiting room: the older waiter gets 409 replaced."""
        if waiter.future.done():
            return
        key = (waiter.stream, waiter.role)
        if self._waiting.get(key) is waiter:
            del self._waiting[key]
        self._resolve_problem(waiter, "replaced", 409, "replaced by a newer same-role wait")

    def _try_match(self, stream: str) -> None:
        if stream in self._slots:
            return
        reader = self._waiting.get((stream, "reader"))
        writer = self._waiting.get((stream, "writer"))
        if reader is None or writer is None:
            return
        if reader.future.done() or writer.future.done():
            return
        del self._waiting[(stream, "reader")]
        del self._waiting[(stream, "writer")]

        first, second = (reader, writer) if reader.seq < writer.seq else (writer, reader)
        loop = asyncio.get_running_loop()
        session = _Session(
            id=secrets.token_hex(8),
            stream=stream,
            first=first,
            second=second,
            created_at=loop.time(),
            expires_in=self.expires_in,
            peers={"reader": reader, "writer": writer},
            peer_states={"reader": "pending", "writer": "pending"},
            offer_kinds={"reader": None, "writer": None},
            decisions={"reader": None, "writer": None},
        )
        for role, peer in session.peers.items():
            peer.session = session
            peer.state = "matched"
        self._sessions[session.id] = session
        self._slots[stream] = session
        self._mint_decision_token(session, "reader")
        self._mint_decision_token(session, "writer")

        # T1 receives its offer at match time; T2 stays silent.
        self._take_turn(session, first.role)

    def _take_turn(self, session: _Session, role: Role) -> None:
        if session.state != "negotiating":
            return
        waiter = session.peers[role]
        if waiter.future.done():
            self._expire_session(session)
            return
        if waiter.confirm == "manual":
            session.peer_states[role] = "offered"
            session.offer_kinds[role] = "full"
            self.issue_offer(session, role, liveness=False)
            self._arm_decision_deadline(session, role)
        elif self._is_fresh(waiter):
            session.peer_states[role] = "implied"
            session.decisions[role] = _Decision(kind="accept", implied=True)
            self._advance(session)
        else:
            session.peer_states[role] = "offered"
            session.offer_kinds[role] = "liveness"
            self.issue_offer(session, role, liveness=True)
            self._arm_decision_deadline(session, role)

    def _advance(self, session: _Session) -> None:
        """Start the next pending turn, or finalize when all turns are done."""
        if session.state != "negotiating":
            return
        for role in (session.first.role, session.second.role):
            if session.peer_states.get(role) == "pending":
                self._take_turn(session, role)
                return
        self._after_last_turn(session)

    def _after_last_turn(self, session: _Session) -> None:
        if session.state != "negotiating":
            return
        # Re-check every implied consent.  A slow manual counterpart can
        # make an implied auto peer stale; it then needs a liveness-only offer
        # and its implied consent no longer counts.
        for role in ("reader", "writer"):
            if session.peer_states.get(role) != "implied":
                continue
            waiter = session.peers[role]
            if self._is_fresh(waiter):
                continue
            if waiter.future.done():
                self._expire_session(session)
                return
            session.decisions[role] = None
            session.peer_states[role] = "offered"
            session.offer_kinds[role] = "liveness"
            self.issue_offer(session, role, liveness=True)
            self._arm_decision_deadline(session, role)

        self._maybe_dispatch(session)

    def _maybe_dispatch(self, session: _Session) -> None:
        """Dispatch as soon as every consent exists and every explicit accept is attached."""
        if session.state != "negotiating":
            return
        if not self._all_consents_complete(session):
            return
        if not self._all_explicit_attached(session):
            return
        self.dispatch_session(session)

    def _all_consents_complete(self, session: _Session) -> bool:
        for role in ("reader", "writer"):
            state = session.peer_states.get(role)
            if state == "implied" and self._is_fresh(session.peers[role]):
                continue
            if session.decisions.get(role) is not None:
                continue
            return False
        return True

    def _all_explicit_attached(self, session: _Session) -> bool:
        for role in ("reader", "writer"):
            decision = session.decisions.get(role)
            if decision is None:
                return False
            if decision.kind != "accept":
                return False
            if not decision.implied and not decision.attached:
                return False
        return True

    def _leave(self, waiter: _Waiter) -> None:
        key = (waiter.stream, waiter.role)
        if waiter.future.done():
            if self._waiting.get(key) is waiter:
                del self._waiting[key]
            return
        if waiter.session is not None:
            self._expire_session(waiter.session, exclude=waiter)
            return
        if self._waiting.get(key) is waiter:
            del self._waiting[key]

    def _on_timeout(self, waiter: _Waiter) -> None:
        if waiter.future.done():
            return
        waiter.future.set_result(
            _WaitOutcome(
                _expired_payload(),
                200,
                headers={"zebrastream-timeout": _format_seconds(waiter.timeout)} if waiter.timeout is not None else {},
            )
        )
        if waiter.session is not None:
            self._expire_session(waiter.session, exclude=waiter)
        else:
            key = (waiter.stream, waiter.role)
            if self._waiting.get(key) is waiter:
                del self._waiting[key]

    def _on_delivery_failed(self, waiter: _Waiter) -> None:
        """The client never received an answer; requeue its counterpart silently."""
        session = waiter.session
        if session is not None and session.state == "negotiating":
            self._expire_session(session)

    def _expire_session(self, session: _Session, *, exclude: _Waiter | None = None) -> None:
        """End a negotiation without a dispatch.

        Peers that never received an offer are silently requeued.  A
        recorded decision that never got an answer (only possible when the
        other wait vanished) is answered or stored ``410 session-gone``.
        """
        if session.state != "negotiating":
            return
        session.state = "expired"
        now = asyncio.get_running_loop().time()
        stored: list[Role] = []
        for role in ("reader", "writer"):
            decision = session.decisions.get(role)
            if decision is not None and decision.answer is None:
                decision.answer = _problem_outcome("session-gone", 410, "The session ended")
                decision.retain_until = now + self.accept_window
                stored.append(role)
        if stored:
            self._schedule_retention(session)
        else:
            self._drop_tokens(session)
        for role in ("reader", "writer"):
            waiter = session.peers[role]
            waiter.session = None
            if waiter is exclude or waiter.future.done():
                continue
            decision = session.decisions.get(role)
            if decision is not None and decision.answer is not None:
                # A pending implied wait gets the stored terminal answer.
                waiter.state = "expired"
                waiter.future.set_result(decision.answer)
                continue
            # A requeued peer keeps its age, timeout and params, and is
            # replaced if a newer same-role waiter already holds the room.
            self._place_in_waiting_room(waiter)
        for role in ("reader", "writer"):
            self._release_held(session, role)
        self._free_slot(session)
        self._try_match(session.stream)

    def _place_in_waiting_room(self, waiter: _Waiter) -> None:
        key = (waiter.stream, waiter.role)
        existing = self._waiting.get(key)
        if existing is not None and existing is not waiter and not existing.future.done():
            self._resolve_problem(waiter, "replaced", 409, "replaced by a newer same-role wait")
            return
        waiter.state = "waiting"
        self._waiting[key] = waiter

    def _free_slot(self, session: _Session) -> None:
        if self._slots.get(session.stream) is session:
            del self._slots[session.stream]

    def _resolve_problem(
        self,
        waiter: _Waiter,
        name: str,
        status: int,
        detail: str | None = None,
        *,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        if not waiter.future.done():
            payload = _problem_payload(name, status, detail=detail)
            waiter.future.set_result(_WaitOutcome(payload, status, dict(headers or {})))

    # ----------------------------------------------------- decisions / offers

    def _mint_decision_token(self, session: _Session, role: Role) -> str:
        # Every token contains characters that change under a naive URL
        # re-quote/rebuild (``~``, an encoded ``+`` and an encoded ``/``), so a
        # client that parses and reconstructs the URL instead of using it
        # verbatim fails the capability lookup.
        token = secrets.token_urlsafe(18) + "~decide+token/0"
        self.issued_tokens.append(token)
        session.decision_tokens[role] = token
        self._decision_states[token] = (session.id, role)
        return token

    def _decision_url(self, session: _Session, role: Role, verb: Literal["accept", "reject"]) -> str:
        token = session.decision_tokens[role]
        query = urllib.parse.urlencode({"access_token": token})
        return f"{self.connect_api_url}{session.stream}:{verb}?{query}"

    def _build_offer(self, session: _Session, role: Role, *, liveness: bool) -> dict[str, Any]:
        other = session.other(role)
        peer = session.peers[other]
        offer: dict[str, Any] = {
            "status": 200,
            "state": "matched",
            "session": session.id,
            "role": role,
            "expires_in": session.expires_in,
            "peer": {"role": other, "params": dict(peer.params)},
            "accept": {"url": self._decision_url(session, role, "accept")},
        }
        if not liveness:
            offer["reject"] = {"url": self._decision_url(session, role, "reject")}
        return offer

    def issue_offer(self, session: _Session, role: Role, *, liveness: bool) -> None:
        """Deliver a full or liveness-only offer to *role*."""
        waiter = session.peers[role]
        if waiter.future.done():
            return
        waiter.state = "offered"
        waiter.future.set_result(_WaitOutcome(self._build_offer(session, role, liveness=liveness), 200))

    def _transfer_allowed(self, session: _Session) -> bool:
        """A transfer needs every consent; an accept may veto it."""
        for role in ("reader", "writer"):
            decision = session.decisions.get(role)
            if decision is None or decision.kind != "accept" or not decision.transfer:
                return False
        return True

    def _data_url(self, session: _Session, role: Role) -> str:
        mode = "read" if role == "reader" else "write"
        assert session.data_session is not None
        signature = urllib.parse.quote(session.data_session.signature, safe="")
        return (
            f"{self._origin}/data/{session.stream.lstrip('/')}"
            f"?session={session.id}&mode={mode}&timeout=30&sig={signature}"
        )

    def _data_token(self, session: _Session, role: Role) -> str:
        assert session.data_session is not None
        return session.data_session.reader_token if role == "reader" else session.data_session.writer_token

    def _build_outcome(self, session: _Session, role: Role) -> dict[str, Any]:
        other = session.other(role)
        peer = session.peers[other]
        decision = session.decisions.get(other)
        reply = dict(decision.reply) if decision is not None else {}
        payload: dict[str, Any] = {
            "status": 200,
            "state": "dispatched",
            "session": session.id,
            "role": role,
            "peer": {"role": other, "params": dict(peer.params), "reply": reply},
        }
        if session.transfer_expires_at is not None:
            expires_in = int(session.transfer_expires_at - asyncio.get_running_loop().time())
            payload["transfer"] = {
                "url": self._data_url(session, role),
                "access_token": self._data_token(session, role),
                "expires_in": max(0, expires_in),
            }
        return payload

    def dispatch_session(self, session: _Session) -> None:
        """Finalize a session once every consent is recorded and attached."""
        if session.state != "negotiating":
            return
        now = asyncio.get_running_loop().time()
        session.state = "dispatched"
        if self._transfer_allowed(session):
            session.data_session = _DataSession(
                id=session.id,
                path=session.stream,
                reader_token=secrets.token_urlsafe(24),
                writer_token=secrets.token_urlsafe(24),
                expires=int(self.transfer_lifetime),
                signature=secrets.token_urlsafe(18),
            )
            self.issued_tokens.extend([session.data_session.reader_token, session.data_session.writer_token])
            self._data_sessions[session.id] = session.data_session
            session.transfer_expires_at = now + self.transfer_lifetime
        # Store every answer before releasing any held request.
        for role in ("reader", "writer"):
            decision = session.decisions.get(role)
            if decision is None:
                decision = _Decision(kind="accept", implied=True)
                session.decisions[role] = decision
            outcome = _WaitOutcome(
                self._build_outcome(session, role),
                200,
                transfer_expires_at=session.transfer_expires_at,
            )
            decision.answer = outcome
            decision.retain_until = self._retention_deadline(outcome, now)
        for role in ("reader", "writer"):
            waiter = session.peers[role]
            if not waiter.future.done():
                waiter.state = "dispatched"
                waiter.future.set_result(session.decisions[role].answer)  # type: ignore[union-attr]
            self._release_held(session, role)
        self._schedule_retention(session)
        self._free_slot(session)
        self._try_match(session.stream)

    def _drop_tokens(self, session: _Session, roles: Sequence[Role] | None = None) -> None:
        for role in roles or ("reader", "writer"):
            token = session.decision_tokens.get(role)
            if token is not None:
                self._decision_states.pop(token, None)

    # ------------------------------------------------------------ retention

    def _retention_deadline(self, outcome: _WaitOutcome, now: float) -> float:
        if outcome.transfer_expires_at is not None:
            return outcome.transfer_expires_at - self.retention_margin
        return now + self.accept_window

    def _schedule_retention(self, session: _Session) -> None:
        deadlines = [
            decision.retain_until
            for decision in session.decisions.values()
            if decision is not None and decision.answer is not None and decision.retain_until is not None
        ]
        if not deadlines:
            return
        session.retention_until = max(deadlines)
        self._spawn(self._retention_task(session))

    async def _retention_task(self, session: _Session) -> None:
        loop = asyncio.get_running_loop()
        try:
            while True:
                pending = [
                    decision.retain_until
                    for decision in session.decisions.values()
                    if decision is not None and decision.answer is not None and decision.retain_until is not None
                ]
                if not pending:
                    break
                wait = min(pending) - loop.time()
                if wait > 0:
                    await asyncio.sleep(wait)
                now = loop.time()
                for decision in session.decisions.values():
                    if (
                        decision is not None
                        and decision.answer is not None
                        and decision.retain_until is not None
                        and now >= decision.retain_until
                    ):
                        decision.answer = None
        except asyncio.CancelledError:
            return
        self._drop_tokens(session)
        self._sessions.pop(session.id, None)

    def _answer_expired(self, decision: _Decision) -> bool:
        if decision.answer is None:
            return False
        if decision.retain_until is None:
            return False
        return asyncio.get_running_loop().time() >= decision.retain_until

    def _release_held(self, session: _Session, role: Role) -> None:
        decision = session.decisions.get(role)
        if decision is None:
            return
        held, decision.held = decision.held, None
        if held is not None and not held.future.done() and decision.answer is not None:
            held.future.set_result(decision.answer)

    def _attach_decision(self, session: _Session, role: Role) -> _HeldRequest:
        decision = session.decisions[role]
        old = decision.held
        if old is not None and not old.future.done():
            old.future.set_result(_problem_outcome("replaced", 409, "A newer identical decision request took over"))
        held = _HeldRequest(future=asyncio.get_running_loop().create_future())
        decision.held = held
        decision.attached = True
        return held

    def _detach_decision(self, session: _Session, role: Role, held: _HeldRequest) -> None:
        decision = session.decisions.get(role)
        if decision is None or decision.answer is not None or decision.held is not held:
            return
        decision.held = None
        decision.attached = False

    # -------------------------------------------------------------- deadlines

    def _arm_decision_deadline(self, session: _Session, role: Role) -> None:
        session.decision_deadlines[role] = asyncio.get_running_loop().time() + self.decision_window + self.accept_grace
        self._spawn(self._decision_deadline(session, role))

    async def _decision_deadline(self, session: _Session, role: Role) -> None:
        deadline = session.decision_deadlines.get(role)
        if deadline is None:
            return
        try:
            await asyncio.sleep(max(0.0, deadline - asyncio.get_running_loop().time()))
        except asyncio.CancelledError:
            return
        if session.state != "negotiating":
            return
        if session.decisions.get(role) is not None:
            # This peer's own turn is complete.  If every consent exists but a
            # detached accept prevents dispatch, this deadline still ends the
            # session; otherwise the peer that has to decide owns the deadline.
            if self._all_consents_complete(session) and not self._all_explicit_attached(session):
                self._deadline_session(session)
            return
        if session.peer_states.get(role) == "implied":
            return
        if any(decision is not None for decision in session.decisions.values()):
            self._deadline_session(session)
        else:
            # T1 never decided: T2 is requeued silently.
            self._expire_session(session)

    def _deadline_session(self, session: _Session) -> None:
        """End a session at its decision deadline."""
        if session.state != "negotiating":
            return
        now = asyncio.get_running_loop().time()
        session.state = "expired"
        recorded = [d for d in session.decisions.values() if d is not None]
        both_detached = bool(recorded) and all(not d.attached for d in recorded)
        for role in ("reader", "writer"):
            decision = session.decisions.get(role)
            if decision is None or decision.answer is not None:
                continue
            if decision.attached:
                decision.answer = _problem_outcome("peer-timeout", 404, "The other peer did not decide in time")
            elif both_detached and role == session.second.role:
                decision.answer = _problem_outcome("peer-timeout", 404, "The other peer did not decide in time")
            else:
                decision.answer = _problem_outcome("session-gone", 410, "The session ended")
            decision.retain_until = now + self.accept_window
        for role in ("reader", "writer"):
            self._release_held(session, role)
        for role in ("reader", "writer"):
            waiter = session.peers[role]
            waiter.session = None
            if waiter.future.done():
                continue
            decision = session.decisions.get(role)
            if decision is not None and decision.answer is not None:
                # An implied consent never received an offer: deliver its stored
                # answer on the wait instead of leaving it open.
                waiter.state = "expired"
                waiter.future.set_result(decision.answer)
            else:
                self._place_in_waiting_room(waiter)
        self._schedule_retention(session)
        self._free_slot(session)
        self._try_match(session.stream)

    def _withdraw_accept(
        self,
        session: _Session,
        role: Role,
        decision: _Decision,
        parsed: _ParsedDecision,
        signature: tuple[Any, ...],
        now: float,
    ) -> None:
        """Replace this peer's held accept with a reject.

        The held accept request answers ``409 withdrawn`` (final, never
        repeated); the reject answers ``204`` and ends the session as a reject.
        The decision's signature is replaced, so a later repeat of the old
        accept is a different decision and answers ``already-decided``.
        """
        held = decision.held
        if held is not None and not held.future.done():
            held.future.set_result(_problem_outcome("withdrawn", 409, "accept withdrawn by own reject"))
        decision.held = None
        decision.kind = "reject"
        decision.reply = dict(parsed.reply)
        decision.message = parsed.message
        decision.retry_after = parsed.retry_after
        decision.signature = signature
        decision.requested_at = now
        self._reject_session(session, role)

    def _reject_session(self, session: _Session, role: Role) -> None:
        """A reject ends the negotiation for both peers."""
        if session.state != "negotiating":
            return
        now = asyncio.get_running_loop().time()
        session.state = "rejected"
        rejecting = session.decisions[role]
        assert rejecting is not None
        rejecting.answer = _WaitOutcome({}, 204)
        rejecting.retain_until = now + self.accept_window
        other = session.other(role)
        payload = _problem_payload("rejected", 404, detail="The other peer rejected the connection")
        if rejecting.message is not None:
            payload["message"] = rejecting.message
        payload["peer"] = {
            "role": role,
            "params": dict(session.peers[role].params),
            "reply": dict(rejecting.reply),
        }
        headers: dict[str, str] = {}
        if rejecting.retry_after is not None:
            headers["retry-after"] = str(rejecting.retry_after)
        outcome = _WaitOutcome(payload, 404, headers)
        other_decision = session.decisions.get(other)
        if other_decision is None:
            # The counterpart was offered but has not decided yet.  Every valid
            # first decision of that offer answers with the stored rejection.
            other_decision = _Decision(kind="accept", signature=None)
            session.decisions[other] = other_decision
        if other_decision.answer is None:
            other_decision.answer = outcome
            other_decision.retain_until = now + self.accept_window
        waiter = session.peers[other]
        if not waiter.future.done():
            waiter.state = "rejected"
            waiter.future.set_result(outcome)
        self._release_held(session, other)
        self._release_held(session, role)
        self._schedule_retention(session)
        self._free_slot(session)
        self._try_match(session.stream)

    # ------------------------------------------------------- decision parsing

    def _session_gone_response(self) -> web.Response:
        return self._problem_response("session-gone", 410, "Unknown or expired decision capability")

    def _decision_fault_response(
        self,
        request: web.Request,
        action: str,
        record: DecisionRequestRecord,
    ) -> web.StreamResponse | None:
        """Answer (or abort) one injected decision fault.  ``None`` means normal."""
        if action == DECISION_DROP_CONNECTION:
            record.outcome = "detached"
            self._abort(request)
            return web.Response(status=499)
        if action == DECISION_HTTP_500:
            record.status, record.outcome = 500, "internal"
            return self._problem_response("internal", 500, "Injected internal error")
        if action == DECISION_HTTP_502_NON_CONNECT:
            record.status, record.outcome = 502, "non-connect"
            return web.Response(status=502, body=b"<html><body>Bad Gateway</body></html>", content_type="text/html")
        if action == DECISION_HTTP_500_HTML_FORGED:
            # Mentions the Connect URN, but a text/html 500 is not a well-formed
            # problem: a client must treat it as a non-final proxy error.
            record.status, record.outcome = 500, "forged-internal-html"
            body = b"<html><body><h1>urn:zebrastream:problem:internal</h1></body></html>"
            return web.Response(status=500, body=body, content_type="text/html")
        if action == DECISION_HTTP_502_FORGED_INTERNAL:
            # application/problem+json, but the body status (500) disagrees with
            # the HTTP status (502): not a well-formed Connect problem.
            record.status, record.outcome = 502, "forged-internal-body"
            payload = _problem_payload("internal", 500, detail="Injected forged internal error")
            return web.Response(
                status=502,
                body=json.dumps(payload).encode(),
                content_type="application/problem+json",
            )
        if action == DECISION_HTTP_429:
            record.status, record.outcome = 429, "rate-limited"
            return self._problem_response("rate-limited", 429, "Injected rate limit", headers={"retry-after": "1"})
        if action == DECISION_HTTP_503:
            record.status, record.outcome = 503, "unavailable"
            return self._problem_response("unavailable", 503, "Injected shutdown", headers={"retry-after": "1"})
        if action == DECISION_HTTP_204_ON_ACCEPT:
            # An accept always answers with an outcome or a problem, never a bare
            # 204.  Return one without consuming the decision.
            record.status, record.outcome = 204, "invalid-accept-204"
            return web.Response(status=204)
        if action == DECISION_REDIRECT_302:
            record.status, record.outcome = 302, "redirect"
            return web.Response(status=302, headers={"Location": self.connect_api_url})
        if action == DECISION_GARBAGE_JSON:
            record.status, record.outcome = 200, "garbage"
            return web.Response(status=200, body=b'{"state": "dispatched"', content_type="application/json")
        return None

    def _post_eval_fault(
        self,
        request: web.Request,
        action: str,
        record: DecisionRequestRecord,
        session: _Session,
        role: Role,
    ) -> web.StreamResponse:
        """Fail *after* the decision was recorded (the decision is not consumed).

        The response cannot carry the answer, so a held request is detached;
        the client's repeat observes the recorded decision (and any stored
        answer), exactly as after a real connection drop or shutdown.
        """
        decision = session.decisions.get(role)
        if decision is not None and decision.held is not None:
            self._detach_decision(session, role, decision.held)
        if action == DECISION_PROCESS_THEN_DROP:
            record.outcome = "processed-then-dropped"
            self._abort(request)
            return web.Response(status=499)
        if action == DECISION_REPLACED_ON_ONLY_REQUEST:
            record.status, record.outcome = 409, "replaced"
            return self._problem_response("replaced", 409, "A newer identical decision request took over")
        return web.Response(status=499)

    def _render_outcome(self, outcome: _WaitOutcome) -> web.Response:
        payload = self._render_payload(outcome)
        if outcome.http_status == 204:
            response = web.Response(status=204)
        else:
            content_type = "application/problem+json" if self._is_problem(payload) else "application/json"
            response = web.Response(
                status=outcome.http_status, body=json.dumps(payload).encode(), content_type=content_type
            )
        for name, value in outcome.headers.items():
            response.headers[name] = value
        response.headers["cache-control"] = "no-store"
        response.headers["referrer-policy"] = "no-referrer"
        return response

    def _render_payload(self, outcome: _WaitOutcome) -> dict[str, Any]:
        payload = outcome.payload
        if outcome.transfer_expires_at is not None and "transfer" in payload:
            payload = json.loads(json.dumps(payload))
            remaining = int(outcome.transfer_expires_at - asyncio.get_running_loop().time())
            payload["transfer"]["expires_in"] = max(0, remaining)
        return payload

    async def _await_held(
        self,
        request: web.Request,
        held: _HeldRequest,
    ) -> _WaitOutcome | None:
        """Wait for the answer; ``None`` means the client connection went away."""
        while True:
            try:
                return await asyncio.wait_for(asyncio.shield(held.future), 0.02)
            except asyncio.TimeoutError:
                transport = request.transport
                if transport is None or transport.is_closing():
                    return None

    # ------------------------------------------------------- decision handler

    async def _handle_decision_stub(
        self, request: web.Request, verb: Literal["accept", "reject"]
    ) -> web.StreamResponse:
        """Serve ``PUT {accept.url}`` and ``PUT {reject.url}``.

        The verb suffix selects the decision.  ``access_token`` is the only
        accepted query member; anything else is ``422``.  The method was
        already checked by routing (``Allow: PUT``).
        """
        record = DecisionRequestRecord(
            method=request.method,
            kind=verb,
            role=None,
            session=None,
            body=b"",
            headers=_decision_headers(request.headers),
            content_type=request.headers.get("Content-Type"),
            raw_url_path_and_query=request.raw_path,
        )
        self.decision_requests.append(record)

        errors: list[dict[str, Any]] = []
        for name in request.query:
            if name != "access_token":
                errors.append(_error(["query", name], "Extra inputs are not permitted", "extra_forbidden"))
        if len(request.query.getall("access_token", [])) > 1:
            errors.append(_error(["query", "access_token"], "Duplicate query member", "duplicate"))
        if errors:
            record.status, record.outcome = 422, "invalid"
            return self._validation_response(errors)

        raw_body = await request.read()
        record.body = raw_body

        action = self._take_accept_action()
        if action is None and self.decision_fail_first > 0:
            action = self.decision_fail_first_action
            self.decision_fail_first -= 1
        post_eval_action: str | None = None
        if action is not None:
            record.fault = action
            if action in POST_EVAL_ACTIONS:
                # Record the decision first, then fail the response (below).
                post_eval_action = action
            else:
                fault = self._decision_fault_response(request, action, record)
                if fault is not None:
                    return fault

        token = request.query.get("access_token")
        state = self._decision_states.get(token) if token is not None else None
        session = self._sessions.get(state[0]) if state is not None else None
        if state is None or session is None:
            record.status, record.outcome = 410, "session-gone"
            return self._session_gone_response()
        role = state[1]
        record.session, record.role = session.id, role

        liveness = session.offer_kinds.get(role) == "liveness"
        parsed = _ParsedDecision.parse(
            kind=verb,
            liveness=liveness,
            raw_body=raw_body,
            content_type=request.headers.get("Content-Type"),
            body_cap=self.body_cap,
        )
        record.reply = dict(parsed.reply)
        record.transfer = parsed.transfer
        record.message = parsed.message
        record.retry_after = parsed.retry_after
        record.has_authorization = "Authorization" in request.headers
        if parsed.failure is not None:
            record.status, record.outcome = parsed.failure.status, "invalid"
            return self._failure_response(parsed.failure)

        now = asyncio.get_running_loop().time()
        decision = session.decisions.get(role)
        if decision is not None and self._answer_expired(decision):
            record.status, record.outcome = 410, "session-gone"
            return self._session_gone_response()
        if decision is not None and decision.answer is None and session.state != "negotiating":
            record.status, record.outcome = 410, "session-gone"
            return self._session_gone_response()
        if decision is None and session.state != "negotiating":
            record.status, record.outcome = 410, "session-gone"
            return self._session_gone_response()
        if decision is None:
            deadline = session.decision_deadlines.get(role)
            if deadline is not None and now > deadline:
                if any(item is not None for item in session.decisions.values()):
                    self._deadline_session(session)
                else:
                    self._expire_session(session)
                record.status, record.outcome = 410, "session-gone"
                return self._session_gone_response()

        if decision is not None and decision.signature is None and decision.answer is not None:
            # This peer had not decided when the counterpart rejected (or
            # withdrew): the stored session result answers its first decision,
            # whether it is an accept or a reject.
            record.status = decision.answer.http_status
            record.outcome = _outcome_label(decision.answer)
            if post_eval_action is not None:
                return self._post_eval_fault(request, post_eval_action, record, session, role)
            return self._render_outcome(decision.answer)

        signature = _decision_signature(verb, parsed)
        if decision is not None and decision.signature != signature:
            if (
                verb == "reject"
                and decision.kind == "accept"
                and decision.answer is None
                and session.state == "negotiating"
            ):
                # A reject withdraws this peer's own recorded accept while the
                # session is still open.  The held accept request answers
                # ``409 withdrawn`` (final); the reject answers 204; the
                # counterpart gets ``rejected``.  The decision's signature
                # becomes the reject's, so the old accept answers already-decided.
                self._withdraw_accept(session, role, decision, parsed, signature, now)
                record.status, record.outcome = 204, "withdrawn"
                if post_eval_action is not None:
                    return self._post_eval_fault(request, post_eval_action, record, session, role)
                return web.Response(status=204)
            record.status, record.outcome = 409, "already-decided"
            return self._problem_response(
                "already-decided", 409, "A different decision was already recorded for this offer"
            )

        if decision is None:
            decision = _Decision(
                kind=verb,
                reply=dict(parsed.reply),
                transfer=True if parsed.transfer is None else parsed.transfer,
                message=parsed.message,
                retry_after=parsed.retry_after,
                signature=signature,
                requested_at=now,
            )
            session.decisions[role] = decision
            session.peer_states[role] = "decided"
            if verb == "reject":
                self._reject_session(session, role)
                answer = decision.answer
                assert answer is not None
                record.status, record.outcome = answer.http_status, "rejected"
                if post_eval_action is not None:
                    return self._post_eval_fault(request, post_eval_action, record, session, role)
                return self._render_outcome(answer)
            held = self._attach_decision(session, role)
            self._advance(session)
        else:
            if decision.answer is not None:
                record.status = decision.answer.http_status
                record.outcome = _outcome_label(decision.answer)
                if post_eval_action is not None:
                    return self._post_eval_fault(request, post_eval_action, record, session, role)
                return self._render_outcome(decision.answer)
            held = self._attach_decision(session, role)
            self._advance(session)

        if post_eval_action is not None:
            return self._post_eval_fault(request, post_eval_action, record, session, role)

        held_role = role
        try:
            outcome = await self._await_held(request, held)
        except asyncio.CancelledError:
            self._detach_decision(session, held_role, held)
            record.outcome = "detached"
            raise

        if outcome is None:
            self._detach_decision(session, held_role, held)
            record.outcome = "detached"
            self._abort(request)
            return web.Response(status=499)

        record.status = outcome.http_status
        record.outcome = _outcome_label(outcome)
        return self._render_outcome(outcome)

    # ------------------------------------------------------------- data path

    async def _handle_data_read(self, request: web.Request) -> web.StreamResponse:
        if self._data_rate_limited():
            self._record_data(request, b"")
            return self._problem_response("rate-limited", 429, "Injected rate limit", headers={"retry-after": "0"})
        self._record_data(request, b"")
        try:
            data = self._authorize_data(request, "read")
        except _DataTokenAlreadyUsed:
            return self._problem_response("unauthorized", 401, "Access token already used")
        if data is None:
            return self._problem_response("unauthorized", 401, "missing or invalid data ticket")
        if data.writer_body is None:
            try:
                await asyncio.wait_for(data.writer_ready.wait(), self.data_peer_wait)
            except asyncio.TimeoutError:
                return self._problem_response("wait-timeout", 408, "no writer data arrived")
        return web.Response(
            status=200,
            body=data.writer_body or b"",
            content_type="application/octet-stream",
        )

    async def _handle_data_write(self, request: web.Request) -> web.StreamResponse:
        if self._data_rate_limited():
            self._record_data(request, b"")
            return self._problem_response("rate-limited", 429, "Injected rate limit", headers={"retry-after": "0"})
        body = await request.read()
        self._record_data(request, body)
        try:
            data = self._authorize_data(request, "write")
        except _DataTokenAlreadyUsed:
            return self._problem_response("unauthorized", 401, "Access token already used")
        if data is None:
            return self._problem_response("unauthorized", 401, "missing or invalid data ticket")
        data.writer_body = body
        data.writer_ready.set()
        return web.Response(
            status=200,
            body=b"[STATE:TRANSFER_SUCCESSFUL]\n",
            content_type="text/plain",
        )

    def _data_rate_limited(self) -> bool:
        """Spend one queued 429 before the token is checked (never consumes it)."""
        if self.data_rate_limit_first > 0:
            self.data_rate_limit_first -= 1
            return True
        return False

    def _record_data(self, request: web.Request, body: bytes) -> DataRequestRecord:
        record = DataRequestRecord(
            method=request.method,
            raw_path=request.raw_path,
            path=request.match_info.get("path", ""),
            query=_query_dict(request.query),
            authorization=request.headers.get("Authorization"),
            body=body,
        )
        self.data_requests.append(record)
        return record

    def _authorize_data(self, request: web.Request, mode: Literal["read", "write"]) -> _DataSession | None:
        header = request.headers.get("Authorization", "")
        token: str | None = None
        if header.startswith("Bearer "):
            token = header[len("Bearer ") :]
        if not token:
            token = request.query.get("access_token")
        if not token:
            return None
        session_id = request.query.get("session")
        if session_id is None:
            return None
        data = self._data_sessions.get(session_id)
        if data is None:
            return None
        expected = data.reader_token if mode == "read" else data.writer_token
        if not secrets.compare_digest(token, expected):
            return None
        self.data_token_uses[token] = self.data_token_uses.get(token, 0) + 1
        if token in self._data_used:
            raise _DataTokenAlreadyUsed
        self._data_used.add(token)
        return data


# ---------------------------------------------------------------------------
# Wait request parsing
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _Failure:
    status: int
    name: str
    detail: str
    errors: list[dict[str, Any]] = field(default_factory=list)


@dataclass
class _ParsedWait:
    mode: str | None = None
    role: Role | None = None
    keepalive: int | None = None
    timeout: int | None = None
    confirm: ConfirmMode | None = None
    params: dict[str, str] = field(default_factory=dict)
    errors: list[dict[str, Any]] = field(default_factory=list)
    failure: _Failure | None = None

    @classmethod
    def parse(
        cls,
        *,
        stream: str,
        query: MultiDict[str],
        raw_body: bytes,
        content_type: str | None,
        body_cap: int,
    ) -> _ParsedWait:
        parsed = cls()

        stream_error = _validate_stream(stream)
        if stream_error is not None:
            parsed.errors.append(_error(["path", "stream"], stream_error, "value_error"))
            parsed.failure = _Failure(422, "invalid-request", "Invalid stream address", parsed.errors)
            return parsed

        # Unknown, repeated and invalid query members.
        for name in query:
            if name not in WAIT_QUERY_MEMBERS:
                parsed.errors.append(_error(["query", name], "Extra inputs are not permitted", "extra_forbidden"))
        for name in WAIT_QUERY_MEMBERS:
            if len(query.getall(name, [])) > 1:
                parsed.errors.append(_error(["query", name], "Duplicate query member", "duplicate"))

        mode = query.get("mode")
        parsed.mode = mode
        if mode is None:
            parsed.errors.append(_error(["query", "mode"], "Field required", "missing"))
        elif mode == "read":
            parsed.role = "reader"
        elif mode == "write":
            parsed.role = "writer"
        else:
            parsed.errors.append(_error(["query", "mode"], "Input should be 'read' or 'write'", "literal_error"))

        parsed.keepalive = _parse_int(query, "keepalive", parsed.errors)
        parsed.timeout = _parse_int(query, "timeout", parsed.errors)

        confirm = query.get("confirm")
        if confirm is None:
            parsed.confirm = "manual"
        elif confirm in ("manual", "auto"):
            parsed.confirm = confirm  # type: ignore[assignment]
        else:
            parsed.errors.append(_error(["query", "confirm"], "Input should be 'manual' or 'auto'", "literal_error"))

        if parsed.errors:
            parsed.failure = _Failure(422, "invalid-request", "Invalid wait query", parsed.errors)
            return parsed

        # Raw-body cap first, before the content type.
        if len(raw_body) > body_cap:
            parsed.failure = _Failure(
                413,
                "payload-too-large",
                f"Request body exceeds {body_cap} bytes",
            )
            return parsed

        # An empty body counts as no body, whatever the content type.
        if not raw_body:
            return parsed

        if not _is_json_content_type(content_type):
            parsed.failure = _Failure(
                415,
                "unsupported-media-type",
                "A request body requires Content-Type: application/json",
            )
            return parsed

        try:
            document = json.loads(
                raw_body,
                object_pairs_hook=_pairs_no_duplicates,
                parse_constant=_reject_constant,
            )
        except (_DuplicateKey, ValueError, UnicodeDecodeError):
            parsed.errors.append(_error(["body"], "Invalid JSON object", "json_invalid"))
            parsed.failure = _Failure(422, "invalid-request", "Invalid wait body", parsed.errors)
            return parsed

        if not isinstance(document, dict):
            parsed.errors.append(_error(["body"], "Input should be a JSON object", "dict_type"))
            parsed.failure = _Failure(422, "invalid-request", "Invalid wait body", parsed.errors)
            return parsed

        for key in document:
            if key != "params":
                parsed.errors.append(_error(["body", key], "Extra inputs are not permitted", "extra_forbidden"))
        if parsed.errors:
            parsed.failure = _Failure(422, "invalid-request", "Invalid wait body", parsed.errors)
            return parsed

        if "params" not in document:
            return parsed
        params = document["params"]
        if not isinstance(params, dict):
            parsed.errors.append(_error(["body", "params"], "Input should be a JSON object", "dict_type"))
            parsed.failure = _Failure(422, "invalid-request", "Invalid wait body", parsed.errors)
            return parsed

        validated: dict[str, str] = {}
        for key, value in params.items():
            if not _PARAM_KEY_RE.fullmatch(key):
                parsed.errors.append(
                    _error(
                        ["body", "params", "<key>"],
                        "String should match ^[a-z0-9._-]{1,64}$",
                        "string_pattern_mismatch",
                    )
                )
                continue
            if key.startswith("zs."):
                parsed.errors.append(_error(["body", "params", "<key>"], "Key is reserved", "reserved_key"))
                continue
            if not isinstance(value, str):
                parsed.errors.append(_error(["body", "params", key], "Input should be a valid string", "string_type"))
                continue
            try:
                _check_utf8(key)
                _check_utf8(value)
            except UnicodeEncodeError:
                parsed.errors.append(
                    _error(["body", "params", key], "String contains a lone surrogate", "string_unicode")
                )
                continue
            validated[key] = value

        if parsed.errors:
            parsed.failure = _Failure(422, "invalid-request", "Invalid wait body", parsed.errors)
            return parsed
        parsed.params = validated
        return parsed


@dataclass
class _ParsedDecision:
    """A validated ``PUT`` decision body."""

    kind: Literal["accept", "reject"]
    reply: dict[str, str] = field(default_factory=dict)
    transfer: bool | None = None
    message: str | None = None
    retry_after: int | None = None
    failure: _Failure | None = None

    @classmethod
    def parse(
        cls,
        *,
        kind: Literal["accept", "reject"],
        liveness: bool,
        raw_body: bytes,
        content_type: str | None,
        body_cap: int,
    ) -> _ParsedDecision:
        parsed = cls(kind=kind)

        # Raw-body cap first, before the content type.
        if len(raw_body) > body_cap:
            parsed.failure = _Failure(
                413,
                "payload-too-large",
                f"Request body exceeds {body_cap} bytes",
            )
            return parsed

        # An empty body counts as no body, whatever the content type.
        if not raw_body:
            return parsed

        if not _is_json_content_type(content_type):
            parsed.failure = _Failure(
                415,
                "unsupported-media-type",
                "A request body requires Content-Type: application/json",
            )
            return parsed

        try:
            document = json.loads(
                raw_body,
                object_pairs_hook=_pairs_no_duplicates,
                parse_constant=_reject_constant,
            )
        except (_DuplicateKey, ValueError, UnicodeDecodeError):
            parsed.failure = _Failure(
                422,
                "invalid-request",
                "Invalid decision body",
                [_error(["body"], "Invalid JSON object", "json_invalid")],
            )
            return parsed
        if not isinstance(document, dict):
            parsed.failure = _Failure(
                422,
                "invalid-request",
                "Invalid decision body",
                [_error(["body"], "Input should be a JSON object", "dict_type")],
            )
            return parsed

        if kind == "accept" and liveness:
            parsed.failure = _Failure(
                422,
                "invalid-request",
                "Invalid decision body",
                [_error(["body"], "A liveness-only accept must have no body", "liveness_body")],
            )
            return parsed

        errors: list[dict[str, Any]] = []
        allowed = {"reply", "transfer"} if kind == "accept" else {"reply", "message", "retry_after"}
        for key in document:
            if key in allowed:
                continue
            if kind == "reject" and key == "transfer":
                errors.append(_error(["body", "transfer"], "A reject implies no transfer", "transfer_forbidden"))
            else:
                errors.append(_error(["body", key], "Extra inputs are not permitted", "extra_forbidden"))

        parsed.reply = _validate_reply_map(document.get("reply"), errors)
        if kind == "accept":
            transfer = document.get("transfer")
            if transfer is not None and not isinstance(transfer, bool):
                errors.append(_error(["body", "transfer"], "Input should be a valid boolean", "bool_type"))
            else:
                parsed.transfer = transfer
        else:
            message = document.get("message")
            if message is not None:
                if not isinstance(message, str):
                    errors.append(_error(["body", "message"], "Input should be a valid string", "string_type"))
                else:
                    try:
                        _check_utf8(message)
                    except UnicodeEncodeError:
                        errors.append(_error(["body", "message"], "String contains a lone surrogate", "string_unicode"))
                    else:
                        if len(message.encode("utf-8")) > 512:
                            errors.append(
                                _error(
                                    ["body", "message"],
                                    "String should have at most 512 UTF-8 bytes",
                                    "string_too_long",
                                )
                            )
                        else:
                            parsed.message = message
            retry_after = document.get("retry_after")
            if retry_after is not None:
                if isinstance(retry_after, bool) or not isinstance(retry_after, int):
                    errors.append(_error(["body", "retry_after"], "Input should be a valid integer", "int_type"))
                elif not 0 <= retry_after <= 86400:
                    errors.append(
                        _error(
                            ["body", "retry_after"],
                            "Input should be between 0 and 86400",
                            "int_range",
                        )
                    )
                else:
                    parsed.retry_after = retry_after

        if errors:
            parsed.failure = _Failure(422, "invalid-request", "Invalid decision body", errors)
        return parsed


def _validate_reply_map(value: Any, errors: list[dict[str, Any]]) -> dict[str, str]:
    """Validate a ``reply`` map without echoing any input."""
    if value is None:
        return {}
    if not isinstance(value, dict):
        errors.append(_error(["body", "reply"], "Input should be a JSON object", "dict_type"))
        return {}
    validated: dict[str, str] = {}
    for key, item in value.items():
        if not _PARAM_KEY_RE.fullmatch(key):
            errors.append(
                _error(["body", "reply", "<key>"], "String should match ^[a-z0-9._-]{1,64}$", "string_pattern_mismatch")
            )
            continue
        if key.startswith("zs."):
            errors.append(_error(["body", "reply", "<key>"], "Key is reserved", "reserved_key"))
            continue
        if not isinstance(item, str):
            errors.append(_error(["body", "reply", key], "Input should be a valid string", "string_type"))
            continue
        try:
            _check_utf8(key)
            _check_utf8(item)
        except UnicodeEncodeError:
            errors.append(_error(["body", "reply", key], "String contains a lone surrogate", "string_unicode"))
            continue
        validated[key] = item
    return validated


def _decision_signature(kind: Literal["accept", "reject"], parsed: _ParsedDecision) -> tuple[Any, ...]:
    """Normalized identity: same kind, same normalized body."""
    reply = tuple(sorted(parsed.reply.items()))
    if kind == "accept":
        return ("accept", reply, parsed.transfer is not False)
    return ("reject", reply, parsed.message, parsed.retry_after)


def _split_verb(tail: str) -> tuple[str, str]:
    """Split the stream tail into ``(path, verb)`` at the last ``:``.

    No colon means no verb (the bare stream, which is no route).  Stream
    segments never contain ``:``, so the split is unambiguous.
    """
    head, separator, verb = tail.rpartition(":")
    if not separator:
        return tail, ""
    return head, verb


def _validate_stream(stream: str) -> str | None:
    if stream == "/":
        return "Stream address must not be empty"
    if stream.endswith("/"):
        return "Stream address must not end with '/'"
    if not stream.startswith("/"):
        return "Stream address must start with '/'"
    for segment in stream[1:].split("/"):
        if not segment:
            return "Stream address must not contain an empty segment"
        if not _STREAM_SEGMENT_RE.fullmatch(segment):
            return "Stream segments must match [a-z0-9._-]"
    return None


def _parse_int(query: MultiDict[str], name: str, errors: list[dict[str, Any]]) -> int | None:
    raw = query.get(name)
    if raw is None:
        return None
    if not _DIGITS_RE.fullmatch(raw):
        errors.append(_error(["query", name], "Input should be a non-negative integer", "int_parsing"))
        return None
    digits = raw[1:] if raw.startswith("+") else raw
    if len(digits) > 18:
        errors.append(_error(["query", name], "Integer must have at most 18 digits", "int_parsing"))
        return None
    return int(raw)


def _is_json_content_type(value: str | None) -> bool:
    if value is None:
        return False
    mime = value.split(";", 1)[0].strip().lower()
    return mime == "application/json"


def _outcome_label(outcome: _WaitOutcome) -> str:
    if outcome.http_status == 204:
        return "rejected"
    problem_type = outcome.payload.get("type")
    if isinstance(problem_type, str) and problem_type.startswith(PROBLEM_PREFIX):
        return _problem_code(problem_type)
    return "outcome"


def _format_seconds(value: float | int) -> str:
    return f"{value:g}"


__all__ = [
    "DROP_AFTER_MATCH",
    "REDIRECT_302",
    "ACCEPT_ACTIONS",
    "POST_EVAL_ACTIONS",
    "DECISION_DROP_CONNECTION",
    "DECISION_GARBAGE_JSON",
    "DECISION_HTTP_204_ON_ACCEPT",
    "DECISION_HTTP_429",
    "DECISION_HTTP_500",
    "DECISION_HTTP_500_HTML_FORGED",
    "DECISION_HTTP_502_FORGED_INTERNAL",
    "DECISION_HTTP_502_NON_CONNECT",
    "DECISION_HTTP_503",
    "DECISION_PROCESS_THEN_DROP",
    "DECISION_REDIRECT_302",
    "DECISION_REPLACED_ON_ONLY_REQUEST",
    "WAIT_QUERY_MEMBERS",
    "ConnectStub",
    "DataRequestRecord",
    "DecisionRequestRecord",
    "RawResponse",
    "StubPeer",
    "StubWaitResponse",
    "WaitProblem",
    "WaitRequestRecord",
    "problem",
]
