# SPDX-License-Identifier: MIT
"""Data phase of the Connect handshake.

These tests exercise the client end to end against the real in-process
:mod:`tests.connect_stub` (its wait/decision side *and* its ``/data`` relay)
plus a few tiny local handlers for faults the stub cannot inject.

Covered:

* the writer and the reader complete a real dispatch through the staged ``Connector``/``Offer`` flow with a
  small payload and about 1 MiB, in both handshake arrival orders;
* exactly one data request per access token, even when the connection is reset
  mid-transfer (no transparent aiohttp re-send);
* the transfer veto surfaces as :class:`PeerDeclinedTransferError` from both
  async shortcuts and as ``ConnectionAbortedError`` from the sync facade;
* the start-before-expiry guard sends nothing when the token is (nearly) gone;
* ``remaining()`` counts from body receipt on ``time.monotonic``;
* the dispatched ``url`` is requested byte for byte, including an awkward
  query (encoded ``/``, ``+`` for a space, repeated members) and a signed
  ``timeout`` query, for both roles;
* the token travels only in ``Authorization: Bearer`` and never as an
  ``access_token`` query member;
* the writer ``PUT`` sends ``Expect: 100-continue`` and no body byte before the
  server's interim response; redirects are never followed;
* Data API error bodies are untrusted: bounded, clean messages keep the HTTP
  status, a non-JSON body contributes no detail, and the ``400`` ->
  ``ValueError`` path is bounded too;
* the writer treats the *last non-empty* control line as the final state.
"""

from __future__ import annotations

import asyncio
import json
import time
import urllib.parse
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

import zebrastream.io._core as core
import zebrastream.io.file as zfile
from tests._common import until
from tests._staged_helpers import (
    data_server,
    download_outcome,
    other_role,
    outcome_from_url,
    pair_dispatches,
    pair_sdk_with_peer,
    upload_outcome,
)
from tests.connect_stub import ConnectStub
from tests.test_secrets_sweep import _assert_no_secrets
from zebrastream.io._core import AsyncReader, AsyncWriter, Connector, Outcome
from zebrastream.io._exceptions import (
    AuthenticationError,
    ConnectionFailedError,
    DownloadError,
    PeerDeclinedTransferError,
    PeerNotArrivedError,
    UploadError,
)

pytestmark = pytest.mark.anyio

PATH = "data-phase/handshake"
STREAM_PATH = f"/{PATH}"
API_KEY = "stub-api-key"

WIRE_PATH = "data-phase/stream"
WIRE_TOKEN = "tk_SECRET_data_phase_0123456789"
WIRE_API_KEY = "user-token"
WIRE_URL_MARKER = "urlMARKER9f3"
EXTRA_QUERY = f"&q=a%2Fb&flag=1+2&tag=b&tag=a&trace={WIRE_URL_MARKER}"
SIGNED_QUERY = "?timeout=30&sig=a%2Fb%3D&x=1"

ERROR_PATH = "data-review/stream"
ERROR_STREAM_PATH = f"/{ERROR_PATH}"
ERROR_TOKEN = "tk_SECRET_data_review_0123456789"
ERROR_URL_MARKER = "urlMARKERreview7"

_HTML_401 = b"<html><body>" + b"A" * 100_000 + b"</body></html>"
_ANSI_JSON_DETAIL = "ticket \x1b[31mREJECTED\x1b[0m " + "X" * 1000

Handler = Callable[[asyncio.StreamReader, asyncio.StreamWriter], Awaitable[None]]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _payload(size: int) -> bytes:
    if size == 0:
        return b""
    block = bytes(range(256))
    return block * (size // 256) + block[: size % 256]


@asynccontextmanager
async def _offer_outcome_server(expires_in: int) -> AsyncIterator[str]:
    """Serve one manual wait offer and an accept that dispatches an outcome."""

    async def wait_handler(request: web.Request) -> web.Response:
        origin = f"{request.scheme}://{request.host}"
        payload = {
            "status": 200,
            "state": "matched",
            "session": "monotonic-session",
            "role": "reader",
            "expires_in": 60,
            "peer": {"role": "writer", "params": {}},
            "accept": {"url": f"{origin}/accept"},
            "reject": {"url": f"{origin}/reject"},
        }
        return web.Response(body=json.dumps(payload).encode(), content_type="application/json")

    async def accept_handler(request: web.Request) -> web.Response:
        origin = f"{request.scheme}://{request.host}"
        payload = {
            "status": 200,
            "state": "dispatched",
            "session": "monotonic-session",
            "role": "reader",
            "peer": {"role": "writer", "params": {}, "reply": {}},
            "transfer": {
                "url": f"{origin}/data?mode=read&session=monotonic-session",
                "access_token": "monotonic-token",
                "expires_in": expires_in,
            },
        }
        return web.Response(body=json.dumps(payload).encode(), content_type="application/json")

    app = web.Application()
    app.router.add_route("POST", "/v0/{stream:.*}:wait", wait_handler)
    app.router.add_route("PUT", "/accept", accept_handler)
    server = TestServer(app)
    await server.start_server()
    try:
        yield f"{server.scheme}://{server.host}:{server.port}/v0"
    finally:
        await server.close()


@asynccontextmanager
async def _raw_server(handler: Handler, path: str = "/data/raw") -> AsyncIterator[str]:
    """Start a one-shot raw asyncio HTTP server and yield its request URL."""
    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    try:
        yield f"http://127.0.0.1:{port}{path}"
    finally:
        server.close()
        await server.wait_closed()


# ---------------------------------------------------------------------------
# Full transfers through the real handshake and the stub relay
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("size", [1234, (1 << 20) - 1], ids=["small", "about-1MiB"])
@pytest.mark.parametrize("client_first", [True, False], ids=["client-first", "peer-first"])
async def test_writer_full_transfer(size: int, client_first: bool) -> None:
    payload = _payload(size)
    async with ConnectStub(accept_window=5.0) as stub:
        peer = stub.peer("reader", PATH, keepalive=0, params={"proto": "job/1"})
        sdk_outcome, outcome = await pair_sdk_with_peer(
            stub, "writer", peer, stream_path=STREAM_PATH, client_first=client_first
        )
        assert "transfer" in outcome
        writer = AsyncWriter.open(sdk_outcome)

        async def upload() -> None:
            async with writer:
                await writer.write(payload)

        try:
            await asyncio.wait_for(upload(), 30)
            status, received = await peer.get_data(outcome)
        finally:
            await writer.abort()

        transfer = outcome["transfer"]
        assert status == 200
        assert received == payload
        assert len(stub.data_requests) == 2
        for record in stub.data_requests:
            token = (record.authorization or "").removeprefix("Bearer ")
            assert token, "the data request did not use a Bearer token"
            assert stub.data_token_uses[token] == 1
            assert "access_token" not in record.query
        assert transfer["access_token"] in stub.issued_tokens


@pytest.mark.parametrize("size", [1234, (1 << 20) - 1], ids=["small", "about-1MiB"])
@pytest.mark.parametrize("client_first", [True, False], ids=["client-first", "peer-first"])
async def test_reader_full_transfer(size: int, client_first: bool) -> None:
    payload = _payload(size)
    async with ConnectStub(accept_window=5.0) as stub:
        peer = stub.peer("writer", PATH, keepalive=0, params={"proto": "job/1"})
        sdk_outcome, outcome = await pair_sdk_with_peer(
            stub, "reader", peer, stream_path=STREAM_PATH, client_first=client_first
        )
        assert "transfer" in outcome
        reader = AsyncReader.open(sdk_outcome)
        try:
            async with reader:
                # Data arrival order: the reader's GET is opened first, the peer
                # writer's PUT lands second.
                read_task = asyncio.create_task(reader.read_all())
                await until(lambda: len(stub.data_requests) >= 1)
                status, _ = await peer.put_data(outcome, payload)
                received = await asyncio.wait_for(read_task, 30)
        finally:
            await reader.abort()

        transfer = outcome["transfer"]
        assert status == 200
        assert received == payload
        assert len(stub.data_requests) == 2
        for record in stub.data_requests:
            token = (record.authorization or "").removeprefix("Bearer ")
            assert token, "the data request did not use a Bearer token"
            assert stub.data_token_uses[token] == 1
            assert "access_token" not in record.query
        assert transfer["access_token"] in stub.issued_tokens


# ---------------------------------------------------------------------------
# Exactly one data request per token
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("role", ["reader", "writer"])
async def test_exactly_one_data_request_per_token_on_reset(monkeypatch: pytest.MonkeyPatch, role: str) -> None:
    """A reset after the token was accepted must not replay the request."""
    async with ConnectStub(accept_window=5.0) as stub:
        reader_dispatch, writer_dispatch = await pair_dispatches(stub, PATH)
        transfer = (reader_dispatch if role == "reader" else writer_dispatch)["transfer"]
        token = str(transfer["access_token"])
        outcome = outcome_from_url(
            str(transfer["url"]),
            role,  # type: ignore[arg-type]
            token=token,
            expires_in=int(transfer["expires_in"]),
            stream_path=STREAM_PATH,
            session="handshake-session",
        )

        real_authorize = stub._authorize_data
        aborted: list[bool] = []

        def authorize_then_reset(request: web.Request, mode: str):  # type: ignore[no-untyped-def]
            data = real_authorize(request, mode)
            if data is not None and not aborted:
                aborted.append(True)
                # Give the reader handler a body so it does not wait for a peer;
                # the point is the aborted transport, not the payload.
                data.writer_body = b"partial"
                request.transport.abort()
            return data

        monkeypatch.setattr(stub, "_authorize_data", authorize_then_reset)

        if role == "reader":
            with pytest.raises(DownloadError):
                await download_outcome(outcome, timeout=20)
        else:
            with pytest.raises(UploadError):
                await upload_outcome(outcome, b"reset-me", timeout=20)

        await asyncio.sleep(0.1)  # give a transparent retry time to show up
        assert aborted == [True], "the data request never reached the token check"
        assert stub.data_token_uses.get(token) == 1
        assert len(stub.data_requests) == 1, "the data request was replayed"


# ---------------------------------------------------------------------------
# Transfer veto
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("client_role", ["reader", "writer"])
async def test_veto_raises_peer_declined_transfer(client_role: str) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        peer = stub.peer(
            other_role(client_role),
            PATH,
            keepalive=0,
            params={"proto": "job/2"},
        )
        opener = core.open_reader if client_role == "reader" else core.open_writer

        async def client() -> None:
            async with opener(
                STREAM_PATH,
                access_token=stub.bearer_token,
                connect_api_url=stub.connect_api_url,
                keepalive_interval=0,
            ):
                pytest.fail("no data phase expected after a veto")

        start = asyncio.create_task(client())
        await until(lambda: len(stub.wait_requests) >= 1)
        offer = await asyncio.wait_for(peer.wait(), 5)
        accept = asyncio.create_task(peer.accept(offer, transfer=False, reply={"offset": "0"}))
        try:
            with pytest.raises(PeerDeclinedTransferError) as excinfo:
                await asyncio.wait_for(start, 5)
            outcome = await asyncio.wait_for(accept, 5)
        finally:
            start.cancel()
            accept.cancel()

    assert "transfer" not in outcome
    error = excinfo.value
    assert error.session_id == outcome["session"]
    assert error.peer_params == {"proto": "job/2"}
    assert error.peer_reply == {"offset": "0"}
    message = str(error)
    assert "vetoed the data transfer" in message
    assert "Connection failed" not in message
    assert "retries" not in message.lower()
    assert error.session_id in message


async def test_sync_facade_maps_veto_to_connection_aborted() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        peer = stub.peer("writer", PATH, keepalive=0, params={"proto": "job/2"})
        peer_task = asyncio.create_task(peer.wait())
        await until(lambda: len(stub.wait_requests) >= 1)

        def open_reader() -> Any:
            return zfile.open(
                "rb",
                stream_path=STREAM_PATH,
                access_token=API_KEY,
                connect_api_url=stub.connect_api_url,
                keepalive_interval=0,
            )

        open_task = asyncio.create_task(asyncio.to_thread(open_reader))
        offer = await asyncio.wait_for(peer_task, 5)
        await asyncio.wait_for(peer.accept(offer, transfer=False), 10)

        with pytest.raises(ConnectionAbortedError) as excinfo:
            await asyncio.wait_for(open_task, 10)

    assert isinstance(excinfo.value.__cause__, PeerDeclinedTransferError)
    assert str(excinfo.value).startswith("open failed: ")


# ---------------------------------------------------------------------------
# Start before expiry
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("client_role", ["reader", "writer"])
async def test_expired_token_sends_no_data_request(monkeypatch: pytest.MonkeyPatch, client_role: str) -> None:
    # A huge margin makes every freshly issued token look about to expire.
    monkeypatch.setattr(core, "TRANSFER_START_MARGIN", 10_000.0)

    async with ConnectStub(accept_window=5.0) as stub:
        peer = stub.peer(other_role(client_role), PATH, keepalive=0)
        sdk_outcome, _ = await pair_sdk_with_peer(stub, client_role, peer, stream_path=STREAM_PATH, client_first=False)
        opener = AsyncReader.open if client_role == "reader" else AsyncWriter.open
        with pytest.raises(ConnectionFailedError) as excinfo:
            opener(sdk_outcome)

        assert "expired before the data request could start" in str(excinfo.value)
        assert stub.data_requests == []
        assert stub.data_token_uses == {}


# ---------------------------------------------------------------------------
# Monotonic receipt
# ---------------------------------------------------------------------------


async def test_remaining_counts_from_receipt_on_time_monotonic(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The session's clock is ``time.monotonic``, not ``loop.time``.

    The loop's clock is bound to the real function for this test while
    ``time.monotonic`` is frozen, so a session built from ``loop.time()`` would
    get a different ``received_at``.
    """
    loop = asyncio.get_running_loop()
    real_monotonic = time.monotonic
    monkeypatch.setattr(loop, "time", real_monotonic)
    monkeypatch.setattr(core.time, "monotonic", lambda: 1000.0)

    async with _offer_outcome_server(expires_in=600) as base:
        connector = Connector(
            STREAM_PATH,
            "read",
            access_token="key",
            connect_api_url=base,
            keepalive_interval=0,
        )
        async with await connector.wait() as offer:
            outcome = await offer.accept()

    assert isinstance(outcome, Outcome)
    assert outcome.transfer is not None

    assert outcome.transfer.received_at == 1000.0, "remaining() would mix loop.time and monotonic"
    assert outcome.transfer.expires_in == 600
    assert outcome.transfer.remaining(now=1003.0) == 597.0


# ---------------------------------------------------------------------------
# Verbatim dispatch URL and Bearer token
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("role", ["reader", "writer"])
async def test_dispatch_url_is_used_byte_for_byte(role: str) -> None:
    payload = b"verbatim-body"
    async with ConnectStub(accept_window=5.0) as stub:
        reader_dispatch, writer_dispatch = await pair_dispatches(stub, WIRE_PATH)
        dispatch = reader_dispatch if role == "reader" else writer_dispatch
        transfer = dispatch["transfer"]
        url = str(transfer["url"]) + EXTRA_QUERY
        token = str(transfer["access_token"])
        outcome = outcome_from_url(
            url,
            role,  # type: ignore[arg-type]
            token=token,
            expires_in=int(transfer["expires_in"]),
            stream_path=WIRE_PATH,
            session="data-session",
        )

        if role == "writer":
            await upload_outcome(outcome, payload)
            (record,) = stub.data_requests
        else:
            # The peer writer's PUT must exist before the reader GET returns.
            assert (await stub.peer("writer", WIRE_PATH).put_data(writer_dispatch, payload))[0] == 200
            assert await download_outcome(outcome) == payload
            put_record, record = stub.data_requests
            assert put_record.authorization == (f"Bearer {writer_dispatch['transfer']['access_token']}")

        split = urllib.parse.urlsplit(url)
        assert record.method == ("GET" if role == "reader" else "PUT")
        assert record.raw_path == f"{split.path}?{split.query}"
        assert record.authorization == f"Bearer {token}"
        assert "access_token" not in record.query
        assert record.query["q"] == ["a/b"]
        assert record.query["flag"] == ["1 2"]
        assert record.query["tag"] == ["b", "a"], "repeated query members must keep their order"


# ---------------------------------------------------------------------------
# A signed dispatch URL with ``timeout`` is still sent verbatim
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("role", ["reader", "writer"])
async def test_signed_timeout_url_with_percent_escapes_is_sent_verbatim(role: str) -> None:
    raw_paths: list[str] = []

    async def handler(request: web.Request) -> web.StreamResponse:
        raw_paths.append(request.raw_path)
        await request.read()
        if request.method == "PUT":
            return web.Response(body=b"[STATE:TRANSFER_SUCCESSFUL]\n", content_type="text/plain")
        return web.Response(body=b"payload-bytes", content_type="application/octet-stream")

    async with data_server(handler=handler, path="/data/signed") as url:
        outcome = outcome_from_url(
            f"{url}{SIGNED_QUERY}",
            role,  # type: ignore[arg-type]
            token=WIRE_TOKEN,
            expires_in=600,
            stream_path=WIRE_PATH,
            session="data-session",
        )
        if role == "reader":
            assert await download_outcome(outcome) == b"payload-bytes"
        else:
            await upload_outcome(outcome, b"signed-body")

    assert raw_paths == [f"/data/signed{SIGNED_QUERY}"], "the signed timeout query must reach the server byte for byte"


# ---------------------------------------------------------------------------
# Expect: 100-continue
# ---------------------------------------------------------------------------


async def test_writer_sends_no_body_before_100_continue() -> None:
    result: dict[str, Any] = {}

    async def handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        head = await reader.readuntil(b"\r\n\r\n")
        request_line = head.split(b"\r\n", 1)[0]
        leftover = head.split(b"\r\n\r\n", 1)[1]
        headers: dict[str, str] = {}
        for line in head.split(b"\r\n")[1:]:
            if b":" in line:
                name, _, value = line.partition(b":")
                headers[name.strip().lower().decode()] = value.strip().decode()

        # Nothing but the header block may have arrived yet.
        try:
            early = await asyncio.wait_for(reader.read(65536), 0.2)
        except asyncio.TimeoutError:
            early = b""
        result.update(
            request_line=request_line.decode(),
            headers=headers,
            bytes_before_continue=leftover + early,
        )

        writer.write(b"HTTP/1.1 100 Continue\r\n\r\n")
        await writer.drain()

        body = b""
        while True:
            size_line = await reader.readline()
            size = int(size_line.split(b";")[0].strip(), 16)
            if size == 0:
                await reader.readline()
                break
            body += await reader.readexactly(size)
            await reader.readexactly(2)
        result["body"] = body

        payload = b"[STATE:TRANSFER_SUCCESSFUL]\n"
        writer.write(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nConnection: close\r\nContent-Length: "
            + str(len(payload)).encode()
            + b"\r\n\r\n"
            + payload
        )
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    async with _raw_server(handler) as url:
        outcome = outcome_from_url(
            f"{url}?mode=write&session=raw100&trace={WIRE_URL_MARKER}",
            "writer",
            token=WIRE_TOKEN,
            expires_in=600,
            stream_path=WIRE_PATH,
            session="data-session",
        )
        await upload_outcome(outcome, b"only-after-100")

    assert result["request_line"].startswith("PUT ")
    assert result["headers"]["expect"] == "100-continue"
    assert result["headers"]["authorization"] == f"Bearer {WIRE_TOKEN}"
    assert result["bytes_before_continue"] == b"", "body bytes were sent before 100 Continue"
    assert result["body"] == b"only-after-100"


# ---------------------------------------------------------------------------
# Redirects are never followed
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("role", "error"),
    [("reader", DownloadError), ("writer", UploadError)],
    ids=["reader", "writer"],
)
async def test_redirect_is_not_followed(role: str, error: type[BaseException]) -> None:
    hits: list[str] = []
    async with data_server(path="/data/redirect", redirect_to="/must-not-reach", hits=hits) as url:
        mode = "read" if role == "reader" else "write"
        outcome = outcome_from_url(
            f"{url}?mode={mode}&session=redir&trace={WIRE_URL_MARKER}",
            role,  # type: ignore[arg-type]
            token=WIRE_TOKEN,
            expires_in=600,
            stream_path=WIRE_PATH,
            session="data-session",
        )
        with pytest.raises(error) as excinfo:
            if role == "reader":
                await download_outcome(outcome)
            else:
                await upload_outcome(outcome)

    assert hits == [], "the redirect target must never be requested"
    assert "302" in str(excinfo.value)
    _assert_no_secrets([WIRE_URL_MARKER, WIRE_TOKEN, WIRE_API_KEY, "Bearer "], excinfo.value)


# ---------------------------------------------------------------------------
# Untrusted Data API error bodies
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("role", ["reader", "writer"])
@pytest.mark.parametrize("kind", ["html-401", "ansi-json-403"])
async def test_data_error_body_is_bounded_and_clean(role: str, kind: str) -> None:
    if kind == "html-401":
        status = 401
        body = _HTML_401
        content_type = "text/html"
    else:
        status = 403
        body = json.dumps({"detail": _ANSI_JSON_DETAIL}).encode()
        content_type = "application/json"

    hits: list[str] = []
    async with data_server(status, body, content_type=content_type, hits=hits) as url:
        outcome = outcome_from_url(
            f"{url}?mode={'read' if role == 'reader' else 'write'}&session=review-session&trace={ERROR_URL_MARKER}",
            role,  # type: ignore[arg-type]
            token=ERROR_TOKEN,
            expires_in=600,
            stream_path=ERROR_STREAM_PATH,
            session="review-session",
        )
        with pytest.raises(AuthenticationError) as excinfo:
            if role == "reader":
                await download_outcome(outcome)
            else:
                await upload_outcome(outcome, b"payload-bytes")

    assert hits == ["GET" if role == "reader" else "PUT"], "the failed request was retried"
    error = excinfo.value
    assert error.status_code == status
    text = str(error)
    assert str(status) in text
    assert "\x1b" not in text
    assert "\x07" not in text
    assert "<html>" not in text
    assert "A" * 1000 not in text
    assert ERROR_TOKEN not in text
    assert ERROR_URL_MARKER not in text
    assert len(text) < 600, "the fixed AuthenticationError text plus a bounded detail is short"

    if kind == "html-401":
        assert error.detail is None, "a non-JSON body must not contribute a detail"
    else:
        assert error.detail is not None
        assert len(error.detail) <= 200, "the detail is bounded"
        assert "REJECTED" in error.detail, "the safe text survives sanitizing"
        assert "\x1b" not in error.detail
        assert "X" * 1000 not in error.detail


@pytest.mark.parametrize("role", ["reader", "writer"])
@pytest.mark.parametrize("kind", ["html-400", "ansi-json-400"])
async def test_data_400_value_error_is_bounded_and_clean(role: str, kind: str) -> None:
    if kind == "html-400":
        body = _HTML_401
        content_type = "text/html"
        expect_detail = None
    else:
        body = json.dumps({"detail": _ANSI_JSON_DETAIL}).encode()
        content_type = "application/json"
        expect_detail = True

    hits: list[str] = []
    async with data_server(400, body, content_type=content_type, hits=hits) as url:
        outcome = outcome_from_url(
            f"{url}?mode={'read' if role == 'reader' else 'write'}&session=review-session&trace={ERROR_URL_MARKER}",
            role,  # type: ignore[arg-type]
            token=ERROR_TOKEN,
            expires_in=600,
            stream_path=ERROR_STREAM_PATH,
            session="review-session",
        )
        with pytest.raises(ValueError) as excinfo:
            if role == "reader":
                await download_outcome(outcome)
            else:
                await upload_outcome(outcome, b"payload-bytes")

    assert hits == ["GET" if role == "reader" else "PUT"], "the failed request was retried"
    text = str(excinfo.value)
    assert "<html>" not in text
    assert "A" * 1000 not in text
    assert "\x1b" not in text
    assert ERROR_TOKEN not in text
    assert ERROR_URL_MARKER not in text
    assert len(text) < 600
    if expect_detail is None:
        assert text == "Invalid request"
    else:
        assert text.startswith("Invalid request: ")
        assert "REJECTED" in text
        assert "X" * 1000 not in text


# ---------------------------------------------------------------------------
# The last non-empty writer control line is authoritative
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("body", "fails"),
    [
        (b"[STATE:TRANSFER_SUCCESSFUL]\n", False),
        (b"[STATE:TRANSFER_SUCCESSFUL]\n\n", False),
        (b"\n\n[STATE:TRANSFER_SUCCESSFUL]\n \n\n", False),
        (b"[STATE:WAITING_FOR_PEER]\n[STATE:TRANSFER_SUCCESSFUL]\n", False),
        (b"[STATE:WAITING_FOR_PEER]\n[STATE:TRANSFER_SUCCESSFUL]\n\n", False),
        (b"[STATE:WAITING_FOR_PEER]\n", True),
        (b"[STATE:WAITING_FOR_PEER]\n\n", True),
    ],
    ids=[
        "success",
        "one-trailing-blank",
        "surrounding-blanks",
        "transient-waiting-then-success",
        "transient-waiting-then-success-trailing-blank",
        "waiting-for-peer-final",
        "waiting-for-peer-final-trailing-blank",
    ],
)
async def test_writer_reads_the_final_control_line(body: bytes, fails: bool) -> None:
    async with data_server(body=body, content_type="text/plain", read_body=True, path="/data/control") as url:
        outcome = outcome_from_url(
            f"{url}?mode=write&session=review-session&trace={ERROR_URL_MARKER}",
            "writer",
            token=ERROR_TOKEN,
            expires_in=600,
            stream_path=ERROR_STREAM_PATH,
            session="review-session",
        )
        if fails:
            with pytest.raises(PeerNotArrivedError) as excinfo:
                await upload_outcome(outcome, b"payload-bytes")
            assert excinfo.value.peer_role == "reader"
            assert excinfo.value.phase == "upload"
        else:
            await upload_outcome(outcome, b"payload-bytes")  # must not raise
