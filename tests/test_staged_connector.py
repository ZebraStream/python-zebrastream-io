# SPDX-License-Identifier: MIT
"""Staged Connect API: :class:`Connector` wait-half tests.

The in-process :mod:`tests.connect_stub` plays the other peer for the
happy-path and params tests; raw aiohttp handlers serve the scripted answers
(repeated offers, auth failures) the stub cannot produce.  Only the plain
properties of the returned :class:`Offer` are checked here; its decision
methods are covered by the offer tests.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from functools import partial
from typing import Any

import pytest
from aiohttp import web

import zebrastream.io._core as core
from tests._raw_connect import (
    freeze_retries,
    json_response,
    offer_payload,
    problem_response,
    raw_api,
)
from tests._staged_helpers import make_connector
from tests.connect_stub import ConnectStub
from zebrastream.io._core import (
    DEFAULT_ZEBRASTREAM_CONNECT_API_URL,
    MAX_REQUEST_BODY_BYTES,
    Connector,
    Offer,
    _ConnectBodyError,
    _ConnectProtocolError,
    _ConnectStatusError,
)
from zebrastream.io._exceptions import (
    AuthenticationError,
    ConnectionFailedError,
    ConnectionTimeoutError,
    ZebraStreamStateError,
)

pytestmark = pytest.mark.anyio

PATH = "demo/stream"
STREAM_PATH = f"/{PATH}"
API_KEY = "stub-api-key"

_connector = partial(make_connector, STREAM_PATH, "read", API_KEY, keepalive_interval=0)


# ---------------------------------------------------------------------------
# Construction and validation
# ---------------------------------------------------------------------------


def test_internal_attributes_for_offers() -> None:
    conn = Connector(STREAM_PATH, "write")
    assert conn.stream_path == STREAM_PATH
    assert conn._stream_path == STREAM_PATH
    assert conn._role == "writer"
    assert conn._connect_api_url == DEFAULT_ZEBRASTREAM_CONNECT_API_URL
    assert conn._retry_count == 0


def test_empty_connect_api_url_uses_default() -> None:
    conn = Connector(STREAM_PATH, "write", connect_api_url="")
    assert conn._connect_api_url == DEFAULT_ZEBRASTREAM_CONNECT_API_URL
    assert conn._wait_url == f"{DEFAULT_ZEBRASTREAM_CONNECT_API_URL}{STREAM_PATH}:wait"


@pytest.mark.parametrize(
    "kwargs",
    [
        {"params": {"BAD KEY": "v"}},
        {"params": {"zs.reserved": "v"}},
        {"params": {"k": "x" * (MAX_REQUEST_BODY_BYTES + 1)}},
        {"keepalive_interval": -1},
        {"keepalive_interval": "30"},
    ],
)
async def test_invalid_arguments_raise_before_any_request(kwargs: dict[str, Any]) -> None:
    async with ConnectStub() as stub:
        with pytest.raises(ValueError):
            Connector(STREAM_PATH, "read", connect_api_url=stub.connect_api_url, **kwargs)
        assert stub.wait_requests == []


@pytest.mark.parametrize(
    "kwargs",
    [{"passphrase": "pw"}, {"transfer_buffer_multiplier": 0}],
)
async def test_open_writer_forwards_invalid_options_and_sends_no_wait(kwargs: dict[str, Any]) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        with pytest.raises(ValueError):
            async with core.open_writer("e2e/shortcut", connect_api_url=stub.connect_api_url, **kwargs):
                pass
        assert stub.wait_requests == []


@pytest.mark.parametrize("path", ["", "no-slash", "/trailing/"])
def test_invalid_stream_path_raises(path: str) -> None:
    with pytest.raises(ValueError):
        Connector(path, "read")


def test_invalid_mode_raises() -> None:
    with pytest.raises(ValueError):
        Connector(STREAM_PATH, "sideways")  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# wait()
# ---------------------------------------------------------------------------


async def test_wait_sends_params_and_returns_offer() -> None:
    async with ConnectStub(accept_window=2.0) as stub:
        conn = Connector(
            STREAM_PATH,
            "read",
            access_token=API_KEY,
            connect_timeout=5,
            connect_api_url=stub.connect_api_url,
            keepalive_interval=0,
            params={"proto": "job/1"},
        )
        task = asyncio.create_task(conn.wait())
        while not stub.wait_requests:
            await asyncio.sleep(0.01)
        writer = stub.peer("writer", PATH, keepalive=0, params={"w": "1"}, confirm="manual")
        writer_task = asyncio.create_task(writer.wait())
        before = asyncio.get_running_loop().time()
        offer = await asyncio.wait_for(task, 3)
        writer_task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await writer_task

    record = stub.wait_requests[0]
    assert json.loads(record.body) == {"params": {"proto": "job/1"}}
    assert record.confirm == "manual"
    assert record.mode == "read"
    assert isinstance(offer, Offer)
    assert offer.role == "reader"
    assert offer.peer_role == "writer"
    assert offer.peer_params == {"w": "1"}
    assert offer.session
    assert offer.expires_in > 0
    assert offer._received_at <= before + 3
    assert offer._connector is conn


async def test_deadline_spans_consecutive_waits() -> None:
    timeouts: list[int | None] = []

    async def handler(request: web.Request) -> web.StreamResponse:
        raw = request.query.get("timeout")
        timeouts.append(int(raw) if raw is not None else None)
        return json_response(offer_payload(f"{request.scheme}://{request.host}", peer_params={"k": "v"}))

    async with raw_api(handler) as (base, _origin):
        conn = _connector(base, connect_timeout=4)
        await conn.wait()
        await asyncio.sleep(1.5)
        await conn.wait()

    assert timeouts[0] in (3, 4)
    assert timeouts[1] is not None and timeouts[1] <= 2


async def test_expired_deadline_applies_to_a_later_wait() -> None:
    async def handler(request: web.Request) -> web.StreamResponse:
        return json_response(offer_payload(f"{request.scheme}://{request.host}", peer_params={"k": "v"}))

    async with raw_api(handler) as (base, _origin):
        conn = _connector(base, connect_timeout=1)
        await conn.wait()
        await asyncio.sleep(1.2)
        with pytest.raises(ConnectionTimeoutError):
            await conn.wait()


# ---------------------------------------------------------------------------
# Loss reporting
# ---------------------------------------------------------------------------


async def test_record_loss_backs_off_and_raises_after_max_losses(monkeypatch: pytest.MonkeyPatch) -> None:
    freeze_retries(monkeypatch)
    monkeypatch.setattr(core, "MAX_SESSION_LOSSES", 3)
    sleeps: list[float] = []
    real_sleep = asyncio.sleep

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)
        await real_sleep(0)

    monkeypatch.setattr(core.asyncio, "sleep", fake_sleep)
    waits = 0

    async def handler(request: web.Request) -> web.StreamResponse:
        nonlocal waits
        waits += 1
        return json_response(offer_payload(f"{request.scheme}://{request.host}", peer_params={"k": "v"}))

    async with raw_api(handler) as (base, _origin):
        conn = _connector(base, connect_timeout=10)
        await conn.wait()
        conn._record_loss(reason="decision gone", status=410, error_code="session-gone", detail="gone")
        assert sleeps == []  # recording is synchronous and sleeps nothing
        await conn.wait()
        assert sleeps == [0.01]  # first loss: floor-level back-off
        conn._record_loss(reason="decision gone")
        await conn.wait()
        assert len(sleeps) == 2 and sleeps[1] >= sleeps[0]
        conn._record_loss(reason="decision gone", status=410, error_code="session-gone", detail="gone")
        requests_before = waits
        with pytest.raises(ConnectionFailedError) as excinfo:
            await conn.wait()

    assert waits == requests_before  # raised before any further request
    assert "session lost 3 times in a row" in str(excinfo.value)
    assert excinfo.value.status == 410
    assert excinfo.value.error_code == "session-gone"


async def test_record_loss_retry_after_is_the_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    freeze_retries(monkeypatch)
    sleeps: list[float] = []

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr(core.asyncio, "sleep", fake_sleep)

    async def handler(request: web.Request) -> web.StreamResponse:
        return json_response(offer_payload(f"{request.scheme}://{request.host}", peer_params={"k": "v"}))

    async with raw_api(handler) as (base, _origin):
        conn = _connector(base)
        await conn.wait()
        conn._record_loss(reason="gone", retry_after=3.0)
        await conn.wait()

    assert sleeps[0] == 3.0


# ---------------------------------------------------------------------------
# Error mapping
# ---------------------------------------------------------------------------


async def test_authentication_failure_maps_to_authentication_error() -> None:
    async def handler(request: web.Request) -> web.StreamResponse:
        return problem_response("unauthorized", 401, "bad token")

    async with raw_api(handler) as (base, _origin):
        conn = _connector(base)
        with pytest.raises(AuthenticationError) as excinfo:
            await conn.wait()

    assert excinfo.value.status_code == 401
    assert API_KEY not in str(excinfo.value)


async def test_timeout_maps_to_connection_timeout_error() -> None:
    async with ConnectStub() as stub:
        conn = Connector(
            STREAM_PATH,
            "read",
            access_token=API_KEY,
            connect_timeout=1,
            connect_api_url=stub.connect_api_url,
            keepalive_interval=0,
        )
        with pytest.raises(ConnectionTimeoutError) as excinfo:
            await conn.wait()

    assert excinfo.value.timeout_seconds == 1
    assert excinfo.value.stream_path == STREAM_PATH


# ---------------------------------------------------------------------------
# Concurrency and protocol conformance
# ---------------------------------------------------------------------------


async def test_concurrent_wait_is_refused() -> None:
    async with ConnectStub() as stub:
        conn = Connector(
            STREAM_PATH, "read", access_token=API_KEY, connect_api_url=stub.connect_api_url, keepalive_interval=0
        )
        first = asyncio.create_task(conn.wait())
        while not stub.wait_requests:
            await asyncio.sleep(0.01)
        with pytest.raises(ZebraStreamStateError) as info:
            await conn.wait()
        assert info.value.operation == "wait"
        first.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await first
        assert len(stub.wait_requests) == 1
        # The flag is released: a later wait is allowed to start.
        second = asyncio.create_task(conn.wait())
        while len(stub.wait_requests) < 2:
            await asyncio.sleep(0.01)
        second.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await second


async def test_manual_wait_refuses_a_dispatched_outcome(caplog: pytest.LogCaptureFixture) -> None:
    async def handler(request: web.Request) -> web.StreamResponse:
        payload = {
            "status": 200,
            "state": "dispatched",
            "session": "raw-session",
            "role": "reader",
            "transfer": {"url": "http://x/data", "access_token": "SECRET-TRANSFER", "expires_in": 30},
        }
        return json_response(payload)

    caplog.set_level("DEBUG", logger="zebrastream.io._core")
    async with raw_api(handler) as (base, _origin):
        conn = _connector(base)
        with pytest.raises(ConnectionFailedError) as info:
            await conn.wait()
    assert "dispatched outcome" in str(info.value)
    assert "SECRET-TRANSFER" not in str(info.value)
    assert "dispatched on wait" not in caplog.text
    assert conn._waiting is False


async def test_manual_wait_refuses_a_liveness_only_offer(caplog: pytest.LogCaptureFixture) -> None:
    async def handler(request: web.Request) -> web.StreamResponse:
        payload = offer_payload(f"{request.scheme}://{request.host}", peer_params={"k": "v"})
        payload["reject"] = None
        return json_response(payload)

    caplog.set_level("DEBUG", logger="zebrastream.io._core")
    async with raw_api(handler) as (base, _origin):
        conn = _connector(base)
        with pytest.raises(ConnectionFailedError) as info:
            await conn.wait()
    assert "liveness-only offer" in str(info.value)
    assert "Connect matched" not in caplog.text
    assert conn._waiting is False


# ---------------------------------------------------------------------------
# ConnectionFailedError builder: exact messages and fields per failure kind
# ---------------------------------------------------------------------------


async def test_final_problem_failure_message_and_fields() -> None:
    async def handler(request: web.Request) -> web.StreamResponse:
        return problem_response("invalid-request", 404, "bad path")

    async with raw_api(handler) as (base, _origin):
        conn = _connector(base)
        with pytest.raises(ConnectionFailedError) as info:
            await conn.wait()

    error = info.value
    assert str(error) == "Connection failed: invalid-request (404): bad path"
    assert error.retries == 0
    assert error.status == 404
    assert error.error_code == "invalid-request"
    assert error.detail == "bad path"
    assert error.stream_path == STREAM_PATH
    assert error.connect_api_url == base
    assert isinstance(error.last_error, _ConnectStatusError)
    assert str(error.last_error) == "HTTP 404 invalid-request"


async def test_protocol_failure_message_and_fields() -> None:
    async def handler(request: web.Request) -> web.StreamResponse:
        return json_response({})

    async with raw_api(handler) as (base, _origin):
        conn = _connector(base)
        with pytest.raises(ConnectionFailedError) as info:
            await conn.wait()

    error = info.value
    assert str(error) == "Connection failed: HTTP 200: Connect response is missing 'state'"
    assert error.retries == 0
    assert error.status == 200
    assert error.error_code is None
    assert error.detail == "Connect response is missing 'state'"
    assert isinstance(error.last_error, _ConnectProtocolError)
    assert str(error.last_error) == "Connect response is missing 'state'"


async def test_transport_failure_message_and_fields() -> None:
    async def handler(request: web.Request) -> web.StreamResponse:
        return web.Response(status=200, body=b"not-json", content_type="application/json")

    async with raw_api(handler) as (base, _origin):
        conn = _connector(base)
        with pytest.raises(ConnectionFailedError) as info:
            await conn.wait()

    error = info.value
    assert str(error) == "Connection failed: truncated or invalid JSON response body"
    assert error.retries == 0
    assert error.status is None
    assert error.error_code is None
    assert error.detail == "truncated or invalid JSON response body"
    assert isinstance(error.last_error, _ConnectBodyError)
    assert str(error.last_error) == "truncated or invalid JSON response body"


async def test_header_timeout_failure_adds_proxy_hint(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(core, "CONNECT_HEADER_TIMEOUT", 0.02)

    async def handler(request: web.Request) -> web.StreamResponse:
        await asyncio.sleep(0.2)
        return json_response({})

    async with raw_api(handler) as (base, _origin):
        conn = _connector(base, keepalive_interval=30)
        with pytest.raises(ConnectionFailedError) as info:
            await conn.wait()

    error = info.value
    assert str(error.last_error) == "no response headers within 0.02 s"
    detail = f"{error.last_error}; a buffering proxy may delay the response, try keepalive_interval=0"
    assert str(error) == f"Connection failed: {error.last_error}: {detail}"
    assert error.retries == 0
    assert error.status is None
    assert error.error_code is None
    assert error.detail == detail


async def test_replaced_failure_message_and_fields() -> None:
    async with ConnectStub(accept_window=2.0) as stub:
        base = stub.connect_api_url
        first = asyncio.create_task(_connector(base, connect_timeout=5).wait())
        while not stub.wait_requests:
            await asyncio.sleep(0.01)
        second = asyncio.create_task(_connector(base, connect_timeout=5).wait())
        with pytest.raises(ConnectionFailedError) as info:
            await asyncio.wait_for(first, 3)
        second.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await second

    error = info.value
    detail = (
        "replaced by a newer same-role wait "
        "(a second concurrent instance of the same app may be waiting on this stream)"
    )
    assert str(error) == f"Connection failed: replaced (409): {detail}"
    assert error.retries == 0
    assert error.status == 409
    assert error.error_code == "replaced"
    assert error.detail == detail
    assert error.stream_path == STREAM_PATH
    assert error.connect_api_url == base
    assert isinstance(error.last_error, _ConnectStatusError)
    assert str(error.last_error) == "HTTP 409 replaced"


async def test_refused_dispatched_outcome_failure_message_and_fields() -> None:
    async def handler(request: web.Request) -> web.StreamResponse:
        return json_response(
            {
                "status": 200,
                "state": "dispatched",
                "session": "raw-session",
                "role": "reader",
                "transfer": {"url": "http://x/data", "access_token": "t", "expires_in": 30},
            }
        )

    async with raw_api(handler) as (base, _origin):
        conn = _connector(base)
        with pytest.raises(ConnectionFailedError) as info:
            await conn.wait()

    error = info.value
    detail = "protocol violation: the wait was answered with a dispatched outcome instead of an offer"
    assert str(error) == f"Connection failed: {detail}"
    assert error.retries == 0
    assert error.status is None
    assert error.error_code is None
    assert error.detail == detail
    assert error.last_error is None


async def test_budget_exhausted_failure_message_and_fields(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(core, "MAX_FAILURE_DURATION", 0)

    async def handler(request: web.Request) -> web.StreamResponse:
        return web.Response(status=200, headers={"zebrastream-keepalive": "1"}, body=b"")

    async with raw_api(handler) as (base, _origin):
        conn = _connector(base)
        with pytest.raises(ConnectionFailedError) as info:
            await conn.wait()

    error = info.value
    assert isinstance(error.last_error, _ConnectBodyError)
    assert str(error.last_error) == "empty response body"
    assert error.detail == "empty response body; outage budget of 0 s exhausted"
    assert str(error) == (f"Connection failed after 1 retries: {error.last_error}: {error.detail}")
    assert error.retries == 1
    assert error.status is None
    assert error.error_code is None


async def test_too_many_session_losses_failure_message_and_fields(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(core, "MAX_SESSION_LOSSES", 1)

    async def handler(request: web.Request) -> web.StreamResponse:
        return json_response(offer_payload(f"{request.scheme}://{request.host}", peer_params={"k": "v"}))

    async with raw_api(handler) as (base, _origin):
        conn = _connector(base)
        await conn.wait()
        conn._record_loss(reason="decision gone", status=410, error_code="session-gone", detail="gone")
        with pytest.raises(ConnectionFailedError) as info:
            await conn.wait()

    error = info.value
    assert str(error) == "Connection failed: session-gone (410): gone; session lost 1 times in a row"
    assert error.retries == 0
    assert error.status == 410
    assert error.error_code == "session-gone"
    assert error.detail == "gone; session lost 1 times in a row"
    assert error.last_error is None
