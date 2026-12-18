# SPDX-License-Identifier: MIT
"""Keepalive, heartbeat health and retry-budget behaviour on the wait.

These are the timing scenarios of the handshake: heartbeat accounting,
response-body caps, header timeouts and the reconnect budget.  Request shape,
offer/outcome delivery, missed-heartbeat reconnects, timeout caps and the
outage budget live in ``test_connect_wait.py``; the full staged handshake
lifecycle lives in ``test_connect_handshake.py``.

The wait answers are matched offers read through ``Connector.wait()``.

All intervals are patched down; no test waits for a real 30 s heartbeat.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
from functools import partial

import pytest
from aiohttp import web

import zebrastream.io._core as core
from tests._common import until
from tests._raw_connect import (
    json_response,
    offer_payload,
    origin_of,
    problem_response,
    raw_api,
)
from tests._staged_helpers import wait_offer
from zebrastream.io._core import Connector, _keepalive_deadline
from zebrastream.io._exceptions import ConnectionFailedError, ConnectionTimeoutError

pytestmark = pytest.mark.anyio

PATH = "demo/stream"
STREAM_PATH = f"/{PATH}"
API_KEY = "api-key-under-test"

_wait_offer = partial(wait_offer, STREAM_PATH, "read", API_KEY)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _offer_response(request: web.Request) -> web.Response:
    return json_response(offer_payload(f"{origin_of(request)}/v0", expires_in=30, decision_secret="t"))


async def _stream(
    request: web.Request,
    body: bytes = b"",
    *,
    interval: str = "0.5",
    delay: float = 0.0,
    close: bool = True,
) -> web.StreamResponse:
    """Answer as a streamed wait: one registration newline, then *body*."""
    response = web.StreamResponse(status=200, headers={"zebrastream-keepalive": interval})
    response.content_type = "application/json"
    await response.prepare(request)
    await response.write(b"\n")
    if delay:
        await asyncio.sleep(delay)
    if body:
        with contextlib.suppress(Exception):
            await response.write(body)
    if close:
        with contextlib.suppress(Exception):
            await response.write_eof()
    return response


# ---------------------------------------------------------------------------
# Keepalive argument validation (local, no network)
# ---------------------------------------------------------------------------


def test_invalid_keepalive_interval_is_local_value_error() -> None:
    for value in (-1, 1.5, "30", True):
        for mode in ("write", "read"):
            with pytest.raises(ValueError, match="keepalive_interval"):
                Connector("/test", mode, access_token="token", keepalive_interval=value)  # type: ignore[arg-type]


async def test_connect_rejects_invalid_keepalive_interval() -> None:
    with pytest.raises(ValueError, match="keepalive_interval"):
        await Connector("/test", "read", keepalive_interval=-5).wait()


# ---------------------------------------------------------------------------
# Heartbeats and body framing
# ---------------------------------------------------------------------------


async def test_heartbeats_and_leading_whitespace_before_the_record_are_ignored() -> None:
    async def handler(request: web.Request) -> web.StreamResponse:
        # Several heartbeat newlines, CRLFs and spaces before the record.
        response = web.StreamResponse(status=200, headers={"zebrastream-keepalive": "0.2"})
        response.content_type = "application/json"
        await response.prepare(request)
        await response.write(b"\r\n  \n\t")
        for _ in range(3):
            await asyncio.sleep(0.02)
            await response.write(b"\n")
        await response.write(
            json.dumps(offer_payload(f"{origin_of(request)}/v0", expires_in=30, decision_secret="t")).encode()
        )
        await response.write_eof()
        return response

    async with raw_api(handler) as (base, _):
        async with asyncio.timeout(3):
            offer = await _wait_offer(base)

    assert offer.session == "raw-session"


async def test_complete_record_survives_a_lost_body_end(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A full JSON record is accepted even if the stream never ends."""
    monkeypatch.setattr(core, "_keepalive_deadline", lambda effective: 0.05)
    calls: list[web.Request] = []

    async def handler(request: web.Request) -> web.StreamResponse:
        calls.append(request)
        # Deliver the record, then keep the connection open: only the
        # per-byte deadline can end this read, and the buffered record wins.
        return await _stream(
            request,
            json.dumps(offer_payload(f"{origin_of(request)}/v0", expires_in=30, decision_secret="t")).encode(),
            interval="0.2",
            delay=0.02,
            close=False,
        )

    async with raw_api(handler) as (base, _):
        async with asyncio.timeout(2):
            offer = await _wait_offer(base)

    assert offer.session == "raw-session"
    assert len(calls) == 1


async def test_heartbeats_do_not_count_toward_the_body_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(core, "MAX_CONNECT_BODY_SIZE", 400)

    async def handler(request: web.Request) -> web.StreamResponse:
        return await _stream(
            request,
            json.dumps(offer_payload(f"{origin_of(request)}/v0", expires_in=30, decision_secret="t")).encode(),
            interval="0.2",
        )

    async with raw_api(handler) as (base, _):
        async with asyncio.timeout(3):
            offer = await _wait_offer(base)

    assert offer.session == "raw-session"


async def test_oversized_streamed_record_reconnects(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(core, "MAX_CONNECT_BODY_SIZE", 400)
    monkeypatch.setattr(core, "MIN_RECONNECT_INTERVAL", 0.01)
    monkeypatch.setattr(core, "RETRY_BACKOFF_STEP", 0.01)
    calls: list[web.Request] = []

    async def handler(request: web.Request) -> web.StreamResponse:
        calls.append(request)
        if len(calls) == 1:
            return await _stream(request, b"x" * 500)
        return _offer_response(request)

    async with raw_api(handler) as (base, _):
        async with asyncio.timeout(3):
            offer = await _wait_offer(base)

    assert offer.session == "raw-session"
    assert len(calls) == 2


async def test_oversized_non_streamed_body_is_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(core, "MAX_CONNECT_BODY_SIZE", 100)

    async def handler(request: web.Request) -> web.Response:
        return web.Response(status=200, body=b"x" * 500, content_type="application/json")

    async with raw_api(handler) as (base, _):
        with pytest.raises(ConnectionFailedError) as excinfo:
            await _wait_offer(base, keepalive_interval=0)

    assert "too large" in str(excinfo.value)


async def test_cancel_mid_wait_aborts_the_transport(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    aborted: list[object] = []
    real_abort = core._abort_response

    def recording_abort(resp: object) -> None:
        aborted.append(resp)
        real_abort(resp)  # type: ignore[arg-type]

    monkeypatch.setattr(core, "_abort_response", recording_abort)
    calls: list[web.Request] = []

    async def handler(request: web.Request) -> web.StreamResponse:
        calls.append(request)
        response = web.StreamResponse(status=200, headers={"zebrastream-keepalive": "10"})
        response.content_type = "application/json"
        await response.prepare(request)
        await response.write(b"\n")
        await asyncio.sleep(10)
        return response

    async with raw_api(handler) as (base, _):
        task = asyncio.create_task(_wait_offer(base, connect_timeout=None))
        await until(lambda: bool(calls))
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert aborted, "cancelling mid-wait must abort the transport"


# ---------------------------------------------------------------------------
# Keepalive header handling
# ---------------------------------------------------------------------------


def test_keepalive_deadline_arithmetic() -> None:
    assert _keepalive_deadline(10) == 25
    assert _keepalive_deadline(10.5) == 26
    assert _keepalive_deadline(300) == 605


@pytest.mark.parametrize("header", ["10", "10.5"])
async def test_keepalive_header_is_parsed_as_a_number(header: str) -> None:
    async def handler(request: web.Request) -> web.StreamResponse:
        return await _stream(
            request,
            json.dumps(offer_payload(f"{origin_of(request)}/v0", expires_in=30, decision_secret="t")).encode(),
            interval=header,
        )

    async with raw_api(handler) as (base, _):
        async with asyncio.timeout(3):
            offer = await _wait_offer(base, keepalive_interval=1)

    assert offer.session == "raw-session"


async def test_invalid_keepalive_header_is_a_final_protocol_error() -> None:
    async def handler(request: web.Request) -> web.StreamResponse:
        return await _stream(
            request,
            json.dumps(offer_payload(f"{origin_of(request)}/v0", expires_in=30, decision_secret="t")).encode(),
            interval="nope",
        )

    async with raw_api(handler) as (base, _):
        with pytest.raises(ConnectionFailedError) as excinfo:
            await _wait_offer(base)

    assert "keepalive" in str(excinfo.value).lower()


# ---------------------------------------------------------------------------
# Header timeout (only applies when heartbeats were requested)
# ---------------------------------------------------------------------------


async def test_header_timeout_only_applies_when_keepalive_requested(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(core, "CONNECT_HEADER_TIMEOUT", 0.1)

    async def handler(request: web.Request) -> web.Response:
        await asyncio.sleep(0.15)
        return _offer_response(request)

    async with raw_api(handler) as (base, _):
        async with asyncio.timeout(3):
            offer = await _wait_offer(base, keepalive_interval=0)
    assert offer.session == "raw-session"

    async with raw_api(handler) as (base, _):
        with pytest.raises(ConnectionFailedError) as excinfo:
            await _wait_offer(base, keepalive_interval=5)

    message = str(excinfo.value)
    assert "headers" in message
    assert "keepalive_interval=0" in message


# ---------------------------------------------------------------------------
# Retry hints and the overall deadline
# ---------------------------------------------------------------------------


async def test_retry_hint_beyond_the_deadline_raises_a_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(core, "MIN_RECONNECT_INTERVAL", 0.01)

    async def handler(request: web.Request) -> web.Response:
        return problem_response("unavailable", 503, "injected", headers={"retry-after": "30"})

    async with raw_api(handler) as (base, _):
        start = time.monotonic()
        with pytest.raises(ConnectionTimeoutError) as excinfo:
            await _wait_offer(base, connect_timeout=1)
        elapsed = time.monotonic() - start

    assert elapsed < 0.5, elapsed
    message = str(excinfo.value).lower()
    assert "deadline" in message or "timed out" in message


async def test_timeout_parameter_shrinks_across_attempts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(core, "MIN_RECONNECT_INTERVAL", 0.01)
    calls: list[web.Request] = []

    async def handler(request: web.Request) -> web.Response:
        calls.append(request)
        if len(calls) == 1:
            return problem_response("unavailable", 503, "injected", headers={"retry-after": "1.05"})
        return _offer_response(request)

    async with raw_api(handler) as (base, _):
        offer = await _wait_offer(base, connect_timeout=10)

    assert offer.session == "raw-session"
    # The server timeout is the floor of the remaining time, so a
    # retried attempt asks for less time than the first one did.
    assert calls[0].query["timeout"] == "9"
    assert calls[1].query["timeout"] == "8"


# ---------------------------------------------------------------------------
# Error description and message formatting
# ---------------------------------------------------------------------------


def test_network_error_description_names_host_and_os_error() -> None:
    class FakeConnectorError(Exception):
        host = "connect.example"
        os_error = OSError("Connection refused")

    described = core._describe_aiohttp_error(FakeConnectorError())
    assert "connect.example" in described
    assert "Connection refused" in described


def test_connection_failed_message_format() -> None:
    no_retry = ConnectionFailedError(0, status=502)
    assert "after 0 retries" not in str(no_retry)
    assert "HTTP 502" in str(no_retry)

    coded = ConnectionFailedError(2, status=503, error_code="unavailable", detail="Service unavailable")
    message = str(coded)
    assert "after 2 retries" in message
    assert "unavailable (503)" in message
    assert "Service unavailable" in message
