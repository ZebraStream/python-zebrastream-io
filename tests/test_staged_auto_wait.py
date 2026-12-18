# SPDX-License-Identifier: MIT
"""Staged Connect API: ``Connector.wait(auto_confirm=...)`` tests.

The in-process :mod:`tests.connect_stub` plays the counterpart peer for the
real handshakes; a scripted raw handler covers the full offer on a
``confirm=auto`` wait (the stub's fresh auto peer always implies consent).
"""

from __future__ import annotations

import asyncio
from functools import partial
from typing import Any

import pytest
from aiohttp import web

import zebrastream.io._core as core
from tests._common import cancel, until
from tests._raw_connect import (
    freeze_retries,
    json_response,
    offer_payload,
    origin_of,
    raw_api,
)
from tests._staged_helpers import make_connector
from tests.connect_stub import ConnectStub
from zebrastream.io._core import (
    AsyncReader,
    AsyncWriter,
    Connector,
    Offer,
    Outcome,
)
from zebrastream.io._exceptions import (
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
# auto_confirm validation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "auto_confirm",
    ["", "AUTO", " manual", "manual ", "bad-confirm", 1, 0, None, ["auto"]],
    ids=["empty", "upper", "leading-space", "trailing-space", "unknown", "int", "zero", "none", "list"],
)
async def test_non_bool_auto_confirm_is_type_error_before_any_request(auto_confirm: Any) -> None:
    async with ConnectStub() as stub:
        conn = Connector(
            STREAM_PATH,
            "read",
            access_token=API_KEY,
            connect_api_url=stub.connect_api_url,
            keepalive_interval=0,
        )
        with pytest.raises(TypeError, match="auto_confirm"):
            await conn.wait(auto_confirm=auto_confirm)  # type: ignore[arg-type]
        assert stub.wait_requests == []
        assert conn._waiting is False
        assert conn._deadline is None


async def test_non_bool_auto_confirm_is_checked_before_the_concurrent_guard() -> None:
    async with ConnectStub(accept_window=2.0) as stub:
        conn = _connector(stub.connect_api_url)
        first = asyncio.create_task(conn.wait())
        await until(lambda: len(stub.wait_requests) >= 1)
        try:
            with pytest.raises(TypeError):
                await conn.wait(auto_confirm="bad-confirm")  # type: ignore[arg-type]
            assert len(stub.wait_requests) == 1
        finally:
            await cancel(first)
        assert conn._waiting is False


# ---------------------------------------------------------------------------
# manual wait unchanged
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("kwargs", [{}, {"auto_confirm": False}], ids=["default", "explicit"])
async def test_manual_wait_still_returns_a_full_offer(kwargs: dict[str, Any]) -> None:
    async with ConnectStub(accept_window=2.0) as stub:
        conn = _connector(stub.connect_api_url, connect_timeout=5)
        task = asyncio.create_task(conn.wait(**kwargs))
        await until(lambda: len(stub.wait_requests) >= 1)
        writer = stub.peer("writer", PATH, keepalive=0, params={"w": "1"}, confirm="manual")
        writer_task = asyncio.create_task(writer.wait())
        offer = await asyncio.wait_for(task, 3)
        await cancel(writer_task)

    assert stub.wait_requests[0].confirm == "manual"
    assert isinstance(offer, Offer)
    assert offer.role == "reader"
    assert offer.peer_role == "writer"
    assert offer.peer_params == {"w": "1"}
    assert offer._offer.reject_url is not None


# ---------------------------------------------------------------------------
# auto wait answers
# ---------------------------------------------------------------------------


async def test_auto_wait_returns_outcome_on_wait_and_roundtrips() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        expected_api_url = stub.connect_api_url
        reader_conn = Connector(
            STREAM_PATH,
            "read",
            access_token=API_KEY,
            connect_timeout=5,
            connect_api_url=stub.connect_api_url,
            keepalive_interval=0,
            params={"proto": "job/1"},
        )
        writer_conn = Connector(
            STREAM_PATH,
            "write",
            access_token=API_KEY,
            connect_timeout=5,
            connect_api_url=stub.connect_api_url,
            keepalive_interval=0,
            params={"proto": "job/2"},
        )
        reader_task = asyncio.create_task(reader_conn.wait(auto_confirm=True))
        await until(lambda: len(stub.wait_requests) >= 1)
        writer_offer = await asyncio.wait_for(asyncio.create_task(writer_conn.wait()), 3)
        writer_accept = asyncio.create_task(writer_offer.accept(reply={"offset": "0"}))
        reader_result = await asyncio.wait_for(reader_task, 3)
        writer_outcome = await asyncio.wait_for(writer_accept, 3)

        # The reader's auto wait was answered directly: no reader decision
        # request was sent.
        reader_decisions = [record for record in stub.decision_requests if record.role == "reader"]
        assert reader_decisions == []

        async def send() -> None:
            async with AsyncWriter.open(writer_outcome) as writer:
                await writer.write(b"auto-wait-payload")

        async def receive() -> bytes:
            async with AsyncReader.open(reader_result) as reader:
                return await reader.read_all()

        _, payload = await asyncio.wait_for(asyncio.gather(send(), receive()), 15)

    assert isinstance(reader_result, Outcome)
    assert reader_result.transfer is not None
    assert reader_result.stream_path == STREAM_PATH
    assert reader_result.session
    assert reader_result.role == "reader"
    assert reader_result.peer_params == {"proto": "job/2"}
    assert reader_result.peer_reply == {"offset": "0"}
    assert reader_result.connect_api_url == expected_api_url
    assert reader_result.remaining() > 0
    assert payload == b"auto-wait-payload"


async def test_auto_wait_outcome_without_transfer_is_a_normal_outcome() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        expected_api_url = stub.connect_api_url
        reader_conn = _connector(stub.connect_api_url, connect_timeout=5)
        reader_task = asyncio.create_task(reader_conn.wait(auto_confirm=True))
        await until(lambda: len(stub.wait_requests) >= 1)
        writer = stub.peer("writer", PATH, keepalive=0, params={"w": "1"}, confirm="manual")
        writer_task = asyncio.create_task(writer.wait())
        writer_offer = await asyncio.wait_for(writer_task, 3)
        writer_accept = asyncio.create_task(writer.accept(writer_offer, reply={"reason": "veto"}, transfer=False))
        result = await asyncio.wait_for(reader_task, 3)
        writer_dispatch = await asyncio.wait_for(writer_accept, 3)

    assert isinstance(result, Outcome)
    assert result.transfer is None
    assert result.remaining() == 0.0
    assert result.stream_path == STREAM_PATH
    assert result.session
    assert result.role == "reader"
    assert result.peer_params == {"w": "1"}
    assert result.peer_reply == {"reason": "veto"}
    assert result.connect_api_url == expected_api_url
    assert "transfer" not in writer_dispatch


async def test_auto_wait_returns_a_full_offer() -> None:
    async def handler(request: web.Request) -> web.StreamResponse:
        assert request.query["confirm"] == "auto"
        return json_response(offer_payload(origin_of(request), peer_params={"k": "v"}))

    async with raw_api(handler) as (base, _origin):
        conn = _connector(base, connect_timeout=2)
        result = await conn.wait(auto_confirm=True)

    assert isinstance(result, Offer)
    assert result.role == "reader"
    assert result.peer_role == "writer"
    assert result.peer_params == {"k": "v"}
    assert result._offer.reject_url is not None


async def test_auto_wait_returns_a_liveness_only_offer() -> None:
    async with ConnectStub(accept_window=0.2, keepalive_min=0.05) as stub:
        conn = _connector(stub.connect_api_url, connect_timeout=5, keepalive_interval=30)
        reader_task = asyncio.create_task(conn.wait(auto_confirm=True))
        await until(lambda: len(stub.wait_requests) >= 1)
        await asyncio.sleep(0.35)  # age the auto wait past the freshness window
        writer = stub.peer("writer", PATH, keepalive=0, params={"w": "1"}, confirm="manual")
        writer_task = asyncio.create_task(writer.wait())
        try:
            result = await asyncio.wait_for(reader_task, 3)
        finally:
            await cancel(writer_task)

    assert isinstance(result, Offer)
    assert result.role == "reader"
    assert result.peer_role == "writer"
    assert result.peer_params == {"w": "1"}
    assert result._offer.reject_url is None


# ---------------------------------------------------------------------------
# Shared deadline, loss counter and concurrent-wait guard
# ---------------------------------------------------------------------------


async def test_deadline_is_shared_across_manual_and_auto_waits() -> None:
    async def handler(request: web.Request) -> web.StreamResponse:
        return json_response(offer_payload(origin_of(request), peer_params={"k": "v"}))

    async with raw_api(handler) as (base, _origin):
        conn = _connector(base, connect_timeout=1)
        await conn.wait()  # manual wait starts the deadline
        await asyncio.sleep(1.2)
        with pytest.raises(ConnectionTimeoutError):
            await conn.wait(auto_confirm=True)


async def test_loss_counter_is_shared_across_manual_and_auto_waits(monkeypatch: pytest.MonkeyPatch) -> None:
    freeze_retries(monkeypatch)
    monkeypatch.setattr(core, "MAX_SESSION_LOSSES", 2)
    sleeps: list[float] = []
    real_sleep = asyncio.sleep

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)
        await real_sleep(0)

    monkeypatch.setattr(core.asyncio, "sleep", fake_sleep)

    async def handler(request: web.Request) -> web.StreamResponse:
        return json_response(offer_payload(origin_of(request), peer_params={"k": "v"}))

    async with raw_api(handler) as (base, _origin):
        conn = _connector(base, connect_timeout=10)
        await conn.wait()  # manual wait
        conn._record_loss(reason="decision gone", status=410, error_code="session-gone", detail="gone")
        auto_answer = await conn.wait(auto_confirm=True)  # consumes the pending loss
        assert isinstance(auto_answer, Offer)
        assert sleeps == [0.01]
        conn._record_loss(reason="decision gone", status=410, error_code="session-gone", detail="gone")
        with pytest.raises(ConnectionFailedError) as excinfo:
            await conn.wait()  # manual wait sees the shared counter

    assert "session lost 2 times in a row" in str(excinfo.value)


async def test_concurrent_wait_guard_applies_to_auto_waits() -> None:
    async with ConnectStub(accept_window=2.0) as stub:
        conn = _connector(stub.connect_api_url)
        auto_task = asyncio.create_task(conn.wait(auto_confirm=True))
        await until(lambda: len(stub.wait_requests) >= 1)
        with pytest.raises(ZebraStreamStateError) as info:
            await conn.wait()
        assert info.value.operation == "wait"
        with pytest.raises(ZebraStreamStateError):
            await conn.wait(auto_confirm=True)
        await cancel(auto_task)
        assert len(stub.wait_requests) == 1
        assert conn._waiting is False

        manual_task = asyncio.create_task(conn.wait())
        await until(lambda: len(stub.wait_requests) >= 2)
        await cancel(manual_task)
        assert stub.wait_requests[1].confirm == "manual"
