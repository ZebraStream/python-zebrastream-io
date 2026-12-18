# SPDX-License-Identifier: MIT
"""Staged Connect API end to end: two real zebrastream clients against one stub.

Writer and reader run concurrently as tasks against a single in-process
:class:`ConnectStub`; nothing is faked on the client side.  The peer that
starts waiting first is offered first (its accept is held until the other
side decides), so tests choose the start order deliberately.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable
from functools import partial
from typing import Any, TypeVar

import pytest

from tests._common import cleanup as _cleanup
from tests._common import spawn as _spawn
from tests._common import until
from tests._staged_helpers import make_connector, staged_peer
from tests.connect_stub import ConnectStub
from zebrastream.io import _core
from zebrastream.io._core import Accept, Offer, Reject
from zebrastream.io._exceptions import (
    OfferDecidedError,
    PeerRejectedError,
)

pytestmark = [pytest.mark.anyio, pytest.mark.usefixtures("fast_timing")]

PATH = "/e2e/staged"
T = TypeVar("T")
TIMEOUT = 15.0

_staged_peer = partial(staged_peer, stream_path=PATH)


async def _pair(
    stub: ConnectStub, first: Awaitable[T], second: Awaitable[Any]
) -> tuple[asyncio.Task[T], asyncio.Task[Any]]:
    """Start ``first`` and, once it is waiting at the stub, ``second``."""
    t1 = _spawn(first)
    await until(lambda: len(stub.wait_requests) >= 1, timeout=5)
    return t1, _spawn(second)


async def test_params_both_ways() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        seen_r: dict[str, Any] = {}
        seen_w: dict[str, Any] = {}
        t_r, t_w = await _pair(
            stub,
            _staged_peer(stub, "read", params={"who": "reader", "n": "1"}, seen=seen_r, transfer=False),
            _staged_peer(stub, "write", params={"who": "writer"}, seen=seen_w, transfer=False),
        )
        try:
            (out_r, _), (out_w, _) = await asyncio.gather(t_r, t_w)
        finally:
            await _cleanup(t_r, t_w)
    assert seen_r["offer_peer_params"] == {"who": "writer"}
    assert seen_w["offer_peer_params"] == {"who": "reader", "n": "1"}
    assert out_r.peer_params == {"who": "writer"}
    assert out_w.peer_params == {"who": "reader", "n": "1"}


async def test_reply_both_ways_then_data() -> None:
    payload = b"hello staged world\n" * 50
    async with ConnectStub(accept_window=5.0) as stub:
        t_r, t_w = await _pair(
            stub,
            _staged_peer(stub, "read", reply={"from": "reader"}),
            _staged_peer(stub, "write", reply={"from": "writer"}, payload=payload),
        )
        try:
            (out_r, data), (out_w, _) = await asyncio.gather(t_r, t_w)
        finally:
            await _cleanup(t_r, t_w)
    assert out_r.peer_reply == {"from": "writer"}
    assert out_w.peer_reply == {"from": "reader"}
    assert out_r.transfer is not None and out_w.transfer is not None
    assert data == payload


async def test_shortcut_decide_rejects_first_writer_accepts_second() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        decided: list[dict[str, str]] = []

        def decide(offer: Offer) -> Accept | Reject:
            decided.append(offer.peer_params)
            if offer.peer_params.get("table") != "allowed":
                return Reject("table not allowed")
            return Accept(reply={"ok": "yes"})

        async def reader() -> bytes:
            async with _core.open_reader(
                PATH,
                decide=decide,
                access_token=stub.bearer_token,
                connect_timeout=10,
                connect_api_url=stub.connect_api_url,
            ) as r:
                return await r.read_all()

        async def writer(table: str, payload: bytes) -> None:
            async with _core.open_writer(
                PATH,
                params={"table": table},
                access_token=stub.bearer_token,
                connect_timeout=10,
                connect_api_url=stub.connect_api_url,
            ) as w:
                await w.write(payload)

        # First writer waits first, so its accept is held and sees the rejection.
        t_w1 = _spawn(writer("secret", b"nope"))
        await until(lambda: len(stub.wait_requests) >= 1, timeout=5)
        t_r = _spawn(reader())
        try:
            with pytest.raises(PeerRejectedError) as info:
                await t_w1
            assert "table not allowed" in str(info.value)
            assert decided == [{"table": "secret"}]
            t_w2 = _spawn(writer("allowed", b"second writer data"))
            try:
                await t_w2
                assert await t_r == b"second writer data"
            finally:
                await _cleanup(t_w2)
        finally:
            await _cleanup(t_r, t_w1)
        assert decided == [{"table": "secret"}, {"table": "allowed"}]


@pytest.mark.parametrize(
    ("reader_transfer", "writer_transfer"),
    [(False, True), (True, False), (False, False)],
)
async def test_transfer_false_gives_connect_only_outcome(reader_transfer: bool, writer_transfer: bool) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        t_r, t_w = await _pair(
            stub,
            _staged_peer(stub, "read", reply={"r": "1"}, transfer=reader_transfer),
            _staged_peer(stub, "write", reply={"w": "1"}, transfer=writer_transfer),
        )
        try:
            (out_r, data), (out_w, _) = await asyncio.gather(t_r, t_w)
        finally:
            await _cleanup(t_r, t_w)
    assert out_r.transfer is None and out_w.transfer is None
    assert data is None
    assert out_r.peer_reply == {"w": "1"}
    assert out_w.peer_reply == {"r": "1"}
    assert out_r.remaining() == 0.0


async def test_withdraw_undecided_offer_releases_peer() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        # The writer waits first: its accept is held until the reader decides.
        t_w = _spawn(_staged_peer(stub, "write", payload=b"x"))
        await until(lambda: len(stub.wait_requests) >= 1, timeout=5)
        offer = await asyncio.wait_for(make_connector(PATH, "read", stub=stub).wait(), TIMEOUT)
        try:
            assert offer.remaining() > 0
            await offer.withdraw()
            with pytest.raises(PeerRejectedError):
                await t_w
            with pytest.raises(OfferDecidedError):
                await offer.accept()
            with pytest.raises(OfferDecidedError):
                await offer.reject("late")
        finally:
            await _cleanup(t_w)


async def test_async_decide_inspects_remaining() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        remaining: list[float] = []

        async def decide(offer: Offer) -> Accept:
            await asyncio.sleep(0.05)
            remaining.append(offer.remaining())
            assert offer.peer_params == {"job": "7"}
            return Accept(reply={"seen": "job-7"})

        async def reader() -> tuple[bytes, Any]:
            async with _core.open_reader(
                PATH,
                decide=decide,
                access_token=stub.bearer_token,
                connect_timeout=10,
                connect_api_url=stub.connect_api_url,
            ) as r:
                return await r.read_all(), r

        t_r = _spawn(reader())
        await until(lambda: len(stub.wait_requests) >= 1, timeout=5)
        t_w = _spawn(_staged_peer(stub, "write", params={"job": "7"}, payload=b"async-decided"))
        try:
            (out_w, _), (data, _r) = await asyncio.gather(t_w, t_r)
        finally:
            await _cleanup(t_r, t_w)
    assert data == b"async-decided"
    assert len(remaining) == 1 and 0 < remaining[0] <= 5.0
    assert out_w.peer_reply == {"seen": "job-7"}
