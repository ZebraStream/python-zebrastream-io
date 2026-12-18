# SPDX-License-Identifier: MIT
"""Tests for liveness-only offers in the staged ``Offer`` API.

A liveness-only offer is what an auto wait returns when the peer has already
accepted: it has no reject URL and can only be accepted with a bare accept.
Offers are built through ``Connector.wait(auto_confirm=True)`` against the
in-process :mod:`tests.connect_stub`.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator
from typing import Any

import pytest

import zebrastream.io._core as core
from tests._common import cancel, until
from tests._raw_connect import mode_for_role, other_role
from tests.connect_stub import ConnectStub, StubPeer
from zebrastream.io._core import (
    UNDECIDED_REJECT_MESSAGE,
    Connector,
    Offer,
    Outcome,
)
from zebrastream.io._exceptions import OfferDecidedError, WithdrawnError

pytestmark = [pytest.mark.anyio, pytest.mark.usefixtures("fast_decision_repeats")]

PATH = "demo/stream"
STREAM_PATH = f"/{PATH}"
API_KEY = "stub-api-key"
#: Keep the freshness window short while keeping the advertised decision window
#: at its one-second minimum.
ACCEPT_WINDOW = 0.1


@contextlib.asynccontextmanager
async def _liveness_offer(
    stub: ConnectStub, *, role: str = "reader"
) -> AsyncIterator[tuple[Offer, StubPeer, asyncio.Task[Any]]]:
    """Return T1's liveness-only Offer and T2's open manual wait.

    T1 waits with ``auto_confirm=True``; the wait is aged past the stub's
    freshness window before T2 arrives, so T1 receives a liveness-only offer.
    """
    connector = Connector(
        STREAM_PATH,
        mode_for_role(role),  # type: ignore[arg-type]
        access_token=API_KEY,
        connect_api_url=stub.connect_api_url,
        keepalive_interval=0,
    )
    wait_task = asyncio.create_task(connector.wait(auto_confirm=True))
    await until(lambda: len(stub.wait_requests) >= 1)
    await asyncio.sleep(ACCEPT_WINDOW + 0.05)
    other = stub.peer(other_role(role), PATH, confirm="manual")  # type: ignore[arg-type]
    other_task = asyncio.create_task(other.wait())
    answer = await asyncio.wait_for(wait_task, 3)
    assert isinstance(answer, Offer)
    offer = answer
    assert offer.liveness_only
    try:
        yield offer, other, other_task
    finally:
        await cancel(other_task)


@contextlib.asynccontextmanager
async def _full_offer(
    stub: ConnectStub, *, role: str = "reader"
) -> AsyncIterator[tuple[Offer, StubPeer, asyncio.Task[Any]]]:
    """Return T1's ordinary full Offer and T2's open manual wait."""
    connector = Connector(
        STREAM_PATH,
        mode_for_role(role),  # type: ignore[arg-type]
        access_token=API_KEY,
        connect_api_url=stub.connect_api_url,
        keepalive_interval=0,
    )
    wait_task = asyncio.create_task(connector.wait())
    await until(lambda: len(stub.wait_requests) >= 1)
    other = stub.peer(other_role(role), PATH, confirm="manual")  # type: ignore[arg-type]
    other_task = asyncio.create_task(other.wait())
    offer = await asyncio.wait_for(wait_task, 3)
    assert not offer.liveness_only
    try:
        yield offer, other, other_task
    finally:
        await cancel(other_task)


async def _accept_together(stub: ConnectStub, offer: Offer, other: StubPeer, other_task: asyncio.Task[Any]) -> Outcome:
    """Accept *offer* (T1) and let T2 accept its full offer, returning T1's Outcome."""
    task = asyncio.create_task(offer.accept())
    await until(lambda: len(stub.accept_requests) >= 1)
    other_offer = await asyncio.wait_for(other_task, 3)
    await other.accept(other_offer)
    return await asyncio.wait_for(task, 3)


async def test_liveness_only_property_is_true_and_full_offer_is_false() -> None:
    async with ConnectStub(accept_window=ACCEPT_WINDOW) as stub:
        async with _liveness_offer(stub) as (offer, _other, _other_task):
            assert offer.liveness_only is True
        # The pending liveness offer is simply left to expire.
    async with ConnectStub(accept_window=ACCEPT_WINDOW) as stub:
        async with _full_offer(stub) as (offer, _other, _other_task):
            assert offer.liveness_only is False


async def test_liveness_only_bare_accept_returns_an_outcome() -> None:
    async with ConnectStub(accept_window=ACCEPT_WINDOW) as stub:
        async with _liveness_offer(stub) as (offer, other, other_task):
            outcome = await _accept_together(stub, offer, other, other_task)

            record = stub.decision_requests[0]
            assert record.body == b""
            assert "content-type" not in record.headers
    assert isinstance(outcome, Outcome)
    assert outcome.session == offer.session
    assert outcome.role == "reader"
    assert outcome.stream_path == STREAM_PATH
    assert outcome.transfer is not None


async def test_liveness_only_accept_with_reply_or_transfer_raises_and_stays_undecided() -> None:
    async with ConnectStub(accept_window=ACCEPT_WINDOW) as stub:
        async with _liveness_offer(stub) as (offer, other, other_task):
            with pytest.raises(ValueError, match="liveness-only") as info:
                await offer.accept(reply={"k": "v"})
            assert "bare accept" in str(info.value)
            with pytest.raises(ValueError, match="liveness-only"):
                await offer.accept(transfer=False)
            # An over-cap reply reports the bare-accept rule, not the body cap.
            with pytest.raises(ValueError, match="bare accept"):
                await offer.accept(reply={"k": "x" * (core.MAX_REQUEST_BODY_BYTES + 1)})
            assert offer._state == "undecided"
            assert stub.decision_request_count == 0

            # Still decidable: the same offer accepts bare afterwards.
            outcome = await _accept_together(stub, offer, other, other_task)
            assert isinstance(outcome, Outcome)


async def test_liveness_only_reject_raises_value_error_saying_to_accept() -> None:
    async with ConnectStub(accept_window=ACCEPT_WINDOW) as stub:
        async with _liveness_offer(stub) as (offer, _other, _other_task):
            with pytest.raises(ValueError) as info:
                await offer.reject()
            message = str(info.value)
            assert "liveness-only" in message
            assert "nothing to reject" in message
            assert "accept it" in message
            assert offer._state == "undecided"
            assert stub.decision_request_count == 0


async def test_liveness_only_withdraw_undecided_sends_nothing_and_decides() -> None:
    async with ConnectStub(accept_window=ACCEPT_WINDOW) as stub:
        async with _liveness_offer(stub) as (offer, _other, _other_task):
            await offer.withdraw()
            assert stub.decision_request_count == 0
            assert stub.reject_requests == []
            with pytest.raises(OfferDecidedError):
                await offer.accept()
            with pytest.raises(OfferDecidedError):
                await offer.reject()
            await offer.withdraw()  # resolved: a no-op
            assert stub.decision_request_count == 0


async def test_liveness_only_context_manager_clean_exit_sends_nothing() -> None:
    async with ConnectStub(accept_window=ACCEPT_WINDOW) as stub:
        async with _liveness_offer(stub) as (offer, _other, _other_task):
            async with offer:
                pass
            assert stub.decision_request_count == 0
            assert stub.reject_requests == []
            with pytest.raises(OfferDecidedError):
                await offer.accept()


async def test_liveness_only_context_manager_exception_sends_nothing_and_propagates() -> None:
    async with ConnectStub(accept_window=ACCEPT_WINDOW) as stub:
        async with _liveness_offer(stub) as (offer, _other, _other_task):
            with pytest.raises(KeyError, match="boom"):
                async with offer:
                    raise KeyError("boom")
            assert stub.decision_request_count == 0
            assert stub.reject_requests == []
            with pytest.raises(OfferDecidedError):
                await offer.accept()


async def test_liveness_only_context_exception_with_held_accept_detaches() -> None:
    async with ConnectStub(accept_window=ACCEPT_WINDOW) as stub:
        async with _liveness_offer(stub) as (offer, _other, _other_task):
            task: asyncio.Task[Outcome] | None = None

            async def scenario() -> None:
                nonlocal task
                with pytest.raises(RuntimeError, match="stop"):
                    async with offer:
                        task = asyncio.create_task(offer.accept())
                        await until(lambda: len(stub.accept_requests) >= 1)
                        raise RuntimeError("stop")

            await asyncio.wait_for(scenario(), 3)
            assert task is not None
            with pytest.raises(WithdrawnError):
                await asyncio.wait_for(task, 3)
            assert stub.reject_requests == []
            await until(lambda: stub.accept_requests[0].outcome == "detached")


async def test_liveness_only_context_cancellation_detaches_without_reject() -> None:
    async with ConnectStub(accept_window=ACCEPT_WINDOW) as stub:
        async with _liveness_offer(stub) as (offer, _other, _other_task):

            async def body() -> None:
                async with offer:
                    await offer.accept()

            task = asyncio.create_task(body())
            await until(lambda: len(stub.accept_requests) >= 1)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, 3)
            await until(lambda: stub.accept_requests[0].outcome == "detached")
            assert stub.reject_requests == []

            # An explicit withdraw afterwards still sends nothing.
            await offer.withdraw()
            assert stub.reject_requests == []


async def test_liveness_only_detached_accept_on_context_exit_sends_nothing() -> None:
    async with ConnectStub(accept_window=ACCEPT_WINDOW) as stub:
        async with _liveness_offer(stub) as (offer, _other, _other_task):

            async def scenario() -> None:
                async with offer:
                    with contextlib.suppress(asyncio.TimeoutError):
                        await asyncio.wait_for(offer.accept(), 0.2)

            await asyncio.wait_for(scenario(), 3)
            assert len(stub.accept_requests) == 1
            assert stub.reject_requests == []
            with pytest.raises(OfferDecidedError):
                await offer.accept()


async def test_liveness_only_withdraw_while_accept_is_held_detaches() -> None:
    async with ConnectStub(accept_window=ACCEPT_WINDOW) as stub:
        async with _liveness_offer(stub) as (offer, _other, _other_task):
            task = asyncio.create_task(offer.accept())
            await until(lambda: len(stub.accept_requests) >= 1)
            await asyncio.wait_for(offer.withdraw(), 3)
            with pytest.raises(WithdrawnError):
                await asyncio.wait_for(task, 3)
            assert stub.reject_requests == []
            await until(lambda: stub.accept_requests[0].outcome == "detached")


async def test_full_offer_context_manager_still_rejects() -> None:
    async with ConnectStub(accept_window=ACCEPT_WINDOW) as stub:
        async with _full_offer(stub) as (offer, _other, _other_task):
            async with offer:
                pass
            assert len(stub.reject_requests) == 1
            assert stub.reject_requests[0].status == 204
            assert json.loads(stub.reject_requests[0].body) == {"message": UNDECIDED_REJECT_MESSAGE}
            with pytest.raises(OfferDecidedError):
                await offer.accept()
