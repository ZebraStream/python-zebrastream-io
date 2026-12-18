# SPDX-License-Identifier: MIT
"""Tests for the staged ``Offer`` decisions (accept, reject, withdraw, context manager).

The Connector is not involved: offers are built directly from a raw wait answer
of the in-process stub and wrapped with a small fake connector.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from typing import Any

import pytest

import zebrastream.io._core as core
from tests._common import cancel, until
from tests.connect_stub import ConnectStub
from zebrastream.io._core import (
    UNDECIDED_REJECT_MESSAGE,
    Offer,
    Outcome,
    _DecisionAbandon,
    _Offer,
    _parse_offer,
)
from zebrastream.io._exceptions import (
    ConnectionFailedError,
    OfferDecidedError,
    OfferLostError,
    PeerRejectedError,
    WithdrawnError,
)

pytestmark = [pytest.mark.anyio, pytest.mark.usefixtures("fast_decision_repeats")]

PATH = "/demo/stream"


class _FakeConnector:
    def __init__(self, role: str, connect_api_url: str) -> None:
        self._role = role
        self._connect_api_url = connect_api_url
        self._stream_path = PATH
        self.losses: list[dict[str, Any]] = []

    def _record_loss(self, **kwargs: Any) -> None:
        self.losses.append(kwargs)


def _plain_offer() -> _Offer:
    return _Offer(
        session="sess-1",
        role="reader",
        peer_role="writer",
        accept_url="http://127.0.0.1:1/x:accept?access_token=t",
        reject_url="http://127.0.0.1:1/x:reject?access_token=t",
        expires_in=5,
    )


async def _matched(stub: ConnectStub) -> tuple[Offer, _FakeConnector, Any, asyncio.Task[Any]]:
    """Return T1's Offer, its fake connector, the other peer and its open wait."""
    first = stub.peer("reader", PATH)
    second = stub.peer("writer", PATH)
    first_task = asyncio.create_task(first.wait())
    await until(lambda: len(stub.wait_requests) >= 1)
    second_task = asyncio.create_task(second.wait())
    raw_offer = await asyncio.wait_for(first_task, 3)
    parsed = _parse_offer(raw_offer, first.role)
    connector = _FakeConnector(parsed.role, stub.connect_api_url)
    offer = Offer(parsed, connector=connector, received_at=asyncio.get_running_loop().time())
    return offer, connector, second, second_task


async def test_accept_with_reply_is_recorded_and_returns_outcome() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        offer, connector, second, second_task = await _matched(stub)
        task = asyncio.create_task(offer.accept(reply={"k": "v"}))
        await until(lambda: len(stub.accept_requests) >= 1)
        second_offer = await asyncio.wait_for(second_task, 3)
        await second.accept(second_offer, reply={"from": "peer"})
        outcome = await asyncio.wait_for(task, 3)

        assert json.loads(stub.accept_requests[0].body) == {"reply": {"k": "v"}}
    assert isinstance(outcome, Outcome)
    assert outcome.session == offer.session
    assert outcome.role == connector._role
    assert outcome.stream_path == PATH
    assert outcome.peer_reply == {"from": "peer"}
    assert outcome.transfer is not None
    assert outcome.remaining() > 0


async def test_accept_without_transfer_is_a_normal_outcome() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        offer, _connector, second, second_task = await _matched(stub)
        task = asyncio.create_task(offer.accept(transfer=False))
        await until(lambda: len(stub.accept_requests) >= 1)
        second_offer = await asyncio.wait_for(second_task, 3)
        await second.accept(second_offer)
        outcome = await asyncio.wait_for(task, 3)

        assert json.loads(stub.accept_requests[0].body) == {"transfer": False}
    assert outcome.transfer is None
    assert outcome.remaining() == 0.0


async def test_reject_body_carries_message_retry_after_and_reply() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        offer, _connector, _second, second_task = await _matched(stub)
        await offer.reject("not now", retry_after=7, reply={"k": "v"})

        assert stub.reject_requests[0].status == 204
        assert json.loads(stub.reject_requests[0].body) == {
            "message": "not now",
            "retry_after": 7,
            "reply": {"k": "v"},
        }
        await cancel(second_task)


async def test_second_decision_raises_offer_decided() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        offer, _connector, _second, second_task = await _matched(stub)
        await offer.reject()
        with pytest.raises(OfferDecidedError):
            await offer.accept()
        with pytest.raises(OfferDecidedError):
            await offer.reject()
        await cancel(second_task)


async def test_second_decision_while_accept_in_flight() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        offer, _connector, _second, second_task = await _matched(stub)
        task = asyncio.create_task(offer.accept())
        await until(lambda: len(stub.accept_requests) >= 1)
        with pytest.raises(OfferDecidedError):
            await offer.reject()
        with pytest.raises(OfferDecidedError):
            await offer.accept()
        await offer.withdraw()
        with pytest.raises(WithdrawnError):
            await task
        await cancel(second_task)


async def test_invalid_reply_leaves_offer_undecided() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        offer, _connector, _second, second_task = await _matched(stub)
        bad: Any = {"k": 1}
        with pytest.raises(ValueError):
            await offer.accept(reply=bad)
        with pytest.raises(ValueError):
            await offer.reject(reply=bad)
        assert stub.accept_requests == []
        assert stub.reject_requests == []
        await offer.reject("still possible")
        assert stub.reject_requests[0].status == 204
        await cancel(second_task)


async def test_context_manager_rejects_an_undecided_offer() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        offer, _connector, _second, second_task = await _matched(stub)
        async with offer:
            pass
        assert json.loads(stub.reject_requests[0].body) == {"message": UNDECIDED_REJECT_MESSAGE}
        with pytest.raises(OfferDecidedError):
            await offer.accept()
        await cancel(second_task)


async def test_context_manager_error_still_rejects_and_original_wins() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        offer, _connector, _second, second_task = await _matched(stub)
        with pytest.raises(KeyError):
            async with offer:
                raise KeyError("boom")
        assert stub.reject_requests[0].status == 204
        await cancel(second_task)


async def test_withdraw_while_accept_is_held() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        offer, _connector, _second, second_task = await _matched(stub)
        task = asyncio.create_task(offer.accept())
        await until(lambda: len(stub.accept_requests) >= 1)
        await offer.withdraw()
        with pytest.raises(WithdrawnError):
            await task
        assert stub.reject_requests[0].status == 204
        # Resolved: a further withdraw is a no-op.
        await offer.withdraw()
        assert len(stub.reject_requests) == 1
        await cancel(second_task)


async def test_withdraw_on_undecided_offer_decides_and_releases_peer() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        offer, _connector, _second, second_task = await _matched(stub)
        await offer.withdraw()
        assert len(stub.reject_requests) == 1
        assert stub.reject_requests[0].status == 204
        assert json.loads(stub.reject_requests[0].body) == {"message": core.WITHDRAWAL_MESSAGE}
        with pytest.raises(OfferDecidedError):
            await offer.accept()
        with pytest.raises(OfferDecidedError):
            await offer.reject()
        await offer.withdraw()  # resolved: a no-op
        assert len(stub.reject_requests) == 1
        await cancel(second_task)


async def test_wait_for_timeout_inside_context_manager_withdraws() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        offer, _connector, _second, second_task = await _matched(stub)
        with pytest.raises(asyncio.TimeoutError):
            async with offer:
                await asyncio.wait_for(offer.accept(), 0.3)
        assert len(stub.reject_requests) == 1
        assert stub.reject_requests[0].status == 204
        assert json.loads(stub.reject_requests[0].body) == {"message": core.WITHDRAWAL_MESSAGE}
        await cancel(second_task)


async def test_wait_for_timeout_caught_inside_block_withdraws_on_clean_exit() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        offer, _connector, _second, second_task = await _matched(stub)
        async with offer:
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(offer.accept(), 0.3)
        # The block exited cleanly, but the detached accept is still withdrawn.
        assert len(stub.reject_requests) == 1
        assert stub.reject_requests[0].status == 204
        assert json.loads(stub.reject_requests[0].body) == {"message": core.WITHDRAWAL_MESSAGE}
        await cancel(second_task)


async def test_cancel_while_withdraw_waits_still_sends_the_reject() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        offer, _connector, _second, second_task = await _matched(stub)
        task = asyncio.create_task(offer.accept())
        await until(lambda: len(stub.accept_requests) >= 1)
        withdrawing = asyncio.create_task(offer.withdraw())
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.wait_for(withdrawing, 3)
        await until(lambda: len(stub.reject_requests) >= 1)
        assert stub.reject_requests[0].status == 204
        await cancel(second_task)


async def test_explicit_withdraw_never_surfaces_as_offer_lost(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fake(*args: Any, cancel_event: asyncio.Event, **kwargs: Any) -> _DecisionAbandon:
        cancel_event.set()
        return _DecisionAbandon(reason="HTTP 410 session-gone", status=410, error_code="session-gone")

    monkeypatch.setattr(core, "_run_accepted_decision", fake)
    connector = _FakeConnector("reader", "http://127.0.0.1:1")
    offer = Offer(_plain_offer(), connector=connector, received_at=asyncio.get_running_loop().time())
    with pytest.raises(WithdrawnError):
        await offer.accept()
    assert connector.losses == []


async def test_unexpected_exceptions_are_mapped_without_secrets(monkeypatch: pytest.MonkeyPatch) -> None:
    secret = "http://127.0.0.1:1/x:accept?access_token=SECRET"

    async def boom(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError(f"bad thing at {secret}")

    monkeypatch.setattr(core, "_run_accepted_decision", boom)
    monkeypatch.setattr(core, "_run_decision", boom)
    connector = _FakeConnector("reader", "http://127.0.0.1:1")
    now = asyncio.get_running_loop().time()
    with pytest.raises(ConnectionFailedError) as info:
        await Offer(_plain_offer(), connector=connector, received_at=now).accept()
    assert "SECRET" not in str(info.value)
    assert not isinstance(info.value, (OfferLostError, WithdrawnError))
    with pytest.raises(ConnectionFailedError) as info:
        await Offer(_plain_offer(), connector=connector, received_at=now).reject()
    assert "SECRET" not in str(info.value)


async def test_usage_errors_and_own_exceptions_pass_through(monkeypatch: pytest.MonkeyPatch) -> None:
    async def own(*args: Any, **kwargs: Any) -> Any:
        raise PeerRejectedError()

    monkeypatch.setattr(core, "_run_accepted_decision", own)
    connector = _FakeConnector("reader", "http://127.0.0.1:1")
    now = asyncio.get_running_loop().time()
    with pytest.raises(PeerRejectedError):
        await Offer(_plain_offer(), connector=connector, received_at=now).accept()
    with pytest.raises(ValueError):
        await Offer(_plain_offer(), connector=connector, received_at=now).reject(retry_after=-1)


@pytest.mark.parametrize("value", [1, 0, "yes", None])
async def test_transfer_must_be_a_bool(value: Any) -> None:
    connector = _FakeConnector("reader", "http://127.0.0.1:1")
    offer = Offer(_plain_offer(), connector=connector, received_at=asyncio.get_running_loop().time())
    with pytest.raises(ValueError):
        await offer.accept(transfer=value)
    assert offer._state == "undecided"


async def test_context_manager_exception_withdraws_in_flight_accept() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        offer, _connector, _second, second_task = await _matched(stub)
        task = asyncio.create_task(offer.accept())
        await until(lambda: len(stub.accept_requests) >= 1)
        await offer.__aexit__(RuntimeError, RuntimeError("stop"), None)
        with pytest.raises(WithdrawnError):
            await task
        assert stub.reject_requests[0].status == 204
        await cancel(second_task)


async def test_task_cancellation_detaches_without_reject() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        offer, _connector, _second, second_task = await _matched(stub)

        async def body() -> None:
            async with offer:
                await offer.accept()

        task = asyncio.create_task(body())
        await until(lambda: len(stub.accept_requests) >= 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await until(lambda: stub.decision_requests[-1].outcome == "detached")
        assert stub.reject_requests == []

        # An explicit withdraw afterwards withdraws the possibly recorded accept.
        await offer.withdraw()
        assert len(stub.reject_requests) == 1
        assert stub.reject_requests[0].status == 204
        await cancel(second_task)


async def test_peer_reject_maps_to_peer_rejected_error() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        offer, _connector, second, second_task = await _matched(stub)
        task = asyncio.create_task(offer.accept())
        await until(lambda: len(stub.accept_requests) >= 1)
        second_offer = await asyncio.wait_for(second_task, 3)
        await second.reject(second_offer, "no thanks", retry_after=3, reply={"why": "busy"})
        with pytest.raises(PeerRejectedError) as info:
            await asyncio.wait_for(task, 3)
    assert info.value.peer_message == "no thanks"
    assert info.value.peer_reply == {"why": "busy"}
    assert info.value.retry_after == 3
    assert info.value.retries == 0


async def test_abandon_records_loss_and_raises_offer_lost(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fake_decision(*args: Any, **kwargs: Any) -> _DecisionAbandon:
        return _DecisionAbandon(
            reason="HTTP 410 session-gone",
            status=410,
            error_code="session-gone",
            retry_after=2.0,
        )

    monkeypatch.setattr(core, "_run_decision", fake_decision)
    parsed = _plain_offer()
    connector = _FakeConnector("reader", "http://127.0.0.1:1")
    offer = Offer(parsed, connector=connector, received_at=asyncio.get_running_loop().time())
    with pytest.raises(OfferLostError) as info:
        await offer.accept()
    assert info.value.session_id == "sess-1"
    assert info.value.error_code == "session-gone"
    assert "HTTP 410 session-gone" in str(info.value)
    assert "call wait() again" in str(info.value)
    assert len(connector.losses) == 1
    assert connector.losses[0]["status"] == 410
    assert connector.losses[0]["retry_after"] == 2.0


@pytest.mark.parametrize(
    ("expires_in", "now", "expected"),
    [
        (5, 102.0, 3.0),
        (5, 200.0, 0.0),
        (0, 100.5, 0.5),
        (-3, 100.0, 1.0),
        (10_000, 100.0, float(core.DECISION_WINDOW_MAX)),
    ],
)
def test_remaining_is_clamped(expires_in: int, now: float, expected: float) -> None:
    parsed = _Offer(
        session="s",
        role="reader",
        peer_role="writer",
        accept_url="http://x/a",
        reject_url="http://x/r",
        expires_in=expires_in,
    )
    offer = Offer(parsed, connector=_FakeConnector("reader", "http://x"), received_at=100.0)
    assert offer.remaining(now) == pytest.approx(expected)
