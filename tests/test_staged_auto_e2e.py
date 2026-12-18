# SPDX-License-Identifier: MIT
"""Staged Connect API end to end: ``confirm=auto`` with two real clients.

Writer and reader run concurrently as tasks against a single in-process
:class:`ConnectStub`; nothing is faked on the client side.  The three
``confirm=auto`` server answers are covered:

* a dispatched outcome straight on the wait (both peers fresh),
* a full offer on the wait (the stub's fresh auto peer always has consent
  implied, so that test adds a narrow server-side hook that answers the auto
  wait with a full offer -- a conforming server may do so),
* a liveness-only offer when the auto wait is stale at match time.

The remaining tests cover auto vs manual arrival orders, validation before any
request, an abandoned decision re-waiting, and a peer vetoing the transfer.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from functools import partial
from typing import Any

import pytest

from tests._common import cleanup as _cleanup
from tests._common import spawn as _spawn
from tests._common import until
from tests._raw_connect import mode_for_role, role_for_mode
from tests._raw_connect import other_role as other_role_of
from tests._staged_helpers import make_connector, staged_peer
from tests.connect_stub import ConnectStub
from zebrastream.io import _core
from zebrastream.io._core import Accept, AsyncReader, AsyncWriter, Offer, Outcome
from zebrastream.io._exceptions import PeerDeclinedTransferError

pytestmark = [pytest.mark.anyio, pytest.mark.usefixtures("fast_timing")]

PATH = "/e2e/auto"
TIMEOUT = 15.0
#: Short freshness window so an auto wait can be aged stale quickly (the stub
#: still advertises a one-second minimum decision window).
ACCEPT_WINDOW = 0.2
STALE_SLEEP = 0.35

_staged_peer = partial(staged_peer, stream_path=PATH)


# ---------------------------------------------------------------------------
# 1. Outcome on the wait (both peers fresh)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("first_role", ["reader", "writer"])
async def test_auto_both_fresh_outcome_on_wait_then_data(first_role: str) -> None:
    payload = b"auto-to-auto payload\n" * 20
    async with ConnectStub(accept_window=5.0) as stub:
        expected_api_url = stub.connect_api_url

        async def auto_reader() -> tuple[Outcome, bytes]:
            outcome = await make_connector(PATH, "read", stub=stub, params={"who": "reader"}).wait(auto_confirm=True)
            assert isinstance(outcome, Outcome)
            async with AsyncReader.open(outcome) as r:
                return outcome, await r.read_all()

        async def auto_writer() -> Outcome:
            outcome = await make_connector(PATH, "write", stub=stub, params={"who": "writer"}).wait(auto_confirm=True)
            assert isinstance(outcome, Outcome)
            async with AsyncWriter.open(outcome) as w:
                await w.write(payload)
            return outcome

        factories: dict[str, Callable[[], Awaitable[Any]]] = {
            "reader": auto_reader,
            "writer": auto_writer,
        }
        other = "writer" if first_role == "reader" else "reader"
        first = _spawn(factories[first_role]())
        await until(lambda: len(stub.wait_requests) >= 1, timeout=5)
        second = _spawn(factories[other]())
        tasks: dict[str, asyncio.Task[Any]] = {first_role: first, other: second}
        try:
            out_r, data = await tasks["reader"]
            out_w = await tasks["writer"]
        finally:
            await _cleanup(first, second)

    # Every consent was implied and fresh: no decision request at all.
    assert stub.decision_request_count == 0
    assert stub.decision_requests == []
    assert [record.confirm for record in stub.wait_requests] == ["auto", "auto"]
    assert out_r.role == "reader" and out_w.role == "writer"
    assert out_r.stream_path == PATH and out_w.stream_path == PATH
    assert out_r.session == out_w.session
    assert out_r.peer_params == {"who": "writer"}
    assert out_w.peer_params == {"who": "reader"}
    assert out_r.peer_reply == {} and out_w.peer_reply == {}
    assert out_r.transfer is not None and out_w.transfer is not None
    assert out_r.remaining() > 0 and out_w.remaining() > 0
    assert out_r.connect_api_url == expected_api_url
    assert data == payload


# ---------------------------------------------------------------------------
# Auto waiter vs manual peer, either arrival order
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("auto_role", ["reader", "writer"])
@pytest.mark.parametrize("auto_first", [True, False], ids=["auto-first", "manual-first"])
async def test_auto_waiter_with_manual_peer_either_arrival_order(auto_role: str, auto_first: bool) -> None:
    payload = b"auto-with-manual payload\n" * 20
    async with ConnectStub(accept_window=5.0) as stub:
        auto_params = {"who": "auto"}
        manual_params = {"who": "manual"}
        manual_reply = {"from": "manual"}
        manual_role = other_role_of(auto_role)

        async def auto_side() -> tuple[Outcome, bytes | None]:
            outcome = await make_connector(PATH, mode_for_role(auto_role), stub=stub, params=auto_params).wait(
                auto_confirm=True
            )
            assert isinstance(outcome, Outcome)
            if auto_role == "writer":
                async with AsyncWriter.open(outcome) as w:
                    await w.write(payload)
                return outcome, None
            async with AsyncReader.open(outcome) as r:
                return outcome, await r.read_all()

        def manual_side() -> Awaitable[tuple[Outcome, bytes | None]]:
            return _staged_peer(
                stub,
                mode_for_role(manual_role),
                params=manual_params,
                reply=manual_reply,
                payload=payload,
            )

        factories: dict[str, Callable[[], Awaitable[Any]]] = {"auto": auto_side, "manual": manual_side}
        order = ["auto", "manual"] if auto_first else ["manual", "auto"]
        first = _spawn(factories[order[0]]())
        await until(lambda: len(stub.wait_requests) >= 1, timeout=5)
        second = _spawn(factories[order[1]]())
        tasks: dict[str, asyncio.Task[Any]] = {order[0]: first, order[1]: second}
        try:
            auto_outcome, auto_data = await tasks["auto"]
            manual_outcome, manual_data = await tasks["manual"]
        finally:
            await _cleanup(first, second)

    auto_decisions = [r for r in stub.decision_requests if r.role == auto_role]
    assert auto_decisions == []
    assert {record.confirm for record in stub.wait_requests} == {"auto", "manual"}
    assert auto_outcome.role == auto_role
    assert auto_outcome.stream_path == PATH
    assert auto_outcome.peer_params == manual_params
    assert auto_outcome.peer_reply == manual_reply
    assert auto_outcome.transfer is not None
    assert auto_outcome.remaining() > 0
    assert manual_outcome.role == manual_role
    assert manual_outcome.peer_params == auto_params
    assert manual_outcome.peer_reply == {}
    assert manual_outcome.transfer is not None
    assert manual_outcome.session == auto_outcome.session
    if auto_role == "reader":
        assert auto_data == payload
        assert manual_data is None
    else:
        assert auto_data is None
        assert manual_data == payload


# ---------------------------------------------------------------------------
# 2. Full offer on an auto wait
# ---------------------------------------------------------------------------


def _offer_full_to_auto(stub: ConnectStub, monkeypatch: pytest.MonkeyPatch) -> None:
    """Make the stub answer an auto wait with a full offer.

    The stub's fresh auto waiter always has consent implied, so it receives the
    dispatched outcome on its wait; an auto turn that is not stale therefore
    never yields a full offer.  A non-conforming server may still answer an
    auto wait with a full offer (a conforming server answers a fresh auto peer
    with the outcome and a stale one with a liveness-only offer), so this hook
    swaps only the auto turn for a full offer; the rest of the negotiation,
    the decision handling and the data relay stay the stub's own.
    """
    original = stub._take_turn

    def take_turn(session: Any, role: str) -> None:
        waiter = session.peers[role]
        if waiter.confirm == "auto":
            if waiter.future.done():
                stub._expire_session(session)
                return
            session.peer_states[role] = "offered"
            session.offer_kinds[role] = "full"
            stub.issue_offer(session, role, liveness=False)
            stub._arm_decision_deadline(session, role)
            return
        original(session, role)

    monkeypatch.setattr(stub, "_take_turn", take_turn)


@pytest.mark.parametrize("auto_role", ["reader", "writer"])
async def test_auto_wait_full_offer_bare_accept_and_data(auto_role: str, monkeypatch: pytest.MonkeyPatch) -> None:
    payload = b"auto-full-offer payload\n" * 20
    async with ConnectStub(accept_window=5.0) as stub:
        _offer_full_to_auto(stub, monkeypatch)
        auto_params = {"who": "auto"}
        manual_params = {"who": "manual"}
        manual_reply = {"from": "manual"}
        manual_role = other_role_of(auto_role)
        seen: dict[str, Any] = {}

        async def auto_side() -> tuple[Outcome, bytes | None]:
            outcome = await make_connector(PATH, mode_for_role(auto_role), stub=stub, params=auto_params).wait(
                auto_confirm=True
            )
            assert isinstance(outcome, Offer)
            seen["offer"] = outcome
            assert outcome.liveness_only is False
            assert outcome._offer.reject_url is not None
            assert outcome.peer_params == manual_params
            # A bare accept (no reply, no transfer argument) is enough.
            accepted = await outcome.accept()
            if auto_role == "writer":
                async with AsyncWriter.open(accepted) as w:
                    await w.write(payload)
                return accepted, None
            async with AsyncReader.open(accepted) as r:
                return accepted, await r.read_all()

        async def manual_side() -> tuple[Outcome, bytes | None]:
            return await _staged_peer(
                stub,
                mode_for_role(manual_role),
                params=manual_params,
                reply=manual_reply,
                payload=payload,
            )

        t_auto = _spawn(auto_side())
        await until(lambda: len(stub.wait_requests) >= 1, timeout=5)
        t_manual = _spawn(manual_side())
        try:
            auto_outcome, auto_data = await t_auto
            manual_outcome, manual_data = await t_manual
        finally:
            await _cleanup(t_auto, t_manual)

        assert seen["offer"].session == auto_outcome.session
        assert auto_outcome.role == auto_role
        assert auto_outcome.stream_path == PATH
        assert auto_outcome.peer_params == manual_params
        assert auto_outcome.peer_reply == manual_reply
        assert auto_outcome.transfer is not None
        assert auto_outcome.remaining() > 0
        assert manual_outcome.peer_params == auto_params
        assert manual_outcome.peer_reply == {}
        if auto_role == "reader":
            assert auto_data == payload
            assert manual_data is None
        else:
            assert auto_data is None
            assert manual_data == payload
        auto_accepts = [r for r in stub.decision_requests if r.role == auto_role]
        assert len(auto_accepts) == 1
        assert auto_accepts[0].kind == "accept"
        assert auto_accepts[0].body == b""
        assert auto_accepts[0].content_type is None
        assert stub.reject_requests == []
        assert stub.wait_requests[0].confirm == "auto"


# ---------------------------------------------------------------------------
# 3. Liveness-only offer on an auto wait (stale auto waiter)
# ---------------------------------------------------------------------------


async def test_auto_wait_liveness_only_offer_bare_accept_and_data() -> None:
    payload = b"auto-liveness payload\n" * 20
    async with ConnectStub(accept_window=ACCEPT_WINDOW, keepalive_min=0.05) as stub:
        auto_task = _spawn(
            make_connector(PATH, "read", stub=stub, params={"who": "auto"}, keepalive_interval=30).wait(
                auto_confirm=True
            )
        )
        await until(lambda: len(stub.wait_requests) >= 1, timeout=5)
        await asyncio.sleep(STALE_SLEEP)  # age the auto wait past the freshness window
        manual_task = _spawn(
            _staged_peer(
                stub,
                "write",
                params={"who": "manual"},
                reply={"from": "manual"},
                payload=payload,
            )
        )
        try:
            answer = await auto_task
            assert isinstance(answer, Offer)
            assert answer.liveness_only is True
            assert answer._offer.reject_url is None
            assert answer.role == "reader"
            assert answer.peer_role == "writer"
            assert answer.peer_params == {"who": "manual"}
            outcome = await answer.accept()
            manual_outcome, _ = await manual_task
        finally:
            await _cleanup(auto_task, manual_task)
        async with AsyncReader.open(outcome) as r:
            data = await r.read_all()

    reader_decisions = [r for r in stub.decision_requests if r.role == "reader"]
    assert len(reader_decisions) == 1
    assert reader_decisions[0].kind == "accept"
    assert reader_decisions[0].body == b""
    assert reader_decisions[0].content_type is None
    assert "authorization" not in reader_decisions[0].headers
    assert stub.reject_requests == []
    assert stub.wait_requests[0].confirm == "auto"
    assert outcome.session == answer.session
    assert outcome.transfer is not None
    assert outcome.peer_params == {"who": "manual"}
    assert outcome.peer_reply == {"from": "manual"}
    assert manual_outcome.peer_reply == {}
    assert data == payload


async def test_auto_wait_liveness_only_both_auto_peers_complete() -> None:
    payload = b"liveness-both-auto\n" * 20
    async with ConnectStub(accept_window=ACCEPT_WINDOW, keepalive_min=0.05) as stub:
        reader_conn = make_connector(PATH, "read", stub=stub, params={"who": "reader"}, keepalive_interval=30)
        reader_task = _spawn(reader_conn.wait(auto_confirm=True))
        await until(lambda: len(stub.wait_requests) >= 1, timeout=5)
        await asyncio.sleep(STALE_SLEEP)  # the reader's auto wait is now stale
        writer_conn = make_connector(PATH, "write", stub=stub, params={"who": "writer"})
        writer_task = _spawn(writer_conn.wait(auto_confirm=True))
        try:
            answer = await reader_task
            assert isinstance(answer, Offer)
            assert answer.liveness_only is True
            assert answer.peer_params == {"who": "writer"}
            # T2's wait stays silent until the liveness accept is recorded.
            await asyncio.sleep(0.05)
            assert not writer_task.done()
            reader_outcome = await answer.accept()
            writer_outcome = await writer_task
        finally:
            await _cleanup(reader_task, writer_task)

        async def send() -> None:
            async with AsyncWriter.open(writer_outcome) as w:
                await w.write(payload)

        async def receive() -> bytes:
            async with AsyncReader.open(reader_outcome) as r:
                return await r.read_all()

        _, data = await asyncio.wait_for(asyncio.gather(send(), receive()), TIMEOUT)

    # The fresh auto peer is implied: it receives the outcome on its wait.
    assert isinstance(writer_outcome, Outcome)
    assert writer_outcome.role == "writer"
    assert writer_outcome.peer_params == {"who": "reader"}
    assert writer_outcome.transfer is not None
    assert reader_outcome.role == "reader"
    assert reader_outcome.peer_params == {"who": "writer"}
    assert reader_outcome.transfer is not None
    assert reader_outcome.session == writer_outcome.session
    # Only the stale liveness accept was sent; the implied writer sent nothing.
    assert stub.decision_requests
    assert all(record.role == "reader" for record in stub.decision_requests)
    reader_decisions = [r for r in stub.decision_requests if r.role == "reader"]
    assert len(reader_decisions) == 1
    assert reader_decisions[0].body == b""
    assert stub.reject_requests == []
    assert data == payload


# ---------------------------------------------------------------------------
# auto_confirm validation: TypeError / ValueError before any network use
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "auto_confirm", ["bogus", "AUTO", "", 1, None], ids=["unknown", "upper", "empty", "int", "none"]
)
async def test_non_bool_auto_confirm_on_wait_is_type_error_without_request(auto_confirm: Any) -> None:
    async with ConnectStub() as stub:
        conn = make_connector(PATH, "read", stub=stub)
        with pytest.raises(TypeError, match="auto_confirm"):
            await conn.wait(auto_confirm=auto_confirm)  # type: ignore[arg-type]
        assert stub.wait_requests == []
        assert stub.decision_request_count == 0
        assert conn._waiting is False
        assert conn._deadline is None


@pytest.mark.parametrize("entry", ["reader", "writer"])
async def test_non_bool_auto_confirm_on_shortcut_is_type_error_without_request(entry: str) -> None:
    async with ConnectStub() as stub:
        opener = _core.open_reader if entry == "reader" else _core.open_writer
        with pytest.raises(TypeError, match="auto_confirm"):
            async with opener(
                PATH,
                auto_confirm="bogus",  # type: ignore[arg-type]
                access_token=stub.bearer_token,
                connect_timeout=10,
                connect_api_url=stub.connect_api_url,
            ):
                pass
        assert stub.wait_requests == []
        assert stub.decision_request_count == 0


@pytest.mark.parametrize("entry", ["reader", "writer"])
async def test_auto_with_decide_is_value_error_without_request(entry: str) -> None:
    async with ConnectStub() as stub:
        opener = _core.open_reader if entry == "reader" else _core.open_writer
        with pytest.raises(ValueError, match="a decision needs auto_confirm=False"):
            async with opener(
                PATH,
                auto_confirm=True,
                decide=lambda _offer: Accept(),
                access_token=stub.bearer_token,
                connect_timeout=10,
                connect_api_url=stub.connect_api_url,
            ):
                pass
        assert stub.wait_requests == []
        assert stub.decision_request_count == 0


# ---------------------------------------------------------------------------
# Abandoned decision on an auto wait: the shortcut waits again
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("shortcut_mode", ["read", "write"])
async def test_auto_abandoned_decision_rewaits_on_auto_wait(shortcut_mode: str) -> None:
    payload = b"after-abandon payload\n" * 20
    auto_role = role_for_mode(shortcut_mode)
    other_role = other_role_of(auto_role)
    async with ConnectStub(accept_window=0.5, keepalive_min=0.05) as stub:
        opener = _core.open_reader if shortcut_mode == "read" else _core.open_writer

        async def auto_shortcut() -> None:
            async with opener(
                PATH,
                auto_confirm=True,
                access_token=stub.bearer_token,
                connect_timeout=10,
                connect_api_url=stub.connect_api_url,
                keepalive_interval=30,
                params={"who": "auto"},
            ) as data:
                if shortcut_mode == "write":
                    await data.write(payload)
                    return
                assert await data.read_all() == payload

        auto_task = _spawn(auto_shortcut())
        await until(lambda: len(stub.wait_requests) >= 1, timeout=5)
        await asyncio.sleep(0.6)  # the auto wait is stale at match time

        # A real manual peer arrives, receives the full offer, and never decides.
        staller = make_connector(
            PATH, mode_for_role(other_role), stub=stub, params={"who": "staller"}, keepalive_interval=30
        )
        staller_task = _spawn(staller.wait())
        try:
            staller_offer = await staller_task
            assert isinstance(staller_offer, Offer)
            assert staller_offer.peer_role == auto_role
            assert staller_offer.peer_params == {"who": "auto"}
            first_session = staller_offer.session

            # The decision deadline expires; the auto side's held accept loses
            # the session (peer-timeout) and the shortcut waits again with auto.
            await until(lambda: len(stub.wait_requests) >= 3, timeout=5.0)
            assert stub.wait_requests[2].confirm == "auto"

            fresh_task = _spawn(
                _staged_peer(
                    stub,
                    mode_for_role(other_role),
                    params={"who": "fresh"},
                    reply={"from": "fresh"},
                    payload=payload,
                )
            )
            try:
                await auto_task
                fresh_outcome, fresh_data = await fresh_task
            finally:
                await _cleanup(fresh_task)
        finally:
            await _cleanup(auto_task, staller_task)

    assert fresh_outcome.session != first_session
    assert fresh_data == (payload if other_role == "reader" else None)
    # The abandoned first turn was the liveness bare accept, answered
    # peer-timeout by the stub; no reject was ever sent.
    auto_decisions = [r for r in stub.decision_requests if r.role == auto_role]
    assert len(auto_decisions) >= 1
    first_auto = auto_decisions[0]
    assert first_auto.kind == "accept"
    assert first_auto.body == b""
    assert first_auto.session == first_session
    assert first_auto.outcome == "peer-timeout"
    assert stub.reject_requests == []


# ---------------------------------------------------------------------------
# Peer vetoes the transfer
# ---------------------------------------------------------------------------


async def test_auto_wait_veto_returns_outcome_without_transfer() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        expected_api_url = stub.connect_api_url
        auto_task = _spawn(make_connector(PATH, "read", stub=stub, params={"who": "auto"}).wait(auto_confirm=True))
        await until(lambda: len(stub.wait_requests) >= 1, timeout=5)
        manual_task = _spawn(
            _staged_peer(stub, "write", params={"who": "manual"}, reply={"veto": "yes"}, transfer=False)
        )
        try:
            outcome = await auto_task
            manual_outcome, manual_data = await manual_task
        finally:
            await _cleanup(auto_task, manual_task)

    assert isinstance(outcome, Outcome)
    assert outcome.transfer is None
    assert outcome.remaining() == 0.0
    assert outcome.role == "reader"
    assert outcome.stream_path == PATH
    assert outcome.peer_params == {"who": "manual"}
    assert outcome.peer_reply == {"veto": "yes"}
    assert outcome.connect_api_url == expected_api_url
    assert manual_outcome.transfer is None
    assert manual_data is None
    assert manual_outcome.peer_reply == {}
    assert [r for r in stub.decision_requests if r.role == "reader"] == []


@pytest.mark.parametrize("shortcut_mode", ["read", "write"])
async def test_auto_shortcut_raises_when_peer_vetoes_transfer(shortcut_mode: str) -> None:
    auto_role = role_for_mode(shortcut_mode)
    other_role = other_role_of(auto_role)
    async with ConnectStub(accept_window=5.0) as stub:
        opener = _core.open_reader if shortcut_mode == "read" else _core.open_writer

        async def shortcut() -> None:
            async with opener(
                PATH,
                auto_confirm=True,
                access_token=stub.bearer_token,
                connect_timeout=10,
                connect_api_url=stub.connect_api_url,
                params={"who": "auto"},
            ):
                pytest.fail("no data phase expected")

        t_auto = _spawn(shortcut())
        await until(lambda: len(stub.wait_requests) >= 1, timeout=5)
        t_manual = _spawn(
            _staged_peer(
                stub,
                mode_for_role(other_role),
                params={"who": "manual"},
                reply={"from": "manual"},
                transfer=False,
            )
        )
        try:
            with pytest.raises(PeerDeclinedTransferError) as info:
                await t_auto
            manual_outcome, manual_data = await t_manual
        finally:
            await _cleanup(t_auto, t_manual)

    assert info.value.session_id == manual_outcome.session
    assert info.value.peer_params == {"who": "manual"}
    assert info.value.peer_reply == {"from": "manual"}
    assert manual_outcome.transfer is None
    assert manual_data is None
    assert manual_outcome.peer_params == {"who": "auto"}
    assert manual_outcome.peer_reply == {}
    assert [r for r in stub.decision_requests if r.role == auto_role] == []
    assert stub.reject_requests == []
