# SPDX-License-Identifier: MIT
"""Tests for accept withdrawal and explicit cancellation.

A full-offer accept can be held for about one decision window plus the server
grace.  An explicit application cancel during that hold withdraws the accept with
a reject: the reject answers ``204``, the held accept answers ``withdrawn``, and
the counterpart gets ``rejected``.  Plain task cancellation only detaches the
decision.  The in-process :mod:`tests.connect_stub` implements both sides,
including the withdrawal rules.
"""

from __future__ import annotations

import asyncio
from functools import partial
from typing import Any

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

import zebrastream.io._core as core
from tests._common import cancel as cancel_task
from tests._common import until
from tests._staged_helpers import matched_pair
from tests.connect_stub import (
    DECISION_DROP_CONNECTION,
    ConnectStub,
)
from zebrastream.io._core import (
    Offer,
    _DecisionDone,
    _DecisionWithdrawn,
    _Offer,
    _parse_offer,
    _run_accepted_decision,
    _run_decision,
    open_writer,
)
from zebrastream.io._exceptions import WithdrawnError

pytestmark = pytest.mark.anyio

PATH = "/demo/stream"

_matched_pair = partial(matched_pair, path=PATH)


def _accepted_task(
    stub: ConnectStub,
    offer: _Offer,
    cancel_event: asyncio.Event,
) -> asyncio.Task[Any]:
    return asyncio.create_task(
        _run_accepted_decision(
            offer,
            received_at=asyncio.get_running_loop().time(),
            connect_api_url=stub.connect_api_url,
            body=None,
            cancel_event=cancel_event,
        )
    )


# ---------------------------------------------------------------------------
# Happy path: accept held, then an explicit cancel withdraws it
# ---------------------------------------------------------------------------


async def test_withdrawal_happy_path(monkeypatch: pytest.MonkeyPatch, fast_decision_repeats: None) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        first, second, raw_offer, second_task = await _matched_pair(stub)
        offer = _parse_offer(raw_offer, first.role)
        cancel = asyncio.Event()
        task = _accepted_task(stub, offer, cancel)

        await until(lambda: len(stub.accept_requests) >= 1)
        assert not task.done(), "the accept is held until the counterpart decides"

        cancel.set()
        result = await asyncio.wait_for(task, 3)

        # The counterpart was told: its still-open wait already carried the
        # offer, so its first decision is answered with the stored rejection.
        second_offer = await asyncio.wait_for(second_task, 3)
        rejected = await second.accept(second_offer)

    assert isinstance(result, _DecisionWithdrawn)
    assert result.session == offer.session
    # The reject answered 204 and the held accept answered withdrawn.
    assert stub.reject_requests
    assert stub.reject_requests[0].status == 204
    accept_records = [record for record in stub.decision_requests if record.kind == "accept"]
    assert accept_records and accept_records[0].outcome == "withdrawn"
    # The accept was never repeated after the withdrawal.
    own_accepts = [record for record in stub.accept_requests if record.role == offer.role]
    assert len(own_accepts) == 1
    assert second.last_accept_status == 404
    assert rejected["type"].endswith("rejected")
    assert rejected["message"] == core.WITHDRAWAL_MESSAGE
    assert rejected["peer"]["role"] == "reader"


async def test_old_accept_repeat_after_withdrawal_is_already_decided(
    monkeypatch: pytest.MonkeyPatch,
    fast_decision_repeats: None,
) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        first, second, raw_offer, second_task = await _matched_pair(stub)
        offer = _parse_offer(raw_offer, first.role)
        cancel = asyncio.Event()
        task = _accepted_task(stub, offer, cancel)
        await until(lambda: len(stub.accept_requests) >= 1)

        cancel.set()
        result = await asyncio.wait_for(task, 3)
        assert isinstance(result, _DecisionWithdrawn)

        # Repeating the old accept is a different decision after the withdrawal.
        repeat = await _run_decision(
            offer,
            "accept",
            received_at=asyncio.get_running_loop().time(),
            connect_api_url=stub.connect_api_url,
            body=None,
        )
        assert getattr(repeat, "error_code", None) == "already-decided"
        await cancel_task(second_task)

    assert stub.reject_requests[0].status == 204


# ---------------------------------------------------------------------------
# Dispatch wins the race: the outcome stands and the reject says already-decided
# ---------------------------------------------------------------------------


async def test_withdrawal_racing_dispatch_keeps_the_outcome() -> None:
    release_accept = asyncio.Event()
    accept_seen = asyncio.Event()
    reject_seen = asyncio.Event()

    async def handler(request: web.Request) -> web.Response:
        if request.path.endswith(":accept"):
            accept_seen.set()
            await release_accept.wait()
            payload = {
                "status": 200,
                "state": "dispatched",
                "session": "race-session",
                "role": "reader",
                "peer": {"role": "writer", "params": {}, "reply": {}},
            }
            return web.json_response(payload)
        reject_seen.set()
        problem = {
            "type": "urn:zebrastream:problem:already-decided",
            "title": "Conflict",
            "status": 409,
            "detail": "The recorded decision stands",
        }
        return web.json_response(problem, status=409, content_type="application/problem+json")

    app = web.Application()
    app.router.add_route("PUT", "/{tail:.*}", handler)
    server = TestServer(app)
    await server.start_server()
    try:
        origin = f"{server.scheme}://{server.host}:{server.port}"
        offer = _Offer(
            session="race-session",
            role="reader",
            peer_role="writer",
            accept_url=f"{origin}/decision:accept?access_token=opaque",
            reject_url=f"{origin}/decision:reject?access_token=opaque",
            expires_in=5,
        )
        cancel = asyncio.Event()
        task = asyncio.create_task(
            _run_accepted_decision(
                offer,
                received_at=asyncio.get_running_loop().time(),
                connect_api_url=origin,
                body=None,
                cancel_event=cancel,
            )
        )

        await asyncio.wait_for(accept_seen.wait(), 3)
        cancel.set()
        # Let the reject reach the server (and answer already-decided) before
        # the accept yields the dispatched outcome.
        await asyncio.wait_for(reject_seen.wait(), 3)
        release_accept.set()

        result = await asyncio.wait_for(task, 3)
    finally:
        await server.close()

    assert isinstance(result, _DecisionDone)
    assert result.outcome is not None
    assert result.outcome.session == "race-session"


# ---------------------------------------------------------------------------
# A counterpart's withdrawal answers our first decision with `rejected`
# ---------------------------------------------------------------------------


async def test_rejected_is_the_answer_to_a_first_decision() -> None:
    async def handler(request: web.Request) -> web.Response:
        problem = {
            "type": "urn:zebrastream:problem:rejected",
            "title": "Not Found",
            "status": 404,
            "detail": "The other peer rejected the connection",
            "message": "changed my mind",
            "peer": {"role": "writer", "params": {}, "reply": {"k": "v"}},
        }
        return web.json_response(problem, status=404, content_type="application/problem+json")

    app = web.Application()
    app.router.add_route("PUT", "/{tail:.*}", handler)
    server = TestServer(app)
    await server.start_server()
    try:
        origin = f"{server.scheme}://{server.host}:{server.port}"
        offer = _Offer(
            session="first-decision",
            role="reader",
            peer_role="writer",
            accept_url=f"{origin}/decision:accept?access_token=opaque",
            reject_url=f"{origin}/decision:reject?access_token=opaque",
            expires_in=5,
        )
        result = await _run_decision(
            offer,
            "accept",
            received_at=asyncio.get_running_loop().time(),
            connect_api_url=origin,
            body=None,
        )
    finally:
        await server.close()

    assert getattr(result, "problem", None) is not None
    problem = result.problem
    assert problem.type == "rejected"
    assert problem.peer_message == "changed my mind"
    assert problem.peer_reply == {"k": "v"}


# ---------------------------------------------------------------------------
# A liveness-only offer cannot be withdrawn
# ---------------------------------------------------------------------------


async def test_liveness_only_offer_is_not_withdrawable(
    monkeypatch: pytest.MonkeyPatch,
    fast_decision_repeats: None,
) -> None:
    async with ConnectStub(accept_window=1.0, accept_grace=1.0) as stub:
        first = stub.peer("reader", PATH, confirm="auto")
        first_task = asyncio.create_task(first.wait())
        await until(lambda: len(stub.wait_requests) >= 1)
        await asyncio.sleep(1.05)  # the auto peer is stale at match time
        second = stub.peer("writer", PATH)
        second_task = asyncio.create_task(second.wait())
        raw_offer = await asyncio.wait_for(first_task, 3)

        offer = _parse_offer(raw_offer, first.role)
        assert offer.reject_url is None
        cancel = asyncio.Event()
        task = _accepted_task(stub, offer, cancel)

        await until(lambda: len(stub.accept_requests) >= 1)
        cancel.set()
        result = await asyncio.wait_for(task, 3)

        assert isinstance(result, _DecisionWithdrawn)
        assert stub.reject_requests == []
        # The explicit cancel detached the held liveness accept.
        await until(lambda: stub.accept_requests[0].outcome == "detached")
        await cancel_task(second_task)


async def test_dropped_reject_is_repeated_and_accept_is_not(
    monkeypatch: pytest.MonkeyPatch,
    fast_decision_repeats: None,
) -> None:
    """A dropped rejection is repeated; the accept itself is never resent."""
    async with ConnectStub(accept_window=5.0) as stub:
        first, second, raw_offer, second_task = await _matched_pair(stub)
        offer = _parse_offer(raw_offer, first.role)
        cancel = asyncio.Event()
        task = _accepted_task(stub, offer, cancel)
        await until(lambda: len(stub.accept_requests) >= 1)

        # The first reject request drops before it is processed; the identical
        # reject is repeated and then answers 204.
        stub.queue_accept_action(DECISION_DROP_CONNECTION)
        cancel.set()
        result = await asyncio.wait_for(task, 3)

    assert isinstance(result, _DecisionWithdrawn)
    assert len(stub.accept_requests) == 1
    reject_requests = [record for record in stub.decision_requests if record.kind == "reject"]
    assert len(reject_requests) >= 2
    assert stub.reject_requests[-1].status == 204
    assert reject_requests[0].fault == DECISION_DROP_CONNECTION


def _open_writer_task(
    stub: ConnectStub,
    offers: list[Offer | None] | None = None,
) -> asyncio.Task[None]:
    """Open a writer through ``open_writer`` (accept every offer) in a task."""

    async def run() -> None:
        async with open_writer(
            PATH,
            access_token=stub.api_key,
            connect_timeout=5,
            connect_api_url=stub.connect_api_url,
            keepalive_interval=0,
            _offer_sink=None if offers is None else offers.append,
        ):
            pass

    return asyncio.create_task(run())


async def test_cancelling_open_only_detaches(
    monkeypatch: pytest.MonkeyPatch,
    fast_decision_repeats: None,
) -> None:
    """Plain task cancellation of ``open_writer`` (held accept) must not send a reject."""
    async with ConnectStub(accept_window=5.0) as stub:
        start_task = _open_writer_task(stub)
        await until(lambda: len(stub.wait_requests) >= 1)
        peer = stub.peer("reader", PATH)
        peer_task = asyncio.create_task(peer.wait())
        await until(lambda: len(stub.accept_requests) >= 1)

        start_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await start_task

        await until(lambda: stub.accept_requests[0].outcome == "detached")
        assert stub.reject_requests == []
        assert len(stub.accept_requests) == 1
        await cancel_task(peer_task)


# ---------------------------------------------------------------------------
# Explicit-cancel mapping: withdrawing the offer open_writer holds (the sync
# wrapper's abort path via ``_offer_sink``) withdraws the held accept
# ---------------------------------------------------------------------------


async def test_writer_abort_during_open_withdraws_the_accept(
    monkeypatch: pytest.MonkeyPatch,
    fast_decision_repeats: None,
) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        offers: list[Offer | None] = []
        start_task = _open_writer_task(stub, offers)
        await until(lambda: len(stub.wait_requests) >= 1)
        peer = stub.peer("reader", PATH)
        peer_task = asyncio.create_task(peer.wait())
        await until(lambda: len(stub.accept_requests) >= 1)

        offer = offers[-1]
        assert offer is not None, "the held offer is handed to the sink before the accept"
        await offer.withdraw()
        with pytest.raises(WithdrawnError):
            await asyncio.wait_for(start_task, 3)

    await cancel_task(peer_task)

    assert len(stub.accept_requests) == 1
    assert stub.reject_requests and stub.reject_requests[-1].status == 204
    accept_records = [record for record in stub.decision_requests if record.kind == "accept"]
    assert accept_records and accept_records[0].outcome == "withdrawn"
