# SPDX-License-Identifier: MIT
"""End-to-end Connect handshake tests.

These drive the staged ``Connector`` / ``Offer`` API against the real in-process
:mod:`tests.connect_stub` (and, for the fault shapes the stub cannot inject,
a tiny raw aiohttp server).  They cover both roles and both arrival orders, the
transfer veto, rejection on both the held accept and the wait path,
auto-confirm (outcome on the wait and a stale liveness-only offer), decision
abandonment with a fresh wait, the connect-timeout/cancellation boundaries,
``params`` propagation and secret hygiene.

Timing-sensitive tests use whole-second decision windows and a non-zero grace,
because the stub advertises ``expires_in = max(1, ceil(accept_window))``.
"""

from __future__ import annotations

import asyncio
import json
import logging
import traceback
from collections.abc import Mapping
from typing import Any

import pytest
from aiohttp import web

from tests._common import cancel, until
from tests._raw_connect import (
    freeze_retries,
    json_response,
    mode_for_role,
    offer_payload,
    other_role,
    outcome_payload,
    problem_response,
    raw_api,
)
from tests.connect_stub import ConnectStub
from zebrastream.io import _core as core
from zebrastream.io._core import Connector, ConnectSession, Outcome
from zebrastream.io._exceptions import (
    ConnectionFailedError,
    ConnectionTimeoutError,
    OfferLostError,
    PeerDeclinedTransferError,
    PeerRejectedError,
)

pytestmark = pytest.mark.anyio

PATH = "demo/stream"
STREAM_PATH = f"/{PATH}"
API_KEY = "stub-api-key"
DECISION_SECRET = "DECISIONtoken9876543210"
ANSI_LEAK = "\x1b[31mPROXY-BODY-LEAK\x1b[0m"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


async def _handshake(
    stream_path: str,
    mode: str,
    access_token: str | None = None,
    connect_timeout: float | None = None,
    connect_api_url: str | None = None,
    *,
    keepalive_interval: int | None = 0,
    params: Mapping[str, str] | None = None,
    auto_confirm: bool = False,
    losses: list[OfferLostError] | None = None,
) -> ConnectSession:
    """Staged handshake: wait, accept, re-wait on a lost offer (the old ``_connect`` loop).

    ``auto_confirm=True`` uses ``Connector.wait(auto_confirm=True)``: an outcome on
    the wait is returned as is, a (liveness-only) offer gets a bare accept.
    ``losses`` collects every abandoned offer.
    """
    connector = Connector(
        stream_path,
        mode,  # type: ignore[arg-type]
        access_token=access_token,
        connect_timeout=connect_timeout,  # type: ignore[arg-type]
        connect_api_url=connect_api_url,
        keepalive_interval=keepalive_interval,
        params=params,
    )
    while True:
        if auto_confirm:
            answer = await connector.wait(auto_confirm=True)
            if isinstance(answer, Outcome):
                outcome = answer
            else:
                offer = answer
                try:
                    async with offer:
                        outcome = await offer.accept()
                except OfferLostError as exc:
                    if losses is not None:
                        losses.append(exc)
                    continue
        else:
            offer = await connector.wait()
            try:
                async with offer:
                    outcome = await offer.accept()
            except OfferLostError as exc:
                if losses is not None:
                    losses.append(exc)
                continue
        if outcome.transfer is None:
            raise PeerDeclinedTransferError(
                session_id=outcome.session,
                peer_params=dict(outcome.peer_params),
                peer_reply=dict(outcome.peer_reply),
                stream_path=stream_path,
                connect_api_url=outcome.connect_api_url,
            )
        return outcome.transfer


def _connect_task(
    stub: ConnectStub,
    role: str = "reader",
    *,
    keepalive_interval: int | None = 0,
    **kwargs: Any,
) -> asyncio.Task[Any]:
    return asyncio.create_task(
        _handshake(
            STREAM_PATH,
            mode_for_role(role),
            API_KEY,
            connect_api_url=stub.connect_api_url,
            keepalive_interval=keepalive_interval,
            **kwargs,
        )
    )


def _assert_no_secret(secret: str, *chunks: str) -> None:
    for chunk in chunks:
        assert secret not in chunk, "a bearer secret leaked"


# ---------------------------------------------------------------------------
# Happy paths: both roles, both arrival orders
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("client_role", ["reader", "writer"])
@pytest.mark.parametrize("client_first", [True, False])
async def test_both_roles_and_arrival_orders(
    client_role: str,
    client_first: bool,
) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        peer = stub.peer(
            other_role(client_role),
            PATH,
            keepalive=0,
            confirm="manual",
            params={"proto": "job/2"},
        )
        if client_first:
            client = _connect_task(
                stub,
                client_role,
                connect_timeout=5,
                params={"proto": "job/1"},
            )
            await until(lambda: len(stub.wait_requests) >= 1)
            peer_task = asyncio.create_task(peer.wait())
            peer_offer = await asyncio.wait_for(peer_task, 3)
            peer_accept = asyncio.create_task(peer.accept(peer_offer, reply={"from": other_role(client_role)}))
            session = await asyncio.wait_for(client, 3)
            await asyncio.wait_for(peer_accept, 3)
        else:
            peer_task = asyncio.create_task(peer.wait())
            await until(lambda: len(stub.wait_requests) >= 1)
            client = _connect_task(
                stub,
                client_role,
                connect_timeout=5,
                params={"proto": "job/1"},
            )
            peer_offer = await asyncio.wait_for(peer_task, 3)
            peer_accept = asyncio.create_task(peer.accept(peer_offer, reply={"from": other_role(client_role)}))
            session = await asyncio.wait_for(client, 3)
            await asyncio.wait_for(peer_accept, 3)
        origin = stub.origin

    assert session.session_id
    assert session.url.startswith(origin)
    assert f"mode={mode_for_role(client_role)}" in session.url
    assert session.token
    assert session.expires_in > 0
    assert session.peer_params == {"proto": "job/2"}
    assert session.peer_reply == {"from": other_role(client_role)}
    assert session.remaining() > 0


async def test_params_are_visible_to_the_counterpart() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        client = _connect_task(
            stub,
            "reader",
            connect_timeout=5,
            params={"proto": "job/1"},
        )
        await until(lambda: len(stub.wait_requests) >= 1)
        writer = stub.peer("writer", PATH, params={"proto": "job/2"}, confirm="manual")
        writer_task = asyncio.create_task(writer.wait())
        writer_offer = await asyncio.wait_for(writer_task, 3)

        writer_outcome = await writer.accept(writer_offer, reply={"offset": "0"})
        session = await asyncio.wait_for(client, 3)

    # The counterpart's outcome carries this client's wait params as
    # ``peer.params``; the client's session carries the counterpart's params.
    assert writer_outcome["peer"]["params"] == {"proto": "job/1"}
    assert session.peer_params == {"proto": "job/2"}


@pytest.mark.parametrize("client_role", ["reader", "writer"])
async def test_t2_wait_is_silent_until_t1_decides(client_role: str) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        peer = stub.peer(other_role(client_role), PATH, confirm="manual", params={"p": "1"})
        peer_task = asyncio.create_task(peer.wait())
        await until(lambda: len(stub.wait_requests) >= 1)

        client = _connect_task(stub, client_role, connect_timeout=5)
        await until(lambda: len(stub.wait_requests) >= 2)
        await asyncio.sleep(0.15)
        assert not client.done(), "T2's wait must stay silent until T1 decides"

        peer_offer = await asyncio.wait_for(peer_task, 3)
        await peer.accept(peer_offer)
        session = await asyncio.wait_for(client, 3)

    assert session.session_id
    assert session.peer_params == {"p": "1"}


@pytest.mark.parametrize("client_role", ["reader", "writer"])
async def test_held_accept_is_silent_past_e_through_staged_accept(client_role: str) -> None:
    """A held accept may legitimately stay silent until about E plus grace."""
    async with ConnectStub(accept_window=1.0, accept_grace=1.0) as stub:
        client = _connect_task(stub, client_role, connect_timeout=5)
        await until(lambda: len(stub.wait_requests) >= 1)

        peer = stub.peer(other_role(client_role), PATH, confirm="manual")
        peer_task = asyncio.create_task(peer.wait())
        await until(lambda: len(stub.accept_requests) >= 1)

        await asyncio.sleep(1.2)  # past E, still inside E + grace
        assert not client.done(), "a held accept must not time out at E"
        assert stub.decision_request_count == 1, "no repeat while the PUT is held"

        peer_offer = await asyncio.wait_for(peer_task, 3)
        await peer.accept(peer_offer)
        session = await asyncio.wait_for(client, 3)

    assert session.session_id


# ---------------------------------------------------------------------------
# Veto and rejection
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("client_first", [True, False])
async def test_counterpart_reject_carries_peer_fields(client_first: bool) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        if client_first:
            client = _connect_task(stub, "reader", connect_timeout=5)
            await until(lambda: len(stub.wait_requests) >= 1)
            writer = stub.peer("writer", PATH, params={"proto": "job/2"}, confirm="manual")
            writer_task = asyncio.create_task(writer.wait())
            writer_offer = await asyncio.wait_for(writer_task, 3)
            reject = asyncio.create_task(
                writer.reject(
                    writer_offer,
                    "busy",
                    retry_after=7,
                    reply={"queue": "7"},
                )
            )
            with pytest.raises(PeerRejectedError) as excinfo:
                await asyncio.wait_for(client, 3)
            assert await asyncio.wait_for(reject, 3) == 204
        else:
            writer = stub.peer("writer", PATH, params={"proto": "job/2"}, confirm="manual")
            writer_task = asyncio.create_task(writer.wait())
            await until(lambda: len(stub.wait_requests) >= 1)
            client = _connect_task(stub, "reader", connect_timeout=5)
            await until(lambda: len(stub.wait_requests) >= 2)
            writer_offer = await asyncio.wait_for(writer_task, 3)
            reject = asyncio.create_task(
                writer.reject(
                    writer_offer,
                    "busy",
                    retry_after=7,
                    reply={"queue": "7"},
                )
            )
            with pytest.raises(PeerRejectedError) as excinfo:
                await asyncio.wait_for(client, 3)
            assert await asyncio.wait_for(reject, 3) == 204

    error = excinfo.value
    assert error.status == 404
    assert error.peer_message == "busy"
    assert error.peer_role == "writer"
    assert error.peer_params == {"proto": "job/2"}
    assert error.peer_reply == {"queue": "7"}
    assert error.retry_after == 7
    assert "busy" in str(error)
    assert "retry after 7 s" in str(error)


# ---------------------------------------------------------------------------
# auto-confirm
# ---------------------------------------------------------------------------


async def test_auto_fresh_outcome_arrives_on_the_wait() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        client = _connect_task(
            stub,
            "reader",
            connect_timeout=5,
            auto_confirm=True,
            params={"proto": "job/1"},
        )
        await until(lambda: len(stub.wait_requests) >= 1)
        writer = stub.peer(
            "writer",
            PATH,
            confirm="auto",
            params={"proto": "job/2"},
        )
        writer_task = asyncio.create_task(writer.wait())
        session = await asyncio.wait_for(client, 3)
        writer_outcome = await asyncio.wait_for(writer_task, 3)

    assert session.session_id
    assert session.token
    assert session.peer_params == {"proto": "job/2"}
    # Both auto peers were fresh: no decision request was sent at all.
    assert stub.decision_request_count == 0
    assert writer_outcome["state"] == "dispatched"


async def test_stale_auto_peer_answers_liveness_offer_with_bare_accept() -> None:
    async with ConnectStub(accept_window=1.0, keepalive_min=0.05) as stub:
        client = _connect_task(
            stub,
            "reader",
            keepalive_interval=30,
            connect_timeout=5,
            auto_confirm=True,
        )
        await until(lambda: len(stub.wait_requests) >= 1)
        await asyncio.sleep(1.1)  # age the auto wait past E
        writer = stub.peer("writer", PATH, keepalive=0, confirm="manual")
        writer_task = asyncio.create_task(writer.wait())
        writer_offer = await asyncio.wait_for(writer_task, 3)
        writer_accept = asyncio.create_task(writer.accept(writer_offer))
        session = await asyncio.wait_for(client, 3)
        await asyncio.wait_for(writer_accept, 3)

    assert session.session_id
    assert session.token
    client_decisions = [record for record in stub.decision_requests if record.role == "reader"]
    assert len(client_decisions) == 1
    record = client_decisions[0]
    assert record.kind == "accept"
    assert record.body == b""
    assert record.content_type is None
    assert "authorization" not in record.headers


# ---------------------------------------------------------------------------
# Abandonment and a fresh handshake
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("problem_name", "status"),
    [
        ("session-gone", 410),
        ("peer-timeout", 404),
        ("internal", 500),
    ],
)
async def test_decision_abandon_starts_a_fresh_wait(
    monkeypatch: pytest.MonkeyPatch,
    problem_name: str,
    status: int,
) -> None:
    freeze_retries(monkeypatch)
    counts = {"wait": 0, "decision": 0}
    losses: list[OfferLostError] = []

    async def handler(request: web.Request) -> web.StreamResponse:
        if request.method == "POST":
            counts["wait"] += 1
            return json_response(offer_payload(origin, decision_secret=DECISION_SECRET))
        counts["decision"] += 1
        if counts["decision"] == 1:
            return problem_response(problem_name, status, "decision did not complete")
        # A manual wait is only ever answered with an offer; the outcome
        # arrives on the second offer's accept.
        return json_response(outcome_payload(origin=origin, peer_params={"proto": "job/1"}, peer_reply={"offset": "0"}))

    async with raw_api(handler) as (base, origin):
        session = await _handshake(
            stream_path=STREAM_PATH,
            mode="read",
            access_token="key",
            connect_timeout=10,
            connect_api_url=base,
            keepalive_interval=0,
            auto_confirm=False,
            losses=losses,
        )

    assert counts["wait"] == 2
    assert counts["decision"] == 2
    assert len(losses) == 1
    assert losses[0].status == status
    assert session.session_id == "raw-session"
    assert session.token == "transfer-token"
    assert session.peer_params == {"proto": "job/1"}
    assert session.peer_reply == {"offset": "0"}


async def test_a_healthy_wait_resets_the_session_loss_counter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    freeze_retries(monkeypatch)
    monkeypatch.setattr(core, "MAX_SESSION_LOSSES", 2)
    monkeypatch.setattr(core, "HEALTHY_WAIT_SECONDS", 0.05)
    counts = {"wait": 0, "decision": 0}

    async def handler(request: web.Request) -> web.StreamResponse:
        if request.method == "POST":
            counts["wait"] += 1
            if counts["wait"] == 2:
                # A wait that lasts past HEALTHY_WAIT_SECONDS proves health,
                # so the next loss is not consecutive.
                await asyncio.sleep(0.1)
            return json_response(offer_payload(origin, decision_secret=DECISION_SECRET))
        counts["decision"] += 1
        if counts["decision"] <= 2:
            return problem_response("session-gone", 410, "decision did not complete")
        return json_response(outcome_payload(origin=origin, peer_params={"proto": "job/1"}, peer_reply={"offset": "0"}))

    async with raw_api(handler) as (base, origin):
        session = await _handshake(
            stream_path=STREAM_PATH,
            mode="read",
            access_token="key",
            connect_timeout=10,
            connect_api_url=base,
            keepalive_interval=0,
            auto_confirm=False,
        )

    # Without the reset the second loss would have hit MAX_SESSION_LOSSES=2.
    assert counts == {"wait": 3, "decision": 3}
    assert session.session_id == "raw-session"


@pytest.mark.parametrize(
    ("problem_name", "status"),
    [
        pytest.param("internal", 500, id="internal"),
        pytest.param("session-gone", 410, id="session-gone"),
    ],
)
async def test_session_loss_backoff_grows_and_fifth_loss_raises(
    monkeypatch: pytest.MonkeyPatch,
    problem_name: str,
    status: int,
) -> None:
    monkeypatch.setattr(core, "_jitter", lambda: 1.0)
    real_sleep = asyncio.sleep
    delays: list[float] = []

    async def sleep_spy(delay: float, *args: Any, **kwargs: Any) -> None:
        if delay >= 0.5:
            delays.append(delay)
            return
        await real_sleep(delay, *args, **kwargs)

    monkeypatch.setattr(core.asyncio, "sleep", sleep_spy)
    counts = {"wait": 0, "decision": 0}

    async def handler(request: web.Request) -> web.StreamResponse:
        if request.method == "POST":
            counts["wait"] += 1
            return json_response(offer_payload(origin, session="split-session", decision_secret=DECISION_SECRET))
        counts["decision"] += 1
        return problem_response(problem_name, status, "boom")

    async with raw_api(handler) as (base, origin):
        with pytest.raises(ConnectionFailedError) as excinfo:
            await _handshake(
                stream_path=STREAM_PATH,
                mode="read",
                access_token=API_KEY,
                connect_timeout=10,
                connect_api_url=base,
                keepalive_interval=0,
            )

    assert "session lost 5 times in a row" in str(excinfo.value)
    assert counts == {"wait": 5, "decision": 5}, "a decision problem counts as a loss"
    assert len(delays) == 4
    assert all(delay >= core.MIN_RECONNECT_INTERVAL for delay in delays)
    assert delays == sorted(delays)
    assert delays[0] == pytest.approx(1.0)
    assert delays[-1] > delays[0], "the back-off must grow past the floor"


# ---------------------------------------------------------------------------
# Deadline and cancellation boundaries
# ---------------------------------------------------------------------------


async def test_connect_timeout_does_not_cancel_a_held_decision() -> None:
    async with ConnectStub(accept_window=10.0) as stub:
        client = _connect_task(stub, "reader", connect_timeout=1)
        await until(lambda: len(stub.wait_requests) >= 1)
        writer = stub.peer("writer", PATH, keepalive=0, confirm="manual")
        writer_task = asyncio.create_task(writer.wait())
        writer_offer = await asyncio.wait_for(writer_task, 3)
        await until(lambda: len(stub.accept_requests) >= 1)

        loop = asyncio.get_running_loop()
        held_at = loop.time()
        await asyncio.sleep(1.2)
        assert loop.time() - held_at >= 1.0
        assert not client.done(), "connect_timeout must not cancel a held decision"

        await writer.accept(writer_offer)
        session = await asyncio.wait_for(client, 3)

    assert session.session_id
    assert session.token
    assert loop.time() - held_at >= 1.0


async def test_offer_after_deadline_is_not_decided(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    real_wait_for = asyncio.wait_for

    async def ignore_deadline(awaitable: Any, timeout: Any, **kwargs: Any) -> Any:
        # Let only the outer ``_wait_once`` call ignore its deadline, so an
        # offer can arrive after the connect deadline but still be seen.
        code = getattr(awaitable, "cr_code", None)
        if code is not None and code.co_name == "_wait_once":
            return await awaitable
        return await real_wait_for(awaitable, timeout, **kwargs)

    monkeypatch.setattr(core.asyncio, "wait_for", ignore_deadline)
    monkeypatch.setattr(core, "WAIT_DEADLINE_SLACK", 0.05)

    async with ConnectStub(accept_window=5.0) as stub:
        client = _connect_task(stub, "reader", connect_timeout=0.2)
        await until(lambda: len(stub.wait_requests) >= 1)
        await asyncio.sleep(0.4)  # the deadline plus the slack has passed
        writer = stub.peer("writer", PATH, keepalive=0, confirm="manual")
        writer_task = asyncio.create_task(writer.wait())

        with pytest.raises(ConnectionTimeoutError) as excinfo:
            await asyncio.wait_for(client, 5)
        assert "before the match could be accepted" in str(excinfo.value)
        assert stub.accept_requests == []

        await cancel(writer_task)


# ---------------------------------------------------------------------------
# Secret hygiene
# ---------------------------------------------------------------------------


async def test_no_authorization_on_decisions_and_key_not_in_urls() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        client = _connect_task(stub, "reader", connect_timeout=5)
        await until(lambda: len(stub.wait_requests) >= 1)
        writer = stub.peer("writer", PATH, keepalive=0, confirm="manual")
        writer_task = asyncio.create_task(writer.wait())
        writer_offer = await asyncio.wait_for(writer_task, 3)
        writer_accept = asyncio.create_task(writer.accept(writer_offer))
        session = await asyncio.wait_for(client, 3)
        await asyncio.wait_for(writer_accept, 3)

    assert session.token
    assert stub.decision_requests
    for record in stub.decision_requests:
        assert "authorization" not in record.headers
        assert API_KEY not in record.raw_url_path_and_query
    assert stub.accept_requests
    assert all(record.has_authorization is False for record in stub.accept_requests)
    for record in stub.wait_requests:
        assert all(API_KEY != value for values in record.query.values() for value in values)
        assert API_KEY not in record.body.decode("utf-8", "ignore")


async def test_wait_transport_failure_does_not_leak_the_wait_url(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="zebrastream.io._core")
    secret = "WAITsecret1234567890"

    with pytest.raises(ConnectionFailedError) as excinfo:
        await _handshake(
            # A closed port produces a transport error whose aiohttp text embeds
            # the request URL (and therefore this token).
            stream_path=f"/demo?access_token={secret}",
            mode="read",
            access_token=API_KEY,
            connect_timeout=2,
            connect_api_url="http://127.0.0.1:1/v0",
            keepalive_interval=0,
        )

    error = excinfo.value
    formatted = "".join(traceback.format_exception(type(error), error, error.__traceback__))
    logs = "\n".join(record.getMessage() for record in caplog.records)
    _assert_no_secret(secret, str(error), repr(error), formatted, logs)
    _assert_no_secret(API_KEY, str(error), repr(error), formatted, logs)


async def test_non_connect_wait_body_detail_is_dropped() -> None:
    async def handler(request: web.Request) -> web.Response:
        return web.Response(
            status=502,
            body=json.dumps({"detail": ANSI_LEAK}).encode(),
            content_type="text/html",
        )

    async with raw_api(handler) as (base, _origin):
        with pytest.raises(ConnectionFailedError) as excinfo:
            await _handshake(
                stream_path=STREAM_PATH,
                mode="read",
                access_token=API_KEY,
                connect_timeout=2,
                connect_api_url=base,
                keepalive_interval=0,
            )

    error = excinfo.value
    assert "PROXY-BODY-LEAK" not in str(error)
    assert "PROXY-BODY-LEAK" not in repr(error)
    assert "\x1b" not in str(error)
    assert "HTTP 502" in str(error)
