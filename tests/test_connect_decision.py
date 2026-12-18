# SPDX-License-Identifier: MIT
"""Tests for the decision loop (:func:`_run_decision`).

The loop is exercised against the real in-process
:mod:`tests.connect_stub`, which implements both sides of the Connect
handshake (held, detached and reattached decisions, stored answers, transfer
veto, liveness-only offers and the decision fault hooks).  The offer is built
exactly as :meth:`Connector.wait` builds it: a raw wait through :meth:`StubPeer.wait` and
then :func:`_parse_offer`, with ``received_at`` taken from ``loop.time()``.

A few cases the stub cannot express (a ``retry-after`` longer than the whole
``2 * E`` horizon, a generic ``4xx`` decision problem, an answer split across
several writes) use a tiny raw aiohttp handler; a closed local port produces
the transport failures for the secret-leakage test.

Timing-sensitive tests use whole-second windows and a non-zero grace, because
the stub advertises ``expires_in = max(1, ceil(accept_window))``.  Everywhere else
the repeat back-off is patched to a tiny constant.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
import urllib.parse
from collections.abc import AsyncIterator, Callable, Mapping
from functools import partial
from typing import Any

import aiohttp
import pytest
import yarl
from aiohttp import web

import zebrastream.io._core as core
from tests._common import cancel, until
from tests._raw_connect import (
    freeze_retries,
    json_response,
    offer_payload,
    outcome_payload,
    problem_payload,
    problem_response,
    raw_api,
    raw_decision_api,
)
from tests._raw_connect import offer as raw_offer
from tests._staged_helpers import make_outcome, matched_pair, wait_accept
from tests.connect_stub import (
    DECISION_DROP_CONNECTION,
    DECISION_GARBAGE_JSON,
    DECISION_HTTP_204_ON_ACCEPT,
    DECISION_HTTP_429,
    DECISION_HTTP_500,
    DECISION_HTTP_500_HTML_FORGED,
    DECISION_HTTP_502_FORGED_INTERNAL,
    DECISION_HTTP_502_NON_CONNECT,
    DECISION_HTTP_503,
    DECISION_PROCESS_THEN_DROP,
    DECISION_REDIRECT_302,
    DECISION_REPLACED_ON_ONLY_REQUEST,
    ConnectStub,
)
from zebrastream.io._core import (
    AsyncWriter,
    _build_decision_body,
    _DecisionAbandon,
    _DecisionDone,
    _DecisionFailed,
    _DecisionRejected,
    _Offer,
    _parse_offer,
    _run_decision,
    _send_decision_once,
    _session_from_outcome,
)
from zebrastream.io._exceptions import (
    ConnectionFailedError,
    ConnectionTimeoutError,
    PeerDeclinedTransferError,
    PeerRejectedError,
)

pytestmark = pytest.mark.anyio

PATH = "demo/stream"
STREAM_PATH = f"/{PATH}"
SECRET = "SECRETtoken1234567890"
API_KEY = "raw-api-key"
DECISION_SECRET = "raw-decision-secret"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_matched_pair = partial(matched_pair, path=PATH)
_wait_accept = partial(wait_accept, stream_path=STREAM_PATH, access_token=API_KEY)


def _decision_task(
    stub: ConnectStub,
    offer: _Offer,
    kind: str = "accept",
    *,
    body: bytes | None = None,
    received_at: float | None = None,
) -> asyncio.Task[Any]:
    now = asyncio.get_running_loop().time()
    return asyncio.create_task(
        _run_decision(
            offer,
            kind,  # type: ignore[arg-type]
            received_at=now if received_at is None else received_at,
            connect_api_url=stub.connect_api_url,
            body=body,
        )
    )


async def _split_json(
    request: web.Request,
    payload: Mapping[str, Any],
    *,
    status: int = 200,
    content_type: str = "application/json",
    parts: int = 2,
    pause: float = 0.05,
) -> web.StreamResponse:
    """Write one JSON body in *parts* chunks with a real pause between them."""
    body = json.dumps(payload).encode()
    response = web.StreamResponse(status=status, headers={"Content-Type": content_type})
    await response.prepare(request)
    step = max(1, len(body) // parts)
    for start in range(0, len(body), step):
        await response.write(body[start : start + step])
        await asyncio.sleep(pause)
    await response.write_eof()
    return response


async def _deadline_handler(
    request: web.Request,
    decision: Callable[[web.Request], Any],
    *,
    origin: str,
    delay: float = 0.4,
) -> web.StreamResponse:
    if request.method == "POST":
        return json_response(offer_payload(origin, session="split-session", decision_secret=DECISION_SECRET))
    await asyncio.sleep(delay)
    return await decision(request)


# ---------------------------------------------------------------------------
# Happy paths: both arrival orders, transfer, liveness-only
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("first_role", ["reader", "writer"])
async def test_both_arrival_orders_end_to_end(
    monkeypatch: pytest.MonkeyPatch, first_role: str, fast_decision_repeats: None
) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        first, second, raw_offer, second_task = await _matched_pair(stub, first_role=first_role)
        offer = _parse_offer(raw_offer, first.role)
        body = _build_decision_body("accept", reply={"from": first.role})
        task = _decision_task(stub, offer, body=body)

        await until(lambda: len(stub.accept_requests) >= 1)
        assert not task.done(), "T1's accept must be held until T2 decides"

        second_offer = await asyncio.wait_for(second_task, 3)
        assert second_offer["state"] == "matched"
        await second.accept(second_offer, reply={"from": second.role})

        result = await asyncio.wait_for(task, 3)
        assert isinstance(result, _DecisionDone)
        outcome = result.outcome
        assert outcome is not None
        assert outcome.session == offer.session
        assert outcome.role == first.role
        assert outcome.peer_reply == {"from": second.role}
        assert outcome.transfer is not None


async def test_liveness_only_offer_uses_a_bodyless_accept(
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

        assert "reject" not in raw_offer
        offer = _parse_offer(raw_offer, "reader")
        assert offer.reject_url is None

        # A reject of a liveness-only offer is a programming error, and so is
        # any body.
        with pytest.raises(ValueError):
            await _run_decision(
                offer,
                "reject",
                received_at=asyncio.get_running_loop().time(),
                connect_api_url=stub.connect_api_url,
            )
        with pytest.raises(ValueError):
            await _run_decision(
                offer,
                "accept",
                received_at=asyncio.get_running_loop().time(),
                connect_api_url=stub.connect_api_url,
                body=b"{}",
            )
        assert stub.decision_request_count == 0

        task = _decision_task(stub, offer)
        await until(lambda: len(stub.accept_requests) >= 1)
        record = stub.decision_requests[0]
        assert record.body == b""
        assert "content-type" not in record.headers

        second_offer = await asyncio.wait_for(second_task, 3)
        await second.accept(second_offer)

        result = await asyncio.wait_for(task, 3)
        assert isinstance(result, _DecisionDone)
        assert result.outcome is not None
        assert result.outcome.transfer is not None

        parts = urllib.parse.urlsplit(raw_offer["accept"]["url"])
        assert record.raw_url_path_and_query == parts.path + "?" + parts.query


# ---------------------------------------------------------------------------
# Rejects (204), identical repeats and a counterpart reject
# ---------------------------------------------------------------------------


async def test_reject_204_with_identical_repeat(monkeypatch: pytest.MonkeyPatch, fast_decision_repeats: None) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        first, second, raw_offer, second_task = await _matched_pair(stub)
        offer = _parse_offer(raw_offer, first.role)
        body = _build_decision_body("reject", message="busy")

        first_result = await _run_decision(
            offer,
            "reject",
            received_at=asyncio.get_running_loop().time(),
            connect_api_url=stub.connect_api_url,
            body=body,
        )
        assert isinstance(first_result, _DecisionDone)
        assert first_result.outcome is None

        repeat = await _run_decision(
            offer,
            "reject",
            received_at=asyncio.get_running_loop().time(),
            connect_api_url=stub.connect_api_url,
            body=body,
        )
        assert isinstance(repeat, _DecisionDone)
        assert repeat.outcome is None
        assert stub.decision_request_count == 2
        assert stub.decision_requests[0].body == body
        assert stub.decision_requests[1].body == body

        rejected = await asyncio.wait_for(second_task, 3)
        assert rejected["type"].endswith("rejected")
        assert rejected["message"] == "busy"


async def test_counterpart_reject_is_reported_with_peer_fields(
    monkeypatch: pytest.MonkeyPatch,
    fast_decision_repeats: None,
) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        first, second, raw_offer, second_task = await _matched_pair(stub)
        offer = _parse_offer(raw_offer, first.role)
        task = _decision_task(stub, offer, body=_build_decision_body("accept", reply={"r": "1"}))

        await until(lambda: len(stub.accept_requests) >= 1)
        second_offer = await asyncio.wait_for(second_task, 3)
        status = await second.reject(second_offer, "busy", retry_after=30, reply={"queue": "7"})
        assert status == 204

        result = await asyncio.wait_for(task, 3)
        assert isinstance(result, _DecisionRejected)
        problem = result.problem
        assert problem.type == "rejected"
        assert problem.status == 404
        assert problem.peer_message == "busy"
        assert problem.peer_role == "writer"
        assert problem.peer_params == {}
        assert problem.peer_reply == {"queue": "7"}
        assert problem.retry_after == 30


# ---------------------------------------------------------------------------
# Transport failures, drops and stored answers
# ---------------------------------------------------------------------------


async def test_process_then_drop_repeat_returns_the_same_access_token(
    monkeypatch: pytest.MonkeyPatch,
    fast_decision_repeats: None,
) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        stub.queue_accept_action(DECISION_PROCESS_THEN_DROP)
        first, second, raw_offer, second_task = await _matched_pair(stub)
        offer = _parse_offer(raw_offer, first.role)
        body = _build_decision_body("accept", reply={"r": "1"})
        task = _decision_task(stub, offer, body=body)

        second_offer = await asyncio.wait_for(second_task, 3)
        await second.accept(second_offer)

        result = await asyncio.wait_for(task, 3)
        assert isinstance(result, _DecisionDone)
        assert result.outcome is not None
        assert result.outcome.transfer is not None

        stored = await first.put_decision(raw_offer["accept"]["url"], raw=body)
        payload = json.loads(stored.body)
        assert stored.status == 200
        assert payload["transfer"]["access_token"] == result.outcome.transfer.access_token


# ---------------------------------------------------------------------------
# Non-final answers that must be repeated
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("action", "first_status", "faults", "check_retry_after"),
    [
        pytest.param(DECISION_DROP_CONNECTION, None, 1, False, id="drop-connection"),
        pytest.param(DECISION_HTTP_502_NON_CONNECT, 502, 2, False, id="non-connect-502"),
        pytest.param(DECISION_HTTP_429, 429, 1, True, id="429-retry-after"),
        pytest.param(DECISION_HTTP_503, 503, 1, False, id="503-unavailable"),
        pytest.param(DECISION_HTTP_204_ON_ACCEPT, 204, 1, False, id="204-on-accept"),
        pytest.param(DECISION_REPLACED_ON_ONLY_REQUEST, 409, 1, False, id="replaced"),
        pytest.param(DECISION_GARBAGE_JSON, 200, 1, False, id="garbage-json"),
    ],
)
async def test_transient_decision_faults_are_repeated(
    monkeypatch: pytest.MonkeyPatch,
    action: str,
    first_status: int | None,
    faults: int,
    check_retry_after: bool,
    fast_decision_repeats: None,
) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        for _ in range(faults):
            stub.queue_accept_action(action)
        first, second, raw_offer, second_task = await _matched_pair(stub)
        offer = _parse_offer(raw_offer, first.role)
        body = _build_decision_body("accept", reply={"r": "1"})
        started = asyncio.get_running_loop().time()
        task = _decision_task(stub, offer, body=body)

        second_offer = await asyncio.wait_for(second_task, 3)
        await until(lambda: len(stub.decision_requests) >= 1)
        assert stub.decision_requests[0].status == first_status
        assert stub.decision_requests[0].fault == action
        await second.accept(second_offer)

        result = await asyncio.wait_for(task, 3)
        assert isinstance(result, _DecisionDone)
        assert result.outcome is not None
        if check_retry_after:
            # The stub's retry-after is one second; the loop must have honoured it.
            assert asyncio.get_running_loop().time() - started >= 0.95

        sent = [record for record in stub.decision_requests if record.role != second.role]
        assert len(sent) >= faults + 1
        assert {record.body for record in sent} == {body}
        assert {record.raw_url_path_and_query for record in sent} == {sent[0].raw_url_path_and_query}
        parts = urllib.parse.urlsplit(raw_offer["accept"]["url"])
        assert sent[0].raw_url_path_and_query == parts.path + "?" + parts.query


async def test_forged_internal_answers_are_repeated(
    monkeypatch: pytest.MonkeyPatch,
    fast_decision_repeats: None,
) -> None:
    """Neither a text/html 500 nor a body/HTTP status mismatch is trusted."""
    async with ConnectStub(accept_window=5.0) as stub:
        stub.queue_accept_action(DECISION_HTTP_500_HTML_FORGED)
        stub.queue_accept_action(DECISION_HTTP_502_FORGED_INTERNAL)
        first, second, raw_offer, second_task = await _matched_pair(stub)
        offer = _parse_offer(raw_offer, first.role)
        task = _decision_task(stub, offer, body=_build_decision_body("accept", reply={"r": "1"}))

        second_offer = await asyncio.wait_for(second_task, 3)
        assert [record.status for record in stub.decision_requests[:2]] == [500, 502]
        assert all(record.fault for record in stub.decision_requests[:2])
        await second.accept(second_offer)

        result = await asyncio.wait_for(task, 3)
        assert isinstance(result, _DecisionDone)
        assert stub.decision_request_count >= 3


async def test_wellformed_internal_is_final_after_one_request(
    monkeypatch: pytest.MonkeyPatch,
    fast_decision_repeats: None,
) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        stub.queue_accept_action(DECISION_HTTP_500)
        first, second, raw_offer, second_task = await _matched_pair(stub)
        offer = _parse_offer(raw_offer, first.role)

        result = await _decision_task(stub, offer, body=_build_decision_body("accept", reply={"r": "1"}))
        assert isinstance(result, _DecisionAbandon)
        assert result.status == 500
        assert result.error_code == "internal"
        assert "internal" in result.reason
        assert stub.decision_request_count == 1
        await cancel(second_task)


async def test_replaced_repeat_budget_is_bounded(monkeypatch: pytest.MonkeyPatch, fast_decision_repeats: None) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        for _ in range(core.DECISION_REPLACED_REPEATS + 1):
            stub.queue_accept_action(DECISION_REPLACED_ON_ONLY_REQUEST)
        first, second, raw_offer, second_task = await _matched_pair(stub)
        offer = _parse_offer(raw_offer, first.role)

        result = await _decision_task(stub, offer, body=_build_decision_body("accept", reply={"r": "1"}))
        assert isinstance(result, _DecisionFailed)
        assert result.error_code == "replaced"
        assert stub.decision_request_count == core.DECISION_REPLACED_REPEATS + 1
        await cancel(second_task)


# ---------------------------------------------------------------------------
# Final answers and abandon cases
# ---------------------------------------------------------------------------


async def test_already_decided_different_body_is_final(
    monkeypatch: pytest.MonkeyPatch,
    fast_decision_repeats: None,
) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        first, second, raw_offer, second_task = await _matched_pair(stub)
        offer = _parse_offer(raw_offer, first.role)
        first_body = _build_decision_body("accept", reply={"r": "1"})
        task = _decision_task(stub, offer, body=first_body)

        second_offer = await asyncio.wait_for(second_task, 3)
        await second.accept(second_offer)
        dispatched = await asyncio.wait_for(task, 3)
        assert isinstance(dispatched, _DecisionDone)

        other = await _run_decision(
            offer,
            "accept",
            received_at=asyncio.get_running_loop().time(),
            connect_api_url=stub.connect_api_url,
            body=_build_decision_body("accept", reply={"r": "different"}),
        )
        assert isinstance(other, _DecisionFailed)
        assert other.status == 409
        assert other.error_code == "already-decided"


@pytest.mark.parametrize(
    ("problem_name", "status", "error_code", "result_type", "retry_after", "reason"),
    [
        pytest.param(
            "invalid-request",
            400,
            "invalid-request",
            _DecisionFailed,
            None,
            "decision answered invalid-request",
            id="400",
        ),
        pytest.param(
            "invalid-request",
            404,
            "invalid-request",
            _DecisionFailed,
            None,
            "decision answered invalid-request",
            id="404",
        ),
        pytest.param(
            "withdrawn",
            409,
            "withdrawn",
            _DecisionFailed,
            None,
            "accept withdrawn by own reject",
            id="409",
        ),
        pytest.param(
            "rate-limited",
            429,
            "rate-limited",
            _DecisionAbandon,
            30.0,
            "horizon",
            id="429-beyond-horizon",
        ),
    ],
)
async def test_raw_final_problem_stops_after_exactly_one_put(
    problem_name: str,
    status: int,
    error_code: str,
    result_type: type[_DecisionFailed | _DecisionAbandon],
    retry_after: float | None,
    reason: str,
) -> None:
    requests: list[str] = []

    async def handler(request: web.Request) -> web.Response:
        requests.append(request.raw_path)
        return web.Response(
            status=status,
            body=json.dumps(problem_payload(problem_name, status, "detail")).encode(),
            content_type="application/problem+json",
            headers={"retry-after": "30"} if retry_after is not None else {},
        )

    async with raw_decision_api(handler) as origin:
        offer = raw_offer(origin, expires_in=1 if retry_after is not None else 5)
        started = asyncio.get_running_loop().time()
        result = await _run_decision(
            offer,
            "accept",
            received_at=started,
            connect_api_url=origin,
            body=b'{"reply":{"r":"1"}}',
        )
        elapsed = asyncio.get_running_loop().time() - started

    assert isinstance(result, result_type)
    assert result.status == status
    assert result.error_code == error_code
    assert reason in result.reason
    if retry_after is not None:
        assert result.retry_after == retry_after
        assert elapsed < 1.0
    assert len(requests) == 1, "a final problem must not be repeated"


async def test_session_gone_abandons() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        offer = _Offer(
            session="unknown",
            role="reader",
            peer_role="writer",
            accept_url=f"{stub.url_for(PATH)}:accept?access_token=not-a-token",
            reject_url=f"{stub.url_for(PATH)}:reject?access_token=not-a-token",
            expires_in=5,
        )
        result = await _run_decision(
            offer,
            "accept",
            received_at=asyncio.get_running_loop().time(),
            connect_api_url=stub.connect_api_url,
        )
        assert isinstance(result, _DecisionAbandon)
        assert result.status == 410
        assert result.error_code == "session-gone"


async def test_peer_timeout_abandons(monkeypatch: pytest.MonkeyPatch, fast_decision_repeats: None) -> None:
    async with ConnectStub(accept_window=1.0, accept_grace=0.1) as stub:
        first, second, raw_offer, second_task = await _matched_pair(stub)
        offer = _parse_offer(raw_offer, first.role)
        task = _decision_task(stub, offer, body=_build_decision_body("accept", reply={"r": "1"}))

        await until(lambda: len(stub.accept_requests) >= 1)
        # The counterpart never decides; the held accept gets 404 at the deadline.
        result = await asyncio.wait_for(task, 4)
        assert isinstance(result, _DecisionAbandon)
        assert result.status == 404
        assert result.error_code == "peer-timeout"
        await cancel(second_task)


async def test_decision_after_e_elapsed_sends_nothing() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        first, second, raw_offer, second_task = await _matched_pair(stub)
        offer = _parse_offer(raw_offer, first.role)
        result = await _run_decision(
            offer,
            "accept",
            received_at=asyncio.get_running_loop().time() - 6.0,
            connect_api_url=stub.connect_api_url,
            body=_build_decision_body("accept", reply={"r": "1"}),
        )
        assert isinstance(result, _DecisionAbandon)
        assert "window elapsed" in result.reason
        assert stub.decision_request_count == 0
        await cancel(second_task)


async def test_repeat_horizon_is_anchored_at_first_submission(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Repeats run until 2*E after the first submission, not the offer."""
    monkeypatch.setattr(core, "_repeat_delay", lambda: 0.1)
    request_times: list[float] = []

    async def handler(request: web.Request) -> web.Response:
        request_times.append(asyncio.get_running_loop().time())
        return web.Response(
            status=503,
            body=json.dumps(problem_payload("unavailable", 503, "restarting")).encode(),
            content_type="application/problem+json",
        )

    async with raw_decision_api(handler) as origin:
        offer = raw_offer(origin, expires_in=1)
        loop = asyncio.get_running_loop()
        started = loop.time()
        # Submit the first decision 0.9*E after the offer (still within E), then
        # keep answering 503 so only the repeat horizon can stop the loop.
        result = await _run_decision(
            offer,
            "accept",
            received_at=started - 0.9,
            connect_api_url=origin,
            body=b'{"reply":{"r":"1"}}',
        )
        elapsed = loop.time() - started

    assert isinstance(result, _DecisionAbandon)
    assert "horizon" in result.reason
    assert result.status == 503
    # 2*E after the offer is started + 1.1 s; repeats continue past it...
    assert any(when > started + 1.1 for when in request_times)
    # ...because the horizon is 2*E after the first submission (started + 2 s).
    assert request_times[0] < started + 0.2
    assert 1.7 <= elapsed <= 3.0
    assert max(request_times) < started + 2.5


async def test_302_answer_is_final_without_following_the_redirect(
    monkeypatch: pytest.MonkeyPatch,
    fast_decision_repeats: None,
) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        stub.queue_accept_action(DECISION_REDIRECT_302)
        first, second, raw_offer, second_task = await _matched_pair(stub)
        offer = _parse_offer(raw_offer, first.role)
        result = await _decision_task(stub, offer, body=_build_decision_body("accept", reply={"r": "1"}))
        assert isinstance(result, _DecisionFailed)
        assert result.status == 302
        assert stub.decision_request_count == 1
        await cancel(second_task)


# ---------------------------------------------------------------------------
# Wire hygiene: identical bytes, exact URL, no credential, no body header
# ---------------------------------------------------------------------------


async def test_decision_put_uses_the_url_exactly_as_issued() -> None:
    """The accept PUT keeps the literal ``:accept`` and only ``access_token``."""
    token = "issuedToken1234567890"
    seen: list[tuple[str, dict[str, str]]] = []

    async def handler(request: web.Request) -> web.Response:
        seen.append((request.raw_path, dict(request.query)))
        payload = {
            "status": 200,
            "state": "dispatched",
            "session": "exact-url-session",
            "role": "reader",
            "peer": {"role": "writer", "params": {}, "reply": {}},
        }
        return web.Response(
            status=200,
            body=json.dumps(payload).encode(),
            content_type="application/json",
        )

    async with raw_decision_api(handler) as origin:
        offer = _Offer(
            session="exact-url-session",
            role="reader",
            peer_role="writer",
            accept_url=f"{origin}/{PATH}:accept?access_token={token}",
            reject_url=f"{origin}/{PATH}:reject?access_token={token}",
            expires_in=5,
        )
        result = await _run_decision(
            offer,
            "accept",
            received_at=asyncio.get_running_loop().time(),
            connect_api_url=origin,
            body=b'{"reply":{"r":"1"}}',
        )

    assert isinstance(result, _DecisionDone)
    assert len(seen) == 1
    raw_path, query = seen[0]
    path, _, _ = raw_path.partition("?")
    assert path.endswith(":accept"), "the decision verb must not be rewritten"
    assert "%3A" not in raw_path and "%3a" not in raw_path, "':' must stay literal"
    assert query == {"access_token": token}, "access_token must be the only query member"
    assert "decision=" not in raw_path


async def test_decision_request_hygiene(monkeypatch: pytest.MonkeyPatch, fast_decision_repeats: None) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        first, second, raw_offer, second_task = await _matched_pair(stub)
        offer = _parse_offer(raw_offer, first.role)
        body = _build_decision_body("accept", reply={"r": "1"})
        task = _decision_task(stub, offer, body=body)

        await until(lambda: len(stub.accept_requests) >= 1)
        record = stub.decision_requests[0]
        assert record.method == "PUT"
        assert record.kind == "accept"
        assert record.session == offer.session
        assert "authorization" not in record.headers
        assert record.headers["accept-encoding"] == "identity"
        assert record.headers["accept"] == "application/json, application/problem+json"
        assert record.headers["content-type"] == "application/json"
        assert record.body == body

        second_offer = await asyncio.wait_for(second_task, 3)
        await second.accept(second_offer)
        await asyncio.wait_for(task, 3)


# ---------------------------------------------------------------------------
# One-attempt sender
# ---------------------------------------------------------------------------


async def test_send_decision_once_reports_204_without_received_at() -> None:
    seen: list[web.Request] = []

    async def handler(request: web.Request) -> web.Response:
        seen.append(request)
        return web.Response(status=204)

    async with raw_decision_api(handler) as origin:
        offer = raw_offer(origin)
        assert offer.reject_url is not None
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=3)) as session:
            attempt = await _send_decision_once(
                session,
                yarl.URL(offer.reject_url, encoded=True),
                offer=offer,
                headers={"Accept": "application/json"},
                body=None,
            )

    assert len(seen) == 1
    assert attempt.status == 204
    assert attempt.answer is not None
    assert attempt.transport_detail is None
    assert attempt.wellformed is False
    assert isinstance(attempt.answer, core._Problem)
    assert attempt.answer.status == 204
    assert attempt.received_at is None


async def test_send_decision_once_maps_non_connect_error_by_status() -> None:
    async def handler(request: web.Request) -> web.Response:
        return web.Response(
            status=429,
            text="<html>too many</html>",
            content_type="text/html",
            headers={"Retry-After": "7"},
        )

    async with raw_decision_api(handler) as origin:
        offer = raw_offer(origin)
        assert offer.accept_url is not None
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=3)) as session:
            attempt = await _send_decision_once(
                session,
                yarl.URL(offer.accept_url, encoded=True),
                offer=offer,
                headers={"Accept": "application/json"},
                body=None,
            )

    assert attempt.status == 429
    assert attempt.answer is not None
    assert attempt.wellformed is False
    assert isinstance(attempt.answer, core._Problem)
    assert attempt.answer.type is None
    assert attempt.answer.retry_after == 7.0
    assert attempt.received_at is not None


async def test_send_decision_once_flags_invalid_2xx_as_transport_failure() -> None:
    async def handler(request: web.Request) -> web.Response:
        return web.Response(status=200, text="not json", content_type="application/json")

    async with raw_decision_api(handler) as origin:
        offer = raw_offer(origin)
        assert offer.accept_url is not None
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=3)) as session:
            attempt = await _send_decision_once(
                session,
                yarl.URL(offer.accept_url, encoded=True),
                offer=offer,
                headers={"Accept": "application/json"},
                body=None,
            )

    assert attempt.status == 200
    assert attempt.answer is None
    assert attempt.transport_detail == "truncated or invalid JSON decision response body"
    assert attempt.received_at is not None


async def test_send_decision_once_aborts_response_on_cancellation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _CancelledContent:
        async def iter_any(self) -> AsyncIterator[bytes]:
            yield b"{"
            raise asyncio.CancelledError

    class _FakeResponse:
        status = 200
        headers = {"Content-Type": "application/json"}
        content = _CancelledContent()

        def __init__(self) -> None:
            self.closed = False

        def close(self) -> None:
            self.closed = True

    class _FakeSession:
        def __init__(self, response: _FakeResponse) -> None:
            self._response = response

        async def put(self, *args: Any, **kwargs: Any) -> _FakeResponse:
            return self._response

    response = _FakeResponse()
    aborted: list[Any] = []
    monkeypatch.setattr(core, "_abort_response", aborted.append)
    offer = _Offer(
        session="s",
        role="reader",
        peer_role="writer",
        accept_url="http://x/accept",
        reject_url=None,
        expires_in=5,
    )
    with pytest.raises(asyncio.CancelledError):
        await _send_decision_once(
            _FakeSession(response),  # type: ignore[arg-type]
            yarl.URL("http://x/accept"),
            offer=offer,
            headers={"Accept": "application/json"},
            body=None,
        )
    assert aborted == [response]
    assert response.closed is True


# ---------------------------------------------------------------------------
# Secrets never reach results or logs
# ---------------------------------------------------------------------------


async def test_transport_failure_never_leaks_the_decision_token(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(core, "_repeat_delay", lambda: 0.02)
    caplog.set_level(logging.DEBUG, logger="zebrastream.io")

    # Port 1 is closed: every attempt is a ClientConnectorError.
    origin = "http://127.0.0.1:1/v0"
    accept_url = f"{origin}{PATH}:accept?access_token={SECRET}"
    offer = _Offer(
        session="secret-session",
        role="reader",
        peer_role="writer",
        accept_url=accept_url,
        reject_url=None,
        expires_in=1,
    )
    result = await _run_decision(
        offer,
        "accept",
        received_at=asyncio.get_running_loop().time() - 0.8,
        connect_api_url=origin,
    )

    assert isinstance(result, _DecisionAbandon)
    assert "horizon" in result.reason
    for text in (result.reason, result.detail or "", result.error_code or "", str(result), repr(result)):
        assert SECRET not in text
        assert "access_token" not in text
    assert SECRET not in caplog.text
    assert "access_token" not in caplog.text


# ---------------------------------------------------------------------------
# Decision answers written in several chunks and local window clamping
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("expected", "http_status", "payload", "content_type"),
    [
        (
            _DecisionDone,
            200,
            outcome_payload(session="split-session", transfer=False),
            "application/json",
        ),
        (
            _DecisionRejected,
            404,
            {
                "type": "urn:zebrastream:problem:rejected",
                "title": "Not Found",
                "status": 404,
                "detail": "the peer said no",
                "message": "busy",
                "peer": {"role": "writer", "params": {"q": "7"}, "reply": {"r": "1"}},
            },
            "application/problem+json",
        ),
        (
            _DecisionAbandon,
            410,
            problem_payload("session-gone", 410, "expired"),
            "application/problem+json",
        ),
        (
            _DecisionAbandon,
            404,
            problem_payload("peer-timeout", 404, "late"),
            "application/problem+json",
        ),
        (
            _DecisionAbandon,
            500,
            problem_payload("internal", 500, "boom"),
            "application/problem+json",
        ),
    ],
)
async def test_split_decision_body_is_read_to_eof(
    fast_decision_repeats: None,
    expected: type,
    http_status: int,
    payload: Mapping[str, Any],
    content_type: str,
) -> None:
    puts: list[web.Request] = []

    async def handler(request: web.Request) -> web.StreamResponse:
        puts.append(request)
        return await _split_json(request, payload, status=http_status, content_type=content_type)

    async with raw_decision_api(handler) as origin:
        result = await asyncio.wait_for(
            _run_decision(
                raw_offer(origin, session="split-session", expires_in=2, token=DECISION_SECRET),
                "accept",
                received_at=asyncio.get_running_loop().time(),
                connect_api_url=origin,
            ),
            3,
        )

    assert isinstance(result, expected)
    assert len(puts) == 1, "a complete split answer must not be repeated"
    if isinstance(result, _DecisionRejected):
        assert result.problem.peer_message == "busy"
        assert result.problem.peer_role == "writer"
        assert result.problem.peer_params == {"q": "7"}
        assert result.problem.peer_reply == {"r": "1"}
        assert result.problem.detail == "the peer said no"


async def test_huge_expires_in_is_clamped(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger="zebrastream.io._core")
    real_session = core._no_retry_session
    seen: dict[str, aiohttp.ClientTimeout] = {}

    def spy_session(**kwargs: Any) -> aiohttp.ClientSession:
        seen["timeout"] = kwargs["timeout"]
        return real_session(**kwargs)

    monkeypatch.setattr(core, "_no_retry_session", spy_session)

    async def handler(request: web.Request) -> web.StreamResponse:
        return json_response(outcome_payload(session="split-session", transfer=False))

    async with raw_decision_api(handler) as origin:
        result = await asyncio.wait_for(
            _run_decision(
                raw_offer(origin, session="split-session", expires_in=86400, token=DECISION_SECRET),
                "accept",
                received_at=asyncio.get_running_loop().time(),
                connect_api_url=origin,
            ),
            3,
        )

    assert isinstance(result, _DecisionDone)
    timeout = seen["timeout"]
    assert timeout.total is None
    assert timeout.sock_read == 2 * core.DECISION_WINDOW_MAX
    messages = "\n".join(record.getMessage() for record in caplog.records)
    assert "clamping" in messages


# ---------------------------------------------------------------------------
# Decision reasons in public exceptions and deadline-spanning decisions
# ---------------------------------------------------------------------------


async def test_insecure_decision_url_reason_replaces_stale_wait_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(core, "_server_url_allowed", lambda *args: False)
    counts = {"wait": 0}

    async def handler(request: web.Request) -> web.StreamResponse:
        if request.method == "POST":
            counts["wait"] += 1
            if counts["wait"] == 1:
                return problem_response("unavailable", 503, "down", headers={"Retry-After": "0.01"})
            return json_response(offer_payload(origin, session="split-session", decision_secret=DECISION_SECRET))
        raise AssertionError("an insecure decision URL must not be used")

    async with raw_api(handler) as (base, origin):
        with pytest.raises(ConnectionFailedError) as excinfo:
            await _wait_accept(base)

    error = excinfo.value
    assert "insecure or invalid URL" in str(error)
    assert "503" not in str(error), "the stale wait error must not win"
    assert error.last_error is None


async def test_exhausted_replaced_budget_keeps_its_reason(
    fast_decision_repeats: None,
) -> None:
    async def handler(request: web.Request) -> web.StreamResponse:
        if request.method == "POST":
            return json_response(offer_payload(origin, session="split-session", decision_secret=DECISION_SECRET))
        return problem_response("replaced", 409, "superseded")

    async with raw_api(handler) as (base, origin):
        with pytest.raises(ConnectionFailedError) as excinfo:
            await _wait_accept(base)

    assert "no newer request of this client is outstanding" in str(excinfo.value)


async def test_non_connect_decision_403_reports_its_status_reason() -> None:
    async def handler(request: web.Request) -> web.StreamResponse:
        if request.method == "POST":
            return json_response(offer_payload(origin, session="split-session", decision_secret=DECISION_SECRET))
        return web.Response(status=403, text="proxy says no", content_type="text/html")

    async with raw_api(handler) as (base, origin):
        with pytest.raises(ConnectionFailedError) as excinfo:
            await _wait_accept(base)

    assert "decision answered HTTP 403" in str(excinfo.value)
    assert "proxy says no" not in str(excinfo.value)


async def test_decision_abandon_after_deadline_raises_timeout_with_reason() -> None:
    async def decision(request: web.Request) -> web.StreamResponse:
        return problem_response("session-gone", 410, "expired")

    async with raw_api(lambda request: _deadline_handler(request, decision, origin=origin)) as (base, origin):
        with pytest.raises(ConnectionTimeoutError) as excinfo:
            await _wait_accept(base, connect_timeout=0.2)

    assert "session-gone" in str(excinfo.value)
    assert excinfo.value.last_error is None


async def test_decision_outcome_after_deadline_still_returns_the_session() -> None:
    async def decision(request: web.Request) -> web.StreamResponse:
        return json_response(outcome_payload(origin=origin, session="split-session"))

    async with raw_api(lambda request: _deadline_handler(request, decision, origin=origin)) as (base, origin):
        session = await _wait_accept(base, connect_timeout=0.2)

    assert session.session_id == "split-session"
    assert session.token == "transfer-token"


async def test_decision_rejection_after_deadline_raises_peer_rejected() -> None:
    async def decision(request: web.Request) -> web.StreamResponse:
        return problem_response(
            "rejected",
            404,
            "the peer said no",
            message="busy",
            peer={"role": "writer", "params": {}, "reply": {}},
        )

    async with raw_api(lambda request: _deadline_handler(request, decision, origin=origin)) as (base, origin):
        with pytest.raises(PeerRejectedError) as excinfo:
            await _wait_accept(base, connect_timeout=0.2)

    assert excinfo.value.peer_message == "busy"


async def test_one_warning_per_decision_loss(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger="zebrastream.io._core")
    freeze_retries(monkeypatch)
    counts = {"wait": 0, "decision": 0}

    async def handler(request: web.Request) -> web.StreamResponse:
        if request.method == "POST":
            counts["wait"] += 1
            return json_response(offer_payload(origin, session="split-session", decision_secret=DECISION_SECRET))
        counts["decision"] += 1
        if counts["decision"] > 1:
            # A manual wait never carries an outcome: the second offer's
            # accept dispatches instead.
            return json_response(outcome_payload(origin=origin, session="split-session"))
        return problem_response("internal", 500, "boom")

    async with raw_api(handler) as (base, origin):
        session = await _wait_accept(base)

    assert session.session_id == "split-session"
    assert counts == {"wait": 2, "decision": 2}
    messages = [record.getMessage() for record in caplog.records]
    assert sum("Connect decision abandoned" in message for message in messages) == 1
    assert not any("Connect wait lost" in message for message in messages)


# ---------------------------------------------------------------------------
# Repeats of stored answers, transfer veto and the two-window horizon
# ---------------------------------------------------------------------------


async def test_repeat_after_answer_keeps_token_and_first_answer(
    monkeypatch: pytest.MonkeyPatch,
    fast_decision_repeats: None,
) -> None:
    freeze_retries(monkeypatch)
    # A short transfer lifetime makes the remaining ``expires_in`` visibly
    # smaller; a narrow retention margin keeps the stored answer reachable.
    async with ConnectStub(accept_window=5.0, transfer_lifetime=3.5, retention_margin=0.1) as stub:
        first, second, raw_offer, second_task = await _matched_pair(stub, first_role="writer")
        offer = _parse_offer(raw_offer, first.role)
        body = _build_decision_body("accept", reply={"r": "1"})

        decision = _decision_task(stub, offer, body=body)
        second_offer = await asyncio.wait_for(second_task, 3)
        await second.accept(second_offer)
        result = await asyncio.wait_for(decision, 3)
        assert isinstance(result, _DecisionDone)
        outcome = result.outcome
        assert outcome is not None and outcome.transfer is not None

        # The client uses the first successful answer exactly once.
        session = _session_from_outcome(
            outcome,
            stream_path=STREAM_PATH,
            connect_api_url=stub.connect_api_url,
            now=result.received_at or time.monotonic(),
        )
        data_outcome = make_outcome(
            "writer",
            session.url,
            token=session.token,
            expires_in=session.expires_in,
            stream_path=STREAM_PATH,
            session=session.session_id,
            connect_api_url=stub.connect_api_url,
            received_at=session.received_at,
        )
        async with AsyncWriter.open(data_outcome) as writer:
            await writer.write(b"one-shot")
        assert stub.data_token_uses[session.token] == 1

        await asyncio.sleep(1.1)  # let the retained expiry tick down
        repeat = await _run_decision(
            offer,
            "accept",
            received_at=asyncio.get_running_loop().time(),
            connect_api_url=stub.connect_api_url,
            body=body,
        )
        assert isinstance(repeat, _DecisionDone)
        assert repeat.outcome is not None and repeat.outcome.transfer is not None
        assert repeat.outcome.transfer.access_token == outcome.transfer.access_token
        assert repeat.outcome.transfer.expires_in < outcome.transfer.expires_in
        # The repeat did not replay the token.
        assert stub.data_token_uses[session.token] == 1


@pytest.mark.parametrize("veto_side", ["first", "second"])
@pytest.mark.parametrize("first_role", ["reader", "writer"])
async def test_transfer_veto_either_side_both_orders(
    monkeypatch: pytest.MonkeyPatch,
    fast_decision_repeats: None,
    first_role: str,
    veto_side: str,
) -> None:
    freeze_retries(monkeypatch)
    async with ConnectStub(accept_window=5.0) as stub:
        first, second, raw_offer, second_task = await _matched_pair(stub, first_role=first_role)
        offer = _parse_offer(raw_offer, first.role)

        first_body = (
            _build_decision_body("accept", transfer=False)
            if veto_side == "first"
            else _build_decision_body("accept", reply={"from": first.role})
        )
        first_task = _decision_task(stub, offer, body=first_body)

        second_offer = await asyncio.wait_for(second_task, 3)
        second_outcome = await second.accept(
            second_offer,
            reply={"from": second.role},
            transfer=False if veto_side == "second" else None,
        )
        first_result = await asyncio.wait_for(first_task, 3)

        assert isinstance(first_result, _DecisionDone)
        first_outcome = first_result.outcome
        assert first_outcome is not None
        assert first_outcome.transfer is None
        assert "transfer" not in second_outcome

        declined = core._public_outcome(
            first_outcome,
            stream_path=STREAM_PATH,
            connect_api_url=stub.connect_api_url,
            received_at=time.monotonic(),
        )
        assert declined.transfer is None

        class _DeclinedConnector:
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                pass

            async def wait(self, *, auto_confirm: bool = False) -> Any:
                return declined

        def open_data(outcome: Any) -> Any:
            raise AssertionError("a declined transfer must not open the data phase")

        monkeypatch.setattr(core, "Connector", _DeclinedConnector)
        with pytest.raises(PeerDeclinedTransferError):
            async with core._open_staged(
                STREAM_PATH,
                "read" if first_role == "reader" else "write",
                None,
                open_data,
                access_token=None,
                connect_timeout=None,
                connect_api_url=None,
                keepalive_interval=None,
                params=None,
                auto_confirm=True,
            ):
                pass


async def test_stalled_decision_is_bounded_by_the_2e_horizon() -> None:
    requests: list[str] = []
    release = asyncio.Event()

    async def handler(request: web.Request) -> web.Response:
        requests.append(request.raw_path)
        await release.wait()  # never answer; the client's read timeout fires
        return web.Response(status=200)

    async with raw_decision_api(handler) as origin:
        stalled = raw_offer(origin, session="stalled", expires_in=1)
        loop = asyncio.get_running_loop()
        started = loop.time()
        result = await _run_decision(
            stalled,
            "accept",
            received_at=started,
            connect_api_url=origin,
            body=b'{"reply":{"r":"1"}}',
        )
        elapsed = loop.time() - started
        release.set()

    assert isinstance(result, _DecisionAbandon)
    assert "horizon" in result.reason
    assert len(requests) == 1, "the PUT was not repeated after the horizon"
    # Read timeout is 2*E = 2 s; the next repeat would start past the horizon.
    assert 1.8 <= elapsed <= 3.5
