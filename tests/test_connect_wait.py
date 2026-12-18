# SPDX-License-Identifier: MIT
"""Connect wait-path tests for the Python client.

The in-process :mod:`tests.connect_stub` stub implements both sides of the
protocol.  These tests stop at the wait answer: they either inspect the
recorded wait request, drive ``Connector.wait()`` (and ``Offer.accept()`` with
the ``_run_decision`` seam monkeypatched), or exercise answers (problems,
auto-confirm outcomes) that complete the wait without a decision.  Faults the stub cannot
inject (missed heartbeats, truncated bodies, non-Connect 5xx pages) use raw
aiohttp handlers.

Timing-sensitive tests use short windows (a few hundred milliseconds) and the
stub's ``keepalive_min`` override so that heartbeats stay fast.
"""

from __future__ import annotations

import asyncio
import contextlib
import gzip
import json
import logging
from collections.abc import Mapping
from typing import Any

import aiohttp
import pytest
from aiohttp import web

import zebrastream.io._core as core
from tests._common import cancel, until
from tests._raw_connect import (
    freeze_retries,
    json_response,
    mode_for_role,
    offer_payload,
    origin_of,
    other_role,
    outcome_payload,
    problem_response,
    raw_api,
)
from tests._staged_helpers import make_connector
from tests._staged_helpers import wait_offer as _wait_offer
from tests.connect_stub import REDIRECT_302, ConnectStub, problem
from zebrastream.io._core import (
    MAX_REQUEST_BODY_BYTES,
    Connector,
    ConnectSession,
    Offer,
    Outcome,
    _build_wait_body,
    _ConnectBodyError,
    _Offer,
    _read_streamed_body,
)
from zebrastream.io._exceptions import (
    AuthenticationError,
    ConnectionFailedError,
    ConnectionTimeoutError,
    PeerRejectedError,
)

pytestmark = pytest.mark.anyio

PATH = "demo/stream"
STREAM_PATH = f"/{PATH}"
API_KEY = "stub-api-key"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _lower(headers: Mapping[str, str]) -> dict[str, str]:
    return {name.lower(): value for name, value in headers.items()}


async def _wait_auto(*args: Any, **kwargs: Any) -> Offer | Outcome:
    """One public auto-confirm wait: an outcome or a (liveness-only) offer."""
    return await make_connector(*args, **kwargs).wait(auto_confirm=True)


def _wait_task(
    stub: ConnectStub,
    mode: str = "read",
    *,
    keepalive_interval: int | None = 0,
    auto_confirm: bool = False,
    **kwargs: Any,
) -> asyncio.Task[Any]:
    call = _wait_auto if auto_confirm else _wait_offer
    return asyncio.create_task(
        call(
            STREAM_PATH,
            mode,
            API_KEY,
            connect_api_url=stub.connect_api_url,
            keepalive_interval=keepalive_interval,
            **kwargs,
        )
    )


def _decision_done(offer: _Offer) -> core._DecisionDone:
    """A fake successful accept outcome for a patched ``_run_decision``."""
    return core._DecisionDone(
        core._Outcome(
            session=offer.session,
            role=offer.role,
            transfer=core._Transfer(
                url="http://127.0.0.1/data?mode=read",
                access_token="transfer-token",
                expires_in=60,
            ),
        )
    )


def _expired_response(**headers: str) -> web.Response:
    return json_response({"status": 200, "state": "expired"}, **headers)


async def _write_streamed(
    request: web.Request,
    body: bytes = b"",
    *,
    interval: float = 0.1,
    delay: float = 0.0,
    extra_headers: Mapping[str, str] | None = None,
) -> web.StreamResponse:
    """Answer a wait as a streamed 200 (one registration newline + *body*)."""
    headers = {"zebrastream-keepalive": f"{interval:g}", **dict(extra_headers or {})}
    response = web.StreamResponse(status=200, headers=headers)
    response.content_type = "application/json"
    await response.prepare(request)
    await response.write(b"\n")
    if delay:
        await asyncio.sleep(delay)
    if body:
        with contextlib.suppress(Exception):
            await response.write(body)
    with contextlib.suppress(Exception):
        await response.write_eof()
    return response


class _SleepRecorder:
    """Stand-in for the ``asyncio`` module used inside ``_core``.

    Everything except ``sleep`` delegates to the real module, so retry delays
    can be asserted without actually waiting for them.
    """

    def __init__(self) -> None:
        self.delays: list[float] = []

    def __getattr__(self, name: str) -> Any:
        return getattr(asyncio, name)

    async def sleep(self, delay: float) -> None:
        self.delays.append(delay)


def _record_sleeps(monkeypatch: pytest.MonkeyPatch) -> _SleepRecorder:
    recorder = _SleepRecorder()
    monkeypatch.setattr(core, "asyncio", recorder)
    return recorder


# ---------------------------------------------------------------------------
# Request shape
# ---------------------------------------------------------------------------


async def test_wait_request_shape_is_post() -> None:
    params = {"proto": "job/1", "label": "héllo"}
    async with ConnectStub(accept_window=2.0) as stub:
        task = _wait_task(
            stub,
            "read",
            keepalive_interval=30,
            connect_timeout=30,
            params=params,
            auto_confirm=True,
        )
        await until(lambda: len(stub.wait_requests) >= 1)
        record = stub.wait_requests[0]
        await cancel(task)

    assert record.method == "POST"
    assert record.stream == STREAM_PATH
    assert record.path == PATH

    # Exactly the wait controls; no legacy format/accept_format/redirect and
    # no credential in the URL.
    assert set(record.query) == {"mode", "confirm", "keepalive", "timeout"}
    assert record.query["mode"] == ["read"]
    assert record.query["confirm"] == ["auto"]
    assert record.query["keepalive"] == ["30"]
    assert int(record.query["timeout"][0]) >= 1
    assert "access_token" not in record.query

    headers = _lower(record.headers)
    assert headers["accept-encoding"] == "identity"
    assert headers["authorization"] == f"Bearer {API_KEY}"
    assert headers["accept"] == "application/json, application/problem+json"
    assert headers["content-type"] == "application/json"
    assert API_KEY not in record.path
    assert API_KEY not in json.dumps(record.query)
    assert "accesstoken" not in json.dumps(record.query).lower()

    expected = json.dumps({"params": params}, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    assert record.body == expected
    assert b" " not in record.body
    assert "héllo".encode() in record.body


async def test_wait_request_path_ends_in_literal_wait_verb() -> None:
    """The verb suffix is on the raw wire path, unencoded, with ``confirm``."""
    seen: list[web.Request] = []

    async def handler(request: web.Request) -> web.StreamResponse:
        seen.append(request)
        return json_response(
            offer_payload(f"{origin_of(request)}/v0", session="session-1", expires_in=30, decision_secret="t")
        )

    async with raw_api(handler) as (base, _):
        offer = await _wait_offer(
            stream_path=STREAM_PATH,
            mode="read",
            access_token="key",
            connect_timeout=2,
            connect_api_url=base,
            keepalive_interval=0,
        )

    assert offer.session == "session-1"
    assert len(seen) == 1
    raw_path = seen[0].raw_path.split("?", 1)[0]
    assert raw_path == f"/v0/{PATH}:wait"
    assert "%3A" not in seen[0].raw_path
    assert seen[0].query["confirm"] == "manual"
    assert "ack" not in seen[0].query


async def test_wait_without_params_has_no_body_and_no_content_type() -> None:
    async with ConnectStub(accept_window=2.0) as stub:
        task = _wait_task(stub, "write", keepalive_interval=0, connect_timeout=10)
        await until(lambda: len(stub.wait_requests) >= 1)
        record = stub.wait_requests[0]
        await cancel(task)

    assert set(record.query) == {"mode", "confirm", "timeout"}
    assert record.query["mode"] == ["write"]
    # confirm is always sent explicitly, even its default.
    assert record.query["confirm"] == ["manual"]
    assert record.body == b""
    headers = _lower(record.headers)
    assert "content-type" not in headers
    assert headers["accept-encoding"] == "identity"


async def test_params_body_cap_boundary_and_utf8_counting() -> None:
    base = _build_wait_body({"k": ""})
    assert base is not None
    filler = MAX_REQUEST_BODY_BYTES - len(base)
    assert filler > 0

    # A non-ASCII value counts its UTF-8 bytes, not its characters.
    pairs = filler // 2
    remainder = filler % 2
    value = "é" * pairs + "a" * remainder
    assert len(value.encode("utf-8")) == filler
    assert len(value) < filler

    params = {"k": value}
    body = _build_wait_body(params)
    assert body is not None and len(body) == MAX_REQUEST_BODY_BYTES

    async with ConnectStub(accept_window=2.0) as stub:
        task = _wait_task(stub, "read", keepalive_interval=0, connect_timeout=10, params=params)
        await until(lambda: len(stub.wait_requests) >= 1)
        record = stub.wait_requests[0]
        await cancel(task)

    assert len(record.body) == MAX_REQUEST_BODY_BYTES

    # One byte more is an SDK usage error, raised before any request.
    over = {"k": value + "a"}
    with pytest.raises(ValueError, match="request body is 4097 bytes, over the 4096-byte cap"):
        _build_wait_body(over)

    async with ConnectStub(accept_window=2.0) as stub:
        with pytest.raises(ValueError):
            await _wait_offer(
                stream_path=STREAM_PATH,
                mode="read",
                access_token=API_KEY,
                connect_timeout=10,
                connect_api_url=stub.connect_api_url,
                keepalive_interval=0,
                params=over,
            )
        assert stub.wait_requests == []


@pytest.mark.parametrize(
    "params",
    [
        {"Bad": "value"},
        {"zs.reserved": "value"},
        {"k": 1},
        {"k": None},
    ],
    ids=["uppercase-key", "reserved-prefix", "int-value", "none-value"],
)
async def test_invalid_params_raise_value_error_before_any_request(params: dict[str, Any]) -> None:
    async with ConnectStub(accept_window=2.0) as stub:
        with pytest.raises(ValueError):
            await _wait_offer(
                stream_path=STREAM_PATH,
                mode="read",
                access_token=API_KEY,
                connect_timeout=10,
                connect_api_url=stub.connect_api_url,
                keepalive_interval=0,
                params=params,  # type: ignore[arg-type]
            )
        assert stub.wait_requests == []


@pytest.mark.parametrize(
    "kwargs",
    [
        {"stream_path": ""},
        {"stream_path": "no-leading-slash"},
        {"stream_path": "/trailing/"},
        {"mode": "await-reader"},
        {"mode": "rx"},
        {"keepalive_interval": -1},
    ],
    ids=["empty-path", "no-slash", "trailing-slash", "pre1-mode", "bad-mode", "negative-keepalive"],
)
async def test_invalid_arguments_are_value_errors(kwargs: dict[str, Any]) -> None:
    call: dict[str, Any] = {
        "stream_path": STREAM_PATH,
        "mode": "read",
        "access_token": API_KEY,
        "connect_timeout": 1,
        "connect_api_url": "http://127.0.0.1:1/v0",
        "keepalive_interval": 0,
    }
    call.update(kwargs)
    with pytest.raises(ValueError):
        await _wait_offer(**call)


# ---------------------------------------------------------------------------
# Offers and the decision seam
# ---------------------------------------------------------------------------


async def test_manual_offer_is_passed_to_decision(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}

    async def decision(offer: _Offer, kind: str, **kwargs: Any) -> core._DecisionDone:
        captured["offer"] = offer
        captured["kind"] = kind
        captured["kwargs"] = kwargs
        return _decision_done(offer)

    monkeypatch.setattr(core, "_run_decision", decision)

    async with ConnectStub(accept_window=2.0) as stub:
        reader = _wait_task(
            stub,
            "read",
            keepalive_interval=0,
            connect_timeout=5,
            params={"proto": "job/1"},
            auto_confirm=False,
        )
        await until(lambda: len(stub.wait_requests) >= 1)
        writer = stub.peer("writer", PATH, keepalive=0, params={"proto": "job/1"}, confirm="manual")
        writer_task = asyncio.create_task(writer.wait())

        staged = await asyncio.wait_for(reader, 3)
        outcome = await staged.accept()
        await cancel(writer_task)

    offer = captured["offer"]
    assert isinstance(offer, _Offer)
    assert captured["kind"] == "accept"
    assert captured["kwargs"]["body"] is None
    assert captured["kwargs"]["received_at"] <= asyncio.get_running_loop().time()
    assert offer.role == "reader"
    assert offer.peer_role == "writer"
    assert offer.accept_url
    assert offer.reject_url is not None
    assert offer.peer_params == {"proto": "job/1"}
    assert staged.peer_params == {"proto": "job/1"}
    assert outcome.transfer is not None
    assert outcome.transfer.session_id == offer.session


async def test_liveness_only_offer_is_passed_through(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}

    async def decision(offer: _Offer, kind: str, **kwargs: Any) -> core._DecisionDone:
        captured["offer"] = offer
        captured["kind"] = kind
        captured["kwargs"] = kwargs
        return _decision_done(offer)

    monkeypatch.setattr(core, "_run_decision", decision)

    # A stale auto peer receives the liveness-only offer (no ``reject``).
    async with ConnectStub(accept_window=0.2, keepalive_min=0.05) as stub:
        reader = _wait_task(
            stub,
            "read",
            keepalive_interval=30,
            connect_timeout=5,
            auto_confirm=True,
        )
        await until(lambda: len(stub.wait_requests) >= 1)
        await asyncio.sleep(0.35)  # age the wait past E
        writer = stub.peer("writer", PATH, keepalive=0, confirm="manual")
        writer_task = asyncio.create_task(writer.wait())

        answer = await asyncio.wait_for(reader, 3)
        assert isinstance(answer, Offer)
        outcome = await answer.accept()
        await cancel(writer_task)

    offer = captured["offer"]
    assert isinstance(offer, _Offer)
    assert captured["kind"] == "accept"
    assert captured["kwargs"]["body"] is None  # a liveness-only accept is body-less
    assert offer.role == "reader"
    assert offer.accept_url
    assert offer.reject_url is None
    assert outcome.transfer is not None
    assert outcome.transfer.session_id == offer.session


async def test_outcome_on_wait_without_transfer_is_peer_declined() -> None:
    async with ConnectStub(accept_window=2.0) as stub:
        reader = _wait_task(
            stub,
            "read",
            keepalive_interval=0,
            connect_timeout=5,
            auto_confirm=True,
        )
        await until(lambda: len(stub.wait_requests) >= 1)
        # A manual counterpart vetoes the transfer; the auto reader's implied
        # consent cannot, so its wait ends with a veto outcome (no ``transfer``).
        writer = stub.peer("writer", PATH, keepalive=0, confirm="manual")
        offer = await asyncio.wait_for(writer.wait(), 3)
        writer_accept = asyncio.create_task(writer.accept(offer, transfer=False))

        answer = await asyncio.wait_for(reader, 3)
        writer_outcome = await asyncio.wait_for(writer_accept, 3)

    assert isinstance(answer, Outcome)
    assert answer.transfer is None
    assert answer.role == "reader"
    assert writer_outcome["state"] == "dispatched"
    assert "transfer" not in writer_outcome


async def test_outcome_on_wait_with_transfer_builds_session() -> None:
    transfer_url = "http://127.0.0.1:1/data?mode=read&session=s1"

    async def handler(request: web.Request) -> web.StreamResponse:
        assert request.method == "POST"
        return json_response(
            {
                "status": 200,
                "state": "dispatched",
                "session": "session-1",
                "role": "reader",
                "peer": {
                    "role": "writer",
                    "params": {"proto": "job/1"},
                    "reply": {"offset": "0"},
                },
                "transfer": {
                    "url": transfer_url,
                    "access_token": "transfer-token",
                    "expires_in": 600,
                },
            }
        )

    async with raw_api(handler) as (base, _):
        loop = asyncio.get_running_loop()
        before = loop.time()
        outcome = await _wait_auto(
            stream_path=STREAM_PATH,
            mode="read",
            access_token="key",
            connect_timeout=2,
            connect_api_url=base,
            keepalive_interval=0,
        )
        after = loop.time()

    assert isinstance(outcome, Outcome)
    session = outcome.transfer
    assert isinstance(session, ConnectSession)
    assert session.url == transfer_url
    assert session.token == "transfer-token"
    assert session.expires_in == 600
    assert session.session_id == "session-1"
    assert session.peer_params == {"proto": "job/1"}
    assert session.peer_reply == {"offset": "0"}
    assert before <= session.received_at <= after
    assert session.remaining(loop.time()) > 0


# ---------------------------------------------------------------------------
# Problems on the wait
# ---------------------------------------------------------------------------


async def test_replaced_is_final_and_does_not_re_wait() -> None:
    async with ConnectStub(accept_window=2.0) as stub:
        first = _wait_task(stub, "read", keepalive_interval=0, connect_timeout=5)
        await until(lambda: len(stub.wait_requests) >= 1)
        second = _wait_task(stub, "read", keepalive_interval=0, connect_timeout=5)

        with pytest.raises(ConnectionFailedError) as excinfo:
            await asyncio.wait_for(first, 3)
        error = excinfo.value
        assert error.error_code == "replaced"
        assert "second concurrent instance" in str(error)

        assert len(stub.wait_requests) == 2
        await asyncio.sleep(0.2)
        assert len(stub.wait_requests) == 2  # no automatic re-wait
        await cancel(second)


@pytest.mark.parametrize(
    ("token", "expected_status"),
    [(API_KEY + "-wrong", 401), (None, 403)],
    ids=["unauthorized", "forbidden"],
)
async def test_wait_authentication_failures(token: str | None, expected_status: int) -> None:
    async with ConnectStub(accept_window=2.0) as stub:
        with pytest.raises(AuthenticationError) as excinfo:
            await _wait_offer(
                stream_path=STREAM_PATH,
                mode="read",
                access_token=token,
                connect_timeout=2,
                connect_api_url=stub.connect_api_url,
                keepalive_interval=0,
            )
    assert excinfo.value.status_code == expected_status


async def test_internal_before_establishment_is_final() -> None:
    async with ConnectStub(accept_window=2.0) as stub:
        stub.queue_wait_action(problem("internal", 500))
        with pytest.raises(ConnectionFailedError) as excinfo:
            await _wait_offer(
                stream_path=STREAM_PATH,
                mode="read",
                access_token=API_KEY,
                connect_timeout=2,
                connect_api_url=stub.connect_api_url,
                keepalive_interval=0,
            )
        assert excinfo.value.error_code == "internal"
        assert len(stub.wait_requests) == 1


async def test_invalid_request_wait_404_is_final_and_not_retried() -> None:
    """A 404 ``invalid-request`` means a wrong URL: final, no fresh wait."""
    async with ConnectStub(accept_window=2.0) as stub:
        stub.queue_wait_action(problem("invalid-request", 404))
        with pytest.raises(ConnectionFailedError) as excinfo:
            await _wait_offer(
                stream_path=STREAM_PATH,
                mode="read",
                access_token=API_KEY,
                connect_timeout=2,
                connect_api_url=stub.connect_api_url,
                keepalive_interval=0,
            )
        assert excinfo.value.error_code == "invalid-request"
        assert len(stub.wait_requests) == 1


async def test_redirect_is_not_followed() -> None:
    async with ConnectStub(accept_window=2.0) as stub:
        stub.queue_wait_action(REDIRECT_302)
        with pytest.raises(ConnectionFailedError) as excinfo:
            await _wait_offer(
                stream_path=STREAM_PATH,
                mode="read",
                access_token=API_KEY,
                connect_timeout=2,
                connect_api_url=stub.connect_api_url,
                keepalive_interval=0,
            )
        assert excinfo.value.status == 302
        assert len(stub.wait_requests) == 1


# ---------------------------------------------------------------------------
# Timeouts and heartbeat/liveness accounting
# ---------------------------------------------------------------------------


async def test_overall_deadline_raises_connection_timeout() -> None:
    async with ConnectStub(accept_window=2.0) as stub:
        with pytest.raises(ConnectionTimeoutError):
            await asyncio.wait_for(
                _wait_offer(
                    stream_path=STREAM_PATH,
                    mode="read",
                    access_token=API_KEY,
                    connect_timeout=0.3,
                    connect_api_url=stub.connect_api_url,
                    keepalive_interval=0,
                ),
                3,
            )


async def test_expired_at_sent_timeout_is_a_connection_timeout() -> None:
    async def handler(request: web.Request) -> web.StreamResponse:
        sent_timeout = request.query.get("timeout", "0")
        return _expired_response(**{"zebrastream-timeout": sent_timeout})

    async with raw_api(handler) as (base, _):
        with pytest.raises(ConnectionTimeoutError):
            await _wait_offer(
                stream_path=STREAM_PATH,
                mode="read",
                access_token="key",
                connect_timeout=5,
                connect_api_url=base,
                keepalive_interval=0,
            )


async def test_server_timeout_cap_reconnects() -> None:
    async with ConnectStub(accept_window=2.0, timeout_cap=0.2) as stub:
        task = _wait_task(stub, "read", keepalive_interval=0, connect_timeout=None)
        await until(lambda: len(stub.wait_requests) >= 2, timeout=3)
        await cancel(task)

    assert stub.wait_requests[0].timeout is None


async def test_stub_expired_at_sent_timeout_is_connection_timeout() -> None:
    """The server honours our (floored) timeout: a genuine overall timeout."""
    async with ConnectStub(accept_window=2.0, timeout_cap=1) as stub:
        with pytest.raises(ConnectionTimeoutError):
            await _wait_offer(
                stream_path=STREAM_PATH,
                mode="read",
                access_token=API_KEY,
                connect_timeout=1.2,
                connect_api_url=stub.connect_api_url,
                keepalive_interval=0,
            )

    assert len(stub.wait_requests) == 1
    # Send floor(remaining), not ceil(remaining)+1.
    assert stub.wait_requests[0].timeout == 1


async def test_expired_without_cap_header_before_deadline_reconnects(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An early ``expired`` proves a server cap even with no header."""
    monkeypatch.setattr(core, "MIN_RECONNECT_INTERVAL", 0.01)
    calls: list[web.Request] = []

    async def handler(request: web.Request) -> web.StreamResponse:
        calls.append(request)
        if len(calls) == 1:
            # No ``zebrastream-timeout`` header: only the early arrival (well
            # before connect_timeout) is evidence of a server-side cap.
            return _expired_response()
        return json_response(
            offer_payload(f"{origin_of(request)}/v0", session="session-1", expires_in=30, decision_secret="t")
        )

    async with raw_api(handler) as (base, _):
        offer = await _wait_offer(
            stream_path=STREAM_PATH,
            mode="read",
            access_token="key",
            connect_timeout=5,
            connect_api_url=base,
            keepalive_interval=0,
        )

    assert offer.session == "session-1"
    assert len(calls) == 2


async def test_expired_with_header_below_sent_timeout_reconnects(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cap below the timeout we sent means a server cap: re-wait uncounted."""
    monkeypatch.setattr(core, "MIN_RECONNECT_INTERVAL", 0.01)
    calls: list[web.Request] = []

    async def handler(request: web.Request) -> web.StreamResponse:
        calls.append(request)
        if len(calls) == 1:
            return _expired_response(**{"zebrastream-timeout": "1"})
        return json_response(
            offer_payload(f"{origin_of(request)}/v0", session="session-1", expires_in=30, decision_secret="t")
        )

    async with raw_api(handler) as (base, _):
        offer = await _wait_offer(
            stream_path=STREAM_PATH,
            mode="read",
            access_token="key",
            connect_timeout=5,
            connect_api_url=base,
            keepalive_interval=0,
        )

    assert offer.session == "session-1"
    assert len(calls) == 2


async def test_streamed_expired_is_a_connection_timeout() -> None:
    """An expired final record on a streamed wait maps to a timeout error."""
    async with ConnectStub(accept_window=2.0, timeout_cap=1) as stub:
        with pytest.raises(ConnectionTimeoutError):
            await _wait_offer(
                stream_path=STREAM_PATH,
                mode="read",
                access_token=API_KEY,
                connect_timeout=1.2,
                connect_api_url=stub.connect_api_url,
                keepalive_interval=1,
            )


async def test_adjusted_timeout_is_logged_once_and_times_out_locally(
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A sub-5-second timeout is raised by the server; the local bound wins."""
    monkeypatch.setattr(core, "WAIT_DEADLINE_SLACK", 0.2)
    caplog.set_level(logging.INFO, logger="zebrastream.io._core")
    async with ConnectStub(accept_window=2.0, min_timeout=5) as stub:
        with pytest.raises(ConnectionTimeoutError):
            await _wait_offer(
                stream_path=STREAM_PATH,
                mode="read",
                access_token=API_KEY,
                connect_timeout=1.2,
                connect_api_url=stub.connect_api_url,
                keepalive_interval=1,
            )

    messages = [record.message for record in caplog.records if "adjusted timeout" in record.message]
    assert messages == ["Connect server adjusted timeout from 1 s to 5 s"]


async def test_offer_within_deadline_slack_is_delivered(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A boundary offer arriving after ``remaining`` is still decided."""
    captured: dict[str, core._Offer] = {}

    async def decision(offer: core._Offer, kind: str, **kwargs: Any) -> core._DecisionDone:
        captured["offer"] = offer
        return _decision_done(offer)

    monkeypatch.setattr(core, "_run_decision", decision)

    async def handler(request: web.Request) -> web.StreamResponse:
        # Past the 0.2 s deadline but inside WAIT_DEADLINE_SLACK (2 s).
        await asyncio.sleep(0.35)
        return json_response(
            offer_payload(f"{origin_of(request)}/v0", session="late-session", expires_in=30, decision_secret="t")
        )

    async with raw_api(handler) as (base, _):
        staged = await _wait_offer(
            stream_path=STREAM_PATH,
            mode="read",
            access_token="key",
            connect_timeout=0.2,
            connect_api_url=base,
            keepalive_interval=0,
        )
        outcome = await staged.accept()

    assert captured["offer"].session == "late-session"
    assert staged.session == "late-session"
    assert outcome.transfer is not None
    assert outcome.transfer.session_id == "late-session"


async def test_wait_path_keeps_dot_segments_literal() -> None:
    """``.``/``..`` path segments must reach the server unchanged."""
    raw_paths: list[str] = []

    async def handler(request: web.Request) -> web.StreamResponse:
        raw_paths.append(request.raw_path)
        return json_response(
            offer_payload(f"{origin_of(request)}/v0", session="session-1", expires_in=30, decision_secret="t")
        )

    async with raw_api(handler) as (base, _):
        offer = await _wait_offer(
            stream_path="/a/../b/./c",
            mode="read",
            access_token="key",
            connect_timeout=2,
            connect_api_url=base,
            keepalive_interval=0,
        )

    assert offer.session == "session-1"
    assert len(raw_paths) == 1
    assert raw_paths[0].startswith("/v0/a/../b/./c:wait?")
    assert "mode=read" in raw_paths[0]


async def test_wait_path_keeps_trailing_dotdot_segment_literal() -> None:
    """A trailing ``..`` segment precedes the literal ``:wait`` byte for byte."""
    raw_paths: list[str] = []

    async def handler(request: web.Request) -> web.StreamResponse:
        raw_paths.append(request.raw_path)
        return json_response(
            offer_payload(f"{origin_of(request)}/v0", session="session-1", expires_in=30, decision_secret="t")
        )

    async with raw_api(handler) as (base, _):
        offer = await _wait_offer(
            stream_path="/../..",
            mode="read",
            access_token="key",
            connect_timeout=2,
            connect_api_url=base,
            keepalive_interval=0,
        )

    assert offer.session == "session-1"
    assert len(raw_paths) == 1
    assert raw_paths[0].startswith("/v0/../..:wait?")
    assert "%2E" not in raw_paths[0] and "%3A" not in raw_paths[0]
    assert "mode=read" in raw_paths[0]


async def test_streamed_content_encoding_disables_per_byte_deadline(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A compressed streamed wait warns and reads without the deadline."""
    caplog.set_level(logging.WARNING, logger="zebrastream.io._core")
    monkeypatch.setattr(core, "KEEPALIVE_DEADLINE_SLACK", 0.05)

    async def handler(request: web.Request) -> web.StreamResponse:
        body = gzip.compress(
            b"\n"
            + json.dumps(
                offer_payload(f"{origin_of(request)}/v0", session="session-1", expires_in=30, decision_secret="t")
            ).encode()
        )
        response = web.StreamResponse(
            status=200,
            headers={
                "zebrastream-keepalive": "0.05",
                "Content-Encoding": "gzip",
            },
        )
        response.content_type = "application/json"
        await response.prepare(request)
        # With a 2*0.05+0.05 = 0.15 s per-byte deadline this would fail; it
        # arrives at 0.4 s and must still be accepted.
        await asyncio.sleep(0.4)
        with contextlib.suppress(Exception):
            await response.write(body)
            await response.write_eof()
        return response

    async with raw_api(handler) as (base, _):
        offer = await _wait_offer(
            stream_path=STREAM_PATH,
            mode="read",
            access_token="key",
            connect_timeout=5,
            connect_api_url=base,
            keepalive_interval=30,
        )

    assert offer.session == "session-1"
    warnings = [record.getMessage() for record in caplog.records if record.levelno >= logging.WARNING]
    assert any("Content-Encoding" in message for message in warnings), warnings


@pytest.mark.parametrize(("requested", "effective"), [(1, 10.0), (1000, 300.0)])
async def test_keepalive_is_clamped_from_header_not_request(
    monkeypatch: pytest.MonkeyPatch,
    requested: int,
    effective: float,
) -> None:
    calls: list[float] = []
    real_deadline = core._keepalive_deadline

    def spy(clamped: float) -> float:
        calls.append(clamped)
        return real_deadline(clamped)

    monkeypatch.setattr(core, "_keepalive_deadline", spy)

    async with ConnectStub(accept_window=2.0) as stub:
        task = _wait_task(stub, "read", keepalive_interval=requested, connect_timeout=30)
        await until(lambda: len(calls) >= 1)
        assert calls[0] == effective
        await cancel(task)

    assert stub.wait_requests[0].keepalive == requested
    assert stub.wait_requests[0].effective_keepalive == effective


async def test_response_without_keepalive_header_has_no_per_byte_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Requested heartbeats but no response header: no per-byte deadline."""
    calls: list[float] = []
    seen: list[web.Request] = []

    def spy(effective: float) -> float:
        calls.append(effective)
        return core._keepalive_deadline(effective)

    monkeypatch.setattr(core, "_keepalive_deadline", spy)

    async def handler(request: web.Request) -> web.StreamResponse:
        seen.append(request)
        # HTTP 200 but deliberately no ``zebrastream-keepalive`` header, so
        # there is no heartbeat contract whatever was requested.
        return json_response(
            offer_payload(f"{origin_of(request)}/v0", session="session-1", expires_in=30, decision_secret="t")
        )

    async with raw_api(handler) as (base, _):
        offer = await _wait_offer(
            stream_path=STREAM_PATH,
            mode="read",
            access_token="key",
            connect_timeout=5,
            connect_api_url=base,
            keepalive_interval=30,
        )

    assert offer.session == "session-1"
    assert len(seen) == 1
    assert seen[0].query["keepalive"] == "30"
    assert calls == []  # no per-byte deadline without the authoritative header


async def test_streamed_503_honours_retry_after_from_body_headers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A server hint is never jittered; freeze jitter and record the sleep so
    # the test does not actually wait 2 s.
    monkeypatch.setattr(core, "_jitter", lambda: 1.0)
    sleeps = _record_sleeps(monkeypatch)

    async with ConnectStub(accept_window=2.0) as stub:
        stub.queue_wait_action(problem("unavailable", 503, headers={"retry-after": "2"}, streamed=True))
        task = _wait_task(stub, "read", keepalive_interval=30, connect_timeout=10)
        try:
            await until(lambda: len(stub.wait_requests) >= 2, timeout=3)
        finally:
            await cancel(task)

    assert stub.wait_requests[0].streamed is True
    assert len(stub.wait_requests) == 2
    assert sleeps.delays and sleeps.delays[0] >= 2.0


async def test_truncated_streamed_body_is_a_body_error() -> None:
    async def handler(request: web.Request) -> web.StreamResponse:
        response = web.StreamResponse(status=200, headers={"zebrastream-keepalive": "10"})
        response.content_type = "application/json"
        await response.prepare(request)
        await response.write(b"\n")  # register, then close without a record
        await response.write_eof()
        return response

    async with raw_api(handler) as (base, _):
        async with aiohttp.ClientSession() as http:
            async with http.post(
                base + STREAM_PATH,
                params={"mode": "read", "confirm": "manual", "keepalive": "30"},
                headers={"Accept-Encoding": "identity"},
                allow_redirects=False,
            ) as response:
                with pytest.raises(_ConnectBodyError):
                    await _read_streamed_body(
                        response,
                        asyncio.get_running_loop().time(),
                        10.0,
                        lambda: None,
                    )


# ---------------------------------------------------------------------------
# Reconnect and liveness cases
# ---------------------------------------------------------------------------


async def test_missed_heartbeat_reconnects_and_later_wait_succeeds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(core, "KEEPALIVE_DEADLINE_SLACK", 0.05)
    monkeypatch.setattr(core, "MIN_RECONNECT_INTERVAL", 0.01)
    monkeypatch.setattr(core, "RETRY_BACKOFF_STEP", 0.01)
    calls: list[web.Request] = []

    async def handler(request: web.Request) -> web.StreamResponse:
        calls.append(request)
        if len(calls) == 1:
            # Headers establish the wait, then no byte for longer than
            # 2*0.05 + 0.05 = 0.15 s.
            return await _write_streamed(request, interval=0.05, delay=0.3)
        return json_response(
            offer_payload(f"{origin_of(request)}/v0", session="session-1", expires_in=30, decision_secret="t")
        )

    async with raw_api(handler) as (base, _):
        offer = await _wait_offer(
            stream_path=STREAM_PATH,
            mode="read",
            access_token="key",
            connect_timeout=5,
            connect_api_url=base,
            keepalive_interval=30,
        )

    assert offer.session == "session-1"
    assert len(calls) == 2


async def test_truncated_body_after_established_wait_reconnects(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(core, "MIN_RECONNECT_INTERVAL", 0.01)
    monkeypatch.setattr(core, "RETRY_BACKOFF_STEP", 0.01)
    calls: list[web.Request] = []

    async def handler(request: web.Request) -> web.StreamResponse:
        calls.append(request)
        if len(calls) == 1:
            return await _write_streamed(request, b'{"status": 200, "state": "matched"', interval=0.5)
        return json_response(
            offer_payload(f"{origin_of(request)}/v0", session="session-1", expires_in=30, decision_secret="t")
        )

    async with raw_api(handler) as (base, _):
        offer = await _wait_offer(
            stream_path=STREAM_PATH,
            mode="read",
            access_token="key",
            connect_timeout=5,
            connect_api_url=base,
            keepalive_interval=30,
        )

    assert offer.session == "session-1"
    assert len(calls) == 2


async def test_plain_502_after_established_is_retried_before_established_is_final(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(core, "MIN_RECONNECT_INTERVAL", 0.01)
    monkeypatch.setattr(core, "RETRY_BACKOFF_STEP", 0.01)

    async def after_handler(request: web.Request) -> web.StreamResponse:
        calls.append(request)
        if len(calls) == 1:
            # Established (streamed headers), then the body ends empty.
            return await _write_streamed(request, interval=0.5)
        if len(calls) == 2:
            return web.Response(status=502, text="Bad Gateway")
        return json_response(
            offer_payload(f"{origin_of(request)}/v0", session="session-1", expires_in=30, decision_secret="t")
        )

    calls: list[web.Request] = []
    async with raw_api(after_handler) as (base, _):
        offer = await _wait_offer(
            stream_path=STREAM_PATH,
            mode="read",
            access_token="key",
            connect_timeout=5,
            connect_api_url=base,
            keepalive_interval=30,
        )

    assert offer.session == "session-1"
    assert len(calls) == 3

    async def before_handler(request: web.Request) -> web.StreamResponse:
        calls_before.append(request)
        return web.Response(status=502, text="Bad Gateway")

    calls_before: list[web.Request] = []
    async with raw_api(before_handler) as (base, _):
        with pytest.raises(ConnectionFailedError) as excinfo:
            await _wait_offer(
                stream_path=STREAM_PATH,
                mode="read",
                access_token="key",
                connect_timeout=5,
                connect_api_url=base,
                keepalive_interval=0,
            )

    assert excinfo.value.status == 502
    assert len(calls_before) == 1  # before establishment a 502 is final


async def test_internal_after_established_retries_with_slow_backoff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(core, "_jitter", lambda: 1.0)
    sleeps = _record_sleeps(monkeypatch)
    calls: list[web.Request] = []
    internal = {
        "status": 500,
        "type": "urn:zebrastream:problem:internal",
        "title": "Error",
        "detail": "boom",
    }

    async def handler(request: web.Request) -> web.StreamResponse:
        calls.append(request)
        if len(calls) == 1:
            return await _write_streamed(request, json.dumps(internal).encode(), interval=0.5)
        return json_response(
            offer_payload(f"{origin_of(request)}/v0", session="session-1", expires_in=30, decision_secret="t")
        )

    async with raw_api(handler) as (base, _):
        offer = await _wait_offer(
            stream_path=STREAM_PATH,
            mode="read",
            access_token="key",
            connect_timeout=10,
            connect_api_url=base,
            keepalive_interval=30,
        )

    assert offer.session == "session-1"
    assert len(calls) == 2
    # Never reconnect faster than about once per second.
    assert sleeps.delays and sleeps.delays[0] >= 1.0


async def test_outage_budget_exhaustion_reports_retry_count(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(core, "MAX_FAILURE_DURATION", 0.02)
    monkeypatch.setattr(core, "MIN_RECONNECT_INTERVAL", 0.01)
    monkeypatch.setattr(core, "RETRY_BACKOFF_STEP", 0.01)
    calls: list[web.Request] = []

    async def handler(request: web.Request) -> web.StreamResponse:
        calls.append(request)
        if len(calls) == 1:
            return await _write_streamed(request, interval=0.5)
        return web.Response(status=502, text="Bad Gateway")

    async with raw_api(handler) as (base, _):
        with pytest.raises(ConnectionFailedError) as excinfo:
            await _wait_offer(
                stream_path=STREAM_PATH,
                mode="read",
                access_token="key",
                connect_timeout=5,
                connect_api_url=base,
                keepalive_interval=30,
            )

    error = excinfo.value
    assert error.retries > 0
    assert "budget" in str(error).lower()
    assert len(calls) < 40  # the budget stops the loop


async def test_retry_counters_reset_after_a_healthy_heartbeat(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(core, "MIN_RECONNECT_INTERVAL", 0.01)
    monkeypatch.setattr(core, "RETRY_BACKOFF_STEP", 0.01)
    caplog.set_level(logging.WARNING, logger="zebrastream.io._core")
    calls: list[web.Request] = []

    async def handler(request: web.Request) -> web.StreamResponse:
        calls.append(request)
        number = len(calls)
        if number <= 2:
            # Established, then cut before any heartbeat interval (0.5 s).
            return await _write_streamed(request, interval=0.5)
        if number == 3:
            # The second newline arrives after one effective interval, which
            # proves health and resets the retry counter.
            return await _write_streamed(request, b"\n", interval=0.5, delay=0.55)
        return json_response(
            offer_payload(f"{origin_of(request)}/v0", session="session-1", expires_in=30, decision_secret="t")
        )

    async with raw_api(handler) as (base, _):
        offer = await _wait_offer(
            stream_path=STREAM_PATH,
            mode="read",
            access_token="key",
            connect_timeout=10,
            connect_api_url=base,
            keepalive_interval=30,
        )

    assert offer.session == "session-1"
    reconnect_logs = [record.getMessage() for record in caplog.records if "reconnecting" in record.getMessage()]
    attempts = [int(line.rsplit("(attempt ", 1)[1].rstrip(")")) for line in reconnect_logs if "(attempt " in line]
    assert attempts[:3] == [1, 2, 1], reconnect_logs


# ---------------------------------------------------------------------------
# Retry-After on a wait and streamed rejection headers
# ---------------------------------------------------------------------------


async def test_retry_after_is_honoured_on_a_wait(
    monkeypatch: pytest.MonkeyPatch,
    fast_decision_repeats: None,
) -> None:
    freeze_retries(monkeypatch)
    calls: list[web.Request] = []
    decisions: list[web.Request] = []

    async def handler(request: web.Request) -> web.Response:
        if request.method == "PUT":
            decisions.append(request)
            return json_response(outcome_payload(transfer_url="http://127.0.0.1:1/data?mode=read&session=raw-session"))
        calls.append(request)
        if len(calls) == 1:
            return problem_response("rate-limited", 429, "injected", headers={"retry-after": "0.3"})
        # A manual wait yields an offer; its accept (routed back here) dispatches.
        origin = origin_of(request)
        return json_response(
            offer_payload(f"{origin}/v0", session="raw-session", expires_in=30, decision_secret="opaque")
        )

    async with raw_api(handler) as (base, _):
        loop = asyncio.get_running_loop()
        started = loop.time()
        connector = Connector(
            STREAM_PATH, "read", access_token="key", connect_timeout=5, connect_api_url=base, keepalive_interval=0
        )
        async with await connector.wait() as offer:
            elapsed = loop.time() - started
            outcome = await offer.accept()

    assert outcome.session == "raw-session"
    assert outcome.transfer is not None
    assert outcome.transfer.session_id == "raw-session"
    assert len(calls) == 2
    assert len(decisions) == 1
    assert elapsed >= 0.29, "the Retry-After delay was not honoured"


@pytest.mark.parametrize("client_role", ["reader", "writer"])
async def test_streamed_rejected_carries_retry_after(client_role: str) -> None:
    async with ConnectStub(accept_window=5.0, keepalive_min=0.05) as stub:
        # The client is T2, so its streamed wait ends with the rejected problem.
        peer = stub.peer(other_role(client_role), PATH, confirm="manual", params={"p": "1"})
        peer_task = asyncio.create_task(peer.wait())
        await until(lambda: len(stub.wait_requests) >= 1)

        client = _wait_task(stub, mode_for_role(client_role), keepalive_interval=30, connect_timeout=5)
        await until(lambda: len(stub.wait_requests) >= 2)
        peer_offer = await asyncio.wait_for(peer_task, 3)
        assert await peer.reject(peer_offer, "busy", retry_after=7) == 204

        with pytest.raises(PeerRejectedError) as excinfo:
            await asyncio.wait_for(client, 3)

    assert stub.wait_requests[1].streamed is True
    error = excinfo.value
    assert error.status == 404
    assert error.peer_message == "busy"
    assert error.retry_after == 7
    assert "retry after 7 s" in str(error)
