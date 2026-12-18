# SPDX-License-Identifier: MIT
"""SDK exception mapping for Connect problems (waits and decisions).

Every row drives the staged :class:`Connector` / :class:`Offer` flow against a
tiny raw aiohttp server, so the table asserts the exception a caller actually
sees:
``AuthenticationError`` (401/403), ``ConnectionTimeoutError`` (the ``expired``
wait record), ``PeerRejectedError`` (``rejected``), ``PeerDeclinedTransferError``
(a dispatched outcome without ``transfer``, raised by ``open_reader``) and
``ConnectionFailedError`` (everything final).

The decision rows answer the offer's accept URL with a problem and never repeat,
because each listed type is final.  Behavioural coverage of the
classifiers themselves lives in ``test_connect_parsing.py``; this file
pins the mapping contract callers depend on.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from functools import partial
from typing import Any

import pytest
from aiohttp import web

import zebrastream.io._core as core
from tests._raw_connect import (
    freeze_retries,
    offer_payload,
    origin_of,
    outcome_payload,
    problem_response,
    raw_api,
)
from tests._staged_helpers import wait_accept
from zebrastream.io._core import open_reader
from zebrastream.io._exceptions import (
    AuthenticationError,
    ConnectionFailedError,
    ConnectionTimeoutError,
    PeerDeclinedTransferError,
    PeerRejectedError,
)

pytestmark = pytest.mark.anyio

PATH = "demo/stream"
STREAM_PATH = f"/{PATH}"
API_KEY = "api-key-under-test"
DECISION_SECRET = "DECISIONtoken1234567890"


# ---------------------------------------------------------------------------
# Raw Connect server helpers
# ---------------------------------------------------------------------------


def _problem_handler(
    name: str,
    status: int,
    *,
    detail: str = "",
) -> Callable[[web.Request], Any]:
    """A wait handler that always answers with one Connect problem."""

    async def handler(request: web.Request) -> web.Response:
        return problem_response(name, status, detail=detail)

    return handler


def _forged_problem_payload(code: str) -> dict[str, Any]:
    return {
        "type": f"urn:zebrastream:problem:{code}",
        "title": "Error",
        "status": 422,
        "detail": "\x1b[31m" + "D" * 1000 + "\nEND",
        "errors": [{"loc": ["field", str(i)], "type": "bad" + "E" * 250} for i in range(500)],
    }


def _expired_handler() -> Callable[[web.Request], Any]:
    """A wait handler that answers with the server's ``expired`` record."""

    async def handler(request: web.Request) -> web.Response:
        return web.Response(
            status=200,
            body=json.dumps({"status": 200, "state": "expired"}).encode(),
            content_type="application/json",
            headers={"zebrastream-timeout": request.query.get("timeout", "0")},
        )

    return handler


_CONNECT_OPTIONS: dict[str, Any] = {
    "access_token": API_KEY,
    "connect_timeout": 5,
    "keepalive_interval": 0,
}

_wait_accept = partial(wait_accept, stream_path=STREAM_PATH, access_token=API_KEY)


# ---------------------------------------------------------------------------
# Wait problems -> SDK exceptions
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("name", "status", "expected", "attributes"),
    [
        pytest.param("unauthorized", 401, AuthenticationError, {"status_code": 401}, id="401-auth"),
        pytest.param("forbidden", 403, AuthenticationError, {"status_code": 403}, id="403-auth"),
        pytest.param("rejected", 404, PeerRejectedError, {"status": 404}, id="404-rejected"),
        pytest.param(
            "replaced",
            409,
            ConnectionFailedError,
            {"status": 409, "error_code": "replaced"},
            id="409-replaced",
        ),
        pytest.param(
            "invalid-request",
            422,
            ConnectionFailedError,
            {"status": 422, "error_code": "invalid-request"},
            id="422-invalid-request",
        ),
        pytest.param(
            "payload-too-large",
            413,
            ConnectionFailedError,
            {"status": 413, "error_code": "payload-too-large"},
            id="413-payload-too-large",
        ),
        pytest.param(
            "unsupported-media-type",
            415,
            ConnectionFailedError,
            {"status": 415, "error_code": "unsupported-media-type"},
            id="415-unsupported-media-type",
        ),
        pytest.param(
            "internal",
            500,
            ConnectionFailedError,
            {"status": 500, "error_code": "internal"},
            id="500-internal",
        ),
        pytest.param(
            "unavailable",
            503,
            ConnectionFailedError,
            {"status": 503, "error_code": "unavailable"},
            id="503-unavailable",
        ),
        pytest.param(
            "rate-limited",
            429,
            ConnectionFailedError,
            {"status": 429, "error_code": "rate-limited"},
            id="429-rate-limited",
        ),
    ],
)
async def test_wait_problem_maps_to_sdk_exception(
    name: str,
    status: int,
    expected: type[Exception],
    attributes: dict[str, Any],
) -> None:
    async with raw_api(_problem_handler(name, status, detail="mapped")) as (base, _):
        with pytest.raises(expected) as excinfo:
            await _wait_accept(base)

    error = excinfo.value
    for attribute, value in attributes.items():
        assert getattr(error, attribute) == value
    if name == "replaced":
        assert "second concurrent instance" in str(error)


async def test_expired_wait_is_a_connection_timeout() -> None:
    async with raw_api(_expired_handler()) as (base, _):
        with pytest.raises(ConnectionTimeoutError) as excinfo:
            await _wait_accept(base)

    assert "timed out" in str(excinfo.value).lower()


@pytest.mark.parametrize(
    ("status", "expected"),
    [
        pytest.param(401, AuthenticationError, id="401-plain-text"),
        pytest.param(404, ConnectionFailedError, id="404-non-connect"),
    ],
)
async def test_non_connect_status_maps_by_http_status(
    status: int,
    expected: type[Exception],
) -> None:
    """A proxy/plain-text body still maps by its HTTP status."""

    async def handler(request: web.Request) -> web.Response:
        return web.Response(status=status, text="not a Connect problem")

    async with raw_api(handler) as (base, _):
        with pytest.raises(expected) as excinfo:
            await _wait_accept(base)

    error = excinfo.value
    if isinstance(error, AuthenticationError):
        assert error.status_code == status
    else:
        assert isinstance(error, ConnectionFailedError)
        assert error.status == status
        assert error.error_code is None


@pytest.mark.parametrize(
    ("body", "status", "content_type"),
    [
        pytest.param(b"", 200, "application/json", id="empty-200"),
        pytest.param(b'{"status": 200, "state": "matched"', 200, "application/json", id="truncated-json"),
        pytest.param(b"<html><body>Bad Gateway</body></html>", 502, "text/html", id="proxy-html-502"),
        pytest.param(b'{"detail": "oops"}', 200, "application/json", id="json-without-state"),
    ],
)
async def test_unusable_wait_body_is_a_connection_failure(
    body: bytes,
    status: int,
    content_type: str,
) -> None:
    """Empty, malformed or non-Connect bodies never surface as raw errors."""

    async def handler(request: web.Request) -> web.Response:
        return web.Response(status=status, body=body, content_type=content_type)

    async with raw_api(handler) as (base, _):
        with pytest.raises(ConnectionFailedError):
            await _wait_accept(base)


async def test_422_validation_errors_are_named_in_the_message() -> None:
    body = {
        "type": "urn:zebrastream:problem:invalid-request",
        "title": "Unprocessable Entity",
        "status": 422,
        "detail": "Invalid value",
        "errors": [{"loc": ["query", "keepalive"], "msg": "Invalid value", "type": "int_parsing"}],
    }

    async def handler(request: web.Request) -> web.Response:
        return web.Response(
            status=422,
            body=json.dumps(body).encode(),
            content_type="application/problem+json",
        )

    async with raw_api(handler) as (base, _):
        with pytest.raises(ConnectionFailedError) as excinfo:
            await _wait_accept(base)

    message = str(excinfo.value)
    assert "invalid-request" in message
    assert "422" in message
    assert "query.keepalive" in message
    assert "int_parsing" in message


async def test_forged_wait_problem_is_bounded_sanitized_and_unknown() -> None:
    payload = _forged_problem_payload("bad\x1b[31m\n" + "X" * 100)

    async def handler(request: web.Request) -> web.Response:
        return web.Response(
            status=422,
            body=json.dumps(payload).encode(),
            content_type="application/problem+json",
        )

    async with raw_api(handler) as (base, _):
        with pytest.raises(ConnectionFailedError) as excinfo:
            await _wait_accept(base)

    error = excinfo.value
    message = str(error)
    assert error.error_code == "unknown"
    assert error.detail is not None
    assert 0 < len(error.detail) <= core._DATA_ERROR_DETAIL_LIMIT
    assert len(message) < 400
    for control in ("\x1b", "\n", "\r", "\x00"):
        assert control not in message


async def test_wait_with_invalid_session_id_is_protocol_error_not_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    raw_session = "sess\x1b[31m\n" + "S" * 200

    async def handler(request: web.Request) -> web.Response:
        payload = offer_payload(origin_of(request), expires_in=30, decision_secret=DECISION_SECRET)
        payload["session"] = raw_session
        return web.Response(status=200, body=json.dumps(payload).encode(), content_type="application/json")

    caplog.set_level("DEBUG", logger="zebrastream.io._core")
    async with raw_api(handler) as (base, _):
        with pytest.raises(ConnectionFailedError) as excinfo:
            await _wait_accept(base)

    message = str(excinfo.value)
    assert "invalid 'session'" in message
    for text in (message, caplog.text):
        assert "\x1b" not in text
        assert raw_session not in text
        assert "S" * 129 not in text
    assert "\n" not in message


# ---------------------------------------------------------------------------
# Decision problems -> SDK exceptions
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("name", "status", "expected", "attributes"),
    [
        pytest.param("rejected", 404, PeerRejectedError, {"status": 404}, id="404-rejected"),
        pytest.param(
            "already-decided",
            409,
            ConnectionFailedError,
            {"status": 409, "error_code": "already-decided"},
            id="409-already-decided",
        ),
        pytest.param(
            "invalid-request",
            422,
            ConnectionFailedError,
            {"status": 422, "error_code": "invalid-request"},
            id="422-invalid-request",
        ),
        pytest.param(
            "payload-too-large",
            413,
            ConnectionFailedError,
            {"status": 413, "error_code": "payload-too-large"},
            id="413-payload-too-large",
        ),
        pytest.param(
            "unsupported-media-type",
            415,
            ConnectionFailedError,
            {"status": 415, "error_code": "unsupported-media-type"},
            id="415-unsupported-media-type",
        ),
    ],
)
async def test_decision_problem_maps_to_sdk_exception(
    name: str,
    status: int,
    expected: type[Exception],
    attributes: dict[str, Any],
) -> None:
    decision = _problem_handler(name, status, detail="decision mapped")

    async def wait_handler(request: web.Request) -> web.Response:
        return web.Response(
            status=200,
            body=json.dumps(offer_payload(origin_of(request), expires_in=30, decision_secret=DECISION_SECRET)).encode(),
            content_type="application/json",
        )

    async with raw_api(wait_handler, decision) as (base, _):
        with pytest.raises(expected) as excinfo:
            await _wait_accept(base)

    error = excinfo.value
    for attribute, value in attributes.items():
        assert getattr(error, attribute) == value


async def test_forged_decision_problem_is_bounded_sanitized_and_unknown() -> None:
    payload = _forged_problem_payload("bad\x1b[31m\n" + "X" * 100)

    async def wait_handler(request: web.Request) -> web.Response:
        return web.Response(
            status=200,
            body=json.dumps(offer_payload(origin_of(request), expires_in=30, decision_secret=DECISION_SECRET)).encode(),
            content_type="application/json",
        )

    async def decision(request: web.Request) -> web.Response:
        return web.Response(
            status=422,
            body=json.dumps(payload).encode(),
            content_type="application/problem+json",
        )

    async with raw_api(wait_handler, decision) as (base, _):
        with pytest.raises(ConnectionFailedError) as excinfo:
            await _wait_accept(base)

    error = excinfo.value
    message = str(error)
    assert error.error_code == "unknown"
    assert error.detail is not None
    assert 0 < len(error.detail) <= core._DATA_ERROR_DETAIL_LIMIT + 64
    assert len(message) < 400
    for control in ("\x1b", "\n", "\r", "\x00"):
        assert control not in message


@pytest.mark.parametrize(
    ("status", "body", "content_type"),
    [
        pytest.param(400, b"bad request", "text/plain", id="400-non-connect"),
        pytest.param(404, b"", "text/plain", id="404-non-connect"),
        pytest.param(
            404,
            b'{"type": "about:blank", "status": 404}',
            "application/json",
            id="404-non-connect-json",
        ),
    ],
)
async def test_non_connect_decision_status_maps_to_connection_failure(
    status: int,
    body: bytes,
    content_type: str,
) -> None:
    async def decision(request: web.Request) -> web.Response:
        return web.Response(status=status, body=body, content_type=content_type)

    async def wait_handler(request: web.Request) -> web.Response:
        return web.Response(
            status=200,
            body=json.dumps(offer_payload(origin_of(request), expires_in=30, decision_secret=DECISION_SECRET)).encode(),
            content_type="application/json",
        )

    async with raw_api(wait_handler, decision) as (base, _):
        with pytest.raises(ConnectionFailedError) as excinfo:
            await _wait_accept(base)

    assert excinfo.value.status == status


async def test_decision_redirect_is_final_and_not_followed() -> None:
    async def decision(request: web.Request) -> web.Response:
        return web.Response(status=302, headers={"Location": "/v0/elsewhere"})

    async def wait_handler(request: web.Request) -> web.Response:
        return web.Response(
            status=200,
            body=json.dumps(offer_payload(origin_of(request), expires_in=30, decision_secret=DECISION_SECRET)).encode(),
            content_type="application/json",
        )

    async with raw_api(wait_handler, decision) as (base, _):
        with pytest.raises(ConnectionFailedError) as excinfo:
            await _wait_accept(base)

    assert excinfo.value.status == 302


async def test_decision_outcome_without_transfer_is_peer_declined() -> None:
    async def decision(request: web.Request) -> web.Response:
        return web.Response(
            status=200,
            body=json.dumps(outcome_payload(origin=origin_of(request), transfer=False)).encode(),
            content_type="application/json",
        )

    async def wait_handler(request: web.Request) -> web.Response:
        return web.Response(
            status=200,
            body=json.dumps(offer_payload(origin_of(request), expires_in=30, decision_secret=DECISION_SECRET)).encode(),
            content_type="application/json",
        )

    async with raw_api(wait_handler, decision) as (base, _):
        with pytest.raises(PeerDeclinedTransferError) as excinfo:
            async with open_reader(STREAM_PATH, connect_api_url=base, **_CONNECT_OPTIONS):
                pytest.fail("a declined transfer must not open the data phase")

    assert "without one" in str(excinfo.value)


# ---------------------------------------------------------------------------
# 404 outcomes: typed Connect problems versus a bare non-Connect 404
# ---------------------------------------------------------------------------


async def test_wait_404_rejected_carries_peer_fields_and_retry_after() -> None:
    """A 404 ``rejected`` is a peer decision, not a routing error."""

    requests: list[web.Request] = []

    async def handler(request: web.Request) -> web.Response:
        requests.append(request)
        payload = {
            "type": "urn:zebrastream:problem:rejected",
            "title": "Not Found",
            "status": 404,
            "detail": "the peer said no",
            "message": "busy",
            "peer": {
                "role": "writer",
                "params": {"proto": "job/1"},
                "reply": {"queue": "7"},
            },
        }
        return web.Response(
            status=404,
            body=json.dumps(payload).encode(),
            content_type="application/problem+json",
            headers={"retry-after": "7"},
        )

    async with raw_api(handler) as (base, _):
        with pytest.raises(PeerRejectedError) as excinfo:
            await _wait_accept(base)

    error = excinfo.value
    assert error.status == 404
    assert error.error_code == "rejected"
    assert error.peer_message == "busy"
    assert error.peer_role == "writer"
    assert error.peer_params == {"proto": "job/1"}
    assert error.peer_reply == {"queue": "7"}
    assert error.retry_after == 7
    assert "busy" in str(error)
    assert "retry after 7 s" in str(error)
    assert len(requests) == 1


async def test_decision_404_rejected_carries_peer_fields() -> None:
    """A 404 ``rejected`` on a decision is final and keeps the peer fields."""

    decisions: list[web.Request] = []

    async def wait_handler(request: web.Request) -> web.Response:
        return web.Response(
            status=200,
            body=json.dumps(offer_payload(origin_of(request), expires_in=30, decision_secret=DECISION_SECRET)).encode(),
            content_type="application/json",
        )

    async def decision_handler(request: web.Request) -> web.Response:
        decisions.append(request)
        payload = {
            "type": "urn:zebrastream:problem:rejected",
            "title": "Not Found",
            "status": 404,
            "detail": "the peer said no",
            "message": "busy",
            "peer": {"role": "writer", "params": {}, "reply": {"queue": "7"}},
        }
        return web.Response(
            status=404,
            body=json.dumps(payload).encode(),
            content_type="application/problem+json",
            headers={"retry-after": "3"},
        )

    async with raw_api(wait_handler, decision_handler) as (base, _):
        with pytest.raises(PeerRejectedError) as excinfo:
            await _wait_accept(base)

    error = excinfo.value
    assert error.status == 404
    assert error.error_code == "rejected"
    assert error.peer_message == "busy"
    assert error.peer_role == "writer"
    assert error.peer_reply == {"queue": "7"}
    assert error.retry_after == 3
    assert len(decisions) == 1


async def test_wait_404_peer_timeout_is_retried(monkeypatch: pytest.MonkeyPatch) -> None:
    """``peer-timeout`` keys off its type, so the 404 is still retryable."""

    freeze_retries(monkeypatch)
    requests: list[web.Request] = []
    decisions: list[web.Request] = []

    async def handler(request: web.Request) -> web.Response:
        requests.append(request)
        if len(requests) == 1:
            return problem_response("peer-timeout", 404, detail="not yet")
        return web.Response(
            status=200,
            body=json.dumps(offer_payload(origin_of(request), expires_in=30, decision_secret=DECISION_SECRET)).encode(),
            content_type="application/json",
        )

    async def decision_handler(request: web.Request) -> web.Response:
        decisions.append(request)
        return web.Response(
            status=200,
            body=json.dumps(outcome_payload(origin=origin_of(request), transfer=True)).encode(),
            content_type="application/json",
        )

    async with raw_api(handler, decision_handler) as (base, _):
        session = await _wait_accept(base)

    assert session.session_id == "raw-session"
    assert len(requests) == 2
    assert len(decisions) == 1


@pytest.mark.parametrize(
    ("body", "content_type", "error_code"),
    [
        pytest.param(
            b"<html><body>404 Not Found</body></html>",
            "text/html",
            None,
            id="html",
        ),
        pytest.param(b"404 Not Found\n", "text/plain", None, id="plain"),
        pytest.param(b'{"error": "not found"}', "application/json", None, id="json-no-type"),
        pytest.param(
            json.dumps(
                {
                    "type": "urn:zebrastream:problem:unknown-future",
                    "title": "Not Found",
                    "status": 404,
                    "detail": "wrong URL",
                }
            ).encode(),
            "application/problem+json",
            "unknown-future",
            id="unknown-type",
        ),
    ],
)
async def test_untyped_wait_404_is_final_and_not_retried(
    body: bytes,
    content_type: str,
    error_code: str | None,
) -> None:
    """A 404 without a known Connect type is a wrong URL, so it is final."""

    requests: list[web.Request] = []

    async def handler(request: web.Request) -> web.Response:
        requests.append(request)
        return web.Response(status=404, body=body, content_type=content_type)

    async with raw_api(handler) as (base, _):
        with pytest.raises(ConnectionFailedError) as excinfo:
            await _wait_accept(base)

    error = excinfo.value
    assert not isinstance(error, PeerRejectedError)
    assert error.status == 404
    assert error.error_code == error_code
    assert len(requests) == 1, "a 404 without a Connect type must not be retried"


async def test_untyped_decision_404_is_final_and_not_repeated() -> None:
    """A 404 without a Connect type stops a decision after exactly one PUT."""

    decisions: list[web.Request] = []

    async def wait_handler(request: web.Request) -> web.Response:
        return web.Response(
            status=200,
            body=json.dumps(offer_payload(origin_of(request), expires_in=30, decision_secret=DECISION_SECRET)).encode(),
            content_type="application/json",
        )

    async def decision_handler(request: web.Request) -> web.Response:
        decisions.append(request)
        return web.Response(
            status=404,
            body=b"<html><body>404 Not Found</body></html>",
            content_type="text/html",
        )

    async with raw_api(wait_handler, decision_handler) as (base, _):
        with pytest.raises(ConnectionFailedError) as excinfo:
            await _wait_accept(base)

    error = excinfo.value
    assert error.status == 404
    assert error.error_code is None
    assert len(decisions) == 1, "an untrusted 404 must not be repeated"
