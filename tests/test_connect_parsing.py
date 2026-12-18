# SPDX-License-Identifier: MIT
"""Focused pure unit tests for the Connect parsing layer.

No server, no event loop: only types, parsers, classifiers, the secret
scrubber, the request-body builders and the exception attributes.
"""

from __future__ import annotations

import copy
import json
import pickle
import time
from email.utils import formatdate

import pytest

from zebrastream.io._core import (
    _DATA_ERROR_DETAIL_LIMIT,
    DEFAULT_ZEBRASTREAM_CONNECT_API_URL,
    MAX_REQUEST_BODY_BYTES,
    AsyncReader,
    AsyncWriter,
    ConnectSession,
    _build_decision_body,
    _build_wait_body,
    _check_body_cap,
    _check_param_key,
    _classify_decision_answer,
    _classify_wait_problem,
    _ConnectProtocolError,
    _ConnectStatusError,
    _DecisionAction,
    _decode_json_body,
    _Expired,
    _is_wellformed_problem,
    _Offer,
    _Outcome,
    _parse_connect_body,
    _parse_offer,
    _parse_outcome,
    _parse_retry_after,
    _Problem,
    _problem_detail,
    _rejected_error,
    _role_for_mode,
    _scrub_secrets,
    _Transfer,
    _WaitAction,
)
from zebrastream.io._exceptions import (
    ConnectionFailedError,
    PeerDeclinedTransferError,
    PeerRejectedError,
)

PREFIX = "urn:zebrastream:problem:"


# ---------------------------------------------------------------------------
# Payload builders
# ---------------------------------------------------------------------------


def offer_payload(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "status": 200,
        "state": "matched",
        "session": "session-1",
        "role": "reader",
        "expires_in": 30,
        "peer": {"role": "writer", "params": {"proto": "job/1"}},
        "accept": {"url": "https://connect.example/accept?cap=1"},
        "reject": {"url": "https://connect.example/reject?cap=2"},
    }
    payload.update(overrides)
    return payload


def outcome_payload(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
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
            "url": "https://data.example/s?mode=read&session=session-1",
            "access_token": "opaque-token",
            "expires_in": 600,
        },
    }
    payload.update(overrides)
    return payload


def problem_payload(ptype: str = "rejected", **overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "status": 404,
        "type": PREFIX + ptype,
        "title": "Not Found",
        "detail": "The other peer rejected the connection",
    }
    payload.update(overrides)
    return payload


# ---------------------------------------------------------------------------
# Types and constants
# ---------------------------------------------------------------------------


def test_default_connect_url_has_no_trailing_slash() -> None:
    assert DEFAULT_ZEBRASTREAM_CONNECT_API_URL == "https://connect.zebrastream.io/v0"


def test_connect_status_error_pickles_and_copies_with_its_message() -> None:
    original = _ConnectStatusError("HTTP 404 invalid-request")
    for restored in (
        pickle.loads(pickle.dumps(original)),
        copy.copy(original),
        copy.deepcopy(original),
    ):
        assert type(restored) is _ConnectStatusError
        assert restored.args == ("HTTP 404 invalid-request",)
        assert str(restored) == "HTTP 404 invalid-request"


def test_role_for_mode_maps_to_own_record_role() -> None:
    assert _role_for_mode("read") == "reader"
    assert _role_for_mode("write") == "writer"
    with pytest.raises(ValueError):
        _role_for_mode("await-reader")


def test_reader_writer_use_read_write_modes() -> None:
    assert AsyncReader._CONNECT_MODE == "read"  # type: ignore[attr-defined]
    assert AsyncWriter._CONNECT_MODE == "write"  # type: ignore[attr-defined]


def test_connect_session_remaining_and_repr() -> None:
    session = ConnectSession(
        stream_path="/s",
        url="https://data.example/SECRET-URL",
        token="SECRET-TOKEN",
        expires_in=600,
        received_at=100.0,
        session_id="session-1",
        peer_params={"proto": "job/1"},
        peer_reply={"offset": "0"},
    )
    assert session.remaining(100.0) == 600.0
    assert session.remaining(700.0) == 0.0
    assert session.peer_params == {"proto": "job/1"}
    assert session.peer_reply == {"offset": "0"}
    rendered = repr(session)
    assert "SECRET-URL" not in rendered
    assert "SECRET-TOKEN" not in rendered


def test_offer_and_transfer_repr_hide_capabilities() -> None:
    offer = _Offer(
        session="s",
        role="reader",
        peer_role="writer",
        accept_url="https://connect.example/ACCEPT-SECRET",
        reject_url="https://connect.example/REJECT-SECRET",
        expires_in=30,
    )
    offer_repr = repr(offer)
    assert "ACCEPT-SECRET" not in offer_repr
    assert "REJECT-SECRET" not in offer_repr

    transfer = _Transfer(
        url="https://data.example/TRANSFER-SECRET",
        access_token="TOKEN-SECRET",
        expires_in=600,
    )
    transfer_repr = repr(transfer)
    assert "TRANSFER-SECRET" not in transfer_repr
    assert "TOKEN-SECRET" not in transfer_repr


# ---------------------------------------------------------------------------
# JSON body decoding
# ---------------------------------------------------------------------------


def _old_decode_json_body(raw: bytes) -> object | None:
    """Reference implementation with the original manual whitespace skip."""
    index = 0
    length = len(raw)
    while index < length and raw[index] in b" \t\r\n":
        index += 1
    if index >= length:
        return None
    try:
        return json.loads(raw[index:])
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None


@pytest.mark.parametrize(
    "raw",
    [
        b"",
        b" ",
        b" \t\r\n",
        b'\xef\xbb\xbf{"a": 1}',
        b' \t\r\n\xef\xbb\xbf{"a": 1}',
        b'\x0c{"a": 1}',
        b'\x0b{"a": 1}',
        b"null",
        b"0",
        b'  {"a": [1, 2]}  ',
        b'{"a": "\xc3\xa9"}',
        b"{not json",
        b"\xff\xfe",
        b"  \x00",
    ],
)
def test_decode_json_body_matches_leading_whitespace_reference(raw: bytes) -> None:
    result = _decode_json_body(raw)
    expected = _old_decode_json_body(raw)
    assert result == expected
    assert type(result) is type(expected)


def test_decode_json_body_whitespace_edge_cases() -> None:
    assert _decode_json_body(b' \t\r\n{"a": 1}') == {"a": 1}
    assert _decode_json_body(b" \t\r\n") is None
    assert _decode_json_body(b'\xef\xbb\xbf{"a": 1}') == {"a": 1}
    assert _decode_json_body(b'\x0c{"a": 1}') is None


@pytest.mark.parametrize("byte", range(256))
def test_decode_json_body_accepts_exactly_the_same_leading_bytes(byte: int) -> None:
    for raw in (bytes([byte]) + b'{"a": 1}', bytes([byte]) * 2 + b'{"a": 1}'):
        result = _decode_json_body(raw)
        expected = _old_decode_json_body(raw)
        assert result == expected
        assert type(result) is type(expected)


# ---------------------------------------------------------------------------
# Offer parsing
# ---------------------------------------------------------------------------


def test_parse_full_offer() -> None:
    offer = _parse_offer(offer_payload(future_member={"ignored": True}), "reader")
    assert isinstance(offer, _Offer)
    assert offer.session == "session-1"
    assert offer.role == "reader"
    assert offer.peer_role == "writer"
    assert offer.expires_in == 30
    assert offer.accept_url == "https://connect.example/accept?cap=1"
    assert offer.reject_url == "https://connect.example/reject?cap=2"
    assert offer.peer_params == {"proto": "job/1"}


def test_parse_offer_rejects_legacy_ack_member() -> None:
    # The offer member was renamed to ``accept``; a legacy ``ack`` member is a
    # protocol error, not an accepted alias.
    payload = offer_payload()
    payload["ack"] = payload.pop("accept")
    with pytest.raises(_ConnectProtocolError, match="missing 'accept'"):
        _parse_offer(payload, "reader")


def test_parse_liveness_only_offer_has_no_reject_url() -> None:
    offer = _parse_offer(offer_payload(reject=None), "reader")
    assert isinstance(offer, _Offer)
    assert offer.reject_url is None


def test_parse_offer_accepts_zero_expires_in() -> None:
    offer = _parse_offer(offer_payload(expires_in=0), "reader")
    assert offer.expires_in == 0


def test_parse_offer_accepts_maximum_session_id_length() -> None:
    session = "s" * 128
    offer = _parse_offer(offer_payload(session=session), "reader")
    assert offer.session == session


@pytest.mark.parametrize(
    "session",
    ["sess\x1b[31m", "sess\nnext", "sess\rnext", "sess\x00next", "s" * 129, "sess id"],
    ids=["esc", "newline", "cr", "nul", "too-long", "space"],
)
def test_invalid_session_id_is_rejected_for_offer_and_outcome(session: str) -> None:
    with pytest.raises(_ConnectProtocolError, match="invalid 'session'") as offer_error:
        _parse_offer(offer_payload(session=session), "reader")
    with pytest.raises(_ConnectProtocolError, match="invalid 'session'") as outcome_error:
        _parse_outcome(outcome_payload(session=session), "reader")
    for error in (offer_error.value, outcome_error.value):
        assert session not in str(error)
        assert "\x1b" not in str(error)
        assert "\n" not in str(error)


@pytest.mark.parametrize(
    "payload",
    [
        offer_payload(role="writer"),
        offer_payload(session=""),
        offer_payload(session=None),
        offer_payload(expires_in=None),
        offer_payload(expires_in=-1),
        offer_payload(expires_in=1.5),
        offer_payload(expires_in=True),
        offer_payload(expires_in="30"),
        offer_payload(peer=None),
        offer_payload(peer={"role": "reader"}),
        offer_payload(peer={"role": "writer", "params": {"a": 1}}),
        offer_payload(accept={}),
        offer_payload(accept={"url": ""}),
        offer_payload(reject={}),
        offer_payload(reject={"url": ""}),
    ],
)
def test_parse_offer_rejects_malformed_shapes(payload: dict[str, object]) -> None:
    with pytest.raises(_ConnectProtocolError):
        _parse_offer(payload, "reader")


# ---------------------------------------------------------------------------
# Outcome parsing
# ---------------------------------------------------------------------------


def test_parse_outcome_with_transfer() -> None:
    outcome = _parse_outcome(outcome_payload(future_member=1), "reader", "session-1")
    assert isinstance(outcome, _Outcome)
    assert outcome.session == "session-1"
    assert outcome.role == "reader"
    assert outcome.peer_params == {"proto": "job/1"}
    assert outcome.peer_reply == {"offset": "0"}
    assert isinstance(outcome.transfer, _Transfer)
    assert outcome.transfer.url.startswith("https://data.example/s?")
    assert outcome.transfer.access_token == "opaque-token"
    assert outcome.transfer.expires_in == 600


def test_parse_outcome_without_transfer_is_a_success() -> None:
    outcome = _parse_outcome(outcome_payload(transfer=None), "reader")
    assert isinstance(outcome, _Outcome)
    assert outcome.transfer is None


def test_parse_outcome_session_must_match_when_expected() -> None:
    with pytest.raises(_ConnectProtocolError):
        _parse_outcome(outcome_payload(session="other"), "reader", "session-1")


@pytest.mark.parametrize(
    "payload",
    [
        outcome_payload(role="writer"),
        outcome_payload(session=""),
        outcome_payload(session=None),
        outcome_payload(peer={"params": {"a": 1}}),
        outcome_payload(peer={"reply": {"a": 1}}),
        outcome_payload(transfer={}),
        outcome_payload(transfer="nope"),
        outcome_payload(transfer={"access_token": "t", "expires_in": 1}),
        outcome_payload(transfer={"url": "u", "expires_in": 1}),
        outcome_payload(transfer={"url": "u", "access_token": "t"}),
        outcome_payload(transfer={"url": "u", "access_token": "t", "expires_in": -1}),
        outcome_payload(transfer={"url": "u", "access_token": "t", "expires_in": True}),
    ],
)
def test_parse_outcome_rejects_malformed_shapes(payload: dict[str, object]) -> None:
    with pytest.raises(_ConnectProtocolError):
        _parse_outcome(payload, "reader")


def test_parse_connect_body_returns_outcome_by_default() -> None:
    answer = _parse_connect_body(outcome_payload(), 200, streamed=False, role="reader")
    assert isinstance(answer, _Outcome)


def test_parse_connect_body_rejects_offer_unless_allowed() -> None:
    with pytest.raises(_ConnectProtocolError):
        _parse_connect_body(offer_payload(), 200, streamed=False, role="reader")
    offer = _parse_connect_body(offer_payload(), 200, streamed=False, role="reader", allow_offer=True)
    assert isinstance(offer, _Offer)


def test_parse_connect_body_rejects_expired_unless_wait() -> None:
    payload = {"status": 200, "state": "expired"}
    with pytest.raises(_ConnectProtocolError):
        _parse_connect_body(payload, 200, streamed=False, role="reader")
    expired = _parse_connect_body(payload, 200, streamed=False, role="reader", allow_offer=True)
    assert isinstance(expired, _Expired)
    assert expired.status == 200
    assert expired.timeout_header is None


def test_parse_expired_requires_http_200() -> None:
    with pytest.raises(_ConnectProtocolError):
        _parse_connect_body(
            {"status": 200, "state": "expired"},
            408,
            streamed=False,
            role="reader",
            allow_offer=True,
        )


def test_parse_streamed_expired_reads_body_timeout_header() -> None:
    payload = {
        "status": 200,
        "state": "expired",
        "headers": {"zebrastream-timeout": "5"},
    }
    expired = _parse_connect_body(payload, 200, streamed=True, role="reader", allow_offer=True)
    assert isinstance(expired, _Expired)
    assert expired.timeout_header == "5"


def test_parse_connect_body_rejects_unknown_state() -> None:
    with pytest.raises(_ConnectProtocolError):
        _parse_connect_body(
            {"status": 200, "state": "brand-new"},
            200,
            streamed=False,
            role="reader",
            allow_offer=True,
        )


def test_parse_connect_body_returns_problem() -> None:
    answer = _parse_connect_body(problem_payload(), 404, streamed=False, role="reader")
    assert isinstance(answer, _Problem)
    assert answer.type == "rejected"
    assert answer.status == 404


# ---------------------------------------------------------------------------
# Problem parsing
# ---------------------------------------------------------------------------


def test_problem_unknown_type_is_kept_as_suffix() -> None:
    answer = _parse_connect_body(problem_payload("brand-new"), 404, streamed=False, role="reader")
    assert isinstance(answer, _Problem)
    assert answer.type == "brand-new"
    assert answer.status == 404


@pytest.mark.parametrize(
    "code",
    ["bad\x1b[31mcode", "bad\ncode", "bad code", "BAD", "a" * 65, ""],
    ids=["esc", "newline", "space", "uppercase", "too-long", "empty"],
)
def test_problem_code_outside_grammar_becomes_unknown(code: str) -> None:
    answer = _parse_connect_body(problem_payload(code, status=502), 502, streamed=False, role="reader")
    assert isinstance(answer, _Problem)
    assert answer.type == "unknown"
    assert answer.status == 502


def test_problem_detail_is_sanitized_and_bounded_with_field_errors() -> None:
    problem = _Problem(
        type="unknown",
        status=422,
        detail="\x1b[31mred\nline " + "D" * 1000,
        field_errors=tuple(f"field{i}: " + "E" * 500 for i in range(1000)),
    )
    detail = _problem_detail(problem)
    assert detail is not None
    assert len(detail) <= _DATA_ERROR_DETAIL_LIMIT
    assert "\x1b" not in detail
    assert "\n" not in detail
    assert "\r" not in detail
    assert all(ord(ch) >= 0x20 and ord(ch) != 0x7F for ch in detail)


def test_problem_non_connect_type_is_status_only() -> None:
    answer = _parse_connect_body(
        {"type": "about:blank", "status": 502, "detail": "proxy"},
        502,
        streamed=False,
        role="reader",
    )
    assert isinstance(answer, _Problem)
    assert answer.type is None
    assert answer.status == 502
    assert answer.detail == "proxy"


def test_rejected_problem_carries_peer_message_and_maps() -> None:
    payload = problem_payload(
        "rejected",
        message="busy\x00 now",
        peer={
            "role": "writer",
            "params": {"proto": "job/1", "bad": 1},
            "reply": {"queue": "7"},
        },
    )
    answer = _parse_connect_body(payload, 404, streamed=False, role="reader")
    assert isinstance(answer, _Problem)
    assert answer.type == "rejected"
    assert answer.peer_message == "busy now"  # control character removed
    assert answer.peer_role == "writer"
    assert answer.peer_params == {"proto": "job/1"}  # malformed entry skipped
    assert answer.peer_reply == {"queue": "7"}


def test_streamed_problem_prefers_body_headers() -> None:
    payload = problem_payload("unavailable", status=503)
    payload["headers"] = {"retry-after": "7"}
    answer = _parse_connect_body(
        payload,
        200,
        streamed=True,
        role="reader",
        headers={"retry-after": "99"},
    )
    assert isinstance(answer, _Problem)
    assert answer.retry_after == 7.0


def test_non_streamed_problem_prefers_http_header() -> None:
    payload = problem_payload("unavailable", status=503)
    payload["headers"] = {"retry-after": "7"}
    answer = _parse_connect_body(
        payload,
        503,
        streamed=False,
        role="reader",
        headers={"retry-after": "99"},
    )
    assert isinstance(answer, _Problem)
    assert answer.retry_after == 99.0


def test_problem_parsing_non_json_status_only() -> None:
    answer = _parse_connect_body(
        None,
        503,
        streamed=False,
        role="reader",
        headers={"retry-after": "12", "zebrastream-timeout": "60"},
    )
    assert isinstance(answer, _Problem)
    assert answer.type is None
    assert answer.status == 503
    assert answer.retry_after == 12.0


def test_problem_parsing_empty_200_is_a_protocol_error() -> None:
    with pytest.raises(_ConnectProtocolError):
        _parse_connect_body(None, 200, streamed=False, role="reader")


def test_streamed_problem_with_invalid_status_is_a_protocol_error() -> None:
    with pytest.raises(_ConnectProtocolError):
        _parse_connect_body(problem_payload(status="oops"), 200, streamed=True, role="reader")


@pytest.mark.parametrize(
    ("content_type", "data", "http_status", "streamed", "expected"),
    [
        ("application/problem+json", {"type": PREFIX + "invalid-request", "status": 422}, 422, False, True),
        ("application/problem+json; charset=utf-8", {"type": PREFIX + "x", "status": 400}, 400, False, True),
        ("application/json", {"type": PREFIX + "wait-timeout", "status": 408}, 200, True, True),
        ("application/problem+json", {"type": PREFIX + "wait-timeout", "status": 408}, 200, True, True),
        ("application/json", {"type": PREFIX + "x", "status": 400}, 400, False, False),
        ("text/html", {"type": PREFIX + "x", "status": 400}, 400, False, False),
        ("application/problem+json", {"type": PREFIX + "x", "status": 400}, 500, False, False),
        ("application/problem+json", {"type": "about:blank", "status": 400}, 400, False, False),
        ("application/problem+json", "nope", 400, False, False),
    ],
)
def test_is_wellformed_problem(
    content_type: str,
    data: object,
    http_status: int,
    streamed: bool,
    expected: bool,
) -> None:
    assert _is_wellformed_problem(content_type, data, http_status, streamed) is expected


# ---------------------------------------------------------------------------
# Wait classifier
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("problem", "established", "sent_timeout", "expected"),
    [
        (_Problem(type="replaced", status=409), True, None, _WaitAction.REPLACED),
        (_Problem(type="rejected", status=404), True, None, _WaitAction.REJECTED),
        (_Problem(type="unknown-future", status=404), True, None, _WaitAction.FINAL),
        (_Problem(type="internal", status=500), False, None, _WaitAction.FINAL),
        (_Problem(type="internal", status=500), True, None, _WaitAction.RETRY),
        (_Problem(type="internal", status=500, retry_after=4), True, None, _WaitAction.RETRY_HINTED),
        (_Problem(type="rate-limited", status=429, retry_after=4), False, None, _WaitAction.RETRY_HINTED),
        (_Problem(type="rate-limited", status=429), False, None, _WaitAction.FINAL),
        (_Problem(type="rate-limited", status=429), True, None, _WaitAction.RETRY),
        (_Problem(type="unavailable", status=503, retry_after=4), False, None, _WaitAction.RETRY_HINTED),
        (_Problem(type="peer-timeout", status=404), False, None, _WaitAction.RETRY),
        (_Problem(type="session-gone", status=410), False, None, _WaitAction.RETRY),
        (_Problem(type="unauthorized", status=401), True, None, _WaitAction.AUTH),
        (_Problem(type="forbidden", status=403), True, None, _WaitAction.AUTH),
        (_Problem(type="invalid-request", status=422), True, None, _WaitAction.FINAL),
        # ``wait-timeout`` is no longer a live wait answer (the server sends
        # ``state: "expired"``); an unknown problem type is final.
        (_Problem(type="wait-timeout", status=408), True, None, _WaitAction.FINAL),
        (_Expired(status=200), True, None, _WaitAction.TIMEOUT),
        (_Expired(status=200, timeout_header="60"), True, None, _WaitAction.RECONNECT_CAP),
        (
            _Expired(status=200, timeout_header="60"),
            True,
            120,
            _WaitAction.RECONNECT_CAP,
        ),
        (
            _Expired(status=200, timeout_header="60"),
            True,
            30,
            _WaitAction.TIMEOUT,
        ),
        (_Problem(type=None, status=401), False, None, _WaitAction.AUTH),
        (_Problem(type=None, status=404), True, None, _WaitAction.FINAL),
        (_Problem(type=None, status=500), False, None, _WaitAction.FINAL),
        (_Problem(type=None, status=500), True, None, _WaitAction.RETRY),
        (_Problem(type=None, status=502, retry_after=3), True, None, _WaitAction.RETRY_HINTED),
        (_Problem(type=None, status=429, retry_after=3), False, None, _WaitAction.RETRY_HINTED),
        # A 503 with a hint on the very first request is a restart: retry even
        # before establishment, with or without one.
        (_Problem(type=None, status=503, retry_after=3), False, None, _WaitAction.RETRY_HINTED),
        (_Problem(type=None, status=503), False, None, _WaitAction.FINAL),
        (_Problem(type=None, status=503, retry_after=3), True, None, _WaitAction.RETRY_HINTED),
        (_Problem(type=None, status=503), True, None, _WaitAction.RETRY),
    ],
)
def test_classify_wait_problem(
    problem: _Problem | _Expired,
    established: bool,
    sent_timeout: int | None,
    expected: _WaitAction,
) -> None:
    assert _classify_wait_problem(problem, established=established, sent_timeout=sent_timeout) is expected


@pytest.mark.parametrize(
    ("expired", "sent_timeout", "deadline_left", "expected"),
    [
        (_Expired(status=200), 5, None, _WaitAction.TIMEOUT),
        (_Expired(status=200), 5, 0.0, _WaitAction.TIMEOUT),
        (_Expired(status=200), 5, 3.0, _WaitAction.RECONNECT_CAP),
        (_Expired(status=200, timeout_header="1"), 5, 3.0, _WaitAction.RECONNECT_CAP),
        (_Expired(status=200, timeout_header="5"), 5, 3.0, _WaitAction.TIMEOUT),
        (_Expired(status=200, timeout_header="nan"), 5, 3.0, _WaitAction.TIMEOUT),
    ],
)
def test_classify_expired_uses_header_then_deadline(
    expired: _Expired,
    sent_timeout: int | None,
    deadline_left: float | None,
    expected: _WaitAction,
) -> None:
    assert (
        _classify_wait_problem(
            expired,
            established=True,
            sent_timeout=sent_timeout,
            deadline_left=deadline_left,
        )
        is expected
    )


# ---------------------------------------------------------------------------
# Decision classifier
# ---------------------------------------------------------------------------


def test_classify_decision_outcome_is_done_only_for_accept() -> None:
    outcome = _Outcome(session="s", role="reader")
    assert _classify_decision_answer(outcome, kind="accept", http_status=200, wellformed=True) is _DecisionAction.DONE
    # An outcome on the reject URL is not a valid answer for that request.
    assert _classify_decision_answer(outcome, kind="reject", http_status=200, wellformed=True) is _DecisionAction.REPEAT


def test_classify_decision_204_is_done_only_for_reject() -> None:
    problem = _Problem(type=None, status=204)
    assert _classify_decision_answer(problem, kind="reject", http_status=204, wellformed=False) is _DecisionAction.DONE
    # A bare 204 is never an accept answer.
    assert (
        _classify_decision_answer(problem, kind="accept", http_status=204, wellformed=False) is _DecisionAction.REPEAT
    )


def test_classify_decision_transport_failure_repeats() -> None:
    assert _classify_decision_answer(None, kind="accept", http_status=0, wellformed=False) is _DecisionAction.REPEAT


@pytest.mark.parametrize(
    ("problem", "kind", "expected"),
    [
        # Well-formed Connect problems: dispatch on type (status == http_status).
        (_Problem(type="rejected", status=404), "accept", _DecisionAction.REJECTED),
        (_Problem(type="rejected", status=404), "reject", _DecisionAction.REJECTED),
        (_Problem(type="session-gone", status=410), "accept", _DecisionAction.ABANDON),
        (_Problem(type="peer-timeout", status=404), "accept", _DecisionAction.ABANDON),
        # ``internal`` is final for the attempt: start a fresh handshake.
        (_Problem(type="internal", status=500), "accept", _DecisionAction.ABANDON),
        (_Problem(type="replaced", status=409), "accept", _DecisionAction.REPEAT_REPLACED),
        (_Problem(type="invalid-request", status=422), "accept", _DecisionAction.FAIL_FINAL),
        (_Problem(type="payload-too-large", status=413), "accept", _DecisionAction.FAIL_FINAL),
        (_Problem(type="unsupported-media-type", status=415), "accept", _DecisionAction.FAIL_FINAL),
        (_Problem(type="already-decided", status=409), "accept", _DecisionAction.FAIL_FINAL),
        (_Problem(type="withdrawn", status=409), "accept", _DecisionAction.FAIL_FINAL),
        (_Problem(type="future-problem", status=409), "accept", _DecisionAction.FAIL_FINAL),
        (
            _Problem(type="rate-limited", status=429, retry_after=2),
            "accept",
            _DecisionAction.REPEAT_AFTER,
        ),
        (_Problem(type="rate-limited", status=429), "accept", _DecisionAction.REPEAT),
        (
            _Problem(type="unavailable", status=503, retry_after=2),
            "accept",
            _DecisionAction.REPEAT_AFTER,
        ),
        (_Problem(type="unavailable", status=503), "accept", _DecisionAction.REPEAT),
    ],
)
def test_classify_decision_problems(problem: _Problem, kind: str, expected: _DecisionAction) -> None:
    assert (
        _classify_decision_answer(
            problem,
            kind=kind,  # type: ignore[arg-type]
            http_status=problem.status,
            wellformed=True,
        )
        is expected
    )


@pytest.mark.parametrize(
    ("problem", "expected"),
    [
        # Non-Connect / not well-formed: status-only rules.
        (_Problem(type=None, status=429, retry_after=2), _DecisionAction.REPEAT_AFTER),
        (_Problem(type=None, status=429), _DecisionAction.REPEAT),
        (_Problem(type=None, status=503, retry_after=2), _DecisionAction.REPEAT_AFTER),
        (_Problem(type=None, status=503), _DecisionAction.REPEAT),
        (_Problem(type=None, status=502), _DecisionAction.REPEAT),
        (_Problem(type=None, status=500), _DecisionAction.REPEAT),
        # A 2xx whose body was not usable is a transport-level failure.
        (_Problem(type=None, status=200), _DecisionAction.REPEAT),
        # 4xx other than 429 stop the attempt.
        (_Problem(type=None, status=403), _DecisionAction.FAIL_FINAL),
        (_Problem(type=None, status=404), _DecisionAction.FAIL_FINAL),
    ],
)
def test_classify_decision_non_connect_status_only(problem: _Problem, expected: _DecisionAction) -> None:
    assert _classify_decision_answer(problem, kind="accept", http_status=problem.status, wellformed=False) is expected


def test_classify_decision_forged_internal_is_repeated() -> None:
    # A body that claims ``internal`` but is not a well-formed Connect problem
    # (text/html content type, so the caller passes wellformed=False) is a
    # proxy/infrastructure failure, not a final server answer.
    problem = _Problem(type="internal", status=500)
    assert (
        _classify_decision_answer(problem, kind="accept", http_status=500, wellformed=False) is _DecisionAction.REPEAT
    )


def test_classify_decision_body_status_mismatch_is_not_trusted() -> None:
    # The body says 500 (``internal``) but the transport saw a 503: the body is
    # forged or garbled, so the status-only 503 rules apply and the decision is
    # repeated, never abandoned.
    problem = _Problem(type="internal", status=500)
    assert _classify_decision_answer(problem, kind="accept", http_status=503, wellformed=True) is _DecisionAction.REPEAT


# ---------------------------------------------------------------------------
# Secret scrubbing
# ---------------------------------------------------------------------------


def test_scrubber_redacts_urls_access_token_and_bearer() -> None:
    text = (
        "POST https://connect.example/a?access_token=SECRET-URL-TOKEN "
        "with access_token=OTHER-TOKEN&mode=read and Bearer sk-123456"
    )
    scrubbed = _scrub_secrets(text)
    assert "SECRET-URL-TOKEN" not in scrubbed
    assert "OTHER-TOKEN" not in scrubbed
    assert "sk-123456" not in scrubbed
    assert "<url>" in scrubbed
    assert "access_token=<redacted>" in scrubbed
    assert "Bearer <redacted>" in scrubbed


def test_scrubber_redacts_both_token_spellings() -> None:
    # The legacy ``accesstoken=`` spelling is still a capability and must
    # be redacted too, case-insensitively.
    assert _scrub_secrets("accesstoken=old") == "accesstoken=<redacted>"
    assert _scrub_secrets("ACCESS_TOKEN=old") == "ACCESS_TOKEN=<redacted>"
    assert _scrub_secrets("AccessToken=old") == "AccessToken=<redacted>"
    assert "old" not in _scrub_secrets("legacy accesstoken=old&mode=read")


# ---------------------------------------------------------------------------
# Retry-After parsing
# ---------------------------------------------------------------------------


def test_parse_retry_after_delta_seconds() -> None:
    assert _parse_retry_after("30") == 30.0
    assert _parse_retry_after(" 0 ") == 0.0
    assert _parse_retry_after("-5") == 0.0
    assert _parse_retry_after(None) is None
    assert _parse_retry_after("") is None
    assert _parse_retry_after("garbage") is None


def test_parse_retry_after_http_date() -> None:
    raw = formatdate(time.time() + 30, usegmt=True)
    value = _parse_retry_after(raw)
    assert value is not None
    assert 25 <= value <= 35


# ---------------------------------------------------------------------------
# Request body builders
# ---------------------------------------------------------------------------


def test_max_request_body_is_4096() -> None:
    assert MAX_REQUEST_BODY_BYTES == 4096


@pytest.mark.parametrize("key", ["a", "a.b_c-1", "0", "z" * 64])
def test_check_param_key_accepts_valid_keys(key: str) -> None:
    _check_param_key(key, "params")


@pytest.mark.parametrize("key", ["", "Bad", "spaced key", "a" * 65])
def test_check_param_key_rejects_invalid_keys(key: str) -> None:
    with pytest.raises(ValueError, match=r"params key .* is invalid; expected \[a-z0-9\._-\]\{1,64\}"):
        _check_param_key(key, "params")


def test_check_param_key_rejects_reserved_prefix_with_label() -> None:
    with pytest.raises(ValueError, match=r"reply key 'zs\.x' uses the reserved 'zs\.' prefix"):
        _check_param_key("zs.x", "reply")


def test_param_key_call_site_labels() -> None:
    with pytest.raises(ValueError, match=r"params key 'Bad' is invalid"):
        _build_wait_body({"Bad": "v"})
    with pytest.raises(ValueError, match=r"reply key 'Bad' is invalid"):
        _build_decision_body("reject", reply={"Bad": "v"})


def test_build_wait_body_empty_is_none() -> None:
    assert _build_wait_body(None) is None
    assert _build_wait_body({}) is None


def test_build_wait_body_is_compact_utf8() -> None:
    body = _build_wait_body({"k": "v", "emoji": "é"})
    assert body == '{"params":{"k":"v","emoji":"é"}}'.encode()
    assert b"\\u00e9" not in body


@pytest.mark.parametrize(
    "params",
    [
        {"Bad": "v"},
        {"a": 1},
        {"zs.reserved": "v"},
        {"a" * 65: "v"},
        {"": "v"},
        {"spaced key": "v"},
    ],
)
def test_build_wait_body_rejects_invalid_maps(params: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        _build_wait_body(params)  # type: ignore[arg-type]


def test_build_wait_body_rejects_lone_surrogate() -> None:
    with pytest.raises(ValueError):
        _build_wait_body({"a": "\ud800"})


def test_build_accept_body_omits_defaults_and_is_bodyless_when_empty() -> None:
    assert _build_decision_body("accept") is None
    assert _build_decision_body("accept", reply={}) is None
    assert _build_decision_body("accept", transfer=True) is None
    assert _build_decision_body("accept", reply={"a": "b"}) == b'{"reply":{"a":"b"}}'
    assert _build_decision_body("accept", transfer=False) == b'{"transfer":false}'
    assert _build_decision_body("accept", reply={"a": "b"}, transfer=False) == b'{"reply":{"a":"b"},"transfer":false}'


def test_build_reject_body_normalizes_optional_members() -> None:
    assert _build_decision_body("reject") is None
    assert _build_decision_body("reject", message="busy") == b'{"message":"busy"}'
    assert _build_decision_body("reject", message="busy", retry_after=30) == b'{"message":"busy","retry_after":30}'
    assert (
        _build_decision_body("reject", message="m", retry_after=0, reply={"q": "1"})
        == b'{"message":"m","retry_after":0,"reply":{"q":"1"}}'
    )


def test_build_reject_body_allows_max_message() -> None:
    message = "é" * 256  # 512 UTF-8 bytes
    body = _build_decision_body("reject", message=message)
    assert body is not None
    assert message.encode("utf-8") in body


@pytest.mark.parametrize(
    "call",
    [
        lambda: _build_decision_body("nope"),
        lambda: _build_decision_body("accept", message="x"),
        lambda: _build_decision_body("accept", retry_after=1),
        lambda: _build_decision_body("accept", transfer="yes"),  # type: ignore[arg-type]
        lambda: _build_decision_body("reject", transfer=False),
        lambda: _build_decision_body("reject", message="é" * 257),
        lambda: _build_decision_body("reject", retry_after=-1),
        lambda: _build_decision_body("reject", retry_after=86401),
        lambda: _build_decision_body("reject", retry_after=True),
        lambda: _build_decision_body("reject", reply={"Bad": "v"}),
    ],
)
def test_build_decision_body_rejects_invalid_input(call: object) -> None:
    with pytest.raises(ValueError):
        call()  # type: ignore[operator]


def test_check_body_cap_boundary_with_non_ascii() -> None:
    raw = "é".encode() * (MAX_REQUEST_BODY_BYTES // 2)
    assert len(raw) == MAX_REQUEST_BODY_BYTES
    assert _check_body_cap(raw) is raw  # exactly the cap is accepted
    with pytest.raises(ValueError):
        _check_body_cap(raw + b"x")
    with pytest.raises(ValueError):
        _check_body_cap(raw, cap=MAX_REQUEST_BODY_BYTES - 1)


def test_build_decision_body_enforces_cap_for_accept_and_reject() -> None:
    reply = {"k": "x" * 4078}
    expected = b'{"reply":{"k":"' + b"x" * 4078 + b'"}}'
    assert len(expected) == MAX_REQUEST_BODY_BYTES
    assert _build_decision_body("accept", reply=reply) == expected
    assert _build_decision_body("reject", reply=reply) == expected
    over = {"k": "x" * 4079}
    for kind in ("accept", "reject"):
        with pytest.raises(ValueError, match="request body is 4097 bytes, over the 4096-byte cap"):
            _build_decision_body(kind, reply=over)


def test_wait_body_non_ascii_counts_utf8_bytes() -> None:
    # The wrapper ``{"params":{"k":""}}`` is 19 bytes; 2038 U+00E9 characters
    # (2 bytes each) plus one ASCII byte land on exactly 4096 bytes.
    value = "é" * 2038 + "x"
    assert len(value.encode("utf-8")) == 4077
    body = _build_wait_body({"k": value})
    assert body is not None
    assert body == b'{"params":{"k":"' + value.encode("utf-8") + b'"}}'
    assert len(body) == MAX_REQUEST_BODY_BYTES
    _check_body_cap(body)  # exactly the cap is accepted
    with pytest.raises(ValueError, match="request body is 4097 bytes, over the 4096-byte cap"):
        _build_wait_body({"k": value + "x"})


# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------


def test_peer_declined_transfer_error() -> None:
    error = PeerDeclinedTransferError(
        session_id="session-1",
        peer_params={"proto": "job/1"},
        peer_reply={"queue": "7"},
        stream_path="/s",
        connect_api_url="https://connect.example",
        retries=2,
    )
    assert isinstance(error, ConnectionFailedError)
    assert error.stream_path == "/s"
    assert error.connect_api_url == "https://connect.example"
    assert error.session_id == "session-1"
    assert error.peer_params == {"proto": "job/1"}
    assert error.peer_reply == {"queue": "7"}
    assert error.detail == ("the peer vetoed the data transfer; the session completed without one (session session-1)")
    message = str(error)
    assert message == error.detail
    # The ConnectionFailedError retry/last_error wording must not leak in: the
    # session completed, nothing failed and there is no retry to report.
    assert "Connection failed" not in message
    assert "retries" not in message
    # A last_error is kept as context but never appended to the message.
    with_error = PeerDeclinedTransferError(retries=3, last_error=RuntimeError("boom"))
    assert with_error.last_error is not None
    assert "boom" not in str(with_error)
    assert str(with_error) == "the peer vetoed the data transfer; the session completed without one"
    assert with_error.detail == str(with_error)


def test_peer_rejected_error_keeps_old_kwargs_and_adds_peer_maps() -> None:
    error = PeerRejectedError(
        peer_message="busy",
        peer_role="writer",
        peer_params={"proto": "job/1"},
        peer_reply={"queue": "7"},
        retry_after=7.0,
        stream_path="/s",
        connect_api_url="https://connect.example",
    )
    assert error.peer_message == "busy"
    assert error.peer_role == "writer"
    assert error.peer_params == {"proto": "job/1"}
    assert error.peer_reply == {"queue": "7"}
    assert error.retry_after == 7.0
    assert error.error_code == "rejected"
    assert error.status == 404
    assert "busy" in str(error)
    assert "retry after 7 s" in str(error)

    old_style = PeerRejectedError(peer_message="no", retries=1, status=404, stream_path="/s")
    assert old_style.peer_params == {}
    assert old_style.peer_reply == {}
    assert old_style.retry_after is None
    assert old_style.peer_role is None
    assert old_style.retries == 1
    assert "retry after" not in str(old_style)


@pytest.mark.parametrize(
    ("detail", "peer_message", "expected"),
    [
        (
            "stream not found",
            "busy",
            "Connection failed: rejected (404): stream not found: busy; retry after 5 s",
        ),
        (
            None,
            "busy",
            "Connection failed: rejected (404): peer rejected the connection: busy; retry after 5 s",
        ),
        (
            "stream not found",
            None,
            "Connection failed: rejected (404): stream not found; retry after 5 s",
        ),
        (
            None,
            None,
            "Connection failed: rejected (404): peer rejected the connection; retry after 5 s",
        ),
    ],
)
def test_rejected_error_message_puts_peer_message_before_retry_hint(
    detail: str | None, peer_message: str | None, expected: str
) -> None:
    problem = _Problem(
        type="rejected",
        status=404,
        detail=detail,
        peer_message=peer_message,
        retry_after=5,
    )
    error = _rejected_error(
        problem,
        retries=0,
        last_error=None,
        stream_path="/a",
        connect_api_url="https://connect.example",
    )
    assert str(error) == expected
