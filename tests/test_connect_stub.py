# SPDX-License-Identifier: MIT
"""Tests for the Connect pairing stub itself.

Everything here drives the stub through its raw :meth:`ConnectStub.fetch` /
:meth:`ConnectStub.peer` helpers (no client code from ``src``).  The first
half covers the wait side (routing, query and body validation, auth, offers);
the second half covers the decision side (held/detached accepts, rejects,
transfer veto, ``confirm=auto`` and the fault hooks).
"""

from __future__ import annotations

import asyncio
import json
import urllib.parse
from functools import partial
from typing import Any

import aiohttp
import pytest

from tests._common import cancel, until
from tests._staged_helpers import matched_pair
from tests.connect_stub import (
    DECISION_HTTP_204_ON_ACCEPT,
    DECISION_HTTP_500_HTML_FORGED,
    DECISION_HTTP_502_FORGED_INTERNAL,
    DECISION_PROCESS_THEN_DROP,
    DECISION_REPLACED_ON_ONLY_REQUEST,
    ConnectStub,
    problem,
)

pytestmark = pytest.mark.anyio

PATH = "demo/stream"
WAIT_PATH = f"{PATH}:wait"
API_KEY = "stub-api-key"


def _body(response: Any) -> dict[str, Any]:
    parsed = response.json()
    assert isinstance(parsed, dict)
    return parsed


# ---------------------------------------------------------------------------
# Transport: method, stream address, query validation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("method", ["GET", "POST", "PUT", "DELETE"])
async def test_bare_stream_is_not_a_route(method: str) -> None:
    """The bare stream has no verb: it is a ``404`` before authentication."""
    async with ConnectStub() as stub:
        response = await stub.fetch(method, PATH, query={"mode": "read"}, auth=False)
        assert response.status == 404
        assert response.headers["Content-Type"].startswith("application/problem+json")
        body = _body(response)
        assert body["status"] == 404
        assert body["type"] == "urn:zebrastream:problem:invalid-request"
        assert body["title"] == "Not Found"
        assert body["detail"]


@pytest.mark.parametrize(
    "path",
    [
        f"{PATH}:nope",
        f"{PATH}:",
        f"{PATH}/",
        f"{PATH}/:wait",
        f"{PATH}/:accept",
        f"{PATH}:Wait",
        f"{PATH}:WAIT",
        f"{PATH}:wait/",
    ],
    ids=[
        "unknown",
        "empty-verb",
        "trailing-slash",
        "trailing-slash-wait",
        "trailing-slash-accept",
        "wrong-case",
        "upper-case",
        "verb-then-slash",
    ],
)
async def test_unknown_or_malformed_verb_is_404(path: str) -> None:
    async with ConnectStub() as stub:
        response = await stub.fetch("POST", path, query={"mode": "read"}, auth=False)
        assert response.status == 404
        assert _body(response)["type"] == "urn:zebrastream:problem:invalid-request"


@pytest.mark.parametrize(
    ("path", "allow", "wrong_method"),
    [
        (WAIT_PATH, "POST", "PUT"),
        (f"{PATH}:accept", "PUT", "POST"),
        (f"{PATH}:reject", "PUT", "GET"),
    ],
    ids=["wait", "accept", "reject"],
)
async def test_wrong_method_on_a_verb_answers_405_with_its_allow(
    path: str,
    allow: str,
    wrong_method: str,
) -> None:
    async with ConnectStub() as stub:
        # No Authorization: the method is checked by routing, before auth.
        response = await stub.fetch(wrong_method, path, auth=False)
        assert response.status == 405
        assert response.headers["Allow"] == allow
        body = _body(response)
        assert body["status"] == 405
        assert body["type"] == "urn:zebrastream:problem:invalid-request"
        assert body["title"] == "Method Not Allowed"


async def test_percent_encoded_colon_behaves_like_colon() -> None:
    async with ConnectStub() as stub:
        wait = await stub.fetch("POST", f"{PATH}%3Await", query={"mode": "read", "timeout": "0"})
        assert wait.status == 200
        assert _body(wait)["state"] == "expired"

        accept = await stub.fetch("POST", f"{PATH}%3Aaccept", auth=False)
        assert accept.status == 405
        assert accept.headers["Allow"] == "PUT"


async def test_draining_answers_a_wait_but_not_another_route() -> None:
    async with ConnectStub() as stub:
        stub.queue_wait_action(problem("unavailable", 503, headers={"retry-after": "1"}))

        # A non-wait route is still a 404: draining applies to ``:wait`` only,
        # and the queued fault stays for the next wait.
        bare = await stub.fetch("POST", PATH, query={"mode": "read"})
        assert bare.status == 404

        draining = await stub.fetch("POST", WAIT_PATH, query={"mode": "read"})
        assert draining.status == 503
        body = _body(draining)
        assert body["type"].endswith("unavailable")
        assert draining.headers["retry-after"] == "1"


async def test_draining_does_not_block_a_decision_put() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)

        # Queue two drains: a decision PUT must neither answer 503 nor consume
        # one of them.
        stub.queue_wait_action(problem("unavailable", 503, headers={"retry-after": "1"}))
        stub.queue_wait_action(problem("unavailable", 503, headers={"retry-after": "1"}))
        draining = await stub.fetch("POST", WAIT_PATH, query={"mode": "read"})
        assert draining.status == 503

        held = asyncio.create_task(reader.accept(offer, reply={"r": "1"}))
        await until(lambda: len(stub.accept_requests) >= 1, timeout=2.0)
        second_offer = await asyncio.wait_for(writer_task, 3)
        outcome = await writer.accept(second_offer, reply={"w": "2"})
        first = await asyncio.wait_for(held, 3)
        assert first["state"] == "dispatched"
        assert outcome["state"] == "dispatched"

        still_draining = await stub.fetch("POST", WAIT_PATH, query={"mode": "read"})
        assert still_draining.status == 503


@pytest.mark.parametrize(
    "path",
    ["Demo/stream", "demo//stream", "demo/Strea m"],
    ids=["uppercase", "empty-segment", "space"],
)
async def test_stream_address_validation(path: str) -> None:
    async with ConnectStub() as stub:
        response = await stub.fetch("POST", f"{path}:wait", query={"mode": "read"})
        assert response.status == 422
        body = _body(response)
        assert body["type"] == "urn:zebrastream:problem:invalid-request"
        assert body["errors"]


@pytest.mark.parametrize(
    "query",
    [
        [("mode", "await-writer")],
        [("mode", "await-reader")],
        [("mode", "read"), ("format", "json")],
        [("mode", "read"), ("ack_format", "json")],
        [("mode", "read"), ("redirect", "true")],
        [("mode", "read"), ("accesstoken", "x")],
        [("mode", "read"), ("mode", "write")],
        [("mode", "read"), ("ack", "sometimes")],
        [("mode", "read"), ("ack", "auto")],
        [("mode", "read"), ("confirm", "sometimes")],
        [("mode", "read"), ("timeout", "-1")],
        [("mode", "read"), ("keepalive", "1.5")],
        [("mode", "read"), ("decision", "ack")],
        [("mode", "read"), ("access_token", "x")],
    ],
    ids=[
        "pre1-await-writer",
        "pre1-await-reader",
        "pre1-format",
        "pre1-ack-format",
        "pre1-redirect",
        "pre1-accesstoken",
        "repeated-mode",
        "bad-ack",
        "removed-ack-auto",
        "bad-confirm",
        "negative-timeout",
        "float-keepalive",
        "decision-member-on-wait",
        "access-token-on-wait",
    ],
)
async def test_bad_query_members_422(query: list[tuple[str, str]]) -> None:
    async with ConnectStub() as stub:
        # No Authorization on purpose: parameters are checked before auth.
        response = await stub.fetch("POST", WAIT_PATH, query=query, auth=False)
        assert response.status == 422
        body = _body(response)
        assert body["type"] == "urn:zebrastream:problem:invalid-request"
        assert body["errors"]


async def test_missing_mode_is_422_before_auth() -> None:
    async with ConnectStub() as stub:
        response = await stub.fetch("POST", WAIT_PATH, auth=False)
        assert response.status == 422
        assert any(error["loc"] == ["query", "mode"] for error in _body(response)["errors"])


async def test_removed_wait_members_are_422_and_confirm_is_accepted() -> None:
    async with ConnectStub() as stub:
        # ``ack`` was renamed to ``confirm``; ``decision`` and ``access_token``
        # belong to a decision URL and are no wait members.
        for member in ("ack", "decision", "access_token"):
            response = await stub.fetch("POST", WAIT_PATH, query={"mode": "read", member: "x"}, auth=False)
            assert response.status == 422, member
            assert any(error["loc"] == ["query", member] for error in _body(response)["errors"]), member

        ok = await stub.fetch("POST", WAIT_PATH, query={"mode": "read", "confirm": "auto", "timeout": "0"})
        assert ok.status == 200
        assert _body(ok)["state"] == "expired"


async def test_integer_digit_cap() -> None:
    async with ConnectStub() as stub:
        for name in ("timeout", "keepalive"):
            response = await stub.fetch("POST", WAIT_PATH, query={"mode": "read", name: "1" * 19}, auth=False)
            assert response.status == 422, name
            assert any(error["loc"] == ["query", name] for error in _body(response)["errors"])


# ---------------------------------------------------------------------------
# Body: size cap, content type, schema
# ---------------------------------------------------------------------------


def _padded_params_body(total: int) -> bytes:
    prefix = b'{"params":{"a":"'
    suffix = b'"}}'
    filler = b"x" * (total - len(prefix) - len(suffix))
    body = prefix + filler + suffix
    assert len(body) == total
    return body


async def test_body_cap_is_checked_before_content_type() -> None:
    async with ConnectStub(body_cap=256) as stub:
        oversized = _padded_params_body(257)
        # No content type: the cap must still win with 413.
        response = await stub.fetch("POST", WAIT_PATH, query={"mode": "read"}, body=oversized, auth=False)
        assert response.status == 413
        body = _body(response)
        assert body["type"] == "urn:zebrastream:problem:payload-too-large"

        # Exactly the cap is accepted (and, with timeout=0, times out at once).
        exact = _padded_params_body(256)
        response = await stub.fetch(
            "POST",
            WAIT_PATH,
            query={"mode": "read", "timeout": "0"},
            body=exact,
            content_type="application/json",
        )
        assert response.status == 200
        assert _body(response)["state"] == "expired"


async def test_non_json_body_answers_415() -> None:
    async with ConnectStub() as stub:
        response = await stub.fetch(
            "POST",
            WAIT_PATH,
            query={"mode": "read"},
            body=b'{"params":{}}',
            content_type="text/plain",
        )
        assert response.status == 415
        assert _body(response)["type"].endswith("unsupported-media-type")

        # An empty body counts as no body, whatever the content type.
        response = await stub.fetch(
            "POST",
            WAIT_PATH,
            query={"mode": "read", "timeout": "0"},
            body=b"",
            content_type="text/plain",
        )
        assert response.status == 200
        assert _body(response)["state"] == "expired"


@pytest.mark.parametrize(
    "body",
    [
        b"{",
        b"[]",
        b'{"params":{},"extra":1}',
        b'{"params":{"a":"1","a":"2"}}',
        b'{"params":[]}',
        b'{"params":null}',
        b'{"params":{"Bad":"1"}}',
        b'{"params":{"zs.internal":"1"}}',
        b'{"params":{"a":1}}',
        b'{"params":{"a":null}}',
        b'{"params":{"a":"\\ud800"}}',
    ],
    ids=[
        "invalid-json",
        "non-object",
        "unknown-member",
        "duplicate-key",
        "params-not-object",
        "params-null",
        "bad-key",
        "reserved-key",
        "non-string-value",
        "null-value",
        "lone-surrogate",
    ],
)
async def test_invalid_bodies_422_with_errors(body: bytes) -> None:
    async with ConnectStub() as stub:
        response = await stub.fetch(
            "POST",
            WAIT_PATH,
            query={"mode": "read"},
            body=body,
            content_type="application/json",
            auth=False,
        )
        assert response.status == 422
        payload = _body(response)
        assert payload["type"] == "urn:zebrastream:problem:invalid-request"
        assert payload["errors"]
        # Validation errors never echo input.
        assert response.body.decode().count("Bad") == 0


async def test_trailing_newline_is_rejected_in_key_segment_and_integer() -> None:
    async with ConnectStub() as stub:
        # A parameter key with a trailing newline (regex ``fullmatch``).
        key = await stub.fetch(
            "POST",
            WAIT_PATH,
            query={"mode": "read"},
            body=b'{"params":{"a\\n":"1"}}',
            content_type="application/json",
            auth=False,
        )
        assert key.status == 422
        assert any(error["loc"] == ["body", "params", "<key>"] for error in _body(key)["errors"])

        # A query integer with a trailing newline.
        integer = await stub.fetch("POST", WAIT_PATH, query={"mode": "read", "timeout": "1\n"}, auth=False)
        assert integer.status == 422
        assert any(error["loc"] == ["query", "timeout"] for error in _body(integer)["errors"])

        # A stream segment with a trailing newline (percent-encoded in the URL).
        segment = await stub.fetch("POST", f"{PATH}%0A:wait", query={"mode": "read"}, auth=False)
        assert segment.status == 422
        assert any(error["loc"] == ["path", "stream"] for error in _body(segment)["errors"])


# ---------------------------------------------------------------------------
# Authentication
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("headers", "auth", "status"),
    [
        (None, False, 403),
        ({"Authorization": "Basic abc"}, False, 403),
        ({"Authorization": "Bearer"}, False, 403),
        ({"Authorization": "Bearer "}, False, 403),
        ({"Authorization": "Bearer abc def"}, False, 403),
        ({"Authorization": "Bearer\tstub-api-key"}, False, 403),
        ({"Authorization": "Bearer wrong-key"}, False, 401),
        (None, True, 200),
    ],
    ids=["missing", "basic", "no-token", "empty-token", "space-in-key", "tab-in-key", "wrong-key", "valid"],
)
async def test_wait_authentication(
    headers: dict[str, str] | None,
    auth: bool,
    status: int,
) -> None:
    async with ConnectStub() as stub:
        response = await stub.fetch(
            "POST",
            WAIT_PATH,
            query={"mode": "read", "timeout": "0"},
            headers=headers,
            auth=auth,
        )
        assert response.status == status
        if status >= 400:
            body = _body(response)
            assert body["status"] == status
            assert body["type"].startswith("urn:zebrastream:problem:")
        else:
            assert _body(response)["state"] == "expired"


# ---------------------------------------------------------------------------
# timeout=0 and the waiting room
# ---------------------------------------------------------------------------


async def test_timeout_zero_is_immediate_and_does_not_displace() -> None:
    async with ConnectStub(accept_window=2.0) as stub:
        writer = stub.peer("writer", PATH, params={"w": "1"})
        writer_task = asyncio.create_task(writer.wait())
        await until(lambda: len(stub.wait_requests) >= 1, timeout=2.0)

        loop = asyncio.get_running_loop()
        started = loop.time()
        poll = await stub.fetch("POST", WAIT_PATH, query={"mode": "read", "timeout": "0"})
        elapsed = loop.time() - started
        assert poll.status == 200
        assert _body(poll)["state"] == "expired"
        assert elapsed < 0.5

        # The existing writer was not displaced by the poll.
        reader = stub.peer("reader", PATH)
        reader_task = asyncio.create_task(reader.wait())
        offer = await asyncio.wait_for(writer_task, 3)
        assert offer["state"] == "matched"
        assert offer["peer"]["params"] == {}
        await cancel(reader_task)


async def test_newest_same_role_wait_replaces_older() -> None:
    async with ConnectStub(accept_window=2.0) as stub:
        older = stub.peer("reader", PATH)
        older_task = asyncio.create_task(older.wait())
        await until(lambda: len(stub.wait_requests) >= 1, timeout=2.0)

        newer = stub.peer("reader", PATH)
        newer_task = asyncio.create_task(newer.wait())

        replaced = await asyncio.wait_for(older_task, 3)
        assert replaced["status"] == 409
        assert replaced["type"].endswith("replaced")
        assert not newer_task.done()

        await cancel(newer_task)


# ---------------------------------------------------------------------------
# Matching, offers and the single negotiation slot
# ---------------------------------------------------------------------------


async def test_match_offer_shape_and_decision_urls() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        reader = stub.peer("reader", PATH, params={"size": "large"})
        writer = stub.peer("writer", PATH, params={"size": "small"})
        reader_task = asyncio.create_task(reader.wait())
        await until(lambda: len(stub.wait_requests) >= 1, timeout=2.0)
        writer_task = asyncio.create_task(writer.wait())

        offer = await asyncio.wait_for(reader_task, 3)
        assert offer["state"] == "matched"
        assert offer["status"] == 200
        assert offer["role"] == "reader"
        assert offer["session"]
        assert offer["expires_in"] == 5
        assert offer["peer"] == {"role": "writer", "params": {"size": "small"}}

        accept = urllib.parse.urlsplit(offer["accept"]["url"])
        reject = urllib.parse.urlsplit(offer["reject"]["url"])
        assert accept.scheme == "http" and accept.netloc == reject.netloc
        # A decision URL is on the stream path plus its verb; the verb selects
        # accept or reject and the capability is the ``access_token`` member.
        assert accept.path == f"/v0/{PATH}:accept"
        assert reject.path == f"/v0/{PATH}:reject"
        accept_query = urllib.parse.parse_qs(accept.query)
        reject_query = urllib.parse.parse_qs(reject.query)
        assert set(accept_query) == {"access_token"}
        assert set(reject_query) == {"access_token"}
        assert accept_query["access_token"] == reject_query["access_token"]
        assert "decision" not in accept_query and "decision" not in reject_query
        token = accept_query["access_token"][0]
        assert token in stub.issued_tokens
        # The literal URL keeps characters that break under naive re-quoting.
        assert "%2B" in accept.query and "%2F" in accept.query and "~" in accept.query

        # T2's wait stays silent until T1 decides.
        await asyncio.sleep(0.1)
        assert not writer_task.done()

        # T1's accept is held: the request stays open with no bytes until T2 decides.
        accept_task = asyncio.create_task(reader.accept(offer))
        await until(lambda: len(stub.accept_requests) >= 1, timeout=2.0)
        await asyncio.sleep(0.1)
        assert not accept_task.done()

        await cancel(accept_task)
        await cancel(writer_task)


async def test_second_wait_is_requeued_after_first_never_decides() -> None:
    async with ConnectStub(accept_window=1.0) as stub:
        reader = stub.peer("reader", PATH, params={"r": "old"})
        writer = stub.peer("writer", PATH, params={"w": "old"})
        reader_task = asyncio.create_task(reader.wait())
        await until(lambda: len(stub.wait_requests) >= 1, timeout=2.0)
        writer_task = asyncio.create_task(writer.wait())

        first_offer = await asyncio.wait_for(reader_task, 3)
        assert first_offer["peer"]["params"] == {"w": "old"}

        await asyncio.sleep(1.15)  # T1 never decides (past the advertised E)
        assert not writer_task.done(), "T2's wait must stay silent after a silent T1"

        newcomer = stub.peer("reader", PATH, params={"r": "new"})
        newcomer_task = asyncio.create_task(newcomer.wait())
        second_offer = await asyncio.wait_for(writer_task, 3)
        assert second_offer["state"] == "matched"
        assert second_offer["session"] != first_offer["session"]
        assert second_offer["peer"]["params"] == {"r": "new"}

        await cancel(newcomer_task)


async def test_slot_cannot_be_replaced_and_requeue_loses_to_newer_waiter() -> None:
    async with ConnectStub(accept_window=0.3) as stub:
        reader = stub.peer("reader", PATH)
        writer = stub.peer("writer", PATH)
        reader_task = asyncio.create_task(reader.wait())
        await until(lambda: len(stub.wait_requests) >= 1, timeout=2.0)
        writer_task = asyncio.create_task(writer.wait())

        offer = await asyncio.wait_for(reader_task, 3)
        assert offer["state"] == "matched"

        # The slot peer cannot be replaced; a newer same-role wait queues.
        newcomer = stub.peer("writer", PATH)
        newcomer_task = asyncio.create_task(newcomer.wait())
        await asyncio.sleep(0.05)
        assert not writer_task.done(), "the slot's writer must not be replaced"
        assert not newcomer_task.done()

        # When T1 never decides, T2 is requeued, but the newer writer already
        # holds the waiting room: T2 is replaced.
        replaced = await asyncio.wait_for(writer_task, 3)
        assert replaced["status"] == 409
        assert replaced["type"].endswith("replaced")
        assert not newcomer_task.done()

        await cancel(newcomer_task)


async def test_drop_after_match_requeues_second_peer() -> None:
    async with ConnectStub(accept_window=0.4) as stub:
        stub.queue_wait_action("drop_after_match")
        reader = stub.peer("reader", PATH)
        writer = stub.peer("writer", PATH)
        reader_task = asyncio.create_task(reader.wait())
        await until(lambda: len(stub.wait_requests) >= 1, timeout=2.0)
        writer_task = asyncio.create_task(writer.wait())

        with pytest.raises(Exception):  # noqa: B017 - transport failure shape varies
            await asyncio.wait_for(reader_task, 3)

        # The lost offer silently requeues T2; it can match a new peer.
        await asyncio.sleep(0.05)
        assert not writer_task.done()
        newcomer = stub.peer("reader", PATH, params={"r": "new"})
        newcomer_task = asyncio.create_task(newcomer.wait())
        offer = await asyncio.wait_for(writer_task, 3)
        assert offer["state"] == "matched"
        assert offer["peer"]["params"] == {"r": "new"}

        await cancel(newcomer_task)


# ---------------------------------------------------------------------------
# Streamed form
# ---------------------------------------------------------------------------


async def test_streamed_form_headers_heartbeats_and_timeout_record() -> None:
    async with ConnectStub(keepalive_min=0.2) as stub:
        peer = stub.peer("reader", PATH, keepalive=1, timeout=1)
        loop = asyncio.get_running_loop()
        started = loop.time()
        stream = await peer.open_wait()
        assert stream.status == 200
        assert stream.headers["Content-Type"].startswith("application/json")
        assert stream.headers["zebrastream-keepalive"] == "0.2"
        assert stream.headers["zebrastream-timeout"] == "1"
        assert "no-store" in stream.headers["cache-control"]
        assert "no-transform" in stream.headers["cache-control"]

        first_delay, first_bytes = await asyncio.wait_for(stream.first_chunk(), 1.0)
        assert first_bytes == b"\n"
        assert first_delay < 0.5, "the registration newline must arrive immediately"

        await asyncio.sleep(0.35)
        assert stream.body.count(b"\n") >= 2, "a heartbeat newline must arrive"
        assert not stream.finished, "the wait is still open without a peer"

        body = await stream.json()
        elapsed = loop.time() - started
        assert body["status"] == 200
        assert body["state"] == "expired"
        assert body["headers"]["zebrastream-timeout"] == "1"
        assert stream.body.startswith(b"\n")
        assert stream.body.endswith(b"}")
        assert 0.9 <= elapsed <= 4.0


async def test_configured_timeout_cap_is_reported() -> None:
    async with ConnectStub(timeout_cap=5, keepalive_min=0.2) as stub:
        peer = stub.peer("reader", PATH, keepalive=1, timeout=100)
        stream = await peer.open_wait()
        assert stream.headers["zebrastream-timeout"] == "5"
        await stream.close()


async def test_configured_min_timeout_floor_is_reported() -> None:
    async with ConnectStub(min_timeout=5, keepalive_min=0.2) as stub:
        peer = stub.peer("reader", PATH, keepalive=1, timeout=2)
        stream = await peer.open_wait()
        assert stream.headers["zebrastream-timeout"] == "5"
        await stream.close()


async def test_streamed_problem_carries_headers_member() -> None:
    async with ConnectStub(keepalive_min=0.2) as stub:
        stub.queue_wait_action(problem("unavailable", 503, headers={"retry-after": "30"}, streamed=True))
        peer = stub.peer("reader", PATH, keepalive=1)
        stream = await peer.open_wait()
        assert stream.status == 200
        body = await stream.json()
        assert body["status"] == 503
        assert body["type"].endswith("unavailable")
        assert body["headers"]["retry-after"] == "30"


async def test_streamed_timeout_zero_keeps_http_200() -> None:
    async with ConnectStub(keepalive_min=0.2) as stub:
        peer = stub.peer("reader", PATH, keepalive=1, timeout=0)
        stream = await peer.open_wait()
        assert stream.status == 200
        assert stream.headers["zebrastream-timeout"] == "0"
        body = await stream.json()
        assert body["status"] == 200
        assert body["state"] == "expired"
        assert body["headers"]["zebrastream-timeout"] == "0"


async def test_validation_failures_are_never_streamed() -> None:
    async with ConnectStub() as stub:
        response = await stub.fetch(
            "POST",
            WAIT_PATH,
            query={"mode": "await-writer", "keepalive": "1"},
        )
        assert response.status == 422
        assert response.headers["Content-Type"].startswith("application/problem+json")
        assert "zebrastream-keepalive" not in response.headers


# ---------------------------------------------------------------------------
# Non-streamed problems and request records
# ---------------------------------------------------------------------------


async def test_injected_rate_limit_uses_real_header() -> None:
    async with ConnectStub() as stub:
        stub.queue_wait_action(problem("rate-limited", 429, headers={"retry-after": "3"}))
        response = await stub.fetch("POST", WAIT_PATH, query={"mode": "read"})
        assert response.status == 429
        assert response.headers["retry-after"] == "3"
        body = _body(response)
        assert body["status"] == 429
        assert body["type"].endswith("rate-limited")
        assert "headers" not in body


async def test_wait_request_record_fields() -> None:
    async with ConnectStub() as stub:
        body = json.dumps({"params": {"proto": "job/1", "size": "large"}}).encode()
        await stub.fetch(
            "POST",
            WAIT_PATH,
            query={"mode": "write", "timeout": "0"},
            headers={"X-Test": "yes"},
            body=body,
            content_type="application/json; charset=utf-8",
        )
        record = stub.wait_requests[-1]
        assert record.method == "POST"
        assert record.stream == "/demo/stream"
        assert record.path == "demo/stream"
        assert record.query == {"mode": ["write"], "timeout": ["0"]}
        assert record.body == body
        assert record.params == {"proto": "job/1", "size": "large"}
        assert record.mode == "write"
        assert record.role == "writer"
        assert record.confirm == "manual"
        assert record.timeout == 0
        assert record.streamed is False
        assert record.has_authorization is True
        assert record.authorization_valid is True
        assert record.headers["Authorization"] == f"Bearer {API_KEY}"
        assert record.headers["X-Test"] == "yes"


async def test_validation_failure_never_registers_a_wait() -> None:
    async with ConnectStub(accept_window=2.0) as stub:
        bad = await stub.fetch("POST", WAIT_PATH, query={"mode": "read", "format": "json"})
        assert bad.status == 422

        # A subsequent valid wait registers normally, so nothing leaked.
        reader = stub.peer("reader", PATH)
        reader_task = asyncio.create_task(reader.wait())
        await until(lambda: len(stub.wait_requests) >= 2, timeout=2.0)
        writer = stub.peer("writer", PATH)
        writer_task = asyncio.create_task(writer.wait())
        offer = await asyncio.wait_for(reader_task, 3)
        assert offer["state"] == "matched"
        await cancel(writer_task)


# ---------------------------------------------------------------------------
# confirm=auto freshness on the wait side
# ---------------------------------------------------------------------------


async def test_auto_fresh_first_leaves_second_manual_offered() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        reader = stub.peer("reader", PATH, confirm="auto", params={"r": "1"})
        writer = stub.peer("writer", PATH, confirm="manual", params={"w": "2"})
        reader_task = asyncio.create_task(reader.wait())
        await until(lambda: len(stub.wait_requests) >= 1, timeout=2.0)
        writer_task = asyncio.create_task(writer.wait())

        offer = await asyncio.wait_for(writer_task, 3)
        assert offer["state"] == "matched"
        assert offer["role"] == "writer"
        assert offer["peer"]["params"] == {"r": "1"}
        assert "reject" in offer

        # The implied first peer's wait stays open for the outcome.
        await asyncio.sleep(0.05)
        assert not reader_task.done()
        await cancel(reader_task)


# ---------------------------------------------------------------------------
# Decision side: T1/T2 flow, held, detached and reattached requests
# ---------------------------------------------------------------------------

_matched_pair = partial(
    matched_pair,
    path=PATH,
    reader_params={"r": "1"},
    writer_params={"w": "2"},
    until_timeout=2.0,
)


async def test_held_accept_is_silent_then_detached_and_reattached() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)
        held = asyncio.create_task(reader.accept(offer, reply={"r": "1"}))
        await until(lambda: len(stub.accept_requests) >= 1, timeout=2.0)

        second_offer = await asyncio.wait_for(writer_task, 3)

        # Detach: the client gives up its held connection.
        await cancel(held)
        await until(lambda: stub.decision_requests[-1].outcome == "detached", timeout=2.0)

        # Reattach with the same body before the deadline.
        reattached = asyncio.create_task(reader.accept(offer, reply={"r": "1"}))
        await until(lambda: stub.decision_requests[-1].outcome == "pending", timeout=2.0)
        outcome = await writer.accept(second_offer, reply={"w": "2"})
        first_outcome = await asyncio.wait_for(reattached, 3)

        assert first_outcome["state"] == "dispatched"
        assert outcome["state"] == "dispatched"
        assert first_outcome["session"] == outcome["session"]


async def test_identical_held_accept_replaces_the_older_request() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)
        old = asyncio.create_task(reader.accept(offer, reply={"r": "1"}))
        await until(lambda: len(stub.accept_requests) >= 1, timeout=2.0)
        new = asyncio.create_task(reader.accept(offer, reply={"r": "1"}))
        await until(
            lambda: len(stub.accept_requests) >= 2 and stub.decision_requests[-1].outcome == "pending", timeout=2.0
        )

        replaced = await asyncio.wait_for(old, 3)
        assert replaced["status"] == 409
        assert replaced["type"].endswith("replaced")

        second_offer = await asyncio.wait_for(writer_task, 3)
        await writer.accept(second_offer)
        outcome = await asyncio.wait_for(new, 3)
        assert outcome["state"] == "dispatched"


async def test_stored_answer_repeats_with_same_token_and_remaining_expiry() -> None:
    async with ConnectStub(accept_window=5.0, transfer_lifetime=30.0) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)
        first_accept = asyncio.create_task(reader.accept(offer, reply={"r": "1"}))
        await until(lambda: len(stub.accept_requests) >= 1, timeout=2.0)
        second_offer = await asyncio.wait_for(writer_task, 3)
        await writer.accept(second_offer, reply={"w": "2"})
        await asyncio.wait_for(first_accept, 3)

        await asyncio.sleep(0.05)
        first_reader_outcome = await asyncio.wait_for(first_accept, 3)
        repeat = await reader.accept(offer, reply={"r": "1"})
        assert repeat["state"] == "dispatched"
        assert repeat["transfer"]["access_token"] == first_reader_outcome["transfer"]["access_token"]
        assert repeat["transfer"]["expires_in"] <= first_reader_outcome["transfer"]["expires_in"]
        assert repeat["peer"] == first_reader_outcome["peer"]


async def test_first_decision_after_the_window_is_session_gone() -> None:
    async with ConnectStub(accept_window=1.0) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)
        await asyncio.sleep(1.15)
        late = await reader.accept(offer)
        assert late["status"] == 410
        assert late["type"].endswith("session-gone")
        # T2 never saw an offer; it was silently requeued.
        assert not writer_task.done()
        await cancel(writer_task)


async def test_unknown_and_ended_capabilities_answer_session_gone() -> None:
    async with ConnectStub(accept_window=0.3) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)
        bogus_url = f"{stub.url_for(PATH)}:accept?access_token=not-a-token"
        bogus = await reader.put_decision(bogus_url)
        assert bogus.status == 410
        assert _body(bogus)["type"].endswith("session-gone")

        # A GET on a decision URL is a method error, not a capability lookup.
        method_error = await reader.request_url("GET", bogus_url)
        assert method_error.status == 405
        assert method_error.headers["Allow"] == "PUT"

        await cancel(writer_task)


def _raw(payload: Any) -> bytes:
    return json.dumps(payload, separators=(",", ":")).encode()


async def test_decision_url_token_survives_naive_requoting_and_rewriting_is_detected() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)
        url = str(offer["accept"]["url"])
        assert url.split("?", 1)[0].endswith(f"/v0/{PATH}:accept")
        assert "%2B" in url and "%2F" in url and "~" in url

        # A client that unquotes the query and rebuilds it naively turns the
        # encoded ``+`` into a space, so the capability no longer resolves.
        parsed = urllib.parse.urlsplit(url)
        values = urllib.parse.parse_qs(parsed.query)
        assert set(values) == {"access_token"}
        naive = f"{parsed.scheme}://{parsed.netloc}{parsed.path}?access_token={values['access_token'][0]}"
        mangled = await reader.put_decision(naive)
        assert mangled.status == 410
        assert _body(mangled)["type"].endswith("session-gone")
        # A decision carries no Authorization header, and the record shows that
        # as an absent key (not an empty/redacted value).
        assert "authorization" not in stub.decision_requests[-1].headers

        # Using the URL exactly as issued works and the decision can be held.
        held = asyncio.create_task(reader.accept(offer))
        await until(lambda: len(stub.accept_requests) >= 1, timeout=2.0)
        assert not held.done()
        await cancel(held)
        await cancel(writer_task)


async def test_decision_query_takes_access_token_only() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)
        url = str(offer["accept"]["url"])
        for extra in ("decision=accept", "mode=read", "timeout=1"):
            response = await reader.put_decision(f"{url}&{extra}")
            assert response.status == 422, extra
            body = _body(response)
            assert body["type"].endswith("invalid-request")
            assert body["errors"]

        duplicate = await reader.put_decision(f"{url}&access_token=other")
        assert duplicate.status == 422

        # None of that consumed the decision: a plain accept is still held.
        held = asyncio.create_task(reader.accept(offer))
        await until(lambda: len(stub.accept_requests) >= 1, timeout=2.0)
        assert not held.done()
        await cancel(held)
        await cancel(writer_task)


async def test_fractional_window_advertises_whole_second_e_that_is_enforced() -> None:
    # ``accept_window=0.3`` advertises E=1; a decision at 0.5 s is inside the
    # advertised window and must not answer 410 even though it is past 0.3 s.
    async with ConnectStub(accept_window=0.3) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)
        assert offer["expires_in"] == 1
        await asyncio.sleep(0.5)
        held = asyncio.create_task(reader.accept(offer))
        await until(lambda: len(stub.accept_requests) >= 1, timeout=2.0)
        await asyncio.sleep(0.1)
        assert not held.done(), "a decision inside the advertised E must be held, not 410"
        await cancel(held)
        await cancel(writer_task)


async def test_decision_after_e_within_grace_is_still_accepted() -> None:
    async with ConnectStub(accept_window=1.0, accept_grace=0.5) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)
        assert offer["expires_in"] == 1
        await asyncio.sleep(1.2)  # past E, inside E + grace
        held = asyncio.create_task(reader.accept(offer, reply={"r": "1"}))
        await until(lambda: len(stub.accept_requests) >= 1, timeout=2.0)
        await asyncio.sleep(0.1)
        assert not held.done(), "a decision inside E + grace must be accepted"

        second_offer = await asyncio.wait_for(writer_task, 3)
        await writer.accept(second_offer)
        outcome = await asyncio.wait_for(held, 3)
        assert outcome["state"] == "dispatched"


# ---------------------------------------------------------------------------
# Rejects
# ---------------------------------------------------------------------------


async def test_streamed_rejected_problem_carries_headers_member() -> None:
    async with ConnectStub(accept_window=5.0, keepalive_min=0.1) as stub:
        reader = stub.peer("reader", PATH)
        writer = stub.peer("writer", PATH, keepalive=1)
        reader_task = asyncio.create_task(reader.wait())
        await until(lambda: len(stub.wait_requests) >= 1, timeout=2.0)
        writer_stream = await writer.open_wait()
        offer = await asyncio.wait_for(reader_task, 3)
        await reader.reject(offer, "busy", retry_after=7)

        record = await writer_stream.json()
        assert record["status"] == 404
        assert record["type"].endswith("rejected")
        assert record["message"] == "busy"
        assert record["headers"]["retry-after"] == "7"


async def test_reject_response_headers_are_set() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)
        held = asyncio.create_task(reader.put_decision(str(offer["accept"]["url"])))
        await until(lambda: len(stub.accept_requests) >= 1, timeout=2.0)
        second_offer = await asyncio.wait_for(writer_task, 3)

        await writer.reject(second_offer, "nope", retry_after=12)
        response = await asyncio.wait_for(held, 3)
        assert response.status == 404
        assert response.headers["retry-after"] == "12"

        # A raw repeat of the same accept returns the same stored answer.
        repeat = await reader.put_decision(str(offer["accept"]["url"]))
        assert repeat.status == 404
        assert repeat.headers["retry-after"] == "12"


# ---------------------------------------------------------------------------
# Fast track, liveness and re-check
# ---------------------------------------------------------------------------


async def test_stale_auto_peer_gets_liveness_offer_and_bare_accept() -> None:
    async with ConnectStub(accept_window=0.2) as stub:
        reader = stub.peer("reader", PATH, confirm="auto", params={"r": "1"})
        reader_task = asyncio.create_task(reader.wait())
        await until(lambda: len(stub.wait_requests) >= 1, timeout=2.0)
        await asyncio.sleep(0.3)  # the reader wait is now stale
        writer = stub.peer("writer", PATH, confirm="auto", params={"w": "2"})
        writer_task = asyncio.create_task(writer.wait())

        offer = await asyncio.wait_for(reader_task, 3)
        assert offer["state"] == "matched"
        assert "reject" not in offer

        reader_outcome = await reader.accept(offer, bodyless=True)
        writer_outcome = await asyncio.wait_for(writer_task, 3)
        assert reader_outcome["state"] == "dispatched"
        assert writer_outcome["state"] == "dispatched"
        assert reader_outcome["peer"]["params"] == {"w": "2"}
        assert reader_outcome["peer"]["reply"] == {}


async def test_liveness_accept_with_empty_object_is_422_and_not_consumed() -> None:
    async with ConnectStub(accept_window=0.2) as stub:
        reader = stub.peer("reader", PATH, confirm="auto")
        reader_task = asyncio.create_task(reader.wait())
        await until(lambda: len(stub.wait_requests) >= 1, timeout=2.0)
        await asyncio.sleep(0.3)
        writer = stub.peer("writer", PATH, confirm="auto")
        writer_task = asyncio.create_task(writer.wait())
        offer = await asyncio.wait_for(reader_task, 3)

        bad = await reader.accept_response(offer, bodyless=False)
        assert bad.status == 422
        assert _body(bad)["type"].endswith("invalid-request")

        outcome = await reader.accept(offer, bodyless=True)
        assert outcome["state"] == "dispatched"
        await asyncio.wait_for(writer_task, 3)


async def test_implied_auto_peer_is_rechecked_after_the_last_turn() -> None:
    async with ConnectStub(accept_window=0.3, accept_grace=0.3) as stub:
        reader = stub.peer("reader", PATH, confirm="auto", params={"r": "1"})
        writer = stub.peer("writer", PATH, confirm="manual", params={"w": "2"})
        reader_task = asyncio.create_task(reader.wait())
        await until(lambda: len(stub.wait_requests) >= 1, timeout=2.0)
        writer_task = asyncio.create_task(writer.wait())

        writer_offer = await asyncio.wait_for(writer_task, 3)
        assert writer_offer["state"] == "matched"
        await asyncio.sleep(0.35)  # the implied reader is now stale, T2 is still in its grace

        writer_accept = asyncio.create_task(writer.accept(writer_offer, reply={"w": "2"}))
        await until(lambda: len(stub.accept_requests) >= 1, timeout=2.0)
        reader_offer = await asyncio.wait_for(reader_task, 3)
        assert "reject" not in reader_offer, "the stale implied peer needs a liveness-only offer"
        assert reader_offer["peer"]["params"] == {"w": "2"}

        reader_outcome = await reader.accept(reader_offer, bodyless=True)
        writer_outcome = await asyncio.wait_for(writer_accept, 3)
        assert reader_outcome["state"] == "dispatched"
        assert writer_outcome["state"] == "dispatched"
        assert reader_outcome["peer"]["reply"] == {"w": "2"}


# ---------------------------------------------------------------------------
# Decision validation: failures never consume the decision
# ---------------------------------------------------------------------------


async def test_decision_validation_failures_do_not_consume_the_decision() -> None:
    async with ConnectStub(accept_window=5.0, body_cap=4096) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)
        accept_url = str(offer["accept"]["url"])
        reject_url = str(offer["reject"]["url"])

        # 413 wins over the missing content type (cap-first rule).
        oversized = await reader.put_decision(accept_url, raw=b"x" * 4097, content_type=None)
        assert oversized.status == 413
        assert _body(oversized)["type"].endswith("payload-too-large")

        wrong_type = await reader.put_decision(accept_url, raw=b'{"reply":{}}', content_type="text/plain")
        assert wrong_type.status == 415
        assert _body(wrong_type)["type"].endswith("unsupported-media-type")

        for body in (
            b"{",
            b"[]",
            b'{"reply":[]}',
            b'{"reply":{"Bad":"1"}}',
            b'{"reply":{"zs.reserved":"1"}}',
            b'{"reply":{"a":1}}',
            b'{"reply":{"a":"1","a":"2"}}',
            b'{"reply":{},"extra":1}',
            b'{"reply":{"a":"1"},"transfer":"yes"}',
        ):
            response = await reader.put_decision(accept_url, raw=body)
            assert response.status == 422, body
            assert _body(response)["errors"]

        for body in (
            b'{"transfer":false}',
            b'{"retry_after":86401}',
            b'{"retry_after":-1}',
            b'{"retry_after":true}',
            b'{"message":1}',
            b'{"message":"' + b"x" * 513 + b'"}',
        ):
            response = await reader.put_decision(reject_url, raw=body)
            assert response.status == 422, body

        # Nothing was consumed: the valid accept is held and completes normally.
        held = asyncio.create_task(reader.accept(offer, reply={"ok": "1"}))
        await until(lambda: len(stub.accept_requests) >= 1, timeout=2.0)
        second_offer = await asyncio.wait_for(writer_task, 3)
        outcome = await writer.accept(second_offer, reply={"w": "2"})
        held_outcome = await asyncio.wait_for(held, 3)
        assert held_outcome["state"] == "dispatched"
        assert outcome["state"] == "dispatched"


async def test_bodyless_accept_for_a_full_offer_means_empty_reply() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)
        held = asyncio.create_task(reader.accept(offer, bodyless=True))
        await until(lambda: len(stub.accept_requests) >= 1, timeout=2.0)
        second_offer = await asyncio.wait_for(writer_task, 3)
        outcome = await writer.accept(second_offer, bodyless=True)
        first = await asyncio.wait_for(held, 3)
        assert outcome["peer"]["reply"] == {}
        assert first["peer"]["reply"] == {}


# ---------------------------------------------------------------------------
# Deadline table and retention
# ---------------------------------------------------------------------------


async def test_attached_held_accept_gets_peer_timeout_at_the_deadline() -> None:
    async with ConnectStub(accept_window=1.0) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)
        held = asyncio.create_task(reader.accept(offer))
        await until(lambda: len(stub.accept_requests) >= 1, timeout=2.0)
        second_offer = await asyncio.wait_for(writer_task, 3)  # T2 offered, never decides

        outcome = await asyncio.wait_for(held, 3)
        assert outcome["status"] == 404
        assert outcome["type"].endswith("peer-timeout")

        late = await writer.accept(second_offer)
        assert late["status"] == 410
        assert late["type"].endswith("session-gone")


async def test_implied_first_peer_gets_a_terminal_answer_on_its_wait() -> None:
    async with ConnectStub(accept_window=1.0) as stub:
        reader = stub.peer("reader", PATH, confirm="auto")
        writer = stub.peer("writer", PATH, confirm="manual")
        reader_task = asyncio.create_task(reader.wait())
        await until(lambda: len(stub.wait_requests) >= 1, timeout=2.0)
        writer_task = asyncio.create_task(writer.wait())

        writer_offer = await asyncio.wait_for(writer_task, 3)
        # The implied reader never receives an offer; at the deadline its wait is
        # answered with the terminal problem instead of staying open forever.
        outcome = await asyncio.wait_for(reader_task, 3)
        assert outcome["status"] == 404
        assert outcome["type"].endswith("peer-timeout")

        late = await writer.accept(writer_offer)
        assert late["status"] == 410


async def test_detached_held_accept_gets_session_gone_on_next_repeat() -> None:
    async with ConnectStub(accept_window=1.0) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)
        held = asyncio.create_task(reader.accept(offer))
        await until(lambda: len(stub.accept_requests) >= 1, timeout=2.0)
        await asyncio.wait_for(writer_task, 3)
        await cancel(held)
        await until(lambda: stub.decision_requests[-1].outcome == "detached", timeout=2.0)

        await asyncio.sleep(1.15)  # past the deadline, within answer retention
        repeat = await reader.accept(offer)
        assert repeat["status"] == 410
        assert repeat["type"].endswith("session-gone")


async def test_reject_answer_is_retained_for_about_one_window() -> None:
    async with ConnectStub(accept_window=0.3) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)
        assert await reader.reject(offer, "busy") == 204
        assert await reader.reject(offer, "busy") == 204  # identical repeat
        await asyncio.wait_for(writer_task, 3)

        await asyncio.sleep(0.35)
        after = await reader.reject_response(offer, "busy")
        assert after.status == 410
        assert _body(after)["type"].endswith("session-gone")


async def test_transfer_answers_are_retained_until_shortly_before_expiry() -> None:
    async with ConnectStub(accept_window=2.0, transfer_lifetime=1.6, retention_margin=1.0) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)
        held = asyncio.create_task(reader.accept(offer))
        await until(lambda: len(stub.accept_requests) >= 1, timeout=2.0)
        second_offer = await asyncio.wait_for(writer_task, 3)
        await writer.accept(second_offer)
        first = await asyncio.wait_for(held, 3)
        assert "transfer" in first

        repeat = await reader.accept(offer)
        assert repeat["transfer"]["access_token"] == first["transfer"]["access_token"]

        await asyncio.sleep(0.7)  # past `expiry - 1 s`, but before the token expires
        after = await reader.accept(offer)
        assert after["status"] == 410
        assert after["type"].endswith("session-gone")


# ---------------------------------------------------------------------------
# Fault injection and request records
# ---------------------------------------------------------------------------


async def test_fault_drop_connection_after_reading_the_request() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)
        stub.queue_accept_action("drop_connection")
        with pytest.raises(aiohttp.ClientError):
            await reader.accept(offer)
        assert stub.decision_requests[-1].outcome == "detached"

        # The dropped request consumed nothing; an identical repeat works.
        held = asyncio.create_task(reader.accept(offer))
        await until(lambda: len(stub.accept_requests) >= 1, timeout=2.0)
        second_offer = await asyncio.wait_for(writer_task, 3)
        await writer.accept(second_offer)
        assert (await asyncio.wait_for(held, 3))["state"] == "dispatched"


async def test_fault_process_then_drop_stores_the_decision_and_answer() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)
        stub.queue_accept_action(DECISION_PROCESS_THEN_DROP)
        with pytest.raises(aiohttp.ClientError):
            await reader.accept(offer, reply={"r": "1"})
        assert stub.decision_requests[-1].fault == DECISION_PROCESS_THEN_DROP
        assert stub.decision_requests[-1].outcome == "processed-then-dropped"

        # The decision was processed and the token stored; repeating with the
        # same body reattaches and later returns the stored answer.
        held = asyncio.create_task(reader.accept(offer, reply={"r": "1"}))
        await until(
            lambda: len(stub.accept_requests) >= 2 and stub.decision_requests[-1].outcome == "pending", timeout=2.0
        )
        second_offer = await asyncio.wait_for(writer_task, 3)
        await writer.accept(second_offer)
        outcome = await asyncio.wait_for(held, 3)
        assert outcome["state"] == "dispatched"

        repeat = await reader.accept(offer, reply={"r": "1"})
        assert repeat["state"] == "dispatched"
        assert repeat["transfer"]["access_token"] == outcome["transfer"]["access_token"]


async def test_fault_forged_internal_responses_are_not_well_formed_problems() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)

        stub.queue_accept_action(DECISION_HTTP_500_HTML_FORGED)
        html = await reader.accept_response(offer)
        assert html.status == 500
        assert html.headers["Content-Type"].startswith("text/html")
        assert b"urn:zebrastream:problem:internal" in html.body

        stub.queue_accept_action(DECISION_HTTP_502_FORGED_INTERNAL)
        forged = await reader.accept_response(offer)
        assert forged.status == 502
        assert forged.headers["Content-Type"].startswith("application/problem+json")
        forged_body = forged.json()
        assert forged_body["type"] == "urn:zebrastream:problem:internal"
        assert forged_body["status"] == 500 != forged.status

        # Neither fault consumed the decision: a normal accept still works.
        held = asyncio.create_task(reader.accept(offer, reply={"r": "1"}))
        await until(lambda: len(stub.accept_requests) >= 1, timeout=2.0)
        second_offer = await asyncio.wait_for(writer_task, 3)
        await writer.accept(second_offer)
        outcome = await asyncio.wait_for(held, 3)
        assert outcome["state"] == "dispatched"


@pytest.mark.parametrize(
    ("action", "status", "needle", "outcome", "resolves_on_repeat"),
    [
        ("http_500", 500, "internal", "internal", False),
        ("http_502_html", 502, "Bad Gateway", "non-connect", False),
        ("http_429_rate_limited", 429, "rate-limited", "rate-limited", False),
        ("http_503_unavailable", 503, "unavailable", "unavailable", False),
        ("redirect_302", 302, "", "redirect", False),
        ("garbage_json", 200, "dispatched", "garbage", False),
        (DECISION_HTTP_204_ON_ACCEPT, 204, "", "invalid-accept-204", True),
        (DECISION_REPLACED_ON_ONLY_REQUEST, 409, "replaced", "replaced", True),
    ],
    ids=[
        "http-500",
        "http-502-html",
        "http-429",
        "http-503",
        "redirect-302",
        "garbage-json",
        "204-on-accept",
        "replaced",
    ],
)
async def test_decision_fault_actions(
    action: str,
    status: int,
    needle: str,
    outcome: str,
    resolves_on_repeat: bool,
) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)
        reply = {"r": "1"} if action == DECISION_REPLACED_ON_ONLY_REQUEST else None
        stub.queue_accept_action(action)
        response = await reader.accept_response(offer, reply=reply)
        assert response.status == status
        if action == "http_502_html":
            assert response.headers["Content-Type"].startswith("text/html")
        if action in ("http_429_rate_limited", "http_503_unavailable"):
            assert response.headers["retry-after"] == "1"
        if action == "redirect_302":
            assert response.headers["Location"] == stub.connect_api_url
        elif action == "garbage_json":
            with pytest.raises(ValueError):
                json.loads(response.body)
        elif action == DECISION_HTTP_204_ON_ACCEPT:
            assert response.body == b""
            assert response.headers.get("Content-Type") is None
        elif action == DECISION_REPLACED_ON_ONLY_REQUEST:
            body = response.json()
            assert body["type"] == "urn:zebrastream:problem:replaced"
            assert body["status"] == 409
        else:
            assert needle in response.body.decode()
        assert stub.decision_requests[-1].fault == action
        assert stub.decision_requests[-1].outcome == outcome

        if resolves_on_repeat:
            held = asyncio.create_task(reader.accept(offer, reply=reply))
            await until(lambda: stub.decision_requests[-1].outcome == "pending", timeout=2.0)
            second_offer = await asyncio.wait_for(writer_task, 3)
            await writer.accept(second_offer)
            result = await asyncio.wait_for(held, 3)
            assert result["state"] == "dispatched"
        else:
            await cancel(writer_task)


async def test_decision_fail_first_n_and_request_counter() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)
        stub.decision_fail_first = 2
        for _ in range(2):
            response = await reader.reject_response(offer, "busy")
            assert response.status == 503
            assert response.headers["retry-after"] == "1"
        assert stub.decision_request_count == 2

        assert await reader.reject(offer, "busy") == 204
        assert stub.decision_request_count == 3
        await asyncio.wait_for(writer_task, 3)


async def test_decision_request_records_capture_headers_and_redact_values() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)
        token = urllib.parse.parse_qs(urllib.parse.urlsplit(offer["accept"]["url"]).query)["access_token"][0]
        body = _raw({"reply": {"r": "1"}})
        held = asyncio.create_task(
            reader.put_decision(
                str(offer["accept"]["url"]),
                raw=body,
                headers={
                    "Authorization": "Bearer ignored-on-decisions",
                    "Cookie": "session=secret",
                    "X-Trace": "trace-1",
                },
            )
        )
        await until(lambda: len(stub.decision_requests) >= 1, timeout=2.0)
        second_offer = await asyncio.wait_for(writer_task, 3)
        await writer.accept(second_offer)
        await asyncio.wait_for(held, 3)

        first = stub.decision_requests[0]
        assert first.method == "PUT"
        assert first.kind == "accept"
        assert first.role == "reader"
        assert first.body == body
        assert first.status == 200
        assert first.outcome == "outcome"
        assert stub.accept_requests[0].has_authorization is True  # ignored, never checked
        # Lowercased names; credential values are redacted but the keys remain.
        assert first.headers["authorization"] == "<redacted>"
        assert first.headers["cookie"] == "<redacted>"
        assert first.headers["x-trace"] == "trace-1"
        assert first.content_type == "application/json"
        # The literal request target is preserved so URL rewriting is detectable
        # (it therefore contains the token, unlike the redacted log below).
        assert first.raw_url_path_and_query.startswith(f"/v0/{PATH}:accept?")
        assert "%2B" in first.raw_url_path_and_query and "~" in first.raw_url_path_and_query
        parsed = urllib.parse.parse_qs(urllib.parse.urlsplit(first.raw_url_path_and_query).query)
        assert set(parsed) == {"access_token"}
        assert parsed["access_token"] == [token]
        assert stub.decision_request_count == len(stub.decision_requests)


# ---------------------------------------------------------------------------
# Transfer and the stub's data endpoint
# ---------------------------------------------------------------------------


async def test_outcome_transfer_is_a_working_data_url() -> None:
    async with ConnectStub(accept_window=5.0, transfer_lifetime=60.0) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)
        held = asyncio.create_task(reader.accept(offer, reply={"r": "1"}))
        await until(lambda: len(stub.accept_requests) >= 1, timeout=2.0)
        second_offer = await asyncio.wait_for(writer_task, 3)
        writer_outcome = await writer.accept(second_offer, reply={"w": "2"})
        reader_outcome = await asyncio.wait_for(held, 3)

        reader_transfer = reader_outcome["transfer"]
        writer_transfer = writer_outcome["transfer"]
        assert f"session={reader_outcome['session']}" in reader_transfer["url"]
        assert "mode=read" in reader_transfer["url"]
        assert "mode=write" in writer_transfer["url"]
        assert reader_transfer["access_token"] != writer_transfer["access_token"]

        status, _ = await writer.put_data(writer_outcome, b"hello")
        assert status == 200
        status, data = await reader.get_data(reader_outcome)
        assert status == 200 and data == b"hello"

        # The URL carries a signed-looking timeout/signature and must be used
        # verbatim.
        assert "timeout=30" in reader_transfer["url"]
        assert "sig=" in reader_transfer["url"]
        assert stub.data_token_uses[reader_transfer["access_token"]] == 1
        assert stub.data_token_uses[writer_transfer["access_token"]] == 1

        # The token is single-use: a second request with the same token is
        # rejected without serving the payload again.
        status, body = await reader.get_data(reader_outcome)
        assert status == 401
        assert json.loads(body)["detail"] == "Access token already used"
        assert stub.data_token_uses[reader_transfer["access_token"]] == 2


async def test_detached_accept_gets_the_stored_rejection_on_its_next_repeat() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)
        held = asyncio.create_task(reader.accept(offer, reply={"r": "1"}))
        await until(lambda: len(stub.accept_requests) >= 1, timeout=2.0)
        second_offer = await asyncio.wait_for(writer_task, 3)

        await cancel(held)
        await until(lambda: stub.decision_requests[-1].outcome == "detached", timeout=2.0)

        # A reject needs no liveness from the detached peer.
        assert await writer.reject(second_offer, "gone", retry_after=3) == 204
        repeat = await reader.accept(offer, reply={"r": "1"})
        assert repeat["status"] == 404
        assert repeat["type"].endswith("rejected")
        assert repeat["message"] == "gone"


async def test_both_detached_deadline_stores_peer_timeout_for_the_second_peer() -> None:
    async with ConnectStub(accept_window=1.0) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)
        first = asyncio.create_task(reader.accept(offer))
        await until(lambda: len(stub.accept_requests) >= 1, timeout=2.0)
        second_offer = await asyncio.wait_for(writer_task, 3)
        await cancel(first)
        await until(lambda: stub.decision_requests[-1].outcome == "detached", timeout=2.0)

        second = asyncio.create_task(writer.accept(second_offer))
        await until(
            lambda: len(stub.accept_requests) >= 2 and stub.decision_requests[-1].outcome == "pending", timeout=2.0
        )
        await cancel(second)
        await until(lambda: stub.decision_requests[-1].outcome == "detached", timeout=2.0)

        await asyncio.sleep(1.15)  # past the fixed session deadline
        late_second = await writer.accept(second_offer)
        assert late_second["status"] == 404
        assert late_second["type"].endswith("peer-timeout")
        late_first = await reader.accept(offer)
        assert late_first["status"] == 410
        assert late_first["type"].endswith("session-gone")


async def test_accept_normalization_empty_body_equals_empty_reply_and_transfer_true() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        reader, writer, offer, writer_task = await _matched_pair(stub)
        # `{}` is a valid accept for a full offer and equals a body-less accept.
        first = asyncio.create_task(reader.accept_response(offer, bodyless=False))
        await until(lambda: len(stub.accept_requests) >= 1, timeout=2.0)
        second_offer = await asyncio.wait_for(writer_task, 3)
        await writer.accept(second_offer, reply={"w": "2"})
        first_response = await asyncio.wait_for(first, 3)
        assert first_response.status == 200

        repeat = await reader.accept_response(offer, bodyless=True)
        assert repeat.status == 200
        assert _body(repeat)["peer"]["reply"] == {"w": "2"}
