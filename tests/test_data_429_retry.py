# SPDX-License-Identifier: MIT
"""Data API ``429`` repeats.

A ``429`` is answered before the access token is validated or the transfer
starts, so the same request MAY be repeated with the same token after
``retry-after`` as long as it can still start within ``transfer.expires_in``.
Every other failure ends the dispatch.  A writer repeats only when no body
bytes were sent; a body that has already been streamed cannot be replayed.
"""

from __future__ import annotations

import time

import pytest
from aiohttp import web

import zebrastream.io._core as core
from tests._staged_helpers import (
    data_server,
    download_outcome,
    outcome_from_url,
    pair_dispatches,
    session_from_url,
    upload_outcome,
)
from tests.connect_stub import ConnectStub
from zebrastream.io._exceptions import DownloadError, UploadError

pytestmark = pytest.mark.anyio


@pytest.fixture(autouse=True)
def _no_retry_after_floor(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep the end-to-end repeat tests fast; the floor has its own tests."""
    monkeypatch.setattr(core, "DATA_429_MIN_RETRY_AFTER", 0.0)


async def test_reader_repeats_429_with_the_same_token() -> None:
    requests: list[str] = []

    async def handler(request: web.Request) -> web.Response:
        requests.append(request.headers.get("Authorization", ""))
        if len(requests) == 1:
            return web.Response(status=429, text="rate limited", headers={"Retry-After": "0"})
        return web.Response(status=200, body=b"payload-bytes", content_type="application/octet-stream")

    async with data_server(handler=handler, path=None) as origin:
        outcome = outcome_from_url(
            f"{origin}/data/demo?session=s&mode=read",
            "reader",
            token="one-shot-token",
            expires_in=10,
            stream_path="/demo",
            session="s",
        )
        data = await download_outcome(outcome)

    assert data == b"payload-bytes"
    assert len(requests) == 2
    assert requests[0] == requests[1] == "Bearer one-shot-token"


async def test_writer_repeats_429_before_any_body_bytes() -> None:
    methods: list[str] = []

    async def handler(request: web.Request) -> web.Response:
        methods.append(request.method)
        if len(methods) == 1:
            return web.Response(status=429, text="rate limited", headers={"Retry-After": "0"})
        await request.read()
        return web.Response(
            status=200,
            body=b"[STATE:TRANSFER_SUCCESSFUL]\n",
            content_type="text/plain",
        )

    async with data_server(handler=handler, path=None) as origin:
        outcome = outcome_from_url(
            f"{origin}/data/demo?session=s&mode=write",
            "writer",
            token="one-shot-token",
            expires_in=10,
            stream_path="/demo",
            session="s",
        )
        await upload_outcome(outcome, b"payload")

    assert methods == ["PUT", "PUT"]


async def test_other_data_status_is_not_retried() -> None:
    requests: list[str] = []

    async def handler(request: web.Request) -> web.Response:
        requests.append(request.method)
        return web.Response(status=500, text="boom")

    async with data_server(handler=handler, path=None) as origin:
        outcome = outcome_from_url(
            f"{origin}/data/demo?session=s&mode=read",
            "reader",
            token="one-shot-token",
            expires_in=10,
            stream_path="/demo",
            session="s",
        )
        with pytest.raises(DownloadError):
            await download_outcome(outcome)

    assert len(requests) == 1


async def test_writer_does_not_replay_a_429_after_body_bytes() -> None:
    methods: list[str] = []

    async def handler(request: web.Request) -> web.Response:
        methods.append(request.method)
        # Read the body first: the handler's 100-continue makes the client send
        # it, so a repeat would replay a partially consumed stream.
        await request.read()
        return web.Response(status=429, text="rate limited", headers={"Retry-After": "0"})

    async with data_server(handler=handler, path=None) as origin:
        outcome = outcome_from_url(
            f"{origin}/data/demo?session=s&mode=write",
            "writer",
            token="one-shot-token",
            expires_in=10,
            stream_path="/demo",
            session="s",
        )
        with pytest.raises(UploadError):
            await upload_outcome(outcome, b"payload")

    assert methods == ["PUT"], "a writer must not replay a request whose body was sent"


async def test_download_429_error_names_retry_after_and_answering_hop() -> None:
    async def handler(request: web.Request) -> web.Response:
        return web.Response(
            status=429,
            text="rate limited",
            headers={"Retry-After": "10", "Via": "1.1 haproxy\x1b[31m", "Server": "zs-data"},
        )

    async with data_server(handler=handler, path=None) as origin:
        outcome = outcome_from_url(
            f"{origin}/data/demo?session=s&mode=read",
            "reader",
            token="one-shot-token",
            expires_in=3,
            stream_path="/demo",
            session="s",
        )
        with pytest.raises(DownloadError) as excinfo:
            await download_outcome(outcome)

    message = str(excinfo.value)
    assert "retry-after=10" in message
    assert "via=1.1 haproxy" in message
    assert "server=zs-data" in message
    assert "\x1b" not in message


async def test_upload_429_after_body_bytes_names_retry_after_and_answering_hop(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def handler(request: web.Request) -> web.Response:
        await request.read()
        return web.Response(
            status=429,
            text="rate limited",
            headers={"Retry-After": "0", "Via": "1.1 haproxy"},
        )

    async with data_server(handler=handler, path=None) as origin:
        outcome = outcome_from_url(
            f"{origin}/data/demo?session=s&mode=write",
            "writer",
            token="one-shot-token",
            expires_in=10,
            stream_path="/demo",
            session="s",
        )
        with caplog.at_level("WARNING", logger="zebrastream"):
            with pytest.raises(UploadError) as excinfo:
                await upload_outcome(outcome, b"payload")

    message = str(excinfo.value)
    assert "retry-after=0" in message
    assert "via=1.1 haproxy" in message
    assert "already sent" in message
    assert any("not repeating the PUT" in record.getMessage() for record in caplog.records)


def test_retry_after_below_the_floor_is_raised_to_it(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(core, "DATA_429_MIN_RETRY_AFTER", 1.0)
    session = session_from_url(
        "http://unused/data/demo?session=s&mode=read",
        token="one-shot-token",
        expires_in=30,
        stream_path="/demo",
        session="s",
    )

    assert core._data_429_retry_delay(session, "0") == 1.0
    assert core._data_429_retry_delay(session, "0.2") == 1.0
    assert core._data_429_retry_delay(session, "5") == 5.0, "a longer server delay is kept as is"


def test_floored_retry_after_still_respects_the_lifetime(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(core, "DATA_429_MIN_RETRY_AFTER", 1.0)
    # Retry-After 0 would fit, but the floored 1 s plus the start margin does not.
    session = session_from_url(
        "http://unused/data/demo?session=s&mode=read",
        token="one-shot-token",
        expires_in=3,
        stream_path="/demo",
        session="s",
    )

    assert core._data_429_retry_delay(session, "0") is None


def test_missing_retry_after_is_not_defaulted_to_the_floor(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(core, "DATA_429_MIN_RETRY_AFTER", 1.0)
    session = session_from_url(
        "http://unused/data/demo?session=s&mode=read",
        token="one-shot-token",
        expires_in=30,
        stream_path="/demo",
        session="s",
    )

    assert core._data_429_retry_delay(session, None) is None
    assert core._data_429_retry_delay(session, "soon") is None


async def test_retry_after_zero_waits_at_least_the_floor(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(core, "DATA_429_MIN_RETRY_AFTER", 0.3)
    stamps: list[float] = []

    async def handler(request: web.Request) -> web.Response:
        stamps.append(time.monotonic())
        if len(stamps) == 1:
            return web.Response(status=429, text="rate limited", headers={"Retry-After": "0"})
        return web.Response(status=200, body=b"ok", content_type="application/octet-stream")

    async with data_server(handler=handler, path=None) as origin:
        outcome = outcome_from_url(
            f"{origin}/data/demo?session=s&mode=read",
            "reader",
            token="one-shot-token",
            expires_in=10,
            stream_path="/demo",
            session="s",
        )
        assert await download_outcome(outcome) == b"ok"

    assert stamps[1] - stamps[0] >= 0.3


async def test_429_does_not_consume_the_single_use_token() -> None:
    """A 429 arrives before authorization, so the same token still works."""
    async with ConnectStub(accept_window=5.0) as stub:
        writer = stub.peer("writer", "/demo")
        reader_dispatch, writer_dispatch = await pair_dispatches(stub, "/demo")

        # Put the writer's data in place so the reader's GET can complete.
        assert (await writer.put_data(writer_dispatch, b"stub-payload"))[0] == 200

        transfer = reader_dispatch["transfer"]
        outcome = outcome_from_url(
            str(transfer["url"]),
            "reader",
            token=str(transfer["access_token"]),
            expires_in=int(transfer["expires_in"]),
            stream_path="/demo",
            session="s",
        )
        stub.data_rate_limit_first = 1

        assert await download_outcome(outcome) == b"stub-payload"

        # The 429 did not spend the token: the repeat was authorized exactly
        # once and the token is recorded as used only once.
        assert stub.data_token_uses[transfer["access_token"]] == 1
        assert [r.method for r in stub.data_requests] == ["PUT", "GET", "GET"]
