# SPDX-License-Identifier: MIT
"""Secrets sweep at DEBUG over the data phase and its failure paths.

Every scenario captures ALL logs at DEBUG (root logger and ``zebrastream.io``)
and asserts that no bearer secret appears in:

* the captured log text (including exception text logged on a record);
* ``str()`` / ``repr()`` of the raised exception;
* any exception in its ``__cause__``/``__context__`` chain;
* the full traceback as formatted by :func:`traceback.format_exception`.

Scenarios: a full successful handshake plus transfer, a final decision failure,
a Data API ``401``, and a connection reset mid-request.
"""

from __future__ import annotations

import asyncio
import logging
import traceback
import urllib.parse
from collections.abc import Coroutine
from typing import Any

import pytest

from tests._common import until
from tests._staged_helpers import (
    connect_once,
    data_server,
    download_outcome,
    outcome_from_url,
    pair_sdk_with_peer,
    upload_outcome,
)
from tests.connect_stub import DECISION_REDIRECT_302, ConnectStub
from zebrastream.io._core import AsyncWriter, Outcome
from zebrastream.io._exceptions import (
    AuthenticationError,
    ConnectionFailedError,
    DownloadError,
    UploadError,
)

pytestmark = pytest.mark.anyio

PATH = "secrets/sweep"
STREAM_PATH = f"/{PATH}"
API_KEY = "api-key-SECRET-sweep-5c901c6"
URL_MARKER = "urlMARKERsweep42"


@pytest.fixture(autouse=True)
def _mute_stub_access_log(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ignore the in-process test server's own request log.

    ``aiohttp.access`` logs the *server* side's request target (including the
    query a real relay would log); it is the stub's output, not the client's.
    Client logs are still captured from the root logger at DEBUG.
    """
    monkeypatch.setattr(logging.getLogger("aiohttp.access"), "disabled", True)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _connect_writer(stub: ConnectStub) -> Coroutine[Any, Any, Outcome]:
    """The SDK writer's Connect phase (wait + accept) against *stub*."""
    return connect_once(stub, "write", STREAM_PATH, connect_timeout=None, keepalive_interval=0)


def _query_token(raw_url_path_and_query: str) -> str:
    query = urllib.parse.urlsplit(raw_url_path_and_query).query
    return urllib.parse.parse_qs(query)["access_token"][0]


def _all_log_text(caplog: pytest.LogCaptureFixture) -> str:
    assert caplog.records, "no log records captured; the check would be vacuous"
    parts = [caplog.text]
    for record in caplog.records:
        parts.append(record.getMessage())
        if record.exc_info:
            parts.append("".join(traceback.format_exception(*record.exc_info)))
    return "\n".join(parts)


def _exception_chain(exc: BaseException) -> list[BaseException]:
    chain: list[BaseException] = []
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        chain.append(current)
        current = current.__cause__ or current.__context__
    return chain


def _exception_text(exc: BaseException) -> str:
    parts = [str(exc), repr(exc)]
    parts.append("".join(traceback.format_exception(type(exc), exc, exc.__traceback__)))
    for item in _exception_chain(exc):
        parts.extend((str(item), repr(item)))
    return "\n".join(parts)


def _zebrastream_logs(caplog: pytest.LogCaptureFixture) -> str:
    records = [record for record in caplog.records if record.name.startswith("zebrastream")]
    assert records, "no zebrastream log records captured; the check would be vacuous"
    return "\n".join(record.getMessage() for record in records)


def _assert_no_secrets(
    secrets: list[str],
    exc: BaseException | None = None,
    *,
    caplog: pytest.LogCaptureFixture | None = None,
) -> None:
    texts: dict[str, str] = {}
    if caplog is not None:
        texts["logs"] = _all_log_text(caplog)
    if exc is not None:
        texts["exception"] = _exception_text(exc)
    for secret in secrets:
        assert secret, "an empty secret would make the check vacuous"
        for where, text in texts.items():
            assert secret not in text, f"{where} leaked a bearer secret: {secret!r}"


# ---------------------------------------------------------------------------
# (a) full successful handshake and transfer
# ---------------------------------------------------------------------------


async def test_successful_handshake_and_transfer_logs_no_secrets(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)
    caplog.set_level(logging.DEBUG, logger="zebrastream.io")

    async with ConnectStub(api_key=API_KEY, accept_window=5.0) as stub:
        peer = stub.peer("reader", PATH, keepalive=0, confirm="manual")
        sdk_outcome, outcome = await pair_sdk_with_peer(
            stub, "writer", peer, stream_path=STREAM_PATH, connect_timeout=None
        )
        assert "transfer" in outcome
        writer = AsyncWriter.open(sdk_outcome)
        try:
            async with writer:
                await writer.write(b"secrets-sweep-payload")
                await asyncio.wait_for(writer.stop(), 20)
                status, received = await peer.get_data(outcome)
        finally:
            await writer.abort()

        assert status == 200
        assert received == b"secrets-sweep-payload"

        (sdk_data,) = [record for record in stub.data_requests if record.method == "PUT"]
        sdk_transfer_token = (sdk_data.authorization or "").removeprefix("Bearer ")
        sdk_transfer_query = sdk_data.raw_path.partition("?")[2]
        peer_transfer = outcome["transfer"]

        (sdk_decision,) = [record for record in stub.decision_requests if record.role == "writer"]
        decision_token = _query_token(sdk_decision.raw_url_path_and_query)

    assert sdk_decision.kind == "accept"
    secrets = [
        API_KEY,
        decision_token,
        sdk_decision.raw_url_path_and_query,
        sdk_transfer_token,
        sdk_transfer_query,
        peer_transfer["access_token"],
        urllib.parse.urlsplit(str(peer_transfer["url"])).query,
    ]
    _assert_no_secrets(secrets, None, caplog=caplog)


# ---------------------------------------------------------------------------
# (b) final decision failure
# ---------------------------------------------------------------------------


async def test_decision_failure_logs_no_secrets(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)
    caplog.set_level(logging.DEBUG, logger="zebrastream.io")

    async with ConnectStub(api_key=API_KEY, accept_window=5.0) as stub:
        # A bare 302 is a final (non-Connect) answer: the decision fails without
        # a long retry horizon.
        stub.accept_action = DECISION_REDIRECT_302
        peer = stub.peer("reader", PATH, keepalive=0, confirm="manual")
        start = asyncio.create_task(_connect_writer(stub))
        peer_wait: asyncio.Task[Any] | None = None
        try:
            # Register the SDK's wait first so its accept is the decision that
            # receives the injected fault (T1).
            await until(lambda: len(stub.wait_requests) >= 1)
            peer_wait = asyncio.create_task(peer.wait())
            with pytest.raises(ConnectionFailedError) as excinfo:
                await asyncio.wait_for(start, 10)
        finally:
            pending = [start] if peer_wait is None else [start, peer_wait]
            for task in pending:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)

        (sdk_decision,) = stub.decision_requests
        decision_token = _query_token(sdk_decision.raw_url_path_and_query)

    error = excinfo.value
    assert error.status == 302
    secrets = [
        API_KEY,
        decision_token,
        sdk_decision.raw_url_path_and_query,
    ]
    _assert_no_secrets(secrets, error, caplog=caplog)


# ---------------------------------------------------------------------------
# (c) Data API 401 and a connection reset
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("kind", ["http-401", "reader-reset", "writer-reset"])
async def test_data_failure_logs_no_secrets(caplog: pytest.LogCaptureFixture, kind: str) -> None:
    caplog.set_level(logging.DEBUG)
    caplog.set_level(logging.DEBUG, logger="zebrastream.io")

    token = "tk_SECRET_sweep_data_0123456789"
    streams: list[object] = []
    if kind == "http-401":
        expected: type[BaseException] = AuthenticationError
        body = b"<html><body>" + b"A" * 100_000 + b"</body></html>"
        async with data_server(401, body, content_type="text/html", path="/data/sweep") as url:
            outcome = outcome_from_url(
                f"{url}?mode=read&session=sweep-401&trace={URL_MARKER}",
                "reader",
                token=token,
                expires_in=600,
                stream_path=STREAM_PATH,
                session="sweep-401",
            )
            with pytest.raises(AuthenticationError) as excinfo:
                await download_outcome(outcome, streams=streams)
    else:
        role = "reader" if kind == "reader-reset" else "writer"
        expected = DownloadError if role == "reader" else UploadError

        async def drop(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await reader.readuntil(b"\r\n\r\n")
            writer.close()
            await writer.wait_closed()

        server = await asyncio.start_server(drop, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        outcome = outcome_from_url(
            (
                f"http://127.0.0.1:{port}/data/sweep"
                f"?mode={'read' if role == 'reader' else 'write'}&session=sweep-reset&trace={URL_MARKER}"
            ),
            role,  # type: ignore[arg-type]
            token=token,
            expires_in=600,
            stream_path=STREAM_PATH,
            session="sweep-reset",
        )
        try:
            with pytest.raises(expected) as excinfo:
                if role == "reader":
                    await download_outcome(outcome, streams=streams)
                else:
                    await upload_outcome(outcome, b"reset-me", stop=True, streams=streams)
        finally:
            server.close()
            await server.wait_closed()

    error = excinfo.value
    assert isinstance(error, expected)
    if kind == "http-401":
        assert "401" in str(error)
    if kind == "writer-reset":
        # The writer wraps the transport failure with ``raise ... from exc``;
        # the sweep must therefore inspect a real cause chain.
        assert error.__cause__ is not None
    assert token not in str(error)
    assert URL_MARKER not in str(error)

    assert outcome.transfer is not None
    session_url = outcome.transfer.url
    query = urllib.parse.urlsplit(session_url).query
    secrets = [token, API_KEY, URL_MARKER, query, session_url]
    _assert_no_secrets(secrets, error, caplog=caplog)

    assert len(streams) == 1
    transfer_repr = repr(outcome.transfer)
    stream_repr = repr(streams[0])
    assert session_url not in transfer_repr, "the session repr leaks the dispatched URL"
    for secret in secrets:
        assert secret not in transfer_repr, "the session repr leaks a bearer secret"
        assert secret not in stream_repr, "the stream repr leaks a bearer secret"
