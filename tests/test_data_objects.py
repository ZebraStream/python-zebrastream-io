# SPDX-License-Identifier: MIT
"""Unit checks for the shared AsyncReader/AsyncWriter data-object plumbing.

Covers the direct-``Outcome`` constructors, the shared Data API status ladder,
and the "download task never raises" contract of the reader.
"""

from __future__ import annotations

import asyncio
import gc
import json
import logging
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import pytest

import zebrastream.io._core as core
from tests._staged_helpers import data_server, make_outcome
from zebrastream.io._core import AsyncReader, AsyncWriter, ConnectSession, Outcome
from zebrastream.io._exceptions import (
    AuthenticationError,
    ConnectionFailedError,
    DecryptionError,
    DownloadError,
    ProtocolError,
    UploadError,
)

pytestmark = pytest.mark.anyio

URL = "http://127.0.0.1:9/data"

_ENDPOINTS = [(AsyncWriter, "writer", UploadError, "Upload"), (AsyncReader, "reader", DownloadError, "Download")]


# ---------------------------------------------------------------------------
# Direct constructor
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(("cls", "role"), [(AsyncWriter, "writer"), (AsyncReader, "reader")])
def test_direct_constructor_checks_outcome(cls: Any, role: str) -> None:
    other_role = "reader" if role == "writer" else "writer"
    with pytest.raises(ValueError, match="role"):
        cls(make_outcome(other_role, URL))  # type: ignore[arg-type]

    with pytest.raises(ValueError, match="no transfer"):
        cls(make_outcome(role, URL, transfer=False))  # type: ignore[arg-type]

    consumed = make_outcome(role, URL)  # type: ignore[arg-type]
    consumed._consumed.append(True)
    with pytest.raises(ValueError, match="single use"):
        cls(consumed)

    expired = make_outcome(role, URL, expires_in=1, received_at=time.monotonic() - 100)  # type: ignore[arg-type]
    with pytest.raises(ConnectionFailedError):
        cls(expired)


@pytest.mark.parametrize(("cls", "role"), [(AsyncWriter, "writer"), (AsyncReader, "reader")])
def test_direct_constructor_accepts_valid_outcome(cls: Any, role: str) -> None:
    session = ConnectSession(
        stream_path="/direct/stream",
        url="https://data.example.invalid/stream",
        token="tk_direct",
        expires_in=60,
        received_at=time.monotonic(),
        peer_params={"p": "1"},
        peer_reply={"r": "2"},
    )
    outcome = Outcome(
        stream_path="/direct/stream",
        session="s",
        role=role,
        transfer=session,
        connect_api_url="https://connect.example.invalid/v0",
    )
    obj = cls(outcome)
    assert obj.stream_path == "/direct/stream"
    assert obj.peer_params == {"p": "1"}
    assert obj.peer_reply == {"r": "2"}
    assert obj._connect_api_url == "https://connect.example.invalid/v0"
    assert obj._session is session
    assert not obj.is_started
    assert not obj._closed


@pytest.mark.parametrize(("cls", "role"), [(AsyncWriter, "writer"), (AsyncReader, "reader")])
async def test_direct_constructor_shares_guard_with_open(cls: Any, role: str, monkeypatch: pytest.MonkeyPatch) -> None:
    outcome = make_outcome(role, URL)  # type: ignore[arg-type]
    direct = cls(outcome)
    opened = cls.open(outcome)
    monkeypatch.setattr(direct, "_start_transfer", lambda: None)
    monkeypatch.setattr(opened, "_start_transfer", lambda: None)

    await direct.start()
    assert outcome._consumed == [True]

    with pytest.raises(ValueError, match="single use"):
        await opened.start()
    with pytest.raises(ValueError, match="single use"):
        cls(outcome)


# ---------------------------------------------------------------------------
# Shared Data API status ladder
# ---------------------------------------------------------------------------


class _FakeContent:
    def __init__(self, body: bytes) -> None:
        self._body = body

    async def read(self, n: int = -1) -> bytes:
        if n < 0:
            return self._body
        return self._body[:n]


class _FakeResponse:
    def __init__(self, status: int, *, body: bytes = b"", reason: str | None = None) -> None:
        self.status = status
        self.reason = reason
        self.headers: dict[str, str] = {}
        self.content = _FakeContent(body)


@pytest.mark.parametrize(("cls", "role", "error_cls", "action"), _ENDPOINTS)
@pytest.mark.parametrize("status", [302, 401, 403, 400, 500])
async def test_raise_for_data_status_ladder(
    cls: Any, role: str, error_cls: type[Exception], action: str, status: int
) -> None:
    body = {
        401: json.dumps({"detail": "Access token already used"}).encode(),
        403: json.dumps({"detail": "Denied"}).encode(),
        400: json.dumps({"detail": "bad field"}).encode(),
    }.get(status, b"")
    resp = _FakeResponse(status, body=body, reason="Reason")
    obj = cls(make_outcome(role, URL))  # type: ignore[arg-type]

    if status == 302:
        with pytest.raises(error_cls) as excinfo:
            await obj._raise_for_data_status(resp, error_cls=error_cls, action=action)
        assert str(excinfo.value) == f"{action} failed: HTTP 302 redirect not followed"
    elif status == 401:
        with pytest.raises(AuthenticationError) as excinfo:
            await obj._raise_for_data_status(resp, error_cls=error_cls, action=action)
        error = excinfo.value
        assert error.status_code == 401
        assert error.detail == ("Access token already used; the transfer token is single-use, start a new connection")
    elif status == 403:
        with pytest.raises(AuthenticationError) as excinfo:
            await obj._raise_for_data_status(resp, error_cls=error_cls, action=action)
        error = excinfo.value
        assert error.status_code == 403
        assert error.detail == "Denied"
    elif status == 400:
        with pytest.raises(ValueError, match="^Invalid request: bad field$"):
            await obj._raise_for_data_status(resp, error_cls=error_cls, action=action)
    else:
        with pytest.raises(error_cls) as excinfo:
            await obj._raise_for_data_status(resp, error_cls=error_cls, action=action)
        assert str(excinfo.value) == f"{action} failed: HTTP 500 Reason"


@pytest.mark.parametrize(("cls", "role", "error_cls", "action"), _ENDPOINTS)
async def test_raise_for_data_status_ignores_success_status(
    cls: Any, role: str, error_cls: type[Exception], action: str
) -> None:
    obj = cls(make_outcome(role, URL))  # type: ignore[arg-type]
    await obj._raise_for_data_status(_FakeResponse(200), error_cls=error_cls, action=action)


# ---------------------------------------------------------------------------
# Download task never raises
# ---------------------------------------------------------------------------


@asynccontextmanager
async def _drop_server() -> AsyncIterator[str]:
    async def drop(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await reader.readuntil(b"\r\n\r\n")
        writer.close()
        await writer.wait_closed()

    server = await asyncio.start_server(drop, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    try:
        yield f"http://127.0.0.1:{port}/data/stream"
    finally:
        server.close()
        await server.wait_closed()


@asynccontextmanager
async def _failure_source(case: str) -> AsyncIterator[tuple[str, str | None, type[Exception]]]:
    if case == "4xx":
        async with data_server(
            403, json.dumps({"detail": "forbidden"}).encode(), content_type="application/json"
        ) as url:
            yield url, None, AuthenticationError
    elif case == "5xx":
        async with data_server(500, b"", content_type="application/json") as url:
            yield url, None, DownloadError
    elif case == "transport":
        async with _drop_server() as url:
            yield url, None, DownloadError
    elif case == "decrypt":
        async with data_server(200, b"not-an-age-payload", content_type="application/json") as url:
            yield url, "wrong-passphrase", DecryptionError
    else:  # pragma: no cover
        raise AssertionError(case)


@pytest.mark.parametrize("case", ["4xx", "5xx", "transport", "decrypt"])
async def test_download_task_never_raises_while_read_raises(case: str) -> None:
    async with _failure_source(case) as (url, passphrase, expected):
        reader = AsyncReader.open(make_outcome("reader", url, expires_in=60), passphrase=passphrase)
        await reader.start()
        with pytest.raises(expected) as excinfo:
            await asyncio.wait_for(reader.read_all(), 10)
        if case == "transport":
            message = str(excinfo.value)
            assert message.startswith("Download failed: network error (")
            assert url not in message
            assert "tk_test_token" not in message

        task = reader._download_task
        assert task is not None
        assert task.done()
        assert task.exception() is None
        assert reader._exception is excinfo.value

        for call in (reader.read_fixed_block(1), reader.read_variable_block(1), reader.read_all()):
            with pytest.raises(expected):
                await call
        await reader.abort()


async def test_download_unexpected_error_is_scrubbed(monkeypatch: pytest.MonkeyPatch) -> None:
    secret_url = "https://connect.example.invalid/data?access_token=tk_download_secret"

    def fail_session(**_kwargs: Any) -> Any:
        raise RuntimeError(f"boom {secret_url}")

    monkeypatch.setattr(core, "_no_retry_session", fail_session)
    reader = AsyncReader.open(make_outcome("reader", URL, expires_in=60))
    await reader.start()
    with pytest.raises(DownloadError) as excinfo:
        await asyncio.wait_for(reader.read_all(), 10)

    message = str(excinfo.value)
    assert message.startswith("Download failed unexpectedly:")
    assert secret_url not in message
    assert "tk_download_secret" not in message
    assert "https://" not in message
    assert reader._exception is excinfo.value
    task = reader._download_task
    assert task is not None
    assert task.done()
    assert task.exception() is None
    await reader.abort()


async def test_stop_after_failed_download_logs_no_warning(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.WARNING, logger="zebrastream.io._core")
    async with data_server(500, b"", content_type="application/json") as url:
        reader = AsyncReader.open(make_outcome("reader", url, expires_in=60))
        await reader.start()
        with pytest.raises(DownloadError):
            await asyncio.wait_for(reader.read_all(), 10)
        # Existing protocol validation still reports the missing EOF, but the
        # download error itself is not re-raised and no WARNING is logged.
        with pytest.raises(ProtocolError, match="EOF not received"):
            await reader.stop()

        assert isinstance(reader._exception, DownloadError)

    warnings = [
        record
        for record in caplog.records
        if record.name.startswith("zebrastream") and record.levelno >= logging.WARNING
    ]
    assert warnings == []


async def test_abort_after_failed_download_leaves_no_unretrieved_exception() -> None:
    loop = asyncio.get_running_loop()
    contexts: list[dict[str, Any]] = []
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: contexts.append(context))
    try:
        async with data_server(500, b"", content_type="application/json") as url:
            reader = AsyncReader.open(make_outcome("reader", url, expires_in=60))
            await reader.start()
            with pytest.raises(DownloadError):
                await asyncio.wait_for(reader.read_all(), 10)
            await reader.abort()
            del reader
            gc.collect()
            await asyncio.sleep(0)
        unretrieved = [c for c in contexts if "Task exception was never retrieved" in str(c.get("message", ""))]
        assert unretrieved == []
    finally:
        loop.set_exception_handler(previous)
