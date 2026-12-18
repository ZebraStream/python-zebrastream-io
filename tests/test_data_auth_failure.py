# SPDX-License-Identifier: MIT
"""Data API status errors map to SDK errors without a retry or a token leak.

The Data API is status-based: ``401`` and ``403`` mean the
transfer token was rejected, and ``429`` is a rate limit.  A ``429`` may be
repeated with the same token after ``retry-after`` only while the transfer can
still start within ``transfer.expires_in``; every other failed
data request ends the dispatch.  The token is single-use, so the
client must not retry it otherwise or start a second handshake, and neither the
token, the dispatched URL nor the API key may appear in the exception or the
logs.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any
from unittest.mock import patch

import pytest

import zebrastream.io._core as core
from tests._staged_helpers import data_server, download_outcome, outcome_from_url, upload_outcome
from tests.test_secrets_sweep import _assert_no_secrets, _zebrastream_logs
from zebrastream.io._exceptions import (
    AuthenticationError,
    DownloadError,
    UploadError,
)

pytestmark = pytest.mark.anyio

PATH = "data-auth/stream"
API_KEY = "user-token"
#: The transfer token is distinctive so a leak is unmistakable.
DATA_TOKEN = "tk_SECRET_data_auth_0123456789"
URL_MARKER = "urlMARKERauth42"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _no_handshake(calls: list[int]) -> Any:
    """Count Connect handshakes: the data phase of an Outcome must never start one."""

    async def fake_wait(self: Any, *args: Any, **kwargs: Any) -> Any:
        calls.append(1)
        raise AssertionError("the data phase started a Connect handshake")

    return patch.object(core.Connector, "wait", fake_wait)


# ---------------------------------------------------------------------------
# 401 / 403 map to AuthenticationError
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("role", ["reader", "writer"])
@pytest.mark.parametrize("status", [401, 403], ids=["401", "403"])
async def test_auth_status_maps_to_authentication_error(
    role: str, status: int, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, logger="zebrastream.io._core")
    hits: list[str] = []
    calls: list[int] = []
    detail = f"expired-ticket-{status}"

    async with data_server(status, text=detail, json_detail=True, hits=hits) as url:
        outcome = outcome_from_url(
            f"{url}?mode={'read' if role == 'reader' else 'write'}&session=auth-session&trace={URL_MARKER}",
            role,  # type: ignore[arg-type]
            token=DATA_TOKEN,
            expires_in=600,
            stream_path=PATH,
            session="auth-session",
        )
        with pytest.raises(AuthenticationError) as excinfo:
            with _no_handshake(calls):
                if role == "reader":
                    await download_outcome(outcome, timeout=None)
                else:
                    await upload_outcome(outcome, b"payload", timeout=None)

    error = excinfo.value
    assert error.status_code == status
    assert error.detail == detail
    assert detail in str(error)
    # No transparent retry and no second handshake behind the failed request.
    assert hits == ["GET" if role == "reader" else "PUT"]
    assert not calls, "the data request failure triggered a handshake"
    _assert_no_secrets([DATA_TOKEN, API_KEY, URL_MARKER, "Bearer "], error)

    logs = _zebrastream_logs(caplog)
    for secret in (DATA_TOKEN, API_KEY, URL_MARKER):
        assert secret not in logs, "a log line leaks transfer credentials"


@pytest.mark.parametrize("role", ["reader", "writer"])
async def test_reused_token_401_names_single_use_and_is_not_retried(role: str) -> None:
    hits: list[str] = []
    calls: list[int] = []

    async with data_server(401, text="Access token already used", json_detail=True, hits=hits) as url:
        outcome = outcome_from_url(
            f"{url}?mode={'read' if role == 'reader' else 'write'}&session=auth-session&trace={URL_MARKER}",
            role,  # type: ignore[arg-type]
            token=DATA_TOKEN,
            expires_in=600,
            stream_path=PATH,
            session="auth-session",
        )
        with pytest.raises(AuthenticationError) as excinfo:
            with _no_handshake(calls):
                if role == "reader":
                    await download_outcome(outcome, timeout=None)
                else:
                    await upload_outcome(outcome, b"payload", timeout=None)

    error = excinfo.value
    assert error.status_code == 401
    assert error.detail is not None
    assert "Access token already used" in error.detail
    assert "single-use" in error.detail
    assert "start a new connection" in error.detail
    # A spent token is never retried and never triggers a handshake.
    assert hits == ["GET" if role == "reader" else "PUT"]
    assert not calls
    _assert_no_secrets([DATA_TOKEN, API_KEY, URL_MARKER, "Bearer "], error)


# ---------------------------------------------------------------------------
# 429 is a transfer error when it cannot be repeated within the token lifetime
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("role", ["reader", "writer"])
async def test_rate_limit_beyond_lifetime_is_not_retried(role: str) -> None:
    hits: list[str] = []
    calls: list[int] = []
    expected: type[BaseException] = DownloadError if role == "reader" else UploadError

    async with data_server(429, text="rate limited", headers={"Retry-After": "700"}, hits=hits) as url:
        outcome = outcome_from_url(
            f"{url}?mode={'read' if role == 'reader' else 'write'}&session=auth-session&trace={URL_MARKER}",
            role,  # type: ignore[arg-type]
            token=DATA_TOKEN,
            expires_in=600,
            stream_path=PATH,
            session="auth-session",
        )
        with pytest.raises((DownloadError, UploadError)) as excinfo:
            with _no_handshake(calls):
                if role == "reader":
                    await download_outcome(outcome, timeout=None)
                else:
                    await upload_outcome(outcome, b"payload", timeout=None)

    assert isinstance(excinfo.value, expected)
    assert "429" in str(excinfo.value)
    await asyncio.sleep(0.05)  # give a retry time to show up
    assert hits == ["GET" if role == "reader" else "PUT"], "the request was retried"
    assert not calls
    _assert_no_secrets([DATA_TOKEN, API_KEY, URL_MARKER, "Bearer "], excinfo.value)
