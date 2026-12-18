# SPDX-License-Identifier: MIT
"""Shared configuration helpers for live integration tests.

Integration tests connect to the real ZebraStream relay. They are skipped unless
all required environment variables are set:

- ``_ZEBRASTREAM_TEST_STREAM_PATH_PREFIX``: base stream path, including the
  userspace (e.g. ``/myuserspace/tests``). The tests append a UUID suffix under
  this prefix so parallel runs do not collide.
- ``_ZEBRASTREAM_TEST_WRITE_TOKEN``: write-scope access token.
- ``_ZEBRASTREAM_TEST_READ_TOKEN``: read-scope access token.

Optional:

- ``_ZEBRASTREAM_TEST_CONNECT_URL``: override the ZebraStream Connect API
  endpoint prefix. It is opaque: use the deployment's endpoint exactly,
  including ``/v0`` when the deployment uses one (for example
  ``https://connect.example.com/v0``). The client only appends the stream path.
- ``_ZEBRASTREAM_TEST_CONNECT_TIMEOUT``: connection timeout in seconds.

The leading underscore keeps these variables from being picked up by the CLI's
automatic ``ZEBRASTREAM_*`` environment-to-config mapping.
"""

from __future__ import annotations

import os
import uuid
from typing import Any

import pytest


def _getenv(name: str) -> str | None:
    value = os.environ.get(name)
    return value if value else None


def is_configured() -> bool:
    """Return True when all required integration-test env vars are set."""
    return bool(
        _getenv("_ZEBRASTREAM_TEST_STREAM_PATH_PREFIX")
        and _getenv("_ZEBRASTREAM_TEST_WRITE_TOKEN")
        and _getenv("_ZEBRASTREAM_TEST_READ_TOKEN")
    )


def stream_path_prefix() -> str:
    """Return the configured stream path prefix."""
    prefix = _getenv("_ZEBRASTREAM_TEST_STREAM_PATH_PREFIX")
    if not prefix:
        pytest.skip("_ZEBRASTREAM_TEST_STREAM_PATH_PREFIX not set")
    return prefix.rstrip("/")


def write_token() -> str:
    """Return the configured write-scope access token."""
    token = _getenv("_ZEBRASTREAM_TEST_WRITE_TOKEN")
    if not token:
        pytest.skip("_ZEBRASTREAM_TEST_WRITE_TOKEN not set")
    return token


def read_token() -> str:
    """Return the configured read-scope access token."""
    token = _getenv("_ZEBRASTREAM_TEST_READ_TOKEN")
    if not token:
        pytest.skip("_ZEBRASTREAM_TEST_READ_TOKEN not set")
    return token


def unique_stream_path(test_name: str) -> str:
    """Return a fresh stream path under the configured prefix.

    Appending a UUID makes the path safe to use in parallel test runs and
    guarantees a clean slate even when the same stream path could otherwise be
    reused sequentially.
    """
    prefix = stream_path_prefix()
    return f"{prefix}/{test_name}-{uuid.uuid4().hex}"


def connect_kwargs() -> dict[str, Any]:
    """Return optional Connect API overrides as keyword arguments.

    ``_ZEBRASTREAM_TEST_CONNECT_URL`` is an opaque endpoint prefix: it is used
    exactly as configured, including any ``/v0`` suffix, and the client only
    appends the stream path.
    """
    kwargs: dict[str, Any] = {}
    connect_url = _getenv("_ZEBRASTREAM_TEST_CONNECT_URL")
    if connect_url:
        kwargs["connect_api_url"] = connect_url
    timeout = _getenv("_ZEBRASTREAM_TEST_CONNECT_TIMEOUT")
    if timeout:
        kwargs["connect_timeout"] = int(timeout)
    return kwargs
