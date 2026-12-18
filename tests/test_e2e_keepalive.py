# SPDX-License-Identifier: MIT
"""Provider end-to-end tests for the Connect keepalive.

These tests are written for a live ZebraStream deployment and are skipped by
default. They are intentionally not run as part of the normal test suite.

Run them with ``poetry run poe test-live`` (or ``devbox run poe test-live``),
which sets ``_ZEBRASTREAM_TEST_E2E=1`` and reads the integration environment
variables (see ``tests/integration_config.py``) from the environment or
``.env``. ``poe test-live-fast`` skips the ten-minute long-wait test.

Optional variables:

- ``_ZEBRASTREAM_TEST_E2E_WAIT_SECONDS``: how long the reader waits for the
  writer before the round trip (default ``600``), long enough to outlast a
  typical proxy idle timeout.
- ``_ZEBRASTREAM_TEST_CONNECT_URL`` / ``_ZEBRASTREAM_TEST_CONNECT_TIMEOUT``:
  passed through from ``tests/integration_config.py``. The URL is an opaque
  Connect endpoint prefix and includes the deployment's ``/v0`` if it has one.

The leading underscore in ``_ZEBRASTREAM_TEST_E2E`` keeps the flag away from
the CLI's automatic ``ZEBRASTREAM_*`` environment-to-config mapping; do not use
``ZEBRASTREAM_E2E``.

Not automated (manual checks after a deployment):

- [ ] A dead backend is detected within ``2 * interval + 5`` seconds and the
      client reconnects instead of hanging.
- [ ] A service restart is survived: the client re-registers as a waiter and a
      peer that arrives afterwards matches it.
- [ ] Optional two-hour wait: heartbeats keep the connection alive through the
      proxy and the round trip completes when the peer finally arrives.
"""

from __future__ import annotations

import logging
import os
import threading
import time

import aiohttp
import pytest

import zebrastream.io.file as zsfile
from tests.integration_config import (
    connect_kwargs,
    is_configured,
    read_token,
    unique_stream_path,
    write_token,
)
from zebrastream.io._core import DEFAULT_ZEBRASTREAM_CONNECT_API_URL

pytestmark = pytest.mark.integration

E2E_ENV = "_ZEBRASTREAM_TEST_E2E"
WAIT_ENV = "_ZEBRASTREAM_TEST_E2E_WAIT_SECONDS"

DEFAULT_WAIT_SECONDS = 600
HEARTBEAT_INTERVAL = 10
HEARTBEAT_SLACK_SECONDS = 5.0
ROUND_TRIP_TIMEOUT_SECONDS = 120


def _require_e2e() -> None:
    """Skip unless the explicit e2e flag and the integration variables are set."""
    if os.environ.get(E2E_ENV) != "1":
        pytest.skip(f"set {E2E_ENV}=1 to run provider end-to-end tests")
    if not is_configured():
        pytest.skip("integration environment variables are not set")


def _wait_seconds() -> int:
    """Return the configured reader wait, defaulting to ten minutes."""
    raw = os.environ.get(WAIT_ENV, "").strip()
    return int(raw) if raw else DEFAULT_WAIT_SECONDS


@pytest.mark.slow
def test_long_wait_survives_proxy_idle_timeout(caplog: pytest.LogCaptureFixture) -> None:
    """Default keepalive keeps an idle wait alive across the proxy's idle timeout.

    The reader opens first and waits. With the default ``keepalive_interval``
    (30 s) heartbeats keep the connection alive well past a typical proxy idle
    timeout. The writer joins after the configured wait; the round trip must
    then complete normally, and the reader must not have reconnected
    in the meantime (a silent reconnect would also make the round trip pass).
    """
    _require_e2e()
    wait_seconds = _wait_seconds()
    payload = b"keepalive e2e round trip\n"
    stream_path = unique_stream_path("keepalive-long-wait")
    # Bound the whole wait generously; keepalive handles dead connections.
    common_kwargs = {**connect_kwargs(), "connect_timeout": wait_seconds + ROUND_TRIP_TIMEOUT_SECONDS}

    received: list[bytes] = []
    errors: dict[str, BaseException] = {}

    def reader_thread() -> None:
        try:
            with zsfile.open(
                mode="rb",
                stream_path=stream_path,
                access_token=read_token(),
                **common_kwargs,
            ) as reader:
                received.append(reader.read())
        except BaseException as exc:  # noqa: BLE001 - surfaced in the main thread
            errors["reader"] = exc

    def writer_thread() -> None:
        try:
            with zsfile.open(
                mode="wb",
                stream_path=stream_path,
                access_token=write_token(),
                **common_kwargs,
            ) as writer:
                writer.write(payload)
        except BaseException as exc:  # noqa: BLE001 - surfaced in the main thread
            errors["writer"] = exc

    reader = threading.Thread(target=reader_thread, daemon=True)
    with caplog.at_level(logging.INFO, logger="zebrastream"):
        reader.start()
        time.sleep(wait_seconds)
        writer = threading.Thread(target=writer_thread, daemon=True)
        writer.start()

        reader.join(timeout=ROUND_TRIP_TIMEOUT_SECONDS)
        writer.join(timeout=ROUND_TRIP_TIMEOUT_SECONDS)

    assert not reader.is_alive(), f"reader did not finish within {ROUND_TRIP_TIMEOUT_SECONDS}s"
    assert not writer.is_alive(), f"writer did not finish within {ROUND_TRIP_TIMEOUT_SECONDS}s"
    assert not errors, f"unexpected error: {next(iter(errors.values()))}"
    assert received, "reader did not receive any data"
    assert received[0] == payload

    messages = [record.getMessage() for record in caplog.records if record.name.startswith("zebrastream")]
    reconnects = [message for message in messages if "reconnect" in message.lower()]
    assert not reconnects, f"reader reconnected during the wait: {reconnects}"


@pytest.mark.anyio
async def test_heartbeats_arrive_unbuffered_through_proxy() -> None:
    """A raw Connect ``:wait`` receives heartbeat bytes spaced by the interval.

    The wait is a ``POST`` to the stream's ``:wait`` verb in ``mode=read`` with a
    10-second keepalive.
    It records the arrival time of the registration newline and the next two
    heartbeat newlines. Unbuffered delivery means the first byte is prompt and
    consecutive newlines arrive roughly one interval apart rather than in one
    chunk. The ``zebrastream-keepalive`` header advertises the effective
    interval. No peer arrives, so the test closes the wait after the third
    newline, before the terminal JSON record.
    """
    _require_e2e()
    base_url = connect_kwargs().get("connect_api_url", DEFAULT_ZEBRASTREAM_CONNECT_API_URL)
    url = base_url.rstrip("/") + unique_stream_path("keepalive-heartbeats") + ":wait"
    params = {
        "mode": "read",
        "confirm": "manual",
        "keepalive": str(HEARTBEAT_INTERVAL),
    }
    headers = {
        "Authorization": f"Bearer {read_token()}",
        "Accept-Encoding": "identity",
        "Accept": "application/json, application/problem+json",
    }
    timeout = aiohttp.ClientTimeout(total=HEARTBEAT_INTERVAL * 3 + 60, sock_connect=10)

    arrivals: list[float] = []
    effective: float | None = None

    # Start the clock before the request: only then does a prompt first
    # newline prove that the response headers were not buffered on the way.
    start = time.monotonic()
    async with aiohttp.ClientSession(timeout=timeout) as session:
        async with session.post(url, params=params, headers=headers, allow_redirects=False) as response:
            assert response.status == 200, f"unexpected Connect status {response.status}"
            header = response.headers.get("zebrastream-keepalive")
            assert header is not None, "zebrastream-keepalive header missing"
            effective = float(header)
            assert 10 <= effective <= 300, f"effective interval out of range: {effective}"

            async for chunk in response.content.iter_any():
                for byte in chunk:
                    if byte == 0x0A:  # registration newline, then one per heartbeat
                        arrivals.append(time.monotonic() - start)
                if len(arrivals) >= 3:
                    break

    assert len(arrivals) == 3, f"expected the registration byte and two heartbeats, got {len(arrivals)}"
    assert effective is not None
    # Because the clock started before the request, a prompt first newline
    # proves the headers escaped any proxy buffering.
    assert arrivals[0] < HEARTBEAT_SLACK_SECONDS, f"first byte was buffered: {arrivals[0]:.1f}s"

    for previous, current in zip(arrivals, arrivals[1:]):
        delta = current - previous
        assert effective - HEARTBEAT_SLACK_SECONDS <= delta <= effective + HEARTBEAT_SLACK_SECONDS, (
            f"heartbeat spacing {delta:.1f}s is not roughly {effective:.0f}s (arrivals: {arrivals})"
        )
