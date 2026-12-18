# SPDX-License-Identifier: MIT
"""Live integration tests for the access-token connect flow.

These tests connect to the real ZebraStream relay and require the integration
environment variables documented in ``tests/integration_config.py``.
"""

from __future__ import annotations

import dataclasses
import threading
import time
from contextlib import contextmanager
from typing import Any
from unittest.mock import patch

import pytest

import zebrastream.io._core as _zs_core
import zebrastream.io.file as zsfile
from tests.integration_config import (
    connect_kwargs,
    read_token,
    unique_stream_path,
    write_token,
)
from zebrastream.io._exceptions import AuthenticationError

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("integration_rate_limit_delay")]

TIMEOUT_SECONDS = 60


@contextmanager
def _forge_invalid_token(invalid_attempts: set[int]):
    """Replace the writer's transfer token with an invalid one on selected dispatches.

    The Connect wait and decision still use the real API key and succeed; only
    the opaque transfer token returned in the outcome is replaced. This forces a
    401 from the Data API on the writer's first ``PUT``, exercising the immediate
    authentication failure without relay-side failure injection.

    Yields a mutable ``[attempt_count]`` list for assertions.
    """
    writer_attempt = [0]
    original_accept = _zs_core.Offer.accept

    async def patched_accept(self: _zs_core.Offer, *args: Any, **kwargs: Any) -> _zs_core.Outcome:
        outcome = await original_accept(self, *args, **kwargs)
        if outcome.role == "writer" and outcome.transfer is not None:
            idx = writer_attempt[0]
            writer_attempt[0] += 1
            if idx in invalid_attempts:
                outcome = dataclasses.replace(
                    outcome, transfer=dataclasses.replace(outcome.transfer, token="invalid-token")
                )
        return outcome

    with patch.object(_zs_core.Offer, "accept", patched_accept):
        yield writer_attempt


def _round_trip(
    stream_path: str,
    payload: bytes,
    writer_token: str,
    reader_token: str,
    writer_kwargs: dict[str, Any],
    reader_kwargs: dict[str, Any],
    timeout_seconds: int = TIMEOUT_SECONDS,
    first: str = "reader",
) -> bytes:
    """Write ``payload`` and read it back using parallel blocking connections.

    ``zsfile.open`` blocks until the other side is ready, so the reader and
    writer must run in parallel.  *first* selects which side starts first, which
    exercises both wait orders: the second peer must still be matched and get a
    transfer.
    """
    if first not in {"reader", "writer"}:
        raise ValueError(f"first must be 'reader' or 'writer', got {first!r}")

    received: list[bytes] = []
    writer_exc: list[BaseException] = []
    reader_exc: list[BaseException] = []

    def writer_thread() -> None:
        try:
            with zsfile.open(
                mode="wb",
                stream_path=stream_path,
                access_token=writer_token,
                **writer_kwargs,
            ) as writer:
                writer.write(payload)
        except Exception as exc:
            writer_exc.append(exc)

    def reader_thread() -> None:
        try:
            with zsfile.open(
                mode="rb",
                stream_path=stream_path,
                access_token=reader_token,
                **reader_kwargs,
            ) as reader:
                received.append(reader.read())
        except Exception as exc:
            reader_exc.append(exc)

    t_read = threading.Thread(target=reader_thread, daemon=True)
    t_write = threading.Thread(target=writer_thread, daemon=True)
    # Start one side so it waits, then the other. A small gap spaces the two
    # Connect API calls to respect per-second rate limits.
    first_thread, second_thread = (t_read, t_write) if first == "reader" else (t_write, t_read)
    first_thread.start()
    time.sleep(1)
    second_thread.start()
    t_read.join(timeout=timeout_seconds)
    t_write.join(timeout=timeout_seconds)

    assert not t_read.is_alive(), "reader thread timed out"
    assert not t_write.is_alive(), "writer thread timed out"
    assert not writer_exc, f"Unexpected writer error: {writer_exc[0]}"
    assert not reader_exc, f"Unexpected reader error: {reader_exc[0]}"
    assert received, "reader did not receive any data"
    return received[0]


def test_producer_consumer_round_trip() -> None:
    """Producer writes and consumer reads identical bytes across one handshake per peer."""
    payload = b"hello from access token integration test"
    common_kwargs = connect_kwargs()

    received = _round_trip(
        stream_path=unique_stream_path("round-trip"),
        payload=payload,
        writer_token=write_token(),
        reader_token=read_token(),
        writer_kwargs=common_kwargs,
        reader_kwargs=common_kwargs,
    )

    assert received == payload


@pytest.mark.parametrize("first", ["writer", "reader"])
def test_arrival_order_round_trip(first: str) -> None:
    """The peer that arrives second is matched and completes a short round trip.

    One side opens with a short ``connect_timeout`` and waits; the other arrives
    about a second later. Both wait orders must produce a transfer and move the
    payload in one handshake per peer.
    """
    payload = f"arrival order: {first} first".encode()
    common_kwargs = {**connect_kwargs(), "connect_timeout": 30}

    received = _round_trip(
        stream_path=unique_stream_path(f"arrival-{first}"),
        payload=payload,
        writer_token=write_token(),
        reader_token=read_token(),
        writer_kwargs=common_kwargs,
        reader_kwargs=common_kwargs,
        first=first,
    )

    assert received == payload


def test_rejected_dispatch_fails_immediately() -> None:
    """A Data API 401 surfaces from the data phase, not from the Connect handshake.

    The Connect handshake uses the real API key and succeeds; the forged
    transfer token only reaches the data ``PUT``. The sync facade therefore
    raises ``PermissionError`` (cause ``AuthenticationError``) from
    ``writer.write`` or from the close that flushes it, never from
    ``zsfile.open``.
    """
    payload = b"rejected dispatch"
    common_kwargs = connect_kwargs()

    writer_exc: list[BaseException] = []
    writer_phase: list[str] = []

    with _forge_invalid_token(invalid_attempts={0}) as writer_attempt:
        stream_path = unique_stream_path("rejected-dispatch")

        def writer_thread() -> None:
            try:
                with zsfile.open(
                    mode="wb",
                    stream_path=stream_path,
                    access_token=write_token(),
                    **common_kwargs,
                ) as writer:
                    writer_phase.append("opened")
                    writer.write(payload)
                    writer_phase.append("written")
            except Exception as exc:
                writer_exc.append(exc)

        def reader_thread() -> None:
            try:
                with zsfile.open(
                    mode="rb",
                    stream_path=stream_path,
                    access_token=read_token(),
                    **common_kwargs,
                ) as reader:
                    reader.read()
            except Exception:
                pass

        t_read = threading.Thread(target=reader_thread, daemon=True)
        t_write = threading.Thread(target=writer_thread, daemon=True)
        t_read.start()
        time.sleep(1)
        t_write.start()
        t_write.join(timeout=30)
        t_read.join(timeout=90)

    assert not t_write.is_alive(), "writer thread timed out"
    assert not t_read.is_alive(), "reader thread timed out"
    assert "opened" in writer_phase, f"zsfile.open itself failed: {writer_phase}"
    assert len(writer_exc) == 1, f"expected exactly one writer error, got {writer_exc}"
    error = writer_exc[0]
    assert isinstance(error, PermissionError), f"expected PermissionError, got {type(error).__name__}"
    cause = error.__cause__
    assert isinstance(cause, AuthenticationError), (
        f"expected AuthenticationError as __cause__, got {type(cause).__name__}"
    )
    assert cause.status_code == 401
    assert writer_attempt[0] == 1, "expected exactly one writer dispatch attempt"
