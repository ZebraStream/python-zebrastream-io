# SPDX-License-Identifier: MIT
"""Tests for the shared helpers in :mod:`tests._common` and conftest fixtures."""

from __future__ import annotations

import asyncio
import os
import signal
import threading

import pytest

from tests import _common
from tests._common import StubThread, cancel, sigint_when, until, wait_until

pytestmark = pytest.mark.anyio


async def test_until_returns_once_predicate_is_true() -> None:
    state = {"ready": False}

    async def flip() -> None:
        await asyncio.sleep(0.03)
        state["ready"] = True

    flipper = asyncio.create_task(flip())
    try:
        await until(lambda: state["ready"], timeout=1.0)
    finally:
        await cancel(flipper)
    assert state["ready"] is True


async def test_until_times_out_with_assertion_error() -> None:
    loop = asyncio.get_running_loop()
    started = loop.time()
    with pytest.raises(AssertionError, match="condition was not met in time"):
        await until(lambda: False, timeout=0.05)
    assert loop.time() - started >= 0.04


async def test_cancel_cancels_and_awaits_a_pending_task() -> None:
    async def forever() -> None:
        await asyncio.Event().wait()

    task = asyncio.create_task(forever())
    await asyncio.sleep(0)
    await cancel(task)
    assert task.cancelled()


def test_wait_until_returns_true_and_false_on_timeout() -> None:
    assert wait_until(lambda: True, timeout=0.5) is True
    assert wait_until(lambda: False, timeout=0.05) is False


def test_stub_thread_starts_serves_and_stops() -> None:
    with StubThread(timeout=10.0, accept_window=2.0) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        assert stub_thread.loop is not None
        assert stub.connect_api_url.startswith("http://")

        async def poll() -> int:
            response = await stub.fetch("POST", "demo/stream:wait", query={"mode": "read", "timeout": "0"})
            return response.status

        assert stub_thread.submit(poll()).result(timeout=5) == 200
        loop = stub_thread.loop

    assert loop is stub_thread.loop
    assert not stub_thread._thread.is_alive()
    assert loop is not None and loop.is_closed()


def test_sigint_when_waits_for_predicate_and_sends_sigint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[int, int]] = []
    recorded = threading.Event()

    def fake_kill(pid: int, sig: int) -> None:
        calls.append((pid, sig))
        recorded.set()

    monkeypatch.setattr(_common.os, "kill", fake_kill)
    thread = sigint_when(lambda: True, timeout=1.0)
    thread.join(timeout=2)
    assert not thread.is_alive()
    assert recorded.wait(1)
    assert calls == [(os.getpid(), signal.SIGINT)]
