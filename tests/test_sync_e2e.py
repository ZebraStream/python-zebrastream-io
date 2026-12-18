# SPDX-License-Identifier: MIT
"""Sync ``Writer``/``Reader`` end to end against the in-process stub.

The sync object runs in a worker thread (it blocks) while the peer runs as an
async client in the test's event loop.  What matters here is what the *stub*
sees: a completed ``PUT`` (clean EOF) versus none (aborted upload).
"""

from __future__ import annotations

import asyncio
import os
import sys
import textwrap
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

import zebrastream.io.file as zfile
from tests._common import sync_options, until
from tests._staged_helpers import connect_once
from tests.connect_stub import ConnectStub
from zebrastream.io._core import AsyncReader
from zebrastream.io.file import Reader, Writer

pytestmark = pytest.mark.anyio

PATH = "/sync/e2e"
TIMEOUT = 20.0
SRC = str(Path(__file__).resolve().parent.parent / "src")


def _puts(stub: ConnectStub) -> list[Any]:
    return [r for r in stub.data_requests if r.method == "PUT"]


async def _start_sync(stub: ConnectStub, fn: Callable[[], Any]) -> asyncio.Task[Any]:
    """Run ``fn`` in a thread and return once its Connect wait reached the stub."""
    task = asyncio.ensure_future(asyncio.wait_for(asyncio.to_thread(fn), TIMEOUT))
    await until(lambda: len(stub.wait_requests) >= 1, timeout=5.0)
    return task


async def test_clean_close_completes_the_put() -> None:
    def write() -> None:
        with Writer(**sync_options(stub, PATH)) as w:
            w.write(b"hello sync")

    async with ConnectStub(accept_window=5.0) as stub:
        task = await _start_sync(stub, write)
        outcome = await connect_once(stub, "read", PATH)
        async with AsyncReader.open(outcome) as r:
            data = await asyncio.wait_for(r.read_all(), TIMEOUT)
        await task
        assert data == b"hello sync"
        puts = _puts(stub)
        assert len(puts) == 1
        assert puts[0].body == b"hello sync"


async def test_exception_in_with_block_aborts_the_upload() -> None:
    def write() -> None:
        with Writer(**sync_options(stub, PATH)) as w:
            w.write(b"partial")
            raise RuntimeError("boom")

    async with ConnectStub(accept_window=5.0) as stub:
        stub.data_peer_wait = 1.0
        task = await _start_sync(stub, write)
        outcome = await connect_once(stub, "read", PATH)
        with pytest.raises(RuntimeError, match="boom"):
            await task
        # The reader never gets the payload (the exact error mapping is not under test).
        with pytest.raises(Exception):  # noqa: B017
            async with AsyncReader.open(outcome) as r:
                await asyncio.wait_for(r.read_all(), TIMEOUT)
        assert _puts(stub) == []
        assert all(d.writer_body is None for d in stub._data_sessions.values())


async def test_cancelling_the_parked_task_aborts() -> None:
    state: dict[str, Any] = {}

    def write() -> None:
        w = Writer(**sync_options(stub, PATH))
        w.write(b"partial")
        manager = w._async_manager
        assert manager is not None and manager._task_future is not None
        manager._task_future.cancel()
        time.sleep(0.5)  # let the cancellation run the task's abort path
        state["done"] = True
        w.close()  # must neither hang nor complete the upload

    async with ConnectStub(accept_window=5.0) as stub:
        task = await _start_sync(stub, write)
        await connect_once(stub, "read", PATH)
        await task
        assert state == {"done": True}
        assert _puts(stub) == []
        assert all(d.writer_body is None for d in stub._data_sessions.values())


async def test_unclosed_writer_does_not_hang_interpreter_exit() -> None:
    script = textwrap.dedent(
        """
        import sys
        from zebrastream.io.file import Writer

        w = Writer(
            stream_path=sys.argv[2],
            access_token=sys.argv[3],
            connect_api_url=sys.argv[1],
            connect_timeout=10,
        )
        w.write(b"hello")
        print("opened", flush=True)
        # exits without close()
        """
    )
    env = dict(os.environ, PYTHONPATH=SRC + os.pathsep + os.environ.get("PYTHONPATH", ""))
    async with ConnectStub(accept_window=5.0) as stub:
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            script,
            stub.connect_api_url,
            PATH,
            stub.bearer_token,
            env=env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            await until(lambda: len(stub.wait_requests) >= 1, timeout=5.0)
            await connect_once(stub, "read", PATH)
            stdout, stderr = await asyncio.wait_for(proc.communicate(), 15)
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
        assert proc.returncode == 0, stderr.decode(errors="replace")
        assert b"opened" in stdout
        assert _puts(stub) == []
        assert all(d.writer_body is None for d in stub._data_sessions.values())


@pytest.mark.parametrize("option", ["decide", "params", "reply"])
@pytest.mark.parametrize(
    "call",
    [
        lambda kw: Writer(**kw),
        lambda kw: Reader(**kw),
        lambda kw: zfile.open("wb", **kw),
        lambda kw: zfile.open("rb", **kw),
        lambda kw: zfile.open("w", **kw),
        lambda kw: zfile.open("r", **kw),
        lambda kw: zfile.open_cached("rb", **kw).__enter__(),
    ],
    ids=["Writer", "Reader", "open-wb", "open-rb", "open-w", "open-r", "open_cached"],
)
def test_sync_api_rejects_the_params_phase(call: Callable[[dict[str, Any]], Any], option: str) -> None:
    # The TypeError is raised before any network use (nothing listens on port 1).
    kwargs: dict[str, Any] = {"stream_path": PATH, "connect_api_url": "http://127.0.0.1:1/v0", option: lambda o: None}
    with pytest.raises(TypeError, match=option):
        call(kwargs)
