# SPDX-License-Identifier: MIT
"""Private event-loop thread lifecycle for the synchronous facade (offline stub tests)."""

from __future__ import annotations

import asyncio
import concurrent.futures
import os
import signal
import threading
import time
import traceback
import warnings
from collections.abc import Callable
from typing import Any

import pytest
from aiohttp import web

import zebrastream.io.file as zfile
from tests._common import sync_options
from tests._staged_helpers import connect_once
from tests.connect_stub import ConnectStub
from zebrastream.io._core import MIN_TRANSFER_BUFFER_SIZE, AsyncReader, AsyncWriter
from zebrastream.io.file import Reader, Writer

PATH = "/sync-loop/test"
TIMEOUT = 20.0


async def _until(predicate: Callable[[], bool], timeout: float = 5.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() >= deadline:
            raise AssertionError("condition was not met in time")
        await asyncio.sleep(0.01)


def _spawn_thread(fn: Callable[[], Any]) -> tuple[threading.Thread, concurrent.futures.Future[Any]]:
    """Run ``fn`` in a daemon thread, so a regression timeout cannot hang exit."""
    future: concurrent.futures.Future[Any] = concurrent.futures.Future()

    def run() -> None:
        try:
            future.set_result(fn())
        except BaseException as exc:  # noqa: BLE001 - handed to the awaiting test
            future.set_exception(exc)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread, future


async def _await_future(future: concurrent.futures.Future[Any], timeout: float = TIMEOUT) -> Any:
    return await asyncio.wait_for(asyncio.wrap_future(future), timeout)


def _signal_read_started(monkeypatch: pytest.MonkeyPatch, expected: int = 1) -> threading.Event:
    started = threading.Event()
    lock = threading.Lock()
    seen = 0
    original = AsyncReader.read_variable_block

    async def read_variable_block(self: AsyncReader, n: int) -> bytes:
        nonlocal seen
        with lock:
            seen += 1
            if seen >= expected:
                started.set()
        return await original(self, n)

    monkeypatch.setattr(AsyncReader, "read_variable_block", read_variable_block)
    return started


@pytest.fixture(autouse=True)
def _no_leaked_loop_threads() -> Any:
    """Fail a test that leaves a zebrastream-io-loop thread behind."""
    before = {thread.ident for thread in threading.enumerate() if thread.name == "zebrastream-io-loop"}
    yield
    deadline = time.monotonic() + 5.0
    while True:
        current = {thread.ident for thread in threading.enumerate() if thread.name == "zebrastream-io-loop"}
        if current <= before or time.monotonic() >= deadline:
            break
        time.sleep(0.01)
    leaked = current - before
    assert not leaked, f"leaked event loop thread(s): {leaked}"


async def _start_blocked_reader(
    stub: ConnectStub,
    path: str,
    *,
    read_started: threading.Event | None = None,
    wait_for_started: bool = True,
) -> tuple[dict[str, Any], concurrent.futures.Future[Any], Any]:
    """Start a sync Reader in a worker thread and leave its read() blocked."""
    state: dict[str, Any] = {}
    kwargs = sync_options(stub, path)

    def reader_fn() -> None:
        try:
            reader = Reader(**kwargs)
            state["reader"] = reader
            try:
                state["read"] = ("return", reader.read(10))
            except BaseException as exc:  # noqa: BLE001 - recorded as the observation
                state["read"] = ("exc", type(exc), str(exc))
        except BaseException as exc:  # noqa: BLE001 - recorded as a construction failure
            state["ctor"] = ("exc", type(exc), str(exc))

    _thread, future = _spawn_thread(reader_fn)
    await _until(lambda: len(stub.wait_requests) >= 1)
    outcome = await connect_once(stub, "write", path)
    await _until(lambda: "reader" in state or "ctor" in state)
    if read_started is not None and wait_for_started:
        await _until(read_started.is_set)
    return state, future, outcome


def _call_in_thread(fn: Callable[[], Any]) -> concurrent.futures.Future[Any]:
    _thread, future = _spawn_thread(fn)
    return future


async def _open_writer(stub: ConnectStub, path: str = PATH) -> Writer:
    state: dict[str, Any] = {}
    kwargs = sync_options(stub, path)

    def open_it() -> None:
        state["writer"] = Writer(**kwargs)

    thread, future = _spawn_thread(open_it)
    await _until(lambda: len(stub.wait_requests) >= 1)
    await connect_once(stub, "read", path)
    await _await_future(future)
    thread.join(TIMEOUT)
    return state["writer"]


@pytest.mark.anyio
async def test_close_from_other_thread_fails_blocked_read(monkeypatch: pytest.MonkeyPatch) -> None:
    """close() from another thread unblocks read() with the closed-file ValueError; close() still raises."""
    started = _signal_read_started(monkeypatch)
    async with ConnectStub(accept_window=5.0) as stub:
        state, read_future, _outcome = await _start_blocked_reader(stub, PATH, read_started=started)
        close_future = _call_in_thread(state["reader"].close)
        with pytest.raises(OSError) as excinfo:
            await _await_future(close_future)
        assert str(excinfo.value).startswith("close failed: ")
        await _await_future(read_future)
        observation = state["read"]
        assert observation[0] == "exc"
        assert observation[1] is ValueError
        assert observation[2] == "I/O operation on closed file"
        assert state["reader"].closed is True


@pytest.mark.anyio
async def test_read_loop_does_not_mistake_close_for_eof(monkeypatch: pytest.MonkeyPatch) -> None:
    """A ``while chunk := reader.read(n)`` loop must see an error, not a silent None/EOF."""
    started = _signal_read_started(monkeypatch)
    state: dict[str, Any] = {}

    async with ConnectStub(accept_window=5.0) as stub:

        def read_loop() -> None:
            try:
                reader = Reader(**sync_options(stub, PATH))
                state["reader"] = reader
                while True:
                    chunk = reader.read(10)
                    if not chunk:
                        state["result"] = ("eof", None)
                        return
            except BaseException as exc:  # noqa: BLE001 - recorded as the observation
                state["result"] = ("exc", type(exc), str(exc))

        thread, future = _spawn_thread(read_loop)
        await _until(lambda: len(stub.wait_requests) >= 1)
        await connect_once(stub, "write", PATH)
        await _until(lambda: "reader" in state)
        await _until(started.is_set)
        with pytest.raises(OSError):
            await _await_future(_call_in_thread(state["reader"].close))
        await _await_future(future)
        thread.join(TIMEOUT)
        assert state["result"] == ("exc", ValueError, "I/O operation on closed file")


@pytest.mark.anyio
async def test_close_from_other_thread_fails_blocked_write(monkeypatch: pytest.MonkeyPatch) -> None:
    """A blocked write() interrupted by close() raises instead of reporting success.

    The stub holds the upload without reading the request body, so a large
    write fills the transfer buffer and blocks in the backpressured async
    write.  ``stop`` is replaced with a clean no-op so ``close()`` reaches the
    portal cancellation while the write is still blocked; a real ``stop``
    waits for the held upload to drain.
    """
    upload_entered = asyncio.Event()
    release_upload = asyncio.Event()
    upload_finished = asyncio.Event()

    async def held_write(self: Any, request: Any) -> Any:
        upload_entered.set()
        try:
            await release_upload.wait()
        finally:
            upload_finished.set()
        return web.Response(status=200, text="[STATE:TRANSFER_SUCCESSFUL]\n")

    async def no_stop(self: Any) -> None:
        pass

    monkeypatch.setattr(ConnectStub, "_handle_data_write", held_write)
    monkeypatch.setattr(AsyncWriter, "stop", no_stop)
    writer: Writer | None = None
    async with ConnectStub(accept_window=5.0) as stub:
        try:
            state: dict[str, Any] = {}
            options: dict[str, Any] = dict(sync_options(stub, PATH))
            options.update(write_buffer_size=1024, transfer_buffer_multiplier=1)

            def open_writer() -> None:
                state["writer"] = Writer(**options)

            thread, future = _spawn_thread(open_writer)
            await _until(lambda: len(stub.wait_requests) >= 1)
            await connect_once(stub, "read", PATH)
            await _await_future(future)
            thread.join(TIMEOUT)
            writer = state["writer"]

            payload = b"x" * (16 * 1024 * 1024)

            def do_write() -> None:
                try:
                    state["write"] = ("return", writer.write(payload))
                except BaseException as exc:  # noqa: BLE001 - recorded as the observation
                    state["write"] = ("exc", type(exc), str(exc))

            write_thread, write_future = _spawn_thread(do_write)
            await _until(upload_entered.is_set)
            manager = writer._async_manager
            assert manager is not None
            instance = manager.instance
            assert instance is not None
            await _until(lambda: len(instance._transfer_buffer) >= MIN_TRANSFER_BUFFER_SIZE)
            assert not write_future.done()

            await _await_future(_call_in_thread(writer.close))
            await _await_future(write_future)
            write_thread.join(TIMEOUT)
            assert writer.closed is True
            assert state["write"] == ("exc", ValueError, "I/O operation on closed file")
        finally:
            release_upload.set()
            await asyncio.wait_for(upload_finished.wait(), TIMEOUT)
            if writer is not None and not writer.closed:
                try:
                    writer._abort()
                except Exception:
                    pass


@pytest.mark.anyio
async def test_abort_from_other_thread_unblocks_blocked_read(monkeypatch: pytest.MonkeyPatch) -> None:
    """Characterization pinned on the old code: abort() unblocks read() with the closed-file ValueError."""
    started = _signal_read_started(monkeypatch)
    async with ConnectStub(accept_window=5.0) as stub:
        state, read_future, _outcome = await _start_blocked_reader(stub, PATH, read_started=started)
        await _await_future(_call_in_thread(state["reader"]._abort))
        await _await_future(read_future)
        observation = state["read"]
        assert observation[0] == "exc"
        assert observation[1] is ValueError
        assert observation[2] == "I/O operation on closed file"
        assert state["reader"].closed is True


def test_cancel_before_loop_task_starts_fails_blocked_read(monkeypatch: pytest.MonkeyPatch) -> None:
    """close() before the loop task starts still fails the call with the closed-file ValueError."""

    class _Instance:
        async def read_variable_block(self, n: int) -> bytes:
            await asyncio.sleep(3600)
            return b"data"

    class _Owner:
        pass

    portal = zfile._LoopThread(_Owner())

    class _Manager:
        _is_closed = False

        def __init__(self) -> None:
            self.portal = portal

        def _require_instance(self) -> Any:
            return _Instance()

        def close(self) -> None:
            pass

    reader = Reader.__new__(Reader)
    object.__setattr__(reader, "_async_manager", _Manager())

    submitted = threading.Event()
    allow_start = threading.Event()
    original_start = portal._start_task_soon

    def gated_start(self: zfile._LoopThread, func: Callable[..., Any], *args: Any) -> Any:
        if getattr(func, "__name__", "") == "_run":
            submitted.set()
            assert allow_start.wait(TIMEOUT)
        return original_start(func, *args)

    monkeypatch.setattr(zfile._LoopThread, "_start_task_soon", gated_start)

    result: dict[str, Any] = {}

    def call_read() -> None:
        try:
            result["value"] = reader.read(10)
        except BaseException as exc:  # noqa: BLE001 - recorded as the observation
            result["exc"] = (type(exc), str(exc))

    reader_thread, _reader_future = _spawn_thread(call_read)
    try:
        assert submitted.wait(TIMEOUT)
        close_thread, close_future = _spawn_thread(portal.close)
        deadline = time.monotonic() + TIMEOUT
        while not (portal._closed and all(record.cancelled for record in portal._in_flight)):
            assert time.monotonic() < deadline, "close() did not mark the in-flight call cancelled"
            time.sleep(0.01)
        allow_start.set()
        close_future.result(TIMEOUT)
        reader_thread.join(TIMEOUT)
        close_thread.join(TIMEOUT)
        assert not reader_thread.is_alive()
    finally:
        allow_start.set()
        portal.close()

    assert result == {"exc": (ValueError, "I/O operation on closed file")}


@pytest.mark.anyio
async def test_private_loop_thread_stops_when_stream_closes() -> None:
    portal: Any = None
    try:
        async with ConnectStub(accept_window=5.0) as stub:
            state: dict[str, Any] = {}

            def open_writer() -> None:
                state["writer"] = Writer(**sync_options(stub, PATH))

            thread, future = _spawn_thread(open_writer)
            await _until(lambda: len(stub.wait_requests) >= 1)
            await connect_once(stub, "read", PATH)
            await _await_future(future)
            thread.join(TIMEOUT)
            writer = state["writer"]
            manager = writer._async_manager
            assert manager is not None
            portal = manager.portal
            loop_thread = portal._thread
            assert loop_thread is not None and loop_thread.is_alive()
            await _await_future(_call_in_thread(writer.close))
            assert writer.closed is True
            assert portal._closed is True
            assert not loop_thread.is_alive()
    finally:
        if portal is not None and not portal._closed:
            portal.close()


def _background_loop_start() -> Any:
    loop = asyncio.new_event_loop()
    thread = threading.Thread(target=_background_loop_run, args=(loop,), name="test-stub-loop", daemon=True)
    thread.start()
    return loop, thread


def _background_loop_run(loop: asyncio.AbstractEventLoop) -> None:
    asyncio.set_event_loop(loop)
    loop.run_forever()


class _BackgroundLoop:
    """An asyncio loop in a background thread, so the main thread can block."""

    def __init__(self) -> None:
        self.loop, self.thread = _background_loop_start()

    def run(self, coro: Any, timeout: float = TIMEOUT) -> Any:
        return asyncio.run_coroutine_threadsafe(coro, self.loop).result(timeout)

    def submit(self, coro: Any) -> Any:
        return asyncio.run_coroutine_threadsafe(coro, self.loop)

    def close(self) -> None:
        self.loop.call_soon_threadsafe(self.loop.stop)
        self.thread.join(TIMEOUT)
        self.loop.close()


async def _start_stub() -> ConnectStub:
    stub = ConnectStub(accept_window=5.0)
    await stub.__aenter__()
    return stub


async def _write_data(outcome: Any, payload: bytes) -> None:
    async with AsyncWriter.open(outcome) as writer:
        await writer.write(payload)


def _with_alarm(timeout: float) -> tuple[Any, Any]:
    """Install a SIGALRM timeout guard for a main-thread blocking test."""

    def handler(signum: int, frame: Any) -> None:
        raise TimeoutError("test timed out")

    return signal.signal(signal.SIGALRM, handler), signal.alarm(int(timeout))


@pytest.mark.skipif(not hasattr(signal, "SIGALRM"), reason="requires SIGALRM")
def test_keyboard_interrupt_cancels_only_the_blocked_call(monkeypatch: pytest.MonkeyPatch) -> None:
    """Characterization pinned on the old code: Ctrl-C cancels one call; download survives."""
    bg = _BackgroundLoop()
    stub = bg.run(_start_stub())
    path = "/sync-loop/interrupt"
    outcome_box: dict[str, Any] = {}
    started = _signal_read_started(monkeypatch)
    cancel_interrupt = threading.Event()

    def accept_peer() -> None:
        outcome_box["outcome"] = bg.run(connect_once(stub, "write", path))

    def interrupter() -> None:
        deadline = time.monotonic() + TIMEOUT
        while not started.is_set():
            if time.monotonic() > deadline:
                return
            time.sleep(0.01)
        if cancel_interrupt.wait(0.05):
            return
        os.kill(os.getpid(), signal.SIGINT)

    old_alarm = _with_alarm(TIMEOUT)
    interrupt_thread = threading.Thread(target=interrupter, daemon=True)
    peer_thread = threading.Thread(target=accept_peer)
    interrupt_thread.start()
    peer_thread.start()
    try:
        reader = Reader(**sync_options(stub, path))
        with pytest.raises(KeyboardInterrupt):
            reader.read(10)
        peer_thread.join(TIMEOUT)
        assert not peer_thread.is_alive()
        outcome = outcome_box["outcome"]
        bg.run(_write_data(outcome, b"after interrupt"))
        assert reader.read() == b"after interrupt"
        reader.close()
    finally:
        cancel_interrupt.set()
        signal.alarm(0)
        signal.signal(signal.SIGALRM, old_alarm[0])
        interrupt_thread.join(TIMEOUT)
        peer_thread.join(TIMEOUT)
        try:
            bg.run(stub.__aexit__(None, None, None))
        except Exception:
            pass
        bg.close()


def _wait_child(pid: int, timeout: float = TIMEOUT) -> int:
    deadline = time.monotonic() + timeout
    while True:
        try:
            waited, status = os.waitpid(pid, os.WNOHANG)
        except ChildProcessError:
            raise AssertionError("child process disappeared") from None
        if waited == pid:
            return status
        if time.monotonic() >= deadline:
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            os.waitpid(pid, 0)
            raise AssertionError("forked child timed out")
        time.sleep(0.01)


@pytest.mark.skipif(not hasattr(os, "fork"), reason="requires os.fork")
def test_fork_resets_loops_and_closes_prefork_streams_in_child() -> None:
    bg = _BackgroundLoop()
    stub = bg.run(_start_stub())
    path_pre = "/sync-loop/prefork"
    path_child = "/sync-loop/child"
    outcome_box: dict[str, Any] = {}

    def accept_peer(path: str) -> Any:
        return bg.run(connect_once(stub, "read", path))

    pre_writer: Writer | None = None
    try:
        pre_thread, pre_future = _spawn_thread(lambda: Writer(**sync_options(stub, path_pre)))
        # Wait for the pre-fork writer's Connect wait, then accept its peer.
        deadline = time.monotonic() + TIMEOUT
        while len(stub.wait_requests) < 1:
            assert time.monotonic() < deadline, "pre-fork wait did not arrive"
            time.sleep(0.01)
        outcome_box["reader"] = accept_peer(path_pre)
        pre_writer = pre_future.result(TIMEOUT)
        pre_thread.join(TIMEOUT)

        waits_before = len(stub.wait_requests)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            pid = os.fork()
        if pid == 0:  # child
            try:
                if hasattr(signal, "SIGALRM"):
                    signal.alarm(int(TIMEOUT))
                with pytest.raises(ValueError, match="I/O operation on closed file"):
                    pre_writer.write(b"child-should-not-send")
                if not pre_writer.closed:
                    os._exit(4)
                pre_writer.close()

                with Reader(**sync_options(stub, path_child)) as reader:
                    data = reader.read()
                if data != b"from parent":
                    os._exit(5)
                os._exit(0)
            except BaseException:
                os.write(2, traceback.format_exc().encode())
                os._exit(6)

        peer_future: Any = None
        try:
            # Wait for the child's new-stream Connect wait (watching the child
            # so an early exit fails fast), then serve its handshake.
            deadline = time.monotonic() + TIMEOUT
            child_status: int | None = None
            while len(stub.wait_requests) <= waits_before:
                waited, waited_status = os.waitpid(pid, os.WNOHANG)
                if waited == pid:
                    child_status = waited_status
                    break
                if time.monotonic() >= deadline:
                    raise AssertionError("timed out waiting for the child's Connect wait")
                time.sleep(0.01)
            if child_status is not None:
                assert os.WIFEXITED(child_status) and os.WEXITSTATUS(child_status) == 0, (
                    f"child exited early with status {child_status}"
                )
            peer_future = bg.submit(connect_once(stub, "write", path_child))
            outcome_box["child"] = peer_future.result(TIMEOUT)
            bg.run(_write_data(outcome_box["child"], b"from parent"))
            if child_status is None:
                child_status = _wait_child(pid)
            assert os.WIFEXITED(child_status), f"child did not exit cleanly: {child_status}"
            assert os.WEXITSTATUS(child_status) == 0, f"child exited with {os.WEXITSTATUS(child_status)}"

            # The parent's pre-fork stream is unaffected.
            pre_writer.write(b"parent")
            pre_writer.close()
            assert pre_writer.closed is True
            puts = {record.body for record in stub.data_requests if record.method == "PUT"}
            assert b"parent" in puts
        finally:
            if peer_future is not None and not peer_future.done():
                peer_future.cancel()
            try:
                waited, status = os.waitpid(pid, os.WNOHANG)
            except ChildProcessError:
                pass
            else:
                if waited == 0:
                    try:
                        os.kill(pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    os.waitpid(pid, 0)
    finally:
        if pre_writer is not None and not pre_writer.closed:
            try:
                pre_writer._abort()
            except Exception:
                pass
        try:
            bg.run(stub.__aexit__(None, None, None), timeout=5.0)
        except Exception:
            pass
        bg.close()


def test_loop_thread_close_stops_thread_when_wait_interrupted(monkeypatch: pytest.MonkeyPatch) -> None:
    class _Owner:
        pass

    portal = zfile._LoopThread(_Owner())
    loop_thread = portal._thread
    assert loop_thread is not None
    portal._in_flight.add(zfile._InFlightCall())

    def interrupted_wait(timeout: float | None = None) -> bool:
        raise KeyboardInterrupt

    monkeypatch.setattr(portal._condition, "wait", interrupted_wait)
    with pytest.raises(KeyboardInterrupt):
        portal.close()
    assert portal._closed is True
    assert not loop_thread.is_alive()
