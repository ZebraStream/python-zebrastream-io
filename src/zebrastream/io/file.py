# SPDX-License-Identifier: MIT
"""
Synchronous file-like wrappers for ZebraStream I/O.

This module provides synchronous `Reader` and `Writer` classes that wrap the asynchronous
ZebraStream protocol implementations, allowing seamless integration with code expecting
standard file-like interfaces. The wrappers use AnyIO's blocking portal to bridge between
sync and async code, supporting context management and typical file operations.

Basic Usage
-----------

::

    # Text or binary streaming
    with open(mode='r', stream_path='/logs') as f:
        for line in f:
            print(line)

    # Random access (pandas, PyArrow, ZIP files)
    with open_cached('rb', stream_path='/data.parquet') as f:
        df = pd.read_parquet(f)

See `open()` and `open_cached()` for detailed examples and all supported modes.

Key Concepts
------------

- **Context managers**: Always use `with` statements for automatic resource cleanup
- **Blocking I/O**: All operations block until complete (sync wrapper over async)
- **Buffering**: Data may be buffered internally; call `flush()` for immediate transmission
- **Random access**: Use `open_cached()` to buffer the entire stream to a temporary file;
  it can only be used with a `with` statement
- **Sharing a loop thread**: Create an `EventLoopThread` and pass it as
  `event_loop=` to share one event-loop thread between streams; the default
  remains a private loop thread per stream, stopped when the stream closes
"""

import asyncio
import atexit
import inspect
import io
import logging
import os
import queue
import tempfile
import threading
import time
import weakref
from collections.abc import Awaitable, Callable, Generator, Iterator, Mapping
from concurrent.futures import CancelledError as _FutureCancelledError
from concurrent.futures import Future, InvalidStateError
from concurrent.futures import TimeoutError as _FutureTimeoutError
from contextlib import AbstractAsyncContextManager, contextmanager, suppress
from typing import IO, TYPE_CHECKING, Any, Generic, Literal, Protocol, TypeVar, cast, overload

import anyio

from ._core import Accept, AsyncReader, AsyncWriter, Offer, Reject, open_reader, open_writer
from ._exceptions import (
    AuthenticationError,
    ConnectionTimeoutError,
    DownloadError,
    NotStartedError,
    PeerDeclinedTransferError,
    PeerDisconnectedError,
    PeerNotArrivedError,
    PeerRejectedError,
    ProtocolError,
    StreamClosedError,
    UploadError,
    ZebraStreamConnectionError,
    ZebraStreamError,
)

if TYPE_CHECKING:
    from typing_extensions import Buffer

__all__ = ["Accept", "EventLoopThread", "Reader", "Reject", "Writer", "open", "open_cached", "seekable_from_stream"]

logger = logging.getLogger(__name__)
T = TypeVar("T")

_MAPPED_ERRORS = (
    ZebraStreamConnectionError,
    PeerDisconnectedError,
    PeerNotArrivedError,
    ProtocolError,
    UploadError,
    DownloadError,
)


def _to_oserror(prefix: str, exc: ZebraStreamError) -> OSError:
    """Translate an SDK exception to the matching stdlib ``OSError`` subclass.

    The caller raises the result ``from exc`` so ``__cause__`` stays the original
    SDK exception.  Messages keep the facade's ``"<prefix>: ..."`` form; the
    historical peer-disconnect wording is preserved verbatim.
    """
    if isinstance(exc, PeerDisconnectedError):
        message = f"{prefix}: peer disconnected"
    else:
        message = f"{prefix}: {exc.message}"

    if isinstance(exc, AuthenticationError):
        return PermissionError(message)
    if isinstance(exc, ConnectionTimeoutError):
        return TimeoutError(message)
    # PeerDeclinedTransferError and PeerRejectedError subclass
    # ConnectionFailedError, so both must come before the generic
    # connection-error branch.  A veto is an aborted transfer, not a refused
    # connection.
    if isinstance(exc, PeerDeclinedTransferError):
        return ConnectionAbortedError(message)
    if isinstance(exc, PeerRejectedError):
        return ConnectionRefusedError(message)
    if isinstance(exc, PeerNotArrivedError):
        return TimeoutError(message)
    if isinstance(exc, PeerDisconnectedError):
        if exc.phase == "upload":
            return BrokenPipeError(message)
        if exc.phase == "download":
            return ConnectionResetError(message)
        return OSError(message)
    if isinstance(exc, ZebraStreamConnectionError):
        return ConnectionError(message)
    # ProtocolError, UploadError, DownloadError and anything else.
    return OSError(message)


_EVENT_LOOP_INSTANCES: weakref.WeakSet["EventLoopThread"] = weakref.WeakSet()
_EVENT_LOOP_INSTANCES_LOCK = threading.Lock()


def _event_loop_thread_main(
    holder: dict[str, Any],
    ready: threading.Event,
    errors: list[BaseException],
) -> None:
    """Run the anyio blocking portal in the loop thread."""

    async def _portal_main() -> None:
        async with anyio.from_thread.BlockingPortal() as portal:
            holder["portal"] = portal
            holder["thread_id"] = threading.get_ident()
            ready.set()
            await portal.sleep_until_stopped()

    try:
        anyio.run(_portal_main, backend="asyncio")
    except BaseException as exc:
        if not ready.is_set():
            errors.append(exc)
            ready.set()
        else:
            logger.debug("Event loop thread exited with an error", exc_info=True)


def _remaining(deadline: float | None) -> float | None:
    """Return seconds left until ``deadline`` (``None`` means no deadline)."""
    return None if deadline is None else max(0.0, deadline - time.monotonic())


def _stop_event_loop_portal(portal: Any, thread: threading.Thread | None, deadline: float | None = None) -> None:
    """Stop a running blocking portal and join its loop thread."""
    try:
        portal.start_task_soon(portal.stop, True).result(_remaining(deadline))
    except _FutureTimeoutError:  # an alias of ``TimeoutError`` only on 3.11+
        pass
    except RuntimeError:
        # Either the portal is already stopped, or we are on its loop thread
        # (public close() refuses that; the destructor hands off instead).
        pass
    except Exception:
        logger.exception("Error stopping event loop portal")
    if thread is not None and thread is not threading.current_thread():
        thread.join(_remaining(deadline))


def _close_event_loop_in_background(loop: "EventLoopThread") -> None:
    """Run ``loop.close()`` on a fresh daemon thread (for ``__del__`` on the loop thread)."""
    try:
        loop.close()
    except Exception:
        logger.debug("Error closing event loop thread in background", exc_info=True)


def _create_private_event_loop() -> "EventLoopThread":
    loop = EventLoopThread()
    loop._auto_close = True
    return loop


class EventLoopThread:
    """One background asyncio event-loop thread shared by synchronous streams.

    Construction is lazy: no thread is started until the first stream takes a
    lease on this object (for example by passing ``event_loop=`` to
    :func:`open`, :class:`Reader`, :class:`Writer` or :func:`open_cached`).
    The thread is named ``zebrastream-io-loop`` and runs the asyncio loop used
    by every stream leased to it.

    Streams keep their loop alive through strong references; the loop keeps
    only weak references to its streams.  ``close()`` is final and idempotent:
    still-open streams are aborted (no EOF is sent) and a warning is logged,
    then the loop thread is stopped.  A concurrent second ``close()`` waits
    for the first one to finish (except on the loop thread itself, which never
    blocks on its own close).  A later new stream on the closed loop raises
    ``RuntimeError("event loop thread is closed")``.

    Closing cancels this loop's in-flight stream calls and waits for them to
    finish, bounded by ``close(timeout=10.0)`` by default.  A call that ignores
    cancellation longer than ``timeout`` is abandoned with a warning; pass
    ``timeout=None`` to wait without a bound.

    All streams on one ``EventLoopThread`` share one event loop, so their loop
    work runs serially in that one thread (including CPU-heavy work such as
    age decryption).  Spread CPU-heavy streams over several ``EventLoopThread``
    objects; there is no automatic pool.

    The thread is started on first use, so an ``EventLoopThread`` created at
    import time (a module global, or a client attribute) is fork-safe.  After
    ``os.fork()``, pre-fork streams are marked closed in the child and send
    nothing; the child copy of the loop starts a fresh thread on its first new
    stream unless it was explicitly closed before the fork.  The parent's
    streams and loop are unaffected.

    Examples::

        with EventLoopThread() as loop:
            with open("wb", stream_path="/a", event_loop=loop) as out:
                with open("rb", stream_path="/b", event_loop=loop) as src:
                    out.write(src.read())
    """

    _lock: threading.Lock
    _closed: bool
    _close_done: threading.Event
    _close_deadline: float | None = None
    _auto_close: bool
    _tokens: set[object]
    _managers: weakref.WeakSet[Any]
    _portal: Any
    _thread: threading.Thread | None
    _loop_thread_id: int | None

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._closed = False
        self._close_done = threading.Event()
        self._auto_close = False
        self._tokens = set()
        self._managers = weakref.WeakSet()
        self._portal = None
        self._thread = None
        self._loop_thread_id = None
        with _EVENT_LOOP_INSTANCES_LOCK:
            _EVENT_LOOP_INSTANCES.add(self)

    @property
    def closed(self) -> bool:
        """Return True once this event loop thread has been closed."""
        return self._closed

    def _is_loop_thread(self) -> bool:
        with self._lock:
            loop_thread_id = self._loop_thread_id
        return loop_thread_id is not None and threading.get_ident() == loop_thread_id

    def _start_locked(self) -> None:
        holder: dict[str, Any] = {}
        ready = threading.Event()
        errors: list[BaseException] = []
        thread = threading.Thread(
            target=_event_loop_thread_main,
            args=(holder, ready, errors),
            name="zebrastream-io-loop",
            daemon=True,
        )
        thread.start()
        ready.wait()
        if errors:
            thread.join()
            raise errors[0]
        self._portal = holder["portal"]
        self._loop_thread_id = cast(int, holder["thread_id"])
        self._thread = thread

    def _lease(self, manager: Any) -> object:
        """Take a stream lease, starting the loop thread lazily if needed."""
        token = object()
        with self._lock:
            if self._closed:
                raise RuntimeError("event loop thread is closed")
            if self._portal is None:
                self._start_locked()
            self._tokens.add(token)
            self._managers.add(manager)
        return token

    def _release(self, token: object) -> None:
        """Release a stream lease; a private loop stops on its last release."""
        portal: Any = None
        thread: threading.Thread | None = None
        with self._lock:
            if token not in self._tokens:
                return
            self._tokens.discard(token)
            if not self._tokens and self._auto_close and not self._closed and self._portal is not None:
                self._closed = True
                portal = self._portal
                thread = self._thread
                self._portal = None
                self._thread = None
                self._loop_thread_id = None
                self._managers.clear()
        if portal is not None:
            try:
                _stop_event_loop_portal(portal, thread)
            finally:
                self._close_done.set()

    def _running_portal(self) -> Any:
        with self._lock:
            portal = self._portal
            loop_thread_id = self._loop_thread_id
            closed = self._closed
        if portal is None:
            if closed:
                raise RuntimeError("event loop thread is closed")
            raise RuntimeError("event loop thread is not running")
        if loop_thread_id is not None and threading.get_ident() == loop_thread_id:
            raise RuntimeError("cannot perform a blocking stream operation from the event loop thread")
        return portal

    def _cancel_call_scope(self, scope: anyio.CancelScope) -> None:
        """Cancel ``scope`` on the event-loop thread (safe from any thread)."""
        with self._lock:
            portal = self._portal
            loop_thread_id = self._loop_thread_id
        if portal is None:
            return
        try:
            if threading.get_ident() == loop_thread_id:
                scope.cancel()
            else:
                portal.call(scope.cancel)
        except RuntimeError:
            pass
        except Exception:
            logger.debug("Failed to cancel in-flight call", exc_info=True)

    def _start_task_soon(self, func: Callable[..., Awaitable[Any]], *args: Any) -> "Future[Any]":
        """Start ``func(*args)`` as a task in the loop thread and return its Future."""
        portal = self._running_portal()
        return cast("Future[Any]", portal.start_task_soon(func, *args))

    def _call(self, callable: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        """Run a callable on the event-loop thread from a calling thread."""
        portal = self._running_portal()
        return cast(Any, portal.call(callable, *args, **kwargs))

    def close(self, timeout: float | None = 10.0) -> None:
        """Close the loop thread (idempotent and final).

        Still-open streams on this loop are aborted (no EOF is sent) and a
        warning is logged.  A concurrent second ``close()`` waits for the first
        to finish, except on the loop thread.  A closed ``EventLoopThread``
        cannot be used for a new stream.

        Closing cancels in-flight calls and waits for them to finish up to
        ``timeout`` seconds (default 10.0).  On expiry it logs a WARNING and
        returns without raising, abandoning the daemon thread; ``timeout=None``
        waits without a bound.  The loop thread is always stopped, even if an
        interrupt arrives while streams are being aborted.
        """
        deadline = None if timeout is None else time.monotonic() + timeout
        current_id = threading.get_ident()
        with self._lock:
            if self._loop_thread_id == current_id:
                if self._closed:
                    return
                raise RuntimeError("cannot close the event loop thread from its own event loop thread")
            if self._closed:
                wait = True
            else:
                self._closed = True
                self._close_deadline = deadline
                wait = False
                managers = [manager for manager in list(self._managers) if not manager._is_closed]
        if wait:
            if not self._close_done.wait(_remaining(deadline)):
                logger.warning("event loop thread did not stop within %s s; abandoning it", timeout)
            return
        try:
            if managers:
                logger.warning("Closing event loop thread with %d open stream(s); aborting them", len(managers))
                for manager in managers:
                    try:
                        manager.abort()
                    except Exception:
                        logger.exception("Error aborting stream while closing event loop thread")
        finally:
            portal: Any = None
            thread: threading.Thread | None = None
            with self._lock:
                portal = self._portal
                thread = self._thread
                self._portal = None
                self._thread = None
                self._loop_thread_id = None
                self._tokens.clear()
                self._managers.clear()
            try:
                if portal is not None:
                    _stop_event_loop_portal(portal, thread, deadline)
            finally:
                self._close_done.set()
        if deadline is not None and time.monotonic() >= deadline:
            logger.warning("event loop thread did not stop within %s s; abandoning it", timeout)

    def __enter__(self) -> "EventLoopThread":
        return self

    def __exit__(self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: object) -> None:
        self.close()

    def __del__(self) -> None:
        """Stop a loop thread nobody uses any more."""
        try:
            if getattr(self, "_closed", True):
                return
            logger.debug("Cleaning up EventLoopThread in destructor")
            if self._is_loop_thread():
                # Never block the loop thread on its own shutdown; hand the
                # stop to a short-lived daemon thread instead.
                threading.Thread(
                    target=_close_event_loop_in_background,
                    args=(self,),
                    name="zebrastream-io-loop-close",
                    daemon=True,
                ).start()
                return
            self.close()
        except Exception:
            logger.debug("Error during EventLoopThread cleanup", exc_info=True)

    def _reset_after_fork(self) -> None:
        """Reset this loop in a fork child without touching the dead parent thread."""
        started = self._portal is not None
        managers = list(self._managers) if started else []
        self._lock = threading.Lock()
        self._close_done = threading.Event()
        if self._closed:
            self._close_done.set()
        if started:
            for manager in managers:
                try:
                    manager._mark_closed_after_fork()
                except Exception:
                    pass
        self._managers = weakref.WeakSet()
        self._tokens = set()
        self._portal = None
        self._thread = None
        self._loop_thread_id = None


class _InFlightCall:
    """One cancellable call in flight on a stream's loop lease."""

    __slots__ = ("scope", "cancelled")

    def __init__(self) -> None:
        self.scope: anyio.CancelScope | None = None
        self.cancelled = False


class _StreamPortal:
    """A stream's lease on an :class:`EventLoopThread`.

    Tracks the stream's own in-flight cancellable calls so closing or aborting
    the stream cancels only its own calls, never another stream's calls on a
    shared loop thread.  The lease is released when the stream closes.
    """

    _loop: EventLoopThread
    _token: object
    _lock: threading.Lock
    _condition: threading.Condition
    _closed: bool
    _in_flight: set[_InFlightCall]

    def __init__(self, loop: EventLoopThread, token: object) -> None:
        self._loop = loop
        self._token = token
        self._lock = threading.Lock()
        self._condition = threading.Condition(self._lock)
        self._closed = False
        self._in_flight = set()

    def _on_loop_thread(self) -> bool:
        return self._loop._is_loop_thread()

    def start_task_soon(self, func: Callable[..., Awaitable[Any]], *args: Any) -> "Future[Any]":
        with self._lock:
            if self._closed:
                raise ValueError("I/O operation on closed file")
        return self._loop._start_task_soon(func, *args)

    @overload
    def call(self, callable: Callable[..., Awaitable[T]], cancellable: bool, *args: Any, **kwargs: Any) -> T: ...

    @overload
    def call(self, callable: Callable[..., T], cancellable: bool, *args: Any, **kwargs: Any) -> T: ...

    def call(self, callable: Callable[..., Any], cancellable: bool, *args: Any, **kwargs: Any) -> Any:
        if cancellable and inspect.iscoroutinefunction(callable):
            return self._call_cancellable(callable, args, kwargs)
        with self._lock:
            if self._closed:
                raise ValueError("I/O operation on closed file")
        return cast(Any, self._loop._call(callable, *args, **kwargs))

    def _call_cancellable(
        self,
        callable: Callable[..., Any],
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> Any:
        record = _InFlightCall()
        with self._condition:
            if self._closed:
                raise ValueError("I/O operation on closed file")
            self._in_flight.add(record)

        async def _run() -> Any:
            with anyio.CancelScope() as scope:
                with self._condition:
                    record.scope = scope
                    if self._closed or record.cancelled:
                        scope.cancel()
                try:
                    return await callable(*args, **kwargs)
                finally:
                    with self._condition:
                        record.scope = None
                        self._in_flight.discard(record)
                        self._condition.notify_all()
            # Normal returns and exceptions leave the block above; reaching here
            # means the scope swallowed its own cancellation (close()/abort()),
            # so report the closed stream instead of returning None.
            raise StreamClosedError(operation=callable.__name__)

        try:
            future = self._loop._start_task_soon(_run)
        except BaseException:
            with self._condition:
                self._in_flight.discard(record)
                self._condition.notify_all()
            raise
        try:
            return cast(Any, future.result())
        except BaseException:
            if not future.cancel():
                logger.debug("Async operation finished before it could be cancelled")
            raise

    def close(self) -> None:
        """Cancel this stream's in-flight calls and release its loop lease.

        Waits for in-flight calls to finish, bounded by the owning loop's close
        deadline while the loop is closing.
        """
        with self._condition:
            if self._closed:
                return
            self._closed = True
            records = list(self._in_flight)
            for record in records:
                record.cancelled = True
            scopes = [record.scope for record in records if record.scope is not None]
        try:
            for scope in scopes:
                self._loop._cancel_call_scope(scope)
            deadline = self._loop._close_deadline
            with self._condition:
                while self._in_flight and (deadline is None or time.monotonic() < deadline):
                    self._condition.wait(_remaining(deadline))
        finally:
            self._loop._release(self._token)

    def _mark_closed_after_fork(self) -> None:
        self._closed = True
        self._in_flight.clear()
        self._lock = threading.Lock()
        self._condition = threading.Condition(self._lock)


_T = TypeVar("_T", AsyncReader, AsyncWriter)

_OfferSink = Callable[[Offer | None], None]

_DecideItem = tuple[Offer, Future[Accept | Reject]]


def _check_sync_decide(decide: object) -> None:
    """Validate a sync ``decide`` callback before any network use."""
    if decide is None:
        return
    if not callable(decide):
        raise TypeError(f"decide must be callable or None, not {type(decide).__name__}")
    if inspect.iscoroutinefunction(decide) or inspect.iscoroutinefunction(getattr(decide, "__call__", None)):
        raise TypeError(
            "decide must be a plain synchronous callable; an async decide is only available in the async API"
        )


class _DecideRaised(Exception):
    """Portal-side stand-in for an exception raised by a sync ``decide``.

    The caller's exception never crosses ``asyncio.wrap_future``: asyncio cannot
    carry ``StopIteration`` (a loop-callback TypeError on 3.10/3.11, so the open
    hangs) and turns ``concurrent.futures.CancelledError`` into a task
    cancellation.  The original is re-raised unchanged on the caller thread.
    """

    def __init__(self, error: Exception) -> None:
        super().__init__()
        self.error = error


class _SyncDecideBridge:
    """Bridge a synchronous ``decide`` to the caller thread.

    The portal-side :meth:`bridge` is an async function called by
    ``_open_staged`` with each :class:`Offer`; it enqueues ``(offer, Future)``
    for the caller thread and awaits ``asyncio.wrap_future(future)``.  The
    caller thread, blocked in :meth:`_AsyncInstanceManager._enter`, runs the
    sync ``decide`` and resolves the future.  A ``None`` sentinel placed on
    the queue by the enter future's done callback wakes the caller when the
    attempt completes.
    """

    def __init__(self, decide: Callable[[Offer], Accept | Reject]) -> None:
        self._decide = decide
        self._queue: queue.Queue[_DecideItem | None] = queue.Queue()

    async def bridge(self, offer: Offer) -> Accept | Reject:
        """Portal side: hand ``offer`` to the caller thread and await the result."""
        future: Future[Accept | Reject] = Future()
        self._queue.put((offer, future))
        return await asyncio.wrap_future(future)

    def _finish(self, enter_future: Future[_T]) -> _T:
        """Return the enter result, re-raising decide's own exception unchanged."""
        error = enter_future.exception()
        if isinstance(error, _DecideRaised):
            raise error.error
        return enter_future.result()

    def wait(self, enter_future: Future[_T]) -> _T:
        """Serve queued offers on the caller thread until ``enter_future`` finishes."""
        enter_future.add_done_callback(lambda _future: self._queue.put(None))
        while True:
            item = self._queue.get()
            if item is None:
                return self._finish(enter_future)
            offer, future = item
            if future.done() or enter_future.done():
                continue
            try:
                decision: Any = self._decide(offer)
            except Exception as exc:
                # Keep the original on this thread; the portal only sees a
                # stand-in (see _DecideRaised).  A BaseException is never put
                # into the Future: it propagates here and _enter withdraws.
                with suppress(InvalidStateError):
                    future.set_exception(_DecideRaised(exc))
                continue
            if inspect.isawaitable(decision):
                if inspect.iscoroutine(decision):
                    decision.close()
                with suppress(InvalidStateError):
                    future.set_exception(
                        TypeError("decide must return Accept or Reject synchronously, not an awaitable")
                    )
                continue
            with suppress(InvalidStateError):
                future.set_result(decision)


class _SyncAbort(Exception):
    """Raised into the staged context manager to exit it with abort semantics."""


class _EventLoopClosedError(Exception):
    """The loop stopped while this stream's clean exit was still in progress."""


class _AsyncInstanceManager(Generic[_T]):
    """Manages async instance lifecycle on a leased event-loop thread.

    Enters the staged ``open_reader`` / ``open_writer`` async context manager
    inside the stream's event-loop thread and keeps it open for the lifetime of
    the sync object; :meth:`close` exits it cleanly (stop), :meth:`abort` exits
    it with an exception in flight (abort).  The manager holds a lease on an
    :class:`EventLoopThread` through a :class:`_StreamPortal`; a private loop
    stops when its last lease is released, while a shared loop keeps running.
    """

    # Instance-level type annotations
    portal: _StreamPortal
    instance: _T | None
    _is_closed: bool
    _offer: Offer | None
    _exit_event: anyio.Event | None
    _exit_exc: BaseException | None
    _task_future: Future[None] | None

    def __init__(
        self,
        opener: Callable[[_OfferSink], AbstractAsyncContextManager[_T]],
        *,
        decide_bridge: _SyncDecideBridge | None = None,
        event_loop: EventLoopThread | None = None,
    ) -> None:
        """
        Initialize async instance manager.

        Args:
            opener: Called with an offer sink; returns the async context manager
                that connects and opens the data phase
            decide_bridge: Optional caller-thread bridge for a sync ``decide``
            event_loop: Shared event-loop thread to lease; ``None`` creates a
                private loop thread that stops when this stream closes.
        """
        logger.debug("Initializing AsyncInstanceManager")

        self._is_closed = False
        self.instance = None
        self._offer = None
        self._exit_event = None
        self._exit_exc = None
        self._task_future = None

        loop = event_loop if event_loop is not None else _create_private_event_loop()
        try:
            token = loop._lease(self)
        except BaseException:
            self._is_closed = True
            raise
        self.portal = _StreamPortal(loop, token)

        try:
            # If this succeeds, object is guaranteed to be fully initialized
            self.instance = self._enter(opener(self._set_offer), decide_bridge)
        except BaseException as exc:
            closed_from_loop = self._is_closed
            if isinstance(exc, KeyboardInterrupt):
                # An explicit Ctrl-C is an application cancel: withdraw a pending
                # offer with a reject before cleanup (_enter has cancelled the task).
                logger.debug("Initialization interrupted")
            else:
                # Clean up on any failure, including SystemExit.  A failing cleanup
                # must not mask the original error.
                logger.debug("Initialization failed, cleaning up")
            self._finish_failed_init()
            if closed_from_loop:
                raise RuntimeError("event loop thread is closed") from exc
            raise

    def _set_offer(self, offer: Offer | None) -> None:
        """Offer sink: remember the offer currently awaiting a decision."""
        self._offer = offer

    async def _run(self, async_cm: AbstractAsyncContextManager[_T], enter_future: Future[_T]) -> None:
        """Task body: enter the CM, park until released, then exit it (same task)."""
        event = anyio.Event()
        self._exit_event = event
        try:
            value = await async_cm.__aenter__()
        except BaseException as exc:
            enter_future.set_exception(exc)
            if not isinstance(exc, Exception):
                raise
            return
        enter_future.set_result(value)
        try:
            await event.wait()
        except BaseException as exc:
            # Cancelled while parked (loop shutdown, interrupt): leave the CM
            # with the exception so it aborts instead of finishing cleanly.
            await async_cm.__aexit__(type(exc), exc, exc.__traceback__)
            raise
        await async_cm.__aexit__(*self._exit_info())

    def _exit_info(self) -> tuple[type[BaseException] | None, BaseException | None, Any]:
        exc = self._exit_exc
        if exc is None:
            return None, None, None
        return type(exc), exc, exc.__traceback__

    def _enter(
        self,
        async_cm: AbstractAsyncContextManager[_T],
        decide_bridge: _SyncDecideBridge | None = None,
    ) -> _T:
        """Enter ``async_cm`` in a portal task; cancel the task if interrupted."""
        enter_future: Future[_T] = Future()
        task_future = self.portal.start_task_soon(self._run, async_cm, enter_future)
        self._task_future = task_future
        try:
            if decide_bridge is not None:
                return decide_bridge.wait(enter_future)
            return enter_future.result()
        except BaseException as exc:
            try:
                if not isinstance(exc, Exception):
                    offer = self._offer
                    if offer is not None:
                        try:
                            self.portal.call(callable=offer.withdraw, cancellable=False)
                        except Exception:
                            logger.debug("Withdrawal after interrupt failed", exc_info=True)
            finally:
                # Always cancel the parked task, even if a second interrupt
                # arrives while the withdrawal runs.
                if not task_future.cancel():
                    logger.debug("Async operation finished before it could be cancelled")
            raise

    def _mark_closed_after_fork(self) -> None:
        """Mark this stream closed in a fork child without any network calls."""
        self._is_closed = True
        self.instance = None
        self._offer = None
        self._exit_event = None
        self._exit_exc = None
        self._task_future = None
        portal = getattr(self, "portal", None)
        if isinstance(portal, _StreamPortal):
            portal._mark_closed_after_fork()

    def _finish_failed_init(self) -> None:
        self._is_closed = True
        try:
            self.portal.close()
        except Exception:
            logger.debug("Cleanup after failed initialization raised", exc_info=True)

    def _require_instance(self) -> _T:
        """Return the live async instance or raise the closed-file ValueError."""
        if self.instance is None:
            raise ValueError("I/O operation on closed file")
        return self.instance

    def _exit(self, exc: BaseException | None) -> None:
        """Release the parked task so it exits the CM, and wait for it."""
        task_future = self._task_future
        event = self._exit_event
        self._exit_exc = exc
        self._task_future = None
        self._exit_event = None
        if task_future is None or event is None:
            return
        try:
            self.portal.call(callable=event.set, cancellable=False)
            task_future.result()
        except _FutureCancelledError as cancelled:
            if isinstance(self.portal, _StreamPortal) and self.portal._loop.closed:
                raise _EventLoopClosedError("event loop thread closed") from cancelled
            raise
        except RuntimeError as runtime:
            if isinstance(self.portal, _StreamPortal) and self.portal._loop.closed:
                raise _EventLoopClosedError("event loop thread closed") from runtime
            raise

    def _withdraw_pending_offer(self) -> None:
        """Withdraw a held Connect offer when shutting down before the CM was entered."""
        offer = self._offer
        if offer is None:
            return
        self._offer = None
        try:
            self.portal.call(callable=offer.withdraw, cancellable=False)
        except Exception:
            logger.debug("Withdrawal while closing an unopened stream failed", exc_info=True)

    def _shutdown(self, exc: BaseException | None, debug_message: str) -> None:
        if self._is_closed:
            return

        logger.debug(debug_message)
        self._is_closed = True

        try:
            # Exit the staged CM if it was entered.
            if self.instance is not None:
                try:
                    self._exit(exc)
                finally:
                    self.instance = None
            else:
                self._withdraw_pending_offer()
        finally:
            # Close the portal — must always run, even if exiting the CM
            # raised, otherwise the background event loop thread never
            # terminates.
            try:
                self.portal.close()
            except Exception:
                label = "cleanup" if exc is None else "abort cleanup"
                logger.exception(f"Error closing portal during {label}")

    def close(self) -> None:
        """
        Close the manager and release resources (idempotent).

        This method is safe to call multiple times.
        """
        self._shutdown(None, "Closing AsyncInstanceManager")

    def abort(self) -> None:
        """
        Abort the managed writer/reader without sending EOF (idempotent).

        Exits the staged context manager with an exception in flight, so the
        instance runs its abort path (upload task cancelled in-flight).
        """
        self._shutdown(_SyncAbort(), "Aborting AsyncInstanceManager")

    def __del__(self) -> None:
        """Clean up async instance when object is destroyed."""
        try:
            logger.debug("Cleaning up AsyncInstanceManager in destructor")
            self.close()
        except Exception:
            logger.exception("Error during AsyncInstanceManager cleanup")


@atexit.register
def _cleanup_event_loop_threads() -> None:
    """Close every remaining event-loop thread at interpreter exit."""
    while True:
        with _EVENT_LOOP_INSTANCES_LOCK:
            instances = list(_EVENT_LOOP_INSTANCES)
            _EVENT_LOOP_INSTANCES.clear()
        if not instances:
            return
        for instance in instances:
            try:
                logger.debug("Emergency cleanup of EventLoopThread")
                # Explicitly call close() for cleanup (idempotent)
                instance.close()
            except Exception:
                logger.exception("Error cleaning up event loop thread during shutdown")


def _before_fork() -> None:
    _EVENT_LOOP_INSTANCES_LOCK.acquire()


def _after_fork_parent() -> None:
    _EVENT_LOOP_INSTANCES_LOCK.release()


def _after_fork_child() -> None:
    global _EVENT_LOOP_INSTANCES_LOCK
    _EVENT_LOOP_INSTANCES_LOCK = threading.Lock()
    for instance in list(_EVENT_LOOP_INSTANCES):
        try:
            instance._reset_after_fork()
        except Exception:
            pass


if hasattr(os, "register_at_fork"):
    os.register_at_fork(
        before=_before_fork,
        after_in_parent=_after_fork_parent,
        after_in_child=_after_fork_child,
    )


class _SupportsRead(Protocol):
    def read(self, size: int = ..., /) -> bytes: ...


@contextmanager
def seekable_from_stream(stream: _SupportsRead, chunk_size: int = 1024 * 1024) -> Generator[IO[bytes], None, None]:
    """
    Create a seekable file-like object from a sequential stream by buffering to disk.

    This is a context manager that buffers the entire stream into a temporary file,
    enabling random access for libraries like pandas, PyArrow, and ZIP readers.
    `open_cached()` is the usual entry point; use this directly only for an existing stream.

    Args:
        stream: Sequential binary stream to buffer
        chunk_size: Size of chunks to read at a time (default: 1MB)

    Yields:
        BinaryIO: Seekable file object backed by temporary file

    Example::

        with seekable_from_stream(my_reader) as seekable_file:
            df = pd.read_parquet(seekable_file)
        # Temporary file is automatically cleaned up here

    Note:
        - Must be used as a context manager (with statement)
        - Buffers the entire stream to disk before yielding
        - Temporary file is automatically cleaned up on context exit
    """
    tmp = tempfile.NamedTemporaryFile(delete=False, suffix=".dat", mode="w+b")
    tmp_name = tmp.name
    try:
        logger.debug(f"Buffering stream to temporary file: {tmp_name}")
        while chunk := stream.read(chunk_size):
            tmp.write(chunk)
        tmp.flush()
        tmp.seek(0)
        logger.debug(f"Stream buffered successfully ({tmp.tell()} bytes)")
        yield tmp
    finally:
        tmp.close()
        try:
            os.unlink(tmp_name)
            logger.debug(f"Temporary file cleaned up: {tmp_name}")
        except OSError:
            logger.warning(f"Failed to clean up temporary file: {tmp_name}")


@overload
def open(
    mode: Literal["rb"],
    encoding: str = "utf-8",
    *,
    params: Mapping[str, str] | None = None,
    decide: Callable[[Offer], Accept | Reject] | None = None,
    auto_confirm: bool = False,
    event_loop: EventLoopThread | None = None,
    **kwargs: Any,
) -> "Reader": ...
@overload
def open(
    mode: Literal["wb"],
    encoding: str = "utf-8",
    *,
    params: Mapping[str, str] | None = None,
    decide: Callable[[Offer], Accept | Reject] | None = None,
    auto_confirm: bool = False,
    event_loop: EventLoopThread | None = None,
    **kwargs: Any,
) -> "Writer": ...
@overload
def open(
    mode: Literal["r", "rt", "w", "wt"],
    encoding: str = "utf-8",
    *,
    params: Mapping[str, str] | None = None,
    decide: Callable[[Offer], Accept | Reject] | None = None,
    auto_confirm: bool = False,
    event_loop: EventLoopThread | None = None,
    **kwargs: Any,
) -> io.TextIOWrapper: ...
@overload
def open(
    mode: str,
    encoding: str = "utf-8",
    *,
    params: Mapping[str, str] | None = None,
    decide: Callable[[Offer], Accept | Reject] | None = None,
    auto_confirm: bool = False,
    event_loop: EventLoopThread | None = None,
    **kwargs: Any,
) -> IO[Any]: ...
def open(
    mode: str,
    encoding: str = "utf-8",
    *,
    params: Mapping[str, str] | None = None,
    decide: Callable[[Offer], Accept | Reject] | None = None,
    auto_confirm: bool = False,
    event_loop: EventLoopThread | None = None,
    **kwargs: Any,
) -> Any:
    """
    Open a ZebraStream stream path for reading or writing.

    Args:
        mode (str): Mode to open the stream. 'r'/'rt'/'rb' for reading, 'w'/'wt'/'wb' for writing.
        encoding (str): Text encoding. Only used for text modes. Default: 'utf-8'.
        params (Mapping[str, str] | None): Optional parameter map sent with each Connect wait.
        decide (Callable[[Offer], Accept | Reject] | None): Synchronous decision callback
            run on the calling thread. Return ``Accept(...)`` to accept (optionally with a
            ``reply`` map) or ``Reject(...)`` to reject (optionally with ``message``,
            ``retry_after`` and a ``reply`` map) and wait for the next peer. A
            coroutine function or an awaitable result raises ``TypeError``; an exception
            rejects the offer with ``UNDECIDED_REJECT_MESSAGE`` and propagates unchanged.
        auto_confirm (bool): If True (default False), let the server skip the
            decision round trip. Requires ``decide is None``; a non-bool value
            raises ``TypeError`` and ``auto_confirm=True`` with ``decide`` raises
            ``ValueError`` before any network use.
        event_loop (EventLoopThread | None): Optional shared event-loop thread
            (:class:`EventLoopThread`) to run this stream on. ``None`` (default)
            gives the stream a private loop thread that stops when the stream
            closes. A closed ``EventLoopThread`` raises ``RuntimeError`` before
            any network use.
        **kwargs (Any): Stream configuration passed to Reader or Writer. These may include:

            - stream_path (str, required): The ZebraStream path (e.g., '/my-stream')
            - access_token (str): Access token for authentication
            - content_type (str): Content type for the stream
            - connect_timeout (int): Deadline in seconds for waiting for a peer, including wait
              reconnects. A held decision can take about the decision window plus server grace
              (about 35 s by default); connect_timeout does not cancel it
            - keepalive_interval (int): Connect heartbeat interval in seconds (default: 30);
              None or 0 disables heartbeats and automatic dead-connection detection
            - write_buffer_size (int): Optional write buffer size in bytes (default: 64 KiB). Only for write modes.
            - transfer_buffer_multiplier (int): Transfer buffer size multiplier (default: 10). Only for write modes.
            - auto_flush_delay (int): Automatic flush delay in seconds (default: None, disabled). Only for write modes.
              Set to 0 for instant flush on every write, 1+ for timer-based flushing. When enabled with a value >= 1,
              buffered data is flushed at most N seconds after first write.
            - connect_api_url (str): ZebraStream Connect API URL
              (defaults to public cloud service)

    Returns:
        File-like object for the stream.

        - Text modes ('r', 'rt', 'w', 'wt'): Returns TextIOWrapper
        - Binary modes ('rb', 'wb'): Returns Reader or Writer

    Examples:
        Sequential text read::

            with open(mode='r', stream_path='/logs') as f:
                for line in f:
                    print(line)

        Real-time log streaming with timer-based auto-flush::

            with open(mode='w', stream_path='/logs', auto_flush_delay=5) as f:
                for log_line in generate_logs():
                    f.write(log_line)  # Auto-flushed within 5 seconds

        Instant flush for low-latency (alerts, metrics)::

            with open(mode='w', stream_path='/alerts', auto_flush_delay=0) as f:
                f.write('CRITICAL: system down\\n')  # Flushed immediately

        Binary write with manual flush::

            with open(mode='wb', stream_path='/data') as f:
                f.write(b'urgent data')
                f.flush()  # Send immediately

    Note:
        - Data may be buffered internally. Call flush() for immediate transmission.
        - All I/O operations block until complete.
        - For random access (pandas, PyArrow, ZIP), use `open_cached()`.
        - Reader and Writer expose ``peer_params`` and ``peer_reply`` (copies of the
          accepted peer's untrusted maps, readable after close).  For text modes the
          binary object is the wrapper's ``buffer``, so use ``f.buffer.peer_params``
          and ``f.buffer.peer_reply``.

    Raises:
        ValueError: If mode is not supported, or ``auto_confirm=True`` is
            combined with ``decide``.
        TypeError: If ``auto_confirm`` is not a ``bool``, ``decide`` is a
            coroutine function, returns an awaitable or a value other than
            ``Accept``/``Reject``, ``event_loop`` is not an ``EventLoopThread``,
            or an option is unknown.
        RuntimeError: If ``event_loop`` is closed, or a stream method is called
            from the event-loop thread itself.
        PermissionError: If authentication or authorization fails (HTTP 401/403).
        TimeoutError: If connection times out, or the counterpart never arrives at
            the data endpoint.
        ConnectionRefusedError: If the peer rejects the match.
        ConnectionAbortedError: If the peer vetoes the data transfer.
        ConnectionError: If the connection fails after retries.
        BrokenPipeError: If the peer disconnects mid-upload (phase "upload").
        ConnectionResetError: If the peer disconnects mid-download (phase "download").
        OSError: For any other SDK failure.
    """
    logger.debug(f"Opening ZebraStream in mode '{mode}'")

    # Reader()/Writer() map SDK failures to OSError subclasses themselves
    # (with ``__cause__`` set), so no second mapping is needed here.
    if mode not in ("r", "rt", "rb", "w", "wt", "wb"):
        logger.error(f"Unsupported mode: {mode!r}")
        raise ValueError(f"Unsupported mode: {mode!r}. Supported: 'r', 'rt', 'rb', 'w', 'wt', 'wb'.")
    stream: Reader | Writer = (Reader if mode[0] == "r" else Writer)(
        params=params, decide=decide, auto_confirm=auto_confirm, event_loop=event_loop, **kwargs
    )
    if mode.endswith("b"):
        return stream
    wrapper = io.TextIOWrapper(stream, encoding=encoding)
    wrapper.mode = mode[0]  # type: ignore[misc]  # TextIOWrapper doesn't officially support mode assignment
    return wrapper


@contextmanager
def open_cached(
    mode: str = "rb",
    *,
    encoding: str = "utf-8",
    chunk_size: int = 1024 * 1024,
    params: Mapping[str, str] | None = None,
    decide: Callable[[Offer], Accept | Reject] | None = None,
    auto_confirm: bool = False,
    event_loop: EventLoopThread | None = None,
    **kwargs: Any,
) -> Iterator[IO[Any]]:
    """
    Open a ZebraStream stream path for reading with random access (seek/tell).

    The whole stream is downloaded to a local temporary file BEFORE this context
    manager yields, so entering the ``with`` block blocks until the download is
    complete. The yielded object supports ``seek()`` and ``tell()``, which is
    required by pandas.read_parquet(), PyArrow, ZIP readers, etc. The temporary
    file is removed when the ``with`` block exits (also on exceptions).

    This can only be used as a ``with`` statement.

    Args:
        mode (str): 'rb' (default) for binary, 'r'/'rt' for text. Write modes are not supported.
        encoding (str): Text encoding. Only used for text modes. Default: 'utf-8'.
        chunk_size (int): Size of chunks used when buffering to disk (default: 1 MiB).
        params (Mapping[str, str] | None): Optional parameter map sent with each Connect wait.
        decide (Callable[[Offer], Accept | Reject] | None): Synchronous decision callback
            run on the calling thread (see `open()`).
        auto_confirm (bool): If True (default False), let the server skip the
            decision round trip; see `open()`. Requires ``decide is None``.
        event_loop (EventLoopThread | None): Optional shared event-loop thread to
            run the reader on; see `open()`. ``None`` (default) uses a private loop
            thread that stops when the reader closes.
        **kwargs (Any): Stream configuration passed to Reader (see `open()`), e.g.
            stream_path, access_token, connect_timeout.

    Yields:
        A seekable file object (binary for 'rb', TextIOWrapper for 'r'/'rt') backed
        by a temporary file.

    Example::

        with open_cached("rb", stream_path="/data.parquet") as f:
            df = pd.read_parquet(f)

    Note:
        - Loads the entire stream into a temporary file; mind disk space.
        - REQUIRES a 'with' statement.

    Raises:
        ValueError: If mode is not 'rb', 'r' or 'rt', or ``auto_confirm=True``
            is combined with ``decide``.
        TypeError: As in `open()`.
        OSError: For any SDK failure, mapped as in `open()`.
    """
    if mode not in ("rb", "r", "rt"):
        logger.error(f"Unsupported mode for open_cached: {mode!r}")
        raise ValueError(f"Unsupported mode for open_cached: {mode!r}. Supported: 'rb', 'r', 'rt'.")
    with Reader(params=params, decide=decide, auto_confirm=auto_confirm, event_loop=event_loop, **kwargs) as reader:
        with seekable_from_stream(reader, chunk_size) as tmp:
            if mode == "rb":
                yield tmp
            else:
                yield io.TextIOWrapper(tmp, encoding=encoding)


class _StreamBase(io.BufferedIOBase):
    """Shared file-like behaviour for the synchronous :class:`Reader` and :class:`Writer`."""

    _MODE: str
    _KIND: str
    _CLOSE_IGNORED: tuple[type[Exception], ...]

    # Instance-level type annotations
    _async_manager: _AsyncInstanceManager[Any] | None
    _peer_params: dict[str, str]
    _peer_reply: dict[str, str]

    def __init__(
        self,
        *,
        params: Mapping[str, str] | None = None,
        decide: Callable[[Offer], Accept | Reject] | None = None,
        auto_confirm: bool = False,
        event_loop: EventLoopThread | None = None,
        **kwargs: Any,
    ) -> None:
        """
        Initialize a synchronous reader or writer for ZebraStream.

        Args:
            params: Optional parameter map sent with each Connect wait.
            decide: Synchronous decision callback run on the calling thread
                (``Offer -> Accept | Reject``).  Must not be a coroutine function.
            auto_confirm: If True (default False), let the server skip the
                decision round trip (requires ``decide is None``).
            event_loop: Optional shared event-loop thread (:class:`EventLoopThread`)
                to run this stream on.  ``None`` (default) gives the stream a
                private loop thread that stops when the stream closes.  A closed
                ``EventLoopThread`` raises ``RuntimeError`` before any network use.
            **kwargs: Options passed to the underlying async stream. These may include:

                - ``stream_path`` (str, required): The ZebraStream path (e.g. ``"/my-stream"``).
                - ``access_token`` (str): Access token for authentication.
                - ``connect_api_url`` (str): ZebraStream Connect API URL (defaults to the public cloud service).
                - ``connect_timeout`` (int): Deadline in seconds for waiting for a peer, including wait
                  reconnects. A held decision can take about the decision window plus server grace
                  (about 35 s by default); connect_timeout does not cancel it.
                - ``keepalive_interval`` (int): Connect heartbeat interval in seconds (default: 30);
                  None or 0 disables heartbeats and automatic dead-connection detection.
                - ``passphrase`` (str): Passphrase for age-encrypted streams.
                - ``content_type`` (str): Content type for the stream (accepted for compatibility and
                  ignored by ``Reader``).
                - ``block_size`` (int): Reader only; read block size in bytes (default: 4096).
                - ``write_buffer_size`` (int): Writer only; write buffer size in bytes (default: 64 KiB).
                - ``transfer_buffer_multiplier`` (int): Writer only; transfer buffer size multiplier (default: 10).
                - ``auto_flush_delay`` (int): Writer only; automatic flush delay in seconds (default: None,
                  disabled). Set to 0 for instant flush on every write, 1+ for timer-based flushing.
                - ``encryption_mode`` (str): Writer only; ``"age-rt"`` or ``"age"``.
        """
        if event_loop is not None and not isinstance(event_loop, EventLoopThread):
            raise TypeError(f"event_loop must be an EventLoopThread or None, not {type(event_loop).__name__}")
        _check_sync_decide(decide)
        super().__init__()
        kwargs = self._prepare_kwargs(kwargs)
        bridge = None if decide is None else _SyncDecideBridge(decide)
        try:
            self._async_manager = _AsyncInstanceManager(
                lambda sink: self._open_async(
                    **kwargs,
                    params=params,
                    decide=None if bridge is None else bridge.bridge,
                    auto_confirm=auto_confirm,
                    _offer_sink=sink,
                ),
                decide_bridge=bridge,
                event_loop=event_loop,
            )
        except _MAPPED_ERRORS as e:
            raise _to_oserror("open failed", e) from e
        instance = self._async_manager.instance
        assert instance is not None
        self._peer_params = dict(instance.peer_params)
        self._peer_reply = dict(instance.peer_reply)

    def _prepare_kwargs(self, kwargs: dict[str, Any]) -> dict[str, Any]:
        return kwargs

    def _open_async(self, **kwargs: Any) -> AbstractAsyncContextManager[Any]:
        raise NotImplementedError

    def _require_manager(self) -> _AsyncInstanceManager[Any]:
        if self._async_manager is None:
            raise ValueError("I/O operation on closed file")
        return self._async_manager

    def _check_not_loop_thread(self, manager: _AsyncInstanceManager[Any]) -> None:
        portal = manager.portal
        if isinstance(portal, _StreamPortal) and portal._on_loop_thread():
            raise RuntimeError("cannot perform a blocking stream operation from the event loop thread")

    def _call(self, method_name: str, prefix: str, **kwargs: Any) -> Any:
        manager = self._require_manager()
        method = getattr(manager._require_instance(), method_name)
        try:
            return manager.portal.call(callable=method, cancellable=True, **kwargs)
        except StreamClosedError as e:
            raise ValueError("I/O operation on closed file") from e
        except _MAPPED_ERRORS as e:
            raise _to_oserror(prefix, e) from e

    def close(self) -> None:
        """
        Close the stream and release all resources.

        Note: This method is more lenient than other methods.
        State errors (already closed) are ignored. Only serious errors
        (transfer failures, connection issues) may propagate as OSError.
        Peer errors keep raising on a writer because the upload finishes in
        close(); a reader ignores them because read() already surfaced them.

        Raises:
            OSError: If cleanup encounters serious errors, as a more specific
                stdlib subclass where one applies (see the module mapping):
                PermissionError, TimeoutError, ConnectionRefusedError or
                ConnectionError.  A writer can also raise BrokenPipeError or
                ConnectionResetError, because its upload finishes in close();
                a reader ignores peer errors because read() already surfaced them.
        """
        if self._async_manager is not None:
            self._check_not_loop_thread(self._async_manager)
            try:
                self._async_manager.close()
            except self._CLOSE_IGNORED:
                # Already surfaced from read(); raising here could mask an
                # exception being handled in a ``with`` block.
                pass
            except _MAPPED_ERRORS as e:
                # Serious errors during cleanup should propagate.
                # Log at DEBUG only — the raised OSError carries the message to the caller,
                # so logging at ERROR here would duplicate whatever the caller logs.
                logger.debug(f"Error during close: {e.message}")
                raise _to_oserror("close failed", e) from e
            except StreamClosedError:
                # State errors during cleanup are logged but not raised;
                # these are expected in various shutdown scenarios.
                pass
            except _EventLoopClosedError as e:
                raise OSError(f"close failed: {e}") from e
            except Exception as e:
                # Unexpected errors are logged but not raised to ensure cleanup completes
                logger.warning(f"Unexpected error during close: {e}")
            finally:
                self._async_manager = None

    def _abort(self) -> None:
        """
        Abort the stream without sending EOF.

        Called by :meth:`__exit__` when an exception is propagating.
        """
        if self._async_manager is not None:
            self._check_not_loop_thread(self._async_manager)
            try:
                self._async_manager.abort()
            except Exception:
                logger.warning(f"Error during {self._KIND} abort", exc_info=True)
            finally:
                self._async_manager = None

    def __exit__(self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: object) -> None:
        """
        Exit the context manager.

        Calls :meth:`_abort` if an exception is propagating so the transfer is
        aborted instead of completing cleanly.  Otherwise calls :meth:`close`.
        """
        if exc_type is not None:
            self._abort()
        else:
            self.close()

    @property
    def closed(self) -> bool:
        """Return True if the stream is closed."""
        return self._async_manager is None or self._async_manager._is_closed

    @property
    def mode(self) -> str:
        """File open mode (file-like compatibility).

        Reports underlying access mode ('rb', 'wb', etc.).
        Used by TextIOWrapper delegation and introspection code.
        Matches io.FileIO/BufferedReader semantics.
        """
        return self._MODE

    @property
    def name(self) -> str:
        """Return the stream path identifier.

        Synthetic name for virtual streams ('<virtual>', etc.).
        Used by repr() and TextIOWrapper delegation.
        Matches standard file object behavior.
        """
        if self._async_manager is None or self._async_manager.instance is None:
            return f"<zebrastream-closed-{self._KIND}>"
        return cast(str, self._async_manager.instance.stream_path)

    @property
    def peer_params(self) -> dict[str, str]:
        """The accepted peer's raw, untrusted wait ``params`` (a snapshot)."""
        return dict(self._peer_params)

    @property
    def peer_reply(self) -> dict[str, str]:
        """The accepted peer's raw, untrusted accept ``reply`` (a snapshot)."""
        return dict(self._peer_reply)


class Writer(_StreamBase):
    """
    Synchronous writer for ZebraStream data streams.

    Provides a file-like interface for writing to ZebraStream endpoints. Data may be
    buffered internally for efficiency. Use flush() for immediate transmission, or
    configure auto_flush_delay for automatic flushing (0=instant, 1+=timer-based).

    Examples:
        Basic usage with manual flush::

            writer = Writer(stream_path='/data', access_token='token')
            writer.write(b'data')
            writer.flush()  # Send immediately
            writer.close()

        Instant flush for low-latency::

            writer = Writer(stream_path='/alerts', access_token='token', auto_flush_delay=0)
            writer.write(b'CRITICAL\\n')  # Flushed immediately on every write

        Real-time log streaming with timer-based auto-flush::

            writer = Writer(stream_path='/logs', access_token='token', auto_flush_delay=5)
            for log_line in logs:
                writer.write(log_line.encode())  # Auto-flushed within 5 seconds
            writer.close()

    The accepted peer's untrusted maps are available as :attr:`peer_params` and
    :attr:`peer_reply` (snapshots readable after close).  In text mode
    (``open("w")``) the binary writer is the wrapper's ``buffer``, so use
    ``f.buffer.peer_params`` and ``f.buffer.peer_reply``.
    """

    _MODE = "wb"
    _KIND = "writer"
    _CLOSE_IGNORED: tuple[type[Exception], ...] = ()

    def _open_async(self, **kwargs: Any) -> AbstractAsyncContextManager[AsyncWriter]:
        return open_writer(**kwargs)

    def write(self, data: "Buffer") -> int:
        """
        Write bytes. Data may be buffered - use flush() for immediate transmission.

        Raises:
            TypeError: If data is not bytes-like.
            ValueError: If file is closed.
            OSError: If stream not started or generic I/O failure.
            PermissionError: If authentication or authorization fails.
            TimeoutError: If the write times out, or the counterpart never arrives.
            ConnectionRefusedError: If the peer rejects the match.
            ConnectionError: If the connection fails after retries.
            BrokenPipeError: If the peer disconnects during upload.
        """
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError(f"a bytes-like object is required, not '{type(data).__name__}'")

        # Ensure bytes for the async layer
        raw = data if isinstance(data, bytes) else bytes(memoryview(data))

        self._require_manager()

        logger.debug(f"Writing {len(data)} bytes")
        try:
            self._call("write", "write failed", data=raw)
        except NotStartedError as e:
            raise OSError("write failed: stream not started") from e

        return len(data)

    def readable(self) -> bool:
        """Return whether the stream supports reading.

        Returns:
            bool: Always False for Writer instances (write-only).
        """
        return False  # General capability - never changes

    def writable(self) -> bool:
        """Return whether the stream supports writing.

        Returns:
            bool: Always True for Writer instances.
        """
        return True  # General capability - never changes

    def flush(self) -> None:
        """
        Flush buffered data for immediate transmission.

        Raises:
            ValueError: If file is closed.
            OSError: If background upload has failed.
            PermissionError: If authentication or authorization fails.
            TimeoutError: If the upload times out, or the counterpart never arrives.
            ConnectionRefusedError: If the peer rejects the match.
            ConnectionError: If the connection fails after retries.
            BrokenPipeError: If the peer disconnects during upload.
        """
        self._call("flush", "flush failed", wait_upload=True)


class Reader(_StreamBase):
    """Synchronous reader for ZebraStream data streams.

    The accepted peer's untrusted maps are available as :attr:`peer_params` and
    :attr:`peer_reply` (snapshots readable after close).  In text mode
    (``open("r")``) the binary reader is the wrapper's ``buffer``, so use
    ``f.buffer.peer_params`` and ``f.buffer.peer_reply``.
    """

    _MODE = "rb"
    _KIND = "reader"
    _CLOSE_IGNORED = (PeerDisconnectedError, PeerNotArrivedError)

    def _prepare_kwargs(self, kwargs: dict[str, Any]) -> dict[str, Any]:
        kwargs.pop("content_type", None)  # accepted for compatibility; irrelevant to a reader
        return kwargs

    def _open_async(self, **kwargs: Any) -> AbstractAsyncContextManager[AsyncReader]:
        return open_reader(**kwargs)

    def read(self, size: int | None = -1) -> bytes:
        """
        Read bytes from the ZebraStream data stream.

        Raises:
            ValueError: If file is closed.
            OSError: If stream not started or generic I/O failure.
            PermissionError: If authentication or authorization fails.
            TimeoutError: If the read times out, or the counterpart never arrives.
            ConnectionRefusedError: If the peer rejects the match.
            ConnectionError: If the connection fails after retries.
            ConnectionResetError: If the peer disconnects during download.
        """
        self._require_manager()
        if size == 0:
            return b""

        if size is None or size < 0:
            logger.debug("Reading all bytes")
            return cast(bytes, self._call("read_all", "read failed"))
        logger.debug(f"Reading up to {size} bytes")
        return cast(bytes, self._call("read_variable_block", "read failed", n=size))

    def readable(self) -> bool:
        """Return whether the stream supports reading.

        Returns:
            bool: Always True for Reader instances.
        """
        return True  # General capability - never changes

    def writable(self) -> bool:
        """Return whether the stream supports writing.

        Returns:
            bool: Always False for Reader instances (read-only).
        """
        return False  # General capability - never changes

    def read1(self, size: int = -1) -> bytes:
        """Read up to size bytes with at most one underlying read operation.

        Unlike read(), this method performs at most one call to the underlying
        stream and may return fewer bytes than requested. This is useful for:
        - Reducing latency when partial data is acceptable
        - Performance optimization by avoiding small read loops
        - Implementing custom buffering strategies

        Note: This operation will block waiting for data from the network.
        Use read() with size parameter for guaranteed byte counts.

        Args:
            size: Maximum number of bytes to read. If negative, reads one
                  chunk of DEFAULT_BUFFER_SIZE (typically 8192 bytes).

        Returns:
            bytes: Data read from a single network operation (may be less than requested,
                   empty if stream ended).

        Raises:
            ValueError: If file is closed.
            OSError: If stream not started or generic I/O failure.
            PermissionError: If authentication or authorization fails.
            TimeoutError: If the read times out, or the counterpart never arrives.
            ConnectionRefusedError: If the peer rejects the match.
            ConnectionError: If the connection fails after retries.
            ConnectionResetError: If the peer disconnects during download.
        """
        self._require_manager()
        if size == 0:
            return b""
        if size < 0:
            size = io.DEFAULT_BUFFER_SIZE
        return cast(bytes, self._call("read_variable_block", "read failed", n=size))

    def flush(self) -> None:
        """Flush write buffers (no-op for readers).

        This method exists for file-like API compatibility but has no
        effect on read-only streams. Safe to call.
        """
        pass  # No-op for readers
