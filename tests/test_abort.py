# SPDX-License-Identifier: MIT
from __future__ import annotations

"""
Tests for abort-on-error behaviour in AsyncWriter / Writer.

Unit tests run without network access.
Integration tests require the real relay and the environment variables
documented in ``tests/integration_config.py``; select them via:

    pytest -m integration
"""

import asyncio
import logging
import threading
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from tests import integration_config
from tests._staged_helpers import make_writer as _make_writer

# ---------------------------------------------------------------------------
# Unit tests — AsyncWriter.abort()
# ---------------------------------------------------------------------------


class TestAsyncWriterAbort:
    """Unit tests for AsyncWriter.abort() — no network required."""

    def test_abort_without_task_marks_closed(self):
        """abort() on a never-started writer sets _closed without error."""
        writer = _make_writer()
        assert not writer._closed

        asyncio.run(writer.abort())

        assert writer._closed
        assert not writer.is_started

    def test_abort_is_idempotent(self):
        """Calling abort() twice must not raise."""
        writer = _make_writer()

        async def _run():
            await writer.abort()
            await writer.abort()  # second call must be a no-op

        asyncio.run(_run())
        assert writer._closed

    def test_abort_cancels_running_upload_task(self):
        """abort() cancels an in-progress upload task."""
        writer = _make_writer()

        # Plant a never-finishing coroutine as the upload task
        async def _never_finishes():
            await asyncio.sleep(9999)

        async def _run():
            writer._upload_task = asyncio.create_task(_never_finishes())
            writer.is_started = True
            await writer.abort()

        asyncio.run(_run())

        assert writer._closed
        assert not writer.is_started


# ---------------------------------------------------------------------------
# Unit tests — AsyncWriter.__aexit__
# ---------------------------------------------------------------------------


class TestAsyncWriterAexit:
    """Unit tests for the __aexit__ routing logic — no network required."""

    def test_aexit_calls_stop_on_clean_exit(self):
        """__aexit__ must call stop(), not abort(), when no exception is in flight."""
        writer = _make_writer()
        writer.stop = AsyncMock()
        writer.abort = AsyncMock()

        asyncio.run(writer.__aexit__(None, None, None))

        writer.stop.assert_called_once()
        writer.abort.assert_not_called()

    def test_aexit_calls_abort_when_exception_propagating(self):
        """__aexit__ must call abort(), not stop(), when an exception is in flight."""
        writer = _make_writer()
        writer.abort = AsyncMock()
        writer.stop = AsyncMock()

        exc = RuntimeError("simulated producer crash")
        asyncio.run(writer.__aexit__(RuntimeError, exc, None))

        writer.abort.assert_called_once()
        writer.stop.assert_not_called()

    @pytest.mark.parametrize("exc_type", [KeyboardInterrupt, SystemExit, ValueError])
    def test_aexit_abort_for_various_exception_types(self, exc_type):
        """abort() is called regardless of the exception class."""
        writer = _make_writer()
        writer.abort = AsyncMock()
        writer.stop = AsyncMock()

        asyncio.run(writer.__aexit__(exc_type, exc_type(), None))

        writer.abort.assert_called_once()
        writer.stop.assert_not_called()


# ---------------------------------------------------------------------------
# Unit tests — Writer.__exit__
# ---------------------------------------------------------------------------


class TestWriterExit:
    """Unit tests for the sync Writer.__exit__ routing — no network required."""

    def _make_closed_writer(self):
        """Return a Writer whose _async_manager is already None (closed)."""
        from zebrastream.io.file import Writer

        w = Writer.__new__(Writer)
        # Bypass io.BufferedIOBase.__init__ — we only need _async_manager
        object.__setattr__(w, "_async_manager", None)
        return w

    def test_exit_clean_calls_close(self):
        """__exit__(None, None, None) must call close(), not _abort()."""
        writer = self._make_closed_writer()

        with patch.object(type(writer), "close") as mock_close, patch.object(type(writer), "_abort") as mock_abort:
            writer.__exit__(None, None, None)

        mock_close.assert_called_once()
        mock_abort.assert_not_called()

    def test_exit_with_exception_calls_abort(self):
        """__exit__ with exc_type must call _abort(), not close()."""
        writer = self._make_closed_writer()

        with patch.object(type(writer), "_abort") as mock_abort, patch.object(type(writer), "close") as mock_close:
            writer.__exit__(RuntimeError, RuntimeError("boom"), None)

        mock_abort.assert_called_once()
        mock_close.assert_not_called()

    def test_abort_method_delegates_to_manager(self):
        """Writer._abort() must call manager.abort() and set _async_manager=None."""
        from zebrastream.io.file import Writer

        manager_mock = MagicMock()
        w = Writer.__new__(Writer)
        object.__setattr__(w, "_async_manager", manager_mock)

        w._abort()

        manager_mock.abort.assert_called_once()
        assert w._async_manager is None


# ---------------------------------------------------------------------------
# Unit tests — shared reader/writer base behaviour
# ---------------------------------------------------------------------------


class TestStreamBase:
    """Reader and Writer share the base properties and closed-file mapping."""

    @pytest.mark.parametrize(
        ("cls_name", "mode", "kind"),
        [("Writer", "wb", "writer"), ("Reader", "rb", "reader")],
    )
    def test_shared_properties(self, cls_name: str, mode: str, kind: str) -> None:
        import io

        from zebrastream.io import file as zfile

        cls = getattr(zfile, cls_name)
        assert issubclass(cls, zfile._StreamBase)
        obj = cls.__new__(cls)
        object.__setattr__(obj, "_async_manager", None)
        object.__setattr__(obj, "_peer_params", {"a": "1"})
        object.__setattr__(obj, "_peer_reply", {"b": "2"})

        assert isinstance(obj, io.BufferedIOBase)
        assert obj.mode == mode
        assert obj.closed is True
        assert obj.name == f"<zebrastream-closed-{kind}>"
        assert obj.peer_params == {"a": "1"}
        assert obj.peer_reply == {"b": "2"}


# ---------------------------------------------------------------------------
# Unit tests — _AsyncInstanceManager.abort()
# ---------------------------------------------------------------------------


class TestAsyncInstanceManagerAbort:
    """Unit tests for _AsyncInstanceManager.abort() — no network required."""

    def _make_manager(self, instance):
        """Construct an _AsyncInstanceManager in a pre-initialised state."""
        from zebrastream.io.file import _AsyncInstanceManager

        mgr = _AsyncInstanceManager.__new__(_AsyncInstanceManager)
        mgr._is_closed = False
        mgr.instance = instance
        mgr.portal = MagicMock()
        mgr._task_future = MagicMock()
        mgr._exit_event = MagicMock()
        mgr._exit_exc = None
        return mgr

    def test_abort_exits_cm_with_exception_in_flight(self):
        """abort() releases the parked task with an exception so the CM aborts."""
        from zebrastream.io.file import _SyncAbort

        instance = MagicMock(spec=["abort", "stop"])
        mgr = self._make_manager(instance)
        task_future = mgr._task_future
        event = mgr._exit_event

        mgr.abort()

        mgr.portal.call.assert_called_once()
        assert mgr.portal.call.call_args.kwargs["callable"] == event.set
        task_future.result.assert_called_once()
        assert isinstance(mgr._exit_exc, _SyncAbort)
        assert mgr._exit_info()[0] is _SyncAbort

    def test_close_exits_cm_cleanly(self):
        """close() releases the parked task without an exception (clean stop)."""
        instance = MagicMock(spec=["abort", "stop"])
        mgr = self._make_manager(instance)
        task_future = mgr._task_future

        mgr.close()

        task_future.result.assert_called_once()
        assert mgr._exit_exc is None
        assert mgr._exit_info() == (None, None, None)

    def test_abort_is_idempotent(self):
        """abort() called twice must not forward to the portal the second time."""
        instance = MagicMock(spec=["abort", "stop"])
        mgr = self._make_manager(instance)

        mgr.abort()
        mgr.abort()  # second call — already closed

        assert mgr.portal.call.call_count == 1  # portal only called once

    def test_abort_sets_instance_to_none(self):
        """After abort(), instance must be None."""
        instance = MagicMock(spec=["abort", "stop"])
        mgr = self._make_manager(instance)

        mgr.abort()

        assert mgr.instance is None
        assert mgr._is_closed

    @pytest.mark.parametrize("method_name", ["close", "abort"])
    def test_exit_failure_still_closes_portal_and_reraises(self, method_name: str) -> None:
        """A failing staged-CM exit still closes the portal and propagates the error."""
        instance = MagicMock(spec=["abort", "stop"])
        mgr = self._make_manager(instance)
        mgr._task_future.result.side_effect = RuntimeError("exit failed")

        with pytest.raises(RuntimeError, match="exit failed"):
            getattr(mgr, method_name)()

        mgr.portal.close.assert_called_once()
        assert mgr.instance is None
        assert mgr._is_closed

    @pytest.mark.parametrize(("method_name", "label"), [("close", "cleanup"), ("abort", "abort cleanup")])
    def test_portal_close_failure_is_logged_not_raised(
        self, method_name: str, label: str, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A failing portal close during cleanup is logged with the right label."""
        instance = MagicMock(spec=["abort", "stop"])
        mgr = self._make_manager(instance)
        mgr.portal.close.side_effect = RuntimeError("portal close failed")

        with caplog.at_level(logging.ERROR, logger="zebrastream.io.file"):
            getattr(mgr, method_name)()

        assert mgr.portal.close.call_count == 1
        assert mgr.instance is None
        assert mgr._is_closed
        assert f"Error closing portal during {label}" in [record.getMessage() for record in caplog.records]


# ---------------------------------------------------------------------------
# Integration tests
# ---------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.skipif(
    not integration_config.is_configured(),
    reason="integration env vars not set",
)
class TestAbortIntegration:
    """
    Integration tests that connect to the real relay.

    Both writer and reader are blocking, so they run in separate daemon threads
    that are joined with a generous timeout.
    """

    TIMEOUT_SECONDS = 60  # relay connect timeout

    def _connect_kwargs(self) -> dict[str, object]:
        kwargs = integration_config.connect_kwargs()
        kwargs.setdefault("connect_timeout", self.TIMEOUT_SECONDS)
        return kwargs

    def test_abort_mid_stream_causes_reader_error(self):
        """
        Writer raises an exception mid-stream → consumer must receive an error,
        not a clean EOF / TRANSFER_SUCCESSFUL.
        """
        from zebrastream.io.file import Reader, Writer

        stream_path = integration_config.unique_stream_path("abort-mid-stream")
        kwargs = self._connect_kwargs()

        writer_exc: list[BaseException] = []
        reader_exc: list[BaseException] = []
        reader_data: list[bytes] = []

        def writer_thread() -> None:
            try:
                with Writer(
                    stream_path=stream_path,
                    access_token=integration_config.write_token(),
                    **kwargs,
                ) as w:
                    w.write(b"partial data - abort incoming")
                    w.flush()
                    # Crash mid-stream: __exit__ receives RuntimeError → abort()
                    raise RuntimeError("simulated producer crash")
            except RuntimeError:
                pass  # expected — this is the crash we're simulating
            except Exception as exc:
                writer_exc.append(exc)

        def reader_thread() -> None:
            try:
                with Reader(
                    stream_path=stream_path,
                    access_token=integration_config.read_token(),
                    **kwargs,
                ) as r:
                    # read() will block until data arrives or stream ends
                    chunk = r.read()
                    reader_data.append(chunk)
            except OSError as exc:
                reader_exc.append(exc)
            except Exception as exc:
                reader_exc.append(exc)

        t_read = threading.Thread(target=reader_thread, daemon=True)
        t_write = threading.Thread(target=writer_thread, daemon=True)
        # Reader starts first so it is ready when the writer connects
        t_read.start()
        t_write.start()
        t_read.join(timeout=self.TIMEOUT_SECONDS)
        t_write.join(timeout=self.TIMEOUT_SECONDS)

        assert not t_read.is_alive(), "reader thread timed out"
        assert not t_write.is_alive(), "writer thread timed out"

        assert not writer_exc, f"Unexpected writer error: {writer_exc[0]}"

        # The reader MUST have received an error — a clean read-all() returning
        # normally would indicate the relay incorrectly reported success.
        assert reader_exc, (
            "Expected the reader to receive an error after the writer aborted, "
            f"but it completed successfully with data: {reader_data!r}"
        )

    def test_clean_write_succeeds(self):
        """
        Sanity check: a writer that closes normally delivers data to the reader.
        """
        from zebrastream.io.file import Reader, Writer

        stream_path = integration_config.unique_stream_path("clean-write")
        kwargs = self._connect_kwargs()

        payload = b"hello from clean write test"
        writer_exc: list[BaseException] = []
        reader_exc: list[BaseException] = []
        reader_data: list[bytes] = []

        def writer_thread() -> None:
            try:
                with Writer(
                    stream_path=stream_path,
                    access_token=integration_config.write_token(),
                    **kwargs,
                ) as w:
                    w.write(payload)
            except Exception as exc:
                writer_exc.append(exc)

        def reader_thread() -> None:
            try:
                with Reader(
                    stream_path=stream_path,
                    access_token=integration_config.read_token(),
                    **kwargs,
                ) as r:
                    reader_data.append(r.read())
            except Exception as exc:
                reader_exc.append(exc)

        t_read = threading.Thread(target=reader_thread, daemon=True)
        t_write = threading.Thread(target=writer_thread, daemon=True)
        t_read.start()
        t_write.start()
        t_read.join(timeout=self.TIMEOUT_SECONDS)
        t_write.join(timeout=self.TIMEOUT_SECONDS)

        assert not t_read.is_alive(), "reader thread timed out"
        assert not t_write.is_alive(), "writer thread timed out"
        assert not writer_exc, f"Unexpected writer error: {writer_exc[0]}"
        assert not reader_exc, f"Unexpected reader error: {reader_exc[0]}"
        assert reader_data == [payload], f"Unexpected data: {reader_data!r}"
