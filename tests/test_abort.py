# SPDX-License-Identifier: MIT
"""
Tests for abort-on-error behaviour in AsyncWriter / Writer.

Unit tests run without network access.
Integration tests require the real relay (test-read.yaml / test-write.yaml)
and can be selected via: pytest -m integration
"""

import asyncio
import threading
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

WRITE_CONFIG = Path(__file__).parent.parent / "test-write.yaml"
READ_CONFIG = Path(__file__).parent.parent / "test-read.yaml"


def _load_yaml(path: Path) -> dict:
    """Load a YAML file without importing yaml at module level."""
    import yaml  # type: ignore[import]

    with open(path) as fh:
        return yaml.safe_load(fh)


def _have_test_configs() -> bool:
    return WRITE_CONFIG.exists() and READ_CONFIG.exists()


# ---------------------------------------------------------------------------
# Unit tests — AsyncWriter.abort()
# ---------------------------------------------------------------------------


class TestAsyncWriterAbort:
    """Unit tests for AsyncWriter.abort() — no network required."""

    def _make_writer(self) -> "AsyncWriter":
        from zebrastream.io._core import AsyncWriter

        return AsyncWriter(stream_path="/test", access_token="fake")

    def test_abort_without_task_marks_closed(self):
        """abort() on a never-started writer sets _closed without error."""
        writer = self._make_writer()
        assert not writer._closed

        asyncio.run(writer.abort())

        assert writer._closed
        assert not writer.is_started

    def test_abort_is_idempotent(self):
        """Calling abort() twice must not raise."""
        writer = self._make_writer()

        async def _run():
            await writer.abort()
            await writer.abort()  # second call must be a no-op

        asyncio.run(_run())
        assert writer._closed

    def test_abort_cancels_running_upload_task(self):
        """abort() cancels an in-progress upload task."""
        writer = self._make_writer()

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

    def _make_writer(self) -> "AsyncWriter":
        from zebrastream.io._core import AsyncWriter

        return AsyncWriter(stream_path="/test", access_token="fake")

    def test_aexit_calls_stop_on_clean_exit(self):
        """__aexit__ must call stop(), not abort(), when no exception is in flight."""
        writer = self._make_writer()
        writer.stop = AsyncMock()
        writer.abort = AsyncMock()

        asyncio.run(writer.__aexit__(None, None, None))

        writer.stop.assert_called_once()
        writer.abort.assert_not_called()

    def test_aexit_calls_abort_when_exception_propagating(self):
        """__aexit__ must call abort(), not stop(), when an exception is in flight."""
        writer = self._make_writer()
        writer.abort = AsyncMock()
        writer.stop = AsyncMock()

        exc = RuntimeError("simulated producer crash")
        asyncio.run(writer.__aexit__(RuntimeError, exc, None))

        writer.abort.assert_called_once()
        writer.stop.assert_not_called()

    @pytest.mark.parametrize("exc_type", [KeyboardInterrupt, SystemExit, ValueError])
    def test_aexit_abort_for_various_exception_types(self, exc_type):
        """abort() is called regardless of the exception class."""
        from zebrastream.io._core import AsyncWriter

        writer = AsyncWriter(stream_path="/test", access_token="fake")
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

        with patch.object(type(writer), "close") as mock_close, patch.object(
            type(writer), "_abort"
        ) as mock_abort:
            writer.__exit__(None, None, None)

        mock_close.assert_called_once()
        mock_abort.assert_not_called()

    def test_exit_with_exception_calls_abort(self):
        """__exit__ with exc_type must call _abort(), not close()."""
        writer = self._make_closed_writer()

        with patch.object(type(writer), "_abort") as mock_abort, patch.object(
            type(writer), "close"
        ) as mock_close:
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
# Unit tests — _AsyncInstanceManager.abort()
# ---------------------------------------------------------------------------


class TestAsyncInstanceManagerAbort:
    """Unit tests for _AsyncInstanceManager.abort() — no network required."""

    def _make_manager(self, instance):
        """Construct an _AsyncInstanceManager in a pre-initialised state."""
        from zebrastream.io.file import _AsyncInstanceManager

        mgr = _AsyncInstanceManager.__new__(_AsyncInstanceManager)
        mgr._is_closed = False
        mgr._owns_portal = False
        mgr.instance = instance
        mgr.portal = MagicMock()
        return mgr

    def test_abort_calls_instance_abort_when_available(self):
        """abort() should prefer instance.abort() over instance.stop()."""
        instance = MagicMock(spec=["abort", "stop"])
        mgr = self._make_manager(instance)

        mgr.abort()

        # abort was called via the portal
        mgr.portal.call.assert_called_once()
        call_kwargs = mgr.portal.call.call_args
        assert call_kwargs.kwargs["callable"] == instance.abort

    def test_abort_falls_back_to_stop_when_no_abort(self):
        """abort() falls back to stop() when instance has no abort method."""
        instance = MagicMock(spec=["stop"])  # no abort attribute
        mgr = self._make_manager(instance)

        mgr.abort()

        mgr.portal.call.assert_called_once()
        call_kwargs = mgr.portal.call.call_args
        assert call_kwargs.kwargs["callable"] == instance.stop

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


# ---------------------------------------------------------------------------
# Integration tests
# ---------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.skipif(not _have_test_configs(), reason="test-read.yaml / test-write.yaml not found")
class TestAbortIntegration:
    """
    Integration tests that connect to the real relay.

    Both writer and reader are blocking, so they run in separate daemon threads
    that are joined with a generous timeout.
    """

    TIMEOUT_SECONDS = 60  # relay connect timeout

    def _write_cfg(self) -> dict:
        return _load_yaml(WRITE_CONFIG)

    def _read_cfg(self) -> dict:
        return _load_yaml(READ_CONFIG)

    def test_abort_mid_stream_causes_reader_error(self):
        """
        Writer raises an exception mid-stream → consumer must receive an error,
        not a clean EOF / TRANSFER_SUCCESSFUL.
        """
        from zebrastream.io.file import Reader, Writer

        write_cfg = self._write_cfg()
        read_cfg = self._read_cfg()

        writer_exc: list[BaseException] = []
        reader_exc: list[BaseException] = []
        reader_data: list[bytes] = []

        def writer_thread() -> None:
            try:
                with Writer(
                    stream_path=write_cfg["stream_path"],
                    access_token=write_cfg.get("access_token"),
                    connect_api_url=write_cfg.get("connect_url"),
                    connect_timeout=write_cfg.get("connect_timeout", 60),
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
                    stream_path=read_cfg["stream_path"],
                    access_token=read_cfg.get("access_token"),
                    connect_api_url=read_cfg.get("connect_url"),
                    connect_timeout=read_cfg.get("connect_timeout"),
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

        write_cfg = self._write_cfg()
        read_cfg = self._read_cfg()

        payload = b"hello from clean write test"
        writer_exc: list[BaseException] = []
        reader_exc: list[BaseException] = []
        reader_data: list[bytes] = []

        def writer_thread() -> None:
            try:
                with Writer(
                    stream_path=write_cfg["stream_path"],
                    access_token=write_cfg.get("access_token"),
                    connect_api_url=write_cfg.get("connect_url"),
                    connect_timeout=write_cfg.get("connect_timeout", 60),
                ) as w:
                    w.write(payload)
            except Exception as exc:
                writer_exc.append(exc)

        def reader_thread() -> None:
            try:
                with Reader(
                    stream_path=read_cfg["stream_path"],
                    access_token=read_cfg.get("access_token"),
                    connect_api_url=read_cfg.get("connect_url"),
                    connect_timeout=read_cfg.get("connect_timeout"),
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
