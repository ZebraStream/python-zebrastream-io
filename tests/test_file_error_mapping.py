# SPDX-License-Identifier: MIT
"""Sync file-like facade: SDK exceptions map to stdlib ``OSError`` subclasses.

Every mapping keeps ``__cause__`` as the original SDK exception, preserves the
facade's message prefix, and the result is always an ``OSError``.
"""

from __future__ import annotations

from typing import Any, Callable

import pytest

import zebrastream.io.file as zfile
from zebrastream.io._exceptions import (
    AuthenticationError,
    ConnectionFailedError,
    ConnectionTimeoutError,
    DownloadError,
    NotStartedError,
    PeerDisconnectedError,
    PeerNotArrivedError,
    PeerRejectedError,
    ProtocolError,
    StreamClosedError,
    UploadError,
)

Factory = Callable[[str], Exception]


def _factory(name: str) -> Exception:
    if name == "AuthenticationError":
        return AuthenticationError(status_code=401)
    if name == "ConnectionTimeoutError":
        return ConnectionTimeoutError(10)
    if name == "PeerRejectedError":
        return PeerRejectedError(peer_message="not suitable")
    if name == "ConnectionFailedError":
        return ConnectionFailedError(0, detail="connect failed")
    if name == "PeerNotArrivedError":
        raise AssertionError("PeerNotArrivedError is phase-dependent; use _make()")
    if name == "PeerDisconnectedError":
        raise AssertionError("PeerDisconnectedError is phase-dependent; use _make()")
    if name == "ProtocolError":
        raise AssertionError("ProtocolError is phase-dependent; use _make()")
    if name == "UploadError":
        return UploadError("upload broke")
    if name == "DownloadError":
        return DownloadError("download broke")
    raise AssertionError(f"unknown case {name}")


def _make(name: str, phase: str) -> Exception:
    if name == "PeerNotArrivedError":
        return PeerNotArrivedError(peer_role="reader", phase=phase)
    if name == "PeerDisconnectedError":
        return PeerDisconnectedError(peer_role="reader", phase=phase)
    if name == "ProtocolError":
        return ProtocolError("bad control line", phase=phase)
    return _factory(name)


def _expected(name: str, phase: str) -> type[OSError]:
    if name == "AuthenticationError":
        return PermissionError
    if name in ("ConnectionTimeoutError", "PeerNotArrivedError"):
        return TimeoutError
    if name == "PeerRejectedError":
        return ConnectionRefusedError
    if name == "ConnectionFailedError":
        return ConnectionError
    if name == "PeerDisconnectedError":
        return BrokenPipeError if phase == "upload" else ConnectionResetError
    return OSError


CASES = [
    "AuthenticationError",
    "ConnectionTimeoutError",
    "PeerRejectedError",
    "ConnectionFailedError",
    "PeerNotArrivedError",
    "PeerDisconnectedError",
    "ProtocolError",
    "UploadError",
    "DownloadError",
]


class _DummyInstance:
    def __getattr__(self, name: str) -> Callable[..., None]:
        return lambda *args, **kwargs: None


class _RaisingPortal:
    def __init__(self, exc: Exception) -> None:
        self.exc = exc

    def call(self, callable: Callable[..., Any], cancellable: bool, *args: Any, **kwargs: Any) -> Any:
        raise self.exc


class _RaisingManager:
    def __init__(self, exc: Exception) -> None:
        self.exc = exc
        self.instance = _DummyInstance()
        self.portal = _RaisingPortal(exc)

    def _require_instance(self) -> _DummyInstance:
        return self.instance

    def close(self) -> None:
        raise self.exc


def _writer(method: str) -> Callable[[], Any]:
    holder: dict[str, Any] = {}

    def invoke() -> Any:
        writer = zfile.Writer.__new__(zfile.Writer)
        writer._async_manager = holder["manager"]
        holder["writer"] = writer
        if method == "write":
            return writer.write(b"data")
        if method == "flush":
            return writer.flush()
        if method == "close":
            return writer.close()
        raise AssertionError(method)

    invoke.holder = holder  # type: ignore[attr-defined]
    return invoke


def _reader(method: str) -> Callable[[], Any]:
    holder: dict[str, Any] = {}

    def invoke() -> Any:
        reader = zfile.Reader.__new__(zfile.Reader)
        reader._async_manager = holder["manager"]
        if method == "read":
            return reader.read(10)
        if method == "close":
            return reader.close()
        raise AssertionError(method)

    invoke.holder = holder  # type: ignore[attr-defined]
    return invoke


@pytest.mark.parametrize("name", CASES, ids=CASES)
def test_open_maps_exception_to_oserror_subclass(monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    exc = _make(name, "upload")
    expected = _expected(name, "upload")

    def _raise_manager(*args: Any, **kwargs: Any) -> Any:
        raise exc

    monkeypatch.setattr(zfile, "_AsyncInstanceManager", _raise_manager)

    with pytest.raises(expected) as exc_info:
        zfile.open("rb", stream_path="/x")

    error = exc_info.value
    assert type(error) is expected
    assert isinstance(error, OSError)
    assert str(error).startswith("open failed: ")
    assert error.__cause__ is exc


@pytest.mark.parametrize("method", ["write", "flush", "close"])
@pytest.mark.parametrize("name", CASES, ids=CASES)
def test_writer_methods_map_exception_to_oserror_subclass(method: str, name: str) -> None:
    exc = _make(name, "upload")
    expected = _expected(name, "upload")
    invoke = _writer(method)
    invoke.holder["manager"] = _RaisingManager(exc)

    with pytest.raises(expected) as exc_info:
        invoke()

    error = exc_info.value
    assert type(error) is expected
    assert isinstance(error, OSError)
    assert str(error).startswith(f"{method} failed: ")
    if name == "PeerDisconnectedError":
        assert str(error) == f"{method} failed: peer disconnected"
    assert error.__cause__ is exc


@pytest.mark.parametrize(
    ("name", "expected"),
    [("PeerDisconnectedError", BrokenPipeError), ("PeerNotArrivedError", TimeoutError)],
    ids=["PeerDisconnectedError", "PeerNotArrivedError"],
)
def test_writer_close_raises_for_peer_errors(name: str, expected: type[OSError]) -> None:
    """The upload finishes in close(), so peer errors must not be swallowed."""
    exc = _make(name, "upload")
    invoke = _writer("close")
    invoke.holder["manager"] = _RaisingManager(exc)

    with pytest.raises(expected) as exc_info:
        invoke()

    assert exc_info.value.__cause__ is exc


def test_writer_close_marks_closed_even_when_close_fails() -> None:
    """Writer.close() clears its manager in finally, like Reader.close()."""
    exc = _make("UploadError", "upload")
    invoke = _writer("close")
    invoke.holder["manager"] = _RaisingManager(exc)

    with pytest.raises(OSError):
        invoke()

    writer = invoke.holder["writer"]
    assert writer.closed is True
    writer.close()  # second close is a no-op (would raise if the manager remained)
    assert writer.closed is True


@pytest.mark.parametrize("name", CASES, ids=CASES)
def test_reader_read_maps_exception_to_oserror_subclass(name: str) -> None:
    exc = _make(name, "download")
    expected = _expected(name, "download")
    invoke = _reader("read")
    invoke.holder["manager"] = _RaisingManager(exc)

    with pytest.raises(expected) as exc_info:
        invoke()

    error = exc_info.value
    assert type(error) is expected
    assert isinstance(error, OSError)
    assert str(error).startswith("read failed: ")
    if name == "PeerDisconnectedError":
        assert str(error) == "read failed: peer disconnected"
    assert error.__cause__ is exc


READER_CLOSE_CASES = [name for name in CASES if name not in ("PeerDisconnectedError", "PeerNotArrivedError")]


@pytest.mark.parametrize("name", READER_CLOSE_CASES, ids=READER_CLOSE_CASES)
def test_reader_close_still_maps_non_peer_errors(name: str) -> None:
    exc = _make(name, "download")
    expected = _expected(name, "download")
    invoke = _reader("close")
    invoke.holder["manager"] = _RaisingManager(exc)

    with pytest.raises(expected) as exc_info:
        invoke()

    error = exc_info.value
    assert type(error) is expected
    assert str(error).startswith("close failed: ")
    assert error.__cause__ is exc


@pytest.mark.parametrize(
    "name",
    ["PeerDisconnectedError", "PeerNotArrivedError"],
    ids=["PeerDisconnectedError", "PeerNotArrivedError"],
)
def test_reader_close_swallows_peer_errors(name: str) -> None:
    """read() already surfaced these; close() must not mask a handled exception."""
    exc = _make(name, "download")
    invoke = _reader("close")
    invoke.holder["manager"] = _RaisingManager(exc)

    invoke()  # must not raise


def test_not_started_stays_a_plain_oserror() -> None:
    exc = NotStartedError(operation="write")
    invoke = _writer("write")
    invoke.holder["manager"] = _RaisingManager(exc)

    with pytest.raises(OSError) as exc_info:
        invoke()

    error = exc_info.value
    assert type(error) is OSError
    assert str(error) == "write failed: stream not started"
    assert error.__cause__ is exc


def test_stream_closed_stays_value_error() -> None:
    exc = StreamClosedError(operation="write")
    invoke = _writer("write")
    invoke.holder["manager"] = _RaisingManager(exc)

    with pytest.raises(ValueError) as exc_info:
        invoke()

    assert not isinstance(exc_info.value, OSError)
    assert str(exc_info.value) == "I/O operation on closed file"
    assert exc_info.value.__cause__ is exc
