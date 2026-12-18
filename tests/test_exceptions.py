# SPDX-License-Identifier: MIT
"""Public exception classes: pickle/copy round-trips and package exports.

Every public exception survives ``pickle``, ``copy.copy`` and
``copy.deepcopy`` with all its fields, and every public exception class is
exported from ``zebrastream.io``.
"""

from __future__ import annotations

import copy
import pickle

import pytest

import zebrastream.io as zio
import zebrastream.io._exceptions as exceptions
from zebrastream.io._exceptions import (
    AlreadyStartedError,
    AuthenticationError,
    ConnectionFailedError,
    ConnectionTimeoutError,
    DataAuthenticationError,
    DecryptionError,
    DownloadError,
    EncryptionError,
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
    ZebraStreamStateError,
    ZebraStreamTransferError,
)

STREAM_PATH = "/exceptions/stream"


def _sample_exceptions() -> dict[str, Exception]:
    """One instance of every public exception class, with populated fields."""

    def inner() -> ValueError:
        return ValueError("inner")

    return {
        "AlreadyStartedError": AlreadyStartedError(stream_path=STREAM_PATH),
        "AuthenticationError": AuthenticationError(
            401, stream_path=STREAM_PATH, detail="d", connect_api_url="https://connect"
        ),
        "ConnectionFailedError": ConnectionFailedError(
            1,
            inner(),
            status=500,
            error_code="internal",
            detail="d",
            stream_path=STREAM_PATH,
            connect_api_url="https://connect",
        ),
        "ConnectionTimeoutError": ConnectionTimeoutError(
            3.5,
            stream_path=STREAM_PATH,
            last_error=inner(),
            retries=2,
            detail="d",
            connect_api_url="https://connect",
        ),
        "DataAuthenticationError": DataAuthenticationError("boom", stream_path=STREAM_PATH, original_error=inner()),
        "DecryptionError": DecryptionError("boom", stream_path=STREAM_PATH, original_error=inner()),
        "DownloadError": DownloadError("boom", bytes_transferred=2, stream_path=STREAM_PATH),
        "EncryptionError": EncryptionError("boom", stream_path=STREAM_PATH, original_error=inner()),
        "NotStartedError": NotStartedError(operation="read", stream_path=STREAM_PATH),
        "PeerDeclinedTransferError": PeerDeclinedTransferError(
            session_id="session-1",
            peer_params={"proto": "job/1"},
            peer_reply={"offset": "7"},
            last_error=inner(),
            stream_path=STREAM_PATH,
            connect_api_url="https://connect",
        ),
        "PeerDisconnectedError": PeerDisconnectedError(
            "reader", "upload", stream_path=STREAM_PATH, bytes_transferred=5
        ),
        "PeerNotArrivedError": PeerNotArrivedError("writer", "download", stream_path=STREAM_PATH),
        "PeerRejectedError": PeerRejectedError(
            peer_message="no thanks",
            peer_role="reader",
            peer_params={"proto": "job/2"},
            peer_reply={"offset": "0"},
            retry_after=2.0,
            retries=1,
            status=404,
            detail="peer rejected",
            stream_path=STREAM_PATH,
            connect_api_url="https://connect",
        ),
        "ProtocolError": ProtocolError("boom", "upload", expected="a", actual="b", stream_path=STREAM_PATH),
        "StreamClosedError": StreamClosedError(operation="write", stream_path=STREAM_PATH),
        "UploadError": UploadError("boom", bytes_transferred=1, stream_path=STREAM_PATH),
        "ZebraStreamConnectionError": ZebraStreamConnectionError(
            "boom", stream_path=STREAM_PATH, connect_api_url="https://connect"
        ),
        "ZebraStreamError": ZebraStreamError("boom", stream_path=STREAM_PATH, original_error=inner()),
        "ZebraStreamStateError": ZebraStreamStateError(
            "boom", current_state="x", operation="y", stream_path=STREAM_PATH
        ),
        "ZebraStreamTransferError": ZebraStreamTransferError(
            "boom", "upload", bytes_transferred=3, stream_path=STREAM_PATH
        ),
    }


def _assert_same_fields(original: Exception, restored: Exception) -> None:
    assert type(restored) is type(original)
    assert restored.args == original.args
    assert restored.__dict__.keys() == original.__dict__.keys()
    for name, value in original.__dict__.items():
        other = restored.__dict__[name]
        if isinstance(value, BaseException):
            assert type(other) is type(value)
            assert str(other) == str(value)
        else:
            assert other == value
    assert str(restored) == str(original)
    assert repr(restored) == repr(original)


@pytest.mark.parametrize("name", sorted(_sample_exceptions()))
def test_every_public_exception_pickles_and_copies(name: str) -> None:
    original = _sample_exceptions()[name]

    restored = pickle.loads(pickle.dumps(original))
    _assert_same_fields(original, restored)

    copied = copy.copy(original)
    _assert_same_fields(original, copied)

    deep_copied = copy.deepcopy(original)
    _assert_same_fields(original, deep_copied)


@pytest.mark.parametrize("cls", [DataAuthenticationError, DecryptionError, EncryptionError])
def test_pass_through_encryption_exceptions_pickle_and_copy(cls: type[Exception]) -> None:
    original = cls("boom", stream_path=STREAM_PATH, original_error=ValueError("inner"))

    for restored in (
        pickle.loads(pickle.dumps(original)),
        copy.copy(original),
        copy.deepcopy(original),
    ):
        _assert_same_fields(original, restored)
        assert type(restored) is cls
        assert restored.message == "boom"  # type: ignore[attr-defined]
        assert restored.stream_path == STREAM_PATH  # type: ignore[attr-defined]
        assert str(restored) == "boom"
        assert isinstance(restored.original_error, ValueError)  # type: ignore[attr-defined]
        assert str(restored.original_error) == "inner"  # type: ignore[attr-defined]


def test_public_exception_classes_are_reexported() -> None:
    public = {
        name
        for name, value in vars(exceptions).items()
        if not name.startswith("_") and isinstance(value, type) and issubclass(value, Exception)
    }
    assert public, "the exception module exposes no classes"

    missing = public - set(zio.__all__)
    assert not missing, f"not exported from zebrastream.io: {sorted(missing)}"
    for name in public:
        assert getattr(zio, name) is getattr(exceptions, name)

    # The existing style keeps the URL constant first and the exception names
    # alphabetically sorted after it.
    assert zio.__all__[1:] == sorted(zio.__all__[1:])
    for required in (
        "AuthenticationError",
        "ConnectionFailedError",
        "ConnectionTimeoutError",
    ):
        assert required in zio.__all__
