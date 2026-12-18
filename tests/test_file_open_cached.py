# SPDX-License-Identifier: MIT
"""``open_cached()``: whole-stream download into a seekable temporary file."""

from __future__ import annotations

import io
import os
from typing import Any

import pytest

import zebrastream.io.file as zfile


class _FakeReader(io.BytesIO):
    """Offline stand-in for ``Reader``: a BytesIO that ignores kwargs."""

    payload = b"hello\nworld\n"

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(self.payload)


@pytest.fixture
def fake_reader(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(zfile, "Reader", _FakeReader)


@pytest.fixture
def tmp_names(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    names: list[str] = []
    real = zfile.tempfile.NamedTemporaryFile

    def spy(*args: Any, **kwargs: Any) -> Any:
        tmp = real(*args, **kwargs)
        names.append(tmp.name)
        return tmp

    monkeypatch.setattr(zfile.tempfile, "NamedTemporaryFile", spy)
    return names


def test_binary_roundtrip_seek_tell(fake_reader: None) -> None:
    with zfile.open_cached("rb", stream_path="/x", chunk_size=4) as f:
        assert f.seekable()
        assert f.read() == _FakeReader.payload
        assert f.tell() == len(_FakeReader.payload)
        f.seek(0)
        assert f.tell() == 0
        assert f.read(5) == b"hello"
        assert f.tell() == 5


def test_default_mode_is_binary(fake_reader: None) -> None:
    with zfile.open_cached(stream_path="/x") as f:
        assert isinstance(f.read(), bytes)


@pytest.mark.parametrize("mode", ["r", "rt"])
def test_text_mode(fake_reader: None, mode: str) -> None:
    with zfile.open_cached(mode, stream_path="/x") as f:
        assert f.seekable()
        text = f.read()
        assert text == "hello\nworld\n"
        f.seek(0)
        assert f.readline() == "hello\n"


def test_temp_file_removed_after_exit(fake_reader: None, tmp_names: list[str]) -> None:
    with zfile.open_cached("rb", stream_path="/x"):
        assert len(tmp_names) == 1
        assert os.path.exists(tmp_names[0])
    assert not os.path.exists(tmp_names[0])


def test_temp_file_removed_on_exception(fake_reader: None, tmp_names: list[str]) -> None:
    with pytest.raises(RuntimeError):
        with zfile.open_cached("rb", stream_path="/x"):
            raise RuntimeError("boom")
    assert not os.path.exists(tmp_names[0])


@pytest.mark.parametrize("mode", ["w", "wb", "wt", "a", ""])
def test_write_modes_rejected(fake_reader: None, mode: str) -> None:
    with pytest.raises(ValueError):
        with zfile.open_cached(mode, stream_path="/x"):  # type: ignore[call-overload]
            pass


def test_open_has_no_random_read() -> None:
    # random_read / download_chunk_size are gone from the signature.
    params = zfile.open.__code__.co_varnames[: zfile.open.__code__.co_argcount]
    assert "random_read" not in params
    assert "download_chunk_size" not in params
