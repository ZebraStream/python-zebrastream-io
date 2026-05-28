# SPDX-License-Identifier: MIT
"""
Tests for the encryption_mode parameter on AsyncWriter.

All tests are unit tests that run without network access.
"""

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_writer(**kwargs):
    from zebrastream.io._core import AsyncWriter

    return AsyncWriter(stream_path="/test", access_token="fake", **kwargs)


# ---------------------------------------------------------------------------
# __init__ validation
# ---------------------------------------------------------------------------


def test_encryption_mode_none_without_passphrase():
    """No passphrase + no encryption_mode is valid; _encryption_mode is None."""
    writer = _make_writer()
    assert writer._encryption_mode is None


def test_age_rt_encryption_mode_with_passphrase():
    """passphrase + encryption_mode='age-rt' is stored correctly."""
    writer = _make_writer(passphrase="secret", encryption_mode="age-rt")
    assert writer._encryption_mode == "age-rt"


def test_age_encryption_mode_with_passphrase():
    """passphrase + encryption_mode='age' is stored correctly."""
    writer = _make_writer(passphrase="secret", encryption_mode="age")
    assert writer._encryption_mode == "age"


def test_missing_encryption_mode_with_passphrase_raises():
    """passphrase without encryption_mode raises ValueError."""
    with pytest.raises(ValueError, match="encryption_mode must be specified"):
        _make_writer(passphrase="secret")


def test_invalid_encryption_mode_raises():
    """Unknown encryption_mode value raises ValueError regardless of passphrase."""
    with pytest.raises(ValueError, match="encryption_mode must be 'age-rt' or 'age'"):
        _make_writer(encryption_mode="pgp")


def test_invalid_encryption_mode_with_passphrase_raises():
    """Unknown encryption_mode value raises ValueError even when passphrase is set."""
    with pytest.raises(ValueError, match="encryption_mode must be 'age-rt' or 'age'"):
        _make_writer(passphrase="secret", encryption_mode="unknown")


# ---------------------------------------------------------------------------
# _upload() — encoder selection
# ---------------------------------------------------------------------------


def _run_upload_partial(writer, *, chunks):
    """
    Run _upload() until the encoder is initialised, then cancel.

    Feeds `chunks` (list[bytes]) followed by b"" (EOF) into the transfer buffer.
    Returns after the first `encoder_cls.from_passphrase` call so that mock
    assertions can be made.
    """

    async def _go():
        # Pre-load the transfer buffer so _upload doesn't deadlock waiting for data
        for chunk in chunks:
            await writer._transfer_buffer.write(chunk)
        writer._transfer_buffer.close()

        # Fake a data-stream URL so _upload doesn't try to connect
        writer._data_stream_url = "http://fake/stream"

        # Run _upload() but allow it to fail (aiohttp won't work without a server)
        try:
            await writer._upload()
        except Exception:
            pass

    asyncio.run(_go())


def _run_upload_consuming_body(writer, *, chunks):
    """
    Run _upload() with a fake aiohttp session that fully consumes the request body.

    Unlike _run_upload_partial, this drives the body generator
    (wire_data → data_chunks → plaintext_chunks → consume) so that spy
    assertions on consume_exact / consume_available can succeed.
    """

    class _FakeContent:
        """Async iterator yielding nothing (simulates empty server response)."""
        def __aiter__(self): return self
        async def __anext__(self): raise StopAsyncIteration

    class _FakeResp:
        content = _FakeContent()
        def raise_for_status(self): pass

    class _FakePut:
        def __init__(self, data): self._data = data
        async def __aenter__(self):
            # Consuming the body generator drives plaintext_chunks() → consume()
            async for _ in self._data:
                pass
            return _FakeResp()
        async def __aexit__(self, *a): pass

    class _FakeSession:
        async def __aenter__(self): return self
        async def __aexit__(self, *a): pass
        def put(self, url, *, headers, data, timeout): return _FakePut(data)

    async def _go():
        for chunk in chunks:
            await writer._transfer_buffer.write(chunk)
        writer._transfer_buffer.close()
        writer._data_stream_url = "http://fake/stream"

        with patch("zebrastream.io._core.aiohttp.ClientSession", _FakeSession):
            try:
                await writer._upload()
            except Exception:
                pass

    asyncio.run(_go())


def test_agert_mode_uses_agert_encoder():
    """age-rt mode calls AgeRTEncoder.from_passphrase, not AgeEncoder.from_passphrase."""
    writer = _make_writer(passphrase="secret", encryption_mode="age-rt")

    with patch("zebrastream.io._core.AgeRTEncoder") as mock_agert, \
         patch("zebrastream.io._core.AgeEncoder") as mock_age:
        mock_encoder = MagicMock()
        mock_encoder.finalized = True
        mock_agert.from_passphrase.return_value = mock_encoder
        mock_age.from_passphrase.return_value = mock_encoder

        _run_upload_partial(writer, chunks=[b"x" * 64])

        mock_agert.from_passphrase.assert_called_once_with("secret")
        mock_age.from_passphrase.assert_not_called()


def test_age_mode_uses_age_encoder():
    """age mode calls AgeEncoder.from_passphrase, not AgeRTEncoder.from_passphrase."""
    writer = _make_writer(passphrase="secret", encryption_mode="age")

    with patch("zebrastream.io._core.AgeEncoder") as mock_age, \
         patch("zebrastream.io._core.AgeRTEncoder") as mock_agert:
        mock_encoder = MagicMock()
        mock_encoder.finalized = True
        mock_age.from_passphrase.return_value = mock_encoder
        mock_agert.from_passphrase.return_value = mock_encoder

        _run_upload_partial(writer, chunks=[b"x" * 65536])

        mock_age.from_passphrase.assert_called_once_with("secret")
        mock_agert.from_passphrase.assert_not_called()


# ---------------------------------------------------------------------------
# _upload() — consume method selection
# ---------------------------------------------------------------------------


def test_age_mode_uses_consume_exact():
    """age mode binds consume_exact, not consume_available, in _upload()."""
    writer = _make_writer(passphrase="secret", encryption_mode="age")

    consume_exact_calls = []
    consume_available_calls = []

    original_exact = writer._transfer_buffer.consume_exact
    original_available = writer._transfer_buffer.consume_available

    async def _spy_exact(n):
        consume_exact_calls.append(n)
        return await original_exact(n)

    async def _spy_available(n):
        consume_available_calls.append(n)
        return await original_available(n)

    writer._transfer_buffer.consume_exact = _spy_exact
    writer._transfer_buffer.consume_available = _spy_available

    # Mock encoder to skip scrypt key derivation; consume is what we're testing here
    mock_encoder = MagicMock()
    mock_encoder.finalized = True
    with patch("zebrastream.io._core.AgeEncoder") as mock_age_cls, \
         patch("zebrastream.io._core.AgeRTEncoder") as mock_agert_cls:
        mock_age_cls.from_passphrase.return_value = mock_encoder
        mock_agert_cls.from_passphrase.return_value = mock_encoder
        _run_upload_consuming_body(writer, chunks=[b"x" * 65536])

    assert len(consume_exact_calls) >= 1, "consume_exact was not called in age mode"
    assert consume_available_calls == [], "consume_available was unexpectedly called in age mode"


def test_agert_mode_uses_consume_available():
    """age-rt mode binds consume_available, not consume_exact, in _upload()."""
    writer = _make_writer(passphrase="secret", encryption_mode="age-rt")

    consume_exact_calls = []
    consume_available_calls = []

    original_exact = writer._transfer_buffer.consume_exact
    original_available = writer._transfer_buffer.consume_available

    async def _spy_exact(n):
        consume_exact_calls.append(n)
        return await original_exact(n)

    async def _spy_available(n):
        consume_available_calls.append(n)
        return await original_available(n)

    writer._transfer_buffer.consume_exact = _spy_exact
    writer._transfer_buffer.consume_available = _spy_available

    # Mock encoder to skip scrypt key derivation; consume is what we're testing here
    mock_encoder = MagicMock()
    mock_encoder.finalized = True
    with patch("zebrastream.io._core.AgeEncoder") as mock_age_cls, \
         patch("zebrastream.io._core.AgeRTEncoder") as mock_agert_cls:
        mock_age_cls.from_passphrase.return_value = mock_encoder
        mock_agert_cls.from_passphrase.return_value = mock_encoder
        _run_upload_consuming_body(writer, chunks=[b"x" * 64])

    assert len(consume_available_calls) >= 1, "consume_available was not called in age-rt mode"
    assert consume_exact_calls == [], "consume_exact was unexpectedly called in age-rt mode"
