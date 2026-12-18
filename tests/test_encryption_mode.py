# SPDX-License-Identifier: MIT
"""``encryption_mode`` on :class:`AsyncWriter` and age transfers end to end.

The constructor rules are unit checks.  The round trips run both the writer and
the reader through the real handshake against the in-process stub, whose
data relay carries only the ciphertext.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from typing import Any, Literal

import pytest

from tests._common import until
from tests._staged_helpers import connect_once
from tests._staged_helpers import make_writer as _make_writer
from tests.connect_stub import ConnectStub
from zebrastream.io._core import AsyncReader, AsyncWriter
from zebrastream.io._exceptions import DataAuthenticationError, DecryptionError

pytestmark = pytest.mark.anyio

PATH = "encryption/stream"
STREAM_PATH = f"/{PATH}"
PASSPHRASE = "correct horse battery staple"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


@contextlib.asynccontextmanager
async def _start_pair(
    stub: ConnectStub,
    *,
    writer_passphrase: str | None = None,
    writer_mode: Literal["age-rt", "age"] | None = None,
    reader_passphrase: str | None = None,
) -> AsyncIterator[tuple[AsyncWriter, AsyncReader]]:
    """Connect both SDK clients to *stub*, open both data phases, abort both on exit."""
    writer_outcome, reader_outcome = await asyncio.wait_for(
        asyncio.gather(
            connect_once(stub, "write", STREAM_PATH, connect_timeout=None, keepalive_interval=0),
            connect_once(stub, "read", STREAM_PATH, connect_timeout=None, keepalive_interval=0),
        ),
        15,
    )
    writer = AsyncWriter.open(writer_outcome, passphrase=writer_passphrase, encryption_mode=writer_mode)
    reader = AsyncReader.open(reader_outcome, passphrase=reader_passphrase)
    async with contextlib.AsyncExitStack() as stack:
        await stack.enter_async_context(writer)
        await stack.enter_async_context(reader)
        try:
            yield writer, reader
        finally:
            await writer.abort()
            await reader.abort()


async def _transfer(stub: ConnectStub, writer: AsyncWriter, reader: AsyncReader, chunks: list[bytes]) -> bytes:
    """Open the reader GET, send *chunks*, and return what the reader sees."""
    read_task = asyncio.create_task(reader.read_all())
    try:
        await until(lambda: any(r.method == "GET" for r in stub.data_requests), timeout=5.0)
        for chunk in chunks:
            await writer.write(chunk)
        await asyncio.wait_for(writer.stop(), 20)
        return await asyncio.wait_for(read_task, 20)
    finally:
        if not read_task.done():
            read_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await read_task


def _put_body(stub: ConnectStub) -> bytes:
    puts = [record for record in stub.data_requests if record.method == "PUT"]
    assert len(puts) == 1
    return puts[0].body


# ---------------------------------------------------------------------------
# __init__ validation
# ---------------------------------------------------------------------------


def test_encryption_mode_none_without_passphrase() -> None:
    """No passphrase + no encryption_mode is valid; _encryption_mode is None."""
    writer = _make_writer()
    assert writer._encryption_mode is None


def test_age_rt_encryption_mode_with_passphrase() -> None:
    """passphrase + encryption_mode='age-rt' is stored correctly."""
    writer = _make_writer(passphrase="secret", encryption_mode="age-rt")
    assert writer._encryption_mode == "age-rt"


def test_age_encryption_mode_with_passphrase() -> None:
    """passphrase + encryption_mode='age' is stored correctly."""
    writer = _make_writer(passphrase="secret", encryption_mode="age")
    assert writer._encryption_mode == "age"


def test_missing_encryption_mode_with_passphrase_raises() -> None:
    """passphrase without encryption_mode raises ValueError."""
    with pytest.raises(ValueError, match="encryption_mode must be specified"):
        _make_writer(passphrase="secret")


def test_invalid_encryption_mode_raises() -> None:
    """Unknown encryption_mode value raises ValueError regardless of passphrase."""
    with pytest.raises(ValueError, match="encryption_mode must be 'age-rt' or 'age'"):
        _make_writer(encryption_mode="pgp")


def test_invalid_encryption_mode_with_passphrase_raises() -> None:
    """Unknown encryption_mode value raises ValueError even when passphrase is set."""
    with pytest.raises(ValueError, match="encryption_mode must be 'age-rt' or 'age'"):
        _make_writer(passphrase="secret", encryption_mode="unknown")


# ---------------------------------------------------------------------------
# Round trips through the handshake and the stub relay
# ---------------------------------------------------------------------------


async def test_age_roundtrip_through_stub_relay() -> None:
    # A full 64 KiB chunk plus a short final chunk exercises age's fixed chunk
    # size and its final-chunk rule.
    payload = bytes(range(256)) * 256 + b"tail-marker"
    assert len(payload) == 65536 + len(b"tail-marker")

    async with ConnectStub(accept_window=5.0) as stub:
        async with _start_pair(stub, writer_passphrase=PASSPHRASE, writer_mode="age", reader_passphrase=PASSPHRASE) as (
            writer,
            reader,
        ):
            received = await _transfer(stub, writer, reader, [payload])

        assert received == payload
        assert payload not in _put_body(stub), "the writer sent plaintext"


async def test_age_rt_roundtrip_through_stub_relay() -> None:
    chunks = [b"first-chunk", b"second-chunk", b"third-chunk"]
    payload = b"".join(chunks)

    async with ConnectStub(accept_window=5.0) as stub:
        async with _start_pair(
            stub,
            writer_passphrase=PASSPHRASE,
            writer_mode="age-rt",
            reader_passphrase=PASSPHRASE,
        ) as (writer, reader):
            received = await _transfer(stub, writer, reader, chunks)

        assert received == payload
        assert payload not in _put_body(stub), "the writer sent plaintext"


@pytest.mark.parametrize("size", [65536, 131072])
async def test_age_roundtrip_exact_chunk_multiple_has_no_empty_final_chunk(size: int) -> None:
    # age >= 1.1.0 and rage reject an empty final chunk after a non-empty payload.
    payload = (bytes(range(256)) * (size // 256))[:size]
    assert len(payload) == size

    async with ConnectStub(accept_window=5.0) as stub:
        async with _start_pair(stub, writer_passphrase=PASSPHRASE, writer_mode="age", reader_passphrase=PASSPHRASE) as (
            writer,
            reader,
        ):
            received = await _transfer(stub, writer, reader, [payload])

        assert received == payload
        body = _put_body(stub)

    # Header ends at the "--- <mac>\n" line; a 16-byte nonce follows, then chunks.
    mac_line_start = body.index(b"\n--- ") + 1
    header_end = body.index(b"\n", mac_line_start) + 1
    encrypted = body[header_end + 16 :]
    assert len(encrypted) == size + (size // 65536) * 16, "trailing empty chunk present"


async def test_wrong_passphrase_raises_data_authentication_error() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        async with _start_pair(
            stub,
            writer_passphrase=PASSPHRASE,
            writer_mode="age-rt",
            reader_passphrase="a different passphrase",
        ) as (writer, reader):
            with pytest.raises(DataAuthenticationError):
                await _transfer(stub, writer, reader, [b"cannot-be-read"])


async def test_bare_value_error_from_decoder_raises_decryption_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def failing_decode(chunks: Any, decoder: Any) -> Any:
        async for _ in chunks:
            raise ValueError("invalid literal for int() with base 10: '\u00b2'")
        yield b""

    monkeypatch.setattr("zebrastream.io._core.aiter_decode_chunks", failing_decode)

    async with ConnectStub(accept_window=5.0) as stub:
        async with _start_pair(stub, writer_passphrase=None, reader_passphrase=PASSPHRASE) as (writer, reader):
            with pytest.raises(DecryptionError) as excinfo:
                await _transfer(stub, writer, reader, [b"anything"])

    assert isinstance(excinfo.value.__cause__, ValueError)


async def test_wrong_passphrase_raises_decryption_error() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        async with _start_pair(
            stub,
            writer_passphrase=PASSPHRASE,
            writer_mode="age-rt",
            reader_passphrase="a different passphrase",
        ) as (writer, reader):
            with pytest.raises(DecryptionError) as excinfo:
                await _transfer(stub, writer, reader, [b"cannot-be-read"])

    assert PASSPHRASE not in str(excinfo.value)
    assert "a different passphrase" not in str(excinfo.value)


async def test_reader_with_passphrase_on_plaintext_stream_raises_decryption_error() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        async with _start_pair(stub, writer_passphrase=None, reader_passphrase=PASSPHRASE) as (writer, reader):
            with pytest.raises(DecryptionError):
                await _transfer(stub, writer, reader, [b"not encrypted at all"])
