# SPDX-License-Identifier: MIT
"""``AsyncWriter.open`` / ``AsyncReader.open``: the data phase straight from an ``Outcome``.

The Connect handshake is run once through the stub's raw peers to obtain real
transfers; the objects under test never touch the Connect API.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from typing import Any

import pytest

from tests._staged_helpers import outcome_from_url, pair_dispatches
from tests.connect_stub import ConnectStub
from zebrastream.io import _core as core
from zebrastream.io._core import AsyncReader, AsyncWriter, ConnectSession, Outcome
from zebrastream.io._exceptions import (
    ConnectionFailedError,
    NotStartedError,
    ProtocolError,
    StreamClosedError,
)

pytestmark = pytest.mark.anyio

PATH = "staged-open/stream"


async def _outcomes(stub: ConnectStub) -> tuple[Outcome, Outcome]:
    """Run one handshake; return ``(reader_outcome, writer_outcome)``."""
    reader_dispatch, writer_dispatch = await pair_dispatches(stub, PATH)
    outcomes = []
    for role, dispatch in (("reader", reader_dispatch), ("writer", writer_dispatch)):
        transfer = dispatch["transfer"]
        outcomes.append(
            outcome_from_url(
                str(transfer["url"]),
                role,  # type: ignore[arg-type]
                token=str(transfer["access_token"]),
                expires_in=int(transfer["expires_in"]),
                stream_path=PATH,
                session="s",
            )
        )
    return outcomes[0], outcomes[1]


async def _roundtrip(
    reader_outcome: Outcome,
    writer_outcome: Outcome,
    payload: bytes,
    **options: Any,
) -> bytes:
    async def send() -> None:
        async with AsyncWriter.open(writer_outcome, **options) as w:
            await w.write(payload)

    async def receive() -> bytes:
        async with AsyncReader.open(reader_outcome, passphrase=options.get("passphrase")) as r:
            return await r.read_all()

    _, data = await asyncio.wait_for(asyncio.gather(send(), receive()), 15)
    return data


@pytest.mark.parametrize("use_start", [False, True])
async def test_roundtrip_without_connect(use_start: bool) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        reader_outcome, writer_outcome = await _outcomes(stub)
        waits = len(stub.wait_requests)
        decisions = len(stub.decision_requests)

        if use_start:
            writer = AsyncWriter.open(writer_outcome)
            reader = AsyncReader.open(reader_outcome)
            await writer.start()
            await reader.start()
            await writer.write(b"hello-open")
            await asyncio.wait_for(writer.stop(), 10)
            assert await asyncio.wait_for(reader.read_all(), 10) == b"hello-open"
            await reader.stop()
        else:
            assert await _roundtrip(reader_outcome, writer_outcome, b"hello-open") == b"hello-open"

        assert len(stub.wait_requests) == waits
        assert len(stub.decision_requests) == decisions


async def test_age_rt_roundtrip() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        reader_outcome, writer_outcome = await _outcomes(stub)
        data = await _roundtrip(
            reader_outcome,
            writer_outcome,
            b"secret-payload",
            passphrase="pw",
            encryption_mode="age-rt",
        )
        assert data == b"secret-payload"
        # What the stub relayed is ciphertext.
        assert len(stub.data_requests) == 2


async def test_role_mismatch_is_value_error() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        reader_outcome, writer_outcome = await _outcomes(stub)
        with pytest.raises(ValueError, match="role"):
            AsyncWriter.open(reader_outcome)
        with pytest.raises(ValueError, match="role"):
            AsyncReader.open(writer_outcome)


async def test_no_transfer_is_value_error() -> None:
    outcome = Outcome(stream_path=PATH, session="s", role="writer")
    with pytest.raises(ValueError, match="transfer"):
        AsyncWriter.open(outcome)
    with pytest.raises(ValueError, match="transfer"):
        AsyncReader.open(Outcome(stream_path=PATH, session="s", role="reader"))


@pytest.mark.parametrize("cls", [AsyncWriter, AsyncReader])
async def test_expired_transfer_fails_before_any_request(cls: Any) -> None:
    role = "writer" if cls is AsyncWriter else "reader"
    async with ConnectStub(accept_window=5.0) as stub:
        session = ConnectSession(
            stream_path=PATH,
            url=stub.connect_api_url + "/data/never",
            token="tk_expired",
            expires_in=1,
            received_at=time.monotonic() - 100,
        )
        outcome = Outcome(stream_path=PATH, session="s", role=role, transfer=session)
        with pytest.raises(ConnectionFailedError):
            cls.open(outcome)
        assert not stub.data_requests
        assert not stub.wait_requests


async def test_near_expiry_uses_module_margin(monkeypatch: pytest.MonkeyPatch) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        _, writer_outcome = await _outcomes(stub)
        monkeypatch.setattr(core, "TRANSFER_START_MARGIN", 10_000)
        with pytest.raises(ConnectionFailedError):
            AsyncWriter.open(writer_outcome)


async def test_option_validation_is_the_constructors() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        _, writer_outcome = await _outcomes(stub)
        with pytest.raises(ValueError, match="encryption_mode"):
            AsyncWriter.open(writer_outcome, passphrase="pw")
        with pytest.raises(ValueError, match="transfer_buffer_multiplier"):
            AsyncWriter.open(writer_outcome, transfer_buffer_multiplier=0)


@pytest.mark.parametrize("cls", [AsyncWriter, AsyncReader])
async def test_abort_on_opened_object(cls: Any) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        reader_outcome, writer_outcome = await _outcomes(stub)
        outcome = writer_outcome if cls is AsyncWriter else reader_outcome
        waits = len(stub.wait_requests)
        decisions = len(stub.decision_requests)

        # Never started: abort is a no-op withdrawal-wise and idempotent.
        obj = cls.open(outcome)
        await obj.abort()
        await obj.abort()

        # Started, then aborted from the context body.
        obj = cls.open(outcome)
        with pytest.raises(RuntimeError, match="boom"):
            async with obj:
                raise RuntimeError("boom")
        assert obj._closed

        assert len(stub.wait_requests) == waits
        assert len(stub.decision_requests) == decisions


@pytest.mark.parametrize("cls", [AsyncWriter, AsyncReader])
@pytest.mark.parametrize("close", ["stop", "abort"])
@pytest.mark.parametrize("use_aenter", [False, True])
async def test_start_after_close_raises_without_request(cls: Any, close: str, use_aenter: bool) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        reader_outcome, writer_outcome = await _outcomes(stub)
        outcome = writer_outcome if cls is AsyncWriter else reader_outcome
        waits = len(stub.wait_requests)

        obj = cls.open(outcome)
        with contextlib.suppress(ProtocolError):  # reader.stop() before start reports a missing EOF
            await getattr(obj, close)()
        with pytest.raises(StreamClosedError):
            if use_aenter:
                await obj.__aenter__()
            else:
                await obj.start()
        assert not stub.data_requests
        assert len(stub.wait_requests) == waits


@pytest.mark.parametrize("block_size", [0, -1, -4096])
async def test_reader_block_size_must_be_positive_before_any_request(block_size: int) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        reader_outcome, _ = await _outcomes(stub)
        waits = len(stub.wait_requests)
        decisions = len(stub.decision_requests)
        with pytest.raises(ValueError, match="block_size"):
            AsyncReader.open(reader_outcome, block_size=block_size)
        assert not stub.data_requests
        assert len(stub.wait_requests) == waits
        assert len(stub.decision_requests) == decisions


@pytest.mark.parametrize(
    ("method", "args"),
    [
        ("read_fixed_block", (1,)),
        ("read_variable_block", (1,)),
        ("read_all", ()),
    ],
)
async def test_read_before_start_raises_not_started(method: str, args: tuple[int, ...]) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        reader_outcome, _ = await _outcomes(stub)
        reader = AsyncReader.open(reader_outcome)
        with pytest.raises(NotStartedError):
            await asyncio.wait_for(getattr(reader, method)(*args), 1)
        assert not stub.data_requests
        await reader.abort()


@pytest.mark.parametrize("cls", [AsyncWriter, AsyncReader])
async def test_errors_report_outcome_connect_api_url(cls: Any) -> None:
    role = "writer" if cls is AsyncWriter else "reader"
    url = "https://connect.example.invalid/v0"
    session = ConnectSession(
        stream_path=PATH,
        url="https://connect.example.invalid/v0/data/never",
        token="tk_expired",
        expires_in=1,
        received_at=time.monotonic() - 100,
    )
    outcome = Outcome(stream_path=PATH, session="s", role=role, transfer=session, connect_api_url=url)
    with pytest.raises(ConnectionFailedError) as info:
        cls.open(outcome)
    assert info.value.connect_api_url == url

    fresh = ConnectSession(stream_path=PATH, url=session.url, token="tk", expires_in=60, received_at=time.monotonic())
    obj = cls.open(Outcome(stream_path=PATH, session="s", role=role, transfer=fresh, connect_api_url=url))
    assert obj._connect_api_url == url


@pytest.mark.parametrize("cls", [AsyncWriter, AsyncReader])
async def test_same_outcome_cannot_be_opened_twice(cls: Any) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        reader_outcome, writer_outcome = await _outcomes(stub)
        outcome = writer_outcome if cls is AsyncWriter else reader_outcome

        first = cls.open(outcome)
        second = cls.open(outcome)
        await first.start()
        requests = len(stub.data_requests)
        with pytest.raises(ValueError, match="single use"):
            cls.open(outcome)
        with pytest.raises(ValueError, match="single use"):
            await second.start()
        await first.abort()
        with pytest.raises(ValueError, match="single use"):
            cls.open(outcome)
        await second.abort()
        assert len(stub.data_requests) == requests
