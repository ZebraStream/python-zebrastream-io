# SPDX-License-Identifier: MIT
"""Sync wrapper ``auto_confirm=True`` passthrough (offline, against the stub)."""

from __future__ import annotations

import asyncio
import io
from collections.abc import Callable
from typing import Any

import pytest

import zebrastream.io.file as zfile
from tests._common import sync_options, until
from tests.connect_stub import ConnectStub
from zebrastream.io._core import Accept

pytestmark = [pytest.mark.anyio, pytest.mark.usefixtures("fast_timing")]

PATH = "/sync/auto"
TIMEOUT = 20.0


async def _run_pair(
    stub: ConnectStub,
    first: Callable[[], None],
    second: Callable[[], None],
) -> None:
    """Run two sync clients in threads; *first* waits before *second* starts."""
    first_task = asyncio.ensure_future(asyncio.wait_for(asyncio.to_thread(first), TIMEOUT))
    await until(lambda: len(stub.wait_requests) >= 1, timeout=5.0)
    second_task = asyncio.ensure_future(asyncio.wait_for(asyncio.to_thread(second), TIMEOUT))
    await asyncio.gather(first_task, second_task)


async def test_sync_open_confirm_auto_round_trip() -> None:
    payload = b"sync auto payload"
    async with ConnectStub(accept_window=5.0) as stub:
        seen: dict[str, Any] = {}

        def writer_fn() -> None:
            with zfile.open("wb", **sync_options(stub, PATH), params={"who": "writer"}, auto_confirm=True) as w:
                seen["writer"] = w
                w.write(payload)

        def reader_fn() -> None:
            with zfile.open("rb", **sync_options(stub, PATH), params={"who": "reader"}, auto_confirm=True) as r:
                seen["reader"] = r
                seen["data"] = r.read()

        await _run_pair(stub, writer_fn, reader_fn)
        waits = list(stub.wait_requests)
        decisions = list(stub.decision_requests)
        rejects = list(stub.reject_requests)

    assert seen["data"] == payload
    assert [record.confirm for record in waits] == ["auto", "auto"]
    # Both peers were fresh auto waiters: the outcome arrived on the wait,
    # with no decision round trip at all.
    assert decisions == []
    assert rejects == []
    assert seen["reader"].peer_params == {"who": "writer"}
    assert seen["writer"].peer_params == {"who": "reader"}


async def test_sync_reader_writer_classes_accept_confirm_auto() -> None:
    payload = b"sync class auto payload"
    async with ConnectStub(accept_window=5.0) as stub:
        seen: dict[str, Any] = {}

        def writer_fn() -> None:
            with zfile.Writer(**sync_options(stub, PATH), auto_confirm=True) as w:
                seen["writer"] = w
                w.write(payload)

        def reader_fn() -> None:
            with zfile.Reader(**sync_options(stub, PATH), auto_confirm=True) as r:
                seen["reader"] = r
                seen["data"] = r.read()

        await _run_pair(stub, writer_fn, reader_fn)
        waits = list(stub.wait_requests)
        decisions = list(stub.decision_requests)

    assert seen["data"] == payload
    assert [record.confirm for record in waits] == ["auto", "auto"]
    assert decisions == []


async def test_sync_open_cached_accepts_confirm_auto() -> None:
    payload = b"sync cached auto payload"
    async with ConnectStub(accept_window=5.0) as stub:
        seen: dict[str, Any] = {}

        def writer_fn() -> None:
            with zfile.Writer(**sync_options(stub, PATH), auto_confirm=True) as w:
                w.write(payload)

        def cached_fn() -> None:
            with zfile.open_cached("rb", **sync_options(stub, PATH), auto_confirm=True) as cached:
                seen["data"] = cached.read()

        await _run_pair(stub, writer_fn, cached_fn)
        waits = list(stub.wait_requests)
        decisions = list(stub.decision_requests)

    assert seen["data"] == payload
    assert [record.confirm for record in waits] == ["auto", "auto"]
    assert decisions == []


async def test_sync_text_mode_confirm_auto() -> None:
    payload = "sync auto text\n"
    async with ConnectStub(accept_window=5.0) as stub:
        seen: dict[str, Any] = {}

        def writer_fn() -> None:
            with zfile.open("w", **sync_options(stub, PATH), params={"who": "writer"}, auto_confirm=True) as f:
                seen["writer_buffer"] = f.buffer
                f.write(payload)

        def reader_fn() -> None:
            with zfile.open("r", **sync_options(stub, PATH), params={"who": "reader"}, auto_confirm=True) as f:
                seen["reader_buffer"] = f.buffer
                seen["data"] = f.read()

        await _run_pair(stub, writer_fn, reader_fn)
        waits = list(stub.wait_requests)
        decisions = list(stub.decision_requests)

    assert seen["data"] == payload
    assert [record.confirm for record in waits] == ["auto", "auto"]
    assert decisions == []
    assert seen["reader_buffer"].peer_params == {"who": "writer"}
    assert seen["writer_buffer"].peer_params == {"who": "reader"}


async def test_sync_open_text_modes_wrap_and_report_mode() -> None:
    payload = "sync text dispatch\n"
    async with ConnectStub(accept_window=5.0) as stub:
        seen: dict[str, Any] = {}

        def writer_fn() -> None:
            with zfile.open("wt", **sync_options(stub, PATH)) as f:
                seen["writer_kind"] = type(f)
                seen["writer_mode"] = f.mode
                seen["writer_buffer"] = f.buffer
                f.write(payload)

        def reader_fn() -> None:
            with zfile.open("rt", **sync_options(stub, PATH)) as f:
                seen["reader_kind"] = type(f)
                seen["reader_mode"] = f.mode
                seen["data"] = f.read()

        await _run_pair(stub, writer_fn, reader_fn)

    assert seen["writer_kind"] is io.TextIOWrapper
    assert seen["reader_kind"] is io.TextIOWrapper
    assert seen["writer_mode"] == "w"
    assert seen["reader_mode"] == "r"
    assert type(seen["writer_buffer"]) is zfile.Writer
    assert seen["data"] == payload


async def test_sync_open_binary_modes_return_raw_streams() -> None:
    payload = b"sync binary dispatch"
    async with ConnectStub(accept_window=5.0) as stub:
        seen: dict[str, Any] = {}

        def writer_fn() -> None:
            with zfile.open("wb", **sync_options(stub, PATH)) as w:
                seen["writer"] = w
                w.write(payload)

        def reader_fn() -> None:
            with zfile.open("rb", **sync_options(stub, PATH)) as r:
                seen["reader"] = r
                seen["data"] = r.read()

        await _run_pair(stub, writer_fn, reader_fn)

    assert type(seen["writer"]) is zfile.Writer
    assert type(seen["reader"]) is zfile.Reader
    assert seen["data"] == payload


async def test_sync_confirm_auto_liveness_only_offer_bare_accept() -> None:
    """A stale auto wait gets a liveness-only offer and the sync wrapper accepts it bare."""
    payload = b"sync liveness payload"
    async with ConnectStub(accept_window=0.2, keepalive_min=0.05) as stub:
        seen: dict[str, Any] = {}

        def reader_fn() -> None:
            with zfile.open(
                "rb",
                **sync_options(stub, PATH),
                keepalive_interval=30,
                params={"who": "reader"},
                auto_confirm=True,
            ) as r:
                seen["data"] = r.read()

        def writer_fn() -> None:
            with zfile.open(
                "wb",
                **sync_options(stub, PATH),
                keepalive_interval=30,
                params={"who": "writer"},
                auto_confirm=True,
            ) as w:
                w.write(payload)

        reader_task = asyncio.ensure_future(asyncio.wait_for(asyncio.to_thread(reader_fn), TIMEOUT))
        await until(lambda: len(stub.wait_requests) >= 1, timeout=5.0)
        await asyncio.sleep(0.35)  # the reader's auto wait is now stale
        writer_task = asyncio.ensure_future(asyncio.wait_for(asyncio.to_thread(writer_fn), TIMEOUT))
        await asyncio.gather(reader_task, writer_task)
        waits = list(stub.wait_requests)
        decisions = list(stub.decision_requests)
        rejects = list(stub.reject_requests)

    assert seen["data"] == payload
    assert [record.confirm for record in waits] == ["auto", "auto"]
    # Only the stale reader's bare accept was sent; the fresh writer got the
    # outcome directly on its wait.
    assert len(decisions) == 1
    assert decisions[0].role == "reader"
    assert decisions[0].kind == "accept"
    assert decisions[0].body == b""
    assert rejects == []


_OPENERS: list[Any] = [
    pytest.param(lambda kw: zfile.Writer(**kw), id="Writer"),
    pytest.param(lambda kw: zfile.Reader(**kw), id="Reader"),
    pytest.param(lambda kw: zfile.open("wb", **kw), id="open-wb"),
    pytest.param(lambda kw: zfile.open("rb", **kw), id="open-rb"),
    pytest.param(lambda kw: zfile.open("w", **kw), id="open-w"),
    pytest.param(lambda kw: zfile.open("r", **kw), id="open-r"),
    pytest.param(lambda kw: zfile.open_cached("rb", **kw).__enter__(), id="open_cached"),
]


@pytest.mark.parametrize("call", _OPENERS)
async def test_sync_auto_confirm_with_decide_is_value_error_without_request(
    call: Callable[[dict[str, Any]], Any],
) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        with pytest.raises(ValueError, match="a decision needs auto_confirm=False"):
            call({**sync_options(stub, PATH), "auto_confirm": True, "decide": lambda offer: Accept()})
        assert stub.wait_requests == []
        assert stub.decision_request_count == 0


@pytest.mark.parametrize("call", _OPENERS)
async def test_sync_non_bool_auto_confirm_is_type_error_without_request(
    call: Callable[[dict[str, Any]], Any],
) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        with pytest.raises(TypeError, match="auto_confirm must be"):
            call({**sync_options(stub, PATH), "auto_confirm": "bogus"})
        assert stub.wait_requests == []
        assert stub.decision_request_count == 0
