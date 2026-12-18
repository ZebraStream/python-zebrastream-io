# SPDX-License-Identifier: MIT
"""Sync wrapper params/decide support: caller-thread bridge, params and peer maps."""

from __future__ import annotations

import asyncio
import concurrent.futures
import threading
import time
from collections.abc import Callable
from typing import Any, Literal

import pytest

import zebrastream.io.file as zfile
from tests._common import StubThread, sigint_when, sync_options, until, wait_until
from tests.connect_stub import ConnectStub
from zebrastream.io import _core
from zebrastream.io._core import (
    UNDECIDED_REJECT_MESSAGE,
    Accept,
    AsyncReader,
    AsyncWriter,
    ConnectSession,
    Offer,
    Outcome,
    Reject,
)

pytestmark = [pytest.mark.anyio, pytest.mark.usefixtures("fast_timing")]

PATH = "/sync/params"
TIMEOUT = 20.0
API_KEY = "stub-api-key"


def _outcome_with_maps(role: str, peer_params: dict[str, str], peer_reply: dict[str, str]) -> Outcome:
    session = ConnectSession(
        stream_path=PATH,
        url="https://data.example/transfer",
        token="tk_test_token",
        expires_in=60,
        received_at=time.monotonic(),
        session_id="sess-maps",
        peer_params=peer_params,
        peer_reply=peer_reply,
    )
    return Outcome(
        stream_path=PATH,
        session="sess-maps",
        role=role,
        peer_params=peer_params,
        peer_reply=peer_reply,
        transfer=session,
    )


@pytest.mark.parametrize(("role", "cls"), [("reader", AsyncReader), ("writer", AsyncWriter)])
def test_core_peer_maps_are_copies_through_open(role: str, cls: type[Any]) -> None:
    outcome = _outcome_with_maps(role, {"a": "1"}, {"b": "2"})
    obj = cls.open(outcome)
    assert obj.peer_params == {"a": "1"}
    assert obj.peer_reply == {"b": "2"}

    params = obj.peer_params
    params["a"] = "changed"
    reply = obj.peer_reply
    reply["b"] = "changed"
    assert obj.peer_params == {"a": "1"}
    assert obj.peer_reply == {"b": "2"}

    with pytest.raises(AttributeError):
        obj.peer_params = {}  # type: ignore[misc]
    with pytest.raises(AttributeError):
        obj.peer_reply = {}  # type: ignore[misc]


async def test_sync_reader_writer_params_reply_and_peer_maps_after_close() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        seen: dict[str, Any] = {
            "reader_idents": [],
            "writer_idents": [],
            "reader_offer_params": [],
            "writer_offer_params": [],
        }

        def writer_fn() -> None:
            seen["writer_caller"] = threading.get_ident()

            def decide(offer: Offer) -> Accept:
                seen["writer_idents"].append(threading.get_ident())
                seen["writer_offer_params"].append(offer.peer_params)
                return Accept(reply={"from_writer": "yes"})

            with zfile.Writer(
                **sync_options(stub, PATH),
                params={"from": "writer", "n": "2"},
                decide=decide,
            ) as w:
                seen["writer"] = w
                w.write(b"payload")
            seen["writer_after"] = (w.closed, w.peer_params, w.peer_reply)

        def reader_fn() -> None:
            seen["reader_caller"] = threading.get_ident()

            def decide(offer: Offer) -> Accept:
                seen["reader_idents"].append(threading.get_ident())
                seen["reader_offer_params"].append(offer.peer_params)
                return Accept(reply={"from_reader": "ok"})

            with zfile.Reader(
                **sync_options(stub, PATH),
                params={"from": "reader", "n": "1"},
                decide=decide,
            ) as r:
                seen["reader"] = r
                seen["data"] = r.read()
            seen["reader_after"] = (r.closed, r.peer_params, r.peer_reply)

        writer_task = asyncio.ensure_future(asyncio.wait_for(asyncio.to_thread(writer_fn), TIMEOUT))
        await until(lambda: len(stub.wait_requests) >= 1, timeout=5.0)
        reader_task = asyncio.ensure_future(asyncio.wait_for(asyncio.to_thread(reader_fn), TIMEOUT))
        await asyncio.gather(writer_task, reader_task)
        wait_params = [request.params for request in stub.wait_requests]

    assert seen["data"] == b"payload"
    assert seen["reader_idents"] and set(seen["reader_idents"]) == {seen["reader_caller"]}
    assert seen["writer_idents"] and set(seen["writer_idents"]) == {seen["writer_caller"]}
    assert seen["reader_offer_params"] == [{"from": "writer", "n": "2"}]
    assert seen["writer_offer_params"] == [{"from": "reader", "n": "1"}]
    assert {"from": "writer", "n": "2"} in wait_params
    assert {"from": "reader", "n": "1"} in wait_params
    assert seen["reader"].peer_params == {"from": "writer", "n": "2"}
    assert seen["reader"].peer_reply == {"from_writer": "yes"}
    assert seen["writer"].peer_params == {"from": "reader", "n": "1"}
    assert seen["writer"].peer_reply == {"from_reader": "ok"}
    assert seen["reader_after"] == (True, {"from": "writer", "n": "2"}, {"from_writer": "yes"})
    assert seen["writer_after"] == (True, {"from": "reader", "n": "1"}, {"from_reader": "ok"})


async def test_sync_reader_decide_rejects_first_writer_then_accepts_second() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        seen: dict[str, Any] = {"decided": [], "idents": [], "w2_offer_params": [], "excs": []}

        def reader_thread() -> None:
            seen["caller"] = threading.get_ident()

            def decide(offer: Offer) -> Accept | Reject:
                seen["idents"].append(threading.get_ident())
                seen["decided"].append(offer.peer_params)
                if offer.peer_params.get("table") != "allowed":
                    return Reject("table not allowed")
                return Accept(reply={"ok": "yes"})

            with zfile.open(
                "rb",
                **sync_options(stub, PATH),
                params={"role": "sync-reader"},
                decide=decide,
            ) as r:
                seen["reader"] = r
                seen["data"] = r.read()

        def writer_thread(table: str, payload: bytes, reply: dict[str, str] | None = None) -> None:
            def decide(offer: Offer) -> Accept:
                seen["w2_offer_params"].append(offer.peer_params)
                return Accept(reply=reply)

            try:
                with zfile.open(
                    "wb",
                    **sync_options(stub, PATH),
                    params={"table": table},
                    decide=decide,
                ) as w:
                    seen["writer"] = w
                    w.write(payload)
            except Exception as exc:
                seen["excs"].append(exc)

        # First writer waits first, so its accept is held and sees the rejection.
        t_w1 = asyncio.ensure_future(asyncio.wait_for(asyncio.to_thread(writer_thread, "secret", b"nope"), TIMEOUT))
        await until(lambda: len(stub.wait_requests) >= 1, timeout=5.0)
        t_r = asyncio.ensure_future(asyncio.wait_for(asyncio.to_thread(reader_thread), TIMEOUT))
        await t_w1
        assert len(seen["excs"]) == 1
        first_exc = seen["excs"].pop()
        assert isinstance(first_exc, ConnectionRefusedError)
        assert "rejected" in str(first_exc).lower()
        t_w2 = asyncio.ensure_future(
            asyncio.wait_for(
                asyncio.to_thread(writer_thread, "allowed", b"second writer data", {"writer": "2"}),
                TIMEOUT,
            )
        )
        await t_w2
        await t_r
        reader = seen["reader"]
        writer = seen["writer"]
        reader_after = (reader.closed, reader.peer_params, reader.peer_reply)
        writer_after = (writer.closed, writer.peer_params, writer.peer_reply)
        reject_messages = [record.message for record in stub.reject_requests]
        accept_requests = list(stub.accept_requests)

    assert seen["data"] == b"second writer data"
    assert seen["decided"] == [{"table": "secret"}, {"table": "allowed"}]
    assert seen["idents"] and set(seen["idents"]) == {seen["caller"]}
    assert reject_messages == ["table not allowed"]
    assert accept_requests
    assert seen["w2_offer_params"] == [{"role": "sync-reader"}, {"role": "sync-reader"}]
    assert reader_after == (True, {"table": "allowed"}, {"writer": "2"})
    assert writer_after == (True, {"role": "sync-reader"}, {"ok": "yes"})


async def test_sync_text_mode_peer_maps_on_buffer() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        seen: dict[str, Any] = {}

        def writer_fn() -> None:
            with zfile.open(
                "w",
                **sync_options(stub, PATH),
                params={"from": "writer", "n": "2"},
                decide=lambda offer: Accept(reply={"from_writer": "yes"}),
            ) as f:
                seen["writer_buffer"] = f.buffer
                seen["writer_open_maps"] = (f.buffer.peer_params, f.buffer.peer_reply)
                f.write("text payload")
            seen["writer_after_maps"] = (f.buffer.peer_params, f.buffer.peer_reply)

        def reader_fn() -> None:
            with zfile.open(
                "r",
                **sync_options(stub, PATH),
                params={"from": "reader", "n": "1"},
                decide=lambda offer: Accept(reply={"from_reader": "ok"}),
            ) as f:
                seen["reader_buffer"] = f.buffer
                seen["reader_open_maps"] = (f.buffer.peer_params, f.buffer.peer_reply)
                seen["data"] = f.read()
            seen["reader_after_maps"] = (f.buffer.peer_params, f.buffer.peer_reply)

        writer_task = asyncio.ensure_future(asyncio.wait_for(asyncio.to_thread(writer_fn), TIMEOUT))
        await until(lambda: len(stub.wait_requests) >= 1, timeout=5.0)
        reader_task = asyncio.ensure_future(asyncio.wait_for(asyncio.to_thread(reader_fn), TIMEOUT))
        await asyncio.gather(writer_task, reader_task)
        wait_params = [request.params for request in stub.wait_requests]

    assert seen["data"] == "text payload"
    assert {"from": "writer", "n": "2"} in wait_params
    assert {"from": "reader", "n": "1"} in wait_params
    reader_maps = ({"from": "writer", "n": "2"}, {"from_writer": "yes"})
    writer_maps = ({"from": "reader", "n": "1"}, {"from_reader": "ok"})
    assert seen["reader_open_maps"] == reader_maps
    assert seen["reader_after_maps"] == reader_maps
    assert seen["writer_open_maps"] == writer_maps
    assert seen["writer_after_maps"] == writer_maps
    assert seen["reader_buffer"].peer_params == reader_maps[0]
    assert seen["reader_buffer"].peer_reply == reader_maps[1]
    assert seen["writer_buffer"].peer_params == writer_maps[0]
    assert seen["writer_buffer"].peer_reply == writer_maps[1]


async def test_late_decide_rewaits_and_accepts_next_offer() -> None:
    """A decide slower than the decision window loses the offer and re-waits."""
    async with ConnectStub(accept_window=1.0) as stub:
        seen: dict[str, Any] = {"decided": [], "idents": [], "remaining": [], "late_remaining": None}
        payload = b"second offer payload"

        def reader_fn() -> None:
            seen["caller"] = threading.get_ident()

            def decide(offer: Offer) -> Accept:
                seen["idents"].append(threading.get_ident())
                seen["decided"].append(offer.peer_params)
                seen["remaining"].append(offer.remaining())
                if len(seen["decided"]) == 1:
                    time.sleep(2.5)
                    seen["late_remaining"] = offer.remaining()
                return Accept()

            with zfile.open("rb", **sync_options(stub, PATH), params={"role": "reader"}, decide=decide) as r:
                seen["reader"] = r
                seen["data"] = r.read()

        def writer_fn() -> None:
            with zfile.open("wb", **sync_options(stub, PATH), params={"role": "writer"}) as w:
                seen["writer"] = w
                w.write(payload)

        writer_task = asyncio.ensure_future(asyncio.wait_for(asyncio.to_thread(writer_fn), TIMEOUT))
        await until(lambda: len(stub.wait_requests) >= 1, timeout=5.0)
        reader_task = asyncio.ensure_future(asyncio.wait_for(asyncio.to_thread(reader_fn), TIMEOUT))
        await asyncio.gather(writer_task, reader_task)
        wait_count = len(stub.wait_requests)
        reader = seen["reader"]

    assert seen["data"] == payload
    assert seen["decided"] == [{"role": "writer"}, {"role": "writer"}]
    assert seen["idents"] and set(seen["idents"]) == {seen["caller"]}
    assert len(seen["remaining"]) == 2
    assert all(0.0 <= value <= 1.0 for value in seen["remaining"])
    assert seen["remaining"][0] > 0.0
    assert seen["remaining"][1] > 0.0
    assert seen["late_remaining"] == 0.0
    assert wait_count >= 4, "both peers must wait again after the lost session"
    assert reader.peer_params == {"role": "writer"}


async def _reader_meets_rejecting_peer(stub: ConnectStub, decide: Callable[[Offer], Any]) -> tuple[Any, dict[str, Any]]:
    """Run a sync Reader whose decide fails; return (caught exception, peer wait result)."""
    caught: dict[str, Any] = {}

    def reader_fn() -> None:
        try:
            zfile.Reader(**sync_options(stub, PATH), decide=decide)
        except BaseException as exc:
            caught["exc"] = exc

    reader_task = asyncio.ensure_future(asyncio.wait_for(asyncio.to_thread(reader_fn), TIMEOUT))
    await until(lambda: len(stub.wait_requests) >= 1, timeout=5.0)
    peer = stub.peer("writer", PATH, keepalive=0, confirm="manual")
    peer_result = await asyncio.wait_for(peer.wait(), TIMEOUT)
    await reader_task
    return caught.get("exc"), peer_result


@pytest.mark.parametrize(
    "exc_factory",
    [
        pytest.param(lambda: RuntimeError("decide failed"), id="RuntimeError"),
        pytest.param(lambda: StopIteration("decide stopped"), id="StopIteration"),
        pytest.param(lambda: concurrent.futures.CancelledError("decide cancelled"), id="CancelledError"),
    ],
)
async def test_exception_in_decide_propagates_and_peer_is_rejected(
    exc_factory: Callable[[], Exception],
) -> None:
    boom = exc_factory()

    def decide(offer: Offer) -> Accept | Reject:
        raise boom

    async with ConnectStub(accept_window=5.0) as stub:
        caught, peer_result = await _reader_meets_rejecting_peer(stub, decide)
        reject_messages = [record.message for record in stub.reject_requests]
        accept_requests = list(stub.accept_requests)

    assert caught is boom
    assert peer_result["type"].endswith("rejected")
    assert accept_requests == []
    assert reject_messages == [UNDECIDED_REJECT_MESSAGE]


async def test_none_decide_return_raises_typeerror_and_peer_is_rejected() -> None:
    def decide(offer: Offer) -> Any:
        return None

    async with ConnectStub(accept_window=5.0) as stub:
        caught, peer_result = await _reader_meets_rejecting_peer(stub, decide)
        reject_messages = [record.message for record in stub.reject_requests]
        accept_requests = list(stub.accept_requests)

    assert isinstance(caught, TypeError)
    assert "Accept or Reject" in str(caught)
    assert peer_result["type"].endswith("rejected")
    assert accept_requests == []
    assert reject_messages == [UNDECIDED_REJECT_MESSAGE]


async def test_awaitable_decide_return_raises_typeerror_and_peer_is_rejected() -> None:
    async def later() -> Accept:
        return Accept()

    def decide(offer: Offer) -> Any:
        return later()

    async with ConnectStub(accept_window=5.0) as stub:
        caught, peer_result = await _reader_meets_rejecting_peer(stub, decide)
        reject_messages = [record.message for record in stub.reject_requests]
        accept_requests = list(stub.accept_requests)

    assert isinstance(caught, TypeError)
    assert "awaitable" in str(caught)
    assert peer_result["type"].endswith("rejected")
    assert accept_requests == []
    assert reject_messages == [UNDECIDED_REJECT_MESSAGE]


@pytest.mark.parametrize(
    "call",
    [
        lambda kw: zfile.Writer(**kw),
        lambda kw: zfile.Reader(**kw),
        lambda kw: zfile.open("wb", **kw),
        lambda kw: zfile.open("rb", **kw),
        lambda kw: zfile.open("w", **kw),
        lambda kw: zfile.open("r", **kw),
        lambda kw: zfile.open_cached("rb", **kw).__enter__(),
    ],
    ids=["Writer", "Reader", "open-wb", "open-rb", "open-w", "open-r", "open_cached"],
)
async def test_coroutine_decide_is_rejected_before_any_request(call: Callable[[dict[str, Any]], Any]) -> None:
    async def decide(offer: Offer) -> Accept:
        return Accept()

    async with ConnectStub(accept_window=5.0) as stub:
        with pytest.raises(TypeError, match="decide"):
            call({**sync_options(stub, PATH), "decide": decide})
        assert stub.wait_requests == []


def test_async_callable_object_decide_is_rejected_before_any_request() -> None:
    class AsyncDecide:
        async def __call__(self, offer: Offer) -> Accept:
            return Accept()

    with pytest.raises(TypeError, match="decide"):
        zfile.Reader(
            stream_path=PATH,
            connect_api_url="http://127.0.0.1:1/v0",
            decide=AsyncDecide(),
        )


async def test_open_cached_forwards_params_and_decide() -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        writer_state: dict[str, Any] = {}
        seen: list[dict[str, str]] = []

        def writer_fn() -> None:
            with zfile.Writer(
                **sync_options(stub, PATH),
                params={"from": "writer"},
                decide=lambda offer: Accept(reply={"w": "1"}),
            ) as w:
                writer_state["writer"] = w
                w.write(b"cached payload")

        def decide(offer: Offer) -> Accept:
            seen.append(offer.peer_params)
            return Accept(reply={"r": "1"})

        def cached_fn() -> bytes:
            with zfile.open_cached(
                "rb",
                **sync_options(stub, PATH),
                params={"from": "cached-reader"},
                decide=decide,
            ) as cached:
                data: bytes = cached.read()
                return data

        writer_task = asyncio.ensure_future(asyncio.wait_for(asyncio.to_thread(writer_fn), TIMEOUT))
        await until(lambda: len(stub.wait_requests) >= 1, timeout=5.0)
        cached_task = asyncio.ensure_future(asyncio.wait_for(asyncio.to_thread(cached_fn), TIMEOUT))
        data = await cached_task
        await writer_task
        writer = writer_state["writer"]
        wait_params = [request.params for request in stub.wait_requests]

    assert data == b"cached payload"
    assert seen == [{"from": "writer"}]
    assert writer.peer_params == {"from": "cached-reader"}
    assert writer.peer_reply == {"r": "1"}
    assert {"from": "cached-reader"} in wait_params
    assert {"from": "writer"} in wait_params


# ---------------------------------------------------------------------------
# SIGINT / BaseException inside a sync decide
# ---------------------------------------------------------------------------


def _start_peer_when_client_waits(
    stub_thread: StubThread,
    stub: ConnectStub,
    *,
    peer_role: Literal["reader", "writer"] = "writer",
) -> tuple[threading.Thread, list[Any]]:
    peer_future: list[Any] = []

    def run() -> None:
        assert wait_until(lambda: len(stub.wait_requests) >= 1, timeout=5)
        peer = stub.peer(peer_role, PATH, keepalive=0, confirm="manual")
        peer_future.append(stub_thread.submit(peer.wait()))

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread, peer_future


def _client_kwargs(url: str, decide: Callable[[Offer], Accept]) -> dict[str, Any]:
    return {
        "stream_path": PATH,
        "access_token": API_KEY,
        "connect_api_url": url,
        "connect_timeout": None,
        "keepalive_interval": 1,
        "decide": decide,
    }


@pytest.mark.parametrize(
    ("opener", "peer_role"),
    [
        pytest.param(lambda kw: zfile.Reader(**kw), "writer", id="Reader"),
        pytest.param(lambda kw: zfile.open_cached("rb", **kw).__enter__(), "writer", id="open_cached-rb"),
        pytest.param(lambda kw: zfile.open("r", **kw), "writer", id="open-r"),
        pytest.param(lambda kw: zfile.open("w", **kw), "reader", id="open-w"),
    ],
)
def test_ctrl_c_inside_decide_withdraws_offer_within_two_seconds(
    opener: Callable[[dict[str, Any]], Any],
    peer_role: Literal["reader", "writer"],
) -> None:
    with StubThread(accept_window=10.0, keepalive_min=0.2) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        decide_started = threading.Event()

        def decide(offer: Offer) -> Accept:
            decide_started.set()
            time.sleep(10)
            return Accept()

        peer_thread, peer_future = _start_peer_when_client_waits(stub_thread, stub, peer_role=peer_role)
        sigint_when(decide_started.is_set)

        start = time.monotonic()
        with pytest.raises(KeyboardInterrupt):
            opener(_client_kwargs(stub.connect_api_url, decide))
        elapsed = time.monotonic() - start

        assert elapsed < 2.0, f"Ctrl-C took {elapsed:.1f}s to propagate"
        assert wait_until(lambda: bool(stub.reject_requests) and stub.reject_requests[-1].status == 204), (
            "the undecided offer was not withdrawn"
        )
        assert stub.reject_requests[-1].message == _core.WITHDRAWAL_MESSAGE
        assert stub.accept_requests == []

        peer_thread.join(5)
        assert peer_future, "the peer never received a decision result"
        result = peer_future[0].result(timeout=2)
        assert result["type"].endswith("rejected")


class _CustomBaseException(BaseException):
    """A BaseException that is neither KeyboardInterrupt nor SystemExit."""


@pytest.mark.parametrize(
    "boom_factory",
    [
        pytest.param(lambda: SystemExit(7), id="SystemExit"),
        pytest.param(lambda: GeneratorExit("decide exited"), id="GeneratorExit"),
        pytest.param(lambda: _CustomBaseException("decide aborted"), id="custom-BaseException"),
    ],
)
def test_system_exit_inside_decide_propagates_and_withdraws_offer(
    boom_factory: Callable[[], BaseException],
) -> None:
    with StubThread(accept_window=10.0, keepalive_min=0.2) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        boom = boom_factory()

        def decide(offer: Offer) -> Accept:
            raise boom

        peer_thread, peer_future = _start_peer_when_client_waits(stub_thread, stub)

        start = time.monotonic()
        with pytest.raises(type(boom)) as info:
            zfile.Reader(**_client_kwargs(stub.connect_api_url, decide))
        elapsed = time.monotonic() - start

        assert info.value is boom
        if isinstance(boom, SystemExit):
            assert boom.code == 7
        assert elapsed < 2.0, f"{type(boom).__name__} took {elapsed:.1f}s to propagate"
        assert wait_until(lambda: bool(stub.reject_requests) and stub.reject_requests[-1].status == 204), (
            "the undecided offer was not withdrawn"
        )
        assert stub.reject_requests[-1].message == _core.WITHDRAWAL_MESSAGE
        assert stub.accept_requests == []

        peer_thread.join(5)
        assert peer_future, "the peer never received a decision result"
        result = peer_future[0].result(timeout=2)
        assert result["type"].endswith("rejected")
