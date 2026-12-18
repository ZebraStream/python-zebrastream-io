# SPDX-License-Identifier: MIT
"""``Reject(reply=...)`` reaches the reject body through the shortcuts and sync open."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest

import zebrastream.io.file as zfile
from tests._common import cancel, sync_options, until
from tests._common import spawn as _spawn
from tests.connect_stub import ConnectStub
from zebrastream.io import _core
from zebrastream.io._core import UNDECIDED_REJECT_MESSAGE, Accept, Offer, Reject
from zebrastream.io._exceptions import PeerRejectedError

pytestmark = [pytest.mark.anyio, pytest.mark.usefixtures("fast_timing")]

PATH = "/reject/reply"


def test_reject_fields_and_reply_defaults() -> None:
    plain = Reject()
    assert plain.message is None
    assert plain.retry_after is None
    assert plain.reply is None
    decided = Reject("no", 7, {"k": "v"})
    assert decided.message == "no"
    assert decided.retry_after == 7
    assert decided.reply == {"k": "v"}
    assert Reject("no", 7, reply={"k": "v"}) == decided


REJECT_CASES = [
    pytest.param(
        Reject("not this one", retry_after=5, reply={"why": "busy", "n": "1"}),
        {"message": "not this one", "retry_after": 5, "reply": {"why": "busy", "n": "1"}},
        {"why": "busy", "n": "1"},
        id="with-reply",
    ),
    pytest.param(
        Reject("not this one"),
        {"message": "not this one"},
        {},
        id="without-reply",
    ),
]


@pytest.mark.parametrize("entry", ["reader", "writer"])
@pytest.mark.parametrize(("reject_decision", "expected_body", "expected_peer_reply"), REJECT_CASES)
async def test_shortcut_decide_reject_reply_reaches_reject_body(
    entry: str,
    reject_decision: Reject,
    expected_body: dict[str, Any],
    expected_peer_reply: dict[str, str],
) -> None:
    payload = b"after the reject"
    other_mode = "write" if entry == "reader" else "read"
    opener = _core.open_reader if entry == "reader" else _core.open_writer

    def decide(offer: Offer) -> Accept | Reject:
        if offer.peer_params.get("n") == "1":
            return reject_decision
        return Accept(reply={"ok": "yes"})

    async with ConnectStub(accept_window=5.0) as stub:

        async def shortcut() -> bytes | None:
            async with opener(
                PATH, decide=decide, **sync_options(stub, params={"who": "shortcut"}, keepalive_interval=0)
            ) as obj:
                if entry == "reader":
                    return await obj.read_all()
                await obj.write(payload)
                return None

        async def first_peer() -> None:
            peer_opener = _core.open_writer if other_mode == "write" else _core.open_reader
            async with peer_opener(PATH, **sync_options(stub, params={"n": "1"}, keepalive_interval=0)):
                pytest.fail("the first peer must be rejected")

        async def second_peer() -> bytes | None:
            if other_mode == "write":
                async with _core.open_writer(
                    PATH, **sync_options(stub, params={"n": "2"}, keepalive_interval=0)
                ) as writer:
                    await writer.write(payload)
                return None
            async with _core.open_reader(PATH, **sync_options(stub, params={"n": "2"}, keepalive_interval=0)) as reader:
                return await reader.read_all()

        first_task = _spawn(first_peer())
        await until(lambda: len(stub.wait_requests) >= 1, timeout=5.0)
        shortcut_task = _spawn(shortcut())
        try:
            with pytest.raises(PeerRejectedError) as info:
                await first_task
            assert info.value.peer_message == reject_decision.message
            assert info.value.peer_reply == expected_peer_reply
            assert len(stub.reject_requests) == 1
            assert stub.reject_requests[0].status == 204
            assert json.loads(stub.reject_requests[0].body) == expected_body
            second_task = _spawn(second_peer())
            try:
                result = await shortcut_task
                peer_result = await second_task
            finally:
                await cancel(second_task)
        finally:
            await cancel(first_task)
            await cancel(shortcut_task)

    data = result if entry == "reader" else peer_result
    assert data == payload


@pytest.mark.parametrize(
    ("reject_decision", "expected_body"),
    [
        pytest.param(
            Reject("not this table", retry_after=3, reply={"from": "sync"}),
            {"message": "not this table", "retry_after": 3, "reply": {"from": "sync"}},
            id="with-reply",
        ),
        pytest.param(Reject("not this table"), {"message": "not this table"}, id="without-reply"),
    ],
)
async def test_sync_open_decide_reject_reply_reaches_reject_body(
    reject_decision: Reject, expected_body: dict[str, Any]
) -> None:
    async with ConnectStub(accept_window=5.0) as stub:
        reader_result: dict[str, Any] = {}

        def decide(offer: Offer) -> Accept | Reject:
            if offer.peer_params.get("n") == "1":
                return reject_decision
            reader_result["peer_params"] = offer.peer_params
            return Accept(reply={"ok": "yes"})

        def reader_thread() -> None:
            with zfile.open(
                "rb",
                stream_path=PATH,
                decide=decide,
                **sync_options(stub, params={"who": "sync-reader"}, keepalive_interval=0),
            ) as r:
                reader_result["data"] = r.read()

        def writer_thread(n: str, data: bytes) -> None:
            with zfile.open(
                "wb",
                stream_path=PATH,
                **sync_options(stub, params={"n": n}, keepalive_interval=0),
            ) as w:
                w.write(data)

        writer_errors: list[BaseException] = []

        def first_writer() -> None:
            try:
                writer_thread("1", b"nope")
            except BaseException as exc:
                writer_errors.append(exc)

        first_task = _spawn(asyncio.to_thread(first_writer))
        await until(lambda: len(stub.wait_requests) >= 1, timeout=5.0)
        reader_task = _spawn(asyncio.to_thread(reader_thread))
        try:
            await first_task
            assert len(writer_errors) == 1
            assert isinstance(writer_errors[0], ConnectionRefusedError)
            assert "not this table" in str(writer_errors[0])
            assert len(stub.reject_requests) == 1
            assert stub.reject_requests[0].status == 204
            assert json.loads(stub.reject_requests[0].body) == expected_body
            second_task = _spawn(asyncio.to_thread(writer_thread, "2", b"second payload"))
            try:
                await second_task
                await reader_task
            finally:
                await cancel(second_task)
        finally:
            await cancel(first_task)
            await cancel(reader_task)

    assert reader_result["data"] == b"second payload"
    assert reader_result["peer_params"] == {"n": "2"}


INVALID_REPLIES = [
    pytest.param({"k": 1}, "reply must map str keys to str values", id="non-str-value"),
    pytest.param({"BAD": "v"}, "reply key 'BAD' is invalid", id="invalid-key"),
    pytest.param({"k": "x" * 5000}, "4096-byte cap", id="over-cap"),
]


@pytest.mark.parametrize("entry", ["reader", "writer"])
@pytest.mark.parametrize(("bad_reply", "error_match"), INVALID_REPLIES)
async def test_shortcut_decide_invalid_reject_reply_behaves_like_offer_reject(
    entry: str,
    bad_reply: dict[str, Any],
    error_match: str,
) -> None:
    other_mode = "write" if entry == "reader" else "read"
    opener = _core.open_reader if entry == "reader" else _core.open_writer

    def decide(offer: Offer) -> Reject:
        return Reject(reply=bad_reply)

    async with ConnectStub(accept_window=5.0) as stub:

        async def shortcut() -> None:
            async with opener(
                PATH, decide=decide, **sync_options(stub, params={"who": "shortcut"}, keepalive_interval=0)
            ):
                pytest.fail("no data phase expected")

        async def first_peer() -> None:
            peer_opener = _core.open_writer if other_mode == "write" else _core.open_reader
            async with peer_opener(PATH, **sync_options(stub, params={"n": "1"}, keepalive_interval=0)):
                pytest.fail("the first peer must be rejected")

        first_task = _spawn(first_peer())
        await until(lambda: len(stub.wait_requests) >= 1, timeout=5.0)
        shortcut_task = _spawn(shortcut())
        try:
            with pytest.raises(ValueError, match=error_match):
                await shortcut_task
            with pytest.raises(PeerRejectedError) as info:
                await first_task
            assert info.value.peer_message == UNDECIDED_REJECT_MESSAGE
            assert len(stub.reject_requests) == 1
            assert stub.reject_requests[0].status == 204
            assert json.loads(stub.reject_requests[0].body) == {"message": UNDECIDED_REJECT_MESSAGE}
        finally:
            await cancel(first_task)
            await cancel(shortcut_task)
