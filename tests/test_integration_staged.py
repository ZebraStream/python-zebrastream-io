# SPDX-License-Identifier: MIT
"""Live integration tests for the staged Connect API against the real relay.

The tests use the private async staged API in ``zebrastream.io._core`` and
connect to the real ZebraStream relay.  They are selected by the ``integration``
marker and deselected in the default offline run; ``poe test-live-fast`` runs
them with the other fast live tests.

Required environment variables (see ``tests/integration_config.py``):

- ``_ZEBRASTREAM_TEST_STREAM_PATH_PREFIX``: base stream path including the
  userspace; each test appends a unique suffix under it.
- ``_ZEBRASTREAM_TEST_WRITE_TOKEN``: write-scope access token.
- ``_ZEBRASTREAM_TEST_READ_TOKEN``: read-scope access token.

Optional:

- ``_ZEBRASTREAM_TEST_CONNECT_URL``: opaque Connect API endpoint prefix
  (including ``/v0`` when the deployment uses one).
- ``_ZEBRASTREAM_TEST_CONNECT_TIMEOUT``: connection timeout in seconds.

Without the required variables the tests skip from the shared helpers.
"""

from __future__ import annotations

import asyncio
import threading
from functools import partial
from typing import Any

import pytest

import zebrastream.io._core as _core
import zebrastream.io.file as zsfile
from tests._common import cancel, spawn
from tests._staged_helpers import make_connector, staged_peer
from tests.integration_config import (
    connect_kwargs,
    read_token,
    unique_stream_path,
    write_token,
)
from zebrastream.io._core import (
    Accept,
    AsyncReader,
    Offer,
    Outcome,
    Reject,
)
from zebrastream.io._exceptions import PeerRejectedError

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("integration_rate_limit_delay")]

TIMEOUT_SECONDS = 60

_spawn = partial(spawn, timeout=TIMEOUT_SECONDS)


@pytest.mark.anyio
async def test_staged_round_trip_params_and_reply() -> None:
    """Staged peers exchange params and replies, then round-trip the payload."""
    stream_path = unique_stream_path("staged-round-trip")
    reader_token = read_token()
    writer_token = write_token()
    payload = b"hello from staged integration round trip"

    reader_params = {"who": "reader", "n": "1"}
    writer_params = {"who": "writer"}
    reader_reply = {"from": "reader"}
    writer_reply = {"from": "writer"}

    t_r = _spawn(
        staged_peer(
            make_connector(stream_path, "read", reader_token, params=reader_params, **connect_kwargs()),
            "read",
            reply=reader_reply,
        )
    )
    # Start one side first and space the second Connect call (rate limits).
    await asyncio.sleep(1)
    t_w = _spawn(
        staged_peer(
            make_connector(stream_path, "write", writer_token, params=writer_params, **connect_kwargs()),
            "write",
            reply=writer_reply,
            payload=payload,
        )
    )
    try:
        (out_r, data), (out_w, _) = await asyncio.gather(t_r, t_w)
    finally:
        await cancel(t_r)
        await cancel(t_w)

    assert out_r.peer_params == writer_params
    assert out_r.peer_reply == writer_reply
    assert out_w.peer_params == reader_params
    assert out_w.peer_reply == reader_reply
    assert data == payload


@pytest.mark.anyio
async def test_confirm_auto_dispatch_on_wait_and_manual_peer_reply() -> None:
    """An auto reader gets a dispatched outcome on its wait and the manual writer's reply.

    A conforming relay answers a fresh auto wait with the dispatched outcome
    and a stale one with a liveness-only offer (bare accept); the reader
    handles both paths.  If the relay predates ``confirm=auto`` it answers the
    wait with HTTP 422; this test then fails rather than skipping silently.
    """
    stream_path = unique_stream_path("staged-auto-reader")
    reader_token = read_token()
    writer_token = write_token()
    payload = b"hello from staged auto integration round trip"
    reader_params = {"who": "reader", "n": "2"}
    writer_params = {"who": "writer"}
    writer_reply = {"from": "writer"}

    async def reader() -> tuple[Outcome, bytes]:
        connector = make_connector(stream_path, "read", reader_token, params=reader_params, **connect_kwargs())
        answer = await connector.wait(auto_confirm=True)
        if isinstance(answer, Offer):
            # Stale auto wait: liveness-only offer.  A non-conforming server
            # could send a full offer; a bare accept handles that too.
            assert answer.liveness_only, "a conforming server offers only a stale auto peer"
            async with answer:
                outcome = await answer.accept()
        else:
            outcome = answer
        assert isinstance(outcome, Outcome)
        async with AsyncReader.open(outcome) as r:
            return outcome, await r.read_all()

    t_r = _spawn(reader())
    await asyncio.sleep(1)
    t_w = _spawn(
        staged_peer(
            make_connector(stream_path, "write", writer_token, params=writer_params, **connect_kwargs()),
            "write",
            reply=writer_reply,
            payload=payload,
        )
    )
    try:
        (out_r, data), (out_w, _) = await asyncio.gather(t_r, t_w)
    finally:
        await cancel(t_r)
        await cancel(t_w)

    assert out_r.role == "reader"
    assert out_w.role == "writer"
    assert out_r.peer_params == writer_params
    assert out_r.peer_reply == writer_reply
    assert out_w.peer_params == reader_params
    assert data == payload


@pytest.mark.anyio
async def test_shortcut_decide_rejects_first_writer_accepts_second() -> None:
    """A shortcut ``decide`` rejects the first writer and accepts the second."""
    stream_path = unique_stream_path("staged-shortcut-decide")
    reader_token = read_token()
    writer_token = write_token()
    payload = b"second writer data"
    decided: list[dict[str, str]] = []

    def decide(offer: Offer) -> Accept | Reject:
        decided.append(offer.peer_params)
        if offer.peer_params.get("table") != "allowed":
            return Reject("table not allowed")
        return Accept(reply={"ok": "yes"})

    async def reader() -> bytes:
        async with _core.open_reader(
            stream_path,
            decide=decide,
            access_token=reader_token,
            **connect_kwargs(),
        ) as r:
            return await r.read_all()

    # First writer waits first, so it is rejected by the reader's decide.
    t_w1 = _spawn(
        staged_peer(
            make_connector(stream_path, "write", writer_token, params={"table": "secret"}, **connect_kwargs()),
            "write",
            payload=b"nope",
        )
    )
    await asyncio.sleep(1)
    t_r = _spawn(reader())
    try:
        with pytest.raises(PeerRejectedError) as info:
            await t_w1
        assert "table not allowed" in str(info.value)
        assert decided == [{"table": "secret"}]
        t_w2 = _spawn(
            staged_peer(
                make_connector(stream_path, "write", writer_token, params={"table": "allowed"}, **connect_kwargs()),
                "write",
                payload=payload,
            )
        )
        try:
            out_w2, _ = await t_w2
            assert await t_r == payload
        finally:
            await cancel(t_w2)
    finally:
        await cancel(t_r)
        await cancel(t_w1)

    assert decided == [{"table": "secret"}, {"table": "allowed"}]
    assert out_w2.peer_reply == {"ok": "yes"}


@pytest.mark.anyio
async def test_sync_decide_rejects_first_writer_accepts_second() -> None:
    """A sync ``decide`` rejects the first writer and accepts the second."""
    stream_path = unique_stream_path("staged-sync-decide")
    reader_token = read_token()
    writer_token = write_token()
    payload = b"second writer data"
    kwargs = connect_kwargs()
    kwargs.setdefault("connect_timeout", TIMEOUT_SECONDS)

    def reader_thread() -> dict[str, Any]:
        caller = threading.get_ident()
        idents: list[int] = []
        decided: list[dict[str, str]] = []

        def decide(offer: Offer) -> Accept | Reject:
            idents.append(threading.get_ident())
            decided.append(offer.peer_params)
            if offer.peer_params.get("table") != "allowed":
                return Reject("table not allowed")
            return Accept(reply={"ok": "yes"})

        with zsfile.open(
            "rb",
            stream_path=stream_path,
            access_token=reader_token,
            params={"role": "sync-reader"},
            decide=decide,
            **kwargs,
        ) as r:
            data = r.read()
        return {
            "caller": caller,
            "idents": idents,
            "decided": decided,
            "data": data,
            "peer_params": r.peer_params,
        }

    # First writer waits first, so it is rejected by the reader's decide.
    t_w1 = _spawn(
        staged_peer(
            make_connector(stream_path, "write", writer_token, params={"table": "secret"}, **connect_kwargs()),
            "write",
            payload=b"nope",
        )
    )
    await asyncio.sleep(1)
    t_r = _spawn(asyncio.to_thread(reader_thread))
    try:
        with pytest.raises(PeerRejectedError) as info:
            await t_w1
        assert "table not allowed" in str(info.value)
        await asyncio.sleep(1)
        t_w2 = _spawn(
            staged_peer(
                make_connector(stream_path, "write", writer_token, params={"table": "allowed"}, **connect_kwargs()),
                "write",
                payload=payload,
            )
        )
        try:
            out_w2, _ = await t_w2
            result = await t_r
        finally:
            await cancel(t_w2)
    finally:
        await cancel(t_r)
        await cancel(t_w1)

    assert result["data"] == payload
    assert result["decided"] == [{"table": "secret"}, {"table": "allowed"}]
    assert result["idents"] and set(result["idents"]) == {result["caller"]}
    assert result["peer_params"] == {"table": "allowed"}
    assert out_w2.peer_reply == {"ok": "yes"}
    assert out_w2.peer_params == {"role": "sync-reader"}
