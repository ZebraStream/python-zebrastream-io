"""Tests for open_reader / open_writer against fake Connector/Offer/open()."""

from __future__ import annotations

import contextlib
import time
import typing

import pytest

from tests._staged_fakes import make_staged_fakes
from zebrastream.io import _core
from zebrastream.io._core import Accept, Reject
from zebrastream.io._exceptions import OfferLostError, PeerDeclinedTransferError

pytestmark = pytest.mark.anyio

_fakes = make_staged_fakes(auto=False)
FakeOffer = _fakes.FakeOffer
FakeConnector = _fakes.FakeConnector
opened = _fakes.opened
_fake_open = _fakes.fake_open
_outcome = _fakes.outcome
fakes = _fakes.fakes


async def test_no_decide_bare_accept() -> None:
    offer = FakeOffer(_outcome())
    FakeConnector.offers = [offer]
    async with _core.open_reader("/s") as r:
        assert r == "reader"
    assert offer.calls == [("accept", None)]
    assert FakeConnector.init[:2] == ("/s", "read")


async def test_sync_and_async_decide() -> None:
    o1, o2 = FakeOffer(_outcome()), FakeOffer(_outcome(role="writer"))
    FakeConnector.offers = [o1]
    async with _core.open_reader("/s", decide=lambda o: Accept()):
        pass
    FakeConnector.offers = [o2]

    async def adecide(o: typing.Any) -> Accept:
        return Accept()

    async with _core.open_writer("/s", decide=adecide) as w:
        assert w == "writer"
    assert o1.calls == [("accept", None)] and o2.calls == [("accept", None)]
    assert FakeConnector.init[1] == "write"


async def test_reject_then_accept() -> None:
    o1, o2 = FakeOffer(_outcome()), FakeOffer(_outcome())
    FakeConnector.offers = [o1, o2]
    decisions = [Reject("no", retry_after=3), Accept({"k": "v"})]
    async with _core.open_reader("/s", decide=lambda o: decisions.pop(0)):
        pass
    assert o1.calls == [("reject", ("no", 3))]
    assert o2.calls == [("accept", {"k": "v"})]


async def test_offer_lost_waits_again() -> None:
    o1, o2 = FakeOffer(OfferLostError(session_id="x")), FakeOffer(_outcome())
    FakeConnector.offers = [o1, o2]
    async with _core.open_reader("/s"):
        pass
    assert FakeConnector.waits == 2
    assert o2.calls == [("accept", None)]


async def test_decide_raises_propagates() -> None:
    offer = FakeOffer(_outcome())
    FakeConnector.offers = [offer]

    def decide(o: typing.Any) -> Accept:
        raise RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        async with _core.open_reader("/s", decide=decide):
            pass
    assert offer.calls == [("reject", (_core.UNDECIDED_REJECT_MESSAGE, None))]


async def test_decide_junk_typeerror() -> None:
    offer = FakeOffer(_outcome())
    FakeConnector.offers = [offer]
    with pytest.raises(TypeError):
        async with _core.open_reader("/s", decide=lambda o: "yes"):  # type: ignore[arg-type,return-value]
            pass
    assert offer.calls == [("reject", (_core.UNDECIDED_REJECT_MESSAGE, None))]


async def test_no_transfer_raises_peer_declined() -> None:
    FakeConnector.offers = [FakeOffer(_outcome(transfer=False))]
    with pytest.raises(PeerDeclinedTransferError) as ei:
        async with _core.open_reader("/s"):
            pass
    assert ei.value.session_id == "sess1"
    assert ei.value.peer_params == {"a": "b"}
    assert ei.value.peer_reply == {"c": "d"}
    assert not opened


async def test_options_forwarded() -> None:
    FakeConnector.offers = [FakeOffer(_outcome(role="writer"))]
    async with _core.open_writer(
        "/s",
        access_token="t",
        connect_timeout=5,
        connect_api_url="http://x",
        keepalive_interval=7,
        params={"p": "q"},
        content_type="text/plain",
        passphrase="pw",
        encryption_mode="age",
        write_buffer_size=10,
        transfer_buffer_multiplier=2,
        auto_flush_delay=1,
    ):
        pass
    assert FakeConnector.init[2] == {
        "access_token": "t",
        "connect_timeout": 5,
        "connect_api_url": "http://x",
        "keepalive_interval": 7,
        "params": {"p": "q"},
    }
    assert opened[0][1] == {
        "content_type": "text/plain",
        "passphrase": "pw",
        "encryption_mode": "age",
        "write_buffer_size": 10,
        "transfer_buffer_multiplier": 2,
        "auto_flush_delay": 1,
    }

    FakeConnector.offers = [FakeOffer(_outcome())]
    async with _core.open_reader("/s", block_size=8, passphrase="pw"):
        pass
    assert opened[1][1] == {"block_size": 8, "passphrase": "pw"}


@pytest.mark.parametrize(
    "kwargs",
    [{"passphrase": "pw"}, {"transfer_buffer_multiplier": 0}, {"auto_flush_delay": -1}, {"encryption_mode": "x"}],
)
async def test_invalid_writer_options_raise_before_wait(kwargs: dict[str, typing.Any]) -> None:
    FakeConnector.offers = [FakeOffer(_outcome(role="writer"))]
    with pytest.raises(ValueError):
        async with _core.open_writer("/s", **kwargs):
            pass
    assert FakeConnector.waits == 0


@pytest.mark.parametrize("block_size", [0, -1, -4096])
async def test_invalid_reader_options_raise_before_wait(block_size: int) -> None:
    FakeConnector.offers = [FakeOffer(_outcome())]
    with pytest.raises(ValueError, match="block_size"):
        async with _core.open_reader("/s", block_size=block_size):
            pass
    assert FakeConnector.waits == 0


async def test_offer_sink_sequence_and_reject_delay(monkeypatch: pytest.MonkeyPatch) -> None:
    o1, o2 = FakeOffer(_outcome()), FakeOffer(_outcome())
    FakeConnector.offers = [o1, o2]
    seen: list[typing.Any] = []
    sleeps: list[float] = []
    real_sleep = _core.asyncio.sleep

    async def fake_sleep(delay: float, *a: typing.Any) -> None:
        sleeps.append(delay)
        await real_sleep(0)

    monkeypatch.setattr(_core.asyncio, "sleep", fake_sleep)
    monkeypatch.setattr(_core, "REJECT_REWAIT_DELAY", 0.25)
    decisions = [Reject("no"), Accept()]
    async with _core._open_staged(
        "/s",
        "read",
        lambda o: decisions.pop(0),
        lambda outcome: contextlib.nullcontext(1),  # type: ignore[arg-type,return-value]
        access_token=None,
        connect_timeout=None,
        connect_api_url=None,
        keepalive_interval=None,
        params=None,
        _offer_sink=seen.append,
    ):
        pass
    assert seen == [o1, None, o2, None]
    assert sleeps == [0.25]


async def test_offer_sink_cleared_when_decide_raises() -> None:
    offer = FakeOffer(_outcome())
    FakeConnector.offers = [offer]
    seen: list[typing.Any] = []

    def decide(o: typing.Any) -> Accept:
        raise RuntimeError("boom")

    with pytest.raises(RuntimeError):
        async with _core._open_staged(
            "/s",
            "read",
            decide,
            lambda outcome: contextlib.nullcontext(1),  # type: ignore[arg-type,return-value]
            access_token=None,
            connect_timeout=None,
            connect_api_url=None,
            keepalive_interval=None,
            params=None,
            _offer_sink=seen.append,
        ):
            pass
    assert seen == [offer, None]


def test_public_outcome_builds_public_outcome() -> None:
    now = time.monotonic()
    parsed = _core._Outcome(
        session="sess9",
        role="reader",
        peer_params={"a": "b"},
        peer_reply={"c": "d"},
        transfer=_core._Transfer(url="https://data.example/x", access_token="tok", expires_in=30),
    )
    outcome = _core._public_outcome(
        parsed,
        stream_path="/s",
        connect_api_url="https://connect.example/v0",
        received_at=now,
    )
    assert outcome.stream_path == "/s"
    assert outcome.session == "sess9"
    assert outcome.role == "reader"
    assert outcome.peer_params == {"a": "b"}
    assert outcome.peer_reply == {"c": "d"}
    assert outcome.connect_api_url == "https://connect.example/v0"
    assert outcome.transfer is not None
    assert outcome.transfer.url == "https://data.example/x"
    assert outcome.transfer.token == "tok"
    assert outcome.transfer.expires_in == 30
    assert outcome.transfer.received_at == now
    assert outcome.transfer.session_id == "sess9"


def test_public_outcome_without_transfer_has_none() -> None:
    parsed = _core._Outcome(session="sess9", role="reader", peer_params={"a": "b"}, peer_reply={"c": "d"})
    outcome = _core._public_outcome(
        parsed,
        stream_path="/s",
        connect_api_url="https://connect.example/v0",
        received_at=time.monotonic(),
    )
    assert outcome.transfer is None
    assert outcome.peer_params == {"a": "b"}
    assert outcome.peer_reply == {"c": "d"}


def test_session_from_outcome_returns_none_without_transfer() -> None:
    parsed = _core._Outcome(session="sess9", role="reader")
    assert (
        _core._session_from_outcome(
            parsed,
            stream_path="/s",
            connect_api_url="https://connect.example/v0",
            now=time.monotonic(),
        )
        is None
    )
