"""Tests for the auto_confirm=True shortcuts of open_reader / open_writer.

These use fake Connector / Offer / Outcome objects so they do not depend on
the real Connector.wait(auto_confirm=...) / Offer.liveness_only implementation.
"""

from __future__ import annotations

import contextlib
import typing

import pytest

from tests._staged_fakes import make_staged_fakes
from zebrastream.io import _core
from zebrastream.io._core import Accept
from zebrastream.io._exceptions import OfferLostError, PeerDeclinedTransferError

pytestmark = pytest.mark.anyio

_fakes = make_staged_fakes(auto=True)
FakeOffer = _fakes.FakeOffer
FakeConnector = _fakes.FakeConnector
opened = _fakes.opened
_fake_open = _fakes.fake_open
_outcome = _fakes.outcome
fakes = _fakes.fakes


def _opener(entry: str) -> typing.Callable[..., typing.AsyncContextManager[typing.Any]]:
    return _core.open_reader if entry == "reader" else _core.open_writer


def _role(entry: str) -> str:
    return "reader" if entry == "reader" else "writer"


@pytest.mark.parametrize("entry", ["reader", "writer"])
async def test_non_bool_auto_confirm_raises_before_wait(entry: str) -> None:
    with pytest.raises(TypeError, match="auto_confirm"):
        async with _opener(entry)("/s", auto_confirm="bogus"):  # type: ignore[arg-type]
            pass
    assert FakeConnector.waits == 0
    assert FakeConnector.wait_calls == []


@pytest.mark.parametrize("entry", ["reader", "writer"])
async def test_auto_with_decide_raises_before_wait(entry: str) -> None:
    with pytest.raises(ValueError, match="a decision needs auto_confirm=False"):
        async with _opener(entry)("/s", auto_confirm=True, decide=lambda o: Accept()):
            pass
    assert FakeConnector.waits == 0
    assert FakeConnector.wait_calls == []


@pytest.mark.parametrize("entry", ["reader", "writer"])
@pytest.mark.parametrize("kwargs", [{}, {"auto_confirm": False}])
async def test_manual_passes_auto_confirm_false_to_wait(entry: str, kwargs: dict[str, typing.Any]) -> None:
    role = _role(entry)
    offer = FakeOffer(_outcome(role=role))
    FakeConnector.answers = [offer]
    async with _opener(entry)("/s", **kwargs) as data:
        assert data == role
    assert FakeConnector.wait_calls == [((), {"auto_confirm": False})]
    assert offer.calls == [("accept", (None, True))]


@pytest.mark.parametrize("entry", ["reader", "writer"])
async def test_auto_outcome_opens_data_directly(entry: str) -> None:
    role = _role(entry)
    outcome = _outcome(role=role)
    FakeConnector.answers = [outcome]
    async with _opener(entry)("/s", auto_confirm=True) as data:
        assert data == role
    assert FakeConnector.wait_calls == [((), {"auto_confirm": True})]
    assert len(opened) == 1
    assert opened[0][0] is outcome


@pytest.mark.parametrize("entry", ["reader", "writer"])
@pytest.mark.parametrize("liveness_only", [False, True])
async def test_auto_offer_is_bare_accepted(entry: str, liveness_only: bool) -> None:
    role = _role(entry)
    offer = FakeOffer(_outcome(role=role), liveness_only=liveness_only)
    FakeConnector.answers = [offer]
    async with _opener(entry)("/s", auto_confirm=True) as data:
        assert data == role
    assert FakeConnector.wait_calls == [((), {"auto_confirm": True})]
    assert offer.calls == [("accept", (None, True))]
    assert len(opened) == 1
    assert opened[0][0].role == role


@pytest.mark.parametrize("entry", ["reader", "writer"])
async def test_auto_outcome_without_transfer_raises_peer_declined(entry: str) -> None:
    outcome = _outcome(transfer=False, role=_role(entry))
    FakeConnector.answers = [outcome]
    with pytest.raises(PeerDeclinedTransferError) as ei:
        async with _opener(entry)("/s", auto_confirm=True):
            pass
    assert ei.value.session_id == "sess1"
    assert ei.value.peer_params == {"a": "b"}
    assert ei.value.peer_reply == {"c": "d"}
    assert FakeConnector.wait_calls == [((), {"auto_confirm": True})]
    assert not opened


@pytest.mark.parametrize("entry", ["reader", "writer"])
async def test_auto_offer_lost_waits_again(entry: str) -> None:
    role = _role(entry)
    o1 = FakeOffer(OfferLostError(session_id="x"))
    o2 = FakeOffer(_outcome(role=role))
    FakeConnector.answers = [o1, o2]
    seen: list[typing.Any] = []
    async with _core._open_staged(
        "/s",
        "read" if entry == "reader" else "write",
        None,
        lambda _outcome: contextlib.nullcontext(1),  # type: ignore[arg-type,return-value]
        access_token=None,
        connect_timeout=None,
        connect_api_url=None,
        keepalive_interval=None,
        params=None,
        auto_confirm=True,
        _offer_sink=seen.append,
    ):
        pass
    assert FakeConnector.wait_calls == [((), {"auto_confirm": True}), ((), {"auto_confirm": True})]
    assert o1.calls == [("accept", (None, True))]
    assert o2.calls == [("accept", (None, True))]
    assert seen == [o1, None, o2, None]


async def test_auto_offer_lost_then_outcome_opens_data() -> None:
    outcome = _outcome(role="reader")
    o1 = FakeOffer(OfferLostError(session_id="x"))
    FakeConnector.answers = [o1, outcome]
    seen: list[typing.Any] = []
    async with _core._open_staged(
        "/s",
        "read",
        None,
        lambda o: _core.AsyncReader.open(o),
        access_token=None,
        connect_timeout=None,
        connect_api_url=None,
        keepalive_interval=None,
        params=None,
        auto_confirm=True,
        _offer_sink=seen.append,
    ):
        pass
    assert FakeConnector.waits == 2
    assert o1.calls == [("accept", (None, True))]
    assert seen == [o1, None]
    assert len(opened) == 1
    assert opened[0][0] is outcome


async def test_offer_sink_not_called_for_auto_outcome() -> None:
    outcome = _outcome(role="reader")
    FakeConnector.answers = [outcome]
    seen: list[typing.Any] = []
    async with _core._open_staged(
        "/s",
        "read",
        None,
        lambda o: _core.AsyncReader.open(o),
        access_token=None,
        connect_timeout=None,
        connect_api_url=None,
        keepalive_interval=None,
        params=None,
        auto_confirm=True,
        _offer_sink=seen.append,
    ):
        pass
    assert seen == []
    assert FakeConnector.wait_calls == [((), {"auto_confirm": True})]
    assert len(opened) == 1
    assert opened[0][0] is outcome


async def test_auto_invalid_reader_options_raise_before_wait() -> None:
    with pytest.raises(ValueError, match="block_size"):
        async with _core.open_reader("/s", auto_confirm=True, block_size=0):
            pass
    assert FakeConnector.waits == 0


@pytest.mark.parametrize(
    "kwargs",
    [{"passphrase": "pw"}, {"transfer_buffer_multiplier": 0}, {"auto_flush_delay": -1}],
)
async def test_auto_invalid_writer_options_raise_before_wait(kwargs: dict[str, typing.Any]) -> None:
    with pytest.raises(ValueError):
        async with _core.open_writer("/s", auto_confirm=True, **kwargs):
            pass
    assert FakeConnector.waits == 0
