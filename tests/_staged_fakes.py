# SPDX-License-Identifier: MIT
"""Shared fakes for the staged shortcut tests (manual and auto variants).

One parameterized module provides the FakeOffer / FakeConnector classes, the
``opened`` log, the ``_fake_open``/``_outcome`` helpers and the autouse
``fakes`` fixture used by both ``test_staged_shortcuts.py`` and
``test_staged_auto_shortcuts.py``.

The variants differ only in what they pin:

* manual: the wait queue is ``FakeConnector.offers`` and an accept is recorded
  as ``("accept", reply)``;
* auto (``auto=True``): the wait queue is ``FakeConnector.answers``, waits are
  recorded in ``wait_calls``, ``FakeOffer.liveness_only`` rejects with
  ``ValueError`` and an accept is recorded as ``("accept", (reply, transfer))``.
"""

from __future__ import annotations

import contextlib
import typing
from dataclasses import dataclass

import pytest

from zebrastream.io import _core
from zebrastream.io._core import Outcome


class _FakeOffer:
    def __init__(self, outcome: Outcome | Exception, *, liveness_only: bool = False) -> None:
        self._result = outcome
        self.liveness_only = liveness_only
        self.calls: list[tuple[str, typing.Any]] = []
        self.decided = False

    def _accept_record(self, reply: typing.Any, transfer: bool) -> typing.Any:
        return reply

    async def accept(self, *, reply: typing.Any = None, transfer: bool = True) -> Outcome:
        self.calls.append(("accept", self._accept_record(reply, transfer)))
        self.decided = True
        if isinstance(self._result, Exception):
            raise self._result
        return self._result

    async def reject(
        self, message: str | None = None, *, retry_after: int | None = None, reply: typing.Any = None
    ) -> None:
        if self.liveness_only:
            raise ValueError("liveness-only offer cannot be rejected; accept it")
        self.calls.append(("reject", (message, retry_after)))
        self.decided = True

    async def __aenter__(self) -> _FakeOffer:
        return self

    async def __aexit__(self, *exc: object) -> None:
        if not self.decided:
            await self.reject(_core.UNDECIDED_REJECT_MESSAGE)


class _AutoFakeOffer(_FakeOffer):
    def _accept_record(self, reply: typing.Any, transfer: bool) -> typing.Any:
        return (reply, transfer)


class _FakeConnector:
    queue_name = "offers"
    init: tuple[typing.Any, ...] = ()
    waits = 0
    wait_calls: list[tuple[tuple[typing.Any, ...], dict[str, typing.Any]]] = []

    def __init__(self, stream_path: str, mode: str, **kwargs: typing.Any) -> None:
        type(self).init = (stream_path, mode, kwargs)

    async def wait(self, *args: typing.Any, **kwargs: typing.Any) -> typing.Any:
        cls = type(self)
        cls.waits += 1
        cls.wait_calls.append((args, kwargs))
        if args:
            raise AssertionError("wait() accepts keyword arguments only")
        return typing.cast("list[typing.Any]", getattr(cls, cls.queue_name)).pop(0)


def _outcome(transfer: bool = True, role: str = "reader") -> Outcome:
    return Outcome(
        stream_path="/s",
        session="sess1",
        role=role,
        peer_params={"a": "b"},
        peer_reply={"c": "d"},
        transfer=object() if transfer else None,  # type: ignore[arg-type]
    )


@dataclass(frozen=True)
class StagedFakes:
    FakeOffer: type[_FakeOffer]
    FakeConnector: type[_FakeConnector]
    opened: list[tuple[Outcome, dict[str, typing.Any]]]
    fake_open: typing.Callable[[str], typing.Callable[..., typing.Any]]
    outcome: typing.Callable[..., Outcome]
    fakes: typing.Callable[..., None]


def make_staged_fakes(*, auto: bool) -> StagedFakes:
    """Build the fake classes/fixture for the manual or auto shortcut tests."""
    queue_name = "answers" if auto else "offers"
    opened: list[tuple[Outcome, dict[str, typing.Any]]] = []

    fake_offer_cls: type[_FakeOffer] = _AutoFakeOffer if auto else _FakeOffer

    class FakeConnectorImpl(_FakeConnector):
        pass

    FakeConnectorImpl.queue_name = queue_name
    setattr(FakeConnectorImpl, queue_name, [])

    def fake_open(cls_name: str) -> typing.Callable[..., typing.Any]:
        def open_(outcome: Outcome, **kwargs: typing.Any) -> typing.Any:
            opened.append((outcome, kwargs))

            @contextlib.asynccontextmanager
            async def cm() -> typing.AsyncIterator[str]:
                yield cls_name

            return cm()

        return open_

    @pytest.fixture(autouse=True)
    def fakes(monkeypatch: pytest.MonkeyPatch) -> None:
        setattr(FakeConnectorImpl, queue_name, [])
        FakeConnectorImpl.init = ()
        FakeConnectorImpl.waits = 0
        FakeConnectorImpl.wait_calls = []
        opened.clear()
        monkeypatch.setattr(_core, "Connector", FakeConnectorImpl)
        monkeypatch.setattr(_core, "REJECT_REWAIT_DELAY", 0)
        monkeypatch.setattr(_core.AsyncReader, "open", staticmethod(fake_open("reader")))
        monkeypatch.setattr(_core.AsyncWriter, "open", staticmethod(fake_open("writer")))

    return StagedFakes(
        FakeOffer=fake_offer_cls,
        FakeConnector=FakeConnectorImpl,
        opened=opened,
        fake_open=fake_open,
        outcome=_outcome,
        fakes=fakes,
    )


__all__ = ["StagedFakes", "make_staged_fakes"]
