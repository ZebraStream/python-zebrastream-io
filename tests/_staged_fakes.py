# SPDX-License-Identifier: MIT
"""Shared fakes for the staged shortcut tests.

Provides the FakeOffer / FakeConnector classes, the ``opened`` log, the
``_fake_open``/``_outcome`` helpers and the autouse ``fakes`` fixture used by
``test_staged_shortcuts.py``.

The manual variant pins the wait queue in ``FakeConnector.offers`` and records
an accept as ``("accept", reply)``.
"""

from __future__ import annotations

import contextlib
import typing
from dataclasses import dataclass

import pytest

from zebrastream.io import _core
from zebrastream.io._core import Outcome


class _FakeOffer:
    def __init__(self, outcome: Outcome | Exception) -> None:
        self._result = outcome
        self.calls: list[tuple[str, typing.Any]] = []
        self.decided = False

    async def accept(self, *, reply: typing.Any = None, transfer: bool = True) -> Outcome:
        self.calls.append(("accept", reply))
        self.decided = True
        if isinstance(self._result, Exception):
            raise self._result
        return self._result

    async def reject(
        self, message: str | None = None, *, retry_after: int | None = None, reply: typing.Any = None
    ) -> None:
        self.calls.append(("reject", (message, retry_after)))
        self.decided = True

    async def __aenter__(self) -> _FakeOffer:
        return self

    async def __aexit__(self, *exc: object) -> None:
        if not self.decided:
            await self.reject(_core.UNDECIDED_REJECT_MESSAGE)


class _FakeConnector:
    offers: list[typing.Any] = []
    init: tuple[typing.Any, ...] = ()
    waits = 0

    def __init__(self, stream_path: str, mode: str, **kwargs: typing.Any) -> None:
        type(self).init = (stream_path, mode, kwargs)

    async def wait(self) -> typing.Any:
        cls = type(self)
        cls.waits += 1
        return cls.offers.pop(0)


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


def make_staged_fakes() -> StagedFakes:
    """Build the fake classes and autouse fixture for the shortcut tests."""
    opened: list[tuple[Outcome, dict[str, typing.Any]]] = []

    class FakeConnectorImpl(_FakeConnector):
        pass

    FakeConnectorImpl.offers = []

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
        FakeConnectorImpl.offers = []
        FakeConnectorImpl.init = ()
        FakeConnectorImpl.waits = 0
        opened.clear()
        monkeypatch.setattr(_core, "Connector", FakeConnectorImpl)
        monkeypatch.setattr(_core, "REJECT_REWAIT_DELAY", 0)
        monkeypatch.setattr(_core.AsyncReader, "open", staticmethod(fake_open("reader")))
        monkeypatch.setattr(_core.AsyncWriter, "open", staticmethod(fake_open("writer")))

    return StagedFakes(
        FakeOffer=_FakeOffer,
        FakeConnector=FakeConnectorImpl,
        opened=opened,
        fake_open=fake_open,
        outcome=_outcome,
        fakes=fakes,
    )


__all__ = ["StagedFakes", "make_staged_fakes"]
