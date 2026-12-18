# SPDX-License-Identifier: MIT
"""``zebrastream.io.aio`` re-exports the staged async API from ``_core``."""

from __future__ import annotations

import zebrastream.io._core as core
from zebrastream.io import aio, file

EXPECTED = [
    "Accept",
    "AsyncReader",
    "AsyncWriter",
    "Connector",
    "ConnectSession",
    "Decide",
    "Decision",
    "Offer",
    "Outcome",
    "Reject",
    "open_reader",
    "open_writer",
]


def test_imports_resolve_from_aio() -> None:
    from zebrastream.io.aio import (  # noqa: F401
        Accept,
        AsyncReader,
        AsyncWriter,
        Connector,
        ConnectSession,
        Decide,
        Decision,
        Offer,
        Outcome,
        Reject,
        open_reader,
        open_writer,
    )

    assert Connector is core.Connector
    assert ConnectSession is core.ConnectSession


def test_all_matches_expected_names() -> None:
    assert sorted(aio.__all__) == sorted(EXPECTED)
    assert len(aio.__all__) == len(set(aio.__all__))


def test_every_export_is_the_core_object() -> None:
    for name in EXPECTED:
        assert getattr(aio, name) is getattr(core, name), name


def test_file_still_exports_accept_and_reject() -> None:
    assert file.Accept is core.Accept
    assert file.Reject is core.Reject
    assert "Accept" in file.__all__
    assert "Reject" in file.__all__
