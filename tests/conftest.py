# SPDX-License-Identifier: MIT
"""Shared pytest fixtures."""

from __future__ import annotations

import logging
import time
import typing

import pytest

from zebrastream.io import _core


@pytest.fixture(autouse=True)
def _restore_zebrastream_logger() -> typing.Iterator[None]:
    """Save and restore the application logger around every test.

    ``cli.setup_logging`` installs a stderr handler and disables propagation
    on the ``zebrastream`` logger as intended product behaviour.  Without this
    fixture that state leaks into later tests that use ``caplog``.
    """
    logger = logging.getLogger("zebrastream")
    handlers = list(logger.handlers)
    level = logger.level
    propagate = logger.propagate
    disabled = logger.disabled
    try:
        yield
    finally:
        logger.handlers[:] = handlers
        logger.setLevel(level)
        logger.propagate = propagate
        logger.disabled = disabled


@pytest.fixture
def fast_timing(monkeypatch: pytest.MonkeyPatch) -> None:
    """Remove rejection/reconnect pauses for a test."""
    monkeypatch.setattr(_core, "REJECT_REWAIT_DELAY", 0.0)
    monkeypatch.setattr(_core, "_repeat_delay", lambda: 0.0)
    monkeypatch.setattr(_core, "MIN_RECONNECT_INTERVAL", 0.0)
    monkeypatch.setattr(_core, "RETRY_BACKOFF_STEP", 0.0)
    monkeypatch.setattr(_core, "_jitter", lambda: 0.0)


@pytest.fixture
def integration_rate_limit_delay() -> typing.Iterator[None]:
    """Sleep briefly before a live integration test to stay under relay rate limits."""
    time.sleep(1)
    yield


@pytest.fixture
def fast_decision_repeats(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make decision repeats fast while keeping the other retry/backoff timing."""
    monkeypatch.setattr(_core, "_repeat_delay", lambda: 0.01)
