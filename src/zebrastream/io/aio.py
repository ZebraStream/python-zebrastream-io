# SPDX-License-Identifier: MIT
"""Staged async Connect API for ZebraStream.

Thin re-export of the staged async API implemented in ``zebrastream.io._core``:
:class:`Connector`, :class:`ConnectSession` (the type of
:attr:`Outcome.transfer`), :class:`Offer`, :class:`Outcome`, the decision
results :class:`Accept` and :class:`Reject`, the type aliases :data:`Decide`
and :data:`Decision`, the shortcuts :func:`open_reader` and :func:`open_writer`,
and the data-phase classes :class:`AsyncReader` and :class:`AsyncWriter`.

This is the first-class place to import :class:`Offer` and :data:`Decide` for
type annotations in application code.  It only re-exports: every name is
identical (``is``) to the object in ``zebrastream.io._core`` at import time.
Monkeypatching ``_core`` therefore only affects values read at call time (for
example ``REJECT_REWAIT_DELAY``), not the re-exported callables such as
``_core.open_reader``; ``zebrastream.io.file`` keeps exporting
``Accept``/``Reject``.  The Connect exceptions (``OfferLostError``,
``OfferDecidedError``, ``WithdrawnError``, ``PeerRejectedError`` and
``PeerDeclinedTransferError``) are importable from ``zebrastream.io``.
"""

from ._core import (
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

__all__ = [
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
