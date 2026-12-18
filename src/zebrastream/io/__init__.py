# SPDX-License-Identifier: MIT
"""ZebraStream IO package for file-like interfaces."""

from importlib.metadata import PackageNotFoundError, version

from ._core import DEFAULT_ZEBRASTREAM_CONNECT_API_URL
from ._exceptions import (
    AlreadyStartedError,
    AuthenticationError,
    ConnectionFailedError,
    ConnectionTimeoutError,
    DataAuthenticationError,
    DecryptionError,
    DownloadError,
    EncryptionError,
    NotStartedError,
    OfferDecidedError,
    OfferLostError,
    PeerDeclinedTransferError,
    PeerDisconnectedError,
    PeerNotArrivedError,
    PeerRejectedError,
    ProtocolError,
    StreamClosedError,
    UploadError,
    WithdrawnError,
    ZebraStreamConnectionError,
    ZebraStreamError,
    ZebraStreamStateError,
    ZebraStreamTransferError,
)

try:
    __version__ = version("zebrastream-io")
except PackageNotFoundError:
    __version__ = "unknown"

__all__ = [
    "DEFAULT_ZEBRASTREAM_CONNECT_API_URL",
    "AlreadyStartedError",
    "AuthenticationError",
    "ConnectionFailedError",
    "ConnectionTimeoutError",
    "DataAuthenticationError",
    "DecryptionError",
    "DownloadError",
    "EncryptionError",
    "NotStartedError",
    "OfferDecidedError",
    "OfferLostError",
    "PeerDeclinedTransferError",
    "PeerDisconnectedError",
    "PeerNotArrivedError",
    "PeerRejectedError",
    "ProtocolError",
    "StreamClosedError",
    "UploadError",
    "WithdrawnError",
    "ZebraStreamConnectionError",
    "ZebraStreamError",
    "ZebraStreamStateError",
    "ZebraStreamTransferError",
]
