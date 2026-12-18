# SPDX-License-Identifier: MIT
"""Peer failure signals on the data endpoint.

The Data API expresses "the counterpart never arrived" two ways: a reader's
``GET`` answers ``408``, and a writer's ``PUT`` answers ``200`` whose final
control line is ``[STATE:WAITING_FOR_PEER]`` (covered by
:mod:`tests.test_data_phase`).  A terminal
``[ERROR:RECEIVER_PREMATURE_DISCONNECT]`` means the transfer broke after it
started.  Small local servers pin these signals without a real relay.
"""

from __future__ import annotations

import pytest

from tests._staged_helpers import data_server, download_outcome, outcome_from_url, upload_outcome
from tests.test_secrets_sweep import _assert_no_secrets
from zebrastream.io._exceptions import (
    DownloadError,
    PeerDisconnectedError,
    PeerNotArrivedError,
    UploadError,
    ZebraStreamTransferError,
)

pytestmark = pytest.mark.anyio

PATH = "peer-arrival/stream"
API_KEY = "user-token"
DATA_TOKEN = "tk_SECRET_peer_arrival_ticket"
URL_MARKER = "urlMARKERpeer9"


def test_peer_not_arrived_is_a_sibling_of_peer_disconnected() -> None:
    exc = PeerNotArrivedError(peer_role="writer", phase="download")
    assert isinstance(exc, ZebraStreamTransferError)
    assert not isinstance(exc, PeerDisconnectedError)
    assert exc.peer_role == "writer"
    assert exc.phase == "download"
    assert exc.bytes_transferred == 0
    assert str(exc) == "Peer writer did not arrive for download"


async def test_reader_408_raises_peer_not_arrived() -> None:
    async with data_server(408, b"peer-timeout", content_type="text/plain", route="/data/{tail:.*}") as url:
        outcome = outcome_from_url(
            f"{url}?session=peer-arrival&trace={URL_MARKER}",
            "reader",
            token=DATA_TOKEN,
            expires_in=600,
            stream_path=PATH,
        )
        with pytest.raises(PeerNotArrivedError) as exc_info:
            await download_outcome(outcome)

    error = exc_info.value
    assert error.peer_role == "writer"
    assert error.phase == "download"
    assert error.bytes_transferred == 0
    _assert_no_secrets([DATA_TOKEN, API_KEY, URL_MARKER], error)


async def test_reader_404_peer_timeout_problem_raises_peer_not_arrived() -> None:
    async with data_server(
        404,
        b'{"type":"urn:zebrastream:problem:peer-timeout","title":"Not Found","status":404,"detail":"no writer"}',
        content_type="application/problem+json",
        route="/data/{tail:.*}",
    ) as url:
        outcome = outcome_from_url(
            f"{url}?session=peer-arrival&trace={URL_MARKER}",
            "reader",
            token=DATA_TOKEN,
            expires_in=600,
            stream_path=PATH,
        )
        with pytest.raises(PeerNotArrivedError) as exc_info:
            await download_outcome(outcome)

    error = exc_info.value
    assert error.peer_role == "writer"
    assert error.phase == "download"
    assert error.bytes_transferred == 0
    _assert_no_secrets([DATA_TOKEN, API_KEY, URL_MARKER], error)


@pytest.mark.parametrize(
    ("body", "content_type"),
    [
        (b'{"type":"urn:zebrastream:problem:session-gone"}', "application/problem+json"),
        (b"", "application/problem+json"),
        (b"<html>not found</html>", "text/html"),
        (b'{"type":', "application/json"),
        (b'{"type":7}', "application/problem+json"),
    ],
    ids=["other-type", "empty", "html", "malformed-json", "non-string-type"],
)
async def test_reader_other_404_is_a_download_error_with_url_hint(body: bytes, content_type: str) -> None:
    async with data_server(404, body, content_type=content_type, route="/data/{tail:.*}") as url:
        outcome = outcome_from_url(
            f"{url}?session=peer-arrival&trace={URL_MARKER}",
            "reader",
            token=DATA_TOKEN,
            expires_in=600,
            stream_path=PATH,
        )
        with pytest.raises(DownloadError) as exc_info:
            await download_outcome(outcome)

    error = exc_info.value
    assert not isinstance(error, PeerNotArrivedError)
    message = str(error)
    assert "HTTP 404" in message
    assert "data URL or deployment" in message
    _assert_no_secrets([DATA_TOKEN, API_KEY, URL_MARKER], error)


async def test_writer_404_stays_a_generic_upload_error() -> None:
    async with data_server(
        404,
        b'{"type":"urn:zebrastream:problem:peer-timeout","title":"Not Found","status":404,"detail":"no reader"}',
        content_type="application/problem+json",
        read_body=True,
        route="/data/{tail:.*}",
    ) as url:
        outcome = outcome_from_url(
            f"{url}?session=peer-arrival&trace={URL_MARKER}",
            "writer",
            token=DATA_TOKEN,
            expires_in=600,
            stream_path=PATH,
        )
        with pytest.raises(UploadError) as exc_info:
            await upload_outcome(outcome, b"payload")

    error = exc_info.value
    assert not isinstance(error, PeerNotArrivedError)
    assert "HTTP 404" in str(error)
    _assert_no_secrets([DATA_TOKEN, API_KEY, URL_MARKER], error)


async def test_writer_premature_receiver_disconnect_raises_peer_disconnected() -> None:
    async with data_server(
        200,
        b"[ERROR:RECEIVER_PREMATURE_DISCONNECT]\n",
        content_type="text/plain",
        read_body=True,
        route="/data/{tail:.*}",
    ) as url:
        outcome = outcome_from_url(
            f"{url}?session=peer-arrival&trace={URL_MARKER}",
            "writer",
            token=DATA_TOKEN,
            expires_in=600,
            stream_path=PATH,
        )
        with pytest.raises(PeerDisconnectedError) as exc_info:
            await upload_outcome(outcome, b"receiver-gone")

    error = exc_info.value
    assert error.peer_role == "reader"
    assert error.phase == "upload"
    _assert_no_secrets([DATA_TOKEN, API_KEY, URL_MARKER], error)
