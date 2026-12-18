# SPDX-License-Identifier: MIT
"""Shared helpers for tests of the staged Connect API and the data phase.

* :func:`connect_once` runs the default one-call ``Connector.wait()`` +
  ``Offer.accept()`` flow against the in-process stub.
* :func:`outcome_from_url` (and its legacy-argument-order alias
  :func:`make_outcome`) builds an :class:`Outcome` for data-phase tests that
  need no Connect request at all.
* :func:`upload_outcome` / :func:`download_outcome` drive one data-phase
  transfer through :class:`AsyncWriter` / :class:`AsyncReader`.
* :func:`pair_dispatches` / :func:`pair_sdk_with_peer` run real handshakes
  against the stub's raw peers.
* :func:`data_server` is a one-route aiohttp stand-in for the Data API.
* :func:`make_connector` builds a :class:`Connector` from raw arguments or a
  started stub; :func:`wait_offer`, :func:`wait_accept`, :func:`matched_pair`,
  :func:`staged_peer` and :func:`make_writer` are the supersets of the
  per-file copies for the handshake, staged-peer and data-phase tests.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
import typing

from aiohttp import web
from aiohttp.test_utils import TestServer

from tests._common import until
from tests.connect_stub import ConnectStub
from zebrastream.io._core import AsyncReader, AsyncWriter, Connector, ConnectSession, Offer, Outcome
from zebrastream.io._exceptions import OfferLostError

DEFAULT_PATH = "/staged/helpers"

_DataHandler = typing.Callable[[web.Request], typing.Awaitable[web.StreamResponse]]
_UNSET: typing.Any = object()


async def connect_once(
    stub: typing.Any,
    mode: typing.Literal["read", "write"],
    path: str = DEFAULT_PATH,
    *,
    connect_timeout: int | None = 10,
    params: typing.Mapping[str, str] | None = None,
    reply: typing.Mapping[str, str] | None = None,
    transfer: bool = True,
    **connector_options: typing.Any,
) -> Outcome:
    """Run the default manual flow: ``Connector.wait()`` then ``Offer.accept()``.

    Mirrors what ``_connect(...)`` did for the default flow.  ``stub`` is a
    started :class:`ConnectStub`; the returned outcome's ``transfer`` is the
    :class:`ConnectSession` (``None`` when the peer vetoed the transfer; unlike
    ``_connect`` nothing is raised then).  Errors from ``wait()`` /
    ``accept()`` propagate unchanged.
    """
    connector = Connector(
        path,
        mode,
        access_token=stub.bearer_token,
        connect_timeout=connect_timeout,
        connect_api_url=stub.connect_api_url,
        params=params,
        **connector_options,
    )
    async with await connector.wait() as offer:
        return await offer.accept(reply=reply, transfer=transfer)


def make_connector(
    stream_path: str,
    mode: str,
    access_token: str | None = None,
    connect_api_url: str | None = None,
    connect_timeout: float | None = None,
    *,
    stub: ConnectStub | None = None,
    keepalive_interval: typing.Any = _UNSET,
    params: typing.Mapping[str, str] | None = None,
    **extra: typing.Any,
) -> Connector:
    """Build a :class:`Connector` for the staged API and handshake tests.

    With *stub*, the token, URL and 10 s timeout default to the stub's values.
    ``keepalive_interval`` is forwarded only when given, so ``None`` stays a
    real value that disables heartbeats while the sentinel keeps the client
    default.
    """
    if stub is not None:
        if access_token is None:
            access_token = stub.bearer_token
        if connect_api_url is None:
            connect_api_url = stub.connect_api_url
        if connect_timeout is None:
            connect_timeout = 10
    options: dict[str, typing.Any] = dict(extra)
    if keepalive_interval is not _UNSET:
        options["keepalive_interval"] = keepalive_interval
    return Connector(
        stream_path,
        mode,  # type: ignore[arg-type]
        access_token=access_token,
        connect_api_url=connect_api_url,
        connect_timeout=connect_timeout,  # type: ignore[arg-type]
        params=params,
        **options,
    )


async def wait_offer(
    stream_path: str,
    mode: str,
    access_token: str | None = None,
    connect_api_url: str | None = None,
    *,
    connect_timeout: float | None = None,
    keepalive_interval: typing.Any = _UNSET,
    params: typing.Mapping[str, str] | None = None,
    **extra: typing.Any,
) -> Offer:
    """One manual ``Connector.wait()`` built from the given arguments."""
    return await make_connector(
        stream_path,
        mode,
        access_token,
        connect_api_url,
        connect_timeout=connect_timeout,
        keepalive_interval=keepalive_interval,
        params=params,
        **extra,
    ).wait()


async def wait_accept(
    base: str,
    *,
    stream_path: str,
    access_token: str | None = None,
    connect_timeout: float | None = 5,
    keepalive_interval: int | None = 0,
    losses: list[OfferLostError] | None = None,
) -> ConnectSession:
    """Wait and accept as the reader; an abandoned offer (``OfferLostError``) waits again.

    Returns the outcome's transfer; ``losses`` collects every abandoned offer.
    """
    connector = make_connector(
        stream_path,
        "read",
        access_token,
        base,
        connect_timeout=connect_timeout,
        keepalive_interval=keepalive_interval,
    )
    while True:
        async with await connector.wait() as offer:
            try:
                outcome = await offer.accept()
            except OfferLostError as exc:
                if losses is not None:
                    losses.append(exc)
                continue
        assert outcome.transfer is not None
        return outcome.transfer


async def matched_pair(
    stub: ConnectStub,
    *,
    path: str = "/demo/stream",
    first_role: str = "reader",
    confirm: str = "manual",
    keepalive: int = 0,
    reader_params: typing.Mapping[str, str] | None = None,
    writer_params: typing.Mapping[str, str] | None = None,
    until_timeout: float = 3.0,
) -> tuple[typing.Any, typing.Any, dict[str, typing.Any], asyncio.Task[typing.Any]]:
    """Register both peers; return T1, T2, T1's raw offer and T2's open wait."""
    reader = stub.peer("reader", path, params=reader_params, keepalive=keepalive, confirm=confirm)  # type: ignore[arg-type]
    writer = stub.peer("writer", path, params=writer_params, keepalive=keepalive, confirm=confirm)  # type: ignore[arg-type]
    first, second = (reader, writer) if first_role == "reader" else (writer, reader)
    first_task = asyncio.create_task(first.wait())
    await until(lambda: len(stub.wait_requests) >= 1, timeout=until_timeout)
    second_task = asyncio.create_task(second.wait())
    raw_offer = await asyncio.wait_for(first_task, 3)
    return first, second, raw_offer, second_task


async def staged_peer(
    connector: Connector | ConnectStub,
    mode: str,
    *,
    stream_path: str = DEFAULT_PATH,
    params: typing.Mapping[str, str] | None = None,
    reply: typing.Mapping[str, str] | None = None,
    transfer: bool = True,
    seen: dict[str, typing.Any] | None = None,
    payload: bytes | None = None,
    passphrase: str | None = None,
) -> tuple[Outcome, bytes | None]:
    """Wait, accept, and (with a transfer) move ``payload`` / return the data.

    *connector* is either a ready :class:`Connector` or a started
    :class:`ConnectStub` (the connector is then built for *stream_path* and
    *params*).
    """
    if isinstance(connector, ConnectStub):
        connector = make_connector(stream_path, mode, stub=connector, params=params)
    async with await connector.wait() as offer:
        if seen is not None:
            seen["offer_peer_params"] = offer.peer_params
        outcome = await offer.accept(reply=reply, transfer=transfer)
    if outcome.transfer is None:
        return outcome, None
    if mode == "write":
        assert payload is not None
        options: dict[str, typing.Any] = {"passphrase": passphrase}
        if passphrase:
            options["encryption_mode"] = "age-rt"
        async with AsyncWriter.open(outcome, **options) as writer:
            await writer.write(payload)
        return outcome, None
    async with AsyncReader.open(outcome, passphrase=passphrase) as reader:
        return outcome, await reader.read_all()


def make_writer(**kwargs: typing.Any) -> AsyncWriter:
    """Return an unstarted data-phase writer (no Connect request, no network)."""
    return AsyncWriter.open(make_outcome("writer", "http://127.0.0.1:9/data"), **kwargs)


def other_role(role: str) -> str:
    """Return the counterpart role for *role*."""
    return "writer" if role == "reader" else "reader"


def session_from_url(
    url: str,
    *,
    token: str = "tk_test_token",
    expires_in: int = 60,
    stream_path: str = DEFAULT_PATH,
    session: str = "test-session",
    received_at: float | None = None,
) -> ConnectSession:
    """Build a :class:`ConnectSession` for a data phase at ``url``."""
    return ConnectSession(
        stream_path=stream_path,
        url=url,
        token=token,
        expires_in=expires_in,
        received_at=time.monotonic() if received_at is None else received_at,
        session_id=session,
    )


def outcome_from_url(
    url: str,
    role: typing.Literal["reader", "writer"],
    *,
    token: str = "tk_test_token",
    expires_in: int = 60,
    stream_path: str = DEFAULT_PATH,
    session: str = "test-session",
    connect_api_url: str | None = None,
    received_at: float | None = None,
    transfer: bool = True,
) -> Outcome:
    """Build an :class:`Outcome` for a data phase at ``url`` without any Connect request.

    ``received_at`` defaults to now (monotonic), so ``expires_in`` counts from
    the call; pass an older value to build an (almost) expired transfer.
    ``transfer=False`` builds a Connect-only outcome.  Each call returns a
    fresh outcome, so its single-use guard is unconsumed.
    """
    data = session_from_url(
        url,
        token=token,
        expires_in=expires_in,
        stream_path=stream_path,
        session=session,
        received_at=received_at,
    )
    extra: dict[str, typing.Any] = {} if connect_api_url is None else {"connect_api_url": connect_api_url}
    return Outcome(
        stream_path=stream_path,
        session=session,
        role=role,
        transfer=data if transfer else None,
        **extra,
    )


def make_outcome(
    role: typing.Literal["reader", "writer"],
    url: str,
    *,
    token: str = "tk_test_token",
    expires_in: int = 60,
    stream_path: str = DEFAULT_PATH,
    session: str = "test-session",
    connect_api_url: str | None = None,
    received_at: float | None = None,
    transfer: bool = True,
) -> Outcome:
    """Build an :class:`Outcome` for a data phase at ``url`` (role-first spelling)."""
    return outcome_from_url(
        url,
        role,
        token=token,
        expires_in=expires_in,
        stream_path=stream_path,
        session=session,
        connect_api_url=connect_api_url,
        received_at=received_at,
        transfer=transfer,
    )


async def upload_outcome(
    outcome: Outcome,
    payload: bytes = b"payload",
    *,
    timeout: float | None = 10.0,
    stop: bool = False,
    streams: list[object] | None = None,
) -> None:
    """Upload *payload* through a fresh :class:`AsyncWriter`, aborting on exit.

    ``streams`` collects the writer so a test can inspect its ``repr``.
    ``stop=True`` calls ``writer.stop()`` inside the context (like a clean
    ``with`` exit) instead of letting the abort close it.
    """
    writer = AsyncWriter.open(outcome)
    if streams is not None:
        streams.append(writer)

    async def upload() -> None:
        async with writer:
            await writer.write(payload)
            if stop:
                if timeout is None:
                    await writer.stop()
                else:
                    await asyncio.wait_for(writer.stop(), timeout)

    try:
        if timeout is None:
            await upload()
        else:
            await asyncio.wait_for(upload(), timeout)
    finally:
        await writer.abort()


async def download_outcome(
    outcome: Outcome,
    *,
    timeout: float | None = 10.0,
    streams: list[object] | None = None,
) -> bytes:
    """Read the whole payload through a fresh :class:`AsyncReader`, aborting on exit.

    ``streams`` collects the reader so a test can inspect its ``repr``.
    """
    reader = AsyncReader.open(outcome)
    if streams is not None:
        streams.append(reader)
    try:
        async with reader:
            if timeout is None:
                return await reader.read_all()
            return await asyncio.wait_for(reader.read_all(), timeout)
    finally:
        await reader.abort()


async def pair_dispatches(
    stub: ConnectStub,
    path: str = DEFAULT_PATH,
) -> tuple[dict[str, typing.Any], dict[str, typing.Any]]:
    """Run one full handshake through the stub's raw peers.

    Returns ``(reader_dispatch, writer_dispatch)``: the outcome for each role,
    whose ``transfer`` carries that role's data URL, token and lifetime.
    """
    reader = stub.peer("reader", path)
    writer = stub.peer("writer", path)
    reader_task = asyncio.create_task(reader.wait())
    await until(lambda: len(stub.wait_requests) >= 1)
    writer_task = asyncio.create_task(writer.wait())

    reader_offer = await asyncio.wait_for(reader_task, 5)
    reader_accept = asyncio.create_task(reader.accept(reader_offer))
    writer_offer = await asyncio.wait_for(writer_task, 5)
    writer_dispatch = await asyncio.wait_for(writer.accept(writer_offer), 5)
    reader_dispatch = await asyncio.wait_for(reader_accept, 5)
    return reader_dispatch, writer_dispatch


async def pair_sdk_with_peer(
    stub: ConnectStub,
    role: str,
    peer: typing.Any,
    *,
    stream_path: str = DEFAULT_PATH,
    client_first: bool = True,
    connect_timeout: int | None = 10,
) -> tuple[Outcome, dict[str, typing.Any]]:
    """Complete one handshake for the SDK *role* against the raw *peer*.

    Returns the SDK's staged :class:`Outcome` and the raw peer's outcome (which
    carries ``transfer`` unless the peer vetoed it).
    """
    mode: typing.Any = "read" if role == "reader" else "write"

    def start_connect() -> asyncio.Task[Outcome]:
        return asyncio.create_task(
            connect_once(stub, mode, stream_path, connect_timeout=connect_timeout, keepalive_interval=0)
        )

    if client_first:
        start = start_connect()
        await until(lambda: len(stub.wait_requests) >= 1)
        offer = await asyncio.wait_for(peer.wait(), 5)
        accept = asyncio.create_task(peer.accept(offer))
        sdk_outcome = await asyncio.wait_for(start, 5)
        return sdk_outcome, await asyncio.wait_for(accept, 5)
    waiter = asyncio.create_task(peer.wait())
    await until(lambda: len(stub.wait_requests) >= 1)
    start = start_connect()
    offer = await asyncio.wait_for(waiter, 5)
    accept = asyncio.create_task(peer.accept(offer))
    sdk_outcome = await asyncio.wait_for(start, 5)
    return sdk_outcome, await asyncio.wait_for(accept, 5)


@contextlib.asynccontextmanager
async def data_server(
    status: int = 200,
    body: bytes = b"",
    *,
    content_type: str = "text/plain",
    text: str | None = None,
    json_detail: bool = False,
    headers: typing.Mapping[str, str] | None = None,
    hits: list[str] | None = None,
    path: str | None = "/data/stream",
    route: str | None = None,
    handler: _DataHandler | None = None,
    read_body: bool = False,
    redirect_to: str | None = None,
) -> typing.AsyncIterator[str]:
    """Run a one-route aiohttp stand-in for the Data API and yield its URL.

    With no ``handler``, every request is answered with ``status``:

    * ``json_detail=True`` answers a JSON ``{"detail": text}`` body;
    * ``text`` answers a ``text/plain`` body, with ``headers`` if given;
    * otherwise ``body`` is returned with ``content_type``.

    When ``hits`` is given, each request's method is appended to it before the
    response (also for a custom ``handler`` the caller records its own hits).
    ``read_body=True`` consumes the request body before answering (needed for
    a successful writer ``PUT``).  ``redirect_to`` answers ``302`` pointing at
    that path instead and records only requests to the redirect target in
    ``hits``.

    ``path`` is both the route and the path yielded in the URL.  With
    ``path=None`` the route matches every path and the yielded value is the
    server origin (scheme, host and port).  ``route`` overrides the registered
    route pattern only.
    """
    request_handler: _DataHandler
    if handler is not None:
        request_handler = handler
    elif redirect_to is not None:

        async def redirect_handler(request: web.Request) -> web.StreamResponse:
            if request.path == redirect_to:
                if hits is not None:
                    hits.append(request.path)
                return web.Response(text="followed")
            raise web.HTTPFound(redirect_to)

        request_handler = redirect_handler
    else:

        async def fixed_handler(request: web.Request) -> web.StreamResponse:
            if hits is not None:
                hits.append(request.method)
            if read_body:
                await request.read()
            if json_detail:
                return web.Response(
                    status=status,
                    body=json.dumps({"detail": text}).encode(),
                    content_type="application/json",
                )
            if text is not None:
                return web.Response(status=status, text=text, headers=headers)
            return web.Response(status=status, body=body, content_type=content_type)

        request_handler = fixed_handler

    app = web.Application()
    if path is None:
        app.router.add_route("*", route or "/{tail:.*}", request_handler)
    else:
        app.router.add_route("*", route or path, request_handler)
        if redirect_to is not None:
            app.router.add_route("*", redirect_to, request_handler)
    server = TestServer(app)
    await server.start_server()
    try:
        if path is None:
            yield f"{server.scheme}://{server.host}:{server.port}"
        else:
            yield str(server.make_url(path))
    finally:
        await server.close()


__all__ = [
    "connect_once",
    "data_server",
    "download_outcome",
    "make_connector",
    "make_outcome",
    "make_writer",
    "matched_pair",
    "other_role",
    "outcome_from_url",
    "pair_dispatches",
    "pair_sdk_with_peer",
    "session_from_url",
    "staged_peer",
    "upload_outcome",
    "wait_accept",
    "wait_offer",
]
