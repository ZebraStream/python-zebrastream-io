# SPDX-License-Identifier: MIT
"""Shared helpers for Connect/handshake tests that need a tiny raw server.

Several test modules run a handful of aiohttp handlers to inject answer shapes
the scripted in-process stub cannot produce.  They used to carry copies of the
same server context managers, JSON/problem response builders and payload
factories; this module is the superset of those copies.

The role helpers and :func:`freeze_retries` also live here because the shared
``tests/_common.py`` and ``tests/conftest.py`` do not provide them yet; the
timing values match the per-file copies exactly.
"""

from __future__ import annotations

import contextlib
import json
from collections.abc import AsyncIterator, Callable, Mapping
from typing import Any

from aiohttp import web
from aiohttp.test_utils import TestServer

import zebrastream.io._core as core
from zebrastream.io._core import _Offer


def origin_of(request: web.Request) -> str:
    """Return the ``scheme://host:port`` origin of *request*."""
    return f"{request.scheme}://{request.host}"


def mode_for_role(role: str) -> str:
    return "read" if role == "reader" else "write"


def role_for_mode(mode: str) -> str:
    return "reader" if mode == "read" else "writer"


def other_role(role: str) -> str:
    return "writer" if role == "reader" else "reader"


def freeze_retries(monkeypatch: Any) -> None:
    """Make reconnect back-off deterministic and immediate."""
    monkeypatch.setattr(core, "_jitter", lambda: 1.0)
    monkeypatch.setattr(core, "MIN_RECONNECT_INTERVAL", 0.01)
    monkeypatch.setattr(core, "RETRY_BACKOFF_STEP", 0.01)


@contextlib.asynccontextmanager
async def _server(
    wait_handler: Callable[[web.Request], Any],
    decision_handler: Callable[[web.Request], Any],
) -> AsyncIterator[tuple[str, str]]:
    app = web.Application()
    app.router.add_route("*", "/v0/{stream:.*}", wait_handler)
    app.router.add_route("PUT", "/{tail:.*}", decision_handler)
    server = TestServer(app)
    await server.start_server()
    origin = f"{server.scheme}://{server.host}:{server.port}"
    try:
        yield f"{origin}/v0", origin
    finally:
        await server.close()


@contextlib.asynccontextmanager
async def raw_api(
    wait_handler: Callable[[web.Request], Any],
    decision_handler: Callable[[web.Request], Any] | None = None,
) -> AsyncIterator[tuple[str, str]]:
    """Serve waits under ``/v0`` and decision PUTs at any path.

    Yields ``(connect_api_url, origin)``; when *decision_handler* is omitted
    the wait handler answers decisions too.
    """
    async with _server(wait_handler, decision_handler or wait_handler) as pair:
        yield pair


@contextlib.asynccontextmanager
async def raw_decision_api(handler: Callable[[web.Request], Any]) -> AsyncIterator[str]:
    """Serve a raw PUT decision route and yield its origin (no path)."""
    async with _server(handler, handler) as (_base, origin):
        yield origin


def json_response(payload: Mapping[str, Any], status: int = 200, **headers: str) -> web.Response:
    return web.Response(
        status=status,
        body=json.dumps(payload).encode(),
        content_type="application/json",
        headers=headers,
    )


def problem_payload(
    name: str,
    status: int,
    detail: str = "",
    *,
    message: str | None = None,
    peer: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "type": f"urn:zebrastream:problem:{name}",
        "title": "Error",
        "status": status,
        "detail": detail,
    }
    if message is not None:
        payload["message"] = message
    if peer is not None:
        payload["peer"] = dict(peer)
    return payload


def problem_response(
    name: str,
    status: int,
    detail: str = "",
    *,
    headers: Mapping[str, str] | None = None,
    message: str | None = None,
    peer: Mapping[str, Any] | None = None,
) -> web.Response:
    return web.Response(
        status=status,
        body=json.dumps(problem_payload(name, status, detail, message=message, peer=peer)).encode(),
        content_type="application/problem+json",
        headers=dict(headers or {}),
    )


def offer_payload(
    origin: str,
    *,
    session: str = "raw-session",
    role: str = "reader",
    expires_in: int = 2,
    peer_params: Mapping[str, Any] | None = None,
    decision_secret: str = "SECRET",
) -> dict[str, Any]:
    return {
        "status": 200,
        "state": "matched",
        "session": session,
        "role": role,
        "expires_in": expires_in,
        "peer": {"role": other_role(role), "params": dict(peer_params or {})},
        "accept": {"url": f"{origin}/decision:accept?access_token={decision_secret}"},
        "reject": {"url": f"{origin}/decision:reject?access_token={decision_secret}"},
    }


def outcome_payload(
    *,
    origin: str | None = None,
    session: str = "raw-session",
    role: str = "reader",
    peer_params: Mapping[str, Any] | None = None,
    peer_reply: Mapping[str, Any] | None = None,
    transfer: bool = True,
    transfer_url: str | None = None,
    access_token: str = "transfer-token",
    expires_in: int = 600,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "status": 200,
        "state": "dispatched",
        "session": session,
        "role": role,
        "peer": {
            "role": other_role(role),
            "params": dict(peer_params or {}),
            "reply": dict(peer_reply or {}),
        },
    }
    if transfer:
        if transfer_url is None:
            if origin is None:
                raise ValueError("outcome_payload needs origin or transfer_url for the transfer")
            transfer_url = f"{origin}/data?mode={mode_for_role(role)}&session={session}"
        payload["transfer"] = {
            "url": transfer_url,
            "access_token": access_token,
            "expires_in": expires_in,
        }
    return payload


def offer(
    origin: str,
    *,
    session: str = "raw-session",
    role: str = "reader",
    expires_in: int = 1,
    token: str = "opaque",
) -> _Offer:
    return _Offer(
        session=session,
        role=role,
        peer_role=other_role(role),
        accept_url=f"{origin}/decision:accept?access_token={token}",
        reject_url=f"{origin}/decision:reject?access_token={token}",
        expires_in=expires_in,
    )
