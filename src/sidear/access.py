"""Optional bearer authentication and one-use pairing for a single Sidear process."""

from __future__ import annotations

import asyncio
import secrets
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from starlette.requests import HTTPConnection
from starlette.types import ASGIApp, Receive, Scope, Send

from sidear.core.models import EventType
from sidear.core.session import SessionManager
from sidear.pairing import Device, PairingStore
from sidear.streams import wait_for_stream

PAIR_TTL = 120
COOKIE = "sidear_view"


class PairRequest(BaseModel):
    code: str


@dataclass(frozen=True)
class SessionAccess:
    """The same grant constrains the URL, event feed and snapshot."""

    viewer_session: str | None = None

    def allows(self, method: str, path: str) -> bool:
        sid = self.viewer_session
        if sid is None:
            return path not in {"/api/invites", "/api/devices"}
        return (method, path) in {
            ("GET", f"/api/sessions/{sid}/snapshot"),
            ("GET", f"/api/sessions/{sid}/transcript"),
            ("GET", f"/api/sessions/{sid}/events"),
            ("WS", f"/ws/sessions/{sid}/events"),
        }

    @property
    def event_types(self) -> tuple[EventType, ...] | None:
        if self.viewer_session is None:
            return None
        return (EventType.TRANSCRIPT_FINAL, EventType.TRANSCRIPT_DELTA, EventType.SPEAKER_UPDATED)

    def project(self, snapshot: dict[str, Any], *, diagnostics: bool) -> dict[str, Any]:
        viewer = self.viewer_session is not None
        if not viewer and "status" not in snapshot:
            return snapshot  # Unmanaged SessionContext keeps its original schema.
        if viewer:
            visible = ("session_id", "last_seq", "speakers", "segments", "status", "asr_mode")
            snapshot = {k: snapshot[k] for k in visible if k in snapshot}
            snapshot.update(viewer_role="viewer", states={}, cards=[], inputs=[])
        writable = not viewer and snapshot.get("status") == "running"
        can_mark = writable and diagnostics
        snapshot["permissions"] = {
            "edit_speakers": writable,
            "send_input": writable,
            "flag_anomaly": can_mark,
        }
        snapshot["capabilities"] = (
            {"diagnostics": True, "diagnostics_path": "/markers"}
            if can_mark
            else {"diagnostics": False}
        )
        return snapshot


def session_access(connection: HTTPConnection) -> SessionAccess:
    return connection.scope.get("sidear_access", SessionAccess())


class AccessMiddleware:
    """Protect HTTP, WebSockets, SSE and mounted MCP with the same default-deny rule."""

    def __init__(self, app: ASGIApp, owner: str, store: PairingStore):
        self.app = app
        self.owner = owner
        self.store = store

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] not in ("http", "websocket"):
            await self.app(scope, receive, send)
            return
        conn = HTTPConnection(scope)
        path = scope["path"]
        method = scope.get("method", "WS")
        if (
            method == "GET"
            and (path in ("/", "/api/health", "/api/capabilities") or path.startswith("/assets/"))
        ) or (method == "POST" and path == "/api/pair"):
            await self.app(scope, receive, send)
            return
        header = conn.headers.get("authorization", "")
        token = header.removeprefix("Bearer ") if header.startswith("Bearer ") else ""
        if token.isascii() and secrets.compare_digest(token, self.owner):
            await self.app(scope, receive, send)
            return
        device = await self.store.lookup(token or conn.cookies.get(COOKIE, ""))
        if device and not token and not device.session_id:
            device = None  # Only read-only viewers may authenticate by cookie.
        access = SessionAccess(device.session_id) if device else None
        if not device or not access or not access.allows(method, path):
            if scope["type"] == "websocket":
                await send({"type": "websocket.close", "code": 4403 if device else 4401})
            else:
                code = 403 if device else 401
                await JSONResponse({"detail": "Access denied"}, code)(scope, receive, send)
            return
        scope["sidear_access"] = access
        if method == "WS" or path.endswith("/events"):
            await self._stream(device, scope, receive, send)
        else:
            await self.app(scope, receive, send)

    async def _stream(self, device: Device, scope: Scope, receive: Receive, send: Send) -> None:
        serving = asyncio.ensure_future(self.app(scope, receive, send))
        revoked = asyncio.create_task(device.revoked.wait())
        done = await wait_for_stream(serving, revoked)
        if serving in done:
            return
        if scope["type"] == "websocket":
            await send({"type": "websocket.close", "code": 4403})
        else:
            await send({"type": "http.response.body", "body": b"", "more_body": False})


def install_pairing(
    app: FastAPI, sessions: SessionManager, token_file: Path, store: PairingStore
) -> None:
    owner = token_file.expanduser().read_text(encoding="utf-8").strip()
    if len(owner) < 32 or not owner.isascii() or any(c.isspace() for c in owner):
        raise ValueError("Use a random ASCII token of at least 32 characters without spaces")
    app.add_middleware(AccessMiddleware, owner=owner, store=store)

    async def invite(response: Response, sid: str | None) -> dict[str, Any]:
        response.headers["Cache-Control"] = "no-store"
        return {"code": await store.issue(sid, PAIR_TTL), "expires_in": PAIR_TTL}

    @app.post("/api/invites")
    async def desktop_invite(response: Response) -> dict[str, Any]:
        return await invite(response, None)

    @app.post("/api/sessions/{session_id}/invites")
    async def viewer_invite(session_id: str, response: Response) -> dict[str, Any]:
        if not sessions.has(session_id):
            raise HTTPException(404, "Session not found")
        return await invite(response, session_id)

    @app.post("/api/pair")
    async def pair(body: PairRequest, request: Request, response: Response) -> dict[str, Any]:
        result = await store.redeem(body.code)
        if result is None:
            raise HTTPException(401, "Invalid or expired pairing code")
        device, token = result
        response.headers["Cache-Control"] = "no-store"
        if device.session_id is not None:
            response.set_cookie(
                COOKIE,
                token,
                httponly=True,
                samesite="strict",
                secure=request.url.scheme == "https",
            )
        return {**device.public(), "token": token}

    @app.get("/api/devices")
    async def devices(response: Response) -> dict[str, Any]:
        response.headers["Cache-Control"] = "no-store"
        return {"devices": [device.public() for device in await store.devices()]}

    @app.delete("/api/devices/{device_id}")
    async def revoke(device_id: str) -> dict[str, bool]:
        if not await store.revoke(device_id):
            raise HTTPException(404, "Unknown device")
        return {"ok": True}
