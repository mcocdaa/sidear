"""Optional bearer authentication and one-use pairing for a single Sidear process."""

from __future__ import annotations

import asyncio
import secrets
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from starlette.requests import HTTPConnection
from starlette.types import ASGIApp, Receive, Scope, Send

from sidear.core.session import SessionManager

PAIR_TTL = 120
COOKIE = "sidear_view"


class PairRequest(BaseModel):
    code: str


@dataclass
class Device:
    device_id: str
    session_id: str | None
    revoked: asyncio.Event = field(default_factory=asyncio.Event)


class Pairing:
    def __init__(self, token_file: Path):
        self.owner = token_file.expanduser().read_text(encoding="utf-8").strip()
        if len(self.owner) < 32 or not self.owner.isascii() or any(c.isspace() for c in self.owner):
            raise ValueError("Use a random ASCII token of at least 32 characters without spaces")
        self.invites: dict[str, tuple[float, str | None]] = {}
        self.devices: dict[str, Device] = {}

    def invite(self, session_id: str | None) -> dict[str, Any]:
        now = time.monotonic()
        self.invites = {k: v for k, v in self.invites.items() if v[0] > now}
        code = secrets.token_urlsafe(24)
        self.invites[code] = now + PAIR_TTL, session_id
        return {"code": code, "expires_in": PAIR_TTL}

    def revoke(self, device: Device) -> None:
        device.revoked.set()
        self.devices = {k: v for k, v in self.devices.items() if v is not device}

    def forget_session(self, sid: str) -> None:
        self.invites = {k: v for k, v in self.invites.items() if v[1] != sid}
        for device in list(self.devices.values()):
            if device.session_id == sid:
                self.revoke(device)


class AccessMiddleware:
    """Protect HTTP, WebSockets, SSE and mounted MCP with the same default-deny rule."""

    def __init__(self, app: ASGIApp, pairing: Pairing):
        self.app = app
        self.pairing = pairing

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
        if token.isascii() and secrets.compare_digest(token, self.pairing.owner):
            await self.app(scope, receive, send)
            return
        device = self.pairing.devices.get(token or conn.cookies.get(COOKIE, ""))
        if device and not token and not device.session_id:
            device = None  # Only read-only viewers may authenticate by cookie.
        if not device or not self._allowed(device, method, path):
            if scope["type"] == "websocket":
                await send({"type": "websocket.close", "code": 4403 if device else 4401})
            else:
                code = 403 if device else 401
                await JSONResponse({"detail": "Access denied"}, code)(scope, receive, send)
            return
        scope["sidear_viewer"] = device.session_id
        if method == "WS" or path.endswith("/events"):
            await self._stream(device, scope, receive, send)
        else:
            await self.app(scope, receive, send)

    @staticmethod
    def _allowed(device: Device, method: str, path: str) -> bool:
        sid = device.session_id
        if sid is None:
            return path not in {"/api/invites", "/api/devices"}
        return (method, path) in {
            ("GET", f"/api/sessions/{sid}/snapshot"),
            ("GET", f"/api/sessions/{sid}/transcript"),
            ("GET", f"/api/sessions/{sid}/events"),
            ("WS", f"/ws/sessions/{sid}/events"),
        }

    async def _stream(self, device: Device, scope: Scope, receive: Receive, send: Send) -> None:
        serving = asyncio.ensure_future(self.app(scope, receive, send))
        revoked = asyncio.create_task(device.revoked.wait())
        try:
            await asyncio.wait({serving, revoked}, return_when=asyncio.FIRST_COMPLETED)
            if serving.done():
                await serving
            elif scope["type"] == "websocket":
                await send({"type": "websocket.close", "code": 4403})
            else:
                await send({"type": "http.response.body", "body": b"", "more_body": False})
        finally:
            serving.cancel()
            revoked.cancel()
            await asyncio.gather(serving, revoked, return_exceptions=True)


def install_pairing(app: FastAPI, sessions: SessionManager, token_file: Path) -> Pairing:
    pairing = Pairing(token_file)
    app.add_middleware(AccessMiddleware, pairing=pairing)

    @app.post("/api/invites")
    async def desktop_invite(response: Response) -> dict[str, Any]:
        response.headers["Cache-Control"] = "no-store"
        return pairing.invite(None)

    @app.post("/api/sessions/{session_id}/invites")
    async def viewer_invite(session_id: str, response: Response) -> dict[str, Any]:
        if not sessions.has(session_id):
            raise HTTPException(404, "Session not found")
        response.headers["Cache-Control"] = "no-store"
        return pairing.invite(session_id)

    @app.post("/api/pair")
    async def pair(body: PairRequest, request: Request, response: Response) -> dict[str, Any]:
        invite = pairing.invites.pop(body.code, None)
        if not invite or invite[0] <= time.monotonic():
            raise HTTPException(401, "Invalid or expired pairing code")
        sid = invite[1]
        token = secrets.token_urlsafe(32)
        device = Device(secrets.token_hex(12), sid)
        pairing.devices[token] = device
        response.headers["Cache-Control"] = "no-store"
        if sid is not None:
            response.set_cookie(
                COOKIE,
                token,
                httponly=True,
                samesite="strict",
                secure=request.url.scheme == "https",
            )
        return {
            "role": "viewer" if sid is not None else "desktop",
            "session_id": sid,
            "token": token,
            "device_id": device.device_id,
        }

    @app.get("/api/devices")
    async def devices(response: Response) -> dict[str, Any]:
        response.headers["Cache-Control"] = "no-store"
        return {
            "devices": [
                {
                    "device_id": device.device_id,
                    "role": "viewer" if device.session_id is not None else "desktop",
                    "session_id": device.session_id,
                }
                for device in pairing.devices.values()
            ]
        }

    @app.delete("/api/devices/{device_id}")
    async def revoke(device_id: str) -> dict[str, bool]:
        for device in pairing.devices.values():
            if device.device_id == device_id:
                pairing.revoke(device)
                return {"ok": True}
        raise HTTPException(404, "Unknown device")

    return pairing
