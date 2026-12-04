"""FastAPI HTTP / SSE / WebSocket server for Sidear Core."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from pydantic import BaseModel

from sidear import __version__
from sidear.core.session import SessionContext, SessionManager, coerce_session_manager
from sidear.sources.ws_ingest import ingest_ws_audio

DEFAULT_CORS_ORIGINS: list[str] = [
    "http://localhost:5173",
    "http://127.0.0.1:5173",
    "http://localhost:4173",
    "http://127.0.0.1:4173",
]

DEFAULT_WEB_DIST = Path(__file__).resolve().parents[2] / "web" / "dist"


class SpeakerUpdateRequest(BaseModel):
    name: str | None = None
    role: str | None = None
    color: str | None = None
    merge_into: str | None = None


class CardCreateRequest(BaseModel):
    plugin: str
    kind: str
    title: str
    body: str
    ttl_sec: float | None = None


def create_app(
    sessions: SessionManager | SessionContext | None = None,
    *,
    web_dist_dir: Path | None = None,
    cors_origins: list[str] | None = None,
    sse_heartbeat_sec: float = 15.0,
) -> FastAPI:
    """Build the Sidear HTTP/SSE/WS FastAPI application.

    Exposes ``app.state.sessions`` and avoids a catch-all root Mount so callers
    (such as ``cli.py`` or ``McpBridge``) can mount ``/mcp`` cleanly.
    When ``sessions`` is ``None``, registers a single ``"default"`` session;
    when an explicit ``SessionManager`` is passed, serves only its registered sessions.
    """
    manager = coerce_session_manager(sessions, default_session_id="default")
    dist_dir = Path(web_dist_dir) if web_dist_dir is not None else DEFAULT_WEB_DIST

    app = FastAPI(title="Sidear", version=__version__)
    app.state.sessions = manager

    app.add_middleware(
        CORSMiddleware,
        allow_origins=cors_origins if cors_origins is not None else DEFAULT_CORS_ORIGINS,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    def _require_session(session_id: str) -> SessionContext:
        ctx = manager.get(session_id)
        if ctx is None:
            raise HTTPException(status_code=404, detail=f"Session not found: {session_id}")
        return ctx

    @app.get("/api/health")
    async def health() -> dict[str, str]:
        return {"status": "ok", "version": __version__}

    @app.get("/api/sessions/{session_id}/snapshot")
    async def get_snapshot(session_id: str) -> dict[str, Any]:
        ctx = _require_session(session_id)
        return ctx.snapshot()

    @app.get("/api/sessions/{session_id}/events")
    async def stream_events_sse(
        request: Request,
        session_id: str,
        since_seq: int = Query(default=0, ge=0),
    ) -> StreamingResponse:
        ctx = _require_session(session_id)

        async def _event_gen() -> AsyncIterator[str]:
            stream = ctx.bus.subscribe_stream(since_seq=since_seq)
            iterator = stream.__aiter__()
            next_task: asyncio.Task[Any] | None = None
            try:
                while True:
                    if await request.is_disconnected():
                        break
                    if next_task is None:
                        next_task = asyncio.create_task(iterator.__anext__())
                    done, _ = await asyncio.wait({next_task}, timeout=sse_heartbeat_sec)
                    if not done:
                        yield ": keepalive\n\n"
                        continue
                    try:
                        event = next_task.result()
                    except StopAsyncIteration:
                        next_task = None
                        break
                    next_task = None
                    yield (
                        f"id: {event.seq}\n"
                        f"event: {event.type.value}\n"
                        f"data: {event.model_dump_json()}\n\n"
                    )
            finally:
                if next_task is not None and not next_task.done():
                    next_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, StopAsyncIteration):
                        await next_task
                await stream.aclose()

        return StreamingResponse(
            _event_gen(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    @app.websocket("/ws/sessions/{session_id}/events")
    async def stream_events_ws(
        websocket: WebSocket,
        session_id: str,
        since_seq: int = Query(default=0, ge=0),
    ) -> None:
        ctx = manager.get(session_id)
        if ctx is None:
            await websocket.accept()
            await websocket.close(code=4404, reason=f"Session not found: {session_id}")
            return
        await websocket.accept()

        async def _writer() -> None:
            try:
                async for event in ctx.bus.subscribe_stream(since_seq=since_seq):
                    await websocket.send_text(event.model_dump_json())
            except (WebSocketDisconnect, RuntimeError):
                pass

        async def _reader() -> None:
            try:
                while True:
                    msg = await websocket.receive()
                    if msg.get("type") == "websocket.disconnect":
                        break
            except (WebSocketDisconnect, RuntimeError):
                pass

        writer_task = asyncio.create_task(_writer())
        reader_task = asyncio.create_task(_reader())
        try:
            await asyncio.wait(
                {writer_task, reader_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
        finally:
            for task in (writer_task, reader_task):
                if not task.done():
                    task.cancel()
            for task in (writer_task, reader_task):
                with contextlib.suppress(asyncio.CancelledError):
                    await task

    @app.websocket("/ws/sessions/{session_id}/audio/{track}")
    async def audio_ingest_ws(
        websocket: WebSocket,
        session_id: str,
        track: str,
    ) -> None:
        ctx = manager.get(session_id)
        if ctx is None:
            await websocket.accept()
            await websocket.close(code=4404, reason=f"Session not found: {session_id}")
            return
        await ingest_ws_audio(websocket, ctx, track)

    @app.post("/api/sessions/{session_id}/speakers/{speaker_id}")
    async def update_speaker(
        session_id: str,
        speaker_id: str,
        body: SpeakerUpdateRequest,
    ) -> dict[str, Any]:
        ctx = _require_session(session_id)
        role = "" if ("role" in body.model_fields_set and body.role is None) else body.role
        merge_into = (
            ""
            if ("merge_into" in body.model_fields_set and body.merge_into is None)
            else body.merge_into
        )
        event = await ctx.update_speaker(
            speaker_id,
            name=body.name,
            role=role,
            color=body.color,
            merge_into=merge_into,
            source="api",
        )
        profile = ctx.speakers.get(speaker_id, resolve_alias=True)
        return {
            "event": event.model_dump(),
            "speaker": profile.model_dump() if profile is not None else None,
        }

    @app.post("/api/sessions/{session_id}/cards")
    async def create_card(
        session_id: str,
        body: CardCreateRequest,
    ) -> dict[str, Any]:
        ctx = _require_session(session_id)
        event = await ctx.emit_card(
            plugin=body.plugin,
            kind=body.kind,
            title=body.title,
            body=body.body,
            ttl_sec=body.ttl_sec,
            source=body.plugin,
        )
        card = ctx.get_card(str(event.payload["card_id"]))
        return {
            "event": event.model_dump(),
            "card": card.model_dump() if card is not None else None,
        }

    @app.get("/", response_model=None)
    async def index() -> FileResponse | JSONResponse:
        index_html = dist_dir / "index.html"
        if index_html.is_file():
            return FileResponse(index_html)
        return JSONResponse(
            {
                "service": "sidear",
                "version": __version__,
                "ui": "not built",
                "health": "/api/health",
            }
        )

    @app.get("/assets/{asset_path:path}", response_model=None)
    async def serve_asset(asset_path: str) -> FileResponse:
        assets_root = (dist_dir / "assets").resolve()
        candidate = (assets_root / asset_path).resolve()
        if not candidate.is_relative_to(assets_root) or not candidate.is_file():
            raise HTTPException(status_code=404, detail="Asset not found")
        return FileResponse(candidate)

    return app
