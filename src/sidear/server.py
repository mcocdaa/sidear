"""FastAPI HTTP / SSE / WebSocket server for Sidear Core."""

from __future__ import annotations

import asyncio
import contextlib
import math
import re
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlsplit
from uuid import uuid4

from fastapi import FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse, StreamingResponse
from pydantic import BaseModel, Field, StrictBool, field_validator

from sidear import __version__
from sidear.access import install_pairing
from sidear.core.audio_buffer import _safe_filename
from sidear.core.base import SidearRuntime
from sidear.core.models import EventType, TrackRole
from sidear.core.session import SessionContext, SessionManager, coerce_session_manager
from sidear.quality import SessionQuality
from sidear.sinks.archive import render_markdown
from sidear.sources.ws_ingest import ingest_ws_audio

DEFAULT_CORS_ORIGINS: list[str] = [
    "http://localhost:5173",
    "http://127.0.0.1:5173",
    "http://localhost:4173",
    "http://127.0.0.1:4173",
]

DEFAULT_WEB_DIST = Path(__file__).resolve().parents[2] / "web" / "dist"


async def _next_item[T](iterator: AsyncIterator[T]) -> T:
    return await anext(iterator)


class SessionCreateRequest(BaseModel):
    session_id: str | None = None
    diagnostics: StrictBool = False


class IncidentRequest(BaseModel):
    seg_id: str | None = None


_CAPTION_EVENTS = (
    EventType.TRANSCRIPT_FINAL,
    EventType.TRANSCRIPT_DELTA,
    EventType.SPEAKER_UPDATED,
)


class SpeakerUpdateRequest(BaseModel):
    name: str | None = None
    role: str | None = None
    color: str | None = None
    merge_into: str | None = None


class SegmentSpeakerRequest(BaseModel):
    speaker_id: str

    @field_validator("speaker_id")
    @classmethod
    def _non_blank_speaker(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("speaker_id must be non-empty")
        return cleaned


class CardCreateRequest(BaseModel):
    card_id: str | None = None
    plugin: str
    kind: str
    title: str
    body: str
    reply_to: str | None = None
    ttl_sec: float | None = Field(default=None, allow_inf_nan=False)


class UserInputCreateRequest(BaseModel):
    text: str
    modality: Literal["text", "voice"] = "text"
    target: str | None = None
    reply_to: str | None = None

    @field_validator("text")
    @classmethod
    def _non_blank_text(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("text must be non-empty")
        return cleaned


class StatePatchRequest(BaseModel):
    patch: dict[str, Any]
    mode: Literal["merge", "replace"] = "merge"
    source: str = "http"


class ContextDocPutRequest(BaseModel):
    content: str


class MediaStopRequest(BaseModel):
    channel: str | None = None
    media_id: str | None = None


def _normalize_origin(raw: str) -> str | None:
    """Normalize an HTTP(S) origin to lowercase ``scheme://host[:port]``, or None if invalid."""
    text = raw.strip()
    if not text:
        return None
    try:
        parsed = urlsplit(text)
    except ValueError:
        return None
    scheme = parsed.scheme.lower()
    if scheme not in ("http", "https"):
        return None
    if parsed.username is not None or parsed.password is not None:
        return None
    if parsed.path not in ("", "/") or parsed.query or parsed.fragment:
        return None
    host = parsed.hostname
    if not host:
        return None
    try:
        port = parsed.port
    except ValueError:
        return None
    host_str = f"[{host}]" if ":" in host else host
    default_port = 80 if scheme == "http" else 443
    port_str = "" if port is None or port == default_port else f":{port}"
    return f"{scheme}://{host_str}{port_str}"


def _is_allowed_ws_origin(
    origin: str,
    host: str | None,
    allowed_origins: set[str],
    *,
    allow_all: bool = False,
) -> bool:
    if allow_all:
        return True
    normalized = _normalize_origin(origin)
    if normalized is None:
        return False
    if normalized in allowed_origins:
        return True
    if host:
        cleaned_host = host.strip()
        for scheme in ("http", "https"):
            same_origin = _normalize_origin(f"{scheme}://{cleaned_host}")
            if same_origin is not None and normalized == same_origin:
                return True
    return False


def _sanitize_header_value(value: str, *, default: str = "") -> str:
    """Strip CR/LF and ASCII control characters from an HTTP response header value."""
    cleaned = "".join(ch for ch in value if ch >= " " and ch != "\x7f").strip()
    return cleaned or default


def signal_shutdown(app: FastAPI) -> None:
    """Wake active SSE, WebSocket, and media streams so ASGI servers shut down promptly."""
    event = getattr(app.state, "shutdown_event", None)
    if isinstance(event, asyncio.Event):
        event.set()


def create_app(
    sessions: SessionManager | SessionContext | None = None,
    *,
    web_dist_dir: Path | None = None,
    cors_origins: list[str] | None = None,
    sse_heartbeat_sec: float = 15.0,
    configure_session: Callable[[SidearRuntime], None] | None = None,
    diagnostics_dir: Path | None = None,
    access_token_file: Path | None = None,
) -> FastAPI:
    """Build the Sidear HTTP/SSE/WS FastAPI application (strict session lookup)."""
    manager = coerce_session_manager(sessions, default_session_id="default")
    dist_dir = Path(web_dist_dir) if web_dist_dir is not None else DEFAULT_WEB_DIST
    resolved_cors = list(cors_origins) if cors_origins is not None else list(DEFAULT_CORS_ORIGINS)
    allow_all_ws_origins = "*" in resolved_cors
    allowed_ws_origins = {
        norm for orig in resolved_cors if (norm := _normalize_origin(orig)) is not None
    }
    shutdown_event = asyncio.Event()
    shutdown_loop: asyncio.AbstractEventLoop | None = None

    app = FastAPI(title="Sidear", version=__version__)
    app.state.sessions = manager
    app.state.shutdown_event = shutdown_event
    pairing = install_pairing(app, manager, access_token_file) if access_token_file else None
    starting: set[str] = set()
    completed: dict[str, tuple[str, SessionQuality | None]] = {}

    def _get_shutdown_event() -> asyncio.Event:
        nonlocal shutdown_event, shutdown_loop
        loop = asyncio.get_running_loop()
        current = getattr(app.state, "shutdown_event", shutdown_event)
        if not isinstance(current, asyncio.Event):
            current = shutdown_event
        if shutdown_loop is not None and shutdown_loop is not loop:
            fresh = asyncio.Event()
            if current.is_set():
                fresh.set()
            shutdown_event = fresh
            app.state.shutdown_event = fresh
            current = fresh
        else:
            shutdown_event = current
        shutdown_loop = loop
        return current

    @app.exception_handler(RequestValidationError)
    async def _validation_error_handler(
        _request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        detail = jsonable_encoder(
            exc.errors(),
            custom_encoder={float: lambda v: v if math.isfinite(v) else str(v)},
        )
        return JSONResponse(status_code=422, content={"detail": detail})

    app.add_middleware(
        CORSMiddleware,
        allow_origins=resolved_cors,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    def _require_session(session_id: str) -> SessionContext:
        ctx = manager.get(session_id)
        if ctx is None:
            raise HTTPException(status_code=404, detail=f"Session not found: {session_id}")
        return ctx

    def _running(session_id: str) -> SessionContext:
        ctx = _require_session(session_id)
        if ctx.ending:
            raise HTTPException(409, "Session is ending or finished")
        return ctx

    async def _wait_for_final_snapshot(ctx: SessionContext) -> None:
        # The bus finishes before archives and incident files are closed. A client
        # that fetches a snapshot on EOF should already see the terminal state.
        if ctx.ending and not ctx.finished and manager.get(ctx.session_id) is ctx:
            await manager.finish_session(ctx.session_id)

    def _monitor(session_id: str) -> SessionQuality | None:
        rt = manager.get_runtime(session_id)
        if rt is None:
            return completed[session_id][1] if session_id in completed else None
        return next((s for s in rt.sinks if isinstance(s, SessionQuality)), None)

    def _asr_mode(session_id: str) -> str:
        runtime = manager.get_runtime(session_id)
        if runtime is None:
            return completed[session_id][0] if session_id in completed else "none"
        modes = dict.fromkeys(
            mode
            for processor in runtime.processors
            if isinstance(mode := getattr(processor, "asr_mode", None), str) and mode
        )
        return " + ".join(modes) or "none"

    async def _require_ws_session(websocket: WebSocket, session_id: str) -> SessionContext | None:
        origin = websocket.headers.get("origin")
        if origin is not None and not _is_allowed_ws_origin(
            origin,
            websocket.headers.get("host"),
            allowed_ws_origins,
            allow_all=allow_all_ws_origins,
        ):
            await websocket.close(code=1008, reason="Origin not allowed")
            return None
        ctx = manager.get(session_id)
        if ctx is None:
            await websocket.accept()
            await websocket.close(code=4404, reason=f"Session not found: {session_id}")
        return ctx

    @app.get("/api/health")
    async def health() -> dict[str, str]:
        return {"status": "ok", "version": __version__}

    @app.get("/api/capabilities")
    async def capabilities() -> dict[str, bool]:
        return {"diagnostics": diagnostics_dir is not None, "pairing": pairing is not None}

    @app.get("/api/sessions")
    async def list_sessions() -> dict[str, list[str]]:
        return {"sessions": manager.list_ids()}

    @app.post("/api/sessions", status_code=201)
    async def create_session(body: SessionCreateRequest | None = None) -> dict[str, str]:
        raw_id = body.session_id if body is not None else None
        if raw_id is None:
            sid = f"session-{uuid4().hex[:8]}"
        else:
            sid = raw_id.strip()
            if not sid:
                raise HTTPException(status_code=422, detail="session_id must be non-empty")
        if manager.has(sid) or sid in starting:
            raise HTTPException(status_code=409, detail=f"Session already exists: {sid}")
        enabled = body is not None and body.diagnostics
        if enabled and diagnostics_dir is None:
            raise HTTPException(409, "The server does not allow incident recording")
        if not re.fullmatch(r"[A-Za-z0-9-][A-Za-z0-9._-]{0,95}", sid):
            raise HTTPException(422, "Use a short URL-safe session ID")
        if configure_session is None and not enabled:
            return {"session_id": manager.create(sid).session_id}

        # Do not expose a session to WS, HTTP or MCP before its models and sinks are ready.
        starting.add(sid)
        ctx = SessionContext(sid)
        runtime = SidearRuntime(ctx)
        try:
            if configure_session is not None:
                await asyncio.to_thread(configure_session, runtime)
            runtime.add_sink(SessionQuality(runtime, diagnostics_dir if enabled else None))
            await runtime.start()
            manager.register(ctx)
            manager.attach_runtime(sid, runtime)
        except BaseException as exc:
            await runtime.stop()
            if isinstance(exc, Exception):
                raise HTTPException(503, "Session initialization failed") from exc
            raise
        finally:
            starting.discard(sid)
        return {"session_id": sid}

    @app.delete("/api/sessions/{session_id}")
    async def delete_session(session_id: str) -> dict[str, Any]:
        closed = await manager.close_session(session_id)
        if not closed:
            raise HTTPException(status_code=404, detail=f"Session not found: {session_id}")
        completed.pop(session_id, None)
        if pairing:
            pairing.forget_session(session_id)
        return {"ok": True, "session_id": session_id}

    def _snapshot(session_id: str, *, viewer: bool = False) -> dict[str, Any]:
        ctx = _require_session(session_id)
        snapshot = ctx.snapshot()
        runtime = manager.get_runtime(session_id)
        if runtime is not None or ctx.ending:
            snapshot["status"] = (
                "finished" if ctx.finished else "finishing" if ctx.ending else "running"
            )
            snapshot["asr_mode"] = _asr_mode(session_id)
        if runtime is not None or ctx.ending or viewer:
            writable = not viewer and not ctx.ending
            monitor = _monitor(session_id) if writable else None
            can_mark = monitor is not None and monitor.recorder is not None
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
        if viewer:
            snapshot.update(viewer_role="viewer", states={}, cards=[], inputs=[])
        return snapshot

    @app.get("/api/sessions/{session_id}/snapshot")
    async def get_snapshot(session_id: str, request: Request) -> dict[str, Any]:
        return _snapshot(session_id, viewer=bool(request.scope.get("sidear_viewer")))

    @app.get("/api/sessions/{session_id}/quality")
    async def quality(session_id: str) -> dict[str, Any]:
        _require_session(session_id)
        monitor = _monitor(session_id)
        if monitor:
            return monitor.snapshot()
        return {"diagnostics": False, "tracks": {}, "markers": []}

    @app.post("/api/sessions/{session_id}/markers", status_code=202)
    async def mark(session_id: str, body: IncidentRequest) -> dict[str, Any]:
        ctx = _running(session_id)
        monitor = _monitor(session_id)
        if monitor is None or monitor.recorder is None:
            raise HTTPException(409, "Incident recording is off for this session")
        try:
            return monitor.recorder.mark(ctx, monitor.last_audio, seg_id=body.seg_id).public()
        except KeyError as exc:
            raise HTTPException(404, "No such ambient final") from exc
        except IndexError as exc:
            raise HTTPException(410, str(exc)) from exc
        except OverflowError as exc:
            raise HTTPException(429, str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from exc

    @app.post("/api/sessions/{session_id}/finish")
    async def finish_session(session_id: str) -> dict[str, Any]:
        ctx = _require_session(session_id)
        if not ctx.finished:
            # Stop runs independently of the HTTP connection. Keep the monitor
            # across a cancelled request. It releases the runtime on stop.
            completed[session_id] = (_asr_mode(session_id), _monitor(session_id))
            await manager.finish_session(session_id)
            if manager.get(session_id) is not ctx:
                raise HTTPException(404, "Session released")
        return _snapshot(session_id)

    @app.get("/api/sessions/{session_id}/transcript")
    async def get_transcript(
        session_id: str,
        final_only: bool = Query(default=True),
        limit: int = Query(default=50, ge=0, le=500),
        speaker_id: str | None = Query(default=None),
        since_seq: int | None = Query(default=None, ge=0),
        query: str | None = Query(default=None),
    ) -> dict[str, Any]:
        return _require_session(session_id).transcript_payload(
            final_only=final_only,
            limit=limit,
            speaker_id=speaker_id,
            since_seq=since_seq,
            query=query,
        )

    @app.get("/api/sessions/{session_id}/export", response_model=None)
    async def export_session(
        session_id: str,
        export_format: Literal["md", "json"] = Query(default="md", alias="format"),
        include_cards: bool = Query(default=True),
    ) -> PlainTextResponse | JSONResponse:
        ctx = _require_session(session_id)
        if export_format == "json":
            return JSONResponse(ctx.snapshot())
        safe_id = _safe_filename(ctx.session_id, default="session")
        return PlainTextResponse(
            render_markdown(ctx, include_cards=include_cards),
            media_type="text/markdown; charset=utf-8",
            headers={"Content-Disposition": f'attachment; filename="{safe_id}.md"'},
        )

    @app.get("/api/sessions/{session_id}/events")
    async def stream_events_sse(
        request: Request,
        session_id: str,
        since_seq: int = Query(default=0, ge=0),
    ) -> StreamingResponse:
        ctx = _require_session(session_id)

        async def _event_gen() -> AsyncIterator[str]:
            def _format_sse(ev: Any) -> str:
                return f"id: {ev.seq}\nevent: {ev.type.value}\ndata: {ev.model_dump_json()}\n\n"

            shutdown = _get_shutdown_event()
            events = _CAPTION_EVENTS if request.scope.get("sidear_viewer") else None
            stream = ctx.bus.subscribe_stream(since_seq=since_seq, event_types=events)
            iterator = stream.__aiter__()
            next_task: asyncio.Task[Any] | None = None
            shutdown_task: asyncio.Task[Any] | None = None
            exhausted = False
            try:
                while not shutdown.is_set() and not await request.is_disconnected():
                    if next_task is None:
                        next_task = asyncio.create_task(_next_item(iterator))
                    if shutdown_task is None:
                        shutdown_task = asyncio.create_task(shutdown.wait())
                    done, _ = await asyncio.wait(
                        {next_task, shutdown_task},
                        timeout=sse_heartbeat_sec,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if next_task in done:
                        try:
                            event = next_task.result()
                        except StopAsyncIteration:
                            next_task = None
                            exhausted = True
                            await _wait_for_final_snapshot(ctx)
                            break
                        next_task = None
                        yield _format_sse(event)
                        continue
                    if shutdown_task in done or shutdown.is_set():
                        break
                    yield ": keepalive\n\n"

                if shutdown.is_set() and not exhausted:
                    while not await request.is_disconnected():
                        if next_task is None:
                            next_task = asyncio.create_task(_next_item(iterator))
                        if not next_task.done():
                            done, _ = await asyncio.wait({next_task}, timeout=0.05)
                            if not done:
                                break
                        try:
                            event = next_task.result()
                        except StopAsyncIteration:
                            next_task = None
                            break
                        next_task = None
                        yield _format_sse(event)
            finally:
                for task in (next_task, shutdown_task):
                    if task is not None:
                        if not task.done():
                            task.cancel()
                        with contextlib.suppress(asyncio.CancelledError, StopAsyncIteration):
                            await task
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
        ctx = await _require_ws_session(websocket, session_id)
        if ctx is None:
            return
        await websocket.accept()
        shutdown = _get_shutdown_event()
        if shutdown.is_set():
            with contextlib.suppress(WebSocketDisconnect, RuntimeError):
                await websocket.close(code=1001, reason="Server shutting down")
            return

        async def _writer() -> None:
            with contextlib.suppress(WebSocketDisconnect, RuntimeError):
                async with contextlib.aclosing(
                    ctx.bus.subscribe_stream(
                        since_seq=since_seq,
                        event_types=_CAPTION_EVENTS
                        if websocket.scope.get("sidear_viewer")
                        else None,
                    )
                ) as stream:
                    async for event in stream:
                        await websocket.send_text(event.model_dump_json())
                await _wait_for_final_snapshot(ctx)
                await websocket.close(code=1000, reason="Event stream complete")

        async def _reader() -> None:
            with contextlib.suppress(WebSocketDisconnect, RuntimeError):
                while True:
                    msg = await websocket.receive()
                    if msg.get("type") == "websocket.disconnect":
                        break

        async def _shutdown_watcher() -> None:
            await shutdown.wait()
            with contextlib.suppress(WebSocketDisconnect, RuntimeError):
                await websocket.close(code=1001, reason="Server shutting down")

        tasks = (
            asyncio.create_task(_writer()),
            asyncio.create_task(_reader()),
            asyncio.create_task(_shutdown_watcher()),
        )
        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        finally:
            # Cancel/await individually: asyncio.gather wraps a _GatheringFuture
            # that strips AnyIO CancelScope messages on WebSocket disconnect.
            for task in tasks:
                if not task.done():
                    task.cancel()
            for task in tasks:
                with contextlib.suppress(asyncio.CancelledError):
                    await task

    @app.websocket("/ws/sessions/{session_id}/audio/{track}")
    async def audio_ingest_ws(
        websocket: WebSocket,
        session_id: str,
        track: str,
        role: str = Query(default=TrackRole.AMBIENT.value),
        sample_rate: int | None = Query(default=None, gt=0, le=192_000),
    ) -> None:
        ctx = await _require_ws_session(websocket, session_id)
        if ctx is None:
            return
        if ctx.ending:
            await websocket.accept()
            await websocket.close(code=4409, reason="Session ending")
            return
        try:
            track_role = TrackRole(role)
        except ValueError:
            await websocket.accept()
            await websocket.close(code=1008, reason=f"Invalid track role: {role!r}")
            return
        shutdown = _get_shutdown_event()
        if shutdown.is_set():
            await websocket.accept()
            with contextlib.suppress(WebSocketDisconnect, RuntimeError):
                await websocket.close(code=1001, reason="Server shutting down")
            return

        ingest_task = asyncio.create_task(
            ingest_ws_audio(websocket, ctx, track, role=track_role, sample_rate=sample_rate)
        )
        shutdown_task = asyncio.create_task(shutdown.wait())
        ending_task = asyncio.create_task(ctx.wait_ending())
        try:
            done, _ = await asyncio.wait(
                {ingest_task, shutdown_task, ending_task}, return_when=asyncio.FIRST_COMPLETED
            )
            if ingest_task not in done:
                with contextlib.suppress(WebSocketDisconnect, RuntimeError):
                    await websocket.close(code=1001, reason="Server shutting down")
                ingest_task.cancel()
        finally:
            for task in (ingest_task, shutdown_task, ending_task):
                if not task.done():
                    task.cancel()
            for task in (ingest_task, shutdown_task, ending_task):
                with contextlib.suppress(asyncio.CancelledError):
                    await task

    @app.post("/api/sessions/{session_id}/inputs")
    async def create_user_input(
        session_id: str,
        body: UserInputCreateRequest,
    ) -> dict[str, Any]:
        ctx = _running(session_id)
        event = await ctx.emit_user_input(
            text=body.text,
            modality=body.modality,
            target=body.target,
            reply_to=body.reply_to,
            source="http",
        )
        return {"input": event.payload, "seq": event.seq}

    @app.post("/api/sessions/{session_id}/state/{namespace}")
    async def patch_session_state(
        session_id: str,
        namespace: str,
        body: StatePatchRequest,
    ) -> dict[str, Any]:
        ctx = _running(session_id)
        ns = namespace.strip()
        if not ns:
            raise HTTPException(status_code=422, detail="namespace must be non-empty")
        event = await ctx.patch_state(
            ns,
            body.patch,
            op=body.mode,
            source=body.source.strip() or "http",
        )
        return {"namespace": ns, "state": ctx.states.get(ns), "seq": event.seq}

    @app.put("/api/sessions/{session_id}/context/{name}")
    async def put_context_doc(
        session_id: str,
        name: str,
        body: ContextDocPutRequest,
    ) -> dict[str, Any]:
        ctx = _running(session_id)
        doc_name = name.strip()
        if not doc_name:
            raise HTTPException(status_code=422, detail="Context document name must be non-empty")
        ctx.context_docs[doc_name] = body.content
        return {"name": doc_name, "chars": len(body.content)}

    @app.delete("/api/sessions/{session_id}/context/{name}")
    async def delete_context_doc(session_id: str, name: str) -> dict[str, Any]:
        ctx = _running(session_id)
        doc_name = name.strip()
        if doc_name not in ctx.context_docs:
            raise HTTPException(status_code=404, detail=f"Context document not found: {name}")
        del ctx.context_docs[doc_name]
        return {"ok": True, "name": doc_name}

    @app.get("/api/sessions/{session_id}/media/{media_id}")
    async def stream_media(request: Request, session_id: str, media_id: str) -> StreamingResponse:
        ctx = _running(session_id)
        meta = ctx.media.get_meta(media_id)
        if meta is None or meta.cancelled:
            raise HTTPException(status_code=404, detail=f"Media not found: {media_id}")
        headers: dict[str, str] = {
            "Cache-Control": "no-store",
            "X-Accel-Buffering": "no",
            "X-Sidear-Channel": _sanitize_header_value(meta.channel, default="default"),
        }
        if meta.sample_rate is not None:
            headers["X-Sidear-Sample-Rate"] = str(meta.sample_rate)

        async def _media_gen() -> AsyncIterator[bytes]:
            shutdown = _get_shutdown_event()
            stream = ctx.media.stream(media_id)
            iterator = stream.__aiter__()
            next_task: asyncio.Task[bytes] | None = None
            shutdown_task: asyncio.Task[bool] | None = None
            try:
                while not shutdown.is_set() and not await request.is_disconnected():
                    if next_task is None:
                        next_task = asyncio.create_task(_next_item(iterator))
                    if shutdown_task is None:
                        shutdown_task = asyncio.create_task(shutdown.wait())
                    done, _ = await asyncio.wait(
                        {next_task, shutdown_task},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if next_task in done:
                        try:
                            chunk = next_task.result()
                        except (StopAsyncIteration, KeyError):
                            next_task = None
                            break
                        next_task = None
                        yield chunk
                        continue
                    if shutdown_task in done or shutdown.is_set():
                        break
            finally:
                for task in (next_task, shutdown_task):
                    if task is not None:
                        if not task.done():
                            task.cancel()
                        with contextlib.suppress(
                            asyncio.CancelledError, StopAsyncIteration, KeyError
                        ):
                            await task
                await stream.aclose()

        return StreamingResponse(_media_gen(), media_type=meta.mime, headers=headers)

    @app.post("/api/sessions/{session_id}/media/stop")
    async def stop_media(
        session_id: str,
        body: MediaStopRequest | None = None,
    ) -> dict[str, Any]:
        ctx = _running(session_id)
        req = body or MediaStopRequest()
        event = await ctx.stop_media(
            channel=req.channel,
            media_id=req.media_id,
            source="http",
        )
        return {"ok": True, "seq": event.seq, "media": event.payload}

    @app.post("/api/sessions/{session_id}/speakers/{speaker_id}")
    async def update_speaker(
        session_id: str,
        speaker_id: str,
        body: SpeakerUpdateRequest,
    ) -> dict[str, Any]:
        ctx = _running(session_id)
        fields = body.model_fields_set
        role = "" if ("role" in fields and body.role is None) else body.role
        merge_into = "" if ("merge_into" in fields and body.merge_into is None) else body.merge_into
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

    @app.post("/api/sessions/{session_id}/segments/{seg_id}/speaker")
    async def reassign_segment_speaker(
        session_id: str,
        seg_id: str,
        body: SegmentSpeakerRequest,
    ) -> dict[str, Any]:
        ctx = _running(session_id)
        try:
            event = await ctx.reassign_segment_speaker(seg_id, body.speaker_id, source="api")
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=f"Segment not found: {seg_id}") from exc
        resolved_spk = str(event.payload["speaker_id"])
        profile = ctx.speakers.get(resolved_spk, resolve_alias=True)
        seg = next((s for s in ctx.segments if s.seg_id == seg_id), None)
        return {
            "event": event.model_dump(),
            "segment": seg.model_dump() if seg is not None else None,
            "speaker": profile.model_dump() if profile is not None else None,
        }

    @app.post("/api/sessions/{session_id}/cards")
    async def create_card(session_id: str, body: CardCreateRequest) -> dict[str, Any]:
        ctx = _running(session_id)
        event = await ctx.emit_card(
            card_id=body.card_id,
            plugin=body.plugin,
            kind=body.kind,
            title=body.title,
            body=body.body,
            ttl_sec=body.ttl_sec,
            reply_to=body.reply_to,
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
