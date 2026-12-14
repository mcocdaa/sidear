"""WebSocket binary PCM16LE audio ingest helper with persistent PTT EOS control."""

from __future__ import annotations

import contextlib
import json
from weakref import WeakKeyDictionary

from fastapi import WebSocket, WebSocketDisconnect

from sidear.core.audio_buffer import SAMPLE_WIDTH
from sidear.core.models import TrackRole
from sidear.core.session import SessionContext

_ACTIVE_WRITERS: WeakKeyDictionary[SessionContext, dict[str, object]] = WeakKeyDictionary()


def _is_eos_control_frame(raw: str) -> bool:
    """Return True iff ``raw`` is a valid JSON object control frame ``{"type": "eos"}``."""
    try:
        payload = json.loads(raw)
    except ValueError:
        return False
    return isinstance(payload, dict) and payload.get("type") == "eos"


async def ingest_ws_audio(
    websocket: WebSocket,
    ctx: SessionContext,
    track: str,
    *,
    role: TrackRole | str = TrackRole.AMBIENT,
    sample_rate: int | None = None,
    source: str | None = None,
) -> int:
    """Receive binary PCM16LE frames and JSON ``{"type": "eos"}`` control frames into ``ctx``.

    Preserves 2-byte sample alignment across arbitrarily fragmented WebSocket frames.
    A JSON text frame ``{"type": "eos"}`` emits ``audio.eos`` without closing the socket
    (enabling persistent PTT connections across multiple utterances). Any other text frame
    closes the socket with RFC 6455 ``1003``. On disconnect, ``audio.eos`` is emitted only
    if audio bytes were pushed since the previous EOS. Returns total PCM bytes ingested.
    """
    resolved_role = TrackRole(role)
    await websocket.accept()
    token = object()
    writers = _ACTIVE_WRITERS.setdefault(ctx, {})
    writers[track] = token
    chunk_source = source or f"ws:{track}"
    eos_source = source or "ws-ingest"
    carry = b""
    total_bytes = 0
    bytes_since_eos = 0

    try:
        while True:
            msg = await websocket.receive()
            if msg.get("type") == "websocket.disconnect":
                break
            if writers.get(track) is not token or ctx.ending:
                with contextlib.suppress(WebSocketDisconnect, RuntimeError):
                    await websocket.close(code=4409, reason="Inactive audio writer")
                break
            text_frame = msg.get("text")
            if text_frame is not None:
                if _is_eos_control_frame(text_frame):
                    carry = b""
                    bytes_since_eos = 0
                    await ctx.end_track(track, role=resolved_role, source=eos_source)
                    continue
                with contextlib.suppress(WebSocketDisconnect, RuntimeError):
                    await websocket.close(
                        code=1003,
                        reason='Expected binary PCM16LE frames or {"type":"eos"}',
                    )
                break
            frame = msg.get("bytes")
            if frame is None:
                with contextlib.suppress(WebSocketDisconnect, RuntimeError):
                    await websocket.close(
                        code=1003,
                        reason='Expected binary PCM16LE frames or {"type":"eos"}',
                    )
                break
            if not frame:
                continue
            buf = carry + frame
            if len(buf) % SAMPLE_WIDTH != 0:
                carry = buf[-1:]
                buf = buf[:-1]
            else:
                carry = b""
            if buf:
                await ctx.push_audio(
                    track,
                    buf,
                    role=resolved_role,
                    sample_rate=sample_rate,
                    source=chunk_source,
                )
                total_bytes += len(buf)
                bytes_since_eos += len(buf)
    except WebSocketDisconnect:
        pass
    except ValueError as exc:
        with contextlib.suppress(WebSocketDisconnect, RuntimeError):
            await websocket.close(code=1008, reason=str(exc)[:120])
    except RuntimeError:
        with contextlib.suppress(WebSocketDisconnect, RuntimeError):
            await websocket.close(code=1001, reason="Session closed")
    finally:
        active_map = _ACTIVE_WRITERS.get(ctx)
        is_active_writer = active_map is not None and active_map.get(track) is token
        if is_active_writer and active_map is not None:
            active_map.pop(track, None)
            if not active_map:
                _ACTIVE_WRITERS.pop(ctx, None)
        if bytes_since_eos > 0 and is_active_writer:
            with contextlib.suppress(RuntimeError, ValueError):
                await ctx.end_track(track, role=resolved_role, source=eos_source)
    return total_bytes
