"""WebSocket binary PCM16LE audio ingest helper."""

from __future__ import annotations

from fastapi import WebSocket, WebSocketDisconnect

from sidear.core.audio_buffer import SAMPLE_WIDTH
from sidear.core.session import SessionContext


async def ingest_ws_audio(
    websocket: WebSocket,
    ctx: SessionContext,
    track: str,
    *,
    source: str | None = None,
) -> int:
    """Receive binary 16 kHz mono PCM16LE frames from ``websocket`` into ``ctx``.

    Preserves 2-byte sample alignment across arbitrarily fragmented WebSocket frames.
    Returns total PCM bytes ingested.
    """
    await websocket.accept()
    src = source or f"ws:{track}"
    carry = b""
    total_bytes = 0

    try:
        while True:
            frame = await websocket.receive_bytes()
            if not frame:
                continue
            buf = carry + frame
            if len(buf) % SAMPLE_WIDTH != 0:
                carry = buf[-1:]
                buf = buf[:-1]
            else:
                carry = b""
            if buf:
                await ctx.push_audio(track, buf, source=src)
                total_bytes += len(buf)
    except WebSocketDisconnect:
        pass
    return total_bytes
