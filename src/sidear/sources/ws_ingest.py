"""WebSocket binary PCM16LE audio ingest helper."""

from __future__ import annotations

import contextlib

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

    Preserves 2-byte sample alignment across arbitrarily fragmented WebSocket frames
    and emits ``audio.eos`` on disconnect so ASR flushes trailing speech.
    Returns total PCM bytes ingested.
    """
    await websocket.accept()
    chunk_source = source or f"ws:{track}"
    eos_source = source or "ws-ingest"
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
                await ctx.push_audio(track, buf, source=chunk_source)
                total_bytes += len(buf)
    except WebSocketDisconnect:
        pass
    finally:
        with contextlib.suppress(RuntimeError):
            await ctx.end_track(track, source=eos_source)
    return total_bytes
