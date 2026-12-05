"""Streaming TTS backends, incremental clause splitting, and TTSProcessor."""

from __future__ import annotations

import array
import asyncio
import contextlib
import math
import os
import sys
from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable, Iterable
from typing import Any, Literal, Protocol, runtime_checkable
from uuid import uuid4

import httpx

from sidear.core.base import Processor
from sidear.core.media_store import MediaStreamWriter
from sidear.core.models import Event, EventType, GatePolicy
from sidear.core.session import SessionContext

DEFAULT_TTS_BASE_URL = "https://api.openai.com/v1"
DEFAULT_TTS_MODEL = "gpt-4o-mini-tts"
DEFAULT_TTS_VOICE = "alloy"
DEFAULT_PCM_SAMPLE_RATE = 24_000

_STRONG_BREAKS = frozenset("。！？!?\n")
_SOFT_BREAKS = frozenset("，,；;")


def _is_cjk(ch: str) -> bool:
    code = ord(ch)
    return 0x4E00 <= code <= 0x9FFF or 0x3400 <= code <= 0x4DBF or 0x3040 <= code <= 0x30FF


async def _await_preemptible(task: asyncio.Task[Any]) -> None:
    """Await a child task, suppressing child-only preemption while propagating outer shutdown."""
    try:
        await task
    except asyncio.CancelledError:
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
            raise
        cur = asyncio.current_task()
        if cur is not None and cur.cancelling() > 0:
            raise


def _matches_media_stop(
    event: Event, *, active_media_id: str | None, active_channel: str | None
) -> bool:
    if event.type != EventType.MEDIA_OUT or event.payload.get("action") != "stop":
        return False
    stop_id = str(event.payload.get("media_id") or "").strip()
    if stop_id:
        return active_media_id is not None and stop_id == active_media_id
    stop_ch = str(event.payload.get("channel") or "").strip()
    return stop_ch in ("", "*") or (active_channel is not None and stop_ch == active_channel)


@runtime_checkable
class TTSBackend(Protocol):
    """Streaming text-to-speech backend yielding progressive audio bytes."""

    mime: str
    sample_rate: int | None

    def synthesize_stream(self, text: str) -> AsyncIterator[bytes]: ...

    async def close(self) -> None: ...


class OpenAICompatTTSBackend:
    """OpenAI-compatible ``POST /audio/speech`` streaming TTS client (zero new deps)."""

    def __init__(
        self,
        *,
        api_key: str | None = None,
        base_url: str | None = None,
        model: str | None = None,
        voice: str | None = None,
        response_format: Literal["pcm", "wav"] = "pcm",
        speed: float = 1.0,
        sample_rate: int | None = None,
        timeout_sec: float = 30.0,
        chunk_size: int = 4096,
        http_client: httpx.AsyncClient | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        if response_format not in ("pcm", "wav"):
            raise ValueError(f"Unsupported response_format: {response_format!r}")
        if speed <= 0 or (sample_rate is not None and sample_rate <= 0):
            raise ValueError("speed and sample_rate must be positive")
        resolved_base = (
            base_url
            or os.environ.get("SIDEAR_TTS_BASE_URL")
            or os.environ.get("OPENAI_BASE_URL")
            or DEFAULT_TTS_BASE_URL
        )
        self.base_url = resolved_base.rstrip("/")
        self._api_key = api_key
        self.model = model or os.environ.get("SIDEAR_TTS_MODEL") or DEFAULT_TTS_MODEL
        self.voice = voice or os.environ.get("SIDEAR_TTS_VOICE") or DEFAULT_TTS_VOICE
        self.response_format = response_format
        self.speed = speed
        self.mime = "audio/pcm" if response_format == "pcm" else "audio/wav"
        self.sample_rate = (
            sample_rate
            if sample_rate is not None
            else (DEFAULT_PCM_SAMPLE_RATE if response_format == "pcm" else None)
        )
        self.timeout_sec = timeout_sec
        self.chunk_size = max(256, chunk_size)
        self._transport = transport
        self._owns_client = http_client is None
        self._client = http_client

    def __repr__(self) -> str:
        return (
            f"OpenAICompatTTSBackend(base_url={self.base_url!r}, model={self.model!r}, "
            f"voice={self.voice!r}, mime={self.mime!r})"
        )

    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(
                timeout=httpx.Timeout(self.timeout_sec), transport=self._transport
            )
        return self._client

    def _resolve_api_key(self) -> str:
        raw = (
            self._api_key
            if self._api_key is not None
            else (os.environ.get("SIDEAR_TTS_API_KEY") or os.environ.get("OPENAI_API_KEY") or "")
        )
        return raw.strip()

    async def synthesize_stream(self, text: str) -> AsyncIterator[bytes]:
        cleaned = text.strip()
        if not cleaned:
            return
        api_key = self._resolve_api_key()
        if (
            not api_key
            and "api.openai.com" in self.base_url
            and self._owns_client
            and self._transport is None
        ):
            raise RuntimeError("SIDEAR_TTS_API_KEY or OPENAI_API_KEY is required")

        headers = {"Content-Type": "application/json"}
        if api_key:
            headers["Authorization"] = f"Bearer {api_key}"
        body: dict[str, Any] = {
            "model": self.model,
            "voice": self.voice,
            "input": cleaned,
            "response_format": self.response_format,
            "speed": self.speed,
        }
        carry = b""
        async with self._get_client().stream(
            "POST", f"{self.base_url}/audio/speech", headers=headers, json=body
        ) as resp:
            if resp.status_code >= 400:
                await resp.aread()
                resp.raise_for_status()
            async for chunk in resp.aiter_bytes(chunk_size=self.chunk_size):
                if not chunk:
                    continue
                if self.response_format == "pcm":
                    data = carry + chunk
                    aligned = len(data) & ~1
                    carry = data[aligned:]
                    if aligned:
                        yield data[:aligned]
                else:
                    yield chunk

    async def close(self) -> None:
        if self._client is not None and self._owns_client:
            await self._client.aclose()
            self._client = None


class MockTTSBackend:
    """Deterministic offline PCM16LE TTS generator (zero API key) for tests and local demos."""

    def __init__(
        self,
        *,
        sample_rate: int = DEFAULT_PCM_SAMPLE_RATE,
        chunk_ms: int = 40,
        ms_per_char: int = 40,
        min_ms: int = 120,
        max_ms: int = 1_500,
        freq_hz: float = 440.0,
        amplitude: int = 4_000,
        chunk_delay_sec: float = 0.0,
    ) -> None:
        if sample_rate <= 0 or chunk_ms <= 0:
            raise ValueError("sample_rate and chunk_ms must be positive")
        self.mime = "audio/pcm"
        self.sample_rate: int | None = sample_rate
        self.chunk_ms = chunk_ms
        self.ms_per_char = ms_per_char
        self.min_ms = min_ms
        self.max_ms = max_ms
        self.freq_hz = freq_hz
        self.amplitude = amplitude
        self.chunk_delay_sec = chunk_delay_sec
        self.calls: list[str] = []

    async def synthesize_stream(self, text: str) -> AsyncIterator[bytes]:
        cleaned = text.strip()
        if not cleaned:
            return
        self.calls.append(cleaned)
        rate = self.sample_rate or DEFAULT_PCM_SAMPLE_RATE
        duration_ms = min(self.max_ms, max(self.min_ms, len(cleaned) * self.ms_per_char))
        total = max(1, int(rate * duration_ms / 1000.0))
        step = max(1, int(rate * self.chunk_ms / 1000.0))
        for pos in range(0, total, step):
            end = min(total, pos + step)
            samples = array.array(
                "h",
                (
                    int(self.amplitude * math.sin(2.0 * math.pi * self.freq_hz * i / rate))
                    for i in range(pos, end)
                ),
            )
            if sys.byteorder != "little":
                samples.byteswap()
            yield samples.tobytes()
            if self.chunk_delay_sec > 0 and end < total:
                await asyncio.sleep(self.chunk_delay_sec)

    async def close(self) -> None:
        return None


class ClauseSplitter:
    """Incremental sentence/clause splitter tuned for low-latency ZH+EN TTS streaming."""

    def __init__(self, *, min_cjk_soft: int = 18, min_latin_soft: int = 45) -> None:
        if min_cjk_soft <= 0 or min_latin_soft <= 0:
            raise ValueError("Soft split thresholds must be positive")
        self._min_cjk_soft = min_cjk_soft
        self._min_latin_soft = min_latin_soft
        self._buf: list[str] = []

    def _ready_for_soft_break(self, text: str) -> bool:
        cjk = sum(1 for ch in text if _is_cjk(ch))
        return (cjk / self._min_cjk_soft) + ((len(text) - cjk) / self._min_latin_soft) >= 1.0

    def feed(self, token: str) -> list[str]:
        if not token:
            return []
        out: list[str] = []
        for ch in token:
            if ch in _STRONG_BREAKS:
                if ch != "\n":
                    self._buf.append(ch)
                if clause := "".join(self._buf).strip():
                    out.append(clause)
                self._buf.clear()
            elif ch in _SOFT_BREAKS:
                current = "".join(self._buf).strip()
                self._buf.append(ch)
                if current and self._ready_for_soft_break(current):
                    if clause := "".join(self._buf).strip():
                        out.append(clause)
                    self._buf.clear()
            else:
                self._buf.append(ch)
        return out

    def flush(self) -> list[str]:
        clause = "".join(self._buf).strip()
        self._buf.clear()
        return [clause] if clause else []


async def _iter_text_chunks(chunks: AsyncIterable[str] | Iterable[str]) -> AsyncIterator[str]:
    if isinstance(chunks, AsyncIterable):
        async for chunk in chunks:
            yield chunk
    else:
        for chunk in chunks:
            yield chunk


async def speak_stream(
    ctx: SessionContext,
    text_chunks: AsyncIterable[str] | Iterable[str],
    backend: TTSBackend,
    *,
    channel: str = "default",
    priority: int = 0,
    replace_key: str | None = None,
    interrupt: bool = False,
    reply_to: str | None = None,
    ttl_sec: float | None = None,
    source: str = "tts",
    should_abort: Callable[[], bool] | None = None,
    media_id: str | None = None,
    display_text: str | None = None,
) -> Event | None:
    """Stream clauses through ``backend`` directly into ``ctx.media`` and emit 1 ``media.out``."""
    writer: MediaStreamWriter | None = None
    emitted: Event | None = None

    def _aborted() -> bool:
        return (writer is not None and writer.cancelled) or (
            should_abort is not None and bool(should_abort())
        )

    try:
        async for raw_clause in _iter_text_chunks(text_chunks):
            if _aborted():
                if writer is not None:
                    writer.cancel()
                return emitted
            clause = raw_clause.strip()
            if not clause:
                continue
            if writer is None:
                resolved_id = (media_id or "").strip() or uuid4().hex[:12]
                writer = ctx.media.open_stream(
                    resolved_id,
                    mime=backend.mime,
                    sample_rate=backend.sample_rate,
                    channel=channel,
                )
                emitted = await ctx.emit_media(
                    media_id=writer.media_id,
                    action="play",
                    channel=channel,
                    priority=priority,
                    replace_key=replace_key,
                    interrupt=interrupt,
                    mime=backend.mime,
                    sample_rate=backend.sample_rate,
                    text=display_text if display_text is not None else clause,
                    reply_to=reply_to,
                    ttl_sec=ttl_sec,
                    source=source,
                )
            async for audio_chunk in backend.synthesize_stream(clause):
                if _aborted():
                    writer.cancel()
                    return emitted
                if audio_chunk:
                    writer.write(audio_chunk)
        if writer is not None:
            writer.cancel() if _aborted() else writer.finish()
        return emitted
    except BaseException:
        if writer is not None:
            writer.cancel()
        raise


class TTSProcessor(Processor):
    """Synthesizes text-only ``media.out(action='play', mime=None)`` events via ``TTSBackend``."""

    subscribes = (EventType.MEDIA_OUT,)

    def __init__(
        self, backend: TTSBackend, *, processor_id: str = "tts", close_backend: bool = True
    ) -> None:
        self.id = processor_id
        self.backend = backend
        self._close_backend = close_backend
        self._active_task: asyncio.Task[Any] | None = None
        self._active_media_id: str | None = None
        self._active_channel: str | None = None
        self._epoch = 0
        self.gate = GatePolicy(predicate=self._gate_predicate)

    def _cancel_active(self) -> None:
        self._epoch += 1
        if self._active_task is not None and not self._active_task.done():
            self._active_task.cancel()

    def _is_text_only_play(self, event: Event) -> bool:
        p = event.payload
        return (
            event.type == EventType.MEDIA_OUT
            and event.source != self.id
            and p.get("action", "play") == "play"
            and p.get("mime") is None
            and bool(str(p.get("text") or "").strip())
        )

    def _gate_predicate(self, event: Event) -> bool:
        if _matches_media_stop(
            event, active_media_id=self._active_media_id, active_channel=self._active_channel
        ):
            self._cancel_active()
            return False
        return self._is_text_only_play(event)

    async def on_event(self, ctx: SessionContext, event: Event) -> None:
        if _matches_media_stop(
            event, active_media_id=self._active_media_id, active_channel=self._active_channel
        ):
            self._cancel_active()
            return
        if not self._is_text_only_play(event):
            return
        p = event.payload
        media_id = str(p.get("media_id") or "").strip() or uuid4().hex[:12]
        if ctx.media.has(media_id):
            return
        text = str(p.get("text") or "").strip()
        channel = str(p.get("channel") or "default").strip() or "default"
        splitter = ClauseSplitter()
        clauses = splitter.feed(text) + splitter.flush()
        epoch = self._epoch

        coro: Awaitable[Any] = speak_stream(
            ctx,
            clauses,
            self.backend,
            channel=channel,
            priority=int(p.get("priority", 0)),
            replace_key=p.get("replace_key"),
            interrupt=bool(p.get("interrupt", False)),
            reply_to=p.get("reply_to"),
            ttl_sec=p.get("ttl_sec"),
            source=self.id,
            media_id=media_id,
            display_text=text,
            should_abort=lambda: self._epoch != epoch,
        )
        self._active_media_id, self._active_channel = media_id, channel
        task = asyncio.create_task(coro, name=f"sidear-tts-{media_id}")
        self._active_task = task
        try:
            await _await_preemptible(task)
        finally:
            if self._active_task is task:
                self._active_task = self._active_media_id = self._active_channel = None

    async def stop(self, ctx: SessionContext) -> None:
        self._cancel_active()
        if self._active_task is not None and not self._active_task.done():
            with contextlib.suppress(asyncio.CancelledError):
                await self._active_task
        self._active_task = None
        if self._close_backend:
            await self.backend.close()


__all__ = [
    "DEFAULT_PCM_SAMPLE_RATE",
    "DEFAULT_TTS_BASE_URL",
    "DEFAULT_TTS_MODEL",
    "DEFAULT_TTS_VOICE",
    "ClauseSplitter",
    "MockTTSBackend",
    "OpenAICompatTTSBackend",
    "TTSBackend",
    "TTSProcessor",
    "speak_stream",
]
