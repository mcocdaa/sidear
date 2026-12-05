"""Streaming TTS backends, incremental clause splitting, and TTSProcessor."""

from __future__ import annotations

import array
import asyncio
import contextlib
import json
import logging
import math
import os
import struct
import sys
from collections.abc import (
    AsyncGenerator,
    AsyncIterable,
    AsyncIterator,
    Awaitable,
    Callable,
    Iterable,
)
from typing import Any, Literal, NoReturn, Protocol, runtime_checkable
from uuid import uuid4

import httpx

from sidear.core.base import Processor
from sidear.core.media_store import MediaStreamWriter
from sidear.core.models import Event, EventType, GatePolicy
from sidear.core.session import SessionContext

logger = logging.getLogger(__name__)

DEFAULT_TTS_BASE_URL = "https://api.openai.com/v1"
DEFAULT_TTS_MODEL = "gpt-4o-mini-tts"
DEFAULT_TTS_VOICE = "alloy"
DEFAULT_PCM_SAMPLE_RATE = 24_000

_RETRYABLE_STATUS_CODES = frozenset({429, 502, 503, 504})
_MAX_RETRY_AFTER_SEC = 10.0
_MAX_WAV_HEADER_BYTES = 65_536
_PCM_SUBFORMAT_GUID = b"\x01\x00\x00\x00\x00\x00\x10\x00\x80\x00\x00\xaa\x00\x38\x9b\x71"

_STRONG_BREAKS = frozenset("。！？!?\n")
_SOFT_BREAKS = frozenset("，,；;")
_CJK_PUNCT = frozenset("。！？，；：、")


def _is_cjk(ch: str) -> bool:
    code = ord(ch)
    return 0x4E00 <= code <= 0x9FFF or 0x3400 <= code <= 0x4DBF or 0x3040 <= code <= 0x30FF


def _format_error_obj(err: Any, *, max_chars: int = 240) -> str:
    """Format an upstream JSON error value into a compact single-line snippet."""
    text = ""
    if isinstance(err, dict):
        msg = str(err.get("message") or err.get("detail") or "").strip()
        code = str(err.get("code") or err.get("type") or "").strip()
        if msg and code and code not in msg:
            text = f"{msg} ({code})"
        else:
            text = msg or code or json.dumps(err, ensure_ascii=False, default=str)
    elif isinstance(err, str):
        text = err.strip()
    elif err is not None:
        text = json.dumps(err, ensure_ascii=False, default=str)
    collapsed = " ".join(text.split())
    if len(collapsed) > max_chars:
        return collapsed[: max(1, max_chars - 3)].rstrip() + "..."
    return collapsed


def _extract_http_error_body(resp: httpx.Response, *, max_chars: int = 240) -> str:
    """Extract a concise, truncated error summary from a read ``httpx.Response``."""
    try:
        raw = resp.content
    except httpx.ResponseNotRead:
        return ""
    text = raw.decode("utf-8", errors="replace").strip()
    if not text:
        return ""
    with contextlib.suppress(ValueError):
        parsed = json.loads(text)
        if isinstance(parsed, dict):
            for key in ("error", "detail", "message"):
                if parsed.get(key) is not None:
                    return _format_error_obj(parsed[key], max_chars=max_chars)
    collapsed = " ".join(text.split())
    if len(collapsed) > max_chars:
        return collapsed[: max(1, max_chars - 3)].rstrip() + "..."
    return collapsed


def _raise_http_status_error(resp: httpx.Response, *, service: str = "TTS") -> NoReturn:
    reason = resp.reason_phrase or "HTTP error"
    detail = _extract_http_error_body(resp)
    msg = f"Upstream {service} HTTP {resp.status_code} ({reason})"
    if detail:
        msg = f"{msg}: {detail}"
    raise httpx.HTTPStatusError(msg, request=resp.request, response=resp)


async def _backoff_sleep(
    attempt: int, retry_base_delay_sec: float, retry_after_header: str | None = None
) -> None:
    delay: float | None = None
    if retry_after_header:
        with contextlib.suppress(ValueError):
            parsed = float(retry_after_header.strip())
            if math.isfinite(parsed):
                delay = min(_MAX_RETRY_AFTER_SEC, max(0.0, parsed))
    if delay is None:
        delay = retry_base_delay_sec * (2**attempt)
    await asyncio.sleep(delay)


def _is_wav_mime(mime: str) -> bool:
    return mime.split(";", 1)[0].strip().lower() in ("audio/wav", "audio/x-wav", "audio/wave")


def _build_streaming_wav_header(
    *, sample_rate: int, channels: int = 1, bits_per_sample: int = 16
) -> bytes:
    """Build a single canonical 44-byte streaming RIFF/WAVE header (0xFFFFFFFF sizes)."""
    block_align = channels * (bits_per_sample // 8)
    byte_rate = sample_rate * block_align
    return struct.pack(
        "<4sI4s4sIHHIIHH4sI",
        b"RIFF",
        0xFFFFFFFF,
        b"WAVE",
        b"fmt ",
        16,
        1,
        channels,
        sample_rate,
        byte_rate,
        block_align,
        bits_per_sample,
        b"data",
        0xFFFFFFFF,
    )


class _WavClauseStripper:
    """Incrementally strips a per-clause RIFF/WAV header and extracts raw PCM16LE bytes."""

    def __init__(self) -> None:
        self._buf = bytearray()
        self._riff_checked = False
        self._skip_remaining = 0
        self._in_data = False
        self._data_remaining: int | None = None
        self.fmt: tuple[int, int, int] | None = None  # (channels, sample_rate, bits_per_sample)

    def _take_data(self, data: bytes) -> bytes:
        if not data:
            return b""
        if self._data_remaining is None:
            return data
        if self._data_remaining == 0:
            return b""
        take = min(len(data), self._data_remaining)
        self._data_remaining -= take
        return data[:take]

    def feed(self, chunk: bytes) -> bytes:
        if not chunk:
            return b""
        if self._in_data:
            return self._take_data(chunk)
        if self._skip_remaining > 0:
            if len(chunk) <= self._skip_remaining:
                self._skip_remaining -= len(chunk)
                return b""
            chunk = chunk[self._skip_remaining :]
            self._skip_remaining = 0
        self._buf.extend(chunk)
        if len(self._buf) > _MAX_WAV_HEADER_BYTES:
            raise ValueError("WAV header exceeded 64 KiB limit")
        if not self._riff_checked:
            if len(self._buf) < 12:
                return b""
            if self._buf[:4] != b"RIFF" or self._buf[8:12] != b"WAVE":
                raise ValueError("Invalid WAV stream: missing RIFF/WAVE signature")
            del self._buf[:12]
            self._riff_checked = True
        while len(self._buf) >= 8:
            chunk_id = bytes(self._buf[:4])
            size = struct.unpack_from("<I", self._buf, 4)[0]
            if chunk_id == b"data":
                if self.fmt is None:
                    raise ValueError("Invalid WAV stream: 'data' chunk before 'fmt '")
                del self._buf[:8]
                self._in_data = True
                self._data_remaining = size if (0 < size < 0xFFFFFFF0) else None
                leftover = bytes(self._buf)
                self._buf.clear()
                return self._take_data(leftover)
            padded = size + (size & 1)
            if chunk_id == b"fmt ":
                if size < 16:
                    raise ValueError(f"Invalid WAV 'fmt ' chunk size: {size}")
                if len(self._buf) < 8 + padded:
                    return b""
                audio_fmt, channels, sample_rate, _, _, bits = struct.unpack_from(
                    "<HHIIHH", self._buf, 8
                )
                is_pcm = audio_fmt == 1 or (
                    audio_fmt == 0xFFFE
                    and size >= 40
                    and bytes(self._buf[32:48]) == _PCM_SUBFORMAT_GUID
                )
                if not is_pcm or bits != 16 or channels <= 0 or sample_rate <= 0:
                    raise ValueError(
                        f"Unsupported WAV format (fmt=0x{audio_fmt:04x}, bits={bits}, "
                        f"sr={sample_rate}, ch={channels})"
                    )
                self.fmt = (channels, sample_rate, bits)
                del self._buf[: 8 + padded]
            else:
                del self._buf[:8]
                if len(self._buf) >= padded:
                    del self._buf[:padded]
                else:
                    self._skip_remaining = padded - len(self._buf)
                    self._buf.clear()
                    return b""
        return b""


def _join_spoken_clauses(clauses: Iterable[str]) -> str:
    out = ""
    for raw in clauses:
        part = raw.strip()
        if not part:
            continue
        if not out:
            out = part
        elif _is_cjk(out[-1]) or out[-1] in _CJK_PUNCT or _is_cjk(part[0]):
            out += part
        else:
            out += f" {part}"
    return out


@contextlib.asynccontextmanager
async def _closing_aiter(ait: AsyncIterator[Any]) -> AsyncGenerator[AsyncIterator[Any], None]:
    try:
        yield ait
    finally:
        aclose = getattr(ait, "aclose", None)
        if callable(aclose):
            await aclose()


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
        response_format: Literal["pcm", "wav"] | None = None,
        speed: float = 1.0,
        sample_rate: int | None = None,
        timeout_sec: float = 30.0,
        chunk_size: int = 4096,
        max_retries: int = 2,
        retry_base_delay_sec: float = 0.3,
        http_client: httpx.AsyncClient | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        raw_fmt = (
            response_format
            if response_format is not None
            else (os.environ.get("SIDEAR_TTS_FORMAT") or "pcm")
        )
        resolved_format = str(raw_fmt).strip().lower() or "pcm"
        if resolved_format not in ("pcm", "wav"):
            raise ValueError(f"Unsupported response_format: {resolved_format!r}")

        resolved_rate = sample_rate
        if resolved_rate is None:
            env_sr = os.environ.get("SIDEAR_TTS_SAMPLE_RATE", "").strip()
            if env_sr:
                try:
                    resolved_rate = int(env_sr)
                except ValueError as exc:
                    raise ValueError(f"Invalid SIDEAR_TTS_SAMPLE_RATE: {env_sr!r}") from exc
            elif resolved_format == "pcm":
                resolved_rate = DEFAULT_PCM_SAMPLE_RATE

        if speed <= 0 or (resolved_rate is not None and resolved_rate <= 0):
            raise ValueError("speed and sample_rate must be positive")
        if max_retries < 0 or retry_base_delay_sec < 0:
            raise ValueError("max_retries and retry_base_delay_sec must be >= 0")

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
        self.response_format: Literal["pcm", "wav"] = "pcm" if resolved_format == "pcm" else "wav"
        self.speed = speed
        self.mime = "audio/pcm" if self.response_format == "pcm" else "audio/wav"
        self.sample_rate = resolved_rate
        self.timeout_sec = timeout_sec
        self.chunk_size = max(256, chunk_size)
        self.max_retries = max_retries
        self.retry_base_delay_sec = retry_base_delay_sec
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
        url = f"{self.base_url}/audio/speech"
        yielded_any = False
        for attempt in range(self.max_retries + 1):
            retry_after: str | None = None
            carry = b""
            try:
                async with self._get_client().stream(
                    "POST", url, headers=headers, json=body
                ) as resp:
                    if resp.status_code >= 400:
                        await resp.aread()
                        if (
                            not yielded_any
                            and resp.status_code in _RETRYABLE_STATUS_CODES
                            and attempt < self.max_retries
                        ):
                            retry_after = resp.headers.get("retry-after")
                            logger.warning(
                                "OpenAICompatTTSBackend HTTP %d before first byte "
                                "(attempt %d/%d); retrying",
                                resp.status_code,
                                attempt + 1,
                                self.max_retries + 1,
                            )
                        else:
                            _raise_http_status_error(resp, service="TTS")
                    else:
                        async for chunk in resp.aiter_bytes(chunk_size=self.chunk_size):
                            if not chunk:
                                continue
                            if self.response_format == "pcm":
                                data = carry + chunk
                                aligned = len(data) & ~1
                                carry = data[aligned:]
                                if aligned:
                                    yielded_any = True
                                    yield data[:aligned]
                            else:
                                yielded_any = True
                                yield chunk
                        return
            except httpx.TransportError as exc:
                if yielded_any or attempt >= self.max_retries:
                    raise
                logger.warning(
                    "OpenAICompatTTSBackend %s before first byte (attempt %d/%d): %s; retrying",
                    type(exc).__name__,
                    attempt + 1,
                    self.max_retries + 1,
                    exc,
                )
            await _backoff_sleep(attempt, self.retry_base_delay_sec, retry_after)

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


async def _iter_text_chunks(
    chunks: AsyncIterable[str] | Iterable[str],
) -> AsyncGenerator[str, None]:
    if isinstance(chunks, AsyncIterable):
        ait = chunks.__aiter__()
        try:
            async for chunk in ait:
                yield chunk
        finally:
            aclose = getattr(ait, "aclose", None)
            if callable(aclose):
                await aclose()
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
    display_text: str | Callable[[], str | None] | None = None,
) -> Event | None:
    """Stream clauses through ``backend`` directly into ``ctx.media`` and emit 1 ``media.out``."""
    writer: MediaStreamWriter | None = None
    emitted: Event | None = None
    is_wav = _is_wav_mime(backend.mime)
    wav_fmt: tuple[int, int, int] | None = None
    pcm_carry = b""

    if display_text is None and isinstance(text_chunks, (list, tuple)):
        joined_static = _join_spoken_clauses(text_chunks)
        resolved_display: str | Callable[[], str | None] | None = joined_static or None
    else:
        resolved_display = display_text

    def _aborted() -> bool:
        return (writer is not None and writer.cancelled) or (
            should_abort is not None and bool(should_abort())
        )

    def _resolve_text(fallback_clause: str) -> str:
        if callable(resolved_display):
            val = resolved_display()
            if isinstance(val, str) and val.strip():
                return val.strip()
            return fallback_clause
        if resolved_display is not None:
            return resolved_display
        return fallback_clause

    async def _abort_opened() -> None:
        if writer is None:
            return
        already_cancelled = writer.cancelled
        writer.cancel()
        if emitted is not None and not already_cancelled:
            with contextlib.suppress(RuntimeError):
                await ctx.stop_media(media_id=writer.media_id, channel=channel, source=source)

    async def _open_and_write(first_bytes: bytes, *, clause: str, sample_rate: int | None) -> None:
        nonlocal writer, emitted
        resolved_id = (media_id or "").strip() or uuid4().hex[:12]
        writer = ctx.media.open_stream(
            resolved_id,
            mime=backend.mime,
            sample_rate=sample_rate,
            channel=channel,
        )
        writer.write(first_bytes)
        emitted = await ctx.emit_media(
            media_id=writer.media_id,
            action="play",
            channel=channel,
            priority=priority,
            replace_key=replace_key,
            interrupt=interrupt,
            mime=backend.mime,
            sample_rate=sample_rate,
            text=_resolve_text(clause),
            reply_to=reply_to,
            ttl_sec=ttl_sec,
            source=source,
        )

    try:
        async with contextlib.aclosing(_iter_text_chunks(text_chunks)) as clauses:
            async for raw_clause in clauses:
                if _aborted():
                    await _abort_opened()
                    return emitted
                clause = raw_clause.strip()
                if not clause:
                    continue
                stripper = _WavClauseStripper() if is_wav else None
                async with _closing_aiter(backend.synthesize_stream(clause)) as audio_chunks:
                    async for audio_chunk in audio_chunks:
                        if _aborted():
                            await _abort_opened()
                            return emitted
                        if not audio_chunk:
                            continue
                        if stripper is not None:
                            pcm = stripper.feed(audio_chunk)
                            if not pcm:
                                continue
                            assert stripper.fmt is not None
                            if wav_fmt is None:
                                wav_fmt = stripper.fmt
                            elif stripper.fmt != wav_fmt:
                                raise ValueError(
                                    "TTS WAV format changed mid-stream: "
                                    f"{wav_fmt} -> {stripper.fmt}"
                                )
                            channels, sr, bits = wav_fmt
                            frame_bytes = max(1, channels * (bits // 8))
                            combined = pcm_carry + pcm
                            aligned = len(combined) - (len(combined) % frame_bytes)
                            pcm_carry = combined[aligned:]
                            if not aligned:
                                continue
                            out_bytes = combined[:aligned]
                            if writer is None:
                                header = _build_streaming_wav_header(
                                    sample_rate=sr, channels=channels, bits_per_sample=bits
                                )
                                await _open_and_write(
                                    header + out_bytes,
                                    clause=clause,
                                    sample_rate=backend.sample_rate or sr,
                                )
                            else:
                                writer.write(out_bytes)
                        else:
                            if writer is None:
                                await _open_and_write(
                                    audio_chunk,
                                    clause=clause,
                                    sample_rate=backend.sample_rate,
                                )
                            else:
                                writer.write(audio_chunk)
        if writer is not None:
            if _aborted():
                await _abort_opened()
            else:
                writer.finish()
        return emitted
    except Exception:
        await _abort_opened()
        raise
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
        self._latest_interrupt_seq = 0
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

    def _is_interrupting_play(self, event: Event) -> bool:
        p = event.payload
        return (
            event.type == EventType.MEDIA_OUT
            and event.source != self.id
            and p.get("action", "play") == "play"
            and bool(p.get("interrupt", False))
        )

    def _gate_predicate(self, event: Event) -> bool:
        if event.source == self.id:
            return False
        if _matches_media_stop(
            event, active_media_id=self._active_media_id, active_channel=self._active_channel
        ):
            self._cancel_active()
            return False
        if self._is_interrupting_play(event):
            self._cancel_active()
            if event.seq > 0:
                self._latest_interrupt_seq = max(self._latest_interrupt_seq, event.seq)
        return self._is_text_only_play(event)

    async def on_event(self, ctx: SessionContext, event: Event) -> None:
        if event.source == self.id:
            return
        if _matches_media_stop(
            event, active_media_id=self._active_media_id, active_channel=self._active_channel
        ):
            self._cancel_active()
            return
        if not self._is_text_only_play(event):
            return
        if event.seq > 0 and event.seq < self._latest_interrupt_seq:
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
        if self._active_task is not None:
            if not self._active_task.done():
                self._active_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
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
