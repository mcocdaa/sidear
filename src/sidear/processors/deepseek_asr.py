"""DeepSeek ASR Processor plugin with per-track RMS VAD and retry/backoff."""

from __future__ import annotations

import array
import asyncio
import contextlib
import logging
import math
import os
import random
import sys
from collections.abc import Callable
from dataclasses import dataclass, field

import httpx

from sidear.core.audio_buffer import SAMPLE_RATE, pcm16_to_wav_bytes
from sidear.core.base import Processor
from sidear.core.models import Event, EventType, GatePolicy
from sidear.core.session import SessionContext

logger = logging.getLogger(__name__)

DEFAULT_DEEPSEEK_BASE_URL = "https://api.deepseek.com"
DEFAULT_ASR_PATH = "/v1/tools/asr"
MAX_API_DURATION_MS = 115_000  # API hard limit is 120s; keep a safety margin.
MAX_API_BYTES = 8 * 1024 * 1024  # API hard limit is 8 MiB.
RETRYABLE_STATUS_CODES = frozenset({429, 503, 504})

SpeakerResolver = Callable[[bytes, str], str]


def pcm16_rms(pcm: bytes) -> float:
    """Compute root-mean-square amplitude of little-endian PCM16 samples (0..32768)."""
    aligned_len = len(pcm) & ~1
    if aligned_len < 2:
        return 0.0
    samples = array.array("h")
    samples.frombytes(pcm[:aligned_len])
    if sys.byteorder != "little":
        samples.byteswap()
    if not samples:
        return 0.0
    return math.sqrt(sum(s * s for s in samples) / len(samples))


@dataclass
class _TrackUtteranceState:
    """Per-track speech accumulation, delta task, and serialized finalization tail."""

    track: str
    buf: bytearray = field(default_factory=bytearray)
    seg_id: str | None = None
    t_start: float = 0.0
    t_end: float = 0.0
    speech_ms: float = 0.0
    trailing_silence_ms: float = 0.0
    last_delta_ms: float = 0.0
    delta_task: asyncio.Task[None] | None = None
    last_finalize_task: asyncio.Task[None] | None = None
    generation: int = 0

    def reset(self) -> None:
        self.buf.clear()
        self.seg_id = None
        self.t_start = 0.0
        self.t_end = 0.0
        self.speech_ms = 0.0
        self.trailing_silence_ms = 0.0
        self.last_delta_ms = 0.0
        self.generation += 1


class DeepSeekASRProcessor(Processor):
    """Whole-file REST ASR processor targeting ``POST /v1/tools/asr``.

    DeepSeek's ASR endpoint is stateless, non-streaming, accepts 16-bit PCM WAV
    (mono; stereo transcribes left channel only), bills per second rounded up,
    and returns flat text with no native speaker diarization.

    This processor keeps tracks isolated, gates out silence with lightweight
    per-track RMS VAD, emits optional single-flight ``transcript.delta`` updates,
    finalizes utterances asynchronously per track (serialized per track, concurrent
    across tracks) on trailing silence / max-duration cap / ``audio.eos`` / ``flush()``,
    and resolves speaker IDs via ``speaker_resolver`` (default ``f"{track}:spk_1"``).
    """

    subscribes = (EventType.AUDIO_CHUNK, EventType.AUDIO_EOS)
    gate = GatePolicy()

    def __init__(
        self,
        *,
        api_key: str | None = None,
        base_url: str | None = None,
        endpoint_path: str = DEFAULT_ASR_PATH,
        vad_rms_threshold: float = 350.0,
        silence_ms: int = 700,
        min_speech_ms: int = 350,
        max_utterance_ms: int = 12_000,
        overlap_ms: int = 250,
        emit_deltas: bool = True,
        delta_interval_ms: int = 2_000,
        max_concurrency: int = 4,
        max_retries: int = 3,
        retry_base_delay_sec: float = 0.5,
        timeout_sec: float = 30.0,
        speaker_resolver: SpeakerResolver | None = None,
        http_client: httpx.AsyncClient | None = None,
        processor_id: str = "deepseek-asr",
    ) -> None:
        if silence_ms <= 0:
            raise ValueError("silence_ms must be positive")
        if min_speech_ms <= 0:
            raise ValueError("min_speech_ms must be positive")
        if max_utterance_ms <= 0:
            raise ValueError("max_utterance_ms must be positive")
        if overlap_ms < 0:
            raise ValueError("overlap_ms must be non-negative")
        if max_concurrency <= 0:
            raise ValueError("max_concurrency must be positive")
        if max_retries < 1:
            raise ValueError("max_retries must be >= 1")

        self.id = processor_id
        self._api_key = api_key
        resolved_base = base_url or os.environ.get("DEEPSEEK_BASE_URL") or DEFAULT_DEEPSEEK_BASE_URL
        self.base_url = resolved_base.rstrip("/")
        self.endpoint_path = (
            endpoint_path if endpoint_path.startswith("/") else f"/{endpoint_path}"
        )

        self.vad_rms_threshold = vad_rms_threshold
        self.silence_ms = silence_ms
        self.min_speech_ms = min_speech_ms
        self.max_utterance_ms = min(max_utterance_ms, MAX_API_DURATION_MS)
        self.overlap_ms = min(overlap_ms, self.max_utterance_ms // 2)
        self.emit_deltas = emit_deltas
        self.delta_interval_ms = max(250, delta_interval_ms)

        self.max_retries = max_retries
        self.retry_base_delay_sec = retry_base_delay_sec
        self.timeout_sec = timeout_sec
        self.speaker_resolver: SpeakerResolver = speaker_resolver or (
            lambda _pcm, track: f"{track}:spk_1"
        )

        self._external_client = http_client
        self._client: httpx.AsyncClient | None = http_client
        self._semaphore = asyncio.Semaphore(max_concurrency)
        self._tracks: dict[str, _TrackUtteranceState] = {}
        self._finalize_tasks: set[asyncio.Task[None]] = set()
        self._delta_tasks: set[asyncio.Task[None]] = set()
        self._seg_counter = 0
        self.request_count = 0
        self.error_count = 0

    def __repr__(self) -> str:
        return (
            f"DeepSeekASRProcessor(id={self.id!r}, base_url={self.base_url!r}, "
            f"emit_deltas={self.emit_deltas!r})"
        )

    def _resolve_api_key(self) -> str:
        key = self._api_key if self._api_key is not None else os.environ.get("DEEPSEEK_API_KEY", "")
        key = key.strip()
        if not key:
            raise RuntimeError("DEEPSEEK_API_KEY is not configured")
        return key

    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(
                timeout=httpx.Timeout(self.timeout_sec),
                limits=httpx.Limits(max_connections=16, max_keepalive_connections=8),
            )
        return self._client

    def _next_seg_id(self, track: str) -> str:
        self._seg_counter += 1
        return f"{track}_seg_{self._seg_counter}"

    def _track_state(self, track: str) -> _TrackUtteranceState:
        state = self._tracks.get(track)
        if state is None:
            state = _TrackUtteranceState(track=track)
            self._tracks[track] = state
        return state

    async def start(self, ctx: SessionContext) -> None:
        self._get_client()

    async def on_event(self, ctx: SessionContext, event: Event) -> None:
        track = str(event.payload.get("track", ""))
        if not track:
            return

        if event.type == EventType.AUDIO_EOS:
            state = self._tracks.get(track)
            if state is not None and state.buf:
                if state.speech_ms >= self.min_speech_ms:
                    self._schedule_finalize(ctx, state, carry_overlap=False)
                else:
                    self._cancel_delta_nowait(state)
                    state.reset()
            return

        audio_ref = event.payload.get("audio_ref")
        if not audio_ref:
            return

        try:
            pcm = ctx.audio.read_pcm(audio_ref)
        except (IndexError, KeyError) as exc:
            logger.warning(
                "DeepSeekASRProcessor skipping unavailable audio_ref=%s on track=%s: %s",
                audio_ref,
                track,
                exc,
            )
            return
        if not pcm:
            return

        bps = ctx.audio.bytes_per_second
        chunk_ms = (len(pcm) / bps) * 1000.0
        t_start = float(event.payload.get("t_start", 0.0))
        t_end = float(event.payload.get("t_end", t_start + chunk_ms / 1000.0))

        state = self._track_state(track)
        rms = pcm16_rms(pcm)
        is_speech = rms >= self.vad_rms_threshold

        if not state.buf:
            if not is_speech:
                return
            state.seg_id = self._next_seg_id(track)
            state.t_start = t_start
            state.t_end = t_end
            state.buf.extend(pcm)
            state.speech_ms = chunk_ms
            state.trailing_silence_ms = 0.0
            state.last_delta_ms = 0.0
        else:
            state.t_end = t_end
            if is_speech:
                state.buf.extend(pcm)
                state.speech_ms += chunk_ms
                state.trailing_silence_ms = 0.0
            else:
                state.trailing_silence_ms += chunk_ms
                # Keep a small silent tail for cleaner word-boundary acoustics.
                if state.trailing_silence_ms <= self.silence_ms + chunk_ms:
                    state.buf.extend(pcm)

        total_ms = (len(state.buf) / bps) * 1000.0

        # Trigger 1: trailing silence reached -> finalize or drop tiny noise spike.
        if state.trailing_silence_ms >= self.silence_ms:
            if state.speech_ms >= self.min_speech_ms:
                self._schedule_finalize(ctx, state, carry_overlap=False)
            else:
                self._cancel_delta_nowait(state)
                state.reset()
            return

        # Trigger 2: hard max-utterance duration cap -> finalize with optional overlap carry.
        if total_ms >= self.max_utterance_ms:
            self._schedule_finalize(ctx, state, carry_overlap=is_speech and self.overlap_ms > 0)
            return

        # Optional single-flight interim delta while active speech utterance is still open.
        if (
            self.emit_deltas
            and is_speech
            and state.speech_ms >= self.min_speech_ms
            and (total_ms - state.last_delta_ms) >= self.delta_interval_ms
            and (state.delta_task is None or state.delta_task.done())
        ):
            state.last_delta_ms = total_ms
            pcm_snapshot = bytes(state.buf)
            seg_id = state.seg_id or self._next_seg_id(track)
            state.seg_id = seg_id
            gen = state.generation
            t0, t1 = state.t_start, state.t_end
            delta_task = asyncio.create_task(
                self._emit_delta(ctx, state, gen, seg_id, pcm_snapshot, t0, t1),
                name=f"sidear-ds-delta-{track}",
            )
            state.delta_task = delta_task
            self._delta_tasks.add(delta_task)
            delta_task.add_done_callback(self._delta_tasks.discard)

    async def wait_idle(self) -> None:
        """Await all in-flight per-track finalization and delta tasks."""
        while True:
            pending = [t for t in (*self._finalize_tasks, *self._delta_tasks) if not t.done()]
            if not pending:
                return
            await asyncio.gather(*pending, return_exceptions=True)

    async def flush(self, ctx: SessionContext) -> None:
        """Finalize any buffered speech and await all in-flight ASR tasks."""
        for state in list(self._tracks.values()):
            if not state.buf:
                continue
            if state.speech_ms >= self.min_speech_ms:
                self._schedule_finalize(ctx, state, carry_overlap=False)
            else:
                self._cancel_delta_nowait(state)
                state.reset()
        await self.wait_idle()

    async def stop(self, ctx: SessionContext) -> None:
        for state in self._tracks.values():
            self._cancel_delta_nowait(state)
            state.reset()
            state.last_finalize_task = None
        pending = [t for t in (*self._finalize_tasks, *self._delta_tasks) if not t.done()]
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        self._finalize_tasks.clear()
        self._delta_tasks.clear()
        self._tracks.clear()
        if self._client is not None and self._external_client is None:
            await self._client.aclose()
            self._client = None

    @staticmethod
    def _cancel_delta_nowait(state: _TrackUtteranceState) -> None:
        task = state.delta_task
        state.delta_task = None
        if task is not None and not task.done():
            task.cancel()

    async def _emit_delta(
        self,
        ctx: SessionContext,
        state: _TrackUtteranceState,
        generation: int,
        seg_id: str,
        pcm: bytes,
        t_start: float,
        t_end: float,
    ) -> None:
        try:
            text = await self._transcribe_pcm(pcm, state.track, sample_rate=ctx.audio.sample_rate)
            if not text:
                return
            # Guard against late delta arriving after this utterance was already finalized.
            if state.generation != generation or state.seg_id != seg_id:
                return
            speaker_id = self.speaker_resolver(pcm, state.track)
            await ctx.emit(
                EventType.TRANSCRIPT_DELTA,
                source=self.id,
                payload={
                    "seg_id": seg_id,
                    "track": state.track,
                    "speaker_id": speaker_id,
                    "text": text,
                    "t_start": t_start,
                    "t_end": t_end,
                },
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("DeepSeekASRProcessor delta failed on track=%s", state.track)

    def _schedule_finalize(
        self,
        ctx: SessionContext,
        state: _TrackUtteranceState,
        *,
        carry_overlap: bool,
    ) -> asyncio.Task[None]:
        """Snapshot track audio and schedule per-track serialized finalization off ``on_event``."""
        self._cancel_delta_nowait(state)
        pcm = bytes(state.buf)
        track = state.track
        seg_id = state.seg_id or self._next_seg_id(track)
        t_start = state.t_start
        t_end = state.t_end
        bps = ctx.audio.bytes_per_second

        overlap_pcm = b""
        if carry_overlap and self.overlap_ms > 0:
            overlap_bytes = int((self.overlap_ms / 1000.0) * bps) & ~1
            if 0 < overlap_bytes < len(pcm):
                overlap_pcm = pcm[-overlap_bytes:]

        state.reset()
        if overlap_pcm:
            overlap_sec = len(overlap_pcm) / bps
            state.seg_id = self._next_seg_id(track)
            state.t_start = max(t_start, t_end - overlap_sec)
            state.t_end = t_end
            state.buf.extend(overlap_pcm)
            state.speech_ms = overlap_sec * 1000.0

        prev_task = state.last_finalize_task

        async def _run_finalize() -> None:
            if prev_task is not None:
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await prev_task
            await self._transcribe_and_emit(
                ctx,
                track=track,
                seg_id=seg_id,
                pcm=pcm,
                t_start=t_start,
                t_end=t_end,
            )

        task = asyncio.create_task(_run_finalize(), name=f"sidear-ds-final-{track}-{seg_id}")
        state.last_finalize_task = task
        self._finalize_tasks.add(task)

        def _cleanup(done: asyncio.Task[None]) -> None:
            self._finalize_tasks.discard(done)
            if state.last_finalize_task is done:
                state.last_finalize_task = None

        task.add_done_callback(_cleanup)
        return task

    async def _transcribe_and_emit(
        self,
        ctx: SessionContext,
        *,
        track: str,
        seg_id: str,
        pcm: bytes,
        t_start: float,
        t_end: float,
    ) -> None:
        try:
            text = await self._transcribe_pcm(pcm, track, sample_rate=ctx.audio.sample_rate)
            if not text:
                return
            speaker_id = self.speaker_resolver(pcm, track)
            await ctx.emit(
                EventType.TRANSCRIPT_FINAL,
                source=self.id,
                payload={
                    "seg_id": seg_id,
                    "track": track,
                    "speaker_id": speaker_id,
                    "text": text,
                    "t_start": t_start,
                    "t_end": t_end,
                },
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("DeepSeekASRProcessor finalize failed on track=%s", track)

    async def _transcribe_pcm(
        self,
        pcm: bytes,
        track: str,
        *,
        sample_rate: int = SAMPLE_RATE,
    ) -> str:
        if not pcm:
            return ""
        wav_bytes = pcm16_to_wav_bytes(pcm, sample_rate=sample_rate)
        if len(wav_bytes) > MAX_API_BYTES:
            logger.warning(
                "DeepSeekASRProcessor clipped oversized WAV (%d bytes > %d) on track=%s",
                len(wav_bytes),
                MAX_API_BYTES,
                track,
            )
            max_pcm = (MAX_API_BYTES - 128) & ~1
            wav_bytes = pcm16_to_wav_bytes(pcm[:max_pcm], sample_rate=sample_rate)

        api_key = self._resolve_api_key()
        client = self._get_client()
        url = f"{self.base_url}{self.endpoint_path}"

        for attempt in range(self.max_retries):
            try:
                async with self._semaphore:
                    self.request_count += 1
                    resp = await client.post(
                        url,
                        headers={"Authorization": f"Bearer {api_key}"},
                        files={"file": (f"{track}.wav", wav_bytes, "audio/wav")},
                    )
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                self.error_count += 1
                if attempt + 1 >= self.max_retries:
                    logger.warning(
                        "DeepSeek ASR transport error after %d attempts (%s): %s",
                        self.max_retries,
                        type(exc).__name__,
                        exc,
                    )
                    return ""
                await self._backoff_sleep(attempt)
                continue

            if resp.status_code == 200:
                try:
                    data = resp.json()
                except ValueError:
                    self.error_count += 1
                    logger.warning("DeepSeek ASR returned non-JSON 200 response")
                    return ""
                return str(data.get("text", "")).strip()

            self.error_count += 1
            trace_id = resp.headers.get("x-ds-trace-id", "-")
            err_msg = self._extract_error_message(resp)

            if resp.status_code in RETRYABLE_STATUS_CODES and attempt + 1 < self.max_retries:
                retry_after = self._parse_retry_after(resp.headers.get("retry-after"))
                logger.warning(
                    "DeepSeek ASR HTTP %d (trace=%s, attempt=%d/%d): %s",
                    resp.status_code,
                    trace_id,
                    attempt + 1,
                    self.max_retries,
                    err_msg,
                )
                await self._backoff_sleep(attempt, retry_after=retry_after)
                continue

            logger.error(
                "DeepSeek ASR HTTP %d (trace=%s, non-retryable or retries exhausted): %s",
                resp.status_code,
                trace_id,
                err_msg,
            )
            return ""

        return ""

    async def _backoff_sleep(self, attempt: int, *, retry_after: float | None = None) -> None:
        if retry_after is not None and retry_after >= 0:
            delay = retry_after
        else:
            base = self.retry_base_delay_sec * (2**attempt)
            delay = base + random.uniform(0.0, base * 0.25)
        await asyncio.sleep(delay)

    @staticmethod
    def _parse_retry_after(header_val: str | None) -> float | None:
        if not header_val:
            return None
        try:
            return max(0.0, float(header_val.strip()))
        except ValueError:
            return None

    @staticmethod
    def _extract_error_message(resp: httpx.Response) -> str:
        try:
            payload = resp.json()
            if isinstance(payload, dict):
                err = payload.get("error")
                if isinstance(err, dict) and err.get("message"):
                    return str(err["message"])
                if payload.get("message"):
                    return str(payload["message"])
        except ValueError:
            pass
        return (resp.text or f"HTTP {resp.status_code}")[:200]
