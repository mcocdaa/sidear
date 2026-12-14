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

from sidear.core.audio_buffer import SAMPLE_RATE, SAMPLE_WIDTH, pcm16_to_wav_bytes
from sidear.core.base import Processor
from sidear.core.models import AudioRef, Event, EventType, GatePolicy, TrackRole
from sidear.core.session import SessionContext

logger = logging.getLogger(__name__)

DEFAULT_DEEPSEEK_BASE_URL = "https://api.deepseek.com"
DEFAULT_ASR_PATH = "/v1/tools/asr"
MAX_API_DURATION_MS = 115_000  # API limit is 120s (3.68 MiB PCM < 8 MiB limit).

SpeakerResolver = Callable[[bytes, str], str]
TurnSplitter = Callable[[bytes, str, int], list[tuple[int, int, str]]]


def pcm16_rms(pcm: bytes) -> float:
    """Compute RMS amplitude of little-endian PCM16 samples (0..32768)."""
    aligned_len = len(pcm) & ~1
    if aligned_len < 2:
        return 0.0
    samples = array.array("h")
    samples.frombytes(pcm[:aligned_len])
    if sys.byteorder != "little":
        samples.byteswap()
    return math.sqrt(sum(s * s for s in samples) / len(samples))


@dataclass
class _TrackUtteranceState:
    """Per-track speech accumulation, delta task, and serialized finalization tail."""

    track: str
    role: TrackRole = TrackRole.AMBIENT
    buf: bytearray = field(default_factory=bytearray)
    seg_id: str = ""
    t_start: float = 0.0
    t_end: float = 0.0
    t_session: float | None = None
    start_byte: int | None = None
    end_byte: int | None = None
    speech_ms: float = 0.0
    trailing_silence_ms: float = 0.0
    last_delta_ms: float = 0.0
    delta_task: asyncio.Task[None] | None = None
    last_finalize_task: asyncio.Task[None] | None = None

    def reset(self) -> None:
        self.buf.clear()
        self.seg_id = ""
        self.t_start = self.t_end = self.speech_ms = self.trailing_silence_ms = 0.0
        self.t_session = None
        self.start_byte = None
        self.end_byte = None
        self.last_delta_ms = 0.0


class DeepSeekASRProcessor(Processor):
    """Whole-file REST ASR processor targeting ``POST /v1/tools/asr``.

    Per-track RMS VAD gates out silence, emits optional stale-guarded single-flight
    ``transcript.delta`` updates, and finalizes utterances asynchronously (serialized
    per track, concurrent across tracks) on silence, max duration, ``audio.eos``, or ``flush()``.
    """

    subscribes = (EventType.AUDIO_CHUNK, EventType.AUDIO_EOS)
    gate = GatePolicy()

    # Internal tuning knobs (override on subclass or instance if needed).
    endpoint_path: str = DEFAULT_ASR_PATH
    overlap_ms: int = 250
    delta_interval_ms: int = 2_000
    max_concurrency: int = 4
    max_pending: int = 32
    max_retries: int = 3
    retry_base_delay_sec: float = 0.5
    timeout_sec: float = 15.0
    request_budget_sec: float = 20.0
    split_timeout_sec: float = 10.0

    def __init__(
        self,
        *,
        api_key: str | None = None,
        base_url: str | None = None,
        vad_rms_threshold: float = 350.0,
        silence_ms: int = 700,
        min_speech_ms: int = 350,
        max_utterance_ms: int = 12_000,
        emit_deltas: bool = True,
        speaker_resolver: SpeakerResolver | None = None,
        turn_splitter: TurnSplitter | None = None,
        http_client: httpx.AsyncClient | None = None,
        processor_id: str = "deepseek-asr",
    ) -> None:
        if silence_ms <= 0 or min_speech_ms <= 0 or max_utterance_ms <= 0:
            raise ValueError("silence_ms, min_speech_ms, and max_utterance_ms must be positive")

        self.id = processor_id
        self._api_key = api_key
        resolved_base = base_url or os.environ.get("DEEPSEEK_BASE_URL") or DEFAULT_DEEPSEEK_BASE_URL
        self.base_url = resolved_base.rstrip("/")
        self.vad_rms_threshold = vad_rms_threshold
        self.silence_ms = silence_ms
        self.min_speech_ms = min_speech_ms
        self.max_utterance_ms = min(max_utterance_ms, MAX_API_DURATION_MS)
        self.emit_deltas = emit_deltas
        self.speaker_resolver: SpeakerResolver | None = speaker_resolver
        self._turn_splitter = turn_splitter
        self.asr_mode = "deepseek-diarized" if turn_splitter is not None else "deepseek"
        self._split_lock = asyncio.Lock()
        self._owns_client = http_client is None
        self._client: httpx.AsyncClient | None = http_client
        self._semaphore = asyncio.Semaphore(self.max_concurrency)
        self._tracks: dict[str, _TrackUtteranceState] = {}
        self._tasks: set[asyncio.Task[None]] = set()
        self._seg_counter = 0
        self.request_count = 0
        self.error_count = 0

    def __repr__(self) -> str:
        return (
            f"DeepSeekASRProcessor(id={self.id!r}, base_url={self.base_url!r}, "
            f"emit_deltas={self.emit_deltas!r})"
        )

    def _next_seg_id(self, track: str) -> str:
        self._seg_counter += 1
        return f"{track}_seg_{self._seg_counter}"

    @staticmethod
    def _cancel_delta(state: _TrackUtteranceState) -> None:
        task, state.delta_task = state.delta_task, None
        if task is not None and not task.done():
            task.cancel()

    def _flush_or_drop(self, ctx: SessionContext, state: _TrackUtteranceState) -> None:
        if not state.buf:
            return
        if state.speech_ms >= self.min_speech_ms:
            self._schedule_finalize(ctx, state, carry_overlap=False)
        else:
            self._cancel_delta(state)
            state.reset()

    @staticmethod
    def _resolve_role(ctx: SessionContext, track: str, event: Event) -> TrackRole:
        raw = event.payload.get("role")
        if raw is not None:
            with contextlib.suppress(ValueError):
                return TrackRole(raw)
        return ctx.audio.track_role(track)

    async def on_event(self, ctx: SessionContext, event: Event) -> None:
        track = str(event.payload.get("track", ""))
        if not track:
            return
        # Keep queued audio as ring-buffer references instead of unbounded PCM copies.
        if len(self._tasks) >= self.max_pending:
            await asyncio.wait(self._tasks, return_when=asyncio.FIRST_COMPLETED)
        role = self._resolve_role(ctx, track, event)
        if event.type == EventType.AUDIO_EOS:
            if (state := self._tracks.get(track)) is not None:
                state.role = role
                self._flush_or_drop(ctx, state)
            return

        audio_ref = event.payload.get("audio_ref")
        if not audio_ref:
            return
        try:
            pcm = ctx.audio.read_pcm(audio_ref)
        except (IndexError, KeyError) as exc:
            logger.warning("Skipping unavailable audio_ref=%s (%s): %s", audio_ref, track, exc)
            return
        if not pcm:
            return

        parsed_ref: AudioRef | None = None
        with contextlib.suppress(ValueError):
            parsed_ref = AudioRef.parse(audio_ref)

        sample_rate = ctx.audio.track_sample_rate(track)
        bps = sample_rate * SAMPLE_WIDTH
        chunk_ms = (len(pcm) / bps) * 1000.0
        t_start = float(event.payload.get("t_start", 0.0))
        t_end = float(event.payload.get("t_end", t_start + chunk_ms / 1000.0))
        is_speech = pcm16_rms(pcm) >= self.vad_rms_threshold
        is_query = role == TrackRole.QUERY
        state = self._tracks.get(track)
        if state is None:
            state = self._tracks[track] = _TrackUtteranceState(track=track, role=role)
        else:
            state.role = role

        if not state.buf:
            if not is_speech:
                return
            state.seg_id, state.t_start = self._next_seg_id(track), t_start
            raw_t_sess = event.payload.get("t_session")
            state.t_session = (
                float(raw_t_sess)
                if raw_t_sess is not None
                else max(0.0, event.ts - ctx._created_at)
            )

        state.t_end = t_end
        if is_speech:
            state.buf.extend(pcm)
            state.speech_ms += chunk_ms
            state.trailing_silence_ms = 0.0
            if parsed_ref is not None:
                if state.start_byte is None:
                    state.start_byte = parsed_ref.start_byte
                state.end_byte = parsed_ref.end_byte
        else:
            state.trailing_silence_ms += chunk_ms
            if is_query or state.trailing_silence_ms <= self.silence_ms + chunk_ms:
                state.buf.extend(pcm)
                if parsed_ref is not None:
                    if state.start_byte is None:
                        state.start_byte = parsed_ref.start_byte
                    state.end_byte = parsed_ref.end_byte

        total_ms = (len(state.buf) / bps) * 1000.0
        if is_query:
            # Query (PTT) tracks never silence-split or emit deltas; keep safety cap only.
            if total_ms >= self.max_utterance_ms:
                self._flush_or_drop(ctx, state)
            return

        if state.trailing_silence_ms >= self.silence_ms:
            self._flush_or_drop(ctx, state)
            return
        if total_ms >= self.max_utterance_ms:
            self._schedule_finalize(ctx, state, carry_overlap=is_speech and self.overlap_ms > 0)
            return

        if (
            self.emit_deltas
            and is_speech
            and state.speech_ms >= self.min_speech_ms
            and (total_ms - state.last_delta_ms) >= max(250, self.delta_interval_ms)
            and (state.delta_task is None or state.delta_task.done())
        ):
            state.last_delta_ms = total_ms
            seg_id = state.seg_id
            state.delta_task = self._spawn_asr(
                ctx,
                EventType.TRANSCRIPT_DELTA,
                track,
                seg_id,
                bytes(state.buf),
                state.t_start,
                state.t_end,
                t_session=state.t_session,
                role=role,
                sample_rate=sample_rate,
                wait_for=state.last_finalize_task,
                stale_check=lambda: state.seg_id != seg_id,
            )

    async def wait_idle(self) -> None:
        """Await all in-flight per-track finalization and delta tasks."""
        while pending := [t for t in self._tasks if not t.done()]:
            await asyncio.gather(*pending, return_exceptions=True)

    async def flush(self, ctx: SessionContext) -> None:
        """Finalize any buffered speech and await all in-flight ASR tasks."""
        for state in list(self._tracks.values()):
            self._flush_or_drop(ctx, state)
        await self.wait_idle()

    async def stop(self, ctx: SessionContext) -> None:
        pending = [t for t in self._tasks if not t.done()]
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        self._tasks.clear()
        self._tracks.clear()
        if self._client is not None and self._owns_client:
            await self._client.aclose()
            self._client = None

    def _schedule_finalize(
        self, ctx: SessionContext, state: _TrackUtteranceState, *, carry_overlap: bool
    ) -> None:
        """Snapshot track audio and chain per-track serialized finalization off ``on_event``."""
        self._cancel_delta(state)
        pcm, track, seg_id, role = bytes(state.buf), state.track, state.seg_id, state.role
        t_start, t_end, uttr_t_session = state.t_start, state.t_end, state.t_session
        sample_rate = ctx.audio.track_sample_rate(track)
        bps = sample_rate * SAMPLE_WIDTH
        uttr_audio_ref = (
            AudioRef(track=track, start_byte=state.start_byte, end_byte=state.end_byte).format()
            if state.start_byte is not None and state.end_byte is not None
            else None
        )

        is_query = role == TrackRole.QUERY
        # Labeled turns partition the audio; carrying a previous speaker into the next
        # file would send that speech twice and can create a spurious short turn.
        overlap_ms = (
            min(max(0, self.overlap_ms), self.max_utterance_ms // 2)
            if self._turn_splitter is None
            else 0
        )
        overlap_bytes = (
            int((overlap_ms / 1000.0) * bps) & ~1 if (carry_overlap and not is_query) else 0
        )
        overlap_pcm = pcm[-overlap_bytes:] if 0 < overlap_bytes < len(pcm) else b""

        state.reset()
        if overlap_pcm:
            overlap_sec = len(overlap_pcm) / bps
            state.seg_id = self._next_seg_id(track)
            state.t_start, state.t_end = max(t_start, t_end - overlap_sec), t_end
            if uttr_t_session is not None:
                state.t_session = uttr_t_session + max(0.0, state.t_start - t_start)
            state.buf.extend(overlap_pcm)
            state.speech_ms = overlap_sec * 1000.0

        task = self._spawn_asr(
            ctx,
            EventType.USER_INPUT if is_query else EventType.TRANSCRIPT_FINAL,
            track,
            seg_id,
            pcm,
            t_start,
            t_end,
            t_session=uttr_t_session,
            role=role,
            audio_ref=uttr_audio_ref,
            sample_rate=sample_rate,
            wait_for=state.last_finalize_task,
        )
        state.last_finalize_task = task

        def _clear_tail(done: asyncio.Task[None]) -> None:
            if state.last_finalize_task is done:
                state.last_finalize_task = None

        task.add_done_callback(_clear_tail)

    def _spawn_asr(
        self,
        ctx: SessionContext,
        event_type: EventType,
        track: str,
        seg_id: str,
        pcm: bytes,
        t_start: float,
        t_end: float,
        *,
        t_session: float | None = None,
        role: TrackRole = TrackRole.AMBIENT,
        audio_ref: str | None = None,
        sample_rate: int = SAMPLE_RATE,
        wait_for: asyncio.Task[None] | None = None,
        stale_check: Callable[[], bool] | None = None,
    ) -> asyncio.Task[None]:
        async def _run() -> None:
            if stale_check is not None and stale_check():
                return
            try:
                if self._turn_splitter is not None and event_type == EventType.TRANSCRIPT_FINAL:
                    await self._finalize_turns(
                        self._turn_splitter,
                        ctx,
                        track,
                        seg_id,
                        pcm,
                        sample_rate,
                        t_start,
                        t_session,
                        wait_for,
                    )
                    return
                text = await self._transcribe_pcm(pcm, track, sample_rate=sample_rate)
                if wait_for is not None and not wait_for.done():
                    await asyncio.wait({wait_for})
                if text is None and event_type == EventType.TRANSCRIPT_FINAL:
                    await self._report_gap(ctx, track, t_start, t_end, t_session)
                if not text or (stale_check is not None and stale_check()):
                    return
                if role == TrackRole.QUERY:
                    await ctx.emit_user_input(
                        text=text,
                        modality="voice",
                        audio_ref=audio_ref,
                        source=self.id,
                    )
                    return
                speaker_id = (
                    self.speaker_resolver(pcm, track)
                    if self.speaker_resolver is not None
                    else ("spk_unknown" if self._turn_splitter is not None else "spk_1")
                )
                await ctx.emit_transcript(
                    seg_id=seg_id,
                    track=track,
                    speaker_id=speaker_id,
                    text=text,
                    t_start=t_start,
                    t_end=t_end,
                    t_session=t_session,
                    final=(event_type == EventType.TRANSCRIPT_FINAL),
                    source=self.id,
                )
            except Exception:
                logger.exception("DeepSeekASRProcessor %s failed (%s)", event_type.value, track)

        task = asyncio.create_task(_run(), name=f"sidear-ds-{event_type.value}-{track}-{seg_id}")
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def _finalize_turns(
        self,
        split: TurnSplitter,
        ctx: SessionContext,
        track: str,
        seg_id: str,
        pcm: bytes,
        sample_rate: int,
        t_start: float,
        t_session: float | None,
        wait_for: asyncio.Task[None] | None,
    ) -> None:
        try:
            async with asyncio.timeout(self.split_timeout_sec):
                # A timed-out native call keeps running. Only its completion can safely
                # hand the shared model and speaker profiles to the next utterance.
                await self._split_lock.acquire()
                job = asyncio.create_task(asyncio.to_thread(split, pcm, track, sample_rate))
                job.add_done_callback(self._split_done)
                turns = await asyncio.shield(job)
        except Exception:
            logger.exception(
                "Local speaker segmentation failed on %s; transcribing unlabeled", track
            )
            turns = [(0, len(pcm) // SAMPLE_WIDTH, "spk_unknown")]
        async with asyncio.TaskGroup() as group:
            requests = [
                group.create_task(
                    self._transcribe_pcm(
                        pcm[start * SAMPLE_WIDTH : end * SAMPLE_WIDTH],
                        track,
                        sample_rate=sample_rate,
                    )
                )
                for start, end, _ in turns
            ]
            if wait_for is not None and not wait_for.done():
                await asyncio.wait({wait_for})
            # The first nonempty final replaces the live preview for this utterance.
            emitted = 0
            for (start, end, speaker), request in zip(turns, requests, strict=True):
                text = await request
                onset = None if t_session is None else t_session + start / sample_rate
                if text is None:
                    await self._report_gap(
                        ctx,
                        track,
                        t_start + start / sample_rate,
                        t_start + end / sample_rate,
                        onset,
                    )
                if not text:
                    continue
                await ctx.emit_transcript(
                    seg_id=seg_id if emitted == 0 else f"{seg_id}_{emitted + 1}",
                    track=track,
                    speaker_id=speaker,
                    text=text,
                    t_start=t_start + start / sample_rate,
                    t_end=t_start + end / sample_rate,
                    t_session=onset,
                    source=self.id,
                )
                emitted += 1

    async def _report_gap(
        self, ctx: SessionContext, track: str, start: float, end: float, onset: float | None
    ) -> None:
        """Report only lost ambient finals, with the audio interval before any HTTP delay."""
        await ctx.emit(
            EventType.CARD_EMIT,
            source=self.id,
            payload={
                "card_id": f"alert-asr-gap-{track}",
                "plugin": "health",
                "kind": "warning",
                "title": f"Missing caption ({track})",
                "body": f"Transcription failed for {end - start:.1f}s of audio on {track}.",
                "ttl_sec": 30,
                "track": track,
                "asr_gap": {"t_start": start, "t_end": end, "t_session": onset},
            },
        )

    def _split_done(self, job: asyncio.Task[list[tuple[int, int, str]]]) -> None:
        self._split_lock.release()
        if not job.cancelled():
            job.exception()  # Retrieve late failures even if the caller already timed out.

    async def _transcribe_pcm(
        self, pcm: bytes, track: str, *, sample_rate: int = SAMPLE_RATE
    ) -> str | None:
        """Return None for a failed request and an empty string for recognized silence."""
        # Bound queueing, all HTTP phases and backoff together. Subsequent finals
        # are published in order, so a single stuck request would stall the track.
        try:
            async with asyncio.timeout(self.request_budget_sec):
                return await self._request_transcript(pcm, track, sample_rate)
        except TimeoutError:
            self.error_count += 1
            logger.warning(
                "DeepSeek ASR deadline exceeded on %s (%gs)", track, self.request_budget_sec
            )
            return None

    async def _request_transcript(self, pcm: bytes, track: str, sample_rate: int) -> str | None:
        raw_key = self._api_key if self._api_key is not None else os.environ.get("DEEPSEEK_API_KEY")
        api_key = (raw_key or "").strip()
        if not api_key:
            raise RuntimeError("DEEPSEEK_API_KEY is not configured")
        if self._client is None:
            self._client = httpx.AsyncClient(
                timeout=httpx.Timeout(self.timeout_sec),
                limits=httpx.Limits(max_connections=16, max_keepalive_connections=8),
            )

        wav_bytes = pcm16_to_wav_bytes(pcm, sample_rate=sample_rate)
        url = f"{self.base_url}/{self.endpoint_path.lstrip('/')}"
        attempts = max(1, self.max_retries)

        for attempt in range(attempts):
            try:
                async with self._semaphore:
                    self.request_count += 1
                    resp = await self._client.post(
                        url,
                        headers={"Authorization": f"Bearer {api_key}"},
                        files={"file": (f"{track}.wav", wav_bytes, "audio/wav")},
                    )
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                self.error_count += 1
                if attempt + 1 >= attempts:
                    logger.warning("DeepSeek ASR transport error (%s): %s", type(exc).__name__, exc)
                    return None
                await self._backoff_sleep(attempt)
                continue

            if resp.status_code == 200:
                try:
                    payload = resp.json()
                except ValueError:
                    payload = None
                if isinstance(payload, dict) and isinstance(payload.get("text"), str):
                    return payload["text"].strip()
                self.error_count += 1
                logger.warning("DeepSeek ASR returned invalid transcript data on %s", track)
                return None

            self.error_count += 1
            trace_id = resp.headers.get("x-ds-trace-id", "-")
            err_msg = self._extract_error_message(resp)
            # Include gateway-specific 5xx responses such as origin timeout (522).
            retryable = resp.is_server_error or resp.status_code in (408, 429)
            if retryable and attempt + 1 < attempts:
                logger.warning(
                    "DeepSeek ASR HTTP %d (trace=%s, attempt=%d/%d): %s",
                    resp.status_code,
                    trace_id,
                    attempt + 1,
                    attempts,
                    err_msg,
                )
                await self._backoff_sleep(attempt, resp.headers.get("retry-after"))
                continue

            logger.error("DeepSeek ASR HTTP %d (trace=%s): %s", resp.status_code, trace_id, err_msg)
            return None
        return None

    async def _backoff_sleep(self, attempt: int, retry_after_header: str | None = None) -> None:
        delay: float | None = None
        if retry_after_header:
            with contextlib.suppress(ValueError):
                delay = max(0.0, float(retry_after_header.strip()))
        if delay is None:
            base = self.retry_base_delay_sec * (2**attempt)
            delay = base + random.uniform(0.0, base * 0.25)
        await asyncio.sleep(delay)

    @staticmethod
    def _extract_error_message(resp: httpx.Response) -> str:
        with contextlib.suppress(ValueError):
            payload = resp.json()
            if isinstance(payload, dict):
                err = payload.get("error")
                msg = (err.get("message") if isinstance(err, dict) else None) or payload.get(
                    "message"
                )
                if msg:
                    return str(msg)
        return (resp.text or f"HTTP {resp.status_code}")[:200]
