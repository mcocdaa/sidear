"""Qwen streaming ASR with per-session, track-local speaker labels."""

from __future__ import annotations

import asyncio
import logging
import threading
from collections import deque
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from typing import Any
from uuid import uuid4

from sidear.core.audio_buffer import resample_pcm16_mono
from sidear.core.base import Processor
from sidear.core.models import AudioRef, Event, EventType, TrackRole
from sidear.core.session import SessionContext
from sidear.processors.qwen_stream import QwenStream

logger = logging.getLogger(__name__)
Turn = tuple[int, int, str]
Splitter = Callable[[bytes, str, int], list[Turn]]
_UNKNOWN = "spk_unknown"


def _attributed_text(
    sentence: dict[str, Any], turns: list[Turn], rate: int, length: int
) -> list[tuple[int, int, str, str]]:
    """Partition the original sentence at word boundaries, never synthesize punctuation."""
    text = sentence["text"]
    unknown = [(0, length, _UNKNOWN, text)]
    if not turns:
        return unknown
    if len(turns) == 1:
        return [(0, length, turns[0][2], text)]

    parts: list[tuple[int, int, str, str]] = []
    offset = 0
    start = 0
    speaker = ""
    cursor = 0
    for word in sentence.get("words") or ():
        token = (word.get("text") or "").strip()
        if not token:
            continue
        index = text.find(token, cursor)
        left, right = word.get("begin_time"), word.get("end_time")
        if index < 0 or left is None or right is None:
            return unknown
        cursor = index + len(token)
        mid = ((left + right) / 2 - sentence["begin_time"]) * rate / 1000
        label = next((spk for a, b, spk in turns if a <= mid < b), _UNKNOWN)
        if speaker and label != speaker:
            boundary = round((left - sentence["begin_time"]) * rate / 1000)
            if not start < boundary < length:
                return unknown
            parts.append((start, boundary, speaker, text[offset:index]))
            start, offset = boundary, index
        speaker = label
    if not speaker:
        return unknown
    parts.append((start, length, speaker, text[offset:]))
    return parts


@dataclass
class _Clip:
    """One uninterrupted writer, addressed in original sample units in the audio ring."""

    track: str
    rate: int
    start: int
    end: int
    session_offset: float
    committed: int
    sent: int = field(init=False)
    ready: asyncio.Event = field(default_factory=asyncio.Event)
    closed: bool = False
    incomplete: bool = False
    query: list[str] = field(default_factory=list)
    seg_id: str = field(default_factory=lambda: uuid4().hex)

    def __post_init__(self) -> None:
        self.sent = self.start

    def ref(self, start: int, end: int) -> AudioRef:
        return AudioRef(track=self.track, start_byte=start * 2, end_byte=end * 2)

    def finish(self) -> None:
        self.closed = True
        self.ready.set()

    async def frames(self, ctx: SessionContext, origin: int) -> AsyncIterator[bytes]:
        # Use absolute boundaries so non-16k sources don't accumulate rounding drift.
        index = 0
        pos = origin
        while True:
            next_pos = origin + round((index + 1) * self.rate / 10)
            if next_pos > self.end and not self.closed:
                self.ready.clear()
                await self.ready.wait()
                continue
            stop = min(next_pos, self.end)
            if stop <= pos:
                return
            pcm = ctx.audio.read_pcm(self.ref(pos, stop))
            yield resample_pcm16_mono(pcm, self.rate)
            self.sent = stop
            pos = stop
            index += 1


@dataclass
class _Track:
    clips: deque[_Clip] = field(default_factory=deque)
    worker: asyncio.Task[None] | None = None
    failed: bool = False
    pending: int = 0


@dataclass(frozen=True)
class _Final:
    clip: _Clip
    seg_id: str
    sentence: dict[str, Any]
    start: int
    end: int
    deadline: float
    pcm: bytes | None


class QwenASRProcessor(Processor):
    id = "qwen-asr"
    asr_mode = "qwen"
    subscribes = (EventType.AUDIO_CHUNK, EventType.AUDIO_EOS)
    handles_health_alerts = True
    retry_base_sec = 0.5
    recovery_seconds = 20
    split_timeout = 5.0
    flush_timeout = 25.0
    max_waiting = 32

    def __init__(self, stream: QwenStream, split: Splitter, *, emit_deltas: bool = True):
        self._stream = stream
        self._split = split
        self._emit_deltas = emit_deltas
        self._tracks: dict[str, _Track] = {}
        self._model_lock = threading.Lock()
        self._finals: asyncio.Queue[_Final] = asyncio.Queue(maxsize=4)
        self._labeler: asyncio.Task[None] | None = None
        self.error_count = 0

    def asr_backlog(self, track: str) -> tuple[float, int]:
        state = self._tracks.get(track)
        if state is None:
            return 0.0, 0
        return sum((c.end - c.sent) / c.rate for c in state.clips), state.pending

    async def on_event(self, ctx: SessionContext, event: Event) -> None:
        p = event.payload
        name = p["track"]
        track = self._tracks.setdefault(name, _Track())
        tail = track.clips[-1] if track.clips else None
        if event.type == EventType.AUDIO_EOS:
            if tail:
                tail.finish()
            return
        ref = AudioRef.parse(p["audio_ref"])
        if ref.end_byte == ref.start_byte:
            return
        if tail is None or tail.closed:
            rate = ctx.audio.track_sample_rate(name)
            start = ref.start_byte // 2
            session_start = max(0.0, p["t_session"] - (p["t_end"] - p["t_start"]))
            tail = _Clip(name, rate, start, start, session_start - start / rate, start)
            if len(track.clips) > self.max_waiting:
                # Never evict the active task. Drop a whole queued utterance.
                lost = track.clips[1]
                del track.clips[1]
                await self._gap(ctx, lost, lost.end)
            track.clips.append(tail)
        tail.end = ref.end_byte // 2
        tail.ready.set()
        if track.worker is None or track.worker.done():
            track.worker = asyncio.create_task(self._work(ctx, track), name=f"qwen-{name}")

    async def _work(self, ctx: SessionContext, track: _Track) -> None:
        while track.clips:
            clip = track.clips[0]
            await self._recognize(ctx, track, clip)
            track.clips.popleft()

    async def _recognize(self, ctx: SessionContext, state: _Track, clip: _Clip) -> None:
        failures = 0
        while True:
            oldest = ctx.audio.retained_range(clip.track).start_byte // 2
            if failures:
                oldest = max(oldest, clip.end - self.recovery_seconds * clip.rate)
            if oldest > clip.committed:
                await self._gap(ctx, clip, min(oldest, clip.end))
            if clip.closed and clip.committed == clip.end:
                break
            origin = clip.committed
            clip.sent = origin

            async def result(s: dict[str, Any], base: int = origin) -> None:
                await self._result(ctx, clip, base, s)
                if state.failed and s.get("sentence_end"):
                    await self._alert(ctx, state, clip.track, failed=False)

            try:
                await self._stream.run(clip.frames(ctx, origin), result)
                break
            except Exception as exc:
                self.error_count += 1
                logger.warning("Qwen stream %s interrupted (%s)", clip.track, type(exc).__name__)
                if not state.failed:
                    await self._alert(ctx, state, clip.track, failed=True)
                failures = 1 if clip.committed > origin else failures + 1
                if clip.closed and failures >= 2:
                    await self._gap(ctx, clip, clip.end)
                    break
                await asyncio.sleep(min(8, self.retry_base_sec * 2 ** min(failures - 1, 5)))

        if clip.query and not clip.incomplete:
            await ctx.emit_user_input(
                text="".join(clip.query).strip(),
                modality="voice",
                source=self.id,
                audio_ref=clip.ref(clip.start, clip.end).format(),
            )

    async def _result(
        self, ctx: SessionContext, clip: _Clip, origin: int, s: dict[str, Any]
    ) -> None:
        final = s["sentence_end"]
        private = ctx.audio.track_role(clip.track) == TrackRole.QUERY
        if not final and (private or not self._emit_deltas):
            return
        rate = clip.rate
        start = origin + round(s["begin_time"] * rate / 1000)
        end = min(clip.end, origin + round(s["end_time"] * rate / 1000)) if final else clip.end
        if end <= clip.committed or start >= end:
            return
        if private:
            clip.query.append(s["text"])
        else:
            if self._emit_deltas:
                # Make even a final-only server response readable during attribution.
                await ctx.emit_transcript(
                    text=s["text"],
                    track=clip.track,
                    speaker_id=_UNKNOWN,
                    seg_id=clip.seg_id,
                    t_start=start / rate,
                    t_end=end / rate,
                    t_session=clip.session_offset + start / rate,
                    final=False,
                    source=self.id,
                )
            if final:
                deadline = asyncio.get_running_loop().time() + self.split_timeout
                # Pin just this sentence before a fast replay can roll the ring forward.
                try:
                    pcm = ctx.audio.read_pcm(clip.ref(start, end))
                except (KeyError, IndexError):
                    pcm = None
                await self._finals.put(_Final(clip, clip.seg_id, s, start, end, deadline, pcm))
                self._tracks[clip.track].pending += 1
                clip.seg_id = uuid4().hex
                if self._labeler is None or self._labeler.done():
                    self._labeler = asyncio.create_task(self._label(ctx), name="qwen-speakers")
        if final:
            clip.committed = end

    async def _label(self, ctx: SessionContext) -> None:
        """Own one model per session. Never wait on inference in a socket reader."""
        while not self._finals.empty():
            item = self._finals.get_nowait()
            clip = item.clip
            try:
                parts = await self._parts(ctx, item)
                for index, (left, right, speaker, text) in enumerate(parts):
                    onset = (item.start + left) / clip.rate
                    await ctx.emit_transcript(
                        text=text,
                        track=clip.track,
                        speaker_id=speaker,
                        seg_id=item.seg_id if index == 0 else uuid4().hex,
                        t_start=onset,
                        t_end=(item.start + right) / clip.rate,
                        t_session=clip.session_offset + onset,
                        final=True,
                        source=self.id,
                    )
            finally:
                self._tracks[clip.track].pending -= 1
                self._finals.task_done()

    async def _parts(self, ctx: SessionContext, item: _Final) -> list[tuple[int, int, str, str]]:
        clip = item.clip
        length = item.end - item.start

        def split(pcm: bytes) -> list[Turn]:
            # A timeout cannot cancel native inference. Never re-enter the same model.
            if not self._model_lock.acquire(blocking=False):
                raise TimeoutError("Speaker model busy")
            try:
                return self._split(pcm, clip.track, clip.rate)
            finally:
                self._model_lock.release()

        try:
            if asyncio.get_running_loop().time() >= item.deadline or self._model_lock.locked():
                raise TimeoutError("Speaker model busy")
            if item.pcm is None:
                raise IndexError("Audio expired before attribution")
            async with asyncio.timeout_at(item.deadline):
                turns = await asyncio.to_thread(split, item.pcm)
            return _attributed_text(item.sentence, turns, clip.rate, length)
        except Exception as exc:
            logger.warning("Qwen local diarization failed (%s)", type(exc).__name__)
            await ctx.emit_card(
                card_id="alert-asr-qwen-speakers",
                plugin="health",
                kind="warning",
                title="Speaker labels unavailable",
                body="Captions continue without labels.",
                ttl_sec=30,
            )
            return [(0, length, _UNKNOWN, item.sentence["text"])]

    async def _alert(self, ctx: SessionContext, state: _Track, name: str, *, failed: bool) -> None:
        state.failed = failed
        await ctx.emit_card(
            card_id=f"alert-asr-qwen-{name}",
            plugin="health",
            kind="error",
            title=f"Qwen ASR interrupted ({name})",
            body="Check network, credentials and quota.",
            ttl_sec=None if failed else 0,
            source=self.id,
        )

    async def _gap(self, ctx: SessionContext, clip: _Clip, end: int) -> None:
        if end <= clip.committed:
            return
        start = clip.committed / clip.rate
        clip.committed = end
        clip.incomplete = True
        if ctx.audio.track_role(clip.track) == TrackRole.QUERY:
            return
        await ctx.emit(
            EventType.CARD_EMIT,
            source=self.id,
            payload={
                "card_id": f"alert-asr-gap-{clip.track}",
                "plugin": "health",
                "kind": "warning",
                "title": f"Missing audio ({clip.track})",
                "body": f"Could not transcribe {end / clip.rate - start:.1f}s.",
                "ttl_sec": 30,
                "track": clip.track,
                "asr_gap": {
                    "t_start": start,
                    "t_end": end / clip.rate,
                    "t_session": clip.session_offset + start,
                },
            },
        )

    async def flush(self, ctx: SessionContext) -> None:
        for state in self._tracks.values():
            if state.clips:
                state.clips[-1].finish()
        workers = [s.worker for s in self._tracks.values() if s.worker]
        if not workers:
            return
        _, pending = await asyncio.wait(workers, timeout=self.flush_timeout)
        for worker in pending:
            worker.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        for name, state in self._tracks.items():
            if state.worker in pending:
                state.worker = None
                self.error_count += 1
                await self._alert(ctx, state, name, failed=True)
                for clip in state.clips:
                    await self._gap(ctx, clip, clip.end)
                state.clips.clear()
            elif state.worker:
                state.worker.result()
        if self._labeler is not None:
            await self._labeler

    async def stop(self, ctx: SessionContext) -> None:
        workers = [s.worker for s in self._tracks.values() if s.worker]
        if self._labeler is not None:
            workers.append(self._labeler)
        for worker in workers:
            worker.cancel()
        await asyncio.gather(*workers, return_exceptions=True)
        self._tracks.clear()
