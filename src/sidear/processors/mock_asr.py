"""Deterministic offline MockASRProcessor requiring zero API keys."""

from __future__ import annotations

import contextlib
from collections.abc import Sequence
from dataclasses import dataclass

from sidear.core.base import Processor
from sidear.core.models import AudioRef, Event, EventType, GatePolicy, TrackRole
from sidear.core.session import SessionContext

DEFAULT_MOCK_PHRASES: tuple[str, ...] = (
    "Welcome to Sidear live captioning — single-path audio-semantic stream.",
    "今天我们重点讨论 Kubernetes 集群调度和 RAG 检索延迟优化。",
    "Can we benchmark p99 latency after enabling semantic caching?",
    "没问题，我们同步更新候选人画像和待追问的技术问题清单。",
)


@dataclass
class _MockTrackState:
    seg_id: str | None = None
    phrase: str = ""
    speaker_id: str = ""
    chunks_in_seg: int = 0
    t_start: float = 0.0
    t_end: float = 0.0
    role: TrackRole = TrackRole.AMBIENT
    start_byte: int | None = None
    end_byte: int | None = None


class MockASRProcessor(Processor):
    """Deterministic zero-key ASR processor for offline demos and tests."""

    asr_mode = "mock"
    subscribes = (EventType.AUDIO_CHUNK, EventType.AUDIO_EOS)
    gate = GatePolicy()

    def __init__(
        self,
        *,
        phrases: Sequence[str] | None = None,
        chunks_per_utterance: int = 2,
        emit_deltas: bool = True,
        speakers: Sequence[str] = ("spk_1",),
        processor_id: str = "mock-asr",
    ) -> None:
        if chunks_per_utterance < 1:
            raise ValueError("chunks_per_utterance must be >= 1")
        if not speakers:
            raise ValueError("speakers must be non-empty")

        self.id = processor_id
        self.phrases: tuple[str, ...] = tuple(phrases) if phrases else DEFAULT_MOCK_PHRASES
        self.chunks_per_utterance = chunks_per_utterance
        self.emit_deltas = emit_deltas
        self.speakers: tuple[str, ...] = tuple(speakers)
        self._tracks: dict[str, _MockTrackState] = {}
        self._seg_counter = 0

    @staticmethod
    def _resolve_role(ctx: SessionContext, track: str, event: Event) -> TrackRole:
        raw = event.payload.get("role")
        if raw is not None:
            with contextlib.suppress(ValueError):
                return TrackRole(raw)
        return ctx.audio.track_role(track)

    def _track_state(self, track: str) -> _MockTrackState:
        state = self._tracks.get(track)
        if state is None:
            state = _MockTrackState()
            self._tracks[track] = state
        return state

    def _start_segment(
        self, track: str, t_start: float, t_end: float, *, role: TrackRole
    ) -> _MockTrackState:
        idx = self._seg_counter
        self._seg_counter += 1
        state = self._track_state(track)
        state.seg_id = f"{track}_mock_{self._seg_counter}"
        state.phrase = self.phrases[idx % len(self.phrases)]
        state.speaker_id = self.speakers[idx % len(self.speakers)]
        state.chunks_in_seg = 1
        state.t_start = t_start
        state.t_end = t_end
        state.role = role
        state.start_byte = None
        state.end_byte = None
        return state

    async def _emit_segment(
        self,
        ctx: SessionContext,
        track: str,
        state: _MockTrackState,
        text: str,
        *,
        final: bool,
        seg_id: str | None = None,
    ) -> None:
        await ctx.emit_transcript(
            seg_id=seg_id or state.seg_id,
            track=track,
            speaker_id=state.speaker_id,
            text=text,
            t_start=state.t_start,
            t_end=state.t_end,
            final=final,
            source=self.id,
        )

    async def _emit_final(self, ctx: SessionContext, track: str, state: _MockTrackState) -> None:
        seg_id, phrase, role = state.seg_id, state.phrase, state.role
        start_byte, end_byte = state.start_byte, state.end_byte
        state.seg_id = None
        state.chunks_in_seg = 0
        state.start_byte = None
        state.end_byte = None
        if role == TrackRole.QUERY:
            audio_ref = (
                AudioRef(track=track, start_byte=start_byte, end_byte=end_byte).format()
                if start_byte is not None and end_byte is not None
                else None
            )
            await ctx.emit_user_input(
                text=phrase,
                modality="voice",
                audio_ref=audio_ref,
                source=self.id,
            )
            return
        await self._emit_segment(ctx, track, state, phrase, final=True, seg_id=seg_id)

    async def on_event(self, ctx: SessionContext, event: Event) -> None:
        track = str(event.payload.get("track", ""))
        if not track:
            return
        role = self._resolve_role(ctx, track, event)

        if event.type == EventType.AUDIO_EOS:
            state = self._tracks.get(track)
            if state is not None and state.seg_id is not None:
                state.role = role
                await self._emit_final(ctx, track, state)
            return

        t_start = float(event.payload.get("t_start", 0.0))
        t_end = float(event.payload.get("t_end", t_start))
        state = self._track_state(track)

        if state.seg_id is None:
            state = self._start_segment(track, t_start, t_end, role=role)
        else:
            state.chunks_in_seg += 1
            state.t_end = t_end
            state.role = role

        raw_ref = event.payload.get("audio_ref")
        if raw_ref:
            with contextlib.suppress(ValueError):
                parsed = AudioRef.parse(raw_ref)
                if state.start_byte is None:
                    state.start_byte = parsed.start_byte
                state.end_byte = parsed.end_byte

        if role == TrackRole.QUERY:
            # Query (PTT) tracks never emit transcript deltas/finals; flush strictly on audio.eos.
            return

        if state.chunks_in_seg >= self.chunks_per_utterance:
            await self._emit_final(ctx, track, state)
        elif self.emit_deltas:
            ratio = min(0.85, max(0.25, state.chunks_in_seg / self.chunks_per_utterance))
            preview = state.phrase[: max(1, int(len(state.phrase) * ratio))].rstrip()
            await self._emit_segment(ctx, track, state, preview, final=False)

    async def flush(self, ctx: SessionContext) -> None:
        """Finalize any in-progress mock utterances at source EOF."""
        for track, state in list(self._tracks.items()):
            if state.seg_id is not None:
                await self._emit_final(ctx, track, state)
