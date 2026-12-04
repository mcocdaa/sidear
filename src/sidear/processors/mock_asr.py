"""Deterministic offline MockASRProcessor requiring zero API keys."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from sidear.core.base import Processor
from sidear.core.models import Event, EventType, GatePolicy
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


class MockASRProcessor(Processor):
    """Deterministic zero-key ASR processor for offline demos and tests.

    Accumulates per-track ``audio.chunk`` events, emits incremental
    ``transcript.delta`` previews and locked ``transcript.final`` segments with
    track-prefixed speaker IDs, and flushes trailing partial utterances at EOF.
    """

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

    def _track_state(self, track: str) -> _MockTrackState:
        state = self._tracks.get(track)
        if state is None:
            state = _MockTrackState()
            self._tracks[track] = state
        return state

    def _start_segment(self, track: str, t_start: float, t_end: float) -> _MockTrackState:
        idx = self._seg_counter
        self._seg_counter += 1
        raw_spk = self.speakers[idx % len(self.speakers)]
        speaker_id = raw_spk if ":" in raw_spk else f"{track}:{raw_spk}"
        state = self._track_state(track)
        state.seg_id = f"{track}_mock_{self._seg_counter}"
        state.phrase = self.phrases[idx % len(self.phrases)]
        state.speaker_id = speaker_id
        state.chunks_in_seg = 1
        state.t_start = t_start
        state.t_end = t_end
        return state

    @staticmethod
    def _delta_preview(phrase: str, step: int, total_steps: int) -> str:
        ratio = min(0.85, max(0.25, step / total_steps))
        cut = max(1, int(len(phrase) * ratio))
        return phrase[:cut].rstrip()

    async def on_event(self, ctx: SessionContext, event: Event) -> None:
        track = str(event.payload.get("track", ""))
        if not track:
            return

        if event.type == EventType.AUDIO_EOS:
            state = self._tracks.get(track)
            if state is not None and state.seg_id is not None:
                await self._emit_final(ctx, track, state)
            return

        t_start = float(event.payload.get("t_start", 0.0))
        t_end = float(event.payload.get("t_end", t_start))
        state = self._track_state(track)

        if state.seg_id is None:
            state = self._start_segment(track, t_start, t_end)
        else:
            state.chunks_in_seg += 1
            state.t_end = t_end

        if state.chunks_in_seg >= self.chunks_per_utterance:
            await self._emit_final(ctx, track, state)
        elif self.emit_deltas:
            preview = self._delta_preview(
                state.phrase,
                state.chunks_in_seg,
                self.chunks_per_utterance,
            )
            await ctx.emit(
                EventType.TRANSCRIPT_DELTA,
                source=self.id,
                payload={
                    "seg_id": state.seg_id,
                    "track": track,
                    "speaker_id": state.speaker_id,
                    "text": preview,
                    "t_start": state.t_start,
                    "t_end": state.t_end,
                },
            )

    async def flush(self, ctx: SessionContext) -> None:
        """Finalize any in-progress mock utterances at source EOF."""
        for track, state in list(self._tracks.items()):
            if state.seg_id is not None:
                await self._emit_final(ctx, track, state)

    async def _emit_final(
        self,
        ctx: SessionContext,
        track: str,
        state: _MockTrackState,
    ) -> None:
        seg_id = state.seg_id
        phrase = state.phrase
        speaker_id = state.speaker_id
        t_start = state.t_start
        t_end = state.t_end
        state.seg_id = None
        state.chunks_in_seg = 0
        await ctx.emit(
            EventType.TRANSCRIPT_FINAL,
            source=self.id,
            payload={
                "seg_id": seg_id,
                "track": track,
                "speaker_id": speaker_id,
                "text": phrase,
                "t_start": t_start,
                "t_end": t_end,
            },
        )
