"""Per-track counters and optional local incident recording for a live session."""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any

from sidear.core.audio_buffer import pcm16_rms
from sidear.core.base import SidearRuntime, Sink
from sidear.core.models import Event, EventType, TrackRole
from sidear.core.session import SessionContext
from sidear.diagnostics import TRACKS, AudioPosition, IncidentRecorder
from sidear.health import watch_asr_health
from sidear.incident_store import IncidentStore


@dataclass
class TrackStats:
    finals: int = 0
    unresolved: int = 0
    short_finals: int = 0
    short_unresolved: int = 0
    possible_echoes: int = 0
    failures: int = 0
    stalls: int = 0
    stalled: bool = False
    last_delta: float | None = None
    preview: tuple[str, str] | None = None
    last_final: float | None = None
    speakers: set[str] = field(default_factory=set)
    new_voices: deque[float] = field(default_factory=lambda: deque(maxlen=4))
    voice_since: float | None = None
    last_voice: float | None = None
    recent: deque[tuple[float, str]] = field(default_factory=lambda: deque(maxlen=32))

    def count_speaker(self, speaker: str, duration: float) -> None:
        unknown = speaker.endswith((":spk_unknown", ":spk_overlap"))
        if unknown:
            self.unresolved += 1
        else:
            self.speakers.add(speaker)
        if 0 < duration <= 2:
            self.short_finals += 1
            self.short_unresolved += int(unknown)

    def match_echo(self, other: TrackStats | None, onset: float, raw: str) -> bool:
        text = "".join(c for c in raw.casefold() if c.isalnum())
        if len(text) < 6:
            return False
        # Match each sentence at most once, regardless of which track finalized first.
        if other:
            for ts, old in other.recent:
                if text == old and abs(onset - ts) <= 3:
                    other.recent.remove((ts, old))
                    self.possible_echoes += 1
                    other.possible_echoes += 1
                    return True
        self.recent.append((onset, text))
        return False


class SessionQuality(Sink):
    id = "quality"
    subscribes = (
        EventType.AUDIO_CHUNK,
        EventType.TRANSCRIPT_DELTA,
        EventType.TRANSCRIPT_FINAL,
        EventType.SPEAKER_UPDATED,
        EventType.CARD_EMIT,
    )

    @classmethod
    def find(cls, runtime: SidearRuntime) -> SessionQuality | None:
        return next((s for s in runtime.sinks if isinstance(s, cls)), None)

    @classmethod
    def attach(cls, runtime: SidearRuntime, store: IncidentStore | None = None) -> None:
        monitor = cls.find(runtime)
        if monitor is None:
            runtime.add_sink(cls(runtime, store))
        elif monitor.diagnostics_enabled != (store is not None):
            raise ValueError("Quality monitor conflicts with session recording consent")

    def __init__(self, runtime: SidearRuntime, store: IncidentStore | None = None):
        self.runtime: SidearRuntime | None = runtime
        self.recorder = IncidentRecorder(store, self._metrics) if store is not None else None
        self.tracks: dict[str, TrackStats] = {}
        self.last_audio: dict[str, float] = {}
        self._final_backlog: dict[str, tuple[float, int] | None] = {}
        self.watcher: asyncio.Task[None] | None = None

    async def start(self, ctx: SessionContext) -> None:
        assert self.runtime is not None
        self.watcher = asyncio.create_task(
            watch_asr_health(ctx, self.runtime), name="sidear-asr-health"
        )

    def _backlog(self, track: str) -> tuple[float, int] | None:
        if not self.runtime:
            return self._final_backlog.get(track)
        reports = [
            read(track)
            for p in self.runtime.processors
            if callable(read := getattr(p, "asr_backlog", None))
        ]
        if not reports:
            return None
        return max(seconds for seconds, _ in reports), sum(n for _, n in reports)

    def _metrics(self) -> dict[str, Any]:
        now = time.time()

        def age(ts: float | None) -> float | None:
            return max(0.0, now - ts) if ts is not None else None

        result = {}
        for name, stats in self.tracks.items():
            backlog = self._backlog(name)
            result[name] = {
                "last_audio_age_sec": age(self.last_audio.get(name)),
                "last_delta_age_sec": age(stats.last_delta),
                "last_final_age_sec": age(stats.last_final),
                "queued_audio_sec": backlog[0] if backlog else None,
                "pending_finals": backlog[1] if backlog else None,
                "finals": stats.finals,
                "speakers": len(stats.speakers),
                "unresolved": stats.unresolved,
                "short_finals": stats.short_finals,
                "short_unresolved": stats.short_unresolved,
                "possible_echoes": stats.possible_echoes,
                "failures": stats.failures,
                "stalls": stats.stalls,
                "stalled": stats.stalled,
            }
        return result

    @property
    def diagnostics_enabled(self) -> bool:
        return self.recorder is not None

    def mark(self, ctx: SessionContext, seg_id: str | None) -> dict[str, Any]:
        if self.recorder is None:
            raise ValueError("Incident recording is off for this session")
        return self.recorder.mark(ctx, self.last_audio, seg_id=seg_id).public()

    def snapshot(self) -> dict[str, Any]:
        return {
            "diagnostics": self.diagnostics_enabled,
            "tracks": self._metrics(),
            "markers": [m.public() for m in self.recorder.markers] if self.recorder else [],
        }

    async def on_event(self, ctx: SessionContext, event: Event) -> None:
        payload = event.payload
        if event.type == EventType.SPEAKER_UPDATED:
            # Rebuild only on corrections. The session projection can already include
            # later finals that are still queued for this sink.
            for stats in self.tracks.values():
                stats.speakers.clear()
                stats.unresolved = stats.short_finals = stats.short_unresolved = 0
            for seg in ctx.get_segments(final_only=True):
                if seg.seq < event.seq and seg.track in self.tracks:
                    self.tracks[seg.track].count_speaker(seg.speaker_id, seg.t_end - seg.t_start)
            return
        track = payload.get("track")
        if track not in TRACKS or ctx.audio.track_role(track) != TrackRole.AMBIENT:
            return
        stats = self.tracks.setdefault(track, TrackStats())
        rec = self.recorder
        if event.type == EventType.CARD_EMIT:
            gap = payload.get("asr_gap")
            if not gap:
                return
            stats.failures += 1
            if rec:
                half = (gap["t_end"] - gap["t_start"]) / 2
                onset = gap["t_session"]
                position = AudioPosition(
                    track, gap["t_start"] + half, None if onset is None else onset + half
                )
                rec.automatic(ctx, self.last_audio, "asr_failure", position=position)
            return
        if event.type == EventType.AUDIO_CHUNK:
            self.last_audio[track] = event.ts
            try:
                pcm = ctx.audio.read_pcm(payload["audio_ref"])
            except (IndexError, KeyError):
                return
            if pcm16_rms(pcm) >= 350:
                if stats.last_voice is None or event.ts - stats.last_voice > 2:
                    stats.voice_since = event.ts
                stats.last_voice = event.ts
                if (
                    not stats.stalled
                    and stats.voice_since is not None
                    and event.ts - stats.voice_since >= 30
                ):
                    stats.stalls += 1
                    if rec:
                        position = AudioPosition(track, payload["t_end"], payload.get("t_session"))
                        rec.automatic(ctx, self.last_audio, "no_final", position=position)
                    stats.stalled = True
            return

        if event.type == EventType.TRANSCRIPT_DELTA:
            preview = (payload["seg_id"], payload["text"])
            if not preview[1].strip() or stats.preview == preview:
                return
            stats.preview = preview
            stats.last_delta = event.ts
            stats.stalled = False
            stats.last_voice = stats.voice_since = None
            return

        stats.last_final = event.ts
        stats.preview = None
        stats.stalled = False
        stats.last_voice = stats.voice_since = None
        stats.finals += 1
        count = len(stats.speakers)
        speaker = ctx.speakers.resolve(payload["speaker_id"])
        stats.count_speaker(speaker, payload.get("t_end", 0) - payload.get("t_start", 0))
        if len(stats.speakers) > count:
            stats.new_voices.append(event.ts)
            if rec and len(stats.new_voices) == 4 and event.ts - stats.new_voices[0] <= 60:
                rec.automatic(ctx, self.last_audio, "speaker_burst", payload["seg_id"])
        other = self.tracks.get("mic" if track == "sys" else "sys")
        if stats.match_echo(other, payload["t_session"], payload["text"]) and rec:
            rec.automatic(ctx, self.last_audio, "possible_echo", payload["seg_id"])

    async def stop(self, ctx: SessionContext) -> None:
        if self.watcher:
            self.watcher.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self.watcher
        self._final_backlog = {name: self._backlog(name) for name in self.tracks}
        for stats in self.tracks.values():
            stats.preview = None
            stats.recent.clear()
        self.runtime = None
        if self.recorder:
            await self.recorder.close()
