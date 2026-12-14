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
    failures: int = 0
    stalled: bool = False
    last_final: float | None = None
    speakers: set[str] = field(default_factory=set)
    new_voices: deque[float] = field(default_factory=lambda: deque(maxlen=4))
    voice_since: float | None = None
    last_voice: float | None = None
    recent: deque[tuple[float, str]] = field(default_factory=lambda: deque(maxlen=12))


class SessionQuality(Sink):
    id = "quality"
    subscribes = (EventType.AUDIO_CHUNK, EventType.TRANSCRIPT_FINAL, EventType.CARD_EMIT)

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
        self.watcher: asyncio.Task[None] | None = None

    async def start(self, ctx: SessionContext) -> None:
        assert self.runtime is not None
        self.watcher = asyncio.create_task(
            watch_asr_health(ctx, self.runtime), name="sidear-asr-health"
        )

    def _metrics(self) -> dict[str, Any]:
        now = time.time()

        def age(ts: float | None) -> float | None:
            return max(0.0, now - ts) if ts is not None else None

        return {
            name: {
                "last_audio_age_sec": age(self.last_audio.get(name)),
                "last_final_age_sec": age(stats.last_final),
                "finals": stats.finals,
                "speakers": len(stats.speakers),
                "unresolved": stats.unresolved,
                "failures": stats.failures,
                "stalled": stats.stalled,
            }
            for name, stats in self.tracks.items()
        }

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
                if stats.voice_since is not None and event.ts - stats.voice_since >= 30:
                    if rec and not stats.stalled:
                        position = AudioPosition(track, payload["t_end"], payload.get("t_session"))
                        rec.automatic(ctx, self.last_audio, "no_final", position=position)
                    stats.stalled = True
            return

        stats.last_final = event.ts
        stats.stalled = False
        stats.last_voice = stats.voice_since = None
        stats.finals += 1
        speaker = payload["speaker_id"]
        if speaker.endswith((":spk_unknown", ":spk_overlap")):
            stats.unresolved += 1
        elif speaker not in stats.speakers:
            stats.speakers.add(speaker)
            stats.new_voices.append(event.ts)
            if rec and len(stats.new_voices) == 4 and event.ts - stats.new_voices[0] <= 60:
                rec.automatic(ctx, self.last_audio, "speaker_burst", payload["seg_id"])
        if rec:
            text = "".join(c for c in payload["text"].casefold() if c.isalnum())
            if len(text) >= 6:
                t = payload["t_session"]
                stats.recent.append((t, text))
                other = self.tracks.get("mic" if track == "sys" else "sys")
                if other and any(abs(t - ts) <= 3 and text == old for ts, old in other.recent):
                    rec.automatic(ctx, self.last_audio, "possible_echo", payload["seg_id"])

    async def stop(self, ctx: SessionContext) -> None:
        if self.watcher:
            self.watcher.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self.watcher
        self.runtime = None
        if self.recorder:
            await self.recorder.close()
