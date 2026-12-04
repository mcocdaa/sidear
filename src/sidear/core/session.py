"""SessionContext, SpeakerRegistry, and SessionManager for Sidear."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Literal
from uuid import uuid4

from sidear.core.audio_buffer import AudioRingBuffer
from sidear.core.bus import EventBus
from sidear.core.models import (
    Card,
    Event,
    EventType,
    SpeakerProfile,
    TranscriptSegment,
)

SPEAKER_PALETTE: tuple[str, ...] = (
    "#3b82f6",  # blue
    "#10b981",  # emerald
    "#f59e0b",  # amber
    "#ec4899",  # pink
    "#8b5cf6",  # violet
    "#06b6d4",  # cyan
    "#ef4444",  # red
    "#84cc16",  # lime
)


def _deep_merge(base: dict[str, Any], patch: dict[str, Any]) -> dict[str, Any]:
    merged = dict(base)
    for key, value in patch.items():
        if isinstance(merged.get(key), dict) and isinstance(value, dict):
            merged[key] = _deep_merge(merged[key], value)
        else:
            merged[key] = value
    return merged


class SpeakerRegistry:
    """Tracks track-prefixed speakers, mutable labels, and retroactive merge aliases."""

    def __init__(self) -> None:
        self._profiles: dict[str, SpeakerProfile] = {}

    @staticmethod
    def qualify(track: str | None, speaker_id: str) -> str:
        """Prefix bare speaker IDs with their audio track (e.g. 'mic:spk_1')."""
        if not track or ":" in speaker_id:
            return speaker_id
        return f"{track}:{speaker_id}"

    def resolve(self, speaker_id: str) -> str:
        """Follow ``merged_into`` chain to the canonical active speaker_id."""
        cur = speaker_id
        visited: set[str] = set()
        while cur in self._profiles:
            nxt = self._profiles[cur].merged_into
            if not nxt or nxt in visited:
                break
            visited.add(cur)
            cur = nxt
        return cur

    def _create_raw(self, speaker_id: str, *, name: str | None = None) -> SpeakerProfile:
        profile = self._profiles.get(speaker_id)
        if profile is None:
            color = SPEAKER_PALETTE[len(self._profiles) % len(SPEAKER_PALETTE)]
            profile = SpeakerProfile(
                speaker_id=speaker_id,
                name=name or speaker_id,
                color=color,
            )
            self._profiles[speaker_id] = profile
        return profile

    def ensure(
        self,
        speaker_id: str,
        *,
        track: str | None = None,
        name: str | None = None,
    ) -> SpeakerProfile:
        """Ensure a (possibly track-qualified) speaker exists and return its canonical profile."""
        qid = self.qualify(track, speaker_id)
        self._create_raw(qid, name=name)
        canonical_id = self.resolve(qid)
        return self._create_raw(canonical_id)

    def get(self, speaker_id: str, *, resolve_alias: bool = True) -> SpeakerProfile | None:
        key = self.resolve(speaker_id) if resolve_alias else speaker_id
        return self._profiles.get(key)

    def update(
        self,
        speaker_id: str,
        *,
        name: str | None = None,
        role: str | None = None,
        color: str | None = None,
        merge_into: str | None = None,
    ) -> SpeakerProfile:
        """Apply mutable profile changes and/or merge ``speaker_id`` into ``merge_into``."""
        src = self._create_raw(speaker_id)
        target = src

        if merge_into:
            dst_id = self.resolve(merge_into)
            dst = self._create_raw(dst_id)
            if dst_id != src.speaker_id:
                src.merged_into = dst_id
                # Path-compress any aliases that previously pointed at src.
                for prof in self._profiles.values():
                    if prof.merged_into == src.speaker_id:
                        prof.merged_into = dst_id
                target = dst
        else:
            canonical_id = self.resolve(src.speaker_id)
            target = self._create_raw(canonical_id)

        if name is not None:
            target.name = name
        if role is not None:
            target.role = role
        if color is not None:
            target.color = color
        return target

    def all_profiles(self) -> dict[str, SpeakerProfile]:
        return {sid: prof.model_copy() for sid, prof in self._profiles.items()}


class SessionContext:
    """Single-session state root: AudioRingBuffer, EventBus, speakers, segments, states, cards."""

    def __init__(
        self,
        session_id: str = "default",
        *,
        audio_max_seconds: float = 300.0,
        record_dir: Path | None = None,
        max_cards: int = 200,
    ) -> None:
        self.session_id = session_id
        self.audio = AudioRingBuffer(max_seconds=audio_max_seconds, record_dir=record_dir)
        self.bus = EventBus(on_publish=self._apply_event)
        self.speakers = SpeakerRegistry()
        self._segments: dict[str, TranscriptSegment] = {}
        self.states: dict[str, Any] = {}
        self.cards: list[Card] = []
        self.context_docs: dict[str, str] = {}
        self._max_cards = max_cards

    @property
    def segments(self) -> list[TranscriptSegment]:
        return list(self._segments.values())

    def get_segments(
        self,
        *,
        final_only: bool = False,
        limit: int | None = None,
        speaker_id: str | None = None,
    ) -> list[TranscriptSegment]:
        """Query transcript segments with optional final-only, speaker (alias-aware), and limit."""
        target_spk = self.speakers.resolve(speaker_id) if speaker_id is not None else None
        result = [
            seg
            for seg in self._segments.values()
            if (not final_only or seg.is_final)
            and (target_spk is None or self.speakers.resolve(seg.speaker_id) == target_spk)
        ]
        if limit is not None and limit >= 0:
            return result[-limit:] if limit > 0 else []
        return result

    def _apply_event(self, event: Event) -> None:
        """Synchronously project published events into SessionContext state before dispatch."""
        payload = event.payload

        if event.type in (EventType.TRANSCRIPT_DELTA, EventType.TRANSCRIPT_FINAL):
            track = str(payload.get("track", ""))
            raw_spk = str(payload.get("speaker_id", "spk_1"))
            canonical = self.speakers.ensure(raw_spk, track=track).speaker_id
            payload["speaker_id"] = canonical

            seg_id = str(payload.get("seg_id") or f"seg_{event.seq}")
            payload["seg_id"] = seg_id
            existing = self._segments.get(seg_id)
            seg = TranscriptSegment(
                seg_id=seg_id,
                track=track,
                speaker_id=canonical,
                text=str(payload.get("text", "")),
                t_start=float(payload.get("t_start", existing.t_start if existing else 0.0)),
                t_end=float(payload.get("t_end", existing.t_end if existing else 0.0)),
                is_final=(event.type == EventType.TRANSCRIPT_FINAL),
            )
            self._segments[seg_id] = seg

        elif event.type == EventType.SPEAKER_UPDATED:
            speaker_id = str(payload["speaker_id"])
            merge_into = payload.get("merge_into")
            self.speakers.update(
                speaker_id,
                name=payload.get("name"),
                role=payload.get("role"),
                color=payload.get("color"),
                merge_into=merge_into,
            )
            if merge_into:
                for seg in self._segments.values():
                    resolved = self.speakers.resolve(seg.speaker_id)
                    if resolved != seg.speaker_id:
                        seg.speaker_id = resolved

        elif event.type == EventType.STATE_PATCH:
            namespace = str(payload["namespace"])
            op = str(payload.get("op", "replace"))
            data = payload.get("data")
            if op == "merge" and isinstance(self.states.get(namespace), dict) and isinstance(
                data, dict
            ):
                self.states[namespace] = _deep_merge(self.states[namespace], data)
            else:
                self.states[namespace] = data

        elif event.type == EventType.CARD_EMIT:
            card_id = str(payload.get("card_id") or uuid4().hex[:12])
            payload["card_id"] = card_id
            card = Card(
                card_id=card_id,
                plugin=str(payload.get("plugin", event.source)),
                kind=str(payload.get("kind", "info")),
                title=str(payload.get("title", "")),
                body=str(payload.get("body", "")),
                ts=event.ts,
                ttl_sec=payload.get("ttl_sec"),
            )
            self.cards.append(card)
            if len(self.cards) > self._max_cards:
                del self.cards[: len(self.cards) - self._max_cards]

    async def emit(
        self,
        event_type: EventType | str,
        source: str,
        payload: dict[str, Any],
    ) -> Event:
        """Create and publish an event on this session's EventBus."""
        event = Event(
            session_id=self.session_id,
            type=EventType(event_type),
            source=source,
            payload=dict(payload),
        )
        return self.bus.publish(event)

    async def push_audio(self, track: str, pcm: bytes, *, source: str = "source") -> Event:
        """Append PCM16LE audio into AudioRingBuffer and emit an ``audio.chunk`` event."""
        audio_ref, t_start, t_end = self.audio.append(track, pcm)
        return await self.emit(
            EventType.AUDIO_CHUNK,
            source=source,
            payload={
                "track": track,
                "t_start": t_start,
                "t_end": t_end,
                "audio_ref": audio_ref,
            },
        )

    async def update_speaker(
        self,
        speaker_id: str,
        *,
        name: str | None = None,
        role: str | None = None,
        color: str | None = None,
        merge_into: str | None = None,
        source: str = "user",
    ) -> Event:
        """Update a speaker's metadata and/or merge into another speaker via ``speaker.updated``."""
        payload: dict[str, Any] = {"speaker_id": speaker_id}
        if name is not None:
            payload["name"] = name
        if role is not None:
            payload["role"] = role
        if color is not None:
            payload["color"] = color
        if merge_into is not None:
            payload["merge_into"] = merge_into
        return await self.emit(EventType.SPEAKER_UPDATED, source=source, payload=payload)

    async def rename_speaker(
        self,
        speaker_id: str,
        name: str,
        *,
        role: str | None = None,
        color: str | None = None,
        source: str = "user",
    ) -> Event:
        return await self.update_speaker(
            speaker_id, name=name, role=role, color=color, source=source
        )

    async def merge_speakers(
        self,
        src_id: str,
        dst_id: str,
        *,
        name: str | None = None,
        source: str = "user",
    ) -> Event:
        return await self.update_speaker(src_id, merge_into=dst_id, name=name, source=source)

    async def patch_state(
        self,
        namespace: str,
        data: Any,
        *,
        op: Literal["replace", "merge"] = "replace",
        source: str = "plugin",
    ) -> Event:
        return await self.emit(
            EventType.STATE_PATCH,
            source=source,
            payload={"namespace": namespace, "op": op, "data": data},
        )

    async def emit_card(
        self,
        *,
        plugin: str,
        kind: str,
        title: str,
        body: str,
        ttl_sec: float | None = None,
        card_id: str | None = None,
        source: str | None = None,
    ) -> Event:
        payload: dict[str, Any] = {
            "card_id": card_id or uuid4().hex[:12],
            "plugin": plugin,
            "kind": kind,
            "title": title,
            "body": body,
        }
        if ttl_sec is not None:
            payload["ttl_sec"] = ttl_sec
        return await self.emit(EventType.CARD_EMIT, source=source or plugin, payload=payload)

    def snapshot(self) -> dict[str, Any]:
        """Return the frozen wire-contract session snapshot."""
        return {
            "session_id": self.session_id,
            "last_seq": self.bus.last_seq,
            "speakers": {
                sid: prof.model_dump()
                for sid, prof in self.speakers.all_profiles().items()
            },
            "segments": [seg.model_dump() for seg in self._segments.values()],
            "states": dict(self.states),
            "cards": [card.model_dump() for card in self.cards],
            "events_count": self.bus.events_count,
        }

    async def close(self) -> None:
        await self.bus.stop()
        self.audio.close()


class SessionManager:
    """Registry of active SessionContext instances keyed by session_id."""

    def __init__(self, *, record_dir: Path | None = None) -> None:
        self._sessions: dict[str, SessionContext] = {}
        self._record_dir = record_dir

    def register(self, ctx: SessionContext) -> SessionContext:
        self._sessions[ctx.session_id] = ctx
        return ctx

    def get(self, session_id: str) -> SessionContext | None:
        return self._sessions.get(session_id)

    def get_or_create(self, session_id: str = "default") -> SessionContext:
        ctx = self._sessions.get(session_id)
        if ctx is None:
            session_record_dir = (
                self._record_dir / session_id if self._record_dir is not None else None
            )
            ctx = SessionContext(session_id=session_id, record_dir=session_record_dir)
            self._sessions[session_id] = ctx
        return ctx

    def list_ids(self) -> list[str]:
        return list(self._sessions)

    async def close_all(self) -> None:
        for ctx in list(self._sessions.values()):
            await ctx.close()
        self._sessions.clear()
