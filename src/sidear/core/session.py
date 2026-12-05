"""SessionContext, SpeakerRegistry, and SessionManager for Sidear."""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any, Literal
from uuid import uuid4

from sidear.core.audio_buffer import AudioRingBuffer, _safe_filename
from sidear.core.bus import EventBus
from sidear.core.models import Card, Event, EventType, SpeakerProfile, TranscriptSegment

SPEAKER_PALETTE: tuple[str, ...] = (
    "#3b82f6",  # blue
    "#10b981",  # emerald
    "#f59e0b",  # amber
    "#ec4899",  # pink
    "#8b5cf6",  # violet
    "#06b6d4",  # cyan
    "#f97316",  # orange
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
        return speaker_id if (not track or ":" in speaker_id) else f"{track}:{speaker_id}"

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
            profile = SpeakerProfile(speaker_id=speaker_id, name=name or speaker_id, color=color)
            self._profiles[speaker_id] = profile
        return profile

    def ensure(
        self, speaker_id: str, *, track: str | None = None, name: str | None = None
    ) -> SpeakerProfile:
        """Ensure a (possibly track-qualified) speaker exists and return its canonical profile."""
        qid = self.qualify(track, speaker_id)
        self._create_raw(qid, name=name)
        return self._create_raw(self.resolve(qid))

    def get(self, speaker_id: str, *, resolve_alias: bool = True) -> SpeakerProfile | None:
        return self._profiles.get(self.resolve(speaker_id) if resolve_alias else speaker_id)

    def update(
        self,
        speaker_id: str,
        *,
        name: str | None = None,
        role: str | None = None,
        color: str | None = None,
        merge_into: str | None = None,
    ) -> SpeakerProfile:
        """Update mutable speaker fields and/or merge or unmerge ``speaker_id``.

        ``role=""`` clears role to ``None``; ``merge_into=""`` unmerges; ``None`` leaves unchanged.
        """
        src = self._create_raw(speaker_id)
        if merge_into is not None:
            cleaned = merge_into.strip()
            if not cleaned:
                src.merged_into = None
                target = src
            else:
                dst_id = self.resolve(cleaned)
                target = self._create_raw(dst_id)
                if dst_id != src.speaker_id:
                    src.merged_into = dst_id
                    for prof in self._profiles.values():
                        if prof.merged_into == src.speaker_id:
                            prof.merged_into = dst_id
        else:
            target = self._create_raw(self.resolve(src.speaker_id))

        if name is not None:
            cleaned_name = name.strip()
            if cleaned_name:
                target.name = cleaned_name
        if role is not None:
            target.role = role.strip() or None
        if color is not None:
            cleaned_color = color.strip()
            if cleaned_color:
                target.color = cleaned_color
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
        max_cards: int = 100,
    ) -> None:
        sid = session_id.strip()
        if not sid:
            raise ValueError("session_id must be non-empty")
        self.session_id = sid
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

    def _prune_expired_cards(self, *, now: float | None = None) -> None:
        if not self.cards:
            return
        ts_now = time.time() if now is None else now
        self.cards[:] = [c for c in self.cards if c.ttl_sec is None or (c.ts + c.ttl_sec) > ts_now]

    def get_cards(self, *, now: float | None = None) -> list[Card]:
        """Prune expired TTL cards and return active companion cards."""
        self._prune_expired_cards(now=now)
        return list(self.cards)

    def get_card(self, card_id: str, *, now: float | None = None) -> Card | None:
        """Prune expired TTL cards and look up an active card by ``card_id``."""
        self._prune_expired_cards(now=now)
        return next((c for c in reversed(self.cards) if c.card_id == card_id), None)

    def get_segments(
        self,
        *,
        final_only: bool = False,
        limit: int | None = None,
        speaker_id: str | None = None,
        resolve_speakers: bool = True,
    ) -> list[TranscriptSegment]:
        """Query transcript segments with optional final-only, alias-aware speaker, and limit."""
        if limit is not None and limit < 0:
            raise ValueError(f"limit must be >= 0, got {limit}")
        target_spk = self.speakers.resolve(speaker_id) if speaker_id is not None else None
        result: list[TranscriptSegment] = []
        for seg in self._segments.values():
            if final_only and not seg.is_final:
                continue
            resolved_spk = self.speakers.resolve(seg.speaker_id)
            if target_spk is not None and resolved_spk != target_spk:
                continue
            if resolve_speakers and resolved_spk != seg.speaker_id:
                result.append(seg.model_copy(update={"speaker_id": resolved_spk}))
            else:
                result.append(seg.model_copy())
        if limit is not None:
            return result[-limit:] if limit > 0 else []
        return result

    def _apply_event(self, event: Event) -> bool:
        """Synchronously validate and project published events into SessionContext state.

        Returns ``False`` to drop an event before committing ``seq``, logging, or dispatch.
        """
        payload = event.payload

        if event.type in (EventType.TRANSCRIPT_DELTA, EventType.TRANSCRIPT_FINAL):
            track = str(payload.get("track", ""))
            seg_id = str(payload.get("seg_id") or f"seg_{event.seq}")
            existing = self._segments.get(seg_id)
            if event.type == EventType.TRANSCRIPT_DELTA and existing and existing.is_final:
                return False

            raw_speaker_id = self.speakers.qualify(track, str(payload.get("speaker_id") or "spk_1"))
            segment = TranscriptSegment(
                seg_id=seg_id,
                track=track,
                speaker_id=raw_speaker_id,
                text=str(payload.get("text", "")),
                t_start=float(payload.get("t_start", existing.t_start if existing else 0.0)),
                t_end=float(payload.get("t_end", existing.t_end if existing else 0.0)),
                is_final=(event.type == EventType.TRANSCRIPT_FINAL),
            )
            self.speakers.ensure(raw_speaker_id)
            payload["speaker_id"] = raw_speaker_id
            payload["seg_id"] = seg_id
            self._segments[seg_id] = segment

        elif event.type == EventType.SPEAKER_UPDATED:
            speaker_id = str(payload["speaker_id"])
            if not speaker_id:
                raise ValueError("speaker_id must be non-empty")
            merge_into: str | None = None
            if "merge_into" in payload:
                raw_merge = payload["merge_into"]
                merge_into = "" if raw_merge is None else str(raw_merge).strip()
                payload["merge_into"] = merge_into
            role: str | None = None
            if "role" in payload:
                raw_role = payload["role"]
                role = "" if raw_role is None else str(raw_role).strip()
                payload["role"] = role
            self.speakers.update(
                speaker_id,
                name=payload.get("name"),
                role=role,
                color=payload.get("color"),
                merge_into=merge_into,
            )

        elif event.type == EventType.STATE_PATCH:
            namespace = str(payload["namespace"])
            if not namespace:
                raise ValueError("namespace must be non-empty")
            data = payload.get("data")
            if (
                str(payload.get("op", "replace")) == "merge"
                and isinstance(self.states.get(namespace), dict)
                and isinstance(data, dict)
            ):
                self.states[namespace] = _deep_merge(self.states[namespace], data)
            else:
                self.states[namespace] = data

        elif event.type == EventType.CARD_EMIT:
            card_id = str(payload.get("card_id") or "").strip() or uuid4().hex[:12]
            card = Card(
                card_id=card_id,
                plugin=str(payload.get("plugin", event.source)),
                kind=str(payload.get("kind", "info")),
                title=str(payload.get("title", "")),
                body=str(payload.get("body", "")),
                ts=event.ts,
                ttl_sec=payload.get("ttl_sec"),
            )
            payload["card_id"] = card_id
            self._prune_expired_cards(now=event.ts)
            self.cards[:] = [c for c in self.cards if c.card_id != card_id]
            if card.ttl_sec is None or card.ttl_sec > 0:
                self.cards.append(card)
                if len(self.cards) > self._max_cards:
                    del self.cards[: len(self.cards) - self._max_cards]

        return True

    async def emit(
        self, event_type: EventType | str, source: str, payload: dict[str, Any]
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
            payload={"track": track, "t_start": t_start, "t_end": t_end, "audio_ref": audio_ref},
        )

    async def end_track(self, track: str, *, source: str = "source") -> Event:
        """Emit ``audio.eos`` signaling track end-of-stream so ASR flushes trailing speech."""
        if not track:
            raise ValueError("track must be non-empty")
        return await self.emit(EventType.AUDIO_EOS, source=source, payload={"track": track})

    async def emit_transcript(
        self,
        *,
        text: str,
        track: str = "",
        speaker_id: str = "spk_1",
        seg_id: str | None = None,
        t_start: float | None = None,
        t_end: float | None = None,
        final: bool = True,
        source: str = "asr",
    ) -> Event:
        """Emit ``transcript.final`` or ``transcript.delta`` with track-qualified speaker_id."""
        payload: dict[str, Any] = {
            "track": track,
            "speaker_id": speaker_id,
            "text": text,
        }
        if seg_id is not None:
            payload["seg_id"] = seg_id
        if t_start is not None:
            payload["t_start"] = t_start
        if t_end is not None:
            payload["t_end"] = t_end
        event_type = EventType.TRANSCRIPT_FINAL if final else EventType.TRANSCRIPT_DELTA
        return await self.emit(event_type, source=source, payload=payload)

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
        """Update a speaker's metadata and/or merge/unmerge via ``speaker.updated``."""
        fields = {"name": name, "role": role, "color": color, "merge_into": merge_into}
        payload: dict[str, Any] = {"speaker_id": speaker_id}
        payload.update({k: v for k, v in fields.items() if v is not None})
        return await self.emit(EventType.SPEAKER_UPDATED, source=source, payload=payload)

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
            "card_id": (card_id or "").strip() or uuid4().hex[:12],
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
                sid: prof.model_dump() for sid, prof in self.speakers.all_profiles().items()
            },
            "segments": [seg.model_dump() for seg in self._segments.values()],
            "states": dict(self.states),
            "cards": [card.model_dump() for card in self.get_cards()],
        }

    async def close(self) -> None:
        await self.bus.stop()
        self.audio.close()


class SessionManager:
    """Registry of active SessionContext instances keyed by session_id."""

    def __init__(self, *, record_dir: Path | None = None) -> None:
        self._sessions: dict[str, SessionContext] = {}
        self._record_dir = Path(record_dir) if record_dir is not None else None

    def has(self, session_id: str) -> bool:
        return session_id in self._sessions

    def register(self, ctx: SessionContext) -> SessionContext:
        self._sessions[ctx.session_id] = ctx
        return ctx

    def get(self, session_id: str) -> SessionContext | None:
        return self._sessions.get(session_id)

    def create(
        self,
        session_id: str = "default",
        *,
        audio_max_seconds: float = 300.0,
        record_dir: Path | None = None,
        max_cards: int = 100,
    ) -> SessionContext:
        sid = session_id.strip()
        if not sid:
            raise ValueError("session_id must be non-empty")
        if sid in self._sessions:
            raise ValueError(f"Session already exists: {sid!r}")
        rec = record_dir
        if rec is None and self._record_dir is not None:
            base_dir = self._record_dir.resolve()
            candidate = (base_dir / _safe_filename(sid, default="session")).resolve()
            if candidate == base_dir or not candidate.is_relative_to(base_dir):
                raise ValueError(f"Invalid recording directory for session_id: {sid!r}")
            rec = candidate
        ctx = SessionContext(
            session_id=sid,
            audio_max_seconds=audio_max_seconds,
            record_dir=rec,
            max_cards=max_cards,
        )
        self._sessions[sid] = ctx
        return ctx

    def list_ids(self) -> list[str]:
        return list(self._sessions)

    async def close_all(self) -> None:
        for ctx in list(self._sessions.values()):
            await ctx.close()
        self._sessions.clear()


def coerce_session_manager(
    sessions: SessionManager | SessionContext | None,
    *,
    default_session_id: str | None = None,
) -> SessionManager:
    """Normalize a SessionManager, single SessionContext, or None into a SessionManager."""
    if isinstance(sessions, SessionManager):
        return sessions
    manager = SessionManager()
    if isinstance(sessions, SessionContext):
        manager.register(sessions)
    elif default_session_id is not None:
        manager.create(default_session_id)
    return manager
