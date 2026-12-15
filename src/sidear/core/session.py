"""SessionContext, SpeakerRegistry, and SessionManager for Sidear."""

from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal
from uuid import uuid4

from sidear.core.audio_buffer import AudioRingBuffer, _safe_filename
from sidear.core.bus import EventBus
from sidear.core.media_store import MediaStore
from sidear.core.models import (
    Card,
    Event,
    EventType,
    MediaOut,
    SpeakerProfile,
    TrackRole,
    TranscriptSegment,
    UserInput,
)

if TYPE_CHECKING:
    from sidear.core.base import SidearRuntime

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
        max_inputs: int = 200,
        media_max_items: int = 64,
    ) -> None:
        sid = session_id.strip()
        if not sid:
            raise ValueError("session_id must be non-empty")
        if max_inputs < 1:
            raise ValueError(f"max_inputs must be >= 1, got {max_inputs}")
        self.session_id = sid
        self.ending = False
        self._end_signals: set[asyncio.Event] = set()
        self.finished = False
        self._created_at = time.time()
        self._last_elapsed = 0.0
        self.audio = AudioRingBuffer(max_seconds=audio_max_seconds, record_dir=record_dir)
        self.media = MediaStore(max_items=media_max_items)
        self.bus = EventBus(on_publish=self._apply_event)
        self.speakers = SpeakerRegistry()
        self._segments: dict[str, TranscriptSegment] = {}
        self.states: dict[str, Any] = {}
        self.cards: list[Card] = []
        self._inputs: list[UserInput] = []
        self.context_docs: dict[str, str] = {}
        self._max_cards = max_cards
        self._max_inputs = max_inputs

    @property
    def created_at(self) -> float:
        return self._created_at

    def _elapsed(self, now: float) -> float:
        # A host clock correction must not reverse successive arrival timestamps.
        # Explicit speech onset times may still arrive out of order.
        self._last_elapsed = max(self._last_elapsed, now - self._created_at)
        return self._last_elapsed

    def begin_finish(self) -> None:
        self.ending = True
        for signal in self._end_signals:
            signal.set()

    async def wait_ending(self) -> None:
        """Each ingest connection owns its signal, including across client reconnects."""
        if self.ending:
            return
        signal = asyncio.Event()
        self._end_signals.add(signal)
        try:
            await signal.wait()
        finally:
            self._end_signals.discard(signal)

    @property
    def segments(self) -> list[TranscriptSegment]:
        return list(self._segments.values())

    @property
    def inputs(self) -> list[UserInput]:
        return list(self._inputs)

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

    def get_inputs(self, limit: int | None = None) -> list[UserInput]:
        """Return recent user inputs (optional newest ``limit``)."""
        if limit is not None and limit < 0:
            raise ValueError(f"limit must be >= 0, got {limit}")
        items = self._inputs if limit is None else (self._inputs[-limit:] if limit > 0 else [])
        return [item.model_copy() for item in items]

    @staticmethod
    def _segment_sort_key(seg: TranscriptSegment) -> tuple[float, int]:
        t_val = seg.t_session if seg.t_session is not None else seg.t_start
        return (t_val, seg.seq)

    @staticmethod
    def _segment_end(seg: TranscriptSegment) -> float:
        onset = seg.t_session if seg.t_session is not None else seg.t_start
        return onset + max(0.0, seg.t_end - seg.t_start)

    def get_segments(
        self,
        *,
        final_only: bool = False,
        limit: int | None = None,
        speaker_id: str | None = None,
        resolve_speakers: bool = True,
        since_seq: int | None = None,
        query: str | None = None,
        recent_sec: int | None = None,
    ) -> list[TranscriptSegment]:
        """Query transcript segments sorted chronologically by ``(t_session, seq)``."""
        if limit is not None and limit < 0:
            raise ValueError(f"limit must be >= 0, got {limit}")
        if since_seq is not None and since_seq < 0:
            raise ValueError(f"since_seq must be >= 0, got {since_seq}")
        cutoff = None
        if recent_sec is not None:
            if recent_sec <= 0:
                raise ValueError("recent_sec must be positive")
            latest = max(map(self._segment_end, self._segments.values()), default=0.0)
            cutoff = max(self._last_elapsed, latest) - recent_sec
        target_spk = self.speakers.resolve(speaker_id) if speaker_id is not None else None
        needle = query.casefold() if query else ""
        result: list[TranscriptSegment] = []
        for seg in self._segments.values():
            if final_only and not seg.is_final:
                continue
            if since_seq is not None and seg.seq <= since_seq:
                continue
            if cutoff is not None and self._segment_end(seg) < cutoff:
                continue
            if needle and needle not in seg.text.casefold():
                continue
            resolved_spk = self.speakers.resolve(seg.speaker_id)
            if target_spk is not None and resolved_spk != target_spk:
                continue
            if resolve_speakers and resolved_spk != seg.speaker_id:
                result.append(seg.model_copy(update={"speaker_id": resolved_spk}))
            else:
                result.append(seg.model_copy())
        result.sort(key=self._segment_sort_key)
        if limit is not None:
            return result[-limit:] if limit > 0 else []
        return result

    def transcript_payload(
        self,
        *,
        final_only: bool = True,
        limit: int | None = 50,
        speaker_id: str | None = None,
        since_seq: int | None = None,
        query: str | None = None,
        recent_sec: int | None = None,
    ) -> dict[str, Any]:
        """Return speaker-enriched segments and a safe cursor for the next read."""
        paging = since_seq is not None and limit is not None and limit > 0
        segments = self.get_segments(
            final_only=final_only,
            limit=None if paging else limit,
            speaker_id=speaker_id,
            resolve_speakers=True,
            since_seq=since_seq,
            query=query,
            recent_sec=recent_sec,
        )
        cursor = self.bus.last_seq
        if paging and limit is not None and len(segments) > limit:
            # A delayed final on the other track can have an earlier speech onset.
            segments = sorted(segments, key=lambda seg: seg.seq)[:limit]
            cursor = segments[-1].seq
            segments.sort(key=self._segment_sort_key)
        enriched: list[dict[str, Any]] = []
        for seg in segments:
            row = seg.model_dump()
            profile = self.speakers.get(seg.speaker_id, resolve_alias=True)
            row["speaker_name"] = profile.name if profile is not None else seg.speaker_id
            row["speaker_role"] = profile.role if profile is not None else None
            enriched.append(row)
        return {
            "session_id": self.session_id,
            "last_seq": cursor,
            "count": len(enriched),
            "segments": enriched,
        }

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
            raw_t_session = payload.get("t_session")
            if raw_t_session is not None:
                t_session = float(raw_t_session)
            elif existing is not None and existing.t_session is not None:
                t_session = existing.t_session
            else:
                t_session = self._elapsed(event.ts)
            segment = TranscriptSegment(
                seg_id=seg_id,
                track=track,
                speaker_id=raw_speaker_id,
                text=str(payload.get("text", "")),
                t_start=float(payload.get("t_start", existing.t_start if existing else 0.0)),
                t_end=float(payload.get("t_end", existing.t_end if existing else 0.0)),
                is_final=(event.type == EventType.TRANSCRIPT_FINAL),
                seq=event.seq,
                t_session=t_session,
            )
            self.speakers.ensure(raw_speaker_id)
            payload["speaker_id"] = raw_speaker_id
            payload["seg_id"] = seg_id
            payload["t_session"] = t_session
            self._segments[seg_id] = segment

        elif event.type == EventType.SPEAKER_UPDATED:
            speaker_id = str(payload["speaker_id"]).strip()
            if not speaker_id:
                raise ValueError("speaker_id must be non-empty")
            raw_seg_id = payload.get("seg_id")
            if raw_seg_id is not None:
                seg_key = str(raw_seg_id).strip()
                existing_seg = self._segments.get(seg_key)
                if existing_seg is None:
                    raise KeyError(f"Segment not found: {seg_key!r}")
                qualified = self.speakers.qualify(existing_seg.track, speaker_id)
                profile = self.speakers.ensure(qualified)
                canonical = profile.speaker_id
                existing_seg.speaker_id = canonical
                payload["speaker_id"] = canonical
                payload["seg_id"] = seg_key
                speaker_id = canonical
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
            raw_ns = payload["namespace"]
            namespace = "" if raw_ns is None else str(raw_ns).strip()
            if not namespace:
                raise ValueError("namespace must be non-empty")
            payload["namespace"] = namespace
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
            raw_reply_to = payload.get("reply_to")
            reply_to = str(raw_reply_to).strip() or None if raw_reply_to is not None else None
            card = Card(
                card_id=card_id,
                plugin=str(payload.get("plugin", event.source)),
                kind=str(payload.get("kind", "info")),
                title=str(payload.get("title", "")),
                body=str(payload.get("body", "")),
                reply_to=reply_to,
                ts=event.ts,
                ttl_sec=payload.get("ttl_sec"),
            )
            payload["card_id"] = card_id
            if reply_to is not None:
                payload["reply_to"] = reply_to
            self._prune_expired_cards(now=event.ts)
            self.cards[:] = [c for c in self.cards if c.card_id != card_id]
            if card.ttl_sec is None or card.ttl_sec > 0:
                self.cards.append(card)
                if len(self.cards) > self._max_cards:
                    del self.cards[: len(self.cards) - self._max_cards]

        elif event.type == EventType.USER_INPUT:
            input_id = str(payload.get("input_id") or "").strip() or uuid4().hex[:12]
            raw_target = payload.get("target")
            raw_reply_to = payload.get("reply_to")
            raw_audio_ref = payload.get("audio_ref")
            user_input = UserInput(
                input_id=input_id,
                text=str(payload.get("text", "")),
                modality=payload.get("modality", "text"),
                target=str(raw_target).strip() or None if raw_target is not None else None,
                reply_to=str(raw_reply_to).strip() or None if raw_reply_to is not None else None,
                audio_ref=str(raw_audio_ref).strip() or None if raw_audio_ref is not None else None,
                ts=event.ts,
            )
            payload.update(user_input.model_dump())
            self._inputs.append(user_input)
            if len(self._inputs) > self._max_inputs:
                del self._inputs[: len(self._inputs) - self._max_inputs]

        elif event.type == EventType.MEDIA_OUT:
            action = payload.get("action", "play")
            raw_mid = str(payload.get("media_id") or "").strip()
            media_id = raw_mid or (uuid4().hex[:12] if action == "play" else "")
            raw_channel = payload.get("channel")
            channel = "default" if raw_channel is None else str(raw_channel).strip()
            media_out = MediaOut(
                media_id=media_id,
                action=action,
                channel=channel,
                priority=payload.get("priority", 0),
                replace_key=payload.get("replace_key"),
                interrupt=payload.get("interrupt", False),
                mime=payload.get("mime"),
                sample_rate=payload.get("sample_rate"),
                text=payload.get("text"),
                reply_to=payload.get("reply_to"),
                ttl_sec=payload.get("ttl_sec"),
                ts=event.ts,
            )
            payload.update(media_out.model_dump())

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

    async def push_audio(
        self,
        track: str,
        pcm: bytes,
        *,
        role: TrackRole | str = TrackRole.AMBIENT,
        sample_rate: int | None = None,
        source: str = "source",
    ) -> Event:
        """Append PCM16LE audio into AudioRingBuffer and emit an ``audio.chunk`` event."""
        if self.ending:
            raise RuntimeError("Session is ending")
        resolved_role = TrackRole(role)
        audio_ref, t_start, t_end = self.audio.append(
            track, pcm, role=resolved_role, sample_rate=sample_rate
        )
        now = time.time()
        event = Event(
            session_id=self.session_id,
            type=EventType.AUDIO_CHUNK,
            source=source,
            ts=now,
            payload={
                "track": track,
                "role": resolved_role.value,
                "t_start": t_start,
                "t_end": t_end,
                "t_session": self._elapsed(now),
                "audio_ref": audio_ref,
            },
        )
        return self.bus.publish(event)

    async def end_track(
        self,
        track: str,
        *,
        role: TrackRole | str | None = None,
        source: str = "source",
    ) -> Event:
        """Emit ``audio.eos`` signaling track end-of-stream so ASR flushes trailing speech."""
        if not track:
            raise ValueError("track must be non-empty")
        resolved_role = self.audio.track_role(track) if role is None else TrackRole(role)
        return await self.emit(
            EventType.AUDIO_EOS,
            source=source,
            payload={"track": track, "role": resolved_role.value},
        )

    async def emit_transcript(
        self,
        *,
        text: str,
        track: str = "",
        speaker_id: str = "spk_1",
        seg_id: str | None = None,
        t_start: float | None = None,
        t_end: float | None = None,
        t_session: float | None = None,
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
        if t_session is not None:
            payload["t_session"] = t_session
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

    async def reassign_segment_speaker(
        self,
        seg_id: str,
        speaker_id: str,
        *,
        source: str = "user",
    ) -> Event:
        """Reassign a single transcript segment to ``speaker_id`` via ``speaker.updated``."""
        cleaned_seg = seg_id.strip()
        cleaned_spk = speaker_id.strip()
        if not cleaned_seg:
            raise ValueError("seg_id must be non-empty")
        if not cleaned_spk:
            raise ValueError("speaker_id must be non-empty")
        return await self.emit(
            EventType.SPEAKER_UPDATED,
            source=source,
            payload={"seg_id": cleaned_seg, "speaker_id": cleaned_spk},
        )

    async def patch_state(
        self,
        namespace: str,
        data: Any,
        *,
        op: Literal["replace", "merge"] = "replace",
        source: str = "plugin",
    ) -> Event:
        ns = namespace.strip()
        if not ns:
            raise ValueError("namespace must be non-empty")
        return await self.emit(
            EventType.STATE_PATCH,
            source=source,
            payload={"namespace": ns, "op": op, "data": data},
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
        reply_to: str | None = None,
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
        if reply_to is not None:
            payload["reply_to"] = reply_to
        return await self.emit(EventType.CARD_EMIT, source=source or plugin, payload=payload)

    async def emit_user_input(
        self,
        *,
        text: str,
        modality: Literal["text", "voice"] = "text",
        target: str | None = None,
        reply_to: str | None = None,
        audio_ref: str | None = None,
        input_id: str | None = None,
        source: str = "user",
    ) -> Event:
        """Emit a ``user.input`` event and project it into ``SessionContext.inputs``."""
        payload: dict[str, Any] = {
            "input_id": (input_id or "").strip() or uuid4().hex[:12],
            "text": text,
            "modality": modality,
        }
        if target is not None:
            payload["target"] = target
        if reply_to is not None:
            payload["reply_to"] = reply_to
        if audio_ref is not None:
            payload["audio_ref"] = audio_ref
        return await self.emit(EventType.USER_INPUT, source=source, payload=payload)

    async def emit_media(
        self,
        *,
        media_id: str | None = None,
        action: Literal["play", "stop"] = "play",
        channel: str = "default",
        priority: int = 0,
        replace_key: str | None = None,
        interrupt: bool = False,
        mime: str | None = None,
        sample_rate: int | None = None,
        text: str | None = None,
        reply_to: str | None = None,
        ttl_sec: float | None = None,
        source: str = "media",
    ) -> Event:
        """Emit a ``media.out`` control/metadata event."""
        cleaned_id = (media_id or "").strip()
        resolved_id = cleaned_id or (uuid4().hex[:12] if action == "play" else "")
        resolved_mime = mime
        resolved_rate = sample_rate
        if action == "play" and resolved_id and (resolved_mime is None or resolved_rate is None):
            meta = self.media.get_meta(resolved_id)
            if meta is not None:
                if resolved_mime is None:
                    resolved_mime = meta.mime
                if resolved_rate is None:
                    resolved_rate = meta.sample_rate
        payload: dict[str, Any] = {
            "media_id": resolved_id,
            "action": action,
            "channel": channel,
            "priority": priority,
            "replace_key": replace_key,
            "interrupt": interrupt,
            "mime": resolved_mime,
            "sample_rate": resolved_rate,
            "text": text,
            "reply_to": reply_to,
            "ttl_sec": ttl_sec,
        }
        return await self.emit(EventType.MEDIA_OUT, source=source, payload=payload)

    async def stop_media(
        self,
        *,
        channel: str | None = "default",
        media_id: str | None = None,
        source: str = "user",
    ) -> Event:
        """Cancel matching ``MediaStore`` streams and emit ``media.out(action='stop')``."""
        cleaned_id = (media_id or "").strip()
        cleaned_channel = "" if channel is None else channel.strip()
        if cleaned_id:
            meta = self.media.get_meta(cleaned_id)
            self.media.cancel(cleaned_id)
            if meta is not None and cleaned_channel in ("", "default"):
                cleaned_channel = meta.channel
        elif cleaned_channel and cleaned_channel != "*":
            self.media.cancel_channel(cleaned_channel)
        else:
            self.media.cancel_channel(None)
            cleaned_channel = ""
        return await self.emit_media(
            media_id=cleaned_id,
            action="stop",
            channel=cleaned_channel,
            source=source,
        )

    def snapshot(self) -> dict[str, Any]:
        """Return the frozen wire-contract session snapshot."""
        return {
            "session_id": self.session_id,
            "last_seq": self.bus.last_seq,
            "speakers": {
                sid: prof.model_dump() for sid, prof in self.speakers.all_profiles().items()
            },
            "segments": [
                seg.model_dump()
                for seg in sorted(self._segments.values(), key=self._segment_sort_key)
            ],
            "states": dict(self.states),
            "cards": [card.model_dump() for card in self.get_cards()],
            "inputs": [item.model_dump() for item in self._inputs],
        }

    async def close(self) -> None:
        await self.bus.stop()
        self.media.close()
        self.audio.close()


class SessionManager:
    """Registry of active SessionContext instances (and optional SidearRuntimes)."""

    def __init__(self, *, record_dir: Path | None = None) -> None:
        self._sessions: dict[str, SessionContext] = {}
        self._runtimes: dict[str, SidearRuntime] = {}
        self._finishing: dict[str, asyncio.Task[None]] = {}
        self._record_dir = Path(record_dir) if record_dir is not None else None

    def has(self, session_id: str) -> bool:
        return session_id in self._sessions

    def register(self, ctx: SessionContext) -> SessionContext:
        existing = self._sessions.get(ctx.session_id)
        if existing is not None and existing is not ctx:
            raise ValueError(f"Session already exists: {ctx.session_id!r}")
        self._sessions[ctx.session_id] = ctx
        return ctx

    def get(self, session_id: str) -> SessionContext | None:
        return self._sessions.get(session_id)

    def attach_runtime(self, session_id: str, runtime: SidearRuntime) -> SidearRuntime:
        """Bind a ``SidearRuntime`` lifecycle to an existing registered session."""
        ctx = self._sessions.get(session_id)
        if ctx is None:
            raise ValueError(f"Session not found: {session_id!r}")
        if runtime.ctx is not ctx:
            raise ValueError(f"Runtime context does not match session {session_id!r}")
        existing = self._runtimes.get(session_id)
        if existing is not None and existing is not runtime:
            raise ValueError(f"Runtime already attached to session: {session_id!r}")
        self._runtimes[session_id] = runtime
        return runtime

    def get_runtime(self, session_id: str) -> SidearRuntime | None:
        """Return the ``SidearRuntime`` attached to ``session_id``, if any."""
        return self._runtimes.get(session_id)

    def create(
        self,
        session_id: str = "default",
        *,
        audio_max_seconds: float = 300.0,
        record_dir: Path | None = None,
        max_cards: int = 100,
        max_inputs: int = 200,
        media_max_items: int = 64,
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
            max_inputs=max_inputs,
            media_max_items=media_max_items,
        )
        self._sessions[sid] = ctx
        return ctx

    def list_ids(self) -> list[str]:
        return list(self._sessions)

    async def finish_session(self, session_id: str) -> bool:
        """Drain once, even if the initiating HTTP request disconnects. Keep the transcript."""
        ctx = self.get(session_id)
        if ctx is None:
            return False
        if ctx.finished:
            return True
        if session_id not in self._finishing:
            ctx.begin_finish()
            self._finishing[session_id] = asyncio.create_task(self._finish(ctx))
        await asyncio.shield(self._finishing[session_id])
        return True

    async def _finish(self, ctx: SessionContext) -> None:
        sid = ctx.session_id
        try:
            runtime = self.get_runtime(sid)
            if runtime is not None:
                await runtime.stop()
                self._runtimes.pop(sid, None)
            else:
                await ctx.close()
            ctx.finished = True
        finally:
            self._finishing.pop(sid, None)

    async def close_session(self, session_id: str) -> bool:
        """Stop the session and release its retained snapshot."""
        ctx = self.get(session_id)
        if not await self.finish_session(session_id) or self.get(session_id) is not ctx:
            return False
        self._sessions.pop(session_id, None)
        return True

    async def close_all(self) -> None:
        for sid in list(self._sessions):
            await self.close_session(sid)
        self._sessions.clear()
        self._runtimes.clear()
