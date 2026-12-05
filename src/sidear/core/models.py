"""Core event envelope, domain models, and gating policy for Sidear."""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Literal
from uuid import uuid4

from pydantic import BaseModel, Field


class EventType(StrEnum):
    """Canonical Sidear event types (single-path core contract)."""

    AUDIO_CHUNK = "audio.chunk"
    AUDIO_EOS = "audio.eos"
    TRANSCRIPT_DELTA = "transcript.delta"
    TRANSCRIPT_FINAL = "transcript.final"
    SPEAKER_UPDATED = "speaker.updated"
    STATE_PATCH = "state.patch"
    CARD_EMIT = "card.emit"
    MEDIA_OUT = "media.out"
    USER_INPUT = "user.input"


class TrackRole(StrEnum):
    """Audio track semantic and privacy role."""

    AMBIENT = "ambient"
    QUERY = "query"


class Event(BaseModel):
    """Immutable-order event envelope flowing through the EventBus."""

    seq: int = 0
    ts: float = Field(default_factory=time.time)
    session_id: str = "default"
    type: EventType
    source: str
    payload: dict[str, Any] = Field(default_factory=dict)


class AudioRef(BaseModel):
    """Pointer to a PCM byte slice inside AudioRingBuffer: '{track}:{start_byte}:{end_byte}'."""

    track: str
    start_byte: int = Field(ge=0)
    end_byte: int = Field(ge=0)

    def format(self) -> str:
        return f"{self.track}:{self.start_byte}:{self.end_byte}"

    def __str__(self) -> str:
        return self.format()

    @classmethod
    def parse(cls, raw: str | AudioRef) -> AudioRef:
        if isinstance(raw, AudioRef):
            return raw
        parts = raw.rsplit(":", 2)
        if len(parts) != 3 or not parts[0]:
            raise ValueError(f"Invalid audio_ref format: {raw!r}")
        track, start_s, end_s = parts
        start_byte = int(start_s)
        end_byte = int(end_s)
        if start_byte < 0 or end_byte < start_byte:
            raise ValueError(f"Invalid audio_ref byte range: {raw!r}")
        return cls(track=track, start_byte=start_byte, end_byte=end_byte)


class SpeakerProfile(BaseModel):
    """Mutable speaker identity with track-prefixed ID and optional merge alias."""

    speaker_id: str
    name: str
    role: str | None = None
    color: str
    merged_into: str | None = None


class TranscriptSegment(BaseModel):
    """Single rolling or finalized transcript segment."""

    seg_id: str
    track: str
    speaker_id: str
    text: str
    t_start: float = 0.0
    t_end: float = 0.0
    is_final: bool = False
    seq: int = 0
    t_session: float | None = None


class Card(BaseModel):
    """Transient insight/hint card emitted by a Processor or API caller."""

    card_id: str = Field(default_factory=lambda: uuid4().hex[:12])
    plugin: str
    kind: str
    title: str
    body: str
    reply_to: str | None = None
    ts: float = Field(default_factory=time.time)
    ttl_sec: float | None = Field(default=None, allow_inf_nan=False)


class UserInput(BaseModel):
    """Interactive operator text prompt or voice query submitted to the session."""

    input_id: str = Field(default_factory=lambda: uuid4().hex[:12])
    text: str
    modality: Literal["text", "voice"] = "text"
    target: str | None = None
    reply_to: str | None = None
    audio_ref: str | None = None
    ts: float = Field(default_factory=time.time)


class MediaOut(BaseModel):
    """Preemptible utterance-level media output control & metadata envelope."""

    media_id: str = Field(default_factory=lambda: uuid4().hex[:12])
    action: Literal["play", "stop"] = "play"
    channel: str = "default"
    priority: int = 0
    replace_key: str | None = None
    interrupt: bool = False
    mime: str | None = None
    sample_rate: int | None = Field(default=None, gt=0)
    text: str | None = None
    reply_to: str | None = None
    ttl_sec: float | None = Field(default=None, allow_inf_nan=False)
    ts: float = Field(default_factory=time.time)


@dataclass(frozen=True, slots=True)
class GatePolicy:
    """Unified Processor execution gate: filtering, cooldown, and single-flight coalescing."""

    cooldown_ms: int = 0
    single_flight: bool = False
    min_chars: int = 0
    predicate: Callable[[Event], bool] | None = None
