"""Sidear core package public exports."""

from sidear.core.audio_buffer import (
    BYTES_PER_SECOND,
    CHANNELS,
    SAMPLE_RATE,
    SAMPLE_WIDTH,
    AudioRingBuffer,
)
from sidear.core.base import EmitAudio, Processor, SidearRuntime, Sink, Source
from sidear.core.bus import EventBus, GateRunner, Subscription
from sidear.core.models import (
    AudioRef,
    Card,
    Event,
    EventType,
    GatePolicy,
    SpeakerProfile,
    TranscriptSegment,
)
from sidear.core.session import SessionContext, SessionManager, SpeakerRegistry

__all__ = [
    "AudioRef",
    "AudioRingBuffer",
    "BYTES_PER_SECOND",
    "CHANNELS",
    "Card",
    "EmitAudio",
    "Event",
    "EventBus",
    "EventType",
    "GatePolicy",
    "GateRunner",
    "Processor",
    "SAMPLE_RATE",
    "SAMPLE_WIDTH",
    "SessionContext",
    "SessionManager",
    "SidearRuntime",
    "Sink",
    "Source",
    "SpeakerProfile",
    "SpeakerRegistry",
    "Subscription",
    "TranscriptSegment",
]
