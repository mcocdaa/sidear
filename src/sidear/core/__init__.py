"""Sidear core package public exports."""

from sidear.core.audio_buffer import (
    BYTES_PER_SECOND,
    CHANNELS,
    SAMPLE_RATE,
    SAMPLE_WIDTH,
    AudioRingBuffer,
    pcm16_to_wav_bytes,
)
from sidear.core.base import Processor, SidearRuntime, Sink, Source
from sidear.core.bus import EventBus, GateRunner, Subscription
from sidear.core.media_store import MediaMeta, MediaStore, MediaStreamWriter
from sidear.core.models import (
    AudioRef,
    Card,
    Event,
    EventType,
    GatePolicy,
    MediaOut,
    SpeakerProfile,
    TrackRole,
    TranscriptSegment,
    UserInput,
)
from sidear.core.session import (
    SPEAKER_PALETTE,
    SessionContext,
    SessionManager,
    SpeakerRegistry,
    coerce_session_manager,
)

__all__ = [
    "AudioRef",
    "AudioRingBuffer",
    "BYTES_PER_SECOND",
    "CHANNELS",
    "Card",
    "Event",
    "EventBus",
    "EventType",
    "GatePolicy",
    "GateRunner",
    "MediaMeta",
    "MediaOut",
    "MediaStore",
    "MediaStreamWriter",
    "Processor",
    "SAMPLE_RATE",
    "SAMPLE_WIDTH",
    "SPEAKER_PALETTE",
    "SessionContext",
    "SessionManager",
    "SidearRuntime",
    "Sink",
    "Source",
    "SpeakerProfile",
    "SpeakerRegistry",
    "Subscription",
    "TrackRole",
    "TranscriptSegment",
    "UserInput",
    "coerce_session_manager",
    "pcm16_to_wav_bytes",
]
