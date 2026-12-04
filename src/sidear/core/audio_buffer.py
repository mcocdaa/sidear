"""Privacy-first per-track PCM16LE ring buffer with optional WAV persistence."""

from __future__ import annotations

import contextlib
import io
import re
import wave
from dataclasses import dataclass, field
from pathlib import Path

from sidear.core.models import AudioRef

SAMPLE_RATE = 16_000
CHANNELS = 1
SAMPLE_WIDTH = 2  # PCM16LE (16-bit signed little-endian)
BYTES_PER_SECOND = SAMPLE_RATE * CHANNELS * SAMPLE_WIDTH

_SAFE_TRACK_RE = re.compile(r"[^a-zA-Z0-9._-]+")


def _safe_filename(track: str) -> str:
    cleaned = _SAFE_TRACK_RE.sub("_", track).strip("._")
    return cleaned or "track"


@dataclass
class _TrackState:
    buf: bytearray = field(default_factory=bytearray)
    base_offset: int = 0
    total_bytes: int = 0
    wav_writer: wave.Wave_write | None = None
    record_path: Path | None = None


class AudioRingBuffer:
    """In-memory ring buffer for 16 kHz mono PCM16LE frames addressed by AudioRef.

    Privacy-first default: keeps audio strictly in memory and clears buffers on
    ``close()``. Pass ``record_dir`` to opt into persisting per-track raw WAV files.
    """

    def __init__(
        self,
        *,
        max_seconds: float = 300.0,
        record_dir: Path | None = None,
        sample_rate: int = SAMPLE_RATE,
    ) -> None:
        if max_seconds <= 0:
            raise ValueError("max_seconds must be positive")
        if sample_rate <= 0:
            raise ValueError("sample_rate must be positive")
        self.sample_rate = sample_rate
        self.bytes_per_second = sample_rate * CHANNELS * SAMPLE_WIDTH
        self.max_bytes = max(SAMPLE_WIDTH, int(max_seconds * self.bytes_per_second) & ~1)
        self.record_dir = Path(record_dir) if record_dir is not None else None
        self._tracks: dict[str, _TrackState] = {}
        self._exit_stack = contextlib.ExitStack()
        self._closed = False

    def append(self, track: str, pcm: bytes) -> tuple[str, float, float]:
        """Append PCM16LE mono frames to ``track`` and return ``(audio_ref, t_start, t_end)``."""
        if self._closed:
            raise RuntimeError("AudioRingBuffer is closed")
        if not track:
            raise ValueError("track must be non-empty")
        if len(pcm) % SAMPLE_WIDTH != 0:
            raise ValueError(f"PCM16LE chunk length must be even, got {len(pcm)} bytes")

        state = self._tracks.get(track)
        if state is None:
            state = _TrackState()
            self._tracks[track] = state

        start_byte = state.total_bytes
        end_byte = start_byte + len(pcm)
        t_start = start_byte / self.bytes_per_second
        t_end = end_byte / self.bytes_per_second

        if pcm:
            state.buf.extend(pcm)
            overflow = len(state.buf) - self.max_bytes
            if overflow > 0:
                # Keep sample alignment when evicting oldest bytes.
                overflow += overflow % SAMPLE_WIDTH
                del state.buf[:overflow]
                state.base_offset += overflow
            state.total_bytes = end_byte

            if self.record_dir is not None:
                self._write_record(track, state, pcm)

        ref = AudioRef(track=track, start_byte=start_byte, end_byte=end_byte).format()
        return ref, t_start, t_end

    def _write_record(self, track: str, state: _TrackState, pcm: bytes) -> None:
        assert self.record_dir is not None
        if state.wav_writer is None:
            self.record_dir.mkdir(parents=True, exist_ok=True)
            path = self.record_dir / f"{_safe_filename(track)}.wav"
            writer = self._exit_stack.enter_context(wave.open(str(path), "wb"))  # noqa: SIM115
            writer.setnchannels(CHANNELS)
            writer.setsampwidth(SAMPLE_WIDTH)
            writer.setframerate(self.sample_rate)
            state.wav_writer = writer
            state.record_path = path
        state.wav_writer.writeframes(pcm)

    def read_pcm(self, audio_ref: str | AudioRef) -> bytes:
        """Read raw PCM16LE bytes for ``audio_ref`` from memory."""
        ref = AudioRef.parse(audio_ref)
        state = self._tracks.get(ref.track)
        if state is None:
            raise KeyError(f"Unknown audio track: {ref.track!r}")
        if ref.start_byte < state.base_offset:
            raise IndexError(
                f"Audio range {ref} was evicted (oldest offset={state.base_offset})"
            )
        if ref.end_byte > state.total_bytes:
            raise IndexError(
                f"Audio range {ref} exceeds track length (total_bytes={state.total_bytes})"
            )
        rel_start = ref.start_byte - state.base_offset
        rel_end = ref.end_byte - state.base_offset
        return bytes(state.buf[rel_start:rel_end])

    def read_wav_bytes(self, audio_ref: str | AudioRef) -> bytes:
        """Return ``audio_ref`` wrapped in an in-memory 16 kHz mono WAV container."""
        pcm = self.read_pcm(audio_ref)
        bio = io.BytesIO()
        with wave.open(bio, "wb") as wf:
            wf.setnchannels(CHANNELS)
            wf.setsampwidth(SAMPLE_WIDTH)
            wf.setframerate(self.sample_rate)
            wf.writeframes(pcm)
        return bio.getvalue()

    def read_track_pcm(self, track: str, *, last_seconds: float | None = None) -> bytes:
        """Read buffered PCM for ``track`` (optionally limited to trailing ``last_seconds``)."""
        state = self._tracks.get(track)
        if state is None:
            return b""
        if last_seconds is None:
            return bytes(state.buf)
        nbytes = max(0, int(last_seconds * self.bytes_per_second) & ~1)
        return bytes(state.buf[-nbytes:]) if nbytes else b""

    def track_bytes(self, track: str) -> int:
        state = self._tracks.get(track)
        return state.total_bytes if state is not None else 0

    def tracks(self) -> list[str]:
        return list(self._tracks)

    def recording_path(self, track: str) -> Path | None:
        state = self._tracks.get(track)
        return state.record_path if state is not None else None

    def close(self) -> None:
        """Zero/clear all in-memory PCM buffers and close opt-in WAV files."""
        if self._closed:
            return
        self._closed = True
        for state in self._tracks.values():
            state.buf.clear()
            state.wav_writer = None
        self._exit_stack.close()
        self._tracks.clear()
