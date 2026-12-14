"""Privacy-first per-track PCM16LE ring buffer with optional WAV persistence."""

from __future__ import annotations

import array
import contextlib
import io
import math
import re
import sys
import wave
from dataclasses import dataclass, field
from pathlib import Path

from sidear.core.models import AudioRef, TrackRole

SAMPLE_RATE = 16_000
CHANNELS = 1
SAMPLE_WIDTH = 2  # PCM16LE (16-bit signed little-endian)
BYTES_PER_SECOND = SAMPLE_RATE * CHANNELS * SAMPLE_WIDTH

_SAFE_NAME_RE = re.compile(r"[^a-zA-Z0-9._-]+")


def _safe_filename(name: str, *, default: str = "track") -> str:
    cleaned = _SAFE_NAME_RE.sub("_", name).strip("._")
    return cleaned or default


def resample_pcm16_mono(pcm: bytes, src_rate: int, dst_rate: int = SAMPLE_RATE) -> bytes:
    """Resample mono PCM16LE from ``src_rate`` to ``dst_rate`` via linear interpolation."""
    if not pcm or src_rate == dst_rate:
        return pcm
    if src_rate <= 0 or dst_rate <= 0:
        raise ValueError(f"Sample rates must be positive, got {src_rate} -> {dst_rate}")
    aligned = len(pcm) & ~1
    if aligned < 2:
        return b""
    src = array.array("h")
    src.frombytes(pcm[:aligned])
    if sys.byteorder != "little":
        src.byteswap()
    n_in = len(src)
    n_out = max(1, int(round(n_in * dst_rate / src_rate)))
    ratio = src_rate / dst_rate
    out = array.array("h", [0] * n_out)
    last_idx = n_in - 1
    for i in range(n_out):
        pos = i * ratio
        idx = int(pos)
        if idx >= last_idx:
            out[i] = src[last_idx]
        else:
            frac = pos - idx
            val = int(round(src[idx] * (1.0 - frac) + src[idx + 1] * frac))
            out[i] = max(-32768, min(32767, val))
    if sys.byteorder != "little":
        out.byteswap()
    return out.tobytes()


def pcm16_rms(pcm: bytes) -> float:
    """Compute RMS amplitude of little-endian PCM16 samples (0..32768)."""
    aligned_len = len(pcm) & ~1
    if aligned_len < 2:
        return 0.0
    samples = array.array("h")
    samples.frombytes(pcm[:aligned_len])
    if sys.byteorder != "little":
        samples.byteswap()
    return math.sqrt(sum(s * s for s in samples) / len(samples))


def pcm16_to_wav_bytes(
    pcm: bytes,
    *,
    sample_rate: int = SAMPLE_RATE,
    channels: int = CHANNELS,
) -> bytes:
    """Wrap raw PCM16LE bytes in an in-memory RIFF WAV container."""
    bio = io.BytesIO()
    with wave.open(bio, "wb") as wf:
        wf.setnchannels(channels)
        wf.setsampwidth(SAMPLE_WIDTH)
        wf.setframerate(sample_rate)
        wf.writeframes(pcm)
    return bio.getvalue()


@dataclass
class _TrackState:
    buf: bytearray = field(default_factory=bytearray)
    base_offset: int = 0
    total_bytes: int = 0
    role: TrackRole = TrackRole.AMBIENT
    sample_rate: int = SAMPLE_RATE
    bytes_per_second: int = BYTES_PER_SECOND
    max_bytes: int = SAMPLE_WIDTH
    wav_writer: wave.Wave_write | None = None
    record_path: Path | None = None


class AudioRingBuffer:
    """In-memory ring buffer for mono PCM16LE frames addressed by AudioRef.

    Privacy-first default: keeps audio strictly in memory and clears buffers on
    ``close()``. Pass ``record_dir`` to opt into persisting per-track raw WAV files
    (tracks with ``TrackRole.QUERY`` skip disk recording by default).
    """

    def __init__(
        self,
        *,
        max_seconds: float = 300.0,
        record_dir: Path | None = None,
        sample_rate: int = SAMPLE_RATE,
        record_query_tracks: bool = False,
    ) -> None:
        if max_seconds <= 0:
            raise ValueError("max_seconds must be positive")
        if sample_rate <= 0:
            raise ValueError("sample_rate must be positive")
        self.max_seconds = max_seconds
        self.sample_rate = sample_rate
        self.bytes_per_second = sample_rate * CHANNELS * SAMPLE_WIDTH
        self.max_bytes = max(SAMPLE_WIDTH, int(max_seconds * self.bytes_per_second) & ~1)
        self.record_dir = Path(record_dir) if record_dir is not None else None
        self.record_query_tracks = record_query_tracks
        self._tracks: dict[str, _TrackState] = {}
        self._exit_stack = contextlib.ExitStack()
        self._closed = False

    def append(
        self,
        track: str,
        pcm: bytes,
        *,
        role: TrackRole | str = TrackRole.AMBIENT,
        sample_rate: int | None = None,
    ) -> tuple[str, float, float]:
        """Append PCM16LE mono frames to ``track`` and return ``(audio_ref, t_start, t_end)``."""
        if self._closed:
            raise RuntimeError("AudioRingBuffer is closed")
        if not track:
            raise ValueError("track must be non-empty")
        if len(pcm) % SAMPLE_WIDTH != 0:
            raise ValueError(f"PCM16LE chunk length must be even, got {len(pcm)} bytes")
        if sample_rate is not None and sample_rate <= 0:
            raise ValueError("sample_rate must be positive")

        resolved_role = TrackRole(role)
        state = self._tracks.get(track)
        if state is None:
            track_sr = self.sample_rate if sample_rate is None else sample_rate
            track_bps = track_sr * CHANNELS * SAMPLE_WIDTH
            track_max_bytes = max(SAMPLE_WIDTH, int(self.max_seconds * track_bps) & ~1)
            state = _TrackState(
                role=resolved_role,
                sample_rate=track_sr,
                bytes_per_second=track_bps,
                max_bytes=track_max_bytes,
            )
            self._tracks[track] = state
        else:
            if resolved_role != state.role:
                raise ValueError(
                    f"Track {track!r} role mismatch: expected {state.role.value!r}, "
                    f"got {resolved_role.value!r}"
                )
            if sample_rate is not None and sample_rate != state.sample_rate:
                raise ValueError(
                    f"Track {track!r} sample_rate mismatch: expected {state.sample_rate}, "
                    f"got {sample_rate}"
                )

        start_byte = state.total_bytes
        end_byte = start_byte + len(pcm)
        t_start = start_byte / state.bytes_per_second
        t_end = end_byte / state.bytes_per_second

        if pcm:
            state.buf.extend(pcm)
            overflow = len(state.buf) - state.max_bytes
            if overflow > 0:
                # Keep sample alignment when evicting oldest bytes.
                overflow += overflow % SAMPLE_WIDTH
                del state.buf[:overflow]
                state.base_offset += overflow
            state.total_bytes = end_byte

            if self.record_dir is not None and (
                state.role != TrackRole.QUERY or self.record_query_tracks
            ):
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
            writer.setframerate(state.sample_rate)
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
            raise IndexError(f"Audio range {ref} was evicted (oldest offset={state.base_offset})")
        if ref.end_byte > state.total_bytes:
            raise IndexError(
                f"Audio range {ref} exceeds track length (total_bytes={state.total_bytes})"
            )
        rel_start = ref.start_byte - state.base_offset
        rel_end = ref.end_byte - state.base_offset
        return bytes(state.buf[rel_start:rel_end])

    def read_wav_bytes(self, audio_ref: str | AudioRef) -> bytes:
        """Return ``audio_ref`` wrapped in an in-memory mono WAV container."""
        ref = AudioRef.parse(audio_ref)
        pcm = self.read_pcm(ref)
        return pcm16_to_wav_bytes(pcm, sample_rate=self._tracks[ref.track].sample_rate)

    def track_role(self, track: str) -> TrackRole:
        """Return the ``TrackRole`` for ``track`` (defaults to ``TrackRole.AMBIENT``)."""
        state = self._tracks.get(track)
        return state.role if state is not None else TrackRole.AMBIENT

    def retained_range(self, track: str) -> AudioRef:
        """Return the byte range still available in memory for an existing track."""
        state = self._tracks[track]
        return AudioRef(track=track, start_byte=state.base_offset, end_byte=state.total_bytes)

    def track_sample_rate(self, track: str) -> int:
        """Return the sample rate in Hz for ``track`` (defaults to buffer ``sample_rate``)."""
        state = self._tracks.get(track)
        return state.sample_rate if state is not None else self.sample_rate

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
