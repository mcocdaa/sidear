"""WAV file replay source producing 16 kHz mono PCM16LE chunks."""

from __future__ import annotations

import array
import asyncio
import contextlib
import sys
import time
import wave
from pathlib import Path

from sidear.core.audio_buffer import BYTES_PER_SECOND, CHANNELS, SAMPLE_RATE, SAMPLE_WIDTH
from sidear.core.base import Source
from sidear.core.session import SessionContext


def _from_le_bytes(raw: bytes, typecode: str) -> array.array:
    samples = array.array(typecode)
    samples.frombytes(raw)
    if sys.byteorder != "little":
        samples.byteswap()
    return samples


def _decode_to_int16(raw: bytes, sampwidth: int) -> array.array:
    """Decode unsigned-8 or signed-16/24/32 little-endian PCM bytes into int16 samples."""
    if sampwidth == 2:
        return _from_le_bytes(raw, "h")
    if sampwidth == 1:
        return array.array("h", ((b - 128) << 8 for b in raw))
    if sampwidth == 3:
        return array.array(
            "h",
            (
                int.from_bytes(raw[i + 1 : i + 3], "little", signed=True)
                for i in range(0, len(raw) - 2, 3)
            ),
        )
    if sampwidth == 4:
        return array.array("h", (s >> 16 for s in _from_le_bytes(raw, "i")))
    raise ValueError(f"Unsupported WAV sample width: {sampwidth} bytes")


def _downmix_mono(samples: array.array, nchannels: int) -> array.array:
    if nchannels == 1:
        return samples
    return array.array(
        "h",
        (
            sum(samples[i : i + nchannels]) // nchannels
            for i in range(0, len(samples) - nchannels + 1, nchannels)
        ),
    )


def _resample_linear(samples: array.array, src_rate: int, dst_rate: int) -> array.array:
    if src_rate == dst_rate or not samples:
        return samples
    dst_len = max(1, round(len(samples) * dst_rate / src_rate))
    ratio = src_rate / dst_rate
    last = len(samples) - 1
    out = array.array("h")
    for i in range(dst_len):
        pos = i * ratio
        idx = int(pos)
        if idx >= last:
            out.append(samples[last])
        else:
            val = samples[idx] + (samples[idx + 1] - samples[idx]) * (pos - idx)
            out.append(max(-32768, min(32767, round(val))))
    return out


def load_wav_as_pcm16(path: str | Path, *, target_rate: int = SAMPLE_RATE) -> bytes:
    """Read a PCM WAV file and normalize it to 16 kHz mono PCM16LE bytes."""
    with wave.open(str(Path(path)), "rb") as wf:
        if wf.getcomptype() != "NONE":
            raise ValueError(f"Compressed WAV not supported: {wf.getcomptype()}")
        nchannels, sampwidth, framerate = wf.getnchannels(), wf.getsampwidth(), wf.getframerate()
        raw = wf.readframes(wf.getnframes())

    if nchannels == CHANNELS and sampwidth == SAMPLE_WIDTH and framerate == target_rate:
        return raw

    samples = _downmix_mono(_decode_to_int16(raw, sampwidth), nchannels)
    resampled = _resample_linear(samples, framerate, target_rate)
    if sys.byteorder != "little":
        resampled.byteswap()
    return resampled.tobytes()


class FileReplaySource(Source):
    """Replays a local WAV file into Sidear Core in fixed-duration PCM chunks."""

    def __init__(
        self,
        path: str | Path,
        *,
        track: str = "file",
        chunk_ms: int = 500,
        realtime: bool = True,
        source_id: str | None = None,
    ) -> None:
        if chunk_ms <= 0:
            raise ValueError("chunk_ms must be positive")
        self.path = Path(path)
        self.track = track
        self.chunk_ms = chunk_ms
        self.realtime = realtime
        self.id = source_id or f"file:{self.path.name}"
        self._stop_event = asyncio.Event()

    async def stop(self) -> None:
        self._stop_event.set()

    async def run(self, ctx: SessionContext) -> None:
        self._stop_event.clear()
        pcm = await asyncio.to_thread(load_wav_as_pcm16, self.path)
        if pcm:
            chunk_bytes = max(
                SAMPLE_WIDTH,
                int(BYTES_PER_SECOND * (self.chunk_ms / 1000.0)) & ~1,
            )
            start_mono = time.monotonic()

            for offset in range(0, len(pcm), chunk_bytes):
                if self._stop_event.is_set():
                    break
                chunk = pcm[offset : offset + chunk_bytes]
                await ctx.push_audio(self.track, chunk, source=self.id)

                if self.realtime:
                    elapsed = (offset + len(chunk)) / BYTES_PER_SECOND
                    delay = (start_mono + elapsed) - time.monotonic()
                    if delay > 0:
                        try:
                            await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
                            break
                        except TimeoutError:
                            pass
                else:
                    await asyncio.sleep(0)

        with contextlib.suppress(RuntimeError):
            await ctx.end_track(self.track, source=self.id)
