"""Bounded, explicit opt-in incident clips. Never serve these files over HTTP."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import re
import shutil
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import uuid4

from sidear.core.models import AudioRef, TrackRole
from sidear.core.session import SessionContext

logger = logging.getLogger(__name__)
TRACKS = ("mic", "sys")
PRE_SECONDS = 15
POST_SECONDS = 10
MAX_CLIPS = 20
RETENTION_SECONDS = 7 * 86400


def expire_clips(directory: Path) -> None:
    """Touch only directories created by this recorder, including interrupted writes."""
    cutoff = time.time() - RETENTION_SECONDS
    for path in directory.glob("sidear-clip-*"):
        if not re.fullmatch(r"sidear-clip-[a-f0-9]{32}", path.name) or path.is_symlink():
            continue
        if path.is_dir() and path.stat().st_mtime < cutoff:
            shutil.rmtree(path)


async def cleanup_loop(directory: Path) -> None:
    while True:
        try:
            await asyncio.to_thread(expire_clips, directory)
        except OSError:
            logger.exception("Unable to expire diagnostic samples")
        await asyncio.sleep(3600)


@dataclass(frozen=True)
class AudioPosition:
    """One instant on the source track and on the shared session clock."""

    track: str
    t_track: float
    t_session: float | None


@dataclass
class Marker:
    marker_id: str
    reason: str
    seg_id: str | None
    centers: dict[str, float]
    trigger_track: str | None = None
    status: str = "pending"

    def public(self) -> dict[str, Any]:
        return {
            "marker_id": self.marker_id,
            "reason": self.reason,
            "seg_id": self.seg_id,
            "trigger_track": self.trigger_track,
            "status": self.status,
        }


def _write(directory: Path, marker: Marker, audio: dict[str, bytes], meta: dict[str, Any]) -> None:
    folder = directory / f"sidear-clip-{marker.marker_id}"
    folder.mkdir(parents=True, mode=0o700)
    try:
        for track, wav in audio.items():
            (folder / f"{track}.wav").write_bytes(wav)
        (folder / "incident.json").write_text(
            json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8"
        )
    except Exception:
        shutil.rmtree(folder, ignore_errors=True)
        raise


class IncidentRecorder:
    def __init__(
        self, directory: Path, metrics: Callable[[], dict[str, Any]] | None = None
    ) -> None:
        self.directory = directory
        self.metrics = metrics
        self.markers: list[Marker] = []
        self._jobs: set[asyncio.Task[None]] = set()
        self._closing = asyncio.Event()
        self._last_auto = -float("inf")

    def mark(
        self,
        ctx: SessionContext,
        last_audio: dict[str, float],
        reason: str = "manual",
        seg_id: str | None = None,
        *,
        position: AudioPosition | None = None,
    ) -> Marker:
        """Use the original speech clock for both selected and missing captions."""
        if seg_id is not None:
            seg = next((s for s in ctx.segments if s.seg_id == seg_id and s.is_final), None)
            if (
                seg is None
                or seg.track not in TRACKS
                or ctx.audio.track_role(seg.track) != TrackRole.AMBIENT
            ):
                raise KeyError(seg_id)
            position = AudioPosition(seg.track, seg.t_start, seg.t_session)
        if len(self.markers) >= MAX_CLIPS:
            raise OverflowError("Session incident limit reached")
        centers = {}
        # Track clocks can start at different times. Align the other track by
        # its last received frame, never by copying a byte offset between tracks.
        target = time.time()
        if position and position.t_session is not None:
            target = ctx.created_at + position.t_session
        for track in TRACKS:
            if track not in last_audio or ctx.audio.track_role(track) != TrackRole.AMBIENT:
                continue
            ref = ctx.audio.retained_range(track)
            bps = 2 * ctx.audio.track_sample_rate(track)
            offset = target - last_audio[track]
            # "Now" refers to the latest received sample. Do not count the HTTP
            # request transit time as speech between this sample and the next.
            center = ref.end_byte / bps + (
                0.0 if position is None and abs(offset) < 0.5 else offset
            )
            if position and track == position.track:
                center = position.t_track
                if center < ref.start_byte / bps:
                    raise IndexError("Audio has expired")
            if (
                center + POST_SECONDS > ref.start_byte / bps
                and center - PRE_SECONDS < ref.end_byte / bps
            ):
                centers[track] = max(0.0, center)
        if not centers or (position and position.track not in centers):
            raise ValueError("No ambient audio available")
        marker = Marker(uuid4().hex, reason, seg_id, centers, position.track if position else None)
        self.markers.append(marker)
        task = asyncio.create_task(
            self._save(ctx, marker, max(0, target + POST_SECONDS + 0.3 - time.time()))
        )
        self._jobs.add(task)
        task.add_done_callback(self._jobs.discard)
        return marker

    def automatic(
        self,
        ctx: SessionContext,
        last_audio: dict[str, float],
        reason: str,
        seg_id: str | None = None,
        *,
        position: AudioPosition | None = None,
    ) -> None:
        now = time.monotonic()
        if now - self._last_auto < 60 or len(self.markers) >= MAX_CLIPS - 5:
            return
        try:
            self.mark(ctx, last_audio, reason, seg_id, position=position)
        except (ValueError, KeyError, IndexError):
            return
        self._last_auto = now

    async def _save(self, ctx: SessionContext, marker: Marker, delay: float) -> None:
        try:
            if delay > 0:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._closing.wait(), delay)
            audio: dict[str, bytes] = {}
            ranges = {}
            segments = []
            for track, center in marker.centers.items():
                if ctx.audio.track_role(track) != TrackRole.AMBIENT:
                    continue
                ref = ctx.audio.retained_range(track)
                rate = ctx.audio.track_sample_rate(track)
                start = max(ref.start_byte, round((center - PRE_SECONDS) * rate) * 2)
                end = min(ref.end_byte, round((center + POST_SECONDS) * rate) * 2)
                if end <= start:
                    continue
                audio[track] = ctx.audio.read_wav_bytes(
                    AudioRef(track=track, start_byte=start, end_byte=end)
                )
                left, right = start / (rate * 2), end / (rate * 2)
                ranges[track] = {"start": left, "end": right, "center": center, "sample_rate": rate}
                segments.extend(
                    s.model_dump()
                    for s in ctx.segments
                    if s.track == track and s.is_final and s.t_start < right and s.t_end > left
                )
            if not audio:
                raise ValueError("Audio expired while waiting for the incident tail")
            meta = {
                **marker.public(),
                "status": "saved",
                "session_id": ctx.session_id,
                "tracks": ranges,
                "segments": segments,
                "metrics": self.metrics() if self.metrics else {},
                "saved_at": time.time(),
            }
            await asyncio.to_thread(_write, self.directory, marker, audio, meta)
            marker.status = "saved"
        except Exception:
            marker.status = "failed"
            logger.exception("Could not save diagnostic incident %s", marker.marker_id)

    async def close(self) -> None:
        self._closing.set()
        if self._jobs:
            await asyncio.gather(*self._jobs)
        self.metrics = None
