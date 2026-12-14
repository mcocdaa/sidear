"""Storage boundary for complete, authorized incident samples."""

from __future__ import annotations

import asyncio
import json
import re
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol


class IncidentStore(Protocol):
    async def save(self, marker_id: str, audio: dict[str, bytes], meta: dict[str, Any]) -> None:
        """Publish one sample. Return only when the audio and metadata are complete."""
        ...

    async def expire(self, before: float) -> None:
        """Remove only owned samples older than this Unix timestamp."""
        ...


@dataclass(frozen=True)
class LocalIncidentStore:
    directory: Path

    async def save(self, marker_id: str, audio: dict[str, bytes], meta: dict[str, Any]) -> None:
        await asyncio.to_thread(self._write, marker_id, audio, meta)

    async def expire(self, before: float) -> None:
        await asyncio.to_thread(self._expire, before)

    def _expire(self, before: float) -> None:
        for path in self.directory.glob("sidear-clip-*"):
            if not re.fullmatch(r"sidear-clip-[a-f0-9]{32}(?:\.tmp)?", path.name):
                continue
            if not path.is_symlink() and path.is_dir() and path.stat().st_mtime < before:
                shutil.rmtree(path)

    def _write(self, marker_id: str, audio: dict[str, bytes], meta: dict[str, Any]) -> None:
        final = self.directory / f"sidear-clip-{marker_id}"
        folder = final.with_suffix(".tmp")
        folder.mkdir(parents=True, mode=0o700)
        try:
            for track, wav in audio.items():
                (folder / f"{track}.wav").write_bytes(wav)
            (folder / "incident.json").write_text(
                json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8"
            )
            folder.rename(final)
        except Exception:
            shutil.rmtree(folder, ignore_errors=True)
            raise


def resolve_incident_store(
    directory: Path | None, store: IncidentStore | None
) -> IncidentStore | None:
    if directory is None:
        return store
    if store is not None:
        raise ValueError("Choose either diagnostics_dir or incident_store")
    return LocalIncidentStore(directory)
