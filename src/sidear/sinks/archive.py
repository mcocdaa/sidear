"""Opt-in JSONL semantic event archive sink and pure Markdown session renderer."""

from __future__ import annotations

import json
import math
import os
from pathlib import Path
from typing import Any, TextIO

from sidear.core.audio_buffer import _safe_filename
from sidear.core.base import Sink
from sidear.core.models import Event, EventType
from sidear.core.session import SessionContext

_SKIPPED_EVENT_TYPES: frozenset[EventType] = frozenset(
    {
        EventType.AUDIO_CHUNK,
        EventType.TRANSCRIPT_DELTA,
    }
)


def _resolve_archive_path(archive_dir: Path, session_id: str) -> Path:
    """Resolve ``{archive_dir}/{safe_session_id}.events.jsonl`` with strict containment."""
    base_dir = archive_dir.resolve()
    safe_id = _safe_filename(session_id, default="session")
    raw_target = base_dir / f"{safe_id}.events.jsonl"
    if raw_target.is_symlink():
        raise ValueError(f"Refusing to write archive through symlink: {raw_target}")
    candidate = raw_target.resolve()
    if candidate.parent != base_dir or not candidate.is_relative_to(base_dir):
        raise ValueError(f"Invalid archive path for session_id: {session_id!r}")
    return candidate


class JsonlArchiveSink(Sink):
    """Opt-in JSONL semantic event archive sink (memory-only default stays untouched).

    Skips high-frequency/ephemeral ``audio.chunk`` and ``transcript.delta`` events;
    appends all semantic events as compact single-line JSON records and flushes reliably.
    """

    subscribes: tuple[EventType | str, ...] = ("*",)

    def __init__(self, archive_dir: Path | str, *, sink_id: str = "jsonl-archive") -> None:
        self.id = sink_id
        self.archive_dir = Path(archive_dir)
        self._path: Path | None = None
        self._session_id: str | None = None
        self._file: TextIO | None = None
        self._closed = False

    @property
    def path(self) -> Path | None:
        """Resolved JSONL archive file path once opened."""
        return self._path

    def _open(self, ctx: SessionContext) -> TextIO:
        if self._session_id is not None and self._session_id != ctx.session_id:
            raise RuntimeError(
                f"JsonlArchiveSink already bound to session {self._session_id!r}, "
                f"got {ctx.session_id!r}"
            )
        if self._file is not None:
            return self._file
        candidate = _resolve_archive_path(self.archive_dir, ctx.session_id)
        candidate.parent.mkdir(parents=True, exist_ok=True)
        flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(candidate, flags, 0o644)
        try:
            handle = os.fdopen(fd, "a", encoding="utf-8")
        except Exception:
            os.close(fd)
            raise
        self._session_id = ctx.session_id
        self._path = candidate
        self._file = handle
        return handle

    async def start(self, ctx: SessionContext) -> None:
        self._closed = False
        self._open(ctx)

    async def on_event(self, ctx: SessionContext, event: Event) -> None:
        if event.type in _SKIPPED_EVENT_TYPES or self._closed:
            return
        handle = self._open(ctx)
        handle.write(f"{event.model_dump_json()}\n")
        handle.flush()

    async def stop(self, ctx: SessionContext) -> None:
        self._closed = True
        handle = self._file
        self._file = None
        if handle is not None:
            try:
                handle.flush()
            finally:
                handle.close()


def _finite_sec(raw: Any) -> float:
    val = float(raw) if raw is not None else 0.0
    return val if math.isfinite(val) else 0.0


def _seg_time(seg: dict[str, Any]) -> float:
    """Return session-relative timestamp for a segment, falling back to per-track ``t_start``."""
    raw = seg.get("t_session")
    if raw is not None:
        val = float(raw)
        if math.isfinite(val):
            return val
    return _finite_sec(seg.get("t_start"))


def _fmt_time(seconds: float) -> str:
    mins, secs = divmod(max(0, int(_finite_sec(seconds))), 60)
    hours, mins = divmod(mins, 60)
    return f"{hours:02d}:{mins:02d}:{secs:02d}" if hours else f"{mins:02d}:{secs:02d}"


def _resolve_speaker_id(speakers: dict[str, dict[str, Any]], speaker_id: str) -> str:
    cur, visited = speaker_id, set()
    while cur in speakers:
        nxt = speakers[cur].get("merged_into")
        if not nxt or nxt in visited:
            break
        visited.add(cur)
        cur = str(nxt)
    return cur


def _fmt_scalar(value: Any) -> str:
    return (
        value.strip()
        if isinstance(value, str)
        else json.dumps(value, ensure_ascii=False, default=str)
    )


def _format_state_value(value: Any, indent: int = 0) -> list[str]:
    prefix = "  " * indent
    if isinstance(value, dict):
        if not value:
            return [f"{prefix}{{}}"]
        lines: list[str] = []
        for key, item in value.items():
            if isinstance(item, (dict, list)) and item:
                lines.append(f"{prefix}- **{key}**:")
                lines.extend(_format_state_value(item, indent + 1))
            elif isinstance(item, str) and "\n" in item.strip():
                lines.append(f"{prefix}- **{key}**:")
                lines.extend(f"{prefix}  {sub}" for sub in item.strip().splitlines())
            else:
                lines.append(f"{prefix}- **{key}**: {_fmt_scalar(item)}")
        return lines
    if isinstance(value, list):
        return [f"{prefix}- {_fmt_scalar(item)}" for item in value] if value else [f"{prefix}[]"]
    text = _fmt_scalar(value)
    return [f"{prefix}{text}"] if text else []


def render_markdown(ctx: SessionContext, *, include_cards: bool = True) -> str:
    """Pure function rendering ``ctx.snapshot()`` into a clean Markdown document."""
    snap = ctx.snapshot()
    speakers: dict[str, dict[str, Any]] = snap["speakers"]
    states: dict[str, Any] = snap["states"]
    cards: list[dict[str, Any]] = snap["cards"]
    inputs: list[dict[str, Any]] = snap["inputs"]
    segments: list[dict[str, Any]] = snap["segments"]

    sections: list[str] = [f"# Sidear Session: {snap['session_id']}"]

    if speakers:
        aliases: dict[str, list[str]] = {}
        canonical_ids: list[str] = []
        for sid in speakers:
            canonical = _resolve_speaker_id(speakers, sid)
            if canonical != sid:
                aliases.setdefault(canonical, []).append(sid)
                if canonical not in speakers and canonical not in canonical_ids:
                    canonical_ids.append(canonical)
            elif sid not in canonical_ids:
                canonical_ids.append(sid)
        lines = ["## Speakers", ""]
        for sid in canonical_ids:
            prof = speakers.get(sid, {})
            name = str(prof.get("name") or sid)
            label = f"**{name}** (`{sid}`)" if name != sid else f"**{name}**"
            if role := prof.get("role"):
                label += f" — {role}"
            if merged := aliases.get(sid):
                label += f" *(aliases: {', '.join(f'`{a}`' for a in merged)})*"
            lines.append(f"- {label}")
        sections.append("\n".join(lines))

    if states:
        ordered = (["summary"] if "summary" in states else []) + [
            k for k in states if k != "summary"
        ]
        blocks = ["## Summary / States"]
        for ns in ordered:
            rendered = _format_state_value(states[ns])
            blocks.append("\n".join([f"### {ns}", "", *rendered] if rendered else [f"### {ns}"]))
        sections.append("\n\n".join(blocks))

    if include_cards and cards:
        blocks = ["## Companion Cards"]
        for card in cards:
            kind = str(card.get("kind") or "info")
            title = str(card.get("title") or "").strip()
            block = [f"### [{kind}] {title}" if title else f"### [{kind}]"]
            meta = [
                f"{k}: `{v}`"
                for k in ("plugin", "reply_to")
                if (v := str(card.get(k) or "").strip())
            ]
            if meta:
                block.append(f"*{' · '.join(meta)}*")
            if body := str(card.get("body") or "").strip():
                block.extend(["", body])
            blocks.append("\n".join(block))
        sections.append("\n\n".join(blocks))

    if inputs:
        lines = ["## User Questions", ""]
        for item in inputs:
            modality = str(item.get("modality") or "text")
            id_part = f" (`{iid}`)" if (iid := str(item.get("input_id") or "").strip()) else ""
            target_part = (
                f" *(target: `{tgt}`)*" if (tgt := str(item.get("target") or "").strip()) else ""
            )
            text = " ".join(str(item.get("text") or "").split())
            lines.append(f"- **[{modality}]**{id_part}: {text}{target_part}")
        sections.append("\n".join(lines))

    final_segments = [
        seg for seg in segments if seg.get("is_final") and str(seg.get("text") or "").strip()
    ]
    if final_segments:
        final_segments.sort(key=lambda s: (_seg_time(s), int(s.get("seq", 0))))
        lines = ["## Transcript", ""]
        for seg in final_segments:
            canonical = _resolve_speaker_id(speakers, str(seg.get("speaker_id") or "spk_1"))
            prof = speakers.get(canonical)
            display = str(prof.get("name") or canonical) if prof else canonical
            text = " ".join(str(seg.get("text") or "").split())
            lines.append(f"- [{_fmt_time(_seg_time(seg))}] **{display}**: {text}")
        sections.append("\n".join(lines))

    return "\n\n".join(sections) + "\n"
