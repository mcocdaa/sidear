"""ANSI terminal live CC subtitle and companion card sink."""

from __future__ import annotations

import sys
from typing import Any, TextIO

from sidear.core.base import Sink
from sidear.core.models import Event, EventType
from sidear.core.session import SPEAKER_PALETTE, SessionContext

_RESET = "\x1b[0m"
_BOLD = "\x1b[1m"
_DIM = "\x1b[2m"
_ITALIC = "\x1b[3m"
_CLEAR_LINE = "\r\x1b[2K"

_PALETTE_ANSI: tuple[str, ...] = (
    "\x1b[94m",  # blue    (#3b82f6)
    "\x1b[92m",  # emerald (#10b981)
    "\x1b[93m",  # amber   (#f59e0b)
    "\x1b[95m",  # pink    (#ec4899)
    "\x1b[35m",  # violet  (#8b5cf6)
    "\x1b[96m",  # cyan    (#06b6d4)
    "\x1b[91m",  # orange  (#f97316)
    "\x1b[32m",  # lime    (#84cc16)
)
_HEX_TO_ANSI: dict[str, str] = dict(zip(SPEAKER_PALETTE, _PALETTE_ANSI, strict=True))


def _fmt_time(seconds: float) -> str:
    mins, secs = divmod(max(0, int(seconds)), 60)
    hours, mins = divmod(mins, 60)
    return f"{hours:02d}:{mins:02d}:{secs:02d}" if hours else f"{mins:02d}:{secs:02d}"


class CliSubtitleSink(Sink):
    """Renders live CC subtitles, speaker updates, and companion cards to a terminal stream."""

    subscribes = (
        EventType.TRANSCRIPT_DELTA,
        EventType.TRANSCRIPT_FINAL,
        EventType.SPEAKER_UPDATED,
        EventType.CARD_EMIT,
    )

    def __init__(
        self,
        *,
        stream: TextIO | None = None,
        color: bool | None = None,
        show_deltas: bool = True,
        sink_id: str = "cli-subtitle",
    ) -> None:
        self.id = sink_id
        self.stream: TextIO = stream if stream is not None else sys.stdout
        self._is_tty = bool(getattr(self.stream, "isatty", lambda: False)())
        self.color = self._is_tty if color is None else color
        self.show_deltas = show_deltas
        self._active_delta = False

    def _style(self, text: str, *codes: str) -> str:
        return f"{''.join(codes)}{text}{_RESET}" if (self.color and codes) else text

    def _speaker_ansi(self, ctx: SessionContext, speaker_id: str) -> str:
        if not self.color:
            return ""
        prof = ctx.speakers.get(speaker_id, resolve_alias=True)
        if prof is not None and prof.color in _HEX_TO_ANSI:
            return _HEX_TO_ANSI[prof.color]
        return _PALETTE_ANSI[sum(ord(ch) for ch in speaker_id) % len(_PALETTE_ANSI)]

    def _speaker_label(self, ctx: SessionContext, speaker_id: str) -> str:
        prof = ctx.speakers.get(speaker_id, resolve_alias=True)
        if prof is None:
            return speaker_id
        return f"{prof.name} ({prof.role})" if prof.role else prof.name

    def _clear_active_delta(self) -> None:
        if self._active_delta:
            self.stream.write(_CLEAR_LINE if self._is_tty else "\n")
            self._active_delta = False

    def _transcript_prefix(
        self,
        ctx: SessionContext,
        payload: dict[str, Any],
        *label_style: str,
    ) -> str:
        track = str(payload.get("track", ""))
        speaker_id = str(payload.get("speaker_id", "spk_1"))
        t_start = float(payload.get("t_start", 0.0))
        label = self._speaker_label(ctx, speaker_id)
        spk_color = self._speaker_ansi(ctx, speaker_id)
        return (
            f"{self._style(f'[{_fmt_time(t_start)}]', _DIM)} "
            f"{self._style(f'[{track}]', _DIM)} "
            f"{self._style(label, spk_color, *label_style)}: "
        )

    async def on_event(self, ctx: SessionContext, event: Event) -> None:
        payload = event.payload

        if event.type == EventType.TRANSCRIPT_DELTA:
            text = str(payload.get("text", "")).strip()
            if not self.show_deltas or not text:
                return
            prefix = self._transcript_prefix(ctx, payload, _DIM)
            body = self._style(f"{text} ...", _DIM, _ITALIC)
            if self._is_tty:
                self.stream.write(f"{_CLEAR_LINE}{prefix}{body}")
                self._active_delta = True
            else:
                self.stream.write(f"{prefix}{body}\n")
                self._active_delta = False

        elif event.type == EventType.TRANSCRIPT_FINAL:
            text = str(payload.get("text", "")).strip()
            if not text:
                return
            self._clear_active_delta()
            prefix = self._transcript_prefix(ctx, payload, _BOLD)
            self.stream.write(f"{prefix}{text}\n")

        elif event.type == EventType.SPEAKER_UPDATED:
            self._clear_active_delta()
            speaker_id = str(payload.get("speaker_id", ""))
            merge_into = payload.get("merge_into")
            label = self._speaker_label(ctx, speaker_id)
            msg = (
                f"[speaker] merged {speaker_id} -> {merge_into} ({label})"
                if merge_into
                else f"[speaker] updated {speaker_id} -> {label}"
            )
            self.stream.write(f"{self._style(msg, _DIM)}\n")

        elif event.type == EventType.CARD_EMIT:
            self._clear_active_delta()
            plugin = str(payload.get("plugin", event.source))
            kind = str(payload.get("kind", "info"))
            title = str(payload.get("title", "")).strip()
            body = str(payload.get("body", "")).strip()
            header = self._style(f"[card:{kind}/{plugin}]", "\x1b[93m", _BOLD)
            title_styled = self._style(title, _BOLD) if title else ""
            text = f"{title_styled} — {body}" if (title_styled and body) else (title_styled or body)
            self.stream.write(f"{header} {text}\n")

        self.stream.flush()

    async def stop(self, ctx: SessionContext) -> None:
        if self._active_delta:
            self.stream.write("\n")
            self.stream.flush()
            self._active_delta = False
