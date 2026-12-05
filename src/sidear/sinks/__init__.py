"""Sidear Sink plugins (CLI CC subtitles, opt-in JSONL archive & Markdown export)."""

from sidear.sinks.archive import JsonlArchiveSink, render_markdown
from sidear.sinks.cli_subtitle import CliSubtitleSink

__all__ = ["CliSubtitleSink", "JsonlArchiveSink", "render_markdown"]
