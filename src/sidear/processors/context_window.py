"""Bounded 3-tier context builder for Sidear fast-track LLM cognition."""

from __future__ import annotations

import json
import re
from typing import Any

from sidear.core.models import TranscriptSegment, UserInput
from sidear.core.session import SessionContext

_TOKEN_RE = re.compile(r"[A-Za-z0-9_]{2,}|[\u4e00-\u9fff]{2,}")
_MAX_SNIPPET_CHARS = 800


def sanitize_untrusted_text(text: str) -> str:
    """Neutralize angle brackets so untrusted speech/state cannot break out of XML tags."""
    return text.replace("<", "&lt;").replace(">", "&gt;")


def _extract_keywords(query_text: str) -> list[str]:
    seen: set[str] = set()
    keywords: list[str] = []
    for raw in _TOKEN_RE.findall(query_text):
        tok = raw.casefold()
        if tok not in seen:
            seen.add(tok)
            keywords.append(tok)
        if "\u4e00" <= raw[0] <= "\u9fff" and len(raw) > 2:
            for i in range(len(raw) - 1):
                bg = raw[i : i + 2]
                if bg not in seen:
                    seen.add(bg)
                    keywords.append(bg)
    return keywords


def _keyword_snippet(content: str, query_text: str, *, max_chars: int = _MAX_SNIPPET_CHARS) -> str:
    keywords = _extract_keywords(query_text)
    if not keywords or max_chars <= 0:
        return ""
    blocks = [b.strip() for b in re.split(r"\n\s*\n", content) if b.strip()]
    if len(blocks) <= 1:
        blocks = [line.strip() for line in content.splitlines() if line.strip()]
    best = max(blocks, key=lambda b: sum(1 for kw in keywords if kw in b.casefold()), default="")
    if not best or not any(kw in best.casefold() for kw in keywords):
        return ""
    if len(best) <= max_chars:
        return best
    folded = best.casefold()
    hit = min((pos for kw in keywords if (pos := folded.find(kw)) >= 0), default=0)
    start = max(0, hit - max_chars // 4)
    snippet = best[start : start + max_chars]
    return f"…{snippet}" if start > 0 else f"{snippet}…"


def _format_segment_tag(ctx: SessionContext, seg: TranscriptSegment) -> str:
    prof = ctx.speakers.get(seg.speaker_id, resolve_alias=True)
    label = (f"{prof.name} ({prof.role})" if prof.role else prof.name) if prof else seg.speaker_id
    collapsed_label = " ".join(label.replace("\r", " ").replace("\n", " ").split())
    speaker = (
        collapsed_label.replace("&", "&amp;")
        .replace('"', "&quot;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
    )
    body = sanitize_untrusted_text(seg.text.strip())
    if seg.t_session is not None:
        sec = max(0, int(seg.t_session))
        body = f"[{sec // 60:02d}:{sec % 60:02d}] {body}"
    return f'<untrusted_transcript speaker="{speaker}">{body}</untrusted_transcript>'


def _serialize_summary(summary: Any) -> str:
    if summary is None or (isinstance(summary, (dict, list)) and not summary):
        return ""
    if isinstance(summary, str):
        return summary.strip()
    return json.dumps(summary, ensure_ascii=False, indent=2, default=str)


def build_context_messages(
    ctx: SessionContext,
    *,
    since_seq: int | None = None,
    user_query: UserInput | None = None,
    summary_namespace: str = "summary",
    max_inline_doc_chars: int = 4000,
    max_total_doc_chars: int = 12_000,
    max_summary_chars: int = 3000,
    max_recent_chars: int = 2500,
) -> tuple[str, int]:
    """Build bounded 3-tier prompt context and return ``(formatted_context, latest_seq)``."""
    sections: list[str] = []

    # Tier 1: Static context documents (sorted prefix for provider KV/prompt-cache hits).
    if ctx.context_docs:
        doc_parts: list[str] = []
        used_doc_chars = 0
        total_budget = max(0, max_total_doc_chars)
        for name, content in sorted(ctx.context_docs.items()):
            if (
                len(content) <= max_inline_doc_chars
                and used_doc_chars + len(content) <= total_budget
            ):
                doc_parts.append(f"### {name}\n{content}")
                used_doc_chars += len(content)
            else:
                entry = f"- {name} ({len(content)} chars; omitted)"
                if user_query is not None:
                    snippet_cap = min(
                        _MAX_SNIPPET_CHARS,
                        max(0, max_inline_doc_chars),
                        max(0, total_budget - used_doc_chars),
                    )
                    if snippet_cap > 0:
                        snippet = _keyword_snippet(content, user_query.text, max_chars=snippet_cap)
                        if snippet:
                            entry += f"\n  Snippet: {snippet}"
                            used_doc_chars += len(snippet)
                doc_parts.append(entry)
        sections.append("[Context Documents]\n" + "\n\n".join(doc_parts))

    # Tier 2: Rolling compressed state (bounded + sanitized against second-order injection).
    summary = ctx.states.get(summary_namespace)
    if max_summary_chars > 0 and (summary_text := _serialize_summary(summary)):
        safe_summary = sanitize_untrusted_text(summary_text)
        if len(safe_summary) > max_summary_chars:
            safe_summary = safe_summary[: max(1, max_summary_chars - 1)].rstrip() + "…"
        sections.append(f"[Rolling Summary]\n{safe_summary}")

    # Tier 3: Recent verbatim finalized transcript capped to max_recent_chars.
    # Interactive user queries always get the recent verbatim window (even if a tiny filler
    # segment arrived after summary["watermark_seq"]), unless since_seq is explicitly passed.
    effective_since = since_seq
    if (
        effective_since is None
        and user_query is None
        and isinstance(summary, dict)
        and isinstance(summary.get("watermark_seq"), int)
        and not isinstance(summary.get("watermark_seq"), bool)
        and summary["watermark_seq"] >= 0
    ):
        effective_since = summary["watermark_seq"]

    segments = ctx.get_segments(final_only=True, since_seq=effective_since)

    latest_seq = max((seg.seq for seg in segments), default=effective_since or 0)
    if segments and max_recent_chars > 0:
        kept: list[str] = []
        used = 0
        for seg in reversed(segments):
            if not seg.text.strip():
                continue
            line = _format_segment_tag(ctx, seg)
            added = len(line) + (1 if kept else 0)
            if used + added > max_recent_chars:
                if not kept:
                    overhead = len(_format_segment_tag(ctx, seg.model_copy(update={"text": ""})))
                    trimmed = seg.text.strip()[-max(1, max_recent_chars - overhead - 1) :]
                    kept.append(
                        _format_segment_tag(ctx, seg.model_copy(update={"text": f"…{trimmed}"}))
                    )
                break
            kept.append(line)
            used += added
        if kept:
            kept.reverse()
            sections.append("[Recent Transcript]\n" + "\n".join(kept))

    if user_query is not None and user_query.text.strip():
        sections.append(f"<trusted_user_query>{user_query.text.strip()}</trusted_user_query>")

    return "\n\n".join(sections), latest_seq


__all__ = ["build_context_messages", "sanitize_untrusted_text"]
