"""Suggest session terminology locally, without modifying ASR text."""

from __future__ import annotations

import unicodedata
from collections import deque
from pathlib import Path
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, TypeAdapter, ValidationError

from sidear.core.base import Processor
from sidear.core.models import Event, EventType
from sidear.core.session import SessionContext

_Phrase = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


def _normalize(text: str) -> str:
    return "".join(unicodedata.normalize("NFKC", text).casefold().split())


class _Term(BaseModel):
    model_config = ConfigDict(extra="forbid")

    term: _Phrase
    aliases: list[_Phrase] = Field(min_length=1)
    context: list[_Phrase] = Field(default_factory=list)


class GlossaryProcessor(Processor):
    """Emit one review card per matching final. Never send the glossary to ASR."""

    id = "glossary"
    subscribes = (EventType.TRANSCRIPT_FINAL,)

    def __init__(self, path: Path) -> None:
        try:
            terms = TypeAdapter(list[_Term]).validate_json(path.expanduser().read_bytes())
        except ValidationError:
            raise ValueError(
                "Invalid --glossary. Expected a JSON list of terms with nonempty aliases "
                "and optional context words. See examples/math-glossary.json."
            ) from None
        self._rules = [
            (
                term.term,
                [(_normalize(alias), alias) for alias in term.aliases],
                [_normalize(word) for word in term.context],
            )
            for term in terms
        ]
        self._recent: dict[str, deque[tuple[float, str]]] = {}

    def suggest(self, text: str, *, recent: str = "", corrections: object = None) -> list[str]:
        normalized = _normalize(text)
        evidence = "\n".join([normalized, *map(_normalize, recent.splitlines())])
        hints = []
        matched = set()
        if isinstance(corrections, dict):
            for alias, term in corrections.items():
                if not isinstance(alias, str) or not isinstance(term, str):
                    continue
                key = _normalize(alias)
                if (
                    key
                    and key in normalized
                    and term.strip()
                    and key != _normalize(term)
                    and key not in matched
                ):
                    hints.append(f"「{alias}」可能是「{term}」")
                    matched.add(key)
        for term, aliases, context in self._rules:
            if context and not any(word in evidence for word in context):
                continue
            for key, alias in aliases:
                if key in normalized and key not in matched and key != _normalize(term):
                    hints.append(f"「{alias}」可能是「{term}」")
                    break
        return hints

    async def on_event(self, ctx: SessionContext, event: Event) -> None:
        payload = event.payload
        onset = payload["t_session"]
        history = self._recent.setdefault(payload["track"], deque(maxlen=16))
        recent = "\n".join(text for t, text in history if 0 <= onset - t <= 30)
        hints = self.suggest(payload["text"], recent=recent, corrections=ctx.states.get(self.id))
        history.append((onset, payload["text"][-512:]))
        if not hints:
            return
        minutes, seconds = divmod(int(payload["t_session"]), 60)
        await ctx.emit_card(
            plugin=self.id,
            kind="suggestion",
            card_id=f"glossary-{payload['seg_id']}",
            title=f"术语候选 · {payload['track']} · {minutes:02d}:{seconds:02d}",
            body="\n\n".join(hints),
        )
