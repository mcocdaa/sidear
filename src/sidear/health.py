"""Universal read-only ASR health monitor emitting deterministic fault alert cards."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from sidear.core.base import Processor, SidearRuntime
    from sidear.core.session import SessionContext

logger = logging.getLogger(__name__)


@dataclass
class _ProcHealthState:
    proc_id: str
    asr_mode: str
    baseline_errors: int = 0
    last_reported_errors: int = 0
    alert_active: bool = False


def _is_monitored_asr(proc: Processor) -> bool:
    mode = getattr(proc, "asr_mode", None)
    if not isinstance(mode, str) or not mode or mode == "mock":
        return False
    if getattr(proc, "handles_health_alerts", False):
        return False
    return isinstance(getattr(proc, "error_count", None), int)


def _final_progress(ctx: SessionContext) -> tuple[int, int]:
    count = 0
    max_seq = 0
    for seg in ctx.segments:
        if seg.is_final:
            count += 1
            if seg.seq > max_seq:
                max_seq = seg.seq
    return count, max_seq


async def _emit_clear(ctx: SessionContext, state: _ProcHealthState) -> None:
    if not state.alert_active:
        return
    state.alert_active = False
    with contextlib.suppress(RuntimeError):
        await ctx.emit_card(
            card_id=f"alert-asr-{state.proc_id}",
            plugin="health",
            kind="error",
            title=f"ASR recovered ({state.asr_mode})",
            body="",
            ttl_sec=0,
            source="health",
        )


async def watch_asr_health(
    ctx: SessionContext,
    runtime: SidearRuntime,
    *,
    poll_interval_sec: float = 2.5,
    error_threshold: int = 2,
) -> None:
    """Poll ASR processors on ``runtime`` and emit/clear fault alert cards via ``card.emit``.

    Observes ``asr_mode`` and ``error_count`` read-only without injecting fake processors
    into ``runtime.processors``. Skips processors with ``handles_health_alerts=True``
    (e.g. ``XfyunASRProcessor``, which emits its own detailed per-track alert cards)
    and mock ASR processors.
    """
    if poll_interval_sec <= 0:
        raise ValueError(f"poll_interval_sec must be positive, got {poll_interval_sec}")
    if error_threshold < 1:
        raise ValueError(f"error_threshold must be >= 1, got {error_threshold}")

    tracked: dict[int, _ProcHealthState] = {}
    last_final_count, last_final_seq = _final_progress(ctx)

    while True:
        await asyncio.sleep(poll_interval_sec)

        final_count, final_seq = _final_progress(ctx)
        new_final = final_count > last_final_count or final_seq > last_final_seq
        last_final_count, last_final_seq = final_count, final_seq

        current = {id(proc): proc for proc in runtime.processors if _is_monitored_asr(proc)}

        for proc_key in list(tracked):
            if proc_key not in current:
                removed = tracked.pop(proc_key)
                await _emit_clear(ctx, removed)

        for proc_key, proc in current.items():
            errors = int(getattr(proc, "error_count", 0))
            mode = str(getattr(proc, "asr_mode", "asr"))
            state = tracked.get(proc_key)
            if state is None:
                state = tracked[proc_key] = _ProcHealthState(proc_id=proc.id, asr_mode=mode)

            if new_final:
                state.baseline_errors = errors
                state.last_reported_errors = errors
                await _emit_clear(ctx, state)
                continue

            delta = errors - state.baseline_errors
            if delta >= error_threshold and (
                not state.alert_active or errors > state.last_reported_errors
            ):
                state.alert_active = True
                state.last_reported_errors = errors
                try:
                    await ctx.emit_card(
                        card_id=f"alert-asr-{proc.id}",
                        plugin="health",
                        kind="error",
                        title=f"ASR fault ({mode})",
                        body=(
                            f"{proc.id} recorded {delta} consecutive error(s) without "
                            f"new finalized transcripts (total errors: {errors})."
                        ),
                        source="health",
                    )
                except RuntimeError:
                    logger.debug("Stopping ASR health monitor: session EventBus closed")
                    return
