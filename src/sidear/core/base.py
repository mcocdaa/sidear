"""The 3 single-path plugin ABCs (Source, Processor, Sink) and SidearRuntime."""

from __future__ import annotations

import asyncio
import logging
from abc import ABC, abstractmethod
from typing import Self

from sidear.core.bus import Subscription
from sidear.core.models import Event, EventType, GatePolicy
from sidear.core.session import SessionContext

logger = logging.getLogger(__name__)


class Source(ABC):
    """Input source pushing 16 kHz mono PCM16LE chunks into Sidear Core."""

    id: str = "source"

    @abstractmethod
    async def run(self, ctx: SessionContext) -> None:
        """Stream audio via ``await ctx.push_audio(...)`` and finish with ``ctx.end_track(...)``."""

    async def stop(self) -> None:
        """Optional cooperative stop hook."""
        return None


class Processor(ABC):
    """Event-driven processor gated uniformly by ``GatePolicy``."""

    id: str
    subscribes: tuple[EventType | str, ...] = ()
    gate: GatePolicy = GatePolicy()

    async def start(self, ctx: SessionContext) -> None:
        """Optional lifecycle hook invoked before events start flowing."""
        return None

    @abstractmethod
    async def on_event(self, ctx: SessionContext, event: Event) -> None:
        """Handle a single gated event and optionally emit derived events via ``ctx``."""

    async def flush(self, ctx: SessionContext) -> None:
        """Optional hook called at source EOF while bus and sinks are still live."""
        return None

    async def stop(self, ctx: SessionContext) -> None:
        """Optional lifecycle hook invoked on shutdown."""
        return None


class Sink(ABC):
    """Read-only consumer/presenter subscribing to core events."""

    id: str = "sink"
    subscribes: tuple[EventType | str, ...] = ()

    async def start(self, ctx: SessionContext) -> None:
        """Optional lifecycle hook invoked before events start flowing."""
        return None

    @abstractmethod
    async def on_event(self, ctx: SessionContext, event: Event) -> None:
        """Consume an event for display, playback, or archiving."""

    async def stop(self, ctx: SessionContext) -> None:
        """Optional lifecycle hook invoked on shutdown."""
        return None


class SidearRuntime:
    """Lifecycle orchestrator wiring Sources, Processors, and Sinks onto one SessionContext."""

    def __init__(self, ctx: SessionContext | None = None) -> None:
        self.ctx = ctx or SessionContext()
        self._sources: list[Source] = []
        self._processors: list[Processor] = []
        self._sinks: list[Sink] = []
        self._source_task_map: dict[int, asyncio.Task[None]] = {}
        self._processor_subs: dict[int, Subscription] = {}
        self._sink_subs: dict[int, Subscription] = {}
        self._started_processors: list[Processor] = []
        self._started_sinks: list[Sink] = []
        self._sources_started = False
        self._started = False
        self._closed = False
        self._flushed_seq: int | None = None

    @property
    def _source_tasks(self) -> list[asyncio.Task[None]]:
        return list(self._source_task_map.values())

    def _require_stopped(self, kind: str) -> None:
        if self._closed:
            raise RuntimeError(f"Cannot add {kind} after SidearRuntime.stop()")
        if self._started:
            raise RuntimeError(f"Cannot add {kind} after SidearRuntime.start()")

    def _require_open(self) -> None:
        if self._closed:
            raise RuntimeError("SidearRuntime is closed")

    def add_source(self, source: Source) -> Self:
        self._require_stopped("source")
        self._sources.append(source)
        return self

    def add_processor(self, processor: Processor) -> Self:
        self._require_stopped("processor")
        self._processors.append(processor)
        return self

    def add_sink(self, sink: Sink) -> Self:
        self._require_stopped("sink")
        self._sinks.append(sink)
        return self

    def _wire_subscriber(
        self,
        subscriber: Processor | Sink,
        *,
        gate: GatePolicy,
        prefix: str,
    ) -> Subscription:
        async def _handler(event: Event) -> None:
            await subscriber.on_event(self.ctx, event)

        return self.ctx.bus.subscribe(
            subscriber.subscribes,
            _handler,
            gate=gate,
            name=f"{prefix}:{subscriber.id}",
        )

    @staticmethod
    def _find_plugin[T: (Source, Processor, Sink)](items: list[T], target: T | str) -> T | None:
        if isinstance(target, str):
            return next((item for item in items if item.id == target), None)
        return next((item for item in items if item is target), None)

    @property
    def processors(self) -> tuple[Processor, ...]:
        """Currently attached processors, in attachment order."""
        return tuple(self._processors)

    @property
    def sinks(self) -> tuple[Sink, ...]:
        return tuple(self._sinks)

    def list_plugins(self) -> dict[str, list[str]]:
        """Return currently attached plugin IDs grouped by role."""
        return {
            "sources": [s.id for s in self._sources],
            "processors": [p.id for p in self._processors],
            "sinks": [k.id for k in self._sinks],
        }

    async def attach_processor(self, processor: Processor) -> Processor:
        """Attach a processor before or after ``start()`` (starts & subscribes live if running)."""
        self._require_open()
        if any(p is processor for p in self._processors):
            raise ValueError(f"Processor already attached: {processor.id!r}")
        if self._started:
            await processor.start(self.ctx)
            sub = self._wire_subscriber(processor, gate=processor.gate, prefix="proc")
            if sub.subscribes:
                sub.runner.start()
            self._processors.append(processor)
            self._started_processors.append(processor)
            self._processor_subs[id(processor)] = sub
        else:
            self._processors.append(processor)
        return processor

    async def detach_processor(
        self, processor_or_id: Processor | str, *, flush: bool = True
    ) -> bool:
        """Detach a processor by instance or ``id`` (unsubscribes, flushes, and stops)."""
        proc = self._find_plugin(self._processors, processor_or_id)
        if proc is None:
            return False
        self._processors = [p for p in self._processors if p is not proc]
        if self._started:
            sub = self._processor_subs.pop(id(proc), None)
            if sub is not None:
                await sub.unsubscribe()
            was_started = any(p is proc for p in self._started_processors)
            self._started_processors = [p for p in self._started_processors if p is not proc]
            if was_started:
                try:
                    if flush:
                        try:
                            await proc.flush(self.ctx)
                        except Exception:
                            logger.exception("Error flushing processor %s during detach", proc.id)
                finally:
                    await proc.stop(self.ctx)
        return True

    async def attach_sink(self, sink: Sink) -> Sink:
        """Attach a sink before or after ``start()`` (starts & subscribes live if running)."""
        self._require_open()
        if any(k is sink for k in self._sinks):
            raise ValueError(f"Sink already attached: {sink.id!r}")
        if self._started:
            await sink.start(self.ctx)
            sub = self._wire_subscriber(sink, gate=GatePolicy(), prefix="sink")
            if sub.subscribes:
                sub.runner.start()
            self._sinks.append(sink)
            self._started_sinks.append(sink)
            self._sink_subs[id(sink)] = sub
        else:
            self._sinks.append(sink)
        return sink

    async def detach_sink(self, sink_or_id: Sink | str) -> bool:
        """Detach a sink by instance or ``id`` (unsubscribes and stops if running)."""
        sink = self._find_plugin(self._sinks, sink_or_id)
        if sink is None:
            return False
        self._sinks = [k for k in self._sinks if k is not sink]
        if self._started:
            sub = self._sink_subs.pop(id(sink), None)
            if sub is not None:
                await sub.unsubscribe()
            was_started = any(k is sink for k in self._started_sinks)
            self._started_sinks = [k for k in self._started_sinks if k is not sink]
            if was_started:
                await sink.stop(self.ctx)
        return True

    async def attach_source(self, source: Source) -> Source:
        """Attach a source before or after ``start()`` (spawns task immediately if running)."""
        self._require_open()
        if any(s is source for s in self._sources):
            raise ValueError(f"Source already attached: {source.id!r}")
        self._sources.append(source)
        if self._started:
            self._sources_started = True
            self._source_task_map[id(source)] = asyncio.create_task(
                source.run(self.ctx), name=f"sidear-src-{source.id}"
            )
        return source

    async def detach_source(self, source_or_id: Source | str, *, stop_timeout: float = 0.2) -> bool:
        """Detach and stop a source by instance or ``id``."""
        source = self._find_plugin(self._sources, source_or_id)
        if source is None:
            return False
        self._sources = [s for s in self._sources if s is not source]
        task = self._source_task_map.pop(id(source), None)
        if self._started:
            try:
                await source.stop()
            finally:
                if task is not None:
                    if not task.done() and stop_timeout > 0:
                        await asyncio.wait({task}, timeout=stop_timeout)
                    if not task.done():
                        task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
        return True

    async def start(self) -> None:
        if self._closed:
            raise RuntimeError("Cannot restart a closed SidearRuntime")
        if self._started:
            return
        self._started = True
        self._flushed_seq = None
        self._started_processors.clear()
        self._started_sinks.clear()
        self._processor_subs.clear()
        self._sink_subs.clear()
        self._sources_started = False

        try:
            for processor in list(self._processors):
                await processor.start(self.ctx)
                self._started_processors.append(processor)
            for sink in list(self._sinks):
                await sink.start(self.ctx)
                self._started_sinks.append(sink)

            for processor in list(self._processors):
                self._processor_subs[id(processor)] = self._wire_subscriber(
                    processor, gate=processor.gate, prefix="proc"
                )
            for sink in list(self._sinks):
                self._sink_subs[id(sink)] = self._wire_subscriber(
                    sink, gate=GatePolicy(), prefix="sink"
                )

            self.ctx.bus.start()

            self._sources_started = True
            for source in list(self._sources):
                self._source_task_map[id(source)] = asyncio.create_task(
                    source.run(self.ctx), name=f"sidear-src-{source.id}"
                )
        except BaseException:
            await self.stop()
            raise

    async def flush_all(self) -> None:
        """Flush all started processors while the EventBus and sinks are still live."""
        for processor in list(self._started_processors):
            try:
                await processor.flush(self.ctx)
            except Exception:
                logger.exception("Error flushing processor %s", processor.id)

    async def wait_sources_and_flush(self, *, drain_timeout: float = 30.0) -> None:
        """Await source tasks, drain pending events, flush processors, and drain again.

        Leaves the runtime running so callers (e.g. ``sidear serve --replay --hold``)
        can continue serving live HTTP/WS/MCP traffic after replay finishes.
        """
        if self._source_task_map:
            items = list(self._source_task_map.items())
            await asyncio.gather(*(task for _, task in items))
            for key, task in items:
                if task.done() and self._source_task_map.get(key) is task:
                    self._source_task_map.pop(key, None)
        await self.ctx.bus.drain(timeout=drain_timeout)
        await self.flush_all()
        await self.ctx.bus.drain(timeout=drain_timeout)
        self._flushed_seq = self.ctx.bus.last_seq

    async def _drain_quietly(self, timeout: float, phase: str) -> None:
        try:
            await self.ctx.bus.drain(timeout=timeout)
        except TimeoutError:
            logger.warning("EventBus.drain() timed out %s during stop()", phase)

    async def stop(self, *, drain_timeout: float = 30.0, source_stop_timeout: float = 0.2) -> None:
        if not self._started:
            self._closed = True
            await self.ctx.close()
            return
        self._started = False
        self._closed = True

        # (1) Stop sources, give brief cooperative wait, then cancel any stragglers.
        sources_started = self._sources_started
        self._sources_started = False
        if sources_started:
            for source in list(self._sources):
                try:
                    await source.stop()
                except Exception:
                    logger.exception("Error stopping source %s", source.id)

        pending_tasks = [task for task in self._source_task_map.values() if not task.done()]
        if pending_tasks and source_stop_timeout > 0:
            await asyncio.wait(pending_tasks, timeout=source_stop_timeout)
        for task in pending_tasks:
            if not task.done():
                task.cancel()
        if self._source_task_map:
            await asyncio.gather(*self._source_task_map.values(), return_exceptions=True)
        self._source_task_map.clear()

        # (2) Flush processors while EventBus and sinks are still live, then drain.
        if sources_started and self._flushed_seq != self.ctx.bus.last_seq:
            await self._drain_quietly(drain_timeout, "before flush")
            await self.flush_all()
        await self._drain_quietly(drain_timeout, "after flush")

        # (3) Stop EventBus so no GateRunner can invoke stopped processors/sinks.
        await self.ctx.bus.stop()
        self._processor_subs.clear()
        self._sink_subs.clear()

        # (4) Stop started processors and sinks after all event delivery has ceased.
        for processor in reversed(self._started_processors):
            try:
                await processor.stop(self.ctx)
            except Exception:
                logger.exception("Error stopping processor %s", processor.id)
        self._started_processors.clear()
        for sink in reversed(self._started_sinks):
            try:
                await sink.stop(self.ctx)
            except Exception:
                logger.exception("Error stopping sink %s", sink.id)
        self._started_sinks.clear()

        # (5) Close MediaStore and AudioRingBuffer (cancels active streams & closes WAVs).
        self.ctx.media.close()
        self.ctx.audio.close()

    async def run_until_complete(self, *, drain_timeout: float = 30.0) -> None:
        """Start runtime, wait for all sources to finish, flush, drain bus, and shut down."""
        try:
            await self.start()
            await self.wait_sources_and_flush(drain_timeout=drain_timeout)
        finally:
            await self.stop(drain_timeout=drain_timeout)
