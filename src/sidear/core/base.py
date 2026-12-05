"""The 3 single-path plugin ABCs (Source, Processor, Sink) and SidearRuntime."""

from __future__ import annotations

import asyncio
import logging
from abc import ABC, abstractmethod
from typing import Self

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
        self._source_tasks: list[asyncio.Task[None]] = []
        self._started_processors: list[Processor] = []
        self._started_sinks: list[Sink] = []
        self._sources_started = False
        self._started = False
        self._flushed_seq: int | None = None

    def _require_stopped(self, kind: str) -> None:
        if self._started:
            raise RuntimeError(f"Cannot add {kind} after SidearRuntime.start()")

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
    ) -> None:
        async def _handler(event: Event) -> None:
            await subscriber.on_event(self.ctx, event)

        self.ctx.bus.subscribe(
            subscriber.subscribes,
            _handler,
            gate=gate,
            name=f"{prefix}:{subscriber.id}",
        )

    async def start(self) -> None:
        if self._started:
            return
        self._started = True
        self._flushed_seq = None
        self._started_processors.clear()
        self._started_sinks.clear()
        self._sources_started = False

        try:
            for processor in self._processors:
                self._wire_subscriber(processor, gate=processor.gate, prefix="proc")
            for sink in self._sinks:
                self._wire_subscriber(sink, gate=GatePolicy(), prefix="sink")

            self.ctx.bus.start()

            for processor in self._processors:
                await processor.start(self.ctx)
                self._started_processors.append(processor)
            for sink in self._sinks:
                await sink.start(self.ctx)
                self._started_sinks.append(sink)

            self._sources_started = True
            self._source_tasks = [
                asyncio.create_task(source.run(self.ctx), name=f"sidear-src-{source.id}")
                for source in self._sources
            ]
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
        if self._source_tasks:
            tasks = list(self._source_tasks)
            await asyncio.gather(*tasks)
            self._source_tasks = [task for task in self._source_tasks if not task.done()]
        await self.ctx.bus.drain(timeout=drain_timeout)
        await self.flush_all()
        await self.ctx.bus.drain(timeout=drain_timeout)
        self._flushed_seq = self.ctx.bus.last_seq

    async def _drain_quietly(self, timeout: float, phase: str) -> None:
        try:
            await self.ctx.bus.drain(timeout=timeout)
        except TimeoutError:
            logger.warning("EventBus.drain() timed out %s during stop()", phase)

    async def stop(self, *, drain_timeout: float = 30.0) -> None:
        if not self._started:
            await self.ctx.close()
            return
        self._started = False

        # (1) Stop sources and cancel/await source tasks.
        sources_started = self._sources_started
        self._sources_started = False
        if sources_started:
            for source in self._sources:
                try:
                    await source.stop()
                except Exception:
                    logger.exception("Error stopping source %s", source.id)

        for task in self._source_tasks:
            if not task.done():
                task.cancel()
        if self._source_tasks:
            await asyncio.gather(*self._source_tasks, return_exceptions=True)
        self._source_tasks.clear()

        # (2) Flush processors while EventBus and sinks are still live, then drain.
        if sources_started and self._flushed_seq != self.ctx.bus.last_seq:
            await self._drain_quietly(drain_timeout, "before flush")
            await self.flush_all()
        await self._drain_quietly(drain_timeout, "after flush")

        # (3) Stop EventBus so no GateRunner can invoke stopped processors/sinks.
        await self.ctx.bus.stop()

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

        # (5) Clear/close AudioRingBuffer and opt-in WAV writers.
        self.ctx.audio.close()

    async def run_until_complete(self, *, drain_timeout: float = 30.0) -> None:
        """Start runtime, wait for all sources to finish, flush, drain bus, and shut down."""
        try:
            await self.start()
            await self.wait_sources_and_flush(drain_timeout=drain_timeout)
        finally:
            await self.stop(drain_timeout=drain_timeout)
