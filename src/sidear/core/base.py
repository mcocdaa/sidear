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
        self._subscriptions: list[Subscription] = []
        self._source_tasks: list[asyncio.Task[None]] = []
        self._started = False
        self._flushed_seq: int | None = None

    def add_source(self, source: Source) -> Self:
        if self._started:
            raise RuntimeError("Cannot add source after SidearRuntime.start()")
        self._sources.append(source)
        return self

    def add_processor(self, processor: Processor) -> Self:
        if self._started:
            raise RuntimeError("Cannot add processor after SidearRuntime.start()")
        self._processors.append(processor)
        return self

    def add_sink(self, sink: Sink) -> Self:
        if self._started:
            raise RuntimeError("Cannot add sink after SidearRuntime.start()")
        self._sinks.append(sink)
        return self

    def _wire_processor(self, processor: Processor) -> None:
        async def _handler(event: Event) -> None:
            await processor.on_event(self.ctx, event)

        sub = self.ctx.bus.subscribe(
            processor.subscribes,
            _handler,
            gate=processor.gate,
            name=f"proc:{processor.id}",
        )
        self._subscriptions.append(sub)

    def _wire_sink(self, sink: Sink) -> None:
        async def _handler(event: Event) -> None:
            await sink.on_event(self.ctx, event)

        sub = self.ctx.bus.subscribe(
            sink.subscribes,
            _handler,
            gate=GatePolicy(),
            name=f"sink:{sink.id}",
        )
        self._subscriptions.append(sub)

    def _spawn_source(self, source: Source) -> None:
        task = asyncio.create_task(source.run(self.ctx), name=f"sidear-src-{source.id}")
        self._source_tasks.append(task)

    async def start(self) -> None:
        if self._started:
            return
        self._started = True
        self._flushed_seq = None

        for processor in self._processors:
            self._wire_processor(processor)
        for sink in self._sinks:
            self._wire_sink(sink)

        self.ctx.bus.start()

        for processor in self._processors:
            await processor.start(self.ctx)
        for sink in self._sinks:
            await sink.start(self.ctx)

        for source in self._sources:
            self._spawn_source(source)

    async def flush_all(self) -> None:
        """Flush all processors while the EventBus and sinks are still live."""
        for processor in self._processors:
            try:
                await processor.flush(self.ctx)
            except Exception:
                logger.exception("Error flushing processor %s", processor.id)

    async def wait_sources_and_flush(self, *, drain_timeout: float = 30.0) -> None:
        """Await source tasks, drain pending events, flush processors, and drain again.

        Leaves the runtime running so callers (e.g. ``sidear replay --serve --hold``)
        can continue serving live HTTP/WS/MCP traffic after replay finishes.
        """
        if self._source_tasks:
            tasks = list(self._source_tasks)
            self._source_tasks.clear()
            await asyncio.gather(*tasks)
        await self.ctx.bus.drain(timeout=drain_timeout)
        await self.flush_all()
        await self.ctx.bus.drain(timeout=drain_timeout)
        self._flushed_seq = self.ctx.bus.last_seq

    async def stop(self, *, drain_timeout: float = 30.0) -> None:
        if not self._started:
            await self.ctx.close()
            return
        self._started = False

        # (1) Stop sources and cancel/await source tasks.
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

        # (2) Flush processors while EventBus and sinks are still live.
        if self._flushed_seq != self.ctx.bus.last_seq:
            try:
                await self.ctx.bus.drain(timeout=drain_timeout)
            except TimeoutError:
                logger.warning("EventBus.drain() timed out before flush during stop()")
            await self.flush_all()

        # (3) Drain events emitted during flush before stopping the bus.
        try:
            await self.ctx.bus.drain(timeout=drain_timeout)
        except TimeoutError:
            logger.warning("EventBus.drain() timed out after flush during stop()")

        # (4) Stop EventBus so no GateRunner can invoke stopped processors/sinks.
        await self.ctx.bus.stop()

        # (5) Stop processors and sinks after all event delivery has ceased.
        for processor in reversed(self._processors):
            try:
                await processor.stop(self.ctx)
            except Exception:
                logger.exception("Error stopping processor %s", processor.id)

        for sink in reversed(self._sinks):
            try:
                await sink.stop(self.ctx)
            except Exception:
                logger.exception("Error stopping sink %s", sink.id)

        self._subscriptions.clear()

        # (6) Clear/close AudioRingBuffer and opt-in WAV writers.
        self.ctx.audio.close()

    async def run_until_complete(self, *, drain_timeout: float = 30.0) -> None:
        """Start runtime, wait for all sources to finish, flush, drain bus, and shut down."""
        await self.start()
        try:
            await self.wait_sources_and_flush(drain_timeout=drain_timeout)
        finally:
            await self.stop(drain_timeout=drain_timeout)
