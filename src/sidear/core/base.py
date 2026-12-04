"""The 3 single-path plugin ABCs (Source, Processor, Sink) and SidearRuntime."""

from __future__ import annotations

import asyncio
import logging
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from typing import Self

from sidear.core.bus import Subscription
from sidear.core.models import Event, EventType, GatePolicy
from sidear.core.session import SessionContext

logger = logging.getLogger(__name__)

EmitAudio = Callable[[str, bytes], Awaitable[Event]]


class Source(ABC):
    """Input source pushing 16 kHz mono PCM16LE chunks into Sidear Core."""

    id: str = "source"

    @abstractmethod
    async def run(self, emit_audio: EmitAudio) -> None:
        """Stream audio by calling ``await emit_audio(track, pcm_bytes)``."""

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

    def add_source(self, source: Source) -> Self:
        self._sources.append(source)
        if self._started:
            self._spawn_source(source)
        return self

    def add_processor(self, processor: Processor) -> Self:
        self._processors.append(processor)
        if self._started:
            self._wire_processor(processor)
        return self

    def add_sink(self, sink: Sink) -> Self:
        self._sinks.append(sink)
        if self._started:
            self._wire_sink(sink)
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
        async def _emit_audio(track: str, pcm: bytes) -> Event:
            return await self.ctx.push_audio(track, pcm, source=source.id)

        task = asyncio.create_task(source.run(_emit_audio), name=f"sidear-src-{source.id}")
        self._source_tasks.append(task)

    async def start(self) -> None:
        if self._started:
            return
        self._started = True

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

    async def stop(self) -> None:
        if not self._started:
            await self.ctx.close()
            return
        self._started = False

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
        await self.ctx.close()

    async def run_until_complete(self, *, drain_timeout: float = 30.0) -> None:
        """Start runtime, wait for all sources to finish, flush, drain bus, and shut down."""
        await self.start()
        try:
            if self._source_tasks:
                await asyncio.gather(*self._source_tasks)
            await self.ctx.bus.drain(timeout=drain_timeout)
            for processor in self._processors:
                await processor.flush(self.ctx)
            await self.ctx.bus.drain(timeout=drain_timeout)
        finally:
            await self.stop()
