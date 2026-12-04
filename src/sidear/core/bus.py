"""Append-only EventBus with unified GateRunner (cooldown + single-flight coalescing)."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable
from dataclasses import dataclass

from sidear.core.models import Event, EventType, GatePolicy

logger = logging.getLogger(__name__)

EventHandler = Callable[[Event], Awaitable[None]]


class GateRunner:
    """Executes an async event handler under a GatePolicy.

    - ``min_chars`` / ``predicate`` filter events synchronously on submission.
    - ``single_flight=True`` guarantees at most one concurrent invocation and
      coalesces any events arriving while busy (or during cooldown) down to the
      latest pending event so slow processors never build up a queue backlog.
    - ``single_flight=False`` delivers passing events in FIFO order, optionally
      rate-limited by leading-edge ``cooldown_ms``.
    """

    def __init__(
        self,
        handler: EventHandler,
        policy: GatePolicy | None = None,
        *,
        name: str = "subscriber",
    ) -> None:
        self.handler = handler
        self.policy = policy or GatePolicy()
        self.name = name

        self._closed = False
        self._in_flight = False
        self._last_run_mono = -math.inf
        self._task: asyncio.Task[None] | None = None
        self._idle_event = asyncio.Event()
        self._idle_event.set()

        # Single-flight coalescing slot
        self._pending: Event | None = None
        self._wakeup = asyncio.Event()

        # FIFO queue for non-single-flight subscribers
        self._queue: asyncio.Queue[Event | None] = asyncio.Queue()

    def is_idle(self) -> bool:
        if self._in_flight:
            return False
        if self.policy.single_flight:
            return self._pending is None
        return self._queue.empty()

    def start(self) -> None:
        if self._closed or self._task is not None:
            return
        coro = self._run_single_flight() if self.policy.single_flight else self._run_fifo()
        self._task = asyncio.create_task(coro, name=f"sidear-gate-{self.name}")

    def submit(self, event: Event) -> bool:
        """Apply policy filters and schedule ``event``. Returns True if accepted."""
        if self._closed:
            return False
        if not self._passes_filters(event):
            return False

        self.start()

        if self.policy.single_flight:
            self._pending = event
            self._idle_event.clear()
            self._wakeup.set()
            return True

        if self.policy.cooldown_ms > 0:
            now = time.monotonic()
            if (now - self._last_run_mono) * 1000.0 < self.policy.cooldown_ms:
                return False
            self._last_run_mono = now

        self._idle_event.clear()
        self._queue.put_nowait(event)
        return True

    def _passes_filters(self, event: Event) -> bool:
        if self.policy.min_chars > 0:
            text = str(event.payload.get("text", "")).strip()
            if len(text) < self.policy.min_chars:
                return False
        return not (self.policy.predicate is not None and not self.policy.predicate(event))

    async def _run_single_flight(self) -> None:
        cooldown_s = self.policy.cooldown_ms / 1000.0
        try:
            while not self._closed:
                await self._wakeup.wait()
                self._wakeup.clear()
                while not self._closed and self._pending is not None:
                    if cooldown_s > 0.0:
                        remaining = cooldown_s - (time.monotonic() - self._last_run_mono)
                        if remaining > 0.0:
                            await asyncio.sleep(remaining)
                            if self._closed:
                                return

                    event = self._pending
                    self._pending = None
                    if event is None:
                        break

                    self._in_flight = True
                    self._last_run_mono = time.monotonic()
                    try:
                        await self.handler(event)
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        logger.exception(
                            "GateRunner(%s) failed on seq=%s type=%s",
                            self.name,
                            event.seq,
                            event.type,
                        )
                    finally:
                        self._in_flight = False
                        if self._pending is None:
                            self._idle_event.set()
        except asyncio.CancelledError:
            pass
        finally:
            self._in_flight = False
            self._pending = None
            self._idle_event.set()

    async def _run_fifo(self) -> None:
        try:
            while not self._closed:
                event = await self._queue.get()
                if event is None:
                    self._queue.task_done()
                    break
                self._in_flight = True
                try:
                    await self.handler(event)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception(
                        "GateRunner(%s) failed on seq=%s type=%s",
                        self.name,
                        event.seq,
                        event.type,
                    )
                finally:
                    self._in_flight = False
                    self._queue.task_done()
                    if self._queue.empty():
                        self._idle_event.set()
        except asyncio.CancelledError:
            pass
        finally:
            self._in_flight = False
            self._idle_event.set()

    async def wait_idle(self) -> None:
        if not self.is_idle():
            await self._idle_event.wait()

    async def stop(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._pending = None
        self._wakeup.set()
        if not self.policy.single_flight:
            self._queue.put_nowait(None)
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        self._idle_event.set()


@dataclass
class Subscription:
    """Handle returned by ``EventBus.subscribe``."""

    subscribes: frozenset[str]
    runner: GateRunner
    _unsubscribe: Callable[[Subscription], None]

    def matches(self, event_type: EventType | str) -> bool:
        if not self.subscribes:
            return False
        return "*" in self.subscribes or str(event_type) in self.subscribes

    async def unsubscribe(self) -> None:
        self._unsubscribe(self)
        await self.runner.stop()


@dataclass(eq=False)
class _StreamSubscriber:
    """Bounded async event stream subscription with optional event-type filtering."""

    queue: asyncio.Queue[Event | None]
    event_types: frozenset[str] | None
    include_audio: bool

    def matches(self, event_type: EventType | str) -> bool:
        et = str(event_type)
        if self.event_types is None:
            return self.include_audio or et != EventType.AUDIO_CHUNK
        if not self.event_types:
            return False
        if et in self.event_types:
            return True
        if "*" in self.event_types:
            return self.include_audio or et != EventType.AUDIO_CHUNK
        return False

    def push(self, event: Event) -> None:
        if self.queue.full():
            with contextlib.suppress(asyncio.QueueEmpty):
                self.queue.get_nowait()
        with contextlib.suppress(asyncio.QueueFull):
            self.queue.put_nowait(event)

    def close(self) -> None:
        if self.queue.full():
            with contextlib.suppress(asyncio.QueueEmpty):
                self.queue.get_nowait()
        with contextlib.suppress(asyncio.QueueFull):
            self.queue.put_nowait(None)


class EventBus:
    """Append-only monotonic event log with gated async subscribers and live streams."""

    def __init__(
        self,
        *,
        max_log: int = 10_000,
        on_publish: Callable[[Event], None] | None = None,
    ) -> None:
        self._max_log = max_log
        self._on_publish = on_publish
        self._seq = 0
        self._log: list[Event] = []
        self._subs: list[Subscription] = []
        self._streams: set[_StreamSubscriber] = set()
        self._closed = False

    @property
    def last_seq(self) -> int:
        return self._seq

    def history(self, *, since_seq: int = 0) -> list[Event]:
        if since_seq <= 0:
            return list(self._log)
        return [ev for ev in self._log if ev.seq > since_seq]

    def subscribe(
        self,
        subscribes: Iterable[EventType | str],
        handler: EventHandler,
        *,
        gate: GatePolicy | None = None,
        name: str = "subscriber",
    ) -> Subscription:
        event_types = frozenset(str(t) for t in subscribes)
        runner = GateRunner(handler, gate, name=name)
        sub = Subscription(
            subscribes=event_types,
            runner=runner,
            _unsubscribe=self._remove_sub,
        )
        self._subs.append(sub)
        return sub

    def _remove_sub(self, sub: Subscription) -> None:
        if sub in self._subs:
            self._subs.remove(sub)

    def publish(self, event: Event) -> Event:
        """Atomically validate/project, commit monotonic ``seq``, log, and dispatch."""
        if self._closed:
            raise RuntimeError("EventBus is closed")

        next_seq = self._seq + 1
        event.seq = next_seq

        if self._on_publish is not None:
            try:
                self._on_publish(event)
            except Exception:
                event.seq = 0
                raise

        self._seq = next_seq
        if event.type != EventType.AUDIO_CHUNK:
            self._log.append(event)
            if len(self._log) > self._max_log:
                del self._log[: len(self._log) - self._max_log]

        for sub in list(self._subs):
            if sub.matches(event.type):
                sub.runner.submit(event)

        for stream in list(self._streams):
            if stream.matches(event.type):
                stream.push(event)

        return event

    async def subscribe_stream(
        self,
        *,
        since_seq: int = 0,
        event_types: Iterable[EventType | str] | None = None,
        include_audio: bool = False,
        max_queue: int = 512,
    ) -> AsyncIterator[Event]:
        """Yield matching historical events after ``since_seq`` followed by live events."""
        if max_queue < 1:
            raise ValueError("max_queue must be >= 1")
        allowed = None if event_types is None else frozenset(str(t) for t in event_types)
        stream = _StreamSubscriber(
            queue=asyncio.Queue(maxsize=max_queue),
            event_types=allowed,
            include_audio=include_audio,
        )
        self._streams.add(stream)
        last_sent = since_seq
        try:
            for ev in self.history(since_seq=since_seq):
                if not stream.matches(ev.type):
                    continue
                last_sent = ev.seq
                yield ev
            while not self._closed:
                ev = await stream.queue.get()
                if ev is None:
                    break
                if ev.seq <= last_sent:
                    continue
                last_sent = ev.seq
                yield ev
        finally:
            self._streams.discard(stream)

    def start(self) -> None:
        for sub in list(self._subs):
            if sub.subscribes:
                sub.runner.start()

    async def drain(self, *, timeout: float | None = 30.0) -> None:
        """Wait until all subscribers finish all queued, in-flight, and cascading events."""
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            seq_before = self.last_seq
            busy = [sub.runner for sub in list(self._subs) if not sub.runner.is_idle()]
            if not busy:
                await asyncio.sleep(0)
                if self.last_seq == seq_before and all(s.runner.is_idle() for s in self._subs):
                    return
                continue
            remaining = None if deadline is None else max(0.0, deadline - time.monotonic())
            if remaining == 0.0:
                raise TimeoutError("EventBus.drain() timed out waiting for subscribers")
            await asyncio.wait_for(
                asyncio.gather(*(runner.wait_idle() for runner in busy)),
                timeout=remaining,
            )

    async def stop(self) -> None:
        if self._closed:
            return
        self._closed = True
        for stream in list(self._streams):
            stream.close()
        await asyncio.gather(*(sub.runner.stop() for sub in list(self._subs)))
        self._subs.clear()
