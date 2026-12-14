"""Application session orchestration. SessionManager owns the actual runtimes."""

from __future__ import annotations

import asyncio
import contextlib
import re
from collections.abc import AsyncGenerator, Callable
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

from sidear.core.base import SidearRuntime
from sidear.core.session import SessionContext, SessionManager
from sidear.diagnostics import cleanup_loop
from sidear.incident_store import IncidentStore
from sidear.pairing import PairingStore
from sidear.quality import SessionQuality

type ConfigureSession = Callable[[SidearRuntime], None]


class SessionConflict(Exception):
    pass


class SessionStartError(Exception):
    pass


@dataclass(frozen=True)
class SessionInfo:
    mode: str = "none"
    quality: SessionQuality | None = None

    @classmethod
    def live(cls, runtime: SidearRuntime) -> SessionInfo:
        modes = dict.fromkeys(
            mode
            for processor in runtime.processors
            if isinstance(mode := getattr(processor, "asr_mode", None), str) and mode
        )
        return cls(" + ".join(modes) or "none", SessionQuality.find(runtime))

    @property
    def diagnostics(self) -> bool:
        return self.quality is not None and self.quality.diagnostics_enabled


class AppSessions:
    def __init__(
        self,
        manager: SessionManager,
        configure: ConfigureSession | None,
        incidents: IncidentStore | None,
        pairing: PairingStore | None,
    ) -> None:
        self.manager = manager
        self.configure = configure
        self.incidents = incidents
        self.pairing = pairing
        self._starting: set[str] = set()
        self._owned: set[SessionContext] = set()
        self._completed: dict[str, SessionInfo] = {}

    @property
    def capabilities(self) -> dict[str, bool]:
        return {"diagnostics": self.incidents is not None, "pairing": self.pairing is not None}

    @contextlib.asynccontextmanager
    async def lifespan(self) -> AsyncGenerator[None, None]:
        initial = set(self.manager.list_ids())
        cleanup = (
            asyncio.create_task(cleanup_loop(self.incidents))
            if self.incidents is not None
            else None
        )
        try:
            yield
        finally:
            if cleanup:
                cleanup.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await cleanup
            # The outer runtime may already have drained the registry. In either
            # case, an old grant must not survive reuse of a released session ID.
            released = initial.union(ctx.session_id for ctx in self._owned)
            if self.pairing is not None:
                for sid in released.difference(self.manager.list_ids()):
                    await self.pairing.forget_session(sid)
            # In embedded servers, the caller owns any pre-existing sessions.
            for ctx in list(self._owned):
                if self.manager.get(ctx.session_id) is ctx:
                    await self.delete(ctx)
            self._owned.clear()
            self._completed.clear()

    async def create(self, session_id: str | None, *, diagnostics: bool) -> str:
        sid = session_id.strip() if session_id is not None else f"session-{uuid4().hex[:8]}"
        if not sid:
            raise ValueError("session_id must be non-empty")
        if not re.fullmatch(r"[A-Za-z0-9-][A-Za-z0-9._-]{0,95}", sid):
            raise ValueError("Use a short URL-safe session ID")
        if self.manager.has(sid) or sid in self._starting:
            raise SessionConflict(f"Session already exists: {sid}")
        if diagnostics and self.incidents is None:
            raise SessionConflict("The server does not allow incident recording")
        # Reserve the ID without exposing a half-initialized runtime to HTTP, WS or MCP.
        self._starting.add(sid)
        ctx = SessionContext(sid)
        runtime = SidearRuntime(ctx)
        try:
            if self.configure is not None:
                await asyncio.to_thread(self.configure, runtime)
            SessionQuality.attach(runtime, self.incidents if diagnostics else None)
            await runtime.start()
            self.manager.register(ctx)
            self.manager.attach_runtime(sid, runtime)
            self._owned.add(ctx)
        except BaseException as exc:
            await runtime.stop()
            if isinstance(exc, Exception):
                raise SessionStartError("Session initialization failed") from exc
            raise
        finally:
            self._starting.discard(sid)
        return sid

    def info(self, ctx: SessionContext) -> SessionInfo:
        runtime = self.manager.get_runtime(ctx.session_id)
        if runtime is not None:
            return SessionInfo.live(runtime)
        return self._completed.get(ctx.session_id, SessionInfo())

    def snapshot(self, ctx: SessionContext) -> dict[str, Any]:
        snapshot = ctx.snapshot()
        if ctx.ending or self.manager.get_runtime(ctx.session_id) is not None:
            snapshot["status"] = (
                "finished" if ctx.finished else "finishing" if ctx.ending else "running"
            )
            snapshot["asr_mode"] = self.info(ctx).mode
        return snapshot

    def quality(self, ctx: SessionContext) -> dict[str, Any]:
        monitor = self.info(ctx).quality
        if monitor is None:
            return {"diagnostics": False, "tracks": {}, "markers": []}
        return monitor.snapshot()

    def mark(self, ctx: SessionContext, seg_id: str | None) -> dict[str, Any]:
        monitor = self.info(ctx).quality
        if monitor is None:
            raise ValueError("Incident recording is off for this session")
        return monitor.mark(ctx, seg_id)

    async def finish(self, ctx: SessionContext) -> bool:
        sid = ctx.session_id
        if not ctx.ending:
            # Capture before the first await. A disconnected caller can safely retry.
            self._completed[sid] = self.info(ctx)
        await self.manager.finish_session(sid)
        return self.manager.get(sid) is ctx

    async def wait_for_final_snapshot(self, ctx: SessionContext) -> None:
        # Event delivery ends before archives and incident uploads have drained.
        if ctx.ending and not ctx.finished and self.manager.get(ctx.session_id) is ctx:
            await self.manager.finish_session(ctx.session_id)

    async def delete(self, ctx: SessionContext) -> bool:
        sid = ctx.session_id
        if not await self.finish(ctx):
            return False
        # Release viewer grants before the ID can be reused.
        if self.pairing is not None:
            await self.pairing.forget_session(sid)
        if self.manager.get(sid) is not ctx or not await self.manager.close_session(sid):
            return False
        self._completed.pop(sid, None)
        self._owned.discard(ctx)
        return True
