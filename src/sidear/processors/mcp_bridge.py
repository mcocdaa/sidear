"""Live MCP bridge processor exposing Sidear sessions to external CLI agents."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator
from typing import Any, Literal

from fastapi import FastAPI
from mcp.server.mcpserver import MCPServer
from mcp.server.transport_security import TransportSecuritySettings
from starlette.applications import Starlette

from sidear import __version__
from sidear.core.base import Processor
from sidear.core.models import Event, EventType, GatePolicy
from sidear.core.session import SessionContext, SessionManager


def _coerce_sessions(sessions: SessionManager | SessionContext | None) -> SessionManager:
    if isinstance(sessions, SessionManager):
        return sessions
    manager = SessionManager()
    if isinstance(sessions, SessionContext):
        manager.register(sessions)
    return manager


class McpBridgeProcessor(Processor):
    """Processor that exposes live Sidear SessionContext state over MCP.

    Supports both Streamable HTTP (mountable directly onto FastAPI at ``/mcp``)
    and stdio transport for terminal CLI agents such as ``agy`` and ``codex``.
    All mutations flow back onto the single-path ``EventBus`` via
    ``state.patch`` and ``card.emit``.
    """

    subscribes = (EventType.TRANSCRIPT_FINAL, EventType.SPEAKER_UPDATED)
    gate = GatePolicy()

    def __init__(
        self,
        sessions: SessionManager | SessionContext | None = None,
        *,
        default_session_id: str = "default",
        server_name: str = "sidear",
        processor_id: str = "mcp-bridge",
    ) -> None:
        self.id = processor_id
        self.sessions = _coerce_sessions(sessions)
        if isinstance(sessions, SessionContext):
            default_session_id = sessions.session_id
        self.default_session_id = default_session_id
        self.events_observed = 0
        self.mcp = MCPServer(
            name=server_name,
            version=__version__,
            instructions=(
                "Live Sidear meeting/audio session bridge. Read transcripts, speakers, "
                "rolling states, and context documents, and publish structured updates "
                "via session_patch_state or session_emit_card."
            ),
        )
        self._register_tools()

    def _get_session(self, session_id: str | None = None) -> SessionContext:
        sid = (session_id or self.default_session_id).strip() or self.default_session_id
        return self.sessions.get_or_create(sid)

    def _register_tools(self) -> None:
        @self.mcp.tool()
        def session_get_transcript(
            session_id: str | None = None,
            final_only: bool = True,
            limit: int = 50,
            speaker_id: str | None = None,
        ) -> dict[str, Any]:
            """Read recent transcript segments from a live Sidear session."""
            ctx = self._get_session(session_id)
            segments = ctx.get_segments(
                final_only=final_only,
                limit=limit,
                speaker_id=speaker_id,
            )
            enriched: list[dict[str, Any]] = []
            for seg in segments:
                row = seg.model_dump()
                profile = ctx.speakers.get(seg.speaker_id, resolve_alias=True)
                row["speaker_name"] = profile.name if profile is not None else seg.speaker_id
                row["speaker_role"] = profile.role if profile is not None else None
                enriched.append(row)
            return {
                "session_id": ctx.session_id,
                "count": len(enriched),
                "segments": enriched,
            }

        @self.mcp.tool()
        def session_get_speakers(
            session_id: str | None = None,
            include_merged: bool = False,
        ) -> dict[str, Any]:
            """List speaker profiles for a live Sidear session."""
            ctx = self._get_session(session_id)
            profiles = ctx.speakers.all_profiles()
            speakers = [
                prof.model_dump()
                for prof in profiles.values()
                if include_merged or prof.merged_into is None
            ]
            return {
                "session_id": ctx.session_id,
                "count": len(speakers),
                "speakers": speakers,
            }

        @self.mcp.tool()
        def session_get_state(
            session_id: str | None = None,
            namespace: str | None = None,
        ) -> dict[str, Any]:
            """Read rolling session state cards (all namespaces or one namespace)."""
            ctx = self._get_session(session_id)
            if namespace is not None:
                return {
                    "session_id": ctx.session_id,
                    "namespace": namespace,
                    "exists": namespace in ctx.states,
                    "data": ctx.states.get(namespace),
                }
            return {
                "session_id": ctx.session_id,
                "states": dict(ctx.states),
            }

        @self.mcp.tool()
        def session_get_context(
            session_id: str | None = None,
            name: str | None = None,
        ) -> dict[str, Any]:
            """Read attached read-only session context documents (e.g. resume, rubric)."""
            ctx = self._get_session(session_id)
            if name is not None:
                return {
                    "session_id": ctx.session_id,
                    "name": name,
                    "exists": name in ctx.context_docs,
                    "content": ctx.context_docs.get(name),
                }
            return {
                "session_id": ctx.session_id,
                "names": list(ctx.context_docs),
                "docs": dict(ctx.context_docs),
            }

        @self.mcp.tool()
        async def session_patch_state(
            namespace: str,
            data: Any,
            op: Literal["replace", "merge"] = "merge",
            session_id: str | None = None,
            source: str = "mcp",
        ) -> dict[str, Any]:
            """Patch persistent rolling state on the Sidear EventBus (state.patch)."""
            ctx = self._get_session(session_id)
            event = await ctx.patch_state(namespace, data, op=op, source=source)
            return {
                "ok": True,
                "session_id": ctx.session_id,
                "seq": event.seq,
                "namespace": namespace,
                "op": op,
                "state": ctx.states.get(namespace),
            }

        @self.mcp.tool()
        async def session_emit_card(
            title: str,
            body: str,
            kind: str = "insight",
            plugin: str = "mcp",
            ttl_sec: float | None = None,
            session_id: str | None = None,
        ) -> dict[str, Any]:
            """Emit a transient companion card onto the Sidear EventBus (card.emit)."""
            ctx = self._get_session(session_id)
            event = await ctx.emit_card(
                plugin=plugin,
                kind=kind,
                title=title,
                body=body,
                ttl_sec=ttl_sec,
                source=plugin,
            )
            return {
                "ok": True,
                "session_id": ctx.session_id,
                "seq": event.seq,
                "card": ctx.cards[-1].model_dump(),
            }

    async def start(self, ctx: SessionContext) -> None:
        self.sessions.register(ctx)
        self.default_session_id = ctx.session_id

    async def on_event(self, ctx: SessionContext, event: Event) -> None:
        if self.sessions.get(ctx.session_id) is None:
            self.sessions.register(ctx)
        self.events_observed += 1

    def streamable_http_app(
        self,
        *,
        path: str = "/mcp",
        host: str = "127.0.0.1",
        json_response: bool = False,
        stateless_http: bool = False,
        transport_security: TransportSecuritySettings | None = None,
    ) -> Starlette:
        """Build the Starlette Streamable HTTP ASGI app for this MCP server."""
        return self.mcp.streamable_http_app(
            streamable_http_path=path,
            host=host,
            json_response=json_response,
            stateless_http=stateless_http,
            transport_security=transport_security,
        )

    def mount_on(
        self,
        app: FastAPI,
        *,
        path: str = "/mcp",
        host: str = "127.0.0.1",
        json_response: bool = False,
        stateless_http: bool = False,
        transport_security: TransportSecuritySettings | None = None,
    ) -> Starlette:
        """Mount Streamable HTTP MCP directly onto ``app`` at ``path`` without 307 redirects.

        Also composes ``mcp.session_manager.run()`` into ``app.router.lifespan_context``
        so the Streamable HTTP task group starts and shuts down cleanly with FastAPI.
        """
        sub_app = self.streamable_http_app(
            path=path,
            host=host,
            json_response=json_response,
            stateless_http=stateless_http,
            transport_security=transport_security,
        )
        app.router.routes.extend(sub_app.routes)

        orig_lifespan = app.router.lifespan_context

        @contextlib.asynccontextmanager
        async def _combined_lifespan(target_app: FastAPI) -> AsyncIterator[None]:
            async with orig_lifespan(target_app), self.mcp.session_manager.run():
                yield

        app.router.lifespan_context = _combined_lifespan
        app.state.mcp_bridge = self
        return sub_app

    async def run_stdio(self) -> None:
        """Serve MCP over stdio (standard transport for CLI agent subprocess configs)."""
        await self.mcp.run_stdio_async()
