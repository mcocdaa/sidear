"""Live MCP transport adapter exposing Sidear sessions to external CLI agents."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator
from typing import Any, Literal

from fastapi import FastAPI
from mcp.server.mcpserver import MCPServer
from starlette.applications import Starlette

from sidear import __version__
from sidear.core.session import SessionContext, SessionManager


class McpBridge:
    """External Live MCP transport adapter over ``SessionManager``.

    Sibling to ``sidear.server`` (not a ``Processor``): exposes live transcripts,
    speakers, rolling states, and context documents over Streamable HTTP (``/mcp``)
    or stdio transport. All mutations flow back onto the single-path ``EventBus``.
    """

    def __init__(
        self,
        sessions: SessionManager,
        *,
        default_session_id: str = "default",
        server_name: str = "sidear",
    ) -> None:
        if not isinstance(sessions, SessionManager):
            raise TypeError("McpBridge requires a SessionManager")
        self.sessions = sessions
        self.default_session_id = default_session_id
        self.mcp = MCPServer(
            name=server_name,
            version=__version__,
            instructions=(
                "Live Sidear meeting/audio session bridge. Read transcripts, speakers, "
                "user inputs, rolling states, and context documents, and publish structured "
                "updates via session_patch_state, session_emit_card, session_update_speaker, "
                "or session_emit_media."
            ),
        )
        self._register_tools()

    def _get_session(self, session_id: str | None = None) -> SessionContext:
        sid = (session_id or self.default_session_id).strip() or self.default_session_id
        ctx = self.sessions.get(sid)
        if ctx is None:
            active = self.sessions.list_ids()
            available = ", ".join(active) if active else "none"
            raise ValueError(f"Session not found: {sid} (active sessions: {available})")
        return ctx

    def _register_tools(self) -> None:
        @self.mcp.tool()
        async def session_get_transcript(
            session_id: str | None = None,
            final_only: bool = True,
            limit: int = 50,
            speaker_id: str | None = None,
            since_seq: int | None = None,
            query: str | None = None,
            recent_sec: int | None = None,
        ) -> dict[str, Any]:
            """Read a transcript window. For live updates set final_only=False,
            recent_sec=120, then pass last_seq as since_seq and upsert by seg_id.
            """
            ctx = self._get_session(session_id)
            return ctx.transcript_payload(
                final_only=final_only,
                limit=limit,
                speaker_id=speaker_id,
                since_seq=since_seq,
                query=query,
                recent_sec=recent_sec,
            )

        @self.mcp.tool()
        async def session_get_speakers(
            session_id: str | None = None,
            include_merged: bool = False,
        ) -> dict[str, Any]:
            """List speaker profiles for a live Sidear session."""
            ctx = self._get_session(session_id)
            speakers = [
                prof.model_dump()
                for prof in ctx.speakers.all_profiles().values()
                if include_merged or prof.merged_into is None
            ]
            return {"session_id": ctx.session_id, "count": len(speakers), "speakers": speakers}

        @self.mcp.tool()
        async def session_get_state(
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
            return {"session_id": ctx.session_id, "states": dict(ctx.states)}

        @self.mcp.tool()
        async def session_get_context(
            session_id: str | None = None,
            name: str | None = None,
        ) -> dict[str, Any]:
            """List attached context docs (name & char count) or read one doc's full text."""
            ctx = self._get_session(session_id)
            if name is not None:
                return {
                    "session_id": ctx.session_id,
                    "name": name,
                    "exists": name in ctx.context_docs,
                    "content": ctx.context_docs.get(name),
                }
            items = list(ctx.context_docs.items())
            return {
                "session_id": ctx.session_id,
                "names": [doc_name for doc_name, _ in items],
                "docs": [{"name": doc_name, "chars": len(text)} for doc_name, text in items],
            }

        @self.mcp.tool()
        async def session_get_inputs(
            session_id: str | None = None,
            limit: int = 50,
        ) -> dict[str, Any]:
            """Read recent interactive user inputs (text or voice) from a live Sidear session."""
            ctx = self._get_session(session_id)
            inputs = [item.model_dump() for item in ctx.get_inputs(limit=limit)]
            return {
                "session_id": ctx.session_id,
                "last_seq": ctx.bus.last_seq,
                "count": len(inputs),
                "inputs": inputs,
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
            ns = namespace.strip()
            if not ns:
                raise ValueError("namespace must be non-empty")
            event = await ctx.patch_state(ns, data, op=op, source=source)
            return {
                "ok": True,
                "session_id": ctx.session_id,
                "seq": event.seq,
                "namespace": ns,
                "op": op,
                "state": ctx.states.get(ns),
            }

        @self.mcp.tool()
        async def session_emit_card(
            title: str,
            body: str,
            kind: str = "insight",
            plugin: str = "mcp",
            ttl_sec: float | None = None,
            card_id: str | None = None,
            reply_to: str | None = None,
            session_id: str | None = None,
        ) -> dict[str, Any]:
            """Emit or upsert (when ``card_id`` is set) a transient companion card (card.emit)."""
            ctx = self._get_session(session_id)
            event = await ctx.emit_card(
                card_id=card_id,
                plugin=plugin,
                kind=kind,
                title=title,
                body=body,
                ttl_sec=ttl_sec,
                reply_to=reply_to,
                source=plugin,
            )
            card = ctx.get_card(str(event.payload["card_id"]))
            return {
                "ok": True,
                "session_id": ctx.session_id,
                "seq": event.seq,
                "card": card.model_dump() if card is not None else None,
            }

        @self.mcp.tool()
        async def session_update_speaker(
            speaker_id: str,
            display_name: str | None = None,
            role: str | None = None,
            color: str | None = None,
            merge_into: str | None = None,
            seg_id: str | None = None,
            session_id: str | None = None,
        ) -> dict[str, Any]:
            """Update speaker metadata, merge/unmerge, or reassign one segment.

            Pass ``seg_id`` to reassign only that transcript segment to ``speaker_id``
            (optionally combined with profile updates). Pass ``role=""`` to clear role
            and ``merge_into=""`` to unmerge; omit to keep unchanged.
            """
            ctx = self._get_session(session_id)
            cleaned_seg = seg_id.strip() if seg_id is not None else ""
            if seg_id is not None and not cleaned_seg:
                raise ValueError("seg_id must be non-empty")
            has_profile_fields = any(
                val is not None for val in (display_name, role, color, merge_into)
            )

            segment_dict: dict[str, Any] | None = None
            resolved_speaker_id = speaker_id
            if cleaned_seg:
                event = await ctx.reassign_segment_speaker(
                    cleaned_seg,
                    speaker_id,
                    source="mcp",
                )
                resolved_speaker_id = str(event.payload.get("speaker_id", speaker_id))
                seg = next((s for s in ctx.segments if s.seg_id == cleaned_seg), None)
                segment_dict = seg.model_dump() if seg is not None else None
                if has_profile_fields:
                    event = await ctx.update_speaker(
                        resolved_speaker_id,
                        name=display_name,
                        role=role,
                        color=color,
                        merge_into=merge_into,
                        source="mcp",
                    )
            else:
                event = await ctx.update_speaker(
                    speaker_id,
                    name=display_name,
                    role=role,
                    color=color,
                    merge_into=merge_into,
                    source="mcp",
                )
                resolved_speaker_id = str(event.payload.get("speaker_id", speaker_id))

            profile = ctx.speakers.get(resolved_speaker_id, resolve_alias=True)
            res: dict[str, Any] = {
                "ok": True,
                "session_id": ctx.session_id,
                "seq": event.seq,
                "speaker": profile.model_dump() if profile is not None else None,
            }
            if cleaned_seg:
                res["segment"] = segment_dict
            return res

        @self.mcp.tool()
        async def session_emit_media(
            session_id: str | None = None,
            text: str | None = None,
            channel: str | None = "default",
            priority: int = 0,
            replace_key: str | None = None,
            interrupt: bool = False,
            reply_to: str | None = None,
            ttl_sec: float | None = None,
            action: Literal["play", "stop"] = "play",
            media_id: str | None = None,
        ) -> dict[str, Any]:
            """Emit a preemptible ``media.out`` play event or stop/cancel active media."""
            ctx = self._get_session(session_id)
            if action == "stop":
                event = await ctx.stop_media(
                    channel=channel,
                    media_id=media_id,
                    source="mcp",
                )
            else:
                cleaned_text = text.strip() if text is not None else ""
                cleaned_id = (media_id or "").strip()
                if not cleaned_text and not cleaned_id:
                    raise ValueError(
                        "session_emit_media(action='play') requires non-empty text or media_id"
                    )
                event = await ctx.emit_media(
                    media_id=cleaned_id or None,
                    action="play",
                    channel=channel or "default",
                    priority=priority,
                    replace_key=replace_key,
                    interrupt=interrupt,
                    text=cleaned_text or None,
                    reply_to=reply_to,
                    ttl_sec=ttl_sec,
                    source="mcp",
                )
            return {
                "ok": True,
                "session_id": ctx.session_id,
                "seq": event.seq,
                "media": event.payload,
            }

    def mount_on(
        self,
        app: FastAPI,
        *,
        path: str = "/mcp",
        host: str = "127.0.0.1",
        json_response: bool = False,
    ) -> Starlette:
        """Mount Streamable HTTP MCP directly onto ``app`` at ``path`` and compose lifespan."""
        sub_app = self.mcp.streamable_http_app(
            streamable_http_path=path,
            host=host,
            json_response=json_response,
        )
        app.router.routes.extend(sub_app.routes)
        orig_lifespan = app.router.lifespan_context

        @contextlib.asynccontextmanager
        async def _combined_lifespan(target_app: FastAPI) -> AsyncGenerator[None, None]:
            async with orig_lifespan(target_app), self.mcp.session_manager.run():
                yield

        app.router.lifespan_context = _combined_lifespan
        app.state.mcp_bridge = self
        return sub_app

    async def run_stdio(self) -> None:
        """Serve MCP over stdio (standard transport for CLI agent subprocess configs)."""
        await self.mcp.run_stdio_async()
