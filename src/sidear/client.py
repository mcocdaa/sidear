"""Thin HTTP client and text/JSON renderers for querying a running Sidear server."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import time
from typing import Any
from urllib.parse import quote, urlsplit

import httpx

DEFAULT_SERVER_URL = "http://127.0.0.1:8765"
DEFAULT_SESSION_ID = "default"
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})


def normalize_server_url(raw: str) -> str:
    """Normalize an HTTP(S) or WS(S) Sidear server base URL."""
    text = raw.strip().rstrip("/")
    if not text:
        raise ValueError("Server URL must be non-empty.")
    lower = text.lower()
    if lower.startswith("ws://"):
        text = "http://" + text[5:]
    elif lower.startswith("wss://"):
        text = "https://" + text[6:]
    elif "://" not in text:
        text = "http://" + text
    parsed = urlsplit(text)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError(f"Invalid Sidear server URL: {raw!r}")
    return text.rstrip("/")


def _is_loopback_url(url: str) -> bool:
    host = (urlsplit(url).hostname or "").strip().lower()
    return host in _LOOPBACK_HOSTS


def default_server_url() -> str:
    """Resolve default Sidear server URL from SIDEAR_SERVER or SIDEAR_HOST/SIDEAR_PORT."""
    explicit = os.environ.get("SIDEAR_SERVER", "").strip()
    if explicit:
        return normalize_server_url(explicit)
    raw_host = os.environ.get("SIDEAR_HOST", "").strip() or "127.0.0.1"
    if raw_host in ("0.0.0.0", "::", "[::]"):
        host = "127.0.0.1"
    elif ":" in raw_host and not (raw_host.startswith("[") and raw_host.endswith("]")):
        host = f"[{raw_host}]"
    else:
        host = raw_host
    port = os.environ.get("SIDEAR_PORT", "").strip() or "8765"
    return f"http://{host}:{port}"


def default_session_id() -> str:
    """Resolve default Sidear session ID from SIDEAR_SESSION."""
    return os.environ.get("SIDEAR_SESSION", "").strip() or DEFAULT_SESSION_ID


def _extract_error_detail(response: httpx.Response) -> str:
    try:
        payload = response.json()
    except ValueError:
        payload = None
    if isinstance(payload, dict) and "detail" in payload:
        detail = payload["detail"]
        return detail if isinstance(detail, str) else json.dumps(detail, ensure_ascii=False)
    text = response.text.strip()
    return text[:300] if text else response.reason_phrase


class SidearClient:
    """Minimal async HTTP client over Sidear's public REST endpoints."""

    def __init__(
        self,
        server_url: str = DEFAULT_SERVER_URL,
        *,
        timeout: float = 10.0,
        transport: httpx.AsyncBaseTransport | None = None,
        token: str | None = None,
    ) -> None:
        self.base_url = normalize_server_url(server_url)
        self._timeout = timeout
        self._transport = transport
        self._headers = {"Authorization": f"Bearer {token}"} if token else {}

    def _make_client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            base_url=self.base_url,
            timeout=self._timeout,
            headers=self._headers,
            trust_env=not _is_loopback_url(self.base_url),
            transport=self._transport,
        )

    async def _request(
        self,
        method: str,
        path: str,
        *,
        session_id: str | None = None,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
    ) -> httpx.Response:
        async with self._make_client() as client:
            try:
                resp = await client.request(method, path, params=params, json=json_body)
            except httpx.RequestError as exc:
                raise RuntimeError(
                    f"Cannot reach Sidear server at {self.base_url}. Start it with: sidear serve"
                ) from exc
            if resp.status_code == 404 and session_id is not None:
                active = await self._list_sessions_quiet(client)
                if active is not None and session_id not in active:
                    avail = ", ".join(active) if active else "none"
                    raise RuntimeError(
                        f"Session {session_id!r} not found on {self.base_url} "
                        f"(active sessions: {avail}). Pass --session <id>."
                    )
            if resp.status_code >= 400:
                detail = _extract_error_detail(resp)
                raise RuntimeError(
                    f"Sidear server error ({resp.status_code}) on {method} {path}: {detail}"
                )
            return resp

    async def _list_sessions_quiet(self, client: httpx.AsyncClient) -> list[str] | None:
        try:
            resp = await client.get("/api/sessions")
            if resp.status_code == 200:
                data = resp.json()
                sessions = data.get("sessions") if isinstance(data, dict) else None
                if isinstance(sessions, list):
                    return [str(item) for item in sessions]
        except (httpx.RequestError, ValueError):
            return None
        return None

    async def list_sessions(self) -> list[str]:
        resp = await self._request("GET", "/api/sessions")
        data = resp.json()
        return [str(item) for item in data.get("sessions", [])]

    async def create_invite(self, session_id: str | None = None) -> dict[str, Any]:
        path = "/api/invites"
        if session_id is not None:
            path = f"/api/sessions/{quote(session_id, safe='')}/invites"
        return (await self._request("POST", path, session_id=session_id)).json()

    async def list_devices(self) -> list[dict[str, Any]]:
        return (await self._request("GET", "/api/devices")).json()["devices"]

    async def revoke_device(self, device_id: str) -> None:
        await self._request("DELETE", f"/api/devices/{quote(device_id, safe='')}")

    async def get_transcript(
        self,
        session_id: str,
        *,
        final_only: bool = True,
        limit: int = 50,
        speaker_id: str | None = None,
        since_seq: int | None = None,
        query: str | None = None,
        recent_sec: int | None = None,
    ) -> dict[str, Any]:
        sid = quote(session_id, safe="")
        params: dict[str, Any] = {
            "final_only": str(final_only).lower(),
            "limit": limit,
        }
        if speaker_id is not None:
            params["speaker_id"] = speaker_id
        if since_seq is not None:
            params["since_seq"] = since_seq
        if recent_sec is not None:
            params["recent_sec"] = recent_sec
        if query is not None:
            params["query"] = query
        resp = await self._request(
            "GET", f"/api/sessions/{sid}/transcript", session_id=session_id, params=params
        )
        return dict(resp.json())

    async def get_quality(self, session_id: str) -> dict[str, Any]:
        sid = quote(session_id, safe="")
        resp = await self._request("GET", f"/api/sessions/{sid}/quality", session_id=session_id)
        return dict(resp.json())

    async def get_snapshot(self, session_id: str) -> dict[str, Any]:
        sid = quote(session_id, safe="")
        resp = await self._request("GET", f"/api/sessions/{sid}/snapshot", session_id=session_id)
        return dict(resp.json())

    async def export_markdown(self, session_id: str, *, include_cards: bool = True) -> str:
        sid = quote(session_id, safe="")
        params: dict[str, Any] = {"format": "md"}
        if not include_cards:
            params["include_cards"] = "false"
        resp = await self._request(
            "GET",
            f"/api/sessions/{sid}/export",
            session_id=session_id,
            params=params,
        )
        return resp.text

    async def reassign_segment_speaker(
        self,
        session_id: str,
        seg_id: str,
        speaker_id: str,
    ) -> dict[str, Any]:
        cleaned_seg = seg_id.strip()
        cleaned_spk = speaker_id.strip()
        if not cleaned_seg:
            raise ValueError("seg_id must be non-empty.")
        if not cleaned_spk:
            raise ValueError("speaker_id must be non-empty.")
        sid = quote(session_id, safe="")
        seg = quote(cleaned_seg, safe="")
        resp = await self._request(
            "POST",
            f"/api/sessions/{sid}/segments/{seg}/speaker",
            session_id=session_id,
            json_body={"speaker_id": cleaned_spk},
        )
        return dict(resp.json())

    async def wait_for_transcript(
        self,
        session_id: str,
        *,
        since_seq: int | None = None,
        min_segments: int = 1,
        idle_ms: int = 2000,
        timeout_sec: float = 120.0,
        limit: int = 500,
        speaker_id: str | None = None,
        query: str | None = None,
    ) -> dict[str, Any]:
        """Block on session SSE until new finalized segments arrive and pause (or timeout)."""
        if min_segments < 1:
            raise ValueError("min_segments must be >= 1.")
        if idle_ms < 0:
            raise ValueError("idle_ms must be >= 0.")
        if timeout_sec <= 0:
            raise ValueError("timeout_sec must be > 0.")

        if since_seq is None:
            initial = await self.get_transcript(session_id, limit=0)
            cursor = int(initial.get("last_seq", 0))
            sse_since = cursor
            matched = 0
        else:
            cursor = since_seq
            existing = await self.get_transcript(
                session_id,
                final_only=True,
                limit=limit,
                speaker_id=speaker_id,
                since_seq=cursor,
                query=query,
            )
            matched = int(existing.get("count", 0))
            sse_since = int(existing.get("last_seq", cursor))
            if matched >= min_segments and idle_ms == 0:
                existing["timed_out"] = False
                return existing

        now = time.monotonic()
        deadline = now + timeout_sec
        idle_deadline: float | None = (
            now + idle_ms / 1000.0 if (matched >= min_segments and idle_ms > 0) else None
        )
        needle = query.casefold() if query else ""
        sid = quote(session_id, safe="")
        sse_timeout = httpx.Timeout(
            connect=self._timeout,
            read=None,
            write=self._timeout,
            pool=self._timeout,
        )

        async with httpx.AsyncClient(
            base_url=self.base_url,
            timeout=sse_timeout,
            headers=self._headers,
            trust_env=not _is_loopback_url(self.base_url),
            transport=self._transport,
        ) as client:
            try:
                async with client.stream(
                    "GET",
                    f"/api/sessions/{sid}/events",
                    params={"since_seq": sse_since},
                ) as resp:
                    if resp.status_code == 404:
                        active = await self._list_sessions_quiet(client)
                        if active is not None and session_id not in active:
                            avail = ", ".join(active) if active else "none"
                            raise RuntimeError(
                                f"Session {session_id!r} not found on {self.base_url} "
                                f"(active sessions: {avail}). Pass --session <id>."
                            )
                    if resp.status_code >= 400:
                        await resp.aread()
                        detail = _extract_error_detail(resp)
                        raise RuntimeError(
                            f"Sidear server error ({resp.status_code}) on GET "
                            f"/api/sessions/{sid}/events: {detail}"
                        )

                    line_iter = resp.aiter_lines().__aiter__()
                    cur_event = ""
                    data_lines: list[str] = []
                    while True:
                        now = time.monotonic()
                        wait_until = deadline
                        if idle_deadline is not None and idle_deadline < wait_until:
                            wait_until = idle_deadline
                        remaining = wait_until - now
                        if remaining <= 0:
                            break
                        try:
                            line = await asyncio.wait_for(anext(line_iter), timeout=remaining)
                        except (TimeoutError, StopAsyncIteration):
                            break
                        if line == "":
                            if cur_event == "transcript.final" and data_lines:
                                with contextlib.suppress(ValueError):
                                    ev = json.loads("\n".join(data_lines))
                                    pl = ev.get("payload") or {}
                                    ev_seq = int(ev.get("seq", 0))
                                    ev_spk = str(pl.get("speaker_id", ""))
                                    ev_txt = str(pl.get("text", ""))
                                    if (
                                        ev_seq > cursor
                                        and (speaker_id is None or ev_spk == speaker_id)
                                        and (not needle or needle in ev_txt.casefold())
                                    ):
                                        matched += 1
                                        if matched >= min_segments:
                                            if idle_ms == 0:
                                                break
                                            idle_deadline = time.monotonic() + idle_ms / 1000.0
                            cur_event = ""
                            data_lines = []
                        elif line.startswith("event:"):
                            cur_event = line.partition(":")[2].strip()
                        elif line.startswith("data:"):
                            data_lines.append(line.partition(":")[2].lstrip())
            except httpx.RequestError as exc:
                raise RuntimeError(
                    f"Cannot reach Sidear server at {self.base_url}. Start it with: sidear serve"
                ) from exc

        result = await self.get_transcript(
            session_id,
            final_only=True,
            limit=limit,
            speaker_id=speaker_id,
            since_seq=cursor,
            query=query,
        )
        result["timed_out"] = int(result.get("count", 0)) < min_segments
        return result

    async def emit_card(
        self,
        session_id: str,
        *,
        title: str,
        body: str,
        kind: str = "insight",
        plugin: str = "cli",
        card_id: str | None = None,
        ttl_sec: float | None = None,
        reply_to: str | None = None,
    ) -> dict[str, Any]:
        sid = quote(session_id, safe="")
        payload: dict[str, Any] = {
            "plugin": plugin,
            "kind": kind,
            "title": title,
            "body": body,
        }
        if card_id is not None:
            payload["card_id"] = card_id
        if ttl_sec is not None:
            payload["ttl_sec"] = ttl_sec
        if reply_to is not None:
            payload["reply_to"] = reply_to
        resp = await self._request(
            "POST", f"/api/sessions/{sid}/cards", session_id=session_id, json_body=payload
        )
        return dict(resp.json())

    async def update_speaker(
        self,
        session_id: str,
        speaker_id: str,
        *,
        name: str | None = None,
        role: str | None = None,
        color: str | None = None,
        merge_into: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {}
        if name is not None:
            payload["name"] = name
        if role is not None:
            payload["role"] = role
        if color is not None:
            payload["color"] = color
        if merge_into is not None:
            payload["merge_into"] = merge_into
        if not payload:
            raise ValueError(
                "Specify at least one field to update: --name, --role, --color, or --merge-into."
            )
        sid = quote(session_id, safe="")
        spk = quote(speaker_id, safe="")
        resp = await self._request(
            "POST",
            f"/api/sessions/{sid}/speakers/{spk}",
            session_id=session_id,
            json_body=payload,
        )
        return dict(resp.json())


def format_timestamp(seconds: float | None) -> str:
    """Format session-relative seconds as MM:SS or HH:MM:SS."""
    total = max(0, int(seconds or 0.0))
    hours, rem = divmod(total, 3600)
    mins, secs = divmod(rem, 60)
    return f"{hours:02d}:{mins:02d}:{secs:02d}" if hours else f"{mins:02d}:{secs:02d}"


def format_transcript(data: dict[str, Any]) -> str:
    """Render compact agent-friendly transcript output with next-cursor hint."""
    sid = data.get("session_id", DEFAULT_SESSION_ID)
    last_seq = int(data.get("last_seq", 0))
    segments = data.get("segments", [])
    lines = [
        f'# session={sid} last_seq={last_seq} count={len(segments)} next="--since-seq {last_seq}"'
    ]
    for seg in segments:
        t_val = seg.get("t_session")
        if t_val is None:
            t_val = seg.get("t_start")
        ts = format_timestamp(float(t_val) if t_val is not None else 0.0)
        spk_id = str(seg.get("speaker_id", ""))
        spk_name = str(seg.get("speaker_name") or spk_id)
        label = f"{spk_name} ({spk_id})" if spk_name != spk_id else spk_id
        role = seg.get("speaker_role")
        if role:
            label = f"{label} [{role}]"
        delta = " [delta]" if not seg.get("is_final", True) else ""
        text = " ".join(str(seg.get("text", "")).split())
        seg_id = str(seg.get("seg_id") or "").strip()
        meta = f"seq={seg.get('seq', 0)}, seg={seg_id}" if seg_id else f"seq={seg.get('seq', 0)}"
        lines.append(f"[{ts}] ({meta}) {label}: {text}{delta}")
    return "\n".join(lines)


def format_quality(session_id: str, data: dict[str, Any]) -> str:
    """Operator overview and final report from the same per-track measurements."""

    def seconds(value: float | None) -> str:
        return "-" if value is None else f"{value:.1f}s"

    lines = [f"# session={session_id} diagnostics={data['diagnostics']}"]
    for track, m in sorted(data["tracks"].items()):
        pending = m["pending_finals"]
        lines.append(
            f"{track}  age(audio/draft/final)={seconds(m['last_audio_age_sec'])}/"
            f"{seconds(m['last_delta_age_sec'])}/{seconds(m['last_final_age_sec'])} "
            f"queued={seconds(m['queued_audio_sec'])} "
            f"pending={pending if pending is not None else '-'} "
            f"finals={m['finals']} speakers={m['speakers']} unresolved={m['unresolved']} "
            f"short_unresolved={m['short_unresolved']}/{m['short_finals']} "
            f"possible_echoes={m['possible_echoes']} gaps={m['failures']} "
            f"stalls={m['stalls']} stalled={m['stalled']}"
        )
    return "\n".join(lines)


def format_speakers(session_id: str, speakers: dict[str, Any]) -> str:
    """Render speaker registry summary for quick CLI inspection."""
    items = list(speakers.values())
    lines = [f"# session={session_id} speakers={len(items)}"]
    for prof in items:
        spk_id = prof.get("speaker_id", "")
        name = prof.get("name", spk_id)
        role = prof.get("role") or "-"
        merged = prof.get("merged_into")
        suffix = f" merged_into={merged}" if merged else ""
        lines.append(f"- {spk_id}: name={name!r} role={role}{suffix}")
    return "\n".join(lines)


def format_state(session_id: str, states: dict[str, Any]) -> str:
    """Render rolling session states."""
    if not states:
        return f"# session={session_id} states=0"
    header = f"# session={session_id} states={len(states)}"
    return f"{header}\n{json.dumps(states, ensure_ascii=False, indent=2)}"


def format_inputs(session_id: str, last_seq: int, inputs: list[dict[str, Any]]) -> str:
    """Render interactive user inputs."""
    lines = [f"# session={session_id} last_seq={last_seq} inputs={len(inputs)}"]
    for item in inputs:
        modality = item.get("modality", "text")
        input_id = item.get("input_id", "")
        text = " ".join(str(item.get("text", "")).split())
        lines.append(f"- ({modality}, id={input_id}) {text}")
    return "\n".join(lines)
