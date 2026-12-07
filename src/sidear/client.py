"""Thin HTTP client and text/JSON renderers for querying a running Sidear server."""

from __future__ import annotations

import json
import os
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
    ) -> None:
        self.base_url = normalize_server_url(server_url)
        self._timeout = timeout
        self._transport = transport

    def _make_client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            base_url=self.base_url,
            timeout=self._timeout,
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

    async def get_transcript(
        self,
        session_id: str,
        *,
        final_only: bool = True,
        limit: int = 50,
        speaker_id: str | None = None,
        since_seq: int | None = None,
        query: str | None = None,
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
        if query is not None:
            params["query"] = query
        resp = await self._request(
            "GET", f"/api/sessions/{sid}/transcript", session_id=session_id, params=params
        )
        return dict(resp.json())

    async def get_snapshot(self, session_id: str) -> dict[str, Any]:
        sid = quote(session_id, safe="")
        resp = await self._request("GET", f"/api/sessions/{sid}/snapshot", session_id=session_id)
        return dict(resp.json())

    async def export_markdown(self, session_id: str) -> str:
        sid = quote(session_id, safe="")
        resp = await self._request(
            "GET",
            f"/api/sessions/{sid}/export",
            session_id=session_id,
            params={"format": "md"},
        )
        return resp.text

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
        lines.append(f"[{ts}] (seq={seg.get('seq', 0)}) {label}: {text}{delta}")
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
