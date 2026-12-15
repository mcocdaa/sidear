"""Tests for GET /api/sessions/{id}/transcript and thin client CLI (`read`/`card`/`speaker`)."""

from __future__ import annotations

import io
import json
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from sidear.cli import main as cli_main
from sidear.client import (
    SidearClient,
    default_server_url,
    format_transcript,
    normalize_server_url,
)
from sidear.core import SessionManager
from sidear.pairing import Pairing
from sidear.server import create_app


async def _seed_session(sessions: SessionManager) -> tuple[str, int, int]:
    ctx = sessions.create("default")
    ev1 = await ctx.emit_transcript(
        track="sys",
        seg_id="s1",
        speaker_id="spk_1",
        text="We trained with FSDP and activation checkpointing.",
        t_start=0.0,
        t_end=3.2,
        final=True,
    )
    ev2 = await ctx.emit_transcript(
        track="mic",
        seg_id="s2",
        speaker_id="spk_1",
        text="How did you overlap all-gather with compute?",
        t_start=4.0,
        t_end=6.5,
        final=True,
    )
    await ctx.emit_transcript(
        track="sys",
        seg_id="s3",
        speaker_id="spk_1",
        text="Draft live caption...",
        t_start=7.0,
        t_end=8.0,
        final=False,
    )
    await ctx.update_speaker("sys:spk_1", name="Candidate", role="interviewee")
    await ctx.patch_state("notes", {"bullets": ["Used FSDP"]}, op="replace")
    await ctx.emit_user_input(text="Ask about communication overlap", modality="text")
    return ctx.session_id, ev1.seq, ev2.seq


@pytest.mark.asyncio
async def test_http_transcript_endpoint_and_client_queries() -> None:
    sessions = SessionManager()
    sid, seq1, seq2 = await _seed_session(sessions)
    app = create_app(sessions)

    with TestClient(app) as tc:
        r_all = tc.get(f"/api/sessions/{sid}/transcript")
        assert r_all.status_code == 200
        body = r_all.json()
        assert body["session_id"] == sid
        assert body["count"] == 2  # excludes non-final s3 by default
        assert body["segments"][0]["speaker_name"] == "Candidate"
        assert body["segments"][0]["speaker_role"] == "interviewee"

        r_inc = tc.get(f"/api/sessions/{sid}/transcript", params={"since_seq": seq1})
        assert r_inc.status_code == 200
        assert [s["seg_id"] for s in r_inc.json()["segments"]] == ["s2"]

        r_delta = tc.get(f"/api/sessions/{sid}/transcript", params={"final_only": "false"})
        assert [s["seg_id"] for s in r_delta.json()["segments"]] == ["s1", "s2", "s3"]

        r_query = tc.get(f"/api/sessions/{sid}/transcript", params={"query": "all-gather"})
        assert [s["seg_id"] for s in r_query.json()["segments"]] == ["s2"]

        r_spk = tc.get(f"/api/sessions/{sid}/transcript", params={"speaker_id": "sys:spk_1"})
        assert [s["seg_id"] for s in r_spk.json()["segments"]] == ["s1"]

        r_missing = tc.get("/api/sessions/nonexistent/transcript")
        assert r_missing.status_code == 404

    client = SidearClient("http://127.0.0.1:8765", transport=httpx.ASGITransport(app=app))
    assert await client.list_sessions() == ["default"]
    data = await client.get_transcript("default", since_seq=seq1)
    assert data["count"] == 1
    assert data["segments"][0]["seq"] == seq2
    rendered = format_transcript(data)
    assert f"last_seq={data['last_seq']}" in rendered
    assert 'next="--since-seq ' in rendered
    assert "all-gather" in rendered

    md = await client.export_markdown("default")
    assert "Candidate" in md
    assert "FSDP" in md

    with pytest.raises(RuntimeError, match="active sessions: default"):
        await client.get_transcript("missing")


@pytest.mark.asyncio
async def test_client_card_and_speaker_mutations() -> None:
    sessions = SessionManager()
    await _seed_session(sessions)
    app = create_app(sessions)
    client = SidearClient("http://127.0.0.1:8765", transport=httpx.ASGITransport(app=app))

    created = await client.emit_card(
        "default",
        title="Follow-up",
        body="Ask about Ring AllReduce vs ReduceScatter memory peak.",
        card_id="c1",
    )
    assert created["card"]["card_id"] == "c1"

    updated = await client.emit_card(
        "default",
        title="Follow-up (updated)",
        body="Updated body",
        card_id="c1",
    )
    assert updated["card"]["title"] == "Follow-up (updated)"

    spk = await client.update_speaker("default", "mic:spk_1", name="Interviewer", role="host")
    assert spk["speaker"]["name"] == "Interviewer"
    assert spk["speaker"]["role"] == "host"

    cleared = await client.update_speaker("default", "mic:spk_1", role="")
    assert cleared["speaker"]["role"] is None

    with pytest.raises(ValueError, match="at least one field"):
        await client.update_speaker("default", "mic:spk_1")


@pytest.mark.asyncio
async def test_client_unreachable_and_url_helpers(monkeypatch: pytest.MonkeyPatch) -> None:
    def _fail(_request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused")

    client = SidearClient("ws://127.0.0.1:8765/", transport=httpx.MockTransport(_fail))
    assert client.base_url == "http://127.0.0.1:8765"
    with pytest.raises(RuntimeError, match="Start it with: sidear serve"):
        await client.list_sessions()

    assert normalize_server_url("127.0.0.1:9000/") == "http://127.0.0.1:9000"
    assert normalize_server_url("wss://example.com/") == "https://example.com"
    with pytest.raises(ValueError):
        normalize_server_url("   ")

    monkeypatch.delenv("SIDEAR_SERVER", raising=False)
    monkeypatch.setenv("SIDEAR_HOST", "0.0.0.0")
    monkeypatch.setenv("SIDEAR_PORT", "9123")
    assert default_server_url() == "http://127.0.0.1:9123"


def test_cli_pair_codes_and_device_revocation(tmp_path, monkeypatch, capsys):
    token = "a" * 40
    path = tmp_path / "owner.token"
    path.write_text(token + "\n")
    sessions = SessionManager()
    sessions.create("interview")
    app = create_app(sessions, pairing=Pairing.from_file(path))
    transport = httpx.ASGITransport(app=app)
    monkeypatch.setattr(
        "sidear.cli.SidearClient",
        lambda server, *, token: SidearClient(server, transport=transport, token=token),
    )
    monkeypatch.setenv("SIDEAR_SESSION", "unrelated")
    args = ["--server", "http://test", "--token-file", str(path)]

    def pair(*command):
        assert cli_main(["pair", *command, *args], load_env=False) == 0
        output = capsys.readouterr().out.strip()
        assert token not in output
        return output

    with TestClient(app) as c:
        desktop = c.post("/api/pair", json={"code": pair("desktop")}).json()
        assert desktop["role"] == "desktop"
        header = {"Authorization": "Bearer " + desktop["token"]}
        assert c.get("/api/devices", headers=header).status_code == 403
        invite = json.loads(pair("viewer", "interview", "--json"))
        assert invite["expires_in"] == 120
        viewer = c.post("/api/pair", json={"code": invite["code"]}).json()
        assert viewer["role"] == "viewer" and viewer["session_id"] == "interview"
        assert c.get("/api/devices").status_code == 403
        listing = pair("list", "--json")
        assert desktop["token"] not in listing and viewer["token"] not in listing
        assert {item["device_id"] for item in json.loads(listing)["devices"]} == {
            viewer["device_id"],
            desktop["device_id"],
        }
        assert json.loads(pair("revoke", viewer["device_id"], "--json"))["ok"]
        assert c.get("/api/sessions/interview/snapshot").status_code == 401
        assert viewer["device_id"] not in pair("list")
        assert cli_main(["pair", "viewer", *args], load_env=False) == 1
        assert cli_main(["pair", "desktop", "interview", *args], load_env=False) == 1
        assert not capsys.readouterr().out


def test_cli_read_card_speaker_end_to_end(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import asyncio

    sessions = SessionManager()
    _, seq1, _ = asyncio.run(_seed_session(sessions))
    app = create_app(sessions)
    orig_init = SidearClient.__init__

    def _patched_init(
        self: SidearClient,
        server_url: str = "http://127.0.0.1:8765",
        *,
        timeout: float = 10.0,
        transport: Any = None,
    ) -> None:
        orig_init(self, server_url, timeout=timeout, transport=httpx.ASGITransport(app=app))

    monkeypatch.setattr(SidearClient, "__init__", _patched_init)

    assert cli_main(["read", "--since-seq", str(seq1)], load_env=False) == 0
    out = capsys.readouterr().out
    assert "all-gather" in out
    assert "FSDP" not in out

    assert cli_main(["read", "--include-deltas", "--recent-sec", "120"], load_env=False) == 0
    assert "[delta]" in capsys.readouterr().out
    assert cli_main(["read", "--what", "quality"], load_env=False) == 0
    assert "diagnostics=False" in capsys.readouterr().out
    assert cli_main(["read", "--what", "speakers"], load_env=False) == 0
    assert "Candidate" in capsys.readouterr().out

    assert cli_main(["read", "--what", "state"], load_env=False) == 0
    assert "Used FSDP" in capsys.readouterr().out

    assert cli_main(["read", "--what", "inputs"], load_env=False) == 0
    assert "Ask about communication overlap" in capsys.readouterr().out

    assert cli_main(["read", "--what", "md"], load_env=False) == 0
    assert "# Sidear Session" in capsys.readouterr().out

    assert cli_main(["read", "--what", "sessions", "--json"], load_env=False) == 0
    assert json.loads(capsys.readouterr().out) == {"sessions": ["default"]}

    monkeypatch.setattr("sys.stdin", io.StringIO("Ask about gradient bucketing.\n"))
    assert cli_main(["card", "Probe", "-", "--id", "c9"], load_env=False) == 0
    assert "card_id=c9" in capsys.readouterr().out

    assert cli_main(["card", " ", "body"], load_env=False) == 1
    assert "non-empty" in capsys.readouterr().err

    assert (
        cli_main(
            ["speaker", "mic:spk_1", "--name", "Host", "--role", "interviewer"], load_env=False
        )
        == 0
    )
    assert "name='Host'" in capsys.readouterr().out

    assert cli_main(["speaker", "mic:spk_1"], load_env=False) == 1
    assert "at least one field" in capsys.readouterr().err


async def test_recent_transcript_window_and_incremental_pages_do_not_skip_late_finals():
    sessions = SessionManager()
    ctx = sessions.create("window")
    for start, duration, text in [
        (1, 2, "old"),
        (60, 30, "boundary"),
        (199, 2, "first"),
        (142, 3, "late"),
        (200, 2, "draft"),
    ]:
        await ctx.emit_transcript(
            track="mic",
            seg_id=text,
            text=text,
            t_session=start,
            t_start=0,
            t_end=duration,
            final=text != "draft",
        )
    app = create_app(sessions)
    client = SidearClient("http://127.0.0.1:8765", transport=httpx.ASGITransport(app=app))
    window = await client.get_transcript("window", recent_sec=120, final_only=False)
    assert [s["text"] for s in window["segments"]] == ["boundary", "late", "first", "draft"]
    page = await client.get_transcript("window", recent_sec=120, since_seq=0, limit=2)
    assert [s["text"] for s in page["segments"]] == ["boundary", "first"]
    page = await client.get_transcript("window", recent_sec=120, since_seq=page["last_seq"])
    assert [s["text"] for s in page["segments"]] == ["late"]
    await ctx.emit_transcript(track="mic", seg_id="draft", text="final", final=True)
    change = await client.get_transcript("window", recent_sec=120, since_seq=window["last_seq"])
    assert [s["text"] for s in change["segments"]] == ["final"]
    await ctx.close()
