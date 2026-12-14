"""Desktop lifecycle, ambient-only incident capture and phone access."""

import asyncio
import json
import os
import time
import wave
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from sidear.cli import build_serve_app
from sidear.core import SessionContext, SidearRuntime
from sidear.diagnostics import IncidentRecorder, expire_clips
from sidear.quality import SessionQuality
from sidear.server import create_app


def http(app):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


async def test_two_calls_drain_last_caption_and_do_not_reuse_runtime(tmp_path):
    app, primary = build_serve_app(
        asr_mode="mock", archive_dir=tmp_path, enable_mcp=False, emit_deltas=False
    )
    sessions = app.state.sessions
    async with app.router.lifespan_context(app), http(app) as client:
        for sid in ("first", "second"):
            base = f"/api/sessions/{sid}"
            response = await client.post("/api/sessions", json={"session_id": sid})
            assert response.status_code == 201
            runtime = sessions.get_runtime(sid)
            assert runtime is not primary
            assert runtime.processors[0] is not primary.processors[0]
            assert runtime.ctx.segments == []
            await runtime.ctx.push_audio("mic", b"\x01\x02" * 1600)
            await runtime.ctx.push_audio("sys", b"\x02\x01" * 1600)
            await runtime.ctx.push_audio("ptt", b"\x03\x01" * 1600, role="query")
            assert (await client.post(f"{base}/markers", json={})).status_code == 409
            a, b = await asyncio.gather(
                client.post(f"{base}/finish"), client.post(f"{base}/finish")
            )
            assert a.json() == b.json()
            snap = (await client.get(f"{base}/snapshot")).json()
            assert snap["status"] == "finished" and snap["asr_mode"] == "mock"
            assert not any(snap["permissions"].values())
            assert {s["speaker_id"] for s in snap["segments"]} == {"mic:spk_1", "sys:spk_1"}
            assert all(s["is_final"] for s in snap["segments"])
            assert len(snap["inputs"]) == 1
            quality = (await client.get(f"{base}/quality")).json()
            assert set(quality["tracks"]) == {"mic", "sys"}
            assert sessions.get_runtime(sid) is None
            assert runtime.ctx.audio.tracks() == []
            assert (await client.post(f"{base}/inputs", json={"text": "x"})).status_code == 409
            assert (await client.get(f"{base}/export")).status_code == 200
            assert (await client.delete(base)).status_code == 200
            assert (await client.get(f"{base}/snapshot")).status_code == 404
            rows = (tmp_path / f"{sid}.events.jsonl").read_text().splitlines()
            assert all(json.loads(line)["session_id"] == sid for line in rows)
            assert sum(json.loads(line)["type"] == "transcript.final" for line in rows) == 2
        assert primary.ctx.segments == []
        assert sessions.list_ids() == ["default"]


async def test_finish_survives_http_cancellation_and_keeps_final_quality(monkeypatch):
    app, _ = build_serve_app(asr_mode="mock", enable_mcp=False, emit_deltas=False)
    async with app.router.lifespan_context(app), http(app) as client:
        base = "/api/sessions/retry"
        await client.post("/api/sessions", json={"session_id": "retry"})
        runtime = app.state.sessions.get_runtime("retry")
        await runtime.ctx.push_audio("mic", bytes(3200))
        started, resume = asyncio.Event(), asyncio.Event()
        stop = runtime.stop

        async def delayed_stop():
            started.set()
            await resume.wait()
            await stop()

        monkeypatch.setattr(runtime, "stop", delayed_stop)
        request = asyncio.create_task(client.post(f"{base}/finish"))
        await asyncio.wait_for(started.wait(), 2)
        request.cancel()
        resume.set()
        with pytest.raises(asyncio.CancelledError):
            await request
        await app.state.sessions.finish_session("retry")
        snap = (await client.post(f"{base}/finish")).json()
        assert snap["status"] == "finished" and snap["asr_mode"] == "mock"
        stats = (await client.get(f"{base}/quality")).json()["tracks"]
        assert stats["mic"]["finals"] == 1


async def test_failed_start_is_never_published():
    def fail(_rt):
        raise RuntimeError("internal config")

    app = create_app(configure_session=fail)
    async with http(app) as client:
        body = {"session_id": "interview"}
        r = await client.post("/api/sessions", json=body)
        assert r.status_code == 503 and "internal config" not in r.text
        assert app.state.sessions.list_ids() == ["default"]
        assert (
            await client.post("/api/sessions", json={**body, "diagnostics": True})
        ).status_code == 409


async def test_diagnostic_opt_in_dual_pcm_silence_tail_and_private_boundary(tmp_path):
    app, primary = build_serve_app(asr_mode="none", diagnostics_dir=tmp_path, enable_mcp=False)
    async with app.router.lifespan_context(app), http(app) as client:
        assert (await client.get("/api/sessions/default/quality")).json()["diagnostics"] is False
        await primary.ctx.push_audio("mic", bytes(8000))
        body = {"session_id": "opt", "diagnostics": True}
        assert (await client.post("/api/sessions", json=body)).status_code == 201
        ctx = app.state.sessions.get("opt")
        for track, rate in [("mic", 16000), ("sys", 48000)]:
            await ctx.push_audio(track, bytes(rate * 40), sample_rate=rate)
        await ctx.push_audio("ptt", b"\xff\x7f" * 500, role="query")
        await ctx.emit_user_input(text="private note", modality="voice")
        await ctx.emit_transcript(
            track="mic", seg_id="marked", text="original", t_start=20, t_end=21
        )
        await ctx.bus.drain()
        base = "/api/sessions/opt"
        snap = (await client.get(f"{base}/snapshot")).json()
        assert snap["capabilities"] == {"diagnostics": True, "diagnostics_path": "/markers"}
        assert snap["permissions"]["flag_anomaly"]
        marker = await client.post(f"{base}/markers", json={"seg_id": "marked"})
        assert marker.status_code == 202 and marker.json()["status"] == "pending"
        for track, rate in [("mic", 16000), ("sys", 48000)]:
            await ctx.push_audio(track, bytes(rate * 30), sample_rate=rate)
        await client.post(f"{base}/finish")
        data = (await client.get(f"{base}/quality")).json()
        assert data["markers"][0]["status"] == "saved"
        assert "ptt" not in data["tracks"]
    (folder,) = list(tmp_path.iterdir())
    assert {p.name for p in folder.iterdir()} == {"mic.wav", "sys.wav", "incident.json"}
    meta = (folder / "incident.json").read_text()
    assert "original" in meta and "private note" not in meta
    for track, rate in [("mic", 16000), ("sys", 48000)]:
        with wave.open(str(folder / f"{track}.wav")) as f:
            assert f.getframerate() == rate
            assert f.getnframes() == 25 * rate
    old = time.time() - 8 * 86400
    os.utime(folder, (old, old))
    other = tmp_path / "unrelated"
    other.mkdir()
    os.utime(other, (old, old))
    expire_clips(tmp_path)
    assert not folder.exists() and other.exists()


async def test_expired_final_cannot_save_unrelated_recent_audio(tmp_path):
    ctx = SessionContext(audio_max_seconds=1)
    await ctx.push_audio("sys", bytes(16000 * 6))
    await ctx.emit_transcript(track="sys", text="old", seg_id="gone", t_start=0, t_end=1)
    recorder = IncidentRecorder(tmp_path)
    with pytest.raises(IndexError):
        recorder.mark(ctx, {"sys": time.time()}, seg_id="gone")
    assert not recorder.markers
    await ctx.close()


async def test_unrecorded_stall_is_per_track_and_recovers_only_on_that_track():
    rt = SidearRuntime()
    ctx = rt.ctx
    monitor = SessionQuality(rt)
    chunk = await ctx.push_audio("mic", b"\x00\x0f" * 320)
    for i in range(32):
        await monitor.on_event(ctx, chunk.model_copy(update={"ts": chunk.ts + i}))
    await monitor.on_event(ctx, await ctx.emit_transcript(track="sys", text="other track"))
    assert monitor.snapshot()["tracks"]["mic"]["stalled"]
    assert monitor.recorder is None
    await monitor.on_event(ctx, await ctx.emit_transcript(track="mic", text="recovered"))
    assert not monitor.snapshot()["tracks"]["mic"]["stalled"]
    await ctx.close()


async def test_fallback_onsets_survive_clock_correction_but_explicit_onsets_win():
    ctx = SessionContext()
    first = await ctx.push_audio("mic", bytes(320))
    ctx._created_at += 3
    second = await ctx.push_audio("mic", bytes(320))
    assert second.payload["t_session"] >= first.payload["t_session"]
    explicit = await ctx.emit_transcript(text="earlier", track="mic", t_session=0)
    assert explicit.payload["t_session"] == 0
    await ctx.close()


@pytest.mark.parametrize("kind", ["speaker_burst", "possible_echo", "no_final", "asr_failure"])
async def test_automatic_diagnostics_are_bounded(tmp_path, kind):
    rt = SidearRuntime()
    ctx = rt.ctx
    monitor = SessionQuality(rt, tmp_path)
    if kind == "asr_failure":
        from sidear.processors.deepseek_asr import DeepSeekASRProcessor

        ds = DeepSeekASRProcessor(api_key="offline")
        rt.add_processor(ds)
        ds._failed_request("sys")
    await monitor.start(ctx)
    try:
        for track in ("mic", "sys"):
            chunk = await ctx.push_audio(track, b"\x00\x0f" * 320)
            await monitor.on_event(ctx, chunk)
        if kind == "no_final":
            for i in range(1, 40):
                await monitor.on_event(ctx, chunk.model_copy(update={"ts": chunk.ts + i}))
        if kind == "possible_echo":
            for track in ("mic", "sys"):
                event = await ctx.emit_transcript(
                    track=track, text="Hello, world!" if track == "mic" else "hello WORLD"
                )
                await monitor.on_event(ctx, event)
        if kind == "speaker_burst":
            for i in range(10):
                event = await ctx.emit_transcript(track="sys", speaker_id=f"spk_{i}", text="um")
                await monitor.on_event(ctx, event)
    finally:
        await monitor.stop(ctx)
        await ctx.close()
    (item,) = monitor.snapshot()["markers"]
    assert item["status"] == "saved" and item["reason"] == kind


def test_pairing_is_one_use_viewer_is_session_scoped_and_revocable(tmp_path: Path):
    path = tmp_path / "owner"
    path.write_text("a" * 48)
    app, _ = build_serve_app(asr_mode="mock", access_token_file=path, enable_mcp=False)
    admin = {"Authorization": "Bearer " + "a" * 48}
    base = "/api/sessions/default"
    with TestClient(app) as c:
        assert c.get("/api/health").status_code == 200
        assert c.get(base + "/snapshot").status_code == 401
        desktop = c.post("/api/invites", headers=admin).json()
        paired = c.post("/api/pair", json={"code": desktop["code"]}).json()
        assert paired["role"] == "desktop"
        owner = {"Authorization": f"Bearer {paired['token']}"}
        code = c.post(base + "/invites", headers=owner).json()["code"]
        c.post(base + "/inputs", json={"text": "private"}, headers=owner)
        with c.websocket_connect("/ws/sessions/default/audio/sys", headers=owner) as ws:
            ws.send_bytes(bytes(320))
            ws.send_json({"type": "eos"})
        viewer = c.post("/api/pair", json={"code": code}).json()
        assert c.post("/api/pair", json={"code": code}).status_code == 401
        assert c.get("/api/sessions").status_code == 403
        assert c.get("/api/sessions/another/snapshot").status_code == 403
        assert c.get(base + "/export").status_code == 403
        assert c.post(base + "/finish").status_code == 403
        with (
            pytest.raises(WebSocketDisconnect),
            c.websocket_connect("/ws/sessions/default/audio/mic"),
        ):
            pytest.fail("viewer accepted for audio")
        with c.websocket_connect("/ws/sessions/default/events") as stream:
            assert stream.receive_json()["type"] == "transcript.final"
            snap = c.get(base + "/snapshot").json()
            assert snap["inputs"] == [] and snap["viewer_role"] == "viewer"
            assert not any(snap["permissions"].values())
            assert snap["capabilities"] == {"diagnostics": False}
            assert c.delete("/api/devices/" + viewer["device_id"], headers=owner).status_code == 200
            assert stream.receive()["code"] == 4403
        assert c.get(base + "/snapshot").status_code == 401
