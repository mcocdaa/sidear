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

from sidear.composition import ServeConfig, build_serve_app
from sidear.core import SessionContext, SessionManager, SidearRuntime
from sidear.diagnostics import RETENTION_SECONDS, IncidentRecorder
from sidear.incident_store import LocalIncidentStore
from sidear.pairing import Pairing
from sidear.processors.deepseek_asr import DeepSeekASRProcessor
from sidear.providers import select_asr
from sidear.quality import SessionQuality
from sidear.server import create_app


def http(app):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


async def test_two_calls_drain_last_caption_and_do_not_reuse_runtime(tmp_path):
    app, primary = build_serve_app(
        ServeConfig(
            asr_factory=select_asr("mock"),
            archive_dir=tmp_path,
            enable_mcp=False,
            emit_deltas=False,
        )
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
    app, _ = build_serve_app(
        ServeConfig(asr_factory=select_asr("mock"), enable_mcp=False, emit_deltas=False)
    )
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

    app = create_app(SessionManager(), configure_session=fail)
    async with http(app) as client:
        body = {"session_id": "interview"}
        r = await client.post("/api/sessions", json=body)
        assert r.status_code == 503 and "internal config" not in r.text
        assert app.state.sessions.list_ids() == []
        assert (
            await client.post("/api/sessions", json={**body, "diagnostics": True})
        ).status_code == 409


async def test_diagnostic_opt_in_dual_pcm_silence_tail_and_private_boundary(tmp_path):
    app, primary = build_serve_app(
        ServeConfig(asr_factory=None, incident_store=LocalIncidentStore(tmp_path), enable_mcp=False)
    )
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
    await LocalIncidentStore(tmp_path).expire(time.time() - RETENTION_SECONDS)
    assert not folder.exists() and other.exists()


async def test_expired_final_cannot_save_unrelated_recent_audio(tmp_path):
    ctx = SessionContext(audio_max_seconds=1)
    await ctx.push_audio("sys", bytes(16000 * 6))
    await ctx.emit_transcript(track="sys", text="old", seg_id="gone", t_start=0, t_end=1)
    recorder = IncidentRecorder(LocalIncidentStore(tmp_path))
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


@pytest.mark.parametrize("diarize", [False, True])
async def test_delayed_asr_failure_keeps_the_failed_audio_not_later_speech(tmp_path, diarize):
    failed_audio = b"\x00\x12" * 8000
    other_audio = b"\x00\x09" * 8000
    started, release = asyncio.Event(), asyncio.Event()

    async def reply(request):
        if failed_audio in request.content:
            started.set()
            await release.wait()
            return httpx.Response(400)
        return httpx.Response(200, json={"text": "ok"})

    def split(pcm, track, rate):
        if track == "mic":
            return [(0, 8000, "spk_1"), (8000, 16000, "spk_2")]
        return [(0, len(pcm) // 2, "spk_1")]

    async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
        asr = DeepSeekASRProcessor(
            api_key="offline",
            http_client=client,
            emit_deltas=False,
            turn_splitter=split if diarize else None,
        )
        rt = SidearRuntime().add_processor(asr)
        ctx = rt.ctx
        monitor = SessionQuality(rt, LocalIncidentStore(tmp_path))
        rt.add_sink(monitor)
        await rt.start()
        try:
            await ctx.push_audio("mic", other_audio + failed_audio)
            await ctx.end_track("mic")
            await asyncio.wait_for(started.wait(), 2)
            # Advance the sample clock well beyond the recording window before HTTP fails.
            await ctx.push_audio("mic", bytes(32_000 * 32))
            await ctx.push_audio("sys", other_audio)
            await ctx.end_track("sys")
            await ctx.bus.drain()
        finally:
            release.set()
            await rt.stop()
    state = monitor.snapshot()
    assert state["tracks"]["mic"]["failures"] == 1
    assert state["tracks"]["sys"]["failures"] == 0
    assert state["tracks"]["sys"]["finals"] == 1
    assert state["tracks"]["mic"]["finals"] == int(diarize)
    assert state["markers"][0]["reason"] == "asr_failure"
    assert state["markers"][0]["trigger_track"] == "mic"
    (folder,) = tmp_path.iterdir()
    with wave.open(str(folder / "mic.wav")) as f:
        assert failed_audio in f.readframes(f.getnframes())
    meta = json.loads((folder / "incident.json").read_text())
    assert meta["tracks"]["mic"]["center"] == (0.75 if diarize else 0.5)
    assert ctx.get_card("alert-asr-gap-mic") is not None


async def test_preview_and_private_request_failures_are_not_missing_captions(tmp_path):
    replies = iter(
        [
            httpx.Response(400),
            httpx.Response(200, json={"text": "ok"}),
            httpx.Response(400),
            httpx.Response(200, json={"text": ""}),
        ]
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _: next(replies))) as client:
        asr = DeepSeekASRProcessor(api_key="offline", http_client=client, emit_deltas=True)
        rt = SidearRuntime().add_processor(asr)
        monitor = SessionQuality(rt, LocalIncidentStore(tmp_path))
        rt.add_sink(monitor)
        ctx = rt.ctx
        await rt.start()
        try:
            await ctx.push_audio("mic", b"\x00\x12" * 32_000)
            await ctx.bus.drain()
            await asr.wait_idle()
            await ctx.end_track("mic")
            await ctx.bus.drain()
            await asr.wait_idle()
            for track, role in (("ptt", "query"), ("sys", "ambient")):
                await ctx.push_audio(track, b"\x00\x10" * 8000, role=role)
                await ctx.end_track(track)
                await ctx.bus.drain()
                await asr.wait_idle()
        finally:
            await rt.stop()
    state = monitor.snapshot()
    assert asr.request_count == 4 and asr.error_count == 2
    assert state["tracks"]["mic"]["finals"] == 1
    assert state["tracks"]["sys"]["finals"] == 0
    assert set(state["tracks"]) == {"sys", "mic"}
    assert all(t["failures"] == 0 for t in state["tracks"].values())
    assert not state["markers"] and not list(tmp_path.iterdir())
    assert not any("asr_gap" in event.payload for event in ctx.bus.history())


@pytest.mark.parametrize("kind", ["speaker_burst", "possible_echo", "no_final"])
async def test_automatic_diagnostics_are_bounded(tmp_path, kind):
    rt = SidearRuntime()
    ctx = rt.ctx
    monitor = SessionQuality(rt, LocalIncidentStore(tmp_path))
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
    app, _ = build_serve_app(
        ServeConfig(
            asr_factory=select_asr("mock"), pairing=Pairing.from_file(path), enable_mcp=False
        )
    )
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


async def test_dual_track_long_draft_identical_updates_silence_and_recovery():
    rt = SidearRuntime()
    ctx = rt.ctx
    monitor = SessionQuality(rt)
    speech = await ctx.push_audio("sys", b"\x00\x10" * 320)
    quiet = await ctx.push_audio("sys", bytes(640))

    async def feed(event, second):
        await monitor.on_event(ctx, event.model_copy(update={"ts": speech.ts + second}))

    for i in range(48):
        await feed(speech, i)
        if i % 5 == 0:
            draft = await ctx.emit_transcript(
                track="sys", seg_id="s", text="长句" + str(i), final=False
            )
            await feed(draft, i)
    stats = monitor.snapshot()["tracks"]["sys"]
    assert stats["stalls"] == stats["finals"] == 0
    assert stats["last_delta_age_sec"] is not None and stats["last_final_age_sec"] is None
    for i in range(48, 90):
        await feed(quiet, i)
    assert not monitor.tracks["sys"].stalled
    for i in range(90, 122):
        await feed(speech, i)
        await feed(draft, i)
    assert monitor.tracks["sys"].stalled and monitor.tracks["sys"].stalls == 1
    await feed(await ctx.emit_transcript(track="mic", text="插话"), 122)
    assert monitor.tracks["sys"].stalled
    await feed(
        await ctx.emit_transcript(track="sys", seg_id="s", text="长句恢复", final=False), 123
    )
    assert not monitor.tracks["sys"].stalled
    await feed(await ctx.emit_transcript(track="sys", seg_id="s", text="长句恢复。"), 124)
    assert monitor.tracks["sys"].finals == 1
    await ctx.close()


async def test_unrecorded_echo_pair_and_segment_correction_in_finished_report():
    rt = SidearRuntime()
    SessionQuality.attach(rt)
    monitor = SessionQuality.find(rt)
    ctx = rt.ctx
    await rt.start()
    try:
        for track, text, sid, ts in [
            ("sys", "Hello world!", "a", 12),
            ("mic", "HELLO WORLD", "b", 10),
            ("mic", "Hello World.", "c", 11),
            ("sys", "对", "d", 12),
            ("mic", "对", "e", 12),
        ]:
            await ctx.emit_transcript(
                track=track,
                seg_id=sid,
                speaker_id="spk_unknown",
                text=text,
                t_session=ts,
                t_start=ts,
                t_end=ts + 1,
            )
        await ctx.reassign_segment_speaker("b", "spk_1")
        await ctx.bus.drain()
    finally:
        await rt.stop()
    report = monitor.snapshot()
    assert not report["diagnostics"] and not report["markers"]
    mic, sys = report["tracks"]["mic"], report["tracks"]["sys"]
    assert mic["possible_echoes"] == sys["possible_echoes"] == 1
    assert mic["short_unresolved"] == mic["unresolved"] == 2
    assert mic["short_finals"] == mic["finals"] == 3
    assert sys["short_unresolved"] == 2 and mic["speakers"] == 1
    assert mic["pending_finals"] is None and mic["queued_audio_sec"] is None
