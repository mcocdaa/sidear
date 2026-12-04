"""Core tests for Sidear single-path kernel, sources, gating, speakers, audio buffer, and server."""

from __future__ import annotations

import array
import asyncio
import io
import json
import math
import wave
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

from sidear.core import (
    BYTES_PER_SECOND,
    SAMPLE_RATE,
    SAMPLE_WIDTH,
    AudioRef,
    AudioRingBuffer,
    Event,
    EventBus,
    EventType,
    GatePolicy,
    Processor,
    SessionContext,
    SessionManager,
    SidearRuntime,
    Sink,
)
from sidear.server import create_app
from sidear.sources import FileReplaySource, load_wav_as_pcm16


def _make_sine_pcm16(duration_sec: float, *, rate: int = SAMPLE_RATE, freq: float = 440.0) -> bytes:
    n = int(rate * duration_sec)
    samples = array.array(
        "h",
        (int(12000 * math.sin(2.0 * math.pi * freq * i / rate)) for i in range(n)),
    )
    return samples.tobytes()


def _write_wav(
    path: Path,
    pcm: bytes,
    *,
    channels: int = 1,
    sampwidth: int = 2,
    rate: int = SAMPLE_RATE,
) -> Path:
    with wave.open(str(path), "wb") as wf:
        wf.setnchannels(channels)
        wf.setsampwidth(sampwidth)
        wf.setframerate(rate)
        wf.writeframes(pcm)
    return path


# ---------------------------------------------------------------------------
# 1. Single-path runtime: FileReplaySource -> EventBus -> Processor -> Sink
# ---------------------------------------------------------------------------


class _DummyASRProcessor(Processor):
    id = "dummy-asr"
    subscribes = (EventType.AUDIO_CHUNK,)
    gate = GatePolicy()

    def __init__(self) -> None:
        self.chunks_seen = 0
        self.wav_bytes_total = 0
        self.flushed = False

    async def flush(self, ctx: SessionContext) -> None:
        self.flushed = True
        await ctx.emit(
            EventType.TRANSCRIPT_FINAL,
            source=self.id,
            payload={
                "seg_id": "seg_eof",
                "track": "file",
                "speaker_id": "spk_1",
                "text": "final tail utterance",
            },
        )

    async def on_event(self, ctx: SessionContext, event: Event) -> None:
        self.chunks_seen += 1
        ref = event.payload["audio_ref"]
        wav_data = ctx.audio.read_wav_bytes(ref)
        self.wav_bytes_total += len(wav_data)
        await ctx.emit(
            EventType.TRANSCRIPT_FINAL,
            source=self.id,
            payload={
                "seg_id": f"seg_{self.chunks_seen}",
                "track": event.payload["track"],
                "speaker_id": "spk_1",
                "text": f"chunk {self.chunks_seen} transcribed",
                "t_start": event.payload["t_start"],
                "t_end": event.payload["t_end"],
            },
        )


class _DummyCardProcessor(Processor):
    id = "dummy-llm"
    subscribes = (EventType.TRANSCRIPT_FINAL,)
    gate = GatePolicy(min_chars=5)

    async def on_event(self, ctx: SessionContext, event: Event) -> None:
        await ctx.emit_card(
            plugin=self.id,
            kind="note",
            title=f"Saw {event.payload['seg_id']}",
            body=event.payload["text"],
        )


class _CollectorSink(Sink):
    id = "collector"
    subscribes = (EventType.TRANSCRIPT_FINAL, EventType.CARD_EMIT)

    def __init__(self) -> None:
        self.events: list[Event] = []

    async def on_event(self, ctx: SessionContext, event: Event) -> None:
        self.events.append(event)


async def test_single_path_file_replay_to_processor_and_sink(tmp_path: Path) -> None:
    wav_path = _write_wav(tmp_path / "sample.wav", _make_sine_pcm16(1.0))
    ctx = SessionContext("demo")
    asr = _DummyASRProcessor()
    llm = _DummyCardProcessor()
    sink = _CollectorSink()

    runtime = (
        SidearRuntime(ctx)
        .add_source(FileReplaySource(wav_path, track="file", chunk_ms=250, realtime=False))
        .add_processor(asr)
        .add_processor(llm)
        .add_sink(sink)
    )
    await runtime.run_until_complete()

    assert asr.chunks_seen == 4
    assert asr.flushed is True
    assert asr.wav_bytes_total > 4 * 44
    assert len(ctx.segments) == 5
    assert ctx.segments[-1].seg_id == "seg_eof"
    assert all(seg.speaker_id == "file:spk_1" for seg in ctx.segments)
    assert len(ctx.cards) == 5
    assert len(sink.events) == 10  # 5 transcript.final + 5 card.emit
    # Privacy-first: in-memory PCM cleared on close
    assert ctx.audio.tracks() == []


def test_wav_normalization_stereo_44k_to_16k_mono(tmp_path: Path) -> None:
    # Build 0.5s stereo 44.1 kHz PCM16LE
    n_frames = 22_050
    stereo = array.array("h")
    for i in range(n_frames):
        val = int(10000 * math.sin(2.0 * math.pi * 440.0 * i / 44_100))
        stereo.append(val)
        stereo.append(val)
    wav_path = _write_wav(
        tmp_path / "stereo44k.wav", stereo.tobytes(), channels=2, sampwidth=2, rate=44_100
    )

    pcm = load_wav_as_pcm16(wav_path)
    assert len(pcm) % SAMPLE_WIDTH == 0
    # 0.5s at 16 kHz mono PCM16LE = 16,000 bytes
    assert abs(len(pcm) - (BYTES_PER_SECOND // 2)) <= SAMPLE_WIDTH * 2


async def test_file_replay_realtime_can_be_stopped_early(tmp_path: Path) -> None:
    wav_path = _write_wav(tmp_path / "long.wav", _make_sine_pcm16(2.0))
    src = FileReplaySource(wav_path, chunk_ms=500, realtime=True)
    emitted: list[bytes] = []

    async def _emit(track: str, pcm: bytes) -> Event:
        emitted.append(pcm)
        if len(emitted) >= 1:
            await src.stop()
        return Event(type=EventType.AUDIO_CHUNK, source="test", payload={"track": track})

    await asyncio.wait_for(src.run(_emit), timeout=1.0)
    assert len(emitted) == 1


# ---------------------------------------------------------------------------
# 2. GatePolicy: cooldown + single_flight coalescing + filters + isolation
# ---------------------------------------------------------------------------


async def test_gate_single_flight_coalesces_burst_without_pileup() -> None:
    bus = EventBus()
    active = 0
    max_active = 0
    handled_seqs: list[int] = []
    first_started = asyncio.Event()

    async def _slow_handler(event: Event) -> None:
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        handled_seqs.append(event.seq)
        first_started.set()
        await asyncio.sleep(0.06)
        active -= 1

    bus.subscribe(
        (EventType.TRANSCRIPT_FINAL,),
        _slow_handler,
        gate=GatePolicy(single_flight=True, cooldown_ms=20),
        name="slow-llm",
    )

    # Trigger first run and wait until it is actively in-flight
    bus.publish(Event(type=EventType.TRANSCRIPT_FINAL, source="asr", payload={"text": "first"}))
    await first_started.wait()

    # Fire a burst of 15 events while handler #1 is busy
    for i in range(15):
        bus.publish(
            Event(type=EventType.TRANSCRIPT_FINAL, source="asr", payload={"text": f"burst {i}"})
        )

    await bus.drain(timeout=5.0)
    await bus.stop()

    assert max_active == 1
    # Only the first event + the SINGLE latest coalesced event (#16) should run!
    assert handled_seqs == [1, 16]


async def test_gate_cooldown_fifo_and_filters() -> None:
    bus = EventBus()
    seen_cooldown: list[int] = []
    seen_filtered: list[str] = []

    async def _on_cd(event: Event) -> None:
        seen_cooldown.append(event.seq)

    async def _on_filt(event: Event) -> None:
        seen_filtered.append(event.payload["text"])

    bus.subscribe(
        (EventType.TRANSCRIPT_FINAL,),
        _on_cd,
        gate=GatePolicy(cooldown_ms=80, single_flight=False),
        name="cd",
    )
    bus.subscribe(
        (EventType.TRANSCRIPT_FINAL,),
        _on_filt,
        gate=GatePolicy(
            min_chars=6,
            predicate=lambda e: "keep" in e.payload.get("text", ""),
        ),
        name="filt",
    )

    # Burst within 80ms cooldown
    bus.publish(Event(type=EventType.TRANSCRIPT_FINAL, source="asr", payload={"text": "hi"}))
    bus.publish(
        Event(type=EventType.TRANSCRIPT_FINAL, source="asr", payload={"text": "keep this one"})
    )
    bus.publish(
        Event(type=EventType.TRANSCRIPT_FINAL, source="asr", payload={"text": "drop this one"})
    )
    await asyncio.sleep(0.10)
    bus.publish(
        Event(type=EventType.TRANSCRIPT_FINAL, source="asr", payload={"text": "keep second"})
    )

    await bus.drain(timeout=5.0)
    await bus.stop()

    assert seen_cooldown == [1, 4]
    assert seen_filtered == ["keep this one", "keep second"]


async def test_bus_isolates_failing_subscriber() -> None:
    bus = EventBus()
    healthy_seen: list[int] = []

    async def _bad(event: Event) -> None:
        raise RuntimeError("boom")

    async def _good(event: Event) -> None:
        healthy_seen.append(event.seq)

    bus.subscribe((EventType.CARD_EMIT,), _bad, name="bad")
    bus.subscribe((EventType.CARD_EMIT,), _good, name="good")

    bus.publish(Event(type=EventType.CARD_EMIT, source="test", payload={"title": "t"}))
    await bus.drain(timeout=5.0)
    await bus.stop()

    assert healthy_seen == [1]


# ---------------------------------------------------------------------------
# 3. SpeakerRegistry: track prefixing, rename, cross-track merge & resolution
# ---------------------------------------------------------------------------


async def test_speaker_track_isolation_rename_and_retroactive_merge() -> None:
    ctx = SessionContext("meeting-1")

    await ctx.emit(
        EventType.TRANSCRIPT_FINAL,
        source="asr",
        payload={
            "seg_id": "s1",
            "track": "mic",
            "speaker_id": "spk_1",
            "text": "Welcome to the interview",
            "t_start": 0.0,
            "t_end": 1.2,
        },
    )
    await ctx.emit(
        EventType.TRANSCRIPT_FINAL,
        source="asr",
        payload={
            "seg_id": "s2",
            "track": "sys",
            "speaker_id": "spk_1",
            "text": "Thanks for having me",
            "t_start": 1.3,
            "t_end": 2.5,
        },
    )
    await ctx.emit(
        EventType.TRANSCRIPT_FINAL,
        source="asr",
        payload={
            "seg_id": "s3",
            "track": "file",
            "speaker_id": "spk_2",
            "text": "Also me on backup track",
            "t_start": 2.6,
            "t_end": 3.5,
        },
    )

    # Track-prefixed isolation by default
    assert [s.speaker_id for s in ctx.segments] == ["mic:spk_1", "sys:spk_1", "file:spk_2"]

    # Rename & set role
    await ctx.rename_speaker("mic:spk_1", "Alice", role="interviewer", color="#112233")
    alice = ctx.speakers.get("mic:spk_1")
    assert alice is not None
    assert alice.name == "Alice"
    assert alice.role == "interviewer"
    assert alice.color == "#112233"

    # Cross-track merge: file:spk_2 -> sys:spk_1, then sys:spk_1 -> mic:spk_1
    await ctx.merge_speakers("file:spk_2", "sys:spk_1")
    assert ctx.speakers.resolve("file:spk_2") == "sys:spk_1"

    merge_ev = await ctx.merge_speakers("sys:spk_1", "mic:spk_1", name="Alice (Unified)")
    assert merge_ev.type == EventType.SPEAKER_UPDATED

    # Transitive path compression & retroactive segment resolution
    assert ctx.speakers.resolve("sys:spk_1") == "mic:spk_1"
    assert ctx.speakers.resolve("file:spk_2") == "mic:spk_1"
    assert all(seg.speaker_id == "mic:spk_1" for seg in ctx.segments)
    assert len(ctx.get_segments(speaker_id="file:spk_2")) == 3

    # Future segments using merged alias auto-resolve to canonical speaker
    await ctx.emit(
        EventType.TRANSCRIPT_FINAL,
        source="asr",
        payload={
            "seg_id": "s4",
            "track": "sys",
            "speaker_id": "spk_1",
            "text": "Follow up line",
        },
    )
    assert ctx.segments[-1].speaker_id == "mic:spk_1"
    assert ctx.speakers.get("mic:spk_1").name == "Alice (Unified)"  # type: ignore[union-attr]

    # State patches: replace + deep merge
    await ctx.patch_state("profile", {"name": "Bob", "skills": {"python": 4}}, op="replace")
    await ctx.patch_state("profile", {"skills": {"rust": 3}, "score": 8}, op="merge")
    assert ctx.states["profile"] == {"name": "Bob", "skills": {"python": 4, "rust": 3}, "score": 8}

    await ctx.close()


# ---------------------------------------------------------------------------
# 4. AudioRingBuffer: memory-only default vs opt-in record_dir persistence
# ---------------------------------------------------------------------------


def test_audio_ring_buffer_memory_default_and_eviction() -> None:
    buf = AudioRingBuffer(max_seconds=0.5)  # 16,000 bytes max
    chunk = _make_sine_pcm16(0.25)  # 8,000 bytes

    ref1, t0, t1 = buf.append("mic", chunk)
    ref2, t1b, t2 = buf.append("mic", chunk)
    assert ref1 == "mic:0:8000"
    assert AudioRef.parse(ref2) == AudioRef(track="mic", start_byte=8000, end_byte=16000)
    assert (t0, t1, t1b, t2) == (0.0, 0.25, 0.25, 0.5)
    assert buf.read_pcm(ref1) == chunk

    # Verify read_wav_bytes produces a valid 16kHz mono PCM16 WAV
    wav_bytes = buf.read_wav_bytes(ref2)
    with wave.open(io.BytesIO(wav_bytes), "rb") as wf:
        assert wf.getnchannels() == 1
        assert wf.getsampwidth() == 2
        assert wf.getframerate() == SAMPLE_RATE
        assert wf.readframes(wf.getnframes()) == chunk

    # Third chunk evicts first chunk from memory ring
    ref3, _, _ = buf.append("mic", chunk)
    assert ref3 == "mic:16000:24000"
    with pytest.raises(IndexError):
        buf.read_pcm(ref1)
    assert buf.read_pcm(ref2) == chunk
    assert buf.read_pcm(ref3) == chunk
    assert buf.recording_path("mic") is None

    buf.close()
    assert buf.tracks() == []


def test_audio_ring_buffer_opt_in_disk_recording(tmp_path: Path) -> None:
    rec_dir = tmp_path / "rec"
    buf = AudioRingBuffer(max_seconds=0.25, record_dir=rec_dir)
    c1 = _make_sine_pcm16(0.25, freq=440.0)
    c2 = _make_sine_pcm16(0.25, freq=880.0)

    buf.append("sys", c1)
    buf.append("sys", c2)
    rec_path = buf.recording_path("sys")
    assert rec_path == rec_dir / "sys.wav"
    buf.close()

    # Even though memory ring only held 0.25s, persisted WAV has full 0.50s
    with wave.open(str(rec_path), "rb") as wf:
        assert wf.getnchannels() == 1
        assert wf.getsampwidth() == 2
        assert wf.getframerate() == SAMPLE_RATE
        assert wf.readframes(wf.getnframes()) == c1 + c2


# ---------------------------------------------------------------------------
# 5. FastAPI Server: REST, SSE, WS events, WS audio ingest, static & CORS
# ---------------------------------------------------------------------------


def test_server_rest_ws_events_and_audio_ingest(tmp_path: Path) -> None:
    manager = SessionManager()
    ctx = manager.get_or_create("s1")
    app = create_app(manager, web_dist_dir=tmp_path / "nonexistent_dist")
    with TestClient(app) as client:
        # Health & fallback index
        assert client.get("/api/health").json() == {"status": "ok", "version": "0.1.0"}
        assert client.get("/").json()["ui"] == "not built"

        # CORS preflight for Vite dev server
        cors_resp = client.options(
            "/api/health",
            headers={
                "Origin": "http://localhost:5173",
                "Access-Control-Request-Method": "GET",
            },
        )
        assert cors_resp.headers.get("access-control-allow-origin") == "http://localhost:5173"

        # Initial snapshot schema matches frozen contract
        snap = client.get("/api/sessions/s1/snapshot").json()
        assert set(snap.keys()) == {
            "session_id",
            "last_seq",
            "speakers",
            "segments",
            "states",
            "cards",
            "events_count",
        }
        assert snap["session_id"] == "s1"
        assert snap["last_seq"] == 0

        # WS audio ingest with intentionally odd-byte split across frames
        pcm = _make_sine_pcm16(0.1)  # 3200 bytes
        with client.websocket_connect("/ws/sessions/s1/audio/mic") as ws_audio:
            ws_audio.send_bytes(pcm[:1001])  # odd length -> 1000 emitted, 1 carried
            ws_audio.send_bytes(pcm[1001:])  # 2200 emitted -> total 3200

        assert ctx.audio.track_bytes("mic") == len(pcm)
        assert ctx.audio.read_track_pcm("mic") == pcm

        # POST card
        card_res = client.post(
            "/api/sessions/s1/cards",
            json={
                "plugin": "jargon",
                "kind": "glossary",
                "title": "KV Cache",
                "body": "Caches transformer attention keys and values.",
                "ttl_sec": 30.0,
            },
        )
        assert card_res.status_code == 200
        card_data = card_res.json()["card"]
        assert card_data["title"] == "KV Cache"
        assert card_data["card_id"]

        # Seed two transcript segments, then POST speaker rename & merge
        asyncio.run(
            ctx.emit(
                EventType.TRANSCRIPT_FINAL,
                source="asr",
                payload={"seg_id": "g1", "track": "mic", "speaker_id": "spk_1", "text": "hello"},
            )
        )
        asyncio.run(
            ctx.emit(
                EventType.TRANSCRIPT_FINAL,
                source="asr",
                payload={"seg_id": "g2", "track": "sys", "speaker_id": "spk_1", "text": "world"},
            )
        )

        spk_res = client.post(
            "/api/sessions/s1/speakers/mic:spk_1",
            json={"name": "Host", "role": "host"},
        )
        assert spk_res.status_code == 200
        assert spk_res.json()["speaker"]["name"] == "Host"

        merge_res = client.post(
            "/api/sessions/s1/speakers/sys%3Aspk_1",
            json={"merge_into": "mic:spk_1"},
        )
        assert merge_res.status_code == 200

        snap2 = client.get("/api/sessions/s1/snapshot").json()
        assert len(snap2["cards"]) == 1
        assert all(seg["speaker_id"] == "mic:spk_1" for seg in snap2["segments"])
        assert snap2["speakers"]["sys:spk_1"]["merged_into"] == "mic:spk_1"

        # WS event stream: replay since_seq=0 + live event push
        with client.websocket_connect("/ws/sessions/s1/events?since_seq=0") as ws_ev:
            first_ev = json.loads(ws_ev.receive_text())
            assert first_ev["seq"] == 1
            assert first_ev["type"] == "audio.chunk"

            # Drain remaining historical events up to last_seq
            last_seen = first_ev["seq"]
            while last_seen < snap2["last_seq"]:
                ev = json.loads(ws_ev.receive_text())
                assert ev["seq"] == last_seen + 1
                last_seen = ev["seq"]

            # Trigger a live card while WS is connected and verify instant delivery
            live_res = client.post(
                "/api/sessions/s1/cards",
                json={"plugin": "live", "kind": "tip", "title": "Live", "body": "Pushed"},
            )
            assert live_res.status_code == 200
            live_ev = json.loads(ws_ev.receive_text())
            assert live_ev["type"] == "card.emit"
            assert live_ev["payload"]["title"] == "Live"


async def test_server_sse_stream_and_static_serving(tmp_path: Path) -> None:
    dist_dir = tmp_path / "dist"
    (dist_dir / "assets").mkdir(parents=True)
    (dist_dir / "index.html").write_text("<html><body>Sidear UI</body></html>", encoding="utf-8")
    (dist_dir / "assets" / "app.js").write_text("console.log('ok');", encoding="utf-8")

    ctx = SessionContext("sse-demo")
    await ctx.emit_card(plugin="p", kind="k", title="Hello SSE", body="Body")
    app = create_app(ctx, web_dist_dir=dist_dir, sse_heartbeat_sec=0.05)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # Static UI serving
        root = await client.get("/")
        assert root.status_code == 200
        assert "Sidear UI" in root.text

        asset = await client.get("/assets/app.js")
        assert asset.status_code == 200
        assert "console.log" in asset.text

        # Emit a live event AFTER a keepalive fires, then close the session cleanly
        async def _drive_live_sse() -> None:
            await asyncio.sleep(0.08)
            await ctx.emit_card(plugin="p", kind="k", title="After Keepalive", body="Still alive")
            await asyncio.sleep(0.02)
            await ctx.close()

        driver = asyncio.create_task(_drive_live_sse())
        resp = await client.get("/api/sessions/sse-demo/events?since_seq=0")
        await driver

    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/event-stream")
    lines = resp.text.splitlines()
    assert ": keepalive" in lines
    assert "id: 1" in lines
    assert "id: 2" in lines
    assert lines.count("event: card.emit") == 2
    data_payloads = [
        json.loads(ln.removeprefix("data: ")) for ln in lines if ln.startswith("data: ")
    ]
    assert [p["payload"]["title"] for p in data_payloads] == ["Hello SSE", "After Keepalive"]
