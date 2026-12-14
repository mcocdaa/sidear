"""Core tests for Sidear single-path kernel, sources, gating, speakers, audio buffer, and server."""

from __future__ import annotations

import array
import asyncio
import gc
import io
import json
import math
import time
import wave
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError
from starlette.websockets import WebSocketDisconnect

from sidear.core import (
    BYTES_PER_SECOND,
    SAMPLE_RATE,
    SAMPLE_WIDTH,
    SPEAKER_PALETTE,
    AudioRef,
    AudioRingBuffer,
    Event,
    EventBus,
    EventType,
    GatePolicy,
    MediaMeta,
    MediaOut,
    MediaStore,
    MediaStreamWriter,
    Processor,
    SessionContext,
    SessionManager,
    SidearRuntime,
    Sink,
    Source,
    TrackRole,
    UserInput,
    pcm16_to_wav_bytes,
)
from sidear.server import _normalize_origin, create_app, signal_shutdown
from sidear.sources import FileReplaySource, load_wav_as_pcm16


async def test_snapshot_reports_attached_asr_for_this_session() -> None:
    from sidear.processors.deepseek_asr import DeepSeekASRProcessor
    from sidear.processors.mock_asr import MockASRProcessor

    manager = SessionManager()
    ctx = manager.create("meeting")
    manager.create("external")
    rt = manager.attach_runtime(ctx.session_id, SidearRuntime(ctx))
    # A custom processor ID does not change its recognition mode.
    ds = DeepSeekASRProcessor(processor_id="recognizer", turn_splitter=lambda *_: [])
    rt.add_processor(ds)
    path = "/api/sessions/meeting/snapshot"
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=create_app(manager)), base_url="http://test"
    ) as client:
        assert (await client.get(path)).json()["asr_mode"] == "deepseek-diarized"
        external = (await client.get("/api/sessions/external/snapshot")).json()
        assert external["asr_mode"] == "none" and external["status"] == "running"
        assert external["permissions"] == (await client.get(path)).json()["permissions"]
        assert external["capabilities"] == {"diagnostics": False}
        await rt.attach_processor(MockASRProcessor())
        assert (await client.get(path)).json()["asr_mode"] == "deepseek-diarized + mock"
        await rt.detach_processor(ds)
        assert (await client.get(path)).json()["asr_mode"] == "mock"
        await rt.detach_processor("mock-asr")
        assert (await client.get(path)).json()["asr_mode"] == "none"
    await manager.close_all()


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


async def test_file_replay_realtime_can_be_stopped_early_and_emits_eos(tmp_path: Path) -> None:
    wav_path = _write_wav(tmp_path / "long.wav", _make_sine_pcm16(2.0))
    ctx = SessionContext("early-stop")
    src = FileReplaySource(wav_path, track="file", chunk_ms=500, realtime=True)
    chunks: list[Event] = []
    eos_events: list[Event] = []

    async def _on_chunk(ev: Event) -> None:
        chunks.append(ev)
        if len(chunks) >= 1:
            await src.stop()

    async def _on_eos(ev: Event) -> None:
        eos_events.append(ev)

    ctx.bus.subscribe((EventType.AUDIO_CHUNK,), _on_chunk, name="chunk")
    ctx.bus.subscribe((EventType.AUDIO_EOS,), _on_eos, name="eos")
    ctx.bus.start()
    try:
        await asyncio.wait_for(src.run(ctx), timeout=1.0)
        await ctx.bus.drain(timeout=2.0)
    finally:
        await ctx.close()

    assert len(chunks) == 1
    assert len(eos_events) == 1
    assert eos_events[0].payload == {"track": "file", "role": "ambient"}


async def test_runtime_forbids_mutation_after_start_and_enforces_stop_order() -> None:
    order: list[str] = []
    ctx = SessionContext("lifecycle")

    class _LoopSource(Source):
        id = "loop-src"

        def __init__(self) -> None:
            self._stop = asyncio.Event()

        async def run(self, run_ctx: SessionContext) -> None:
            await run_ctx.push_audio("mic", _make_sine_pcm16(0.05), source=self.id)
            await self._stop.wait()

        async def stop(self) -> None:
            order.append("source.stop")
            self._stop.set()

    class _OrderProcessor(Processor):
        id = "order-proc"
        subscribes = (EventType.AUDIO_CHUNK,)

        async def on_event(self, p_ctx: SessionContext, event: Event) -> None:
            order.append("proc.on_event")

        async def flush(self, p_ctx: SessionContext) -> None:
            order.append("proc.flush")
            await p_ctx.emit_card(plugin=self.id, kind="info", title="flushed", body="tail")

        async def stop(self, p_ctx: SessionContext) -> None:
            order.append("proc.stop")

    class _OrderSink(Sink):
        id = "order-sink"
        subscribes = (EventType.CARD_EMIT,)

        def __init__(self) -> None:
            self.stopped = False
            self.events_after_stop = 0

        async def on_event(self, s_ctx: SessionContext, event: Event) -> None:
            if self.stopped:
                self.events_after_stop += 1
            order.append("sink.on_event")

        async def stop(self, s_ctx: SessionContext) -> None:
            self.stopped = True
            order.append("sink.stop")

    sink = _OrderSink()
    rt = (
        SidearRuntime(ctx).add_source(_LoopSource()).add_processor(_OrderProcessor()).add_sink(sink)
    )
    await rt.start()
    await asyncio.sleep(0.02)

    with pytest.raises(RuntimeError):
        rt.add_source(_LoopSource())
    with pytest.raises(RuntimeError):
        rt.add_processor(_OrderProcessor())
    with pytest.raises(RuntimeError):
        rt.add_sink(_OrderSink())

    await rt.stop()

    assert sink.events_after_stop == 0
    assert ctx.audio.tracks() == []
    # Exact lifecycle ordering: source.stop -> proc.flush -> sink.on_event -> proc.stop -> sink.stop
    assert order.index("source.stop") < order.index("proc.flush")
    assert order.index("proc.flush") < order.index("sink.on_event")
    assert order.index("sink.on_event") < order.index("proc.stop")
    assert order.index("proc.stop") < order.index("sink.stop")


async def test_runtime_wait_sources_and_flush_keeps_runtime_alive(tmp_path: Path) -> None:
    wav_path = _write_wav(tmp_path / "hold.wav", _make_sine_pcm16(0.5))
    ctx = SessionContext("hold-mode")
    asr = _DummyASRProcessor()
    sink = _CollectorSink()

    rt = (
        SidearRuntime(ctx)
        .add_source(FileReplaySource(wav_path, track="file", chunk_ms=250, realtime=False))
        .add_processor(asr)
        .add_sink(sink)
    )
    await rt.start()
    try:
        await rt.wait_sources_and_flush()
        assert asr.chunks_seen == 2
        assert asr.flushed is True
        assert len(sink.events) == 3  # 2 chunks + 1 flush

        # Runtime stays live for subsequent events (e.g. --serve --hold)
        await ctx.emit_card(plugin="live", kind="note", title="Post-replay", body="Still live")
        await ctx.bus.drain(timeout=2.0)
        assert len(sink.events) == 4
    finally:
        await rt.stop()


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


async def test_gate_single_flight_failure_does_not_burn_cooldown() -> None:
    bus = EventBus()
    handled: list[int] = []
    first_started = asyncio.Event()
    release_first = asyncio.Event()

    async def _flaky(event: Event) -> None:
        handled.append(event.seq)
        if event.seq == 1:
            first_started.set()
            await release_first.wait()
            raise RuntimeError("transient upstream drop")

    bus.subscribe(
        (EventType.TRANSCRIPT_FINAL,),
        _flaky,
        gate=GatePolicy(single_flight=True, cooldown_ms=5_000),
        name="flaky-single-flight",
    )

    # Event #1 starts and fails while event #2 is already queued; #2 must run immediately (not 5s).
    bus.publish(Event(type=EventType.TRANSCRIPT_FINAL, source="asr", payload={"text": "first"}))
    await asyncio.wait_for(first_started.wait(), timeout=2.0)
    bus.publish(Event(type=EventType.TRANSCRIPT_FINAL, source="asr", payload={"text": "second"}))

    t0 = time.monotonic()
    release_first.set()
    await bus.drain(timeout=2.0)
    elapsed_after_fail = time.monotonic() - t0
    await bus.stop()

    assert handled == [1, 2]
    assert elapsed_after_fail < 0.5

    # Successful runs still enforce cooldown_ms normally.
    bus_ok = EventBus()
    ok_times: list[float] = []

    async def _ok(event: Event) -> None:
        ok_times.append(time.monotonic())

    bus_ok.subscribe(
        (EventType.TRANSCRIPT_FINAL,),
        _ok,
        gate=GatePolicy(single_flight=True, cooldown_ms=100),
        name="ok-single-flight",
    )
    bus_ok.publish(Event(type=EventType.TRANSCRIPT_FINAL, source="asr", payload={"text": "one"}))
    await bus_ok.drain(timeout=2.0)
    bus_ok.publish(Event(type=EventType.TRANSCRIPT_FINAL, source="asr", payload={"text": "two"}))
    await bus_ok.drain(timeout=2.0)
    await bus_ok.stop()

    assert len(ok_times) == 2
    assert (ok_times[1] - ok_times[0]) >= 0.08


async def test_bus_explicit_wildcard_vs_empty_subscribes() -> None:
    bus = EventBus()
    empty_seen: list[EventType] = []
    wildcard_seen: list[EventType] = []

    async def _on_empty(ev: Event) -> None:
        empty_seen.append(ev.type)

    async def _on_wildcard(ev: Event) -> None:
        wildcard_seen.append(ev.type)

    bus.subscribe((), _on_empty, name="empty")
    bus.subscribe(("*",), _on_wildcard, name="wild")

    bus.publish(Event(type=EventType.AUDIO_CHUNK, source="src", payload={"track": "mic"}))
    bus.publish(Event(type=EventType.CARD_EMIT, source="p", payload={"title": "c"}))
    await bus.drain(timeout=2.0)
    await bus.stop()

    assert empty_seen == []
    assert wildcard_seen == [EventType.AUDIO_CHUNK, EventType.CARD_EMIT]


async def test_bus_separates_audio_chunks_from_log_and_default_stream_with_bounded_queue() -> None:
    bus = EventBus(max_log=3)
    audio_live: list[int] = []

    async def _on_audio(ev: Event) -> None:
        audio_live.append(ev.seq)

    bus.subscribe((EventType.AUDIO_CHUNK,), _on_audio, name="asr")

    # Seed semantic event, then flood with audio.chunk far exceeding max_log=3
    ev_card = bus.publish(Event(type=EventType.CARD_EMIT, source="p", payload={"title": "keep"}))
    for _ in range(10):
        bus.publish(Event(type=EventType.AUDIO_CHUNK, source="src", payload={"track": "mic"}))
    ev_eos = bus.publish(Event(type=EventType.AUDIO_EOS, source="src", payload={"track": "mic"}))

    await bus.drain(timeout=2.0)
    assert len(audio_live) == 10
    # Semantic log must still retain ev_card (never evicted by audio.chunk!)
    hist = bus.history()
    assert [e.seq for e in hist] == [ev_card.seq, ev_eos.seq]
    assert all(e.type != EventType.AUDIO_CHUNK for e in hist)

    # Default subscribe_stream drops audio.chunk; include_audio=True / explicit event_types get it
    default_got: list[EventType] = []
    audio_opt_in_got: list[EventType] = []
    explicit_audio_got: list[EventType] = []
    bounded_got: list[int] = []

    async def _collect_default() -> None:
        async for ev in bus.subscribe_stream(since_seq=ev_eos.seq):
            default_got.append(ev.type)

    async def _collect_opt_in() -> None:
        async for ev in bus.subscribe_stream(since_seq=ev_eos.seq, include_audio=True):
            audio_opt_in_got.append(ev.type)

    async def _collect_explicit() -> None:
        async for ev in bus.subscribe_stream(
            since_seq=ev_eos.seq, event_types=(EventType.AUDIO_CHUNK,)
        ):
            explicit_audio_got.append(ev.type)

    # Bounded stream with max_queue=2 that waits before consuming 5 rapid events
    slow_ready = asyncio.Event()
    release_slow = asyncio.Event()

    async def _collect_bounded() -> None:
        gen = bus.subscribe_stream(since_seq=ev_eos.seq, max_queue=2)
        it = gen.__aiter__()
        # Register stream before blocking consumer
        first = asyncio.create_task(it.__anext__())
        await asyncio.sleep(0)
        slow_ready.set()
        await release_slow.wait()
        try:
            bounded_got.append((await first).seq)
            async for ev in it:
                bounded_got.append(ev.seq)
        except StopAsyncIteration:
            pass

    t_def = asyncio.create_task(_collect_default())
    t_opt = asyncio.create_task(_collect_opt_in())
    t_exp = asyncio.create_task(_collect_explicit())
    t_bnd = asyncio.create_task(_collect_bounded())
    await slow_ready.wait()
    await asyncio.sleep(0)

    bus.publish(Event(type=EventType.AUDIO_CHUNK, source="src", payload={"track": "mic"}))
    bus.publish(Event(type=EventType.CARD_EMIT, source="p", payload={"title": "1"}))
    bus.publish(Event(type=EventType.CARD_EMIT, source="p", payload={"title": "2"}))
    c3 = bus.publish(Event(type=EventType.CARD_EMIT, source="p", payload={"title": "3"}))
    c4 = bus.publish(Event(type=EventType.CARD_EMIT, source="p", payload={"title": "4"}))
    await asyncio.sleep(0)
    release_slow.set()
    await asyncio.sleep(0)
    await bus.stop()
    await asyncio.gather(t_def, t_opt, t_exp, t_bnd)

    assert EventType.AUDIO_CHUNK not in default_got
    assert len(default_got) == 4
    assert audio_opt_in_got[0] == EventType.AUDIO_CHUNK
    assert len(audio_opt_in_got) == 5
    assert explicit_audio_got == [EventType.AUDIO_CHUNK]
    # Bounded stream never raises QueueFull/OOM and drops oldest when full (retaining newest 2)
    assert bounded_got == [c3.seq, c4.seq]


async def test_bus_atomic_seq_no_gaps_on_invalid_payload() -> None:
    ctx = SessionContext("atomic-seq")
    ev1 = await ctx.emit_card(plugin="p", kind="k", title="ok1", body="b")
    assert ev1.seq == 1
    assert ctx.bus.last_seq == 1

    # Missing required 'speaker_id' fails in _apply_event before seq commits
    with pytest.raises(KeyError):
        await ctx.emit(EventType.SPEAKER_UPDATED, source="api", payload={})
    assert ctx.bus.last_seq == 1

    # Missing required 'namespace' fails before seq commits
    with pytest.raises(KeyError):
        await ctx.emit(EventType.STATE_PATCH, source="plugin", payload={"data": 1})
    assert ctx.bus.last_seq == 1

    # Next valid event gets seq == 2 with zero gaps
    ev2 = await ctx.emit_card(plugin="p", kind="k", title="ok2", body="b")
    assert ev2.seq == 2
    assert [e.seq for e in ctx.bus.history()] == [1, 2]
    await ctx.close()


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

    # Rename & set role via unified update_speaker()
    await ctx.update_speaker("mic:spk_1", name="Alice", role="interviewer", color="#112233")
    alice = ctx.speakers.get("mic:spk_1")
    assert alice is not None
    assert alice.name == "Alice"
    assert alice.role == "interviewer"
    assert alice.color == "#112233"

    # Cross-track merge: file:spk_2 -> sys:spk_1, then sys:spk_1 -> mic:spk_1
    await ctx.update_speaker("file:spk_2", merge_into="sys:spk_1")
    assert ctx.speakers.resolve("file:spk_2") == "sys:spk_1"

    merge_ev = await ctx.update_speaker("sys:spk_1", merge_into="mic:spk_1", name="Alice (Unified)")
    assert merge_ev.type == EventType.SPEAKER_UPDATED

    # Transitive path compression & alias-aware segment resolution (raw speaker_id stays lossless)
    assert ctx.speakers.resolve("sys:spk_1") == "mic:spk_1"
    assert ctx.speakers.resolve("file:spk_2") == "mic:spk_1"
    assert [seg.speaker_id for seg in ctx.segments] == ["mic:spk_1", "sys:spk_1", "file:spk_2"]
    assert all(seg.speaker_id == "mic:spk_1" for seg in ctx.get_segments())
    assert [seg.speaker_id for seg in ctx.get_segments(resolve_speakers=False)] == [
        "mic:spk_1",
        "sys:spk_1",
        "file:spk_2",
    ]
    assert len(ctx.get_segments(speaker_id="file:spk_2")) == 3

    # Future segments using merged alias preserve raw speaker_id and resolve dynamically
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
    assert ctx.segments[-1].speaker_id == "sys:spk_1"
    assert ctx.get_segments()[-1].speaker_id == "mic:spk_1"
    assert ctx.speakers.get("mic:spk_1").name == "Alice (Unified)"  # type: ignore[union-attr]

    # Lossless unmerge restores both prior and post-merge sys:spk_1 segments cleanly
    await ctx.update_speaker("sys:spk_1", merge_into="")
    assert ctx.speakers.resolve("sys:spk_1") == "sys:spk_1"
    assert [seg.speaker_id for seg in ctx.get_segments()] == [
        "mic:spk_1",
        "sys:spk_1",
        "mic:spk_1",
        "sys:spk_1",
    ]
    snap_after_unmerge = ctx.snapshot()
    assert [seg["speaker_id"] for seg in snap_after_unmerge["segments"]] == [
        "mic:spk_1",
        "sys:spk_1",
        "file:spk_2",
        "sys:spk_1",
    ]
    assert snap_after_unmerge["speakers"]["sys:spk_1"]["merged_into"] is None

    # State patches: replace + deep merge
    await ctx.patch_state("profile", {"name": "Bob", "skills": {"python": 4}}, op="replace")
    await ctx.patch_state("profile", {"skills": {"rust": 3}, "score": 8}, op="merge")
    assert ctx.states["profile"] == {"name": "Bob", "skills": {"python": 4, "rust": 3}, "score": 8}

    await ctx.close()


async def test_session_palette_delta_guard_role_clear_unmerge_and_card_ttl() -> None:
    assert SPEAKER_PALETTE == (
        "#3b82f6",
        "#10b981",
        "#f59e0b",
        "#ec4899",
        "#8b5cf6",
        "#06b6d4",
        "#f97316",
        "#84cc16",
    )

    ctx = SessionContext("contracts")
    assert ctx._max_cards == 100

    # Late transcript.delta is dropped at the kernel boundary (seq=0, no demotion)
    ev_final = await ctx.emit_transcript(
        seg_id="seg_1",
        track="mic",
        speaker_id="spk_1",
        text="Final locked text",
        t_start=0.0,
        t_end=2.0,
        final=True,
        source="asr",
    )
    ev_late = await ctx.emit_transcript(
        seg_id="seg_1",
        track="mic",
        speaker_id="spk_1",
        text="Stale late delta",
        t_start=0.0,
        t_end=1.0,
        final=False,
        source="asr",
    )
    assert ev_final.seq == 1
    assert ev_late.seq == 0
    assert ctx.bus.last_seq == 1
    assert len(ctx.segments) == 1
    assert ctx.segments[0].is_final is True
    assert ctx.segments[0].text == "Final locked text"

    # Normalize role="" -> None, while role=None leaves unchanged
    await ctx.update_speaker("mic:spk_1", name="Alice", role="Host")
    assert ctx.speakers.get("mic:spk_1").role == "Host"  # type: ignore[union-attr]
    await ctx.update_speaker("mic:spk_1", name="Alice Chen")  # role=None -> unchanged
    assert ctx.speakers.get("mic:spk_1").role == "Host"  # type: ignore[union-attr]
    await ctx.update_speaker("mic:spk_1", role="")
    assert ctx.speakers.get("mic:spk_1").role is None  # type: ignore[union-attr]

    # Merge then clean unmerge with merge_into="" (while merge_into=None leaves merged)
    await ctx.update_speaker("sys:spk_2", merge_into="mic:spk_1")
    assert ctx.speakers.resolve("sys:spk_2") == "mic:spk_1"
    await ctx.update_speaker("sys:spk_2", name="Alice Shared")  # merge_into=None -> stays merged
    assert ctx.speakers.resolve("sys:spk_2") == "mic:spk_1"
    await ctx.update_speaker("sys:spk_2", merge_into="")
    assert ctx.speakers.resolve("sys:spk_2") == "sys:spk_2"
    raw_spk2 = ctx.speakers.get("sys:spk_2", resolve_alias=False)
    assert raw_spk2 is not None and raw_spk2.merged_into is None

    # Card TTL expiry + get_card() + max_cards cap
    ev_short = await ctx.emit_card(
        plugin="p", kind="hint", title="Ephemeral", body="Expires fast", ttl_sec=0.05
    )
    ev_keep = await ctx.emit_card(plugin="p", kind="note", title="Persistent", body="Stays")
    short_id = ev_short.payload["card_id"]
    keep_id = ev_keep.payload["card_id"]
    assert ctx.get_card(short_id) is not None
    assert ctx.get_card(keep_id) is not None

    future_now = time.time() + 1.0
    # get_card() itself prunes expired TTL cards without needing a prior get_cards() call
    assert ctx.get_card(short_id, now=future_now) is None
    assert ctx.get_card(keep_id, now=future_now) is not None
    active_cards = ctx.get_cards(now=future_now)
    assert [c.card_id for c in active_cards] == [keep_id]

    # Snapshot also prunes expired cards
    await ctx.emit_card(plugin="p", kind="hint", title="Gone", body="Zero TTL", ttl_sec=0.0)
    snap = ctx.snapshot()
    assert [c["card_id"] for c in snap["cards"]] == [keep_id]

    # Unified max_cards=100 cap retains latest 100 cards
    for i in range(110):
        await ctx.emit_card(plugin="p", kind="note", title=f"C{i}", body=f"body {i}")
    assert len(ctx.get_cards()) == 100
    assert ctx.get_cards()[0].title == "C10"
    assert ctx.get_cards()[-1].title == "C109"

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

    # Verify standalone pcm16_to_wav_bytes and read_wav_bytes produce identical 16kHz mono WAV
    wav_bytes = buf.read_wav_bytes(ref2)
    assert wav_bytes == pcm16_to_wav_bytes(chunk, sample_rate=SAMPLE_RATE, channels=1)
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
    ctx = manager.create("s1")
    assert manager.has("s1") is True
    assert manager.has("missing") is False
    app = create_app(manager, web_dist_dir=tmp_path / "nonexistent_dist")
    with TestClient(app) as client:
        # Health & fallback index
        from sidear import __version__

        assert client.get("/api/health").json() == {"status": "ok", "version": __version__}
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

        # Initial snapshot schema matches frozen contract (no events_count)
        snap = client.get("/api/sessions/s1/snapshot").json()
        assert set(snap.keys()) == {
            "session_id",
            "last_seq",
            "speakers",
            "segments",
            "states",
            "cards",
            "inputs",
            "status",
            "asr_mode",
            "permissions",
            "capabilities",
        }
        assert snap["session_id"] == "s1"
        assert snap["last_seq"] == 0
        assert snap["inputs"] == []

        # WS audio ingest with intentionally odd-byte split across frames + audio.eos on disconnect
        pcm = _make_sine_pcm16(0.1)  # 3200 bytes
        with client.websocket_connect("/ws/sessions/s1/audio/mic") as ws_audio:
            ws_audio.send_bytes(pcm[:1001])  # odd length -> 1000 emitted, 1 carried
            ws_audio.send_bytes(pcm[1001:])  # 2200 emitted -> total 3200

        assert ctx.audio.read_pcm(f"mic:0:{len(pcm)}") == pcm
        eos_hist = [ev for ev in ctx.bus.history() if ev.type == EventType.AUDIO_EOS]
        assert len(eos_hist) == 1
        assert eos_hist[0].source == "ws-ingest"
        assert eos_hist[0].payload == {"track": "mic", "role": "ambient"}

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

        # Seed two transcript segments, then POST speaker rename, role clear, merge, unmerge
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
        assert spk_res.json()["speaker"]["role"] == "host"

        # Explicit role="" clears role to None, and JSON null also clears while omission keeps
        clear_role_res = client.post(
            "/api/sessions/s1/speakers/mic:spk_1",
            json={"role": ""},
        )
        assert clear_role_res.status_code == 200
        assert clear_role_res.json()["speaker"]["role"] is None

        client.post("/api/sessions/s1/speakers/mic:spk_1", json={"role": "moderator"})
        keep_role_res = client.post("/api/sessions/s1/speakers/mic:spk_1", json={"name": "Host"})
        assert keep_role_res.json()["speaker"]["role"] == "moderator"
        null_role_res = client.post("/api/sessions/s1/speakers/mic:spk_1", json={"role": None})
        assert null_role_res.json()["speaker"]["role"] is None

        merge_res = client.post(
            "/api/sessions/s1/speakers/sys%3Aspk_1",
            json={"merge_into": "mic:spk_1"},
        )
        assert merge_res.status_code == 200

        snap2 = client.get("/api/sessions/s1/snapshot").json()
        assert len(snap2["cards"]) == 1
        # Snapshot preserves raw speaker_id + alias graph; get_segments() resolves aliases
        assert [seg["speaker_id"] for seg in snap2["segments"]] == ["mic:spk_1", "sys:spk_1"]
        assert snap2["speakers"]["sys:spk_1"]["merged_into"] == "mic:spk_1"
        assert [seg.speaker_id for seg in ctx.get_segments()] == ["mic:spk_1", "mic:spk_1"]

        # Unmerge via merge_into="" restores sys:spk_1 losslessly
        unmerge_res = client.post(
            "/api/sessions/s1/speakers/sys%3Aspk_1",
            json={"merge_into": ""},
        )
        assert unmerge_res.status_code == 200
        assert unmerge_res.json()["speaker"]["merged_into"] is None

        snap3 = client.get("/api/sessions/s1/snapshot").json()
        assert snap3["speakers"]["sys:spk_1"]["merged_into"] is None
        assert [seg["speaker_id"] for seg in snap3["segments"]] == ["mic:spk_1", "sys:spk_1"]
        assert [seg.speaker_id for seg in ctx.get_segments()] == ["mic:spk_1", "sys:spk_1"]

        # WS event stream: replay since_seq=0 excludes audio.chunk + pushes live events
        with client.websocket_connect("/ws/sessions/s1/events?since_seq=0") as ws_ev:
            seen_events: list[dict[str, object]] = []
            last_seen = 0
            while last_seen < snap3["last_seq"]:
                ev = json.loads(ws_ev.receive_text())
                assert ev["type"] != "audio.chunk"
                assert ev["seq"] > last_seen
                last_seen = ev["seq"]
                seen_events.append(ev)
            assert seen_events[0]["type"] == "audio.eos"

            # Trigger a live card while WS is connected and verify instant delivery
            live_res = client.post(
                "/api/sessions/s1/cards",
                json={"plugin": "live", "kind": "tip", "title": "Live", "body": "Pushed"},
            )
            assert live_res.status_code == 200
            live_ev = json.loads(ws_ev.receive_text())
            assert live_ev["type"] == "card.emit"
            assert live_ev["payload"]["title"] == "Live"


def test_server_strict_404_and_ws_4404_for_unknown_sessions(tmp_path: Path) -> None:
    manager = SessionManager()
    manager.create("only-one")
    app = create_app(manager, web_dist_dir=tmp_path / "no_dist")
    assert app.state.sessions.list_ids() == ["only-one"]

    with TestClient(app) as client:
        assert client.get("/api/sessions/ghost/snapshot").status_code == 404
        assert client.get("/api/sessions/ghost/events").status_code == 404
        assert (
            client.post("/api/sessions/ghost/speakers/mic:spk_1", json={"name": "X"}).status_code
            == 404
        )
        assert (
            client.post(
                "/api/sessions/ghost/cards",
                json={"plugin": "p", "kind": "k", "title": "t", "body": "b"},
            ).status_code
            == 404
        )

        # WS /events closes with 4404 for unknown session
        with (
            pytest.raises(WebSocketDisconnect) as ev_exc,
            client.websocket_connect("/ws/sessions/ghost/events") as ws_ev,
        ):
            ws_ev.receive_text()
        assert ev_exc.value.code == 4404

        # WS /audio/{track} closes with 4404 for unknown session
        with (
            pytest.raises(WebSocketDisconnect) as aud_exc,
            client.websocket_connect("/ws/sessions/ghost/audio/mic") as ws_aud,
        ):
            ws_aud.receive_text()
        assert aud_exc.value.code == 4404

    # Must NEVER silently spawn unknown sessions
    assert manager.has("ghost") is False
    assert manager.list_ids() == ["only-one"]


async def test_server_sse_stream_and_static_serving(tmp_path: Path) -> None:
    dist_dir = tmp_path / "dist"
    (dist_dir / "assets").mkdir(parents=True)
    (dist_dir / "index.html").write_text("<html><body>Sidear UI</body></html>", encoding="utf-8")
    (dist_dir / "assets" / "app.js").write_text("console.log('ok');", encoding="utf-8")

    manager = SessionManager()
    ctx = manager.create("sse-demo")
    await ctx.emit_card(plugin="p", kind="k", title="Hello SSE", body="Body")
    app = create_app(manager, web_dist_dir=dist_dir, sse_heartbeat_sec=0.05)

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


# ---------------------------------------------------------------------------
# 6. Hardening regressions: CSWSH, SSE shutdown, runtime leaks, parity & WAV
# ---------------------------------------------------------------------------


async def test_speaker_cycle_guard_and_empty_name_color_ignored() -> None:
    ctx = SessionContext("spk-guard")
    await ctx.update_speaker("mic:spk_1", name="Alice", color="#3b82f6")
    await ctx.update_speaker("sys:spk_1", name="Bob", color="#10b981")

    # Whitespace-only name and color must be ignored (matching web/src/store.ts)
    await ctx.update_speaker("mic:spk_1", name="   ", color="   ")
    alice = ctx.speakers.get("mic:spk_1")
    assert alice is not None
    assert alice.name == "Alice"
    assert alice.color == "#3b82f6"

    # Trimmed non-empty values apply cleanly
    await ctx.update_speaker("mic:spk_1", name="  Alice Chen  ", color="  #f59e0b  ")
    alice = ctx.speakers.get("mic:spk_1")
    assert alice is not None
    assert alice.name == "Alice Chen"
    assert alice.color == "#f59e0b"

    # Merge A -> B, then attempt cycle B -> A: must NOT form a cycle
    await ctx.update_speaker("sys:spk_1", merge_into="mic:spk_1")
    assert ctx.speakers.resolve("sys:spk_1") == "mic:spk_1"

    await ctx.update_speaker("mic:spk_1", merge_into="sys:spk_1")
    raw_b = ctx.speakers.get("mic:spk_1", resolve_alias=False)
    raw_a = ctx.speakers.get("sys:spk_1", resolve_alias=False)
    assert raw_b is not None and raw_b.merged_into is None
    assert raw_a is not None and raw_a.merged_into == "mic:spk_1"
    assert ctx.speakers.resolve("mic:spk_1") == "mic:spk_1"
    assert ctx.speakers.resolve("sys:spk_1") == "mic:spk_1"
    await ctx.close()


async def test_card_duplicate_id_upsert_and_nonpositive_ttl() -> None:
    ctx = SessionContext("card-upsert")
    await ctx.emit_card(plugin="p", kind="info", title="v1", body="first", card_id="dup-1")
    await ctx.emit_card(plugin="p", kind="info", title="other", body="stay", card_id="keep-1")
    await ctx.emit_card(plugin="p", kind="warn", title="v2", body="updated", card_id="dup-1")

    assert [c.card_id for c in ctx.cards] == ["keep-1", "dup-1"]
    assert ctx.get_card("dup-1") is not None
    assert ctx.get_card("dup-1").title == "v2"  # type: ignore[union-attr]
    assert [c["card_id"] for c in ctx.snapshot()["cards"]] == ["keep-1", "dup-1"]

    # ttl_sec <= 0 expires immediately (never retained in cards or snapshot)
    await ctx.emit_card(
        plugin="p", kind="hint", title="zero", body="gone", card_id="z0", ttl_sec=0.0
    )
    await ctx.emit_card(
        plugin="p", kind="hint", title="neg", body="gone", card_id="z-neg", ttl_sec=-5.0
    )
    assert ctx.get_card("z0") is None
    assert ctx.get_card("z-neg") is None
    assert [c["card_id"] for c in ctx.snapshot()["cards"]] == ["keep-1", "dup-1"]

    # Upserting an existing card_id with ttl_sec <= 0 removes it immediately
    await ctx.emit_card(
        plugin="p", kind="warn", title="expired", body="bye", card_id="dup-1", ttl_sec=0.0
    )
    assert ctx.get_card("dup-1") is None
    assert [c["card_id"] for c in ctx.snapshot()["cards"]] == ["keep-1"]
    await ctx.close()


def test_wav_decoding_8_24_32_bit_and_invalid_width(tmp_path: Path) -> None:
    # 8-bit unsigned PCM
    wav8 = _write_wav(tmp_path / "pcm8.wav", bytes([0, 128, 255]), sampwidth=1)
    out8 = array.array("h")
    out8.frombytes(load_wav_as_pcm16(wav8))
    assert list(out8) == [-32768, 0, 32512]

    # 24-bit signed little-endian PCM
    vals24 = [-0x800000, 0, 0x123456, 0x7FFFFF]
    raw24 = b"".join(v.to_bytes(3, "little", signed=True) for v in vals24)
    wav24 = _write_wav(tmp_path / "pcm24.wav", raw24, sampwidth=3)
    out24 = array.array("h")
    out24.frombytes(load_wav_as_pcm16(wav24))
    assert list(out24) == [-32768, 0, 0x1234, 32767]

    # 32-bit signed little-endian PCM
    vals32 = [-0x80000000, 0, 0x12345678, 0x7FFFFFFF]
    raw32 = b"".join(v.to_bytes(4, "little", signed=True) for v in vals32)
    wav32 = _write_wav(tmp_path / "pcm32.wav", raw32, sampwidth=4)
    out32 = array.array("h")
    out32.frombytes(load_wav_as_pcm16(wav32))
    assert list(out32) == [-32768, 0, 0x1234, 32767]

    # Unsupported sample width raises ValueError cleanly
    from sidear.sources.file_replay import _decode_to_int16

    with pytest.raises(ValueError, match="Unsupported WAV sample width"):
        _decode_to_int16(b"\x00" * 5, 5)


async def test_bus_subscription_unsubscribe() -> None:
    bus = EventBus()
    seen_a: list[int] = []
    seen_b: list[int] = []

    async def _on_a(ev: Event) -> None:
        seen_a.append(ev.seq)

    async def _on_b(ev: Event) -> None:
        seen_b.append(ev.seq)

    sub_a = bus.subscribe((EventType.CARD_EMIT,), _on_a, name="a")
    bus.subscribe((EventType.CARD_EMIT,), _on_b, name="b")

    bus.publish(Event(type=EventType.CARD_EMIT, source="t", payload={"title": "1"}))
    await bus.drain(timeout=2.0)
    assert seen_a == [1]
    assert seen_b == [1]

    await sub_a.unsubscribe()
    await sub_a.unsubscribe()  # idempotent

    bus.publish(Event(type=EventType.CARD_EMIT, source="t", payload={"title": "2"}))
    await bus.drain(timeout=2.0)
    await bus.stop()

    assert seen_a == [1]
    assert seen_b == [1, 2]
    assert sub_a.runner._closed is True


async def test_runtime_multi_source_failure_cancels_siblings() -> None:
    ctx = SessionContext("multi-src-fail")
    sibling_cancelled = False
    sibling_stopped = False

    class _FailingSource(Source):
        id = "fail-src"

        async def run(self, run_ctx: SessionContext) -> None:
            await run_ctx.push_audio("mic", _make_sine_pcm16(0.05), source=self.id)
            await asyncio.sleep(0.01)
            raise RuntimeError("mic capture died")

    class _HangingSource(Source):
        id = "hang-src"

        async def run(self, run_ctx: SessionContext) -> None:
            nonlocal sibling_cancelled
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                sibling_cancelled = True
                raise

        async def stop(self) -> None:
            nonlocal sibling_stopped
            sibling_stopped = True

    rt = SidearRuntime(ctx).add_source(_FailingSource()).add_source(_HangingSource())
    with pytest.raises(RuntimeError, match="mic capture died"):
        await rt.run_until_complete()

    assert sibling_stopped is True
    assert sibling_cancelled is True
    assert rt._source_tasks == []
    assert ctx.bus._closed is True
    assert ctx.audio.tracks() == []


async def test_runtime_partial_start_rollback_cleans_up_bus_and_started_plugins() -> None:
    events: list[str] = []

    class _GoodProc(Processor):
        id = "good-proc"
        subscribes = (EventType.AUDIO_CHUNK,)

        async def start(self, ctx: SessionContext) -> None:
            events.append("good.start")

        async def on_event(self, ctx: SessionContext, event: Event) -> None:
            return None

        async def stop(self, ctx: SessionContext) -> None:
            events.append("good.stop")

    class _BadProc(Processor):
        id = "bad-proc"
        subscribes = (EventType.AUDIO_CHUNK,)

        async def start(self, ctx: SessionContext) -> None:
            events.append("bad.start")
            raise RuntimeError("bad proc init failed")

        async def on_event(self, ctx: SessionContext, event: Event) -> None:
            return None

        async def stop(self, ctx: SessionContext) -> None:
            events.append("bad.stop")

    class _NeverStartedSink(Sink):
        id = "late-sink"
        subscribes = (EventType.CARD_EMIT,)

        async def start(self, ctx: SessionContext) -> None:
            events.append("sink.start")

        async def on_event(self, ctx: SessionContext, event: Event) -> None:
            return None

        async def stop(self, ctx: SessionContext) -> None:
            events.append("sink.stop")

    ctx = SessionContext("partial-start")
    rt = (
        SidearRuntime(ctx)
        .add_processor(_GoodProc())
        .add_processor(_BadProc())
        .add_sink(_NeverStartedSink())
    )
    with pytest.raises(RuntimeError, match="bad proc init failed"):
        await rt.run_until_complete()

    assert events == ["good.start", "bad.start", "good.stop"]
    assert rt._started is False
    assert ctx.bus._closed is True
    assert ctx.bus._subs == []


def test_server_ws_cswsh_origin_validation(tmp_path: Path) -> None:
    manager = SessionManager()
    manager.create("s1")
    app = create_app(manager, web_dist_dir=tmp_path / "no_dist")

    with TestClient(app) as client:
        # Disallowed external Origin rejected pre-accept (1008) on both WS routes
        for path in ("/ws/sessions/s1/events", "/ws/sessions/s1/audio/mic"):
            with (
                pytest.raises(WebSocketDisconnect) as exc_info,
                client.websocket_connect(path, headers={"Origin": "https://evil.example"}),
            ):
                pass
            assert exc_info.value.code == 1008

        # Origin: null (sandboxed iframe / file://) rejected pre-accept
        with (
            pytest.raises(WebSocketDisconnect) as null_exc,
            client.websocket_connect("/ws/sessions/s1/events", headers={"Origin": "null"}),
        ):
            pass
        assert null_exc.value.code == 1008

        # Disallowed Origin on unknown session is rejected with 1008 (no 4404 session oracle)
        with (
            pytest.raises(WebSocketDisconnect) as ghost_exc,
            client.websocket_connect(
                "/ws/sessions/ghost/events", headers={"Origin": "https://evil.example"}
            ),
        ):
            pass
        assert ghost_exc.value.code == 1008

        # Allowed CORS origins (including uppercase + trailing slash normalization) succeed
        with client.websocket_connect(
            "/ws/sessions/s1/events", headers={"Origin": "http://localhost:5173"}
        ):
            pass
        with client.websocket_connect(
            "/ws/sessions/s1/events", headers={"Origin": "HTTP://LOCALHOST:5173/"}
        ):
            pass

        # Same-origin with Host header succeeds
        with client.websocket_connect(
            "/ws/sessions/s1/events",
            headers={"Host": "127.0.0.1:8765", "Origin": "http://127.0.0.1:8765"},
        ):
            pass

        # Native non-browser clients omitting Origin remain allowed
        with client.websocket_connect("/ws/sessions/s1/events"):
            pass


def test_ws_ingest_rejects_text_frame_with_1003_and_handles_closed_bus(tmp_path: Path) -> None:
    manager = SessionManager()
    ctx = manager.create("s1")
    app = create_app(manager, web_dist_dir=tmp_path / "no_dist")

    with TestClient(app) as client:
        with client.websocket_connect("/ws/sessions/s1/audio/mic") as ws_audio:
            ws_audio.send_text("unexpected text frame")
            with pytest.raises(WebSocketDisconnect) as exc_info:
                ws_audio.receive_text()
            assert exc_info.value.code == 1003

        # 0 bytes pushed before 1003 rejection -> no spurious empty audio.eos
        eos_events = [ev for ev in ctx.bus.history() if ev.type == EventType.AUDIO_EOS]
        assert len(eos_events) == 0

        # Closed bus mid-stream closes cleanly with 1001 instead of crashing ASGI handler
        with client.websocket_connect("/ws/sessions/s1/audio/mic") as ws_audio2:
            asyncio.run(ctx.close())
            ws_audio2.send_bytes(_make_sine_pcm16(0.05))
            with pytest.raises(WebSocketDisconnect) as closed_exc:
                ws_audio2.receive_text()
            assert closed_exc.value.code == 1001


async def test_server_serve_asset_blocks_path_traversal(tmp_path: Path) -> None:
    dist_dir = tmp_path / "dist"
    (dist_dir / "assets").mkdir(parents=True)
    (dist_dir / "assets" / "ok.js").write_text("console.log('safe');", encoding="utf-8")
    (dist_dir / "secret.txt").write_text("TOP SECRET", encoding="utf-8")
    (tmp_path / "outside.txt").write_text("OUTSIDE SECRET", encoding="utf-8")

    app = create_app(SessionManager(), web_dist_dir=dist_dir)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        ok = await client.get("/assets/ok.js")
        assert ok.status_code == 200
        assert "safe" in ok.text

        for bad_path in (
            "/assets/../secret.txt",
            "/assets/..%2Fsecret.txt",
            "/assets/../../outside.txt",
            "/assets/sub/../../secret.txt",
        ):
            resp = await client.get(bad_path)
            assert resp.status_code == 404, f"Expected 404 for {bad_path}, got {resp.status_code}"


async def test_server_sse_signal_shutdown_exits_without_unretrieved_task_exceptions() -> None:
    loop = asyncio.get_running_loop()
    loop_errors: list[dict[str, Any]] = []
    prev_handler = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: loop_errors.append(context))

    try:
        manager = SessionManager()
        ctx = manager.create("sse-shutdown")
        await ctx.emit_card(plugin="p", kind="k", title="Before Shutdown", body="Body")
        app = create_app(manager, sse_heartbeat_sec=0.05)

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:

            async def _trigger_shutdown() -> None:
                await asyncio.sleep(0.08)
                # Wake SSE strictly via signal_shutdown (bus still open!)
                signal_shutdown(app)

            driver = asyncio.create_task(_trigger_shutdown())
            resp = await asyncio.wait_for(
                client.get("/api/sessions/sse-shutdown/events?since_seq=0"),
                timeout=2.0,
            )
            await driver

        assert resp.status_code == 200
        assert "Before Shutdown" in resp.text
        assert ": keepalive" in resp.text

        # Also test bus stop completing next_task with StopAsyncIteration during shutdown
        manager2 = SessionManager()
        ctx2 = manager2.create("sse-stop-race")
        app2 = create_app(manager2, sse_heartbeat_sec=0.03)
        transport2 = httpx.ASGITransport(app=app2)
        async with httpx.AsyncClient(transport=transport2, base_url="http://test") as client2:

            async def _close_and_shutdown() -> None:
                await asyncio.sleep(0.05)
                await ctx2.close()
                signal_shutdown(app2)

            driver2 = asyncio.create_task(_close_and_shutdown())
            resp2 = await asyncio.wait_for(
                client2.get("/api/sessions/sse-stop-race/events?since_seq=0"),
                timeout=2.0,
            )
            await driver2

        assert resp2.status_code == 200
        await ctx.close()
        gc.collect()
        await asyncio.sleep(0)
        assert loop_errors == []
    finally:
        loop.set_exception_handler(prev_handler)


async def test_bus_subscribe_stream_drains_buffered_events_on_stop() -> None:
    bus = EventBus()
    received: list[int] = []
    got_first = asyncio.Event()
    resume_consumer = asyncio.Event()

    async def _consumer() -> None:
        async for ev in bus.subscribe_stream(since_seq=0):
            received.append(ev.seq)
            if ev.seq == 1:
                got_first.set()
                await resume_consumer.wait()

    task = asyncio.create_task(_consumer())
    await asyncio.sleep(0)

    bus.publish(Event(type=EventType.CARD_EMIT, source="p", payload={"title": "1"}))
    await asyncio.wait_for(got_first.wait(), timeout=2.0)

    # Buffer seq 2 and 3 while consumer is paused, then stop the bus before resuming.
    bus.publish(Event(type=EventType.CARD_EMIT, source="p", payload={"title": "2"}))
    bus.publish(Event(type=EventType.CARD_EMIT, source="p", payload={"title": "3"}))
    await bus.stop()

    resume_consumer.set()
    await asyncio.wait_for(task, timeout=2.0)
    assert received == [1, 2, 3]

    # Subscribing after bus.stop() still replays history and terminates without hanging.
    post_stop = [ev.seq async for ev in bus.subscribe_stream(since_seq=0)]
    assert post_stop == [1, 2, 3]


def test_server_ws_malformed_ipv6_origin_and_host_rejected_without_500(tmp_path: Path) -> None:
    assert _normalize_origin("http://[invalid") is None
    assert _normalize_origin("http://[::1") is None
    assert _normalize_origin("http://::1]") is None

    manager = SessionManager()
    manager.create("s1")
    app = create_app(manager, web_dist_dir=tmp_path / "no_dist")

    with TestClient(app) as client:
        bad_header_sets = (
            {"Origin": "http://[invalid"},
            {"Origin": "http://[::1"},
            {"Origin": "https://evil.example", "Host": "[invalid"},
        )
        for path in ("/ws/sessions/s1/events", "/ws/sessions/s1/audio/mic"):
            for headers in bad_header_sets:
                with (
                    pytest.raises(WebSocketDisconnect) as exc_info,
                    client.websocket_connect(path, headers=headers),
                ):
                    pass
                assert exc_info.value.code == 1008


async def test_speaker_updated_whitespace_and_null_parity(tmp_path: Path) -> None:
    manager = SessionManager()
    ctx = manager.create("s1")
    app = create_app(manager, web_dist_dir=tmp_path / "no_dist")

    await ctx.update_speaker("mic:spk_1", name="Alice", role="Host")
    await ctx.update_speaker("sys:spk_1", name="Bob", role="Guest", merge_into="mic:spk_1")
    assert ctx.speakers.resolve("sys:spk_1") == "mic:spk_1"

    # Whitespace merge_into via REST unmerges and normalizes wire payload to ""
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        res_unmerge = await client.post(
            "/api/sessions/s1/speakers/sys:spk_1",
            json={"merge_into": "   "},
        )
        assert res_unmerge.status_code == 200
        assert res_unmerge.json()["speaker"]["merged_into"] is None
        assert res_unmerge.json()["event"]["payload"]["merge_into"] == ""
        assert ctx.speakers.resolve("sys:spk_1") == "sys:spk_1"

        res_role = await client.post(
            "/api/sessions/s1/speakers/mic:spk_1",
            json={"role": "   "},
        )
        assert res_role.status_code == 200
        assert res_role.json()["speaker"]["role"] is None
        assert res_role.json()["event"]["payload"]["role"] == ""

    # Raw speaker.updated with explicit None unmerges + clears role and normalizes wire payload
    await ctx.update_speaker("sys:spk_1", role="Guest", merge_into="mic:spk_1")
    assert ctx.speakers.resolve("sys:spk_1") == "mic:spk_1"
    ev_null = await ctx.emit(
        EventType.SPEAKER_UPDATED,
        source="api",
        payload={"speaker_id": "sys:spk_1", "merge_into": None, "role": None},
    )
    assert ev_null.payload["merge_into"] == ""
    assert ev_null.payload["role"] == ""
    raw_sys = ctx.speakers.get("sys:spk_1", resolve_alias=False)
    assert raw_sys is not None
    assert raw_sys.merged_into is None
    assert raw_sys.role is None

    # Absent merge_into / role keys remain no-ops and are not injected into payload
    await ctx.update_speaker("sys:spk_1", role="Panelist", merge_into="mic:spk_1")
    ev_absent = await ctx.emit(
        EventType.SPEAKER_UPDATED,
        source="api",
        payload={"speaker_id": "sys:spk_1", "name": "Alice (Renamed)"},
    )
    assert "merge_into" not in ev_absent.payload
    assert "role" not in ev_absent.payload
    assert ctx.speakers.resolve("sys:spk_1") == "mic:spk_1"
    assert ctx.speakers.get("mic:spk_1").role == "Panelist"  # type: ignore[union-attr]
    await manager.close_all()


async def test_card_non_finite_ttl_rejected_with_422_and_atomic_seq_rollback(
    tmp_path: Path,
) -> None:
    manager = SessionManager()
    ctx = manager.create("s1")
    app = create_app(manager, web_dist_dir=tmp_path / "no_dist")

    ev1 = await ctx.emit_card(plugin="p", kind="k", title="valid-1", body="ok", ttl_sec=10.0)
    assert ev1.seq == 1

    stream_seen: list[Event] = []

    async def _watch_stream() -> None:
        async for ev in ctx.bus.subscribe_stream(since_seq=1):
            stream_seen.append(ev)

    watcher = asyncio.create_task(_watch_stream())
    await asyncio.sleep(0)

    # Non-finite ttl_sec via emit_card raises ValidationError with atomic seq rollback
    for bad in (float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ValidationError):
            await ctx.emit_card(plugin="p", kind="k", title="ghost", body="bad", ttl_sec=bad)
    assert ctx.bus.last_seq == 1
    assert len(ctx.cards) == 1
    assert stream_seen == []

    # REST POST with raw JSON NaN / Infinity / -Infinity returns HTTP 422 and zero ghost broadcast
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        for raw_ttl in ("NaN", "Infinity", "-Infinity"):
            raw_body = (
                f'{{"plugin":"p","kind":"k","title":"bad","body":"b","ttl_sec":{raw_ttl}}}'
            ).encode()
            resp = await client.post(
                "/api/sessions/s1/cards",
                content=raw_body,
                headers={"Content-Type": "application/json"},
            )
            assert resp.status_code == 422

    assert ctx.bus.last_seq == 1
    assert len(ctx.cards) == 1
    assert stream_seen == []

    # Next valid card commits cleanly at seq == 2 with zero gaps
    ev2 = await ctx.emit_card(plugin="p", kind="k", title="valid-2", body="ok")
    assert ev2.seq == 2
    await ctx.close()
    await asyncio.wait_for(watcher, timeout=2.0)
    assert [ev.seq for ev in stream_seen] == [2]


def test_session_manager_validates_session_id_and_guards_record_dir_traversal(
    tmp_path: Path,
) -> None:
    rec_root = tmp_path / "recordings"
    manager = SessionManager(record_dir=rec_root)

    # Empty / whitespace-only session IDs are rejected
    for bad_id in ("", "   ", "\t\n"):
        with pytest.raises(ValueError, match="session_id"):
            manager.create(bad_id)
        with pytest.raises(ValueError, match="session_id"):
            SessionContext(bad_id)

    # Normal session IDs preserve exact sanitized subdir names under rec_root
    resolved_root = rec_root.resolve()
    for normal_id in ("default", "meeting-1"):
        ctx = manager.create(normal_id)
        assert ctx.session_id == normal_id
        assert ctx.audio.record_dir == resolved_root / normal_id

    # Whitespace around a valid ID is stripped cleanly
    trimmed = manager.create("  standup-2  ")
    assert trimmed.session_id == "standup-2"
    assert trimmed.audio.record_dir == resolved_root / "standup-2"

    # Traversal / path-separator inputs stay strictly inside rec_root
    pcm = _make_sine_pcm16(0.05)
    for tricky_id in ("..", "../escape", "/etc", "a/b"):
        ctx = manager.create(tricky_id)
        assert ctx.audio.record_dir is not None
        assert ctx.audio.record_dir != resolved_root
        assert ctx.audio.record_dir.is_relative_to(resolved_root)
        ctx.audio.append("mic", pcm)
        wav_path = ctx.audio.recording_path("mic")
        assert wav_path is not None
        assert wav_path.resolve().is_relative_to(resolved_root)
        ctx.audio.close()

    # Symlink escape inside rec_root is rejected by resolve() containment check
    outside_dir = tmp_path / "outside"
    outside_dir.mkdir()
    rec_root.mkdir(exist_ok=True)
    (rec_root / "evil-link").symlink_to(outside_dir)
    with pytest.raises(ValueError, match="Invalid recording directory"):
        manager.create("evil-link")


async def test_kernel_drops_late_delta_and_prevents_phantom_speakers_and_negative_limit() -> None:
    ctx = SessionContext("kernel-boundary")
    sink = _CollectorSink()
    sink.subscribes = (EventType.TRANSCRIPT_DELTA, EventType.TRANSCRIPT_FINAL)
    rt = SidearRuntime(ctx).add_sink(sink)
    await rt.start()

    stream_seen: list[Event] = []

    async def _watch() -> None:
        async for ev in ctx.bus.subscribe_stream(since_seq=0):
            stream_seen.append(ev)

    watcher = asyncio.create_task(_watch())
    await asyncio.sleep(0)

    try:
        # Delta -> final via typed emit_transcript preserves t_start/t_end when omitted
        ev_d = await ctx.emit_transcript(
            seg_id="s1",
            track="mic",
            speaker_id="spk_1",
            text="Hello",
            t_start=1.25,
            t_end=2.0,
            final=False,
            source="asr",
        )
        ev_f = await ctx.emit_transcript(
            seg_id="s1",
            track="mic",
            speaker_id="spk_1",
            text="Hello world",
            final=True,
            source="asr",
        )
        assert (ev_d.seq, ev_f.seq) == (1, 2)
        assert ctx.segments[0].t_start == 1.25
        assert ctx.segments[0].t_end == 2.0
        assert ctx.segments[0].speaker_id == "mic:spk_1"

        # Late delta for finalized s1: dropped before _seq, _log, sinks, and streams
        ev_late = await ctx.emit_transcript(
            seg_id="s1",
            track="mic",
            speaker_id="spk_1",
            text="Stale late delta",
            t_start=1.25,
            t_end=1.5,
            final=False,
            source="asr",
        )
        assert ev_late.seq == 0
        assert ctx.bus.last_seq == 2
        # transcript.delta (seq=1) is ephemeral and excluded from _log; final (seq=2) is retained
        assert [ev.seq for ev in ctx.bus.history()] == [2]

        # Invalid transcript payload rolls back BEFORE speakers.ensure() -> zero phantom speakers
        with pytest.raises(ValueError):
            await ctx.emit(
                EventType.TRANSCRIPT_FINAL,
                source="asr",
                payload={
                    "seg_id": "bad_seg",
                    "track": "sys",
                    "speaker_id": "phantom_spk",
                    "text": "broken",
                    "t_start": "not-a-float",
                },
            )
        assert ctx.speakers.get("sys:phantom_spk") is None
        assert list(ctx.speakers.all_profiles()) == ["mic:spk_1"]
        assert ctx.bus.last_seq == 2

        # Next valid event gets seq == 3 (zero gaps)
        ev_next = await ctx.emit_transcript(
            seg_id="s2",
            track="sys",
            speaker_id="sys:guest",
            text="Second line",
            t_start=3.0,
            t_end=4.0,
            final=True,
            source="asr",
        )
        assert ev_next.seq == 3
        assert ctx.segments[-1].speaker_id == "sys:guest"

        # Negative limit rejected; limit=0 returns []
        with pytest.raises(ValueError, match="limit"):
            ctx.get_segments(limit=-1)
        assert ctx.get_segments(limit=0) == []
        assert len(ctx.get_segments(limit=1)) == 1

        await ctx.bus.drain(timeout=2.0)
    finally:
        await rt.stop()

    await asyncio.wait_for(watcher, timeout=2.0)
    assert [(ev.seq, ev.type) for ev in sink.events] == [
        (1, EventType.TRANSCRIPT_DELTA),
        (2, EventType.TRANSCRIPT_FINAL),
        (3, EventType.TRANSCRIPT_FINAL),
    ]
    assert [ev.seq for ev in stream_seen] == [1, 2, 3]


def test_server_cards_endpoint_idempotent_card_id_upsert(tmp_path: Path) -> None:
    manager = SessionManager()
    manager.create("s1")
    app = create_app(manager, web_dist_dir=tmp_path / "no_dist")

    with TestClient(app) as client:
        r1 = client.post(
            "/api/sessions/s1/cards",
            json={
                "card_id": "glossary-kv",
                "plugin": "jargon",
                "kind": "glossary",
                "title": "KV Cache v1",
                "body": "Initial body",
            },
        )
        assert r1.status_code == 200
        assert r1.json()["card"]["card_id"] == "glossary-kv"

        r2 = client.post(
            "/api/sessions/s1/cards",
            json={
                "card_id": "glossary-kv",
                "plugin": "jargon",
                "kind": "glossary",
                "title": "KV Cache v2",
                "body": "Updated body",
            },
        )
        assert r2.status_code == 200
        assert r2.json()["card"]["card_id"] == "glossary-kv"
        assert r2.json()["card"]["title"] == "KV Cache v2"

        r3 = client.post(
            "/api/sessions/s1/cards",
            json={
                "plugin": "jargon",
                "kind": "glossary",
                "title": "Auto ID",
                "body": "Fresh card",
            },
        )
        assert r3.status_code == 200
        assert r3.json()["card"]["card_id"] != "glossary-kv"

        snap = client.get("/api/sessions/s1/snapshot").json()
        assert [(c["card_id"], c["title"]) for c in snap["cards"]] == [
            ("glossary-kv", "KV Cache v2"),
            (r3.json()["card"]["card_id"], "Auto ID"),
        ]


# ---------------------------------------------------------------------------
# 7. L0 Kernel Minimal Primitives
# ---------------------------------------------------------------------------


def test_l0_models_and_canonical_enums() -> None:
    assert len(EventType) == 9
    assert EventType.USER_INPUT == "user.input"
    assert list(TrackRole) == [TrackRole.AMBIENT, TrackRole.QUERY]

    inp = UserInput(
        input_id="in-1",
        text="Explain KV cache",
        modality="voice",
        target="qa",
        reply_to="seg_3",
        audio_ref="ptt:0:3200",
        ts=123.4,
    )
    assert inp.modality == "voice"
    assert inp.audio_ref == "ptt:0:3200"

    media = MediaOut(
        media_id="m-1",
        action="play",
        channel="secretary",
        priority=10,
        replace_key="recap",
        interrupt=True,
        mime="audio/pcm",
        sample_rate=24_000,
        text="Brief recap.",
        reply_to="in-1",
        ttl_sec=15.0,
        ts=456.7,
    )
    assert media.sample_rate == 24_000
    assert media.interrupt is True

    with pytest.raises(ValidationError):
        MediaOut(media_id="bad", ttl_sec=float("nan"))
    with pytest.raises(ValidationError):
        MediaOut(media_id="bad", sample_rate=0)


async def test_media_store_put_progressive_streaming_barge_in_lru_and_close() -> None:
    store = MediaStore(max_items=2)

    # One-shot put + stream + metadata
    meta = store.put("oneshot", b"hello-audio", mime="audio/wav", sample_rate=24_000, channel="sec")
    assert meta == MediaMeta(
        media_id="oneshot",
        mime="audio/wav",
        sample_rate=24_000,
        channel="sec",
        complete=True,
        cancelled=False,
    )
    assert store.has("oneshot") is True
    assert store.get_meta("oneshot") == meta
    got_oneshot = [c async for c in store.stream("oneshot")]
    assert got_oneshot == [b"hello-audio"]

    # Progressive streaming with concurrent readers starting before & after chunk 1
    writer = store.open_stream("live-1", mime="audio/pcm", sample_rate=24_000, channel="reply")
    assert isinstance(writer, MediaStreamWriter)
    assert store.get_meta("live-1") == MediaMeta(
        media_id="live-1",
        mime="audio/pcm",
        sample_rate=24_000,
        channel="reply",
        complete=False,
        cancelled=False,
    )

    early_chunks: list[bytes] = []
    late_chunks: list[bytes] = []

    async def _read_into(media_id: str, dest: list[bytes]) -> None:
        async for chunk in store.stream(media_id):
            dest.append(chunk)

    t_early = asyncio.create_task(_read_into("live-1", early_chunks))
    await asyncio.sleep(0)

    writer.write(b"chunk-1:")
    await asyncio.sleep(0)
    assert early_chunks == [b"chunk-1:"]

    # Second concurrent reader joins after chunk 1 and still gets chunk 1 onward
    t_late = asyncio.create_task(_read_into("live-1", late_chunks))
    await asyncio.sleep(0)
    writer.write(b"chunk-2")
    writer.finish()
    writer.finish()  # idempotent
    await asyncio.wait_for(asyncio.gather(t_early, t_late), timeout=2.0)

    assert early_chunks == [b"chunk-1:", b"chunk-2"]
    assert late_chunks == [b"chunk-1:", b"chunk-2"]
    assert store.get_meta("live-1").complete is True  # type: ignore[union-attr]
    with pytest.raises(RuntimeError):
        writer.write(b"after-finish")

    # LRU eviction: touch "oneshot" so "live-1" is evicted when a 3rd item is added
    assert store.get_meta("oneshot") is not None
    w2 = store.open_stream("live-2", mime="audio/pcm", channel="sec")
    assert store.has("oneshot") is True
    assert store.has("live-2") is True
    assert store.has("live-1") is False

    # Instant barge-in via cancel_channel wakes blocked reader and marks writer cancelled
    cancelled_chunks: list[bytes] = []
    t_barge = asyncio.create_task(_read_into("live-2", cancelled_chunks))
    await asyncio.sleep(0)
    w2.write(b"part-1")
    await asyncio.sleep(0)
    assert cancelled_chunks == [b"part-1"]

    count = store.cancel_channel("sec")
    assert count == 2  # cancels both "oneshot" and "live-2" on channel "sec"
    await asyncio.wait_for(t_barge, timeout=2.0)
    assert w2.cancelled is True
    assert store.has("live-2") is False
    assert store.has("oneshot") is False
    with pytest.raises(RuntimeError):
        w2.write(b"too-late")

    # close() cancels active stream & clears store
    w3 = store.open_stream("live-3", mime="audio/pcm", channel="reply")
    close_chunks: list[bytes] = []
    t_close = asyncio.create_task(_read_into("live-3", close_chunks))
    await asyncio.sleep(0)
    store.close()
    await asyncio.wait_for(t_close, timeout=2.0)
    assert w3.cancelled is True
    assert store.has("live-3") is False
    with pytest.raises(RuntimeError):
        store.put("after-close", b"x", mime="audio/wav")


def test_audio_ring_buffer_track_roles_privacy_and_per_track_sample_rate(tmp_path: Path) -> None:
    rec_dir = tmp_path / "rec"
    buf = AudioRingBuffer(max_seconds=1.0, record_dir=rec_dir)

    # Defaults for unseen tracks
    assert buf.track_role("unseen") == TrackRole.AMBIENT
    assert buf.track_sample_rate("unseen") == SAMPLE_RATE

    # Private QUERY track never leaks to disk WAV even when record_dir is set
    pcm_query = _make_sine_pcm16(0.25, rate=16_000)
    ref_q, t0_q, t1_q = buf.append("ptt", pcm_query, role=TrackRole.QUERY)
    assert (t0_q, t1_q) == (0.0, 0.25)
    assert buf.track_role("ptt") == TrackRole.QUERY
    assert buf.read_pcm(ref_q) == pcm_query
    assert buf.recording_path("ptt") is None
    assert not (rec_dir / "ptt.wav").exists()

    # Ambient 24 kHz track records with accurate 24 kHz timestamps and WAV header
    pcm_24k = _make_sine_pcm16(0.5, rate=24_000)  # 24,000 bytes
    ref_24, t0_24, t1_24 = buf.append("out24", pcm_24k, role=TrackRole.AMBIENT, sample_rate=24_000)
    assert (t0_24, t1_24) == (0.0, 0.5)
    assert buf.track_sample_rate("out24") == 24_000
    wav_mem = buf.read_wav_bytes(ref_24)
    with wave.open(io.BytesIO(wav_mem), "rb") as wf:
        assert wf.getframerate() == 24_000
        assert wf.readframes(wf.getnframes()) == pcm_24k

    # Role / sample_rate mismatch on existing track is rejected
    with pytest.raises(ValueError, match="role mismatch"):
        buf.append("ptt", pcm_query, role=TrackRole.AMBIENT)
    with pytest.raises(ValueError, match="sample_rate mismatch"):
        buf.append("out24", pcm_24k, sample_rate=16_000)

    rec_path = buf.recording_path("out24")
    assert rec_path == rec_dir / "out24.wav"
    buf.close()

    with wave.open(str(rec_path), "rb") as wf:
        assert wf.getframerate() == 24_000
        assert wf.readframes(wf.getnframes()) == pcm_24k


async def test_bus_excludes_transcript_delta_from_log_and_scopes_min_chars() -> None:
    ctx = SessionContext("bus-l0")
    ctx.bus._max_log = 3

    ev_keep = await ctx.emit_card(plugin="p", kind="k", title="Keep me", body="stay")
    live_stream_types: list[EventType] = []

    async def _watch() -> None:
        async for ev in ctx.bus.subscribe_stream(since_seq=ev_keep.seq):
            live_stream_types.append(ev.type)

    watcher = asyncio.create_task(_watch())
    await asyncio.sleep(0)

    # Multi-type subscriber with min_chars=10 must still receive audio.eos and short user.input
    multi_seen: list[tuple[EventType, str]] = []

    async def _on_multi(ev: Event) -> None:
        multi_seen.append((ev.type, str(ev.payload.get("text", ev.payload.get("track", "")))))

    ctx.bus.subscribe(
        (
            EventType.TRANSCRIPT_DELTA,
            EventType.TRANSCRIPT_FINAL,
            EventType.AUDIO_EOS,
            EventType.USER_INPUT,
        ),
        _on_multi,
        gate=GatePolicy(min_chars=10),
        name="multi",
    )

    # Flood 10 deltas (far above max_log=3): never evicts ev_keep, stays in snapshot & live stream
    for i in range(10):
        await ctx.emit_transcript(
            seg_id="live_seg",
            track="mic",
            speaker_id="spk_1",
            text=f"hi {i}",  # < 10 chars -> filtered by min_chars on multi subscriber
            final=False,
        )

    await ctx.emit_transcript(
        seg_id="long_seg", track="mic", speaker_id="spk_1", text="short", final=True
    )
    await ctx.emit_transcript(
        seg_id="long_seg_2",
        track="mic",
        speaker_id="spk_1",
        text="This sentence passes min_chars",
        final=True,
    )
    await ctx.end_track("mic")
    await ctx.emit_user_input(text="why?")  # only 4 chars, must NOT be dropped by min_chars!

    await ctx.bus.drain(timeout=2.0)

    # Active non-final segment still visible in snapshot()
    snap_segs = {s["seg_id"]: s for s in ctx.snapshot()["segments"]}
    assert snap_segs["live_seg"]["is_final"] is False
    assert snap_segs["live_seg"]["text"] == "hi 9"

    # EventBus._log never contains transcript.delta
    hist_types = [ev.type for ev in ctx.bus.history()]
    assert EventType.TRANSCRIPT_DELTA not in hist_types

    # Subscriber dropped short transcripts, kept long final + audio.eos + short user.input
    assert multi_seen == [
        (EventType.TRANSCRIPT_FINAL, "This sentence passes min_chars"),
        (EventType.AUDIO_EOS, "mic"),
        (EventType.USER_INPUT, "why?"),
    ]

    await ctx.close()
    await asyncio.wait_for(watcher, timeout=2.0)
    # Live stream STILL received all 10 transcript.delta events
    assert live_stream_types.count(EventType.TRANSCRIPT_DELTA) == 10


async def test_session_context_l0_inputs_media_segments_and_manager_runtime() -> None:
    manager = SessionManager()
    ctx = manager.create("l0-sess", max_inputs=3)

    # Duplicate register() of same instance is idempotent; different instance raises ValueError
    assert manager.register(ctx) is ctx
    with pytest.raises(ValueError, match="Session already exists"):
        manager.register(SessionContext("l0-sess"))

    # push_audio / end_track propagate TrackRole cleanly
    ev_chunk = await ctx.push_audio("ptt", _make_sine_pcm16(0.1), role=TrackRole.QUERY)
    assert ev_chunk.payload["role"] == "query"
    ev_eos = await ctx.end_track("ptt")  # inferred from AudioRingBuffer
    assert ev_eos.payload == {"track": "ptt", "role": "query"}

    # TranscriptSegment.seq, t_session, since_seq, and case-insensitive query
    ev_s1 = await ctx.emit_transcript(
        seg_id="s1", track="sys", speaker_id="spk_1", text="Kubernetes rollout plan", final=True
    )
    ev_s2 = await ctx.emit_transcript(
        seg_id="s2",
        track="sys",
        speaker_id="spk_1",
        text="Envoy mesh config",
        t_session=42.5,
        final=True,
    )
    segs = ctx.get_segments()
    assert [s.seq for s in segs] == [ev_s1.seq, ev_s2.seq]
    assert segs[0].t_session is not None and segs[0].t_session >= 0.0
    assert segs[1].t_session == 42.5
    assert [s.seg_id for s in ctx.get_segments(since_seq=ev_s1.seq)] == ["s2"]
    assert [s.seg_id for s in ctx.get_segments(query="KUBE")] == ["s1"]
    assert [s.seg_id for s in ctx.get_segments(since_seq=ev_s1.seq, query="envoy")] == ["s2"]

    # Bounded user.input + get_inputs() + snapshot()["inputs"] + Card.reply_to
    for i in range(4):
        await ctx.emit_user_input(
            input_id=f"in-{i}",
            text=f"question {i}",
            modality="voice" if i == 3 else "text",
            target="qa",
            reply_to="s1",
            audio_ref="ptt:0:3200" if i == 3 else None,
        )
    assert [u.input_id for u in ctx.inputs] == ["in-1", "in-2", "in-3"]
    assert [u.input_id for u in ctx.get_inputs(limit=2)] == ["in-2", "in-3"]
    assert ctx.get_inputs(0) == []
    assert [u["input_id"] for u in ctx.snapshot()["inputs"]] == ["in-1", "in-2", "in-3"]

    ev_card = await ctx.emit_card(
        plugin="qa", kind="answer", title="Answer", body="Details", reply_to="in-3"
    )
    assert ev_card.payload["reply_to"] == "in-3"
    assert ctx.get_card(ev_card.payload["card_id"]).reply_to == "in-3"  # type: ignore[union-attr]

    # emit_media (auto-fills mime/sample_rate from MediaStore) + stop_media barge-in
    w_sec = ctx.media.open_stream("m-sec", mime="audio/pcm", sample_rate=24_000, channel="sec")
    w_rep = ctx.media.open_stream("m-rep", mime="audio/pcm", sample_rate=24_000, channel="reply")
    ev_play = await ctx.emit_media(
        media_id="m-sec", channel="sec", priority=0, replace_key="recap", text="Summary"
    )
    assert ev_play.payload["mime"] == "audio/pcm"
    assert ev_play.payload["sample_rate"] == 24_000
    assert ev_play.payload["action"] == "play"

    # stop_media(media_id=...) cancels only that item and preserves sibling channel
    ev_stop_one = await ctx.stop_media(media_id="m-rep")
    assert w_rep.cancelled is True
    assert w_sec.cancelled is False
    assert ev_stop_one.payload["action"] == "stop"
    assert ev_stop_one.payload["media_id"] == "m-rep"
    assert ev_stop_one.payload["channel"] == "reply"

    # stop_media(channel="sec") cancels channel and leaves media_id=""
    ev_stop_ch = await ctx.stop_media(channel="sec")
    assert w_sec.cancelled is True
    assert ev_stop_ch.payload["action"] == "stop"
    assert ev_stop_ch.payload["channel"] == "sec"
    assert ev_stop_ch.payload["media_id"] == ""

    # SessionManager runtime ownership & close_session()
    stopped = False

    class _FlagSink(Sink):
        id = "flag"
        subscribes = (EventType.CARD_EMIT,)

        async def on_event(self, _ctx: SessionContext, _ev: Event) -> None:
            return None

        async def stop(self, _ctx: SessionContext) -> None:
            nonlocal stopped
            stopped = True

    rt = SidearRuntime(ctx).add_sink(_FlagSink())
    assert manager.attach_runtime("l0-sess", rt) is rt
    assert manager.get_runtime("l0-sess") is rt
    await rt.start()

    assert await manager.close_session("l0-sess") is True
    assert await manager.close_session("l0-sess") is False
    assert stopped is True
    assert manager.has("l0-sess") is False
    assert manager.get_runtime("l0-sess") is None

    # Plain session without attached runtime also closes cleanly via close_session()
    ctx_plain = manager.create("plain")
    assert await manager.close_session("plain") is True
    assert ctx_plain.bus._closed is True


async def test_runtime_start_order_live_attach_detach_cooperative_stop_and_no_restart() -> None:
    lifecycle: list[str] = []
    ctx = SessionContext("rt-l0")

    class _EarlyStartProc(Processor):
        id = "early-proc"
        subscribes = (EventType.USER_INPUT,)

        async def start(self, _ctx: SessionContext) -> None:
            lifecycle.append("proc.start")

        async def on_event(self, p_ctx: SessionContext, event: Event) -> None:
            lifecycle.append(f"proc.event:{event.payload['text']}")
            await p_ctx.emit_card(
                plugin=self.id,
                kind="reply",
                title="Re",
                body=event.payload["text"],
                reply_to=event.payload["input_id"],
            )

        async def flush(self, _ctx: SessionContext) -> None:
            lifecycle.append("proc.flush")

        async def stop(self, _ctx: SessionContext) -> None:
            lifecycle.append("proc.stop")

    class _LiveSink(Sink):
        def __init__(self, sink_id: str) -> None:
            self.id = sink_id
            self.subscribes = (EventType.CARD_EMIT,)
            self.cards: list[str] = []

        async def start(self, _ctx: SessionContext) -> None:
            lifecycle.append(f"sink:{self.id}.start")

        async def on_event(self, _ctx: SessionContext, event: Event) -> None:
            self.cards.append(str(event.payload["body"]))

        async def stop(self, _ctx: SessionContext) -> None:
            lifecycle.append(f"sink:{self.id}.stop")

    class _CoopSource(Source):
        id = "coop-src"

        def __init__(self) -> None:
            self._stop = asyncio.Event()
            self.cancelled = False

        async def run(self, s_ctx: SessionContext) -> None:
            try:
                await self._stop.wait()
                await s_ctx.end_track("coop", source=self.id)
            except asyncio.CancelledError:
                self.cancelled = True
                raise

        async def stop(self) -> None:
            lifecycle.append("src.stop")
            self._stop.set()

    # Track whether bus.start() runs strictly AFTER processor/sink start()
    orig_bus_start = ctx.bus.start

    def _traced_bus_start() -> None:
        lifecycle.append("bus.start")
        orig_bus_start()

    ctx.bus.start = _traced_bus_start  # type: ignore[method-assign]

    p1 = _EarlyStartProc()
    s1 = _LiveSink("s1")
    rt = SidearRuntime(ctx).add_processor(p1).add_sink(s1)
    await rt.start()
    assert lifecycle[:3] == ["proc.start", "sink:s1.start", "bus.start"]

    # Live attach source + sink while running
    coop = _CoopSource()
    s2 = _LiveSink("s2")
    await rt.attach_source(coop)
    await rt.attach_sink(s2)
    assert rt.list_plugins() == {
        "sources": ["coop-src"],
        "processors": ["early-proc"],
        "sinks": ["s1", "s2"],
    }

    await ctx.emit_user_input(text="first")
    await ctx.bus.drain(timeout=2.0)
    assert s1.cards == ["first"]
    assert s2.cards == ["first"]

    # Live detach s2 and p1 by id -> stopped symmetrically and stop receiving new events
    assert await rt.detach_sink("s2") is True
    assert await rt.detach_sink("s2") is False
    assert await rt.detach_processor("early-proc") is True
    assert rt.list_plugins() == {"sources": ["coop-src"], "processors": [], "sinks": ["s1"]}
    assert "sink:s2.stop" in lifecycle
    assert "proc.flush" in lifecycle
    assert "proc.stop" in lifecycle

    # Post-detach user input does NOT trigger detached processor or detached sink
    await ctx.emit_user_input(text="ignored")
    await ctx.emit_card(plugin="direct", kind="k", title="T", body="only-s1")
    await ctx.bus.drain(timeout=2.0)
    assert s1.cards == ["first", "only-s1"]
    assert s2.cards == ["first"]

    # Live attach a fresh processor & second source, then detach_source while running
    p2 = _EarlyStartProc()
    p2.id = "live-proc"
    extra_src = _CoopSource()
    extra_src.id = "extra-src"
    await rt.attach_processor(p2)
    await rt.attach_source(extra_src)
    assert rt.list_plugins() == {
        "sources": ["coop-src", "extra-src"],
        "processors": ["live-proc"],
        "sinks": ["s1"],
    }
    await ctx.emit_user_input(text="live-attached")
    await ctx.bus.drain(timeout=2.0)
    assert s1.cards == ["first", "only-s1", "live-attached"]
    assert await rt.detach_source("extra-src") is True
    assert extra_src.cancelled is False
    assert rt.list_plugins()["sources"] == ["coop-src"]

    # Active media stream closed on rt.stop(); cooperative source exits cleanly without cancellation
    w_media = ctx.media.open_stream("m-rt", mime="audio/pcm")
    await rt.stop()
    assert coop.cancelled is False
    assert w_media.cancelled is True
    assert any(
        ev.type == EventType.AUDIO_EOS and ev.payload["track"] == "coop" for ev in ctx.bus.history()
    )
    # Detached plugins were NOT double-stopped during rt.stop() (p1 + p2 = 2 stops total)
    assert lifecycle.count("proc.stop") == 2
    assert lifecycle.count("sink:s2.stop") == 1
    assert lifecycle.count("sink:s1.stop") == 1

    # Restarting a closed runtime is forbidden
    with pytest.raises(RuntimeError, match="closed"):
        await rt.start()


async def test_media_store_byte_cap_and_stream_idle_timeout() -> None:
    store = MediaStore(max_items=4, max_bytes_per_item=10)
    with pytest.raises(ValueError, match="max_bytes_per_item"):
        MediaStore(max_bytes_per_item=0)

    # Oversized one-shot put fails cleanly and leaves no dangling entry
    with pytest.raises(ValueError, match="max_bytes_per_item"):
        store.put("too-big", b"0123456789X", mime="audio/pcm")
    assert store.has("too-big") is False

    # Streaming write rejects chunk pushing total over cap without mutating existing data
    writer = store.open_stream("capped", mime="audio/pcm", sample_rate=16_000)
    writer.write(b"12345")
    with pytest.raises(ValueError, match="max_bytes_per_item"):
        writer.write(b"67890X")
    writer.write(b"67890")
    writer.finish()
    assert b"".join([c async for c in store.stream("capped")]) == b"1234567890"

    # Forgotten/crashed producer never hangs readers past idle_timeout_sec
    hung = store.open_stream("hung", mime="audio/pcm")
    hung.write(b"hi")
    t0 = time.monotonic()
    chunks = [c async for c in store.stream("hung", idle_timeout_sec=0.04)]
    elapsed = time.monotonic() - t0
    assert chunks == [b"hi"]
    assert elapsed < 0.5
    with pytest.raises(ValueError, match="idle_timeout_sec"):
        _ = [c async for c in store.stream("capped", idle_timeout_sec=0.0)]
    store.close()


async def test_server_media_ws_shutdown_sample_rate_role_1008_and_header_sanitization(
    tmp_path: Path,
) -> None:
    from sidear.server import signal_shutdown

    manager = SessionManager()
    ctx = manager.create("srv-fix")

    # 1. ?sample_rate= on audio_ingest_ws, accept()-before-close(1008), and live WS shutdown (1001)
    app_ws = create_app(manager, web_dist_dir=tmp_path / "no_dist")
    with TestClient(app_ws) as client:
        with client.websocket_connect("/ws/sessions/srv-fix/audio/mic?sample_rate=48000") as ws:
            ws.send_bytes(b"\x01\x00" * 160)
        assert ctx.audio.track_sample_rate("mic") == 48_000

        with (
            pytest.raises(WebSocketDisconnect) as bad_role,
            client.websocket_connect("/ws/sessions/srv-fix/audio/ptt?role=bogus") as ws_bad,
        ):
            ws_bad.receive_text()
        assert bad_role.value.code == 1008

        # Active connected /events and /audio WS exit immediately with 1001 on signal_shutdown
        with client.websocket_connect(
            f"/ws/sessions/srv-fix/events?since_seq={ctx.bus.last_seq}"
        ) as ws_ev:
            client.portal.call(signal_shutdown, app_ws)
            with pytest.raises(WebSocketDisconnect) as ev_shut:
                ws_ev.receive_text()
            assert ev_shut.value.code == 1001

        with (
            pytest.raises(WebSocketDisconnect) as aud_shut,
            client.websocket_connect("/ws/sessions/srv-fix/audio/mic") as ws_aud,
        ):
            ws_aud.receive_text()
        assert aud_shut.value.code == 1001

    # Also verify reusing ONE app across two TestClient loops + shutdown mid-stream works cleanly
    app_ws_audio = create_app(manager, web_dist_dir=tmp_path / "no_dist")
    with (
        TestClient(app_ws_audio) as client,
        client.websocket_connect("/ws/sessions/srv-fix/audio/mic2") as ws_first_loop,
    ):
        ws_first_loop.send_bytes(b"\x01\x00" * 40)
    with (
        TestClient(app_ws_audio) as client,
        client.websocket_connect("/ws/sessions/srv-fix/audio/mic2") as ws_live_aud,
    ):
        ws_live_aud.send_bytes(b"\x02\x00" * 80)
        client.portal.call(signal_shutdown, app_ws_audio)
        with pytest.raises(WebSocketDisconnect) as aud_mid:
            ws_live_aud.receive_text()
        assert aud_mid.value.code == 1001

    # 2. X-Sidear-Channel CRLF sanitization + 404 on cancelled meta + clean shutdown on live stream
    app_http = create_app(manager, web_dist_dir=tmp_path / "no_dist")
    ctx.media.put("crlf-m", b"abc", mime="audio/pcm", channel="reply\r\nX-Injected: bad")
    w_live = ctx.media.open_stream("live-m", mime="audio/pcm", channel="reply")
    w_live.write(b"part1")

    loop = asyncio.get_running_loop()
    loop_errors: list[dict[str, Any]] = []
    prev_handler = loop.get_exception_handler()
    loop.set_exception_handler(lambda _l, info: loop_errors.append(info))
    try:
        transport = httpx.ASGITransport(app=app_http)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as aclient:
            resp = await aclient.get("/api/sessions/srv-fix/media/crlf-m")
            assert resp.status_code == 200
            assert "\r" not in resp.headers["x-sidear-channel"]
            assert "\n" not in resp.headers["x-sidear-channel"]
            assert "x-injected" not in resp.headers

            # Pre-cancelled entry returns 404 instead of empty 200
            w_cancelled = ctx.media.open_stream("dead-m", mime="audio/pcm")
            w_cancelled._entry.cancelled = True
            assert (await aclient.get("/api/sessions/srv-fix/media/dead-m")).status_code == 404

            # Active unfinished media stream exits promptly on signal_shutdown(app)
            async def _trigger_shutdown() -> None:
                await asyncio.sleep(0.05)
                signal_shutdown(app_http)

            driver = asyncio.create_task(_trigger_shutdown())
            sresp = await asyncio.wait_for(
                aclient.get("/api/sessions/srv-fix/media/live-m"),
                timeout=2.0,
            )
            await driver
            assert sresp.status_code == 200
            assert sresp.content == b"part1"

        gc.collect()
        await asyncio.sleep(0)
        assert loop_errors == []
    finally:
        loop.set_exception_handler(prev_handler)
        await manager.close_all()


async def test_session_and_mcp_reject_blank_namespace_and_empty_media_play() -> None:
    from sidear.mcp_bridge import McpBridge

    manager = SessionManager()
    ctx = manager.create("ns-guard")
    bridge = McpBridge(manager, default_session_id="ns-guard")
    try:
        seq0 = ctx.bus.last_seq
        with pytest.raises(ValueError, match="namespace"):
            await ctx.patch_state("   ", {"x": 1})
        with pytest.raises(ValueError, match="namespace"):
            await ctx.emit(
                EventType.STATE_PATCH, source="test", payload={"namespace": "  ", "data": 1}
            )
        assert ctx.bus.last_seq == seq0

        with pytest.raises(Exception) as ns_exc:
            await bridge.mcp.call_tool(
                "session_patch_state", {"namespace": "   ", "data": {"a": 1}}
            )
        assert isinstance(ns_exc.value.__cause__, ValueError)
        assert "namespace" in str(ns_exc.value.__cause__)

        for bad_args in ({"action": "play"}, {"action": "play", "text": "   ", "media_id": "  "}):
            with pytest.raises(Exception) as media_exc:
                await bridge.mcp.call_tool("session_emit_media", bad_args)
            assert isinstance(media_exc.value.__cause__, ValueError)
            assert "requires non-empty text or media_id" in str(media_exc.value.__cause__)
        assert ctx.bus.last_seq == seq0
    finally:
        await manager.close_all()
