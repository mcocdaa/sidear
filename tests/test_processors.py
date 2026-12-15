"""Offline tests for ASR processors, MCP bridge, CLI subtitle sink, and CLI."""

from __future__ import annotations

import array
import asyncio
import gc
import io
import json
import math
import os
import signal
import socket
import time
import wave
from pathlib import Path
from typing import Any

import httpx
import pytest
import uvicorn
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from sidear.cli import (
    _resolve_port,
    build_parser,
    load_dotenv,
    main,
)
from sidear.composition import ServeConfig, build_serve_app, managed_runtime
from sidear.core import (
    SAMPLE_RATE,
    SPEAKER_PALETTE,
    Event,
    EventType,
    Processor,
    SessionContext,
    SessionManager,
    SidearRuntime,
    TrackRole,
)
from sidear.core.audio_buffer import pcm16_rms
from sidear.mcp_bridge import McpBridge
from sidear.processors import (
    DeepSeekASRProcessor,
    MockASRProcessor,
)
from sidear.providers import select_asr
from sidear.server import SidearUvicornServer, create_app, signal_shutdown
from sidear.sinks import CliSubtitleSink
from sidear.sinks.cli_subtitle import _HEX_TO_ANSI
from sidear.sources import FileReplaySource


def _tone_pcm(duration_sec: float, *, amp: int = 8000, freq: float = 440.0) -> bytes:
    n = int(SAMPLE_RATE * duration_sec)
    samples = array.array(
        "h",
        (int(amp * math.sin(2.0 * math.pi * freq * i / SAMPLE_RATE)) for i in range(n)),
    )
    return samples.tobytes()


def _silence_pcm(duration_sec: float) -> bytes:
    return b"\x00\x00" * int(SAMPLE_RATE * duration_sec)


def _write_wav(path: Path, pcm: bytes) -> Path:
    with wave.open(str(path), "wb") as wf:
        wf.setnchannels(1)
        wf.setsampwidth(2)
        wf.setframerate(SAMPLE_RATE)
        wf.writeframes(pcm)
    return path


def _extract_wav_from_multipart(body: bytes) -> bytes:
    idx = body.find(b"RIFF")
    assert idx != -1, "RIFF WAV header missing in multipart body"
    end = body.rfind(b"\r\n--")
    assert end > idx
    return body[idx:end]


class _FakeTTY(io.StringIO):
    def isatty(self) -> bool:
        return True


def _decode_tool_json(result: Any) -> dict[str, Any]:
    """Extract JSON payload from mcp 2.x MCPServer.call_tool() result."""
    if hasattr(result, "structuredContent") and result.structuredContent is not None:
        return dict(result.structuredContent)
    content = getattr(result, "content", result)
    if isinstance(content, tuple):
        content = content[0]
    if isinstance(content, list) and content:
        first = content[0]
        text = getattr(first, "text", None)
        if text is not None:
            return json.loads(text)
    if isinstance(result, dict):
        return result
    raise AssertionError(f"Unexpected call_tool result format: {result!r}")


# ---------------------------------------------------------------------------
# 1. DeepSeekASRProcessor (offline httpx.MockTransport)
# ---------------------------------------------------------------------------


async def test_deepseek_asr_vad_gating_wav_upload_and_silence_finalization() -> None:
    captured: list[tuple[str, str, bytes]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        wav_bytes = _extract_wav_from_multipart(request.content)
        captured.append((str(request.url), request.headers.get("authorization", ""), wav_bytes))
        return httpx.Response(
            200,
            json={"request_id": "req-1", "text": "你好 Kubernetes", "duration_ms": 1500},
            headers={"x-ds-trace-id": "trace-ok"},
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        ctx = SessionContext("ds-vad")
        asr = DeepSeekASRProcessor(
            api_key="test-fake-key-do-not-use",
            vad_rms_threshold=350.0,
            silence_ms=600,
            min_speech_ms=400,
            emit_deltas=False,
            http_client=client,
        )
        assert "test-fake-key-do-not-use" not in repr(asr)

        rt = SidearRuntime(ctx).add_processor(asr)
        await rt.start()
        try:
            # Leading silence: ignored (0 requests)
            await ctx.push_audio("mic", _silence_pcm(0.5))
            await ctx.push_audio("mic", _silence_pcm(0.5))
            await ctx.bus.drain()
            assert len(captured) == 0

            # Tiny 100ms click followed by silence (< min_speech_ms): discarded
            await ctx.push_audio("mic", _tone_pcm(0.1))
            await ctx.push_audio("mic", _silence_pcm(0.7))
            await ctx.bus.drain()
            assert len(captured) == 0

            # Real speech (1.0s) followed by trailing silence (0.7s) -> 1 finalized segment
            await ctx.push_audio("mic", _tone_pcm(0.5))
            await ctx.push_audio("mic", _tone_pcm(0.5))
            await ctx.push_audio("mic", _silence_pcm(0.7))
            await ctx.bus.drain()
        finally:
            await rt.stop()

    assert len(captured) == 1
    url, auth, wav_bytes = captured[0]
    assert url == "https://api.deepseek.com/v1/tools/asr"
    assert auth == "Bearer test-fake-key-do-not-use"
    with wave.open(io.BytesIO(wav_bytes), "rb") as wf:
        assert wf.getnchannels() == 1
        assert wf.getsampwidth() == 2
        assert wf.getframerate() == SAMPLE_RATE
        assert wf.getnframes() > 0

    finals = ctx.get_segments(final_only=True)
    assert len(finals) == 1
    assert finals[0].text == "你好 Kubernetes"
    assert finals[0].speaker_id == "mic:spk_1"
    assert finals[0].track == "mic"
    assert finals[0].is_final is True


async def test_deepseek_asr_eof_flush_and_max_utterance_split(tmp_path: Path) -> None:
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(
            200,
            json={"request_id": f"req-{calls}", "text": f"utterance {calls}", "duration_ms": 1000},
        )

    # 2.5s continuous speech with no trailing silence -> triggers max_utterance_ms split + EOF flush
    wav_path = _write_wav(tmp_path / "continuous.wav", _tone_pcm(2.5))

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        ctx = SessionContext("ds-flush")

        class _OverlapASR(DeepSeekASRProcessor):
            overlap_ms = 200

        asr = _OverlapASR(
            api_key="test-key",
            max_utterance_ms=1_500,
            min_speech_ms=300,
            emit_deltas=False,
            http_client=client,
        )
        rt = (
            SidearRuntime(ctx)
            .add_source(FileReplaySource(wav_path, chunk_ms=500, realtime=False))
            .add_processor(asr)
        )
        await rt.run_until_complete()

    finals = ctx.get_segments(final_only=True)
    assert calls == 2
    assert [s.text for s in finals] == ["utterance 1", "utterance 2"]
    assert all(s.speaker_id == "file:spk_1" for s in finals)


async def test_deepseek_asr_deltas_and_retry_backoff_and_errors() -> None:
    attempts = 0
    seen_types: list[tuple[EventType, str, str]] = []

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(
                200,
                json={"request_id": "d1", "text": "interim hello", "duration_ms": 1000},
            )
        if attempts == 2:
            return httpx.Response(
                429,
                json={"error": {"message": "too many requests"}},
                headers={"x-ds-trace-id": "trace-429"},
            )
        if attempts == 3:
            return httpx.Response(
                503,
                json={"error": {"message": "busy"}},
                headers={"x-ds-trace-id": "trace-503"},
            )
        return httpx.Response(
            200,
            json={"request_id": "f1", "text": "interim hello world", "duration_ms": 1500},
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        ctx = SessionContext("ds-delta-retry")

        async def _record(ev: Event) -> None:
            seen_types.append((ev.type, str(ev.payload["seg_id"]), str(ev.payload["text"])))

        ctx.bus.subscribe((EventType.TRANSCRIPT_DELTA, EventType.TRANSCRIPT_FINAL), _record)

        class _FastRetryASR(DeepSeekASRProcessor):
            delta_interval_ms = 600
            retry_base_delay_sec = 0.001
            max_retries = 3

        asr = _FastRetryASR(
            api_key="test-key",
            vad_rms_threshold=350.0,
            silence_ms=600,
            min_speech_ms=300,
            emit_deltas=True,
            http_client=client,
        )
        rt = SidearRuntime(ctx).add_processor(asr)
        await rt.start()
        try:
            await ctx.push_audio("sys", _tone_pcm(0.5))
            await ctx.push_audio("sys", _tone_pcm(0.5))
            await ctx.bus.drain()
            # Deterministic wait for tracked single-flight delta task (no sleep race).
            await asr.wait_idle()
            await ctx.bus.drain()
            # Trailing silence triggers finalization (which retries 429 -> 503 -> 200).
            await ctx.push_audio("sys", _silence_pcm(0.7))
            await ctx.bus.drain()
            await asr.wait_idle()
            await ctx.bus.drain()
        finally:
            await rt.stop()

    assert attempts == 4
    assert seen_types[0][0] == EventType.TRANSCRIPT_DELTA
    assert seen_types[-1][0] == EventType.TRANSCRIPT_FINAL
    # Delta and final share the exact same seg_id so Web Sink updates in-place.
    assert seen_types[0][1] == seen_types[-1][1]
    finals = ctx.get_segments(final_only=True)
    assert len(finals) == 1
    assert finals[0].text == "interim hello world"
    assert finals[0].is_final is True
    assert asr.error_count == 2


async def test_deepseek_asr_non_retryable_400_and_empty_text_suppressed() -> None:
    responses = iter(
        [
            httpx.Response(
                400,
                json={
                    "error": {
                        "message": "Unsupported audio format",
                        "code": "invalid_request_error",
                    }
                },
                headers={"x-ds-trace-id": "trace-400"},
            ),
            httpx.Response(200, json={"request_id": "empty-1", "text": "   ", "duration_ms": 500}),
        ]
    )
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return next(responses)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        ctx = SessionContext("ds-err")
        asr = DeepSeekASRProcessor(
            api_key="test-key",
            silence_ms=500,
            min_speech_ms=300,
            emit_deltas=False,
            http_client=client,
        )
        asr.max_retries = 3
        asr.retry_base_delay_sec = 0.001
        rt = SidearRuntime(ctx).add_processor(asr)
        await rt.start()
        try:
            # Utterance 1 -> 400 (must fail fast in 1 attempt, NOT retry 3x)
            await ctx.push_audio("mic", _tone_pcm(0.5))
            await ctx.push_audio("mic", _silence_pcm(0.6))
            await ctx.bus.drain()
            await asr.wait_idle()
            assert calls == 1
            assert asr.error_count == 1

            # Utterance 2 -> 200 with whitespace text -> suppressed
            await ctx.push_audio("mic", _tone_pcm(0.5))
            await ctx.push_audio("mic", _silence_pcm(0.6))
            await ctx.bus.drain()
            await asr.wait_idle()
            assert calls == 2
        finally:
            await rt.stop()

    assert ctx.segments == []


async def test_deepseek_asr_per_track_isolation_and_custom_speaker_resolver() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"request_id": "ok", "text": "hello", "duration_ms": 500})

    def custom_resolver(_pcm: bytes, track: str) -> str:
        return f"{track}:host" if track == "mic" else f"{track}:guest_1"

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        ctx = SessionContext("ds-tracks")
        asr = DeepSeekASRProcessor(
            api_key="test-key",
            silence_ms=500,
            min_speech_ms=300,
            emit_deltas=False,
            speaker_resolver=custom_resolver,
            http_client=client,
        )
        rt = SidearRuntime(ctx).add_processor(asr)
        await rt.start()
        try:
            await ctx.push_audio("mic", _tone_pcm(0.5))
            await ctx.push_audio("sys", _tone_pcm(0.5))
            await ctx.push_audio("mic", _silence_pcm(0.6))
            await ctx.push_audio("sys", _silence_pcm(0.6))
            await ctx.bus.drain()
        finally:
            await rt.stop()

    speakers = {seg.track: seg.speaker_id for seg in ctx.get_segments(final_only=True)}
    assert speakers == {"mic": "mic:host", "sys": "sys:guest_1"}
    assert pcm16_rms(_silence_pcm(0.1)) == 0.0
    assert pcm16_rms(_tone_pcm(0.1, amp=8000)) > 5000.0


async def test_deepseek_asr_transport_retry_and_stale_delta_cancelled() -> None:
    calls = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            # Slow delta that should be cancelled before finalization commits.
            await asyncio.sleep(5.0)
            return httpx.Response(200, json={"request_id": "stale", "text": "STALE"})
        if calls == 2:
            raise httpx.ConnectTimeout("simulated timeout", request=request)
        return httpx.Response(
            200,
            json={"request_id": "ok", "text": "final wins cleanly", "duration_ms": 1000},
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        ctx = SessionContext("ds-cancel")
        asr = DeepSeekASRProcessor(
            api_key="test-key",
            silence_ms=500,
            min_speech_ms=300,
            emit_deltas=True,
            http_client=client,
        )
        asr.delta_interval_ms = 400
        asr.retry_base_delay_sec = 0.001
        asr.max_retries = 3
        rt = SidearRuntime(ctx).add_processor(asr)
        await rt.start()
        try:
            await ctx.push_audio("mic", _tone_pcm(0.5))
            await ctx.bus.drain()
            # Trigger trailing silence immediately while delta task is sleeping.
            await ctx.push_audio("mic", _silence_pcm(0.6))
            await ctx.bus.drain()
        finally:
            await rt.stop()

    finals = ctx.get_segments(final_only=True)
    assert len(finals) == 1
    assert finals[0].text == "final wins cleanly"
    assert finals[0].is_final is True
    assert asr.error_count == 1


async def test_deepseek_asr_audio_eos_flushes_only_target_track() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        is_mic = b'filename="mic.wav"' in request.content
        text = "mic flushed on eos" if is_mic else "sys flushed later"
        return httpx.Response(200, json={"request_id": "ok", "text": text, "duration_ms": 500})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        ctx = SessionContext("ds-eos")
        asr = DeepSeekASRProcessor(
            api_key="test-key",
            silence_ms=1_000,
            min_speech_ms=300,
            emit_deltas=False,
            http_client=client,
        )
        rt = SidearRuntime(ctx).add_processor(asr)
        await rt.start()
        try:
            # Both tracks speak with no trailing silence
            await ctx.push_audio("mic", _tone_pcm(0.5))
            await ctx.push_audio("sys", _tone_pcm(0.5))
            await ctx.bus.drain()
            assert ctx.get_segments(final_only=True) == []

            # Only mic hits audio.eos -> mic finalizes immediately while sys stays buffered
            await ctx.end_track("mic", source="ws-ingest")
            await ctx.bus.drain()
            await asr.wait_idle()
            await ctx.bus.drain()

            finals_mid = ctx.get_segments(final_only=True)
            assert [(s.track, s.text) for s in finals_mid] == [("mic", "mic flushed on eos")]
        finally:
            await rt.stop()

    # Remaining sys track flushed cleanly during rt.stop()
    finals_all = ctx.get_segments(final_only=True)
    assert [(s.track, s.text) for s in finals_all] == [
        ("mic", "mic flushed on eos"),
        ("sys", "sys flushed later"),
    ]


async def test_deepseek_asr_concurrent_tracks_no_starvation_and_per_track_order() -> None:
    mic_started = asyncio.Event()
    release_mic_first = asyncio.Event()
    completion_order: list[str] = []
    mic_calls = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal mic_calls
        if b'filename="mic.wav"' in request.content:
            mic_calls += 1
            if mic_calls == 1:
                mic_started.set()
                await release_mic_first.wait()
                completion_order.append("mic-1")
                return httpx.Response(200, json={"request_id": "m1", "text": "mic first"})
            completion_order.append("mic-2")
            return httpx.Response(200, json={"request_id": "m2", "text": "mic second"})
        completion_order.append("sys-1")
        return httpx.Response(200, json={"request_id": "s1", "text": "sys fast"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        ctx = SessionContext("ds-concurrent")
        asr = DeepSeekASRProcessor(
            api_key="test-key",
            silence_ms=500,
            min_speech_ms=300,
            emit_deltas=False,
            http_client=client,
        )
        rt = SidearRuntime(ctx).add_processor(asr)
        await rt.start()
        try:
            # Start slow mic utterance 1 + queued mic utterance 2
            await ctx.push_audio("mic", _tone_pcm(0.5))
            await ctx.push_audio("mic", _silence_pcm(0.6))
            await ctx.bus.drain()
            await asyncio.wait_for(mic_started.wait(), timeout=2.0)

            await ctx.push_audio("mic", _tone_pcm(0.5))
            await ctx.push_audio("mic", _silence_pcm(0.6))

            # Meanwhile sys finishes rapidly and must NOT be blocked behind mic-1!
            await ctx.push_audio("sys", _tone_pcm(0.5))
            await ctx.push_audio("sys", _silence_pcm(0.6))
            await ctx.bus.drain()

            # Wait briefly for sys-1 to emit while mic-1 is still blocked; mic-2 may transcribe
            # concurrently (no HTTP head-of-line stall) but must NOT emit before mic-1!
            for _ in range(50):
                if any(s.track == "sys" for s in ctx.get_segments(final_only=True)):
                    break
                await asyncio.sleep(0.01)
            assert [s.text for s in ctx.get_segments(final_only=True)] == ["sys fast"]
            assert "mic-2" in completion_order

            release_mic_first.set()
            await asr.wait_idle()
            await ctx.bus.drain()
        finally:
            release_mic_first.set()
            await rt.stop()

    # sys emitted first; mic HTTP calls pipelined concurrently while emissions stayed ordered
    assert "sys-1" in completion_order
    mic_texts = [s.text for s in ctx.get_segments(final_only=True) if s.track == "mic"]
    assert mic_texts == ["mic first", "mic second"]


async def test_deepseek_asr_skips_evicted_audio_ref_without_crashing() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"request_id": "ok", "text": "recovered cleanly"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        # Tiny 0.5s ring buffer so earlier byte ranges get evicted quickly
        ctx = SessionContext("ds-evict", audio_max_seconds=0.5)
        asr = DeepSeekASRProcessor(
            api_key="test-key",
            silence_ms=500,
            min_speech_ms=300,
            emit_deltas=False,
            http_client=client,
        )
        rt = SidearRuntime(ctx).add_processor(asr)
        await rt.start()
        try:
            # Fill and wrap the ring buffer directly so offset 0..8000 is evicted
            stale_ref, _, _ = ctx.audio.append("mic", _tone_pcm(0.5))
            ctx.audio.append("mic", _tone_pcm(0.5))

            # Emit an audio.chunk pointing to the already-evicted ref -> must skip cleanly
            await ctx.emit(
                EventType.AUDIO_CHUNK,
                source="test",
                payload={"track": "mic", "t_start": 0.0, "t_end": 0.5, "audio_ref": stale_ref},
            )
            await ctx.bus.drain()

            # Subsequent valid audio still transcribes normally
            await ctx.push_audio("mic", _tone_pcm(0.4))
            await ctx.end_track("mic", source="test")
            await ctx.bus.drain()
            await asr.wait_idle()
            await ctx.bus.drain()
        finally:
            await rt.stop()

    finals = ctx.get_segments(final_only=True)
    assert [s.text for s in finals] == ["recovered cleanly"]
    assert asr.error_count == 0


# ---------------------------------------------------------------------------
# 2. MockASRProcessor + FileReplaySource + CliSubtitleSink E2E
# ---------------------------------------------------------------------------


async def test_mock_asr_replay_and_cli_subtitle_sink_e2e(tmp_path: Path) -> None:
    # 1.5s WAV @ 500ms chunks -> 3 chunks; chunks_per_utterance=2 -> 1 complete + 1 flushed at EOF
    wav_path = _write_wav(tmp_path / "demo.wav", _tone_pcm(1.5))
    plain_buf = io.StringIO()
    tty_buf = _FakeTTY()

    ctx = SessionContext("mock-e2e")
    asr = MockASRProcessor(
        phrases=("First deterministic line.", "Second flushed tail line."),
        chunks_per_utterance=2,
        emit_deltas=True,
        speakers=("spk_1", "spk_2"),
    )
    plain_sink = CliSubtitleSink(stream=plain_buf, color=False, show_deltas=True, sink_id="plain")
    tty_sink = CliSubtitleSink(stream=tty_buf, color=True, show_deltas=True, sink_id="tty")

    rt = (
        SidearRuntime(ctx)
        .add_source(FileReplaySource(wav_path, track="file", chunk_ms=500, realtime=False))
        .add_processor(asr)
        .add_sink(plain_sink)
        .add_sink(tty_sink)
    )
    await rt.run_until_complete()

    finals = ctx.get_segments(final_only=True)
    assert len(finals) == 2
    assert finals[0].text == "First deterministic line."
    assert finals[0].speaker_id == "file:spk_1"
    assert finals[1].text == "Second flushed tail line."
    assert finals[1].speaker_id == "file:spk_2"

    plain_out = plain_buf.getvalue()
    assert "First deterministic line." in plain_out
    assert "Second flushed tail line." in plain_out
    assert "..." in plain_out  # delta preview rendered
    assert "\x1b[" not in plain_out

    tty_out = tty_buf.getvalue()
    assert "\x1b[" in tty_out  # ANSI color codes present
    assert "\r\x1b[2K" in tty_out  # delta line overwrite sequence


async def test_cli_subtitle_sink_speaker_updates_and_cards() -> None:
    buf = io.StringIO()
    ctx = SessionContext("sink-events")
    sink = CliSubtitleSink(stream=buf, color=False)
    rt = SidearRuntime(ctx).add_sink(sink)
    await rt.start()
    try:
        await ctx.update_speaker("mic:spk_1", name="Alice", role="Interviewer")
        await ctx.update_speaker("sys:spk_2", merge_into="mic:spk_1")
        await ctx.emit(
            EventType.TRANSCRIPT_FINAL,
            source="mock-asr",
            payload={
                "seg_id": "s1",
                "track": "mic",
                "speaker_id": "mic:spk_1",
                "text": "Tell me about your distributed cache.",
                "t_start": 65.0,
                "t_end": 68.0,
            },
        )
        await ctx.emit_card(
            plugin="jargon",
            kind="term",
            title="Consistent Hashing",
            body="Minimizes key remapping when nodes join or leave.",
        )
        await ctx.bus.drain()
    finally:
        await rt.stop()

    out = buf.getvalue()
    assert "[speaker] updated mic:spk_1 -> Alice (Interviewer)" in out
    assert "[speaker] merged sys:spk_2 -> mic:spk_1 (Alice (Interviewer))" in out
    assert "[01:05] [mic] Alice (Interviewer): Tell me about your distributed cache." in out
    assert "[card:term/jargon] Consistent Hashing — Minimizes key remapping" in out


async def test_mock_asr_audio_eos_and_cli_subtitle_unified_palette() -> None:
    assert tuple(_HEX_TO_ANSI.keys()) == SPEAKER_PALETTE
    assert "#f97316" in _HEX_TO_ANSI

    buf = io.StringIO()
    ctx = SessionContext("mock-eos")
    asr = MockASRProcessor(
        phrases=("Flushed via EOS.",),
        chunks_per_utterance=4,
        emit_deltas=False,
    )
    sink = CliSubtitleSink(stream=buf, color=True, show_deltas=False)
    rt = SidearRuntime(ctx).add_processor(asr).add_sink(sink)
    await rt.start()
    try:
        # Assign 7th palette color (#f97316 orange) to verify ANSI rendering
        await ctx.update_speaker("mic:spk_1", name="OrangeSpk", color="#f97316")
        await ctx.push_audio("mic", _tone_pcm(0.5))
        await ctx.bus.drain()
        assert ctx.get_segments(final_only=True) == []

        # audio.eos immediately finalizes partial utterance without runtime stop
        await ctx.end_track("mic", source="ws-ingest")
        await ctx.bus.drain()
        finals = ctx.get_segments(final_only=True)
        assert len(finals) == 1
        assert finals[0].text == "Flushed via EOS."
    finally:
        await rt.stop()

    assert _HEX_TO_ANSI["#f97316"] in buf.getvalue()
    assert "Flushed via EOS." in buf.getvalue()


# ---------------------------------------------------------------------------
# 3. McpBridge (external transport adapter): all 9 tools + strict sessions
# ---------------------------------------------------------------------------


async def test_mcp_bridge_all_nine_tools_direct_and_streamable_http() -> None:
    sessions = SessionManager()
    ctx = sessions.create("interview-1")
    ctx.context_docs["resume"] = "Candidate: Zhang San, 6y Go/Kubernetes."
    ctx.context_docs["rubric"] = "Probe distributed systems & observability."

    await ctx.emit(
        EventType.TRANSCRIPT_DELTA,
        source="mock-asr",
        payload={
            "seg_id": "s_live",
            "track": "sys",
            "speaker_id": "spk_1",
            "text": "working on...",
        },
    )
    await ctx.emit(
        EventType.TRANSCRIPT_FINAL,
        source="mock-asr",
        payload={
            "seg_id": "s_1",
            "track": "sys",
            "speaker_id": "spk_1",
            "text": "We migrated our RPC mesh to Envoy and Kubernetes.",
            "t_start": 1.0,
            "t_end": 4.2,
        },
    )
    await ctx.update_speaker("sys:spk_1", name="Zhang San", role="Candidate")
    await ctx.update_speaker("sys:spk_2", merge_into="sys:spk_1")

    bridge = McpBridge(sessions, default_session_id="interview-1")
    assert not isinstance(bridge, Processor)
    tools = await bridge.mcp.list_tools()
    tool_names = {t.name for t in tools}
    assert tool_names == {
        "session_get_transcript",
        "session_get_speakers",
        "session_get_state",
        "session_get_context",
        "session_get_inputs",
        "session_patch_state",
        "session_emit_card",
        "session_update_speaker",
        "session_emit_media",
    }

    # Strict session lookup: unknown session raises ValueError listing active sessions
    with pytest.raises(ValueError, match=r"Session not found: ghost.*interview-1"):
        bridge._get_session("ghost")
    with pytest.raises(Exception) as mcp_err:
        await bridge.mcp.call_tool("session_get_transcript", {"session_id": "ghost"})
    assert isinstance(mcp_err.value.__cause__, ValueError)
    assert "Session not found: ghost" in str(mcp_err.value.__cause__)
    assert "interview-1" in str(mcp_err.value.__cause__)
    assert sessions.has("ghost") is False

    # Direct MCP tool calls
    tr = _decode_tool_json(
        await bridge.mcp.call_tool("session_get_transcript", {"final_only": True})
    )
    assert tr["last_seq"] == ctx.bus.last_seq
    assert tr["count"] == 1
    assert tr["segments"][0]["speaker_name"] == "Zhang San"
    assert tr["segments"][0]["speaker_role"] == "Candidate"

    tr_all = _decode_tool_json(
        await bridge.mcp.call_tool("session_get_transcript", {"final_only": False})
    )
    assert tr_all["last_seq"] == ctx.bus.last_seq
    assert tr_all["count"] == 2

    spks = _decode_tool_json(
        await bridge.mcp.call_tool("session_get_speakers", {"include_merged": False})
    )
    assert spks["count"] == 1
    assert spks["speakers"][0]["speaker_id"] == "sys:spk_1"

    spks_all = _decode_tool_json(
        await bridge.mcp.call_tool("session_get_speakers", {"include_merged": True})
    )
    assert spks_all["count"] == 2

    doc_res = _decode_tool_json(
        await bridge.mcp.call_tool("session_get_context", {"name": "resume"})
    )
    assert doc_res["exists"] is True
    assert "Zhang San" in doc_res["content"]

    all_docs = _decode_tool_json(await bridge.mcp.call_tool("session_get_context", {}))
    assert all_docs["names"] == ["resume", "rubric"]
    assert all_docs["docs"] == [
        {"name": "resume", "chars": len(ctx.context_docs["resume"])},
        {"name": "rubric", "chars": len(ctx.context_docs["rubric"])},
    ]
    assert "Zhang San" not in json.dumps(all_docs)

    # Mount on FastAPI server at /mcp (Streamable HTTP) and exercise mutations over real HTTP
    app = create_app(sessions)
    bridge.mount_on(app, path="/mcp", host="127.0.0.1", json_response=True)

    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://127.0.0.1:8765",
            follow_redirects=False,
        ) as client:
            headers = {"Accept": "application/json, text/event-stream"}

            # 1. MCP initialize handshake directly on POST /mcp (zero 307 redirect!)
            init = await client.post(
                "/mcp",
                headers=headers,
                json={
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-03-26",
                        "capabilities": {},
                        "clientInfo": {"name": "pytest-agent", "version": "0.1"},
                    },
                },
            )
            assert init.status_code == 200
            mcp_sid = init.headers.get("mcp-session-id")
            assert mcp_sid
            session_headers = {**headers, "mcp-session-id": mcp_sid}

            # 2. session_patch_state (merge twice)
            patch1 = await client.post(
                "/mcp",
                headers=session_headers,
                json={
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {
                        "name": "session_patch_state",
                        "arguments": {
                            "namespace": "candidate_profile",
                            "op": "merge",
                            "data": {"skills": ["Kubernetes"], "score": {"k8s": 4}},
                        },
                    },
                },
            )
            assert patch1.status_code == 200
            patch2 = await client.post(
                "/mcp",
                headers=session_headers,
                json={
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {
                        "name": "session_patch_state",
                        "arguments": {
                            "namespace": "candidate_profile",
                            "op": "merge",
                            "data": {"score": {"envoy": 5}},
                        },
                    },
                },
            )
            assert patch2.status_code == 200

            # 3. session_get_state
            st_resp = await client.post(
                "/mcp",
                headers=session_headers,
                json={
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {
                        "name": "session_get_state",
                        "arguments": {"namespace": "candidate_profile"},
                    },
                },
            )
            assert st_resp.status_code == 200
            st_payload = json.loads(st_resp.json()["result"]["content"][0]["text"])
            assert st_payload["exists"] is True
            assert st_payload["data"] == {"skills": ["Kubernetes"], "score": {"k8s": 4, "envoy": 5}}

            # 4. session_emit_card
            card_resp = await client.post(
                "/mcp",
                headers=session_headers,
                json={
                    "jsonrpc": "2.0",
                    "id": 5,
                    "method": "tools/call",
                    "params": {
                        "name": "session_emit_card",
                        "arguments": {
                            "title": "Follow-up: Envoy xDS",
                            "body": "Ask how they handle xDS config push storms.",
                            "kind": "followup",
                            "plugin": "interviewer-agent",
                        },
                    },
                },
            )
            assert card_resp.status_code == 200

            # 5. Verify core REST snapshot immediately sees MCP mutations on the same bus!
            snap = await client.get("/api/sessions/interview-1/snapshot")
            assert snap.status_code == 200
            snap_data = snap.json()
            assert snap_data["states"]["candidate_profile"]["score"] == {"k8s": 4, "envoy": 5}
            assert len(snap_data["cards"]) == 1
            assert snap_data["cards"][0]["title"] == "Follow-up: Envoy xDS"

    await sessions.close_all()


# ---------------------------------------------------------------------------
# 4. CLI smoke tests (dotenv, replay, serve app builder)
# ---------------------------------------------------------------------------


def test_load_dotenv_safe_behavior(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        "# comment\n"
        'SIDEAR_TEST_A="alpha"\n'
        "export SIDEAR_TEST_B='beta'\n"
        "SIDEAR_TEST_EXISTING=from_file\n",
        encoding="utf-8",
    )
    monkeypatch.delenv("SIDEAR_TEST_A", raising=False)
    monkeypatch.delenv("SIDEAR_TEST_B", raising=False)
    monkeypatch.setenv("SIDEAR_TEST_EXISTING", "already_set")

    loaded = load_dotenv(env_file)
    assert loaded == 2
    assert os.environ["SIDEAR_TEST_A"] == "alpha"
    assert os.environ["SIDEAR_TEST_B"] == "beta"
    assert os.environ["SIDEAR_TEST_EXISTING"] == "already_set"


def test_cli_replay_mock_fast_and_opt_in_record(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    wav_path = _write_wav(tmp_path / "sample.wav", _tone_pcm(1.0))
    record_dir = tmp_path / "recorded"
    ctx_doc = tmp_path / "rubric.md"
    ctx_doc.write_text("# Rubric\nCheck architecture.", encoding="utf-8")

    rc = main(
        [
            "replay",
            str(wav_path),
            "--asr",
            "mock",
            "--fast",
            "--record",
            str(record_dir),
            "--context",
            f"rubric={ctx_doc}",
        ],
        load_env=False,
    )
    assert rc == 0
    captured = capsys.readouterr()
    assert "Welcome to Sidear live captioning" in captured.out
    assert (record_dir / "file.wav").is_file()


def test_cli_replay_deepseek_missing_key_fails_cleanly(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    wav_path = _write_wav(tmp_path / "sample.wav", _tone_pcm(0.5))
    monkeypatch.delenv("DEEPSEEK_API_KEY", raising=False)

    rc = main(["replay", str(wav_path), "--asr", "deepseek", "--fast"], load_env=False)
    assert rc == 1
    captured = capsys.readouterr()
    assert "DEEPSEEK_API_KEY" in captured.err


async def test_build_serve_app_wires_runtime_and_mcp_cleanly(tmp_path: Path) -> None:
    doc = tmp_path / "notes.md"
    doc.write_text("Meeting agenda: Sidear v0 demo.", encoding="utf-8")
    app, runtime = build_serve_app(
        ServeConfig(
            session_id="demo",
            asr_factory=select_asr("mock"),
            enable_mcp=True,
            enable_cli_sink=False,
            context_docs=[f"agenda={doc}"],
        )
    )
    # McpBridge is mounted as an external transport, never added as a fake Processor
    assert isinstance(app.state.mcp_bridge, McpBridge)
    assert all(not isinstance(p, McpBridge) for p in runtime._processors)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://127.0.0.1:8765",
        ) as client:
            health = await client.get("/api/health")
            assert health.status_code == 200
            snap = await client.get("/api/sessions/demo/snapshot")
            assert snap.status_code == 200
            assert snap.json()["session_id"] == "demo"
            missing = await client.get("/api/sessions/unknown/snapshot")
            assert missing.status_code == 404
            init = await client.post(
                "/mcp",
                headers={"Accept": "application/json, text/event-stream"},
                json={
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-03-26",
                        "capabilities": {},
                        "clientInfo": {"name": "smoke", "version": "0.1"},
                    },
                },
            )
            assert init.status_code == 200


def test_cli_serve_with_replay_no_hold_uses_runtime_cleanly(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    wav_path = _write_wav(tmp_path / "serve_replay.wav", _tone_pcm(1.0))
    rc = main(
        [
            "serve",
            "--replay",
            str(wav_path),
            "--asr",
            "mock",
            "--fast",
            "--no-hold",
            "--port",
            "0",
        ],
        load_env=False,
    )
    assert rc == 0
    captured = capsys.readouterr()
    assert "Welcome to Sidear live captioning" in captured.out


def test_cli_single_mechanism_flags_reject_removed_duplicates(tmp_path: Path) -> None:
    wav_path = _write_wav(tmp_path / "sample.wav", _tone_pcm(0.5))
    parser = build_parser()
    with pytest.raises(SystemExit):
        parser.parse_args(["replay", str(wav_path), "--serve"])
    with pytest.raises(SystemExit):
        parser.parse_args(["mcp", "--transport", "streamable-http"])


async def test_build_serve_app_with_replay_source_populates_snapshot(tmp_path: Path) -> None:
    wav_path = _write_wav(tmp_path / "lifespan_replay.wav", _tone_pcm(1.0))
    done = asyncio.Event()
    app, _runtime = build_serve_app(
        ServeConfig(
            session_id="replay-demo",
            asr_factory=select_asr("mock"),
            enable_mcp=False,
            enable_cli_sink=False,
            sources=(FileReplaySource(wav_path, realtime=False),),
            on_sources_done=done.set,
        )
    )
    async with app.router.lifespan_context(app):
        await asyncio.wait_for(done.wait(), timeout=5.0)
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1") as client:
            snap = await client.get("/api/sessions/replay-demo/snapshot")
            assert snap.status_code == 200
            texts = [seg["text"] for seg in snap.json()["segments"] if seg["is_final"]]
            assert any("Welcome to Sidear live captioning" in t for t in texts)


def test_cli_mcp_with_bg_replay_wires_runtime_without_fake_processor(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    wav_path = _write_wav(tmp_path / "mcp_replay.wav", _tone_pcm(1.0))
    observed_segments: list[str] = []

    async def _fake_run_stdio(self: McpBridge) -> None:
        # Wait briefly for background runtime.wait_sources_and_flush() to populate transcript
        for _ in range(50):
            ctx = self.sessions.get("mcp-demo")
            if ctx is not None and ctx.get_segments(final_only=True):
                observed_segments.extend(s.text for s in ctx.get_segments(final_only=True))
                return
            await asyncio.sleep(0.02)

    monkeypatch.setattr(McpBridge, "run_stdio", _fake_run_stdio)
    rc = main(
        [
            "mcp",
            "--session",
            "mcp-demo",
            "--replay",
            str(wav_path),
            "--asr",
            "mock",
            "--fast",
        ],
        load_env=False,
    )
    assert rc == 0
    assert any("Welcome to Sidear live captioning" in t for t in observed_segments)


async def test_mcp_session_get_transcript_lossless_merge_unmerge() -> None:
    sessions = SessionManager()
    ctx = sessions.create("merge-unmerge")
    await ctx.emit(
        EventType.TRANSCRIPT_FINAL,
        source="asr",
        payload={"seg_id": "m1", "track": "mic", "speaker_id": "spk_1", "text": "Host intro"},
    )
    await ctx.emit(
        EventType.TRANSCRIPT_FINAL,
        source="asr",
        payload={"seg_id": "s1", "track": "sys", "speaker_id": "spk_1", "text": "Guest reply"},
    )
    await ctx.update_speaker("mic:spk_1", name="Host", role="Interviewer")
    await ctx.update_speaker("sys:spk_1", name="Guest", role="Candidate")

    bridge = McpBridge(sessions, default_session_id="merge-unmerge")

    # Merge sys:spk_1 -> mic:spk_1 and emit another sys segment while merged
    await ctx.update_speaker("sys:spk_1", merge_into="mic:spk_1")
    await ctx.emit(
        EventType.TRANSCRIPT_FINAL,
        source="asr",
        payload={"seg_id": "s2", "track": "sys", "speaker_id": "spk_1", "text": "Guest detail"},
    )

    merged_tr = _decode_tool_json(
        await bridge.mcp.call_tool("session_get_transcript", {"final_only": True})
    )
    assert [s["speaker_id"] for s in merged_tr["segments"]] == [
        "mic:spk_1",
        "mic:spk_1",
        "mic:spk_1",
    ]
    assert [s["speaker_name"] for s in merged_tr["segments"]] == ["Host", "Host", "Host"]

    # Unmerge sys:spk_1 -> MCP dynamically restores sys:spk_1 identity & name
    await ctx.update_speaker("sys:spk_1", merge_into="")
    unmerged_tr = _decode_tool_json(
        await bridge.mcp.call_tool("session_get_transcript", {"final_only": True})
    )
    assert [s["speaker_id"] for s in unmerged_tr["segments"]] == [
        "mic:spk_1",
        "sys:spk_1",
        "sys:spk_1",
    ]
    assert [s["speaker_name"] for s in unmerged_tr["segments"]] == ["Host", "Guest", "Guest"]
    await sessions.close_all()


def test_cli_sidear_port_empty_and_invalid_handling(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # Empty SIDEAR_PORT="" falls back to 8765 and never breaks --version
    monkeypatch.setenv("SIDEAR_PORT", "")
    assert _resolve_port(None) == 8765
    with pytest.raises(SystemExit) as ver_exc:
        main(["--version"], load_env=False)
    assert ver_exc.value.code == 0

    # Invalid SIDEAR_PORT never breaks --version and fails cleanly inside main() on serve
    monkeypatch.setenv("SIDEAR_PORT", "not-a-port")
    with pytest.raises(SystemExit) as ver_exc2:
        main(["--version"], load_env=False)
    assert ver_exc2.value.code == 0

    rc = main(["serve", "--asr", "none"], load_env=False)
    assert rc == 1
    assert "Invalid SIDEAR_PORT" in capsys.readouterr().err


async def test_managed_runtime_cleans_up_on_start_failure() -> None:
    sessions = SessionManager()
    ctx = sessions.create("fail-start")

    class _ExplodingProc(Processor):
        id = "exploding"
        subscribes = (EventType.AUDIO_CHUNK,)

        async def start(self, _ctx: SessionContext) -> None:
            raise RuntimeError("boom during start")

        async def on_event(self, _ctx: SessionContext, _event: Event) -> None:
            return None

    rt = SidearRuntime(ctx).add_processor(_ExplodingProc())
    sessions.attach_runtime(ctx.session_id, rt)
    with pytest.raises(RuntimeError, match="boom during start"):
        async with managed_runtime(sessions, rt):
            pass

    assert ctx.bus._closed is True
    assert sessions.list_ids() == []


async def test_cli_uvicorn_graceful_shutdown_with_active_sse_client() -> None:
    app, _runtime = build_serve_app(
        ServeConfig(
            session_id="default",
            asr_factory=None,
            enable_mcp=False,
            enable_cli_sink=False,
        )
    )
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", 0))
    sock.listen(16)
    port = sock.getsockname()[1]

    config = uvicorn.Config(
        app,
        host="127.0.0.1",
        port=port,
        log_level="error",
        timeout_graceful_shutdown=2,
    )
    server = SidearUvicornServer(config, app)
    serve_task = asyncio.create_task(server.serve(sockets=[sock]))
    try:
        for _ in range(100):
            if server.started:
                break
            await asyncio.sleep(0.02)
        assert server.started

        sse_ready = asyncio.Event()
        received: list[str] = []

        async def _hold_sse() -> None:
            async with (
                httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=5.0) as client,
                client.stream("GET", "/api/sessions/default/events?since_seq=0") as resp,
            ):
                assert resp.status_code == 200
                sse_ready.set()
                async for line in resp.aiter_lines():
                    received.append(line)

        sse_task = asyncio.create_task(_hold_sse())
        await asyncio.wait_for(sse_ready.wait(), timeout=2.0)

        # Trigger shutdown while SSE client is actively connected (no deadlock!)
        server.should_exit = True
        await asyncio.wait_for(asyncio.gather(serve_task, sse_task), timeout=2.0)
        assert app.state.shutdown_event.is_set()
    finally:
        sock.close()
        if not serve_task.done():
            server.should_exit = True
            await asyncio.wait_for(serve_task, timeout=3.0)

    # Also verify handle_exit wakes app.state.shutdown_event on signal receipt
    app2, _ = build_serve_app(
        ServeConfig(
            session_id="sig-test", asr_factory=None, enable_mcp=False, enable_cli_sink=False
        )
    )
    srv2 = SidearUvicornServer(uvicorn.Config(app2, host="127.0.0.1", port=0), app2)
    assert not app2.state.shutdown_event.is_set()
    srv2.handle_exit(2, None)
    await asyncio.sleep(0)
    assert srv2.should_exit is True
    assert app2.state.shutdown_event.is_set()


async def test_deepseek_asr_delta_cannot_overtake_inflight_finalize() -> None:
    # Part A: slow final1 + fast delta2 must preserve strict [seg_1, seg_2] order.
    final1_started = asyncio.Event()
    release_final1 = asyncio.Event()
    call_idx = 0

    async def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal call_idx
        call_idx += 1
        if call_idx == 1:
            final1_started.set()
            await release_final1.wait()
            return httpx.Response(200, json={"request_id": "f1", "text": "first utterance"})
        if call_idx == 2:
            return httpx.Response(200, json={"request_id": "d2", "text": "second delta"})
        return httpx.Response(200, json={"request_id": "f2", "text": "second utterance"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        ctx = SessionContext("ds-order-delta")
        asr = DeepSeekASRProcessor(
            api_key="test-key",
            silence_ms=500,
            min_speech_ms=300,
            emit_deltas=True,
            http_client=client,
        )
        asr.delta_interval_ms = 400
        rt = SidearRuntime(ctx).add_processor(asr)
        await rt.start()
        try:
            # Utterance 1: 0.35s speech (< delta_interval_ms) + 0.6s silence -> slow final1
            await ctx.push_audio("mic", _tone_pcm(0.35))
            await ctx.push_audio("mic", _silence_pcm(0.6))
            await ctx.bus.drain()
            await asyncio.wait_for(final1_started.wait(), timeout=2.0)

            # Utterance 2: 0.5s speech (>= delta_interval_ms) spawns delta2 while final1 in-flight
            await ctx.push_audio("mic", _tone_pcm(0.5))
            await ctx.bus.drain()
            await asyncio.sleep(0.05)
            # delta2 MUST wait behind final1 so seg_2 cannot be inserted before seg_1!
            assert ctx.segments == []

            release_final1.set()
            await asr.wait_idle()
            await ctx.bus.drain()
            assert [(s.seg_id, s.is_final) for s in ctx.segments] == [
                ("mic_seg_1", True),
                ("mic_seg_2", False),
            ]

            await ctx.push_audio("mic", _silence_pcm(0.6))
            await ctx.bus.drain()
            await asr.wait_idle()
            await ctx.bus.drain()
        finally:
            await rt.stop()

    assert [(s.seg_id, s.text) for s in ctx.segments] == [
        ("mic_seg_1", "first utterance"),
        ("mic_seg_2", "second utterance"),
    ]

    # Part B: cancelling delta2 when utterance 2 finalizes must NOT cancel in-flight final1!
    final1_b_started = asyncio.Event()
    release_final1_b = asyncio.Event()
    call_b = 0

    async def handler_b(_request: httpx.Request) -> httpx.Response:
        nonlocal call_b
        call_b += 1
        if call_b == 1:
            final1_b_started.set()
            await release_final1_b.wait()
            return httpx.Response(200, json={"request_id": "fb1", "text": "first intact"})
        return httpx.Response(200, json={"request_id": "fb2", "text": "second after first"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler_b)) as client:
        ctx_b = SessionContext("ds-order-cancel-delta")
        asr_b = DeepSeekASRProcessor(
            api_key="test-key",
            silence_ms=500,
            min_speech_ms=300,
            emit_deltas=True,
            http_client=client,
        )
        asr_b.delta_interval_ms = 400
        rt_b = SidearRuntime(ctx_b).add_processor(asr_b)
        await rt_b.start()
        try:
            await ctx_b.push_audio("mic", _tone_pcm(0.35))
            await ctx_b.push_audio("mic", _silence_pcm(0.6))
            await ctx_b.bus.drain()
            await asyncio.wait_for(final1_b_started.wait(), timeout=2.0)

            # Utterance 2 spawns delta2 waiting on final1, then immediately finalizes
            await ctx_b.push_audio("mic", _tone_pcm(0.5))
            await ctx_b.push_audio("mic", _silence_pcm(0.6))
            await ctx_b.bus.drain()

            release_final1_b.set()
            await asr_b.wait_idle()
            await ctx_b.bus.drain()
        finally:
            await rt_b.stop()

    assert [(s.seg_id, s.text) for s in ctx_b.segments] == [
        ("mic_seg_1", "first intact"),
        ("mic_seg_2", "second after first"),
    ]


async def test_mcp_read_tools_concurrent_with_session_mutations_no_race() -> None:
    sessions = SessionManager()
    ctx = sessions.create("stress")
    ctx.context_docs["doc_0"] = "initial"
    bridge = McpBridge(sessions, default_session_id="stress")
    stop_readers = asyncio.Event()

    async def _writer() -> None:
        for i in range(150):
            await ctx.emit(
                EventType.TRANSCRIPT_FINAL,
                source="asr",
                payload={
                    "seg_id": f"seg_{i}",
                    "track": "mic",
                    "speaker_id": f"spk_{i % 25}",
                    "text": f"line {i}",
                },
            )
            await ctx.patch_state(f"ns_{i % 15}", {"v": i}, op="replace")
            ctx.context_docs[f"doc_{i}"] = f"content {i}"
            if i % 5 == 0:
                await asyncio.sleep(0)
        stop_readers.set()

    async def _reader(tool_name: str, args: dict[str, Any]) -> int:
        calls = 0
        while not stop_readers.is_set() or calls < 10:
            res = await bridge.mcp.call_tool(tool_name, args)
            assert not getattr(res, "isError", False)
            data = _decode_tool_json(res)
            assert data["session_id"] == "stress"
            calls += 1
            await asyncio.sleep(0)
        return calls

    results = await asyncio.gather(
        _writer(),
        _reader("session_get_transcript", {"limit": 50}),
        _reader("session_get_speakers", {"include_merged": True}),
        _reader("session_get_state", {}),
        _reader("session_get_context", {}),
    )
    assert all(count >= 10 for count in results[1:])
    await sessions.close_all()


@pytest.mark.parametrize("realtime", [False, True])
async def test_cli_uvicorn_replay_no_hold_delivers_all_trailing_events_to_sse(
    tmp_path: Path,
    realtime: bool,
) -> None:
    wav_path = _write_wav(tmp_path / f"no_hold_{realtime}.wav", _tone_pcm(0.3))
    start_gate = asyncio.Event()

    class _GatedReplaySource(FileReplaySource):
        async def run(self, run_ctx: SessionContext) -> None:
            await start_gate.wait()
            await super().run(run_ctx)

    server_ref: list[SidearUvicornServer] = []
    app_ref: list[Any] = []

    def _on_done() -> None:
        if app_ref:
            signal_shutdown(app_ref[0])
        if server_ref:
            server_ref[0].should_exit = True

    app, runtime = build_serve_app(
        ServeConfig(
            session_id="default",
            asr_factory=select_asr("mock"),
            enable_mcp=False,
            enable_cli_sink=False,
            sources=(_GatedReplaySource(wav_path, track="file", chunk_ms=300, realtime=realtime),),
            on_sources_done=_on_done,
        )
    )
    app_ref.append(app)

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", 0))
    sock.listen(16)
    port = sock.getsockname()[1]

    config = uvicorn.Config(
        app,
        host="127.0.0.1",
        port=port,
        log_level="error",
        timeout_graceful_shutdown=2,
    )
    server = SidearUvicornServer(config, app)
    server_ref.append(server)
    serve_task = asyncio.create_task(server.serve(sockets=[sock]))
    received_types: list[str] = []
    try:
        for _ in range(100):
            if server.started:
                break
            await asyncio.sleep(0.02)
        assert server.started

        async def _consume_sse() -> None:
            async with (
                httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=5.0) as client,
                client.stream("GET", "/api/sessions/default/events?since_seq=0") as resp,
            ):
                assert resp.status_code == 200
                for _ in range(100):
                    if runtime.ctx.bus._streams:
                        break
                    await asyncio.sleep(0.01)
                start_gate.set()
                async for line in resp.aiter_lines():
                    if line.startswith("event: "):
                        received_types.append(line.removeprefix("event: "))

        sse_task = asyncio.create_task(_consume_sse())
        await asyncio.wait_for(asyncio.gather(serve_task, sse_task), timeout=5.0)
    finally:
        sock.close()
        if not serve_task.done():
            start_gate.set()
            signal_shutdown(app)
            server.should_exit = True
            await asyncio.wait_for(serve_task, timeout=3.0)

    history_types = [ev.type.value for ev in runtime.ctx.bus.history()]
    assert history_types == ["audio.eos", "transcript.final"]
    assert received_types == ["transcript.delta", "audio.eos", "transcript.final"]


async def test_cli_uvicorn_idle_sse_shutdown_fast_without_warnings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    loop = asyncio.get_running_loop()
    loop_errors: list[dict[str, Any]] = []
    prev_handler = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: loop_errors.append(context))
    raised_signals: list[int] = []
    monkeypatch.setattr(signal, "raise_signal", raised_signals.append)
    try:
        app, _runtime = build_serve_app(
            ServeConfig(
                session_id="default",
                asr_factory=None,
                enable_mcp=False,
                enable_cli_sink=False,
            )
        )
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("127.0.0.1", 0))
        sock.listen(16)
        port = sock.getsockname()[1]

        config = uvicorn.Config(
            app,
            host="127.0.0.1",
            port=port,
            log_level="error",
            timeout_graceful_shutdown=2,
        )
        server = SidearUvicornServer(config, app)
        serve_task = asyncio.create_task(server.serve(sockets=[sock]))
        try:
            for _ in range(100):
                if server.started:
                    break
                await asyncio.sleep(0.02)
            assert server.started

            sse_ready = asyncio.Event()

            async def _idle_sse() -> None:
                async with (
                    httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=5.0) as client,
                    client.stream("GET", "/api/sessions/default/events?since_seq=0") as resp,
                ):
                    assert resp.status_code == 200
                    sse_ready.set()
                    async for _line in resp.aiter_lines():
                        pass

            sse_task = asyncio.create_task(_idle_sse())
            await asyncio.wait_for(sse_ready.wait(), timeout=2.0)

            t0 = time.monotonic()
            server.handle_exit(signal.SIGTERM, None)
            await asyncio.wait_for(asyncio.gather(serve_task, sse_task), timeout=2.0)
            elapsed = time.monotonic() - t0
            assert elapsed < 0.5, f"Idle SSE shutdown took {elapsed:.3f}s (>= 0.5s)"
            assert raised_signals == [signal.SIGTERM]
        finally:
            sock.close()
            if not serve_task.done():
                server.should_exit = True
                await asyncio.wait_for(serve_task, timeout=3.0)

        gc.collect()
        await asyncio.sleep(0)
        assert loop_errors == []
    finally:
        loop.set_exception_handler(prev_handler)


async def test_mcp_bridge_ergonomics_card_upsert_last_seq_limit_and_active_sessions() -> None:
    empty_bridge = McpBridge(SessionManager(), default_session_id="missing")
    with pytest.raises(Exception) as empty_err:
        await empty_bridge.mcp.call_tool("session_get_transcript", {})
    assert isinstance(empty_err.value.__cause__, ValueError)
    assert "Session not found: missing (active sessions: none)" in str(empty_err.value.__cause__)

    sessions = SessionManager()
    ctx = sessions.create("alpha")
    sessions.create("beta")
    ctx.context_docs["brief"] = "A" * 500
    bridge = McpBridge(sessions, default_session_id="alpha")

    # Unknown session error lists all active session IDs
    with pytest.raises(Exception) as unknown_err:
        await bridge.mcp.call_tool("session_get_transcript", {"session_id": "nope"})
    assert isinstance(unknown_err.value.__cause__, ValueError)
    assert "Session not found: nope (active sessions: alpha, beta)" in str(
        unknown_err.value.__cause__
    )

    # Transcript returns advancing last_seq and rejects negative limit
    tr0 = _decode_tool_json(await bridge.mcp.call_tool("session_get_transcript", {"limit": 0}))
    assert tr0["last_seq"] == 0
    assert tr0["count"] == 0

    await ctx.emit_transcript(
        seg_id="s1", track="mic", speaker_id="spk_1", text="First turn", final=True, source="asr"
    )
    tr1 = _decode_tool_json(await bridge.mcp.call_tool("session_get_transcript", {}))
    assert tr1["last_seq"] == 1
    assert tr1["count"] == 1

    with pytest.raises(Exception) as neg_err:
        await bridge.mcp.call_tool("session_get_transcript", {"limit": -5})
    assert isinstance(neg_err.value.__cause__, ValueError)

    # Context index omits full doc body; named lookup returns full body
    index = _decode_tool_json(await bridge.mcp.call_tool("session_get_context", {}))
    assert index["docs"] == [{"name": "brief", "chars": 500}]
    assert "AAAA" not in json.dumps(index)

    full = _decode_tool_json(await bridge.mcp.call_tool("session_get_context", {"name": "brief"}))
    assert full["exists"] is True
    assert full["content"] == "A" * 500

    missing_doc = _decode_tool_json(
        await bridge.mcp.call_tool("session_get_context", {"name": "unknown"})
    )
    assert missing_doc["exists"] is False
    assert missing_doc["content"] is None

    # Idempotent card upsert via card_id prevents duplicate cards on agent retries
    c1 = _decode_tool_json(
        await bridge.mcp.call_tool(
            "session_emit_card",
            {"card_id": "followup-1", "title": "Draft Q", "body": "Initial question"},
        )
    )
    c2 = _decode_tool_json(
        await bridge.mcp.call_tool(
            "session_emit_card",
            {"card_id": "followup-1", "title": "Refined Q", "body": "Updated question"},
        )
    )
    assert c1["card"]["card_id"] == "followup-1"
    assert c2["card"]["card_id"] == "followup-1"
    assert len(ctx.get_cards()) == 1
    assert ctx.get_cards()[0].title == "Refined Q"
    await sessions.close_all()


async def test_cli_subtitle_sink_never_renders_late_delta_after_final() -> None:
    buf = io.StringIO()
    ctx = SessionContext("no-ghost-delta")
    rt = SidearRuntime(ctx).add_sink(CliSubtitleSink(stream=buf, color=False, show_deltas=True))
    await rt.start()
    try:
        await ctx.emit_transcript(
            seg_id="s1",
            track="mic",
            speaker_id="spk_1",
            text="Finalized sentence.",
            t_start=0.0,
            t_end=1.5,
            final=True,
            source="asr",
        )
        dropped = await ctx.emit_transcript(
            seg_id="s1",
            track="mic",
            speaker_id="spk_1",
            text="Late ghost delta",
            t_start=0.0,
            t_end=1.0,
            final=False,
            source="asr",
        )
        assert dropped.seq == 0
        await ctx.bus.drain(timeout=2.0)
    finally:
        await rt.stop()

    out = buf.getvalue()
    assert "Finalized sentence." in out
    assert "Late ghost delta" not in out
    assert "..." not in out


# ---------------------------------------------------------------------------
# 5. L0 Edge / Transport / Plugin Wiring Tests
# ---------------------------------------------------------------------------


def test_ws_persistent_ptt_query_role_privacy_eos_and_1003(tmp_path: Path) -> None:
    rec_dir = tmp_path / "rec"
    manager = SessionManager(record_dir=rec_dir)
    ctx = manager.create("ptt-sess")
    asr = MockASRProcessor(
        phrases=("What is KV cache?", "Summarize the last decision."),
        chunks_per_utterance=2,
        emit_deltas=True,
    )
    app = create_app(manager, web_dist_dir=tmp_path / "no_dist")

    # Test invalid role closes with 1008 (after accept) + unrecognized text closes 1003 with 0 EOS
    with TestClient(app) as client:
        with (
            client.websocket_connect("/ws/sessions/ptt-sess/audio/ptt?role=bogus") as ws,
            pytest.raises(WebSocketDisconnect) as bad_role,
        ):
            ws.receive_text()
        assert bad_role.value.code == 1008

        for bad_text in ('{"type": "ping"}', "not json"):
            with client.websocket_connect("/ws/sessions/ptt-sess/audio/ptt?role=query") as ws:
                ws.send_text(bad_text)
                with pytest.raises(WebSocketDisconnect) as exc_1003:
                    ws.receive_text()
                assert exc_1003.value.code == 1003
        assert [ev for ev in ctx.bus.history() if ev.type == EventType.AUDIO_EOS] == []

    # Full persistent PTT multi-utterance session over a single open WebSocket
    pcm_chunk = _tone_pcm(0.25)  # 8,000 bytes
    with TestClient(app) as client:
        # Wire MockASRProcessor inside the TestClient's active event loop
        rt = SidearRuntime(ctx).add_processor(asr)
        client.portal.call(rt.start)
        try:
            with client.websocket_connect("/ws/sessions/ptt-sess/audio/ptt?role=query") as ws:
                # Utterance 1: 3 chunks (> chunks_per_utterance=2) + stray odd byte before EOS
                ws.send_bytes(pcm_chunk)
                ws.send_bytes(pcm_chunk)
                ws.send_bytes(pcm_chunk + b"\xaa")
                client.portal.call(ctx.bus.drain)
                # Still held: zero transcripts, zero speakers, zero user.input yet
                assert ctx.segments == []
                assert ctx.speakers.all_profiles() == {}
                assert ctx.inputs == []

                ws.send_text('{"type": "eos"}')
                client.portal.call(ctx.bus.drain)
                assert len(ctx.inputs) == 1
                assert ctx.inputs[0].text == "What is KV cache?"
                assert ctx.inputs[0].modality == "voice"
                assert ctx.inputs[0].audio_ref == f"ptt:0:{len(pcm_chunk) * 3}"

                # Utterance 2 on the SAME open WS (carry was cleared cleanly at EOS)
                ws.send_bytes(pcm_chunk)
                ws.send_text('{"type": "eos"}')
                client.portal.call(ctx.bus.drain)
                assert len(ctx.inputs) == 2
                assert ctx.inputs[1].text == "Summarize the last decision."
                assert ctx.inputs[1].audio_ref == f"ptt:{len(pcm_chunk) * 3}:{len(pcm_chunk) * 4}"

            # Clean close after {"type":"eos"} must NOT emit a spurious 3rd audio.eos
            eos_events = [ev for ev in ctx.bus.history() if ev.type == EventType.AUDIO_EOS]
            assert len(eos_events) == 2
            assert all(ev.payload == {"track": "ptt", "role": "query"} for ev in eos_events)

            # Privacy invariant: query track never wrote a WAV, transcript, or speaker
            assert ctx.segments == []
            assert ctx.speakers.all_profiles() == {}
            assert ctx.audio.recording_path("ptt") is None
            assert not (rec_dir / "ptt-sess" / "ptt.wav").exists()

            # Role mismatch on existing query track closes cleanly with 1008
            with client.websocket_connect("/ws/sessions/ptt-sess/audio/ptt?role=ambient") as ws_bad:
                ws_bad.send_bytes(pcm_chunk)
                with pytest.raises(WebSocketDisconnect) as mismatch_exc:
                    ws_bad.receive_text()
                assert mismatch_exc.value.code == 1008
        finally:
            client.portal.call(rt.stop)


async def test_deepseek_asr_query_role_pause_tolerant_eos_only_and_private() -> None:
    asr_calls: list[bytes] = []

    def handler(request: httpx.Request) -> httpx.Response:
        asr_calls.append(_extract_wav_from_multipart(request.content))
        idx = len(asr_calls)
        return httpx.Response(200, json={"request_id": f"q-{idx}", "text": f"query {idx}"})

    def _forbidden_resolver(_pcm: bytes, _track: str) -> str:
        raise AssertionError("speaker_resolver must never run on TrackRole.QUERY")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        ctx = SessionContext("ds-query")
        asr = DeepSeekASRProcessor(
            api_key="test-key",
            vad_rms_threshold=350.0,
            silence_ms=400,
            min_speech_ms=300,
            max_utterance_ms=2_500,
            emit_deltas=True,
            speaker_resolver=_forbidden_resolver,
            http_client=client,
        )
        asr.delta_interval_ms = 300
        rt = SidearRuntime(ctx).add_processor(asr)
        await rt.start()
        try:
            # Speech (0.4s) + pause (0.8s > silence_ms=0.4s) + speech (0.4s) while PTT held
            await ctx.push_audio("ptt", _tone_pcm(0.4), role=TrackRole.QUERY)
            await ctx.push_audio("ptt", _silence_pcm(0.8), role=TrackRole.QUERY)
            await ctx.push_audio("ptt", _tone_pcm(0.4), role=TrackRole.QUERY)
            await ctx.bus.drain()
            await asr.wait_idle()
            # No silence-split and no delta calls while PTT is still held
            assert len(asr_calls) == 0
            assert ctx.segments == []
            assert ctx.speakers.all_profiles() == {}
            assert ctx.inputs == []

            # Releasing PTT emits audio.eos -> single ASR call -> user.input(modality="voice")
            await ctx.end_track("ptt")
            await ctx.bus.drain()
            await asr.wait_idle()
            await ctx.bus.drain()
            assert len(asr_calls) == 1
            assert len(ctx.inputs) == 1
            assert ctx.inputs[0].text == "query 1"
            assert ctx.inputs[0].modality == "voice"
            assert ctx.inputs[0].audio_ref == f"ptt:0:{len(_tone_pcm(1.6))}"
            assert ctx.segments == []
            assert ctx.speakers.all_profiles() == {}

            # Exceeding max_utterance_ms (2.5s) safety cap flushes as user.input, never transcript
            await ctx.push_audio("ptt", _tone_pcm(1.5), role=TrackRole.QUERY)
            await ctx.push_audio("ptt", _tone_pcm(1.2), role=TrackRole.QUERY)
            await ctx.bus.drain()
            await asr.wait_idle()
            await ctx.bus.drain()
            assert len(asr_calls) == 2
            assert [u.text for u in ctx.inputs] == ["query 1", "query 2"]
            assert ctx.segments == []
            assert ctx.speakers.all_profiles() == {}
        finally:
            await rt.stop()


async def test_http_l0_endpoints_media_streaming_and_cli_runtime_ownership() -> None:
    app, runtime = build_serve_app(
        ServeConfig(
            session_id="demo",
            asr_factory=None,
            enable_mcp=False,
            enable_cli_sink=False,
        )
    )
    sessions: SessionManager = app.state.sessions
    assert sessions.get_runtime("demo") is runtime

    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1") as client:
            # 1. Sessions CRUD
            assert (await client.get("/api/sessions")).json() == {"sessions": ["demo"]}

            for invalid in (None, {}, {"session_id": None}, {"session_id": " s2 "}):
                invalid_response = await client.post("/api/sessions", json=invalid)
                assert invalid_response.status_code == 422
            assert sessions.list_ids() == ["demo"]

            c_named = await client.post("/api/sessions", json={"session_id": "s2"})
            assert c_named.status_code == 201
            assert c_named.json() == {"session_id": "s2"}
            dup_res = await client.post("/api/sessions", json={"session_id": "s2"})
            assert dup_res.status_code == 409
            blank_res = await client.post("/api/sessions", json={"session_id": "   "})
            assert blank_res.status_code == 422

            # 2. User inputs + Card reply_to
            bad_inp = await client.post("/api/sessions/s2/inputs", json={"text": "   "})
            assert bad_inp.status_code == 422
            ghost_inp = await client.post("/api/sessions/ghost/inputs", json={"text": "hi"})
            assert ghost_inp.status_code == 404

            inp_res = await client.post(
                "/api/sessions/s2/inputs",
                json={
                    "text": "Explain RAG",
                    "modality": "text",
                    "target": "qa",
                    "reply_to": "seg_1",
                },
            )
            assert inp_res.status_code == 200
            inp_data = inp_res.json()
            assert inp_data["seq"] == 1
            assert inp_data["input"]["text"] == "Explain RAG"
            assert inp_data["input"]["target"] == "qa"
            assert inp_data["input"]["reply_to"] == "seg_1"
            input_id = inp_data["input"]["input_id"]

            card_res = await client.post(
                "/api/sessions/s2/cards",
                json={
                    "plugin": "qa",
                    "kind": "answer",
                    "title": "RAG",
                    "body": "Retrieval-Augmented Generation",
                    "reply_to": input_id,
                },
            )
            assert card_res.status_code == 200
            assert card_res.json()["card"]["reply_to"] == input_id

            # 3. State patch (merge & replace)
            st1 = await client.post(
                "/api/sessions/s2/state/notes",
                json={"patch": {"topic": "RAG", "scores": {"a": 1}}, "mode": "merge"},
            )
            assert st1.status_code == 200
            assert st1.json()["namespace"] == "notes"
            assert st1.json()["state"] == {"topic": "RAG", "scores": {"a": 1}}

            st2 = await client.post(
                "/api/sessions/s2/state/notes",
                json={"patch": {"scores": {"b": 2}}, "mode": "merge", "source": "client"},
            )
            assert st2.status_code == 200
            assert st2.json()["state"] == {"topic": "RAG", "scores": {"a": 1, "b": 2}}

            st3 = await client.post(
                "/api/sessions/s2/state/notes",
                json={"patch": {"fresh": True}, "mode": "replace"},
            )
            assert st3.status_code == 200
            assert st3.json()["state"] == {"fresh": True}

            # 4. Context docs PUT / DELETE
            assert (
                await client.put("/api/sessions/s2/context/%20%20", json={"content": "x"})
            ).status_code == 422
            put_res = await client.put(
                "/api/sessions/s2/context/rubric",
                json={"content": "Check systems design."},
            )
            assert put_res.status_code == 200
            assert put_res.json() == {"name": "rubric", "chars": 21}

            del_doc = await client.delete("/api/sessions/s2/context/rubric")
            assert del_doc.status_code == 200
            assert del_doc.json() == {"ok": True, "name": "rubric"}
            assert (await client.delete("/api/sessions/s2/context/rubric")).status_code == 404

            # 5. Progressive GET /media/{media_id} + POST /media/stop
            assert (await client.get("/api/sessions/s2/media/missing")).status_code == 404

            ctx_s2 = sessions.get("s2")
            assert ctx_s2 is not None
            writer = ctx_s2.media.open_stream(
                "m-live", mime="audio/pcm", sample_rate=24_000, channel="reply"
            )

            async def _produce() -> None:
                await asyncio.sleep(0.01)
                writer.write(b"chunk-1-")
                await asyncio.sleep(0.01)
                writer.write(b"chunk-2")
                writer.finish()

            prod_task = asyncio.create_task(_produce())
            media_resp = await client.get("/api/sessions/s2/media/m-live")
            await prod_task
            assert media_resp.status_code == 200
            assert media_resp.headers["content-type"].startswith("audio/pcm")
            assert media_resp.headers["cache-control"] == "no-store"
            assert media_resp.headers["x-sidear-sample-rate"] == "24000"
            assert media_resp.headers["x-sidear-channel"] == "reply"
            assert media_resp.content == b"chunk-1-chunk-2"

            w_sec = ctx_s2.media.open_stream("m-sec", mime="audio/wav", channel="secretary")
            w_rep = ctx_s2.media.open_stream("m-rep", mime="audio/wav", channel="reply")
            stop_sec = await client.post(
                "/api/sessions/s2/media/stop", json={"channel": "secretary"}
            )
            assert stop_sec.status_code == 200
            assert stop_sec.json()["ok"] is True
            assert stop_sec.json()["media"]["action"] == "stop"
            assert stop_sec.json()["media"]["channel"] == "secretary"
            assert w_sec.cancelled is True
            assert w_rep.cancelled is False

            stop_all = await client.post("/api/sessions/s2/media/stop", json={})
            assert stop_all.status_code == 200
            assert stop_all.json()["media"]["channel"] == ""
            assert w_rep.cancelled is True

            # 6. DELETE /api/sessions/{session_id} stops attached runtime cleanly
            del_demo = await client.delete("/api/sessions/demo")
            assert del_demo.status_code == 200
            assert del_demo.json() == {"ok": True, "session_id": "demo"}
            assert runtime._closed is True
            assert sessions.get_runtime("demo") is None
            assert (await client.delete("/api/sessions/demo")).status_code == 404


async def test_mcp_bridge_l0_tools_and_filters() -> None:
    sessions = SessionManager()
    ctx = sessions.create("l0-mcp")
    bridge = McpBridge(sessions, default_session_id="l0-mcp")

    ev1 = await ctx.emit_transcript(
        seg_id="s1", track="sys", speaker_id="spk_1", text="Kubernetes pod scheduling", final=True
    )
    ev2 = await ctx.emit_transcript(
        seg_id="s2", track="mic", speaker_id="spk_1", text="Envoy proxy latency", final=True
    )
    assert ev2.seq > ev1.seq

    # session_get_transcript: since_seq & case-insensitive query
    tr_since = _decode_tool_json(
        await bridge.mcp.call_tool("session_get_transcript", {"since_seq": ev1.seq})
    )
    assert [s["seg_id"] for s in tr_since["segments"]] == ["s2"]

    tr_query = _decode_tool_json(
        await bridge.mcp.call_tool("session_get_transcript", {"query": "KUBERNETES"})
    )
    assert [s["seg_id"] for s in tr_query["segments"]] == ["s1"]

    # session_get_inputs + session_emit_card(reply_to=...)
    await ctx.emit_user_input(input_id="in-1", text="First question", modality="text")
    await ctx.emit_user_input(input_id="in-2", text="Second voice ask", modality="voice")
    inps = _decode_tool_json(await bridge.mcp.call_tool("session_get_inputs", {"limit": 1}))
    assert inps["session_id"] == "l0-mcp"
    assert inps["last_seq"] == ctx.bus.last_seq
    assert inps["count"] == 1
    assert [i["input_id"] for i in inps["inputs"]] == ["in-2"]

    card = _decode_tool_json(
        await bridge.mcp.call_tool(
            "session_emit_card",
            {"title": "Reply", "body": "Answer body", "reply_to": "in-2"},
        )
    )
    assert card["card"]["reply_to"] == "in-2"

    # session_update_speaker: rename, role, color, merge, unmerge
    upd = _decode_tool_json(
        await bridge.mcp.call_tool(
            "session_update_speaker",
            {
                "speaker_id": "sys:spk_1",
                "display_name": "Candidate",
                "role": "Guest",
                "color": "#10b981",
            },
        )
    )
    assert upd["ok"] is True
    assert upd["speaker"]["name"] == "Candidate"
    assert upd["speaker"]["role"] == "Guest"
    assert upd["speaker"]["color"] == "#10b981"

    merged = _decode_tool_json(
        await bridge.mcp.call_tool(
            "session_update_speaker",
            {"speaker_id": "mic:spk_1", "merge_into": "sys:spk_1"},
        )
    )
    assert merged["speaker"]["speaker_id"] == "sys:spk_1"
    assert ctx.speakers.resolve("mic:spk_1") == "sys:spk_1"

    unmerged = _decode_tool_json(
        await bridge.mcp.call_tool(
            "session_update_speaker",
            {"speaker_id": "mic:spk_1", "merge_into": ""},
        )
    )
    assert unmerged["speaker"]["speaker_id"] == "mic:spk_1"
    assert unmerged["speaker"]["merged_into"] is None

    # session_emit_media: play (with MediaStore auto-fill) & stop
    w1 = ctx.media.open_stream("m1", mime="audio/pcm", sample_rate=24_000, channel="reply")
    w2 = ctx.media.open_stream("m2", mime="audio/pcm", sample_rate=24_000, channel="secretary")
    played = _decode_tool_json(
        await bridge.mcp.call_tool(
            "session_emit_media",
            {
                "media_id": "m1",
                "text": "Spoken answer",
                "channel": "reply",
                "priority": 10,
                "replace_key": "ans",
                "interrupt": True,
                "reply_to": "in-2",
                "ttl_sec": 15.0,
            },
        )
    )
    assert played["ok"] is True
    assert played["media"]["action"] == "play"
    assert played["media"]["mime"] == "audio/pcm"
    assert played["media"]["sample_rate"] == 24_000
    assert played["media"]["reply_to"] == "in-2"
    assert played["media"]["interrupt"] is True

    stopped_one = _decode_tool_json(
        await bridge.mcp.call_tool("session_emit_media", {"action": "stop", "media_id": "m1"})
    )
    assert stopped_one["media"]["action"] == "stop"
    assert stopped_one["media"]["media_id"] == "m1"
    assert w1.cancelled is True
    assert w2.cancelled is False

    stopped_all = _decode_tool_json(
        await bridge.mcp.call_tool("session_emit_media", {"action": "stop", "channel": "*"})
    )
    assert stopped_all["media"]["action"] == "stop"
    assert stopped_all["media"]["channel"] == ""
    assert w2.cancelled is True
    await sessions.close_all()


async def test_mcp_recent_transcript_keeps_changing_preview_by_id():
    sessions = SessionManager()
    ctx = sessions.create("window")
    bridge = McpBridge(sessions, default_session_id="window")
    await ctx.emit_transcript(track="sys", t_session=1, text="old")
    await ctx.emit_transcript(track="sys", t_session=122, text="partial", final=False, seg_id="s")
    params = {"final_only": False, "recent_sec": 120}
    first = _decode_tool_json(await bridge.mcp.call_tool("session_get_transcript", params))
    assert [s["text"] for s in first["segments"]] == ["partial"]
    await ctx.emit_transcript(track="sys", t_session=122, text="updated", final=False, seg_id="s")
    params["since_seq"] = first["last_seq"]
    second = _decode_tool_json(await bridge.mcp.call_tool("session_get_transcript", params))
    assert [s["text"] for s in second["segments"]] == ["updated"]
    await ctx.close()
