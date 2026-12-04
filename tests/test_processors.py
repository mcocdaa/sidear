"""Offline tests for ASR processors, MCP bridge, CLI subtitle sink, and CLI."""

from __future__ import annotations

import array
import asyncio
import io
import json
import math
import os
import wave
from pathlib import Path
from typing import Any

import httpx
import pytest

from sidear.cli import build_serve_app, load_dotenv, main
from sidear.core import (
    SAMPLE_RATE,
    Event,
    EventType,
    SessionContext,
    SessionManager,
    SidearRuntime,
)
from sidear.processors import (
    DeepSeekASRProcessor,
    McpBridgeProcessor,
    MockASRProcessor,
    pcm16_rms,
)
from sidear.server import create_app
from sidear.sinks import CliSubtitleSink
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
        captured.append(
            (str(request.url), request.headers.get("authorization", ""), wav_bytes)
        )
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
        asr = DeepSeekASRProcessor(
            api_key="test-key",
            max_utterance_ms=1_500,
            overlap_ms=200,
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

        asr = DeepSeekASRProcessor(
            api_key="test-key",
            vad_rms_threshold=350.0,
            silence_ms=600,
            min_speech_ms=300,
            emit_deltas=True,
            delta_interval_ms=600,
            retry_base_delay_sec=0.001,
            max_retries=3,
            http_client=client,
        )
        rt = SidearRuntime(ctx).add_processor(asr)
        await rt.start()
        try:
            await ctx.push_audio("sys", _tone_pcm(0.5))
            await ctx.push_audio("sys", _tone_pcm(0.5))
            await ctx.bus.drain()
            # Give the background single-flight delta task a tick to complete.
            await asyncio.sleep(0.05)
            await ctx.bus.drain()
            # Trailing silence triggers finalization (which retries 429 -> 503 -> 200).
            await ctx.push_audio("sys", _silence_pcm(0.7))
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
            max_retries=3,
            retry_base_delay_sec=0.001,
            http_client=client,
        )
        rt = SidearRuntime(ctx).add_processor(asr)
        await rt.start()
        try:
            # Utterance 1 -> 400 (must fail fast in 1 attempt, NOT retry 3x)
            await ctx.push_audio("mic", _tone_pcm(0.5))
            await ctx.push_audio("mic", _silence_pcm(0.6))
            await ctx.bus.drain()
            assert calls == 1
            assert asr.error_count == 1

            # Utterance 2 -> 200 with whitespace text -> suppressed
            await ctx.push_audio("mic", _tone_pcm(0.5))
            await ctx.push_audio("mic", _silence_pcm(0.6))
            await ctx.bus.drain()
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
            delta_interval_ms=400,
            retry_base_delay_sec=0.001,
            max_retries=3,
            http_client=client,
        )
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
        await ctx.rename_speaker("mic:spk_1", "Alice", role="Interviewer")
        await ctx.merge_speakers("sys:spk_2", "mic:spk_1")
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


# ---------------------------------------------------------------------------
# 3. McpBridgeProcessor: all 6 tools (direct + FastAPI Streamable HTTP /mcp)
# ---------------------------------------------------------------------------


async def test_mcp_bridge_all_six_tools_direct_and_streamable_http() -> None:
    sessions = SessionManager()
    ctx = sessions.get_or_create("interview-1")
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
    await ctx.rename_speaker("sys:spk_1", "Zhang San", role="Candidate")
    await ctx.merge_speakers("sys:spk_2", "sys:spk_1")

    bridge = McpBridgeProcessor(sessions, default_session_id="interview-1")
    tools = await bridge.mcp.list_tools()
    tool_names = {t.name for t in tools}
    assert tool_names == {
        "session_get_transcript",
        "session_get_speakers",
        "session_get_state",
        "session_get_context",
        "session_patch_state",
        "session_emit_card",
    }

    # Direct MCP tool calls
    tr = _decode_tool_json(
        await bridge.mcp.call_tool("session_get_transcript", {"final_only": True})
    )
    assert tr["count"] == 1
    assert tr["segments"][0]["speaker_name"] == "Zhang San"
    assert tr["segments"][0]["speaker_role"] == "Candidate"

    tr_all = _decode_tool_json(
        await bridge.mcp.call_tool("session_get_transcript", {"final_only": False})
    )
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
    assert set(all_docs["names"]) == {"resume", "rubric"}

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
    app, _runtime = build_serve_app(
        session_id="demo",
        asr_mode="mock",
        enable_mcp=True,
        enable_cli_sink=False,
        context_docs=[f"agenda={doc}"],
    )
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
