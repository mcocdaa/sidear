"""Tests for v0.2 features: XfyunASRProcessor, onset timeline, segment speaker, wait, fast CLI."""

from __future__ import annotations

import array
import asyncio
import contextlib
import json
import math
import socket
import subprocess
import sys
import time
import urllib.parse
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
import uvicorn

from sidear.cli import _resolve_asr_mode
from sidear.cli import main as cli_main
from sidear.client import SidearClient
from sidear.core import (
    SAMPLE_RATE,
    SessionContext,
    SessionManager,
    SidearRuntime,
    TrackRole,
)
from sidear.processors import (
    DeepSeekASRProcessor,
    XfyunASRProcessor,
    build_xfyun_ws_url,
    parse_xfyun_result,
    resample_pcm16_mono,
    xfyun_asr,
)
from sidear.processors.xfyun_asr import XFYUN_FRAME_BYTES, _TrackStream
from sidear.server import create_app


def _tone_pcm(duration_sec: float, *, amp: int = 8000, freq: float = 440.0) -> bytes:
    n = int(SAMPLE_RATE * duration_sec)
    samples = array.array(
        "h",
        (int(amp * math.sin(2.0 * math.pi * freq * i / SAMPLE_RATE)) for i in range(n)),
    )
    return samples.tobytes()


def _silence_pcm(duration_sec: float) -> bytes:
    return b"\x00\x00" * int(SAMPLE_RATE * duration_sec)


class _FakeXfyunWebSocket:
    """In-memory bidirectional WebSocket stub for offline XfyunASRProcessor tests."""

    def __init__(self, responses: list[dict[str, Any]], *, hold_until_end: bool = True) -> None:
        self.sent_binary: list[bytes] = []
        self.sent_text: list[str] = []
        self._responses = list(responses)
        self._hold_until_end = hold_until_end
        self._end_seen = asyncio.Event()
        self.closed = False

    async def __aenter__(self) -> _FakeXfyunWebSocket:
        return self

    async def __aexit__(self, *_exc: object) -> None:
        self.closed = True

    async def send(self, data: bytes | str) -> None:
        if isinstance(data, bytes):
            self.sent_binary.append(data)
        else:
            self.sent_text.append(data)
            with contextlib.suppress(ValueError):
                obj = json.loads(data)
                if isinstance(obj, dict) and obj.get("end") is True:
                    self._end_seen.set()

    def __aiter__(self) -> _FakeXfyunWebSocket:
        return self

    async def __anext__(self) -> str:
        if not self._responses:
            raise StopAsyncIteration
        nxt = self._responses.pop(0)
        if self._hold_until_end and nxt.get("data", {}).get("ls") is True:
            await asyncio.wait_for(self._end_seen.wait(), timeout=5.0)
        return json.dumps(nxt, ensure_ascii=False)


def _xf_result(
    words: list[tuple[str, str, str]],
    *,
    final: bool = True,
    ls: bool = False,
    bg: int = 0,
    ed: int = 1000,
    seg_id: int = 1,
) -> dict[str, Any]:
    """Build a realistic iFlytek RTASR LLM result payload from ``(word, rl, wp)`` tuples."""
    ws_items = []
    step = max(1, (ed - bg) // max(1, len(words) * 10))
    for idx, (word, rl, wp) in enumerate(words):
        wb = idx * step
        we = (idx + 1) * step
        ws_items.append({"cw": [{"w": word, "rl": rl, "wp": wp, "wb": wb, "we": we}]})
    return {
        "msg_type": "result",
        "res_type": "asr",
        "data": {
            "seg_id": seg_id,
            "ls": ls,
            "cn": {
                "st": {
                    "type": "0" if final else "1",
                    "bg": bg,
                    "ed": ed,
                    "rt": [{"ws": ws_items}],
                }
            },
        },
    }


def test_xfyun_signature_resample_and_parse_diarization() -> None:
    url = build_xfyun_ws_url(
        "app123",
        "key456",
        "secret789",
        lang="autodialect",
        role_type="2",
        feature_ids="feat_a,feat_b",
        utc="2026-12-08T17:30:00+0800",
        req_uuid="fixeduuid",
    )
    parsed = urllib.parse.urlsplit(url)
    qs = urllib.parse.parse_qs(parsed.query)
    assert qs["appId"] == ["app123"]
    assert qs["accessKeyId"] == ["key456"]
    assert qs["role_type"] == ["2"]
    assert qs["feature_ids"] == ["feat_a,feat_b"]
    assert qs["utc"] == ["2026-12-08T17:30:00+0800"]
    assert len(qs["signature"][0]) == 28  # Base64(SHA-1 20 bytes) == 28 chars

    url_no_role = build_xfyun_ws_url("app123", "key456", "secret789", role_type="0")
    assert "role_type=" not in url_no_role

    pcm16 = _tone_pcm(0.1)
    assert resample_pcm16_mono(pcm16, 16000, 16000) is pcm16
    pcm48 = b"\x00\x00" * (48000 // 10)
    down = resample_pcm16_mono(pcm48, 48000, 16000)
    assert len(down) == 1600 * 2

    # Orphan leading punctuation before speaker switch must be dropped cleanly.
    res_switch = parse_xfyun_result(
        _xf_result(
            [("。", "0", "p"), ("我最近在做", "2", "n"), ("声纹分离", "0", "n")],
            bg=10110,
            ed=12580,
        ),
        current_rl="1",
    )
    assert res_switch is not None
    assert res_switch.is_final is True
    assert [(r.rl, r.text) for r in res_switch.runs] == [("2", "我最近在做声纹分离")]
    assert res_switch.next_rl == "2"

    # True mid-sentence turn switch splits into two distinct speaker runs.
    res_split = parse_xfyun_result(
        _xf_result(
            [("回到国内了吗", "1", "n"), ("？", "0", "p"), ("对，我回国了", "2", "n")],
            bg=20000,
            ed=24000,
        ),
        current_rl="1",
    )
    assert res_split is not None
    assert [(r.rl, r.text) for r in res_split.runs] == [
        ("1", "回到国内了吗？"),
        ("2", "对，我回国了"),
    ]
    assert res_split.next_rl == "2"

    # Standalone end-of-stream punctuation produces no empty junk segment.
    res_punct = parse_xfyun_result(
        _xf_result([("？", "0", "p")], final=True, ls=True),
        current_rl="2",
    )
    assert res_punct is not None
    assert res_punct.runs == []
    assert res_punct.is_last is True


@pytest.mark.asyncio
async def test_xfyun_processor_streaming_diarization_query_and_idle() -> None:
    created_sockets: list[_FakeXfyunWebSocket] = []
    connected_urls: list[str] = []

    def fake_connect(url: str) -> _FakeXfyunWebSocket:
        connected_urls.append(url)
        if "role_type=2" in url:
            ws = _FakeXfyunWebSocket(
                [
                    {"msg_type": "action", "data": {"action": "started", "sessionId": "sid-amb"}},
                    _xf_result([("你好", "1", "n")], final=False, bg=0, ed=400, seg_id=1),
                    _xf_result([("你好，欢迎", "1", "n")], final=True, bg=0, ed=800, seg_id=2),
                    _xf_result(
                        [("。", "0", "p"), ("谢谢面试官", "2", "n")],
                        final=True,
                        bg=900,
                        ed=1800,
                        seg_id=3,
                    ),
                    _xf_result([("？", "0", "p")], final=True, ls=True, bg=1800, ed=1900, seg_id=4),
                ]
            )
        else:
            ws = _FakeXfyunWebSocket(
                [
                    {"msg_type": "action", "data": {"action": "started", "sessionId": "sid-ptt"}},
                    _xf_result([("帮我总结重点", "1", "n")], final=True, ls=True, bg=0, ed=900),
                ]
            )
        created_sockets.append(ws)
        return ws

    ctx = SessionContext("xf-test")
    asr = XfyunASRProcessor(
        app_id="app1",
        api_key="key1",
        api_secret="sec1",
        ws_connect=fake_connect,
        vad_rms_threshold=200.0,
        idle_timeout_sec=10.0,
    )
    asr.frame_interval_sec = 0.001
    rt = SidearRuntime(ctx).add_processor(asr)
    await rt.start()
    try:
        # Pure silence stays lazy (zero connections opened).
        await ctx.push_audio("sys", _silence_pcm(0.2))
        await ctx.bus.drain()
        assert asr.connect_count == 0

        # Speech on ambient track opens WS, streams 1280B frames, and splits spk_1 / spk_2.
        await ctx.push_audio("sys", _tone_pcm(0.2))
        await ctx.end_track("sys")
        await ctx.bus.drain()

        # Private PTT query track stays isolated from transcript/speakers and emits user.input.
        await ctx.push_audio("ptt", _tone_pcm(0.12), role=TrackRole.QUERY)
        await ctx.end_track("ptt", role=TrackRole.QUERY)
        await ctx.bus.drain()
        await asr.wait_idle()
        await ctx.bus.drain()
    finally:
        await rt.stop()

    assert asr.connect_count == 2
    assert any("role_type=2" in u for u in connected_urls)
    assert any("role_type=" not in u for u in connected_urls)

    finals = ctx.get_segments(final_only=True)
    assert [(s.speaker_id, s.text) for s in finals] == [
        ("sys:spk_1", "你好，欢迎"),
        ("sys:spk_2", "谢谢面试官"),
    ]
    assert "ptt:spk_1" not in ctx.speakers.all_profiles()
    inputs = ctx.get_inputs()
    assert len(inputs) == 1
    assert inputs[0].modality == "voice"
    assert inputs[0].text == "帮我总结重点"
    assert inputs[0].audio_ref is not None and inputs[0].audio_ref.startswith("ptt:")
    assert any(
        json.loads(txt).get("sessionId") == "sid-amb" for txt in created_sockets[0].sent_text
    )

    # Idle timeout auto-closes stream without requiring audio.eos.
    idle_sockets: list[_FakeXfyunWebSocket] = []

    def idle_connect(_url: str) -> _FakeXfyunWebSocket:
        ws = _FakeXfyunWebSocket(
            [
                {"msg_type": "action", "data": {"action": "started", "sessionId": "sid-idle"}},
                _xf_result([("停顿测试", "1", "n")], final=True, ls=True, bg=0, ed=400),
            ],
            hold_until_end=True,
        )
        idle_sockets.append(ws)
        return ws

    ctx2 = SessionContext("xf-idle")
    asr2 = XfyunASRProcessor(
        app_id="app1",
        api_key="key1",
        api_secret="sec1",
        ws_connect=idle_connect,
        idle_timeout_sec=0.05,
    )
    asr2.frame_interval_sec = 0.005
    rt2 = SidearRuntime(ctx2).add_processor(asr2)
    await rt2.start()
    try:
        await ctx2.push_audio("sys", _tone_pcm(0.08))
        await asyncio.wait_for(asr2.wait_idle(), timeout=2.0)
        await ctx2.bus.drain()
    finally:
        await rt2.stop()

    assert idle_sockets and any(json.loads(t).get("end") is True for t in idle_sockets[0].sent_text)


@pytest.mark.asyncio
async def test_xfyun_frame_deadlines_include_socket_write_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    loop = asyncio.get_running_loop()
    now = loop.time()

    async def advance(delay: float) -> None:
        nonlocal now
        now += delay

    monkeypatch.setattr(loop, "time", lambda: now)
    monkeypatch.setattr(asyncio, "sleep", advance)
    monkeypatch.setattr(xfyun_asr, "time", SimpleNamespace(monotonic=loop.time))
    # Buffered speech and the pending EOS must survive an idle timeout mid-chunk.
    asr = XfyunASRProcessor(idle_timeout_sec=0.08)
    state = _TrackStream("mic", last_speech_mono=now)
    source = [bytes([index]) * XFYUN_FRAME_BYTES for index in range(10)]
    state.pcm_queue.put_nowait(b"".join(source))
    state.pcm_queue.put_nowait(None)

    sent = []
    times = []
    async for frame in asr._iter_frames(state):
        times.append(now)
        sent.append(frame)
        await advance(0.002)
    assert sent == source
    assert [t - times[0] for t in times] == pytest.approx([i * 0.04 for i in range(10)])


@pytest.mark.asyncio
async def test_xfyun_gap_pads_partial_frame_before_silence() -> None:
    asr = XfyunASRProcessor()
    asr.frame_interval_sec = 0.005
    state = _TrackStream("sys", last_speech_mono=time.monotonic())
    half = b"v" * (XFYUN_FRAME_BYTES // 2)
    state.pcm_queue.put_nowait(half)
    frames = asr._iter_frames(state)
    try:
        assert await anext(frames) == half + bytes(len(half))
        assert await anext(frames) == bytes(XFYUN_FRAME_BYTES)
        state.pcm_queue.put_nowait(None)
        assert await anext(frames, None) is None
    finally:
        await frames.aclose()


@pytest.mark.asyncio
async def test_xfyun_retries_open_without_losing_buffered_speech() -> None:
    attempts = 0
    ws = _FakeXfyunWebSocket([_xf_result([("你好", "1", "n")], ls=True)])

    class TimedOutHandshake:
        async def __aenter__(self) -> None:
            raise TimeoutError

        async def __aexit__(self, *_exc: object) -> None:
            pass

    def connect(_url: str) -> TimedOutHandshake | _FakeXfyunWebSocket:
        nonlocal attempts
        attempts += 1
        return TimedOutHandshake() if attempts == 1 else ws

    asr = XfyunASRProcessor(app_id="app", api_key="key", api_secret="secret", ws_connect=connect)
    asr.frame_interval_sec = 0.001
    ctx = SessionContext("handshake-retry")
    runtime = SidearRuntime(ctx).add_processor(asr)
    await runtime.start()
    try:
        original = _tone_pcm(0.2)
        await ctx.push_audio("mic", original)
        await ctx.end_track("mic")
        await ctx.bus.drain()
        await asr.wait_idle()
        assert b"".join(ws.sent_binary) == original
        assert attempts == asr.connect_count == 2
        assert asr.error_count == 1
        assert [s.text for s in ctx.get_segments(final_only=True)] == ["你好"]
    finally:
        await runtime.stop()


@pytest.mark.asyncio
async def test_timeline_onset_t_session_ordering_and_segment_reassignment() -> None:
    sessions = SessionManager()
    ctx = sessions.create("timeline")

    # Emit out-of-order t_session (late seq=2 actually occurred earlier at t_session=5.0s).
    await ctx.emit_transcript(
        track="sys", seg_id="late_early", speaker_id="spk_1", text="Second spoken", t_session=12.0
    )
    await ctx.emit_transcript(
        track="mic", seg_id="early_late", speaker_id="spk_1", text="First spoken", t_session=4.0
    )

    ordered = ctx.get_segments(final_only=True)
    assert [s.seg_id for s in ordered] == ["early_late", "late_early"]
    assert [s["seg_id"] for s in ctx.snapshot()["segments"]] == ["early_late", "late_early"]

    # DeepSeekASRProcessor anchors t_session at speech onset rather than delayed HTTP return.
    async def slow_handler(_req: httpx.Request) -> httpx.Response:
        await asyncio.sleep(0.15)
        return httpx.Response(200, json={"request_id": "r1", "text": "onset check"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(slow_handler)) as http_client:
        ds_ctx = SessionContext("ds-onset")
        asr = DeepSeekASRProcessor(
            api_key="k",
            silence_ms=200,
            min_speech_ms=100,
            emit_deltas=False,
            http_client=http_client,
        )
        rt = SidearRuntime(ds_ctx).add_processor(asr)
        await rt.start()
        try:
            first_ev = await ds_ctx.push_audio("sys", _tone_pcm(0.15))
            onset_t = float(first_ev.payload["t_session"])
            await ds_ctx.push_audio("sys", _silence_pcm(0.25))
            await ds_ctx.bus.drain()
            await asr.wait_idle()
            await ds_ctx.bus.drain()
        finally:
            await rt.stop()
    segs = ds_ctx.get_segments(final_only=True)
    assert len(segs) == 1
    assert segs[0].t_session is not None
    assert abs(segs[0].t_session - onset_t) < 0.05

    # Single-segment speaker reassignment via API & thin CLI leaves sibling segments intact.
    await ctx.emit_transcript(
        track="sys", seg_id="sys_2", speaker_id="spk_1", text="Keep on spk_1", t_session=15.0
    )
    app = create_app(sessions)
    client = SidearClient("http://127.0.0.1:8765", transport=httpx.ASGITransport(app=app))

    reassigned = await client.reassign_segment_speaker("timeline", "late_early", "spk_2")
    assert reassigned["segment"]["speaker_id"] == "sys:spk_2"
    by_id = {s.seg_id: s.speaker_id for s in ctx.get_segments(final_only=True)}
    assert by_id["late_early"] == "sys:spk_2"
    assert by_id["sys_2"] == "sys:spk_1"

    with pytest.raises(RuntimeError, match="404"):
        await client.reassign_segment_speaker("timeline", "missing_seg", "spk_2")


@pytest.mark.asyncio
async def test_sidear_wait_sse_debounce_timeout_and_md_no_cards() -> None:
    sessions = SessionManager()
    ctx = sessions.create("default")
    ev0 = await ctx.emit_transcript(
        track="sys", seg_id="s0", speaker_id="spk_1", text="Opening line", t_session=1.0
    )
    await ctx.emit_card(plugin="cli", kind="insight", title="Probe Card", body="Ask about AEC3")
    app = create_app(sessions)

    # Verify --no-cards export toggle over ASGI transport.
    asgi_client = SidearClient("http://127.0.0.1:8765", transport=httpx.ASGITransport(app=app))
    md_full = await asgi_client.export_markdown("default", include_cards=True)
    md_clean = await asgi_client.export_markdown("default", include_cards=False)
    assert "## Companion Cards" in md_full
    assert "Probe Card" in md_full
    assert "## Companion Cards" not in md_clean
    assert "Opening line" in md_clean

    # Spin up real loopback uvicorn on an ephemeral port to test live SSE `sidear wait`.
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.listen(16)
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
    server = uvicorn.Server(config)
    serve_task = asyncio.create_task(server.serve(sockets=[sock]))
    try:
        while not server.started:
            await asyncio.sleep(0.01)

        tcp_client = SidearClient(f"http://127.0.0.1:{port}")

        async def _emit_later() -> None:
            await asyncio.sleep(0.08)
            await ctx.emit_transcript(
                track="sys", seg_id="s1", speaker_id="spk_1", text="First new line", t_session=2.0
            )
            await asyncio.sleep(0.05)
            await ctx.emit_transcript(
                track="sys", seg_id="s2", speaker_id="spk_2", text="Second new line", t_session=3.0
            )

        emitter = asyncio.create_task(_emit_later())
        res = await tcp_client.wait_for_transcript(
            "default",
            since_seq=ev0.seq,
            min_segments=2,
            idle_ms=120,
            timeout_sec=5.0,
        )
        await emitter
        assert res["timed_out"] is False
        assert [s["seg_id"] for s in res["segments"]] == ["s1", "s2"]

        # Timeout path returns cleanly with count=0 and timed_out=True.
        timed = await tcp_client.wait_for_transcript(
            "default",
            since_seq=int(res["last_seq"]),
            min_segments=1,
            idle_ms=50,
            timeout_sec=0.25,
        )
        assert timed["timed_out"] is True
        assert timed["count"] == 0
    finally:
        server.should_exit = True
        with contextlib.suppress(Exception):
            await asyncio.wait_for(serve_task, timeout=3.0)
        sock.close()


def test_cli_asr_auto_priority_speaker_seg_and_lazy_imports(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    for key in ("XFYUN_APP_ID", "XFYUN_API_KEY", "XFYUN_API_SECRET", "DEEPSEEK_API_KEY"):
        monkeypatch.delenv(key, raising=False)
    assert _resolve_asr_mode("auto") == "mock"

    monkeypatch.setenv("DEEPSEEK_API_KEY", "ds-key")
    assert _resolve_asr_mode("auto") == "deepseek"

    monkeypatch.setenv("XFYUN_APP_ID", "app")
    monkeypatch.setenv("XFYUN_API_KEY", "key")
    monkeypatch.setenv("XFYUN_API_SECRET", "sec")
    assert _resolve_asr_mode("auto") == "xfyun"
    assert _resolve_asr_mode("deepseek") == "deepseek"

    # CLI `speaker --seg` + `read --what md --no-cards` round-trip.
    sessions = SessionManager()
    ctx = sessions.create("default")
    asyncio.run(
        ctx.emit_transcript(track="sys", seg_id="seg_a", speaker_id="spk_1", text="Hello world")
    )
    asyncio.run(ctx.emit_card(plugin="cli", kind="insight", title="Hidden Card", body="Body"))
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

    assert cli_main(["speaker", "sys:spk_2", "--seg", "seg_a", "--name", "HR"], load_env=False) == 0
    out = capsys.readouterr().out
    assert "seg_id=seg_a" in out
    assert "name='HR'" in out

    assert cli_main(["read", "--what", "md", "--no-cards"], load_env=False) == 0
    md_out = capsys.readouterr().out
    assert "Hidden Card" not in md_out
    assert "Hello world" in md_out

    # Machine guardrail: importing sidear.cli must NOT eagerly import fastapi/uvicorn/mcp.
    probe = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, sidear.cli; "
                "loaded = [m for m in ('fastapi', 'uvicorn', 'mcp') if m in sys.modules]; "
                "assert not loaded, f'eagerly imported: {loaded}'"
            ),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert probe.returncode == 0, probe.stderr
