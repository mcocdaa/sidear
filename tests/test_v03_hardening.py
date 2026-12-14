"""Offline hardening tests for v0.3 reliability, fault alerts, ws_ingest, GateRunner, and MCP."""

from __future__ import annotations

import array
import asyncio
import contextlib
import json
import logging
import math
import time
import weakref
from typing import Any

import pytest

from sidear.cli import _managed_runtime
from sidear.client import format_transcript
from sidear.core import (
    SAMPLE_RATE,
    Event,
    EventType,
    GatePolicy,
    SessionContext,
    SessionManager,
    SidearRuntime,
    TrackRole,
)
from sidear.core.bus import GateRunner
from sidear.health import watch_asr_health
from sidear.mcp_bridge import McpBridge
from sidear.processors import (
    DeepSeekASRProcessor,
    MockASRProcessor,
    XfyunASRProcessor,
    parse_xfyun_result,
)
from sidear.processors.xfyun_asr import _extract_xfyun_error
from sidear.sources.ws_ingest import _ACTIVE_WRITERS, ingest_ws_audio


def _tone_pcm(duration_sec: float, *, amp: int = 8000, freq: float = 440.0) -> bytes:
    n = int(SAMPLE_RATE * duration_sec)
    samples = array.array(
        "h",
        (int(amp * math.sin(2.0 * math.pi * freq * i / SAMPLE_RATE)) for i in range(n)),
    )
    return samples.tobytes()


def _silence_pcm(duration_sec: float) -> bytes:
    return b"\x00\x00" * int(SAMPLE_RATE * duration_sec)


def _xf_result(
    words: list[tuple[str, str, str]],
    *,
    final: bool = True,
    ls: bool = False,
    bg: int = 0,
    ed: int = 1000,
    seg_id: int = 1,
) -> dict[str, Any]:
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


def _decode_tool_json(result: Any) -> dict[str, Any]:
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


class _ControllableXfyunWS:
    """Flexible in-memory WebSocket stub for simulating timeouts, errors, hangs, and drains."""

    def __init__(
        self,
        responses: list[dict[str, Any]] | None = None,
        *,
        hold_until_end: bool = True,
        hang_send_binary: bool = False,
        hang_send_end: bool = False,
        hang_recv_forever: bool = False,
        recv_gate: asyncio.Event | None = None,
        recv_exc: Exception | None = None,
        end_seen_event: asyncio.Event | None = None,
    ) -> None:
        self.sent_binary: list[bytes] = []
        self.sent_text: list[str] = []
        self._responses = list(responses or [])
        self._hold_until_end = hold_until_end
        self._hang_send_binary = hang_send_binary
        self._hang_send_end = hang_send_end
        self._hang_recv_forever = hang_recv_forever
        self._recv_gate = recv_gate
        self._recv_exc = recv_exc
        self._end_seen = end_seen_event or asyncio.Event()
        self.closed = False

    async def __aenter__(self) -> _ControllableXfyunWS:
        return self

    async def __aexit__(self, *_exc: object) -> None:
        self.closed = True

    async def send(self, data: bytes | str) -> None:
        if isinstance(data, bytes):
            if self._hang_send_binary:
                await asyncio.Event().wait()
            self.sent_binary.append(data)
            return
        if self._hang_send_end:
            await asyncio.Event().wait()
        self.sent_text.append(data)
        with contextlib.suppress(ValueError):
            obj = json.loads(data)
            if isinstance(obj, dict) and obj.get("end") is True:
                self._end_seen.set()

    def __aiter__(self) -> _ControllableXfyunWS:
        return self

    async def __anext__(self) -> str:
        if not self._responses:
            if self._recv_exc is not None:
                exc, self._recv_exc = self._recv_exc, None
                raise exc
            if self._hang_recv_forever:
                await asyncio.Event().wait()
            raise StopAsyncIteration
        nxt = self._responses.pop(0)
        if self._hold_until_end and nxt.get("data", {}).get("ls") is True:
            await asyncio.wait_for(self._end_seen.wait(), timeout=5.0)
            if self._recv_gate is not None:
                await asyncio.wait_for(self._recv_gate.wait(), timeout=5.0)
        return json.dumps(nxt, ensure_ascii=False)


# ---------------------------------------------------------------------------
# 1. XfyunASRProcessor hardening
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_xfyun_send_timeout_binary_and_end_frame() -> None:
    sockets: list[_ControllableXfyunWS] = []

    def connect_hang_binary(_url: str) -> _ControllableXfyunWS:
        ws = _ControllableXfyunWS(hang_send_binary=True, hang_recv_forever=True)
        sockets.append(ws)
        return ws

    ctx = SessionContext("xf-send-timeout")
    asr = XfyunASRProcessor(
        app_id="a",
        api_key="k",
        api_secret="s",
        ws_connect=connect_hang_binary,
    )
    asr.frame_interval_sec = 0.002
    asr.send_timeout_sec = 0.05
    asr.backoff_base_sec = 0.2
    rt = SidearRuntime(ctx).add_processor(asr)
    await rt.start()
    try:
        await ctx.push_audio("sys", _tone_pcm(0.08))
        await asyncio.wait_for(asr.wait_idle(), timeout=2.0)
        await ctx.bus.drain()
    finally:
        await rt.stop()

    assert asr.error_count == 1
    assert sockets[0].closed is True
    alert = ctx.get_card("alert-xfyun-sys")
    assert alert is not None
    assert alert.kind == "error"
    assert "Timed out sending audio frame" in alert.body

    # Also verify end_frame send timeout aborts cleanly instead of hanging.
    end_sockets: list[_ControllableXfyunWS] = []

    def connect_hang_end(_url: str) -> _ControllableXfyunWS:
        ws = _ControllableXfyunWS(hang_send_end=True, hang_recv_forever=True)
        end_sockets.append(ws)
        return ws

    ctx2 = SessionContext("xf-end-timeout")
    asr2 = XfyunASRProcessor(
        app_id="a",
        api_key="k",
        api_secret="s",
        ws_connect=connect_hang_end,
    )
    asr2.frame_interval_sec = 0.002
    asr2.send_timeout_sec = 0.05
    asr2.eos_drain_timeout_sec = 5.0
    rt2 = SidearRuntime(ctx2).add_processor(asr2)
    await rt2.start()
    try:
        await ctx2.push_audio("mic", _tone_pcm(0.08))
        await ctx2.end_track("mic")
        await asyncio.wait_for(asr2.wait_idle(), timeout=2.0)
        await ctx2.bus.drain()
    finally:
        await rt2.stop()

    assert asr2.error_count == 1
    assert end_sockets[0].closed is True
    alert2 = ctx2.get_card("alert-xfyun-mic")
    assert alert2 is not None
    assert "end frame" in alert2.body


@pytest.mark.asyncio
async def test_xfyun_reconnect_backoff_preroll_recovery_and_reset_warning() -> None:
    sockets: list[_ControllableXfyunWS] = []
    call_idx = 0

    def connect(_url: str) -> _ControllableXfyunWS:
        nonlocal call_idx
        call_idx += 1
        if call_idx == 1:
            ws = _ControllableXfyunWS(
                [{"action": "error", "code": "10105", "desc": "rate limited"}],
                hold_until_end=False,
            )
        else:
            ws = _ControllableXfyunWS(
                [
                    {"msg_type": "action", "data": {"action": "started", "sessionId": "sid-2"}},
                    _xf_result([("恢复正常", "1", "n")], final=True, ls=True, bg=0, ed=500),
                ],
                hold_until_end=True,
            )
        sockets.append(ws)
        return ws

    ctx = SessionContext("xf-backoff")
    card_events: list[Event] = []

    async def _cap_card(ev: Event) -> None:
        card_events.append(ev)

    ctx.bus.subscribe((EventType.CARD_EMIT,), _cap_card, name="cards")

    asr = XfyunASRProcessor(
        app_id="a",
        api_key="k",
        api_secret="s",
        role_type="2",
        ws_connect=connect,
    )
    asr.frame_interval_sec = 0.002
    asr.backoff_base_sec = 0.12
    asr.backoff_max_sec = 0.5
    rt = SidearRuntime(ctx).add_processor(asr)
    await rt.start()
    try:
        # First speech triggers stream #1, which gets server error -> alert + backoff.
        await ctx.push_audio("sys", _tone_pcm(0.08))
        await asyncio.wait_for(asr.wait_idle(), timeout=2.0)
        await ctx.bus.drain()

        assert asr.connect_count == 1
        assert asr.error_count == 1
        st = asr._tracks["sys"]
        assert st.consecutive_errors == 1
        assert st.retry_after_mono > time.monotonic()
        assert ctx.get_card("alert-xfyun-sys") is not None

        # Rapid speech burst during backoff must NOT hammer reconnects; buffer in pre_roll.
        buffered_chunk = _tone_pcm(0.08, freq=660.0)
        for _ in range(10):
            await ctx.push_audio("sys", buffered_chunk)
        await ctx.bus.drain()
        assert asr.connect_count == 1
        assert len(st.pre_roll) >= len(buffered_chunk) * 10

        # Wait out backoff deterministically, send final speech + EOS -> reconnects with pre_roll.
        await asyncio.sleep(max(0.0, st.retry_after_mono - time.monotonic()) + 0.01)
        after_chunk = _tone_pcm(0.08, freq=880.0)
        await ctx.push_audio("sys", after_chunk)
        await ctx.end_track("sys")
        await ctx.bus.drain()
        await asyncio.wait_for(asr.wait_idle(), timeout=2.0)
        await ctx.bus.drain()
    finally:
        await rt.stop()

    assert asr.connect_count == 2
    sent_all = b"".join(sockets[1].sent_binary)
    assert buffered_chunk in sent_all
    assert after_chunk in sent_all
    assert [s.text for s in ctx.get_segments(final_only=True)] == ["恢复正常"]
    # Alert auto-cleared via ttl_sec=0.
    assert ctx.get_card("alert-xfyun-sys") is None
    assert any(
        ev.payload.get("card_id") == "alert-xfyun-sys" and ev.payload.get("ttl_sec") == 0
        for ev in card_events
    )
    # Diarized ambient stream #2 emits transient speaker-reset warning card.
    reset_card = ctx.get_card("alert-xfyun-reset-sys")
    assert reset_card is not None
    assert reset_card.kind == "warning"
    assert reset_card.ttl_sec == 15.0


@pytest.mark.asyncio
async def test_xfyun_premature_close_exponential_backoff_cap_and_non_diarized_reconnect() -> None:
    call_idx = 0

    def connect(_url: str) -> _ControllableXfyunWS:
        nonlocal call_idx
        call_idx += 1
        if call_idx <= 3:
            # Server closes WS immediately without sending ls=True before client EOS.
            return _ControllableXfyunWS([], hold_until_end=False)
        return _ControllableXfyunWS(
            [_xf_result([("第四次成功", "1", "n")], final=True, ls=True, bg=0, ed=400)],
            hold_until_end=True,
        )

    ctx = SessionContext("xf-premature")
    asr = XfyunASRProcessor(
        app_id="a",
        api_key="k",
        api_secret="s",
        role_type="0",
        ws_connect=connect,
    )
    asr.frame_interval_sec = 0.002
    asr.backoff_base_sec = 0.04
    asr.backoff_max_sec = 0.09
    rt = SidearRuntime(ctx).add_processor(asr)
    await rt.start()
    try:
        # 1st premature close -> consecutive_errors=1, backoff ~0.04s, no alert yet.
        await ctx.push_audio("sys", _tone_pcm(0.08))
        await asyncio.wait_for(asr.wait_idle(), timeout=2.0)
        await ctx.bus.drain()
        st = asr._tracks["sys"]
        assert st.consecutive_errors == 1
        delay1 = st.retry_after_mono - time.monotonic()
        assert delay1 > 0.01
        assert ctx.get_card("alert-xfyun-sys") is None

        # 2nd premature close -> consecutive_errors=2, backoff ~0.08s (> delay1), emits alert!
        await asyncio.sleep(max(0.0, st.retry_after_mono - time.monotonic()) + 0.01)
        await ctx.push_audio("sys", _tone_pcm(0.08))
        await asyncio.wait_for(asr.wait_idle(), timeout=2.0)
        await ctx.bus.drain()
        assert st.consecutive_errors == 2
        delay2 = st.retry_after_mono - time.monotonic()
        assert delay2 >= 0.05
        assert ctx.get_card("alert-xfyun-sys") is not None

        # 3rd premature close -> capped at backoff_max_sec (0.09s) + small jitter <= 0.12s.
        await asyncio.sleep(max(0.0, st.retry_after_mono - time.monotonic()) + 0.01)
        await ctx.push_audio("sys", _tone_pcm(0.08))
        await asyncio.wait_for(asr.wait_idle(), timeout=2.0)
        await ctx.bus.drain()
        assert st.consecutive_errors == 3
        delay3 = st.retry_after_mono - time.monotonic()
        assert delay3 <= 0.13

        # 4th attempt succeeds -> resets consecutive_errors, auto-clears alert,
        # and role_type="0" must NOT emit diarization reset warning.
        await asyncio.sleep(max(0.0, st.retry_after_mono - time.monotonic()) + 0.01)
        await ctx.push_audio("sys", _tone_pcm(0.08))
        await ctx.end_track("sys")
        await ctx.bus.drain()
        await asyncio.wait_for(asr.wait_idle(), timeout=2.0)
        await ctx.bus.drain()
        assert st.consecutive_errors == 0
    finally:
        await rt.stop()

    assert asr.connect_count == 4
    assert ctx.get_card("alert-xfyun-sys") is None
    assert ctx.get_card("alert-xfyun-reset-sys") is None
    assert [s.text for s in ctx.get_segments(final_only=True)] == ["第四次成功"]


@pytest.mark.asyncio
async def test_xfyun_nested_and_code_server_errors() -> None:
    assert _extract_xfyun_error({"msg_type": "action", "code": "0", "data": {}}) is None
    assert _extract_xfyun_error({"msg_type": "result", "code": 0, "data": {}}) is None
    assert _extract_xfyun_error({"msg_type": "error", "desc": "bad auth"}) is not None
    assert _extract_xfyun_error({"action": "error", "desc": "denied"}) is not None
    assert (
        _extract_xfyun_error({"msg_type": "action", "data": {"action": "error", "desc": "nested"}})
        is not None
    )
    assert (
        _extract_xfyun_error({"msg_type": "action", "code": "35010", "desc": "no entitlement"})
        == "code=35010 no entitlement"
    )

    error_packets: list[dict[str, Any]] = [
        {"msg_type": "error", "desc": "top level"},
        {"action": "error", "code": "10105", "desc": "action err"},
        {"msg_type": "action", "data": {"action": "error", "desc": "nested err"}},
        {"msg_type": "action", "code": 35010, "desc": "non-zero code"},
    ]
    for idx, pkt in enumerate(error_packets):
        ctx = SessionContext(f"xf-err-{idx}")
        asr = XfyunASRProcessor(
            app_id="a",
            api_key="k",
            api_secret="s",
            ws_connect=lambda _u, p=pkt: _ControllableXfyunWS([p], hold_until_end=False),
        )
        asr.frame_interval_sec = 0.002
        asr.backoff_base_sec = 0.05
        rt = SidearRuntime(ctx).add_processor(asr)
        await rt.start()
        try:
            await ctx.push_audio("sys", _tone_pcm(0.08))
            await asyncio.wait_for(asr.wait_idle(), timeout=2.0)
            await ctx.bus.drain()
        finally:
            await rt.stop()

        assert asr.error_count == 1
        assert ctx.get_card("alert-xfyun-sys") is not None


@pytest.mark.asyncio
async def test_xfyun_liveness_watchdog_trips_on_silent_server(
    caplog: pytest.LogCaptureFixture,
) -> None:
    sockets: list[_ControllableXfyunWS] = []

    def connect(_url: str) -> _ControllableXfyunWS:
        ws = _ControllableXfyunWS(
            [{"msg_type": "action", "data": {"action": "started", "sessionId": "sid-silent"}}],
            hang_recv_forever=True,
        )
        sockets.append(ws)
        return ws

    ctx = SessionContext("xf-liveness")
    asr = XfyunASRProcessor(
        app_id="a",
        api_key="k",
        api_secret="s",
        ws_connect=connect,
    )
    asr.frame_interval_sec = 0.005
    asr.liveness_timeout_sec = 0.06
    asr.backoff_base_sec = 0.1
    rt = SidearRuntime(ctx).add_processor(asr)
    with caplog.at_level(logging.WARNING, logger="sidear.processors.xfyun_asr"):
        await rt.start()
        try:
            # 1.0s of speech = 25 frames @ 5ms -> 125ms > 60ms liveness_timeout_sec.
            await ctx.push_audio("sys", _tone_pcm(1.0))
            await asyncio.wait_for(asr.wait_idle(), timeout=2.0)
            await ctx.bus.drain()
        finally:
            await rt.stop()

    assert asr.error_count == 1
    assert sockets[0].closed is True
    alert = ctx.get_card("alert-xfyun-sys")
    assert alert is not None
    assert "No server ASR response" in alert.body
    assert any("stream warning" in rec.message for rec in caplog.records)

    # Silence frames during an open stream must NOT falsely trip the liveness watchdog.
    ctx_quiet = SessionContext("xf-liveness-quiet")
    asr_quiet = XfyunASRProcessor(
        app_id="a",
        api_key="k",
        api_secret="s",
        ws_connect=lambda _u: _ControllableXfyunWS(
            [_xf_result([("安静后恢复", "1", "n")], final=True, ls=True, bg=0, ed=400)],
            hold_until_end=True,
        ),
        idle_timeout_sec=1.0,
    )
    asr_quiet.frame_interval_sec = 0.005
    asr_quiet.liveness_timeout_sec = 0.06
    rt_quiet = SidearRuntime(ctx_quiet).add_processor(asr_quiet)
    await rt_quiet.start()
    try:
        await ctx_quiet.push_audio("sys", _tone_pcm(0.04))
        await ctx_quiet.push_audio("sys", _silence_pcm(0.4))
        await asyncio.sleep(0.12)
        await ctx_quiet.end_track("sys")
        await ctx_quiet.bus.drain()
        await asyncio.wait_for(asr_quiet.wait_idle(), timeout=2.0)
        await ctx_quiet.bus.drain()
    finally:
        await rt_quiet.stop()

    assert asr_quiet.error_count == 0
    assert ctx_quiet.get_card("alert-xfyun-sys") is None
    assert [s.text for s in ctx_quiet.get_segments(final_only=True)] == ["安静后恢复"]


@pytest.mark.asyncio
async def test_xfyun_query_track_unwedges_when_ws_dies_mid_ptt() -> None:
    call_idx = 0

    def connect(_url: str) -> _ControllableXfyunWS:
        nonlocal call_idx
        call_idx += 1
        if call_idx == 1:
            # Closes prematurely mid-PTT without any EOS from client.
            return _ControllableXfyunWS([], recv_exc=ConnectionResetError("peer reset"))
        return _ControllableXfyunWS(
            [_xf_result([("第二次提问", "1", "n")], final=True, ls=True, bg=0, ed=400)],
            hold_until_end=True,
        )

    ctx = SessionContext("xf-query-unwedge")
    asr = XfyunASRProcessor(
        app_id="a",
        api_key="k",
        api_secret="s",
        ws_connect=connect,
    )
    asr.frame_interval_sec = 0.002
    asr.backoff_base_sec = 0.02
    asr.backoff_max_sec = 0.05
    rt = SidearRuntime(ctx).add_processor(asr)
    await rt.start()
    try:
        # Push PTT audio WITHOUT calling end_track — previously hung forever in pcm_queue.get()!
        await ctx.push_audio("ptt", _tone_pcm(0.08), role=TrackRole.QUERY)
        await asyncio.wait_for(asr.wait_idle(), timeout=2.0)
        await ctx.bus.drain()
        assert asr.error_count == 1
        assert asr._tracks["ptt"].active is False

        # After backoff, a fresh PTT query works normally.
        st_ptt = asr._tracks["ptt"]
        await asyncio.sleep(max(0.0, st_ptt.retry_after_mono - time.monotonic()) + 0.01)
        await ctx.push_audio("ptt", _tone_pcm(0.08), role=TrackRole.QUERY)
        await ctx.end_track("ptt", role=TrackRole.QUERY)
        await ctx.bus.drain()
        await asyncio.wait_for(asr.wait_idle(), timeout=2.0)
        await ctx.bus.drain()
    finally:
        await rt.stop()

    inputs = ctx.get_inputs()
    assert len(inputs) == 1
    assert inputs[0].text == "第二次提问"


@pytest.mark.asyncio
async def test_xfyun_preserves_speech_arriving_during_eos_drain() -> None:
    drain_end_seen = asyncio.Event()
    release_drain = asyncio.Event()
    sockets: list[_ControllableXfyunWS] = []

    def connect(_url: str) -> _ControllableXfyunWS:
        if not sockets:
            ws = _ControllableXfyunWS(
                [_xf_result([("第一句", "1", "n")], final=True, ls=True, bg=0, ed=400)],
                hold_until_end=True,
                recv_gate=release_drain,
                end_seen_event=drain_end_seen,
            )
        else:
            ws = _ControllableXfyunWS(
                [_xf_result([("续说内容", "1", "n")], final=True, ls=True, bg=0, ed=400)],
                hold_until_end=True,
            )
        sockets.append(ws)
        return ws

    ctx = SessionContext("xf-drain-preserve")
    asr = XfyunASRProcessor(
        app_id="a",
        api_key="k",
        api_secret="s",
        ws_connect=connect,
        idle_timeout_sec=0.06,
    )
    asr.frame_interval_sec = 0.002
    rt = SidearRuntime(ctx).add_processor(asr)
    await rt.start()
    try:
        await ctx.push_audio("sys", _tone_pcm(0.08, freq=440.0))
        # Wait until idle timeout puts stream #1 into EOS drain (end frame sent).
        await asyncio.wait_for(drain_end_seen.wait(), timeout=2.0)
        assert asr._tracks["sys"].draining is True

        # New speech arrives while stream #1 is draining!
        during_drain_pcm = _tone_pcm(0.08, freq=700.0)
        await ctx.push_audio("sys", during_drain_pcm)
        await ctx.bus.drain()
        assert len(asr._tracks["sys"].pre_roll) >= len(during_drain_pcm)

        # Release stream #1 drain -> stream #2 must auto-launch and send buffered speech!
        release_drain.set()
        await asyncio.wait_for(asr.wait_idle(), timeout=3.0)
        await ctx.bus.drain()
    finally:
        release_drain.set()
        await rt.stop()

    assert len(sockets) == 2
    assert during_drain_pcm in b"".join(sockets[1].sent_binary)
    assert [s.text for s in ctx.get_segments(final_only=True)] == ["第一句", "续说内容"]


def test_parse_xfyun_result_run_ed_ms_mid_sentence_splits() -> None:
    msg = {
        "msg_type": "result",
        "res_type": "asr",
        "data": {
            "ls": False,
            "cn": {
                "st": {
                    "type": "0",
                    "bg": 10000,
                    "ed": 16000,
                    "rt": [
                        {
                            "ws": [
                                {"cw": [{"w": "你好", "rl": "1", "wp": "n", "wb": 0, "we": 120}]},
                                {"cw": [{"w": "请问", "rl": "1", "wp": "n", "wb": 120, "we": 250}]},
                                {"cw": [{"w": "在的", "rl": "2", "wp": "n", "wb": 260, "we": 410}]},
                                {"cw": [{"w": "好的", "rl": "3", "wp": "n", "wb": 420, "we": 600}]},
                            ]
                        }
                    ],
                }
            },
        },
    }
    parsed = parse_xfyun_result(msg, current_rl="1")
    assert parsed is not None
    assert [(r.rl, r.text, r.bg_ms, r.ed_ms) for r in parsed.runs] == [
        ("1", "你好请问", 10000, 12500),
        ("2", "在的", 12600, 14100),
        ("3", "好的", 14200, 16000),
    ]


def test_xfyun_vad_rms_env_and_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("XFYUN_VAD_RMS", raising=False)
    assert XfyunASRProcessor().vad_rms_threshold == 220.0

    monkeypatch.setenv("XFYUN_VAD_RMS", "375.5")
    assert XfyunASRProcessor().vad_rms_threshold == 375.5
    assert XfyunASRProcessor(vad_rms_threshold=0.0).vad_rms_threshold == 0.0

    monkeypatch.setenv("XFYUN_VAD_RMS", "0")
    assert XfyunASRProcessor().vad_rms_threshold == 0.0

    for bad in ("-1", "not-a-float", "nan", "inf"):
        monkeypatch.setenv("XFYUN_VAD_RMS", bad)
        with pytest.raises(ValueError):
            XfyunASRProcessor()

    monkeypatch.delenv("XFYUN_VAD_RMS", raising=False)
    with pytest.raises(ValueError):
        XfyunASRProcessor(vad_rms_threshold=-0.1)


# ---------------------------------------------------------------------------
# 2. ws_ingest single-active-writer guard
# ---------------------------------------------------------------------------


class _FakeIngestWebSocket:
    def __init__(self) -> None:
        self._queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.accepted = asyncio.Event()
        self.closed_code: int | None = None

    async def accept(self) -> None:
        self.accepted.set()

    async def receive(self) -> dict[str, Any]:
        return await self._queue.get()

    async def close(self, code: int = 1000, reason: str = "") -> None:
        self.closed_code = code

    def push_bytes(self, data: bytes) -> None:
        self._queue.put_nowait({"type": "websocket.receive", "bytes": data})

    def disconnect(self) -> None:
        self._queue.put_nowait({"type": "websocket.disconnect"})


@pytest.mark.asyncio
async def test_ws_ingest_single_active_writer_blocks_zombie_eos() -> None:
    ctx = SessionContext("ws-guard")
    eos_events: list[Event] = []

    async def _on_eos(ev: Event) -> None:
        eos_events.append(ev)

    ctx.bus.subscribe((EventType.AUDIO_EOS,), _on_eos, name="eos-spy")
    ctx.bus.start()

    ws_zombie = _FakeIngestWebSocket()
    ws_live = _FakeIngestWebSocket()
    task_zombie = asyncio.create_task(ingest_ws_audio(ws_zombie, ctx, "sys"))  # type: ignore[arg-type]
    try:
        await asyncio.wait_for(ws_zombie.accepted.wait(), timeout=1.0)
        ws_zombie.push_bytes(_tone_pcm(0.05))
        await asyncio.sleep(0.02)

        # Reconnect supersedes the zombie connection on the same (ctx, "sys") track.
        task_live = asyncio.create_task(ingest_ws_audio(ws_live, ctx, "sys"))  # type: ignore[arg-type]
        await asyncio.wait_for(ws_live.accepted.wait(), timeout=1.0)
        ws_live.push_bytes(_tone_pcm(0.05))
        await asyncio.sleep(0.02)

        # Zombie disconnects late -> must NOT emit audio.eos onto the live track!
        ws_zombie.disconnect()
        await asyncio.wait_for(task_zombie, timeout=1.0)
        await ctx.bus.drain()
        assert eos_events == []

        # Live connection disconnects normally -> emits exactly one audio.eos and cleans up token.
        ws_live.disconnect()
        await asyncio.wait_for(task_live, timeout=1.0)
        await ctx.bus.drain()
        assert len(eos_events) == 1
        assert eos_events[0].payload == {"track": "sys", "role": "ambient"}
        assert ctx not in _ACTIVE_WRITERS
    finally:
        await ctx.close()

    # WeakKeyDictionary must not retain closed SessionContext references.
    ctx_ref = weakref.ref(ctx)
    del ctx
    import gc

    gc.collect()
    assert ctx_ref() is None


# ---------------------------------------------------------------------------
# 3. GateRunner task cleanup & cancel recovery
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("single_flight", [True, False])
async def test_gate_runner_recovers_after_external_task_cancel(single_flight: bool) -> None:
    seen: list[int] = []
    first_done = asyncio.Event()
    second_done = asyncio.Event()

    async def _handler(ev: Event) -> None:
        seen.append(ev.seq)
        if ev.seq == 1:
            first_done.set()
        elif ev.seq == 2:
            second_done.set()

    runner = GateRunner(
        _handler,
        GatePolicy(single_flight=single_flight),
        name=f"cancel-test-{single_flight}",
    )
    try:
        ev1 = Event(seq=1, type=EventType.TRANSCRIPT_FINAL, source="test", payload={"text": "one"})
        assert runner.submit(ev1) is True
        await asyncio.wait_for(first_done.wait(), timeout=1.0)
        await runner.wait_idle()

        old_task = runner._task
        assert old_task is not None and not old_task.done()
        old_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await old_task
        assert runner._task is None

        ev2 = Event(seq=2, type=EventType.TRANSCRIPT_FINAL, source="test", payload={"text": "two"})
        assert runner.submit(ev2) is True
        await asyncio.wait_for(second_done.wait(), timeout=1.0)
        await runner.wait_idle()
        assert seen == [1, 2]
        assert runner._task is not None and runner._task is not old_task
    finally:
        await runner.stop()


# ---------------------------------------------------------------------------
# 4. Universal ASR health monitor (watch_asr_health + _managed_runtime)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_watch_asr_health_alert_and_autoclear_and_managed_runtime() -> None:
    ctx = SessionContext("health-test")
    ds = DeepSeekASRProcessor(api_key="dummy-key", processor_id="deepseek-asr")
    xf = XfyunASRProcessor(app_id="a", api_key="k", api_secret="s", processor_id="xfyun-asr")
    mk = MockASRProcessor(processor_id="mock-asr")
    rt = SidearRuntime(ctx).add_processor(ds).add_processor(xf).add_processor(mk)
    await rt.start()
    watcher = asyncio.create_task(
        watch_asr_health(ctx, rt, poll_interval_sec=0.02, error_threshold=2)
    )
    try:
        # Single transient error (e.g. one HTTP 522 auto-retried) must NOT trigger alert.
        ds.error_count = 1
        await asyncio.sleep(0.05)
        assert ctx.get_card("alert-asr-deepseek-asr") is None

        # A finalized transcript resets baseline to 1.
        await ctx.emit_transcript(track="sys", seg_id="s1", speaker_id="spk_1", text="ok line")
        await asyncio.sleep(0.05)
        assert ctx.get_card("alert-asr-deepseek-asr") is None

        # Non-final delta must not reset baseline; 2 new errors (1 -> 3) trigger fault card.
        await ctx.emit_transcript(
            track="sys", seg_id="s2", speaker_id="spk_1", text="draft", final=False
        )
        ds.error_count = 3
        # Xfyun manages its own alert cards, so its error_count must NOT spawn a duplicate banner.
        xf.error_count = 5
        for _ in range(50):
            if ctx.get_card("alert-asr-deepseek-asr") is not None:
                break
            await asyncio.sleep(0.01)

        alert = ctx.get_card("alert-asr-deepseek-asr")
        assert alert is not None
        assert alert.plugin == "health"
        assert alert.kind == "error"
        assert "2 consecutive error(s)" in alert.body
        assert ctx.get_card("alert-asr-xfyun-asr") is None

        # Recovery: new transcript.final auto-clears the card via ttl_sec=0.
        await ctx.emit_transcript(track="sys", seg_id="s2", speaker_id="spk_1", text="recovered")
        for _ in range(50):
            if ctx.get_card("alert-asr-deepseek-asr") is None:
                break
            await asyncio.sleep(0.01)
        assert ctx.get_card("alert-asr-deepseek-asr") is None
    finally:
        watcher.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await watcher
        await rt.stop()

    # Verify _managed_runtime starts & cancels health watcher without injecting fake processors.
    sessions = SessionManager()
    ctx2 = sessions.create("managed-health")
    rt2 = SidearRuntime(ctx2).add_processor(DeepSeekASRProcessor(api_key="dummy-key"))
    sessions.attach_runtime(ctx2.session_id, rt2)
    async with _managed_runtime(sessions, rt2):
        assert rt2.list_plugins()["processors"] == ["deepseek-asr"]
        health_tasks = [t for t in asyncio.all_tasks() if t.get_name() == "sidear-asr-health"]
        assert len(health_tasks) == 1 and not health_tasks[0].done()
    assert health_tasks[0].done()


# ---------------------------------------------------------------------------
# 5. MCP & CLI parity (session_update_speaker seg_id + format_transcript seg=)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_mcp_session_update_speaker_seg_id_and_format_transcript_seg() -> None:
    sessions = SessionManager()
    ctx = sessions.create("parity")
    ev1 = await ctx.emit_transcript(
        track="sys", seg_id="s1", speaker_id="spk_1", text="First utterance", t_session=1.0
    )
    ev2 = await ctx.emit_transcript(
        track="sys", seg_id="s2", speaker_id="spk_1", text="Second utterance", t_session=2.0
    )

    bridge = McpBridge(sessions, default_session_id="parity")

    # Reassign only s1 to spk_2; s2 must remain on sys:spk_1.
    res_seg = _decode_tool_json(
        await bridge.mcp.call_tool(
            "session_update_speaker",
            {"speaker_id": "spk_2", "seg_id": "s1"},
        )
    )
    assert res_seg["ok"] is True
    assert res_seg["segment"]["seg_id"] == "s1"
    assert res_seg["segment"]["speaker_id"] == "sys:spk_2"
    assert res_seg["speaker"]["speaker_id"] == "sys:spk_2"
    by_id = {s.seg_id: s.speaker_id for s in ctx.get_segments(final_only=True)}
    assert by_id == {"s1": "sys:spk_2", "s2": "sys:spk_1"}

    # Combine seg_id reassignment with profile metadata updates in one MCP call.
    res_combo = _decode_tool_json(
        await bridge.mcp.call_tool(
            "session_update_speaker",
            {
                "speaker_id": "spk_3",
                "seg_id": "s2",
                "display_name": "Candidate B",
                "role": "interviewee",
            },
        )
    )
    assert res_combo["segment"]["seg_id"] == "s2"
    assert res_combo["segment"]["speaker_id"] == "sys:spk_3"
    assert res_combo["speaker"]["speaker_id"] == "sys:spk_3"
    assert res_combo["speaker"]["name"] == "Candidate B"
    assert res_combo["speaker"]["role"] == "interviewee"

    # Blank or nonexistent seg_id fails cleanly.
    with pytest.raises(Exception) as blank_err:
        await bridge.mcp.call_tool(
            "session_update_speaker",
            {"speaker_id": "spk_2", "seg_id": "   "},
        )
    assert isinstance(blank_err.value.__cause__, ValueError)

    with pytest.raises(Exception) as missing_err:
        await bridge.mcp.call_tool(
            "session_update_speaker",
            {"speaker_id": "spk_2", "seg_id": "does-not-exist"},
        )
    assert isinstance(missing_err.value.__cause__, KeyError)

    # format_transcript includes seg=<seg_id> when present, and omits cleanly when absent.
    rendered = format_transcript(ctx.transcript_payload())
    assert f"(seq={ev1.seq}, seg=s1)" in rendered
    assert f"(seq={ev2.seq}, seg=s2)" in rendered

    rendered_no_seg = format_transcript(
        {
            "session_id": "parity",
            "last_seq": 5,
            "segments": [
                {"seq": 5, "speaker_id": "mic:spk_1", "text": "Hello", "t_start": 3.0},
            ],
        }
    )
    assert "(seq=5) mic:spk_1: Hello" in rendered_no_seg
    assert "seg=" not in rendered_no_seg
