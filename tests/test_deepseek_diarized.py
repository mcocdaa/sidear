"""Check that attributed captions describe the exact audio sent to DeepSeek."""

import asyncio
import threading

import httpx
import pytest

from sidear.core import SessionContext, SidearRuntime, TrackRole
from sidear.processors import DeepSeekASRProcessor


@pytest.mark.asyncio
async def test_split_uploads_both_tracks_and_preserves_ptt_privacy() -> None:
    rate = 8000
    first = bytes.fromhex("0010") * (rate // 2)
    second = bytes.fromhex("0020") * (rate // 2)
    audio = first + second + first
    tracks_split = []

    def split(pcm: bytes, track: str, sample_rate: int) -> list[tuple[int, int, str]]:
        assert sample_rate == rate and pcm == audio
        tracks_split.append(track)
        return [
            (0, rate // 2, "spk_1"),
            (rate // 2, rate, "spk_2"),
            (rate, 3 * rate // 2, "spk_1"),
        ]

    class TestASR(DeepSeekASRProcessor):
        async def _transcribe_pcm(self, pcm: bytes, track: str, *, sample_rate: int) -> str:
            assert sample_rate == rate
            if pcm == audio:
                return "完整提问"
            if pcm == first:
                await asyncio.sleep(0.002)
                return "第一人"
            assert pcm == second
            return "第二人"

    ctx = SessionContext("turns")
    rt = SidearRuntime(ctx).add_processor(TestASR(turn_splitter=split))
    await rt.start()
    try:
        for track in ("mic", "sys", "ptt"):
            role = TrackRole.QUERY if track == "ptt" else TrackRole.AMBIENT
            await ctx.push_audio(track, audio, role=role, sample_rate=rate)
            await ctx.end_track(track)
        await ctx.bus.drain()
    finally:
        await rt.stop()

    assert sorted(tracks_split) == ["mic", "sys"]
    for track in tracks_split:
        finals = [s for s in ctx.get_segments(final_only=True) if s.track == track]
        assert [s.text for s in finals] == ["第一人", "第二人", "第一人"]
        assert [s.speaker_id for s in finals] == [f"{track}:spk_{i}" for i in (1, 2, 1)]
        assert [(s.t_start, s.t_end) for s in finals] == [(0.0, 0.5), (0.5, 1.0), (1.0, 1.5)]
        assert finals[2].t_session - finals[0].t_session == pytest.approx(1.0)
    assert [item.text for item in ctx.inputs] == ["完整提问"]


@pytest.mark.parametrize("status", [408, 500, 502, 522])
async def test_gateway_errors_retry_without_losing_a_turn(status):
    responses = iter(
        [
            httpx.Response(status),
            httpx.Response(status),
            httpx.Response(200, json={"text": "听得见"}),
        ]
    )
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: next(responses))
    ) as client:
        asr = DeepSeekASRProcessor(api_key="test", http_client=client)
        asr.retry_base_delay_sec = 0
        assert await asr._transcribe_pcm(bytes(16000), "mic") == "听得见"
        assert (asr.request_count, asr.error_count) == (3, 2)


async def test_invalid_response_does_not_cancel_other_turns():
    replies = iter([[], {"text": "下一句"}])

    def split(pcm, track, rate):
        return [(0, 8000, "spk_1"), (8000, 16000, "spk_2")]

    def handle(request):
        return httpx.Response(200, json=next(replies))

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        ctx = SessionContext("malformed")
        asr = DeepSeekASRProcessor(
            api_key="test", http_client=client, turn_splitter=split, emit_deltas=False
        )
        rt = SidearRuntime(ctx).add_processor(asr)
        await rt.start()
        try:
            await ctx.push_audio("sys", b"\x00\x10" * 16000)
            await ctx.end_track("sys")
            await ctx.bus.drain()
            await asr.wait_idle()
            assert asr.error_count == 1
            assert [(s.speaker_id, s.text) for s in ctx.segments] == [("sys:spk_2", "下一句")]
        finally:
            await rt.stop()


async def test_burst_keeps_bounded_pcm_tasks_and_publishes_in_order():
    release = asyncio.Event()
    full = asyncio.Event()
    peak = 0

    class SlowASR(DeepSeekASRProcessor):
        async def _transcribe_pcm(self, pcm, track, *, sample_rate):
            nonlocal peak
            peak = max(peak, len(self._tasks))
            if peak >= self.max_pending:
                full.set()
            await release.wait()
            return str(pcm[0])

    asr = SlowASR(emit_deltas=False)
    asr.max_pending = 3
    ctx = SessionContext("burst")
    rt = SidearRuntime(ctx).add_processor(asr)
    await rt.start()
    try:
        for i in range(12):
            await ctx.push_audio("mic", bytes([i, 16]) * 8000)
            await ctx.end_track("mic")
        await asyncio.wait_for(full.wait(), 1)
        release.set()
        await ctx.bus.drain()
        await asr.wait_idle()
        assert peak == asr.max_pending
        assert [s.text for s in ctx.segments] == [str(i) for i in range(12)]
    finally:
        release.set()
        await rt.stop()


@pytest.mark.parametrize("failure", ["rate_limit", "stalled"])
async def test_blocked_turn_cannot_hold_back_later_finals(failure):
    started = asyncio.Event()

    async def handle(request):
        if not started.is_set():
            started.set()
            if failure == "rate_limit":
                return httpx.Response(429, headers={"Retry-After": "3600"})
            await asyncio.Event().wait()
        return httpx.Response(200, json={"text": "恢复"})

    def split(pcm, track, rate):
        return [(0, len(pcm) // 2, "spk_1")]

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        ctx = SessionContext("timeout")
        asr = DeepSeekASRProcessor(
            api_key="test", http_client=client, turn_splitter=split, emit_deltas=False
        )
        asr.request_budget_sec = 0.1
        rt = SidearRuntime(ctx).add_processor(asr)
        await rt.start()
        try:
            for track in ["mic", "mic", "sys"]:
                await ctx.push_audio(track, b"\x00\x10" * 8000)
                await ctx.end_track(track)
                await ctx.bus.drain()
                await asyncio.wait_for(started.wait(), 1)
            await asyncio.wait_for(asr.wait_idle(), 1)
            assert {s.track: s.t_start for s in ctx.get_segments(final_only=True)} == {
                "mic": 0.5,
                "sys": 0.0,
            }
            assert asr.request_count == 3
        finally:
            await rt.stop()


async def test_slow_speaker_model_falls_back_to_text_without_parallel_model_access():
    resume = threading.Event()
    calls = []

    def split(pcm, track, rate):
        calls.append(track)
        resume.wait(2)
        return [(0, len(pcm) // 2, "spk_1")]

    class TestASR(DeepSeekASRProcessor):
        async def _transcribe_pcm(self, pcm, track, *, sample_rate):
            return "完整语音"

    asr = TestASR(turn_splitter=split, emit_deltas=False)
    asr.split_timeout_sec = 0.1
    ctx = SessionContext("slow-split")
    rt = SidearRuntime(ctx).add_processor(asr)
    await rt.start()
    try:
        for track in ("mic", "sys"):
            await ctx.push_audio(track, b"\x00\x10" * 8000)
            await ctx.end_track(track)
        await ctx.bus.drain()
        await asyncio.wait_for(asr.wait_idle(), 1)
        assert calls == ["mic"]
        assert {s.speaker_id for s in ctx.get_segments(final_only=True)} == {
            "mic:spk_unknown",
            "sys:spk_unknown",
        }
        resume.set()
        await ctx.push_audio("mic", b"\x00\x10" * 8000)
        await ctx.end_track("mic")
        await ctx.bus.drain()
        await asyncio.wait_for(asr.wait_idle(), 1)
        assert ctx.get_segments(final_only=True)[-1].speaker_id == "mic:spk_1"
    finally:
        resume.set()
        await rt.stop()
