"""Check that attributed captions describe the exact audio sent to DeepSeek."""

import asyncio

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
