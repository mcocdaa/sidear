"""A local glossary adds suggestions only. Raw transcripts remain authoritative."""

import json
from pathlib import Path

import pytest

from sidear import cli
from sidear.composition import ServeConfig, build_runtime, managed_runtime
from sidear.processors.glossary import GlossaryProcessor
from sidear.sinks import render_markdown

EXAMPLE = Path(__file__).parents[1] / "examples" / "math-glossary.json"


@pytest.mark.parametrize(
    ("caption", "expected"),
    [
        ("现在对 x 球偏倒。", "求偏导"),
        ("怎么区分暗点和极小值？", "鞍点"),
        ("讨论一下１８ 字 空 间。", "Schwartz 空间"),
        ("布里叶变换有什么性质？", "傅里叶变换"),
        ("预训练的落实突然升高。", "loss"),
        ("屏幕右上角有个暗点。", None),
        ("要落实这个计划。", None),
        ("如何对函数求偏导，在鞍点处梯度为零吗？", None),
        ("Schwartz 空间和傅里叶变换", None),
        ("这像是一个暗点。", None),
    ],
)
def test_glossary_is_contextual(caption, expected):
    hints = GlossaryProcessor(EXAMPLE).suggest(caption)
    if expected is None:
        assert not hints
    else:
        assert len(hints) == 1 and expected in hints[0]


@pytest.mark.parametrize("topic", ["serve", "replay", "mcp"])
def test_glossary_cli_is_opt_in(topic, monkeypatch):
    monkeypatch.delenv("SIDEAR_GLOSSARY", raising=False)
    command = [topic, "clip.wav"] if topic == "replay" else [topic]
    parser = cli.build_parser()
    assert parser.parse_args(command).glossary is None
    assert parser.parse_args([*command, "--glossary", str(EXAMPLE)]).glossary == EXAMPLE
    monkeypatch.setenv("SIDEAR_GLOSSARY", "local.json")
    parser = cli.build_parser()
    assert parser.parse_args(command).glossary == Path("local.json")
    assert parser.parse_args([*command, "--glossary", str(EXAMPLE)]).glossary == EXAMPLE


@pytest.mark.parametrize("bad", ["not JSON", "{}", '[{"term":"x","aliases":[" "]}]'])
def test_bad_glossary_fails_before_capture(tmp_path, bad):
    path = tmp_path / "bad.json"
    path.write_text(bad, encoding="utf-8")
    with pytest.raises(ValueError, match="Invalid --glossary"):
        GlossaryProcessor(path)


async def test_only_final_ambient_transcripts_emit_hints_with_original_preserved(tmp_path):
    sessions, runtime = build_runtime(
        ServeConfig(asr_factory=None, archive_dir=tmp_path, glossary=EXAMPLE)
    )
    ctx = runtime.ctx
    raw = "计算梯度，先球偏倒，再找暗点。"
    async with managed_runtime(sessions, runtime):
        await ctx.emit_user_input(text=raw, modality="voice")
        await ctx.emit_transcript(seg_id="s1", track="sys", text=raw, final=False)
        await ctx.bus.drain()
        assert ctx.snapshot()["cards"] == []
        await ctx.emit_transcript(seg_id="s1", track="sys", text=raw, t_session=73)
        await ctx.bus.drain()
        snap = ctx.snapshot()
        assert [s["text"] for s in snap["segments"]] == [raw]
        (card,) = snap["cards"]
        assert card["card_id"] == "glossary-s1" and card["kind"] == "suggestion"
        assert "sys" in card["title"] and "01:13" in card["title"]
        assert "求偏导" in card["body"] and "鞍点" in card["body"]
        assert "球偏倒" in render_markdown(ctx) and "求偏导" in render_markdown(ctx)
        assert "求偏导" not in render_markdown(ctx, include_cards=False)
    log = (tmp_path / "default.events.jsonl").read_text(encoding="utf-8").splitlines()
    events = [json.loads(line) for line in log]
    assert [e["payload"]["text"] for e in events if e["type"] == "transcript.final"] == [raw]
    assert len([e for e in events if e["type"] == "card.emit"]) == 1


async def test_recent_context_and_live_corrections_are_scoped_and_leave_raw_words_alone():
    sessions, rt = build_runtime(ServeConfig(asr_factory=None, glossary=EXAMPLE))
    ctx = rt.ctx
    async with managed_runtime(sessions, rt):
        for track, onset, text in [
            ("mic", 1, "这种回归要比较两个概率分布。"),
            ("sys", 2, "军方误差"),
            ("mic", 8, "军方误差"),
            ("mic", 14, "K2闪度"),
            ("mic", 50, "军方误差"),
        ]:
            await ctx.emit_transcript(track=track, t_session=onset, text=text)
        await ctx.bus.drain()
        assert [c.body for c in ctx.cards] == [
            "「军方误差」可能是「均方误差」",
            "「K2闪度」可能是「KL 散度」",
        ]
        await ctx.patch_state("glossary", {"错词": "正确术语", "军方误差": "MSE"})
        await ctx.emit_transcript(track="sys", t_session=60, text="回归军方误差，错词")
        await ctx.bus.drain()
        assert "正确术语" in ctx.cards[-1].body and "MSE" in ctx.cards[-1].body
        assert "均方误差" not in ctx.cards[-1].body
        assert ctx.segments[-1].text == "回归军方误差，错词"
        await ctx.patch_state("glossary", {})
        await ctx.emit_transcript(track="sys", t_session=62, text="错词")
        await ctx.bus.drain()
        assert len(ctx.cards) == 3

    for glossary in (None, EXAMPLE):
        sessions, rt = build_runtime(ServeConfig(asr_factory=None, glossary=glossary))
        async with managed_runtime(sessions, rt):
            if glossary is None:
                await rt.ctx.patch_state("glossary", {"错词": "正确术语"})
            await rt.ctx.emit_transcript(track="sys", text="错词")
            await rt.ctx.bus.drain()
            assert not rt.ctx.cards
