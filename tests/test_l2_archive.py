"""Offline tests for L2 opt-in JSONL archive sink, pure Markdown renderer, and /export API."""

from __future__ import annotations

import json
import time
from pathlib import Path

import httpx
import pytest

from sidear.core.base import SidearRuntime
from sidear.core.models import Event, EventType
from sidear.core.session import SessionContext, SessionManager
from sidear.server import create_app
from sidear.sinks import JsonlArchiveSink, render_markdown


async def test_jsonl_archive_sink_archives_semantic_events_and_skips_ephemeral(
    tmp_path: Path,
) -> None:
    archive_dir = tmp_path / "archives"
    ctx = SessionContext("meeting-l2")
    sink = JsonlArchiveSink(archive_dir)
    rt = SidearRuntime(ctx).add_sink(sink)

    await rt.start()
    try:
        # High-frequency / ephemeral events (must be skipped)
        await ctx.push_audio("mic", b"\x00\x00" * 160, source="mic")
        await ctx.emit_transcript(
            seg_id="seg_1",
            track="mic",
            speaker_id="spk_1",
            text="partial draft",
            t_start=1.0,
            t_end=1.5,
            final=False,
        )

        # All 7 semantic event types (must be preserved losslessly)
        await ctx.emit_transcript(
            seg_id="seg_1",
            track="mic",
            speaker_id="spk_1",
            text="你好，欢迎参加架构评审。",
            t_start=1.0,
            t_end=3.2,
            final=True,
        )
        await ctx.update_speaker("mic:spk_1", name="Alice", role="Host")
        await ctx.patch_state("summary", "Architecture review started.")
        await ctx.emit_card(
            card_id="card_1",
            plugin="llm",
            kind="insight",
            title="Key point",
            body="Memory-only default holds.",
        )
        await ctx.emit_user_input(input_id="inp_1", text="What is the deadline?", modality="voice")
        await ctx.emit_media(media_id="med_1", action="play", channel="reply", text="Next Friday.")
        await ctx.end_track("mic")
        await ctx.bus.drain(timeout=5.0)
    finally:
        await rt.stop()

    # Stop is idempotent and closes the underlying handle cleanly
    assert sink._file is None
    await sink.stop(ctx)

    expected_path = archive_dir.resolve() / "meeting-l2.events.jsonl"
    assert sink.path == expected_path
    assert expected_path.is_file()

    raw_lines = expected_path.read_text(encoding="utf-8").splitlines()
    assert len(raw_lines) == 7

    parsed = [Event.model_validate_json(line) for line in raw_lines]
    assert [ev.type for ev in parsed] == [
        EventType.TRANSCRIPT_FINAL,
        EventType.SPEAKER_UPDATED,
        EventType.STATE_PATCH,
        EventType.CARD_EMIT,
        EventType.USER_INPUT,
        EventType.MEDIA_OUT,
        EventType.AUDIO_EOS,
    ]
    assert all(ev.session_id == "meeting-l2" for ev in parsed)
    assert parsed[0].payload["text"] == "你好，欢迎参加架构评审。"
    assert parsed[3].payload["card_id"] == "card_1"
    assert parsed[4].payload["input_id"] == "inp_1"
    assert parsed[5].payload["media_id"] == "med_1"
    assert parsed[6].payload["track"] == "mic"


async def test_jsonl_archive_sink_traversal_sanitization_and_symlink_rejection(
    tmp_path: Path,
) -> None:
    archive_dir = tmp_path / "archives"
    resolved_dir = archive_dir.resolve()

    # Path-traversal / separator session IDs stay strictly inside archive_dir
    for tricky_id, expected_name in (
        ("..", "session.events.jsonl"),
        ("../escape", "escape.events.jsonl"),
        ("/etc/passwd", "etc_passwd.events.jsonl"),
        ("a/b", "a_b.events.jsonl"),
    ):
        ctx = SessionContext(tricky_id)
        sink = JsonlArchiveSink(archive_dir)
        await sink.start(ctx)
        ev = await ctx.emit_card(plugin="p", kind="note", title="t", body="b")
        await sink.on_event(ctx, ev)
        await sink.stop(ctx)
        await ctx.close()

        assert sink.path == resolved_dir / expected_name
        assert sink.path.parent == resolved_dir
        assert sink.path.is_file()
        assert len(sink.path.read_text(encoding="utf-8").splitlines()) == 1

    # Symlink escaping archive_dir (existing target and dangling target) must be rejected
    outside_existing = tmp_path / "outside-existing.jsonl"
    outside_existing.write_text("KEEP\n", encoding="utf-8")
    outside_dangling = tmp_path / "outside-dangling.jsonl"
    (archive_dir / "evil-existing.events.jsonl").symlink_to(outside_existing)
    (archive_dir / "evil-dangling.events.jsonl").symlink_to(outside_dangling)

    for evil_id in ("evil-existing", "evil-dangling"):
        ctx = SessionContext(evil_id)
        sink = JsonlArchiveSink(archive_dir)
        with pytest.raises(ValueError, match="symlink|Invalid archive path"):
            await sink.start(ctx)
        await ctx.close()

    assert outside_existing.read_text(encoding="utf-8") == "KEEP\n"
    assert not outside_dangling.exists()

    # Symlink pointing to another file inside archive_dir is also rejected
    inside_target = archive_dir / "legit.events.jsonl"
    inside_target.write_text("", encoding="utf-8")
    (archive_dir / "evil-inside.events.jsonl").symlink_to(inside_target)
    ctx_inside = SessionContext("evil-inside")
    with pytest.raises(ValueError, match="symlink"):
        await JsonlArchiveSink(archive_dir).start(ctx_inside)
    await ctx_inside.close()

    # Reusing one sink instance across two distinct sessions fails cleanly
    ctx_a = SessionContext("sess-a")
    ctx_b = SessionContext("sess-b")
    bound_sink = JsonlArchiveSink(archive_dir)
    await bound_sink.start(ctx_a)
    with pytest.raises(RuntimeError, match="already bound"):
        await bound_sink.start(ctx_b)
    await bound_sink.stop(ctx_a)
    await ctx_a.close()
    await ctx_b.close()


async def test_render_markdown_full_session_and_purity() -> None:
    empty = SessionContext("empty-room")
    assert render_markdown(empty) == "# Sidear Session: empty-room\n"
    await empty.close()

    ctx = SessionContext("design-review")

    # Emit segments including out-of-order t_session, merged alias, >=1h timestamp, and a live delta
    await ctx.emit_transcript(
        seg_id="seg_2",
        track="sys",
        speaker_id="spk_1",
        text="Agreed, keep it strictly opt-in.",
        t_start=75.4,
        t_end=79.0,
        t_session=75.4,
        final=True,
    )
    await ctx.emit_transcript(
        seg_id="seg_1",
        track="mic",
        speaker_id="spk_1",
        text="Welcome to the design review.",
        t_start=5.0,
        t_end=8.0,
        t_session=5.0,
        final=True,
    )
    await ctx.emit_transcript(
        seg_id="seg_3",
        track="file",
        speaker_id="spk_2",
        text="Closing wrap-up after one hour.",
        t_start=3661.0,
        t_end=3665.0,
        t_session=3661.0,
        final=True,
    )
    await ctx.emit_transcript(
        seg_id="seg_bob",
        track="sys",
        speaker_id="spk_2",
        text="Let's verify memory-only defaults.",
        t_start=12.0,
        t_end=15.0,
        t_session=12.0,
        final=True,
    )
    await ctx.emit_transcript(
        seg_id="seg_draft",
        track="mic",
        speaker_id="spk_1",
        text="unfinished live delta",
        t_start=90.0,
        t_end=91.0,
        t_session=90.0,
        final=False,
    )

    # Speaker updates + transitive merge: file:spk_2 -> sys:spk_1 -> mic:spk_1
    await ctx.update_speaker("mic:spk_1", name="Alice Chen", role="Host")
    await ctx.update_speaker("sys:spk_2", name="Bob", role="Engineer")
    await ctx.update_speaker("file:spk_2", merge_into="sys:spk_1")
    await ctx.update_speaker("sys:spk_1", merge_into="mic:spk_1")

    # States: add non-summary namespaces BEFORE "summary" to verify "summary" is still ordered first
    await ctx.patch_state("decisions", ["Keep memory-only default", "Expose /export"])
    await ctx.patch_state("metrics", {"latency_ms": 120, "nested": {"ok": True}})
    await ctx.patch_state("summary", "Team approved L2 archive sink and export endpoint.")

    # Cards: active card with reply_to, active card without reply_to, and expired TTL card
    await ctx.emit_user_input(
        input_id="inp_voice",
        text="Is archiving enabled by default?",
        modality="voice",
        target="llm",
    )
    await ctx.emit_user_input(input_id="inp_text", text="List decisions", modality="text")
    await ctx.emit_card(
        card_id="c_reply",
        plugin="llm",
        kind="answer",
        title="Archive default",
        body="No, archiving is strictly opt-in.",
        reply_to="inp_voice",
    )
    await ctx.emit_card(
        card_id="c_note",
        plugin="monitor",
        kind="hint",
        title="Flush note",
        body="Flush every semantic event line.",
    )
    await ctx.emit_card(
        card_id="c_expired",
        plugin="monitor",
        kind="hint",
        title="Already expired",
        body="Should not appear.",
        ttl_sec=0.0,
    )

    seq_before = ctx.bus.last_seq
    snap_before = ctx.snapshot()
    md = render_markdown(ctx)
    md_again = render_markdown(ctx)

    # Pure function: deterministic output and zero side effects on SessionContext
    assert md == md_again
    assert ctx.bus.last_seq == seq_before
    assert ctx.snapshot() == snap_before

    # Title
    assert md.startswith("# Sidear Session: design-review\n")

    # Speakers: canonical profiles with role & merged aliases (no standalone alias bullets)
    assert "## Speakers" in md
    assert "- **Alice Chen** (`mic:spk_1`) — Host *(aliases: `sys:spk_1`, `file:spk_2`)*" in md
    assert "- **Bob** (`sys:spk_2`) — Engineer" in md
    assert "\n- **sys:spk_1**" not in md
    assert "\n- **file:spk_2**" not in md

    # Summary / States: "summary" precedes other namespaces
    assert "## Summary / States" in md
    assert md.index("### summary") < md.index("### decisions") < md.index("### metrics")
    assert "Team approved L2 archive sink and export endpoint." in md
    assert "- Keep memory-only default" in md
    assert "- **latency_ms**: 120" in md
    assert "  - **ok**: true" in md

    # Companion Cards: active cards with kind/title/body/reply_to; expired excluded
    assert "## Companion Cards" in md
    assert "### [answer] Archive default" in md
    assert "*plugin: `llm` · reply_to: `inp_voice`*" in md
    assert "No, archiving is strictly opt-in." in md
    assert "### [hint] Flush note" in md
    assert "Already expired" not in md

    # User Questions
    assert "## User Questions" in md
    assert "- **[voice]** (`inp_voice`): Is archiving enabled by default? *(target: `llm`)*" in md
    assert "- **[text]** (`inp_text`): List decisions" in md

    # Chronological Transcript: finalized only, sorted by t_session, canonical display names
    assert "## Transcript" in md
    line_1 = "- [00:05] **Alice Chen**: Welcome to the design review."
    line_2 = "- [00:12] **Bob**: Let's verify memory-only defaults."
    line_3 = "- [01:15] **Alice Chen**: Agreed, keep it strictly opt-in."
    line_4 = "- [01:01:01] **Alice Chen**: Closing wrap-up after one hour."
    assert line_1 in md and line_2 in md and line_3 in md and line_4 in md
    assert md.index(line_1) < md.index(line_2) < md.index(line_3) < md.index(line_4)
    assert "unfinished live delta" not in md

    await ctx.close()


async def test_export_http_endpoint_md_json_404_and_422(tmp_path: Path) -> None:
    manager = SessionManager()
    ctx = manager.create("standup:q3")
    await ctx.emit_transcript(
        seg_id="s1",
        track="mic",
        speaker_id="spk_1",
        text="Ship L2 archive export.",
        t_start=3.0,
        t_end=5.0,
        final=True,
    )
    await ctx.update_speaker("mic:spk_1", name="Alice")
    await ctx.patch_state("summary", "Short standup.")
    await ctx.emit_card(
        card_id="c1",
        plugin="llm",
        kind="note",
        title="Action",
        body="Run full test suite.",
        ttl_sec=60.0,
    )
    # Verify an expired card does not leak into either export format
    await ctx.emit_card(
        card_id="c_old",
        plugin="llm",
        kind="note",
        title="Stale",
        body="Expired",
        ttl_sec=0.001,
    )
    # Advance clock implicitly or wait slightly so c_old expires
    ctx.cards[-1].ts = time.time() - 10.0

    app = create_app(manager, web_dist_dir=tmp_path / "no_dist")
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # Default format=md
        resp_default = await client.get("/api/sessions/standup:q3/export")
        assert resp_default.status_code == 200
        assert resp_default.headers["content-type"] == "text/markdown; charset=utf-8"
        assert resp_default.headers["content-disposition"] == 'attachment; filename="standup_q3.md"'
        assert resp_default.text == render_markdown(ctx)
        assert "Stale" not in resp_default.text

        # Explicit format=md
        resp_md = await client.get("/api/sessions/standup:q3/export", params={"format": "md"})
        assert resp_md.status_code == 200
        assert resp_md.text == resp_default.text

        # Explicit format=json matches snapshot contract
        resp_json = await client.get("/api/sessions/standup:q3/export", params={"format": "json"})
        assert resp_json.status_code == 200
        assert resp_json.headers["content-type"].startswith("application/json")
        payload = resp_json.json()
        assert payload == ctx.snapshot()
        assert json.loads(resp_json.text)["session_id"] == "standup:q3"

        # Unknown session -> 404 (both md and json)
        for fmt in ("md", "json"):
            resp_404 = await client.get(
                "/api/sessions/does-not-exist/export", params={"format": fmt}
            )
            assert resp_404.status_code == 404

        # Invalid format -> 422 validation error
        resp_422 = await client.get("/api/sessions/standup:q3/export", params={"format": "bad"})
        assert resp_422.status_code == 422

    await manager.close_all()


async def test_render_markdown_sorts_by_t_session_multi_track_and_t_start_fallback() -> None:
    ctx = SessionContext("multi-track-order")
    await ctx.update_speaker("sys:spk_1", name="Remote")
    await ctx.update_speaker("mic:spk_1", name="Local")

    # sys speaks 30m in; mic unmutes late (per-track t_start=0.0 vs session t_session=1805.0)
    await ctx.emit_transcript(
        seg_id="sys_30m",
        track="sys",
        speaker_id="spk_1",
        text="Let us review the Q4 numbers.",
        t_start=1800.0,
        t_end=1804.0,
        t_session=1800.0,
        final=True,
    )
    await ctx.emit_transcript(
        seg_id="mic_late",
        track="mic",
        speaker_id="spk_1",
        text="Sounds good, sharing screen now.",
        t_start=0.0,
        t_end=3.0,
        t_session=1805.0,
        final=True,
    )
    # Segment missing t_session falls back cleanly to t_start
    await ctx.emit_transcript(
        seg_id="legacy_seg",
        track="file",
        speaker_id="spk_1",
        text="Intro remark.",
        t_start=42.0,
        t_end=45.0,
        final=True,
    )
    ctx._segments["legacy_seg"] = ctx._segments["legacy_seg"].model_copy(update={"t_session": None})

    md = render_markdown(ctx)
    line_legacy = "- [00:42] **file:spk_1**: Intro remark."
    line_sys = "- [30:00] **Remote**: Let us review the Q4 numbers."
    line_mic = "- [30:05] **Local**: Sounds good, sharing screen now."
    assert line_legacy in md and line_sys in md and line_mic in md
    assert md.index(line_legacy) < md.index(line_sys) < md.index(line_mic)
    await ctx.close()
