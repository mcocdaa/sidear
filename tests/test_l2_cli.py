"""Offline tests for L2 processor exports and opt-in `sidear serve` CLI composition."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx
import pytest

import sidear.processors as processors_pkg
from sidear.cli import (
    _mcp_connect_host,
    _parse_llm_presets,
    _SidearUvicornServer,
    build_parser,
    build_serve_app,
    main,
)
from sidear.processors import (
    DEFAULT_AGENT_SYSTEM_PROMPT,
    AgentDriver,
    AgentProcessor,
    AgyStreamDriver,
    ClauseSplitter,
    CodexAppServerDriver,
    LLMProcessor,
    MockTTSBackend,
    OpenAICompatTTSBackend,
    TTSBackend,
    TTSProcessor,
    build_context_messages,
    build_scrubbed_env,
    make_notes_processor,
    make_qa_processor,
    make_secretary_processor,
    speak_stream,
)
from sidear.sinks import JsonlArchiveSink


def test_l2_processor_exports() -> None:
    expected = {
        "build_context_messages": build_context_messages,
        "TTSBackend": TTSBackend,
        "OpenAICompatTTSBackend": OpenAICompatTTSBackend,
        "MockTTSBackend": MockTTSBackend,
        "ClauseSplitter": ClauseSplitter,
        "speak_stream": speak_stream,
        "TTSProcessor": TTSProcessor,
        "LLMProcessor": LLMProcessor,
        "make_notes_processor": make_notes_processor,
        "make_qa_processor": make_qa_processor,
        "make_secretary_processor": make_secretary_processor,
        "AgentDriver": AgentDriver,
        "AgentProcessor": AgentProcessor,
        "CodexAppServerDriver": CodexAppServerDriver,
        "AgyStreamDriver": AgyStreamDriver,
        "build_scrubbed_env": build_scrubbed_env,
        "DEFAULT_AGENT_SYSTEM_PROMPT": DEFAULT_AGENT_SYSTEM_PROMPT,
    }
    for name, obj in expected.items():
        assert name in processors_pkg.__all__
        assert getattr(processors_pkg, name) is obj


def test_cli_parser_l2_defaults_flags_and_validation(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    parser = build_parser()

    default_args = parser.parse_args(["serve"])
    assert default_args.archive is None
    assert default_args.llm == []
    assert default_args.tts == "none"
    assert default_args.agent is None
    assert default_args.agent_prompt is None

    # Repeatable --llm flags
    rep_args = parser.parse_args(["serve", "--llm", "notes", "--llm", "qa"])
    assert _parse_llm_presets(rep_args.llm) == ("notes", "qa")

    # Comma-separated + deduplicated preserving order
    combo_args = parser.parse_args(
        [
            "serve",
            "--archive",
            str(tmp_path / "arch"),
            "--llm",
            "notes,secretary",
            "--llm",
            "qa,notes",
            "--tts",
            "mock",
            "--agent",
            "agy",
            "--agent-prompt",
            "Be concise.",
        ]
    )
    assert combo_args.archive == tmp_path / "arch"
    assert _parse_llm_presets(combo_args.llm) == ("notes", "secretary", "qa")
    assert combo_args.tts == "mock"
    assert combo_args.agent == "agy"
    assert combo_args.agent_prompt == "Be concise."

    # Unknown or malformed --llm values fail cleanly in argparse AND build_serve_app
    for bad in ("bogus", "", "notes,"):
        with pytest.raises(SystemExit) as exc_info:
            parser.parse_args(["serve", "--llm", bad])
        assert exc_info.value.code == 2
        err = capsys.readouterr().err
        assert "notes, qa, secretary" in err

        with pytest.raises(ValueError, match="notes, qa, secretary"):
            build_serve_app(asr_mode="none", enable_mcp=False, llm_presets=[bad])


def test_build_serve_app_default_is_memory_only_and_zero_l2() -> None:
    _app, runtime = build_serve_app(asr_mode="none", enable_mcp=False, enable_cli_sink=False)
    assert runtime.list_plugins() == {"sources": [], "processors": [], "sinks": []}


def test_llm_secretary_tts_resolution_and_missing_key_error(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.delenv("SIDEAR_TTS_API_KEY", raising=False)
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)

    with pytest.raises(ValueError) as exc_info:
        build_serve_app(asr_mode="none", enable_mcp=False, llm_presets=["secretary"])
    msg = str(exc_info.value)
    assert "SIDEAR_TTS_API_KEY" in msg
    assert "OPENAI_API_KEY" in msg
    assert "--tts mock" in msg

    rc = main(["serve", "--asr", "none", "--llm", "secretary"], load_env=False)
    assert rc == 1
    stderr = capsys.readouterr().err
    assert "SIDEAR_TTS_API_KEY" in stderr
    assert "--tts mock" in stderr

    # Explicit --tts mock works with zero API keys
    _app_mock, rt_mock = build_serve_app(
        asr_mode="none",
        enable_mcp=False,
        llm_presets=["notes,secretary"],
        tts_mode="mock",
    )
    assert rt_mock.list_plugins()["processors"] == ["tts", "notes", "secretary"]
    tts_proc, notes_proc, sec_proc = rt_mock._processors
    assert isinstance(tts_proc, TTSProcessor)
    assert isinstance(tts_proc.backend, MockTTSBackend)
    assert isinstance(notes_proc, LLMProcessor)
    assert notes_proc.output_mode == "state_patch"
    assert isinstance(sec_proc, LLMProcessor)
    assert sec_proc.output_mode == "speech_stream"
    assert sec_proc.tts_backend is tts_proc.backend

    # Auto OpenAI TTS fallback when OPENAI_API_KEY or SIDEAR_TTS_API_KEY is present
    for env_var in ("OPENAI_API_KEY", "SIDEAR_TTS_API_KEY"):
        monkeypatch.delenv("SIDEAR_TTS_API_KEY", raising=False)
        monkeypatch.delenv("OPENAI_API_KEY", raising=False)
        monkeypatch.setenv(env_var, "sk-test-dummy")
        _app_auto, rt_auto = build_serve_app(
            asr_mode="none",
            enable_mcp=False,
            llm_presets=["secretary"],
            tts_mode="none",
        )
        assert rt_auto.list_plugins()["processors"] == ["tts", "secretary"]
        auto_tts, auto_sec = rt_auto._processors
        assert isinstance(auto_tts, TTSProcessor)
        assert isinstance(auto_tts.backend, OpenAICompatTTSBackend)
        assert isinstance(auto_sec, LLMProcessor)
        assert auto_sec.tts_backend is auto_tts.backend


def test_tts_wiring_for_standalone_and_qa() -> None:
    # Standalone --tts mock attaches TTSProcessor only
    _app1, rt1 = build_serve_app(asr_mode="none", enable_mcp=False, tts_mode="mock")
    assert rt1.list_plugins()["processors"] == ["tts"]
    assert isinstance(rt1._processors[0], TTSProcessor)
    assert isinstance(rt1._processors[0].backend, MockTTSBackend)

    # Standalone --tts openai attaches OpenAICompatTTSBackend
    _app2, rt2 = build_serve_app(asr_mode="none", enable_mcp=False, tts_mode="openai")
    assert rt2.list_plugins()["processors"] == ["tts"]
    assert isinstance(rt2._processors[0], TTSProcessor)
    assert isinstance(rt2._processors[0].backend, OpenAICompatTTSBackend)

    # --llm qa without --tts leaves tts_backend=None
    _app3, rt3 = build_serve_app(asr_mode="none", enable_mcp=False, llm_presets=["qa"])
    assert rt3.list_plugins()["processors"] == ["qa"]
    qa_no_tts = rt3._processors[0]
    assert isinstance(qa_no_tts, LLMProcessor)
    assert qa_no_tts.tts_backend is None

    # --llm qa with --tts mock shares MockTTSBackend with TTSProcessor
    _app4, rt4 = build_serve_app(
        asr_mode="none", enable_mcp=False, llm_presets=["qa"], tts_mode="mock"
    )
    assert rt4.list_plugins()["processors"] == ["tts", "qa"]
    tts_p, qa_p = rt4._processors
    assert isinstance(tts_p, TTSProcessor)
    assert isinstance(qa_p, LLMProcessor)
    assert qa_p.tts_backend is tts_p.backend


def test_agent_cli_wiring_drivers_prompts_and_wildcard_host_mapping(tmp_path: Path) -> None:
    # Wildcard hosts map to 127.0.0.1; IPv6 literal gets bracketed
    assert _mcp_connect_host("0.0.0.0") == "127.0.0.1"
    assert _mcp_connect_host("::") == "127.0.0.1"
    assert _mcp_connect_host("[::]") == "127.0.0.1"
    assert _mcp_connect_host("") == "127.0.0.1"
    assert _mcp_connect_host("127.0.0.1") == "127.0.0.1"
    assert _mcp_connect_host("localhost") == "localhost"
    assert _mcp_connect_host("::1") == "[::1]"

    # Codex default prompt + wildcard 0.0.0.0 -> 127.0.0.1
    _app_codex, rt_codex = build_serve_app(
        asr_mode="none",
        host="0.0.0.0",
        port=9001,
        agent_backend="codex",
    )
    assert rt_codex.list_plugins()["processors"] == ["agent"]
    codex_proc = rt_codex._processors[0]
    assert isinstance(codex_proc, AgentProcessor)
    assert isinstance(codex_proc.driver, CodexAppServerDriver)
    assert codex_proc.lazy_start is True
    assert codex_proc.mcp_url == "http://127.0.0.1:9001/mcp"
    assert codex_proc.system_prompt == DEFAULT_AGENT_SYSTEM_PROMPT

    # Agy + literal prompt (including >300 chars so Path.is_file() ENAMETOOLONG is tested)
    long_prompt = "Watch for architecture tradeoffs. " * 12
    _app_agy, rt_agy = build_serve_app(
        asr_mode="none",
        host="::",
        port=9002,
        agent_backend="agy",
        agent_prompt=long_prompt,
    )
    agy_proc = rt_agy._processors[0]
    assert isinstance(agy_proc, AgentProcessor)
    assert isinstance(agy_proc.driver, AgyStreamDriver)
    assert agy_proc.lazy_start is True
    assert agy_proc.mcp_url == "http://127.0.0.1:9002/mcp"
    assert agy_proc.system_prompt == long_prompt

    # File path prompt reads UTF-8 file text
    prompt_file = tmp_path / "interviewer.txt"
    expected_prompt = "你是只读面试副驾驶。\nFocus on distributed consensus."
    prompt_file.write_text(expected_prompt, encoding="utf-8")
    _app_file, rt_file = build_serve_app(
        asr_mode="none",
        host="localhost",
        port=8888,
        agent_backend="codex",
        agent_prompt=str(prompt_file),
    )
    file_proc = rt_file._processors[0]
    assert isinstance(file_proc, AgentProcessor)
    assert file_proc.mcp_url == "http://localhost:8888/mcp"
    assert file_proc.system_prompt == expected_prompt

    # --agent with --no-mcp fails fast cleanly
    with pytest.raises(ValueError, match="/mcp"):
        build_serve_app(asr_mode="none", enable_mcp=False, agent_backend="codex")


async def test_serve_app_agent_lazy_start_and_mcp_lifespan_order() -> None:
    app, runtime = build_serve_app(
        session_id="agent-life",
        asr_mode="none",
        agent_backend="codex",
        enable_mcp=True,
        enable_cli_sink=False,
    )
    agent_proc = runtime._processors[0]
    assert isinstance(agent_proc, AgentProcessor)
    assert isinstance(agent_proc.driver, CodexAppServerDriver)
    assert agent_proc.lazy_start is True

    spawn_calls = 0

    async def _forbid_spawn(*_args: Any, **_kwargs: Any) -> Any:
        nonlocal spawn_calls
        spawn_calls += 1
        raise AssertionError("Agent driver must not spawn during ASGI lifespan startup")

    agent_proc.driver._spawn_fn = _forbid_spawn

    # Observe startup/shutdown ordering: MCP session_manager must already be running during
    # runtime.start() and stay alive until after runtime.stop().
    mcp_active_at_runtime_start = False
    mcp_active_at_runtime_stop = False
    orig_start = runtime.start
    orig_stop = runtime.stop
    mcp_mgr = app.state.mcp_bridge.mcp.session_manager

    async def _checked_start() -> None:
        nonlocal mcp_active_at_runtime_start
        mcp_active_at_runtime_start = mcp_mgr._task_group is not None
        await orig_start()

    async def _checked_stop(**kwargs: Any) -> None:
        nonlocal mcp_active_at_runtime_stop
        mcp_active_at_runtime_stop = mcp_mgr._task_group is not None
        await orig_stop(**kwargs)

    runtime.start = _checked_start  # type: ignore[method-assign]
    runtime.stop = _checked_stop  # type: ignore[method-assign]

    async with app.router.lifespan_context(app):
        assert mcp_active_at_runtime_start is True
        assert agent_proc._started is True
        assert agent_proc._driver_started is False
        assert spawn_calls == 0

    assert mcp_active_at_runtime_stop is True
    assert mcp_mgr._task_group is None
    assert runtime._closed is True
    assert spawn_calls == 0


async def test_e2e_l2_serve_archive_tts_and_export(tmp_path: Path) -> None:
    archive_dir = tmp_path / "archive"
    app, runtime = build_serve_app(
        session_id="l2-demo",
        asr_mode="none",
        archive_dir=archive_dir,
        llm_presets=["notes", "qa"],
        tts_mode="mock",
        enable_mcp=False,
        enable_cli_sink=False,
    )
    assert runtime.list_plugins() == {
        "sources": [],
        "processors": ["tts", "notes", "qa"],
        "sinks": ["jsonl-archive"],
    }
    assert isinstance(runtime._sinks[0], JsonlArchiveSink)

    async with app.router.lifespan_context(app):
        ctx = runtime.ctx
        await ctx.update_speaker("mic:spk_1", name="Alice", role="Host")
        await ctx.emit_transcript(
            seg_id="seg-1",
            track="mic",
            speaker_id="mic:spk_1",
            text="Let us ship Sidear L2 today.",
            final=True,
            source="mock-asr",
        )
        # Simulate McpBridge.session_emit_media text-only play -> TTSProcessor synthesizes audio
        await ctx.emit_media(
            media_id="mcp-say-1",
            text="Ready to ship.",
            channel="reply",
            priority=10,
            source="mcp",
        )
        await ctx.bus.drain(timeout=3.0)

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1") as client:
            media_resp = await client.get("/api/sessions/l2-demo/media/mcp-say-1")
            assert media_resp.status_code == 200
            assert media_resp.headers["content-type"].startswith("audio/pcm")
            assert len(media_resp.content) > 0

            md_resp = await client.get("/api/sessions/l2-demo/export?format=md")
            assert md_resp.status_code == 200
            assert "Let us ship Sidear L2 today." in md_resp.text
            assert "Alice" in md_resp.text

            json_resp = await client.get("/api/sessions/l2-demo/export?format=json")
            assert json_resp.status_code == 200
            snap = json_resp.json()
            assert snap["session_id"] == "l2-demo"
            assert snap["segments"][0]["text"] == "Let us ship Sidear L2 today."

    archive_file = archive_dir / "l2-demo.events.jsonl"
    assert archive_file.is_file()
    events = [json.loads(line) for line in archive_file.read_text(encoding="utf-8").splitlines()]
    event_types = [ev["type"] for ev in events]
    assert "transcript.final" in event_types
    assert "media.out" in event_types


def test_cli_main_serve_wires_all_l2_flags_end_to_end(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    captured: dict[str, Any] = {}

    async def _fake_serve(self: _SidearUvicornServer, sockets: Any = None) -> None:
        captured["app"] = self._sidear_app
        captured["host"] = self.config.host
        captured["port"] = self.config.port

    monkeypatch.setattr(_SidearUvicornServer, "serve", _fake_serve)
    archive_dir = tmp_path / "cli-archive"

    rc = main(
        [
            "serve",
            "--host",
            "0.0.0.0",
            "--port",
            "9123",
            "--session",
            "wired",
            "--asr",
            "none",
            "--no-cli-sink",
            "--archive",
            str(archive_dir),
            "--llm",
            "notes",
            "--llm",
            "qa,secretary",
            "--tts",
            "mock",
            "--agent",
            "codex",
            "--agent-prompt",
            "Focus on latency risks.",
        ],
        load_env=False,
    )
    assert rc == 0
    err = capsys.readouterr().err
    assert "llm=notes,qa,secretary" in err
    assert "tts=mock" in err
    assert "agent=codex" in err

    runtime = captured["app"].state.runtime
    assert runtime.list_plugins() == {
        "sources": [],
        "processors": ["tts", "notes", "qa", "secretary", "agent"],
        "sinks": ["jsonl-archive"],
    }
    agent_proc = runtime._processors[-1]
    assert isinstance(agent_proc, AgentProcessor)
    assert isinstance(agent_proc.driver, CodexAppServerDriver)
    assert agent_proc.mcp_url == "http://127.0.0.1:9123/mcp"
    assert agent_proc.system_prompt == "Focus on latency risks."
