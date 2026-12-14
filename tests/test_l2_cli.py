"""Offline tests for L2 processor exports, ServeConfig, --plugin hooks, and fail-fast CLI."""

from __future__ import annotations

import json
import os
import shutil
from pathlib import Path
from typing import Any

import httpx
import pytest

import sidear.processors as processors_pkg
from sidear.cli import build_parser, load_dotenv, main
from sidear.composition import ServeConfig, _mcp_connect_host, build_serve_app
from sidear.processors import (
    DEFAULT_AGENT_SYSTEM_PROMPT,
    AgentDriver,
    AgentProcessor,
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
from sidear.providers import AGENT_FACTORIES, TTS_FACTORIES, parse_llm_presets
from sidear.server import SidearUvicornServer
from sidear.sinks import JsonlArchiveSink

_API_ENV_VARS = (
    "DEEPSEEK_API_KEY",
    "DEEPSEEK_BASE_URL",
    "SIDEAR_LLM_API_KEY",
    "SIDEAR_LLM_BASE_URL",
    "SIDEAR_TTS_API_KEY",
    "SIDEAR_TTS_BASE_URL",
    "OPENAI_API_KEY",
    "OPENAI_BASE_URL",
)


def _clear_api_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for var in _API_ENV_VARS:
        monkeypatch.delenv(var, raising=False)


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
    assert default_args.plugin == []

    # Repeatable --llm flags
    rep_args = parser.parse_args(["serve", "--llm", "notes", "--llm", "qa"])
    assert parse_llm_presets(rep_args.llm) == ("notes", "qa")

    # Comma-separated + deduplicated preserving order + repeatable --plugin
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
            "codex",
            "--agent-prompt",
            "Be concise.",
            "--plugin",
            "a.py:setup",
            "--plugin",
            "pkg.mod:hook",
        ]
    )
    assert combo_args.archive == tmp_path / "arch"
    assert parse_llm_presets(combo_args.llm) == ("notes", "secretary", "qa")
    assert combo_args.tts == "mock"
    assert combo_args.agent == "codex"
    assert combo_args.agent_prompt == "Be concise."
    assert combo_args.plugin == ["a.py:setup", "pkg.mod:hook"]

    # Unknown or malformed --llm values fail cleanly in argparse AND build_serve_app
    for bad in ("bogus", "", "notes,"):
        with pytest.raises(SystemExit) as exc_info:
            parser.parse_args(["serve", "--llm", bad])
        assert exc_info.value.code == 2
        err = capsys.readouterr().err
        assert "notes, qa, secretary" in err

        with pytest.raises(ValueError, match="notes, qa, secretary"):
            build_serve_app(ServeConfig(asr_factory=None, enable_mcp=False, llm_presets=[bad]))


def test_build_serve_app_default_is_memory_only_and_zero_l2() -> None:
    _app, runtime = build_serve_app(
        ServeConfig(asr_factory=None, enable_mcp=False, enable_cli_sink=False)
    )
    assert runtime.list_plugins() == {"sources": [], "processors": [], "sinks": []}


def test_llm_and_tts_credential_fail_fast_and_keyless_local_urls(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _clear_api_env(monkeypatch)

    # The secretary requires an explicit TTS selection, regardless of credentials.
    with pytest.raises(ValueError, match="--tts openai or --tts mock"):
        build_serve_app(ServeConfig(asr_factory=None, enable_mcp=False, llm_presets=["secretary"]))

    rc = main(["serve", "--asr", "none", "--llm", "secretary"], load_env=False)
    assert rc == 1
    assert "--tts openai or --tts mock" in capsys.readouterr().err

    # --llm notes / qa / secretary --tts mock fail fast against default hosted DeepSeek URL
    for preset in ("notes", "qa"):
        with pytest.raises(ValueError, match="SIDEAR_LLM_API_KEY"):
            build_serve_app(ServeConfig(asr_factory=None, enable_mcp=False, llm_presets=[preset]))
    with pytest.raises(ValueError, match="SIDEAR_LLM_API_KEY"):
        build_serve_app(
            ServeConfig(
                asr_factory=None,
                enable_mcp=False,
                llm_presets=["secretary"],
                tts_factory=TTS_FACTORIES["mock"],
            )
        )

    # --tts openai fails fast against default api.openai.com without key
    with pytest.raises(ValueError, match="SIDEAR_TTS_API_KEY"):
        build_serve_app(
            ServeConfig(asr_factory=None, enable_mcp=False, tts_factory=TTS_FACTORIES["openai"])
        )

    # Keyless custom local SIDEAR_LLM_BASE_URL & SIDEAR_TTS_BASE_URL work without API keys
    monkeypatch.setenv("SIDEAR_LLM_BASE_URL", "http://127.0.0.1:11434/v1")
    monkeypatch.setenv("SIDEAR_TTS_BASE_URL", "http://127.0.0.1:8880/v1")
    _app_local, rt_local = build_serve_app(
        ServeConfig(
            asr_factory=None,
            enable_mcp=False,
            llm_presets=["notes", "qa", "secretary"],
            tts_factory=TTS_FACTORIES["openai"],
        )
    )
    assert rt_local.list_plugins()["processors"] == ["tts", "notes", "qa", "secretary"]
    local_tts = rt_local._processors[0]
    assert isinstance(local_tts, TTSProcessor)
    assert isinstance(local_tts.backend, OpenAICompatTTSBackend)
    assert local_tts.backend.base_url == "http://127.0.0.1:8880/v1"

    # Explicit hosted SIDEAR_TTS_BASE_URL=https://api.openai.com/v1 still requires a key
    monkeypatch.setenv("SIDEAR_TTS_BASE_URL", "https://api.openai.com/v1")
    with pytest.raises(ValueError, match="SIDEAR_TTS_API_KEY"):
        build_serve_app(
            ServeConfig(
                asr_factory=None,
                enable_mcp=False,
                llm_presets=["secretary"],
                tts_factory=TTS_FACTORIES["openai"],
            )
        )
    with pytest.raises(ValueError, match="SIDEAR_TTS_API_KEY"):
        build_serve_app(
            ServeConfig(asr_factory=None, enable_mcp=False, tts_factory=TTS_FACTORIES["openai"])
        )

    # Explicit --tts mock works with LLM key (no TTS key needed)
    _clear_api_env(monkeypatch)
    monkeypatch.setenv("SIDEAR_LLM_API_KEY", "sk-llm-dummy")
    _app_mock, rt_mock = build_serve_app(
        ServeConfig(
            asr_factory=None,
            enable_mcp=False,
            llm_presets=["notes,secretary"],
            tts_factory=TTS_FACTORIES["mock"],
        )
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

    for env_var in ("OPENAI_API_KEY", "SIDEAR_TTS_API_KEY"):
        _clear_api_env(monkeypatch)
        monkeypatch.setenv("DEEPSEEK_API_KEY", "sk-ds-dummy")
        monkeypatch.setenv(env_var, "sk-test-dummy")
        with pytest.raises(ValueError, match="--tts openai or --tts mock"):
            build_serve_app(ServeConfig(asr_factory=None, llm_presets=["secretary"]))
        _, rt = build_serve_app(
            ServeConfig(
                asr_factory=None,
                enable_mcp=False,
                llm_presets=["secretary"],
                tts_factory=TTS_FACTORIES["openai"],
            )
        )
        assert rt.list_plugins()["processors"] == ["tts", "secretary"]
        tts, secretary = rt.processors
        assert isinstance(tts.backend, OpenAICompatTTSBackend)
        assert secretary.tts_backend is tts.backend


def test_tts_wiring_for_standalone_and_qa(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_api_env(monkeypatch)

    # Standalone --tts mock attaches TTSProcessor only (zero keys)
    _app1, rt1 = build_serve_app(
        ServeConfig(asr_factory=None, enable_mcp=False, tts_factory=TTS_FACTORIES["mock"])
    )
    assert rt1.list_plugins()["processors"] == ["tts"]
    assert isinstance(rt1._processors[0], TTSProcessor)
    assert isinstance(rt1._processors[0].backend, MockTTSBackend)

    # Standalone --tts openai with keyless local SIDEAR_TTS_BASE_URL
    monkeypatch.setenv("SIDEAR_TTS_BASE_URL", "http://localhost:8880/v1")
    _app2, rt2 = build_serve_app(
        ServeConfig(asr_factory=None, enable_mcp=False, tts_factory=TTS_FACTORIES["openai"])
    )
    assert rt2.list_plugins()["processors"] == ["tts"]
    assert isinstance(rt2._processors[0], TTSProcessor)
    assert isinstance(rt2._processors[0].backend, OpenAICompatTTSBackend)

    # --llm qa without --tts leaves tts_backend=None
    monkeypatch.setenv("SIDEAR_LLM_API_KEY", "sk-llm-dummy")
    _app3, rt3 = build_serve_app(
        ServeConfig(asr_factory=None, enable_mcp=False, llm_presets=["qa"])
    )
    assert rt3.list_plugins()["processors"] == ["qa"]
    qa_no_tts = rt3._processors[0]
    assert isinstance(qa_no_tts, LLMProcessor)
    assert qa_no_tts.tts_backend is None

    # --llm qa with --tts mock shares MockTTSBackend with TTSProcessor
    _app4, rt4 = build_serve_app(
        ServeConfig(
            asr_factory=None,
            enable_mcp=False,
            llm_presets=["qa"],
            tts_factory=TTS_FACTORIES["mock"],
        )
    )
    assert rt4.list_plugins()["processors"] == ["tts", "qa"]
    tts_p, qa_p = rt4._processors
    assert isinstance(tts_p, TTSProcessor)
    assert isinstance(qa_p, LLMProcessor)
    assert qa_p.tts_backend is tts_p.backend


def test_agent_cli_wiring_prompts_and_fail_fast(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Wildcard hosts map to 127.0.0.1; IPv6 literal gets bracketed
    assert _mcp_connect_host("0.0.0.0") == "127.0.0.1"
    assert _mcp_connect_host("::") == "127.0.0.1"
    assert _mcp_connect_host("[::]") == "127.0.0.1"
    assert _mcp_connect_host("") == "127.0.0.1"
    assert _mcp_connect_host("127.0.0.1") == "127.0.0.1"
    assert _mcp_connect_host("localhost") == "localhost"
    assert _mcp_connect_host("::1") == "[::1]"

    # --agent-prompt without --agent fails fast
    with pytest.raises(ValueError, match="--agent-prompt requires --agent"):
        build_serve_app(ServeConfig(asr_factory=None, enable_mcp=False, agent_prompt="Be concise."))

    # --agent with --port 0 fails fast
    with pytest.raises(ValueError, match="non-zero --port"):
        build_serve_app(
            ServeConfig(asr_factory=None, port=0, agent_factory=AGENT_FACTORIES["codex"])
        )

    # --agent with --no-mcp fails fast
    with pytest.raises(ValueError, match="/mcp"):
        build_serve_app(
            ServeConfig(asr_factory=None, enable_mcp=False, agent_factory=AGENT_FACTORIES["codex"])
        )

    # Selecting the Codex factory always checks for its binary.
    monkeypatch.setattr(shutil, "which", lambda _name: None)
    with pytest.raises(FileNotFoundError, match="codex"):
        build_serve_app(
            ServeConfig(asr_factory=None, port=9001, agent_factory=AGENT_FACTORIES["codex"])
        )

    injected_driver = CodexAppServerDriver()
    _app_inj, rt_inj = build_serve_app(
        ServeConfig(asr_factory=None, port=9001, agent_factory=lambda: injected_driver)
    )
    assert isinstance(rt_inj._processors[0], AgentProcessor)
    assert rt_inj._processors[0].driver is injected_driver

    # Simulate codex installed on PATH for remaining wiring checks
    monkeypatch.setattr(shutil, "which", lambda name: f"/usr/bin/{name}")

    # Codex default prompt + wildcard 0.0.0.0 -> 127.0.0.1
    _app_codex, rt_codex = build_serve_app(
        ServeConfig(
            asr_factory=None,
            host="0.0.0.0",
            port=9001,
            agent_factory=AGENT_FACTORIES["codex"],
        )
    )
    assert rt_codex.list_plugins()["processors"] == ["agent"]
    codex_proc = rt_codex._processors[0]
    assert isinstance(codex_proc, AgentProcessor)
    assert isinstance(codex_proc.driver, CodexAppServerDriver)
    assert codex_proc.lazy_start is True
    assert codex_proc.mcp_url == "http://127.0.0.1:9001/mcp"
    assert codex_proc.system_prompt == DEFAULT_AGENT_SYSTEM_PROMPT

    # Literal prompt >300 chars AND prose containing slashes still work as literal prompts
    long_prompt = "Watch HTTP/2 and Go/K8s architecture tradeoffs. " * 10
    _app_long, rt_long = build_serve_app(
        ServeConfig(
            asr_factory=None,
            host="::",
            port=9002,
            agent_factory=AGENT_FACTORIES["codex"],
            agent_prompt=long_prompt,
        )
    )
    long_proc = rt_long._processors[0]
    assert isinstance(long_proc, AgentProcessor)
    assert long_proc.mcp_url == "http://127.0.0.1:9002/mcp"
    assert long_proc.system_prompt == long_prompt

    # Only an explicit @ prompt may open a file.
    prompt_file = tmp_path / "interviewer.txt"
    expected_prompt = "你是只读面试副驾驶。\nFocus on distributed consensus."
    prompt_file.write_text(expected_prompt, encoding="utf-8")
    for spec, expected in (
        (str(prompt_file), str(prompt_file)),
        (f"@{prompt_file}", expected_prompt),
    ):
        _app_file, rt_file = build_serve_app(
            ServeConfig(
                asr_factory=None,
                host="localhost",
                port=8888,
                agent_factory=AGENT_FACTORIES["codex"],
                agent_prompt=spec,
            )
        )
        file_proc = rt_file._processors[0]
        assert isinstance(file_proc, AgentProcessor)
        assert file_proc.mcp_url == "http://localhost:8888/mcp"
        assert file_proc.system_prompt == expected

    with pytest.raises(FileNotFoundError, match="Agent prompt file not found"):
        build_serve_app(
            ServeConfig(
                asr_factory=None,
                port=8888,
                agent_factory=AGENT_FACTORIES["codex"],
                agent_prompt=f"@{tmp_path / 'absent.txt'}",
            )
        )


def test_serve_config_and_plugin_hooks(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # File-path plugin (`path/to/file.py:setup`)
    file_plugin = tmp_path / "custom_hook.py"
    file_plugin.write_text(
        "from sidear.core import Event, Processor, SessionContext, SidearRuntime\n"
        "class FileHookProc(Processor):\n"
        "    id = 'file-hook'\n"
        "    subscribes = ()\n"
        "    async def on_event(self, ctx: SessionContext, event: Event) -> None:\n"
        "        pass\n"
        "def setup(runtime: SidearRuntime, ctx: SessionContext) -> None:\n"
        "    ctx.context_docs['from_file'] = 'loaded'\n"
        "    runtime.add_processor(FileHookProc())\n",
        encoding="utf-8",
    )

    # Importable module plugin (`pkg.mod:setup`)
    pkg_dir = tmp_path / "my_sidear_plugins"
    pkg_dir.mkdir()
    (pkg_dir / "__init__.py").write_text("", encoding="utf-8")
    (pkg_dir / "translator.py").write_text(
        "from sidear.core import Event, Processor, SessionContext, SidearRuntime\n"
        "class ModHookProc(Processor):\n"
        "    id = 'mod-hook'\n"
        "    subscribes = ()\n"
        "    async def on_event(self, ctx: SessionContext, event: Event) -> None:\n"
        "        pass\n"
        "def setup(runtime: SidearRuntime, ctx: SessionContext) -> None:\n"
        "    ctx.context_docs['from_mod'] = 'loaded'\n"
        "    runtime.add_processor(ModHookProc())\n"
        "async def bad_async(runtime: SidearRuntime, ctx: SessionContext) -> None:\n"
        "    pass\n"
        "NOT_CALLABLE = 123\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))

    cfg = ServeConfig(
        session_id="plug-sess",
        asr_factory=None,
        enable_mcp=False,
        plugins=(f"{file_plugin}:setup", "my_sidear_plugins.translator:setup"),
    )
    _app, runtime = build_serve_app(cfg)
    assert runtime.list_plugins()["processors"] == ["file-hook", "mod-hook"]
    assert runtime.ctx.context_docs == {"from_file": "loaded", "from_mod": "loaded"}

    # Fail-fast validation on bad plugin specs
    with pytest.raises(ValueError, match="Invalid --plugin spec"):
        build_serve_app(ServeConfig(asr_factory=None, enable_mcp=False, plugins=["missing_colon"]))
    with pytest.raises(FileNotFoundError, match="Plugin file not found"):
        build_serve_app(
            ServeConfig(asr_factory=None, enable_mcp=False, plugins=[f"{tmp_path / 'nope.py'}:fn"])
        )
    with pytest.raises(ValueError, match="Failed to import plugin module"):
        build_serve_app(
            ServeConfig(
                asr_factory=None, enable_mcp=False, plugins=["no_such_sidear_mod_xyz:setup"]
            )
        )
    with pytest.raises(ValueError, match="not found"):
        build_serve_app(
            ServeConfig(
                asr_factory=None, enable_mcp=False, plugins=["my_sidear_plugins.translator:missing"]
            )
        )
    with pytest.raises(ValueError, match="not callable"):
        build_serve_app(
            ServeConfig(
                asr_factory=None,
                enable_mcp=False,
                plugins=["my_sidear_plugins.translator:NOT_CALLABLE"],
            )
        )
    with pytest.raises(ValueError, match="must be synchronous"):
        build_serve_app(
            ServeConfig(
                asr_factory=None,
                enable_mcp=False,
                plugins=["my_sidear_plugins.translator:bad_async"],
            )
        )


def test_load_dotenv_inline_comments(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    keys = (
        "SIDEAR_DOT_PLAIN",
        "SIDEAR_DOT_TAB",
        "SIDEAR_DOT_DQUOTE",
        "SIDEAR_DOT_SQUOTE",
        "SIDEAR_DOT_ESCAPED",
        "SIDEAR_DOT_HASH_IN_VAL",
        "SIDEAR_DOT_EMPTY_COMMENT",
    )
    for k in keys:
        monkeypatch.delenv(k, raising=False)

    env_file = tmp_path / ".env"
    env_file.write_text(
        "SIDEAR_DOT_PLAIN=hello # trailing comment\n"
        "SIDEAR_DOT_TAB=world\t# tab comment\n"
        'SIDEAR_DOT_DQUOTE="keep # hash" # strip me\n'
        "SIDEAR_DOT_SQUOTE='also # keep' # strip me\n"
        'SIDEAR_DOT_ESCAPED="say \\"#\\" hi" # comment\n'
        "SIDEAR_DOT_HASH_IN_VAL=abc#123\n"
        "SIDEAR_DOT_EMPTY_COMMENT=# just a comment\n",
        encoding="utf-8",
    )
    loaded = load_dotenv(env_file)
    assert loaded == len(keys)
    assert os.environ["SIDEAR_DOT_PLAIN"] == "hello"
    assert os.environ["SIDEAR_DOT_TAB"] == "world"
    assert os.environ["SIDEAR_DOT_DQUOTE"] == "keep # hash"
    assert os.environ["SIDEAR_DOT_SQUOTE"] == "also # keep"
    assert os.environ["SIDEAR_DOT_ESCAPED"] == 'say "#" hi'
    assert os.environ["SIDEAR_DOT_HASH_IN_VAL"] == "abc#123"
    assert os.environ["SIDEAR_DOT_EMPTY_COMMENT"] == ""


async def test_serve_app_agent_lazy_start_and_mcp_lifespan_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(shutil, "which", lambda name: f"/usr/bin/{name}")
    app, runtime = build_serve_app(
        ServeConfig(
            session_id="agent-life",
            asr_factory=None,
            agent_factory=AGENT_FACTORIES["codex"],
            enable_mcp=True,
            enable_cli_sink=False,
        )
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

    monkeypatch.setattr(runtime, "start", _checked_start)
    monkeypatch.setattr(runtime, "stop", _checked_stop)

    async with app.router.lifespan_context(app):
        assert mcp_active_at_runtime_start is True
        assert agent_proc._started is True
        assert agent_proc._driver_started is False
        assert spawn_calls == 0

    assert mcp_active_at_runtime_stop is True
    assert mcp_mgr._task_group is None
    assert runtime._closed is True
    assert spawn_calls == 0


async def test_e2e_l2_serve_archive_tts_and_export(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _clear_api_env(monkeypatch)
    monkeypatch.setenv("SIDEAR_LLM_API_KEY", "sk-llm-dummy")
    archive_dir = tmp_path / "archive"
    app, runtime = build_serve_app(
        ServeConfig(
            session_id="l2-demo",
            asr_factory=None,
            archive_dir=archive_dir,
            llm_presets=["notes", "qa"],
            tts_factory=TTS_FACTORIES["mock"],
            enable_mcp=False,
            enable_cli_sink=False,
        )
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
    _clear_api_env(monkeypatch)
    monkeypatch.setenv("SIDEAR_LLM_API_KEY", "sk-llm-dummy")
    monkeypatch.setattr(shutil, "which", lambda name: f"/usr/bin/{name}")

    plugin_file = tmp_path / "cli_plug.py"
    plugin_file.write_text(
        "from sidear.core import SessionContext, SidearRuntime\n"
        "def setup(runtime: SidearRuntime, ctx: SessionContext) -> None:\n"
        "    ctx.context_docs['plugin_flag'] = 'active'\n",
        encoding="utf-8",
    )

    captured: dict[str, Any] = {}

    async def _fake_serve(self: SidearUvicornServer, sockets: Any = None) -> None:
        captured["app"] = self._sidear_app
        captured["host"] = self.config.host
        captured["port"] = self.config.port

    monkeypatch.setattr(SidearUvicornServer, "serve", _fake_serve)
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
            "--plugin",
            f"{plugin_file}:setup",
        ],
        load_env=False,
    )
    assert rc == 0
    err = capsys.readouterr().err
    assert "llm=notes,qa,secretary" in err
    assert "tts=mock" in err
    assert "agent=codex" in err
    assert "plugins=1" in err

    runtime = captured["app"].state.runtime
    assert runtime.list_plugins() == {
        "sources": [],
        "processors": ["tts", "notes", "qa", "secretary", "agent"],
        "sinks": ["jsonl-archive"],
    }
    assert runtime.ctx.context_docs["plugin_flag"] == "active"
    agent_proc = runtime._processors[-1]
    assert isinstance(agent_proc, AgentProcessor)
    assert isinstance(agent_proc.driver, CodexAppServerDriver)
    assert agent_proc.mcp_url == "http://127.0.0.1:9123/mcp"
    assert agent_proc.system_prompt == "Focus on latency risks."
