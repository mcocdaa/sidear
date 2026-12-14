"""CLI entry point for Sidear (`serve`, `replay`, `mcp`, `read`, `wait`, `card`, `speaker`)."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import importlib
import importlib.util
import inspect
import json
import logging
import os
import re
import shutil
import sys
from collections.abc import AsyncGenerator, Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import urlparse

from sidear import __version__
from sidear.client import (
    SidearClient,
    default_server_url,
    default_session_id,
    format_inputs,
    format_speakers,
    format_state,
    format_transcript,
)

if TYPE_CHECKING:
    import uvicorn
    from fastapi import FastAPI

    from sidear.core import SessionContext, SessionManager, SidearRuntime, Source
    from sidear.processors import AgentDriver, TTSBackend
    from sidear.sources import FileReplaySource

    class _SidearUvicornServer(uvicorn.Server):
        def __init__(self, config: uvicorn.Config, app: FastAPI) -> None: ...
        def handle_exit(self, sig: int, frame: Any) -> None: ...
        async def shutdown(self, sockets: list[Any] | None = None) -> None: ...


logger = logging.getLogger(__name__)
_LLM_PRESETS: tuple[str, ...] = ("notes", "qa", "secretary")
_HOSTED_LLM_DOMAINS: tuple[str, ...] = ("api.deepseek.com", "api.openai.com")
_HOSTED_TTS_DOMAINS: tuple[str, ...] = ("api.openai.com",)
_PROMPT_FILE_SUFFIXES: tuple[str, ...] = (".md", ".txt", ".prompt")
_PLUGIN_COUNTER = 0


@dataclass(slots=True)
class ServeConfig:
    """Consolidated runtime & server configuration for `sidear serve` / `replay` / `mcp`."""

    session_id: str = "default"
    asr_mode: str | None = "auto"
    record_dir: Path | None = None
    archive_dir: Path | None = None
    flat_record_dir: bool = False
    enable_mcp: bool = True
    enable_cli_sink: bool = False
    emit_deltas: bool = True
    host: str = "127.0.0.1"
    port: int = 8765
    context_docs: Sequence[str] = ()
    sources: Sequence[Source] = ()
    on_sources_done: Callable[[], None] | None = None
    llm_presets: Sequence[str] = ()
    tts_mode: str = "none"
    agent_backend: str | None = None
    agent_prompt: str | Path | None = None
    agent_driver: AgentDriver | None = None
    plugins: Sequence[str] = ()
    glossary: Path | None = None
    diagnostics_dir: Path | None = None
    access_token_file: Path | None = None


def _parse_dotenv_value(raw_val: str) -> str:
    """Parse a dotenv value, stripping unquoted inline `#` comments while keeping quoted `#`."""
    val = raw_val.strip()
    if not val:
        return ""
    if val[0] in ("'", '"'):
        quote = val[0]
        chars: list[str] = []
        i = 1
        while i < len(val):
            ch = val[i]
            if quote == '"' and ch == "\\" and i + 1 < len(val):
                nxt = val[i + 1]
                if nxt in ('"', "\\"):
                    chars.append(nxt)
                    i += 2
                    continue
            if ch == quote:
                rest = val[i + 1 :].strip()
                if not rest or rest.startswith("#"):
                    return "".join(chars)
            chars.append(ch)
            i += 1
        return val
    for idx, ch in enumerate(val):
        if ch == "#" and (idx == 0 or val[idx - 1].isspace()):
            return val[:idx].rstrip()
    return val


def load_dotenv(path: Path | None = None) -> int:
    """Safely load unset variables from a local `.env` file without logging values."""
    candidates = (
        [Path(path)]
        if path is not None
        else [Path.cwd() / ".env", Path(__file__).resolve().parents[2] / ".env"]
    )
    env_file = next((p for p in candidates if p.is_file()), None)
    if env_file is None:
        return 0
    loaded = 0
    for raw in env_file.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        raw_key, raw_val = line.removeprefix("export ").split("=", 1)
        key = raw_key.strip()
        val = _parse_dotenv_value(raw_val)
        if key and key not in os.environ:
            os.environ[key] = val
            loaded += 1
    return loaded


def _has_xfyun_credentials() -> bool:
    return all(
        bool(os.environ.get(name, "").strip())
        for name in ("XFYUN_APP_ID", "XFYUN_API_KEY", "XFYUN_API_SECRET")
    )


def _resolve_asr_mode(mode: str | None) -> str:
    if mode is None or mode == "auto":
        if _has_xfyun_credentials():
            return "xfyun"
        return "deepseek" if os.environ.get("DEEPSEEK_API_KEY", "").strip() else "mock"
    return mode


def _make_replay(
    wav_path: Path, *, track: str = "file", chunk_ms: int = 500, fast: bool = False
) -> FileReplaySource:
    from sidear.sources import FileReplaySource

    if not wav_path.is_file():
        raise FileNotFoundError(f"WAV file not found: {wav_path}")
    return FileReplaySource(wav_path, track=track, chunk_ms=chunk_ms, realtime=not fast)


def _parse_llm_presets(raw_values: Sequence[str] | None) -> tuple[str, ...]:
    """Normalize repeatable and/or comma-separated `--llm` presets, preserving order."""
    if not raw_values:
        return ()
    presets: list[str] = []
    seen: set[str] = set()
    allowed = ", ".join(_LLM_PRESETS)
    for item in raw_values:
        parts = [part.strip().lower() for part in item.split(",")]
        if not parts or any(not part for part in parts):
            raise ValueError(
                f"Invalid --llm preset specification: {item!r}. Choose from: {allowed}."
            )
        for preset in parts:
            if preset not in _LLM_PRESETS:
                raise ValueError(f"Unknown --llm preset: {preset!r}. Choose from: {allowed}.")
            if preset not in seen:
                seen.add(preset)
                presets.append(preset)
    return tuple(presets)


def _llm_arg_type(value: str) -> str:
    try:
        _parse_llm_presets((value,))
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc
    return value


def _is_hosted_url(url: str, hosted_domains: tuple[str, ...]) -> bool:
    parsed = urlparse(url if "://" in url else f"https://{url}")
    host = (parsed.hostname or "").strip().lower()
    return any(host == domain or host.endswith(f".{domain}") for domain in hosted_domains)


def _has_env(*names: str) -> bool:
    return any(bool(os.environ.get(name, "").strip()) for name in names)


def _resolve_tts_backend(tts_mode: str, presets: Sequence[str]) -> TTSBackend | None:
    from sidear.processors.tts import (
        DEFAULT_TTS_BASE_URL,
        MockTTSBackend,
        OpenAICompatTTSBackend,
    )

    if tts_mode == "mock":
        return MockTTSBackend()
    if tts_mode == "openai":
        tts_base = (
            os.environ.get("SIDEAR_TTS_BASE_URL", "").strip()
            or os.environ.get("OPENAI_BASE_URL", "").strip()
            or DEFAULT_TTS_BASE_URL
        )
        if _is_hosted_url(tts_base, _HOSTED_TTS_DOMAINS) and not _has_env(
            "SIDEAR_TTS_API_KEY", "OPENAI_API_KEY"
        ):
            raise ValueError(
                "--tts openai requires SIDEAR_TTS_API_KEY or OPENAI_API_KEY when targeting "
                f"{tts_base} (set a custom SIDEAR_TTS_BASE_URL for keyless local TTS, "
                "or use --tts mock)."
            )
        return OpenAICompatTTSBackend()
    if tts_mode == "none":
        if "secretary" not in presets:
            return None
        tts_base_env = os.environ.get("SIDEAR_TTS_BASE_URL", "").strip()
        has_custom_tts_url = bool(tts_base_env) and not _is_hosted_url(
            tts_base_env, _HOSTED_TTS_DOMAINS
        )
        if _has_env("SIDEAR_TTS_API_KEY", "OPENAI_API_KEY") or has_custom_tts_url:
            return OpenAICompatTTSBackend()
        raise ValueError(
            "The 'secretary' --llm preset requires a TTS backend. "
            "Set SIDEAR_TTS_API_KEY, OPENAI_API_KEY, or a custom SIDEAR_TTS_BASE_URL, "
            "or pass --tts mock (or --tts openai)."
        )
    raise ValueError(f"Unsupported --tts mode: {tts_mode!r}. Choose 'none', 'openai', or 'mock'.")


def _validate_llm_credentials(presets: Sequence[str]) -> None:
    if not presets:
        return
    from sidear.processors.llm import DEFAULT_LLM_BASE_URL

    llm_base = (
        os.environ.get("SIDEAR_LLM_BASE_URL", "").strip()
        or os.environ.get("DEEPSEEK_BASE_URL", "").strip()
        or DEFAULT_LLM_BASE_URL
    )
    if _is_hosted_url(llm_base, _HOSTED_LLM_DOMAINS) and not _has_env(
        "SIDEAR_LLM_API_KEY", "DEEPSEEK_API_KEY"
    ):
        joined = ",".join(presets)
        raise ValueError(
            f"--llm {joined} requires SIDEAR_LLM_API_KEY or DEEPSEEK_API_KEY when targeting "
            f"{llm_base} (or set a custom SIDEAR_LLM_BASE_URL for a keyless local endpoint)."
        )


def _mcp_connect_host(bind_host: str) -> str:
    """Map wildcard server bind hosts to local loopback for in-host MCP clients."""
    cleaned = bind_host.strip()
    if cleaned in ("", "0.0.0.0", "::", "[::]"):
        return "127.0.0.1"
    if ":" in cleaned and not (cleaned.startswith("[") and cleaned.endswith("]")):
        return f"[{cleaned}]"
    return cleaned


def _looks_like_path(value: str) -> bool:
    s = value.strip()
    if not s or "\n" in s or "\r" in s:
        return False
    if s.startswith(("./", "../", "~/", "/", ".\\", "..\\", "~\\", "\\")):
        return True
    if len(s) >= 3 and s[1] == ":" and s[2] in ("/", "\\"):
        return True
    if s.lower().endswith(_PROMPT_FILE_SUFFIXES):
        return True
    return ("/" in s or "\\" in s) and not any(ch.isspace() for ch in s)


def _resolve_agent_prompt(prompt_arg: str | Path | None) -> str:
    from sidear.processors.agent import DEFAULT_AGENT_SYSTEM_PROMPT

    if prompt_arg is None:
        return DEFAULT_AGENT_SYSTEM_PROMPT
    if isinstance(prompt_arg, Path):
        p = prompt_arg.expanduser()
        if not p.is_file():
            raise FileNotFoundError(f"Agent prompt file not found: {p}")
        return p.read_text(encoding="utf-8")
    if not prompt_arg.strip():
        return DEFAULT_AGENT_SYSTEM_PROMPT
    if prompt_arg.startswith("@"):
        raw_path = prompt_arg[1:].strip()
        if not raw_path:
            raise ValueError("Invalid --agent-prompt '@': missing file path.")
        p = Path(raw_path).expanduser()
        if not p.is_file():
            raise FileNotFoundError(f"Agent prompt file not found: {p}")
        return p.read_text(encoding="utf-8")
    try:
        candidate = Path(prompt_arg).expanduser()
        if candidate.is_file():
            return candidate.read_text(encoding="utf-8")
    except (OSError, ValueError):
        pass
    if _looks_like_path(prompt_arg):
        raise FileNotFoundError(
            f"Agent prompt file not found: {prompt_arg!r} "
            "(prefix with @path/to/file for explicit files, or pass literal prompt text)."
        )
    return prompt_arg


def _make_agent_driver(backend: str, *, driver: AgentDriver | None = None) -> AgentDriver:
    from sidear.processors.agent import CodexAppServerDriver

    if backend != "codex":
        raise ValueError(f"Unsupported --agent backend: {backend!r}. Choose 'codex'.")
    if driver is not None:
        return driver
    if shutil.which("codex") is None:
        raise FileNotFoundError(
            "Agent binary 'codex' was not found on PATH. Install Codex CLI or omit --agent."
        )
    return CodexAppServerDriver()


def _load_plugin_hook(spec: str) -> Callable[[SidearRuntime, SessionContext], Any]:
    global _PLUGIN_COUNTER
    raw = spec.strip()
    target, sep, attr_path = raw.rpartition(":")
    target = target.strip()
    attr_path = attr_path.strip()
    if not sep or not target or not attr_path or "/" in attr_path or "\\" in attr_path:
        raise ValueError(
            f"Invalid --plugin spec {spec!r}: expected 'path/to/file.py:setup' or 'pkg.mod:setup'."
        )

    is_file_spec = (
        target.endswith(".py") or "/" in target or "\\" in target or target.startswith((".", "~"))
    )
    if is_file_spec:
        plugin_path = Path(target).expanduser()
        if not plugin_path.is_file():
            raise FileNotFoundError(f"Plugin file not found: {plugin_path}")
        _PLUGIN_COUNTER += 1
        safe_stem = re.sub(r"[^A-Za-z0-9_]", "_", plugin_path.stem) or "plugin"
        mod_name = f"_sidear_plugin_{_PLUGIN_COUNTER}_{safe_stem}"
        mod_spec = importlib.util.spec_from_file_location(mod_name, plugin_path)
        if mod_spec is None or mod_spec.loader is None:
            raise ValueError(f"Could not load Python module from {plugin_path}")
        module = importlib.util.module_from_spec(mod_spec)
        sys.modules[mod_name] = module
        try:
            mod_spec.loader.exec_module(module)
        except Exception:
            sys.modules.pop(mod_name, None)
            raise
    else:
        try:
            module = importlib.import_module(target)
        except ImportError as exc:
            raise ValueError(f"Failed to import plugin module {target!r}: {exc}") from exc

    obj: Any = module
    for part in attr_path.split("."):
        if not part or not hasattr(obj, part):
            raise ValueError(f"Plugin attribute {attr_path!r} not found in {target!r}")
        obj = getattr(obj, part)
    if not callable(obj):
        raise ValueError(f"Plugin target {spec!r} is not callable")
    if inspect.iscoroutinefunction(obj):
        raise ValueError(f"Plugin hook {spec!r} must be synchronous: def setup(runtime, ctx)")
    return obj


def _apply_plugins(
    runtime: SidearRuntime,
    ctx: SessionContext,
    specs: Sequence[str],
) -> None:
    for spec in specs:
        hook = _load_plugin_hook(spec)
        res = hook(runtime, ctx)
        if inspect.isawaitable(res):
            if inspect.iscoroutine(res):
                res.close()
            raise ValueError(f"Plugin hook {spec!r} must be synchronous: def setup(runtime, ctx)")


def _load_context_docs(ctx: SessionContext, context_docs: Sequence[str]) -> None:
    for item in context_docs:
        name, raw_path = item.split("=", 1) if "=" in item else ("", item)
        doc_path = Path(raw_path.strip())
        key = name.strip() if "=" in item else doc_path.stem
        if not key:
            raise ValueError(f"Invalid --context specification: {item!r}")
        if not doc_path.is_file():
            raise FileNotFoundError(f"Context document not found: {doc_path}")
        ctx.context_docs[key] = doc_path.read_text(encoding="utf-8")


def _attach_asr(runtime: SidearRuntime, asr_mode: str | None, *, emit_deltas: bool) -> None:
    from sidear.processors.deepseek_asr import DeepSeekASRProcessor
    from sidear.processors.mock_asr import MockASRProcessor
    from sidear.processors.xfyun_asr import XfyunASRProcessor

    resolved = _resolve_asr_mode(asr_mode)
    if resolved == "mock":
        runtime.add_processor(MockASRProcessor(emit_deltas=emit_deltas))
    elif resolved == "xfyun":
        if not _has_xfyun_credentials():
            raise RuntimeError(
                "XFYUN_APP_ID, XFYUN_API_KEY, and XFYUN_API_SECRET are required for --asr xfyun. "
                "Set them in .env / environment or use --asr deepseek / --asr mock."
            )
        runtime.add_processor(XfyunASRProcessor(emit_deltas=emit_deltas))
    elif resolved in ("deepseek", "deepseek-diarized"):
        if not os.environ.get("DEEPSEEK_API_KEY", "").strip():
            raise RuntimeError(
                "DEEPSEEK_API_KEY is not set. Set it in .env / environment or use --asr mock."
            )
        split = None
        if resolved == "deepseek-diarized":
            from sidear.processors.speaker_turns import LocalSpeakerTurns

            model_dir = Path(
                os.environ.get("SIDEAR_SPEAKER_MODELS") or "~/.local/share/sidear/models"
            ).expanduser()
            split = LocalSpeakerTurns(
                embedding_model=str(model_dir / "embedding.onnx"),
                segmentation_model=str(model_dir / "segmentation.onnx"),
            ).split
        runtime.add_processor(DeepSeekASRProcessor(emit_deltas=emit_deltas, turn_splitter=split))
    elif resolved != "none":
        raise ValueError(f"Unsupported ASR mode: {resolved!r}")


def _wire_transcription(runtime: SidearRuntime, cfg: ServeConfig) -> None:
    """Each session has its own recognizer, speaker profiles and archive."""
    from sidear.sinks import CliSubtitleSink, JsonlArchiveSink

    _attach_asr(runtime, cfg.asr_mode, emit_deltas=cfg.emit_deltas)
    if cfg.glossary is not None:
        from sidear.processors.glossary import GlossaryProcessor

        runtime.add_processor(GlossaryProcessor(cfg.glossary))
    if cfg.enable_cli_sink:
        runtime.add_sink(CliSubtitleSink(show_deltas=cfg.emit_deltas))
    if cfg.archive_dir is not None:
        runtime.add_sink(JsonlArchiveSink(cfg.archive_dir))


def _build_runtime(
    config: ServeConfig | None = None,
    *,
    mcp_url: str | None = None,
    **kwargs: Any,
) -> tuple[SessionManager, SidearRuntime]:
    from sidear.core import SessionManager, SidearRuntime
    from sidear.processors.agent import AgentProcessor
    from sidear.processors.llm import (
        make_notes_processor,
        make_qa_processor,
        make_secretary_processor,
    )
    from sidear.processors.tts import TTSProcessor

    cfg = config if config is not None else ServeConfig(**kwargs)
    if cfg.agent_prompt is not None and cfg.agent_backend is None:
        raise ValueError("--agent-prompt requires --agent to be set.")

    presets = _parse_llm_presets(cfg.llm_presets)
    tts_backend = _resolve_tts_backend(cfg.tts_mode, presets)
    _validate_llm_credentials(presets)

    agent_processor: AgentProcessor | None = None
    if cfg.agent_backend is not None:
        resolved_mcp_url = (mcp_url or "").strip()
        if not resolved_mcp_url:
            raise ValueError("mcp_url is required when agent_backend is set.")
        agent_processor = AgentProcessor(
            _make_agent_driver(cfg.agent_backend, driver=cfg.agent_driver),
            mcp_url=resolved_mcp_url,
            system_prompt=_resolve_agent_prompt(cfg.agent_prompt),
            lazy_start=True,
        )

    sessions = SessionManager(record_dir=None if cfg.flat_record_dir else cfg.record_dir)
    ctx = sessions.create(
        cfg.session_id, record_dir=cfg.record_dir if cfg.flat_record_dir else None
    )
    _load_context_docs(ctx, cfg.context_docs)

    runtime = SidearRuntime(ctx)
    sessions.attach_runtime(ctx.session_id, runtime)
    for source in cfg.sources:
        runtime.add_source(source)

    _wire_transcription(runtime, cfg)

    # Attach TTSProcessor before LLM presets so reversed shutdown stops LLMs before closing backend.
    if tts_backend is not None:
        runtime.add_processor(TTSProcessor(tts_backend))
    for preset in presets:
        if preset == "notes":
            runtime.add_processor(make_notes_processor())
        elif preset == "qa":
            runtime.add_processor(make_qa_processor(tts_backend=tts_backend))
        elif preset == "secretary":
            assert tts_backend is not None
            runtime.add_processor(make_secretary_processor(tts_backend))
    if agent_processor is not None:
        runtime.add_processor(agent_processor)

    _apply_plugins(runtime, ctx, cfg.plugins)
    return sessions, runtime


@contextlib.asynccontextmanager
async def _managed_runtime(
    sessions: SessionManager,
    runtime: SidearRuntime,
    *,
    watch_sources: bool = False,
    on_sources_done: Callable[[], None] | None = None,
) -> AsyncGenerator[None, None]:
    """Start runtime, optionally flush replay sources in background, and cleanly tear down."""
    watcher: asyncio.Task[None] | None = None
    from sidear.quality import SessionQuality

    try:
        sessions.attach_runtime(runtime.ctx.session_id, runtime)
        if not any(isinstance(s, SessionQuality) for s in runtime.sinks):
            runtime.add_sink(SessionQuality(runtime))
        await runtime.start()
        if watch_sources:

            async def _watch() -> None:
                try:
                    await runtime.wait_sources_and_flush(drain_timeout=30.0)
                except Exception:
                    logger.exception("Replay source task failed")
                if on_sources_done is not None:
                    on_sources_done()

            watcher = asyncio.create_task(_watch(), name="sidear-replay-watch")
        yield
    finally:
        if watcher is not None and not watcher.done():
            watcher.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await watcher
        await sessions.close_all()


def build_serve_app(
    config: ServeConfig | None = None,
    *,
    session_id: str = "default",
    asr_mode: str | None = "auto",
    record_dir: Path | None = None,
    archive_dir: Path | None = None,
    enable_mcp: bool = True,
    enable_cli_sink: bool = False,
    emit_deltas: bool = True,
    host: str = "127.0.0.1",
    port: int = 8765,
    context_docs: Sequence[str] | None = None,
    sources: Sequence[Source] = (),
    on_sources_done: Callable[[], None] | None = None,
    llm_presets: Sequence[str] | None = None,
    tts_mode: str = "none",
    agent_backend: str | None = None,
    agent_prompt: str | Path | None = None,
    agent_driver: AgentDriver | None = None,
    plugins: Sequence[str] | None = None,
    glossary: Path | None = None,
    diagnostics_dir: Path | None = None,
    access_token_file: Path | None = None,
) -> tuple[FastAPI, SidearRuntime]:
    """Build a wired FastAPI + SidearRuntime (+ optional `/mcp`, L2 plugins & replay) app."""
    cfg = (
        config
        if config is not None
        else ServeConfig(
            session_id=session_id,
            asr_mode=asr_mode,
            record_dir=record_dir,
            archive_dir=archive_dir,
            enable_mcp=enable_mcp,
            enable_cli_sink=enable_cli_sink,
            emit_deltas=emit_deltas,
            host=host,
            port=port,
            context_docs=tuple(context_docs or ()),
            sources=tuple(sources),
            on_sources_done=on_sources_done,
            llm_presets=tuple(llm_presets or ()),
            tts_mode=tts_mode,
            agent_backend=agent_backend,
            agent_prompt=agent_prompt,
            agent_driver=agent_driver,
            plugins=tuple(plugins or ()),
            glossary=glossary,
            diagnostics_dir=diagnostics_dir,
            access_token_file=access_token_file,
        )
    )
    if cfg.agent_prompt is not None and cfg.agent_backend is None:
        raise ValueError("--agent-prompt requires --agent to be set.")
    if cfg.agent_backend is not None and not cfg.enable_mcp:
        raise ValueError(
            "--agent requires Streamable HTTP /mcp (cannot be combined with --no-mcp)."
        )
    if cfg.agent_backend is not None and cfg.port == 0:
        raise ValueError("--agent requires a non-zero --port so MCP URL is reachable.")
    mcp_url = f"http://{_mcp_connect_host(cfg.host)}:{cfg.port}/mcp"
    sessions, runtime = _build_runtime(cfg, mcp_url=mcp_url)
    from sidear.server import create_app

    app = create_app(
        sessions,
        configure_session=lambda child: _wire_transcription(child, cfg),
        diagnostics_dir=cfg.diagnostics_dir,
        access_token_file=cfg.access_token_file,
    )
    if cfg.enable_mcp:
        from sidear.mcp_bridge import McpBridge

        McpBridge(sessions, default_session_id=cfg.session_id).mount_on(
            app, path="/mcp", host=cfg.host
        )
    orig_lifespan = app.router.lifespan_context

    @contextlib.asynccontextmanager
    async def _lifespan(target_app: FastAPI) -> AsyncGenerator[None, None]:
        async with (
            orig_lifespan(target_app),
            _managed_runtime(
                sessions,
                runtime,
                watch_sources=bool(cfg.sources),
                on_sources_done=cfg.on_sources_done,
            ),
        ):
            cleanup = None
            if cfg.diagnostics_dir:
                from sidear.diagnostics import cleanup_loop

                cleanup = asyncio.create_task(cleanup_loop(cfg.diagnostics_dir))
            try:
                yield
            finally:
                if cleanup:
                    cleanup.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await cleanup

    app.router.lifespan_context = _lifespan
    app.state.runtime = runtime
    return app, runtime


def _get_uvicorn_server_cls() -> type[_SidearUvicornServer]:
    cached = globals().get("_SidearUvicornServer")
    if cached is not None:
        return cached
    import uvicorn as _uvicorn

    from sidear.server import signal_shutdown as _signal_shutdown

    class _Impl(_uvicorn.Server):
        """Uvicorn server subclass that wakes active Sidear SSE streams before shutdown."""

        def __init__(self, config: _uvicorn.Config, app: FastAPI) -> None:
            super().__init__(config)
            self._sidear_app = app

        def handle_exit(self, sig: int, frame: Any) -> None:
            super().handle_exit(sig, frame)
            try:
                loop = asyncio.get_running_loop()
                loop.call_soon_threadsafe(_signal_shutdown, self._sidear_app)
            except RuntimeError:
                _signal_shutdown(self._sidear_app)

        async def shutdown(self, sockets: list[Any] | None = None) -> None:
            _signal_shutdown(self._sidear_app)
            await super().shutdown(sockets=sockets)

    _Impl.__name__ = "_SidearUvicornServer"
    _Impl.__qualname__ = "_SidearUvicornServer"
    globals()["_SidearUvicornServer"] = _Impl
    return cast(type[_SidearUvicornServer], _Impl)


def __getattr__(name: str) -> Any:
    if name == "_SidearUvicornServer":
        return _get_uvicorn_server_cls()
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def _resolve_port(cli_port: int | None) -> int:
    if cli_port is not None:
        port = cli_port
    else:
        raw = os.environ.get("SIDEAR_PORT", "").strip() or "8765"
        try:
            port = int(raw)
        except ValueError as exc:
            raise ValueError(f"Invalid SIDEAR_PORT: {raw!r}") from exc
    if not (0 <= port <= 65535):
        raise ValueError(f"Port must be between 0 and 65535, got {port}")
    return port


async def _run_serve(args: argparse.Namespace) -> int:
    import uvicorn

    from sidear.server import signal_shutdown

    port = _resolve_port(args.port)
    sources: tuple[Source, ...] = ()
    if args.replay is not None:
        sources = (
            _make_replay(args.replay, track=args.track, chunk_ms=args.chunk_ms, fast=args.fast),
        )
    server: _SidearUvicornServer | None = None
    app: FastAPI | None = None

    def _on_done() -> None:
        if args.hold:
            print("Replay finished. Server staying live (Ctrl+C to stop).", file=sys.stderr)
        else:
            if app is not None:
                signal_shutdown(app)
            if server is not None:
                server.should_exit = True

    resolved_asr = _resolve_asr_mode(args.asr)
    parsed_llm = _parse_llm_presets(args.llm)
    cfg = ServeConfig(
        session_id=args.session,
        asr_mode=resolved_asr,
        record_dir=args.record,
        archive_dir=args.archive,
        enable_mcp=not args.no_mcp,
        enable_cli_sink=not args.no_cli_sink,
        emit_deltas=not args.no_deltas,
        host=args.host,
        port=port,
        context_docs=tuple(args.context),
        sources=sources,
        on_sources_done=_on_done if sources else None,
        llm_presets=parsed_llm,
        tts_mode=args.tts,
        agent_backend=args.agent,
        agent_prompt=args.agent_prompt,
        plugins=tuple(args.plugin),
        glossary=args.glossary,
        diagnostics_dir=args.diagnostics_dir,
        access_token_file=args.access_token_file,
    )
    app, _ = build_serve_app(cfg)
    details = [
        f"session={cfg.session_id}",
        f"asr={resolved_asr}",
        f"mcp={'off' if not cfg.enable_mcp else '/mcp'}",
    ]
    if parsed_llm:
        details.append(f"llm={','.join(parsed_llm)}")
    if cfg.tts_mode != "none":
        details.append(f"tts={cfg.tts_mode}")
    if cfg.agent_backend:
        details.append(f"agent={cfg.agent_backend}")
    if cfg.archive_dir:
        details.append(f"archive={cfg.archive_dir}")
    if cfg.plugins:
        details.append(f"plugins={len(cfg.plugins)}")
    if cfg.glossary is not None:
        details.append("glossary=on")
    print(
        f"Sidear v{__version__} serving http://{cfg.host}:{cfg.port} ({', '.join(details)})",
        file=sys.stderr,
    )
    config = uvicorn.Config(
        app,
        host=cfg.host,
        port=cfg.port,
        timeout_graceful_shutdown=2,
    )
    server = _get_uvicorn_server_cls()(config, app)
    await server.serve()
    return 0


async def _run_replay(args: argparse.Namespace) -> int:
    source = _make_replay(args.wav, track=args.track, chunk_ms=args.chunk_ms, fast=args.fast)
    cfg = ServeConfig(
        session_id=args.session,
        asr_mode=args.asr,
        record_dir=args.record,
        flat_record_dir=True,
        emit_deltas=not args.no_deltas,
        enable_cli_sink=True,
        context_docs=tuple(args.context),
        sources=(source,),
        glossary=args.glossary,
    )
    sessions, runtime = _build_runtime(cfg)
    try:
        await runtime.run_until_complete()
    finally:
        await sessions.close_all()
    return 0


async def _run_mcp(args: argparse.Namespace) -> int:
    sources = (_make_replay(args.replay, fast=args.fast),) if args.replay else ()
    cfg = ServeConfig(
        session_id=args.session,
        asr_mode=args.asr if sources else "none",
        emit_deltas=False,
        glossary=args.glossary,
        context_docs=tuple(args.context),
        sources=sources,
    )
    sessions, runtime = _build_runtime(cfg)
    async with _managed_runtime(sessions, runtime, watch_sources=bool(sources)):
        from sidear.mcp_bridge import McpBridge

        await McpBridge(sessions, default_session_id=args.session).run_stdio()
    return 0


def _non_negative_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"Expected integer, got {value!r}") from exc
    if parsed < 0:
        raise argparse.ArgumentTypeError(f"Value must be >= 0, got {parsed}")
    return parsed


def _make_client(args: argparse.Namespace) -> tuple[SidearClient, str]:
    server_url = args.server if args.server is not None else default_server_url()
    session_id = args.session if args.session is not None else default_session_id()
    token_file = getattr(args, "token_file", None)
    if token_file:
        token = token_file.expanduser().read_text(encoding="utf-8").strip()
        if not token or not token.isascii() or any(c.isspace() for c in token):
            raise ValueError("Expected one nonempty ASCII token in --token-file.")
        return SidearClient(server_url, token=token), session_id
    return SidearClient(server_url), session_id


async def _run_pair(args: argparse.Namespace) -> int:
    action = args.action
    target = args.target.strip() if args.target is not None else None
    if action in ("viewer", "revoke"):
        if not target or target in (".", "..") or "/" in target:
            raise ValueError(f"sidear pair {action} requires a valid ID.")
    elif target is not None:
        raise ValueError(f"sidear pair {action} takes no ID.")
    client, _ = _make_client(args)
    if action == "list":
        devices = await client.list_devices()
        if args.as_json:
            print(json.dumps({"devices": devices}, ensure_ascii=False))
        elif not devices:
            print("No paired devices.")
        else:
            for d in devices:
                print(d["device_id"], d["role"], d["session_id"] or "-", sep="\t")
    elif action == "revoke":
        assert target is not None
        await client.revoke_device(target)
        print('{"ok":true}' if args.as_json else f"Revoked {target}")
    else:
        result = await client.create_invite(target)
        print(json.dumps(result) if args.as_json else result["code"])
    return 0


async def _run_read(args: argparse.Namespace) -> int:
    client, session_id = _make_client(args)
    what: str = args.what
    if what == "sessions":
        sessions = await client.list_sessions()
        if args.as_json:
            print(json.dumps({"sessions": sessions}, ensure_ascii=False, indent=2))
        else:
            print("\n".join(sessions) if sessions else "No active sessions.")
        return 0
    if what == "transcript":
        data = await client.get_transcript(
            session_id,
            final_only=not args.include_deltas,
            limit=args.limit,
            speaker_id=args.speaker,
            since_seq=args.since_seq,
            query=args.query,
        )
        if args.as_json:
            print(json.dumps(data, ensure_ascii=False, indent=2))
        else:
            print(format_transcript(data))
        return 0
    if what == "md":
        markdown = await client.export_markdown(session_id, include_cards=not args.no_cards)
        if args.as_json:
            print(
                json.dumps(
                    {"session_id": session_id, "markdown": markdown},
                    ensure_ascii=False,
                    indent=2,
                )
            )
        else:
            print(markdown, end="" if markdown.endswith("\n") else "\n")
        return 0

    snapshot = await client.get_snapshot(session_id)
    if what == "speakers":
        speakers = snapshot.get("speakers", {})
        if args.as_json:
            print(
                json.dumps(
                    {"session_id": session_id, "speakers": speakers},
                    ensure_ascii=False,
                    indent=2,
                )
            )
        else:
            print(format_speakers(session_id, speakers))
        return 0
    if what == "state":
        states = snapshot.get("states", {})
        if args.as_json:
            print(
                json.dumps(
                    {"session_id": session_id, "states": states},
                    ensure_ascii=False,
                    indent=2,
                )
            )
        else:
            print(format_state(session_id, states))
        return 0
    inputs = snapshot.get("inputs", [])
    last_seq = int(snapshot.get("last_seq", 0))
    if args.as_json:
        print(
            json.dumps(
                {"session_id": session_id, "last_seq": last_seq, "inputs": inputs},
                ensure_ascii=False,
                indent=2,
            )
        )
    else:
        print(format_inputs(session_id, last_seq, inputs))
    return 0


async def _run_card(args: argparse.Namespace) -> int:
    title = args.title.strip()
    raw_body = sys.stdin.read() if args.body == "-" else args.body
    body = raw_body.strip()
    if not title or not body:
        raise ValueError("Card title and body must be non-empty.")
    client, session_id = _make_client(args)
    result = await client.emit_card(
        session_id,
        title=title,
        body=body,
        kind=args.kind,
        plugin=args.plugin,
        card_id=args.card_id,
        ttl_sec=args.ttl_sec,
        reply_to=args.reply_to,
    )
    if args.as_json:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    else:
        card = result.get("card") or {}
        event = result.get("event") or {}
        print(f"card_id={card.get('card_id', '')} seq={event.get('seq', 0)} title={title!r}")
    return 0


async def _run_wait(args: argparse.Namespace) -> int:
    client, session_id = _make_client(args)
    data = await client.wait_for_transcript(
        session_id,
        since_seq=args.since_seq,
        min_segments=args.min_segments,
        idle_ms=args.idle_ms,
        timeout_sec=args.timeout,
        limit=args.limit,
        speaker_id=args.speaker,
        query=args.query,
    )
    if args.as_json:
        print(json.dumps(data, ensure_ascii=False, indent=2))
    else:
        print(format_transcript(data))
    return 0


async def _run_speaker(args: argparse.Namespace) -> int:
    client, session_id = _make_client(args)
    seg_ids: list[str] = list(args.seg or ())
    has_profile_fields = any(
        val is not None for val in (args.name, args.role, args.color, args.merge_into)
    )
    if not seg_ids and not has_profile_fields:
        raise ValueError(
            "Specify at least one field (--name, --role, --color, --merge-into) or --seg <seg_id>."
        )

    reassigned: list[dict[str, Any]] = []
    for seg_id in seg_ids:
        res = await client.reassign_segment_speaker(session_id, seg_id, args.speaker_id)
        reassigned.append(res)

    updated: dict[str, Any] | None = None
    if has_profile_fields:
        updated = await client.update_speaker(
            session_id,
            args.speaker_id,
            name=args.name,
            role=args.role,
            color=args.color,
            merge_into=args.merge_into,
        )

    if args.as_json:
        if reassigned and updated is None:
            payload: dict[str, Any] = (
                reassigned[0]
                if len(reassigned) == 1
                else {"speaker_id": args.speaker_id, "reassigned": reassigned}
            )
            print(json.dumps(payload, ensure_ascii=False, indent=2))
        elif updated is not None and not reassigned:
            print(json.dumps(updated, ensure_ascii=False, indent=2))
        else:
            print(
                json.dumps(
                    {"speaker": updated, "reassigned": reassigned},
                    ensure_ascii=False,
                    indent=2,
                )
            )
        return 0

    for item in reassigned:
        seg = item.get("segment") or {}
        ev = item.get("event") or {}
        print(
            f"seg_id={seg.get('seg_id', '')} speaker_id={seg.get('speaker_id', args.speaker_id)} "
            f"seq={ev.get('seq', 0)}"
        )
    if updated is not None:
        prof = updated.get("speaker") or {}
        event = updated.get("event") or {}
        role = prof.get("role") or "-"
        print(
            f"speaker_id={prof.get('speaker_id', args.speaker_id)} "
            f"name={prof.get('name', '')!r} role={role} seq={event.get('seq', 0)}"
        )
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="sidear",
        description=(
            "Serve live captions, replay a WAV, or connect an agent to a session.\n"
            "Run sidear-io on the Windows or Linux machine with the audio devices."
        ),
        epilog=(
            "Start the server with sidear serve, then open http://127.0.0.1:8765/\n"
            "For capture commands and speaker labels, see sidear help serve.\n"
            "For any command, use sidear help COMMAND or sidear COMMAND --help."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--version", action="version", version=f"sidear {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    asr_help = (
        "xfyun streams captions with cloud speaker labels. deepseek transcribes speech "
        "segments. deepseek-diarized splits turns locally before DeepSeek transcription. "
        "mock emits test captions. Automatic selection tries xfyun, then deepseek, then mock."
    )
    speaker_setup = (
        "deepseek-diarized needs DEEPSEEK_API_KEY and two local files, segmentation.onnx\n"
        "and embedding.onnx, in ~/.local/share/sidear/models. Set SIDEAR_SPEAKER_MODELS\n"
        "to use another model directory."
    )
    p_serve = sub.add_parser(
        "serve",
        help="Serve live captions, the HTTP API, and MCP over HTTP.",
        description=(
            "Accept audio from sidear-io and serve captions in a browser.\n"
            "The default web app is http://127.0.0.1:8765/."
        ),
        epilog=(
            "Start a server with local speaker labels\n"
            "  uv run --frozen --extra speakers sidear serve --asr deepseek-diarized\n"
            f"{speaker_setup}\n\n"
            "Capture system sound and microphone in a second terminal on the audio host\n"
            "  Windows PowerShell\n"
            "    .\\sidear-io-windows-x86_64.exe --sys --mic --no-play --no-ptt\n"
            "  Linux\n"
            "    ./sidear-io-linux-x86_64 --sys --mic --no-play --no-ptt\n"
            "On a different host, pass --server URL to sidear-io."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p_serve.add_argument(
        "--host",
        default=os.environ.get("SIDEAR_HOST", "").strip() or "127.0.0.1",
        help="Listen address (default $SIDEAR_HOST or 127.0.0.1).",
    )
    p_serve.add_argument(
        "--port", type=int, default=None, help="Bind port (default: $SIDEAR_PORT or 8765)."
    )
    p_serve.add_argument(
        "--asr",
        choices=["auto", "xfyun", "deepseek", "deepseek-diarized", "mock", "none"],
        default="auto",
        help=f"{asr_help} Set none to disable transcription (default auto).",
    )
    p_serve.add_argument("--replay", type=Path, default=None, help="Optional WAV to replay.")
    p_serve.add_argument("--fast", action="store_true", help="Replay WAV without 1x pacing.")
    p_serve.add_argument(
        "--hold",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="With --replay, keep server alive after replay finishes (default: true).",
    )
    p_serve.add_argument("--no-mcp", action="store_true", help="Disable Streamable HTTP /mcp.")
    p_serve.add_argument(
        "--diagnostics-dir",
        type=Path,
        metavar="DIR",
        help="Allow opt-in mic/sys incident clips in new sessions. Off for the initial session.",
    )
    p_serve.add_argument(
        "--access-token-file",
        type=Path,
        metavar="FILE",
        help="Require a bearer token for API, WebSocket and MCP access and enable pairing.",
    )
    p_serve.add_argument("--no-cli-sink", action="store_true", help="Disable terminal CC output.")
    p_serve.add_argument(
        "--archive",
        type=Path,
        default=None,
        metavar="DIR",
        help="Opt-in directory for lossless JSONL event archiving.",
    )
    p_serve.add_argument(
        "--llm",
        action="append",
        type=_llm_arg_type,
        default=[],
        metavar="PRESET",
        help=(
            "Opt-in fast-track LLM preset(s): notes, qa, secretary (repeatable or comma-separated)."
        ),
    )
    p_serve.add_argument(
        "--tts",
        choices=["none", "openai", "mock"],
        default="none",
        help="Opt-in streaming TTS backend + TTSProcessor (default: none).",
    )
    p_serve.add_argument(
        "--agent",
        choices=["codex"],
        default=None,
        help="Opt-in read-only sandboxed slow-track AgentProcessor (codex).",
    )
    p_serve.add_argument(
        "--agent-prompt",
        default=None,
        metavar="TEXT_OR_FILE",
        help="Custom system prompt literal string or @path/to/file UTF-8 path for --agent.",
    )
    p_serve.add_argument(
        "--plugin",
        action="append",
        default=[],
        metavar="SPEC",
        help=(
            "Repeatable Python plugin hook (`path/to/file.py:setup` or `pkg.mod:setup`) "
            "invoked as `setup(runtime, ctx)` during runtime assembly."
        ),
    )

    p_replay = sub.add_parser(
        "replay",
        help="Replay a WAV and print captions in this terminal.",
        description="Replay a local WAV and print its captions at 1x speed by default.",
        epilog=(
            "Replay a WAV with local speaker labels\n"
            "  uv run --frozen --extra speakers sidear replay sample.wav --asr deepseek-diarized\n"
            f"{speaker_setup}\n"
            "For browser captions, use sidear serve --replay sample.wav."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p_replay.add_argument("wav", type=Path, help="Path to local WAV file.")
    p_replay.add_argument(
        "--asr", choices=["xfyun", "deepseek", "deepseek-diarized", "mock"], help=asr_help
    )
    pacing = p_replay.add_mutually_exclusive_group()
    pacing.add_argument("--fast", action="store_true", help="Replay without 1x pacing.")
    pacing.add_argument("--realtime", action="store_true", help="1x real-time pacing (default).")

    p_mcp = sub.add_parser(
        "mcp",
        help="Run an MCP server over stdio for a local agent.",
        description=(
            "Launch this command from an MCP client for a dedicated session over stdio.\n"
            "To use a running sidear serve session instead, connect to its /mcp endpoint."
        ),
        epilog=(
            "Give a stdio client a WAV replay with local speaker labels\n"
            "  uv run --frozen --extra speakers sidear mcp --replay sample.wav "
            "--asr deepseek-diarized\n"
            f"{speaker_setup}"
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p_mcp.add_argument("--replay", type=Path, default=None, help="Optional WAV to replay in bg.")
    p_mcp.add_argument(
        "--asr",
        choices=["xfyun", "deepseek", "deepseek-diarized", "mock"],
        help=f"Applies with --replay. {asr_help}",
    )
    p_mcp.add_argument("--fast", action="store_true", help="Replay WAV without 1x pacing.")

    p_read = sub.add_parser(
        "read",
        help="Read live transcript, Markdown, speakers, state, inputs, or sessions from a server.",
    )
    p_read.add_argument(
        "--what",
        choices=["transcript", "md", "speakers", "state", "inputs", "sessions"],
        default="transcript",
        help="Resource to read (default: transcript).",
    )
    p_read.add_argument(
        "--since-seq",
        type=_non_negative_int,
        default=None,
        help="Only return transcript segments with seq > N (use last_seq from previous read).",
    )
    p_read.add_argument(
        "--limit",
        type=_non_negative_int,
        default=50,
        help="Max transcript segments to return (default: 50, max: 500).",
    )
    p_read.add_argument("--speaker", default=None, help="Filter transcript by speaker_id.")
    p_read.add_argument("--query", default=None, help="Substring filter for transcript text.")
    p_read.add_argument(
        "--include-deltas",
        action="store_true",
        help="Include non-final live captions (default: finalized segments only).",
    )
    p_read.add_argument(
        "--no-cards",
        action="store_true",
        help="With --what md, omit Companion Cards section.",
    )

    p_wait = sub.add_parser(
        "wait",
        help="Block on live SSE until new finalized segments arrive and pause (or timeout).",
    )
    p_wait.add_argument(
        "--since-seq",
        type=_non_negative_int,
        default=None,
        help="Wait for finalized segments with seq > N (default: current last_seq).",
    )
    p_wait.add_argument(
        "--min-segments",
        type=int,
        default=1,
        help="Minimum new finalized segments before idle debounce starts (default: 1).",
    )
    p_wait.add_argument(
        "--idle-ms",
        type=_non_negative_int,
        default=2000,
        help="Wait this many ms of silence after min-segments before returning (default: 2000).",
    )
    p_wait.add_argument(
        "--timeout",
        type=float,
        default=120.0,
        help="Max seconds to wait before returning (default: 120).",
    )
    p_wait.add_argument(
        "--limit",
        type=_non_negative_int,
        default=500,
        help="Max transcript segments to return (default: 500).",
    )
    p_wait.add_argument("--speaker", default=None, help="Filter by speaker_id.")
    p_wait.add_argument("--query", default=None, help="Substring filter for transcript text.")

    p_card = sub.add_parser(
        "card",
        help="Emit or upsert a companion card on a running Sidear server.",
    )
    p_card.add_argument("title", help="Card title.")
    p_card.add_argument("body", help="Card body text, or '-' to read from stdin.")
    p_card.add_argument("--kind", default="insight", help="Card kind (default: insight).")
    p_card.add_argument("--id", dest="card_id", default=None, help="Optional card_id for upsert.")
    p_card.add_argument("--plugin", default="cli", help="Plugin label (default: cli).")
    p_card.add_argument("--ttl", dest="ttl_sec", type=float, default=None, help="Optional TTL sec.")
    p_card.add_argument("--reply-to", default=None, help="Optional user.input input_id.")

    p_speaker = sub.add_parser(
        "speaker",
        help="Rename, assign role/color, or merge/unmerge a speaker on a running server.",
    )
    p_speaker.add_argument("speaker_id", help="Speaker ID (e.g. sys:spk_1, mic:spk_1).")
    p_speaker.add_argument("--name", default=None, help="Display name.")
    p_speaker.add_argument("--role", default=None, help="Role label (pass '' to clear).")
    p_speaker.add_argument("--color", default=None, help="Hex color override.")
    p_speaker.add_argument(
        "--merge-into", default=None, help="Target speaker_id to merge into (pass '' to unmerge)."
    )
    p_speaker.add_argument(
        "--seg",
        action="append",
        default=[],
        metavar="SEG_ID",
        help="Reassign specific segment ID(s) to speaker_id (repeatable).",
    )

    p_pair = sub.add_parser(
        "pair",
        help="Create one-use pairing codes or manage paired devices.",
        description="Keep pairing codes private. Each code expires after two minutes.",
        epilog=(
            "  sidear pair desktop --token-file owner.token\n"
            "  sidear pair viewer SESSION_ID --token-file owner.token\n"
            "  sidear pair list --token-file owner.token\n"
            "  sidear pair revoke DEVICE_ID --token-file owner.token"
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p_pair.set_defaults(session=None)
    p_pair.add_argument("action", choices=("desktop", "viewer", "list", "revoke"))
    p_pair.add_argument("target", nargs="?", metavar="ID", help="Viewer session or revoked device.")

    for p in (p_read, p_wait, p_card, p_speaker, p_pair):
        p.add_argument(
            "--token-file", type=Path, required=p is p_pair, help="Read the bearer token from FILE."
        )
        p.add_argument(
            "--server",
            default=None,
            help="Sidear server URL (default: $SIDEAR_SERVER or http://127.0.0.1:8765).",
        )
        if p is not p_pair:
            p.add_argument(
                "--session",
                default=None,
                help="Session ID (default: $SIDEAR_SESSION or default).",
            )
        p.add_argument(
            "--json",
            dest="as_json",
            action="store_true",
            help="Output structured JSON.",
        )

    for p in (p_serve, p_replay):
        p.add_argument("--track", default="file", help="Audio track label (default: file).")
        p.add_argument("--chunk-ms", type=int, default=500, help="Replay chunk size in ms.")
        p.add_argument("--record", type=Path, default=None, help="Opt-in WAV recording dir.")
        p.add_argument("--no-deltas", action="store_true", help="Emit finalized captions only.")
    for p in (p_serve, p_replay, p_mcp):
        p.add_argument("--session", default="default", help="Session ID.")
        p.add_argument(
            "--glossary",
            type=Path,
            metavar="FILE",
            default=os.environ.get("SIDEAR_GLOSSARY", "").strip() or None,
            help="Suggest terms locally as cards. Keeps original captions. Defaults to "
            "$SIDEAR_GLOSSARY when set. "
            "See examples/math-glossary.json.",
        )
        p.add_argument("--context", action="append", default=[], metavar="[KEY=]PATH")
    p_help = sub.add_parser("help", help="Show help for a command.")
    p_help.add_argument("topic", nargs="?", choices=tuple(sub.choices), help="Command to explain.")
    p_help.set_defaults(topics=sub.choices)
    return parser


def main(argv: Sequence[str] | None = None, *, load_env: bool = True) -> int:
    raw = list(sys.argv[1:] if argv is None else argv)
    options = raw[: raw.index("--")] if "--" in raw else raw
    show_info = options[:1] == ["help"] or any(
        arg in {"-h", "--help", "--version"} for arg in options
    )
    if load_env and not show_info:
        load_dotenv()
    parser = build_parser()
    args = parser.parse_args(raw)
    if args.command == "help":
        (args.topics[args.topic] if args.topic else parser).print_help()
        return 0
    handlers = {
        "serve": _run_serve,
        "replay": _run_replay,
        "mcp": _run_mcp,
        "read": _run_read,
        "wait": _run_wait,
        "card": _run_card,
        "speaker": _run_speaker,
        "pair": _run_pair,
    }
    try:
        return asyncio.run(handlers[args.command](args))
    except KeyboardInterrupt:
        return 130
    except (FileNotFoundError, RuntimeError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
