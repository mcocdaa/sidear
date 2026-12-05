"""Command-line entry point for Sidear (`sidear serve`, `sidear replay`, `sidear mcp`)."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import importlib
import importlib.util
import inspect
import logging
import os
import re
import shutil
import sys
from collections.abc import AsyncGenerator, Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import uvicorn
from fastapi import FastAPI

from sidear import __version__
from sidear.core import SessionContext, SessionManager, SidearRuntime, Source
from sidear.mcp_bridge import McpBridge
from sidear.processors import (
    DEFAULT_AGENT_SYSTEM_PROMPT,
    AgentDriver,
    AgentProcessor,
    CodexAppServerDriver,
    DeepSeekASRProcessor,
    MockASRProcessor,
    MockTTSBackend,
    OpenAICompatTTSBackend,
    TTSBackend,
    TTSProcessor,
    make_notes_processor,
    make_qa_processor,
    make_secretary_processor,
)
from sidear.processors.llm import DEFAULT_LLM_BASE_URL
from sidear.processors.tts import DEFAULT_TTS_BASE_URL
from sidear.server import create_app, signal_shutdown
from sidear.sinks import CliSubtitleSink, JsonlArchiveSink
from sidear.sources import FileReplaySource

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


def _resolve_asr_mode(mode: str | None) -> str:
    if mode is None or mode == "auto":
        return "deepseek" if os.environ.get("DEEPSEEK_API_KEY", "").strip() else "mock"
    return mode


def _make_replay(
    wav_path: Path, *, track: str = "file", chunk_ms: int = 500, fast: bool = False
) -> FileReplaySource:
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
    resolved = _resolve_asr_mode(asr_mode)
    if resolved == "mock":
        runtime.add_processor(MockASRProcessor(emit_deltas=emit_deltas))
    elif resolved == "deepseek":
        if not os.environ.get("DEEPSEEK_API_KEY", "").strip():
            raise RuntimeError(
                "DEEPSEEK_API_KEY is not set. Set it in .env / environment or use --asr mock."
            )
        runtime.add_processor(DeepSeekASRProcessor(emit_deltas=emit_deltas))
    elif resolved != "none":
        raise ValueError(f"Unsupported ASR mode: {resolved!r}")


def _build_runtime(
    config: ServeConfig | None = None,
    *,
    mcp_url: str | None = None,
    **kwargs: Any,
) -> tuple[SessionManager, SidearRuntime]:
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

    _attach_asr(runtime, cfg.asr_mode, emit_deltas=cfg.emit_deltas)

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

    if cfg.enable_cli_sink:
        runtime.add_sink(CliSubtitleSink(show_deltas=cfg.emit_deltas))
    if cfg.archive_dir is not None:
        runtime.add_sink(JsonlArchiveSink(cfg.archive_dir))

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
    try:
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
        await runtime.stop()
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
    app = create_app(sessions)
    if cfg.enable_mcp:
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
            yield

    app.router.lifespan_context = _lifespan
    app.state.runtime = runtime
    return app, runtime


class _SidearUvicornServer(uvicorn.Server):
    """Uvicorn server subclass that wakes active Sidear SSE streams before shutdown."""

    def __init__(self, config: uvicorn.Config, app: FastAPI) -> None:
        super().__init__(config)
        self._sidear_app = app

    def handle_exit(self, sig: int, frame: Any) -> None:
        super().handle_exit(sig, frame)
        try:
            loop = asyncio.get_running_loop()
            loop.call_soon_threadsafe(signal_shutdown, self._sidear_app)
        except RuntimeError:
            signal_shutdown(self._sidear_app)

    async def shutdown(self, sockets: list[Any] | None = None) -> None:
        signal_shutdown(self._sidear_app)
        await super().shutdown(sockets=sockets)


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
    server = _SidearUvicornServer(config, app)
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
        context_docs=tuple(args.context),
        sources=sources,
    )
    sessions, runtime = _build_runtime(cfg)
    async with _managed_runtime(sessions, runtime, watch_sources=bool(sources)):
        await McpBridge(sessions, default_session_id=args.session).run_stdio()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="sidear",
        description="Sidear — single-path real-time audio-semantic stream kernel.",
    )
    parser.add_argument("--version", action="version", version=f"sidear {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    p_serve = sub.add_parser("serve", help="Run the HTTP / SSE / WS / Web Sink / MCP server.")
    p_serve.add_argument("--host", default=os.environ.get("SIDEAR_HOST", "").strip() or "127.0.0.1")
    p_serve.add_argument(
        "--port", type=int, default=None, help="Bind port (default: $SIDEAR_PORT or 8765)."
    )
    p_serve.add_argument("--asr", choices=["auto", "deepseek", "mock", "none"], default="auto")
    p_serve.add_argument("--replay", type=Path, default=None, help="Optional WAV to replay.")
    p_serve.add_argument("--fast", action="store_true", help="Replay WAV without 1x pacing.")
    p_serve.add_argument(
        "--hold",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="With --replay, keep server alive after replay finishes (default: true).",
    )
    p_serve.add_argument("--no-mcp", action="store_true", help="Disable Streamable HTTP /mcp.")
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

    p_replay = sub.add_parser("replay", help="Replay a WAV file to terminal CC subtitles.")
    p_replay.add_argument("wav", type=Path, help="Path to local WAV file.")
    p_replay.add_argument("--asr", choices=["deepseek", "mock"], default=None)
    pacing = p_replay.add_mutually_exclusive_group()
    pacing.add_argument("--fast", action="store_true", help="Replay without 1x pacing.")
    pacing.add_argument("--realtime", action="store_true", help="1x real-time pacing (default).")

    p_mcp = sub.add_parser("mcp", help="Run the Sidear Live MCP server over stdio.")
    p_mcp.add_argument("--replay", type=Path, default=None, help="Optional WAV to replay in bg.")
    p_mcp.add_argument("--asr", choices=["deepseek", "mock"], default=None)
    p_mcp.add_argument("--fast", action="store_true", help="Replay WAV without 1x pacing.")

    for p in (p_serve, p_replay):
        p.add_argument("--track", default="file", help="Audio track label (default: file).")
        p.add_argument("--chunk-ms", type=int, default=500, help="Replay chunk size in ms.")
        p.add_argument("--record", type=Path, default=None, help="Opt-in WAV recording dir.")
        p.add_argument("--no-deltas", action="store_true", help="Emit finalized captions only.")
    for p in (p_serve, p_replay, p_mcp):
        p.add_argument("--session", default="default", help="Session ID.")
        p.add_argument("--context", action="append", default=[], metavar="[KEY=]PATH")
    return parser


def main(argv: Sequence[str] | None = None, *, load_env: bool = True) -> int:
    if load_env:
        load_dotenv()
    args = build_parser().parse_args(argv)
    handlers = {"serve": _run_serve, "replay": _run_replay, "mcp": _run_mcp}
    try:
        return asyncio.run(handlers[args.command](args))
    except KeyboardInterrupt:
        return 130
    except (FileNotFoundError, RuntimeError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
