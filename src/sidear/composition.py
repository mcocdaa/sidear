"""Application composition shared by serve, replay, stdio MCP and new app sessions."""

from __future__ import annotations

import asyncio
import contextlib
import importlib
import importlib.util
import inspect
import logging
import re
import sys
from collections.abc import AsyncGenerator, Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from sidear.providers import (
    _make_agent_driver,
    _parse_llm_presets,
    _resolve_tts_backend,
    _validate_llm_credentials,
    make_asr,
)

if TYPE_CHECKING:
    from fastapi import FastAPI

    from sidear.core import Processor, SessionContext, SessionManager, SidearRuntime, Source
    from sidear.incident_store import IncidentStore
    from sidear.pairing import PairingStore
    from sidear.processors import AgentDriver

logger = logging.getLogger(__name__)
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
    pairing_store: PairingStore | None = None
    incident_store: IncidentStore | None = None
    asr_factory: Callable[[], Processor] | None = None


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


def _wire_transcription(runtime: SidearRuntime, cfg: ServeConfig) -> None:
    """Each session has its own recognizer, speaker profiles and archive."""
    from sidear.sinks import CliSubtitleSink, JsonlArchiveSink

    processor = (
        cfg.asr_factory()
        if cfg.asr_factory is not None
        else make_asr(cfg.asr_mode, emit_deltas=cfg.emit_deltas)
    )
    if processor is not None:
        runtime.add_processor(processor)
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
        SessionQuality.attach(runtime)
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
        pairing_store=cfg.pairing_store,
        incident_store=cfg.incident_store,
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
            yield

    app.router.lifespan_context = _lifespan
    app.state.runtime = runtime
    return app, runtime
