"""Command-line entry point for Sidear (`sidear serve`, `sidear replay`, `sidear mcp`)."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import os
import sys
from collections.abc import AsyncIterator, Callable, Sequence
from pathlib import Path
from typing import Any

import uvicorn
from fastapi import FastAPI

from sidear import __version__
from sidear.core import SessionManager, SidearRuntime, Source
from sidear.mcp_bridge import McpBridge
from sidear.processors import (
    DEFAULT_AGENT_SYSTEM_PROMPT,
    AgentProcessor,
    AgyStreamDriver,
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
from sidear.server import create_app, signal_shutdown
from sidear.sinks import CliSubtitleSink, JsonlArchiveSink
from sidear.sources import FileReplaySource

logger = logging.getLogger(__name__)
_LLM_PRESETS: tuple[str, ...] = ("notes", "qa", "secretary")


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
    for line in (raw.strip() for raw in env_file.read_text(encoding="utf-8").splitlines()):
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = (p.strip() for p in line.removeprefix("export ").split("=", 1))
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
            val = val[1:-1]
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


def _resolve_tts_backend(tts_mode: str, presets: Sequence[str]) -> TTSBackend | None:
    if tts_mode == "mock":
        return MockTTSBackend()
    if tts_mode == "openai":
        return OpenAICompatTTSBackend()
    if tts_mode == "none":
        if "secretary" not in presets:
            return None
        if (
            os.environ.get("SIDEAR_TTS_API_KEY", "").strip()
            or os.environ.get("OPENAI_API_KEY", "").strip()
        ):
            return OpenAICompatTTSBackend()
        raise ValueError(
            "The 'secretary' --llm preset requires a TTS backend. "
            "Set SIDEAR_TTS_API_KEY or OPENAI_API_KEY, or pass --tts mock (or --tts openai)."
        )
    raise ValueError(f"Unsupported --tts mode: {tts_mode!r}. Choose 'none', 'openai', or 'mock'.")


def _mcp_connect_host(bind_host: str) -> str:
    """Map wildcard server bind hosts to local loopback for in-host MCP clients."""
    cleaned = bind_host.strip()
    if cleaned in ("", "0.0.0.0", "::", "[::]"):
        return "127.0.0.1"
    if ":" in cleaned and not (cleaned.startswith("[") and cleaned.endswith("]")):
        return f"[{cleaned}]"
    return cleaned


def _resolve_agent_prompt(prompt_arg: str | Path | None) -> str:
    if prompt_arg is None:
        return DEFAULT_AGENT_SYSTEM_PROMPT
    if isinstance(prompt_arg, Path):
        return prompt_arg.read_text(encoding="utf-8")
    if not prompt_arg.strip():
        return DEFAULT_AGENT_SYSTEM_PROMPT
    try:
        candidate = Path(prompt_arg)
        if candidate.is_file():
            return candidate.read_text(encoding="utf-8")
    except (OSError, ValueError):
        pass
    return prompt_arg


def _make_agent_driver(backend: str) -> CodexAppServerDriver | AgyStreamDriver:
    if backend == "codex":
        return CodexAppServerDriver()
    if backend == "agy":
        return AgyStreamDriver()
    raise ValueError(f"Unsupported --agent backend: {backend!r}. Choose 'codex' or 'agy'.")


def _build_runtime(
    *,
    session_id: str,
    asr_mode: str | None,
    record_dir: Path | None = None,
    archive_dir: Path | None = None,
    flat_record_dir: bool = False,
    emit_deltas: bool = True,
    enable_cli_sink: bool = False,
    context_docs: Sequence[str] | None = None,
    sources: Sequence[Source] = (),
    llm_presets: Sequence[str] | None = None,
    tts_mode: str = "none",
    agent_backend: str | None = None,
    agent_prompt: str | Path | None = None,
    mcp_url: str | None = None,
) -> tuple[SessionManager, SidearRuntime]:
    presets = _parse_llm_presets(llm_presets)
    tts_backend = _resolve_tts_backend(tts_mode, presets)
    agent_processor: AgentProcessor | None = None
    if agent_backend is not None:
        resolved_mcp_url = (mcp_url or "").strip()
        if not resolved_mcp_url:
            raise ValueError("mcp_url is required when agent_backend is set.")
        agent_processor = AgentProcessor(
            _make_agent_driver(agent_backend),
            mcp_url=resolved_mcp_url,
            system_prompt=_resolve_agent_prompt(agent_prompt),
            lazy_start=True,
        )

    sessions = SessionManager(record_dir=None if flat_record_dir else record_dir)
    ctx = sessions.create(session_id, record_dir=record_dir if flat_record_dir else None)
    for item in context_docs or ():
        name, raw_path = item.split("=", 1) if "=" in item else ("", item)
        doc_path = Path(raw_path.strip())
        key = name.strip() if "=" in item else doc_path.stem
        if not key:
            raise ValueError(f"Invalid --context specification: {item!r}")
        if not doc_path.is_file():
            raise FileNotFoundError(f"Context document not found: {doc_path}")
        ctx.context_docs[key] = doc_path.read_text(encoding="utf-8")

    runtime = SidearRuntime(ctx)
    sessions.attach_runtime(ctx.session_id, runtime)
    for source in sources:
        runtime.add_source(source)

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

    if enable_cli_sink:
        runtime.add_sink(CliSubtitleSink(show_deltas=emit_deltas))
    if archive_dir is not None:
        runtime.add_sink(JsonlArchiveSink(archive_dir))
    return sessions, runtime


@contextlib.asynccontextmanager
async def _managed_runtime(
    sessions: SessionManager,
    runtime: SidearRuntime,
    *,
    watch_sources: bool = False,
    on_sources_done: Callable[[], None] | None = None,
) -> AsyncIterator[None]:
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
) -> tuple[FastAPI, SidearRuntime]:
    """Build a wired FastAPI + SidearRuntime (+ optional `/mcp`, L2 plugins & replay) app."""
    if agent_backend is not None and not enable_mcp:
        raise ValueError(
            "--agent requires Streamable HTTP /mcp (cannot be combined with --no-mcp)."
        )
    mcp_url = f"http://{_mcp_connect_host(host)}:{port}/mcp"
    sessions, runtime = _build_runtime(
        session_id=session_id,
        asr_mode=asr_mode,
        record_dir=record_dir,
        archive_dir=archive_dir,
        emit_deltas=emit_deltas,
        enable_cli_sink=enable_cli_sink,
        context_docs=context_docs,
        sources=sources,
        llm_presets=llm_presets,
        tts_mode=tts_mode,
        agent_backend=agent_backend,
        agent_prompt=agent_prompt,
        mcp_url=mcp_url,
    )
    app = create_app(sessions)
    if enable_mcp:
        McpBridge(sessions, default_session_id=session_id).mount_on(app, path="/mcp", host=host)
    orig_lifespan = app.router.lifespan_context

    @contextlib.asynccontextmanager
    async def _lifespan(target_app: FastAPI) -> AsyncIterator[None]:
        async with (
            orig_lifespan(target_app),
            _managed_runtime(
                sessions, runtime, watch_sources=bool(sources), on_sources_done=on_sources_done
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
    app, _ = build_serve_app(
        session_id=args.session,
        asr_mode=resolved_asr,
        record_dir=args.record,
        archive_dir=args.archive,
        enable_mcp=not args.no_mcp,
        enable_cli_sink=not args.no_cli_sink,
        emit_deltas=not args.no_deltas,
        host=args.host,
        port=port,
        context_docs=args.context,
        sources=sources,
        on_sources_done=_on_done if sources else None,
        llm_presets=parsed_llm,
        tts_mode=args.tts,
        agent_backend=args.agent,
        agent_prompt=args.agent_prompt,
    )
    details = [
        f"session={args.session}",
        f"asr={resolved_asr}",
        f"mcp={'off' if args.no_mcp else '/mcp'}",
    ]
    if parsed_llm:
        details.append(f"llm={','.join(parsed_llm)}")
    if args.tts != "none":
        details.append(f"tts={args.tts}")
    if args.agent:
        details.append(f"agent={args.agent}")
    if args.archive:
        details.append(f"archive={args.archive}")
    print(
        f"Sidear v{__version__} serving http://{args.host}:{port} ({', '.join(details)})",
        file=sys.stderr,
    )
    config = uvicorn.Config(
        app,
        host=args.host,
        port=port,
        timeout_graceful_shutdown=2,
    )
    server = _SidearUvicornServer(config, app)
    await server.serve()
    return 0


async def _run_replay(args: argparse.Namespace) -> int:
    source = _make_replay(args.wav, track=args.track, chunk_ms=args.chunk_ms, fast=args.fast)
    sessions, runtime = _build_runtime(
        session_id=args.session, asr_mode=args.asr, record_dir=args.record,
        flat_record_dir=True, emit_deltas=not args.no_deltas, enable_cli_sink=True,
        context_docs=args.context, sources=(source,),
    )
    try:
        await runtime.run_until_complete()
    finally:
        await sessions.close_all()
    return 0


async def _run_mcp(args: argparse.Namespace) -> int:
    sources = (_make_replay(args.replay, fast=args.fast),) if args.replay else ()
    sessions, runtime = _build_runtime(
        session_id=args.session, asr_mode=args.asr if sources else "none",
        emit_deltas=False, context_docs=args.context, sources=sources,
    )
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
    p_serve.add_argument(
        "--host", default=os.environ.get("SIDEAR_HOST", "").strip() or "127.0.0.1"
    )
    p_serve.add_argument(
        "--port", type=int, default=None, help="Bind port (default: $SIDEAR_PORT or 8765)."
    )
    p_serve.add_argument("--asr", choices=["auto", "deepseek", "mock", "none"], default="auto")
    p_serve.add_argument("--replay", type=Path, default=None, help="Optional WAV to replay.")
    p_serve.add_argument("--fast", action="store_true", help="Replay WAV without 1x pacing.")
    p_serve.add_argument(
        "--hold", action=argparse.BooleanOptionalAction, default=True,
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
            "Opt-in fast-track LLM preset(s): notes, qa, secretary "
            "(repeatable or comma-separated)."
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
        choices=["codex", "agy"],
        default=None,
        help="Opt-in read-only sandboxed slow-track AgentProcessor (codex or agy).",
    )
    p_serve.add_argument(
        "--agent-prompt",
        default=None,
        metavar="TEXT_OR_FILE",
        help="Custom system prompt literal string or UTF-8 file path for --agent.",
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
