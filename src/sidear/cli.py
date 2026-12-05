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
from sidear.processors import DeepSeekASRProcessor, MockASRProcessor
from sidear.server import create_app, signal_shutdown
from sidear.sinks import CliSubtitleSink
from sidear.sources import FileReplaySource

logger = logging.getLogger(__name__)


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


def _build_runtime(
    *,
    session_id: str,
    asr_mode: str | None,
    record_dir: Path | None = None,
    flat_record_dir: bool = False,
    emit_deltas: bool = True,
    enable_cli_sink: bool = False,
    context_docs: Sequence[str] | None = None,
    sources: Sequence[Source] = (),
) -> tuple[SessionManager, SidearRuntime]:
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

    if enable_cli_sink:
        runtime.add_sink(CliSubtitleSink(show_deltas=emit_deltas))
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
    enable_mcp: bool = True,
    enable_cli_sink: bool = False,
    emit_deltas: bool = True,
    host: str = "127.0.0.1",
    context_docs: Sequence[str] | None = None,
    sources: Sequence[Source] = (),
    on_sources_done: Callable[[], None] | None = None,
) -> tuple[FastAPI, SidearRuntime]:
    """Build a wired FastAPI + SidearRuntime (+ optional `/mcp` & replay sources) app."""
    sessions, runtime = _build_runtime(
        session_id=session_id, asr_mode=asr_mode, record_dir=record_dir,
        emit_deltas=emit_deltas, enable_cli_sink=enable_cli_sink,
        context_docs=context_docs, sources=sources,
    )
    app = create_app(sessions)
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
    if enable_mcp:
        McpBridge(sessions, default_session_id=session_id).mount_on(app, path="/mcp", host=host)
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
    app, _ = build_serve_app(
        session_id=args.session, asr_mode=resolved_asr, record_dir=args.record,
        enable_mcp=not args.no_mcp, enable_cli_sink=not args.no_cli_sink,
        emit_deltas=not args.no_deltas, host=args.host, context_docs=args.context,
        sources=sources, on_sources_done=_on_done if sources else None,
    )
    print(
        f"Sidear v{__version__} serving http://{args.host}:{port} "
        f"(session={args.session}, asr={resolved_asr}, mcp={'off' if args.no_mcp else '/mcp'})",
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
