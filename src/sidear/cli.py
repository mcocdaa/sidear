"""Command-line entry point for Sidear (`sidear serve`, `sidear replay`, `sidear mcp`)."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import os
import sys
from collections.abc import AsyncIterator, Sequence
from pathlib import Path

import uvicorn
from fastapi import FastAPI

from sidear import __version__
from sidear.core import Event, Processor, SessionContext, SessionManager, SidearRuntime
from sidear.processors import DeepSeekASRProcessor, McpBridgeProcessor, MockASRProcessor
from sidear.server import create_app
from sidear.sinks import CliSubtitleSink
from sidear.sources import FileReplaySource

logger = logging.getLogger(__name__)


def load_dotenv(path: Path | None = None) -> int:
    """Safely load unset variables from a local `.env` file without logging values."""
    candidates: list[Path] = []
    if path is not None:
        candidates.append(Path(path))
    else:
        candidates.append(Path.cwd() / ".env")
        repo_env = Path(__file__).resolve().parents[2] / ".env"
        if repo_env not in candidates:
            candidates.append(repo_env)

    env_file = next((p for p in candidates if p.is_file()), None)
    if env_file is None:
        return 0

    loaded = 0
    for raw_line in env_file.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[7:].strip()
        if "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip()
        if not key:
            continue
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
            val = val[1:-1]
        if key not in os.environ:
            os.environ[key] = val
            loaded += 1
    return loaded


def _load_context_docs(ctx: SessionContext, entries: Sequence[str] | None) -> None:
    if not entries:
        return
    for item in entries:
        if "=" in item:
            name, raw_path = item.split("=", 1)
            name = name.strip()
            doc_path = Path(raw_path.strip())
        else:
            doc_path = Path(item.strip())
            name = doc_path.stem
        if not name:
            raise ValueError(f"Invalid --context specification: {item!r}")
        if not doc_path.is_file():
            raise FileNotFoundError(f"Context document not found: {doc_path}")
        ctx.context_docs[name] = doc_path.read_text(encoding="utf-8")


def _resolve_asr_mode(mode: str | None) -> str:
    if mode is None or mode == "auto":
        return "deepseek" if os.environ.get("DEEPSEEK_API_KEY", "").strip() else "mock"
    return mode


def _build_asr_processor(mode: str | None, *, emit_deltas: bool = True) -> Processor | None:
    resolved = _resolve_asr_mode(mode)
    if resolved == "none":
        return None
    if resolved == "mock":
        return MockASRProcessor(emit_deltas=emit_deltas)
    if resolved == "deepseek":
        if not os.environ.get("DEEPSEEK_API_KEY", "").strip():
            raise RuntimeError(
                "DEEPSEEK_API_KEY is not set. Set it in .env / environment or use --asr mock."
            )
        return DeepSeekASRProcessor(emit_deltas=emit_deltas)
    raise ValueError(f"Unsupported ASR mode: {resolved!r}")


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
) -> tuple[FastAPI, SidearRuntime]:
    """Build a fully wired FastAPI + SidearRuntime (+ optional Streamable HTTP `/mcp`) app."""
    sessions = SessionManager(record_dir=record_dir)
    ctx = sessions.get_or_create(session_id)
    _load_context_docs(ctx, context_docs)

    runtime = SidearRuntime(ctx)
    asr = _build_asr_processor(asr_mode, emit_deltas=emit_deltas)
    if asr is not None:
        runtime.add_processor(asr)

    bridge = McpBridgeProcessor(sessions, default_session_id=session_id)
    if enable_mcp:
        runtime.add_processor(bridge)

    if enable_cli_sink:
        runtime.add_sink(CliSubtitleSink())

    app = create_app(sessions)

    orig_lifespan = app.router.lifespan_context

    @contextlib.asynccontextmanager
    async def _runtime_lifespan(target_app: FastAPI) -> AsyncIterator[None]:
        async with orig_lifespan(target_app):
            await runtime.start()
            try:
                yield
            finally:
                await runtime.stop()
                await sessions.close_all()

    app.router.lifespan_context = _runtime_lifespan

    if enable_mcp:
        bridge.mount_on(app, path="/mcp", host=host)

    app.state.runtime = runtime
    return app, runtime


async def _run_replay_only(args: argparse.Namespace) -> int:
    wav_path = Path(args.wav)
    if not wav_path.is_file():
        print(f"Error: WAV file not found: {wav_path}", file=sys.stderr)
        return 2

    ctx = SessionContext(session_id=args.session, record_dir=args.record)
    _load_context_docs(ctx, args.context)

    asr = _build_asr_processor(args.asr, emit_deltas=not args.no_deltas)
    runtime = SidearRuntime(ctx)
    runtime.add_source(
        FileReplaySource(
            wav_path,
            track=args.track,
            chunk_ms=args.chunk_ms,
            realtime=not args.fast,
        )
    )
    if asr is not None:
        runtime.add_processor(asr)
    runtime.add_sink(CliSubtitleSink(show_deltas=not args.no_deltas))

    await runtime.run_until_complete()
    return 0


async def _run_replay_with_serve(args: argparse.Namespace) -> int:
    wav_path = Path(args.wav)
    if not wav_path.is_file():
        print(f"Error: WAV file not found: {wav_path}", file=sys.stderr)
        return 2

    sessions = SessionManager(record_dir=args.record)
    ctx = sessions.get_or_create(args.session)
    _load_context_docs(ctx, args.context)

    asr = _build_asr_processor(args.asr, emit_deltas=not args.no_deltas)
    bridge = McpBridgeProcessor(sessions, default_session_id=args.session)

    runtime = SidearRuntime(ctx)
    if asr is not None:
        runtime.add_processor(asr)
    if not args.no_mcp:
        runtime.add_processor(bridge)
    runtime.add_sink(CliSubtitleSink(show_deltas=not args.no_deltas))

    app = create_app(sessions)
    if not args.no_mcp:
        bridge.mount_on(app, path="/mcp", host=args.host)

    config = uvicorn.Config(app, host=args.host, port=args.port, log_level="warning")
    server = uvicorn.Server(config)
    server_task = asyncio.create_task(server.serve(), name="sidear-replay-server")

    source = FileReplaySource(
        wav_path,
        track=args.track,
        chunk_ms=args.chunk_ms,
        realtime=not args.fast,
    )

    print(
        f"Sidear replay server listening on http://{args.host}:{args.port} "
        f"(session={args.session}, mcp={'off' if args.no_mcp else '/mcp'})",
        file=sys.stderr,
    )

    await runtime.start()
    try:
        async def _emit(track: str, pcm: bytes) -> Event:
            return await ctx.push_audio(track, pcm, source=source.id)

        await source.run(_emit)
        await ctx.bus.drain(timeout=30.0)
        if asr is not None:
            await asr.flush(ctx)
        await ctx.bus.drain(timeout=30.0)

        if args.hold and not server_task.done():
            print("Replay finished. Server staying live (Ctrl+C to stop).", file=sys.stderr)
            await server_task
        else:
            server.should_exit = True
            await server_task
    finally:
        server.should_exit = True
        if not server_task.done():
            server_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await server_task
        await runtime.stop()
        await sessions.close_all()
    return 0


async def _run_mcp(args: argparse.Namespace) -> int:
    sessions = SessionManager()
    ctx = sessions.get_or_create(args.session)
    _load_context_docs(ctx, args.context)
    bridge = McpBridgeProcessor(sessions, default_session_id=args.session)

    runtime: SidearRuntime | None = None
    replay_task: asyncio.Task[None] | None = None

    if args.replay:
        wav_path = Path(args.replay)
        if not wav_path.is_file():
            print(f"Error: WAV file not found: {wav_path}", file=sys.stderr)
            return 2
        asr = _build_asr_processor(args.asr, emit_deltas=False)
        source = FileReplaySource(wav_path, realtime=not args.fast)
        runtime = SidearRuntime(ctx)
        if asr is not None:
            runtime.add_processor(asr)
        runtime.add_processor(bridge)

        async def _bg_replay() -> None:
            assert runtime is not None
            await runtime.start()

            async def _emit(track: str, pcm: bytes) -> Event:
                return await ctx.push_audio(track, pcm, source=source.id)

            await source.run(_emit)
            await ctx.bus.drain(timeout=30.0)
            if asr is not None:
                await asr.flush(ctx)
            await ctx.bus.drain(timeout=30.0)

        replay_task = asyncio.create_task(_bg_replay(), name="sidear-mcp-replay")

    try:
        if args.transport == "stdio":
            await bridge.run_stdio()
        else:
            mcp_app = bridge.streamable_http_app(path=args.path, host=args.host)
            config = uvicorn.Config(mcp_app, host=args.host, port=args.port, log_level="info")
            server = uvicorn.Server(config)
            await server.serve()
    finally:
        if replay_task is not None and not replay_task.done():
            replay_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await replay_task
        if runtime is not None:
            await runtime.stop()
        await sessions.close_all()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="sidear",
        description="Sidear — single-path real-time audio-semantic stream kernel.",
    )
    parser.add_argument("--version", action="version", version=f"sidear {__version__}")

    sub = parser.add_subparsers(dest="command", required=True)

    # sidear serve
    p_serve = sub.add_parser("serve", help="Run the Sidear HTTP / SSE / WS / MCP server.")
    p_serve.add_argument("--host", default=os.environ.get("SIDEAR_HOST", "127.0.0.1"))
    p_serve.add_argument("--port", type=int, default=int(os.environ.get("SIDEAR_PORT", "8765")))
    p_serve.add_argument("--session", default="default", help="Default session ID.")
    p_serve.add_argument(
        "--asr",
        choices=["auto", "deepseek", "mock", "none"],
        default="auto",
        help="ASR processor backend (auto picks deepseek if DEEPSEEK_API_KEY is set, else mock).",
    )
    p_serve.add_argument("--record", type=Path, default=None, help="Opt-in WAV recording dir.")
    p_serve.add_argument("--no-mcp", action="store_true", help="Disable Streamable HTTP /mcp.")
    p_serve.add_argument("--no-cli-sink", action="store_true", help="Disable terminal CC output.")
    p_serve.add_argument(
        "--no-deltas", action="store_true", help="Emit finalized transcripts only."
    )
    p_serve.add_argument(
        "--context",
        action="append",
        default=[],
        metavar="[KEY=]PATH",
        help="Attach a read-only context document (e.g. resume=./resume.md).",
    )

    # sidear replay <wav>
    p_replay = sub.add_parser("replay", help="Replay a WAV file through the Sidear pipeline.")
    p_replay.add_argument("wav", type=Path, help="Path to local WAV file.")
    p_replay.add_argument(
        "--asr",
        choices=["deepseek", "mock"],
        default=None,
        help="ASR processor (defaults to deepseek if DEEPSEEK_API_KEY is set, else mock).",
    )
    pacing = p_replay.add_mutually_exclusive_group()
    pacing.add_argument(
        "--fast",
        action="store_true",
        help="Replay audio as fast as possible (no real-time pacing).",
    )
    pacing.add_argument(
        "--realtime",
        action="store_true",
        help="Pace audio replay at 1x real-time speed (default).",
    )
    p_replay.add_argument(
        "--serve",
        action="store_true",
        help="Also expose HTTP/WS/SSE/Web Sink and /mcp while replaying.",
    )
    p_replay.add_argument(
        "--hold",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="With --serve, keep server alive after replay finishes (default: true).",
    )
    p_replay.add_argument("--host", default=os.environ.get("SIDEAR_HOST", "127.0.0.1"))
    p_replay.add_argument("--port", type=int, default=int(os.environ.get("SIDEAR_PORT", "8765")))
    p_replay.add_argument("--record", type=Path, default=None, help="Opt-in WAV recording dir.")
    p_replay.add_argument("--track", default="file", help="Audio track label (default: file).")
    p_replay.add_argument("--chunk-ms", type=int, default=500, help="Replay chunk size in ms.")
    p_replay.add_argument("--session", default="default", help="Session ID.")
    p_replay.add_argument(
        "--no-deltas", action="store_true", help="Disable interim delta captions."
    )
    p_replay.add_argument("--no-mcp", action="store_true", help="Disable /mcp when using --serve.")
    p_replay.add_argument(
        "--context",
        action="append",
        default=[],
        metavar="[KEY=]PATH",
        help="Attach a read-only context document.",
    )

    # sidear mcp
    p_mcp = sub.add_parser("mcp", help="Run the Sidear Live MCP server (stdio or Streamable HTTP).")
    p_mcp.add_argument(
        "--transport",
        choices=["stdio", "streamable-http"],
        default="stdio",
        help="MCP transport mode (default: stdio).",
    )
    p_mcp.add_argument("--host", default="127.0.0.1")
    p_mcp.add_argument("--port", type=int, default=8766)
    p_mcp.add_argument("--path", default="/mcp")
    p_mcp.add_argument("--session", default="default")
    p_mcp.add_argument("--replay", type=Path, default=None, help="Optional WAV to replay in bg.")
    p_mcp.add_argument("--asr", choices=["deepseek", "mock"], default=None)
    p_mcp.add_argument("--fast", action="store_true")
    p_mcp.add_argument(
        "--context",
        action="append",
        default=[],
        metavar="[KEY=]PATH",
        help="Attach a read-only context document.",
    )

    return parser


def main(argv: Sequence[str] | None = None, *, load_env: bool = True) -> int:
    if load_env:
        load_dotenv()
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        if args.command == "serve":
            resolved_asr = _resolve_asr_mode(args.asr)
            app, _runtime = build_serve_app(
                session_id=args.session,
                asr_mode=resolved_asr,
                record_dir=args.record,
                enable_mcp=not args.no_mcp,
                enable_cli_sink=not args.no_cli_sink,
                emit_deltas=not args.no_deltas,
                host=args.host,
                context_docs=args.context,
            )
            print(
                f"Sidear v{__version__} serving http://{args.host}:{args.port} "
                f"(session={args.session}, asr={resolved_asr}, "
                f"mcp={'off' if args.no_mcp else '/mcp'})",
                file=sys.stderr,
            )
            uvicorn.run(app, host=args.host, port=args.port)
            return 0

        if args.command == "replay":
            if args.serve:
                return asyncio.run(_run_replay_with_serve(args))
            return asyncio.run(_run_replay_only(args))

        if args.command == "mcp":
            return asyncio.run(_run_mcp(args))

        parser.error(f"Unknown command: {args.command}")
        return 2
    except KeyboardInterrupt:
        return 130
    except (FileNotFoundError, RuntimeError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
