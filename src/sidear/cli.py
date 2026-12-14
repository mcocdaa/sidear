"""Parse commands and run the requested Sidear transport or client."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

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
from sidear.composition import (
    ServeConfig,
    _build_runtime,
    _managed_runtime,
    build_serve_app,
)
from sidear.composition import _mcp_connect_host as _mcp_connect_host
from sidear.providers import ASR_MODES, _parse_llm_presets, _resolve_asr_mode

if TYPE_CHECKING:
    import uvicorn
    from fastapi import FastAPI

    from sidear.core import Source
    from sidear.sources import FileReplaySource

    class _SidearUvicornServer(uvicorn.Server):
        def __init__(self, config: uvicorn.Config, app: FastAPI) -> None: ...
        def handle_exit(self, sig: int, frame: Any) -> None: ...
        async def shutdown(self, sockets: list[Any] | None = None) -> None: ...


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


def _make_replay(
    wav_path: Path, *, track: str = "file", chunk_ms: int = 500, fast: bool = False
) -> FileReplaySource:
    from sidear.sources import FileReplaySource

    if not wav_path.is_file():
        raise FileNotFoundError(f"WAV file not found: {wav_path}")
    return FileReplaySource(wav_path, track=track, chunk_ms=chunk_ms, realtime=not fast)


def _llm_arg_type(value: str) -> str:
    try:
        _parse_llm_presets((value,))
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc
    return value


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
        choices=("auto", *ASR_MODES, "none"),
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
    p_replay.add_argument("--asr", choices=ASR_MODES, help=asr_help)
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
        choices=ASR_MODES,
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
