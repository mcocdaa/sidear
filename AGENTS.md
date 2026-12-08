# Sidear

Sidear (an ear sidecar) is a local-first, remote-capable **real-time audio-semantic stream kernel**.

## Core Invariants (Single-Path Kernel)

Read [design/architecture.md](design/architecture.md) for the single-path kernel contract and [design/v1-foundation.md](design/v1-foundation.md) for the v1 building-block blueprint, L0→L3 roadmap, non-negotiable invariants (Single Playback Authority, `ambient`/`query` boundary, `MediaStore` preemption, read-only agent sandbox), and verified platform constraints before modifying architecture or adding capabilities.

- **Honest layering, zero dual paths, no fake inheritance**:
  - **Core** (`src/sidear/core/`): `AudioRingBuffer`, `MediaStore`, `EventBus` + `GateRunner`, `SessionContext` / `SpeakerRegistry` / `SessionManager`, `SidearRuntime`.
  - **External Transports** over `SessionManager`: `src/sidear/server.py` (FastAPI HTTP / SSE / WS) and `src/sidear/mcp_bridge.py` (`McpBridge` Live MCP over stdio / `/mcp`, 9 tools — **NOT** a `Processor` subclass).
  - **3 pure plugin ABCs** (`src/sidear/core/base.py`): `Source`, `Processor`, `Sink` — symmetric on `SessionContext` (`Source.run(ctx)`, `Processor.on_event(ctx, event)`, `Sink.on_event(ctx, event)`).
- **Audio boundary, `TrackRole` & `audio.eos`**:
  - Raw PCM16LE inputs (default 16 kHz mono, per-track `sample_rate`) stay in `AudioRingBuffer` (memory-only by default; opt-in disk WAV only). `TrackRole` (`ambient` | `query`) isolates private PTT queries: `query` tracks skip disk WAV recording by default, never pollute `transcript.*` or `SpeakerRegistry`, and flush on `audio.eos` into `user.input(modality="voice")`.
  - High-frequency `audio.chunk` carries `audio_ref` pointers (`{track}:{start_byte}:{end_byte}`) as **ephemeral live dispatches** — excluded from `EventBus._log` and default UI WS/SSE streams (`include_audio=False`, bounded `max_queue=512`). `transcript.delta` is also excluded from `EventBus._log` (still dispatched live to subscribers & WS/SSE; active non-final segments stay in `snapshot()`).
  - Track end-of-stream emits `audio.eos` (`await ctx.end_track(track)`) from `FileReplaySource`, persistent `ws_ingest` JSON `{"type":"eos"}` frames, or WS disconnect (when `bytes_since_eos > 0`).
  - Preemptible outbound audio uses utterance-level `media.out` control events (`action="play"|"stop"`, `channel`, `priority`, `replace_key`, `interrupt`, `ttl_sec`, `reply_to`) backed by memory-only streaming `MediaStore` (`GET /api/sessions/{id}/media/{media_id}`); Web UI audio playback defaults **OFF (muted)** for Single Playback Authority.
- **Explicit subscriptions & uniform gating**:
  - `subscribes = ()` matches **nothing**; wildcard requires explicit `("*",)`.
  - Every `Processor` is scheduled through `GatePolicy` (`cooldown_ms`, `single_flight`, `min_chars` scoped strictly to `transcript.*`, `predicate`).
- **Strict session lookup, state contract & live composition**:
  - `SessionManager` uses explicit `create()` / `get()` (rejects duplicate distinct `register()`), owns attached `SidearRuntime` lifecycles (`attach_runtime` / `close_session`); unknown `session_id` returns HTTP `404`, closes WS with `4404`, and raises `ValueError` in `McpBridge` (never silently spawns dead sessions).
  - `SessionContext.snapshot()` returns `{session_id, last_seq, speakers, segments, states, cards, inputs}` (TTL-expired cards pruned; segments carry `seq` and session-relative `t_session`).
  - `speaker_id` is track-prefixed (`mic:spk_1`, `sys:spk_1`, `file:spk_1`), updated/merged/unmerged (`merge_into=""`) retroactively via `SessionContext.update_speaker()` -> `speaker.updated`, or reassigned per individual segment via `SessionContext.reassign_segment_speaker()` -> `speaker.updated(seg_id=...)`, with unified 8-color `SPEAKER_PALETTE`. Finalized segments drop late `transcript.delta` at the kernel boundary (no `seq` commit, log append, or broadcast), and `get_segments()` / `snapshot()["segments"]` sort chronologically by speech-onset `(t_session, seq)`.
  - `SidearRuntime` starts processors/sinks before wiring subscriptions, supports live `attach_*` / `detach_*` / `list_plugins()`, and shuts down cleanly in strict order: sources -> `flush_all()` -> `bus.drain()` -> `bus.stop()` -> processors/sinks -> `media.close()` & `audio.close()`.
- **Single-mechanism CLI**:
  - `sidear serve`: the sole HTTP/WS/SSE/Web Sink + Streamable HTTP `/mcp` server (accepts `--replay WAV` for live Web UI + `/mcp` replay, plus opt-in L2 flags `--archive DIR`, `--llm notes|qa|secretary`, `--tts none|openai|mock`, `--agent codex` with hermetic isolated `CODEX_HOME`, `--agent-prompt TEXT_OR_FILE` supporting `@path/to/file`, and repeatable `--plugin SPEC`; memory-only and zero-LLM/Agent by default). Other external MCP clients such as `agy` connect manually to `/mcp` or `sidear mcp`.
  - `sidear replay <wav>`: pure local CLI replay (`FileReplaySource -> Core -> ASR -> CliSubtitleSink`, no HTTP server).
  - `sidear mcp`: pure `stdio` MCP server for CLI agents (`agy` / `codex`). For Streamable HTTP `/mcp`, use `sidear serve`.
  - `sidear read` / `sidear wait` / `sidear card` / `sidear speaker`: fast lazy-imported thin HTTP/SSE client commands (`src/sidear/client.py`) against a running `sidear serve` (`--server` / `--session` / `--json`, zero MCP config, per-session opt-in for any agent; `sidear wait` blocks on SSE with idle debounce; `sidear read --what md --no-cards` exports clean transcript Markdown; `sidear speaker --seg` reassigns single segments).

## Layout

- `design/architecture.md` — root single-path design, diagrams, and event contract
- `design/v1-foundation.md` — v1 foundation blueprint: 8×7 building-block matrix, L0→L3 roadmap, invariants, verified platform constraints & day-1 checks
- `design/v0.2-audio-quality-and-diarization.md` — v0.2 field-driven upgrade spec: pure-Rust AEC3, iFlytek RTASR LLM streaming diarization, onset `t_session` timeline, single-segment speaker reassignment, `sidear wait` & lazy CLI
- `src/sidear/core/` — 9 canonical `EventType`s (`TrackRole`, `UserInput`, `MediaOut`), `AudioRingBuffer`, `MediaStore`, `EventBus` + `GateRunner`, `SessionContext` + `SpeakerRegistry` + `SessionManager`, ABCs + `SidearRuntime`
- `src/sidear/sources/` — `FileReplaySource`, persistent WebSocket PCM ingest with `?role=` & JSON `eos` (`ws_ingest.py`)
- `src/sidear/processors/` — `Processor` plugins: ASR (`XfyunASRProcessor` streaming + `role_type=2` word-level diarization + idle auto-close, `DeepSeekASRProcessor` pipelined with onset `t_session`, `MockASRProcessor` with `TrackRole.QUERY` privacy), L2 3-tier bounded context (`context_window.py`), fast-track `LLMProcessor` + `notes`/`qa`/`secretary` presets (`llm.py`), streaming `TTSBackend` (`OpenAICompatTTSBackend`, `MockTTSBackend`, `ClauseSplitter`, `TTSProcessor` in `tts.py`), and read-only sandboxed slow-track `AgentProcessor` (`CodexAppServerDriver` with hermetic ephemeral `CODEX_HOME` in `agent.py`)
- `src/sidear/sinks/` — `Sink` plugins (`CliSubtitleSink`, opt-in `JsonlArchiveSink` + pure `render_markdown` in `archive.py`)
- `src/sidear/server.py` — FastAPI HTTP / SSE / WS external transport (`create_app`: sessions, `/transcript`, `/segments/{seg_id}/speaker`, `/inputs`, `/state`, `/context`, `/cards`, streaming media, `GET /api/sessions/{id}/export?format=md|json&include_cards=true|false`)
- `src/sidear/client.py` — thin async HTTP/SSE client & text/JSON renderers backing `sidear read`, `sidear wait`, `sidear card`, and `sidear speaker`
- `src/sidear/mcp_bridge.py` — `McpBridge` external Live MCP transport (`stdio` & Streamable HTTP `/mcp`, 9 session tools)
- `src/sidear/cli.py` — lazy-imported single-mechanism CLI (`ServeConfig`, `sidear serve`, `sidear replay`, `sidear mcp`, `sidear read`, `sidear wait`, `sidear card`, `sidear speaker`)
- `sidear-io/` — thin unified Rust native Audio I/O sidecar (pure-Rust `sonora` WebRTC AEC3 on `--sys` + `--mic` with `--no-aec` fallback, Linux PulseAudio/PipeWire-Pulse runtime `dlopen` with half-duplex anti-loop gate + Windows WASAPI process-excluded loopback, `WH_KEYBOARD_LL` global PTT defaulting to `F9` on Windows / `Enter` on Linux, `<25ms` interruptible `media.out` playback, crash-safe volume ducking)
- `web/` — lean Preact + TypeScript + Vite thin Web Sink (~1.5k LOC; CC Focus Mode, Ask AI `user.input`, streaming Web Audio PCM + container `media.out` playback muted by default, 1-click Export Markdown)
- `tests/` — offline pytest suite (`test_core.py`, `test_processors.py`, `test_v02_features.py`, `test_client_cli.py`, `test_l2_archive.py`, `test_l2_cognition.py`, `test_l2_agent.py`, `test_l2_cli.py`, `test_contracts.py`)

## Commands

```bash
uv sync --frozen                 # sync .venv without mutating uv.lock
uv run --frozen sidear serve     # HTTP/WS/SSE/Web Sink + /mcp (add --replay WAV for Web UI replay)
uv run --frozen sidear replay <wav> --asr mock --fast  # pure local CLI replay (no HTTP server)
uv run --frozen sidear mcp       # pure stdio MCP server (use `sidear serve` for /mcp)
uv run --frozen ruff check .     # lint
uv run --frozen ruff format --check src tests  # formatting check
uv run --frozen ty check src     # static typecheck
uv run --frozen pytest           # run offline tests
cd web && npm run lint && npm run typecheck && npm test && npm run build
cd sidear-io && cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test
```

## Security & Hygiene

- Never read, print, or commit `.env`. Copy `.env.example` for local config.
- Use `uv run --frozen ...` locally so `uv.lock` stays pinned cleanly to official PyPI.
