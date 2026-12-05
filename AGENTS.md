# Sidear

Sidear (an ear sidecar) is a local-first, remote-capable **real-time audio-semantic stream kernel**.

## Core Invariants (Single-Path Kernel)

Read [design/architecture.md](design/architecture.md) before modifying architecture or adding capabilities.

- **Honest layering, zero dual paths, no fake inheritance**:
  - **Core** (`src/sidear/core/`): `AudioRingBuffer`, `EventBus` + `GateRunner`, `SessionContext` / `SpeakerRegistry` / `SessionManager`, `SidearRuntime`.
  - **External Transports** over `SessionManager`: `src/sidear/server.py` (FastAPI HTTP / SSE / WS) and `src/sidear/mcp_bridge.py` (`McpBridge` Live MCP over stdio / `/mcp` — **NOT** a `Processor` subclass).
  - **3 pure plugin ABCs** (`src/sidear/core/base.py`): `Source`, `Processor`, `Sink` — symmetric on `SessionContext` (`Source.run(ctx)`, `Processor.on_event(ctx, event)`, `Sink.on_event(ctx, event)`).
- **Audio boundary & `audio.eos`**:
  - Raw 16 kHz mono PCM16LE stays in `AudioRingBuffer` (memory-only by default; opt-in disk WAV only).
  - High-frequency `audio.chunk` carries `audio_ref` pointers (`{track}:{start_byte}:{end_byte}`) as **ephemeral live dispatches** — excluded from `EventBus._log` and default UI WS/SSE streams (`include_audio=False`, bounded `max_queue=512`) so transcripts/cards are never evicted or flooded.
  - Track end-of-stream emits `audio.eos` (`await ctx.end_track(track)`) from `FileReplaySource` and `ws_ingest` disconnect so ASR flushes trailing speech cleanly.
- **Explicit subscriptions & uniform gating**:
  - `subscribes = ()` matches **nothing**; wildcard requires explicit `("*",)`.
  - Every `Processor` is scheduled through `GatePolicy` (`cooldown_ms`, `single_flight`, `min_chars`, `predicate`).
- **Strict session lookup & state contract**:
  - `SessionManager` uses explicit `create()` / `get()`; unknown `session_id` returns HTTP `404`, closes WS with `4404`, and raises `ValueError` in `McpBridge` (never silently spawns dead sessions).
  - `SessionContext.snapshot()` returns `{session_id, last_seq, speakers, segments, states, cards}` (TTL-expired cards pruned).
  - `speaker_id` is track-prefixed (`mic:spk_1`, `sys:spk_1`, `file:spk_1`), updated/merged/unmerged (`merge_into=""`) retroactively via `SessionContext.update_speaker()` -> `speaker.updated`, with unified 8-color `SPEAKER_PALETTE`. Finalized segments drop late `transcript.delta` at the kernel boundary (no `seq` commit, log append, or broadcast).
  - `SidearRuntime.stop()` shuts down cleanly in strict order: sources -> `flush_all()` -> `bus.drain()` -> `bus.stop()` -> processors/sinks -> `audio.close()`.
- **Single-mechanism CLI**:
  - `sidear serve`: the sole HTTP/WS/SSE/Web Sink + Streamable HTTP `/mcp` server (accepts `--replay WAV` for live Web UI + `/mcp` replay).
  - `sidear replay <wav>`: pure local CLI replay (`FileReplaySource -> Core -> ASR -> CliSubtitleSink`, no HTTP server).
  - `sidear mcp`: pure `stdio` MCP server for CLI agents (`agy` / `codex`). For Streamable HTTP `/mcp`, use `sidear serve`.

## Layout

- `design/architecture.md` — root single-path design, diagrams, and event contract
- `src/sidear/core/` — 8 canonical `EventType`s, `AudioRingBuffer`, `EventBus` + `GateRunner`, `SessionContext` + `SpeakerRegistry` + `SessionManager`, ABCs + `SidearRuntime`
- `src/sidear/sources/` — `FileReplaySource`, WebSocket PCM ingest (`ws_ingest.py`)
- `src/sidear/processors/` — `Processor` plugins (`DeepSeekASRProcessor`, `MockASRProcessor`)
- `src/sidear/sinks/` — `Sink` plugins (`CliSubtitleSink`)
- `src/sidear/server.py` — FastAPI HTTP / SSE / WS external transport (`create_app`)
- `src/sidear/mcp_bridge.py` — `McpBridge` external Live MCP transport (`stdio` & Streamable HTTP `/mcp`)
- `src/sidear/cli.py` — single-mechanism CLI (`sidear serve [--replay WAV]`, `sidear replay <wav>`, `sidear mcp`)
- `web/` — lean Preact + TypeScript + Vite thin Web Sink (<1,000 LOC)
- `tests/` — offline pytest suite (`test_core.py`, `test_processors.py`)

## Commands

```bash
uv sync --frozen                 # sync .venv without mutating uv.lock
uv run --frozen sidear serve     # HTTP/WS/SSE/Web Sink + /mcp (add --replay WAV for Web UI replay)
uv run --frozen sidear replay <wav> --asr mock --fast  # pure local CLI replay (no HTTP server)
uv run --frozen sidear mcp       # pure stdio MCP server (use `sidear serve` for /mcp)
uv run --frozen pytest           # run offline tests
uv run --frozen ruff check .     # lint
cd web && npm run typecheck && npm run build
```

## Security & Hygiene

- Never read, print, or commit `.env`. Copy `.env.example` for local config.
- Use `uv run --frozen ...` locally so `uv.lock` stays pinned cleanly to official PyPI.
