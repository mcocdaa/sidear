# Sidear

Sidear (an ear sidecar) is a local-first, remote-capable **real-time audio-semantic stream kernel**.

## Core Invariants (Single-Path Kernel)

Separate **User Design** from **AI Design**: treat [design/user-design.md](design/user-design.md) as the persistent product, UX, and principles anchor (never silently overwritten or diluted by AI; user-requested changes are tracked cleanly in Git history), and see [design/README.md](design/README.md) for the full map of active AI-derived specs and archived history.

Follow [the server extension boundaries](design/server-boundaries.md). Keep provider selection in composition, access decisions in policy, and persistence behind replaceable stores. For structural or public contract changes, write the design first and commit the implementation, documentation and contract tests together. Test doubles stay in tests. Use explicit offline mode for demos. Keep one canonical configuration and migrate callers together. Remove superseded arguments, aliases and implicit selection.

Keep the kernel and clients provider-independent. Add business features only for an explicit use case and place each policy in its owning plugin. A disabled plugin must require no imports, models, credentials, or network calls. Use the ASR catalog for help and the session's declared mode for display.

Read [design/user-design.md](design/user-design.md) for user-mandated product/UX anchors, [design/architecture.md](design/architecture.md) for the single-path kernel contract, [design/app-api.md](design/app-api.md) and [design/desktop-client.md](design/desktop-client.md) for multi-client session/pairing/host contracts, and [design/v1-foundation.md](design/v1-foundation.md) for the v1 building-block blueprint, L0→L3 roadmap, non-negotiable invariants (Single Playback Authority, `ambient`/`query` boundary, `MediaStore` preemption, read-only agent sandbox), and verified platform constraints before modifying architecture or adding capabilities.

- **Honest layering, zero dual paths, no fake inheritance**:
  - **Core** (`src/sidear/core/`): `AudioRingBuffer`, `MediaStore`, `EventBus` + `GateRunner`, `SessionContext` / `SpeakerRegistry` / `SessionManager`, `SidearRuntime`.
  - **External Transports** over `SessionManager`: `src/sidear/server.py` (FastAPI HTTP / SSE / WS) and `src/sidear/mcp_bridge.py` (`McpBridge` Live MCP over stdio / `/mcp`, 9 tools — **NOT** a `Processor` subclass).
  - **3 pure plugin ABCs** (`src/sidear/core/base.py`): `Source`, `Processor`, `Sink` — symmetric on `SessionContext` (`Source.run(ctx)`, `Processor.on_event(ctx, event)`, `Sink.on_event(ctx, event)`).
- **Audio boundary, `TrackRole` & `audio.eos`**:
  - Raw PCM16LE inputs (default 16 kHz mono, per-track `sample_rate`) stay in `AudioRingBuffer` (memory-only by default; opt-in disk WAV only). `TrackRole` (`ambient` | `query`) isolates private PTT queries: `query` tracks skip disk WAV recording by default, never pollute `transcript.*` or `SpeakerRegistry`, and flush on `audio.eos` into `user.input(modality="voice")`.
  - High-frequency `audio.chunk` carries `audio_ref` pointers (`{track}:{start_byte}:{end_byte}`) as **ephemeral live dispatches** — excluded from `EventBus._log` and default UI WS/SSE streams (`include_audio=False`, bounded `max_queue=512`). `transcript.delta` is also excluded from `EventBus._log` (still dispatched live to subscribers & WS/SSE; active non-final segments stay in `snapshot()`).
  - Track end-of-stream emits `audio.eos` (`await ctx.end_track(track)`) from `FileReplaySource`, persistent `ws_ingest` JSON `{"type":"eos"}` frames, or active-writer WS disconnect (when `bytes_since_eos > 0`; `ws_ingest.py` maintains a per-`(ctx, track)` single-active-writer guard so stale zombie sockets never emit `audio.eos` onto a newer live connection).
  - Preemptible outbound audio uses utterance-level `media.out` control events (`action="play"|"stop"`, `channel`, `priority`, `replace_key`, `interrupt`, `ttl_sec`, `reply_to`) backed by memory-only streaming `MediaStore` (`GET /api/sessions/{id}/media/{media_id}`); Web UI audio playback defaults **OFF (muted)** for Single Playback Authority.
- **Explicit subscriptions & uniform gating**:
  - `subscribes = ()` matches **nothing**; wildcard requires explicit `("*",)`.
  - Every `Processor` is scheduled through `GatePolicy` (`cooldown_ms`, `single_flight`, `min_chars` scoped strictly to `transcript.*`, `predicate`).
- **Strict session lookup, state contract & live composition**:
  - `SessionManager` uses explicit `create()` / `get()` (rejects duplicate distinct `register()`), owns attached `SidearRuntime` lifecycles (`attach_runtime` / `close_session`); unknown `session_id` returns HTTP `404`, closes WS with `4404`, and raises `ValueError` in `McpBridge` (never silently spawns dead sessions).
  - `SessionContext.snapshot()` returns `{session_id, last_seq, speakers, segments, states, cards, inputs}` (TTL-expired cards pruned; segments carry `seq` and session-relative `t_session`).
  - **Unified fault alerting (zero new `EventType`)**: fault monitors reuse `card.emit` with deterministic `card_id`s (`alert-io-<track>` from `sidear-io`, `alert-asr-<proc_id>` from `health.py`, `alert-xfyun-<track>` & 15s `alert-xfyun-reset-<track>` reconnect warning from `xfyun-asr`) and auto-clear on recovery by re-emitting the same `card_id` with `ttl_sec=0`.
  - `speaker_id` is track-prefixed (`mic:spk_1`, `sys:spk_1`, `file:spk_1`), updated/merged/unmerged (`merge_into=""`) retroactively via `SessionContext.update_speaker()` -> `speaker.updated`, or reassigned per individual segment via `SessionContext.reassign_segment_speaker()` -> `speaker.updated(seg_id=...)` (exposed over HTTP, `sidear speaker --seg`, Web UI, and `McpBridge.session_update_speaker(seg_id=...)`), with unified 8-color `SPEAKER_PALETTE`. Finalized segments drop late `transcript.delta` at the kernel boundary (no `seq` commit, log append, or broadcast), and `get_segments()` / `snapshot()["segments"]` sort chronologically by speech-onset `(t_session, seq)`.
  - `SidearRuntime` starts processors/sinks before wiring subscriptions, supports live `attach_*` / `detach_*` / `list_plugins()`, and shuts down cleanly in strict order: sources -> `flush_all()` -> `bus.drain()` -> `bus.stop()` -> processors/sinks -> `media.close()` & `audio.close()`.
- **Single-mechanism CLI**:
  - `sidear serve`: the sole HTTP/WS/SSE/Web Sink + Streamable HTTP `/mcp` server (accepts `--asr qwen|xfyun|deepseek|deepseek-diarized|mock|none` — `--asr deepseek-diarized` (`LocalSpeakerTurns` + `DeepSeekASRProcessor`) is the default for every audio command. Missing dependencies or credentials fail startup; `--replay WAV` for live Web UI + `/mcp` replay; opt-in L2 flags `--archive DIR`, `--llm notes|qa|secretary`, `--tts none|openai|mock`, `--agent codex` with hermetic isolated `CODEX_HOME`, `--agent-prompt TEXT_OR_FILE` supporting `@path/to/file`, and repeatable `--plugin SPEC`; memory-only and zero-LLM/Agent by default). Other external MCP clients such as `agy` connect manually to `/mcp` or `sidear mcp`.
  - `sidear replay <wav>`: pure local CLI replay (`FileReplaySource -> Core -> ASR -> CliSubtitleSink`, no HTTP server).
  - `sidear mcp`: pure `stdio` MCP server for CLI agents (`agy` / `codex`). For Streamable HTTP `/mcp`, use `sidear serve`.
  - `sidear read` / `sidear wait` / `sidear card` / `sidear speaker` / `sidear pair` / `sidear help`: fast lazy-imported thin HTTP/SSE client and pairing management commands (`src/sidear/client.py`) against a running `sidear serve` (`--server` / `--session` / `--json`, zero MCP config, per-session opt-in for any agent; `format_transcript` includes `seg=<seg_id>` per line; `sidear wait` blocks on SSE with idle debounce; `sidear read --what md --no-cards` exports clean transcript Markdown; `sidear speaker --seg` reassigns single segments; `sidear pair` issues/lists/revokes desktop & viewer codes).

## Layout

- **Design (`design/`)**:
  - `design/user-design.md` — **User Design anchor** (persistent product/UX/principles baseline; Git-tracked on user edits)
  - `design/README.md` — repository documentation & layout index
  - `design/architecture.md` — root single-path kernel design, diagrams, and event contract
  - `design/server-boundaries.md` — service extension boundaries, single-path wiring, plugins, and Qwen 3.1 streaming ASR
  - `design/app-api.md` — shared desktop/mobile/CLI session, quality, diagnostics, and pairing API contract
  - `design/desktop-client.md` — client three-layer architecture (`sidear-io` / `desktop` / `web`) and local build limits
  - `design/v1-foundation.md` — v1 foundation blueprint: 8×7 building-block matrix, L0→L3 roadmap, invariants & platform constraints
  - `design/archive/` — completed historical specs (`client-server-proposal.md`, `v0.2-audio-quality-and-diarization.md`, `v0.3-reliability-and-hardening.md`)
- **Python Server, Kernel & CLI (`src/sidear/`)**:
  - `src/sidear/core/` — 9 canonical `EventType`s (`TrackRole`, `UserInput`, `MediaOut`), `AudioRingBuffer`, `MediaStore`, `EventBus` + `GateRunner` (task reset on cancel), `SessionContext` + `SpeakerRegistry` + `SessionManager`, ABCs + `SidearRuntime`
  - `src/sidear/composition.py` and `providers.py` — application wiring, `ServeConfig`, provider catalog and shared transcription factory
  - `src/sidear/app_sessions.py` and `access.py` — app session orchestration and request, stream and snapshot access policy
  - `src/sidear/pairing.py` and `incident_store.py` — revocable pairing and incident storage contracts with default in-memory and local implementations
  - `src/sidear/quality.py`, `diagnostics.py`, `health.py`, and `streams.py` — per-track quality, per-session consent diagnostics, universal ASR health monitor (`alert-asr-<proc_id>`), and stream wait/cancellation helpers
  - `src/sidear/sources/` — `FileReplaySource`, persistent WebSocket PCM ingest with `?role=`, JSON `eos`, and per-`(ctx, track)` single-active-writer guard (`ws_ingest.py`)
  - `src/sidear/processors/` — `Processor` plugins: ASR (`QwenASRProcessor` + `QwenStream` for explicit `--asr qwen` with local speaker labels, `DeepSeekASRProcessor` pipelined with onset `t_session` + `LocalSpeakerTurns` in `speaker_turns.py` for primary local-diarized `--asr deepseek-diarized`, `XfyunASRProcessor` streaming + `role_type=2` word-level diarization + idle auto-close + send/liveness timeouts + exponential backoff + `XFYUN_VAD_RMS` + native fault/reconnect alerts, `MockASRProcessor` with `TrackRole.QUERY` privacy), optional local glossary suggestions (`glossary.py`), L2 3-tier bounded context (`context_window.py`), fast-track `LLMProcessor` + `notes`/`qa`/`secretary` presets (`llm.py`), streaming `TTSBackend` (`OpenAICompatTTSBackend`, `MockTTSBackend`, `ClauseSplitter`, `TTSProcessor` in `tts.py`), and read-only sandboxed slow-track `AgentProcessor` (`CodexAppServerDriver` with hermetic ephemeral `CODEX_HOME` in `agent.py`)
  - `src/sidear/sinks/` — `Sink` plugins (`CliSubtitleSink`, opt-in `JsonlArchiveSink` + pure `render_markdown` in `archive.py`)
  - `src/sidear/server.py`, `mcp_bridge.py`, `client.py`, and `cli.py` — FastAPI HTTP/SSE/WS transport, `McpBridge` Live MCP (`stdio` & `/mcp`, 9 tools), thin async HTTP/SSE client, and lazy-imported CLI
- **Native Capture, Desktop Host & Shared Web UI**:
  - `sidear-io/` — thin unified Rust native Audio I/O library (`sidear_io`) + CLI sidecar (pure-Rust `sonora` WebRTC AEC3 on `--sys` + `--mic` with `has_clock_drift` & `--no-aec` fallback; Windows WASAPI process-excluded loopback + 6-code capture recovery + default-device-change listener + best-effort `StreamOption::Raw`; Linux PulseAudio/PipeWire-Pulse runtime `dlopen` with reopen loop & half-duplex anti-loop gate; WS connect/send timeouts + Ping-first loop + bounded PTT EOS + `alert-io-<track>` fault/auto-clear cards; `WH_KEYBOARD_LL` global PTT defaulting to `F9` on Windows / `Enter` on Linux; `<25ms` interruptible `media.out` playback; crash-safe volume ducking)
  - `desktop/` — unified Tauri v2 desktop host (`src-tauri/src/{lib,settings,main}.rs`) embedding `web/dist` and `sidear_io` with system tray, origin-bound native Bearer auth, and generation-guarded event forwarding (see [desktop/README.md](desktop/README.md))
  - `web/` — shared Preact + TypeScript + Vite Web Sink (`src/main.tsx`, `src/styles.css`, `src/components/`, `src/lib/`, `src/state/`, `scripts/check-ui.mjs`; live liquid-fill SVG source meters, single Settings drawer, CC Focus Mode, always-visible top fault alert banner, `(t_session, seq)` live sorting, live `seg_id` sync & single-segment reassign, Codex-style conversational AI rail, muted-by-default streaming Web Audio playback, 1-click Export Markdown)
- **Deploy, Benchmarks, Examples & Tests**:
  - `deploy/` — Linux Docker image, `compose.yaml`, offline `smoke.py`, and deployment guide ([deploy/README.md](deploy/README.md))
  - `benchmarks/` — offline local speaker regression script & baseline results ([benchmarks/README.md](benchmarks/README.md))
  - `examples/` — optional local session glossary sample (`math-glossary.json`)
  - `tests/` — offline pytest suite (`test_core.py`, `test_processors.py`, `test_deepseek_diarized.py`, `test_qwen_asr.py`, `test_local_speaker_turns.py`, `test_glossary.py`, `test_app_sessions.py`, `test_server_boundaries.py`, `test_v02_features.py`, `test_v03_hardening.py`, `test_client_cli.py`, `test_cli_help.py`, `test_l2_archive.py`, `test_l2_cognition.py`, `test_l2_agent.py`, `test_l2_cli.py`, `test_contracts.py`)

## Commands

Run Cargo from inside this checkout so the [shared build settings](.cargo/config.toml) apply to both Rust projects. On a shared development machine, run large builds sequentially across worktrees. If memory is tight, use `--jobs 1` and run focused tests first. See [local build limits](design/desktop-client.md#多端本机构建).

```bash
uv sync --frozen                 # sync .venv without mutating uv.lock
uv run --frozen --extra speakers sidear serve     # HTTP/WS/SSE/Web Sink + /mcp (add --replay WAV for Web UI replay)
uv run --frozen sidear replay <wav> --asr mock --fast  # pure local CLI replay (no HTTP server)
uv run --frozen sidear mcp       # pure stdio MCP server (use `sidear serve` for /mcp)
uv run --frozen ruff check .     # lint
uv run --frozen ruff format --check src tests  # formatting check
uv run --frozen ty check src     # static typecheck
uv run --frozen pytest           # run offline tests
cd web && npm run lint && npm run typecheck && npm test && npm run build
cd sidear-io && cargo fmt --check && cargo clippy --locked --all-targets -- -D warnings && cargo test --locked
cd desktop/src-tauri && cargo fmt --check && cargo clippy --locked --all-targets -- -D warnings && cargo test --locked
```

## Security & Hygiene

- Never read, print, or commit `.env`. Copy `.env.example` for local config.
- Use `uv run --frozen ...` locally so `uv.lock` stays pinned cleanly to official PyPI.
