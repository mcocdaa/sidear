<div align="center">

# Sidear

**A sidecar for your ears — real-time multimodal audio-semantic stream core.**

[![CI](https://github.com/mcocdaa/sidear/actions/workflows/ci.yml/badge.svg)](https://github.com/mcocdaa/sidear/actions/workflows/ci.yml)
[![Python 3.12+](https://img.shields.io/badge/Python-3.12%2B-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![Web Sink](https://img.shields.io/badge/Web%20Sink-Preact%20%2B%20TS%20%2B%20Vite-673AB8?style=flat-square&logo=preact&logoColor=white)](web/)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue?style=flat-square)](LICENSE)

[**English**](README.md) · [**简体中文**](README_CN.md)

</div>

---

Sidear is a local-first, remote-capable Python stream kernel and lean Preact Web Sink for turning live or replayed audio into structured real-time subtitles, companion state cards, agent context, and outbound commentary audio — built on **one single-path event bus** with zero dual paths in core.

## Architecture: Single-Path Kernel + External Transports

Sidear separates **Core** (`AudioRingBuffer` + `MediaStore` + `EventBus` + `SessionContext` / `SpeakerRegistry` / `SessionManager` + `SidearRuntime`), **External Transports** (`server.py` HTTP/SSE/WS and `mcp_bridge.py` Live MCP over `SessionManager`), and **3 pure plugin ABCs** (`Source`, `Processor`, `Sink`).

```mermaid
flowchart LR
    SRC["Source Plugins (FileReplay / WS PCM / Live Capture)"] -->|"PCM16LE + role + audio.eos"| CORE

    subgraph CORE["Sidear Core (Python)"]
        BUF["AudioRingBuffer & MediaStore (in-memory, audio_ref / media_id)"]
        BUS["EventBus (7 groups / 9 events + GatePolicy)"]
        STATE["SessionContext / SessionManager (Speakers + State + Cards + Inputs)"]
    end

    CORE <-->|"subscribe + Gate + emit"| PROC["Processor Plugins (ASR / LLM / Agent / TTS / Audio-LLM)"]
    CORE -->|"in-process subscribe"| SINK["Sink Plugins (CLI Subtitles / Audio Out / Archive)"]
    CORE <-->|"SessionManager RPC / stream"| TRANS["External Transports (server.py HTTP/SSE/WS & McpBridge Live MCP)"]
    TRANS -->|"WS / SSE (no audio.chunk)"| WEB["Web Sink (Preact + TS, ~1.5k LOC)"]
    TRANS <-->|"stdio / Streamable HTTP /mcp"| MCP["External MCP Clients (agy / codex)"]
```

### Core Invariants

- **Honest layering, zero dual paths**: Core + External Transports (`server.py`, `McpBridge` in `src/sidear/mcp_bridge.py` — not a fake `Processor`) + 3 symmetric plugin ABCs (`Source.run(ctx)`, `Processor.on_event(ctx, event)`, `Sink.on_event(ctx, event)`) over 7 event groups / 9 canonical `EventType`s (`audio.chunk` / `audio.eos`, `transcript.delta` / `transcript.final`, `speaker.updated`, `state.patch`, `card.emit`, `media.out`, `user.input`).
- **Audio boundary, `TrackRole` & clean `audio.eos` flushing**: Raw PCM16LE inputs (default 16 kHz mono, per-track `sample_rate`) stay in `AudioRingBuffer` as `audio_ref` pointers (`{track}:{start_byte}:{end_byte}`); outbound spoken audio streams from memory-only `MediaStore`. High-frequency `audio.chunk` and `transcript.delta` events are excluded from `EventBus._log` (while still dispatched live; `audio.chunk` stays excluded from default UI WS/SSE streams and active deltas stay in `snapshot()`). `TrackRole` (`ambient` | `query`) keeps private PTT queries out of disk WAVs, transcripts, and `SpeakerRegistry`, flushing on `audio.eos` (including persistent WS JSON `{"type":"eos"}`) directly into `user.input(modality="voice")`.
- **Preemptible `media.out` & Single Playback Authority**: Utterance-level `media.out` control events (`action="play"|"stop"`, `channel`, `priority`, `replace_key`, `interrupt`, `ttl_sec`, `reply_to`) prevent TTS backlog structurally; Web UI audio playback defaults **OFF (muted)** so host loopback capture cannot feed back into ASR.
- **Explicit subscriptions & uniform gating (`GatePolicy`)**: `subscribes = ()` matches nothing; wildcard requires explicit `("*",)`. Every `Processor` runs through built-in `cooldown_ms`, `min_chars` (scoped strictly to `transcript.*`), `predicate`, and `single_flight` coalescing so slow LLM/agent plugins never pile up queues.
- **Local = C/S, strict session lookup & live composition**: Defaults to `127.0.0.1:8765` (switch to a remote Sidear host with zero core forks). Unknown `session_id` strictly returns HTTP `404` / WS close `4404` (`ValueError` in `McpBridge`); `SessionManager` owns attached `SidearRuntime` lifecycles and `SidearRuntime` supports live `attach_*` / `detach_*` plugin composition.
- **Track-isolated speakers with retroactive merge/unmerge**: Speakers on `ambient` tracks start track-prefixed (`mic:spk_1`, `sys:spk_1`, `file:spk_1`) with a unified 8-color palette and can be renamed, merged, or unmerged (`merge_into: ""`) via `speaker.updated`, retroactively updating all subtitle history.

See [design/architecture.md](design/architecture.md) for the single-path kernel specification and [design/v1-foundation.md](design/v1-foundation.md) for the v1 building-block blueprint, L0→L3 roadmap, and verified platform constraints.

---

## Scenarios Powered by the Same Bus

- **Accessible Live CC Captions**: High-contrast, low-latency, ARIA-live closed captions with distraction-free **CC Focus Mode**, track badges, and inline retroactive speaker rename/merge/unmerge.
- **Interviewer Copilot (`agy` / `codex` Live MCP)**: Connect terminal CLI agents via `McpBridge` (`stdio` or Streamable HTTP `/mcp`) in a **read-only sandbox** to inspect live transcripts and context docs, maintain a rolling rubric via `state.patch`, and push follow-up prompts via `card.emit`.
- **Live Jargon & Term Cards**: Attach a lightweight BYO fast-LLM `Processor` gated by `GatePolicy` to pop up concise glossary cards alongside live discussion without queue pileups.
- **"Football Commentary" TTS Audio Mode**: Chain a commentary `LLMProcessor` and `TTSProcessor` emitting `media.out` to an independent `AudioOutSink` audio channel.
- **Native Audio-LLM Ready**: Because `audio.chunk` carries `audio_ref` pointers into `AudioRingBuffer`, a future `AudioLLMProcessor` subscribes directly to raw audio on the exact same bus — no ASR-vs-AudioLLM split in core.

---

## Current Scope (v0 + L0) vs. Roadmap (L1–L3)

Sidear builds strictly bottom-up: **v0 + L0** locks the minimal single-path kernel, interactive `user.input`, `TrackRole` privacy boundary, progressive `MediaStore`, and HTTP/MCP parity before layering OS audio I/O (L1), universal cognition + TTS (L2), and thin scenario presets (L3).

| Layer | Implemented Now (v0 + L0) | Roadmap (L1–L3 — zero core forks) |
|---|---|---|
| **Core** | `AudioRingBuffer` (memory-only default, per-track `TrackRole` & `sample_rate`, private `query` skips WAV), progressive memory-only `MediaStore`, `EventBus` (9 canonical events, `_log` excludes `audio.chunk`/`transcript.delta`, explicit `("*",)` wildcard, bounded UI streams, atomic `seq`) + `GatePolicy`, `SessionContext` (`inputs`, `t_session`, `Card.reply_to`, `MediaOut`) + `SpeakerRegistry` + `SessionManager` (runtime ownership), live attach/detach `SidearRuntime` | Thin declarative preset loader outside `core/` |
| **External Transports** | `server.py` (FastAPI HTTP/SSE/WS: sessions CRUD, `/inputs`, `/state/{ns}`, `/context/{name}`, progressive `/media/{id}`, `/media/stop`, persistent `?role=` WS; strict `404`/`4404`), `McpBridge` (`src/sidear/mcp_bridge.py`, Live MCP via `stdio` or `/mcp` with 9 session tools) | Authenticated remote gateway (external proxy) |
| **Sources** | `FileReplaySource` (off-thread WAV replay + `audio.eos`), persistent WebSocket binary PCM16LE ingest (`/ws/sessions/{id}/audio/{track}?role=ambient\|query` + JSON `{"type":"eos"}`) | Native host thin sidecar `sidear-io` (L1: Windows WASAPI process-excluded loopback + `WH_KEYBOARD_LL` global PTT + interruptible playback; later macOS `CATapDescription` & Linux PipeWire) |
| **Processors** | `DeepSeekASRProcessor` (BYO DeepSeek ASR API, per-track RMS VAD, `TrackRole.QUERY` EOS-only privacy flush), `MockASRProcessor` (offline deterministic ASR + `query` support) | L1: `Silero VAD` (32ms) + streaming WS ASR (Soniox / Doubao SAUC / local Sherpa-ONNX); L2: 1 composable streaming `LLMProcessor`, managed read-only `AgentProcessor` (`codex`/`agy`), streaming `TTSBackend`; L3: specialist `AudioLLMProcessor` |
| **Sinks & Web UI** | `CliSubtitleSink` (ANSI terminal CC) + lean **Preact + TypeScript + Vite Web Sink** (`web/`, ~1.5k LOC: Live CC Captions, CC Focus Mode, speaker rename/merge/unmerge, IME-safe "Ask AI" `user.input`, preemptible `media.out` ticker with Web Audio muted by default) | `AudioOutSink` (in-process/sidecar interruptible audio), opt-in `JsonlArchiveSink` + `/export?format=md\|json` (Markdown / [MeetFlow](https://github.com/mcocdaa/MeetFlow)) |

---

## Quick Start (BYO API)

### Prerequisites

- **Python 3.12+** and [`uv`](https://docs.astral.sh/uv/)
- **Node.js 22+** (only needed to build or develop the Web Sink under `web/`)
- Optional BYO API key (`DEEPSEEK_API_KEY` for live DeepSeek ASR; offline tests and `--asr mock` require no API keys)

### 1. Install & Configure

```bash
git clone https://github.com/mcocdaa/sidear.git
cd sidear

uv sync --frozen
cp .env.example .env
# Edit .env and set DEEPSEEK_API_KEY=... (never commit .env)
```

Build the lean Preact Web Sink UI so FastAPI serves it directly at `/`:

```bash
cd web && npm install && npm run build && cd ..
```

### 2. Run Sidear

> Tip: Use `uv run --frozen ...` locally to run against the locked environment without re-resolving `uv.lock`.

```bash
# 1. Start the single HTTP / SSE / WS + Web Sink + Streamable HTTP /mcp server (http://127.0.0.1:8765)
uv run --frozen sidear serve

#    Or replay a WAV file through the same live Web UI + /mcp server (add --asr mock --fast for offline)
uv run --frozen sidear serve --replay path/to/audio.wav

# 2. Pure local CLI replay (FileReplaySource -> Core -> ASR -> CliSubtitleSink, no HTTP server)
uv run --frozen sidear replay path/to/audio.wav --asr mock --fast

# 3. Pure stdio Live MCP server for CLI agents (agy / codex); for Streamable HTTP /mcp, use `sidear serve`
uv run --frozen sidear mcp
```

| Command | Role | Options |
|---|---|---|
| `sidear serve` | Single HTTP/WS/SSE/Web Sink + Streamable HTTP `/mcp` server (also supports live Web UI replay) | `[--host 127.0.0.1] [--port 8765] [--session default] [--asr auto\|deepseek\|mock\|none] [--replay WAV] [--fast] [--hold/--no-hold] [--track file] [--chunk-ms 500] [--record DIR] [--no-mcp] [--no-cli-sink] [--no-deltas] [--context KEY=PATH]` |
| `sidear replay <wav>` | Pure local CLI replay (no HTTP server) | `[--asr deepseek\|mock] [--fast\|--realtime] [--track file] [--chunk-ms 500] [--record DIR] [--session default] [--no-deltas] [--context KEY=PATH]` |
| `sidear mcp` | Pure `stdio` MCP server for CLI agents (`agy` / `codex`) | `[--session default] [--replay WAV] [--asr deepseek\|mock] [--fast] [--context KEY=PATH]` |

For frontend development with hot reload (`http://localhost:5173`, proxying `/api` and `/ws` to `127.0.0.1:8765`):

```bash
cd web && npm run dev
```

### 3. Verify Offline (No API Keys Required)

```bash
uv run --frozen ruff check .
uv run --frozen pytest
cd web && npm run typecheck && npm test && npm run build
```

---

## Wire Contract (HTTP / SSE / WebSocket / MCP)

Default local endpoint: `http://127.0.0.1:8765`. Unknown `session_id` returns **HTTP `404`** on REST/SSE endpoints and closes WebSockets with code **`4404`**.

| Endpoint | Purpose |
|---|---|
| `GET /api/health` | Health & version check |
| `GET / POST /api/sessions`, `DELETE /api/sessions/{session_id}` | List, create (`201`, `409` on duplicate), or close & remove a managed session (stopping its attached runtime) |
| `GET /api/sessions/{session_id}/snapshot` | Frozen snapshot: `{session_id, last_seq, speakers, segments, states, cards, inputs}` (expired TTL cards pruned) |
| `WS /ws/sessions/{session_id}/events?since_seq=0` | Real-time semantic JSON event stream (`audio.chunk` excluded by default) |
| `GET /api/sessions/{session_id}/events?since_seq=0` | SSE fallback event stream (`text/event-stream`, `audio.chunk` excluded by default) |
| `WS /ws/sessions/{session_id}/audio/{track}?role=ambient\|query` | Persistent binary PCM16LE audio ingest (`1008` invalid role, `1003` invalid text; JSON `{"type":"eos"}` flushes without closing WS; disconnect emits `audio.eos` when unread bytes exist) |
| `POST /api/sessions/{session_id}/inputs` | Submit interactive operator text/voice prompt `{text, modality?, target?, reply_to?}` -> emits `user.input` |
| `POST /api/sessions/{session_id}/state/{namespace}` | Patch or replace rolling state `{patch, mode?, source?}` -> emits `state.patch` |
| `PUT / DELETE /api/sessions/{session_id}/context/{name}` | Attach/update (`{content}`) or remove a session context document (resume, JD, slides, playbook) |
| `POST /api/sessions/{session_id}/speakers/{speaker_id}` | Rename, set/clear `role`, set `color`, or merge/unmerge (`merge_into`) -> emits `speaker.updated` |
| `POST /api/sessions/{session_id}/cards` | Push or upsert (optional `card_id`, `reply_to`) a transient companion card -> emits `card.emit` |
| `GET /api/sessions/{session_id}/media/{media_id}` | Progressive audio stream from memory-only `MediaStore` (`Cache-Control: no-store`, `X-Sidear-Channel`, optional `X-Sidear-Sample-Rate`) |
| `POST /api/sessions/{session_id}/media/stop` | Cancel active `MediaStore` streams & emit barge-in `media.out(action="stop")` (`{channel?, media_id?}`) |
| `POST /mcp` (Streamable HTTP via `sidear serve`, or `sidear mcp` stdio) | `McpBridge` 9 Live MCP tools: `session_get_transcript` (`since_seq`, `query`), `session_get_speakers`, `session_get_state`, `session_get_context`, `session_get_inputs`, `session_patch_state`, `session_emit_card` (`reply_to`), `session_update_speaker`, `session_emit_media` |

---

## Privacy & Security Defaults

- **Memory-only audio & private `query` tracks by default**: `AudioRingBuffer` and `MediaStore` discard all audio on session close; `--record` disk WAV recording is strictly opt-in and skips `TrackRole.QUERY` (private PTT) tracks by default.
- **Single Playback Authority**: Web UI `media.out` audio playback defaults **OFF (muted)** to prevent accidental `TTS -> system loopback -> ASR` feedback loops when a host loopback capture sidecar is active.
- **Read-only agent sandbox**: Live spoken audio is untrusted input. External CLI agents (`agy`, `codex`) bridged via `McpBridge` must run in a read-only sandbox with a strict tool allowlist to prevent prompt injection from modifying local files or running destructive commands.
- **Localhost binding by default**: Binds to `127.0.0.1` unless explicitly configured otherwise.

Read [SECURITY.md](SECURITY.md) for the full threat model and vulnerability reporting process.

---

## Documentation & License

- [design/architecture.md](design/architecture.md) — Root single-path architecture design and event schemas
- [design/v1-foundation.md](design/v1-foundation.md) — v1 foundation blueprint: 8×7 building blocks, L0→L3 roadmap, invariants & verified platform constraints
- [AGENTS.md](AGENTS.md) — Core invariants and repository map for developers & coding agents
- [CONTRIBUTING.md](CONTRIBUTING.md) — Contribution guidelines and verification gates
- [SECURITY.md](SECURITY.md) — Audio privacy, read-only agent sandbox policy, and vulnerability reporting
- [LICENSE](LICENSE) — Released under the MIT License
