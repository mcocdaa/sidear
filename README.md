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

Sidear separates **Core** (`AudioRingBuffer` + `EventBus` + `SessionContext` / `SpeakerRegistry` / `SessionManager` + `SidearRuntime`), **External Transports** (`server.py` HTTP/SSE/WS and `mcp_bridge.py` Live MCP over `SessionManager`), and **3 pure plugin ABCs** (`Source`, `Processor`, `Sink`).

```mermaid
flowchart LR
    SRC["Source Plugins (FileReplay / WS PCM / Live Capture)"] -->|"PCM16LE 16kHz + audio.eos"| CORE

    subgraph CORE["Sidear Core (Python)"]
        BUF["AudioRingBuffer (in-memory, audio_ref)"]
        BUS["EventBus (6 event groups + GatePolicy)"]
        STATE["SessionContext / SessionManager (Speakers + State + Cards)"]
    end

    CORE <-->|"subscribe + Gate + emit"| PROC["Processor Plugins (ASR / LLM / Agent / TTS / Audio-LLM)"]
    CORE -->|"in-process subscribe"| SINK["Sink Plugins (CLI Subtitles / Audio Out / Archive)"]
    CORE <-->|"SessionManager RPC / stream"| TRANS["External Transports (server.py HTTP/SSE/WS & McpBridge Live MCP)"]
    TRANS -->|"read-only WS / SSE"| WEB["Web Sink (Preact + TS, <1k LOC)"]
    TRANS <-->|"stdio / Streamable HTTP /mcp"| MCP["External MCP Clients (agy / codex)"]
```

### Core Invariants

- **Honest layering, zero dual paths**: Core + External Transports (`server.py`, `McpBridge` in `src/sidear/mcp_bridge.py` — not a fake `Processor`) + 3 symmetric plugin ABCs (`Source.run(ctx)`, `Processor.on_event(ctx, event)`, `Sink.on_event(ctx, event)`) over 6 event groups (`audio.chunk` / `audio.eos`, `transcript.delta` / `transcript.final`, `speaker.updated`, `state.patch`, `card.emit`, `media.out`).
- **Ephemeral `audio.chunk` + clean `audio.eos` flushing**: Raw 16 kHz mono PCM16LE stays in `AudioRingBuffer` as `audio_ref` pointers (`{track}:{start_byte}:{end_byte}`). High-frequency `audio.chunk` events are ephemeral live dispatches — excluded from semantic log history and default UI WS/SSE streams so transcripts/cards are never evicted or flooded. `FileReplaySource` and `ws_ingest` disconnect emit `audio.eos` so ASR immediately flushes trailing speech.
- **Explicit subscriptions & uniform gating (`GatePolicy`)**: `subscribes = ()` matches nothing; wildcard requires explicit `("*",)`. Every `Processor` runs through built-in `cooldown_ms`, `min_chars`, `predicate`, and `single_flight` coalescing so slow LLM/agent plugins never pile up queues.
- **Local = C/S + strict v0 session lookup**: Defaults to `127.0.0.1:8765` (switch to a remote Sidear host with zero core forks). Unknown `session_id` strictly returns HTTP `404` / WS close `4404` (and `ValueError` in `McpBridge`) instead of silently spawning dead sessions.
- **Track-isolated speakers with retroactive merge/unmerge**: Speakers start track-prefixed (`mic:spk_1`, `sys:spk_1`, `file:spk_1`) with a unified 8-color palette and can be renamed, merged, or unmerged (`merge_into: ""`) via `speaker.updated`, retroactively updating all subtitle history.

See [design/architecture.md](design/architecture.md) for the full specification and sequence diagram.

---

## Scenarios Powered by the Same Bus

- **Accessible Live CC Captions**: High-contrast, low-latency, ARIA-live closed captions with distraction-free **CC Focus Mode**, track badges, and inline retroactive speaker rename/merge/unmerge.
- **Interviewer Copilot (`agy` / `codex` Live MCP)**: Connect terminal CLI agents via `McpBridge` (`stdio` or Streamable HTTP `/mcp`) in a **read-only sandbox** to inspect live transcripts and context docs, maintain a rolling rubric via `state.patch`, and push follow-up prompts via `card.emit`.
- **Live Jargon & Term Cards**: Attach a lightweight BYO fast-LLM `Processor` gated by `GatePolicy` to pop up concise glossary cards alongside live discussion without queue pileups.
- **"Football Commentary" TTS Audio Mode**: Chain a commentary `LLMProcessor` and `TTSProcessor` emitting `media.out` to an independent `AudioOutSink` audio channel.
- **Native Audio-LLM Ready**: Because `audio.chunk` carries `audio_ref` pointers into `AudioRingBuffer`, a future `AudioLLMProcessor` subscribes directly to raw audio on the exact same bus — no ASR-vs-AudioLLM split in core.

---

## v0 Scope vs. Roadmap Plugins

Sidear intentionally keeps **v0** focused on a clean, frozen single-path spine before adding domain-heavy plugins.

| Layer | Implemented in v0 | Roadmap (Post-v0 Plugins — zero core changes) |
|---|---|---|
| **Core** | `AudioRingBuffer` (memory-only default + opt-in WAV), `EventBus` (ephemeral `audio.chunk`, explicit `("*",)` wildcard, bounded UI streams, atomic `seq`) + `GatePolicy`, `SessionContext` + `SpeakerRegistry` + `SessionManager`, symmetric `Source` / `Processor` / `Sink` ABCs, `SidearRuntime` | Multi-session persistence & plugin manifest loader |
| **External Transports** | `server.py` (FastAPI HTTP/SSE/WS, strict `404`/`4404` session lookup), `McpBridge` (`src/sidear/mcp_bridge.py`, Live MCP via `stdio` or `/mcp` with 6 session tools) | Authenticated multi-tenant remote gateway |
| **Sources** | `FileReplaySource` (off-thread WAV replay + `audio.eos`), WebSocket binary PCM16LE ingest (`/ws/sessions/{id}/audio/{track}` + `audio.eos` on disconnect) | `LiveCaptureSource` (macOS ScreenCaptureKit / CoreAudio Tap, Windows WASAPI Loopback, Linux PipeWire) |
| **Processors** | `DeepSeekASRProcessor` (BYO DeepSeek ASR API, per-track RMS VAD & concurrent per-track flush on `audio.eos`), `MockASRProcessor` (offline deterministic ASR) | Diarization-native `ASRProcessor` (Soniox, Paraformer, Deepgram), `LLMProcessor` packs (jargon cards, notes, rubric), `AgentProcessor` (managed read-only sandbox), `TTSProcessor`, `AudioLLMProcessor` |
| **Sinks & Web UI** | `CliSubtitleSink` (ANSI terminal CC) + lean **Preact + TypeScript + Vite Web Sink** (`web/`, <1,000 LOC: Live CC Captions, CC Focus Mode, speaker rename/merge/unmerge, collapsible Companion Rail) | `AudioOutSink` (independent commentary channel), `ArchiveSink` (Markdown / [MeetFlow](https://github.com/mcocdaa/MeetFlow)), optional desktop floating overlay |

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
cd web && npm run typecheck && npm run build
```

---

## Wire Contract (HTTP / SSE / WebSocket / MCP)

Default local endpoint: `http://127.0.0.1:8765`. In v0, unknown `session_id` returns **HTTP `404`** on REST/SSE endpoints and closes WebSockets with code **`4404`**.

| Endpoint | Purpose |
|---|---|
| `GET /api/health` | Health & version check |
| `GET /api/sessions/{session_id}/snapshot` | Frozen snapshot: `{session_id, last_seq, speakers, segments, states, cards}` (expired TTL cards pruned) |
| `WS /ws/sessions/{session_id}/events?since_seq=0` | Real-time semantic JSON event stream (`audio.chunk` excluded by default) |
| `GET /api/sessions/{session_id}/events?since_seq=0` | SSE fallback event stream (`text/event-stream`, `audio.chunk` excluded by default) |
| `WS /ws/sessions/{session_id}/audio/{track}` | Binary PCM16LE 16 kHz mono audio ingest (`mic`, `sys`, `file`, etc.; emits `audio.eos` on disconnect) |
| `POST /api/sessions/{session_id}/speakers/{speaker_id}` | Rename, set/clear `role`, set `color`, or merge/unmerge (`merge_into`) -> emits `speaker.updated` |
| `POST /api/sessions/{session_id}/cards` | Push or upsert (with optional `card_id`) a transient companion card -> emits `card.emit` |
| `POST /mcp` (Streamable HTTP via `sidear serve`, or `sidear mcp` stdio) | `McpBridge` Live MCP tools: `session_get_transcript`, `session_get_speakers`, `session_get_state`, `session_get_context`, `session_patch_state`, `session_emit_card` |

---

## Privacy & Security Defaults

- **Memory-only raw audio by default**: `AudioRingBuffer` discards audio on session close; raw WAV recording to disk is strictly opt-in (`--record`).
- **Read-only agent sandbox**: Live spoken audio is untrusted input. External CLI agents (`agy`, `codex`) bridged via `McpBridge` must run in a read-only sandbox to prevent prompt injection from modifying local files or running destructive commands.
- **Localhost binding by default**: Binds to `127.0.0.1` unless explicitly configured otherwise.

Read [SECURITY.md](SECURITY.md) for the full threat model and vulnerability reporting process.

---

## Documentation & License

- [design/architecture.md](design/architecture.md) — Root single-path architecture design and event schemas
- [AGENTS.md](AGENTS.md) — Core invariants and repository map for developers & coding agents
- [CONTRIBUTING.md](CONTRIBUTING.md) — Contribution guidelines and verification gates
- [SECURITY.md](SECURITY.md) — Audio privacy, read-only agent sandbox policy, and vulnerability reporting
- [LICENSE](LICENSE) — Released under the MIT License
