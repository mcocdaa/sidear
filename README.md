<div align="center">

# Sidear

**A sidecar for your ears — real-time multimodal audio-semantic stream core.**

[![CI](https://github.com/mcocdaa/sidear/actions/workflows/ci.yml/badge.svg)](https://github.com/mcocdaa/sidear/actions/workflows/ci.yml)
[![Python 3.12+](https://img.shields.io/badge/Python-3.12%2B-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![TypeScript Web Sink](https://img.shields.io/badge/Web%20Sink-TypeScript%20%2B%20Vite-3178C6?style=flat-square&logo=typescript&logoColor=white)](web/)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue?style=flat-square)](LICENSE)

[**English**](README.md) · [**简体中文**](README_CN.md)

</div>

---

Sidear is a local-first, remote-capable Python stream kernel and minimal Web Sink for turning live or replayed audio into structured real-time subtitles, companion state cards, agent context, and outbound commentary audio — built on **one single-path event bus** with zero dual paths in core.

## Architecture: Single-Path Kernel

Every capability — whether local or remote, file replay or live capture, traditional ASR or native Audio-LLM, fast BYO LLM API or CLI agent, live captions or TTS audio — plugs into one spine as a subclass of 3 ABCs (`Source`, `Processor`, `Sink`).

```mermaid
flowchart LR
    SRC["Source Plugins (Replay / WS PCM / Live Capture)"] -->|"PCM16LE 16kHz"| CORE

    subgraph CORE["Sidear Core (Python)"]
        BUF["AudioRingBuffer (in-memory, audio_ref)"]
        BUS["EventBus (6 event groups + GatePolicy)"]
        STATE["SessionContext (Speakers + State + Cards)"]
    end

    CORE <-->|"subscribe + Gate + emit"| PROC["Processor Plugins (ASR / LLM / MCP / Agent / TTS / Audio-LLM)"]
    CORE -->|"read-only WS / SSE"| SINK["Sink Plugins (CC Subtitles / HUD / Audio Out / Archive)"]
```

### Core Invariants

- **Zero dual paths**: Only 3 plugin bases (`Source`, `Processor`, `Sink`) and 6 core event groups (`audio.chunk`, `transcript.delta` / `transcript.final`, `speaker.updated`, `state.patch`, `card.emit`, `media.out`).
- **Audio never enters the JSON bus**: Raw 16 kHz mono PCM16LE frames stay in `AudioRingBuffer` and circulate over `EventBus` strictly as lightweight `audio_ref` pointers (`{track}:{start_byte}:{end_byte}`).
- **Local = special case of client/server**: Sources and Sinks connect to `127.0.0.1:8765` by default; pointing them at a remote Sidear host switches to cross-OS desktop/server operation with zero core forks.
- **Uniform gating (`GatePolicy`)**: Every `Processor` runs through built-in `cooldown_ms`, `min_chars`, `predicate`, and `single_flight` coalescing so slow LLM/agent plugins never pile up queues.
- **Track-isolated speakers with retroactive merge**: Speakers start track-prefixed (`mic:spk_1`, `sys:spk_1`, `file:spk_1`) and can be renamed or merged across tracks via `speaker.updated`, retroactively updating all subtitle history.

See [design/architecture.md](design/architecture.md) for the complete architecture specification and sequence diagram.

---

## Scenarios Powered by the Same Bus

- **Accessible Live CC Captions**: High-contrast, low-latency, ARIA-live closed captions with a distraction-free **CC Focus Mode**, track badges, and inline retroactive speaker rename/merge.
- **Interviewer Copilot (`agy` / `codex` Live MCP)**: Connect terminal CLI agents over MCP to inspect live transcripts and session docs in a **read-only sandbox**, maintain a rolling candidate profile/rubric via `state.patch`, and push probing follow-up questions via `card.emit`.
- **Live Jargon & Term Cards**: Attach a lightweight BYO fast-LLM `Processor` gated by `GatePolicy` to pop up concise glossary explanations alongside ongoing discussion without latency pileups.
- **"Football Commentary" TTS Audio Mode**: Chain a commentary `LLMProcessor` and `TTSProcessor` emitting `media.out` events to an independent `AudioOutSink` audio channel.
- **Future Native Audio-LLM Ready**: Because `audio.chunk` carries direct `audio_ref` pointers into `AudioRingBuffer`, a future `AudioLLMProcessor` subscribes directly to raw audio and emits cards or `media.out` on the exact same bus — no ASR-vs-AudioLLM split in core.

---

## v0 Scope vs. Roadmap Plugins

Sidear intentionally keeps **v0** focused on proving the end-to-end single-path spine cleanly before adding domain-heavy plugins.

| Layer | Implemented in v0 | Roadmap (Post-v0 Plugins — zero core changes) |
|---|---|---|
| **Core** | `AudioRingBuffer` (memory-only default + opt-in WAV recording), `EventBus` + `GatePolicy` (`single_flight` coalescing), `SessionContext` + `SpeakerRegistry`, `Source` / `Processor` / `Sink` ABCs, `SidearRuntime` | Multi-session persistence & plugin manifest loader |
| **Sources** | `FileReplaySource` (WAV paced/fast replay), WebSocket binary PCM16LE ingest (`/ws/sessions/{id}/audio/{track}`) | `LiveCaptureSource` (macOS ScreenCaptureKit / CoreAudio Tap, Windows WASAPI Loopback, Linux PipeWire) |
| **Processors** | `DeepSeekASRProcessor` (BYO DeepSeek ASR API, per-track RMS VAD, delta/final transcripts), `McpBridgeProcessor` (live MCP bridge for `agy` / `codex` and MCP clients) | Diarization-native `ASRProcessor` / `DiarizationProcessor` (Soniox, Aliyun Paraformer, Deepgram), `LLMProcessor` packs (jargon cards, rolling notes, interviewer rubric), `AgentProcessor` (managed read-only sandbox runner), `TTSProcessor`, native `AudioLLMProcessor` |
| **Sinks & UI** | FastAPI HTTP/SSE/WS server + minimal Vite/TypeScript Web Sink (`web/`: Live CC Captions, CC Focus Mode, inline speaker rename/merge, collapsible Companion Rail) | `AudioOutSink` (separate commentary audio channel), `ArchiveSink` (Markdown / [MeetFlow](https://github.com/mcocdaa/MeetFlow) export), optional desktop floating overlay shell |

---

## Quick Start (BYO API)

### Prerequisites

- **Python 3.12+** and [`uv`](https://docs.astral.sh/uv/)
- **Node.js 22+** (only needed to build or develop the Web Sink UI under `web/`)
- Optional BYO API key (e.g., `DEEPSEEK_API_KEY` for live DeepSeek ASR; offline tests and mock pipelines require no API keys)

### 1. Install & Configure

```bash
git clone https://github.com/mcocdaa/sidear.git
cd sidear

uv sync
cp .env.example .env
# Edit .env and set DEEPSEEK_API_KEY=... (never commit .env)
```

Build the Web Sink UI so the FastAPI server can serve it directly at `/`:

```bash
cd web
npm install
npm run build
cd ..
```

### 2. Run Sidear

```bash
# Start the HTTP / SSE / WebSocket server (default: http://127.0.0.1:8765)
uv run sidear serve

# Replay a WAV audio file through the single-path pipeline
uv run sidear replay path/to/audio.wav
```

For frontend development with hot reload (`http://localhost:5173`, proxying `/api` and `/ws` to `127.0.0.1:8765`):

```bash
cd web && npm run dev
```

### 3. Verify Offline (No API Keys Required)

```bash
uv run ruff check .
uv run pytest
cd web && npm run typecheck && npm run build
```

---

## Wire Contract (HTTP / SSE / WebSocket)

Default local endpoint: `http://127.0.0.1:8765`

| Endpoint | Purpose |
|---|---|
| `GET /api/health` | Health & version check |
| `GET /api/sessions/{session_id}/snapshot` | Current session snapshot (`last_seq`, `speakers`, `segments`, `states`, `cards`) |
| `WS /ws/sessions/{session_id}/events?since_seq=0` | Real-time JSON event stream |
| `GET /api/sessions/{session_id}/events?since_seq=0` | SSE fallback event stream (`text/event-stream`) |
| `WS /ws/sessions/{session_id}/audio/{track}` | Binary PCM16LE 16 kHz mono audio ingest (`mic`, `sys`, `file`, etc.) |
| `POST /api/sessions/{session_id}/speakers/{speaker_id}` | Rename, set role/color, or merge speaker (`merge_into`) -> emits `speaker.updated` |
| `POST /api/sessions/{session_id}/cards` | Push a transient companion card -> emits `card.emit` |

---

## Privacy & Security Defaults

- **Memory-only raw audio by default**: `AudioRingBuffer` discards audio on session close; raw WAV recording to disk is strictly opt-in.
- **Read-only agent sandbox**: Live spoken audio is untrusted input. External CLI agents (`agy`, `codex`) bridged to Sidear must run in a read-only sandbox to prevent prompt injection from modifying local files or running destructive commands.
- **Localhost binding by default**: Binds to `127.0.0.1` unless explicitly configured otherwise.

Read [SECURITY.md](SECURITY.md) for the full threat model and vulnerability reporting process.

---

## Documentation & License

- [design/architecture.md](design/architecture.md) — Root single-path architecture design and event schemas
- [AGENTS.md](AGENTS.md) — Core invariants and repository map for developers & coding agents
- [CONTRIBUTING.md](CONTRIBUTING.md) — Contribution guidelines and verification gates
- [SECURITY.md](SECURITY.md) — Audio privacy, read-only agent sandbox policy, and vulnerability reporting
- [LICENSE](LICENSE) — Released under the MIT License
