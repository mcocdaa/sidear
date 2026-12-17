<div align="center">

# Sidear

**A sidecar for your ears — real-time multimodal audio-semantic stream core.**

[![CI](https://github.com/mcocdaa/sidear/actions/workflows/ci.yml/badge.svg)](https://github.com/mcocdaa/sidear/actions/workflows/ci.yml)
[![Python 3.12+](https://img.shields.io/badge/Python-3.12%2B-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![sidear-io](https://img.shields.io/badge/sidear--io-Rust%20Linux%20%2B%20Windows-DEA584?style=flat-square&logo=rust&logoColor=white)](sidear-io/)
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
    SRC["Source Plugins (FileReplay / WS PCM / sidear-io)"] -->|"PCM16LE + role + audio.eos"| CORE

    subgraph CORE["Sidear Core (Python)"]
        BUF["AudioRingBuffer & MediaStore (in-memory, audio_ref / media_id)"]
        BUS["EventBus (7 groups / 9 events + GatePolicy)"]
        STATE["SessionContext / SessionManager (Speakers + State + Cards + Inputs)"]
    end

    CORE <-->|"subscribe + Gate + emit"| PROC["Processor Plugins (ASR / LLM / Agent / TTS / Audio-LLM)"]
    CORE -->|"in-process subscribe"| SINK["Sink Plugins (CLI Subtitles / Audio Out / Archive)"]
    CORE <-->|"SessionManager RPC / stream"| TRANS["External Transports (server.py HTTP/SSE/WS & McpBridge Live MCP)"]
    TRANS -->|"WS / SSE (no audio.chunk)"| WEB["Web Sink (Shared Preact + TS UI)"]
    TRANS <-->|"stdio / Streamable HTTP /mcp"| MCP["External MCP Clients (agy / codex)"]
```

### Core Invariants

- **Honest layering, zero dual paths**: Core + External Transports (`server.py`, `McpBridge` in `src/sidear/mcp_bridge.py` — not a fake `Processor`) + 3 symmetric plugin ABCs (`Source.run(ctx)`, `Processor.on_event(ctx, event)`, `Sink.on_event(ctx, event)`) over 7 event groups / 9 canonical `EventType`s (`audio.chunk` / `audio.eos`, `transcript.delta` / `transcript.final`, `speaker.updated`, `state.patch`, `card.emit`, `media.out`, `user.input`).
- **Audio boundary, `TrackRole` & clean `audio.eos` flushing**: Raw PCM16LE inputs (default 16 kHz mono, per-track `sample_rate`) stay in `AudioRingBuffer` as `audio_ref` pointers (`{track}:{start_byte}:{end_byte}`); outbound spoken audio streams from memory-only `MediaStore`. High-frequency `audio.chunk` and `transcript.delta` events are excluded from `EventBus._log` (while still dispatched live; `audio.chunk` stays excluded from default UI WS/SSE streams and active deltas stay in `snapshot()`). `TrackRole` (`ambient` | `query`) keeps private PTT queries out of disk WAVs, transcripts, and `SpeakerRegistry`, flushing on `audio.eos` (including persistent WS JSON `{"type":"eos"}`) directly into `user.input(modality="voice")`.
- **Preemptible `media.out` & Single Playback Authority**: Utterance-level `media.out` control events (`action="play"|"stop"`, `channel`, `priority`, `replace_key`, `interrupt`, `ttl_sec`, `reply_to`) prevent TTS backlog structurally; Web UI audio playback defaults **OFF (muted)** so host loopback capture cannot feed back into ASR.
- **Explicit subscriptions & uniform gating (`GatePolicy`)**: `subscribes = ()` matches nothing; wildcard requires explicit `("*",)`. Every `Processor` runs through built-in `cooldown_ms`, `min_chars` (scoped strictly to `transcript.*`), `predicate`, and `single_flight` coalescing so slow LLM/agent plugins never pile up queues.
- **Local = C/S, strict session lookup & live composition**: Defaults to `127.0.0.1:8765` (switch to a remote Sidear host with zero core forks). Unknown `session_id` strictly returns HTTP `404` / WS close `4404` (`ValueError` in `McpBridge`); `SessionManager` owns attached `SidearRuntime` lifecycles and `SidearRuntime` supports live `attach_*` / `detach_*` plugin composition.
- **Track-isolated speakers with retroactive merge/unmerge & single-segment reassign**: Speakers on `ambient` tracks start track-prefixed (`mic:spk_1`, `sys:spk_1`, `file:spk_1`) with a unified 8-color palette and can be renamed, merged, unmerged (`merge_into: ""`), or reassigned per individual segment (`seg_id`) via `speaker.updated`, syncing live across the Web UI, CLI, and MCP.
- **Unified fault alerting (zero new `EventType`)**: Capture failures (`sidear-io`), universal read-only ASR error monitoring (`health.py`), and `XfyunASRProcessor` fault/reconnect notices all reuse `card.emit` with deterministic `card_id`s and auto-clear on recovery via `ttl_sec=0`, surfacing as an always-visible top alert banner in the Web UI even in CC Focus Mode.

See [design/user-design.md](design/user-design.md) for the user-mandated product and UX baseline, [design/README.md](design/README.md) for the full documentation index, [design/architecture.md](design/architecture.md) for the single-path kernel specification, [design/server-boundaries.md](design/server-boundaries.md) and [design/app-api.md](design/app-api.md) for service extension and multi-client contracts, and [design/desktop-client.md](design/desktop-client.md) for the desktop, capture, and shared Web client architecture.

---

## Scenarios Powered by the Same Bus

- **Accessible Live CC Captions**: High-contrast, low-latency, ARIA-live closed captions with distraction-free **CC Focus Mode**, track badges, and inline retroactive speaker rename/merge/unmerge.
- **Interviewer Copilot (`agy` / `codex` Live MCP)**: Connect terminal CLI agents via `McpBridge` (`stdio` or Streamable HTTP `/mcp`) in a **read-only sandbox** to inspect live transcripts and context docs, maintain a rolling rubric via `state.patch`, and push follow-up prompts via `card.emit`.
- **Live Jargon & Term Cards**: Attach a lightweight BYO fast-LLM `Processor` gated by `GatePolicy` to pop up concise glossary cards alongside live discussion without queue pileups.
- **"Football Commentary" TTS Audio Mode**: Chain a commentary `LLMProcessor` and `TTSProcessor` emitting `media.out` to an independent `AudioOutSink` audio channel.
- **Native Audio-LLM Ready**: Because `audio.chunk` carries `audio_ref` pointers into `AudioRingBuffer`, a future `AudioLLMProcessor` subscribes directly to raw audio on the exact same bus — no ASR-vs-AudioLLM split in core.

---

## Current Scope (v0 + L0 + L1 Audio I/O + L2) vs. Roadmap (L1 ASR Upgrade & L3)

Sidear builds strictly bottom-up: **v0 + L0 + L1 Audio I/O + L2** locks the minimal single-path kernel, interactive `user.input`, `TrackRole` privacy boundary, progressive `MediaStore`, HTTP/MCP parity, the unified Rust `sidear-io` Linux/Windows audio sidecar, and the opt-in dual-track cognition layer (`LLMProcessor`, streaming `TTSBackend`/`TTSProcessor`, read-only sandboxed `AgentProcessor`, `JsonlArchiveSink` + `/export`), leaving optional low-latency streaming ASR and thin L3 scenario presets/Audio-LLM plugins cleanly outside core.

| Layer | Implemented Now (v0 + L0 + L1 Audio I/O + L2) | Roadmap (L1 ASR Upgrade & L3 — zero core forks) |
|---|---|---|
| **Core** | `AudioRingBuffer` (memory-only default, per-track `TrackRole` & `sample_rate`, private `query` skips WAV), progressive memory-only `MediaStore`, `EventBus` (9 canonical events, `_log` excludes `audio.chunk`/`transcript.delta`, explicit `("*",)` wildcard, bounded UI streams, atomic `seq`) + `GatePolicy`, `SessionContext` (`inputs`, `t_session`, `Card.reply_to`, `MediaOut`) + `SpeakerRegistry` + `SessionManager` (runtime ownership), live attach/detach `SidearRuntime` | Thin declarative preset loader outside `core/` |
| **External Transports** | `server.py` (FastAPI HTTP/SSE/WS: sessions CRUD, `/transcript`, `/segments/{seg_id}/speaker`, `/inputs`, `/state/{ns}`, `/context/{name}`, progressive `/media/{id}`, `/media/stop`, `/export?format=md\|json`, persistent `?role=` WS with single-active-writer guard; strict `404`/`4404`), `McpBridge` (`src/sidear/mcp_bridge.py`, Live MCP via `stdio` or `/mcp` with 9 session tools including `session_update_speaker(seg_id=...)`) | Authenticated remote gateway (external proxy) |
| **Sources & Audio I/O** | `FileReplaySource` (off-thread WAV replay + `audio.eos`), persistent WebSocket binary PCM16LE ingest (`/ws/sessions/{id}/audio/{track}?role=ambient\|query` + JSON `{"type":"eos"}` + single-active-writer guard), unified Rust host sidecar **`sidear-io/`** (pure-Rust `sonora` WebRTC AEC3 with `has_clock_drift` on `--sys`+`--mic`; Windows WASAPI self-excluded loopback + 6-code capture recovery + default-device hot-switch listener + best-effort `StreamOption::Raw`; Linux PulseAudio/PipeWire-Pulse runtime `dlopen` with reopen loop & half-duplex anti-loop gate; WS connect/send timeouts + Ping-first keepalive + `alert-io-<track>` fault/auto-clear cards; `WH_KEYBOARD_LL` / terminal PTT defaulting to `F9` on Windows / `Enter` on Linux; `<25ms` interruptible `media.out` playback; crash-safe Windows ducking) | macOS `CATapDescription` backend in `sidear-io` |
| **Processors** | **ASR**: `QwenASRProcessor` (streaming with local speaker labels), `DeepSeekASRProcessor` (BYO DeepSeek ASR API, pipelined per-track RMS VAD with onset `t_session`) + `LocalSpeakerTurns` (`--asr deepseek-diarized`, primary local-diarized interview ASR using local ONNX segmentation & embedding), `XfyunASRProcessor` (iFlytek RTASR LLM streaming WebSocket, `<500ms` captions, `role_type=2` word-level diarization, send/liveness timeouts, exponential backoff, `XFYUN_VAD_RMS`, idle auto-close, native fault & reconnect alerts, `TrackRole.QUERY` isolation), `MockASRProcessor` · **Health**: read-only `watch_asr_health` (`health.py`) emitting/clearing `alert-asr-<proc_id>` cards · **L2 Fast-Track & TTS**: `LLMProcessor` + 3-tier bounded `context_window` + `notes`/`qa`/`secretary` presets, `OpenAICompatTTSBackend` / `MockTTSBackend` / `ClauseSplitter` / `TTSProcessor` · **L2 Slow-Track Agent**: read-only sandboxed `AgentProcessor` (`CodexAppServerDriver` with hermetic isolated `CODEX_HOME`, env scrubbing & watermark push wakeup; external clients like `agy` connect manually to `/mcp` or `sidear mcp`) | Additional streaming ASR providers (Soniox / Doubao SAUC / local Sherpa-ONNX); optional local `sherpa-onnx` TTS; L3: thin scenario presets & specialist `AudioLLMProcessor` |
| **Sinks & Web UI** | `CliSubtitleSink` (ANSI terminal CC), opt-in `JsonlArchiveSink` + `render_markdown` (`GET /api/sessions/{id}/export?format=md\|json`), `sidear-io` Single Playback Authority `<25ms` interruptible audio player, Tauri v2 desktop host (`desktop/`), and the shared **Preact + TypeScript + Vite Web UI** (`web/`: Live CC Captions sorted by `(t_session, seq)`, CC Focus Mode, always-visible top fault alert banner, live SVG audio meters, single Settings drawer, speaker rename/merge/unmerge & live single-segment reassign UI, conversational AI rail, streaming Web Audio `audio/pcm` + container `media.out` playback muted by default, 1-click Export Markdown) | Downstream sync integrations (e.g. [MeetFlow](https://github.com/mcocdaa/MeetFlow)) |

---

## Quick Start (BYO API)

### Prerequisites

- **Python 3.12+** and [`uv`](https://docs.astral.sh/uv/)
- **Node.js 22+** (only needed to build or develop the Web Sink under `web/`)
- **Rust (stable)** (optional — only needed to build `sidear-io` from source; prebuilt Linux & Windows `.exe` binaries are published on GitHub Releases for `v*` tags)
- The default transcription mode needs `DEEPSEEK_API_KEY` and the two speaker models below. Offline tests and `--asr mock` need no keys.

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

Use `sidear help` to list commands and `sidear help serve` for transcription modes and startup examples. The host capture tool supports `--help`. With the server running, open **Settings** in the browser or desktop toolbar to view the session's active transcription mode, devices, pairing, and preflight status.

`serve`, `replay`, and `mcp` with WAV replay default to `deepseek-diarized`. Install the speaker models below before starting. A missing key or model stops startup. For an offline demo, select `--asr mock` explicitly. Remove `--asr auto` from old scripts or select the intended provider.

`--llm secretary` requires `--tts openai` or `--tts mock`. Use `--agent-prompt @path` to load a file. Plain strings are literal prompts. See the [Python integration and migration guide](design/server-boundaries.md).

> Tip: Use `uv run --frozen ...` locally to run against the locked environment without re-resolving `uv.lock`.

```bash
# 1. Start the single HTTP / SSE / WS + Web Sink + Streamable HTTP /mcp server (http://127.0.0.1:8765)
#    Memory-only and zero-LLM/Agent by default
uv run --frozen --extra speakers sidear serve

#    Or enable opt-in L2 cognition, TTS, sandboxed Codex agent, JSONL archiving, or Python --plugin hooks
uv run --frozen --extra speakers sidear serve --llm notes,qa --tts mock --archive ./archive
uv run --frozen --extra speakers sidear serve --llm secretary --tts openai --agent codex --agent-prompt @./prompt.txt
uv run --frozen --extra speakers sidear serve --plugin ./my_plugin.py:setup

#    Or replay a WAV file through the same live Web UI + /mcp server (add --asr mock --fast for offline)
uv run --frozen --extra speakers sidear serve --replay path/to/audio.wav

# 2. Pure local CLI replay (FileReplaySource -> Core -> ASR -> CliSubtitleSink, no HTTP server)
uv run --frozen sidear replay path/to/audio.wav --asr mock --fast

# 3. Pure stdio Live MCP server for CLI agents (agy / codex); for Streamable HTTP /mcp, use `sidear serve`
uv run --frozen sidear mcp

# 4. Thin HTTP/SSE client CLI against a running `sidear serve` (zero MCP config; per-session opt-in for any agent)
sidear read                                # incremental transcript (prints next="--since-seq N")
sidear wait --since-seq 42 --idle-ms 2000  # block on SSE until new finalized segments arrive & pause
sidear read --what md --no-cards           # clean Markdown transcript export without companion cards
sidear speaker sys:spk_1 --name Candidate  # rename speaker retroactively (--seg ID reassigns 1 segment)
sidear card "Follow-up" "Ask about FSDP"   # emit/upsert a card to the Web UI (body '-' reads stdin)
```

**Primary interview workflow (`deepseek-diarized` local speaker diarization).** Use `--asr xfyun` to select iFlytek (tune streaming VAD sensitivity with `XFYUN_VAD_RMS`, default `220`). The primary dual-track interview setup runs `uv run --frozen --extra speakers sidear serve --asr deepseek-diarized` paired with `sidear-io --sys --mic --no-play --no-ptt` on the audio host. Final captions use per-track voice profiles and separately transcribed turns. Live previews have provisional attribution, and overlapping voices may be marked as overlapping or unknown. Set `DEEPSEEK_API_KEY` and place the [pyannote segmentation model](https://huggingface.co/csukuangfj/sherpa-onnx-pyannote-segmentation-3-0/resolve/main/model.onnx) (`segmentation.onnx`) and [Chinese 3D-Speaker embedding model](https://github.com/k2-fsa/sherpa-onnx/releases/download/speaker-recongition-models/3dspeaker_speech_eres2net_base_sv_zh-cn_3dspeaker_16k.onnx) (`embedding.onnx`) in `~/.local/share/sidear/models` (or override with `SIDEAR_SPEAKER_MODELS`).

**Qwen live captions with local speaker labels.** Set `DASHSCOPE_API_KEY` on the server and install the same two speaker models as for DeepSeek. Each track streams audio, including silence, to [Qwen 3.1 ASR Flash Streaming](https://platform.qianwenai.com/docs/models/qwen-audio-3-1-asr-flash-streaming). The server assigns speakers to final captions using local voice profiles scoped to each track and session. Short answers may remain unidentified. For WAV tests, use real-time playback.

```bash
# Optional. Qwen receives this list for every task. Keep personal information out.
export QWEN_ASR_HOTWORDS='loss,鞍点,求偏导,Schwartz 空间,KV Cache,LoRA'
uv run --frozen --extra speakers sidear serve --asr qwen
```

Confirm `asr_mode=qwen` before capture. The separate `--glossary` file stays local. On disconnect Sidear retries up to 20 seconds of unconfirmed audio, which may incur additional charges. Check the health banner and session quality for gaps. A dropped or incomplete push-to-talk request is discarded.

| Command | Role | Options |
|---|---|---|
| `sidear serve` | Single HTTP/WS/SSE/Web Sink + Streamable HTTP `/mcp` server (with opt-in L2 plugins, `--plugin` hooks & live replay) | `[--host 127.0.0.1] [--port 8765] [--session default] [--asr qwen\|xfyun\|deepseek\|deepseek-diarized\|mock\|none] [--glossary FILE] [--access-token-file FILE] [--diagnostics-dir DIR] [--replay WAV] [--fast] [--hold/--no-hold] [--track file] [--chunk-ms 500] [--record DIR] [--archive DIR] [--llm notes\|qa\|secretary] [--tts none\|openai\|mock] [--agent codex] [--agent-prompt TEXT_OR_FILE] [--plugin SPEC] [--no-mcp] [--no-cli-sink] [--no-deltas] [--context KEY=PATH]` |
| `sidear replay <wav>` | Pure local CLI replay (no HTTP server) | `[--asr qwen\|xfyun\|deepseek\|deepseek-diarized\|mock] [--fast\|--realtime] [--track file] [--chunk-ms 500] [--record DIR] [--session default] [--no-deltas] [--context KEY=PATH]` |
| `sidear mcp` | Pure `stdio` MCP server for CLI agents (`agy` / `codex`) | `[--session default] [--replay WAV] [--asr qwen\|xfyun\|deepseek\|deepseek-diarized\|mock] [--fast] [--context KEY=PATH]` |
| `sidear read` | Thin HTTP client reading live transcript (`--since-seq`, includes `seg=<seg_id>`), Markdown (`--no-cards`), speakers, state, inputs, or sessions | `[--what transcript\|md\|speakers\|state\|inputs\|sessions\|quality] [--recent-sec N] [--since-seq N] [--limit 50] [--speaker ID] [--query TEXT] [--include-deltas] [--no-cards] [--json] [--server URL] [--session ID]` |
| `sidear wait` | Block on live SSE until new finalized segments arrive & pause (or timeout), returning incremental transcript with `seg=<seg_id>` | `[--since-seq N] [--min-segments 1] [--idle-ms 2000] [--timeout 120] [--limit 500] [--speaker ID] [--query TEXT] [--json] [--server URL] [--session ID]` |
| `sidear card <title> <body>` | Emit or upsert a companion card on a running server (`-` reads stdin) | `[--kind insight] [--id CARD_ID] [--plugin cli] [--ttl SEC] [--reply-to ID] [--json] [--server URL] [--session ID]` |
| `sidear speaker <id>` | Rename, set role/color, merge/unmerge a speaker, or reassign individual segment(s) | `[--name NAME] [--role ROLE] [--color HEX] [--merge-into ID] [--seg SEG_ID] [--json] [--server URL] [--session ID]` |
| `sidear pair ACTION [ID]` | Invite a desktop or viewer, list devices or revoke access | `desktop\|viewer SESSION_ID\|list\|revoke DEVICE_ID` with `--token-file FILE [--server URL] [--json]` |
| `sidear help [COMMAND]` | Print command overview or detailed subcommand help & startup examples | `[serve\|replay\|mcp\|read\|wait\|card\|speaker\|pair\|help]` |

**Desktop and mobile**

Use the [desktop app](desktop/README.md) to select the server and audio sources. **Start** creates a new session, **Share** invites a read-only phone viewer, and **Stop** waits for both tracks to close before fetching the final captions. Closing the window keeps capture running in the tray. Native capture is available on Windows and Linux. The macOS host only supports viewing captions.

Use `sidear help pair` to issue one-use desktop and viewer codes, list paired devices or revoke access.

Desktop and mobile clients share the [session API](design/app-api.md). The server supports `--access-token-file FILE` for pairing and `--diagnostics-dir DIR` to permit per-session incident recording. Both are off by default. See [Docker setup and privacy settings](deploy/README.md).

**Optional session glossary**

```bash
uv run --frozen --extra speakers sidear serve --asr deepseek-diarized --glossary examples/math-glossary.json
```

Use `--glossary FILE` or `SIDEAR_GLOSSARY` with `serve`, `replay` or `mcp`. Leave both unset to disable suggestions. Copy the [example glossary](examples/math-glossary.json) and list a canonical `term` and commonly misheard `aliases`. Optional `context` words need a match in the current caption or the preceding 30 seconds of finals on that track.

Sidear matches locally and shows suggestions on cards with the track and timestamp. Original captions stay unchanged. Exports and archives can include the matching cards. Use `sidear read --what md --no-cards` for the original transcript. Voice profiles are independent per track. A new speaker's first short reply may remain unknown until later speech confirms a new voice.

With the glossary enabled, use MCP `session_patch_state` in namespace `glossary` with `data={"misheard phrase":"preferred term"}` to suggest a correction on future matches in this session. Clear it with `op="replace"` and `data={}`. Corrections enter session state and any enabled archive. Keep personal information out of the rules.

**Preflight, incremental captions and session quality**

Use **Preflight** in desktop settings to check connectivity, the current ASR mode, selected devices and echo cancellation settings. It leaves capture off. Verify actual audio and cloud access separately. During capture, check the meters and the age of the latest audio, draft and final for both tracks. Qwen also reports unsent seconds and pending finals. Reassign an unknown or overlapping voice one sentence at a time.

```bash
sidear read --session SESSION_ID --recent-sec 120 --include-deltas --limit 500 --json
sidear read --session SESSION_ID --what quality
```

Append `--since-seq N` with the previous `last_seq` for subsequent reads. Update drafts by `seg_id`. MCP exposes the same window with `session_get_transcript(recent_sec=120, final_only=false, limit=500)`. Read quality again after finishing and before releasing the session. Gaps between finals, unresolved speaker counts and possible echoes alone cannot establish error rates. See the [API contract](design/app-api.md).

For frontend development with hot reload (`http://localhost:5173`, proxying `/api` and `/ws` to `127.0.0.1:8765`):

```bash
cd web && npm run dev
```

### 3. Live Audio I/O Sidecar (`sidear-io`)

`sidear-io` (`sidear-io/`) is a single-binary Rust audio sidecar for **Linux / WSL2** (runtime `dlopen("libpulse-simple.so.0")` for PulseAudio / PipeWire-Pulse / WSLg — zero `-dev` headers needed, with automatic half-duplex anti-loop gating when `--sys` and `--play` share the default sink) and **Windows** (native WASAPI process-excluded loopback, `WH_KEYBOARD_LL` global PTT, and crash-safe `ISimpleAudioVolume` ducking). It speaks only Sidear's frozen HTTP/WS wire contract.

- **Prebuilt binaries & desktop installer**: Pushing a `v*` tag triggers [`.github/workflows/release.yml`](.github/workflows/release.yml) to verify version parity, build and smoke-test the Linux Docker image, and publish `sidear-io-linux-x86_64`, `sidear-io-windows-x86_64.exe`, and the Windows x64 desktop NSIS installer (each with `.sha256` checksums) on [GitHub Releases](https://github.com/mcocdaa/sidear/releases). Regular branch commits only run fast code and config checks in [`.github/workflows/ci.yml`](.github/workflows/ci.yml). Linux x86_64 binaries from v0.3.1-rc.1 are built and smoke-tested on Ubuntu 24.04 (glibc 2.39).
- **Build from source**: `cd sidear-io && cargo build --release` (outputs `sidear-io/target/release/sidear-io[.exe]`).

**Linux / WSL2:**

```bash
# 1. Start the Sidear server (http://127.0.0.1:8765)
uv run --frozen --extra speakers sidear serve

# 2. Attach sidear-io (system loopback + Enter-toggle PTT + Single Playback Authority)
./sidear-io/target/release/sidear-io --server http://127.0.0.1:8765 --session default

# Optional: specify PulseAudio/PipeWire monitor or enable ambient mic when on headphones
./sidear-io/target/release/sidear-io --sys-device RDPSink.monitor --mic --chunk-ms 20
```

**Windows (native host — also connects directly to WSL2 `sidear serve` on `127.0.0.1:8765` with Mirrored Networking):**

```powershell
# Default: self-excluded WASAPI loopback + F9 global PTT + <25ms interruptible playback
.\sidear-io-windows-x86_64.exe --server http://127.0.0.1:8765 --session default

# Optional: capture one process tree, duck other apps to 15%, and bind F8 for PTT
.\sidear-io-windows-x86_64.exe --include-pid 12345 --duck 0.15 --ptt-key F8
```

For dual-track speakerphone interviews, run `sidear-io --sys --mic --no-play --no-ptt` alongside `sidear serve --asr deepseek-diarized`. On **Windows**, WASAPI automatically recovers across 6 capture error codes, listens for default playback/capture device switches (`<=50ms` client rebuild), requests `StreamOption::Raw` (best-effort) when AEC3 is active to avoid OEM double-AEC, and enables AEC3 `has_clock_drift` for long sessions; on **Linux**, PulseAudio/PipeWire capture automatically reopens on stream errors. Sustained capture failures or ASR faults emit `card.emit` alerts surfaced in the always-visible top Web UI alert banner (even in CC Focus Mode) and auto-clear (`ttl_sec=0`) upon recovery. Verify the Windows executable separately from the server via `--version` (or `Get-FileHash` against release checksums); the startup log reports `aec_requested`, followed by `WebRTC AEC3 echo cancellation active on mic` once both capture devices open and attach to the filter.

| Flag | Default | Purpose |
|---|---|---|
| `--server <URL>` | `http://127.0.0.1:8765` (`SIDEAR_SERVER`) | Sidear base URL (`http(s)://` or `ws(s)://`) |
| `--session <ID>` | `default` (`SIDEAR_SESSION`) | Target Sidear session ID |
| `--sys` / `--no-sys` | `--sys` (enabled) | Toggle system loopback capture (`track=sys`, `role=ambient`) |
| `--sys-device <NAME>` | OS default monitor | Optional loopback device/monitor name (Linux tries `@DEFAULT_MONITOR@`, then `RDPSink.monitor`) |
| `--include-pid <PID>` | unset (exclude self tree) | Windows per-process loopback PID (`INCLUDE_TARGET_PROCESS_TREE`) |
| `--mic` / `--no-mic` | `--no-mic` (disabled) | Continuous ambient mic capture (with automatic WebRTC AEC3 when `--sys` is also enabled) |
| `--mic-device <NAME>` | OS default mic | Optional microphone device name |
| `--aec` / `--no-aec` | `--aec` (enabled with `--sys` + `--mic`) | Pure-Rust WebRTC AEC3 acoustic echo cancellation on `mic` using `sys` as far-end reference |
| `--play` / `--no-play` | `--play` (enabled) | Single Playback Authority `<25ms` interruptible `media.out` player |
| `--ptt` / `--no-ptt` | `--ptt` (enabled) | Private `?role=query` PTT track (interrupts playback on press, flushes `{"type":"eos"}` on release) |
| `--ptt-key <KEY>` | `F9` (Win) / `Enter` (Linux) | PTT trigger key (Windows `WH_KEYBOARD_LL` hotkey or Linux terminal toggle) |
| `--duck <0.0..=1.0>` | unset | Optional Windows OS volume ducking ratio while active (restored on exit/crash) |
| `--chunk-ms <10..=200>` | `20` | Capture PCM frame duration in ms (`20 ms` = 640 bytes @ 16 kHz mono PCM16LE) |

> **Single Playback Authority default**: `sidear-io` owns `media.out` audio playback (`--play` on by default, with Windows process-tree self-exclusion, Linux half-duplex anti-loop gating during playback + 150ms tail, and continuous `--mic` off by default), while the Web UI leaves audio playback **OFF (muted)** by default so AI speech never feeds back into system loopback ASR.

### 4. Verify Offline (No API Keys Required)

```bash
uv run --frozen ruff check .
uv run --frozen ruff format --check src tests
uv run --frozen ty check src
uv run --frozen pytest
cd web && npm run lint && npm run typecheck && npm test && npm run build
cd sidear-io && cargo fmt --check && cargo clippy --locked --all-targets -- -D warnings && cargo test --locked
cd desktop/src-tauri && cargo fmt --check && cargo clippy --locked --all-targets -- -D warnings && cargo test --locked
```

---

## Wire Contract (HTTP / SSE / WebSocket / MCP)

Default local endpoint: `http://127.0.0.1:8765`. Unknown `session_id` returns **HTTP `404`** on REST/SSE endpoints and closes WebSockets with code **`4404`**.

| Endpoint | Purpose |
|---|---|
| `GET /api/health` | Health & version check |
| `GET / POST /api/sessions`, `DELETE /api/sessions/{session_id}` | List, create with a required `session_id` (`201` on success, `422` if missing, `409` on duplicate), or close & remove a managed session (stopping its attached runtime) |
| `GET /api/sessions/{session_id}/snapshot` | Frozen snapshot: `{session_id, last_seq, speakers, segments, states, cards, inputs}` (expired TTL cards pruned) |
| `WS /ws/sessions/{session_id}/events?since_seq=0` | Real-time semantic JSON event stream (`audio.chunk` excluded by default) |
| `GET /api/sessions/{session_id}/events?since_seq=0` | SSE fallback event stream (`text/event-stream`, `audio.chunk` excluded by default) |
| `WS /ws/sessions/{session_id}/audio/{track}?role=ambient\|query` | Persistent binary PCM16LE audio ingest (`1008` invalid role, `1003` invalid text; JSON `{"type":"eos"}` flushes without closing WS; single-active-writer guard ensures stale disconnects never emit `audio.eos` onto live tracks) |
| `POST /api/sessions/{session_id}/inputs` | Submit interactive operator text/voice prompt `{text, modality?, target?, reply_to?}` -> emits `user.input` |
| `POST /api/sessions/{session_id}/state/{namespace}` | Patch or replace rolling state `{patch, mode?, source?}` -> emits `state.patch` |
| `PUT / DELETE /api/sessions/{session_id}/context/{name}` | Attach/update (`{content}`) or remove a session context document (resume, JD, slides, playbook) |
| `POST /api/sessions/{session_id}/speakers/{speaker_id}` | Rename, set/clear `role`, set `color`, or merge/unmerge (`merge_into`) -> emits `speaker.updated` |
| `POST /api/sessions/{session_id}/segments/{seg_id}/speaker` | Reassign a single transcript segment to `{speaker_id}` -> emits `speaker.updated(seg_id=...)` (live-synced in Web UI) |
| `POST /api/sessions/{session_id}/cards` | Push or upsert (optional `card_id`, `reply_to`, `ttl_sec`; `ttl_sec=0` removes/clears an existing `card_id`) -> emits `card.emit` |
| `GET /api/sessions/{session_id}/media/{media_id}` | Progressive audio stream from memory-only `MediaStore` (`Cache-Control: no-store`, `X-Sidear-Channel`, optional `X-Sidear-Sample-Rate`) |
| `POST /api/sessions/{session_id}/media/stop` | Cancel active `MediaStore` streams & emit barge-in `media.out(action="stop")` (`{channel?, media_id?}`) |
| `GET /api/sessions/{session_id}/export?format=md\|json` | Export live session snapshot as rendered Markdown (`text/markdown` attachment, default; optional `include_cards=false`) or JSON (`404` unknown session, `422` invalid format) |
| `POST /mcp` (Streamable HTTP via `sidear serve`, or `sidear mcp` stdio) | `McpBridge` 9 Live MCP tools: `session_get_transcript` (`since_seq`, `query`), `session_get_speakers`, `session_get_state`, `session_get_context`, `session_get_inputs`, `session_patch_state`, `session_emit_card` (`reply_to`), `session_update_speaker` (optional `seg_id` for single-segment reassign), `session_emit_media` |

---

## Privacy & Security Defaults

- **Memory-only audio & private `query` tracks by default**: `AudioRingBuffer` and `MediaStore` discard all audio on session close; `--record` disk WAV recording is strictly opt-in and skips `TrackRole.QUERY` (private PTT) tracks by default.
- **Single Playback Authority**: Web UI `media.out` audio playback defaults **OFF (muted)** to prevent accidental `TTS -> system loopback -> ASR` feedback loops when a host loopback capture sidecar is active.
- **Read-only agent sandbox**: Live spoken audio is untrusted input. External CLI agents (`agy`, `codex`) bridged via `McpBridge` must run in a read-only sandbox with a strict tool allowlist to prevent prompt injection from modifying local files or running destructive commands.
- **Localhost binding by default**: Binds to `127.0.0.1` unless explicitly configured otherwise.

Read [SECURITY.md](SECURITY.md) for the full threat model and vulnerability reporting process.

---

## Documentation & License

- [design/user-design.md](design/user-design.md) — User Design anchor (persistent product, UX, and principles baseline)
- [design/README.md](design/README.md) — Full design index, repository layout map, and archived iteration specs
- [design/architecture.md](design/architecture.md) — Root single-path architecture design and event schemas
- [design/server-boundaries.md](design/server-boundaries.md) — Server extension boundaries, single-path wiring, and Qwen 3.1 streaming ASR
- [design/app-api.md](design/app-api.md) — Shared desktop/mobile/CLI session, quality, diagnostics, and pairing API contract
- [design/desktop-client.md](design/desktop-client.md) — Client architecture (`sidear-io` / `desktop` / `web`) and local build limits
- [design/v1-foundation.md](design/v1-foundation.md) — v1 foundation blueprint: 8×7 building blocks, L0→L3 roadmap, invariants & verified platform constraints
- [desktop/README.md](desktop/README.md) — Tauri v2 desktop app development, Windows NSIS packaging, and config paths
- [deploy/README.md](deploy/README.md) — Linux Docker server deployment, pairing workflow, and opt-in diagnostics
- [benchmarks/README.md](benchmarks/README.md) — Offline local speaker regression benchmark and results
- [AGENTS.md](AGENTS.md) — Core invariants and repository map for developers & coding agents
- [CONTRIBUTING.md](CONTRIBUTING.md) — Contribution guidelines and verification gates
- [SECURITY.md](SECURITY.md) — Audio privacy, read-only agent sandbox policy, and vulnerability reporting
- [LICENSE](LICENSE) — Released under the MIT License
