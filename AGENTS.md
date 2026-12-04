# Sidear

Sidear (an ear sidecar) is a local-first, remote-capable **real-time audio-semantic stream kernel**.

## Core Invariant: Single-Path Kernel

Read [design/architecture.md](design/architecture.md) before modifying architecture or adding capabilities.

- **Zero dual paths in core**: every capability (local/remote capture, replay, ASR, native audio LLM, fast LLM, external CLI agent, TTS, subtitles, HUD, archive) is a subclass of one of 3 ABCs in `src/sidear/core/base.py`: `Source`, `Processor`, `Sink`.
- **Audio never enters the JSON bus**: PCM16LE 16 kHz mono frames live in `AudioRingBuffer` (in-memory by default; opt-in disk recording only) and flow over `EventBus` strictly as lightweight `audio_ref` pointers (`{track}:{start_byte}:{end_byte}`).
- **Uniform gating**: every `Processor` is scheduled through `GatePolicy` (`cooldown_ms`, `single_flight`, `min_chars`, `predicate`) so slow LLM/agent plugins coalesce pending events instead of piling up queues.
- **Multi-track speaker isolation**: `speaker_id` is track-prefixed by default (`mic:spk_1`, `sys:spk_1`, `file:spk_1`) and unified retroactively via `speaker.updated` (`merge_into`).

## Layout

- `design/architecture.md` — root single-path design and event contract
- `src/sidear/core/` — models, `AudioRingBuffer`, `EventBus` + `GateRunner`, `SessionContext` + `SpeakerRegistry`, ABCs + `SidearRuntime`
- `src/sidear/sources/` — `FileReplaySource`, WebSocket PCM ingest
- `src/sidear/processors/` — `Processor` plugins (ASR, LLM, MCP bridge, etc.)
- `src/sidear/sinks/` — `Sink` plugins (CC subtitles, HUD, archive, etc.)
- `src/sidear/server.py` — FastAPI HTTP/SSE/WS server (`create_app`)
- `web/` — minimal Vite + TypeScript Web Sink UI
- `tests/` — pytest suite

## Commands

```bash
uv sync                    # create/update .venv
uv run pytest              # run tests
uv run ruff check .        # lint
```

## Security

- Never read, print, or commit `.env`. Copy `.env.example` for local config.
