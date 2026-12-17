# Contributing to Sidear

Thank you for your interest in contributing to **Sidear**!

## Architectural Guardrails (Read First)

Before proposing a feature or opening a pull request, read:
- [design/user-design.md](design/user-design.md) — user-mandated product, UX, and architecture anchor
- [design/README.md](design/README.md) — full design index and repository layout
- [design/architecture.md](design/architecture.md) — root single-path design and event contract
- [design/server-boundaries.md](design/server-boundaries.md) and [design/app-api.md](design/app-api.md) — server extension boundaries and shared client-server API contract
- [design/desktop-client.md](design/desktop-client.md) — desktop, capture sidecar, shared Web UI, and local Cargo build limits
- [AGENTS.md](AGENTS.md) — repository invariants, layout, and commands

Every contribution must preserve Sidear's core invariants:

1. **Honest layering, zero dual paths**: Pipeline capabilities (audio capture, replay, ASR, native audio-LLM, fast LLM, managed CLI agent runner, TTS, subtitle/audio/archive sinks) must subclass one of the 3 symmetric ABCs (`Source.run(ctx)`, `Processor.on_event(ctx, event)`, `Sink.on_event(ctx, event)`) in `src/sidear/core/base.py`, with explicit `subscribes` (`()` matches nothing; wildcard requires `("*",)`). External transport/control adapters (`src/sidear/server.py` and `src/sidear/mcp_bridge.py` `McpBridge`) sit directly over `SessionManager` — never fake `Processor` inheritance.
2. **Single mechanism per job**: Do not duplicate servers, transports, or thin wrapper helpers. `sidear serve` is the sole HTTP/WS/SSE/Web Sink + Streamable HTTP `/mcp` server (including `--replay WAV`); `sidear replay <wav>` is pure local CLI replay (no HTTP server); `sidear mcp` is pure `stdio` MCP.
3. **Audio boundary & `audio.eos`**: Raw PCM frames stay in `AudioRingBuffer` (ephemeral in-memory by default); high-frequency `audio.chunk` events circulate strictly as ephemeral live dispatches carrying `audio_ref` pointers (excluded from semantic log history and default UI WS/SSE streams). Sources and WS ingest emit `audio.eos` (`ctx.end_track(track)`) so ASR flushes trailing speech cleanly.
4. **Uniform gating**: Slow or external-API `Processor` plugins must rely on `GatePolicy` (`cooldown_ms`, `single_flight`, `min_chars`, `predicate`) rather than ad-hoc background queues.
5. **Read-only agent sandboxing**: Any `Processor` invoking external CLI agents (`agy`, `codex`, etc.) on live speech must enforce a strictly read-only sandbox (see [SECURITY.md](SECURITY.md)).
6. **Offline-deterministic tests**: Unit and integration tests must run cleanly without live API keys or network calls.

## Development Workflow

1. **Open an issue first** for major architectural changes or new plugin contracts.
2. **Fork and create a branch**:
   ```bash
   git checkout -b feat/your-change
   # or
   git checkout -b fix/your-bugfix
   ```
3. **Set up your local environment** (Python 3.12+, [`uv`](https://docs.astral.sh/uv/), Node.js 22+):
   ```bash
   uv sync --frozen
   cp .env.example .env
   cd web && npm install && cd ..
   ```
   Never commit `.env`, API keys, or private audio recordings (`*.wav`, `*.pcm`, `recordings/`). Use `--frozen` with `uv` locally so `uv.lock` stays pinned to official PyPI.

4. **Run verification gates before submitting**:
   ```bash
   # Python lint, formatting, static typecheck & offline tests
   uv run --frozen ruff check .
   uv run --frozen ruff format --check src tests
   uv run --frozen ty check src
   uv run --frozen pytest

   # Web Sink UI guardrails, typecheck, unit tests & build
   cd web
   npm run lint
   npm run typecheck
   npm test
   npm run build
   cd ..

   # Native Rust audio sidecar & desktop host formatting, clippy & tests
   # Run from inside this checkout so .cargo/config.toml limits concurrent jobs
   cd sidear-io
   cargo fmt --check
   cargo clippy --locked --all-targets -- -D warnings
   cargo test --locked
   cd ../desktop/src-tauri
   cargo fmt --check
   cargo clippy --locked --all-targets -- -D warnings
   cargo test --locked
   ```

5. **Commit messages**: Follow [Conventional Commits](https://www.conventionalcommits.org/):
   - `feat:` new plugin, endpoint, or capability
   - `fix:` bug fix
   - `docs:` documentation updates
   - `refactor:` code restructuring without behavior change
   - `test:` test additions or fixes
   - `chore:` build, CI, or dependency maintenance

## Pull Request Checklist

- [ ] Changes respect the honest single-path contract (`Source -> Core Bus ⇄ Processor -> Sink`, with external transports like `server.py` / `McpBridge` over `SessionManager`).
- [ ] `uv run --frozen ruff check .`, `uv run --frozen ruff format --check src tests`, `uv run --frozen ty check src`, and `uv run --frozen pytest` pass without live API keys.
- [ ] `npm run lint`, `npm run typecheck`, `npm test`, and `npm run build` pass in `web/` (when touching frontend files).
- [ ] `cargo fmt --check`, `cargo clippy --locked --all-targets -- -D warnings`, and `cargo test --locked` pass in `sidear-io/` and `desktop/src-tauri/` (when touching Rust files).
- [ ] No secrets, `.env` files, or private audio assets are included in the diff.
- [ ] Documentation (`README.md`, `README_CN.md`, `AGENTS.md`, `.env.example`, or `design/` specs) is updated if contracts, env vars, or CLI commands change.
