# Contributing to Sidear

Thank you for your interest in contributing to **Sidear**!

## Architectural Guardrails (Read First)

Before proposing a feature or opening a pull request, read:
- [design/architecture.md](design/architecture.md) — root single-path design and event contract
- [AGENTS.md](AGENTS.md) — repository invariants, layout, and commands

Every contribution must preserve Sidear's core invariants:

1. **Zero dual paths in core**: New capabilities (audio capture, replay, ASR, native audio-LLM, fast LLM, external CLI agent bridge, TTS, subtitle/HUD/audio/archive sinks) must be implemented as subclasses of the 3 core ABCs (`Source`, `Processor`, `Sink`) in `src/sidear/core/base.py`.
2. **Audio never enters the JSON bus**: Raw PCM frames stay in `AudioRingBuffer` (ephemeral in-memory by default) and move across `EventBus` strictly via lightweight `audio_ref` pointers.
3. **Uniform gating**: Slow or external-API `Processor` plugins must rely on `GatePolicy` (`cooldown_ms`, `single_flight`, `min_chars`, `predicate`) rather than ad-hoc background queues.
4. **Read-only agent sandboxing**: Any `Processor` invoking external CLI agents (`agy`, `codex`, etc.) on live speech must enforce a strictly read-only sandbox (see [SECURITY.md](SECURITY.md)).
5. **Offline-deterministic tests**: Unit and integration tests must run cleanly without live API keys or network calls.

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
   uv sync
   cp .env.example .env
   cd web && npm install && cd ..
   ```
   Never commit `.env`, API keys, or private audio recordings (`*.wav`, `*.pcm`, `recordings/`).

4. **Run verification gates before submitting**:
   ```bash
   # Python lint & tests
   uv run ruff check .
   uv run pytest

   # Web Sink typecheck & build
   cd web
   npm run typecheck
   npm run build
   ```

5. **Commit messages**: Follow [Conventional Commits](https://www.conventionalcommits.org/):
   - `feat:` new plugin, endpoint, or capability
   - `fix:` bug fix
   - `docs:` documentation updates
   - `refactor:` code restructuring without behavior change
   - `test:` test additions or fixes
   - `chore:` build, CI, or dependency maintenance

## Pull Request Checklist

- [ ] Changes respect the single-path `Source -> Core Bus ⇄ Processor -> Sink` contract.
- [ ] `uv run ruff check .` and `uv run pytest` pass without live API keys.
- [ ] `npm run typecheck` and `npm run build` pass in `web/` (when touching frontend files).
- [ ] No secrets, `.env` files, or private audio assets are included in the diff.
- [ ] Documentation (`README.md`, `README_CN.md`, or `design/architecture.md`) is updated if contracts or CLI commands change.
