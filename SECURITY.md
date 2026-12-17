# Security Policy

Sidear processes live meeting audio, transcripts, and AI agent interactions. Privacy and prompt-injection containment are first-class architectural invariants, not afterthoughts.

## Security & Privacy Model

### 1. Local Audio Privacy (Memory-Only by Default)
- **Ephemeral Ring Buffer**: `AudioRingBuffer` keeps raw PCM16LE audio strictly **in memory by default** and clears it when the session ends (burn-after-session).
- **Opt-In Disk Recording & Consent Diagnostics Only**: Raw audio tracks are never written to disk unless explicitly enabled (`--record` for the initial session, or `--diagnostics-dir` paired with explicit per-session `"diagnostics": true` consent for bounded incident clips stored locally on the server host). Private `TrackRole.QUERY` (PTT) tracks skip disk recording and diagnostics by default. Local `recordings/`, `*.wav`, and `*.pcm` paths are excluded in `.gitignore`.
- **No Raw Audio on JSON / UI Streams**: Raw PCM bytes never enter JSON streams; `audio.chunk` events carry lightweight `audio_ref` pointers as ephemeral live dispatches only (excluded from `EventBus` semantic history and default UI WS/SSE streams).
- **BYO External APIs**: When an external ASR or LLM `Processor` (such as `DeepSeekASRProcessor`) is enabled, only the audio/text required by that processor is transmitted directly to your configured provider using your own API key.

### 2. Read-Only Agent Sandbox Policy (Prompt-Injection Defense)
- **Spoken Audio Is Untrusted Input**: Remote participants in a call or audio replay can speak adversarial instructions intended to hijack downstream LLM/agent workflows.
- **Mandatory Read-Only Sandbox**: Any `AgentProcessor` or CLI agent (`agy`, `codex`, etc.) connected to Sidear **must execute inside a strictly read-only sandbox** with no arbitrary shell writes, filesystem mutations, credential access, or destructive side effects triggered by transcribed speech.
- **Scoped External MCP Bridge**: `McpBridge` (`src/sidear/mcp_bridge.py`, an external transport over `SessionManager` rather than a `Processor`) exposes only bounded session context and structured Sidear state (`speakers`, `state.patch`, `card.emit`) for explicitly registered sessions — never host execution privileges.

### 3. Secrets & Network Boundary
- **Secrets**: Store API keys exclusively in local `.env` (git-ignored) or process environment variables. Never commit `.env`, log `Authorization` headers, or embed live keys in tests or issue reports.
- **Local Binding & Revocable Pairing**: Sidear binds to `127.0.0.1:8765` by default. For multi-device or remote access, enable `--access-token-file` for one-time revocable desktop/viewer pairing (origin-bound native Bearer token on desktop, single-session read-only HttpOnly Cookie on mobile viewers) and terminate TLS via a same-origin HTTPS/WSS reverse proxy (or WireGuard/Tailscale) before exposing any endpoint.

## Reporting a Vulnerability

If you discover a security vulnerability or privacy leak in Sidear, **do not** open a public GitHub Issue.

Please report it privately through one of the following channels:
- **GitHub Private Vulnerability Reporting**: Open a confidential report under **Security -> Advisories** on [mcocdaa/sidear](https://github.com/mcocdaa/sidear/security/advisories).
- **Direct Maintainer Contact**: Contact `mcocdaa` via the public contact channels listed on their GitHub profile.

### Please Include
1. Vulnerability category and estimated severity
2. Affected components, files, or HTTP/WS/MCP endpoints
3. Step-by-step reproduction instructions or minimal proof of concept (with all secrets redacted)
4. Suggested fix or mitigation, if any

Maintainers aim to acknowledge vulnerability reports within **48 hours** and coordinate disclosure once a fix is released.
