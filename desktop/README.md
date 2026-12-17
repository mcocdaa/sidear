# Sidear Desktop (Tauri v2)

Thin desktop host wrapping `web/` and the native `sidear-io` Rust capture engine (`sidear_io`). Closing the window hides it to the system tray while capture continues; **Quit** from the tray flushes `audio.eos` and restores audio ducking before exit.

## Prerequisites

- Rust stable (`rustup`) and Node.js 22 with npm. The commands below use the same Tauri CLI version as CI.
- **Windows**: MSVC Build Tools + WebView2 (preinstalled on Windows 10/11).
- **Linux**: `libgtk-3-dev`, `libwebkit2gtk-4.1-dev`, `libayatana-appindicator3-dev`, and PulseAudio / PipeWire-Pulse (`pactl`). Cross-checking `x86_64-pc-windows-msvc` from Linux also requires `llvm-rc` (`llvm` package).
- **macOS**: Xcode Command Line Tools (native capture is a Phase-3 stub; live captions work today).

## Development & Bundles

Start a [Sidear server](../deploy/README.md) or run `uv run --frozen --extra speakers sidear serve` from the repository root with your ASR configured. For a paired server, generate a desktop code with `sidear pair desktop --token-file FILE`. Enter the server URL and code in the app. Each start creates a new session. Saving diagnostic audio requires explicit consent for that session.

Run these commands from the repository root. Choose either development or packaging after installing dependencies.

```bash
npm ci --prefix web
cd desktop

# Start Vite and the native host
npm exec --yes --package=@tauri-apps/cli@2.13.1 -- tauri dev

# Windows x64 NSIS installer
npm exec --yes --package=@tauri-apps/cli@2.13.1 -- tauri build --ci --bundles nsis -- --locked
```

The [Release workflow](../.github/workflows/release.yml) runs on `v*` tags and manual `workflow_dispatch`: after verifying version parity and checks, its read-only Windows packaging job builds the shared UI, runs native release tests with embedded assets, and produces the unsigned NSIS installer and its SHA-256 checksum (uploaded as workflow artifacts for 14 days, and published to the GitHub Release on `v*` tags). Compare the output of `Get-FileHash -Algorithm SHA256 .\<installer>.exe` with the checksum before testing. Regular branch commits only run fast code checks in [CI](../.github/workflows/ci.yml) without building installers.

For local host checks, run `npm run build --prefix web` at the repository root. Then run `cargo fmt --check`, `cargo clippy --locked --all-targets -- -D warnings`, and `cargo test --locked` in `desktop/src-tauri`.

## Config Path

- **Windows**: `%APPDATA%\Sidear\config.json`
- **macOS**: `~/Library/Application Support/Sidear/config.json`
- **Linux**: `$XDG_CONFIG_HOME/sidear/config.json` (fallback `~/.config/sidear/config.json`, mode `0600`)
