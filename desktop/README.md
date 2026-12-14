# Sidear Desktop (Tauri v2)

Thin desktop host wrapping `web/` and the native `sidear-io` Rust capture engine (`sidear_io`). Closing the window hides it to the system tray while capture continues; **Quit** from the tray flushes `audio.eos` and restores audio ducking before exit.

## Prerequisites

- Rust stable (`rustup`), Node.js (`cd web && npm ci`), and Tauri CLI (`cargo install tauri-cli --version ^2`).
- **Windows**: MSVC Build Tools + WebView2 (preinstalled on Windows 10/11).
- **Linux**: `libgtk-3-dev`, `libwebkit2gtk-4.1-dev`, `libayatana-appindicator3-dev`, and PulseAudio / PipeWire-Pulse (`pactl`). Cross-checking `x86_64-pc-windows-msvc` from Linux also requires `llvm-rc` (`llvm` package).
- **macOS**: Xcode Command Line Tools (native capture is a Phase-3 stub; live captions work today).

## Development & Bundles

```bash
# Start backend (or point the app at a remote Sidear server)
uv run --frozen sidear serve

# Dev mode (starts Vite in ../../web automatically)
cd desktop/src-tauri && cargo tauri dev

# Production installer / bundle (Windows NSIS/MSI, Linux deb/AppImage, macOS .app/.dmg)
cd desktop/src-tauri && cargo tauri build

# Offline verification (build ../../web/dist first via: cd web && npm run build)
cd desktop/src-tauri
cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test
cargo check --target x86_64-pc-windows-msvc
cargo clippy --target x86_64-pc-windows-msvc --all-targets -- -D warnings
```

## Config Path

- **Windows**: `%APPDATA%\Sidear\config.json`
- **macOS**: `~/Library/Application Support/Sidear/config.json`
- **Linux**: `$XDG_CONFIG_HOME/sidear/config.json` (fallback `~/.config/sidear/config.json`, mode `0600`)
