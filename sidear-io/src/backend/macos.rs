//! Compile-ready macOS audio & PTT backend stub (Phase 3: ScreenCaptureKit / CoreAudio).
//!
//! Exposes the full platform backend interface so shared crates (`sidear_io` + Tauri desktop)
//! compile cleanly on macOS while surfacing clear diagnostics before native capture lands.

use bytes::Bytes;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::{AudioDevice, CaptureConfig, CaptureStatus, PttEvent};

const MACOS_PHASE3_MSG: &str =
    "requires Phase-3 ScreenCaptureKit / CoreAudio integration on macOS (not yet implemented)";

/// No-op RAII ducking guard placeholder for macOS.
pub struct DuckGuard;

impl Drop for DuckGuard {
    fn drop(&mut self) {}
}

pub async fn list_devices() -> Result<Vec<AudioDevice>, String> {
    Err(format!("macOS audio device enumeration {MACOS_PHASE3_MSG}"))
}

pub async fn spawn_capture(
    _cfg: CaptureConfig,
    _tx: mpsc::Sender<Bytes>,
    _status_tx: Option<mpsc::Sender<CaptureStatus>>,
    _cancel: CancellationToken,
) -> Result<JoinHandle<()>, String> {
    Err(format!("macOS audio capture {MACOS_PHASE3_MSG}"))
}

pub async fn play_pcm_stream(
    _sample_rate: u32,
    _channels: u16,
    _rx: mpsc::Receiver<Bytes>,
    _cancel: CancellationToken,
) -> Result<(), String> {
    Err(format!("macOS audio playback {MACOS_PHASE3_MSG}"))
}

pub fn spawn_ptt(
    _ptt_key: &str,
    _tx: mpsc::Sender<PttEvent>,
    _cancel: CancellationToken,
) -> Result<JoinHandle<()>, String> {
    Err(format!("macOS Push-to-Talk {MACOS_PHASE3_MSG}"))
}

pub fn start_duck(_level: f32, _include_pid: Option<u32>) -> Result<DuckGuard, String> {
    Err(format!("macOS audio ducking {MACOS_PHASE3_MSG}"))
}

pub fn recover_stale_duck() {}
