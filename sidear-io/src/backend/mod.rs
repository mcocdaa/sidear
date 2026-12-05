//! OS-agnostic platform audio & PTT backend boundary.
//!
//! Platform implementations live in `linux.rs` and `windows.rs` and expose the
//! exact same four primitives (`spawn_capture`, `play_pcm_stream`, `spawn_ptt`,
//! `start_duck`) plus RAII `DuckGuard`.

use bytes::Bytes;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// Default capture sample rate (16 kHz mono PCM16LE, matching Sidear Core `AudioRingBuffer`).
pub const CAPTURE_SAMPLE_RATE: u32 = 16_000;

/// Physical or virtual audio capture source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CaptureKind {
    /// System loopback capture.
    ///
    /// - `exclude_self`: exclude this process tree (Windows `EXCLUDE_TARGET_PROCESS_TREE(self_pid)`,
    ///   Linux isolated sink monitor). Ignored when `include_pid` is `Some`.
    /// - `include_pid`: optional Windows per-process loopback mode (`INCLUDE_TARGET_PROCESS_TREE`).
    /// - `device`: optional OS device/source name override (e.g. Linux PulseAudio monitor source).
    Loopback {
        exclude_self: bool,
        include_pid: Option<u32>,
        device: Option<String>,
    },
    /// Microphone capture.
    Mic { device: Option<String> },
}

/// Configuration for a mono PCM16LE capture stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaptureConfig {
    pub kind: CaptureKind,
    pub sample_rate: u32,
    pub chunk_ms: u32,
}

impl CaptureConfig {
    /// Expected mono PCM16LE chunk size in bytes (always 2-byte sample-aligned).
    #[allow(dead_code)] // Called by platform backends (Wave 2 linux.rs / windows.rs).
    pub fn chunk_bytes(&self) -> usize {
        let frames = ((self.sample_rate as u64) * (self.chunk_ms as u64) / 1000).max(1) as usize;
        frames * 2
    }
}

/// Push-to-Talk edge event emitted by global hotkey or terminal toggle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)] // Constructed by platform backends (Wave 2 linux.rs / windows.rs).
pub enum PttEvent {
    Pressed,
    Released,
}

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
use linux as imp;

#[cfg(target_os = "windows")]
mod windows;
#[cfg(target_os = "windows")]
use windows as imp;

#[cfg(not(any(target_os = "linux", target_os = "windows")))]
mod imp {
    use super::*;

    pub struct DuckGuard;

    pub fn spawn_capture(
        _cfg: CaptureConfig,
        _tx: mpsc::Sender<Bytes>,
        _cancel: CancellationToken,
    ) -> Result<JoinHandle<()>, String> {
        Err("audio capture is not implemented on this platform".to_string())
    }

    pub async fn play_pcm_stream(
        _sample_rate: u32,
        _channels: u16,
        _rx: mpsc::Receiver<Bytes>,
        _cancel: CancellationToken,
    ) -> Result<(), String> {
        Err("audio playback is not implemented on this platform".to_string())
    }

    pub fn spawn_ptt(
        _ptt_key: &str,
        _tx: mpsc::Sender<PttEvent>,
        _cancel: CancellationToken,
    ) -> Result<JoinHandle<()>, String> {
        Err("PTT is not implemented on this platform".to_string())
    }

    pub fn start_duck(_level: f32, _include_pid: Option<u32>) -> Result<DuckGuard, String> {
        Err("audio ducking is not implemented on this platform".to_string())
    }
}

/// RAII guard that restores ducked OS audio session volumes when dropped.
pub struct DuckGuard {
    _inner: imp::DuckGuard,
}

/// Spawn a mono PCM16LE capture worker pushing chunks into `tx` until `cancel` fires.
pub fn spawn_capture(
    cfg: CaptureConfig,
    tx: mpsc::Sender<Bytes>,
    cancel: CancellationToken,
) -> Result<JoinHandle<()>, String> {
    imp::spawn_capture(cfg, tx, cancel)
}

/// Play an interleaved PCM16LE audio stream from `rx` at `(sample_rate, channels)`.
///
/// Implementations MUST stop and flush hardware audio buffers within `<25ms`
/// when `cancel` is triggered.
pub async fn play_pcm_stream(
    sample_rate: u32,
    channels: u16,
    rx: mpsc::Receiver<Bytes>,
    cancel: CancellationToken,
) -> Result<(), String> {
    imp::play_pcm_stream(sample_rate, channels, rx, cancel).await
}

/// Spawn the OS Push-to-Talk listener emitting `Pressed`/`Released` edges until `cancel` fires.
pub fn spawn_ptt(
    ptt_key: &str,
    tx: mpsc::Sender<PttEvent>,
    cancel: CancellationToken,
) -> Result<JoinHandle<()>, String> {
    imp::spawn_ptt(ptt_key, tx, cancel)
}

/// Duck non-self (or `include_pid`) OS audio sessions to `level` (`0.0..=1.0`), restoring on drop.
pub fn start_duck(level: f32, include_pid: Option<u32>) -> Result<DuckGuard, String> {
    imp::start_duck(level, include_pid).map(|inner| DuckGuard { _inner: inner })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunk_bytes_is_sample_aligned() {
        let cfg = CaptureConfig {
            kind: CaptureKind::Mic { device: None },
            sample_rate: CAPTURE_SAMPLE_RATE,
            chunk_ms: 20,
        };
        assert_eq!(cfg.chunk_bytes(), 640);

        let cfg32 = CaptureConfig {
            kind: CaptureKind::Loopback {
                exclude_self: true,
                include_pid: None,
                device: None,
            },
            sample_rate: CAPTURE_SAMPLE_RATE,
            chunk_ms: 32,
        };
        assert_eq!(cfg32.chunk_bytes(), 1024);
    }
}
