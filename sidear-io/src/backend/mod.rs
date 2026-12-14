//! OS-agnostic platform audio & PTT backend boundary.
//!
//! Platform implementations (`linux.rs`, `windows.rs`, `macos.rs`) expose the same primitives:
//! `list_devices`, `spawn_capture`, `play_pcm_stream`, `spawn_ptt`, `start_duck`,
//! `recover_stale_duck`, and RAII `DuckGuard`.

use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

/// Cross-platform audio endpoint kind matching the desktop IPC schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AudioDeviceKind {
    #[serde(rename = "loopback")]
    Loopback,
    #[serde(rename = "mic")]
    Mic,
}

/// Cross-platform enumerated audio endpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AudioDevice {
    pub id: String,
    pub name: String,
    pub kind: AudioDeviceKind,
    pub is_default: bool,
}

/// Default capture sample rate (16 kHz mono PCM16LE, matching Sidear Core `AudioRingBuffer`).
pub const CAPTURE_SAMPLE_RATE: u32 = 16_000;
/// Safe upper bounds for PCM playback/capture (prevents integer overflow / OOM).
pub const MAX_PCM_SAMPLE_RATE: u32 = 192_000;
pub const MAX_PCM_CHANNELS: u16 = 2;
/// Bounded exponential backoff bounds for capture stream reopen loops.
#[cfg_attr(
    not(any(target_os = "linux", target_os = "windows", test)),
    allow(dead_code)
)]
pub const CAPTURE_REOPEN_INITIAL: Duration = Duration::from_millis(200);
#[cfg_attr(
    not(any(target_os = "linux", target_os = "windows", test)),
    allow(dead_code)
)]
pub const CAPTURE_REOPEN_MAX: Duration = Duration::from_secs(2);
/// Post-playback tail suppression window for Linux half-duplex default-monitor loopback.
#[cfg_attr(not(any(target_os = "linux", test)), allow(dead_code))]
pub const PLAYBACK_TAIL_GUARD: Duration = Duration::from_millis(150);

/// Validate PCM16LE `(sample_rate, channels)` against shared bounds (`1..=192000`, `1..=2`).
pub fn validate_pcm_format(sample_rate: u32, channels: u16) -> Result<(), String> {
    if sample_rate == 0 || sample_rate > MAX_PCM_SAMPLE_RATE {
        return Err(format!(
            "invalid PCM sample_rate {sample_rate} (expected 1..={MAX_PCM_SAMPLE_RATE})"
        ));
    }
    if channels == 0 || channels > MAX_PCM_CHANNELS {
        return Err(format!(
            "invalid PCM channels {channels} (expected 1..={MAX_PCM_CHANNELS})"
        ));
    }
    Ok(())
}

/// Half-duplex capture suppression state machine: drops frames while `playing` is true
/// and for `tail` after playback ends so output pipeline latency never feeds back.
#[cfg_attr(not(any(target_os = "linux", test)), allow(dead_code))]
pub fn should_suppress_capture(
    playing: bool,
    tail_until: &mut Option<Instant>,
    now: Instant,
    tail: Duration,
) -> bool {
    if playing {
        *tail_until = Some(now + tail);
        true
    } else if tail_until.is_some_and(|until| now < until) {
        true
    } else {
        *tail_until = None;
        false
    }
}

/// Physical or virtual audio capture source.
#[derive(Debug, Clone)]
pub enum CaptureKind {
    /// System loopback capture (`exclude_self`: Windows `EXCLUDE_TARGET_PROCESS_TREE`,
    /// `mute_gate`: Linux half-duplex playback gate when default monitor shares playback sink).
    Loopback {
        #[cfg_attr(not(target_os = "windows"), allow(dead_code))]
        exclude_self: bool,
        include_pid: Option<u32>,
        device: Option<String>,
        #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
        mute_gate: Option<Arc<AtomicBool>>,
    },
    /// Microphone capture.
    Mic {
        device: Option<String>,
        /// Request raw un-processed capture (Windows `AUDCLNT_STREAMOPTIONS_RAW`) when Sidear AEC3 is active.
        #[cfg_attr(not(target_os = "windows"), allow(dead_code))]
        raw_mode: bool,
    },
}

/// Lifecycle status transitions emitted by platform audio capture threads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CaptureStatus {
    /// Capture stream is open and actively reading.
    Healthy { track: &'static str },
    /// Capture stream encountered a recoverable error or device switch and is reopening.
    Reopening { track: &'static str, reason: String },
    /// Capture stream failed permanently or could not be opened.
    Failed { track: &'static str, reason: String },
}

/// Best-effort non-blocking status notification helper for OS capture threads.
#[cfg_attr(
    not(any(target_os = "linux", target_os = "windows", test)),
    allow(dead_code)
)]
pub fn notify_capture_status(tx: Option<&mpsc::Sender<CaptureStatus>>, status: CaptureStatus) {
    if let Some(tx) = tx {
        let _ = tx.try_send(status);
    }
}

/// Sleep on an OS worker thread in <=50ms chunks so shutdown cancels promptly.
#[cfg_attr(
    not(any(target_os = "linux", target_os = "windows", test)),
    allow(dead_code)
)]
pub fn sleep_thread_cancellable(delay: Duration, cancel: &CancellationToken) -> bool {
    let deadline = Instant::now() + delay;
    while Instant::now() < deadline {
        if cancel.is_cancelled() {
            return false;
        }
        std::thread::sleep(
            deadline
                .saturating_duration_since(Instant::now())
                .min(Duration::from_millis(50)),
        );
    }
    !cancel.is_cancelled()
}

/// Configuration for a mono PCM16LE capture stream.
#[derive(Debug, Clone)]
pub struct CaptureConfig {
    pub kind: CaptureKind,
    pub sample_rate: u32,
    pub chunk_ms: u32,
}

impl CaptureConfig {
    /// Expected mono PCM16LE chunk size in bytes (always 2-byte sample-aligned).
    pub fn chunk_bytes(&self) -> usize {
        let frames = ((self.sample_rate as u64) * (self.chunk_ms as u64) / 1000).max(1) as usize;
        frames * 2
    }
}

/// Push-to-Talk edge event emitted by global hotkey (`Pressed`/`Released`) or terminal (`Toggle`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)] // Variants are platform-specific (Toggle on Linux, Pressed/Released on Windows).
pub enum PttEvent {
    Pressed,
    Released,
    Toggle,
}

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
use linux as imp;
#[cfg(target_os = "linux")]
pub use linux::parse_pactl_sources;

#[cfg(target_os = "windows")]
mod windows;
#[cfg(target_os = "windows")]
use windows as imp;

#[cfg(target_os = "macos")]
mod macos;
#[cfg(target_os = "macos")]
use macos as imp;

#[cfg(not(any(target_os = "linux", target_os = "windows", target_os = "macos")))]
mod imp {
    use super::*;
    use bytes::Bytes;
    use tokio::sync::mpsc;
    use tokio::task::JoinHandle;
    use tokio_util::sync::CancellationToken;

    pub struct DuckGuard;
    pub async fn list_devices() -> Result<Vec<AudioDevice>, String> {
        Err("audio device enumeration is not implemented on this platform".into())
    }
    pub async fn spawn_capture(
        _: CaptureConfig,
        _: mpsc::Sender<Bytes>,
        _: Option<mpsc::Sender<CaptureStatus>>,
        _: CancellationToken,
    ) -> Result<JoinHandle<()>, String> {
        Err("audio capture is not implemented on this platform".into())
    }
    pub async fn play_pcm_stream(
        _: u32,
        _: u16,
        _: mpsc::Receiver<Bytes>,
        _: CancellationToken,
    ) -> Result<(), String> {
        Err("audio playback is not implemented on this platform".into())
    }
    pub fn spawn_ptt(
        _: &str,
        _: mpsc::Sender<PttEvent>,
        _: CancellationToken,
    ) -> Result<JoinHandle<()>, String> {
        Err("PTT is not implemented on this platform".into())
    }
    pub fn start_duck(_: f32, _: Option<u32>) -> Result<DuckGuard, String> {
        Err("audio ducking is not implemented on this platform".into())
    }
    pub fn recover_stale_duck() {}
}

pub use imp::{
    list_devices, play_pcm_stream, recover_stale_duck, spawn_capture, spawn_ptt, start_duck,
    DuckGuard,
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunk_bytes_format_and_half_duplex_gate() {
        let mic = CaptureConfig {
            kind: CaptureKind::Mic {
                device: None,
                raw_mode: false,
            },
            sample_rate: CAPTURE_SAMPLE_RATE,
            chunk_ms: 20,
        };
        assert_eq!(mic.chunk_bytes(), 640);
        let sys = CaptureConfig {
            kind: CaptureKind::Loopback {
                exclude_self: true,
                include_pid: None,
                device: None,
                mute_gate: None,
            },
            sample_rate: CAPTURE_SAMPLE_RATE,
            chunk_ms: 32,
        };
        assert_eq!(sys.chunk_bytes(), 1024);

        assert!(validate_pcm_format(16_000, 1).is_ok());
        assert!(validate_pcm_format(192_000, 2).is_ok());
        assert!(validate_pcm_format(0, 1).is_err());
        assert!(validate_pcm_format(192_001, 1).is_err());
        assert!(validate_pcm_format(16_000, 0).is_err());
        assert!(validate_pcm_format(16_000, 3).is_err());

        let (t0, tail, mut until) = (Instant::now(), PLAYBACK_TAIL_GUARD, None);
        assert!(!should_suppress_capture(false, &mut until, t0, tail));
        assert!(should_suppress_capture(true, &mut until, t0, tail));
        assert!(should_suppress_capture(
            false,
            &mut until,
            t0 + Duration::from_millis(50),
            tail
        ));
        assert!(!should_suppress_capture(false, &mut until, t0 + tail, tail));
        assert!(until.is_none());
    }

    #[test]
    fn audio_device_serializes_with_desktop_ipc_schema() {
        let dev = AudioDevice {
            id: "dev-1".into(),
            name: "USB Headset".into(),
            kind: AudioDeviceKind::Loopback,
            is_default: true,
        };
        let val = serde_json::to_value(&dev).unwrap();
        assert_eq!(val["id"], "dev-1");
        assert_eq!(val["name"], "USB Headset");
        assert_eq!(val["kind"], "loopback");
        assert_eq!(val["is_default"], true);
        let decoded: AudioDevice = serde_json::from_value(val).unwrap();
        assert_eq!(decoded, dev);

        let mic_json = serde_json::to_value(AudioDeviceKind::Mic).unwrap();
        assert_eq!(mic_json, "mic");
    }
}
