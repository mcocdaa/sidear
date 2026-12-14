//! Embeddable Sidear Audio I/O runtime (`CaptureRuntime`), dual-track level metering,
//! WebRTC AEC3 mic routing, Push-to-Talk controller, and fault alert watcher.
//!
//! Shared identically by the `sidear-io` CLI binary and the Tauri desktop host.

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, watch, Notify};
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::aec::AecProcessor;
use crate::backend::{
    self, CaptureConfig, CaptureKind, CaptureStatus, DuckGuard, PttEvent, CAPTURE_SAMPLE_RATE,
};
use crate::config::{
    default_ptt_key, validate_chunk_ms, validate_duck, Config, DEFAULT_CHUNK_MS, DEFAULT_SERVER,
    DEFAULT_SESSION,
};
use crate::playback::run_playback_loop;
use crate::protocol::{AudioUploader, EventSubscriber, MediaClient, ServerEndpoint, TrackRole};

/// Normalized RMS threshold (~ -41.9 dBFS) above which an audio track is reported active.
pub const AUDIO_ACTIVE_RMS_THRESHOLD: f32 = 0.008;
/// Telemetry publication cadence (~12.5 Hz).
const TELEMETRY_TICK_INTERVAL: Duration = Duration::from_millis(80);
/// Silence window after which stale audio levels decay to zero (e.g. WASAPI loopback silence).
const LEVEL_STALE_AFTER: Duration = Duration::from_millis(250);
/// Must exceed Linux `CAPTURE_STOP_GRACE` (250ms) so in-flight capture finishes before EOS.
const PTT_MIC_JOIN_TIMEOUT: Duration = Duration::from_millis(400);
/// Shared safety auto-release ceiling for both Linux Enter-toggle and Windows global PTT.
const PTT_MAX_HOLD: Duration = Duration::from_secs(60);
/// Reopen duration / attempt threshold before surfacing a capture warning card.
const CAPTURE_REOPEN_ALERT_DELAY: Duration = Duration::from_secs(3);
const CAPTURE_REOPEN_ALERT_ATTEMPTS: usize = 4;
/// Bounded shutdown budgets ensuring `CaptureHandle::stop()` always completes within 2s.
const CAPTURE_STOP_TIMEOUT: Duration = Duration::from_millis(500);
const EOS_FLUSH_TIMEOUT: Duration = Duration::from_millis(600);
const SHUTDOWN_DEADLINE: Duration = Duration::from_secs(2);

/// Instantaneous audio level metrics for a PCM16LE mono chunk.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct TrackLevel {
    pub rms: f32,
    pub peak: f32,
    pub active: bool,
}

/// Compute normalized RMS (`0.0..=1.0`), peak (`0.0..=1.0`), and speech-activity flag for
/// mono PCM16LE bytes with zero heap allocations.
pub fn pcm16le_level(pcm: &[u8]) -> TrackLevel {
    let (pairs, _) = pcm.as_chunks::<2>();
    if pairs.is_empty() {
        return TrackLevel::default();
    }
    let mut sum_sq = 0.0_f64;
    let mut peak_abs: u32 = 0;
    for pair in pairs {
        let sample = i16::from_le_bytes(*pair);
        let abs = i32::from(sample).unsigned_abs();
        if abs > peak_abs {
            peak_abs = abs;
        }
        let norm = f64::from(sample) / 32_768.0;
        sum_sq += norm * norm;
    }
    let rms = ((sum_sq / pairs.len() as f64).sqrt() as f32).clamp(0.0, 1.0);
    let peak = (peak_abs as f32 / 32_768.0).clamp(0.0, 1.0);
    TrackLevel {
        rms,
        peak,
        active: rms >= AUDIO_ACTIVE_RMS_THRESHOLD,
    }
}

/// Lifecycle state of a single audio capture track (matches frozen desktop IPC schema).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TrackState {
    #[default]
    Idle,
    Healthy,
    Reopening,
    Failed,
}

/// Per-track telemetry snapshot exposed to desktop hosts and UI meters.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TrackTelemetry {
    pub enabled: bool,
    pub state: TrackState,
    pub rms: f32,
    pub peak: f32,
    pub active: bool,
    pub error: Option<String>,
}

/// Whole-runtime telemetry snapshot pushed at ~12 Hz and immediately on state transitions.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TelemetrySnapshot {
    pub running: bool,
    pub server_url: String,
    pub session_id: String,
    pub aec_active: bool,
    pub sys: TrackTelemetry,
    pub mic: TrackTelemetry,
    pub error: Option<String>,
}

/// Serializable runtime configuration for `CaptureRuntime::start`.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct CaptureOptions {
    pub server_url: String,
    pub session_id: String,
    pub auth_token: Option<String>,
    pub sys: bool,
    pub sys_device: Option<String>,
    pub include_pid: Option<u32>,
    pub mic: bool,
    pub mic_device: Option<String>,
    pub aec: bool,
    pub play: bool,
    pub ptt: bool,
    pub ptt_key: String,
    pub duck: Option<f32>,
    pub chunk_ms: u32,
}

impl Default for CaptureOptions {
    fn default() -> Self {
        Self {
            server_url: DEFAULT_SERVER.to_string(),
            session_id: DEFAULT_SESSION.to_string(),
            auth_token: None,
            sys: true,
            sys_device: None,
            include_pid: None,
            mic: false,
            mic_device: None,
            aec: true,
            play: true,
            ptt: true,
            ptt_key: default_ptt_key(),
            duck: None,
            chunk_ms: DEFAULT_CHUNK_MS,
        }
    }
}

impl fmt::Debug for CaptureOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CaptureOptions")
            .field("server_url", &self.server_url)
            .field("session_id", &self.session_id)
            .field(
                "auth_token",
                &self.auth_token.as_ref().map(|_| "<redacted>"),
            )
            .field("sys", &self.sys)
            .field("sys_device", &self.sys_device)
            .field("include_pid", &self.include_pid)
            .field("mic", &self.mic)
            .field("mic_device", &self.mic_device)
            .field("aec", &self.aec)
            .field("play", &self.play)
            .field("ptt", &self.ptt)
            .field("ptt_key", &self.ptt_key)
            .field("duck", &self.duck)
            .field("chunk_ms", &self.chunk_ms)
            .finish()
    }
}

impl CaptureOptions {
    pub fn from_config(cfg: Config, auth_token: Option<String>) -> Self {
        Self {
            server_url: cfg.server,
            session_id: cfg.session,
            auth_token,
            sys: cfg.sys,
            sys_device: cfg.sys_device,
            include_pid: cfg.include_pid,
            mic: cfg.mic,
            mic_device: cfg.mic_device,
            aec: cfg.aec,
            play: cfg.play,
            ptt: cfg.ptt,
            ptt_key: cfg.ptt_key,
            duck: cfg.duck,
            chunk_ms: cfg.chunk_ms,
        }
    }
}

impl From<Config> for CaptureOptions {
    fn from(cfg: Config) -> Self {
        Self::from_config(cfg, None)
    }
}

#[derive(Default)]
struct MeterInner {
    rms: f32,
    peak: f32,
    active: bool,
    has_fresh: bool,
    last_update: Option<Instant>,
}

/// Lightweight peak-holding per-track audio meter with automatic silence decay.
#[derive(Default)]
struct TrackMeter {
    inner: Mutex<MeterInner>,
}

impl TrackMeter {
    fn new() -> Self {
        Self::default()
    }

    fn record(&self, level: TrackLevel) {
        self.record_at(level, Instant::now());
    }

    fn record_at(&self, level: TrackLevel, now: Instant) {
        if let Ok(mut m) = self.inner.lock() {
            if m.has_fresh {
                m.rms = m.rms.max(level.rms);
                m.peak = m.peak.max(level.peak);
                m.active |= level.active;
            } else {
                m.rms = level.rms;
                m.peak = level.peak;
                m.active = level.active;
                m.has_fresh = true;
            }
            m.last_update = Some(now);
        }
    }

    fn sample(&self, now: Instant) -> TrackLevel {
        let Ok(mut m) = self.inner.lock() else {
            return TrackLevel::default();
        };
        let stale = m
            .last_update
            .is_none_or(|t| now.duration_since(t) > LEVEL_STALE_AFTER);
        if stale {
            *m = MeterInner::default();
            return TrackLevel::default();
        }
        let level = TrackLevel {
            rms: m.rms,
            peak: m.peak,
            active: m.active,
        };
        m.has_fresh = false;
        level
    }

    fn clear(&self) {
        if let Ok(mut m) = self.inner.lock() {
            *m = MeterInner::default();
        }
    }
}

/// Entrypoint for starting a live Sidear audio capture & playback runtime.
pub struct CaptureRuntime;

/// Live handle to a running `CaptureRuntime`, exposing ~12 Hz telemetry and clean EOS shutdown.
pub struct CaptureHandle {
    capture_cancel: CancellationToken,
    root_cancel: CancellationToken,
    capture_tasks: Vec<JoinHandle<()>>,
    upload_tasks: Vec<JoinHandle<()>>,
    telemetry_handle: Option<JoinHandle<()>>,
    other_tasks: Vec<JoinHandle<()>>,
    active_ambient_uploaders: Vec<AudioUploader>,
    duck_guard: Option<DuckGuard>,
    telemetry_tx: Arc<watch::Sender<TelemetrySnapshot>>,
    telemetry_rx: watch::Receiver<TelemetrySnapshot>,
}

impl Drop for CaptureHandle {
    fn drop(&mut self) {
        self.capture_cancel.cancel();
        self.root_cancel.cancel();
    }
}

impl CaptureHandle {
    /// Subscribe to ~12 Hz telemetry updates and immediate track state transitions.
    pub fn telemetry(&self) -> watch::Receiver<TelemetrySnapshot> {
        self.telemetry_rx.clone()
    }

    /// Return the latest telemetry snapshot synchronously.
    pub fn snapshot(&self) -> TelemetrySnapshot {
        self.telemetry_rx.borrow().clone()
    }

    /// Stop capture cleanly: halt capture loops first, flush explicit `audio.eos` on active
    /// `sys`/`mic` tracks before closing WebSockets, cancel remaining tasks within a 2s deadline,
    /// release OS audio ducking, and publish the final `running: false` telemetry snapshot.
    pub async fn stop(mut self) -> TelemetrySnapshot {
        let stop_deadline = tokio::time::Instant::now() + SHUTDOWN_DEADLINE;

        // 1. Stop capture threads, forwarders, mic router, playback, and PTT first.
        self.capture_cancel.cancel();
        let capture_deadline =
            (tokio::time::Instant::now() + CAPTURE_STOP_TIMEOUT).min(stop_deadline);
        let mut remaining_tasks = Vec::new();
        for mut handle in std::mem::take(&mut self.capture_tasks) {
            if tokio::time::timeout_at(capture_deadline, &mut handle)
                .await
                .is_err()
            {
                remaining_tasks.push(handle);
            }
        }

        // 2. Send explicit persistent `audio.eos` on active ambient tracks, then close uploaders.
        let ambient_uploaders = std::mem::take(&mut self.active_ambient_uploaders);
        if !ambient_uploaders.is_empty() {
            let eos_deadline = (tokio::time::Instant::now() + EOS_FLUSH_TIMEOUT).min(stop_deadline);
            let _ = tokio::time::timeout_at(
                eos_deadline,
                join_all(ambient_uploaders.iter().map(AudioUploader::send_eos)),
            )
            .await;
        }
        drop(ambient_uploaders);

        // 3. Give live WS uploaders a bounded window to flush queued PCM + EOS + Close cleanly.
        let flush_deadline = (tokio::time::Instant::now() + EOS_FLUSH_TIMEOUT).min(stop_deadline);
        for mut handle in std::mem::take(&mut self.upload_tasks) {
            if tokio::time::timeout_at(flush_deadline, &mut handle)
                .await
                .is_err()
            {
                remaining_tasks.push(handle);
            }
        }

        // 4. Cancel root token so telemetry watcher, card dispatcher, and any stalled tasks exit.
        self.root_cancel.cancel();
        if let Some(mut th) = self.telemetry_handle.take() {
            if tokio::time::timeout_at(stop_deadline, &mut th)
                .await
                .is_err()
            {
                th.abort();
                let _ = th.await;
            }
        }
        remaining_tasks.extend(std::mem::take(&mut self.other_tasks));
        for mut handle in remaining_tasks {
            if tokio::time::timeout_at(stop_deadline, &mut handle)
                .await
                .is_err()
            {
                handle.abort();
            }
        }

        // 5. Release OS audio ducking before publishing final idle snapshot.
        drop(self.duck_guard.take());

        let mut final_snap = self.telemetry_rx.borrow().clone();
        final_snap.running = false;
        final_snap.aec_active = false;
        final_snap.error = None;
        reset_track_idle(&mut final_snap.sys);
        reset_track_idle(&mut final_snap.mic);
        self.telemetry_tx.send_replace(final_snap.clone());
        final_snap
    }
}

fn reset_track_idle(track: &mut TrackTelemetry) {
    track.state = TrackState::Idle;
    track.rms = 0.0;
    track.peak = 0.0;
    track.active = false;
    track.error = None;
}

impl CaptureRuntime {
    /// Start capture, optional AEC3, WS uploaders, optional playback/PTT/ducking,
    /// alert card watcher, and ~12 Hz telemetry stream.
    pub async fn start(opts: CaptureOptions) -> Result<CaptureHandle, String> {
        Self::start_with_spawner(opts, backend::spawn_capture).await
    }

    async fn start_with_spawner<F, Fut>(
        opts: CaptureOptions,
        mut spawn_cap: F,
    ) -> Result<CaptureHandle, String>
    where
        F: FnMut(
            CaptureConfig,
            mpsc::Sender<Bytes>,
            Option<mpsc::Sender<CaptureStatus>>,
            CancellationToken,
        ) -> Fut,
        Fut: Future<Output = Result<JoinHandle<()>, String>>,
    {
        validate_chunk_ms(opts.chunk_ms)?;
        if let Some(duck) = opts.duck {
            validate_duck(duck)?;
        }
        let endpoint = ServerEndpoint::new(&opts.server_url, &opts.session_id)?
            .with_auth_token(opts.auth_token.clone());
        let media_client = MediaClient::new(endpoint.clone())?;

        // Always recover stale crash duck snapshots on startup, even when `--duck` is not passed.
        backend::recover_stale_duck();
        let duck_guard =
            opts.duck
                .and_then(|level| match backend::start_duck(level, opts.include_pid) {
                    Ok(guard) => {
                        info!(
                            duck = level,
                            include_pid = ?opts.include_pid,
                            "audio ducking active"
                        );
                        Some(guard)
                    }
                    Err(err) => {
                        warn!(
                            duck = level,
                            error = %err,
                            "audio ducking unavailable; continuing"
                        );
                        None
                    }
                });

        let root_cancel = CancellationToken::new();
        let capture_cancel = root_cancel.child_token();
        let mut capture_tasks: Vec<JoinHandle<()>> = Vec::new();
        let mut upload_tasks: Vec<JoinHandle<()>> = Vec::new();
        let mut other_tasks: Vec<JoinHandle<()>> = Vec::new();
        let mut active_ambient_uploaders: Vec<AudioUploader> = Vec::new();

        let explicit_sys_device = opts
            .sys_device
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());

        // Linux default monitor shares the playback sink; gate `sys` while playing (+150ms tail).
        let linux_half_duplex_gate =
            (cfg!(target_os = "linux") && opts.sys && opts.play && !explicit_sys_device)
                .then(|| Arc::new(AtomicBool::new(false)));
        if linux_half_duplex_gate.is_some() {
            warn!(
                "Linux default loopback shares playback sink; enabling half-duplex playback gate (150ms tail) to prevent TTS->ASR feedback loop (pass --sys-device <isolated-monitor> for full-duplex)"
            );
        }

        let aec_requested = opts.sys && opts.mic && opts.aec;
        info!(
            version = env!("CARGO_PKG_VERSION"),
            server = %endpoint.server_url(),
            session = %endpoint.session_id(),
            sys = opts.sys,
            mic = opts.mic,
            aec_requested,
            play = opts.play,
            ptt = opts.ptt,
            chunk_ms = opts.chunk_ms,
            "starting sidear-io"
        );

        let sys_meter = Arc::new(TrackMeter::new());
        let mic_meter = Arc::new(TrackMeter::new());
        let aec_active_flag = Arc::new(AtomicBool::new(false));
        let aec_notify = Arc::new(Notify::new());

        // 1. Preemptible Single Playback Authority (`media.out` -> MediaStore -> OS playback).
        let ptt_hold_tx = if opts.play {
            let (media_tx, media_rx) = mpsc::channel(64);
            let (hold_tx, hold_rx) = if opts.ptt {
                let (tx, rx) = mpsc::channel::<bool>(16);
                (Some(tx), Some(rx))
            } else {
                (None, None)
            };
            other_tasks.push(EventSubscriber::spawn(
                endpoint.clone(),
                media_client.clone(),
                media_tx,
                capture_cancel.clone(),
            ));
            other_tasks.push(tokio::spawn(run_playback_loop(
                media_client.clone(),
                media_rx,
                hold_rx,
                linux_half_duplex_gate.clone(),
                capture_cancel.clone(),
            )));
            hold_tx
        } else {
            None
        };

        let (capture_status_tx, capture_status_rx) = mpsc::channel::<CaptureStatus>(32);

        // 2. Self-excluded system loopback capture (`sys`, role=ambient).
        let mut aec_ref_rx = None;
        let mut sys_initial = (TrackState::Idle, None);
        if opts.sys {
            let cap_cfg = CaptureConfig {
                kind: CaptureKind::Loopback {
                    exclude_self: opts.include_pid.is_none() && !explicit_sys_device,
                    include_pid: opts.include_pid,
                    device: opts.sys_device.clone(),
                    mute_gate: linux_half_duplex_gate,
                },
                sample_rate: CAPTURE_SAMPLE_RATE,
                chunk_ms: opts.chunk_ms,
            };
            let (pcm_tx, mut pcm_rx) = mpsc::channel::<Bytes>(64);
            match spawn_cap(
                cap_cfg,
                pcm_tx,
                Some(capture_status_tx.clone()),
                capture_cancel.clone(),
            )
            .await
            {
                Ok(cap_handle) => {
                    sys_initial = (TrackState::Healthy, None);
                    let aec_ref_tx = aec_requested.then(|| {
                        let (tx, rx) = mpsc::channel::<Bytes>(64);
                        aec_ref_rx = Some(rx);
                        tx
                    });
                    let (uploader, up_handle) = AudioUploader::spawn_with_sample_rate(
                        endpoint.clone(),
                        "sys",
                        TrackRole::Ambient,
                        CAPTURE_SAMPLE_RATE,
                        root_cancel.clone(),
                    );
                    active_ambient_uploaders.push(uploader.clone());
                    upload_tasks.push(up_handle);
                    let fc = capture_cancel.clone();
                    let meter = sys_meter.clone();
                    capture_tasks.extend([
                        cap_handle,
                        tokio::spawn(async move {
                            while let Some(pcm) = tokio::select! {
                                biased;
                                _ = fc.cancelled() => None,
                                c = pcm_rx.recv() => c,
                            } {
                                if !pcm.is_empty() {
                                    meter.record(pcm16le_level(&pcm));
                                }
                                if let Some(ref tx) = aec_ref_tx {
                                    let _ = tx.try_send(pcm.clone());
                                }
                                let _ = uploader.try_send_pcm(pcm);
                            }
                            while let Ok(pcm) = pcm_rx.try_recv() {
                                if !pcm.is_empty() {
                                    meter.record(pcm16le_level(&pcm));
                                }
                                if let Some(ref tx) = aec_ref_tx {
                                    let _ = tx.try_send(pcm.clone());
                                }
                                let _ = uploader.try_send_pcm(pcm);
                            }
                        }),
                    ]);
                }
                Err(err) => {
                    warn!(track = "sys", error = %err, "system loopback capture unavailable");
                    sys_initial = (TrackState::Failed, Some(err.clone()));
                    let _ = capture_status_tx.try_send(CaptureStatus::Failed {
                        track: "sys",
                        reason: err,
                    });
                }
            }
        }

        // 3. Persistent PTT uploader (`ptt`, role=query) + optional continuous ambient mic (`mic`).
        let ptt_uploader = opts.ptt.then(|| {
            let (up, h) = AudioUploader::spawn_with_sample_rate(
                endpoint.clone(),
                "ptt",
                TrackRole::Query,
                CAPTURE_SAMPLE_RATE,
                root_cancel.clone(),
            );
            upload_tasks.push(h);
            up
        });

        let mut mic_initial = (TrackState::Idle, None);
        let mic_ptt_gate_tx = if opts.mic {
            let cap_cfg = CaptureConfig {
                kind: CaptureKind::Mic {
                    device: opts.mic_device.clone(),
                    raw_mode: aec_requested,
                },
                sample_rate: CAPTURE_SAMPLE_RATE,
                chunk_ms: opts.chunk_ms,
            };
            let (pcm_tx, pcm_rx) = mpsc::channel::<Bytes>(64);
            match spawn_cap(
                cap_cfg,
                pcm_tx,
                Some(capture_status_tx.clone()),
                capture_cancel.clone(),
            )
            .await
            {
                Ok(cap_handle) => {
                    mic_initial = (TrackState::Healthy, None);
                    let (mic_up, up_handle) = AudioUploader::spawn_with_sample_rate(
                        endpoint.clone(),
                        "mic",
                        TrackRole::Ambient,
                        CAPTURE_SAMPLE_RATE,
                        root_cancel.clone(),
                    );
                    active_ambient_uploaders.push(mic_up.clone());
                    upload_tasks.push(up_handle);
                    let (gate_tx, gate_rx) = mpsc::channel::<bool>(16);
                    let aec_pipe = aec_ref_rx.map(|rx| {
                        aec_active_flag.store(true, Ordering::Release);
                        info!(
                            aec = true,
                            "WebRTC AEC3 echo cancellation active on mic (far-end reference: sys)"
                        );
                        (AecProcessor::new(), rx)
                    });
                    capture_tasks.extend([
                        cap_handle,
                        tokio::spawn(run_mic_router(
                            pcm_rx,
                            gate_rx,
                            mic_up,
                            ptt_uploader.clone(),
                            aec_pipe,
                            Some(mic_meter.clone()),
                            Some((aec_active_flag.clone(), aec_notify.clone())),
                            capture_cancel.clone(),
                        )),
                    ]);
                    Some(gate_tx)
                }
                Err(err) => {
                    warn!(track = "mic", error = %err, "ambient mic capture unavailable");
                    mic_initial = (TrackState::Failed, Some(err.clone()));
                    let _ = capture_status_tx.try_send(CaptureStatus::Failed {
                        track: "mic",
                        reason: err,
                    });
                    None
                }
            }
        } else {
            None
        };
        drop(capture_status_tx);

        // 4. Push-to-Talk listener: Pressed -> suppress playback + gate mic; Released -> flush EOS.
        if let Some(ptt_up) = ptt_uploader {
            let (ptt_tx, ptt_rx) = mpsc::channel::<PttEvent>(32);
            match backend::spawn_ptt(&opts.ptt_key, ptt_tx, capture_cancel.clone()) {
                Ok(ptt_handle) => capture_tasks.extend([
                    ptt_handle,
                    tokio::spawn(run_ptt_controller(
                        ptt_rx,
                        ptt_up,
                        mic_ptt_gate_tx,
                        ptt_hold_tx,
                        media_client.clone(),
                        opts.mic_device,
                        opts.chunk_ms,
                        PTT_MAX_HOLD,
                        capture_cancel.clone(),
                    )),
                ]),
                Err(err) => {
                    warn!(ptt_key = %opts.ptt_key, error = %err, "PTT listener unavailable");
                }
            }
        }

        // 5. Telemetry snapshot publisher (~12 Hz + immediate state transitions) & alert watcher.
        let initial_snapshot = TelemetrySnapshot {
            running: true,
            server_url: endpoint.server_url().to_string(),
            session_id: endpoint.session_id().to_string(),
            aec_active: aec_active_flag.load(Ordering::Acquire),
            sys: TrackTelemetry {
                enabled: opts.sys,
                state: sys_initial.0,
                rms: 0.0,
                peak: 0.0,
                active: false,
                error: sys_initial.1,
            },
            mic: TrackTelemetry {
                enabled: opts.mic,
                state: mic_initial.0,
                rms: 0.0,
                peak: 0.0,
                active: false,
                error: mic_initial.1,
            },
            error: None,
        };
        let (telemetry_tx, telemetry_rx) = watch::channel(initial_snapshot.clone());
        let telemetry_tx = Arc::new(telemetry_tx);
        let (telemetry_handle, card_dispatcher) = spawn_telemetry_and_alert_watcher(
            initial_snapshot,
            telemetry_tx.clone(),
            sys_meter,
            mic_meter,
            aec_active_flag,
            aec_notify,
            capture_status_rx,
            media_client,
            CAPTURE_REOPEN_ALERT_DELAY,
            CAPTURE_REOPEN_ALERT_ATTEMPTS,
            root_cancel.clone(),
        );
        other_tasks.push(card_dispatcher);

        Ok(CaptureHandle {
            capture_cancel,
            root_cancel,
            capture_tasks,
            upload_tasks,
            telemetry_handle: Some(telemetry_handle),
            other_tasks,
            active_ambient_uploaders,
            duck_guard,
            telemetry_tx,
            telemetry_rx,
        })
    }
}

/// Routes continuous mic capture between public `mic` (`ambient`) and private `ptt` (`query`),
/// applying optional WebRTC AEC3 echo cancellation, updating post-AEC level telemetry, and
/// strictly draining buffered chunks to the outgoing track before flipping `ptt_active`.
#[allow(clippy::too_many_arguments)]
async fn run_mic_router(
    mut pcm_rx: mpsc::Receiver<Bytes>,
    mut gate_rx: mpsc::Receiver<bool>,
    mic_up: AudioUploader,
    ptt_up: Option<AudioUploader>,
    mut aec_pipe: Option<(AecProcessor, mpsc::Receiver<Bytes>)>,
    mic_meter: Option<Arc<TrackMeter>>,
    aec_status: Option<(Arc<AtomicBool>, Arc<Notify>)>,
    cancel: CancellationToken,
) {
    let mut ptt_active = false;
    let mut gate_open = true;
    loop {
        let uploader = if ptt_active {
            ptt_up.as_ref()
        } else {
            Some(&mic_up)
        };
        let send = |pcm: Bytes| {
            if let Some(ref meter) = mic_meter {
                if !pcm.is_empty() {
                    meter.record(pcm16le_level(&pcm));
                }
            }
            if let Some(up) = uploader {
                up.try_send_pcm(pcm);
            }
        };
        let deadline = aec_pipe
            .as_ref()
            .and_then(|(aec, _)| aec.capture_deadline());
        let next_gate = tokio::select! {
            biased;
            _ = cancel.cancelled() => None,
            reference = async {
                match aec_pipe.as_mut() {
                    Some((_, rx)) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                if let Some((aec, _)) = aec_pipe.as_mut() {
                    if let Some(far) = reference {
                        aec.feed_render_pcm(&far);
                    } else {
                        while let Some(pcm) = aec.release_capture() { send(pcm); }
                        send(aec.finish_capture());
                        warn!(aec = false, "system loopback reference closed; forwarding mic without AEC");
                        aec_pipe = None;
                        if let Some((ref flag, ref notify)) = aec_status {
                            flag.store(false, Ordering::Release);
                            notify.notify_one();
                        }
                    }
                }
                continue;
            }
            _ = async { if let Some(at) = deadline { tokio::time::sleep_until(at.into()).await } },
                if deadline.is_some() => {
                    if let Some((aec, _)) = aec_pipe.as_mut() {
                        if let Some(pcm) = aec.release_capture() { send(pcm); }
                    }
                    continue;
                }
            gate = gate_rx.recv(), if gate_open => {
                gate_open = gate.is_some();
                let private = gate.unwrap_or(false);
                if private == ptt_active { continue; }
                Some(private)
            }
            chunk = pcm_rx.recv() => match chunk {
                Some(pcm) => {
                    match aec_pipe.as_mut() {
                        Some((aec, _)) => aec.hold_capture(Instant::now(), pcm),
                        None => send(pcm),
                    }
                    continue;
                }
                None => None,
            }
        };

        // Drain to the outgoing track, including the reference wait and any partial 10ms frame.
        if let Some((aec, refs)) = aec_pipe.as_mut() {
            while let Ok(far) = refs.try_recv() {
                aec.feed_render_pcm(&far);
            }
            while let Some(pcm) = aec.release_capture() {
                send(pcm);
            }
            while let Ok(pcm) = pcm_rx.try_recv() {
                send(aec.process_capture_pcm(&pcm));
            }
            send(aec.finish_capture());
            if ptt_active && matches!(next_gate, Some(false)) {
                // Reset AEC only when leaving private PTT so private voice filter history
                // cannot leak back into public ambient audio, while preserving the converged
                // echo filter when entering PTT.
                *aec = AecProcessor::new();
            }
        } else {
            while let Ok(pcm) = pcm_rx.try_recv() {
                send(pcm);
            }
        }
        let Some(private) = next_gate else { return };
        if ptt_active {
            if let Some(up) = uploader {
                up.send_eos().await;
            }
        }
        ptt_active = private;
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_ptt_controller(
    mut ptt_rx: mpsc::Receiver<PttEvent>,
    ptt_uploader: AudioUploader,
    mic_gate_tx: Option<mpsc::Sender<bool>>,
    ptt_hold_tx: Option<mpsc::Sender<bool>>,
    media_client: MediaClient,
    mic_device: Option<String>,
    chunk_ms: u32,
    max_hold: Duration,
    cancel: CancellationToken,
) {
    let mut pressed = false;
    let mut on_demand_mic: Option<(CancellationToken, JoinHandle<()>)> = None;
    let max_hold_timer = tokio::time::sleep(max_hold);
    tokio::pin!(max_hold_timer);

    loop {
        let should_press = tokio::select! {
            biased;
            _ = cancel.cancelled() => break,
            _ = &mut max_hold_timer, if pressed => {
                warn!(max_hold_sec = max_hold.as_secs(), "PTT max-hold reached; auto-releasing");
                false
            }
            ev = ptt_rx.recv() => match ev {
                Some(PttEvent::Pressed) if !pressed => true,
                Some(PttEvent::Released) if pressed => false,
                Some(PttEvent::Toggle) => !pressed,
                Some(_) => continue,
                None => break,
            },
        };

        if should_press {
            pressed = true;
            max_hold_timer
                .as_mut()
                .reset(tokio::time::Instant::now() + max_hold);
            info!(max_hold_sec = max_hold.as_secs(), "PTT active — speaking");
            if let Some(tx) = &ptt_hold_tx {
                let _ = tx.send(true).await;
            }
            let stop_client = media_client.clone();
            tokio::spawn(async move {
                if let Err(err) = stop_client.stop_media(None, None).await {
                    debug!(error = %err, "server media/stop on PTT press failed");
                }
            });
            if let Some(gate_tx) = &mic_gate_tx {
                let _ = gate_tx.send(true).await;
            } else {
                on_demand_mic = spawn_on_demand_ptt_mic(
                    mic_device.clone(),
                    chunk_ms,
                    ptt_uploader.clone(),
                    cancel.child_token(),
                )
                .await;
            }
        } else {
            pressed = false;
            info!("PTT released");
            release_ptt(
                &mic_gate_tx,
                &mut on_demand_mic,
                &ptt_uploader,
                &ptt_hold_tx,
            )
            .await;
        }
    }

    if pressed {
        release_ptt(
            &mic_gate_tx,
            &mut on_demand_mic,
            &ptt_uploader,
            &ptt_hold_tx,
        )
        .await;
    }
}

async fn release_ptt(
    mic_gate_tx: &Option<mpsc::Sender<bool>>,
    on_demand_mic: &mut Option<(CancellationToken, JoinHandle<()>)>,
    ptt_uploader: &AudioUploader,
    ptt_hold_tx: &Option<mpsc::Sender<bool>>,
) {
    if let Some(gate_tx) = mic_gate_tx {
        let _ = gate_tx.send(false).await;
    } else if let Some((tok, mut handle)) = on_demand_mic.take() {
        tok.cancel();
        if tokio::time::timeout(PTT_MIC_JOIN_TIMEOUT, &mut handle)
            .await
            .is_err()
        {
            handle.abort();
            let _ = handle.await;
        }
        ptt_uploader.send_eos().await;
    }
    if let Some(tx) = ptt_hold_tx {
        let _ = tx.send(false).await;
    }
}

async fn spawn_on_demand_ptt_mic(
    device: Option<String>,
    chunk_ms: u32,
    uploader: AudioUploader,
    cap_cancel: CancellationToken,
) -> Option<(CancellationToken, JoinHandle<()>)> {
    let cap_cfg = CaptureConfig {
        kind: CaptureKind::Mic {
            device,
            raw_mode: false,
        },
        sample_rate: CAPTURE_SAMPLE_RATE,
        chunk_ms,
    };
    let (pcm_tx, mut pcm_rx) = mpsc::channel::<Bytes>(64);
    match backend::spawn_capture(cap_cfg, pcm_tx, None, cap_cancel.clone()).await {
        Ok(cap_handle) => {
            let fwd = tokio::spawn(async move {
                while let Some(pcm) = pcm_rx.recv().await {
                    let _ = uploader.try_send_pcm(pcm);
                }
                let _ = cap_handle.await;
            });
            Some((cap_cancel, fwd))
        }
        Err(err) => {
            warn!(track = "ptt", error = %err, "failed to open on-demand PTT mic");
            None
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
struct AlertCard {
    card_id: String,
    kind: &'static str,
    title: String,
    body: String,
    ttl_sec: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ActiveAlert {
    Warning,
    Error,
}

#[derive(Default)]
struct TrackAlertState {
    reopening_since: Option<Instant>,
    reopen_attempts: usize,
    last_reason: String,
    active_alert: Option<ActiveAlert>,
}

/// Pure debounced + deduplicated state machine turning capture lifecycle events into `card.emit`
/// alerts (`alert-io-{track}`) and auto-clear (`ttl_sec: Some(0.0)`) cards on recovery.
struct CaptureAlertTracker {
    reopen_alert_delay: Duration,
    reopen_alert_attempts: usize,
    tracks: HashMap<&'static str, TrackAlertState>,
}

impl CaptureAlertTracker {
    fn new(reopen_alert_delay: Duration, reopen_alert_attempts: usize) -> Self {
        Self {
            reopen_alert_delay,
            reopen_alert_attempts: reopen_alert_attempts.max(1),
            tracks: HashMap::new(),
        }
    }

    fn warning_card(track: &'static str, reason: String) -> AlertCard {
        AlertCard {
            card_id: format!("alert-io-{track}"),
            kind: "warning",
            title: format!("Audio capture ({track}) reconnecting"),
            body: reason,
            ttl_sec: None,
        }
    }

    fn error_card(track: &'static str, reason: String) -> AlertCard {
        AlertCard {
            card_id: format!("alert-io-{track}"),
            kind: "error",
            title: format!("Audio capture ({track}) unavailable"),
            body: reason,
            ttl_sec: None,
        }
    }

    fn clear_card(track: &'static str) -> AlertCard {
        AlertCard {
            card_id: format!("alert-io-{track}"),
            kind: "info",
            title: format!("Audio capture ({track}) recovered"),
            body: String::new(),
            ttl_sec: Some(0.0),
        }
    }

    fn on_status(&mut self, status: CaptureStatus, now: Instant) -> Option<AlertCard> {
        match status {
            CaptureStatus::Healthy { track } => {
                let state = self.tracks.entry(track).or_default();
                state.reopening_since = None;
                state.reopen_attempts = 0;
                state.last_reason.clear();
                state.active_alert.take().map(|_| Self::clear_card(track))
            }
            CaptureStatus::Reopening { track, reason } => {
                let state = self.tracks.entry(track).or_default();
                let since = *state.reopening_since.get_or_insert(now);
                state.reopen_attempts = state.reopen_attempts.saturating_add(1);
                state.last_reason = reason;
                if state.active_alert.is_none()
                    && (now.duration_since(since) >= self.reopen_alert_delay
                        || state.reopen_attempts >= self.reopen_alert_attempts)
                {
                    state.active_alert = Some(ActiveAlert::Warning);
                    Some(Self::warning_card(track, state.last_reason.clone()))
                } else {
                    None
                }
            }
            CaptureStatus::Failed { track, reason } => {
                let state = self.tracks.entry(track).or_default();
                state.reopening_since = None;
                state.reopen_attempts = 0;
                state.last_reason = reason.clone();
                if state.active_alert != Some(ActiveAlert::Error) {
                    state.active_alert = Some(ActiveAlert::Error);
                    Some(Self::error_card(track, reason))
                } else {
                    None
                }
            }
        }
    }

    fn next_deadline(&self) -> Option<Instant> {
        self.tracks
            .values()
            .filter(|s| s.active_alert.is_none())
            .filter_map(|s| s.reopening_since.map(|t| t + self.reopen_alert_delay))
            .min()
    }

    fn poll_deadlines(&mut self, now: Instant) -> Vec<AlertCard> {
        let mut cards = Vec::new();
        for (&track, state) in &mut self.tracks {
            if state.active_alert.is_none()
                && state
                    .reopening_since
                    .is_some_and(|t| now.duration_since(t) >= self.reopen_alert_delay)
            {
                state.active_alert = Some(ActiveAlert::Warning);
                cards.push(Self::warning_card(track, state.last_reason.clone()));
            }
        }
        cards
    }
}

fn apply_level(track: &mut TrackTelemetry, meter: &TrackMeter, now: Instant) {
    let lvl = if track.enabled && track.state == TrackState::Healthy {
        meter.sample(now)
    } else {
        TrackLevel::default()
    };
    track.rms = lvl.rms;
    track.peak = lvl.peak;
    track.active = lvl.active;
}

fn apply_status_to_snapshot(
    snapshot: &mut TelemetrySnapshot,
    sys_meter: &TrackMeter,
    mic_meter: &TrackMeter,
    status: &CaptureStatus,
) {
    let (track, meter) = match status {
        CaptureStatus::Healthy { track }
        | CaptureStatus::Reopening { track, .. }
        | CaptureStatus::Failed { track, .. } => match *track {
            "sys" => (&mut snapshot.sys, sys_meter),
            "mic" => (&mut snapshot.mic, mic_meter),
            _ => return,
        },
    };
    match status {
        CaptureStatus::Healthy { .. } => {
            track.state = TrackState::Healthy;
            track.error = None;
        }
        CaptureStatus::Reopening { reason, .. } => {
            track.state = TrackState::Reopening;
            track.error = Some(reason.clone());
            meter.clear();
            track.rms = 0.0;
            track.peak = 0.0;
            track.active = false;
        }
        CaptureStatus::Failed { reason, .. } => {
            track.state = TrackState::Failed;
            track.error = Some(reason.clone());
            meter.clear();
            track.rms = 0.0;
            track.peak = 0.0;
            track.active = false;
        }
    }
}

/// Spawns the unified telemetry publisher (~12 Hz + immediate state transitions) and ordered
/// alert card HTTP dispatcher. Neither task can block capture threads or delay shutdown.
#[allow(clippy::too_many_arguments)]
fn spawn_telemetry_and_alert_watcher(
    mut snapshot: TelemetrySnapshot,
    telemetry_tx: Arc<watch::Sender<TelemetrySnapshot>>,
    sys_meter: Arc<TrackMeter>,
    mic_meter: Arc<TrackMeter>,
    aec_active: Arc<AtomicBool>,
    aec_notify: Arc<Notify>,
    mut status_rx: mpsc::Receiver<CaptureStatus>,
    media_client: MediaClient,
    reopen_alert_delay: Duration,
    reopen_alert_attempts: usize,
    cancel: CancellationToken,
) -> (JoinHandle<()>, JoinHandle<()>) {
    let (card_tx, mut card_rx) = mpsc::channel::<AlertCard>(32);
    let disp_cancel = cancel.clone();
    let dispatcher = tokio::spawn(async move {
        while let Some(card) = tokio::select! {
            biased;
            _ = disp_cancel.cancelled() => None,
            c = card_rx.recv() => c,
        } {
            let res = tokio::select! {
                biased;
                _ = disp_cancel.cancelled() => return,
                r = media_client.emit_card(
                    &card.card_id,
                    "sidear-io",
                    card.kind,
                    &card.title,
                    &card.body,
                    card.ttl_sec,
                ) => r,
            };
            if let Err(err) = res {
                debug!(card_id = %card.card_id, error = %err, "capture alert card post failed");
            }
        }
    });

    let watcher = tokio::spawn(async move {
        let mut tracker = CaptureAlertTracker::new(reopen_alert_delay, reopen_alert_attempts);
        let mut tick = tokio::time::interval(TELEMETRY_TICK_INTERVAL);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        tick.tick().await;
        let mut status_open = true;

        loop {
            let deadline = tracker.next_deadline();
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                _ = async {
                    if let Some(at) = deadline {
                        tokio::time::sleep_until(at.into()).await;
                    }
                }, if deadline.is_some() => {
                    for card in tracker.poll_deadlines(Instant::now()) {
                        let _ = card_tx.try_send(card);
                    }
                }
                ev = status_rx.recv(), if status_open => match ev {
                    Some(status) => {
                        let now = Instant::now();
                        apply_status_to_snapshot(&mut snapshot, &sys_meter, &mic_meter, &status);
                        snapshot.aec_active = aec_active.load(Ordering::Acquire);
                        apply_level(&mut snapshot.sys, &sys_meter, now);
                        apply_level(&mut snapshot.mic, &mic_meter, now);
                        telemetry_tx.send_replace(snapshot.clone());
                        if let Some(card) = tracker.on_status(status, now) {
                            let _ = card_tx.try_send(card);
                        }
                    }
                    None => {
                        status_open = false;
                    }
                },
                _ = aec_notify.notified() => {
                    let now = Instant::now();
                    snapshot.aec_active = aec_active.load(Ordering::Acquire);
                    apply_level(&mut snapshot.sys, &sys_meter, now);
                    apply_level(&mut snapshot.mic, &mic_meter, now);
                    telemetry_tx.send_replace(snapshot.clone());
                }
                _ = tick.tick() => {
                    let now = Instant::now();
                    snapshot.aec_active = aec_active.load(Ordering::Acquire);
                    apply_level(&mut snapshot.sys, &sys_meter, now);
                    apply_level(&mut snapshot.mic, &mic_meter, now);
                    telemetry_tx.send_replace(snapshot.clone());
                }
            }
        }
    });

    (watcher, dispatcher)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::UploadMsg;
    use futures_util::StreamExt;
    use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
    use tokio_tungstenite::tungstenite::Message;

    #[test]
    fn pcm16le_level_computes_rms_peak_activity_and_edge_cases() {
        // Empty and trailing odd byte produce zero level.
        assert_eq!(pcm16le_level(&[]), TrackLevel::default());
        assert_eq!(pcm16le_level(&[0x7f]), TrackLevel::default());

        // Silence produces zero & inactive.
        let silence = vec![0u8; 640];
        assert_eq!(pcm16le_level(&silence), TrackLevel::default());

        // Full-scale negative i16::MIN (-32768) does not overflow and saturates at 1.0.
        let min_pcm: Vec<u8> = std::iter::repeat_n(i16::MIN.to_le_bytes(), 16)
            .flatten()
            .collect();
        let min_lvl = pcm16le_level(&min_pcm);
        assert_eq!(min_lvl.rms, 1.0);
        assert_eq!(min_lvl.peak, 1.0);
        assert!(min_lvl.active);

        // Low-level noise below -42 dBFS threshold stays inactive.
        let quiet_pcm: Vec<u8> = std::iter::repeat_n(100i16.to_le_bytes(), 160)
            .flatten()
            .collect();
        let quiet_lvl = pcm16le_level(&quiet_pcm);
        assert!(quiet_lvl.rms > 0.0 && quiet_lvl.rms < AUDIO_ACTIVE_RMS_THRESHOLD);
        assert!(!quiet_lvl.active);

        // Half-scale constant amplitude produces exact 0.5 RMS and peak.
        let half_pcm: Vec<u8> = std::iter::repeat_n(16_384i16.to_le_bytes(), 160)
            .flatten()
            .collect();
        let half_lvl = pcm16le_level(&half_pcm);
        assert!((half_lvl.rms - 0.5).abs() < 1e-4);
        assert!((half_lvl.peak - 0.5).abs() < 1e-4);
        assert!(half_lvl.active);
    }

    #[test]
    fn telemetry_schema_and_capture_options_serialize_and_redact_auth() {
        let snap = TelemetrySnapshot {
            running: true,
            server_url: "http://127.0.0.1:8765".into(),
            session_id: "default".into(),
            aec_active: true,
            sys: TrackTelemetry {
                enabled: true,
                state: TrackState::Healthy,
                rms: 0.25,
                peak: 0.5,
                active: true,
                error: None,
            },
            mic: TrackTelemetry {
                enabled: true,
                state: TrackState::Reopening,
                rms: 0.0,
                peak: 0.0,
                active: false,
                error: Some("device changed".into()),
            },
            error: None,
        };
        let val = serde_json::to_value(&snap).unwrap();
        assert_eq!(val["running"], true);
        assert_eq!(val["server_url"], "http://127.0.0.1:8765");
        assert_eq!(val["session_id"], "default");
        assert_eq!(val["aec_active"], true);
        assert_eq!(val["sys"]["state"], "healthy");
        assert_eq!(val["mic"]["state"], "reopening");
        assert_eq!(val["mic"]["error"], "device changed");
        assert_eq!(
            serde_json::to_value(TrackState::Idle).unwrap(),
            serde_json::json!("idle")
        );
        assert_eq!(
            serde_json::to_value(TrackState::Failed).unwrap(),
            serde_json::json!("failed")
        );

        let opts = CaptureOptions {
            auth_token: Some("super-secret-token".into()),
            ..CaptureOptions::default()
        };
        let dbg = format!("{opts:?}");
        assert!(!dbg.contains("super-secret-token"));
        assert!(dbg.contains("<redacted>"));
    }

    #[tokio::test]
    async fn capture_runtime_publishes_telemetry_auth_and_flushes_eos_on_stop() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        // Accept both `sys` and `mic` WS connections, verify Bearer header, capture frames until close.
        let server = tokio::spawn(async move {
            let mut conns = Vec::new();
            for _ in 0..2 {
                let (sock, _) = listener.accept().await.unwrap();
                let handle = tokio::spawn(async move {
                    let mut path = String::new();
                    let mut query = String::new();
                    let mut auth = None;
                    let mut ws = tokio_tungstenite::accept_hdr_async(
                        sock,
                        |req: &Request, resp: Response| {
                            path = req.uri().path().to_string();
                            query = req.uri().query().unwrap_or("").to_string();
                            auth = req
                                .headers()
                                .get("authorization")
                                .and_then(|v| v.to_str().ok())
                                .map(str::to_string);
                            Ok(resp)
                        },
                    )
                    .await
                    .unwrap();
                    let mut frames = Vec::new();
                    while let Some(msg) = ws.next().await {
                        match msg {
                            Ok(Message::Binary(b)) => frames.push(("bin", b.len(), String::new())),
                            Ok(Message::Text(t)) => frames.push(("txt", t.len(), t.to_string())),
                            Ok(Message::Close(_)) => {
                                frames.push(("close", 0, String::new()));
                            }
                            _ => {}
                        }
                    }
                    frames.push(("eof", 0, String::new()));
                    (path, query, auth, frames)
                });
                conns.push(handle);
            }
            let mut results = Vec::new();
            for h in conns {
                results.push(h.await.unwrap());
            }
            results
        });

        let (sys_status_tx, sys_status_rx) = mpsc::channel::<CaptureStatus>(4);
        let sys_status_holder = Arc::new(Mutex::new(Some(sys_status_rx)));
        let loud_chunk: Bytes = Bytes::from(
            std::iter::repeat_n(12_000i16.to_le_bytes(), 160)
                .flatten()
                .collect::<Vec<u8>>(),
        );
        let opts = CaptureOptions {
            server_url: format!("http://127.0.0.1:{port}"),
            session_id: "test-sess".into(),
            auth_token: Some("tok-123".into()),
            sys: true,
            mic: true,
            aec: false,
            play: false,
            ptt: false,
            ..CaptureOptions::default()
        };

        let chunk_for_spawn = loud_chunk.clone();
        let status_holder = sys_status_holder.clone();
        let handle = CaptureRuntime::start_with_spawner(opts, move |cfg, tx, stx, cancel| {
            let chunk = chunk_for_spawn.clone();
            let holder = status_holder.clone();
            async move {
                let is_sys = matches!(cfg.kind, CaptureKind::Loopback { .. });
                let ext_rx = if is_sys {
                    holder.lock().unwrap().take()
                } else {
                    None
                };
                Ok(tokio::spawn(async move {
                    let mut tick = tokio::time::interval(Duration::from_millis(20));
                    let mut ext_rx = ext_rx;
                    loop {
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => break,
                            Some(st) = async {
                                match ext_rx.as_mut() {
                                    Some(r) => r.recv().await,
                                    None => std::future::pending().await,
                                }
                            } => {
                                if let Some(ref s) = stx {
                                    let _ = s.try_send(st);
                                }
                            }
                            _ = tick.tick() => {
                                if tx.try_send(chunk.clone()).is_err() && tx.is_closed() {
                                    break;
                                }
                            }
                        }
                    }
                }))
            }
        })
        .await
        .unwrap();

        let mut rx = handle.telemetry();
        let init = handle.snapshot();
        assert!(init.running);
        assert!(!init.aec_active);
        assert_eq!(init.sys.state, TrackState::Healthy);
        assert_eq!(init.mic.state, TrackState::Healthy);

        // Wait until ~12 Hz ticker observes active PCM levels on both tracks.
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                rx.changed().await.unwrap();
                let snap = rx.borrow().clone();
                if snap.sys.active && snap.mic.active {
                    assert!(snap.sys.rms > 0.2);
                    assert!(snap.mic.rms > 0.2);
                    break;
                }
            }
        })
        .await
        .expect("telemetry must report active levels on both tracks");

        // Verify immediate state transition propagation (`Reopening` -> `Healthy`).
        sys_status_tx
            .send(CaptureStatus::Reopening {
                track: "sys",
                reason: "device switch".into(),
            })
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                rx.changed().await.unwrap();
                let snap = rx.borrow().clone();
                if snap.sys.state == TrackState::Reopening {
                    assert_eq!(snap.sys.error.as_deref(), Some("device switch"));
                    assert_eq!(snap.sys.rms, 0.0);
                    break;
                }
            }
        })
        .await
        .expect("Reopening status must update telemetry immediately");

        sys_status_tx
            .send(CaptureStatus::Healthy { track: "sys" })
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                rx.changed().await.unwrap();
                let snap = rx.borrow().clone();
                if snap.sys.state == TrackState::Healthy {
                    assert!(snap.sys.error.is_none());
                    break;
                }
            }
        })
        .await
        .expect("Healthy status must clear reopening error immediately");

        // Clean stop must flush explicit `{"type":"eos"}` on BOTH tracks before Close and set running=false.
        let final_snap = handle.stop().await;
        assert!(!final_snap.running);
        assert_eq!(final_snap.sys.state, TrackState::Idle);
        assert_eq!(final_snap.mic.state, TrackState::Idle);
        assert!(!rx.borrow().running);

        let results = tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(results.len(), 2);
        for (path, query, auth, frames) in results {
            assert!(
                path == "/ws/sessions/test-sess/audio/sys"
                    || path == "/ws/sessions/test-sess/audio/mic",
                "unexpected WS path: {path}"
            );
            assert_eq!(
                query, "role=ambient&sample_rate=16000",
                "audio WS must carry role and explicit sample_rate=16000 on {path}"
            );
            assert_eq!(auth.as_deref(), Some("Bearer tok-123"));
            let eos_pos = frames
                .iter()
                .position(|(kind, _, txt)| *kind == "txt" && txt == r#"{"type":"eos"}"#)
                .unwrap_or_else(|| panic!("missing EOS frame on {path}: {frames:?}"));
            let close_pos = frames
                .iter()
                .position(|(kind, _, _)| *kind == "close")
                .unwrap_or_else(|| panic!("missing Close frame on {path}: {frames:?}"));
            let eof_pos = frames
                .iter()
                .position(|(kind, _, _)| *kind == "eof")
                .unwrap_or_else(|| panic!("missing socket EOF after Close on {path}: {frames:?}"));
            assert!(
                eos_pos < close_pos && close_pos < eof_pos,
                "EOS must arrive before WS Close and socket EOF on {path}: {frames:?}"
            );
            assert!(
                frames[..eos_pos]
                    .iter()
                    .any(|(kind, len, _)| *kind == "bin" && *len > 0),
                "expected PCM binary frames before EOS on {path}"
            );
        }
    }

    #[tokio::test]
    async fn mic_router_drains_buffered_chunks_before_gate_flip_preventing_privacy_leak() {
        let (pcm_tx, pcm_rx) = mpsc::channel::<Bytes>(16);
        let (gate_tx, gate_rx) = mpsc::channel::<bool>(16);
        let (mic_up, mut mic_out) = AudioUploader::test_pair();
        let (ptt_up, mut ptt_out) = AudioUploader::test_pair();
        let cancel = CancellationToken::new();

        pcm_tx.send(Bytes::from_static(b"amb1")).await.unwrap();
        gate_tx.send(true).await.unwrap();
        let router = tokio::spawn(run_mic_router(
            pcm_rx,
            gate_rx,
            mic_up,
            Some(ptt_up),
            None,
            None,
            None,
            cancel.clone(),
        ));
        assert_eq!(
            mic_out.recv().await,
            Some(UploadMsg::Pcm(Bytes::from_static(b"amb1")))
        );

        pcm_tx.send(Bytes::from_static(b"priv1")).await.unwrap();
        pcm_tx.send(Bytes::from_static(b"priv2")).await.unwrap();
        gate_tx.send(false).await.unwrap();
        assert_eq!(
            ptt_out.recv().await,
            Some(UploadMsg::Pcm(Bytes::from_static(b"priv1")))
        );
        assert_eq!(
            ptt_out.recv().await,
            Some(UploadMsg::Pcm(Bytes::from_static(b"priv2")))
        );
        assert_eq!(ptt_out.recv().await, Some(UploadMsg::Eos));

        pcm_tx.send(Bytes::from_static(b"amb2")).await.unwrap();
        assert_eq!(
            mic_out.recv().await,
            Some(UploadMsg::Pcm(Bytes::from_static(b"amb2")))
        );
        cancel.cancel();
        router.await.unwrap();
    }

    #[tokio::test]
    async fn aec_flushes_short_private_frames_before_eos_and_leaves_ambient_silent() {
        let (pcm_tx, pcm_rx) = mpsc::channel(16);
        let (gate_tx, gate_rx) = mpsc::channel(16);
        let (_ref_tx, ref_rx) = mpsc::channel(16);
        let (mic_up, mut mic_out) = AudioUploader::test_pair();
        let (ptt_up, mut ptt_out) = AudioUploader::test_pair();
        let router = tokio::spawn(run_mic_router(
            pcm_rx,
            gate_rx,
            mic_up,
            Some(ptt_up),
            Some((AecProcessor::new(), ref_rx)),
            None,
            None,
            CancellationToken::new(),
        ));
        // The router sends all pre-gate ambient data before enabling private input.
        pcm_tx.send(Bytes::from(vec![0; 320])).await.unwrap();
        gate_tx.send(true).await.unwrap();
        assert!(matches!(mic_out.recv().await, Some(UploadMsg::Pcm(_))));
        // Two legal 13ms chunks leave a 6ms remainder in AEC3's 10ms framing.
        let private = Bytes::from(vec![91; 416]);
        for _ in 0..2 {
            pcm_tx.send(private.clone()).await.unwrap();
        }
        gate_tx.send(false).await.unwrap();
        let mut n = 0;
        while let Some(UploadMsg::Pcm(pcm)) = ptt_out.recv().await {
            n += pcm.len();
        }
        assert_eq!(n, 832);
        pcm_tx.send(Bytes::from(vec![0; 640])).await.unwrap();
        drop(pcm_tx);
        assert_eq!(
            mic_out.recv().await,
            Some(UploadMsg::Pcm(Bytes::from(vec![0; 640])))
        );
        router.await.unwrap();
    }

    #[tokio::test]
    async fn ptt_controller_handles_toggle_max_hold_and_playback_suppression() {
        let (ptt_tx, ptt_rx) = mpsc::channel::<PttEvent>(8);
        let (gate_tx, mut gate_rx) = mpsc::channel::<bool>(8);
        let (hold_tx, mut hold_rx) = mpsc::channel::<bool>(8);
        let (ptt_up, _) = AudioUploader::test_pair();
        let client =
            MediaClient::new(ServerEndpoint::new("http://127.0.0.1:9", "default").unwrap())
                .unwrap();
        let cancel = CancellationToken::new();

        let ctrl = tokio::spawn(run_ptt_controller(
            ptt_rx,
            ptt_up,
            Some(gate_tx),
            Some(hold_tx),
            client,
            None,
            20,
            Duration::from_millis(50),
            cancel.clone(),
        ));

        ptt_tx.send(PttEvent::Toggle).await.unwrap();
        assert_eq!(
            (hold_rx.recv().await, gate_rx.recv().await),
            (Some(true), Some(true))
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_millis(300), gate_rx.recv())
                .await
                .unwrap(),
            Some(false)
        );
        assert_eq!(hold_rx.recv().await, Some(false));

        ptt_tx.send(PttEvent::Toggle).await.unwrap();
        assert_eq!(
            (hold_rx.recv().await, gate_rx.recv().await),
            (Some(true), Some(true))
        );
        ptt_tx.send(PttEvent::Released).await.unwrap();
        assert_eq!(
            (gate_rx.recv().await, hold_rx.recv().await),
            (Some(false), Some(false))
        );
        cancel.cancel();
        ctrl.await.unwrap();
    }

    #[tokio::test]
    async fn release_ptt_skips_eos_when_mic_failed_and_aborts_stuck_forwarder() {
        let (ptt_up, mut ptt_out) = AudioUploader::test_pair();
        let (hold_tx, mut hold_rx) = mpsc::channel::<bool>(4);
        let hold_opt = Some(hold_tx);

        let mut none_mic = None;
        release_ptt(&None, &mut none_mic, &ptt_up, &hold_opt).await;
        assert_eq!(hold_rx.recv().await, Some(false));
        assert!(ptt_out.try_recv().is_err());

        let tok = CancellationToken::new();
        let up_clone = ptt_up.clone();
        let stuck = tokio::spawn(async move {
            std::future::pending::<()>().await;
            let _ = up_clone.try_send_pcm(Bytes::from_static(b"after_eos"));
        });
        let mut some_mic = Some((tok, stuck));
        release_ptt(&None, &mut some_mic, &ptt_up, &hold_opt).await;
        assert_eq!(ptt_out.recv().await, Some(UploadMsg::Eos));
        assert_eq!(hold_rx.recv().await, Some(false));
    }

    #[test]
    fn capture_alert_tracker_debounces_deduplicates_and_clears_on_recovery() {
        let t0 = Instant::now();
        let mut tracker = CaptureAlertTracker::new(Duration::from_secs(3), 4);

        // Quick device switch recovering under 3s emits zero cards.
        assert_eq!(
            tracker.on_status(
                CaptureStatus::Reopening {
                    track: "sys",
                    reason: "default audio device changed".into(),
                },
                t0
            ),
            None
        );
        assert_eq!(tracker.next_deadline(), Some(t0 + Duration::from_secs(3)));
        assert_eq!(
            tracker.on_status(
                CaptureStatus::Healthy { track: "sys" },
                t0 + Duration::from_millis(400)
            ),
            None
        );
        assert_eq!(tracker.next_deadline(), None);

        // Reopen exceeding 3s triggers warning once, deduplicates retries, then clears on recovery.
        assert_eq!(
            tracker.on_status(
                CaptureStatus::Reopening {
                    track: "sys",
                    reason: "AUDCLNT_E_DEVICE_INVALIDATED".into(),
                },
                t0 + Duration::from_secs(1)
            ),
            None
        );
        let cards = tracker.poll_deadlines(t0 + Duration::from_secs(4));
        assert_eq!(cards.len(), 1);
        assert_eq!(cards[0].card_id, "alert-io-sys");
        assert_eq!(cards[0].kind, "warning");
        assert_eq!(cards[0].ttl_sec, None);

        // Duplicate reopen reports do not spam.
        assert_eq!(
            tracker.on_status(
                CaptureStatus::Reopening {
                    track: "sys",
                    reason: "still reopening".into(),
                },
                t0 + Duration::from_secs(5)
            ),
            None
        );

        // Recovery emits ttl_sec=0.0 clear once; subsequent Healthy is a no-op.
        let cleared = tracker
            .on_status(
                CaptureStatus::Healthy { track: "sys" },
                t0 + Duration::from_secs(6),
            )
            .expect("recovery must clear active alert");
        assert_eq!(cleared.card_id, "alert-io-sys");
        assert_eq!(cleared.ttl_sec, Some(0.0));
        assert_eq!(
            tracker.on_status(
                CaptureStatus::Healthy { track: "sys" },
                t0 + Duration::from_secs(7)
            ),
            None
        );

        // Initial or fatal failure emits error immediately and deduplicates.
        let err_card = tracker
            .on_status(
                CaptureStatus::Failed {
                    track: "mic",
                    reason: "no capture device".into(),
                },
                t0 + Duration::from_secs(8),
            )
            .expect("initial failure must alert immediately");
        assert_eq!(err_card.card_id, "alert-io-mic");
        assert_eq!(err_card.kind, "error");
        assert_eq!(err_card.ttl_sec, None);
        assert_eq!(
            tracker.on_status(
                CaptureStatus::Failed {
                    track: "mic",
                    reason: "no capture device".into(),
                },
                t0 + Duration::from_secs(9),
            ),
            None
        );
    }

    #[tokio::test]
    async fn ptt_enter_preserves_converged_aec_filter_while_exit_resets_it() {
        use crate::aec::AEC_FRAME_SAMPLES;

        fn synth_far(total_samples: usize) -> Vec<i16> {
            let mut state: u64 = 0x1234_5678_9abc_def1;
            (0..total_samples)
                .map(|i| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    let noise = ((state >> 40) as f64 / (1u64 << 23) as f64) - 1.0;
                    let t = i as f64 / CAPTURE_SAMPLE_RATE as f64;
                    let active = (t * 9.4).sin() > -0.3;
                    let amp = if active { 10_000.0 } else { 40.0 };
                    (noise * amp).clamp(-30_000.0, 30_000.0) as i16
                })
                .collect()
        }

        fn to_bytes(samples: &[i16]) -> Bytes {
            let mut out = Vec::with_capacity(samples.len() * 2);
            for &s in samples {
                out.extend_from_slice(&s.to_le_bytes());
            }
            Bytes::from(out)
        }

        fn pcm_rms(pcm: &[u8]) -> f64 {
            let (chunks, _) = pcm.as_chunks::<2>();
            let sum_sq: f64 = chunks
                .iter()
                .map(|c| f64::from(i16::from_le_bytes(*c)).powi(2))
                .sum();
            (sum_sq / chunks.len().max(1) as f64).sqrt()
        }

        const TRAIN_FRAMES: usize = 450;
        const PROBE_FRAMES: usize = 25;
        const ECHO_DELAY_FRAMES: usize = 4;
        let total_frames = TRAIN_FRAMES + 1 + PROBE_FRAMES * 2;
        let far = synth_far(total_frames * AEC_FRAME_SAMPLES);
        let mut echo = vec![0i16; far.len()];
        for (dst, src) in echo[ECHO_DELAY_FRAMES * AEC_FRAME_SAMPLES..]
            .iter_mut()
            .zip(&far)
        {
            *dst = *src / 2;
        }

        // Pre-converge AEC3 synchronously on far-end loudspeaker echo.
        let mut aec = AecProcessor::new();
        for f in 0..TRAIN_FRAMES {
            let s = f * AEC_FRAME_SAMPLES;
            let e = s + AEC_FRAME_SAMPLES;
            aec.feed_render_pcm(&to_bytes(&far[s..e]));
            let _ = aec.process_capture_pcm(&to_bytes(&echo[s..e]));
        }

        let (pcm_tx, pcm_rx) = mpsc::channel(32);
        let (gate_tx, gate_rx) = mpsc::channel(16);
        let (ref_tx, ref_rx) = mpsc::channel(32);
        let (mic_up, mut mic_out) = AudioUploader::test_pair();
        let (ptt_up, mut ptt_out) = AudioUploader::test_pair();
        let router = tokio::spawn(run_mic_router(
            pcm_rx,
            gate_rx,
            mic_up,
            Some(ptt_up),
            Some((aec, ref_rx)),
            None,
            None,
            CancellationToken::new(),
        ));

        // Enter private PTT: flush 1 ambient frame before switching gate.
        let s0 = TRAIN_FRAMES * AEC_FRAME_SAMPLES;
        let e0 = s0 + AEC_FRAME_SAMPLES;
        ref_tx.send(to_bytes(&far[s0..e0])).await.unwrap();
        pcm_tx.send(to_bytes(&echo[s0..e0])).await.unwrap();
        gate_tx.send(true).await.unwrap();
        assert!(matches!(mic_out.recv().await, Some(UploadMsg::Pcm(_))));
        tokio::time::sleep(Duration::from_millis(10)).await;

        // Immediately feed echo during private PTT and leave PTT; converged filter stays active.
        let s1 = (TRAIN_FRAMES + 1) * AEC_FRAME_SAMPLES;
        let e1 = s1 + PROBE_FRAMES * AEC_FRAME_SAMPLES;
        ref_tx.send(to_bytes(&far[s1..e1])).await.unwrap();
        pcm_tx.send(to_bytes(&echo[s1..e1])).await.unwrap();
        gate_tx.send(false).await.unwrap();

        let mut ptt_bytes = Vec::new();
        loop {
            match ptt_out.recv().await {
                Some(UploadMsg::Pcm(b)) => ptt_bytes.extend_from_slice(&b),
                Some(UploadMsg::Eos) => break,
                None => panic!("expected EOS on PTT exit"),
            }
        }
        assert_eq!(ptt_bytes.len(), (e1 - s1) * 2);
        let ptt_raw_rms = pcm_rms(&to_bytes(&echo[s1..e1]));
        let ptt_clean_rms = pcm_rms(&ptt_bytes);
        let ptt_reduction_db = 20.0 * (ptt_raw_rms / ptt_clean_rms.max(1.0)).log10();
        assert!(
            ptt_reduction_db >= 15.0,
            "entering PTT must preserve converged AEC filter, got only {ptt_reduction_db:.1} dB"
        );

        // Leaving PTT resets AEC so fresh filter starts unconverged (and holds zero private history).
        tokio::time::sleep(Duration::from_millis(10)).await;
        let s2 = e1;
        let e2 = s2 + PROBE_FRAMES * AEC_FRAME_SAMPLES;
        ref_tx.send(to_bytes(&far[s2..e2])).await.unwrap();
        pcm_tx.send(to_bytes(&echo[s2..e2])).await.unwrap();
        drop(pcm_tx);

        let mut post_exit_bytes = Vec::new();
        while let Some(UploadMsg::Pcm(b)) = mic_out.recv().await {
            post_exit_bytes.extend_from_slice(&b);
        }
        router.await.unwrap();
        assert_eq!(post_exit_bytes.len(), (e2 - s2) * 2);
        let post_raw_rms = pcm_rms(&to_bytes(&echo[s2..e2]));
        let post_clean_rms = pcm_rms(&post_exit_bytes);
        let post_reduction_db = 20.0 * (post_raw_rms / post_clean_rms.max(1.0)).log10();
        assert!(
            ptt_reduction_db - post_reduction_db >= 6.0,
            "leaving PTT must reset AEC filter (ptt={ptt_reduction_db:.1} dB vs post_exit={post_reduction_db:.1} dB)"
        );
    }

    #[test]
    fn track_meter_holds_window_peak_and_decays_after_silence() {
        let meter = TrackMeter::new();
        let t0 = Instant::now();
        meter.record_at(
            TrackLevel {
                rms: 0.4,
                peak: 0.8,
                active: true,
            },
            t0,
        );
        meter.record_at(
            TrackLevel {
                rms: 0.1,
                peak: 0.2,
                active: true,
            },
            t0 + Duration::from_millis(20),
        );
        // Peak-hold within window retains the louder burst.
        let s1 = meter.sample(t0 + Duration::from_millis(40));
        assert_eq!(s1.rms, 0.4);
        assert_eq!(s1.peak, 0.8);
        assert!(s1.active);

        // Next chunk starts a fresh window after sample() consumed the previous peak.
        meter.record_at(
            TrackLevel {
                rms: 0.05,
                peak: 0.1,
                active: true,
            },
            t0 + Duration::from_millis(60),
        );
        let s2 = meter.sample(t0 + Duration::from_millis(80));
        assert_eq!(s2.rms, 0.05);
        assert_eq!(s2.peak, 0.1);

        // After silence exceeds LEVEL_STALE_AFTER, level decays cleanly to zero.
        let decayed = meter
            .sample(t0 + Duration::from_millis(60) + LEVEL_STALE_AFTER + Duration::from_millis(10));
        assert_eq!(decayed, TrackLevel::default());
    }

    #[tokio::test]
    async fn capture_runtime_surfaces_startup_failure_in_telemetry_and_stops_cleanly() {
        let opts = CaptureOptions {
            server_url: "http://127.0.0.1:9".into(),
            session_id: "fail-test".into(),
            sys: true,
            mic: false,
            play: false,
            ptt: false,
            ..CaptureOptions::default()
        };
        let handle = CaptureRuntime::start_with_spawner(opts, |_cfg, _tx, _stx, _cancel| async {
            Err("loopback device unavailable".to_string())
        })
        .await
        .unwrap();

        let snap = handle.snapshot();
        assert!(snap.running);
        assert!(snap.sys.enabled);
        assert_eq!(snap.sys.state, TrackState::Failed);
        assert_eq!(
            snap.sys.error.as_deref(),
            Some("loopback device unavailable")
        );
        assert!(!snap.mic.enabled);
        assert_eq!(snap.mic.state, TrackState::Idle);

        let final_snap = handle.stop().await;
        assert!(!final_snap.running);
        assert_eq!(final_snap.sys.state, TrackState::Idle);
        assert!(final_snap.sys.error.is_none());
    }
}
