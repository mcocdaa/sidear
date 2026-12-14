//! Native Windows audio capture, preemptible playback, global PTT, and crash-safe ducking.
//!
//! Built on `wasapi 0.28` + `windows 0.62`:
//! - **Self-excluded loopback**: `AudioClient::new_application_loopback_client(pid, include_tree)`
//!   uses `EXCLUDE_TARGET_PROCESS_TREE(self_pid)` by default (or `INCLUDE_TARGET_PROCESS_TREE(pid)`
//!   for `--include-pid`, or render-endpoint loopback fallback for `--sys-device`).
//! - **Device-switch resilience**: re-opens capture on `AUDCLNT_E_DEVICE_INVALIDATED` and uses
//!   Windows default-device stream routing for default mic capture.
//! - **Low-latency playback**: ~25ms event-driven shared WASAPI with `<25ms` `stop_stream` +
//!   `reset_stream` barge-in flush and `AUDCLNT_BUFFERFLAGS_SILENT` underrun fill.
//! - **Global PTT**: lock-free `<1ms` `WH_KEYBOARD_LL` hook with auto-repeat suppression
//!   (max-hold safety timeout lives in `main.rs`).
//! - **Crash-safe ducking**: snapshots keyed by `IAudioSessionControl2::GetSessionIdentifier`
//!   (+ executable fallback) across `eConsole` & `eCommunications`, recovered on startup even
//!   without `--duck`, and preserved on partial restore failure.

use std::collections::{HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU32, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot, Notify};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};
use wasapi::{
    AudioClient, AudioClientProperties, BufferFlags, Device, DeviceEnumerator,
    DeviceEventCallbacks, DeviceEventRegistration, Direction, SampleType, StreamMode, StreamOption,
    WasapiError, WaveFormat,
};
use windows::core::{Interface, HRESULT, PWSTR};
use windows::Win32::Foundation::{LPARAM, LRESULT, RPC_E_CHANGED_MODE, S_FALSE, S_OK, WPARAM};
use windows::Win32::Media::Audio::{
    eCommunications, eConsole, eRender, AudioSessionStateActive, AudioSessionStateExpired,
    IAudioSessionControl2, IAudioSessionManager2, IMMDeviceEnumerator, ISimpleAudioVolume,
    MMDeviceEnumerator, AUDCLNT_E_BUFFER_ERROR, AUDCLNT_E_DEVICE_INVALIDATED,
    AUDCLNT_E_DEVICE_IN_USE, AUDCLNT_E_ENDPOINT_CREATE_FAILED, AUDCLNT_E_RESOURCES_INVALIDATED,
    AUDCLNT_E_SERVICE_NOT_RUNNING,
};
use windows::Win32::System::Com::{
    CoCreateInstance, CoInitializeEx, CoTaskMemFree, CoUninitialize, CLSCTX_ALL,
    COINIT_MULTITHREADED,
};
use windows::Win32::System::Threading::GetCurrentThreadId;
use windows::Win32::UI::Input::KeyboardAndMouse::{
    VK_APPS, VK_CAPITAL, VK_DELETE, VK_END, VK_F1, VK_HOME, VK_INSERT, VK_LCONTROL, VK_LMENU,
    VK_LSHIFT, VK_NEXT, VK_OEM_3, VK_PAUSE, VK_PRIOR, VK_RCONTROL, VK_RETURN, VK_RMENU, VK_RSHIFT,
    VK_SCROLL, VK_SPACE,
};
use windows::Win32::UI::WindowsAndMessaging::{
    CallNextHookEx, DispatchMessageW, GetMessageW, PeekMessageW, PostThreadMessageW,
    SetWindowsHookExW, TranslateMessage, UnhookWindowsHookEx, HC_ACTION, KBDLLHOOKSTRUCT, MSG,
    PM_NOREMOVE, WH_KEYBOARD_LL, WM_KEYDOWN, WM_KEYUP, WM_QUIT, WM_SYSKEYDOWN, WM_SYSKEYUP,
};

use super::{
    notify_capture_status, sleep_thread_cancellable, validate_pcm_format, AudioDevice,
    AudioDeviceKind, CaptureConfig, CaptureKind, CaptureStatus, PttEvent, CAPTURE_REOPEN_INITIAL,
    CAPTURE_REOPEN_MAX,
};

const HNS_PER_MS: i64 = 10_000;
const CAPTURE_EVENT_TIMEOUT_MS: u32 = 50;
const DISCONTINUITY_WARN_INTERVAL: Duration = Duration::from_secs(5);
const PLAYBACK_BUFFER_HNS: i64 = 25 * HNS_PER_MS;
const PLAYBACK_EVENT_TIMEOUT_MS: u32 = 5;
const PTT_REPEAT_WINDOW_MS: u32 = 1_500;

static PTT_ACTIVE: AtomicBool = AtomicBool::new(false);
static PTT_TARGET_VK: AtomicU32 = AtomicU32::new(0);
static PTT_HELD: AtomicBool = AtomicBool::new(false);
static PTT_LAST_DOWN_MS: AtomicU32 = AtomicU32::new(0);
static PTT_SENDER: AtomicPtr<mpsc::Sender<PttEvent>> = AtomicPtr::new(ptr::null_mut());

/// RAII COM MTA guard (declared before COM objects so interfaces drop before `CoUninitialize`).
struct ComGuard {
    should_uninit: bool,
}

impl ComGuard {
    fn init_mta() -> Result<Self, String> {
        let hr = unsafe { CoInitializeEx(None, COINIT_MULTITHREADED) };
        if hr == S_OK || hr == S_FALSE {
            Ok(Self {
                should_uninit: true,
            })
        } else if hr == RPC_E_CHANGED_MODE {
            Ok(Self {
                should_uninit: false,
            })
        } else {
            Err(format!(
                "CoInitializeEx(COINIT_MULTITHREADED) failed: {hr:?}"
            ))
        }
    }
}

impl Drop for ComGuard {
    fn drop(&mut self) {
        if self.should_uninit {
            unsafe { CoUninitialize() };
        }
    }
}

unsafe fn take_com_pwstr(pwstr: PWSTR) -> Option<String> {
    let s = pwstr.to_string().ok();
    CoTaskMemFree(Some(pwstr.as_ptr().cast()));
    s.filter(|v| !v.is_empty())
}

fn pcm16_wave_format(sample_rate: u32, channels: u16) -> WaveFormat {
    let ch = channels.max(1) as usize;
    let mask = match ch {
        1 => Some(wasapi::SPEAKER_FRONT_CENTER),
        2 => Some(wasapi::SPEAKER_FRONT_LEFT | wasapi::SPEAKER_FRONT_RIGHT),
        _ => None,
    };
    let fmt = WaveFormat::new(16, 16, SampleType::Int, sample_rate as usize, ch, mask);
    if ch <= 2 {
        fmt.to_waveformatex().unwrap_or(fmt)
    } else {
        fmt
    }
}

fn copy_from_deque_into(dest: &mut Vec<u8>, deque: &mut VecDeque<u8>, len: usize) {
    dest.clear();
    dest.reserve(len);
    let (front, back) = deque.as_slices();
    let n = front.len().min(len);
    dest.extend_from_slice(&front[..n]);
    if n < len {
        dest.extend_from_slice(&back[..len - n]);
    }
    deque.drain(..len);
}

fn take_chunk_from_deque(deque: &mut VecDeque<u8>, len: usize) -> Bytes {
    let mut out = Vec::with_capacity(len);
    copy_from_deque_into(&mut out, deque, len);
    Bytes::from(out)
}

fn open_device(direction: Direction, name: Option<&str>) -> Result<Device, String> {
    let enumerator = DeviceEnumerator::new()
        .map_err(|err| format!("failed to create WASAPI DeviceEnumerator: {err}"))?;
    let Some(query) = name.map(str::trim).filter(|s| !s.is_empty()) else {
        return enumerator
            .get_default_device(direction)
            .map_err(|err| format!("failed to open default Windows {direction} device: {err}"));
    };
    if let Ok(dev) = enumerator.get_device(query) {
        if dev.get_direction() == direction {
            return Ok(dev);
        }
    }
    let collection = enumerator
        .get_device_collection(direction)
        .map_err(|err| format!("failed to enumerate Windows {direction} devices: {err}"))?;
    if let Ok(dev) = collection.get_device_with_name(query) {
        return Ok(dev);
    }
    let q = query.to_ascii_lowercase();
    for dev in (&collection).into_iter().flatten() {
        if dev
            .get_friendlyname()
            .is_ok_and(|f| f.to_ascii_lowercase().contains(&q))
        {
            return Ok(dev);
        }
    }
    Err(format!(
        "Windows {direction} audio device {query:?} not found"
    ))
}

fn is_recoverable_capture_hresult(code: HRESULT) -> bool {
    matches!(
        code,
        AUDCLNT_E_DEVICE_INVALIDATED
            | AUDCLNT_E_RESOURCES_INVALIDATED
            | AUDCLNT_E_SERVICE_NOT_RUNNING
            | AUDCLNT_E_DEVICE_IN_USE
            | AUDCLNT_E_BUFFER_ERROR
            | AUDCLNT_E_ENDPOINT_CREATE_FAILED
    )
}

fn is_recoverable_capture_error(err: &WasapiError) -> bool {
    matches!(err, WasapiError::Windows(e) if is_recoverable_capture_hresult(e.code()))
}

fn watched_default_direction(kind: &CaptureKind) -> Option<Direction> {
    let has_explicit =
        |d: &Option<String>| d.as_deref().map(str::trim).is_some_and(|s| !s.is_empty());
    match kind {
        CaptureKind::Loopback { device, .. } if !has_explicit(device) => Some(Direction::Render),
        CaptureKind::Mic { device, .. } if !has_explicit(device) => Some(Direction::Capture),
        _ => None,
    }
}

fn register_default_device_watcher(
    direction: Direction,
    changed: Arc<AtomicBool>,
) -> Result<DeviceEventRegistration, WasapiError> {
    let enumerator = DeviceEnumerator::new()?;
    let mut callbacks = DeviceEventCallbacks::new();
    callbacks.set_default_device_callback(move |dir, _role, _id| {
        if dir == direction {
            changed.store(true, Ordering::Release);
        }
    });
    enumerator.register_notification_callback(callbacks)
}

fn should_log_discontinuity(last_warn: &mut Option<Instant>, now: Instant) -> bool {
    if last_warn.is_none_or(|prev| now.duration_since(prev) >= DISCONTINUITY_WARN_INTERVAL) {
        *last_warn = Some(now);
        true
    } else {
        false
    }
}

fn enumerate_wasapi_devices() -> Result<Vec<AudioDevice>, String> {
    let enumerator = DeviceEnumerator::new()
        .map_err(|err| format!("failed to create WASAPI DeviceEnumerator: {err}"))?;
    let mut devices = Vec::new();
    let mut ok_dirs = 0usize;
    let mut last_err: Option<String> = None;

    for (dir, kind) in [
        (Direction::Render, AudioDeviceKind::Loopback),
        (Direction::Capture, AudioDeviceKind::Mic),
    ] {
        let default_id = enumerator
            .get_default_device(dir)
            .ok()
            .and_then(|d| d.get_id().ok());
        match enumerator.get_device_collection(dir) {
            Ok(collection) => {
                ok_dirs += 1;
                for dev in (&collection).into_iter().flatten() {
                    let Ok(id) = dev.get_id() else {
                        continue;
                    };
                    if id.is_empty() {
                        continue;
                    }
                    let name = dev
                        .get_friendlyname()
                        .ok()
                        .filter(|n| !n.trim().is_empty())
                        .unwrap_or_else(|| id.clone());
                    let is_default = default_id.as_deref() == Some(id.as_str());
                    devices.push(AudioDevice {
                        id,
                        name,
                        kind,
                        is_default,
                    });
                }
            }
            Err(err) => {
                debug!(direction = %dir, error = %err, "failed to enumerate Windows audio devices");
                last_err = Some(format!("failed to enumerate Windows {dir} devices: {err}"));
            }
        }
    }

    if ok_dirs == 0 {
        return Err(
            last_err.unwrap_or_else(|| "failed to enumerate Windows audio devices".to_string())
        );
    }

    devices.sort_by(|a, b| {
        let rank = |k: AudioDeviceKind| match k {
            AudioDeviceKind::Loopback => 0u8,
            AudioDeviceKind::Mic => 1u8,
        };
        (rank(a.kind), !a.is_default, a.name.to_ascii_lowercase()).cmp(&(
            rank(b.kind),
            !b.is_default,
            b.name.to_ascii_lowercase(),
        ))
    });
    Ok(devices)
}

/// Enumerate active Windows WASAPI render (loopback) and capture (mic) endpoints
/// on a dedicated COM MTA OS thread so it never collides with a Tauri STA UI thread.
pub async fn list_devices() -> Result<Vec<AudioDevice>, String> {
    let (tx, rx) = oneshot::channel::<Result<Vec<AudioDevice>, String>>();
    std::thread::Builder::new()
        .name("sidear-wasapi-enum".to_string())
        .spawn(move || {
            let res = ComGuard::init_mta().and_then(|com| {
                let out = enumerate_wasapi_devices();
                drop(com);
                out
            });
            let _ = tx.send(res);
        })
        .map_err(|err| format!("failed to spawn WASAPI device enumeration thread: {err}"))?;
    rx.await
        .map_err(|_| "WASAPI device enumeration thread exited unexpectedly".to_string())?
}

// ---------------------------------------------------------------------------
// 1. WASAPI Capture (Self-Excluded Process Loopback, Endpoint Fallback & Mic)
// ---------------------------------------------------------------------------

pub async fn spawn_capture(
    cfg: CaptureConfig,
    tx: mpsc::Sender<Bytes>,
    status_tx: Option<mpsc::Sender<CaptureStatus>>,
    cancel: CancellationToken,
) -> Result<JoinHandle<()>, String> {
    validate_pcm_format(cfg.sample_rate, 1)?;
    let chunk_bytes = cfg.chunk_bytes();
    let (label, thread_name) = match &cfg.kind {
        CaptureKind::Loopback { .. } => ("sys", "sidear-wasapi-loopback"),
        CaptureKind::Mic { .. } => ("mic", "sidear-wasapi-mic"),
    };
    let (init_tx, init_rx) = oneshot::channel::<Result<(), String>>();
    let (done_tx, done_rx) = oneshot::channel::<()>();

    std::thread::Builder::new()
        .name(thread_name.to_string())
        .spawn(move || {
            let mut init_tx = Some(init_tx);
            match ComGuard::init_mta() {
                Ok(com) => {
                    if let Err(err) = run_capture_thread(
                        &cfg,
                        chunk_bytes,
                        label,
                        &tx,
                        status_tx.as_ref(),
                        &cancel,
                        &mut init_tx,
                    ) {
                        if let Some(itx) = init_tx.take() {
                            let _ = itx.send(Err(err));
                        } else {
                            warn!(track = label, error = %err, "Windows capture loop ended");
                        }
                    }
                    drop(com);
                }
                Err(err) => {
                    if let Some(itx) = init_tx.take() {
                        let _ = itx.send(Err(err));
                    }
                }
            }
            let _ = done_tx.send(());
        })
        .map_err(|err| format!("failed to spawn {thread_name} thread: {err}"))?;

    match init_rx.await {
        Ok(Ok(())) => Ok(tokio::spawn(async move {
            let _ = done_rx.await;
        })),
        Ok(Err(err)) => Err(err),
        Err(_) => Err(format!("{thread_name} exited before initialization")),
    }
}

fn open_capture_client(
    cfg: &CaptureConfig,
    label: &'static str,
) -> Result<(AudioClient, bool), String> {
    match &cfg.kind {
        CaptureKind::Loopback {
            exclude_self,
            include_pid,
            device,
            ..
        } => {
            if let Some(pid) = *include_pid {
                let c = AudioClient::new_application_loopback_client(pid, true).map_err(|e| {
                    format!("WASAPI process loopback INCLUDE pid={pid} failed: {e}")
                })?;
                info!(
                    track = label,
                    include_pid = pid,
                    "WASAPI process loopback (include tree)"
                );
                Ok((c, true))
            } else if *exclude_self {
                let pid = std::process::id();
                let c = AudioClient::new_application_loopback_client(pid, false).map_err(|e| {
                    format!("WASAPI process loopback EXCLUDE pid={pid} failed: {e}")
                })?;
                info!(
                    track = label,
                    exclude_pid = pid,
                    "WASAPI process loopback (exclude self)"
                );
                Ok((c, true))
            } else {
                let c = open_device(Direction::Render, device.as_deref())?
                    .get_iaudioclient()
                    .map_err(|e| format!("render loopback IAudioClient failed: {e}"))?;
                info!(track = label, device = ?device, "WASAPI render-endpoint loopback fallback");
                Ok((c, false))
            }
        }
        CaptureKind::Mic { device, .. } => {
            let explicit = device.as_deref().map(str::trim).filter(|s| !s.is_empty());
            let c = match explicit {
                Some(name) => open_device(Direction::Capture, Some(name))?
                    .get_iaudioclient()
                    .map_err(|e| format!("capture IAudioClient failed: {e}"))?,
                None => match AudioClient::new_default_device_client(Direction::Capture) {
                    Ok(c) => c,
                    Err(_) => open_device(Direction::Capture, None)?
                        .get_iaudioclient()
                        .map_err(|e| format!("capture IAudioClient failed: {e}"))?,
                },
            };
            Ok((c, false))
        }
    }
}

enum CaptureOutcome {
    Done,
    Invalidated(String),
    Fatal(String),
}

fn run_capture_thread(
    cfg: &CaptureConfig,
    chunk_bytes: usize,
    label: &'static str,
    tx: &mpsc::Sender<Bytes>,
    status_tx: Option<&mpsc::Sender<CaptureStatus>>,
    cancel: &CancellationToken,
    init_tx: &mut Option<oneshot::Sender<Result<(), String>>>,
) -> Result<(), String> {
    let mut backoff = CAPTURE_REOPEN_INITIAL;

    while !cancel.is_cancelled() && !tx.is_closed() {
        let started = Instant::now();
        match run_capture_session(cfg, chunk_bytes, label, tx, status_tx, cancel, init_tx) {
            Ok(CaptureOutcome::Done) => return Ok(()),
            Ok(CaptureOutcome::Invalidated(reason)) => {
                if started.elapsed() >= Duration::from_secs(2) {
                    backoff = CAPTURE_REOPEN_INITIAL;
                }
                notify_capture_status(
                    status_tx,
                    CaptureStatus::Reopening {
                        track: label,
                        reason: reason.clone(),
                    },
                );
                warn!(track = label, reason = %reason, retry_ms = backoff.as_millis() as u64, "WASAPI capture invalidated; reopening");
            }
            Ok(CaptureOutcome::Fatal(err)) => {
                if init_tx.is_none() {
                    notify_capture_status(
                        status_tx,
                        CaptureStatus::Failed {
                            track: label,
                            reason: err.clone(),
                        },
                    );
                }
                return Err(err);
            }
            Err(err) if init_tx.is_some() => return Err(err),
            Err(err) => {
                notify_capture_status(
                    status_tx,
                    CaptureStatus::Reopening {
                        track: label,
                        reason: err.clone(),
                    },
                );
                warn!(track = label, error = %err, retry_ms = backoff.as_millis() as u64, "WASAPI capture reopen failed; retrying");
            }
        }
        if !sleep_thread_cancellable(backoff, cancel) {
            return Ok(());
        }
        backoff = (backoff * 2).min(CAPTURE_REOPEN_MAX);
    }
    Ok(())
}

fn run_capture_session(
    cfg: &CaptureConfig,
    chunk_bytes: usize,
    label: &'static str,
    tx: &mpsc::Sender<Bytes>,
    status_tx: Option<&mpsc::Sender<CaptureStatus>>,
    cancel: &CancellationToken,
    init_tx: &mut Option<oneshot::Sender<Result<(), String>>>,
) -> Result<CaptureOutcome, String> {
    let default_changed = Arc::new(AtomicBool::new(false));
    let device_watcher =
        watched_default_direction(&cfg.kind).and_then(|dir| match register_default_device_watcher(
            dir,
            default_changed.clone(),
        ) {
            Ok(reg) => Some(reg),
            Err(err) => {
                warn!(
                    track = label,
                    direction = %dir,
                    error = %err,
                    "failed to register default audio device watcher; continuing"
                );
                None
            }
        });

    let (mut audio_client, is_process_loopback) = open_capture_client(cfg, label)?;
    if matches!(cfg.kind, CaptureKind::Mic { raw_mode: true, .. }) {
        let props = AudioClientProperties::new().set_option(StreamOption::Raw);
        if let Err(err) = audio_client.set_properties(props) {
            debug!(
                track = label,
                error = %err,
                "WASAPI raw mic mode unsupported by driver; continuing normally"
            );
        } else {
            info!(
                track = label,
                "WASAPI raw mic mode enabled (bypassing OEM APO)"
            );
        }
    }
    let desired = pcm16_wave_format(cfg.sample_rate, 1);
    let req_hns = (cfg.chunk_ms as i64) * HNS_PER_MS;
    // CRITICAL: Never call `get_device_period()` on process loopback (`E_NOTIMPL`).
    let buf_hns = if is_process_loopback {
        req_hns
    } else {
        audio_client
            .get_device_period()
            .map(|(d, _)| d.max(req_hns))
            .unwrap_or(req_hns)
    };
    audio_client
        .initialize_client(
            &desired,
            Direction::Capture,
            StreamMode::EventsShared {
                autoconvert: true,
                buffer_duration_hns: buf_hns,
            },
            None,
        )
        .map_err(|e| format!("WASAPI capture init ({label}) failed: {e}"))?;
    let h_event = audio_client
        .set_get_eventhandle()
        .map_err(|e| format!("WASAPI capture event ({label}) failed: {e}"))?;
    let cap = audio_client
        .get_audiocaptureclient()
        .map_err(|e| format!("IAudioCaptureClient ({label}) failed: {e}"))?;
    audio_client
        .start_stream()
        .map_err(|e| format!("WASAPI capture start ({label}) failed: {e}"))?;
    if let Some(itx) = init_tx.take() {
        let _ = itx.send(Ok(()));
    }

    let mut queue: VecDeque<u8> = VecDeque::with_capacity(chunk_bytes * 4);
    let mut outcome = CaptureOutcome::Done;
    let mut last_discontinuity_warn: Option<Instant> = None;
    let mut reported_healthy = false;
    let classify = |ctx: &str, err: WasapiError| {
        if is_recoverable_capture_error(&err) {
            CaptureOutcome::Invalidated(err.to_string())
        } else {
            CaptureOutcome::Fatal(format!("{ctx}: {err}"))
        }
    };

    'capture: while !cancel.is_cancelled() && !tx.is_closed() {
        if default_changed.load(Ordering::Acquire) {
            outcome = CaptureOutcome::Invalidated("default audio device changed".to_string());
            break 'capture;
        }
        loop {
            if cancel.is_cancelled() || tx.is_closed() {
                break 'capture;
            }
            if default_changed.load(Ordering::Acquire) {
                outcome = CaptureOutcome::Invalidated("default audio device changed".to_string());
                break 'capture;
            }
            match cap.get_next_packet_size() {
                Ok(Some(0)) | Ok(None) => {
                    if !reported_healthy {
                        reported_healthy = true;
                        notify_capture_status(status_tx, CaptureStatus::Healthy { track: label });
                    }
                    break;
                }
                Ok(Some(_)) => {
                    if !reported_healthy {
                        reported_healthy = true;
                        notify_capture_status(status_tx, CaptureStatus::Healthy { track: label });
                    }
                }
                Err(err) => {
                    outcome = classify("GetNextPacketSize", err);
                    break 'capture;
                }
            }
            match cap.read_from_device_to_deque(&mut queue) {
                Ok(info) => {
                    if info.flags.data_discontinuity
                        && should_log_discontinuity(&mut last_discontinuity_warn, Instant::now())
                    {
                        warn!(
                            track = label,
                            index = info.index,
                            "WASAPI capture data discontinuity detected"
                        );
                    }
                }
                Err(err) => {
                    outcome = classify("read_from_device_to_deque", err);
                    break 'capture;
                }
            }
            while queue.len() >= chunk_bytes {
                match tx.try_send(take_chunk_from_deque(&mut queue, chunk_bytes)) {
                    Ok(()) => {}
                    Err(mpsc::error::TrySendError::Full(_)) => {
                        debug!(track = label, "capture channel full; dropping PCM chunk");
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => break 'capture,
                }
            }
        }
        match h_event.wait_for_event(CAPTURE_EVENT_TIMEOUT_MS) {
            Ok(()) | Err(WasapiError::EventTimeout) => {}
            Err(err) => {
                outcome = classify("capture event wait", err);
                break 'capture;
            }
        }
    }

    let _ = audio_client.stop_stream();
    // Unregister COM endpoint notifications before `ComGuard` drops in `spawn_capture`.
    drop(device_watcher);
    Ok(outcome)
}

// ---------------------------------------------------------------------------
// 2. Preemptible Low-Latency WASAPI Playback (`<25ms` Barge-In Flush)
// ---------------------------------------------------------------------------

struct RenderQueue {
    buf: VecDeque<u8>,
    eof: bool,
    cancelled: bool,
}

type SharedRender = (Mutex<RenderQueue>, Condvar);

fn lock_queue(shared: &SharedRender) -> Result<MutexGuard<'_, RenderQueue>, String> {
    shared
        .0
        .lock()
        .map_err(|_| "render queue mutex poisoned".to_string())
}

fn mark_render_cancelled(shared: &SharedRender) {
    if let Ok(mut q) = shared.0.lock() {
        q.cancelled = true;
    }
    shared.1.notify_all();
}

fn is_render_cancelled(shared: &SharedRender, cancel: &CancellationToken) -> bool {
    cancel.is_cancelled() || shared.0.lock().map(|q| q.cancelled).unwrap_or(true)
}

fn stop_and_reset_render(audio_client: &AudioClient) {
    let _ = audio_client.stop_stream();
    let _ = audio_client.reset_stream();
}

struct RenderCancelOnDrop(Arc<SharedRender>);
impl Drop for RenderCancelOnDrop {
    fn drop(&mut self) {
        mark_render_cancelled(&self.0);
    }
}

fn unwrap_render_done(
    res: Result<Result<(), String>, oneshot::error::RecvError>,
) -> Result<(), String> {
    res.unwrap_or_else(|_| Err("WASAPI render thread exited unexpectedly".to_string()))
}

pub async fn play_pcm_stream(
    sample_rate: u32,
    channels: u16,
    mut rx: mpsc::Receiver<Bytes>,
    cancel: CancellationToken,
) -> Result<(), String> {
    validate_pcm_format(sample_rate, channels)?;
    if cancel.is_cancelled() {
        return Ok(());
    }

    let max_queued = ((sample_rate as usize) * (channels as usize) * 2 / 10).max(16 * 1024);
    let shared = Arc::new((
        Mutex::new(RenderQueue {
            buf: VecDeque::with_capacity(max_queued),
            eof: false,
            cancelled: false,
        }),
        Condvar::new(),
    ));
    let space_notify = Arc::new(Notify::new());
    let (done_tx, mut done_rx) = oneshot::channel::<Result<(), String>>();
    let _cancel_on_drop = RenderCancelOnDrop(shared.clone());

    let (ts, tspace, tc) = (shared.clone(), space_notify.clone(), cancel.clone());
    std::thread::Builder::new()
        .name("sidear-wasapi-render".to_string())
        .spawn(move || {
            let res = ComGuard::init_mta().and_then(|com| {
                let r = run_render_thread(sample_rate, channels, &ts, &tspace, &tc);
                drop(com);
                r
            });
            tspace.notify_one();
            let _ = done_tx.send(res);
        })
        .map_err(|err| format!("failed to spawn WASAPI render thread: {err}"))?;

    loop {
        if shared.0.lock().is_ok_and(|q| q.buf.len() >= max_queued) {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => { mark_render_cancelled(&shared); break; }
                res = &mut done_rx => return unwrap_render_done(res),
                _ = space_notify.notified() => continue,
            }
        }
        tokio::select! {
            biased;
            _ = cancel.cancelled() => { mark_render_cancelled(&shared); break; }
            res = &mut done_rx => return unwrap_render_done(res),
            chunk = rx.recv() => match chunk {
                Some(bytes) if !bytes.is_empty() => {
                    if let Ok(mut q) = shared.0.lock() { q.buf.extend(&bytes); }
                    shared.1.notify_one();
                }
                Some(_) => {}
                None => {
                    if let Ok(mut q) = shared.0.lock() { q.eof = true; }
                    shared.1.notify_one();
                    break;
                }
            }
        }
    }

    tokio::select! {
        biased;
        res = &mut done_rx => unwrap_render_done(res),
        _ = cancel.cancelled() => {
            mark_render_cancelled(&shared);
            unwrap_render_done(done_rx.await)
        }
    }
}

fn run_render_thread(
    sample_rate: u32,
    channels: u16,
    shared: &SharedRender,
    space_notify: &Notify,
    cancel: &CancellationToken,
) -> Result<(), String> {
    let mut audio_client = open_device(Direction::Render, None)?
        .get_iaudioclient()
        .map_err(|e| format!("render IAudioClient failed: {e}"))?;
    let desired = pcm16_wave_format(sample_rate, channels);
    let block_align = desired.get_blockalign() as usize;
    let buf_hns = audio_client
        .get_device_period()
        .map(|(d, _)| d.max(PLAYBACK_BUFFER_HNS))
        .unwrap_or(PLAYBACK_BUFFER_HNS);
    audio_client
        .initialize_client(
            &desired,
            Direction::Render,
            StreamMode::EventsShared {
                autoconvert: true,
                buffer_duration_hns: buf_hns,
            },
            None,
        )
        .map_err(|e| format!("WASAPI render init failed: {e}"))?;
    let buffer_frames = audio_client
        .get_buffer_size()
        .map_err(|e| format!("WASAPI render buffer size failed: {e}"))?
        as usize;
    let h_event = audio_client
        .set_get_eventhandle()
        .map_err(|e| format!("WASAPI render event handle failed: {e}"))?;
    let render = audio_client
        .get_audiorenderclient()
        .map_err(|e| format!("IAudioRenderClient failed: {e}"))?;

    // Wait for initial frame before starting hardware stream.
    let mut q = lock_queue(shared)?;
    while q.buf.len() < block_align {
        if cancel.is_cancelled() || q.cancelled || q.eof {
            return Ok(());
        }
        q = shared
            .1
            .wait_timeout(q, Duration::from_millis(PLAYBACK_EVENT_TIMEOUT_MS as u64))
            .map_err(|_| "render queue mutex poisoned".to_string())?
            .0;
    }
    let mut scratch = Vec::with_capacity(buffer_frames * block_align);
    let initial_avail = audio_client
        .get_available_space_in_frames()
        .map_err(|e| format!("initial render space failed: {e}"))? as usize;
    let prefill = initial_avail.min(q.buf.len() / block_align);
    if prefill > 0 {
        copy_from_deque_into(&mut scratch, &mut q.buf, prefill * block_align);
        drop(q);
        space_notify.notify_one();
        render
            .write_to_device(&scratch, None)
            .map_err(|e| format!("initial render write failed: {e}"))?;
    } else {
        drop(q);
    }

    if is_render_cancelled(shared, cancel) {
        return Ok(());
    }
    audio_client
        .start_stream()
        .map_err(|e| format!("WASAPI render start failed: {e}"))?;

    let silent_flags = BufferFlags {
        silent: true,
        ..BufferFlags::none()
    };
    let res = (|| -> Result<(), String> {
        loop {
            if is_render_cancelled(shared, cancel) {
                return Ok(());
            }
            match h_event.wait_for_event(PLAYBACK_EVENT_TIMEOUT_MS) {
                Ok(()) | Err(WasapiError::EventTimeout) => {}
                Err(e) => return Err(format!("WASAPI render event wait failed: {e}")),
            }
            if is_render_cancelled(shared, cancel) {
                return Ok(());
            }
            let avail = audio_client
                .get_available_space_in_frames()
                .map_err(|e| format!("WASAPI render space query failed: {e}"))?
                as usize;
            let mut q = lock_queue(shared)?;
            if cancel.is_cancelled() || q.cancelled {
                return Ok(());
            }
            let queued = q.buf.len() / block_align;
            if avail > 0 && queued > 0 {
                let frames = avail.min(queued);
                copy_from_deque_into(&mut scratch, &mut q.buf, frames * block_align);
                drop(q);
                space_notify.notify_one();
                render
                    .write_to_device(&scratch, None)
                    .map_err(|e| format!("WASAPI render write failed: {e}"))?;
            } else if queued == 0 && q.eof {
                break;
            } else if avail > 0 && buffer_frames.saturating_sub(avail) <= buffer_frames / 4 {
                drop(q);
                let silent_frames = avail.min((buffer_frames / 2).max(1));
                scratch.clear();
                scratch.resize(silent_frames * block_align, 0);
                render
                    .write_to_device(&scratch, Some(silent_flags))
                    .map_err(|e| format!("WASAPI render silence write failed: {e}"))?;
            }
        }

        let buf_ms = ((buffer_frames as u64) * 1000) / (sample_rate as u64).max(1);
        let drain_deadline =
            Instant::now() + Duration::from_millis(buf_ms.saturating_add(60).max(80));
        while Instant::now() < drain_deadline {
            if is_render_cancelled(shared, cancel) {
                return Ok(());
            }
            match audio_client.get_current_padding() {
                Ok(0) | Err(_) => break,
                Ok(_) => {
                    let _ = h_event.wait_for_event(PLAYBACK_EVENT_TIMEOUT_MS);
                }
            }
        }
        Ok(())
    })();

    if res.is_err() || is_render_cancelled(shared, cancel) {
        stop_and_reset_render(&audio_client);
    } else {
        let _ = audio_client.stop_stream();
    }
    res
}

// ---------------------------------------------------------------------------
// 3. Global Push-to-Talk (`WH_KEYBOARD_LL`; max-hold lives in `main.rs`)
// ---------------------------------------------------------------------------

fn parse_ptt_vk(ptt_key: &str) -> Result<u32, String> {
    let norm: String = ptt_key
        .trim()
        .chars()
        .filter(|c| !matches!(c, ' ' | '-' | '_'))
        .map(|c| c.to_ascii_lowercase())
        .collect();
    if let Some(n) = norm.strip_prefix('f').and_then(|r| r.parse::<u32>().ok()) {
        if (1..=24).contains(&n) {
            return Ok((VK_F1.0 as u32) + (n - 1));
        }
    }
    match norm.as_str() {
        "rightalt" | "ralt" | "rmenu" | "altgr" => Ok(VK_RMENU.0 as u32),
        "leftalt" | "lalt" | "lmenu" => Ok(VK_LMENU.0 as u32),
        "rightctrl" | "rctrl" | "rcontrol" | "rightcontrol" => Ok(VK_RCONTROL.0 as u32),
        "leftctrl" | "lctrl" | "lcontrol" | "leftcontrol" => Ok(VK_LCONTROL.0 as u32),
        "rightshift" | "rshift" => Ok(VK_RSHIFT.0 as u32),
        "leftshift" | "lshift" => Ok(VK_LSHIFT.0 as u32),
        "capslock" | "caps" => Ok(VK_CAPITAL.0 as u32),
        "scrolllock" | "scroll" => Ok(VK_SCROLL.0 as u32),
        "pause" | "break" => Ok(VK_PAUSE.0 as u32),
        "insert" | "ins" => Ok(VK_INSERT.0 as u32),
        "delete" | "del" => Ok(VK_DELETE.0 as u32),
        "home" => Ok(VK_HOME.0 as u32),
        "end" => Ok(VK_END.0 as u32),
        "pageup" | "pgup" => Ok(VK_PRIOR.0 as u32),
        "pagedown" | "pgdn" => Ok(VK_NEXT.0 as u32),
        "space" | "spacebar" => Ok(VK_SPACE.0 as u32),
        "enter" | "return" => Ok(VK_RETURN.0 as u32),
        "apps" | "menu" | "contextmenu" => Ok(VK_APPS.0 as u32),
        "backtick" | "grave" | "tilde" | "`" => Ok(VK_OEM_3.0 as u32),
        _ => Err(format!("unsupported Windows PTT key {ptt_key:?} (e.g. F1..F24, RightCtrl, RightAlt, ScrollLock, Pause)")),
    }
}

/// Suppresses OS key auto-repeat (even past `main.rs` 60s `max_hold`) while allowing a fresh
/// press if a prior `WM_KEYUP` was lost under UAC/UIPI (`>1.5s` gap without repeat).
fn on_ptt_keydown(held: &AtomicBool, last_down_ms: &AtomicU32, time_ms: u32) -> bool {
    let prev = last_down_ms.swap(time_ms, Ordering::AcqRel);
    !held.swap(true, Ordering::AcqRel) || time_ms.wrapping_sub(prev) > PTT_REPEAT_WINDOW_MS
}

unsafe extern "system" fn keyboard_hook_proc(code: i32, wparam: WPARAM, lparam: LPARAM) -> LRESULT {
    if code == HC_ACTION as i32 && lparam.0 != 0 {
        let msg = wparam.0 as u32;
        let is_down = msg == WM_KEYDOWN || msg == WM_SYSKEYDOWN;
        let is_up = msg == WM_KEYUP || msg == WM_SYSKEYUP;
        if is_down || is_up {
            let kb = unsafe { &*(lparam.0 as *const KBDLLHOOKSTRUCT) };
            if kb.vkCode == PTT_TARGET_VK.load(Ordering::Relaxed) {
                let ev = if is_down && on_ptt_keydown(&PTT_HELD, &PTT_LAST_DOWN_MS, kb.time) {
                    Some(PttEvent::Pressed)
                } else if is_up && PTT_HELD.swap(false, Ordering::AcqRel) {
                    Some(PttEvent::Released)
                } else {
                    None
                };
                if let Some(ev) = ev {
                    let ptr = PTT_SENDER.load(Ordering::Acquire);
                    if !ptr.is_null() {
                        let _ = unsafe { (*ptr).try_send(ev) };
                    }
                }
            }
        }
    }
    unsafe { CallNextHookEx(None, code, wparam, lparam) }
}

unsafe fn cleanup_ptt_hook(sender_ptr: *mut mpsc::Sender<PttEvent>) {
    PTT_SENDER.store(ptr::null_mut(), Ordering::SeqCst);
    PTT_TARGET_VK.store(0, Ordering::Release);
    PTT_HELD.store(false, Ordering::Release);
    drop(Box::from_raw(sender_ptr));
    PTT_ACTIVE.store(false, Ordering::Release);
}

pub fn spawn_ptt(
    ptt_key: &str,
    tx: mpsc::Sender<PttEvent>,
    cancel: CancellationToken,
) -> Result<JoinHandle<()>, String> {
    let target_vk = parse_ptt_vk(ptt_key)?;
    if cancel.is_cancelled() {
        return Ok(tokio::spawn(async {}));
    }
    if PTT_ACTIVE
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return Err("Windows global PTT hook is already active".to_string());
    }

    let key_label = ptt_key.trim().to_string();
    let (init_tx, init_rx) = std::sync::mpsc::sync_channel::<Result<u32, String>>(1);
    let (done_tx, done_rx) = oneshot::channel::<()>();

    let spawn_res = std::thread::Builder::new()
        .name("sidear-win32-ptt".to_string())
        .spawn(move || {
            let sender_ptr = Box::into_raw(Box::new(tx));
            PTT_TARGET_VK.store(target_vk, Ordering::Release);
            PTT_HELD.store(false, Ordering::Release);
            PTT_LAST_DOWN_MS.store(0, Ordering::Release);
            PTT_SENDER.store(sender_ptr, Ordering::Release);

            let mut msg = MSG::default();
            unsafe {
                let _ = PeekMessageW(&mut msg, None, 0, 0, PM_NOREMOVE);
            }

            let hook = match unsafe {
                SetWindowsHookExW(WH_KEYBOARD_LL, Some(keyboard_hook_proc), None, 0)
            } {
                Ok(h) => h,
                Err(err) => {
                    unsafe {
                        cleanup_ptt_hook(sender_ptr);
                    }
                    let _ = init_tx.send(Err(format!(
                        "SetWindowsHookExW(WH_KEYBOARD_LL) failed: {err}"
                    )));
                    let _ = done_tx.send(());
                    return;
                }
            };
            let _ = init_tx.send(Ok(unsafe { GetCurrentThreadId() }));

            while unsafe { GetMessageW(&mut msg, None, 0, 0) }.0 > 0 {
                unsafe {
                    let _ = TranslateMessage(&msg);
                    DispatchMessageW(&msg);
                }
            }
            let _ = unsafe { UnhookWindowsHookEx(hook) };
            unsafe {
                cleanup_ptt_hook(sender_ptr);
            }
            let _ = done_tx.send(());
        });

    if let Err(err) = spawn_res {
        PTT_ACTIVE.store(false, Ordering::Release);
        return Err(format!("failed to spawn Windows PTT hook thread: {err}"));
    }
    let hook_tid = match init_rx.recv() {
        Ok(Ok(tid)) => tid,
        Ok(Err(err)) => return Err(err),
        Err(_) => {
            PTT_ACTIVE.store(false, Ordering::Release);
            return Err("Windows PTT hook thread exited before initialization".to_string());
        }
    };

    info!(ptt_key = %key_label, vk = target_vk, "Windows global PTT hook active");
    Ok(tokio::spawn(async move {
        cancel.cancelled().await;
        let _ = unsafe { PostThreadMessageW(hook_tid, WM_QUIT, WPARAM(0), LPARAM(0)) };
        let _ = done_rx.await;
    }))
}

// ---------------------------------------------------------------------------
// 4. Crash-Safe `ISimpleAudioVolume` Ducking & Session-ID Restoration
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct DuckEntry {
    #[serde(default)]
    session_id: String,
    #[serde(default)]
    exe: Option<String>,
    #[serde(default)]
    pid: u32,
    original_volume: f32,
}

impl DuckEntry {
    fn dedup_key(&self) -> String {
        if !self.session_id.is_empty() {
            self.session_id.clone()
        } else {
            format!("pid:{}", self.pid)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct DuckSnapshot {
    entries: Vec<DuckEntry>,
}

struct LiveAudioSession {
    active: bool,
    pid: u32,
    session_id: String,
    exe: Option<String>,
    volume: ISimpleAudioVolume,
}

fn extract_session_exe(session_id: &str) -> Option<String> {
    let (_, after_pipe) = session_id.split_once('|')?;
    let exe = after_pipe.split("%b").next().unwrap_or(after_pipe).trim();
    (!exe.is_empty()).then(|| exe.to_ascii_lowercase())
}

fn entry_matches_session(entry: &DuckEntry, session_id: &str, exe: Option<&str>, pid: u32) -> bool {
    if !entry.session_id.is_empty() && entry.session_id == session_id {
        return true;
    }
    if entry.exe.is_some() && entry.exe.as_deref() == exe {
        return true;
    }
    entry.session_id.is_empty() && entry.exe.is_none() && entry.pid != 0 && entry.pid == pid
}

/// RAII guard restoring all ducked Windows audio sessions on drop (keeps snapshot on partial fail).
pub struct DuckGuard {
    restore_path: PathBuf,
    entries: Vec<DuckEntry>,
}

impl Drop for DuckGuard {
    fn drop(&mut self) {
        if self.entries.is_empty() {
            return;
        }
        match ComGuard::init_mta() {
            Ok(com) => {
                match restore_session_volumes(&self.entries) {
                    Ok((restored, remaining)) => {
                        debug!(
                            restored,
                            remaining = remaining.len(),
                            "restored Windows audio volumes"
                        );
                        finalize_restore_file(&self.restore_path, &remaining);
                    }
                    Err(err) => {
                        warn!(path = %self.restore_path.display(), error = %err, "restore failed; keeping snapshot")
                    }
                }
                drop(com);
            }
            Err(err) => {
                warn!(path = %self.restore_path.display(), error = %err, "COM init failed; keeping snapshot")
            }
        }
    }
}

fn duck_restore_path() -> PathBuf {
    if let Some(local) = std::env::var_os("LOCALAPPDATA").filter(|v| !v.is_empty()) {
        return PathBuf::from(local)
            .join("sidear-io")
            .join("duck_restore.json");
    }
    if let Some(tmp) = std::env::var_os("TEMP").filter(|v| !v.is_empty()) {
        return PathBuf::from(tmp).join("sidear-io-duck.json");
    }
    std::env::temp_dir().join("sidear-io-duck.json")
}

fn write_duck_snapshot(path: &Path, entries: &[DuckEntry]) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| {
            format!(
                "failed to create duck snapshot dir {}: {e}",
                parent.display()
            )
        })?;
    }
    let payload = serde_json::to_string_pretty(&DuckSnapshot {
        entries: entries.to_vec(),
    })
    .map_err(|e| format!("failed to serialize duck snapshot: {e}"))?;
    std::fs::write(path, payload)
        .map_err(|e| format!("failed to write duck snapshot {}: {e}", path.display()))
}

fn finalize_restore_file(path: &Path, remaining: &[DuckEntry]) {
    if remaining.is_empty() {
        if path.exists() {
            if let Err(err) = std::fs::remove_file(path) {
                warn!(path = %path.display(), error = %err, "failed to remove duck restore file");
            }
        }
    } else if let Err(err) = write_duck_snapshot(path, remaining) {
        warn!(path = %path.display(), error = %err, "failed to persist remaining duck entries");
    } else {
        warn!(path = %path.display(), remaining = remaining.len(), "kept unrestored duck entries for later recovery");
    }
}

fn list_render_sessions() -> Result<Vec<LiveAudioSession>, String> {
    let enumerator: IMMDeviceEnumerator =
        unsafe { CoCreateInstance(&MMDeviceEnumerator, None, CLSCTX_ALL) }
            .map_err(|e| format!("CoCreateInstance(MMDeviceEnumerator) failed: {e}"))?;
    let mut seen_devs = HashSet::new();
    let mut sessions = Vec::new();
    let mut ok_endpoints = 0usize;
    let mut last_err = None;

    for role in [eConsole, eCommunications] {
        let device = match unsafe { enumerator.GetDefaultAudioEndpoint(eRender, role) } {
            Ok(dev) => dev,
            Err(e) => {
                last_err = Some(format!("GetDefaultAudioEndpoint({role:?}) failed: {e}"));
                continue;
            }
        };
        if let Some(id) = unsafe { device.GetId().ok().and_then(|p| take_com_pwstr(p)) } {
            if !seen_devs.insert(id) {
                continue;
            }
        }
        let session_enum =
            match unsafe { device.Activate::<IAudioSessionManager2>(CLSCTX_ALL, None) }
                .and_then(|mgr| unsafe { mgr.GetSessionEnumerator() })
            {
                Ok(e) => e,
                Err(e) => {
                    last_err = Some(format!("IAudioSessionManager2 failed: {e}"));
                    continue;
                }
            };
        ok_endpoints += 1;
        let Ok(count) = (unsafe { session_enum.GetCount() }) else {
            continue;
        };
        for idx in 0..count {
            let Ok(s) = (unsafe { session_enum.GetSession(idx) }) else {
                continue;
            };
            let state = unsafe { s.GetState() }.ok();
            if state == Some(AudioSessionStateExpired) {
                continue;
            }
            let (Ok(ctrl2), Ok(volume)) = (
                s.cast::<IAudioSessionControl2>(),
                s.cast::<ISimpleAudioVolume>(),
            ) else {
                continue;
            };
            let pid = unsafe { ctrl2.GetProcessId() }.unwrap_or(0);
            let session_id = unsafe {
                ctrl2
                    .GetSessionIdentifier()
                    .ok()
                    .and_then(|p| take_com_pwstr(p))
            }
            .unwrap_or_default();
            let exe = extract_session_exe(&session_id);
            sessions.push(LiveAudioSession {
                active: state == Some(AudioSessionStateActive),
                pid,
                session_id,
                exe,
                volume,
            });
        }
    }
    if ok_endpoints == 0 {
        return Err(
            last_err.unwrap_or_else(|| "no Windows render audio endpoints found".to_string())
        );
    }
    Ok(sessions)
}

fn restore_session_volumes(entries: &[DuckEntry]) -> Result<(usize, Vec<DuckEntry>), String> {
    if entries.is_empty() {
        return Ok((0, Vec::new()));
    }
    let sessions = list_render_sessions()?;
    let mut done = vec![false; entries.len()];
    let mut restored = 0usize;
    for s in sessions {
        if let Some((i, entry)) = entries
            .iter()
            .enumerate()
            .find(|(_, e)| entry_matches_session(e, &s.session_id, s.exe.as_deref(), s.pid))
        {
            let vol = entry.original_volume.clamp(0.0, 1.0);
            if unsafe { s.volume.SetMasterVolume(vol, ptr::null()) }.is_ok() {
                done[i] = true;
                restored += 1;
            }
        }
    }
    let remaining = entries
        .iter()
        .enumerate()
        .filter(|(i, _)| !done[*i])
        .map(|(_, e)| e.clone())
        .collect();
    Ok((restored, remaining))
}

fn recover_stale_duck_file(path: &Path) -> Vec<DuckEntry> {
    if !path.exists() {
        return Vec::new();
    }
    let Some(snap) = std::fs::read_to_string(path)
        .ok()
        .and_then(|raw| serde_json::from_str::<DuckSnapshot>(&raw).ok())
    else {
        warn!(path = %path.display(), "unreadable stale duck snapshot; removing");
        let _ = std::fs::remove_file(path);
        return Vec::new();
    };
    if snap.entries.is_empty() {
        let _ = std::fs::remove_file(path);
        return Vec::new();
    }
    match restore_session_volumes(&snap.entries) {
        Ok((restored, remaining)) => {
            info!(path = %path.display(), restored, remaining = remaining.len(), "recovered stale duck snapshot");
            finalize_restore_file(path, &remaining);
            remaining
        }
        Err(err) => {
            warn!(path = %path.display(), error = %err, "stale duck restore failed; keeping snapshot");
            snap.entries
        }
    }
}

/// Recover any leftover duck snapshot on startup even when `--duck` is not passed.
pub fn recover_stale_duck() {
    let path = duck_restore_path();
    if !path.exists() {
        return;
    }
    match ComGuard::init_mta() {
        Ok(com) => {
            let _ = recover_stale_duck_file(&path);
            drop(com);
        }
        Err(err) => warn!(error = %err, "COM init failed during stale duck recovery"),
    }
}

pub fn start_duck(level: f32, include_pid: Option<u32>) -> Result<DuckGuard, String> {
    let target = level.clamp(0.0, 1.0);
    let restore_path = duck_restore_path();
    let com = ComGuard::init_mta()?;
    let entries = start_duck_inner(&restore_path, target, include_pid);
    drop(com);
    Ok(DuckGuard {
        restore_path,
        entries: entries?,
    })
}

fn start_duck_inner(
    restore_path: &Path,
    target_level: f32,
    include_pid: Option<u32>,
) -> Result<Vec<DuckEntry>, String> {
    let carried = recover_stale_duck_file(restore_path);
    let self_pid = std::process::id();
    let mut seen = HashSet::new();
    let mut entries = Vec::new();
    let mut targets = Vec::new();

    for s in list_render_sessions()? {
        if !s.active || s.pid == 0 || s.pid == self_pid || include_pid.is_some_and(|p| s.pid != p) {
            continue;
        }
        let Ok(orig) = (unsafe { s.volume.GetMasterVolume() }) else {
            continue;
        };
        if orig <= target_level {
            continue;
        }
        let entry = DuckEntry {
            session_id: s.session_id,
            exe: s.exe,
            pid: s.pid,
            original_volume: orig,
        };
        if seen.insert(entry.dedup_key()) {
            entries.push(entry);
        }
        targets.push((s.pid, orig, s.volume));
    }
    for old in carried {
        if seen.insert(old.dedup_key()) {
            entries.push(old);
        }
    }
    if entries.is_empty() {
        return Ok(entries);
    }

    write_duck_snapshot(restore_path, &entries)?;
    for (pid, orig, vol) in targets {
        if let Err(err) = unsafe { vol.SetMasterVolume(orig.min(target_level), ptr::null()) } {
            warn!(pid, error = %err, "failed to duck Windows audio session volume");
        }
    }
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_ptt_vk_and_auto_repeat_guard() {
        assert_eq!(parse_ptt_vk("F9").unwrap(), (VK_F1.0 as u32) + 8);
        assert_eq!(parse_ptt_vk("f12").unwrap(), (VK_F1.0 as u32) + 11);
        assert_eq!(parse_ptt_vk("RightAlt").unwrap(), VK_RMENU.0 as u32);
        assert_eq!(parse_ptt_vk("right-alt").unwrap(), VK_RMENU.0 as u32);
        assert_eq!(parse_ptt_vk("RightCtrl").unwrap(), VK_RCONTROL.0 as u32);
        assert_eq!(parse_ptt_vk("ScrollLock").unwrap(), VK_SCROLL.0 as u32);
        assert_eq!(parse_ptt_vk("Caps_Lock").unwrap(), VK_CAPITAL.0 as u32);
        assert!(
            parse_ptt_vk("F0").is_err()
                && parse_ptt_vk("F25").is_err()
                && parse_ptt_vk("bad").is_err()
        );

        let (held, last) = (AtomicBool::new(false), AtomicU32::new(0));
        assert!(on_ptt_keydown(&held, &last, 1000));
        assert!(!on_ptt_keydown(&held, &last, 1500));
        assert!(!on_ptt_keydown(&held, &last, 1533));
        assert!(on_ptt_keydown(&held, &last, 5000));
    }

    #[test]
    fn duck_session_matching_deque_and_wave_format() {
        let sid = "{0.0.0.00000000}.{abc}|\\Device\\HarddiskVolume3\\Zoom\\Zoom.exe%b{0000}";
        let exe = extract_session_exe(sid).unwrap();
        assert_eq!(exe, "\\device\\harddiskvolume3\\zoom\\zoom.exe");
        let entry = DuckEntry {
            session_id: sid.into(),
            exe: Some(exe.clone()),
            pid: 1234,
            original_volume: 0.85,
        };
        assert!(entry_matches_session(&entry, sid, Some(&exe), 9999));
        assert!(entry_matches_session(
            &entry,
            "{other}|Zoom.exe",
            Some(&exe),
            8888
        ));
        assert!(!entry_matches_session(
            &entry,
            "other",
            Some("other.exe"),
            1234
        ));

        let snap = DuckSnapshot {
            entries: vec![entry],
        };
        let decoded: DuckSnapshot =
            serde_json::from_str(&serde_json::to_string(&snap).unwrap()).unwrap();
        assert_eq!(decoded, snap);

        let mut dq = VecDeque::with_capacity(16);
        for _ in 0..10 {
            dq.push_back(0);
            dq.pop_front();
        }
        let payload: Vec<u8> = (0u8..12).collect();
        dq.extend(&payload);
        assert!(!dq.as_slices().1.is_empty());
        assert_eq!(&take_chunk_from_deque(&mut dq, 8)[..], &payload[..8]);
        assert_eq!(&take_chunk_from_deque(&mut dq, 4)[..], &payload[8..]);

        assert_eq!(pcm16_wave_format(16_000, 1).get_blockalign(), 2);
        assert_eq!(pcm16_wave_format(24_000, 2).get_blockalign(), 4);
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<DuckGuard>();
    }

    #[test]
    fn recoverable_hresults_device_watcher_and_discontinuity_rate_limit() {
        for hr in [
            AUDCLNT_E_DEVICE_INVALIDATED,
            AUDCLNT_E_RESOURCES_INVALIDATED,
            AUDCLNT_E_SERVICE_NOT_RUNNING,
            AUDCLNT_E_DEVICE_IN_USE,
            AUDCLNT_E_BUFFER_ERROR,
            AUDCLNT_E_ENDPOINT_CREATE_FAILED,
        ] {
            assert!(is_recoverable_capture_hresult(hr));
        }
        assert!(!is_recoverable_capture_hresult(S_OK));

        assert_eq!(
            watched_default_direction(&CaptureKind::Loopback {
                exclude_self: true,
                include_pid: None,
                device: None,
                mute_gate: None,
            }),
            Some(Direction::Render)
        );
        assert_eq!(
            watched_default_direction(&CaptureKind::Loopback {
                exclude_self: false,
                include_pid: None,
                device: Some("Headphones".into()),
                mute_gate: None,
            }),
            None
        );
        assert_eq!(
            watched_default_direction(&CaptureKind::Mic {
                device: None,
                raw_mode: true,
            }),
            Some(Direction::Capture)
        );
        assert_eq!(
            watched_default_direction(&CaptureKind::Mic {
                device: Some("USB Mic".into()),
                raw_mode: true,
            }),
            None
        );

        let t0 = Instant::now();
        let mut last = None;
        assert!(should_log_discontinuity(&mut last, t0));
        assert!(!should_log_discontinuity(
            &mut last,
            t0 + Duration::from_secs(2)
        ));
        assert!(should_log_discontinuity(
            &mut last,
            t0 + DISCONTINUITY_WARN_INTERVAL
        ));
    }
}
