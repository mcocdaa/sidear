//! Native Windows audio capture, preemptible playback, global PTT, and crash-safe ducking.
//!
//! Built on `wasapi 0.28` + `windows 0.62`:
//! - **Self-excluded loopback**: `AudioClient::new_application_loopback_client(pid, include_tree)`
//!   uses `EXCLUDE_TARGET_PROCESS_TREE(self_pid)` by default (or `INCLUDE_TARGET_PROCESS_TREE(pid)`
//!   when `--include-pid` is specified) so Sidear playback never feeds back into ASR.
//! - **Low-latency playback**: event-driven shared-mode WASAPI (~25ms buffer) with immediate
//!   `stop_stream()` + `reset_stream()` hardware flush on barge-in / `cancel`.
//! - **Global PTT**: `WH_KEYBOARD_LL` on a dedicated Win32 message-loop thread with a `<1ms`
//!   lock-free hook callback, auto-repeat deduplication, clean `WM_QUIT` teardown, and a 60s
//!   max-hold safety timeout for UAC/UIPI focus transitions.
//! - **Crash-safe ducking**: persists original `ISimpleAudioVolume` snapshots to
//!   `%LOCALAPPDATA%\sidear-io\duck_restore.json` (fallback `%TEMP%\sidear-io-duck.json`) before
//!   ducking, recovers stale snapshots on startup, and restores all sessions on `Drop`.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU32, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot, Notify};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};
use wasapi::{AudioClient, Device, DeviceEnumerator, Direction, SampleType, StreamMode, WasapiError, WaveFormat};
use windows::core::Interface;
use windows::Win32::Foundation::{LPARAM, LRESULT, RPC_E_CHANGED_MODE, S_FALSE, S_OK, WPARAM};
use windows::Win32::Media::Audio::{
    eConsole, eRender, AudioSessionStateActive, AudioSessionStateExpired, IAudioSessionControl2,
    IAudioSessionEnumerator, IAudioSessionManager2, IMMDeviceEnumerator, ISimpleAudioVolume,
    MMDeviceEnumerator,
};
use windows::Win32::System::Com::{
    CoCreateInstance, CoInitializeEx, CoUninitialize, CLSCTX_ALL, COINIT_MULTITHREADED,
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

use super::{CaptureConfig, CaptureKind, PttEvent};

const HNS_PER_MS: i64 = 10_000;
const CAPTURE_EVENT_TIMEOUT_MS: u32 = 50;
const PLAYBACK_BUFFER_HNS: i64 = 25 * HNS_PER_MS;
const PLAYBACK_EVENT_TIMEOUT_MS: u32 = 5;
const PTT_MAX_HOLD: Duration = Duration::from_secs(60);

// Global lock-free state for the single `WH_KEYBOARD_LL` callback (Win32 LL hooks carry no
// user-data pointer and always execute synchronously on the installing thread's message loop).
static PTT_ACTIVE: AtomicBool = AtomicBool::new(false);
static PTT_TARGET_VK: AtomicU32 = AtomicU32::new(0);
static PTT_HELD: AtomicBool = AtomicBool::new(false);
static PTT_SENDER: AtomicPtr<mpsc::Sender<PttEvent>> = AtomicPtr::new(ptr::null_mut());

/// RAII COM MTA guard. Must be declared before any COM objects in the same scope so all COM
/// interfaces are dropped strictly before `CoUninitialize`.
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
            // Thread already initialized COM in STA; do not uninitialize an apartment we don't own.
            Ok(Self {
                should_uninit: false,
            })
        } else {
            Err(format!("CoInitializeEx(COINIT_MULTITHREADED) failed: {hr:?}"))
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

/// Build an explicit 16-bit integer PCM `WaveFormat`.
///
/// Uses plain `WAVE_FORMAT_PCM` (`cbSize = 0`) for 1- and 2-channel streams so WASAPI process
/// loopback and shared-mode `AUTOCONVERTPCM` endpoints accept it uniformly across drivers.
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

/// Drain exactly `len` bytes from the front of a `VecDeque<u8>` in at most two `memcpy` calls.
fn take_chunk_from_deque(deque: &mut VecDeque<u8>, len: usize) -> Bytes {
    let mut out = Vec::with_capacity(len);
    copy_from_deque_into(&mut out, deque, len);
    Bytes::from(out)
}

fn copy_from_deque_into(dest: &mut Vec<u8>, deque: &mut VecDeque<u8>, len: usize) {
    dest.clear();
    dest.reserve(len);
    let (front, back) = deque.as_slices();
    let from_front = front.len().min(len);
    dest.extend_from_slice(&front[..from_front]);
    if from_front < len {
        dest.extend_from_slice(&back[..len - from_front]);
    }
    deque.drain(..len);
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

    let query_lower = query.to_ascii_lowercase();
    for dev in (&collection).into_iter().flatten() {
        if let Ok(friendly) = dev.get_friendlyname() {
            if friendly.to_ascii_lowercase().contains(&query_lower) {
                return Ok(dev);
            }
        }
    }

    Err(format!("Windows {direction} audio device {query:?} not found"))
}

// ---------------------------------------------------------------------------
// 1. WASAPI Capture (Self-Excluded Process Loopback & Default/Named Mic)
// ---------------------------------------------------------------------------

pub fn spawn_capture(
    cfg: CaptureConfig,
    tx: mpsc::Sender<Bytes>,
    cancel: CancellationToken,
) -> Result<JoinHandle<()>, String> {
    if cfg.sample_rate == 0 {
        return Err("capture sample_rate must be > 0".to_string());
    }
    let chunk_bytes = cfg.chunk_bytes();
    let (label, thread_name) = match &cfg.kind {
        CaptureKind::Loopback { .. } => ("sys", "sidear-wasapi-loopback"),
        CaptureKind::Mic { .. } => ("mic", "sidear-wasapi-mic"),
    };

    let (init_tx, init_rx) = std::sync::mpsc::sync_channel::<Result<(), String>>(1);
    let (done_tx, done_rx) = oneshot::channel::<()>();

    std::thread::Builder::new()
        .name(thread_name.to_string())
        .spawn(move || {
            let com = match ComGuard::init_mta() {
                Ok(guard) => guard,
                Err(err) => {
                    let _ = init_tx.send(Err(err));
                    let _ = done_tx.send(());
                    return;
                }
            };

            if let Err(err) = run_capture_thread(cfg, chunk_bytes, label, tx, cancel, &init_tx) {
                // If initialization had not completed yet, deliver the error to `spawn_capture`.
                if init_tx.send(Err(err.clone())).is_err() {
                    warn!(track = label, error = %err, "Windows capture loop ended with error");
                }
            }

            // Explicit drop after inner function guarantees all COM interfaces are released first.
            drop(com);
            let _ = done_tx.send(());
        })
        .map_err(|err| format!("failed to spawn {thread_name} thread: {err}"))?;

    match init_rx.recv() {
        Ok(Ok(())) => Ok(tokio::spawn(async move {
            let _ = done_rx.await;
        })),
        Ok(Err(err)) => Err(err),
        Err(_) => Err(format!("{thread_name} exited before completing initialization")),
    }
}

fn run_capture_thread(
    cfg: CaptureConfig,
    chunk_bytes: usize,
    label: &'static str,
    tx: mpsc::Sender<Bytes>,
    cancel: CancellationToken,
    init_tx: &std::sync::mpsc::SyncSender<Result<(), String>>,
) -> Result<(), String> {
    let (mut audio_client, is_process_loopback) = match &cfg.kind {
        CaptureKind::Loopback {
            exclude_self,
            include_pid,
            device,
        } => {
            if let Some(pid) = *include_pid {
                let client = AudioClient::new_application_loopback_client(pid, true).map_err(
                    |err| {
                        format!(
                            "failed to activate WASAPI process loopback (INCLUDE pid={pid}): {err}"
                        )
                    },
                )?;
                info!(track = label, include_pid = pid, "WASAPI process loopback active (include tree)");
                (client, true)
            } else if *exclude_self {
                if let Some(dev_name) = device.as_deref().filter(|s| !s.trim().is_empty()) {
                    warn!(
                        track = label,
                        device = dev_name,
                        "Windows self-excluded process loopback captures system-wide audio; ignoring --sys-device"
                    );
                }
                let self_pid = std::process::id();
                let client = AudioClient::new_application_loopback_client(self_pid, false)
                    .map_err(|err| {
                        format!(
                            "failed to activate WASAPI self-excluded loopback (EXCLUDE pid={self_pid}): {err}"
                        )
                    })?;
                info!(
                    track = label,
                    exclude_pid = self_pid,
                    "WASAPI process loopback active (exclude self tree)"
                );
                (client, true)
            } else {
                let dev = open_device(Direction::Render, device.as_deref())?;
                let client = dev
                    .get_iaudioclient()
                    .map_err(|err| format!("failed to activate render loopback IAudioClient: {err}"))?;
                (client, false)
            }
        }
        CaptureKind::Mic { device } => {
            let dev = open_device(Direction::Capture, device.as_deref())?;
            let client = dev
                .get_iaudioclient()
                .map_err(|err| format!("failed to activate capture IAudioClient: {err}"))?;
            (client, false)
        }
    };

    let desired_format = pcm16_wave_format(cfg.sample_rate, 1);
    let requested_hns = (cfg.chunk_ms as i64) * HNS_PER_MS;

    // CRITICAL: Never call `get_mixformat()`, `get_buffer_size()`, or `get_device_period()` on
    // a WASAPI process loopback client (Windows returns `E_NOTIMPL` or bogus sizes).
    let buffer_duration_hns = if is_process_loopback {
        requested_hns
    } else {
        audio_client
            .get_device_period()
            .map(|(def, _)| def.max(requested_hns))
            .unwrap_or(requested_hns)
    };

    audio_client
        .initialize_client(
            &desired_format,
            Direction::Capture,
            StreamMode::EventsShared {
                autoconvert: true,
                buffer_duration_hns,
            },
            None,
        )
        .map_err(|err| format!("failed to initialize WASAPI capture client ({label}): {err}"))?;

    let h_event = audio_client
        .set_get_eventhandle()
        .map_err(|err| format!("failed to attach WASAPI capture event handle ({label}): {err}"))?;
    let capture_client = audio_client
        .get_audiocaptureclient()
        .map_err(|err| format!("failed to obtain IAudioCaptureClient ({label}): {err}"))?;

    audio_client
        .start_stream()
        .map_err(|err| format!("failed to start WASAPI capture stream ({label}): {err}"))?;

    let _ = init_tx.send(Ok(()));

    let mut sample_queue: VecDeque<u8> = VecDeque::with_capacity(chunk_bytes * 4);
    let mut loop_err: Option<String> = None;

    'capture: loop {
        if cancel.is_cancelled() || tx.is_closed() {
            break;
        }

        // Drain all queued WASAPI packets without blocking (process loopback emits 0 packets during silence).
        loop {
            if cancel.is_cancelled() || tx.is_closed() {
                break 'capture;
            }
            let next_frames = match capture_client.get_next_packet_size() {
                Ok(Some(frames)) => frames,
                Ok(None) => 0,
                Err(err) => {
                    loop_err = Some(format!("GetNextPacketSize failed: {err}"));
                    break 'capture;
                }
            };
            if next_frames == 0 {
                break;
            }
            if let Err(err) = capture_client.read_from_device_to_deque(&mut sample_queue) {
                loop_err = Some(format!("read_from_device_to_deque failed: {err}"));
                break 'capture;
            }

            while sample_queue.len() >= chunk_bytes {
                let chunk = take_chunk_from_deque(&mut sample_queue, chunk_bytes);
                match tx.try_send(chunk) {
                    Ok(()) => {}
                    Err(mpsc::error::TrySendError::Full(_)) => {
                        debug!(track = label, "capture channel full; dropping PCM chunk");
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => break 'capture,
                }
            }
        }

        // Wait with a short timeout (~50ms) so cancellation exits cleanly even during total silence.
        match h_event.wait_for_event(CAPTURE_EVENT_TIMEOUT_MS) {
            Ok(()) | Err(WasapiError::EventTimeout) => {}
            Err(err) => {
                loop_err = Some(format!("capture event wait failed: {err}"));
                break 'capture;
            }
        }
    }

    let _ = audio_client.stop_stream();
    match loop_err {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

// ---------------------------------------------------------------------------
// 2. Preemptible Low-Latency WASAPI Playback (`<25ms` Barge-In Flush)
// ---------------------------------------------------------------------------

struct RenderQueue {
    buf: VecDeque<u8>,
    eof: bool,
    cancelled: bool,
}

fn mark_render_cancelled(shared: &(Mutex<RenderQueue>, Condvar)) {
    if let Ok(mut q) = shared.0.lock() {
        q.cancelled = true;
    }
    shared.1.notify_all();
}

fn is_render_cancelled(shared: &(Mutex<RenderQueue>, Condvar), cancel: &CancellationToken) -> bool {
    if cancel.is_cancelled() {
        return true;
    }
    shared.0.lock().map(|q| q.cancelled).unwrap_or(true)
}

fn stop_and_reset_render(audio_client: &AudioClient) {
    let _ = audio_client.stop_stream();
    let _ = audio_client.reset_stream();
}

struct RenderCancelOnDrop(Arc<(Mutex<RenderQueue>, Condvar)>);

impl Drop for RenderCancelOnDrop {
    fn drop(&mut self) {
        mark_render_cancelled(&self.0);
    }
}

fn unwrap_render_done(res: Result<Result<(), String>, oneshot::error::RecvError>) -> Result<(), String> {
    res.unwrap_or_else(|_| Err("WASAPI render thread exited unexpectedly".to_string()))
}

pub async fn play_pcm_stream(
    sample_rate: u32,
    channels: u16,
    mut rx: mpsc::Receiver<Bytes>,
    cancel: CancellationToken,
) -> Result<(), String> {
    if sample_rate == 0 || channels == 0 {
        return Err(format!(
            "invalid playback PCM format: sample_rate={sample_rate}, channels={channels}"
        ));
    }
    if cancel.is_cancelled() {
        return Ok(());
    }

    let max_queued_bytes = ((sample_rate as usize) * (channels as usize) * 2 / 10).max(16 * 1024);
    let shared = Arc::new((
        Mutex::new(RenderQueue {
            buf: VecDeque::with_capacity(max_queued_bytes),
            eof: false,
            cancelled: false,
        }),
        Condvar::new(),
    ));
    let space_notify = Arc::new(Notify::new());
    let (done_tx, mut done_rx) = oneshot::channel::<Result<(), String>>();
    let _cancel_on_drop = RenderCancelOnDrop(shared.clone());

    let thread_shared = shared.clone();
    let thread_space = space_notify.clone();
    let thread_cancel = cancel.clone();

    std::thread::Builder::new()
        .name("sidear-wasapi-render".to_string())
        .spawn(move || {
            let result = match ComGuard::init_mta() {
                Ok(com) => {
                    let res = run_render_thread(
                        sample_rate,
                        channels,
                        &thread_shared,
                        &thread_space,
                        &thread_cancel,
                    );
                    drop(com);
                    res
                }
                Err(err) => Err(err),
            };
            thread_space.notify_one();
            let _ = done_tx.send(result);
        })
        .map_err(|err| format!("failed to spawn WASAPI render thread: {err}"))?;

    // Pump incoming PCM chunks into the render thread queue while staying responsive to cancel.
    loop {
        let queue_full = shared
            .0
            .lock()
            .map(|q| q.buf.len() >= max_queued_bytes)
            .unwrap_or(false);

        if queue_full {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    mark_render_cancelled(&shared);
                    break;
                }
                res = &mut done_rx => return unwrap_render_done(res),
                _ = space_notify.notified() => continue,
            }
        }

        tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                mark_render_cancelled(&shared);
                break;
            }
            res = &mut done_rx => return unwrap_render_done(res),
            chunk = rx.recv() => match chunk {
                Some(bytes) => {
                    if !bytes.is_empty() {
                        if let Ok(mut q) = shared.0.lock() {
                            q.buf.extend(&bytes);
                        }
                        shared.1.notify_one();
                    }
                }
                None => {
                    if let Ok(mut q) = shared.0.lock() {
                        q.eof = true;
                    }
                    shared.1.notify_one();
                    break;
                }
            }
        }
    }

    // Await OS render thread completion, waking it immediately if cancel fires during EOF drain.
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
    shared: &(Mutex<RenderQueue>, Condvar),
    space_notify: &Notify,
    cancel: &CancellationToken,
) -> Result<(), String> {
    let device = open_device(Direction::Render, None)?;
    let mut audio_client = device
        .get_iaudioclient()
        .map_err(|err| format!("failed to activate render IAudioClient: {err}"))?;

    let desired_format = pcm16_wave_format(sample_rate, channels);
    let block_align = desired_format.get_blockalign() as usize;

    let buffer_duration_hns = audio_client
        .get_device_period()
        .map(|(def, _)| def.max(PLAYBACK_BUFFER_HNS))
        .unwrap_or(PLAYBACK_BUFFER_HNS);

    audio_client
        .initialize_client(
            &desired_format,
            Direction::Render,
            StreamMode::EventsShared {
                autoconvert: true,
                buffer_duration_hns,
            },
            None,
        )
        .map_err(|err| format!("failed to initialize WASAPI render client: {err}"))?;

    let buffer_frames = audio_client
        .get_buffer_size()
        .map_err(|err| format!("failed to query WASAPI render buffer size: {err}"))?
        as usize;
    let h_event = audio_client
        .set_get_eventhandle()
        .map_err(|err| format!("failed to attach WASAPI render event handle: {err}"))?;
    let render_client = audio_client
        .get_audiorenderclient()
        .map_err(|err| format!("failed to obtain IAudioRenderClient: {err}"))?;

    // Wait until at least one complete frame arrives (or EOF/cancel) before starting playback.
    {
        let mut q = shared
            .0
            .lock()
            .map_err(|_| "render queue mutex poisoned".to_string())?;
        loop {
            if cancel.is_cancelled() || q.cancelled {
                return Ok(());
            }
            if q.buf.len() >= block_align {
                break;
            }
            if q.eof {
                return Ok(());
            }
            let (guard, _) = shared
                .1
                .wait_timeout(q, Duration::from_millis(PLAYBACK_EVENT_TIMEOUT_MS as u64))
                .map_err(|_| "render queue mutex poisoned".to_string())?;
            q = guard;
        }
    }

    let mut scratch: Vec<u8> = Vec::with_capacity(buffer_frames * block_align);

    // Pre-fill initial buffer before `start_stream()` so playback starts cleanly without clicks.
    let initial_avail = audio_client
        .get_available_space_in_frames()
        .map_err(|err| format!("failed to query initial render space: {err}"))?
        as usize;
    if initial_avail > 0 {
        let mut q = shared
            .0
            .lock()
            .map_err(|_| "render queue mutex poisoned".to_string())?;
        if cancel.is_cancelled() || q.cancelled {
            return Ok(());
        }
        let queued_frames = q.buf.len() / block_align;
        let frames = initial_avail.min(queued_frames);
        if frames > 0 {
            copy_from_deque_into(&mut scratch, &mut q.buf, frames * block_align);
            drop(q);
            space_notify.notify_one();
            render_client
                .write_to_device(&scratch, None)
                .map_err(|err| format!("initial WASAPI render write failed: {err}"))?;
        }
    }

    if is_render_cancelled(shared, cancel) {
        return Ok(());
    }
    audio_client
        .start_stream()
        .map_err(|err| format!("failed to start WASAPI render stream: {err}"))?;

    loop {
        if is_render_cancelled(shared, cancel) {
            stop_and_reset_render(&audio_client);
            return Ok(());
        }

        match h_event.wait_for_event(PLAYBACK_EVENT_TIMEOUT_MS) {
            Ok(()) | Err(WasapiError::EventTimeout) => {}
            Err(err) => {
                stop_and_reset_render(&audio_client);
                return Err(format!("WASAPI render event wait failed: {err}"));
            }
        }

        if is_render_cancelled(shared, cancel) {
            stop_and_reset_render(&audio_client);
            return Ok(());
        }

        let avail_frames = match audio_client.get_available_space_in_frames() {
            Ok(frames) => frames as usize,
            Err(err) => {
                stop_and_reset_render(&audio_client);
                return Err(format!("failed to query WASAPI render buffer space: {err}"));
            }
        };

        let mut q = shared
            .0
            .lock()
            .map_err(|_| "render queue mutex poisoned".to_string())?;
        if cancel.is_cancelled() || q.cancelled {
            drop(q);
            stop_and_reset_render(&audio_client);
            return Ok(());
        }

        let queued_frames = q.buf.len() / block_align;
        if avail_frames > 0 && queued_frames > 0 {
            let frames = avail_frames.min(queued_frames);
            copy_from_deque_into(&mut scratch, &mut q.buf, frames * block_align);
            drop(q);
            space_notify.notify_one();
            if let Err(err) = render_client.write_to_device(&scratch, None) {
                stop_and_reset_render(&audio_client);
                return Err(format!("WASAPI render write failed: {err}"));
            }
        } else if queued_frames == 0 && q.eof {
            drop(q);
            break;
        }
    }

    // Normal EOF: allow submitted hardware frames (~25ms) to finish playing out while still
    // honoring immediate barge-in cancellation.
    let buffer_ms = ((buffer_frames as u64) * 1000) / (sample_rate as u64).max(1);
    let drain_deadline = Instant::now() + Duration::from_millis(buffer_ms.saturating_add(60).max(80));
    while Instant::now() < drain_deadline {
        if is_render_cancelled(shared, cancel) {
            stop_and_reset_render(&audio_client);
            return Ok(());
        }
        match audio_client.get_current_padding() {
            Ok(0) | Err(_) => break,
            Ok(_) => {
                let _ = h_event.wait_for_event(PLAYBACK_EVENT_TIMEOUT_MS);
            }
        }
    }

    if is_render_cancelled(shared, cancel) {
        stop_and_reset_render(&audio_client);
    } else {
        let _ = audio_client.stop_stream();
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// 3. Global Push-to-Talk (`WH_KEYBOARD_LL` + 60s Max-Hold Safety Timeout)
// ---------------------------------------------------------------------------

/// Parse a user-facing key name case-insensitively into a Win32 virtual-key code (`VK_*`).
fn parse_ptt_vk(ptt_key: &str) -> Result<u32, String> {
    let normalized: String = ptt_key
        .trim()
        .chars()
        .filter(|c| !matches!(c, ' ' | '-' | '_'))
        .map(|c| c.to_ascii_lowercase())
        .collect();

    if let Some(rest) = normalized.strip_prefix('f') {
        if let Ok(n) = rest.parse::<u32>() {
            if (1..=24).contains(&n) {
                return Ok((VK_F1.0 as u32) + (n - 1));
            }
        }
    }

    match normalized.as_str() {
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
        _ => Err(format!(
            "unsupported Windows PTT key {ptt_key:?} (supported: RightAlt/RAlt, LeftAlt/LAlt, RightCtrl/RCtrl, LeftCtrl/LCtrl, RightShift, LeftShift, F1..F24, ScrollLock, Pause, CapsLock, Insert, Delete, Home, End, PageUp, PageDown, Space, Menu, Backtick)"
        )),
    }
}

/// Lock-free, `<1ms` low-level keyboard hook procedure.
unsafe extern "system" fn keyboard_hook_proc(
    code: i32,
    wparam: WPARAM,
    lparam: LPARAM,
) -> LRESULT {
    if code == HC_ACTION as i32 && lparam.0 != 0 {
        let msg = wparam.0 as u32;
        let is_down = msg == WM_KEYDOWN || msg == WM_SYSKEYDOWN;
        let is_up = msg == WM_KEYUP || msg == WM_SYSKEYUP;
        if is_down || is_up {
            let kb = unsafe { &*(lparam.0 as *const KBDLLHOOKSTRUCT) };
            if kb.vkCode == PTT_TARGET_VK.load(Ordering::Relaxed) {
                if is_down {
                    // Deduplicate OS key auto-repeat via AtomicBool swap.
                    if !PTT_HELD.swap(true, Ordering::AcqRel) {
                        let ptr = PTT_SENDER.load(Ordering::Acquire);
                        if !ptr.is_null() {
                            let _ = unsafe { (*ptr).try_send(PttEvent::Pressed) };
                        }
                    }
                } else if PTT_HELD.swap(false, Ordering::AcqRel) {
                    let ptr = PTT_SENDER.load(Ordering::Acquire);
                    if !ptr.is_null() {
                        let _ = unsafe { (*ptr).try_send(PttEvent::Released) };
                    }
                }
            }
        }
    }
    unsafe { CallNextHookEx(None, code, wparam, lparam) }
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
    let (raw_tx, mut raw_rx) = mpsc::channel::<PttEvent>(32);
    let (init_tx, init_rx) = std::sync::mpsc::sync_channel::<Result<u32, String>>(1);
    let (hook_done_tx, hook_done_rx) = oneshot::channel::<()>();

    let spawn_res = std::thread::Builder::new()
        .name("sidear-win32-ptt".to_string())
        .spawn(move || {
            let sender_ptr = Box::into_raw(Box::new(raw_tx));
            PTT_TARGET_VK.store(target_vk, Ordering::Release);
            PTT_HELD.store(false, Ordering::Release);
            PTT_SENDER.store(sender_ptr, Ordering::Release);

            // Force creation of this thread's Win32 message queue before exposing its thread ID
            // so `PostThreadMessageW(tid, WM_QUIT, ...)` can never race with queue setup.
            let mut msg = MSG::default();
            unsafe {
                let _ = PeekMessageW(&mut msg, None, 0, 0, PM_NOREMOVE);
            }

            let hook = match unsafe {
                SetWindowsHookExW(WH_KEYBOARD_LL, Some(keyboard_hook_proc), None, 0)
            } {
                Ok(h) => h,
                Err(err) => {
                    PTT_SENDER.store(ptr::null_mut(), Ordering::SeqCst);
                    PTT_TARGET_VK.store(0, Ordering::Release);
                    PTT_HELD.store(false, Ordering::Release);
                    drop(unsafe { Box::from_raw(sender_ptr) });
                    PTT_ACTIVE.store(false, Ordering::Release);
                    let _ = init_tx.send(Err(format!(
                        "SetWindowsHookExW(WH_KEYBOARD_LL) failed: {err}"
                    )));
                    let _ = hook_done_tx.send(());
                    return;
                }
            };

            let tid = unsafe { GetCurrentThreadId() };
            let _ = init_tx.send(Ok(tid));

            loop {
                let ret = unsafe { GetMessageW(&mut msg, None, 0, 0) };
                if ret.0 <= 0 {
                    break;
                }
                unsafe {
                    let _ = TranslateMessage(&msg);
                    DispatchMessageW(&msg);
                }
            }

            // Unhook BEFORE reclaiming `sender_ptr` so the callback can never dereference freed memory.
            let _ = unsafe { UnhookWindowsHookEx(hook) };
            PTT_SENDER.store(ptr::null_mut(), Ordering::SeqCst);
            PTT_TARGET_VK.store(0, Ordering::Release);
            PTT_HELD.store(false, Ordering::Release);
            drop(unsafe { Box::from_raw(sender_ptr) });
            PTT_ACTIVE.store(false, Ordering::Release);
            let _ = hook_done_tx.send(());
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
        let mut held = false;
        let max_hold_timer = tokio::time::sleep(PTT_MAX_HOLD);
        tokio::pin!(max_hold_timer);

        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                _ = &mut max_hold_timer, if held => {
                    held = false;
                    PTT_HELD.store(false, Ordering::Release);
                    warn!(
                        ptt_key = %key_label,
                        timeout_sec = PTT_MAX_HOLD.as_secs(),
                        "PTT held past safety timeout (missed key-up under UAC/UIPI?); auto-releasing"
                    );
                    if tx.send(PttEvent::Released).await.is_err() {
                        break;
                    }
                }
                ev = raw_rx.recv() => match ev {
                    Some(PttEvent::Pressed) => {
                        if !held {
                            held = true;
                            max_hold_timer.as_mut().reset(tokio::time::Instant::now() + PTT_MAX_HOLD);
                            if tx.send(PttEvent::Pressed).await.is_err() {
                                break;
                            }
                        }
                    }
                    Some(PttEvent::Released) => {
                        if held {
                            held = false;
                            if tx.send(PttEvent::Released).await.is_err() {
                                break;
                            }
                        }
                    }
                    None => break,
                }
            }
        }

        let _ = unsafe { PostThreadMessageW(hook_tid, WM_QUIT, WPARAM(0), LPARAM(0)) };
        let _ = hook_done_rx.await;
    }))
}

// ---------------------------------------------------------------------------
// 4. Crash-Safe `ISimpleAudioVolume` Ducking & Restoration
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct DuckEntry {
    pid: u32,
    original_volume: f32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct DuckSnapshot {
    entries: Vec<DuckEntry>,
}

/// RAII guard restoring all ducked Windows audio sessions on drop and removing the restore file.
pub struct DuckGuard {
    restore_path: PathBuf,
    entries: Vec<DuckEntry>,
}

impl Drop for DuckGuard {
    fn drop(&mut self) {
        if !self.entries.is_empty() {
            match ComGuard::init_mta() {
                Ok(com) => {
                    match restore_session_volumes(&self.entries) {
                        Ok(restored) => {
                            debug!(restored, "restored ducked Windows audio session volumes");
                        }
                        Err(err) => {
                            warn!(error = %err, "failed to restore Windows audio session volumes");
                        }
                    }
                    drop(com);
                }
                Err(err) => {
                    warn!(error = %err, "COM init failed during DuckGuard restore");
                }
            }
        }
        if self.restore_path.exists() {
            if let Err(err) = std::fs::remove_file(&self.restore_path) {
                warn!(path = %self.restore_path.display(), error = %err, "failed to remove duck restore file");
            }
        }
    }
}

fn duck_restore_path() -> PathBuf {
    if let Some(local) = std::env::var_os("LOCALAPPDATA").filter(|v| !v.is_empty()) {
        return PathBuf::from(local).join("sidear-io").join("duck_restore.json");
    }
    if let Some(tmp) = std::env::var_os("TEMP").filter(|v| !v.is_empty()) {
        return PathBuf::from(tmp).join("sidear-io-duck.json");
    }
    std::env::temp_dir().join("sidear-io-duck.json")
}

fn write_duck_snapshot(path: &Path, snapshot: &DuckSnapshot) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|err| format!("failed to create duck snapshot dir {}: {err}", parent.display()))?;
    }
    let payload = serde_json::to_string_pretty(snapshot)
        .map_err(|err| format!("failed to serialize duck snapshot: {err}"))?;
    std::fs::write(path, payload)
        .map_err(|err| format!("failed to write duck snapshot {}: {err}", path.display()))
}

fn enumerate_default_render_sessions() -> Result<IAudioSessionEnumerator, String> {
    let enumerator: IMMDeviceEnumerator =
        unsafe { CoCreateInstance(&MMDeviceEnumerator, None, CLSCTX_ALL) }
            .map_err(|err| format!("CoCreateInstance(MMDeviceEnumerator) failed: {err}"))?;
    let device = unsafe { enumerator.GetDefaultAudioEndpoint(eRender, eConsole) }
        .map_err(|err| format!("GetDefaultAudioEndpoint(eRender, eConsole) failed: {err}"))?;
    let manager: IAudioSessionManager2 = unsafe { device.Activate(CLSCTX_ALL, None) }
        .map_err(|err| format!("Activate(IAudioSessionManager2) failed: {err}"))?;
    unsafe { manager.GetSessionEnumerator() }
        .map_err(|err| format!("GetSessionEnumerator failed: {err}"))
}

fn restore_session_volumes(entries: &[DuckEntry]) -> Result<usize, String> {
    if entries.is_empty() {
        return Ok(0);
    }
    let targets: HashMap<u32, f32> = entries
        .iter()
        .map(|e| (e.pid, e.original_volume.clamp(0.0, 1.0)))
        .collect();

    let session_enum = enumerate_default_render_sessions()?;
    let count = unsafe { session_enum.GetCount() }
        .map_err(|err| format!("IAudioSessionEnumerator::GetCount failed: {err}"))?;

    let mut restored = 0usize;
    for idx in 0..count {
        let Ok(session) = (unsafe { session_enum.GetSession(idx) }) else {
            continue;
        };
        if matches!(unsafe { session.GetState() }, Ok(s) if s == AudioSessionStateExpired) {
            continue;
        }
        let Ok(ctrl2) = session.cast::<IAudioSessionControl2>() else {
            continue;
        };
        let Ok(pid) = (unsafe { ctrl2.GetProcessId() }) else {
            continue;
        };
        let Some(&orig_vol) = targets.get(&pid) else {
            continue;
        };
        let Ok(simple_vol) = session.cast::<ISimpleAudioVolume>() else {
            continue;
        };
        if unsafe { simple_vol.SetMasterVolume(orig_vol, ptr::null()) }.is_ok() {
            restored += 1;
        }
    }
    Ok(restored)
}

fn recover_stale_duck_file(path: &Path) {
    if !path.exists() {
        return;
    }
    match std::fs::read_to_string(path)
        .ok()
        .and_then(|raw| serde_json::from_str::<DuckSnapshot>(&raw).ok())
    {
        Some(snapshot) if !snapshot.entries.is_empty() => {
            match restore_session_volumes(&snapshot.entries) {
                Ok(restored) => info!(
                    path = %path.display(),
                    restored,
                    "recovered stale Windows ducking snapshot from prior crash"
                ),
                Err(err) => warn!(
                    path = %path.display(),
                    error = %err,
                    "failed to restore stale Windows ducking snapshot"
                ),
            }
        }
        Some(_) => {}
        None => warn!(
            path = %path.display(),
            "stale Windows ducking snapshot unreadable; removing"
        ),
    }
    let _ = std::fs::remove_file(path);
}

pub fn start_duck(level: f32, include_pid: Option<u32>) -> Result<DuckGuard, String> {
    let target_level = level.clamp(0.0, 1.0);
    let restore_path = duck_restore_path();
    let com = ComGuard::init_mta()?;

    let entries = start_duck_inner(&restore_path, target_level, include_pid);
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
    // 1. Recover any leftover volumes from a previous abnormal termination.
    recover_stale_duck_file(restore_path);

    // 2. Enumerate active non-self render sessions.
    let session_enum = enumerate_default_render_sessions()?;
    let count = unsafe { session_enum.GetCount() }
        .map_err(|err| format!("IAudioSessionEnumerator::GetCount failed: {err}"))?;

    let self_pid = std::process::id();
    let mut seen_pids: HashSet<u32> = HashSet::new();
    let mut entries: Vec<DuckEntry> = Vec::new();
    let mut targets: Vec<(u32, f32, ISimpleAudioVolume)> = Vec::new();

    for idx in 0..count {
        let Ok(session) = (unsafe { session_enum.GetSession(idx) }) else {
            continue;
        };
        if !matches!(unsafe { session.GetState() }, Ok(s) if s == AudioSessionStateActive) {
            continue;
        }
        let Ok(ctrl2) = session.cast::<IAudioSessionControl2>() else {
            continue;
        };
        let Ok(pid) = (unsafe { ctrl2.GetProcessId() }) else {
            continue;
        };
        if pid == 0 || pid == self_pid {
            continue;
        }
        if let Some(only_pid) = include_pid {
            if pid != only_pid {
                continue;
            }
        }
        let Ok(simple_vol) = session.cast::<ISimpleAudioVolume>() else {
            continue;
        };
        let Ok(orig_vol) = (unsafe { simple_vol.GetMasterVolume() }) else {
            continue;
        };
        if orig_vol <= target_level {
            continue;
        }
        if seen_pids.insert(pid) {
            entries.push(DuckEntry {
                pid,
                original_volume: orig_vol,
            });
        }
        targets.push((pid, orig_vol, simple_vol));
    }

    if entries.is_empty() {
        return Ok(entries);
    }

    // 3. Persist restore snapshot BEFORE mutating OS mixer volumes for crash safety.
    write_duck_snapshot(
        restore_path,
        &DuckSnapshot {
            entries: entries.clone(),
        },
    )?;

    // 4. Apply ducking level to each collected session.
    for (pid, orig_vol, simple_vol) in targets {
        let new_vol = orig_vol.min(target_level);
        if let Err(err) = unsafe { simple_vol.SetMasterVolume(new_vol, ptr::null()) } {
            warn!(pid, error = %err, "failed to duck Windows audio session volume");
        }
    }

    Ok(entries)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_ptt_vk_accepts_case_insensitive_aliases() {
        assert_eq!(parse_ptt_vk("RightAlt").unwrap(), VK_RMENU.0 as u32);
        assert_eq!(parse_ptt_vk("ralt").unwrap(), VK_RMENU.0 as u32);
        assert_eq!(parse_ptt_vk("right-alt").unwrap(), VK_RMENU.0 as u32);
        assert_eq!(parse_ptt_vk("LeftAlt").unwrap(), VK_LMENU.0 as u32);
        assert_eq!(parse_ptt_vk("lalt").unwrap(), VK_LMENU.0 as u32);
        assert_eq!(parse_ptt_vk("RightCtrl").unwrap(), VK_RCONTROL.0 as u32);
        assert_eq!(parse_ptt_vk("rctrl").unwrap(), VK_RCONTROL.0 as u32);
        assert_eq!(parse_ptt_vk("LeftCtrl").unwrap(), VK_LCONTROL.0 as u32);
        assert_eq!(parse_ptt_vk("F9").unwrap(), (VK_F1.0 as u32) + 8);
        assert_eq!(parse_ptt_vk("f12").unwrap(), (VK_F1.0 as u32) + 11);
        assert_eq!(parse_ptt_vk("ScrollLock").unwrap(), VK_SCROLL.0 as u32);
        assert_eq!(parse_ptt_vk("pause").unwrap(), VK_PAUSE.0 as u32);
        assert_eq!(parse_ptt_vk("Caps_Lock").unwrap(), VK_CAPITAL.0 as u32);
        assert_eq!(parse_ptt_vk("Insert").unwrap(), VK_INSERT.0 as u32);
        assert!(parse_ptt_vk("F0").is_err());
        assert!(parse_ptt_vk("F25").is_err());
        assert!(parse_ptt_vk("not-a-key").is_err());
    }

    #[test]
    fn deque_chunking_handles_wrapped_ring() {
        let mut dq = VecDeque::with_capacity(16);
        for _ in 0..10 {
            dq.push_back(0);
            dq.pop_front();
        }
        let payload: Vec<u8> = (0u8..12).collect();
        dq.extend(&payload);
        assert!(!dq.as_slices().1.is_empty());

        let first = take_chunk_from_deque(&mut dq, 8);
        assert_eq!(&first[..], &payload[..8]);
        let rest = take_chunk_from_deque(&mut dq, 4);
        assert_eq!(&rest[..], &payload[8..]);
        assert!(dq.is_empty());
    }

    #[test]
    fn duck_snapshot_json_roundtrip() {
        let snap = DuckSnapshot {
            entries: vec![
                DuckEntry {
                    pid: 1234,
                    original_volume: 0.85,
                },
                DuckEntry {
                    pid: 5678,
                    original_volume: 1.0,
                },
            ],
        };
        let encoded = serde_json::to_string(&snap).unwrap();
        let decoded: DuckSnapshot = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, snap);
    }

    #[test]
    fn pcm16_wave_format_produces_expected_block_align() {
        let mono = pcm16_wave_format(16_000, 1);
        assert_eq!(mono.get_samplespersec(), 16_000);
        assert_eq!(mono.get_nchannels(), 1);
        assert_eq!(mono.get_bitspersample(), 16);
        assert_eq!(mono.get_blockalign(), 2);

        let stereo = pcm16_wave_format(24_000, 2);
        assert_eq!(stereo.get_samplespersec(), 24_000);
        assert_eq!(stereo.get_nchannels(), 2);
        assert_eq!(stereo.get_bitspersample(), 16);
        assert_eq!(stereo.get_blockalign(), 4);
    }

    #[test]
    fn duck_guard_is_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<DuckGuard>();
    }
}
