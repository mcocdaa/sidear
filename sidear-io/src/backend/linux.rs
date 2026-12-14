//! Native Linux audio capture, preemptible playback, and terminal PTT backend.
//!
//! Dynamically loads `libpulse-simple.so.0` at runtime via `libc::dlopen` / `dlsym`
//! so builds require zero `-dev` C headers or `pkg-config` and work seamlessly across
//! PulseAudio, PipeWire-Pulse, and WSLg (`PULSE_SERVER=unix:/mnt/wslg/PulseServer`).

use std::collections::HashSet;
use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::process::Command;
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use super::{
    notify_capture_status, should_suppress_capture, sleep_thread_cancellable, validate_pcm_format,
    AudioDevice, AudioDeviceKind, CaptureConfig, CaptureKind, CaptureStatus, PttEvent,
    CAPTURE_REOPEN_INITIAL, CAPTURE_REOPEN_MAX, PLAYBACK_TAIL_GUARD,
};

const PA_SAMPLE_S16LE: c_int = 3;
const PA_STREAM_PLAYBACK: c_int = 1;
const PA_STREAM_RECORD: c_int = 2;
const PA_BUFFER_DEFAULT: u32 = u32::MAX;

const PLAYBACK_TLENGTH_MS: u64 = 25;
const PLAYBACK_WRITE_SLICE_MS: u64 = 10;
const PLAYBACK_DRAIN_POLL: Duration = Duration::from_millis(5);
const CAPTURE_STOP_GRACE: Duration = Duration::from_millis(250);
const DEFAULT_MONITOR_DEVICE: &str = "@DEFAULT_MONITOR@";
const WSLG_MONITOR_FALLBACK: &str = "RDPSink.monitor";

#[repr(C)]
struct PaSimple {
    _private: [u8; 0],
}

#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PaSampleSpec {
    format: c_int,
    rate: u32,
    channels: u8,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PaBufferAttr {
    maxlength: u32,
    tlength: u32,
    prebuf: u32,
    minreq: u32,
    fragsize: u32,
}

impl PaBufferAttr {
    const fn default_all() -> Self {
        Self {
            maxlength: PA_BUFFER_DEFAULT,
            tlength: PA_BUFFER_DEFAULT,
            prebuf: PA_BUFFER_DEFAULT,
            minreq: PA_BUFFER_DEFAULT,
            fragsize: PA_BUFFER_DEFAULT,
        }
    }
}

type PaSimpleNewFn = unsafe extern "C" fn(
    *const c_char,
    *const c_char,
    c_int,
    *const c_char,
    *const c_char,
    *const PaSampleSpec,
    *const c_void,
    *const PaBufferAttr,
    *mut c_int,
) -> *mut PaSimple;
type PaSimpleReadFn = unsafe extern "C" fn(*mut PaSimple, *mut c_void, usize, *mut c_int) -> c_int;
type PaSimpleWriteFn =
    unsafe extern "C" fn(*mut PaSimple, *const c_void, usize, *mut c_int) -> c_int;
type PaSimpleGetLatencyFn = unsafe extern "C" fn(*mut PaSimple, *mut c_int) -> u64;
type PaSimpleFlushFn = unsafe extern "C" fn(*mut PaSimple, *mut c_int) -> c_int;
type PaSimpleFreeFn = unsafe extern "C" fn(*mut PaSimple);
type PaStrerrorFn = unsafe extern "C" fn(c_int) -> *const c_char;

struct PulseApi {
    simple_new: PaSimpleNewFn,
    simple_read: PaSimpleReadFn,
    simple_write: PaSimpleWriteFn,
    simple_get_latency: PaSimpleGetLatencyFn,
    simple_flush: PaSimpleFlushFn,
    simple_free: PaSimpleFreeFn,
    strerror: PaStrerrorFn,
}

static PULSE_API: OnceLock<Result<PulseApi, String>> = OnceLock::new();

unsafe fn dlerror_string() -> String {
    let err = libc::dlerror();
    if err.is_null() {
        "unknown dynamic linker error".to_string()
    } else {
        CStr::from_ptr(err).to_string_lossy().into_owned()
    }
}

unsafe fn dlopen_any(names: &[&CStr]) -> *mut c_void {
    for name in names {
        let h = libc::dlopen(name.as_ptr(), libc::RTLD_NOW | libc::RTLD_LOCAL);
        if !h.is_null() {
            return h;
        }
    }
    ptr::null_mut()
}

unsafe fn load_symbol<T: Copy>(handle: *mut c_void, name: &CStr) -> Result<T, String> {
    assert_eq!(
        std::mem::size_of::<T>(),
        std::mem::size_of::<*mut c_void>(),
        "dlsym target type must match pointer size"
    );
    let _ = libc::dlerror();
    let ptr = libc::dlsym(handle, name.as_ptr());
    if ptr.is_null() {
        return Err(format!(
            "missing PulseAudio symbol {:?}: {}",
            name.to_string_lossy(),
            dlerror_string()
        ));
    }
    Ok(std::mem::transmute_copy::<*mut c_void, T>(&ptr))
}

impl PulseApi {
    fn load() -> Result<&'static Self, String> {
        PULSE_API
            .get_or_init(|| unsafe {
                // Process-lifetime handles are intentionally never dlclosed so `'static` pointers stay valid.
                let handle = dlopen_any(&[c"libpulse-simple.so.0", c"libpulse-simple.so"]);
                if handle.is_null() {
                    return Err(format!(
                        "failed to load libpulse-simple.so.0 ({}); install libpulse0 or pipewire-pulse",
                        dlerror_string()
                    ));
                }
                let strerror = match load_symbol(handle, c"pa_strerror") {
                    Ok(sym) => sym,
                    Err(_) => {
                        let libpulse = dlopen_any(&[c"libpulse.so.0"]);
                        if libpulse.is_null() {
                            return Err(format!("failed to load libpulse.so.0 ({})", dlerror_string()));
                        }
                        load_symbol(libpulse, c"pa_strerror")?
                    }
                };
                Ok(Self {
                    simple_new: load_symbol(handle, c"pa_simple_new")?,
                    simple_read: load_symbol(handle, c"pa_simple_read")?,
                    simple_write: load_symbol(handle, c"pa_simple_write")?,
                    simple_get_latency: load_symbol(handle, c"pa_simple_get_latency")?,
                    simple_flush: load_symbol(handle, c"pa_simple_flush")?,
                    simple_free: load_symbol(handle, c"pa_simple_free")?,
                    strerror,
                })
            })
            .as_ref()
            .map_err(Clone::clone)
    }

    fn error_message(&self, code: c_int) -> String {
        unsafe {
            let ptr = (self.strerror)(code);
            if ptr.is_null() {
                format!("PulseAudio error code {code}")
            } else {
                CStr::from_ptr(ptr).to_string_lossy().into_owned()
            }
        }
    }
}

struct PulseStream {
    api: &'static PulseApi,
    raw: *mut PaSimple,
}

// SAFETY: `pa_simple` owns an internal `pa_threaded_mainloop` and is exclusively owned (`&mut self`).
unsafe impl Send for PulseStream {}

impl Drop for PulseStream {
    fn drop(&mut self) {
        unsafe { (self.api.simple_free)(self.raw) };
    }
}

impl PulseStream {
    fn open(
        dir: c_int,
        device: Option<&str>,
        stream_name: &CStr,
        spec: &PaSampleSpec,
        attr: &PaBufferAttr,
    ) -> Result<Self, String> {
        let api = PulseApi::load()?;
        let dev_cstr = device
            .map(|n| CString::new(n).map_err(|_| format!("audio device name contains NUL: {n:?}")))
            .transpose()?;
        let dev_ptr = dev_cstr.as_ref().map_or(ptr::null(), |s| s.as_ptr());
        let mut err: c_int = 0;
        let raw = unsafe {
            (api.simple_new)(
                ptr::null(),
                c"sidear-io".as_ptr(),
                dir,
                dev_ptr,
                stream_name.as_ptr(),
                spec,
                ptr::null(),
                attr,
                &mut err,
            )
        };
        if raw.is_null() {
            return Err(api.error_message(err));
        }
        Ok(Self { api, raw })
    }

    fn check(&self, rc: c_int, err: c_int) -> Result<(), String> {
        if rc < 0 {
            Err(self.api.error_message(err))
        } else {
            Ok(())
        }
    }

    fn read_exact(&mut self, buf: &mut [u8]) -> Result<(), String> {
        if buf.is_empty() {
            return Ok(());
        }
        let mut err: c_int = 0;
        let rc = unsafe {
            (self.api.simple_read)(self.raw, buf.as_mut_ptr().cast(), buf.len(), &mut err)
        };
        self.check(rc, err)
    }

    fn write_all(&mut self, buf: &[u8]) -> Result<(), String> {
        if buf.is_empty() {
            return Ok(());
        }
        let mut err: c_int = 0;
        let rc =
            unsafe { (self.api.simple_write)(self.raw, buf.as_ptr().cast(), buf.len(), &mut err) };
        self.check(rc, err)
    }

    fn flush(&mut self) -> Result<(), String> {
        let mut err: c_int = 0;
        let rc = unsafe { (self.api.simple_flush)(self.raw, &mut err) };
        self.check(rc, err)
    }

    fn latency_usec(&mut self) -> Option<u64> {
        let mut err: c_int = 0;
        let usec = unsafe { (self.api.simple_get_latency)(self.raw, &mut err) };
        (usec != u64::MAX).then_some(usec)
    }

    /// Wait out buffered playback latency in 5ms cancel-polled steps instead of uncancellable
    /// `pa_simple_drain`, guaranteeing `<25ms` barge-in even during EOF tail drain.
    fn drain_cancellable(&mut self, cancel: &CancellationToken) {
        let wait_ms = self
            .latency_usec()
            .map(|u| (u / 1000).clamp(PLAYBACK_TLENGTH_MS, 300))
            .unwrap_or(60);
        let deadline = Instant::now() + Duration::from_millis(wait_ms);
        while Instant::now() < deadline {
            if cancel.is_cancelled() {
                let _ = self.flush();
                return;
            }
            if self.latency_usec() == Some(0) {
                return;
            }
            std::thread::sleep(PLAYBACK_DRAIN_POLL);
        }
        if cancel.is_cancelled() {
            let _ = self.flush();
        }
    }
}

fn playback_tlength_bytes(sample_rate: u32, channels: u16) -> u32 {
    let frames = ((sample_rate as u64) * PLAYBACK_TLENGTH_MS / 1000).max(1);
    u32::try_from(frames.saturating_mul((channels.max(1) as u64) * 2))
        .unwrap_or(PA_BUFFER_DEFAULT - 1)
}

fn playback_write_slice_bytes(sample_rate: u32, channels: u16) -> usize {
    let frames = ((sample_rate as u64) * PLAYBACK_WRITE_SLICE_MS / 1000).max(1) as usize;
    frames.saturating_mul((channels.max(1) as usize) * 2)
}

/// No-op RAII ducking guard on Linux (per-app volume ducking is native to Windows).
pub struct DuckGuard;
impl Drop for DuckGuard {
    fn drop(&mut self) {}
}

pub fn recover_stale_duck() {}

/// Pure parser for `pactl list short sources` output combined with optional default source/sink names.
///
/// Classifies `.monitor` sources as `AudioDeviceKind::Loopback` and all other sources as
/// `AudioDeviceKind::Mic`, marking defaults from `default_sink` (`<sink>.monitor`) and `default_source`.
pub fn parse_pactl_sources(
    stdout: &str,
    default_source: Option<&str>,
    default_sink: Option<&str>,
) -> Vec<AudioDevice> {
    let default_source = default_source.map(str::trim).filter(|s| !s.is_empty());
    let default_monitor = default_sink
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|sink| format!("{sink}.monitor"));

    let mut seen = HashSet::new();
    let mut devices = Vec::new();
    for line in stdout.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let name = trimmed
            .split('\t')
            .nth(1)
            .or_else(|| trimmed.split_whitespace().nth(1))
            .map(str::trim)
            .unwrap_or("");
        if name.is_empty() || !seen.insert(name.to_string()) {
            continue;
        }
        let is_monitor = name.ends_with(".monitor");
        let kind = if is_monitor {
            AudioDeviceKind::Loopback
        } else {
            AudioDeviceKind::Mic
        };
        let is_default = if is_monitor {
            match default_monitor.as_deref() {
                Some(mon) => name == mon,
                None => default_source == Some(name),
            }
        } else {
            default_source == Some(name)
        };
        devices.push(AudioDevice {
            id: name.to_string(),
            name: name.to_string(),
            kind,
            is_default,
        });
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
    devices
}

fn synthetic_default_devices() -> Vec<AudioDevice> {
    vec![
        AudioDevice {
            id: DEFAULT_MONITOR_DEVICE.to_string(),
            name: "Default System Monitor".to_string(),
            kind: AudioDeviceKind::Loopback,
            is_default: true,
        },
        AudioDevice {
            id: "default".to_string(),
            name: "Default Microphone".to_string(),
            kind: AudioDeviceKind::Mic,
            is_default: true,
        },
    ]
}

fn run_pactl(args: &[&str]) -> Option<String> {
    let output = Command::new("pactl").args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// Enumerate PulseAudio / PipeWire-Pulse loopback monitors and microphones via `pactl`.
/// Falls back gracefully to synthetic default entries if `pactl` is missing or fails.
pub async fn list_devices() -> Result<Vec<AudioDevice>, String> {
    tokio::task::spawn_blocking(|| {
        let Some(stdout) = run_pactl(&["list", "short", "sources"]) else {
            debug!("pactl unavailable or failed; returning synthetic Linux default audio devices");
            return synthetic_default_devices();
        };
        let default_source = run_pactl(&["get-default-source"]);
        let default_sink = run_pactl(&["get-default-sink"]);
        let devices =
            parse_pactl_sources(&stdout, default_source.as_deref(), default_sink.as_deref());
        if devices.is_empty() {
            synthetic_default_devices()
        } else {
            devices
        }
    })
    .await
    .map_err(|err| format!("Linux audio device enumeration task panicked: {err}"))
}

fn open_capture_stream(
    kind: &CaptureKind,
    spec: &PaSampleSpec,
    attr: &PaBufferAttr,
) -> Result<(PulseStream, String, &'static str), String> {
    match kind {
        CaptureKind::Loopback {
            include_pid,
            device,
            ..
        } => {
            if let Some(pid) = include_pid {
                warn!(
                    include_pid = pid,
                    "--include-pid is Windows-only; capturing PulseAudio monitor"
                );
            }
            let candidates: Vec<&str> =
                match device.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                    Some(dev) => vec![dev],
                    None => vec![DEFAULT_MONITOR_DEVICE, WSLG_MONITOR_FALLBACK],
                };
            let mut errs = Vec::new();
            for dev in candidates {
                match PulseStream::open(PA_STREAM_RECORD, Some(dev), c"system-loopback", spec, attr)
                {
                    Ok(s) => return Ok((s, dev.to_string(), "sidear-io-cap-sys")),
                    Err(e) => errs.push(format!("{dev}: {e}")),
                }
            }
            Err(format!(
                "failed to open Linux loopback monitor ({}); check `PULSE_SERVER` or pass `--sys-device`",
                errs.join("; ")
            ))
        }
        CaptureKind::Mic { device, .. } => {
            let explicit = device
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("default"));
            let s = PulseStream::open(PA_STREAM_RECORD, explicit, c"microphone", spec, attr)
                .map_err(|err| {
                    format!(
                        "failed to open Linux mic {}: {err} (check `pactl list short sources`)",
                        explicit.unwrap_or("default")
                    )
                })?;
            Ok((
                s,
                explicit.unwrap_or("default").to_string(),
                "sidear-io-cap-mic",
            ))
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn run_capture_reopen_loop<S, OpenFn, ReadFn>(
    initial_stream: S,
    mut opened_label: String,
    track: &'static str,
    chunk_bytes: usize,
    mute_gate: Option<Arc<AtomicBool>>,
    tx: &mpsc::Sender<Bytes>,
    status_tx: Option<&mpsc::Sender<CaptureStatus>>,
    cancel: &CancellationToken,
    initial_backoff: Duration,
    max_backoff: Duration,
    mut open_fn: OpenFn,
    mut read_fn: ReadFn,
) where
    OpenFn: FnMut() -> Result<(S, String), String>,
    ReadFn: FnMut(&mut S, &mut [u8]) -> Result<(), String>,
{
    let mut buf = vec![0u8; chunk_bytes];
    let mut tail_until = None;
    let mut stream = Some(initial_stream);
    let mut backoff = initial_backoff;
    let mut need_healthy_report = false;

    while !cancel.is_cancelled() && !tx.is_closed() {
        if stream.is_none() {
            match open_fn() {
                Ok((new_stream, new_label)) => {
                    opened_label = new_label;
                    stream = Some(new_stream);
                    info!(
                        track,
                        device = %opened_label,
                        "Linux PulseAudio capture reopened"
                    );
                }
                Err(err) => {
                    if cancel.is_cancelled() || tx.is_closed() {
                        break;
                    }
                    notify_capture_status(
                        status_tx,
                        CaptureStatus::Reopening {
                            track,
                            reason: err.clone(),
                        },
                    );
                    warn!(
                        track,
                        device = %opened_label,
                        error = %err,
                        retry_ms = backoff.as_millis() as u64,
                        "PulseAudio capture reopen failed; retrying"
                    );
                    if !sleep_thread_cancellable(backoff, cancel) {
                        break;
                    }
                    backoff = (backoff * 2).min(max_backoff);
                    continue;
                }
            }
        }

        let mut active = stream.take().expect("capture stream opened");
        let session_started = Instant::now();
        loop {
            if cancel.is_cancelled() || tx.is_closed() {
                drop(active);
                return;
            }
            let before = mute_gate
                .as_ref()
                .is_some_and(|g| g.load(Ordering::Acquire));
            if let Err(err) = read_fn(&mut active, &mut buf) {
                drop(active);
                if cancel.is_cancelled() || tx.is_closed() {
                    return;
                }
                if session_started.elapsed() >= Duration::from_secs(2) {
                    backoff = initial_backoff;
                }
                need_healthy_report = true;
                notify_capture_status(
                    status_tx,
                    CaptureStatus::Reopening {
                        track,
                        reason: err.clone(),
                    },
                );
                warn!(
                    track,
                    device = %opened_label,
                    error = %err,
                    retry_ms = backoff.as_millis() as u64,
                    "PulseAudio capture read failed; reopening"
                );
                if !sleep_thread_cancellable(backoff, cancel) {
                    return;
                }
                backoff = (backoff * 2).min(max_backoff);
                break;
            }
            if cancel.is_cancelled() {
                drop(active);
                return;
            }
            if need_healthy_report {
                need_healthy_report = false;
                notify_capture_status(status_tx, CaptureStatus::Healthy { track });
            }
            let after = mute_gate
                .as_ref()
                .is_some_and(|g| g.load(Ordering::Acquire));
            if mute_gate.is_some()
                && should_suppress_capture(
                    before || after,
                    &mut tail_until,
                    Instant::now(),
                    PLAYBACK_TAIL_GUARD,
                )
            {
                continue;
            }
            match tx.try_send(Bytes::copy_from_slice(&buf)) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(_)) => {
                    debug!(
                        track,
                        device = %opened_label,
                        "capture channel full; dropping PCM frame"
                    );
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    drop(active);
                    return;
                }
            }
        }
    }
}

/// Spawn a mono PCM16LE capture worker; opens `pa_simple_new()` off the Tokio worker pool.
pub async fn spawn_capture(
    cfg: CaptureConfig,
    tx: mpsc::Sender<Bytes>,
    status_tx: Option<mpsc::Sender<CaptureStatus>>,
    cancel: CancellationToken,
) -> Result<JoinHandle<()>, String> {
    validate_pcm_format(cfg.sample_rate, 1)?;
    let chunk_bytes = cfg.chunk_bytes();
    let spec = PaSampleSpec {
        format: PA_SAMPLE_S16LE,
        rate: cfg.sample_rate,
        channels: 1,
    };
    let attr = PaBufferAttr {
        fragsize: u32::try_from(chunk_bytes).unwrap_or(PA_BUFFER_DEFAULT - 1),
        ..PaBufferAttr::default_all()
    };
    let (track, mute_gate) = match &cfg.kind {
        CaptureKind::Loopback { mute_gate, .. } => ("sys", mute_gate.clone()),
        CaptureKind::Mic { .. } => ("mic", None),
    };
    let kind_for_open = cfg.kind.clone();
    let (stream, opened_label, thread_name) =
        tokio::task::spawn_blocking(move || open_capture_stream(&kind_for_open, &spec, &attr))
            .await
            .map_err(|err| format!("Linux capture open task panicked: {err}"))??;

    if cancel.is_cancelled() {
        return Ok(tokio::spawn(async {}));
    }
    info!(
        track,
        device = %opened_label, sample_rate = cfg.sample_rate,
        chunk_ms = cfg.chunk_ms, half_duplex_gate = mute_gate.is_some(),
        "Linux PulseAudio capture opened"
    );

    let (done_tx, mut done_rx) = oneshot::channel::<()>();
    let thread_cancel = cancel.clone();
    let reopen_kind = cfg.kind;
    std::thread::Builder::new()
        .name(thread_name.to_string())
        .spawn(move || {
            run_capture_reopen_loop(
                stream,
                opened_label,
                track,
                chunk_bytes,
                mute_gate,
                &tx,
                status_tx.as_ref(),
                &thread_cancel,
                CAPTURE_REOPEN_INITIAL,
                CAPTURE_REOPEN_MAX,
                || open_capture_stream(&reopen_kind, &spec, &attr).map(|(s, label, _)| (s, label)),
                |s, buf| s.read_exact(buf),
            );
            let _ = done_tx.send(());
        })
        .map_err(|err| format!("failed to spawn Linux capture thread: {err}"))?;

    Ok(tokio::spawn(async move {
        tokio::select! {
            biased;
            _ = &mut done_rx => {}
            _ = cancel.cancelled() => {
                let _ = tokio::time::timeout(CAPTURE_STOP_GRACE, done_rx).await;
            }
        }
    }))
}

/// Play interleaved PCM16LE from `rx` with `<25ms` cancel flush (no blocking `pa_simple_drain`).
pub async fn play_pcm_stream(
    sample_rate: u32,
    channels: u16,
    mut rx: mpsc::Receiver<Bytes>,
    cancel: CancellationToken,
) -> Result<(), String> {
    if cancel.is_cancelled() {
        return Ok(());
    }
    validate_pcm_format(sample_rate, channels)?;

    let spec = PaSampleSpec {
        format: PA_SAMPLE_S16LE,
        rate: sample_rate,
        channels: channels as u8,
    };
    let attr = PaBufferAttr {
        tlength: playback_tlength_bytes(sample_rate, channels),
        ..PaBufferAttr::default_all()
    };
    let frame_bytes = (channels as usize) * 2;
    let slice_bytes = playback_write_slice_bytes(sample_rate, channels);

    let (work_tx, mut work_rx) = mpsc::channel::<Bytes>(4);
    let wc = cancel.clone();
    let worker = tokio::task::spawn_blocking(move || -> Result<(), String> {
        let mut stream =
            PulseStream::open(PA_STREAM_PLAYBACK, None, c"media-playback", &spec, &attr)?;
        let mut wrote_any = false;
        while !wc.is_cancelled() {
            let Some(chunk) = work_rx.blocking_recv() else {
                break;
            };
            let aligned_len = chunk.len() - (chunk.len() % frame_bytes);
            for slice in chunk[..aligned_len].chunks(slice_bytes) {
                if wc.is_cancelled() {
                    break;
                }
                if let Err(err) = stream.write_all(slice) {
                    let _ = stream.flush();
                    return Err(err);
                }
                wrote_any = true;
            }
        }
        if wc.is_cancelled() {
            let _ = stream.flush();
        } else if wrote_any {
            stream.drain_cancellable(&wc);
        }
        Ok(())
    });

    while let Some(chunk) = tokio::select! {
        biased;
        _ = cancel.cancelled() => None,
        c = rx.recv() => c,
    } {
        if chunk.is_empty() {
            continue;
        }
        let sent = tokio::select! {
            biased;
            _ = cancel.cancelled() => false,
            res = work_tx.send(chunk) => res.is_ok(),
        };
        if !sent {
            break;
        }
    }
    drop(work_tx);
    worker
        .await
        .map_err(|e| format!("PulseAudio playback worker failed: {e}"))?
}

fn create_wakeup_pipe() -> Result<(OwnedFd, OwnedFd), String> {
    let mut fds = [0 as c_int; 2];
    if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) } < 0 {
        return Err(format!(
            "failed to create PTT wakeup pipe: {}",
            std::io::Error::last_os_error()
        ));
    }
    Ok(unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) })
}

/// Spawn the Linux terminal Enter-toggle PTT listener emitting `PttEvent::Toggle`.
pub fn spawn_ptt(
    ptt_key: &str,
    tx: mpsc::Sender<PttEvent>,
    cancel: CancellationToken,
) -> Result<JoinHandle<()>, String> {
    let key = ptt_key.trim();
    if !key.eq_ignore_ascii_case("enter") {
        warn!(ptt_key = %key, "Linux terminal PTT uses Enter toggle; ignoring custom --ptt-key");
    }
    if unsafe { libc::isatty(libc::STDIN_FILENO) != 1 } {
        info!("stdin is not a TTY; Linux Enter-toggle PTT inactive (use an interactive terminal or --no-ptt)");
        return Ok(tokio::spawn(async move {
            let _keep = tx;
            cancel.cancelled().await;
        }));
    }

    let (wake_read, wake_write) = create_wakeup_pipe()?;
    let (eof_tx, eof_rx) = oneshot::channel::<()>();
    info!("Linux terminal PTT ready: press Enter to toggle Push-to-Talk on/off");

    let reader_handle = std::thread::Builder::new()
        .name("sidear-io-ptt-stdin".to_string())
        .spawn(move || {
            let mut pfds = [
                libc::pollfd {
                    fd: libc::STDIN_FILENO,
                    events: libc::POLLIN,
                    revents: 0,
                },
                libc::pollfd {
                    fd: wake_read.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                },
            ];
            let mut buf = [0u8; 256];
            loop {
                pfds[0].revents = 0;
                pfds[1].revents = 0;
                let rc = unsafe { libc::poll(pfds.as_mut_ptr(), pfds.len() as libc::nfds_t, -1) };
                if rc < 0 {
                    if std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
                        continue;
                    }
                    break;
                }
                if pfds[1].revents != 0 {
                    break;
                }
                if (pfds[0].revents & libc::POLLIN) != 0 {
                    let n = unsafe {
                        libc::read(libc::STDIN_FILENO, buf.as_mut_ptr().cast(), buf.len())
                    };
                    if n < 0 {
                        if std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted
                        {
                            continue;
                        }
                        break;
                    }
                    if n == 0 {
                        break;
                    }
                    for _ in buf[..n as usize].iter().filter(|&&b| b == b'\n') {
                        if let Err(mpsc::error::TrySendError::Closed(_)) =
                            tx.try_send(PttEvent::Toggle)
                        {
                            let _ = eof_tx.send(());
                            return;
                        }
                    }
                } else if (pfds[0].revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL)) != 0
                {
                    break;
                }
            }
            let _ = eof_tx.send(());
        })
        .map_err(|err| format!("failed to spawn Linux PTT stdin thread: {err}"))?;

    Ok(tokio::spawn(async move {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => {}
            _ = eof_rx => {}
        }
        let byte: u8 = 1;
        unsafe {
            let _ = libc::write(wake_write.as_raw_fd(), (&byte as *const u8).cast(), 1);
        }
        drop(wake_write);
        let _ = tokio::task::spawn_blocking(move || {
            let _ = reader_handle.join();
        })
        .await;
    }))
}

/// Linux ducking is a clean no-op; per-app ducking is handled natively on Windows.
pub fn start_duck(level: f32, include_pid: Option<u32>) -> Result<DuckGuard, String> {
    info!(duck = level, include_pid = ?include_pid, "per-app ducking is Windows-only; adjust mixer manually on Linux");
    Ok(DuckGuard)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::mem::{align_of, size_of};

    #[test]
    fn pulse_c_abi_and_buffer_math() {
        assert_eq!(
            (size_of::<PaSampleSpec>(), align_of::<PaSampleSpec>()),
            (12, 4)
        );
        assert_eq!(
            (size_of::<PaBufferAttr>(), align_of::<PaBufferAttr>()),
            (20, 4)
        );
        assert_eq!(
            (PA_SAMPLE_S16LE, PA_STREAM_PLAYBACK, PA_STREAM_RECORD),
            (3, 1, 2)
        );
        assert_eq!(playback_tlength_bytes(16_000, 1), 800);
        assert_eq!(playback_tlength_bytes(24_000, 1), 1_200);
        assert_eq!(playback_tlength_bytes(48_000, 2), 4_800);
        assert_eq!(playback_write_slice_bytes(16_000, 1), 320);
        assert_eq!(playback_write_slice_bytes(24_000, 1), 480);
        assert_eq!(playback_write_slice_bytes(48_000, 2), 1_920);
        drop(start_duck(0.2, Some(1234)).unwrap());
    }

    #[tokio::test]
    async fn play_pcm_stream_handles_pre_cancelled_and_invalid_format() {
        let cancel = CancellationToken::new();
        cancel.cancel();
        let (_tx, rx) = mpsc::channel(4);
        assert!(play_pcm_stream(16_000, 1, rx, cancel).await.is_ok());

        let (_tx2, rx2) = mpsc::channel(4);
        assert!(play_pcm_stream(0, 1, rx2, CancellationToken::new())
            .await
            .is_err());
        let (_tx3, rx3) = mpsc::channel(4);
        assert!(play_pcm_stream(500_000, 1, rx3, CancellationToken::new())
            .await
            .is_err());
    }

    #[test]
    fn capture_reopen_loop_recovers_after_read_and_open_failures() {
        let (tx, mut rx) = mpsc::channel(8);
        let (status_tx, mut status_rx) = mpsc::channel(8);
        let cancel = CancellationToken::new();
        let cancel_on_second = cancel.clone();
        let mut open_calls = 0usize;

        run_capture_reopen_loop(
            (1u8, 0usize),
            "initial".to_string(),
            "mic",
            4,
            None,
            &tx,
            Some(&status_tx),
            &cancel,
            Duration::from_millis(1),
            Duration::from_millis(4),
            || {
                open_calls += 1;
                if open_calls == 1 {
                    Err("daemon restarting".to_string())
                } else {
                    Ok(((2u8, 0usize), "reopened".to_string()))
                }
            },
            |(gen, reads), buf| {
                *reads += 1;
                if *gen == 1 {
                    if *reads == 1 {
                        buf.fill(0x11);
                        Ok(())
                    } else {
                        Err("connection terminated".to_string())
                    }
                } else if *reads == 1 {
                    buf.fill(0x22);
                    Ok(())
                } else {
                    cancel_on_second.cancel();
                    Ok(())
                }
            },
        );

        assert_eq!(open_calls, 2);
        assert_eq!(rx.try_recv().unwrap(), Bytes::from_static(&[0x11; 4]));
        assert_eq!(rx.try_recv().unwrap(), Bytes::from_static(&[0x22; 4]));
        assert_eq!(
            status_rx.try_recv().unwrap(),
            CaptureStatus::Reopening {
                track: "mic",
                reason: "connection terminated".to_string(),
            }
        );
        assert_eq!(
            status_rx.try_recv().unwrap(),
            CaptureStatus::Reopening {
                track: "mic",
                reason: "daemon restarting".to_string(),
            }
        );
        assert_eq!(
            status_rx.try_recv().unwrap(),
            CaptureStatus::Healthy { track: "mic" }
        );
    }

    #[test]
    fn capture_reopen_loop_cancels_promptly_during_backoff() {
        let (tx, _rx) = mpsc::channel(4);
        let cancel = CancellationToken::new();
        let cancel_bg = cancel.clone();
        let stopper = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(25));
            cancel_bg.cancel();
        });
        let t0 = Instant::now();
        run_capture_reopen_loop(
            (),
            "sys".to_string(),
            "sys",
            4,
            None,
            &tx,
            None,
            &cancel,
            Duration::from_secs(5),
            Duration::from_secs(5),
            || Err("still down".to_string()),
            |_, _| Err("read failed".to_string()),
        );
        stopper.join().unwrap();
        assert!(
            t0.elapsed() < Duration::from_millis(300),
            "reopen backoff sleep must cancel promptly, took {:?}",
            t0.elapsed()
        );
    }

    #[test]
    fn parse_pactl_sources_classifies_monitors_mics_and_defaults() {
        let sample = "\
0\talsa_output.pci-0000_00_1f.3.analog-stereo.monitor\tPipeWire\tfloat32le 2ch 48000Hz\tSUSPENDED\n\
1\talsa_input.usb-Blue_Yeti.mono\tPipeWire\ts16le 1ch 48000Hz\tRUNNING\n\
2\talsa_output.usb-Headset.analog-stereo.monitor\tPipeWire\ts16le 2ch 48000Hz\tIDLE\n\
3\talsa_input.pci-0000_00_1f.3.analog-stereo\tPipeWire\tfloat32le 2ch 48000Hz\tSUSPENDED\n\
\n\
malformed-line-without-columns\n\
1\talsa_input.usb-Blue_Yeti.mono\tPipeWire\ts16le 1ch 48000Hz\tRUNNING\n";

        let devices = parse_pactl_sources(
            sample,
            Some("alsa_input.usb-Blue_Yeti.mono\n"),
            Some("alsa_output.usb-Headset.analog-stereo\n"),
        );
        assert_eq!(devices.len(), 4);
        assert_eq!(
            devices[0],
            AudioDevice {
                id: "alsa_output.usb-Headset.analog-stereo.monitor".into(),
                name: "alsa_output.usb-Headset.analog-stereo.monitor".into(),
                kind: AudioDeviceKind::Loopback,
                is_default: true,
            }
        );
        assert_eq!(devices[1].kind, AudioDeviceKind::Loopback);
        assert!(!devices[1].is_default);
        assert_eq!(
            devices[2],
            AudioDevice {
                id: "alsa_input.usb-Blue_Yeti.mono".into(),
                name: "alsa_input.usb-Blue_Yeti.mono".into(),
                kind: AudioDeviceKind::Mic,
                is_default: true,
            }
        );
        assert_eq!(devices[3].kind, AudioDeviceKind::Mic);
        assert!(!devices[3].is_default);

        // When default_sink is absent, a monitor default_source still marks that monitor default.
        let mon_only = "42\tRDPSink.monitor\tmodule-rdp-sink.c\ts16le 2ch 44100Hz\tIDLE\n";
        let mon_devs = parse_pactl_sources(mon_only, Some("RDPSink.monitor"), None);
        assert_eq!(mon_devs.len(), 1);
        assert!(mon_devs[0].is_default);
        assert_eq!(mon_devs[0].kind, AudioDeviceKind::Loopback);

        // Empty output yields empty vec (list_devices applies synthetic defaults).
        assert!(parse_pactl_sources("", None, None).is_empty());
        let fallback = synthetic_default_devices();
        assert_eq!(fallback.len(), 2);
        assert_eq!(fallback[0].id, "@DEFAULT_MONITOR@");
        assert_eq!(fallback[0].kind, AudioDeviceKind::Loopback);
        assert_eq!(fallback[1].id, "default");
        assert_eq!(fallback[1].kind, AudioDeviceKind::Mic);
    }

    #[tokio::test]
    #[ignore = "requires live PulseAudio/PipeWire-Pulse daemon"]
    async fn live_pulse_playback_cancel_flushes_under_25ms() {
        let (tx, rx) = mpsc::channel(8);
        let cancel = CancellationToken::new();
        tx.send(Bytes::from(vec![0u8; 16_000 * 4])).await.unwrap();
        let h = tokio::spawn(play_pcm_stream(16_000, 1, rx, cancel.clone()));
        tokio::time::sleep(Duration::from_millis(60)).await;
        let t0 = Instant::now();
        cancel.cancel();
        h.await.unwrap().unwrap();
        assert!(t0.elapsed().as_millis() < 50);
    }
}
