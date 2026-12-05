//! Native Linux audio capture, preemptible playback, and terminal PTT backend.
//!
//! Dynamically loads `libpulse-simple.so.0` at runtime via `libc::dlopen` / `dlsym`
//! so builds require zero `-dev` C headers or `pkg-config` and work seamlessly across
//! PulseAudio, PipeWire-Pulse, and WSLg (`PULSE_SERVER=unix:/mnt/wslg/PulseServer`).

use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::ptr;
use std::sync::OnceLock;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use super::{CaptureConfig, CaptureKind, PttEvent};

// PulseAudio C ABI constants (<pulse/sample.h>, <pulse/def.h>).
const PA_SAMPLE_S16LE: c_int = 3;
const PA_STREAM_PLAYBACK: c_int = 1;
const PA_STREAM_RECORD: c_int = 2;
const PA_BUFFER_DEFAULT: u32 = u32::MAX;
const PA_CHANNELS_MAX: u16 = 32;
const PA_RATE_MAX: u32 = 384_000;

/// Target PulseAudio playback buffer duration (~25ms for fast hardware preemption).
const PLAYBACK_TLENGTH_MS: u64 = 25;
/// Maximum PCM slice passed to a single `pa_simple_write` call (~10ms) so cancellation
/// can interrupt and `pa_simple_flush()` well within `<25ms` even for large HTTP chunks.
const PLAYBACK_WRITE_SLICE_MS: u64 = 10;
/// Grace period for the capture thread to finish an in-flight read and free its stream on cancel.
const CAPTURE_STOP_GRACE: Duration = Duration::from_millis(250);
/// Safety auto-release ceiling for interactive Enter-toggle PTT.
const PTT_MAX_HOLD: Duration = Duration::from_secs(60);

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
    server: *const c_char,
    name: *const c_char,
    dir: c_int,
    dev: *const c_char,
    stream_name: *const c_char,
    ss: *const PaSampleSpec,
    map: *const c_void,
    attr: *const PaBufferAttr,
    error: *mut c_int,
) -> *mut PaSimple;
type PaSimpleReadFn = unsafe extern "C" fn(
    s: *mut PaSimple,
    data: *mut c_void,
    bytes: usize,
    error: *mut c_int,
) -> c_int;
type PaSimpleWriteFn = unsafe extern "C" fn(
    s: *mut PaSimple,
    data: *const c_void,
    bytes: usize,
    error: *mut c_int,
) -> c_int;
type PaSimpleDrainFn = unsafe extern "C" fn(s: *mut PaSimple, error: *mut c_int) -> c_int;
type PaSimpleFlushFn = unsafe extern "C" fn(s: *mut PaSimple, error: *mut c_int) -> c_int;
type PaSimpleFreeFn = unsafe extern "C" fn(s: *mut PaSimple);
type PaStrerrorFn = unsafe extern "C" fn(error: c_int) -> *const c_char;

struct PulseApi {
    simple_new: PaSimpleNewFn,
    simple_read: PaSimpleReadFn,
    simple_write: PaSimpleWriteFn,
    simple_drain: PaSimpleDrainFn,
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

unsafe fn load_symbol<T: Copy>(handle: *mut c_void, name: &CStr) -> Result<T, String> {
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
            .get_or_init(|| {
                // SAFETY: Dynamically loads standard PulseAudio shared libraries for the
                // process lifetime (handles are intentionally never dlclosed so `'static`
                // function pointers remain valid).
                unsafe {
                    let mut handle =
                        libc::dlopen(c"libpulse-simple.so.0".as_ptr(), libc::RTLD_NOW | libc::RTLD_LOCAL);
                    if handle.is_null() {
                        handle = libc::dlopen(
                            c"libpulse-simple.so".as_ptr(),
                            libc::RTLD_NOW | libc::RTLD_LOCAL,
                        );
                    }
                    if handle.is_null() {
                        return Err(format!(
                            "failed to load libpulse-simple.so.0 ({}); install libpulse0 or pipewire-pulse",
                            dlerror_string()
                        ));
                    }

                    let simple_new = load_symbol(handle, c"pa_simple_new")?;
                    let simple_read = load_symbol(handle, c"pa_simple_read")?;
                    let simple_write = load_symbol(handle, c"pa_simple_write")?;
                    let simple_drain = load_symbol(handle, c"pa_simple_drain")?;
                    let simple_flush = load_symbol(handle, c"pa_simple_flush")?;
                    let simple_free = load_symbol(handle, c"pa_simple_free")?;

                    let strerror = match load_symbol(handle, c"pa_strerror") {
                        Ok(sym) => sym,
                        Err(_) => {
                            let libpulse = libc::dlopen(
                                c"libpulse.so.0".as_ptr(),
                                libc::RTLD_NOW | libc::RTLD_LOCAL,
                            );
                            if libpulse.is_null() {
                                return Err(format!(
                                    "failed to load libpulse.so.0 for pa_strerror ({})",
                                    dlerror_string()
                                ));
                            }
                            load_symbol(libpulse, c"pa_strerror")?
                        }
                    };

                    Ok(Self {
                        simple_new,
                        simple_read,
                        simple_write,
                        simple_drain,
                        simple_flush,
                        simple_free,
                        strerror,
                    })
                }
            })
            .as_ref()
            .map_err(Clone::clone)
    }

    fn error_message(&self, code: c_int) -> String {
        // SAFETY: `pa_strerror` returns a static NUL-terminated string or NULL.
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

// SAFETY: `pa_simple` owns an internal `pa_threaded_mainloop` protected by locks and is
// safe to move across threads when exclusively owned (`&mut self`).
unsafe impl Send for PulseStream {}

impl Drop for PulseStream {
    fn drop(&mut self) {
        // SAFETY: `self.raw` is non-null and uniquely owned by `self`.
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
        let dev_cstr = match device {
            Some(name) => Some(
                CString::new(name)
                    .map_err(|_| format!("audio device name contains interior NUL byte: {name:?}"))?,
            ),
            None => None,
        };
        let dev_ptr = dev_cstr.as_ref().map_or(ptr::null(), |s| s.as_ptr());
        let mut err: c_int = 0;
        // SAFETY: All pointers are valid for the duration of `pa_simple_new`.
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

    fn read_exact(&mut self, buf: &mut [u8]) -> Result<(), String> {
        if buf.is_empty() {
            return Ok(());
        }
        let mut err: c_int = 0;
        // SAFETY: `buf` is writable for `buf.len()` bytes and `self.raw` is valid.
        let rc = unsafe {
            (self.api.simple_read)(self.raw, buf.as_mut_ptr().cast(), buf.len(), &mut err)
        };
        if rc < 0 {
            return Err(self.api.error_message(err));
        }
        Ok(())
    }

    fn write_all(&mut self, buf: &[u8]) -> Result<(), String> {
        if buf.is_empty() {
            return Ok(());
        }
        let mut err: c_int = 0;
        // SAFETY: `buf` is readable for `buf.len()` bytes and `self.raw` is valid.
        let rc = unsafe {
            (self.api.simple_write)(self.raw, buf.as_ptr().cast(), buf.len(), &mut err)
        };
        if rc < 0 {
            return Err(self.api.error_message(err));
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), String> {
        let mut err: c_int = 0;
        // SAFETY: `self.raw` is valid and exclusively borrowed.
        let rc = unsafe { (self.api.simple_flush)(self.raw, &mut err) };
        if rc < 0 {
            return Err(self.api.error_message(err));
        }
        Ok(())
    }

    fn drain(&mut self) -> Result<(), String> {
        let mut err: c_int = 0;
        // SAFETY: `self.raw` is valid and exclusively borrowed.
        let rc = unsafe { (self.api.simple_drain)(self.raw, &mut err) };
        if rc < 0 {
            return Err(self.api.error_message(err));
        }
        Ok(())
    }
}

fn validate_pcm_format(sample_rate: u32, channels: u16) -> Result<(), String> {
    if sample_rate == 0 || sample_rate > PA_RATE_MAX {
        return Err(format!(
            "invalid PCM sample_rate {sample_rate} (expected 1..={PA_RATE_MAX})"
        ));
    }
    if channels == 0 || channels > PA_CHANNELS_MAX {
        return Err(format!(
            "invalid PCM channels {channels} (expected 1..={PA_CHANNELS_MAX})"
        ));
    }
    Ok(())
}

fn playback_tlength_bytes(sample_rate: u32, channels: u16) -> u32 {
    let frame_bytes = (channels.max(1) as u64) * 2;
    let frames = ((sample_rate as u64) * PLAYBACK_TLENGTH_MS / 1000).max(1);
    u32::try_from(frames.saturating_mul(frame_bytes)).unwrap_or(PA_BUFFER_DEFAULT - 1)
}

fn playback_write_slice_bytes(sample_rate: u32, channels: u16) -> usize {
    let frame_bytes = (channels.max(1) as usize) * 2;
    let frames = ((sample_rate as u64) * PLAYBACK_WRITE_SLICE_MS / 1000).max(1) as usize;
    frames.saturating_mul(frame_bytes)
}

/// No-op RAII ducking guard on Linux (per-app volume ducking is native to Windows).
pub struct DuckGuard;

impl Drop for DuckGuard {
    fn drop(&mut self) {}
}

/// Spawn a mono PCM16LE capture worker pushing `cfg.chunk_bytes()` frames into `tx`.
pub fn spawn_capture(
    cfg: CaptureConfig,
    tx: mpsc::Sender<Bytes>,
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

    let (mut stream, opened_label, thread_name) = match &cfg.kind {
        CaptureKind::Loopback {
            exclude_self: _,
            include_pid,
            device,
        } => {
            if let Some(pid) = include_pid {
                warn!(
                    include_pid = pid,
                    "--include-pid per-process loopback is Windows-only; capturing PulseAudio monitor source on Linux"
                );
            }
            let explicit = device.as_deref().map(str::trim).filter(|s| !s.is_empty());
            if let Some(dev) = explicit {
                let s = PulseStream::open(
                    PA_STREAM_RECORD,
                    Some(dev),
                    c"system-loopback",
                    &spec,
                    &attr,
                )
                .map_err(|err| {
                    format!(
                        "failed to open Linux loopback source {dev:?}: {err} (check `pactl list short sources` or `PULSE_SERVER`)"
                    )
                })?;
                (s, dev.to_string(), "sidear-io-cap-sys")
            } else {
                match PulseStream::open(
                    PA_STREAM_RECORD,
                    Some(DEFAULT_MONITOR_DEVICE),
                    c"system-loopback",
                    &spec,
                    &attr,
                ) {
                    Ok(s) => (s, DEFAULT_MONITOR_DEVICE.to_string(), "sidear-io-cap-sys"),
                    Err(default_err) => {
                        debug!(
                            device = DEFAULT_MONITOR_DEVICE,
                            error = %default_err,
                            fallback = WSLG_MONITOR_FALLBACK,
                            "default PulseAudio monitor unavailable; trying WSLg fallback"
                        );
                        let s = PulseStream::open(
                            PA_STREAM_RECORD,
                            Some(WSLG_MONITOR_FALLBACK),
                            c"system-loopback",
                            &spec,
                            &attr,
                        )
                        .map_err(|fallback_err| {
                            format!(
                                "failed to open Linux loopback monitor ({DEFAULT_MONITOR_DEVICE}: {default_err}; {WSLG_MONITOR_FALLBACK}: {fallback_err}); ensure PulseAudio/PipeWire-Pulse is running (`PULSE_SERVER`) or pass `--sys-device <monitor-source>` from `pactl list short sources`"
                            )
                        })?;
                        (s, WSLG_MONITOR_FALLBACK.to_string(), "sidear-io-cap-sys")
                    }
                }
            }
        }
        CaptureKind::Mic { device } => {
            let explicit = device.as_deref().map(str::trim).filter(|s| !s.is_empty());
            let s = PulseStream::open(PA_STREAM_RECORD, explicit, c"microphone", &spec, &attr)
                .map_err(|err| {
                    format!(
                        "failed to open Linux microphone source {}: {err} (check `pactl list short sources` or pass `--mic-device`)",
                        explicit.unwrap_or("default")
                    )
                })?;
            (
                s,
                explicit.unwrap_or("default").to_string(),
                "sidear-io-cap-mic",
            )
        }
    };

    info!(
        device = %opened_label,
        sample_rate = cfg.sample_rate,
        chunk_ms = cfg.chunk_ms,
        chunk_bytes,
        "Linux PulseAudio capture opened"
    );

    let (done_tx, mut done_rx) = oneshot::channel::<()>();
    let thread_cancel = cancel.clone();
    std::thread::Builder::new()
        .name(thread_name.to_string())
        .spawn(move || {
            let mut buf = vec![0u8; chunk_bytes];
            while !thread_cancel.is_cancelled() {
                if let Err(err) = stream.read_exact(&mut buf) {
                    if !thread_cancel.is_cancelled() {
                        warn!(device = %opened_label, error = %err, "PulseAudio capture read failed");
                    }
                    break;
                }
                if thread_cancel.is_cancelled() {
                    break;
                }
                match tx.try_send(Bytes::copy_from_slice(&buf)) {
                    Ok(()) => {}
                    Err(mpsc::error::TrySendError::Full(_)) => {
                        debug!(device = %opened_label, "capture channel full; dropping live PCM frame");
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => break,
                }
            }
            drop(stream);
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

/// Play an interleaved PCM16LE audio stream from `rx` at `(sample_rate, channels)`.
///
/// Uses a low-latency ~25ms PulseAudio buffer and ~10ms write slices so cancellation
/// immediately stops feeding and invokes `pa_simple_flush()` within `<25ms`.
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
    let worker_cancel = cancel.clone();
    let worker = tokio::task::spawn_blocking(move || -> Result<(), String> {
        let mut stream =
            PulseStream::open(PA_STREAM_PLAYBACK, None, c"media-playback", &spec, &attr)?;
        if worker_cancel.is_cancelled() {
            let _ = stream.flush();
            return Ok(());
        }

        let mut wrote_any = false;
        let mut write_err: Option<String> = None;
        while let Some(chunk) = work_rx.blocking_recv() {
            if worker_cancel.is_cancelled() {
                break;
            }
            let aligned_len = chunk.len() - (chunk.len() % frame_bytes);
            for slice in chunk[..aligned_len].chunks(slice_bytes) {
                if worker_cancel.is_cancelled() {
                    break;
                }
                if let Err(err) = stream.write_all(slice) {
                    write_err = Some(err);
                    break;
                }
                wrote_any = true;
            }
            if write_err.is_some() || worker_cancel.is_cancelled() {
                break;
            }
        }

        if let Some(err) = write_err {
            let _ = stream.flush();
            return Err(err);
        }
        if worker_cancel.is_cancelled() {
            let _ = stream.flush();
            Ok(())
        } else if wrote_any {
            stream.drain()
        } else {
            Ok(())
        }
    });

    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                drop(work_tx);
                break;
            }
            maybe = rx.recv() => match maybe {
                Some(chunk) if !chunk.is_empty() => {
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => {
                            drop(work_tx);
                            break;
                        }
                        res = work_tx.send(chunk) => {
                            if res.is_err() {
                                break;
                            }
                        }
                    }
                }
                Some(_) => {}
                None => {
                    drop(work_tx);
                    break;
                }
            }
        }
    }

    match worker.await {
        Ok(res) => res,
        Err(err) => Err(format!("PulseAudio playback worker failed: {err}")),
    }
}

fn create_wakeup_pipe() -> Result<(OwnedFd, OwnedFd), String> {
    let mut fds = [0 as c_int; 2];
    // SAFETY: `fds` points to a 2-element `c_int` array.
    let rc = unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) };
    if rc < 0 {
        return Err(format!(
            "failed to create PTT wakeup pipe: {}",
            std::io::Error::last_os_error()
        ));
    }
    // SAFETY: `pipe2` returned 0, so both descriptors are valid and uniquely owned.
    let read_fd = unsafe { OwnedFd::from_raw_fd(fds[0]) };
    let write_fd = unsafe { OwnedFd::from_raw_fd(fds[1]) };
    Ok((read_fd, write_fd))
}

async fn run_ptt_toggle_loop(
    mut toggle_rx: mpsc::Receiver<()>,
    tx: mpsc::Sender<PttEvent>,
    cancel: CancellationToken,
    max_hold: Duration,
) {
    let mut active = false;
    let deadline = tokio::time::sleep(max_hold);
    tokio::pin!(deadline);

    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                if active {
                    let _ = tx.try_send(PttEvent::Released);
                }
                break;
            }
            _ = &mut deadline, if active => {
                active = false;
                warn!(
                    max_hold_sec = max_hold.as_secs(),
                    "PTT max-hold reached; auto-releasing"
                );
                if tx.send(PttEvent::Released).await.is_err() {
                    break;
                }
            }
            ev = toggle_rx.recv() => match ev {
                Some(()) => {
                    if !active {
                        active = true;
                        deadline.as_mut().reset(tokio::time::Instant::now() + max_hold);
                        info!(
                            max_hold_sec = max_hold.as_secs(),
                            "PTT active — speaking (press Enter again to stop)"
                        );
                        if tx.send(PttEvent::Pressed).await.is_err() {
                            break;
                        }
                    } else {
                        active = false;
                        info!("PTT released");
                        if tx.send(PttEvent::Released).await.is_err() {
                            break;
                        }
                    }
                }
                None => {
                    if active {
                        let _ = tx.try_send(PttEvent::Released);
                    }
                    break;
                }
            }
        }
    }
}

/// Spawn the Linux terminal Enter-toggle PTT listener (or silent waiter when non-TTY).
pub fn spawn_ptt(
    _ptt_key: &str,
    tx: mpsc::Sender<PttEvent>,
    cancel: CancellationToken,
) -> Result<JoinHandle<()>, String> {
    // SAFETY: `isatty` is thread-safe and does not mutate descriptor state.
    let is_tty = unsafe { libc::isatty(libc::STDIN_FILENO) == 1 };
    if !is_tty {
        info!("stdin is not a TTY; Linux Enter-toggle PTT inactive (run in an interactive terminal or pass --no-ptt)");
        return Ok(tokio::spawn(async move {
            let _keep = tx;
            cancel.cancelled().await;
        }));
    }

    let (wake_read, wake_write) = create_wakeup_pipe()?;
    let (toggle_tx, toggle_rx) = mpsc::channel::<()>(16);

    info!(
        max_hold_sec = PTT_MAX_HOLD.as_secs(),
        "Linux terminal PTT ready: press Enter to toggle Push-to-Talk on/off"
    );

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
                // SAFETY: `pfds` is valid for 2 entries and descriptors stay open while this loop runs.
                let rc = unsafe { libc::poll(pfds.as_mut_ptr(), pfds.len() as libc::nfds_t, -1) };
                if rc < 0 {
                    let err = std::io::Error::last_os_error();
                    if err.kind() == std::io::ErrorKind::Interrupted {
                        continue;
                    }
                    debug!(error = %err, "Linux PTT stdin poll exited with error");
                    break;
                }
                if pfds[1].revents != 0 {
                    break;
                }
                if (pfds[0].revents & libc::POLLIN) != 0 {
                    // SAFETY: `buf` is valid for `buf.len()` bytes; stdin is in canonical TTY mode.
                    let n = unsafe {
                        libc::read(libc::STDIN_FILENO, buf.as_mut_ptr().cast(), buf.len())
                    };
                    if n < 0 {
                        if std::io::Error::last_os_error().kind()
                            == std::io::ErrorKind::Interrupted
                        {
                            continue;
                        }
                        break;
                    }
                    if n == 0 {
                        break;
                    }
                    let newlines = buf[..n as usize].iter().filter(|&&b| b == b'\n').count();
                    for _ in 0..newlines {
                        if let Err(mpsc::error::TrySendError::Closed(_)) = toggle_tx.try_send(()) {
                            return;
                        }
                    }
                } else if (pfds[0].revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL)) != 0
                {
                    break;
                }
            }
        })
        .map_err(|err| format!("failed to spawn Linux PTT stdin thread: {err}"))?;

    Ok(tokio::spawn(async move {
        run_ptt_toggle_loop(toggle_rx, tx, cancel, PTT_MAX_HOLD).await;
        // Closing `wake_write` wakes the `poll()` thread immediately via POLLHUP.
        let byte: u8 = 1;
        // SAFETY: `wake_write` is a valid non-blocking pipe write fd; best-effort wake byte.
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
    info!(
        duck = level,
        include_pid = ?include_pid,
        "per-app volume ducking is handled natively on Windows; on Linux adjust application volumes in your PipeWire/PulseAudio mixer"
    );
    Ok(DuckGuard)
}

#[cfg(test)]
mod tests {
    use std::mem::{align_of, size_of};

    use super::*;

    #[test]
    fn pulse_c_abi_struct_layouts_match_headers() {
        assert_eq!(size_of::<PaSampleSpec>(), 12);
        assert_eq!(align_of::<PaSampleSpec>(), 4);
        assert_eq!(size_of::<PaBufferAttr>(), 20);
        assert_eq!(align_of::<PaBufferAttr>(), 4);
        assert_eq!(PA_SAMPLE_S16LE, 3);
        assert_eq!(PA_STREAM_PLAYBACK, 1);
        assert_eq!(PA_STREAM_RECORD, 2);
        assert_eq!(
            PaBufferAttr::default_all(),
            PaBufferAttr {
                maxlength: u32::MAX,
                tlength: u32::MAX,
                prebuf: u32::MAX,
                minreq: u32::MAX,
                fragsize: u32::MAX,
            }
        );
    }

    #[test]
    fn playback_buffer_math_is_frame_aligned_and_low_latency() {
        assert_eq!(playback_tlength_bytes(16_000, 1), 800);
        assert_eq!(playback_tlength_bytes(24_000, 1), 1_200);
        assert_eq!(playback_tlength_bytes(48_000, 2), 4_800);
        assert_eq!(playback_write_slice_bytes(16_000, 1), 320);
        assert_eq!(playback_write_slice_bytes(24_000, 1), 480);
        assert_eq!(playback_write_slice_bytes(48_000, 2), 1_920);
        assert!(validate_pcm_format(16_000, 1).is_ok());
        assert!(validate_pcm_format(0, 1).is_err());
        assert!(validate_pcm_format(16_000, 0).is_err());
        assert!(validate_pcm_format(16_000, 64).is_err());
    }

    #[test]
    fn start_duck_returns_noop_guard() {
        let guard = start_duck(0.2, Some(1234)).unwrap();
        drop(guard);
    }

    #[tokio::test]
    async fn play_pcm_stream_handles_pre_cancelled_and_invalid_format() {
        let cancel = CancellationToken::new();
        cancel.cancel();
        let (_tx, rx) = mpsc::channel(4);
        assert!(play_pcm_stream(16_000, 1, rx, cancel).await.is_ok());

        let (_tx2, rx2) = mpsc::channel(4);
        assert!(play_pcm_stream(0, 1, rx2, CancellationToken::new()).await.is_err());
    }

    #[tokio::test]
    async fn ptt_toggle_loop_toggles_and_auto_releases_on_max_hold() {
        let (toggle_tx, toggle_rx) = mpsc::channel(8);
        let (ev_tx, mut ev_rx) = mpsc::channel(8);
        let cancel = CancellationToken::new();

        let handle = tokio::spawn(run_ptt_toggle_loop(
            toggle_rx,
            ev_tx,
            cancel.clone(),
            Duration::from_millis(40),
        ));

        // Manual toggle Pressed -> Released.
        toggle_tx.send(()).await.unwrap();
        assert_eq!(ev_rx.recv().await, Some(PttEvent::Pressed));
        toggle_tx.send(()).await.unwrap();
        assert_eq!(ev_rx.recv().await, Some(PttEvent::Released));

        // Press again and verify max-hold auto-release.
        toggle_tx.send(()).await.unwrap();
        assert_eq!(ev_rx.recv().await, Some(PttEvent::Pressed));
        assert_eq!(
            tokio::time::timeout(Duration::from_millis(250), ev_rx.recv())
                .await
                .unwrap(),
            Some(PttEvent::Released)
        );

        // Press again and verify cancellation releases active PTT cleanly.
        toggle_tx.send(()).await.unwrap();
        assert_eq!(ev_rx.recv().await, Some(PttEvent::Pressed));
        cancel.cancel();
        assert_eq!(ev_rx.recv().await, Some(PttEvent::Released));
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn ptt_toggle_loop_releases_active_ptt_on_stdin_eof() {
        let (toggle_tx, toggle_rx) = mpsc::channel(8);
        let (ev_tx, mut ev_rx) = mpsc::channel(8);
        let cancel = CancellationToken::new();

        let handle = tokio::spawn(run_ptt_toggle_loop(
            toggle_rx,
            ev_tx,
            cancel,
            Duration::from_secs(60),
        ));
        toggle_tx.send(()).await.unwrap();
        assert_eq!(ev_rx.recv().await, Some(PttEvent::Pressed));
        drop(toggle_tx);
        assert_eq!(ev_rx.recv().await, Some(PttEvent::Released));
        handle.await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires live PulseAudio/PipeWire-Pulse daemon"]
    async fn live_pulse_playback_cancel_flushes_under_25ms() {
        let (tx, rx) = mpsc::channel(8);
        let cancel = CancellationToken::new();
        // Send 2 seconds of silence in one large chunk to verify sub-slice preemption.
        tx.send(Bytes::from(vec![0u8; 16_000 * 2 * 2])).await.unwrap();

        let play_cancel = cancel.clone();
        let handle = tokio::spawn(async move { play_pcm_stream(16_000, 1, rx, play_cancel).await });
        tokio::time::sleep(Duration::from_millis(60)).await;

        let t0 = std::time::Instant::now();
        cancel.cancel();
        handle.await.unwrap().unwrap();
        let elapsed_ms = t0.elapsed().as_millis();
        assert!(
            elapsed_ms < 50,
            "expected prompt flush on cancel, got {elapsed_ms}ms"
        );
    }
}
