//! Thin Tauri v2 desktop host for Sidear.
//!
//! Exposes the 8 frozen IPC commands consumed by `web/src/hostBridge.ts`, manages the
//! single active `sidear_io::runtime::CaptureHandle`, bridges ~12 Hz audio telemetry
//! (`sidear://telemetry`) and status transitions (`sidear://status`), and owns the
//! system tray + close-to-tray + clean `audio.eos` quit lifecycle.

pub mod settings;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex as StdMutex;

use serde::{Deserialize, Serialize};
use sidear_io::backend::{self, AudioDevice};
use sidear_io::config::DEFAULT_SESSION;
use sidear_io::protocol::{MediaClient, ServerCheckResult, ServerEndpoint};
use sidear_io::runtime::{
    CaptureHandle, CaptureRuntime, TelemetrySnapshot, TrackState, TrackTelemetry,
};
use tauri::image::Image;
use tauri::menu::{Menu, MenuItem, PredefinedMenuItem};
use tauri::tray::{MouseButton, MouseButtonState, TrayIconBuilder, TrayIconEvent};
use tauri::{AppHandle, Emitter, Manager, RunEvent, State, WindowEvent, Wry};
use tokio::sync::Mutex as AsyncMutex;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::settings::DesktopConfig;

const EVENT_TELEMETRY: &str = "sidear://telemetry";
const EVENT_STATUS: &str = "sidear://status";
const MAIN_WINDOW_LABEL: &str = "main";
const TRAY_ID: &str = "main-tray";
const TRAY_MENU_STATUS: &str = "tray_status";
const TRAY_MENU_TOGGLE: &str = "tray_toggle";
const TRAY_MENU_STOP: &str = "tray_stop";
const TRAY_MENU_QUIT: &str = "tray_quit";

/// Host runtime capabilities matching `web/src/hostBridge.ts` (`HostInfo`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostInfo {
    pub platform: String,
    pub version: String,
    pub supports_capture: bool,
}

/// Whether native audio capture is supported on the current compile target.
pub const fn supports_capture() -> bool {
    cfg!(any(target_os = "windows", target_os = "linux"))
}

struct ActiveCapture {
    handle: CaptureHandle,
    forwarder: JoinHandle<()>,
}

struct TrayHandles {
    status_item: MenuItem<Wry>,
    stop_item: MenuItem<Wry>,
}

/// Managed desktop host state owning the serialized capture lifecycle and tray handles.
pub struct HostState {
    active: AsyncMutex<Option<ActiveCapture>>,
    last_snapshot: StdMutex<TelemetrySnapshot>,
    tray: StdMutex<Option<TrayHandles>>,
    quitting: AtomicBool,
}

impl HostState {
    fn new(initial_cfg: &DesktopConfig) -> Self {
        Self {
            active: AsyncMutex::new(None),
            last_snapshot: StdMutex::new(idle_snapshot(
                &initial_cfg.server_url,
                &initial_cfg.session_id,
            )),
            tray: StdMutex::new(None),
            quitting: AtomicBool::new(false),
        }
    }

    fn set_tray(&self, handles: TrayHandles) {
        if let Ok(mut guard) = self.tray.lock() {
            *guard = Some(handles);
        }
    }

    fn last_snapshot(&self) -> TelemetrySnapshot {
        self.last_snapshot
            .lock()
            .map(|g| g.clone())
            .unwrap_or_else(|e| e.into_inner().clone())
    }

    fn set_last_snapshot(&self, snapshot: TelemetrySnapshot) {
        if let Ok(mut guard) = self.last_snapshot.lock() {
            *guard = snapshot;
        }
    }

    fn is_quitting(&self) -> bool {
        self.quitting.load(Ordering::Acquire)
    }

    fn begin_quit(&self) -> bool {
        !self.quitting.swap(true, Ordering::AcqRel)
    }
}

/// Coarse status key used to avoid redundant tray redraws on routine 12 Hz RMS ticks.
#[derive(Debug, Clone, PartialEq, Eq)]
struct TrayStatusKey {
    running: bool,
    session_id: String,
    sys_state: TrackState,
    mic_state: TrackState,
    has_error: bool,
}

impl TrayStatusKey {
    fn from_snapshot(snap: &TelemetrySnapshot) -> Self {
        Self {
            running: snap.running,
            session_id: snap.session_id.clone(),
            sys_state: snap.sys.state,
            mic_state: snap.mic.state,
            has_error: snap.error.as_deref().is_some_and(|e| !e.trim().is_empty()),
        }
    }
}

fn format_tray_status(snap: &TelemetrySnapshot) -> String {
    if !snap.running {
        return "Sidear — Idle".to_string();
    }
    let session = if snap.session_id.trim().is_empty() {
        DEFAULT_SESSION
    } else {
        snap.session_id.trim()
    };
    let has_fault = snap.error.as_deref().is_some_and(|e| !e.trim().is_empty())
        || snap.sys.state == TrackState::Failed
        || snap.mic.state == TrackState::Failed;
    if has_fault {
        return format!("Sidear — Fault ({session})");
    }
    let reopening =
        snap.sys.state == TrackState::Reopening || snap.mic.state == TrackState::Reopening;
    if reopening {
        return format!("Sidear — Reconnecting ({session})");
    }
    format!("Sidear — Capturing ({session})")
}

fn idle_snapshot(server_url: &str, session_id: &str) -> TelemetrySnapshot {
    TelemetrySnapshot {
        running: false,
        server_url: server_url.to_string(),
        session_id: session_id.to_string(),
        aec_active: false,
        sys: TrackTelemetry::default(),
        mic: TrackTelemetry::default(),
        error: None,
    }
}

fn update_tray_from_snapshot(app: &AppHandle, state: &HostState, snap: &TelemetrySnapshot) {
    let label = format_tray_status(snap);
    if let Ok(guard) = state.tray.lock() {
        if let Some(handles) = guard.as_ref() {
            let _ = handles.status_item.set_text(&label);
            let _ = handles.stop_item.set_enabled(snap.running);
        }
    }
    if let Some(tray) = app.tray_by_id(TRAY_ID) {
        let _ = tray.set_tooltip(Some(&label));
    }
}

fn show_main_window(app: &AppHandle) {
    if let Some(window) = app.get_webview_window(MAIN_WINDOW_LABEL) {
        let _ = window.unminimize();
        let _ = window.show();
        let _ = window.set_focus();
    }
}

fn toggle_main_window(app: &AppHandle) {
    if let Some(window) = app.get_webview_window(MAIN_WINDOW_LABEL) {
        let visible = window.is_visible().unwrap_or(false);
        let minimized = window.is_minimized().unwrap_or(false);
        if visible && !minimized {
            let _ = window.hide();
        } else {
            let _ = window.unminimize();
            let _ = window.show();
            let _ = window.set_focus();
        }
    }
}

async fn stop_active_capture(active: ActiveCapture) -> TelemetrySnapshot {
    active.forwarder.abort();
    let _ = active.forwarder.await;
    active.handle.stop().await
}

async fn stop_capture_inner(app: &AppHandle, state: &HostState) -> TelemetrySnapshot {
    let mut guard = state.active.lock().await;
    let final_snap = if let Some(active) = guard.take() {
        info!("stopping Sidear capture and flushing audio.eos");
        stop_active_capture(active).await
    } else {
        let prev = state.last_snapshot();
        idle_snapshot(&prev.server_url, &prev.session_id)
    };
    state.set_last_snapshot(final_snap.clone());
    update_tray_from_snapshot(app, state, &final_snap);
    if let Err(err) = app.emit(EVENT_STATUS, &final_snap) {
        debug!(error = %err, "failed to emit sidear://status on stop");
    }
    final_snap
}

async fn check_server_inner(server_url: String, auth_token: Option<String>) -> ServerCheckResult {
    let endpoint = match ServerEndpoint::new(&server_url, DEFAULT_SESSION) {
        Ok(ep) => ep.with_auth_token(auth_token),
        Err(err) => {
            return ServerCheckResult {
                ok: false,
                version: None,
                sessions: Vec::new(),
                error: Some(err),
            };
        }
    };
    let client = match MediaClient::new(endpoint) {
        Ok(c) => c,
        Err(err) => {
            return ServerCheckResult {
                ok: false,
                version: None,
                sessions: Vec::new(),
                error: Some(err),
            };
        }
    };
    client.check_server().await
}

fn build_host_info() -> HostInfo {
    HostInfo {
        platform: std::env::consts::OS.to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        supports_capture: supports_capture(),
    }
}

#[tauri::command]
fn get_host_info() -> HostInfo {
    build_host_info()
}

#[tauri::command]
async fn list_audio_devices() -> Result<Vec<AudioDevice>, String> {
    backend::list_devices().await
}

#[tauri::command]
fn load_client_config() -> Result<DesktopConfig, String> {
    settings::load_config()
}

#[tauri::command]
fn save_client_config(config: DesktopConfig) -> Result<DesktopConfig, String> {
    settings::save_config(&config)
}

#[tauri::command]
async fn check_server(server_url: String, auth_token: Option<String>) -> ServerCheckResult {
    check_server_inner(server_url, auth_token).await
}

#[tauri::command]
async fn start_capture(
    app: AppHandle,
    state: State<'_, HostState>,
    config: DesktopConfig,
) -> Result<TelemetrySnapshot, String> {
    if !supports_capture() {
        return Err(format!(
            "native audio capture is not supported on {} yet",
            std::env::consts::OS
        ));
    }
    let clean_cfg = settings::validate_config(&config)?;
    let opts = clean_cfg.to_capture_options()?;

    let mut guard = state.active.lock().await;
    if let Some(prev) = guard.take() {
        info!("stopping prior Sidear capture before starting new session");
        let stopped = stop_active_capture(prev).await;
        state.set_last_snapshot(stopped.clone());
        update_tray_from_snapshot(&app, state.inner(), &stopped);
    }

    let persisted = settings::save_config(&clean_cfg)?;
    let handle = match CaptureRuntime::start(opts).await {
        Ok(h) => h,
        Err(err) => {
            let idle = idle_snapshot(&persisted.server_url, &persisted.session_id);
            state.set_last_snapshot(idle.clone());
            update_tray_from_snapshot(&app, state.inner(), &idle);
            let _ = app.emit(EVENT_STATUS, &idle);
            return Err(err);
        }
    };

    let initial = handle.snapshot();
    state.set_last_snapshot(initial.clone());
    update_tray_from_snapshot(&app, state.inner(), &initial);
    if let Err(err) = app.emit(EVENT_STATUS, &initial) {
        debug!(error = %err, "failed to emit sidear://status on start");
    }

    let mut rx = handle.telemetry();
    let app_fwd = app.clone();
    let mut prev_key = TrayStatusKey::from_snapshot(&initial);
    let forwarder = tokio::spawn(async move {
        while rx.changed().await.is_ok() {
            let snap = rx.borrow_and_update().clone();
            let host_state = app_fwd.state::<HostState>();
            host_state.set_last_snapshot(snap.clone());
            if let Err(err) = app_fwd.emit(EVENT_TELEMETRY, &snap) {
                debug!(error = %err, "failed to emit sidear://telemetry");
            }
            let next_key = TrayStatusKey::from_snapshot(&snap);
            if next_key != prev_key {
                prev_key = next_key;
                update_tray_from_snapshot(&app_fwd, host_state.inner(), &snap);
                if let Err(err) = app_fwd.emit(EVENT_STATUS, &snap) {
                    debug!(error = %err, "failed to emit sidear://status");
                }
            }
            if !snap.running {
                break;
            }
        }
    });

    *guard = Some(ActiveCapture { handle, forwarder });
    Ok(initial)
}

#[tauri::command]
async fn stop_capture(
    app: AppHandle,
    state: State<'_, HostState>,
) -> Result<TelemetrySnapshot, String> {
    Ok(stop_capture_inner(&app, state.inner()).await)
}

#[tauri::command]
fn get_capture_status(state: State<'_, HostState>) -> TelemetrySnapshot {
    state.last_snapshot()
}

fn setup_tray(app: &tauri::App) -> Result<(), Box<dyn std::error::Error>> {
    let status_item =
        MenuItem::with_id(app, TRAY_MENU_STATUS, "Sidear — Idle", false, None::<&str>)?;
    let toggle_item = MenuItem::with_id(app, TRAY_MENU_TOGGLE, "Show / Hide", true, None::<&str>)?;
    let stop_item = MenuItem::with_id(app, TRAY_MENU_STOP, "Stop Capture", false, None::<&str>)?;
    let sep = PredefinedMenuItem::separator(app)?;
    let quit_item = MenuItem::with_id(app, TRAY_MENU_QUIT, "Quit", true, None::<&str>)?;

    let menu = Menu::with_items(
        app,
        &[&status_item, &toggle_item, &stop_item, &sep, &quit_item],
    )?;

    let icon = Image::from_bytes(include_bytes!("../icons/32x32.png"))?;
    let state = app.state::<HostState>();
    state.set_tray(TrayHandles {
        status_item,
        stop_item,
    });

    TrayIconBuilder::with_id(TRAY_ID)
        .icon(icon)
        .tooltip("Sidear — Idle")
        .menu(&menu)
        .show_menu_on_left_click(false)
        .on_menu_event(|app, event| match event.id.as_ref() {
            TRAY_MENU_TOGGLE => toggle_main_window(app),
            TRAY_MENU_STOP => {
                let app_handle = app.clone();
                tauri::async_runtime::spawn(async move {
                    let state = app_handle.state::<HostState>();
                    let _ = stop_capture_inner(&app_handle, state.inner()).await;
                });
            }
            TRAY_MENU_QUIT => {
                let app_handle = app.clone();
                let state = app_handle.state::<HostState>();
                if state.begin_quit() {
                    tauri::async_runtime::spawn(async move {
                        let state = app_handle.state::<HostState>();
                        let _ = stop_capture_inner(&app_handle, state.inner()).await;
                        app_handle.exit(0);
                    });
                }
            }
            _ => {}
        })
        .on_tray_icon_event(|tray, event| {
            if let TrayIconEvent::Click {
                button: MouseButton::Left,
                button_state: MouseButtonState::Up,
                ..
            } = event
            {
                show_main_window(tray.app_handle());
            }
        })
        .build(app)?;

    Ok(())
}

/// Launch the Sidear Tauri v2 desktop application.
pub fn run() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .try_init();

    let initial_cfg = settings::load_config().unwrap_or_else(|err| {
        warn!(error = %err, "failed to load initial desktop config; using defaults");
        DesktopConfig::default()
    });

    let app = tauri::Builder::default()
        .manage(HostState::new(&initial_cfg))
        .setup(|app| {
            setup_tray(app)?;
            Ok(())
        })
        .on_window_event(|window, event| {
            if let WindowEvent::CloseRequested { api, .. } = event {
                let state = window.app_handle().state::<HostState>();
                if !state.is_quitting() {
                    api.prevent_close();
                    let _ = window.hide();
                }
            }
        })
        .invoke_handler(tauri::generate_handler![
            get_host_info,
            list_audio_devices,
            load_client_config,
            save_client_config,
            check_server,
            start_capture,
            stop_capture,
            get_capture_status,
        ])
        .build(tauri::generate_context!())
        .expect("failed to build Sidear desktop application");

    app.run(|app_handle, event| {
        if let RunEvent::ExitRequested { api, .. } = event {
            let state = app_handle.state::<HostState>();
            if !state.is_quitting() && state.begin_quit() {
                api.prevent_exit();
                let handle = app_handle.clone();
                tauri::async_runtime::spawn(async move {
                    let state = handle.state::<HostState>();
                    let _ = stop_capture_inner(&handle, state.inner()).await;
                    handle.exit(0);
                });
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_info_matches_platform_version_and_json_contract() {
        let info = build_host_info();
        assert_eq!(info.platform, std::env::consts::OS);
        assert_eq!(info.version, env!("CARGO_PKG_VERSION"));
        assert_eq!(
            info.supports_capture,
            cfg!(any(target_os = "windows", target_os = "linux"))
        );
        let val = serde_json::to_value(&info).unwrap();
        assert_eq!(val["platform"], std::env::consts::OS);
        assert_eq!(val["version"], env!("CARGO_PKG_VERSION"));
        assert_eq!(val["supports_capture"], info.supports_capture);
    }

    #[test]
    fn tray_status_label_and_key_track_running_reopening_and_faults() {
        let mut snap = idle_snapshot("http://127.0.0.1:8765", "interview-1");
        assert_eq!(format_tray_status(&snap), "Sidear — Idle");

        snap.running = true;
        snap.sys.enabled = true;
        snap.sys.state = TrackState::Healthy;
        assert_eq!(
            format_tray_status(&snap),
            "Sidear — Capturing (interview-1)"
        );

        // Routine RMS changes do not trigger tray key churn.
        let key_before = TrayStatusKey::from_snapshot(&snap);
        snap.sys.rms = 0.42;
        snap.sys.peak = 0.85;
        snap.sys.active = true;
        assert_eq!(TrayStatusKey::from_snapshot(&snap), key_before);

        snap.sys.state = TrackState::Reopening;
        assert_eq!(
            format_tray_status(&snap),
            "Sidear — Reconnecting (interview-1)"
        );
        assert_ne!(TrayStatusKey::from_snapshot(&snap), key_before);

        snap.mic.enabled = true;
        snap.mic.state = TrackState::Failed;
        assert_eq!(format_tray_status(&snap), "Sidear — Fault (interview-1)");

        snap.sys.state = TrackState::Healthy;
        snap.mic.state = TrackState::Healthy;
        snap.error = Some("WS auth rejected".into());
        assert_eq!(format_tray_status(&snap), "Sidear — Fault (interview-1)");
    }

    #[test]
    fn host_state_quitting_flag_is_single_shot() {
        let state = HostState::new(&DesktopConfig::default());
        assert!(!state.is_quitting());
        assert!(state.begin_quit());
        assert!(state.is_quitting());
        assert!(!state.begin_quit());
    }

    async fn read_http_head(sock: &tokio::net::TcpStream) -> String {
        let mut raw = Vec::new();
        let mut tmp = [0u8; 1024];
        loop {
            if let Some(end) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                return std::str::from_utf8(&raw[..end]).unwrap().to_string();
            }
            sock.readable().await.unwrap();
            match sock.try_read(&mut tmp) {
                Ok(0) => panic!("unexpected EOF reading HTTP request"),
                Ok(n) => raw.extend_from_slice(&tmp[..n]),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                Err(e) => panic!("read error: {e}"),
            }
        }
    }

    async fn write_http_json(sock: &tokio::net::TcpStream, status: &str, body: &str) {
        let resp = format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let bytes = resp.as_bytes();
        let mut written = 0;
        while written < bytes.len() {
            sock.writable().await.unwrap();
            match sock.try_write(&bytes[written..]) {
                Ok(n) => written += n,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                Err(e) => panic!("write error: {e}"),
            }
        }
    }

    #[tokio::test]
    async fn check_server_validates_inputs_and_probes_health_and_sessions() {
        let bad_url = check_server_inner("not-a-url".into(), None).await;
        assert!(!bad_url.ok);
        assert!(bad_url.error.is_some());

        let bad_tok =
            check_server_inner("http://127.0.0.1:8765".into(), Some("bad\r\nsecret".into())).await;
        assert!(!bad_tok.ok);
        assert!(!bad_tok.error.as_deref().unwrap_or("").contains("secret"));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let mut heads = Vec::new();
            for body in [
                r#"{"status":"ok","version":"0.3.1-rc.1"}"#,
                r#"{"sessions":["default","interview-1"]}"#,
            ] {
                let (sock, _) = listener.accept().await.unwrap();
                heads.push(read_http_head(&sock).await);
                write_http_json(&sock, "200 OK", body).await;
            }
            heads
        });

        let res = check_server_inner(
            format!("http://127.0.0.1:{port}"),
            Some("  tok-xyz  ".into()),
        )
        .await;
        assert_eq!(
            res,
            ServerCheckResult {
                ok: true,
                version: Some("0.3.1-rc.1".into()),
                sessions: vec!["default".into(), "interview-1".into()],
                error: None,
            }
        );

        let heads = server.await.unwrap();
        assert!(heads[0].starts_with("GET /api/health HTTP/"));
        assert!(heads[1].starts_with("GET /api/sessions HTTP/"));
        for head in heads {
            assert!(head
                .lines()
                .any(|l| l.eq_ignore_ascii_case("authorization: Bearer tok-xyz")));
        }
    }
}
