//! Thin Tauri v2 desktop host for Sidear.
//!
//! Exposes the 13 single-path IPC commands consumed by `web/src/lib/hostBridge.ts`
//! (with zero raw `auth_token` arguments or WebView config fields), manages the
//! single active `sidear_io::runtime::CaptureHandle`, proxies origin-bound
//! Bearer-authenticated REST calls and generation-guarded `RawEventSubscriber`
//! streams (`sidear://session-snapshot`, `sidear://session-event`,
//! `sidear://session-transport`), bridges ~12 Hz audio telemetry
//! (`sidear://telemetry`) and status transitions (`sidear://status`), keeps
//! Bearer credentials natively on disk (`0600`) bound to `paired_server_url`,
//! and owns the system tray + close-to-tray + clean `audio.eos` / WS-close /
//! `finish_session` stop & quit lifecycle.

pub mod settings;

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use sidear_io::backend::{self, AudioDevice};
use sidear_io::config::DEFAULT_SESSION;
use sidear_io::protocol::{
    MediaClient, RawEventMsg, RawEventSubscriber, ServerCheckResult, ServerEndpoint,
    ServerHttpResponse,
};
use sidear_io::runtime::{
    CaptureHandle, CaptureOptions, CaptureRuntime, TelemetrySnapshot, TrackState, TrackTelemetry,
};
use tauri::image::Image;
use tauri::menu::{Menu, MenuItem, PredefinedMenuItem};
use tauri::tray::{MouseButton, MouseButtonState, TrayIconBuilder, TrayIconEvent};
use tauri::{AppHandle, Emitter, Manager, RunEvent, State, WindowEvent, Wry};
use tokio::sync::{mpsc, Mutex as AsyncMutex};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::settings::{DesktopConfig, PersistedConfig};

const EVENT_TELEMETRY: &str = "sidear://telemetry";
const EVENT_STATUS: &str = "sidear://status";
const EVENT_SESSION_SNAPSHOT: &str = "sidear://session-snapshot";
const EVENT_SESSION_EVENT: &str = "sidear://session-event";
const EVENT_SESSION_TRANSPORT: &str = "sidear://session-transport";
const EVENT_SUB_CHANNEL_CAP: usize = 128;
const EVENT_SUB_STOP_TIMEOUT: Duration = Duration::from_secs(3);
const TRAY_FINISH_TIMEOUT: Duration = Duration::from_secs(16);
const MAIN_WINDOW_LABEL: &str = "main";
const TRAY_ID: &str = "main-tray";
const TRAY_MENU_STATUS: &str = "tray_status";
const TRAY_MENU_TOGGLE: &str = "tray_toggle";
const TRAY_MENU_STOP: &str = "tray_stop";
const TRAY_MENU_QUIT: &str = "tray_quit";

/// Host runtime capabilities matching `web/src/lib/hostBridge.ts` (`HostInfo`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostInfo {
    pub platform: String,
    pub version: String,
    pub supports_capture: bool,
}

/// Pairing result returned to WebView (`web/src/lib/hostBridge.ts`: `DesktopPairResult`).
/// Intentionally omits the raw Bearer `token`, which is stored natively on disk.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DesktopPairResult {
    pub role: String,
    pub session_id: Option<String>,
    pub device_id: Option<String>,
    pub paired: bool,
}

/// Transport status payload emitted on `sidear://session-transport`, matching
/// `TransportState` (`{ kind, detail }`) in `web/src/state/store.ts` and `web/src/lib/hostBridge.ts`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionTransportPayload {
    pub kind: String,
    pub detail: String,
}

/// Whether native audio capture is supported on the current compile target.
pub const fn supports_capture() -> bool {
    cfg!(any(target_os = "windows", target_os = "linux"))
}

struct ActiveCapture {
    handle: CaptureHandle,
    forwarder: JoinHandle<()>,
    server_url: String,
    session_id: String,
}

struct StoppedSession {
    server_url: String,
    session_id: String,
}

struct ActiveEventSub {
    cancel: CancellationToken,
    subscriber: JoinHandle<()>,
    forwarder: JoinHandle<()>,
}

struct TrayHandles {
    status_item: MenuItem<Wry>,
    stop_item: MenuItem<Wry>,
}

/// Managed desktop host state owning serialized capture lifecycle, independent
/// generation-guarded native event subscription lifecycle, and tray handles.
pub struct HostState {
    active: AsyncMutex<Option<ActiveCapture>>,
    events: AsyncMutex<Option<ActiveEventSub>>,
    event_gen: Arc<AtomicU64>,
    last_snapshot: StdMutex<TelemetrySnapshot>,
    tray: StdMutex<Option<TrayHandles>>,
    quitting: AtomicBool,
}

impl HostState {
    fn new(initial_cfg: &DesktopConfig) -> Self {
        Self {
            active: AsyncMutex::new(None),
            events: AsyncMutex::new(None),
            event_gen: Arc::new(AtomicU64::new(0)),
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

fn map_raw_event_to_ipc(msg: RawEventMsg) -> (&'static str, serde_json::Value) {
    match msg {
        RawEventMsg::Snapshot { snapshot } => (EVENT_SESSION_SNAPSHOT, snapshot),
        RawEventMsg::Event { event } => (EVENT_SESSION_EVENT, event),
        RawEventMsg::Transport { status, detail } => (
            EVENT_SESSION_TRANSPORT,
            serde_json::json!(SessionTransportPayload {
                kind: status,
                detail,
            }),
        ),
    }
}

async fn run_event_forwarder<F>(
    mut rx: mpsc::Receiver<RawEventMsg>,
    cancel: CancellationToken,
    event_gen: Arc<AtomicU64>,
    my_gen: u64,
    mut emit: F,
) where
    F: FnMut(&'static str, serde_json::Value) -> Result<(), String>,
{
    loop {
        let msg = tokio::select! {
            biased;
            _ = cancel.cancelled() => break,
            next = rx.recv() => match next {
                Some(msg) => msg,
                None => break,
            },
        };
        if cancel.is_cancelled() || event_gen.load(Ordering::Acquire) != my_gen {
            break;
        }
        let (event_name, payload) = map_raw_event_to_ipc(msg);
        if event_gen.load(Ordering::Acquire) != my_gen {
            break;
        }
        if let Err(err) = emit(event_name, payload) {
            debug!(event = event_name, error = %err, "failed to emit native session event");
        }
    }
}

async fn stop_active_event_sub(mut sub: ActiveEventSub) {
    sub.cancel.cancel();
    if tokio::time::timeout(EVENT_SUB_STOP_TIMEOUT, &mut sub.subscriber)
        .await
        .is_err()
    {
        sub.subscriber.abort();
        let _ = sub.subscriber.await;
    }
    if tokio::time::timeout(Duration::from_secs(1), &mut sub.forwarder)
        .await
        .is_err()
    {
        sub.forwarder.abort();
        let _ = sub.forwarder.await;
    }
}

async fn replace_event_sub_inner<SpawnSub, Emit>(
    state: &HostState,
    spawn_subscriber: SpawnSub,
    emit: Emit,
) -> u64
where
    SpawnSub: FnOnce(mpsc::Sender<RawEventMsg>, CancellationToken) -> JoinHandle<()>,
    Emit: FnMut(&'static str, serde_json::Value) -> Result<(), String> + Send + 'static,
{
    let mut guard = state.events.lock().await;
    // Advance generation before cancelling the previous subscriber so a torn-down
    // forwarder can never emit stale events or transport frames.
    let next_gen = state.event_gen.fetch_add(1, Ordering::AcqRel) + 1;
    if let Some(prev) = guard.take() {
        stop_active_event_sub(prev).await;
    }

    let cancel = CancellationToken::new();
    let (tx, rx) = mpsc::channel::<RawEventMsg>(EVENT_SUB_CHANNEL_CAP);
    let subscriber = spawn_subscriber(tx, cancel.clone());
    let forwarder = tokio::spawn(run_event_forwarder(
        rx,
        cancel.clone(),
        Arc::clone(&state.event_gen),
        next_gen,
        emit,
    ));

    *guard = Some(ActiveEventSub {
        cancel,
        subscriber,
        forwarder,
    });
    next_gen
}

async fn unsubscribe_session_events_inner(state: &HostState) {
    let mut guard = state.events.lock().await;
    state.event_gen.fetch_add(1, Ordering::AcqRel);
    if let Some(prev) = guard.take() {
        stop_active_event_sub(prev).await;
    }
}

async fn stop_active_capture(active: ActiveCapture) -> TelemetrySnapshot {
    active.forwarder.abort();
    let _ = active.forwarder.await;
    active.handle.stop().await
}

async fn stop_capture_inner(
    app: &AppHandle,
    state: &HostState,
) -> (TelemetrySnapshot, Option<StoppedSession>) {
    let mut guard = state.active.lock().await;
    let (final_snap, stopped_session) = if let Some(active) = guard.take() {
        info!(
            session_id = %active.session_id,
            "stopping Sidear capture and flushing audio.eos"
        );
        let session = StoppedSession {
            server_url: active.server_url.clone(),
            session_id: active.session_id.clone(),
        };
        (stop_active_capture(active).await, Some(session))
    } else {
        let prev = state.last_snapshot();
        (idle_snapshot(&prev.server_url, &prev.session_id), None)
    };
    state.set_last_snapshot(final_snap.clone());
    update_tray_from_snapshot(app, state, &final_snap);
    if let Err(err) = app.emit(EVENT_STATUS, &final_snap) {
        debug!(error = %err, "failed to emit sidear://status on stop");
    }
    (final_snap, stopped_session)
}

async fn finish_session_with_token(
    server_url: &str,
    session_id: &str,
    auth_token: Option<String>,
) -> Option<serde_json::Value> {
    let endpoint = match ServerEndpoint::new(server_url, session_id) {
        Ok(ep) => ep.with_auth_token(auth_token),
        Err(err) => {
            warn!(error = %err, "skipping best-effort finish_session due to invalid endpoint");
            return None;
        }
    };
    let client = match MediaClient::new(endpoint) {
        Ok(c) => c,
        Err(err) => {
            warn!(error = %err, "skipping best-effort finish_session: failed to construct HTTP client");
            return None;
        }
    };
    match tokio::time::timeout(TRAY_FINISH_TIMEOUT, client.finish_session()).await {
        Ok(Ok(resp)) if resp.status == 200 => {
            info!(session_id = %session_id, "finished Sidear session cleanly");
            resp.body
        }
        Ok(Ok(resp)) => {
            warn!(
                session_id = %session_id,
                status = resp.status,
                "best-effort finish_session returned non-200 status"
            );
            None
        }
        Ok(Err(err)) => {
            warn!(session_id = %session_id, error = %err, "best-effort finish_session failed");
            None
        }
        Err(_) => {
            warn!(session_id = %session_id, "best-effort finish_session timed out");
            None
        }
    }
}

async fn finish_session_with_persisted(
    server_url: &str,
    session_id: &str,
    persisted: &PersistedConfig,
) -> Option<serde_json::Value> {
    let resolved_token = settings::resolve_token_for_server(server_url, persisted);
    finish_session_with_token(server_url, session_id, resolved_token).await
}

async fn stop_and_finish_from_tray(app: &AppHandle, state: &HostState) {
    let (_snap, stopped_session) = stop_capture_inner(app, state).await;
    if let Some(session) = stopped_session {
        let persisted = settings::load_persisted_config().unwrap_or_default();
        if let Some(final_snapshot) =
            finish_session_with_persisted(&session.server_url, &session.session_id, &persisted)
                .await
        {
            if let Err(err) = app.emit(EVENT_SESSION_SNAPSHOT, &final_snapshot) {
                debug!(
                    error = %err,
                    "failed to emit sidear://session-snapshot after tray finish"
                );
            }
        }
    }
}

async fn check_server_inner(server_url: String, auth_token: Option<String>) -> ServerCheckResult {
    let endpoint = match ServerEndpoint::new(&server_url, DEFAULT_SESSION) {
        Ok(ep) => ep.with_auth_token(auth_token),
        Err(err) => {
            return ServerCheckResult {
                ok: false,
                version: None,
                sessions: Vec::new(),
                pairing: false,
                diagnostics: false,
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
                pairing: false,
                diagnostics: false,
                error: Some(err),
            };
        }
    };
    client.check_server().await
}

async fn check_server_with_persisted(
    server_url: String,
    persisted: &PersistedConfig,
) -> ServerCheckResult {
    let resolved = settings::resolve_token_for_server(&server_url, persisted);
    check_server_inner(server_url, resolved).await
}

async fn server_request_with_persisted(
    server_url: String,
    persisted: &PersistedConfig,
    method: String,
    path: String,
    body: Option<serde_json::Value>,
) -> Result<ServerHttpResponse, String> {
    let resolved = settings::resolve_token_for_server(&server_url, persisted);
    let endpoint = ServerEndpoint::new(&server_url, DEFAULT_SESSION)?.with_auth_token(resolved);
    let client = MediaClient::new(endpoint)?;
    client.request_raw(&method, &path, body).await
}

fn build_session_event_endpoint(
    server_url: &str,
    session_id: &str,
    persisted: &PersistedConfig,
) -> Result<ServerEndpoint, String> {
    let resolved = settings::resolve_token_for_server(server_url, persisted);
    Ok(ServerEndpoint::new(server_url, session_id)?.with_auth_token(resolved))
}

fn build_capture_options_with_persisted(
    config: &DesktopConfig,
    persisted: &PersistedConfig,
) -> Result<(DesktopConfig, CaptureOptions), String> {
    let clean_prefs = settings::validate_desktop_config(config)?;
    let resolved_token = settings::resolve_token_for_server(&clean_prefs.server_url, persisted);
    let opts = clean_prefs.to_capture_options(resolved_token)?;
    Ok((clean_prefs, opts))
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct PairResponseBody {
    role: Option<String>,
    session_id: Option<String>,
    token: Option<String>,
    device_id: Option<String>,
}

fn extract_http_error_detail(resp: &ServerHttpResponse) -> String {
    if let Some(obj) = resp.body.as_ref().and_then(serde_json::Value::as_object) {
        for key in ["detail", "message", "error"] {
            if let Some(s) = obj
                .get(key)
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return s.to_string();
            }
        }
    }
    let trimmed = resp.text.trim();
    if !trimmed.is_empty() && !trimmed.starts_with('<') {
        return trimmed.chars().take(200).collect();
    }
    format!("HTTP {}", resp.status)
}

async fn pair_desktop_to(
    config_path: &Path,
    server_url: String,
    code: String,
) -> Result<DesktopPairResult, String> {
    let trimmed_code = code.trim();
    if trimmed_code.is_empty() {
        return Err("Pairing code is required.".to_string());
    }
    let endpoint = ServerEndpoint::new(&server_url, DEFAULT_SESSION)?;
    let normalized_server_url = endpoint.server_url().to_string();
    let client = MediaClient::new(endpoint)?;
    let resp = client
        .request_raw(
            "POST",
            "/api/pair",
            Some(serde_json::json!({ "code": trimmed_code })),
        )
        .await?;
    if !resp.ok {
        let detail = extract_http_error_detail(&resp);
        return Err(format!("Desktop pairing failed ({detail})."));
    }
    let parsed: PairResponseBody = resp
        .body
        .ok_or_else(|| "Server returned an invalid pairing response.".to_string())
        .and_then(|val| {
            serde_json::from_value(val)
                .map_err(|_| "Server returned an invalid pairing response.".to_string())
        })?;
    let token = parsed
        .token
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .ok_or_else(|| "Server pairing response did not include an auth token.".to_string())?;

    let role = parsed
        .role
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("desktop")
        .to_string();
    let session_id = parsed
        .session_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);
    let device_id = parsed
        .device_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);

    settings::save_paired_credentials_to(config_path, &normalized_server_url, token)?;

    Ok(DesktopPairResult {
        role,
        session_id,
        device_id,
        paired: true,
    })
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
    settings::load_persisted_config().map(|cfg| cfg.to_webview_config())
}

#[tauri::command]
fn save_client_config(config: DesktopConfig) -> Result<DesktopConfig, String> {
    settings::save_preferences(&config).map(|cfg| cfg.to_webview_config())
}

#[tauri::command]
async fn check_server(server_url: String) -> ServerCheckResult {
    let persisted = settings::load_persisted_config().unwrap_or_default();
    check_server_with_persisted(server_url, &persisted).await
}

#[tauri::command]
async fn server_request(
    server_url: String,
    method: String,
    path: String,
    body: Option<serde_json::Value>,
) -> Result<ServerHttpResponse, String> {
    let persisted = settings::load_persisted_config().unwrap_or_default();
    server_request_with_persisted(server_url, &persisted, method, path, body).await
}

#[tauri::command]
async fn subscribe_session_events(
    app: AppHandle,
    state: State<'_, HostState>,
    server_url: String,
    session_id: String,
) -> Result<(), String> {
    let persisted = settings::load_persisted_config().unwrap_or_default();
    let endpoint = build_session_event_endpoint(&server_url, &session_id, &persisted)?;
    let client = MediaClient::new(endpoint.clone())?;

    let app_fwd = app.clone();
    replace_event_sub_inner(
        state.inner(),
        move |tx, cancel| RawEventSubscriber::spawn(endpoint, client, tx, cancel),
        move |event_name, payload| {
            app_fwd
                .emit(event_name, &payload)
                .map_err(|err| err.to_string())
        },
    )
    .await;
    Ok(())
}

#[tauri::command]
async fn unsubscribe_session_events(state: State<'_, HostState>) -> Result<(), String> {
    unsubscribe_session_events_inner(state.inner()).await;
    Ok(())
}

#[tauri::command]
async fn pair_desktop(server_url: String, code: String) -> Result<DesktopPairResult, String> {
    let path = settings::default_config_path()?;
    pair_desktop_to(&path, server_url, code).await
}

#[tauri::command]
fn clear_desktop_auth() -> Result<(), String> {
    settings::clear_auth_token().map(|_| ())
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
    let persisted_before = settings::load_persisted_config().unwrap_or_default();
    let (clean_prefs, opts) = build_capture_options_with_persisted(&config, &persisted_before)?;

    let mut guard = state.active.lock().await;
    if let Some(prev) = guard.take() {
        info!("stopping prior Sidear capture before starting new session");
        let stopped = stop_active_capture(prev).await;
        state.set_last_snapshot(stopped.clone());
        update_tray_from_snapshot(&app, state.inner(), &stopped);
    }

    let persisted = settings::save_preferences(&clean_prefs)?;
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

    *guard = Some(ActiveCapture {
        handle,
        forwarder,
        server_url: persisted.server_url,
        session_id: persisted.session_id,
    });
    Ok(initial)
}

#[tauri::command]
async fn stop_capture(
    app: AppHandle,
    state: State<'_, HostState>,
) -> Result<TelemetrySnapshot, String> {
    Ok(stop_capture_inner(&app, state.inner()).await.0)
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
                    stop_and_finish_from_tray(&app_handle, state.inner()).await;
                });
            }
            TRAY_MENU_QUIT => {
                let app_handle = app.clone();
                let state = app_handle.state::<HostState>();
                if state.begin_quit() {
                    tauri::async_runtime::spawn(async move {
                        let state = app_handle.state::<HostState>();
                        stop_and_finish_from_tray(&app_handle, state.inner()).await;
                        unsubscribe_session_events_inner(state.inner()).await;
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

    let initial_cfg = settings::load_persisted_config()
        .map(|cfg| cfg.to_webview_config())
        .unwrap_or_else(|err| {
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
            server_request,
            subscribe_session_events,
            unsubscribe_session_events,
            pair_desktop,
            clear_desktop_auth,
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
                    stop_and_finish_from_tray(&handle, state.inner()).await;
                    unsubscribe_session_events_inner(state.inner()).await;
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

    async fn read_http_request(sock: &tokio::net::TcpStream) -> (String, String) {
        let mut raw = Vec::new();
        let mut tmp = [0u8; 1024];
        loop {
            if let Some(hdr_end) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = std::str::from_utf8(&raw[..hdr_end]).unwrap().to_string();
                let content_len = head
                    .lines()
                    .find_map(|line| {
                        let (k, v) = line.split_once(':')?;
                        k.eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse::<usize>().ok())
                            .flatten()
                    })
                    .unwrap_or(0);
                let body_start = hdr_end + 4;
                if raw.len() >= body_start + content_len {
                    let body = std::str::from_utf8(&raw[body_start..body_start + content_len])
                        .unwrap()
                        .to_string();
                    return (head, body);
                }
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

    fn unique_test_config_path(label: &str) -> std::path::PathBuf {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir()
            .join(format!(
                "sidear-desktop-lib-{label}-{}-{seq}",
                std::process::id()
            ))
            .join("config.json")
    }

    #[tokio::test]
    async fn check_server_attaches_bearer_only_for_matching_origin() {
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
            for _ in 0..2 {
                for body in [
                    r#"{"status":"ok","version":"0.3.1-rc.1"}"#,
                    r#"{"pairing":true,"diagnostics":true}"#,
                    r#"{"sessions":["default","interview-1"]}"#,
                ] {
                    let (sock, _) = listener.accept().await.unwrap();
                    heads.push(read_http_head(&sock).await);
                    write_http_json(&sock, "200 OK", body).await;
                }
            }
            heads
        });

        let target_url = format!("http://127.0.0.1:{port}");
        let matching_persisted = PersistedConfig {
            auth_token: Some("  tok-xyz  ".into()),
            paired_server_url: Some(format!("http://127.0.0.1:{port}/prefix")),
            ..PersistedConfig::default()
        };
        let res = check_server_with_persisted(target_url.clone(), &matching_persisted).await;
        assert_eq!(
            res,
            ServerCheckResult {
                ok: true,
                version: Some("0.3.1-rc.1".into()),
                sessions: vec!["default".into(), "interview-1".into()],
                pairing: true,
                diagnostics: true,
                error: None,
            }
        );

        // Switching to a different origin (even different port or host) must NEVER leak Bearer token.
        let other_origin_persisted = PersistedConfig {
            auth_token: Some("secret-other-host".into()),
            paired_server_url: Some("https://paired.other.example".into()),
            ..PersistedConfig::default()
        };
        let res2 = check_server_with_persisted(target_url, &other_origin_persisted).await;
        assert!(res2.ok);

        let heads = server.await.unwrap();
        assert_eq!(heads.len(), 6);
        assert!(heads[0].starts_with("GET /api/health HTTP/"));
        assert!(heads[1].starts_with("GET /api/capabilities HTTP/"));
        assert!(heads[2].starts_with("GET /api/sessions HTTP/"));
        for head in &heads[0..3] {
            assert!(head
                .lines()
                .any(|l| l.eq_ignore_ascii_case("authorization: Bearer tok-xyz")));
        }
        for head in &heads[3..6] {
            assert!(
                !head.to_ascii_lowercase().contains("authorization:"),
                "cross-origin check_server leaked Authorization header:\n{head}"
            );
        }
    }

    #[tokio::test]
    async fn pair_desktop_binds_token_to_paired_server_url_hides_it_and_preserves_on_error() {
        let cfg_path = unique_test_config_path("pair");
        let dir = cfg_path.parent().unwrap().to_path_buf();

        // Seed an existing device preference so we verify pairing preserves non-auth settings.
        let initial = DesktopConfig {
            mic_device: Some("Studio Mic".into()),
            ..DesktopConfig::default()
        };
        settings::save_preferences_to(&cfg_path, &initial).unwrap();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            // 1. Successful pairing response returning a secret Bearer token.
            let (sock1, _) = listener.accept().await.unwrap();
            let req1 = read_http_request(&sock1).await;
            write_http_json(
                &sock1,
                "200 OK",
                r#"{"role":"desktop","session_id":null,"token":"secret-pair-token-77","device_id":"dev-42"}"#,
            )
            .await;

            // 2. Rejected pairing attempt (401) must NOT overwrite stored credentials.
            let (sock2, _) = listener.accept().await.unwrap();
            let req2 = read_http_request(&sock2).await;
            write_http_json(
                &sock2,
                "401 Unauthorized",
                r#"{"detail":"Invalid or expired pairing code"}"#,
            )
            .await;

            (req1, req2)
        });

        let server_url = format!("http://127.0.0.1:{port}/");
        let result = pair_desktop_to(&cfg_path, server_url.clone(), "  CODE-1234  ".into())
            .await
            .unwrap();
        assert_eq!(
            result,
            DesktopPairResult {
                role: "desktop".into(),
                session_id: None,
                device_id: Some("dev-42".into()),
                paired: true,
            }
        );

        // Verify the JSON returned to WebView never contains the raw token or a "token" key.
        let serialized = serde_json::to_value(&result).unwrap();
        assert!(serialized.get("token").is_none());
        assert!(!serialized.to_string().contains("secret-pair-token-77"));

        // Verify token, server_url, and paired_server_url were persisted natively (0600 on Unix).
        let persisted = settings::load_persisted_config_from(&cfg_path).unwrap();
        let expected_url = format!("http://127.0.0.1:{port}");
        assert_eq!(persisted.server_url, expected_url);
        assert_eq!(
            persisted.paired_server_url.as_deref(),
            Some(expected_url.as_str())
        );
        assert_eq!(
            persisted.auth_token.as_deref(),
            Some("secret-pair-token-77")
        );
        assert_eq!(persisted.mic_device.as_deref(), Some("Studio Mic"));

        let webview_cfg = persisted.to_webview_config();
        assert!(webview_cfg.has_auth_token);
        assert_eq!(
            webview_cfg.paired_server_url.as_deref(),
            Some(expected_url.as_str())
        );
        assert!(serde_json::to_value(&webview_cfg)
            .unwrap()
            .get("auth_token")
            .is_none());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&cfg_path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        // Failed pairing returns user-facing detail without mutating stored credentials.
        let err = pair_desktop_to(&cfg_path, server_url, "EXPIRED-CODE".into())
            .await
            .unwrap_err();
        assert!(
            err.contains("Invalid or expired pairing code"),
            "unexpected pair error: {err}"
        );
        let after_err = settings::load_persisted_config_from(&cfg_path).unwrap();
        assert_eq!(
            after_err.auth_token.as_deref(),
            Some("secret-pair-token-77")
        );
        assert_eq!(
            after_err.paired_server_url.as_deref(),
            Some(expected_url.as_str())
        );

        // Blank code fails before hitting network.
        assert!(
            pair_desktop_to(&cfg_path, format!("http://127.0.0.1:{port}"), "   ".into())
                .await
                .is_err()
        );

        let ((head1, body1), (head2, body2)) = server.await.unwrap();
        assert!(head1.starts_with("POST /api/pair HTTP/"));
        assert!(
            !head1.to_ascii_lowercase().contains("authorization:"),
            "POST /api/pair must not send prior Authorization header:\n{head1}"
        );
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&body1).unwrap(),
            serde_json::json!({ "code": "CODE-1234" })
        );
        assert!(head2.starts_with("POST /api/pair HTTP/"));
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&body2).unwrap(),
            serde_json::json!({ "code": "EXPIRED-CODE" })
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn server_request_sends_bearer_only_to_paired_origin() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (sock1, _) = listener.accept().await.unwrap();
            let req1 = read_http_request(&sock1).await;
            write_http_json(&sock1, "201 Created", r#"{"session_id":"call-abc"}"#).await;

            let (sock2, _) = listener.accept().await.unwrap();
            let req2 = read_http_request(&sock2).await;
            write_http_json(
                &sock2,
                "200 OK",
                r#"{"diagnostics":false,"tracks":{},"markers":[]}"#,
            )
            .await;

            (req1, req2)
        });

        let url = format!("http://127.0.0.1:{port}");
        let matching_persisted = PersistedConfig {
            auth_token: Some("stored-bearer-1".into()),
            paired_server_url: Some(url.clone()),
            ..PersistedConfig::default()
        };
        let created = server_request_with_persisted(
            url.clone(),
            &matching_persisted,
            "POST".into(),
            "/api/sessions".into(),
            Some(serde_json::json!({ "session_id": "call-abc", "diagnostics": false })),
        )
        .await
        .unwrap();
        assert_eq!(created.status, 201);
        assert!(created.ok);
        assert_eq!(
            created.body,
            Some(serde_json::json!({ "session_id": "call-abc" }))
        );
        assert_eq!(created.text, r#"{"session_id":"call-abc"}"#);

        // Request to a different origin than paired_server_url must NOT send Authorization.
        let mismatched_persisted = PersistedConfig {
            auth_token: Some("secret-other-server".into()),
            paired_server_url: Some(format!("http://127.0.0.1:{}", port.wrapping_add(1))),
            ..PersistedConfig::default()
        };
        let quality = server_request_with_persisted(
            url,
            &mismatched_persisted,
            "GET".into(),
            "/api/sessions/call-abc/quality".into(),
            None,
        )
        .await
        .unwrap();
        assert_eq!(quality.status, 200);
        assert!(quality.ok);
        assert_eq!(
            quality.body.as_ref().and_then(|v| v.get("diagnostics")),
            Some(&serde_json::json!(false))
        );

        let ((head1, body1), (head2, _)) = server.await.unwrap();
        assert!(head1.starts_with("POST /api/sessions HTTP/"));
        assert!(head1
            .lines()
            .any(|l| l.eq_ignore_ascii_case("authorization: Bearer stored-bearer-1")));
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&body1).unwrap(),
            serde_json::json!({ "session_id": "call-abc", "diagnostics": false })
        );
        assert!(head2.starts_with("GET /api/sessions/call-abc/quality HTTP/"));
        assert!(
            !head2.to_ascii_lowercase().contains("authorization:"),
            "cross-origin server_request leaked Authorization header:\n{head2}"
        );
    }

    #[test]
    fn event_subscription_and_capture_options_bind_token_strictly_by_origin() {
        let persisted = PersistedConfig {
            auth_token: Some("tok-origin".into()),
            paired_server_url: Some("http://127.0.0.1:80".into()),
            ..PersistedConfig::default()
        };

        let matched_ep =
            build_session_event_endpoint("http://127.0.0.1/sub", "call-1", &persisted).unwrap();
        assert_eq!(matched_ep.auth_token(), Some("tok-origin"));

        let mismatched_ep =
            build_session_event_endpoint("http://127.0.0.1:8765", "call-1", &persisted).unwrap();
        assert_eq!(mismatched_ep.auth_token(), None);

        let matched_cfg = DesktopConfig {
            server_url: "http://127.0.0.1".into(),
            session_id: "call-1".into(),
            ..DesktopConfig::default()
        };
        let (_, matched_opts) =
            build_capture_options_with_persisted(&matched_cfg, &persisted).unwrap();
        assert_eq!(matched_opts.auth_token.as_deref(), Some("tok-origin"));

        let mismatched_cfg = DesktopConfig {
            server_url: "https://127.0.0.1".into(),
            session_id: "call-1".into(),
            ..DesktopConfig::default()
        };
        let (_, mismatched_opts) =
            build_capture_options_with_persisted(&mismatched_cfg, &persisted).unwrap();
        assert_eq!(mismatched_opts.auth_token, None);
    }

    #[tokio::test]
    async fn finish_session_posts_bearer_only_for_matching_origin_and_returns_snapshot_on_200() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (sock1, _) = listener.accept().await.unwrap();
            let req1 = read_http_request(&sock1).await;
            write_http_json(
                &sock1,
                "200 OK",
                r#"{"session_id":"call-9","status":"finished","last_seq":12,"segments":[]}"#,
            )
            .await;

            let (sock2, _) = listener.accept().await.unwrap();
            let req2 = read_http_request(&sock2).await;
            write_http_json(&sock2, "404 Not Found", r#"{"detail":"missing"}"#).await;

            (req1, req2)
        });

        let url = format!("http://127.0.0.1:{port}");
        let matching = PersistedConfig {
            auth_token: Some("tok-finish".into()),
            paired_server_url: Some(url.clone()),
            ..PersistedConfig::default()
        };
        let snap = finish_session_with_persisted(&url, "call-9", &matching)
            .await
            .expect("200 OK finish should yield final snapshot");
        assert_eq!(snap["session_id"], "call-9");
        assert_eq!(snap["status"], "finished");
        assert_eq!(snap["last_seq"], 12);

        let mismatched = PersistedConfig {
            auth_token: Some("tok-other-host".into()),
            paired_server_url: Some("https://other.example".into()),
            ..PersistedConfig::default()
        };
        let missing = finish_session_with_persisted(&url, "call-missing", &mismatched).await;
        assert!(missing.is_none());

        let ((head1, _), (head2, _)) = server.await.unwrap();
        assert!(head1.starts_with("POST /api/sessions/call-9/finish HTTP/"));
        assert!(head1
            .lines()
            .any(|l| l.eq_ignore_ascii_case("authorization: Bearer tok-finish")));
        assert!(head2.starts_with("POST /api/sessions/call-missing/finish HTTP/"));
        assert!(
            !head2.to_ascii_lowercase().contains("authorization:"),
            "cross-origin finish_session leaked Authorization header:\n{head2}"
        );
    }

    #[test]
    fn raw_event_msg_maps_verbatim_to_host_bridge_ipc_events_and_payloads() {
        let snap_val = serde_json::json!({
            "session_id": "call-1",
            "status": "running",
            "last_seq": 5,
            "speakers": {},
            "segments": [],
            "states": {},
            "cards": [],
        });
        let (name, payload) = map_raw_event_to_ipc(RawEventMsg::Snapshot {
            snapshot: snap_val.clone(),
        });
        assert_eq!(name, "sidear://session-snapshot");
        assert_eq!(payload, snap_val);

        let ev_val = serde_json::json!({
            "seq": 6,
            "ts": 1700000000.0,
            "session_id": "call-1",
            "type": "transcript.final",
            "source": "asr",
            "payload": { "seg_id": "sys_1", "text": "hello" },
        });
        let (name, payload) = map_raw_event_to_ipc(RawEventMsg::Event {
            event: ev_val.clone(),
        });
        assert_eq!(name, "sidear://session-event");
        assert_eq!(payload, ev_val);

        for kind in [
            "connecting",
            "ws",
            "sse",
            "reconnecting",
            "error",
            "not_found",
            "auth_required",
            "forbidden",
        ] {
            let (name, payload) = map_raw_event_to_ipc(RawEventMsg::Transport {
                status: kind.to_string(),
                detail: format!("detail-{kind}"),
            });
            assert_eq!(name, "sidear://session-transport");
            // Must emit `{ kind, detail }` directly (matching web/src/lib/hostBridge.ts unwrapTransportPayload),
            // never the tagged enum `{ kind: "transport", status, detail }`!
            assert_eq!(
                payload,
                serde_json::json!({
                    "kind": kind,
                    "detail": format!("detail-{kind}"),
                })
            );
            assert!(payload.get("status").is_none());
        }
    }

    #[tokio::test]
    async fn atomic_event_sub_replace_and_generation_guard_block_stale_frames() {
        let state = HostState::new(&DesktopConfig::default());
        let emitted: Arc<StdMutex<Vec<(&'static str, serde_json::Value)>>> =
            Arc::new(StdMutex::new(Vec::new()));

        let (tx1_slot_tx, tx1_slot_rx) = tokio::sync::oneshot::channel();
        let (cancel1_slot_tx, cancel1_slot_rx) = tokio::sync::oneshot::channel();
        let emitted1 = Arc::clone(&emitted);
        let gen1 = replace_event_sub_inner(
            &state,
            move |tx, cancel| {
                let _ = tx1_slot_tx.send(tx);
                let _ = cancel1_slot_tx.send(cancel.clone());
                tokio::spawn(async move {
                    cancel.cancelled().await;
                })
            },
            move |name, payload| {
                emitted1.lock().unwrap().push((name, payload));
                Ok(())
            },
        )
        .await;
        assert_eq!(gen1, 1);

        let tx1 = tx1_slot_rx.await.unwrap();
        let cancel1 = cancel1_slot_rx.await.unwrap();
        tx1.send(RawEventMsg::Transport {
            status: "ws".into(),
            detail: "sub-1".into(),
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(emitted.lock().unwrap().len(), 1);

        // Replace atomically with subscription #2; subscription #1 must be cancelled and joined.
        let (tx2_slot_tx, tx2_slot_rx) = tokio::sync::oneshot::channel();
        let emitted2 = Arc::clone(&emitted);
        let gen2 = replace_event_sub_inner(
            &state,
            move |tx, cancel| {
                let _ = tx2_slot_tx.send(tx);
                tokio::spawn(async move {
                    cancel.cancelled().await;
                })
            },
            move |name, payload| {
                emitted2.lock().unwrap().push((name, payload));
                Ok(())
            },
        )
        .await;
        assert_eq!(gen2, 2);
        assert!(cancel1.is_cancelled());

        // Even a stale forwarder holding an uncancelled token for gen 1 cannot emit after gen 2 starts.
        let stale_emitted = Arc::clone(&emitted);
        let (stale_tx, stale_rx) = mpsc::channel(4);
        stale_tx
            .send(RawEventMsg::Transport {
                status: "error".into(),
                detail: "stale-gen-1".into(),
            })
            .await
            .unwrap();
        drop(stale_tx);
        run_event_forwarder(
            stale_rx,
            CancellationToken::new(),
            Arc::clone(&state.event_gen),
            gen1,
            move |name, payload| {
                stale_emitted.lock().unwrap().push((name, payload));
                Ok(())
            },
        )
        .await;

        // Current gen 2 events emit normally.
        let tx2 = tx2_slot_rx.await.unwrap();
        tx2.send(RawEventMsg::Transport {
            status: "ws".into(),
            detail: "sub-2".into(),
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;

        // Unsubscribe bumps generation and tears down gen 2 cleanly.
        unsubscribe_session_events_inner(&state).await;
        assert_eq!(state.event_gen.load(Ordering::Acquire), 3);
        assert!(state.events.lock().await.is_none());

        let log = emitted.lock().unwrap();
        assert_eq!(log.len(), 2);
        assert_eq!(log[0].0, EVENT_SESSION_TRANSPORT);
        assert_eq!(log[0].1["detail"], "sub-1");
        assert_eq!(log[1].0, EVENT_SESSION_TRANSPORT);
        assert_eq!(log[1].1["detail"], "sub-2");
    }

    #[tokio::test]
    async fn unsubscribe_session_events_cancels_and_joins_active_tasks() {
        let state = HostState::new(&DesktopConfig::default());
        let cancel = CancellationToken::new();
        let sub_cancel = cancel.clone();
        let fwd_cancel = cancel.clone();
        let subscriber = tokio::spawn(async move {
            sub_cancel.cancelled().await;
        });
        let forwarder = tokio::spawn(async move {
            fwd_cancel.cancelled().await;
        });
        {
            let mut guard = state.events.lock().await;
            *guard = Some(ActiveEventSub {
                cancel: cancel.clone(),
                subscriber,
                forwarder,
            });
        }

        let gen_before = state.event_gen.load(Ordering::Acquire);
        unsubscribe_session_events_inner(&state).await;
        assert!(cancel.is_cancelled());
        assert!(state.events.lock().await.is_none());
        assert!(state.event_gen.load(Ordering::Acquire) > gen_before);
    }
}
