//! Sidear L0 HTTP/WS wire protocol client over one unified WS reconnect/keepalive loop.

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use futures_util::{stream, Sink, SinkExt, Stream, StreamExt};
use reqwest::header::{HeaderValue as ReqwestHeaderValue, AUTHORIZATION as REQWEST_AUTHORIZATION};
use reqwest::{StatusCode, Url};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::header::{
    HeaderValue as WsHeaderValue, AUTHORIZATION as WS_AUTHORIZATION,
};
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

const INITIAL_BACKOFF: Duration = Duration::from_millis(200);
const MAX_BACKOFF: Duration = Duration::from_secs(3);
const REJECT_MIN_BACKOFF: Duration = Duration::from_millis(500);
const REJECT_MAX_BACKOFF: Duration = Duration::from_secs(5);
const STABLE_CONN_THRESHOLD: Duration = Duration::from_secs(2);
const WS_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const WS_SEND_TIMEOUT: Duration = Duration::from_secs(5);
const WS_CLOSE_TIMEOUT: Duration = Duration::from_secs(1);
const EOS_SEND_TIMEOUT: Duration = Duration::from_millis(500);
const WS_PING_INTERVAL: Duration = Duration::from_secs(20);
const MEDIA_CHUNK_TIMEOUT: Duration = Duration::from_secs(15);
const HTTP_RAW_DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);
const HTTP_FINISH_TIMEOUT: Duration = Duration::from_secs(15);
const SNAPSHOT_FETCH_TIMEOUT: Duration = Duration::from_secs(5);

/// Current Unix epoch time in seconds.
pub fn now_epoch_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// Audio track semantic/privacy role matching Sidear `TrackRole`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrackRole {
    Ambient,
    Query,
}

impl TrackRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ambient => "ambient",
            Self::Query => "query",
        }
    }
}

/// Serialize Sidear's persistent-WS EOS control frame (`{"type":"eos"}`).
pub fn eos_control_json() -> String {
    r#"{"type":"eos"}"#.to_string()
}

/// Normalized Sidear server endpoint and target session backed by `reqwest::Url`.
#[derive(Clone, PartialEq, Eq)]
pub struct ServerEndpoint {
    base: Url,
    session: String,
    auth_token: Option<String>,
}

impl fmt::Debug for ServerEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerEndpoint")
            .field("base", &self.base.as_str())
            .field("session", &self.session)
            .field(
                "auth_token",
                &self.auth_token.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

impl ServerEndpoint {
    pub fn new(server: &str, session: &str) -> Result<Self, String> {
        let raw = server.trim();
        let mut url = Url::parse(raw).map_err(|e| format!("invalid server URL {raw:?}: {e}"))?;
        let http_scheme = match url.scheme() {
            "http" | "ws" => "http",
            "https" | "wss" => "https",
            other => return Err(format!("unsupported server URL scheme {other:?}")),
        };
        if !url.username().is_empty() || url.password().is_some() {
            return Err(format!("server URL must not contain credentials: {raw:?}"));
        }
        if url.host_str().is_none_or(str::is_empty) {
            return Err(format!("server URL missing host: {raw:?}"));
        }
        let sid = session.trim();
        if sid.is_empty() {
            return Err("session ID must be non-empty".to_string());
        }
        let _ = url.set_scheme(http_scheme);
        url.set_query(None);
        url.set_fragment(None);
        let clean = url.path().trim_end_matches('/').to_string();
        url.set_path(&clean);
        Ok(Self {
            base: url,
            session: sid.to_string(),
            auth_token: None,
        })
    }

    /// Attach an optional Bearer auth token (trimmed; empty strings clear the token).
    pub fn with_auth_token(mut self, token: Option<String>) -> Self {
        self.auth_token = opt_trimmed(token);
        self
    }

    pub fn auth_token(&self) -> Option<&str> {
        self.auth_token.as_deref()
    }

    pub fn server_url(&self) -> &str {
        self.base.as_str().trim_end_matches('/')
    }

    pub fn session_id(&self) -> &str {
        &self.session
    }

    fn api_url(&self, segments: &[&str]) -> String {
        let mut url = self.base.clone();
        if let Ok(mut p) = url.path_segments_mut() {
            p.pop_if_empty();
            p.push("api");
            p.extend(segments);
        }
        url.into()
    }

    fn url_for(&self, ws: bool, tail: &[&str], query: &[(&str, &str)]) -> String {
        let mut url = self.base.clone();
        if ws {
            let _ = url.set_scheme(if url.scheme() == "https" { "wss" } else { "ws" });
        }
        if let Ok(mut p) = url.path_segments_mut() {
            p.pop_if_empty();
            p.extend([if ws { "ws" } else { "api" }, "sessions", &self.session]);
            p.extend(tail);
        }
        if !query.is_empty() {
            let mut pairs = url.query_pairs_mut();
            for &(k, v) in query {
                pairs.append_pair(k, v);
            }
        }
        url.into()
    }

    pub fn health_url(&self) -> String {
        self.api_url(&["health"])
    }

    pub fn capabilities_url(&self) -> String {
        self.api_url(&["capabilities"])
    }

    pub fn sessions_url(&self) -> String {
        self.api_url(&["sessions"])
    }

    pub fn session_url(&self) -> String {
        self.url_for(false, &[], &[])
    }

    fn finish_session_url_parsed(&self) -> Url {
        let mut url = self.base.clone();
        if let Ok(mut p) = url.path_segments_mut() {
            p.pop_if_empty();
            p.extend(["api", "sessions", &self.session, "finish"]);
        }
        url
    }

    pub fn finish_session_url(&self) -> String {
        self.finish_session_url_parsed().into()
    }

    /// Validate a server-relative API path (`/...`) and resolve it safely against `self.base`,
    /// preserving any base path prefix while rejecting scheme/host/CRLF/traversal smuggling.
    pub fn resolve_path_url(&self, path: &str) -> Result<Url, String> {
        if path.is_empty() || !path.starts_with('/') {
            return Err(format!("invalid API path {path:?}: must start with '/'"));
        }
        if path.starts_with("//") {
            return Err(format!(
                "invalid API path {path:?}: must not start with '//'"
            ));
        }
        if path.bytes().any(|b| b < 0x20 || b == 0x7f) {
            return Err("invalid API path: control characters are not allowed".to_string());
        }
        if path.contains("://") || path.contains('@') || path.contains('\\') || path.contains('#') {
            return Err(format!(
                "invalid API path {path:?}: scheme, host, or fragment smuggling is not allowed"
            ));
        }
        let (raw_path, raw_query) = match path.split_once('?') {
            Some((p, q)) => (p, Some(q)),
            None => (path, None),
        };
        for seg in raw_path.split('/') {
            let lower = seg.to_ascii_lowercase();
            if seg == ".." || lower == ".%2e" || lower == "%2e." || lower.contains("%2e%2e") {
                return Err(format!(
                    "invalid API path {path:?}: path traversal segment is not allowed"
                ));
            }
        }
        let base_prefix = self.base.path().trim_end_matches('/');
        let combined_path = format!("{base_prefix}{raw_path}");
        let mut url = self.base.clone();
        url.set_path(&combined_path);
        url.set_query(raw_query);
        url.set_fragment(None);
        if url.scheme() != self.base.scheme()
            || url.host() != self.base.host()
            || url.port() != self.base.port()
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err(format!(
                "invalid API path {path:?}: resolved URL escaped server origin"
            ));
        }
        if !base_prefix.is_empty()
            && url.path() != base_prefix
            && !url.path().starts_with(&format!("{base_prefix}/"))
        {
            return Err(format!(
                "invalid API path {path:?}: resolved URL escaped server base path"
            ));
        }
        Ok(url)
    }

    pub fn audio_ws_url(&self, track: &str, role: TrackRole, sample_rate: u32) -> String {
        let sr = sample_rate.to_string();
        self.url_for(
            true,
            &["audio", track.trim()],
            &[("role", role.as_str()), ("sample_rate", &sr)],
        )
    }

    pub fn events_ws_url(&self, since_seq: Option<u64>) -> String {
        match since_seq {
            Some(n) => {
                let s = n.to_string();
                self.url_for(true, &["events"], &[("since_seq", &s)])
            }
            None => self.url_for(true, &["events"], &[]),
        }
    }

    pub fn snapshot_url(&self) -> String {
        self.url_for(false, &["snapshot"], &[])
    }

    pub fn media_url(&self, media_id: &str) -> String {
        self.url_for(false, &["media", media_id.trim()], &[])
    }

    pub fn media_stop_url(&self) -> String {
        self.url_for(false, &["media", "stop"], &[])
    }

    pub fn cards_url(&self) -> String {
        self.url_for(false, &["cards"], &[])
    }
}

/// Native CLI/desktop WS request (omits `Origin` so proxies do not trigger browser CSWSH `1008`,
/// and attaches `Authorization: Bearer <token>` when configured).
fn build_ws_request(
    endpoint: &ServerEndpoint,
    url: &str,
) -> Result<tokio_tungstenite::tungstenite::http::Request<()>, String> {
    let mut req = url
        .into_client_request()
        .map_err(|e| format!("invalid WS URL {url:?}: {e}"))?;
    if let Some(token) = endpoint.auth_token() {
        let mut val = WsHeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|_| "invalid characters in auth token".to_string())?;
        val.set_sensitive(true);
        req.headers_mut().insert(WS_AUTHORIZATION, val);
    }
    Ok(req)
}

#[derive(Debug, Clone)]
struct BackoffState {
    delay: Duration,
}

impl BackoffState {
    fn new() -> Self {
        Self {
            delay: INITIAL_BACKOFF,
        }
    }

    fn on_connect_err(&mut self) -> Duration {
        let wait = self.delay;
        self.delay = (self.delay * 2).min(MAX_BACKOFF);
        wait
    }

    fn on_disconnect(&mut self, uptime: Duration, saw_data: bool, code: Option<u16>) -> Duration {
        if matches!(code, Some(4404 | 1008)) {
            let wait = self.delay.max(REJECT_MIN_BACKOFF);
            self.delay = (wait * 2).min(REJECT_MAX_BACKOFF);
            return wait;
        }
        if uptime >= STABLE_CONN_THRESHOLD || saw_data {
            self.delay = INITIAL_BACKOFF;
        }
        let wait = self.delay;
        self.delay = (self.delay * 2).min(MAX_BACKOFF);
        wait
    }
}

/// Parse RFC 7231 IMF-fixdate (`"Sun, 06 Nov 1994 08:49:37 GMT"`) into Unix epoch seconds.
pub fn parse_http_date(header: &str) -> Option<f64> {
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let p: Vec<&str> = header.split_whitespace().collect();
    if p.len() != 6 || !p[5].eq_ignore_ascii_case("GMT") {
        return None;
    }
    let day: i64 = p[1].parse().ok()?;
    let month = MONTHS.iter().position(|&m| m == p[2])? as i64 + 1;
    let year: i64 = p[3].parse().ok()?;
    let hms: Vec<i64> = p[4]
        .split(':')
        .map(|s| s.parse().ok())
        .collect::<Option<_>>()?;
    if hms.len() != 3
        || !(1..=31).contains(&day)
        || !(1970..=9999).contains(&year)
        || !(0..=23).contains(&hms[0])
        || !(0..=59).contains(&hms[1])
        || !(0..=60).contains(&hms[2])
    {
        return None;
    }
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    let days = era * 146_097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719_468;
    Some((days * 86_400 + hms[0] * 3_600 + hms[1] * 60 + hms[2]) as f64)
}

/// Estimate `server_clock - client_clock` from HTTP `Date` (`0.0` when within `1.5s`).
pub fn estimate_clock_offset(date_header: &str, local_now: f64) -> Option<f64> {
    let raw = parse_http_date(date_header)? + 0.5 - local_now;
    Some(if raw.abs() > 1.5 { raw } else { 0.0 })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaAction {
    Play,
    Stop,
}

/// Strongly-typed `media.out` control event parsed from Sidear's event stream.
#[derive(Debug, Clone, PartialEq)]
pub struct MediaOutEvent {
    pub media_id: String,
    pub action: MediaAction,
    pub channel: String,
    pub priority: i32,
    pub replace_key: Option<String>,
    pub interrupt: bool,
    pub mime: Option<String>,
    pub sample_rate: Option<u32>,
    pub ttl_sec: Option<f64>,
    pub ts: f64,
}

impl MediaOutEvent {
    pub fn is_expired(&self, now_secs: f64) -> bool {
        self.ttl_sec
            .is_some_and(|ttl| !ttl.is_finite() || ttl <= 0.0 || self.ts + ttl <= now_secs)
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct RawEnvelope {
    seq: u64,
    ts: Option<f64>,
    #[serde(rename = "type")]
    event_type: String,
    payload: serde_json::Value,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct RawMediaPayload {
    media_id: Option<String>,
    action: Option<String>,
    channel: Option<String>,
    priority: Option<i32>,
    replace_key: Option<String>,
    interrupt: Option<bool>,
    mime: Option<String>,
    sample_rate: Option<u32>,
    ttl_sec: Option<f64>,
    ts: Option<f64>,
}

fn opt_trimmed(v: Option<String>) -> Option<String> {
    v.and_then(|s| (!s.trim().is_empty()).then(|| s.trim().to_string()))
}

fn normalize_ts(raw: Option<f64>) -> Option<f64> {
    raw.filter(|t| t.is_finite() && *t > 0.0)
        .map(|t| if t >= 1e12 { t / 1000.0 } else { t })
}

/// Parse a Sidear WS event JSON frame, adjusting server timestamps by `clock_offset_secs`.
pub fn parse_event_frame(
    raw: &str,
    now_secs: f64,
    clock_offset_secs: f64,
) -> Result<(u64, Option<f64>, Option<MediaOutEvent>), serde_json::Error> {
    let env: RawEnvelope = serde_json::from_str(raw)?;
    let env_ts = normalize_ts(env.ts);
    if env.event_type != "media.out" {
        return Ok((env.seq, env_ts, None));
    }
    let p: RawMediaPayload = serde_json::from_value(env.payload)?;
    let action = match opt_trimmed(p.action).as_deref().unwrap_or("play") {
        "play" => MediaAction::Play,
        "stop" => MediaAction::Stop,
        _ => return Ok((env.seq, env_ts, None)),
    };
    let channel = match action {
        MediaAction::Play => opt_trimmed(p.channel).unwrap_or_else(|| "default".to_string()),
        MediaAction::Stop => opt_trimmed(p.channel).unwrap_or_default(),
    };
    let ts = normalize_ts(p.ts.or(env.ts))
        .map(|t| t - clock_offset_secs)
        .unwrap_or(now_secs);
    Ok((
        env.seq,
        env_ts,
        Some(MediaOutEvent {
            media_id: opt_trimmed(p.media_id).unwrap_or_default(),
            action,
            channel,
            priority: p.priority.unwrap_or(0),
            replace_key: opt_trimmed(p.replace_key),
            interrupt: p.interrupt.unwrap_or(false),
            mime: opt_trimmed(p.mime),
            sample_rate: p.sample_rate.filter(|&sr| sr > 0),
            ttl_sec: p.ttl_sec,
            ts,
        }),
    ))
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum UploadMsg {
    Pcm(Bytes),
    Eos,
}

/// Auto-reconnecting audio WS uploader for binary PCM16LE frames and persistent JSON `eos`.
#[derive(Clone)]
pub struct AudioUploader {
    tx: mpsc::Sender<UploadMsg>,
    track: Arc<str>,
    cancel: CancellationToken,
}

impl AudioUploader {
    pub fn spawn(
        endpoint: ServerEndpoint,
        track: impl Into<String>,
        role: TrackRole,
        sample_rate: u32,
        cancel: CancellationToken,
    ) -> (Self, JoinHandle<()>) {
        let track_name = track.into();
        let (tx, rx) = mpsc::channel(64);
        let mode = WsMode::Audio {
            track: track_name.clone(),
            role,
            sample_rate,
            rx,
            eos_text: eos_control_json(),
        };
        (
            Self {
                tx,
                track: Arc::from(track_name),
                cancel: cancel.clone(),
            },
            tokio::spawn(run_ws_loop(endpoint, mode, cancel)),
        )
    }

    #[cfg(test)]
    pub(crate) fn test_pair() -> (Self, mpsc::Receiver<UploadMsg>) {
        Self::test_pair_with(64, CancellationToken::new())
    }

    #[cfg(test)]
    pub(crate) fn test_pair_with(
        capacity: usize,
        cancel: CancellationToken,
    ) -> (Self, mpsc::Receiver<UploadMsg>) {
        let (tx, rx) = mpsc::channel(capacity);
        (
            Self {
                tx,
                track: Arc::from("test"),
                cancel,
            },
            rx,
        )
    }

    pub fn try_send_pcm(&self, pcm: Bytes) -> bool {
        pcm.is_empty() || self.tx.try_send(UploadMsg::Pcm(pcm)).is_ok()
    }

    /// Enqueue a persistent WS `eos` frame with a bounded timeout so a stalled uploader
    /// can never deadlock `run_mic_router`.
    pub async fn send_eos(&self) {
        let _ = self.send_eos_with_timeout(EOS_SEND_TIMEOUT).await;
    }

    async fn send_eos_with_timeout(&self, timeout: Duration) -> bool {
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => false,
            res = tokio::time::timeout(timeout, self.tx.send(UploadMsg::Eos)) => match res {
                Ok(Ok(())) => true,
                Ok(Err(_)) => {
                    debug!(track = %self.track, "audio uploader closed; dropping EOS");
                    false
                }
                Err(_) => {
                    warn!(
                        track = %self.track,
                        timeout_ms = timeout.as_millis() as u64,
                        "audio uploader channel full/stalled; dropping PTT EOS after timeout"
                    );
                    false
                }
            },
        }
    }
}

/// Auto-reconnecting Sidear event subscriber forwarding parsed `media.out` events.
pub struct EventSubscriber;

impl EventSubscriber {
    pub fn spawn(
        endpoint: ServerEndpoint,
        client: MediaClient,
        media_tx: mpsc::Sender<MediaOutEvent>,
        cancel: CancellationToken,
    ) -> JoinHandle<()> {
        let mode = WsMode::Events {
            client,
            media_tx,
            last_seq: 0,
            seeded: false,
            clock_offset: 0.0,
            has_http_date: false,
        };
        tokio::spawn(run_ws_loop(endpoint, mode, cancel))
    }
}

/// Native Bearer-authenticated session messages emitted by `RawEventSubscriber`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RawEventMsg {
    Snapshot { snapshot: serde_json::Value },
    Event { event: serde_json::Value },
    Transport { status: String, detail: String },
}

/// Auto-reconnecting, Bearer-authenticated raw session subscriber (`snapshot -> events WS`).
pub struct RawEventSubscriber;

impl RawEventSubscriber {
    pub fn spawn(
        endpoint: ServerEndpoint,
        client: MediaClient,
        tx: mpsc::Sender<RawEventMsg>,
        cancel: CancellationToken,
    ) -> JoinHandle<()> {
        let mode = WsMode::RawEvents {
            client,
            tx,
            last_seq: 0,
            attempt: 0,
        };
        tokio::spawn(run_ws_loop(endpoint, mode, cancel))
    }
}

enum WsMode {
    Audio {
        track: String,
        role: TrackRole,
        sample_rate: u32,
        rx: mpsc::Receiver<UploadMsg>,
        eos_text: String,
    },
    Events {
        client: MediaClient,
        media_tx: mpsc::Sender<MediaOutEvent>,
        last_seq: u64,
        seeded: bool,
        clock_offset: f64,
        has_http_date: bool,
    },
    RawEvents {
        client: MediaClient,
        tx: mpsc::Sender<RawEventMsg>,
        last_seq: u64,
        attempt: u64,
    },
}

fn reconcile_seq(last_seq: u64, seeded: bool, server_seq: Option<u64>) -> (u64, bool) {
    match server_seq {
        Some(s) if !seeded || s < last_seq => (s, true),
        _ => (last_seq, seeded),
    }
}

async fn send_raw_event(
    tx: &mpsc::Sender<RawEventMsg>,
    msg: RawEventMsg,
    cancel: &CancellationToken,
) -> bool {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => false,
        res = tx.send(msg) => res.is_ok(),
    }
}

async fn send_raw_transport(
    tx: &mpsc::Sender<RawEventMsg>,
    status: &str,
    detail: impl Into<String>,
    cancel: &CancellationToken,
) -> bool {
    send_raw_event(
        tx,
        RawEventMsg::Transport {
            status: status.to_string(),
            detail: detail.into(),
        },
        cancel,
    )
    .await
}

fn terminal_transport_for_code(code: u16) -> Option<(&'static str, &'static str)> {
    match code {
        401 => Some(("auth_required", "Authentication required (HTTP 401)")),
        403 => Some(("forbidden", "Access denied (HTTP 403)")),
        404 => Some(("not_found", "Session not found (HTTP 404)")),
        4401 => Some(("auth_required", "Authentication required (WS 4401)")),
        4403 => Some(("forbidden", "Access denied (WS 4403)")),
        4404 => Some(("not_found", "Session not found (WS 4404)")),
        _ => None,
    }
}

async fn close_ws_sink<S, E>(sink: &mut S)
where
    S: Sink<Message, Error = E> + Unpin,
    E: std::fmt::Display,
{
    let _ = send_ws_with_timeout(sink, Message::Close(None), WS_CLOSE_TIMEOUT).await;
    let _ = tokio::time::timeout(WS_CLOSE_TIMEOUT, sink.close()).await;
}

async fn recv_outbound(mode: &mut WsMode) -> Option<Message> {
    match mode {
        WsMode::Audio {
            track,
            rx,
            eos_text,
            ..
        } => match rx.recv().await {
            Some(UploadMsg::Pcm(pcm)) => Some(Message::Binary(pcm)),
            Some(UploadMsg::Eos) => {
                debug!(track = %track, "sending persistent WS eos");
                Some(Message::Text(eos_text.clone().into()))
            }
            None => None,
        },
        WsMode::Events { .. } | WsMode::RawEvents { .. } => std::future::pending().await,
    }
}

async fn wait_backoff(mode: &mut WsMode, delay: Duration, cancel: &CancellationToken) -> bool {
    let sleep = tokio::time::sleep(delay);
    tokio::pin!(sleep);
    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return false,
            _ = &mut sleep => return true,
            open = async {
                match mode {
                    WsMode::Audio { rx, .. } => rx.recv().await.is_some(),
                    WsMode::Events { .. } => std::future::pending::<bool>().await,
                    WsMode::RawEvents { tx, .. } => {
                        tx.closed().await;
                        false
                    }
                }
            } => if !open { return false; },
        }
    }
}

struct WsConnectError {
    message: String,
    http_status: Option<u16>,
}

type WsConnectResult = Result<
    (
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        tokio_tungstenite::tungstenite::http::Response<Option<Vec<u8>>>,
    ),
    WsConnectError,
>;

async fn connect_ws_with_timeout(
    req: tokio_tungstenite::tungstenite::http::Request<()>,
    timeout: Duration,
) -> WsConnectResult {
    match tokio::time::timeout(timeout, connect_async(req)).await {
        Ok(Ok(pair)) => Ok(pair),
        Ok(Err(err)) => {
            let http_status = match &err {
                tokio_tungstenite::tungstenite::Error::Http(resp) => Some(resp.status().as_u16()),
                _ => None,
            };
            Err(WsConnectError {
                message: err.to_string(),
                http_status,
            })
        }
        Err(_) => Err(WsConnectError {
            message: format!("WS connect timed out after {}ms", timeout.as_millis()),
            http_status: None,
        }),
    }
}

async fn send_ws_with_timeout<S, E>(
    sink: &mut S,
    frame: Message,
    timeout: Duration,
) -> Result<(), String>
where
    S: Sink<Message, Error = E> + Unpin,
    E: std::fmt::Display,
{
    match tokio::time::timeout(timeout, sink.send(frame)).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(err)) => Err(err.to_string()),
        Err(_) => Err(format!("WS send timed out after {}ms", timeout.as_millis())),
    }
}

/// Unified auto-reconnecting WS loop shared by `AudioUploader`, `EventSubscriber`, and `RawEventSubscriber`.
async fn run_ws_loop(endpoint: ServerEndpoint, mut mode: WsMode, cancel: CancellationToken) {
    let mut backoff = BackoffState::new();

    while !cancel.is_cancelled() {
        if let WsMode::Audio { rx, .. } = &mode {
            if rx.is_closed() && rx.is_empty() {
                return;
            }
        }
        let (label, url) = match &mut mode {
            WsMode::Audio {
                track,
                role,
                sample_rate,
                ..
            } => (
                track.clone(),
                endpoint.audio_ws_url(track, *role, *sample_rate),
            ),
            WsMode::Events {
                client,
                last_seq,
                seeded,
                ..
            } => {
                let srv_seq = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return,
                    s = client.fetch_last_seq() => s,
                };
                let (next_seq, next_seeded) = reconcile_seq(*last_seq, *seeded, srv_seq);
                if *seeded && next_seq < *last_seq {
                    info!(
                        prev_seq = *last_seq,
                        server_seq = next_seq,
                        "server restart; resetting cursor"
                    );
                }
                (*last_seq, *seeded) = (next_seq, next_seeded);
                (
                    "events".into(),
                    endpoint.events_ws_url((*last_seq > 0).then_some(*last_seq)),
                )
            }
            WsMode::RawEvents {
                client,
                tx,
                last_seq,
                attempt,
            } => {
                let (status, detail) = if *attempt == 0 {
                    ("connecting", "Connecting to Sidear session...")
                } else {
                    ("reconnecting", "Reconnecting to Sidear session...")
                };
                *attempt = attempt.saturating_add(1);
                if !send_raw_transport(tx, status, detail, &cancel).await {
                    return;
                }
                let snap_url = endpoint.snapshot_url();
                let fetched = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return,
                    res = client.fetch_snapshot_at(&snap_url) => res,
                };
                match fetched {
                    SnapshotFetch::Unauthorized => {
                        let _ = send_raw_transport(
                            tx,
                            "auth_required",
                            "Authentication required (HTTP 401)",
                            &cancel,
                        )
                        .await;
                        return;
                    }
                    SnapshotFetch::Forbidden => {
                        let _ = send_raw_transport(
                            tx,
                            "forbidden",
                            "Access denied (HTTP 403)",
                            &cancel,
                        )
                        .await;
                        return;
                    }
                    SnapshotFetch::NotFound => {
                        let _ = send_raw_transport(
                            tx,
                            "not_found",
                            "Session not found (HTTP 404)",
                            &cancel,
                        )
                        .await;
                        return;
                    }
                    SnapshotFetch::Error(err) => {
                        if !send_raw_transport(tx, "error", err.clone(), &cancel).await {
                            return;
                        }
                        let wait = backoff.on_connect_err();
                        warn!(
                            ws = "raw-events",
                            error = %err,
                            retry_ms = wait.as_millis() as u64,
                            "snapshot fetch failed"
                        );
                        if !wait_backoff(&mut mode, wait, &cancel).await {
                            return;
                        }
                        continue;
                    }
                    SnapshotFetch::Ok(snap) => {
                        *last_seq = snap
                            .get("last_seq")
                            .and_then(serde_json::Value::as_u64)
                            .unwrap_or(0);
                        let is_finished = snap.get("status").and_then(serde_json::Value::as_str)
                            == Some("finished");
                        if !send_raw_event(tx, RawEventMsg::Snapshot { snapshot: snap }, &cancel)
                            .await
                        {
                            return;
                        }
                        if is_finished {
                            let _ = send_raw_transport(tx, "ws", "Session finished", &cancel).await;
                            return;
                        }
                        ("raw-events".into(), endpoint.events_ws_url(Some(*last_seq)))
                    }
                }
            }
        };

        let req = match build_ws_request(&endpoint, &url) {
            Ok(req) => req,
            Err(err) => {
                warn!(ws = %label, error = %err, "failed to construct WS request");
                if let WsMode::RawEvents { tx, .. } = &mode {
                    let _ = send_raw_transport(tx, "error", err, &cancel).await;
                }
                return;
            }
        };
        let conn = tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            res = connect_ws_with_timeout(req, WS_CONNECT_TIMEOUT) => res,
        };
        let (ws_stream, resp) = match conn {
            Ok(pair) => pair,
            Err(err) => {
                if let WsMode::RawEvents { tx, .. } = &mode {
                    if let Some((status, detail)) =
                        err.http_status.and_then(terminal_transport_for_code)
                    {
                        let _ = send_raw_transport(tx, status, detail, &cancel).await;
                        return;
                    }
                    if !send_raw_transport(tx, "error", err.message.clone(), &cancel).await {
                        return;
                    }
                }
                let wait = backoff.on_connect_err();
                warn!(ws = %label, error = %err.message, retry_ms = wait.as_millis() as u64, "WS connect failed");
                if !wait_backoff(&mut mode, wait, &cancel).await {
                    return;
                }
                continue;
            }
        };

        let connected_at = Instant::now();
        let (mut sink, mut stream) = ws_stream.split();
        match &mut mode {
            WsMode::Events {
                clock_offset,
                has_http_date,
                last_seq,
                ..
            } => {
                if let Some(off) = resp
                    .headers()
                    .get("date")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|d| estimate_clock_offset(d, now_epoch_secs()))
                {
                    (*clock_offset, *has_http_date) = (off, true);
                }
                info!(ws = %label, since_seq = *last_seq, clock_offset = *clock_offset, "WS connected");
            }
            WsMode::RawEvents { tx, last_seq, .. } => {
                info!(ws = %label, since_seq = *last_seq, "WS connected");
                if !send_raw_transport(tx, "ws", "Live via native WebSocket", &cancel).await {
                    close_ws_sink(&mut sink).await;
                    return;
                }
            }
            WsMode::Audio { .. } => {
                info!(ws = %label, "WS connected");
            }
        }

        let mut ping = tokio::time::interval(WS_PING_INTERVAL);
        ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
        ping.tick().await;
        let (mut awaiting_pong, mut saw_data, mut close_code) = (false, false, None);

        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    close_ws_sink(&mut sink).await;
                    return;
                }
                _ = ping.tick() => {
                    if awaiting_pong {
                        warn!(ws = %label, "WS keepalive pong timed out; reconnecting");
                        break;
                    }
                    if let Err(err) = send_ws_with_timeout(&mut sink, Message::Ping(Bytes::new()), WS_SEND_TIMEOUT).await {
                        warn!(ws = %label, error = %err, "WS ping send failed; reconnecting");
                        break;
                    }
                    awaiting_pong = true;
                }
                incoming = stream.next() => match incoming {
                    Some(Ok(Message::Text(text))) => {
                        awaiting_pong = false;
                        match &mut mode {
                            WsMode::Events {
                                media_tx, last_seq, seeded, clock_offset, has_http_date, ..
                            } => {
                                saw_data = true;
                                *seeded = true;
                                let now = now_epoch_secs();
                                match parse_event_frame(text.as_str(), now, *clock_offset) {
                                    Ok((seq, env_ts, mut media)) => {
                                        if !*has_http_date && connected_at.elapsed() >= STABLE_CONN_THRESHOLD {
                                            if let Some(srv_ts) = env_ts {
                                                let diff = srv_ts - now;
                                                if (diff - *clock_offset).abs() > 2.0 {
                                                    let delta = diff - *clock_offset;
                                                    *clock_offset = diff;
                                                    if let Some(m) = media.as_mut() { m.ts -= delta; }
                                                }
                                            }
                                        }
                                        if seq > 0 {
                                            if seq <= *last_seq { continue; }
                                            *last_seq = seq;
                                        }
                                        if let Some(m) = media {
                                            if media_tx.send(m).await.is_err() {
                                                close_ws_sink(&mut sink).await;
                                                return;
                                            }
                                        }
                                    }
                                    Err(err) => debug!(error = %err, "ignoring malformed event JSON"),
                                }
                            }
                            WsMode::RawEvents { tx, last_seq, .. } => {
                                saw_data = true;
                                match serde_json::from_str::<serde_json::Value>(text.as_str()) {
                                    Ok(event) => {
                                        if let Some(seq) =
                                            event.get("seq").and_then(serde_json::Value::as_u64)
                                        {
                                            if seq > *last_seq {
                                                *last_seq = seq;
                                            }
                                        }
                                        if !send_raw_event(tx, RawEventMsg::Event { event }, &cancel).await {
                                            close_ws_sink(&mut sink).await;
                                            return;
                                        }
                                    }
                                    Err(err) => debug!(error = %err, "ignoring malformed raw event JSON"),
                                }
                            }
                            WsMode::Audio { .. } => {}
                        }
                    }
                    Some(Ok(Message::Ping(p))) => {
                        awaiting_pong = false;
                        if let Err(err) = send_ws_with_timeout(&mut sink, Message::Pong(p), WS_SEND_TIMEOUT).await {
                            warn!(ws = %label, error = %err, "WS pong send failed; reconnecting");
                            break;
                        }
                    }
                    Some(Ok(Message::Pong(_) | Message::Binary(_) | Message::Frame(_))) => {
                        awaiting_pong = false;
                    }
                    other => {
                        if let Some(Ok(Message::Close(Some(frame)))) = &other {
                            close_code = Some(u16::from(frame.code));
                        }
                        break;
                    }
                },
                out = recv_outbound(&mut mode) => match out {
                    Some(frame) => if let Err(err) = send_ws_with_timeout(&mut sink, frame, WS_SEND_TIMEOUT).await {
                        warn!(ws = %label, error = %err, "WS send failed; reconnecting");
                        break;
                    },
                    None => {
                        close_ws_sink(&mut sink).await;
                        return;
                    }
                },
            }
        }

        if let WsMode::RawEvents { tx, .. } = &mode {
            if let Some((status, detail)) = close_code.and_then(terminal_transport_for_code) {
                warn!(ws = %label, code = ?close_code, status, "terminal WS close; stopping");
                let _ = send_raw_transport(tx, status, detail, &cancel).await;
                return;
            }
        }

        let wait = backoff.on_disconnect(connected_at.elapsed(), saw_data, close_code);
        let retry_ms = wait.as_millis() as u64;
        match close_code {
            Some(4404) => {
                warn!(ws = %label, code = 4404, retry_ms, "session not found (4404); backing off")
            }
            Some(1008) => {
                warn!(ws = %label, code = 1008, retry_ms, "WS rejected (1008); backing off")
            }
            code => warn!(ws = %label, code = ?code, retry_ms, "WS disconnected; reconnecting"),
        }
        if !wait_backoff(&mut mode, wait, &cancel).await {
            return;
        }
    }
}

/// Progressive audio byte stream returned by `MediaClient::fetch_stream`.
pub struct MediaStream {
    pub mime: String,
    pub sample_rate: Option<u32>,
    pub stream: Pin<Box<dyn Stream<Item = Result<Bytes, String>> + Send>>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct SnapshotCursor {
    last_seq: u64,
}

#[derive(Serialize)]
struct MediaStopBody<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    channel: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    media_id: Option<&'a str>,
}

#[derive(Serialize)]
struct CardCreateBody<'a> {
    card_id: &'a str,
    plugin: &'a str,
    kind: &'a str,
    title: &'a str,
    body: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    ttl_sec: Option<f64>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct HealthResponse {
    status: Option<String>,
    version: Option<String>,
}

#[derive(Deserialize)]
struct CapabilitiesResponse {
    pairing: bool,
    diagnostics: bool,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct SessionsResponse {
    sessions: Vec<String>,
}

/// Result of probing a Sidear server (`GET /api/health`, `GET /api/capabilities`, `GET /api/sessions`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerCheckResult {
    pub ok: bool,
    pub version: Option<String>,
    pub sessions: Vec<String>,
    #[serde(default)]
    pub pairing: bool,
    #[serde(default)]
    pub diagnostics: bool,
    pub error: Option<String>,
}

/// Authenticated REST proxy response returned by `MediaClient::request_raw` and `finish_session`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ServerHttpResponse {
    pub status: u16,
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<serde_json::Value>,
    pub text: String,
}

enum SnapshotFetch {
    Ok(serde_json::Value),
    Unauthorized,
    Forbidden,
    NotFound,
    Error(String),
}

/// HTTP client for progressive `MediaStore` streaming, server-side stop, health probes, and snapshot cursor.
#[derive(Clone)]
pub struct MediaClient {
    http: reqwest::Client,
    endpoint: ServerEndpoint,
    auth_header: Option<ReqwestHeaderValue>,
}

fn header_str<'a>(resp: &'a reqwest::Response, name: &str) -> Option<&'a str> {
    resp.headers()
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
}

impl MediaClient {
    pub fn new(endpoint: ServerEndpoint) -> Result<Self, String> {
        let auth_header = match endpoint.auth_token() {
            Some(token) => {
                let mut val = ReqwestHeaderValue::from_str(&format!("Bearer {token}"))
                    .map_err(|_| "invalid characters in auth token".to_string())?;
                val.set_sensitive(true);
                Some(val)
            }
            None => None,
        };
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .build()
            .map_err(|e| format!("failed to build HTTP client: {e}"))?;
        Ok(Self {
            http,
            endpoint,
            auth_header,
        })
    }

    pub fn endpoint(&self) -> &ServerEndpoint {
        &self.endpoint
    }

    fn apply_auth(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        match &self.auth_header {
            Some(val) => req.header(REQWEST_AUTHORIZATION, val.clone()),
            None => req,
        }
    }

    async fn fetch_capabilities(&self) -> Result<CapabilitiesResponse, String> {
        let resp = self
            .apply_auth(self.http.get(self.endpoint.capabilities_url()))
            .timeout(Duration::from_secs(3))
            .send()
            .await
            .map_err(|err| format!("GET /api/capabilities failed: {err}"))?;
        if !resp.status().is_success() {
            return Err(format!(
                "GET /api/capabilities returned HTTP {}",
                resp.status()
            ));
        }
        resp.json::<CapabilitiesResponse>()
            .await
            .map_err(|err| format!("invalid /api/capabilities JSON: {err}"))
    }

    async fn fetch_snapshot_at(&self, url: &str) -> SnapshotFetch {
        let resp = match self
            .apply_auth(self.http.get(url))
            .timeout(SNAPSHOT_FETCH_TIMEOUT)
            .send()
            .await
        {
            Ok(resp) => resp,
            Err(err) => return SnapshotFetch::Error(format!("GET snapshot failed: {err}")),
        };
        match resp.status() {
            StatusCode::UNAUTHORIZED => SnapshotFetch::Unauthorized,
            StatusCode::FORBIDDEN => SnapshotFetch::Forbidden,
            StatusCode::NOT_FOUND => SnapshotFetch::NotFound,
            status if status.is_success() => match resp.json::<serde_json::Value>().await {
                Ok(val) => SnapshotFetch::Ok(val),
                Err(err) => SnapshotFetch::Error(format!("invalid snapshot JSON: {err}")),
            },
            status => SnapshotFetch::Error(format!("GET snapshot returned HTTP {status}")),
        }
    }

    async fn request_url(
        &self,
        method: reqwest::Method,
        url: Url,
        display_path: &str,
        body: Option<serde_json::Value>,
        timeout: Duration,
    ) -> Result<ServerHttpResponse, String> {
        let method_label = method.as_str().to_string();
        let mut req = self
            .apply_auth(self.http.request(method, url))
            .timeout(timeout);
        if let Some(json_body) = body {
            req = req.json(&json_body);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| format!("{method_label} {display_path} failed: {e}"))?;
        let status = resp.status().as_u16();
        let ok = (200..300).contains(&status);
        let text = resp
            .text()
            .await
            .map_err(|e| format!("{method_label} {display_path} body read failed: {e}"))?;
        let parsed_body = if text.trim().is_empty() {
            None
        } else {
            serde_json::from_str::<serde_json::Value>(&text).ok()
        };
        Ok(ServerHttpResponse {
            status,
            ok,
            body: parsed_body,
            text,
        })
    }

    /// Execute an authenticated REST request against a validated server-relative `path`.
    pub async fn request_raw(
        &self,
        method: &str,
        path: &str,
        body: Option<serde_json::Value>,
    ) -> Result<ServerHttpResponse, String> {
        let method_upper = method.trim().to_ascii_uppercase();
        let http_method = match method_upper.as_str() {
            "GET" => reqwest::Method::GET,
            "POST" => reqwest::Method::POST,
            "PUT" => reqwest::Method::PUT,
            "PATCH" => reqwest::Method::PATCH,
            "DELETE" => reqwest::Method::DELETE,
            "HEAD" => reqwest::Method::HEAD,
            "OPTIONS" => reqwest::Method::OPTIONS,
            _ => return Err(format!("unsupported HTTP method {method:?}")),
        };
        let url = self.endpoint.resolve_path_url(path)?;
        let timeout = if url.path().ends_with("/finish") {
            HTTP_FINISH_TIMEOUT
        } else {
            HTTP_RAW_DEFAULT_TIMEOUT
        };
        self.request_url(http_method, url, path, body, timeout)
            .await
    }

    /// Call `POST /api/sessions/{session}/finish` (15s timeout) and return the server response.
    pub async fn finish_session(&self) -> Result<ServerHttpResponse, String> {
        let url = self.endpoint.finish_session_url_parsed();
        self.request_url(
            reqwest::Method::POST,
            url,
            "/api/sessions/{session}/finish",
            None,
            HTTP_FINISH_TIMEOUT,
        )
        .await
    }

    /// Probe `GET /api/health`, `GET /api/capabilities`, and `GET /api/sessions` (3s timeout each)
    /// per `design/app-api.md`. Requires valid JSON `{ pairing, diagnostics }` from `/api/capabilities`;
    /// when `pairing` is enabled and `/api/sessions` returns HTTP 401, returns `ok: true, pairing: true,
    /// sessions: []` so the desktop pairing flow can proceed.
    pub async fn check_server(&self) -> ServerCheckResult {
        let fail = |version: Option<String>, pairing: bool, diagnostics: bool, error: String| {
            ServerCheckResult {
                ok: false,
                version,
                sessions: Vec::new(),
                pairing,
                diagnostics,
                error: Some(error),
            }
        };

        let health_resp = match self
            .apply_auth(self.http.get(self.endpoint.health_url()))
            .timeout(Duration::from_secs(3))
            .send()
            .await
        {
            Ok(resp) => resp,
            Err(err) => return fail(None, false, false, format!("GET /api/health failed: {err}")),
        };
        if !health_resp.status().is_success() {
            return fail(
                None,
                false,
                false,
                format!("GET /api/health returned HTTP {}", health_resp.status()),
            );
        }
        let health = match health_resp.json::<HealthResponse>().await {
            Ok(parsed) => parsed,
            Err(err) => {
                return fail(
                    None,
                    false,
                    false,
                    format!("invalid /api/health JSON: {err}"),
                )
            }
        };
        if let Some(status) = health
            .status
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("ok"))
        {
            return fail(
                health.version,
                false,
                false,
                format!("server health status is {status:?}"),
            );
        }

        let caps = match self.fetch_capabilities().await {
            Ok(caps) => caps,
            Err(err) => return fail(health.version, false, false, err),
        };
        let (pairing, diagnostics) = (caps.pairing, caps.diagnostics);

        let sessions_resp = match self
            .apply_auth(self.http.get(self.endpoint.sessions_url()))
            .timeout(Duration::from_secs(3))
            .send()
            .await
        {
            Ok(resp) => resp,
            Err(err) => {
                return fail(
                    health.version,
                    pairing,
                    diagnostics,
                    format!("GET /api/sessions failed: {err}"),
                )
            }
        };
        if pairing && sessions_resp.status() == StatusCode::UNAUTHORIZED {
            return ServerCheckResult {
                ok: true,
                version: health.version,
                sessions: Vec::new(),
                pairing,
                diagnostics,
                error: None,
            };
        }
        if !sessions_resp.status().is_success() {
            return fail(
                health.version,
                pairing,
                diagnostics,
                format!("GET /api/sessions returned HTTP {}", sessions_resp.status()),
            );
        }
        let sessions = match sessions_resp.json::<SessionsResponse>().await {
            Ok(parsed) => parsed.sessions,
            Err(err) => {
                return fail(
                    health.version,
                    pairing,
                    diagnostics,
                    format!("invalid /api/sessions JSON: {err}"),
                )
            }
        };

        ServerCheckResult {
            ok: true,
            version: health.version,
            sessions,
            pairing,
            diagnostics,
            error: None,
        }
    }

    pub async fn fetch_last_seq(&self) -> Option<u64> {
        let resp = self
            .apply_auth(self.http.get(self.endpoint.snapshot_url()))
            .timeout(Duration::from_secs(3))
            .send()
            .await
            .ok()?;
        resp.status()
            .is_success()
            .then_some(resp)?
            .json::<SnapshotCursor>()
            .await
            .ok()
            .map(|c| c.last_seq)
    }

    /// Stream audio progressively with a per-chunk read timeout (`15s`).
    /// Returns `Ok(None)` on `404` (text-only or already-cancelled media).
    pub async fn fetch_stream(&self, media_id: &str) -> Result<Option<MediaStream>, String> {
        let resp = tokio::time::timeout(
            MEDIA_CHUNK_TIMEOUT,
            self.apply_auth(self.http.get(self.endpoint.media_url(media_id)))
                .send(),
        )
        .await
        .map_err(|_| format!("GET media/{media_id} timed out"))?
        .map_err(|e| format!("GET media/{media_id} failed: {e}"))?;
        if resp.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !resp.status().is_success() {
            return Err(format!(
                "GET media/{media_id} returned HTTP {}",
                resp.status()
            ));
        }
        let mime = header_str(&resp, "content-type").unwrap_or("").to_string();
        let sample_rate = header_str(&resp, "x-sidear-sample-rate")
            .and_then(|s| s.parse::<u32>().ok())
            .filter(|&sr| sr > 0);
        let timed = stream::unfold(resp.bytes_stream(), |mut s| async move {
            match tokio::time::timeout(MEDIA_CHUNK_TIMEOUT, s.next()).await {
                Ok(Some(Ok(b))) => Some((Ok(b), s)),
                Ok(Some(Err(e))) => Some((Err(format!("media stream read error: {e}")), s)),
                Ok(None) => None,
                Err(_) => Some((Err("media stream chunk read timed out".to_string()), s)),
            }
        });
        Ok(Some(MediaStream {
            mime,
            sample_rate,
            stream: Box::pin(timed),
        }))
    }

    /// Fire `POST /api/sessions/{session}/media/stop` for instant server-side barge-in.
    pub async fn stop_media(
        &self,
        channel: Option<&str>,
        media_id: Option<&str>,
    ) -> Result<(), String> {
        let resp = self
            .apply_auth(self.http.post(self.endpoint.media_stop_url()))
            .timeout(Duration::from_secs(3))
            .json(&MediaStopBody { channel, media_id })
            .send()
            .await
            .map_err(|e| format!("POST media/stop failed: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!("POST media/stop returned HTTP {}", resp.status()));
        }
        Ok(())
    }

    /// Best-effort `POST /api/sessions/{session}/cards` (3s timeout) for sidecar fault alerts.
    /// Pass `ttl_sec: Some(0.0)` with the same `card_id` to clear an active alert card.
    pub async fn emit_card(
        &self,
        card_id: &str,
        plugin: &str,
        kind: &str,
        title: &str,
        body: &str,
        ttl_sec: Option<f64>,
    ) -> Result<(), String> {
        let ttl_sec = ttl_sec.filter(|t| t.is_finite());
        let resp = self
            .apply_auth(self.http.post(self.endpoint.cards_url()))
            .timeout(Duration::from_secs(3))
            .json(&CardCreateBody {
                card_id,
                plugin,
                kind,
                title,
                body,
                ttl_sec,
            })
            .send()
            .await
            .map_err(|e| format!("POST cards failed: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!("POST cards returned HTTP {}", resp.status()));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_urls_validation_and_native_ws_request() {
        let ep = ServerEndpoint::new("http://127.0.0.1:8765/", "default").unwrap();
        let expected_sys =
            "ws://127.0.0.1:8765/ws/sessions/default/audio/sys?role=ambient&sample_rate=16000";
        let expected_ptt =
            "ws://127.0.0.1:8765/ws/sessions/default/audio/ptt?role=query&sample_rate=16000";
        assert_eq!(
            ep.audio_ws_url("sys", TrackRole::Ambient, 16_000),
            expected_sys
        );
        assert_eq!(
            ep.audio_ws_url("ptt", TrackRole::Query, 16_000),
            expected_ptt
        );
        assert_eq!(
            ep.audio_ws_url("mic", TrackRole::Ambient, 48_000),
            "ws://127.0.0.1:8765/ws/sessions/default/audio/mic?role=ambient&sample_rate=48000"
        );
        assert_eq!(
            ep.events_ws_url(None),
            "ws://127.0.0.1:8765/ws/sessions/default/events"
        );
        assert_eq!(
            ep.events_ws_url(Some(0)),
            "ws://127.0.0.1:8765/ws/sessions/default/events?since_seq=0"
        );
        assert_eq!(
            ep.events_ws_url(Some(42)),
            "ws://127.0.0.1:8765/ws/sessions/default/events?since_seq=42"
        );
        assert_eq!(
            ep.media_url("a"),
            "http://127.0.0.1:8765/api/sessions/default/media/a"
        );
        assert_eq!(
            ep.media_stop_url(),
            "http://127.0.0.1:8765/api/sessions/default/media/stop"
        );
        assert_eq!(
            ep.cards_url(),
            "http://127.0.0.1:8765/api/sessions/default/cards"
        );
        assert_eq!(ep.health_url(), "http://127.0.0.1:8765/api/health");
        assert_eq!(
            ep.capabilities_url(),
            "http://127.0.0.1:8765/api/capabilities"
        );
        assert_eq!(ep.sessions_url(), "http://127.0.0.1:8765/api/sessions");
        assert_eq!(
            ep.session_url(),
            "http://127.0.0.1:8765/api/sessions/default"
        );
        assert_eq!(
            ep.finish_session_url(),
            "http://127.0.0.1:8765/api/sessions/default/finish"
        );
        assert_eq!(ep.server_url(), "http://127.0.0.1:8765");
        assert_eq!(ep.session_id(), "default");
        assert_eq!(ep.auth_token(), None);
        assert_eq!(eos_control_json(), r#"{"type":"eos"}"#);
        let ws_req = build_ws_request(&ep, &ep.events_ws_url(None)).unwrap();
        assert!(ws_req.headers().get("Origin").is_none());
        assert!(ws_req.headers().get(WS_AUTHORIZATION).is_none());

        let ep2 = ServerEndpoint::new("https://a.example:8443/pfx/", "team 1").unwrap();
        let expected_pfx =
            "wss://a.example:8443/pfx/ws/sessions/team%201/audio/ptt?role=query&sample_rate=16000";
        assert_eq!(
            ep2.audio_ws_url("ptt", TrackRole::Query, 16_000),
            expected_pfx
        );
        assert_eq!(ep2.health_url(), "https://a.example:8443/pfx/api/health");
        assert_eq!(
            ep2.capabilities_url(),
            "https://a.example:8443/pfx/api/capabilities"
        );
        assert_eq!(
            ep2.sessions_url(),
            "https://a.example:8443/pfx/api/sessions"
        );
        assert_eq!(
            ep2.session_url(),
            "https://a.example:8443/pfx/api/sessions/team%201"
        );
        assert_eq!(
            ep2.finish_session_url(),
            "https://a.example:8443/pfx/api/sessions/team%201/finish"
        );
        assert_eq!(
            ep2.resolve_path_url("/api/sessions/team%201/export?format=md&include_cards=false")
                .unwrap()
                .as_str(),
            "https://a.example:8443/pfx/api/sessions/team%201/export?format=md&include_cards=false"
        );
        assert_eq!(ep2.server_url(), "https://a.example:8443/pfx");
        let ipv6 = ServerEndpoint::new("ws://[::1]:8765", "s1").unwrap();
        assert_eq!(
            ipv6.media_stop_url(),
            "http://[::1]:8765/api/sessions/s1/media/stop"
        );

        for bad in [
            "127.0.0.1:8765",
            "http://127.0.0.1:abc",
            "http://u@127.0.0.1:8765",
        ] {
            assert!(ServerEndpoint::new(bad, "default").is_err());
        }
        assert!(ServerEndpoint::new("http://127.0.0.1:8765", "  ").is_err());
    }

    #[test]
    fn backoff_stops_4404_spin_and_requires_stable_conn_to_reset() {
        let mut b = BackoffState::new();
        let short = Duration::from_millis(5);
        for ms in [500, 1000, 2000, 4000, 5000] {
            assert_eq!(
                b.on_disconnect(short, false, Some(4404)),
                Duration::from_millis(ms)
            );
        }
        assert_eq!(
            b.on_disconnect(Duration::from_secs(10), true, Some(1008)),
            Duration::from_secs(5)
        );
        assert_eq!(
            b.on_disconnect(Duration::from_secs(3), false, None),
            INITIAL_BACKOFF
        );
        assert_eq!(
            b.on_disconnect(short, false, None),
            Duration::from_millis(400)
        );
    }

    #[test]
    fn clock_offset_event_parsing_and_seq_reconcile() {
        let d = "Sun, 06 Nov 1994 08:49:37 GMT";
        assert_eq!(parse_http_date("Thu, 01 Jan 1970 00:00:00 GMT"), Some(0.0));
        assert_eq!(parse_http_date(d), Some(784_111_777.0));
        assert_eq!(parse_http_date("bad"), None);
        assert_eq!(estimate_clock_offset(d, 784_111_777.2), Some(0.0));
        let off = estimate_clock_offset(d, 784_111_797.5).unwrap();
        assert!((off + 20.0).abs() < 0.01);

        let raw = r#"{"seq":5,"ts":1000.0,"type":"media.out","payload":{"media_id":"m1","action":"play","channel":"reply","priority":10,"replace_key":"sec","interrupt":true,"mime":"audio/wav","sample_rate":24000,"ttl_sec":8.0}}"#;
        let (seq, _, ev) = parse_event_frame(raw, 1020.1, -20.0).unwrap();
        let ev = ev.unwrap();
        assert_eq!(
            (seq, ev.media_id.as_str(), ev.action, ev.priority),
            (5, "m1", MediaAction::Play, 10)
        );
        assert!(!ev.is_expired(1020.1) && ev.is_expired(1028.1));

        let stop = r#"{"seq":6,"ts":1000.0,"type":"media.out","payload":{"action":"stop"}}"#;
        assert_eq!(
            parse_event_frame(stop, 1000.0, 0.0)
                .unwrap()
                .2
                .unwrap()
                .action,
            MediaAction::Stop
        );
        let tr = r#"{"seq":1,"ts":1000.0,"type":"transcript.final","payload":{}}"#;
        assert_eq!(
            parse_event_frame(tr, 1000.0, 0.0).unwrap(),
            (1, Some(1000.0), None)
        );

        assert_eq!(reconcile_seq(0, false, Some(42)), (42, true));
        assert_eq!(reconcile_seq(42, true, Some(50)), (42, true));
        assert_eq!(reconcile_seq(42, true, Some(3)), (3, true));
        assert_eq!(reconcile_seq(42, true, None), (42, true));
    }

    #[tokio::test]
    async fn wss_connect_has_tls_enabled() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let accept = tokio::spawn(async move {
            let _ = listener.accept().await;
        });
        let ep = ServerEndpoint::new(&format!("https://127.0.0.1:{port}"), "default").unwrap();
        let err = connect_async(build_ws_request(&ep, &ep.events_ws_url(None)).unwrap())
            .await
            .expect_err("raw TCP EOF must fail TLS handshake");
        let _ = accept.await;
        assert!(!matches!(
            err,
            tokio_tungstenite::tungstenite::Error::Url(
                tokio_tungstenite::tungstenite::error::UrlError::TlsFeatureNotEnabled
            )
        ));
    }

    struct PendingSink;

    impl Sink<Message> for PendingSink {
        type Error = &'static str;

        fn poll_ready(
            self: Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Pending
        }

        fn start_send(self: Pin<&mut Self>, _item: Message) -> Result<(), Self::Error> {
            Ok(())
        }

        fn poll_flush(
            self: Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Pending
        }

        fn poll_close(
            self: Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Pending
        }
    }

    #[tokio::test]
    async fn ws_connect_and_send_timeout_fail_promptly() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let hold = tokio::spawn(async move {
            let (_sock, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(2)).await;
        });

        let ep = ServerEndpoint::new(&format!("http://127.0.0.1:{port}"), "default").unwrap();
        let req =
            build_ws_request(&ep, &ep.audio_ws_url("sys", TrackRole::Ambient, 16_000)).unwrap();
        let t0 = Instant::now();
        let err = connect_ws_with_timeout(req, Duration::from_millis(50))
            .await
            .expect_err("stalled WS handshake must time out");
        assert!(
            err.message.contains("timed out"),
            "unexpected error: {}",
            err.message
        );
        assert!(t0.elapsed() < Duration::from_millis(400));
        hold.abort();

        let mut sink = PendingSink;
        let t1 = Instant::now();
        let send_err = send_ws_with_timeout(
            &mut sink,
            Message::Binary(Bytes::from_static(b"pcm")),
            Duration::from_millis(40),
        )
        .await
        .expect_err("stalled WS sink must time out");
        assert!(
            send_err.contains("timed out"),
            "unexpected error: {send_err}"
        );
        assert!(t1.elapsed() < Duration::from_millis(300));
    }

    #[tokio::test]
    async fn bounded_send_eos_times_out_when_full_and_respects_cancel() {
        let cancel = CancellationToken::new();
        let (uploader, _rx) = AudioUploader::test_pair_with(1, cancel.clone());
        assert!(uploader.try_send_pcm(Bytes::from_static(b"full")));

        let t0 = Instant::now();
        assert!(
            !uploader
                .send_eos_with_timeout(Duration::from_millis(40))
                .await
        );
        assert!(t0.elapsed() >= Duration::from_millis(30));
        assert!(t0.elapsed() < Duration::from_millis(300));

        let cancel_bg = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            cancel_bg.cancel();
        });
        let t1 = Instant::now();
        assert!(!uploader.send_eos_with_timeout(Duration::from_secs(5)).await);
        assert!(t1.elapsed() < Duration::from_millis(300));
    }

    async fn read_http_post(sock: &tokio::net::TcpStream) -> (String, serde_json::Value) {
        let mut raw = Vec::new();
        let mut tmp = [0u8; 1024];
        loop {
            if let Some(hdr_end) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = std::str::from_utf8(&raw[..hdr_end]).unwrap();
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
                    let req_line = head.lines().next().unwrap_or("").to_string();
                    let body: serde_json::Value =
                        serde_json::from_slice(&raw[body_start..body_start + content_len]).unwrap();
                    return (req_line, body);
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

    async fn write_http_ok(sock: &tokio::net::TcpStream) {
        let resp = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}";
        let mut written = 0;
        while written < resp.len() {
            sock.writable().await.unwrap();
            match sock.try_write(&resp[written..]) {
                Ok(n) => written += n,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                Err(e) => panic!("write error: {e}"),
            }
        }
    }

    #[tokio::test]
    async fn emit_card_posts_expected_url_and_json_body() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let mut captured = Vec::new();
            for _ in 0..2 {
                let (sock, _) = listener.accept().await.unwrap();
                let req = read_http_post(&sock).await;
                write_http_ok(&sock).await;
                captured.push(req);
            }
            captured
        });

        let ep = ServerEndpoint::new(&format!("http://127.0.0.1:{port}"), "team 1").unwrap();
        let client = MediaClient::new(ep).unwrap();
        client
            .emit_card(
                "alert-io-sys",
                "sidear-io",
                "warning",
                "Audio capture (sys) reconnecting",
                "default audio device changed",
                None,
            )
            .await
            .unwrap();
        client
            .emit_card(
                "alert-io-sys",
                "sidear-io",
                "info",
                "Audio capture (sys) recovered",
                "",
                Some(0.0),
            )
            .await
            .unwrap();

        let captured = server.await.unwrap();
        assert_eq!(captured.len(), 2);
        assert!(
            captured[0]
                .0
                .starts_with("POST /api/sessions/team%201/cards HTTP/"),
            "unexpected request line: {}",
            captured[0].0
        );
        assert_eq!(captured[0].1["card_id"], "alert-io-sys");
        assert_eq!(captured[0].1["plugin"], "sidear-io");
        assert_eq!(captured[0].1["kind"], "warning");
        assert_eq!(captured[0].1["title"], "Audio capture (sys) reconnecting");
        assert_eq!(captured[0].1["body"], "default audio device changed");
        assert!(captured[0].1.get("ttl_sec").is_none());

        assert_eq!(captured[1].1["card_id"], "alert-io-sys");
        assert_eq!(captured[1].1["ttl_sec"], 0.0);
    }

    async fn read_http_head(sock: &tokio::net::TcpStream) -> String {
        let mut raw = Vec::new();
        let mut tmp = [0u8; 1024];
        loop {
            if let Some(hdr_end) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                return std::str::from_utf8(&raw[..hdr_end]).unwrap().to_string();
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
    async fn auth_token_injects_bearer_header_on_ws_and_http_and_redacts_debug() {
        let ep = ServerEndpoint::new("http://127.0.0.1:8765", "default")
            .unwrap()
            .with_auth_token(Some("  secret-token-42  ".into()));
        assert_eq!(ep.auth_token(), Some("secret-token-42"));
        let dbg = format!("{ep:?}");
        assert!(
            !dbg.contains("secret-token-42"),
            "Debug output must redact auth token: {dbg}"
        );
        assert!(dbg.contains("<redacted>"));

        let ws_req =
            build_ws_request(&ep, &ep.audio_ws_url("sys", TrackRole::Ambient, 16_000)).unwrap();
        assert_eq!(
            ws_req
                .headers()
                .get(WS_AUTHORIZATION)
                .and_then(|v| v.to_str().ok()),
            Some("Bearer secret-token-42")
        );
        assert!(ws_req.headers().get("Origin").is_none());

        // Blank token clears auth header cleanly.
        let blank_ep = ep.clone().with_auth_token(Some("   ".into()));
        assert_eq!(blank_ep.auth_token(), None);
        assert!(build_ws_request(&blank_ep, &blank_ep.events_ws_url(None))
            .unwrap()
            .headers()
            .get(WS_AUTHORIZATION)
            .is_none());

        // Invalid token characters fail without echoing the secret.
        let bad_ep = ep.clone().with_auth_token(Some("bad\r\nsecret".into()));
        let ws_err = build_ws_request(&bad_ep, &bad_ep.events_ws_url(None)).unwrap_err();
        assert!(!ws_err.contains("secret"));
        let http_err = MediaClient::new(bad_ep).err().unwrap();
        assert!(!http_err.contains("secret"));

        // Verify check_server sends Bearer auth to /api/health, /api/capabilities, and /api/sessions.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let mut heads = Vec::new();
            for (path_expect, body) in [
                (
                    "GET /api/health HTTP/",
                    r#"{"status":"ok","version":"0.3.1rc1"}"#,
                ),
                (
                    "GET /api/capabilities HTTP/",
                    r#"{"pairing":true,"diagnostics":true}"#,
                ),
                (
                    "GET /api/sessions HTTP/",
                    r#"{"sessions":["default","interview-1"]}"#,
                ),
            ] {
                let (sock, _) = listener.accept().await.unwrap();
                let head = read_http_head(&sock).await;
                assert!(
                    head.starts_with(path_expect),
                    "expected {path_expect}, got {head}"
                );
                write_http_json(&sock, "200 OK", body).await;
                heads.push(head);
            }
            heads
        });

        let live_ep = ServerEndpoint::new(&format!("http://127.0.0.1:{port}"), "default")
            .unwrap()
            .with_auth_token(Some("secret-token-42".into()));
        let client = MediaClient::new(live_ep).unwrap();
        let res = client.check_server().await;
        assert_eq!(
            res,
            ServerCheckResult {
                ok: true,
                version: Some("0.3.1rc1".into()),
                sessions: vec!["default".into(), "interview-1".into()],
                pairing: true,
                diagnostics: true,
                error: None,
            }
        );

        let heads = server.await.unwrap();
        assert_eq!(heads.len(), 3);
        for head in heads {
            assert!(
                head.lines()
                    .any(|l| l.eq_ignore_ascii_case("authorization: Bearer secret-token-42")),
                "missing Bearer header in HTTP request:\n{head}"
            );
        }
    }

    async fn write_http_response(
        sock: &tokio::net::TcpStream,
        status: &str,
        content_type: &str,
        body: &str,
    ) {
        let resp = format!(
            "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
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

    #[tokio::test]
    async fn check_server_allows_401_sessions_when_pairing_and_fails_otherwise() {
        // 1. Pairing enabled + 401 on /api/sessions => ok: true, pairing: true, sessions: []
        {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let server = tokio::spawn(async move {
                let (sock1, _) = listener.accept().await.unwrap();
                let _ = read_http_head(&sock1).await;
                write_http_json(&sock1, "200 OK", r#"{"status":"ok","version":"0.3.1rc1"}"#).await;

                let (sock2, _) = listener.accept().await.unwrap();
                let head2 = read_http_head(&sock2).await;
                assert!(head2.starts_with("GET /api/capabilities HTTP/"));
                write_http_json(&sock2, "200 OK", r#"{"pairing":true,"diagnostics":true}"#).await;

                let (sock3, _) = listener.accept().await.unwrap();
                let head3 = read_http_head(&sock3).await;
                assert!(head3.starts_with("GET /api/sessions HTTP/"));
                write_http_json(&sock3, "401 Unauthorized", r#"{"detail":"missing token"}"#).await;
            });

            let ep = ServerEndpoint::new(&format!("http://127.0.0.1:{port}"), "default").unwrap();
            let client = MediaClient::new(ep).unwrap();
            let res = client.check_server().await;
            server.await.unwrap();

            assert_eq!(
                res,
                ServerCheckResult {
                    ok: true,
                    version: Some("0.3.1rc1".into()),
                    sessions: Vec::new(),
                    pairing: true,
                    diagnostics: true,
                    error: None,
                }
            );
        }

        // 2. Pairing disabled + 401, or pairing enabled + 403 => ok: false preserving capabilities
        for (caps_json, sess_status, expected_pairing, expected_code) in [
            (
                r#"{"pairing":false,"diagnostics":false}"#,
                "401 Unauthorized",
                false,
                "401",
            ),
            (
                r#"{"pairing":true,"diagnostics":false}"#,
                "403 Forbidden",
                true,
                "403",
            ),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let server = tokio::spawn(async move {
                let (sock1, _) = listener.accept().await.unwrap();
                let _ = read_http_head(&sock1).await;
                write_http_json(&sock1, "200 OK", r#"{"status":"ok","version":"0.3.1rc1"}"#).await;

                let (sock2, _) = listener.accept().await.unwrap();
                let head2 = read_http_head(&sock2).await;
                assert!(head2.starts_with("GET /api/capabilities HTTP/"));
                write_http_json(&sock2, "200 OK", caps_json).await;

                let (sock3, _) = listener.accept().await.unwrap();
                let head3 = read_http_head(&sock3).await;
                assert!(head3.starts_with("GET /api/sessions HTTP/"));
                write_http_json(&sock3, sess_status, r#"{"detail":"denied"}"#).await;
            });

            let ep = ServerEndpoint::new(&format!("http://127.0.0.1:{port}"), "default").unwrap();
            let client = MediaClient::new(ep).unwrap();
            let res = client.check_server().await;
            server.await.unwrap();

            assert!(!res.ok);
            assert_eq!(res.version.as_deref(), Some("0.3.1rc1"));
            assert!(res.sessions.is_empty());
            assert_eq!(res.pairing, expected_pairing);
            assert!(!res.diagnostics);
            assert!(res.error.as_deref().unwrap_or("").contains(expected_code));
        }
    }

    #[tokio::test]
    async fn check_server_requires_valid_capabilities_json() {
        for (cap_status, cap_ct, cap_body, expected_err) in [
            (
                "404 Not Found",
                "application/json",
                r#"{"detail":"Not Found"}"#,
                "404",
            ),
            (
                "200 OK",
                "text/html",
                "<html><body>legacy SPA</body></html>",
                "invalid /api/capabilities JSON",
            ),
            (
                "200 OK",
                "application/json",
                r#"{"pairing":true}"#,
                "invalid /api/capabilities JSON",
            ),
            (
                "200 OK",
                "application/json",
                "{}",
                "invalid /api/capabilities JSON",
            ),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let server = tokio::spawn(async move {
                let (s1, _) = listener.accept().await.unwrap();
                let _ = read_http_head(&s1).await;
                write_http_json(&s1, "200 OK", r#"{"status":"ok","version":"0.3.0"}"#).await;

                let (s2, _) = listener.accept().await.unwrap();
                let head2 = read_http_head(&s2).await;
                assert!(head2.starts_with("GET /api/capabilities HTTP/"));
                write_http_response(&s2, cap_status, cap_ct, cap_body).await;
            });

            let ep = ServerEndpoint::new(&format!("http://127.0.0.1:{port}"), "default").unwrap();
            let client = MediaClient::new(ep).unwrap();
            let res = client.check_server().await;
            server.await.unwrap();

            assert!(!res.ok, "expected failure for {cap_status} / {cap_body}");
            assert_eq!(res.version.as_deref(), Some("0.3.0"));
            assert!(res.sessions.is_empty());
            assert!(!res.pairing);
            assert!(!res.diagnostics);
            assert!(
                res.error.as_deref().unwrap_or("").contains(expected_err),
                "expected error containing {expected_err:?}, got {:?}",
                res.error
            );
        }
    }

    #[tokio::test]
    async fn audio_uploader_spawn_passes_explicit_sample_rate_and_closes_after_eos() {
        use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let mut uri = String::new();
            let mut ws =
                tokio_tungstenite::accept_hdr_async(sock, |req: &Request, resp: Response| {
                    uri = req.uri().to_string();
                    Ok(resp)
                })
                .await
                .unwrap();
            let mut frames = Vec::new();
            while let Some(msg) = ws.next().await {
                match msg {
                    Ok(Message::Binary(b)) => frames.push(("bin", b.len(), String::new())),
                    Ok(Message::Text(t)) => frames.push(("txt", t.len(), t.to_string())),
                    Ok(Message::Close(_)) => frames.push(("close", 0, String::new())),
                    _ => {}
                }
            }
            (uri, frames)
        });

        let ep = ServerEndpoint::new(&format!("http://127.0.0.1:{port}"), "call-1").unwrap();
        let cancel = CancellationToken::new();
        let (uploader, handle) = AudioUploader::spawn(ep, "ptt", TrackRole::Query, 48_000, cancel);
        assert!(uploader.try_send_pcm(Bytes::from_static(&[1, 2, 3, 4])));
        uploader.send_eos().await;
        drop(uploader);

        handle.await.unwrap();
        let (uri, frames) = server.await.unwrap();
        assert_eq!(
            uri,
            "/ws/sessions/call-1/audio/ptt?role=query&sample_rate=48000"
        );
        assert_eq!(
            frames,
            vec![
                ("bin", 4, String::new()),
                ("txt", 14, r#"{"type":"eos"}"#.to_string()),
                ("close", 0, String::new()),
            ]
        );
    }

    #[tokio::test]
    async fn request_raw_rejects_smuggling_and_proxies_auth_json_text_and_finish() {
        let dead_ep = ServerEndpoint::new("http://127.0.0.1:9/pfx", "team 1")
            .unwrap()
            .with_auth_token(Some("proxy-secret-99".into()));
        let dead_client = MediaClient::new(dead_ep).unwrap();

        for bad_path in [
            "",
            "api/health",
            "//evil.example/api",
            "///evil.example/api",
            "http://evil.example/api",
            "/http://evil.example/api",
            "/api/health?next=https://evil.example",
            "/api@evil.example/health",
            "/\\evil.example/api",
            "/api/health\r\nX-Injected: 1",
            "/api/health\nX-Injected: 1",
            "/api/health\0",
            "/api/health#frag",
            "/../admin",
            "/api/sessions/../../admin",
            "/api/sessions/%2e%2e/admin",
        ] {
            let err = dead_client
                .request_raw("GET", bad_path, None)
                .await
                .expect_err(&format!(
                    "expected path smuggling rejection for {bad_path:?}"
                ));
            assert!(
                !err.contains("proxy-secret-99"),
                "error must not leak auth token: {err}"
            );
        }
        assert!(dead_client
            .request_raw("TRACE", "/api/health", None)
            .await
            .is_err());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let mut captured = Vec::new();
            let responses = [
                (
                    "201 Created",
                    "application/json",
                    r#"{"session_id":"call-1"}"#,
                ),
                (
                    "200 OK",
                    "text/markdown; charset=utf-8",
                    "# Transcript\nhello",
                ),
                (
                    "409 Conflict",
                    "application/json",
                    r#"{"detail":"diagnostics disabled"}"#,
                ),
                (
                    "200 OK",
                    "application/json",
                    r#"{"session_id":"team 1","status":"finished","last_seq":7}"#,
                ),
            ];
            for (status, ct, body) in responses {
                let (sock, _) = listener.accept().await.unwrap();
                let req = read_http_request(&sock).await;
                write_http_response(&sock, status, ct, body).await;
                captured.push(req);
            }
            captured
        });

        let ep = ServerEndpoint::new(&format!("http://127.0.0.1:{port}/pfx/"), "team 1")
            .unwrap()
            .with_auth_token(Some("proxy-secret-99".into()));
        let client = MediaClient::new(ep).unwrap();

        let created = client
            .request_raw(
                "post",
                "/api/sessions",
                Some(serde_json::json!({"session_id": "call-1", "diagnostics": false})),
            )
            .await
            .unwrap();
        assert_eq!(created.status, 201);
        assert!(created.ok);
        assert_eq!(
            created.body,
            Some(serde_json::json!({"session_id": "call-1"}))
        );
        assert_eq!(created.text, r#"{"session_id":"call-1"}"#);

        let exported = client
            .request_raw(
                "GET",
                "/api/sessions/call-1/export?format=md&include_cards=false",
                None,
            )
            .await
            .unwrap();
        assert_eq!(exported.status, 200);
        assert!(exported.ok);
        assert_eq!(exported.body, None);
        assert_eq!(exported.text, "# Transcript\nhello");

        let conflict = client
            .request_raw(
                "POST",
                "/api/sessions/call-1/markers",
                Some(serde_json::json!({})),
            )
            .await
            .unwrap();
        assert_eq!(conflict.status, 409);
        assert!(!conflict.ok);
        assert_eq!(
            conflict.body,
            Some(serde_json::json!({"detail": "diagnostics disabled"}))
        );

        let finished = client.finish_session().await.unwrap();
        assert_eq!(finished.status, 200);
        assert!(finished.ok);
        assert_eq!(
            finished.body.as_ref().and_then(|v| v.get("status")),
            Some(&serde_json::json!("finished"))
        );

        let captured = server.await.unwrap();
        assert_eq!(captured.len(), 4);
        assert!(captured[0].0.starts_with("POST /pfx/api/sessions HTTP/"));
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&captured[0].1).unwrap(),
            serde_json::json!({"session_id": "call-1", "diagnostics": false})
        );
        assert!(captured[1].0.starts_with(
            "GET /pfx/api/sessions/call-1/export?format=md&include_cards=false HTTP/"
        ));
        assert!(captured[2]
            .0
            .starts_with("POST /pfx/api/sessions/call-1/markers HTTP/"));
        assert!(captured[3]
            .0
            .starts_with("POST /pfx/api/sessions/team%201/finish HTTP/"));
        for (head, _) in &captured {
            assert!(
                head.lines()
                    .any(|l| l.eq_ignore_ascii_case("authorization: Bearer proxy-secret-99")),
                "missing Bearer header in proxied HTTP request:\n{head}"
            );
        }
    }

    #[tokio::test]
    async fn raw_event_subscriber_auth_snapshot_events_reconnect_and_finish() {
        use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = tokio::spawn(async move {
            // 1. Initial HTTP snapshot (running, last_seq=5)
            let (sock1, _) = listener.accept().await.unwrap();
            let head1 = read_http_head(&sock1).await;
            assert!(head1.starts_with("GET /api/sessions/call-1/snapshot HTTP/"));
            assert!(head1
                .lines()
                .any(|l| l.eq_ignore_ascii_case("authorization: Bearer live-tok-1")));
            write_http_json(
                &sock1,
                "200 OK",
                r#"{"session_id":"call-1","status":"running","last_seq":5,"segments":[]}"#,
            )
            .await;

            // 2. First WS events connection (?since_seq=5)
            let (sock2, _) = listener.accept().await.unwrap();
            let mut ws1_uri = String::new();
            let mut ws1_auth = None;
            let mut ws1_origin = None;
            let mut ws1 =
                tokio_tungstenite::accept_hdr_async(sock2, |req: &Request, resp: Response| {
                    ws1_uri = req.uri().to_string();
                    ws1_auth = req
                        .headers()
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_string);
                    ws1_origin = req.headers().get("origin").cloned();
                    Ok(resp)
                })
                .await
                .unwrap();
            assert_eq!(ws1_uri, "/ws/sessions/call-1/events?since_seq=5");
            assert_eq!(ws1_auth.as_deref(), Some("Bearer live-tok-1"));
            assert!(ws1_origin.is_none());
            ws1.send(Message::Text(
                r#"{"seq":0,"type":"transcript.delta","payload":{"seg_id":"sys_1","text":"hel"}}"#
                    .into(),
            ))
            .await
            .unwrap();
            ws1.send(Message::Text(
                r#"{"seq":6,"type":"transcript.final","payload":{"seg_id":"sys_1","text":"hello"}}"#
                    .into(),
            ))
            .await
            .unwrap();
            ws1.send(Message::Close(None)).await.unwrap();
            let _ = ws1.close(None).await;
            drop(ws1);

            // 3. Reconnect MUST fetch a fresh snapshot BEFORE opening the second WS (last_seq=8)
            let (sock3, _) = listener.accept().await.unwrap();
            let head3 = read_http_head(&sock3).await;
            assert!(head3.starts_with("GET /api/sessions/call-1/snapshot HTTP/"));
            assert!(head3
                .lines()
                .any(|l| l.eq_ignore_ascii_case("authorization: Bearer live-tok-1")));
            write_http_json(
                &sock3,
                "200 OK",
                r#"{"session_id":"call-1","status":"running","last_seq":8,"segments":[{"seg_id":"sys_1","text":"hello"}]}"#,
            )
            .await;

            // 4. Second WS events connection (?since_seq=8 from fresh snapshot)
            let (sock4, _) = listener.accept().await.unwrap();
            let mut ws2_uri = String::new();
            let mut ws2_auth = None;
            let mut ws2 =
                tokio_tungstenite::accept_hdr_async(sock4, |req: &Request, resp: Response| {
                    ws2_uri = req.uri().to_string();
                    ws2_auth = req
                        .headers()
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_string);
                    Ok(resp)
                })
                .await
                .unwrap();
            assert_eq!(ws2_uri, "/ws/sessions/call-1/events?since_seq=8");
            assert_eq!(ws2_auth.as_deref(), Some("Bearer live-tok-1"));
            ws2.send(Message::Text(
                r#"{"seq":9,"type":"transcript.final","payload":{"seg_id":"sys_2","text":"bye"}}"#
                    .into(),
            ))
            .await
            .unwrap();
            ws2.send(Message::Close(None)).await.unwrap();
            let _ = ws2.close(None).await;
            drop(ws2);

            // 5. Reconnect snapshot reports status=="finished" -> subscriber exits cleanly without WS
            let (sock5, _) = listener.accept().await.unwrap();
            let head5 = read_http_head(&sock5).await;
            assert!(head5.starts_with("GET /api/sessions/call-1/snapshot HTTP/"));
            assert!(head5
                .lines()
                .any(|l| l.eq_ignore_ascii_case("authorization: Bearer live-tok-1")));
            write_http_json(
                &sock5,
                "200 OK",
                r#"{"session_id":"call-1","status":"finished","last_seq":9,"segments":[]}"#,
            )
            .await;
        });

        let ep = ServerEndpoint::new(&format!("http://127.0.0.1:{port}"), "call-1")
            .unwrap()
            .with_auth_token(Some("live-tok-1".into()));
        let client = MediaClient::new(ep.clone()).unwrap();
        let (tx, mut rx) = mpsc::channel(32);
        let cancel = CancellationToken::new();
        let handle = RawEventSubscriber::spawn(ep, client, tx, cancel);

        let mut msgs = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(msg) = rx.recv().await {
                msgs.push(msg);
            }
        })
        .await
        .expect("raw event subscriber must finish cleanly once snapshot reports finished");
        handle.await.unwrap();
        server.await.unwrap();

        assert_eq!(msgs.len(), 12, "unexpected message sequence: {msgs:?}");
        assert!(matches!(
            &msgs[0],
            RawEventMsg::Transport { status, .. } if status == "connecting"
        ));
        assert!(matches!(
            &msgs[1],
            RawEventMsg::Snapshot { snapshot } if snapshot["last_seq"] == 5
        ));
        assert!(matches!(
            &msgs[2],
            RawEventMsg::Transport { status, .. } if status == "ws"
        ));
        assert!(matches!(
            &msgs[3],
            RawEventMsg::Event { event } if event["seq"] == 0 && event["type"] == "transcript.delta"
        ));
        assert!(matches!(
            &msgs[4],
            RawEventMsg::Event { event } if event["seq"] == 6 && event["type"] == "transcript.final"
        ));
        assert!(matches!(
            &msgs[5],
            RawEventMsg::Transport { status, .. } if status == "reconnecting"
        ));
        assert!(matches!(
            &msgs[6],
            RawEventMsg::Snapshot { snapshot } if snapshot["last_seq"] == 8
        ));
        assert!(matches!(
            &msgs[7],
            RawEventMsg::Transport { status, .. } if status == "ws"
        ));
        assert!(matches!(
            &msgs[8],
            RawEventMsg::Event { event } if event["seq"] == 9 && event["type"] == "transcript.final"
        ));
        assert!(matches!(
            &msgs[9],
            RawEventMsg::Transport { status, .. } if status == "reconnecting"
        ));
        assert!(matches!(
            &msgs[10],
            RawEventMsg::Snapshot { snapshot } if snapshot["status"] == "finished"
        ));
        assert!(matches!(
            &msgs[11],
            RawEventMsg::Transport { status, detail } if status == "ws" && detail == "Session finished"
        ));

        // Verify tagged serde schema matches desktop IPC expectations.
        let serialized = serde_json::to_value(&msgs[11]).unwrap();
        assert_eq!(
            serialized,
            serde_json::json!({
                "kind": "transport",
                "status": "ws",
                "detail": "Session finished"
            })
        );
    }

    #[tokio::test]
    async fn raw_event_subscriber_stops_cleanly_on_401_403_404_http_and_ws_close_codes() {
        use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
        use tokio_tungstenite::tungstenite::protocol::CloseFrame;

        // 1. Terminal HTTP status codes on snapshot stop immediately without retrying.
        for (http_status, expected_status) in [
            ("401 Unauthorized", "auth_required"),
            ("403 Forbidden", "forbidden"),
            ("404 Not Found", "not_found"),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let server = tokio::spawn(async move {
                let (sock, _) = listener.accept().await.unwrap();
                let _ = read_http_head(&sock).await;
                write_http_json(&sock, http_status, r#"{"detail":"terminal"}"#).await;
            });

            let ep = ServerEndpoint::new(&format!("http://127.0.0.1:{port}"), "s1").unwrap();
            let client = MediaClient::new(ep.clone()).unwrap();
            let (tx, mut rx) = mpsc::channel(8);
            let handle = RawEventSubscriber::spawn(ep, client, tx, CancellationToken::new());

            let mut msgs = Vec::new();
            tokio::time::timeout(Duration::from_secs(2), async {
                while let Some(m) = rx.recv().await {
                    msgs.push(m);
                }
            })
            .await
            .expect("subscriber must stop promptly on terminal HTTP status");
            handle.await.unwrap();
            server.await.unwrap();

            assert_eq!(
                msgs.len(),
                2,
                "unexpected messages for {http_status}: {msgs:?}"
            );
            assert!(matches!(
                &msgs[0],
                RawEventMsg::Transport { status, .. } if status == "connecting"
            ));
            assert!(matches!(
                &msgs[1],
                RawEventMsg::Transport { status, .. } if status == expected_status
            ));
        }

        // 2. Terminal WS close codes (4401, 4403, 4404) stop immediately without reconnecting.
        for (close_code, expected_status) in [
            (4401u16, "auth_required"),
            (4403u16, "forbidden"),
            (4404u16, "not_found"),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let server = tokio::spawn(async move {
                let (sock1, _) = listener.accept().await.unwrap();
                let _ = read_http_head(&sock1).await;
                write_http_json(
                    &sock1,
                    "200 OK",
                    r#"{"session_id":"s1","status":"running","last_seq":1}"#,
                )
                .await;

                let (sock2, _) = listener.accept().await.unwrap();
                let mut ws = tokio_tungstenite::accept_async(sock2).await.unwrap();
                ws.send(Message::Close(Some(CloseFrame {
                    code: CloseCode::Library(close_code),
                    reason: "terminal".into(),
                })))
                .await
                .unwrap();
                let _ = ws.close(None).await;
            });

            let ep = ServerEndpoint::new(&format!("http://127.0.0.1:{port}"), "s1").unwrap();
            let client = MediaClient::new(ep.clone()).unwrap();
            let (tx, mut rx) = mpsc::channel(8);
            let handle = RawEventSubscriber::spawn(ep, client, tx, CancellationToken::new());

            let mut msgs = Vec::new();
            tokio::time::timeout(Duration::from_secs(2), async {
                while let Some(m) = rx.recv().await {
                    msgs.push(m);
                }
            })
            .await
            .expect("subscriber must stop promptly on terminal WS close code");
            handle.await.unwrap();
            server.await.unwrap();

            assert_eq!(
                msgs.len(),
                4,
                "unexpected messages for WS {close_code}: {msgs:?}"
            );
            assert!(matches!(
                &msgs[0],
                RawEventMsg::Transport { status, .. } if status == "connecting"
            ));
            assert!(matches!(&msgs[1], RawEventMsg::Snapshot { .. }));
            assert!(matches!(
                &msgs[2],
                RawEventMsg::Transport { status, .. } if status == "ws"
            ));
            assert!(matches!(
                &msgs[3],
                RawEventMsg::Transport { status, .. } if status == expected_status
            ));
        }
    }
}
