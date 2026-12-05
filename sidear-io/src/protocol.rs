//! Sidear L0 HTTP/WS wire protocol client.
//!
//! Speaks strictly Sidear's frozen transport contract:
//! - `WS  /ws/sessions/{session}/audio/{track}?role={ambient|query}` (PCM16LE + `{"type":"eos"}`)
//! - `WS  /ws/sessions/{session}/events` (`media.out` control events)
//! - `GET /api/sessions/{session}/media/{media_id}` (progressive audio stream)
//! - `POST /api/sessions/{session}/media/stop` (server-side barge-in)
//! - `GET /api/sessions/{session}/snapshot` (initial `last_seq` cursor)

use std::pin::Pin;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use futures_util::{SinkExt, Stream, StreamExt};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

const INITIAL_BACKOFF: Duration = Duration::from_millis(200);
const MAX_BACKOFF: Duration = Duration::from_secs(3);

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

#[derive(Serialize)]
struct EosControlFrame {
    #[serde(rename = "type")]
    kind: &'static str,
}

/// Serialize Sidear's persistent-WS EOS control frame (`{"type":"eos"}`).
pub fn eos_control_json() -> String {
    serde_json::to_string(&EosControlFrame { kind: "eos" })
        .expect("EosControlFrame serialization is infallible")
}

/// Normalized Sidear server endpoint, matching CSWSH `Origin`, and target session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerEndpoint {
    http_base: String,
    ws_base: String,
    origin: String,
    session_encoded: String,
}

impl ServerEndpoint {
    pub fn new(server: &str, session: &str) -> Result<Self, String> {
        let raw = server.trim();
        let (scheme, rest) = raw
            .split_once("://")
            .ok_or_else(|| format!("server URL must include scheme (http:// or https://): {raw:?}"))?;
        let (http_scheme, ws_scheme) = match scheme.to_ascii_lowercase().as_str() {
            "http" | "ws" => ("http", "ws"),
            "https" | "wss" => ("https", "wss"),
            other => return Err(format!("unsupported server URL scheme {other:?}")),
        };
        let rest_clean = rest.split(['?', '#']).next().unwrap_or("");
        let (authority, path) = match rest_clean.find('/') {
            Some(i) => (&rest_clean[..i], rest_clean[i..].trim_end_matches('/')),
            None => (rest_clean, ""),
        };
        if authority.is_empty() || authority.contains('@') {
            return Err(format!("invalid server authority in URL: {raw:?}"));
        }
        let sid = session.trim();
        if sid.is_empty() {
            return Err("session ID must be non-empty".to_string());
        }
        Ok(Self {
            origin: format!("{http_scheme}://{authority}"),
            http_base: format!("{http_scheme}://{authority}{path}"),
            ws_base: format!("{ws_scheme}://{authority}{path}"),
            session_encoded: percent_encode_segment(sid),
        })
    }

    pub fn origin(&self) -> &str {
        &self.origin
    }

    pub fn audio_ws_url(&self, track: &str, role: TrackRole) -> String {
        format!(
            "{}/ws/sessions/{}/audio/{}?role={}",
            self.ws_base,
            self.session_encoded,
            percent_encode_segment(track.trim()),
            role.as_str()
        )
    }

    pub fn events_ws_url(&self, since_seq: Option<u64>) -> String {
        let base = format!("{}/ws/sessions/{}/events", self.ws_base, self.session_encoded);
        match since_seq {
            Some(seq) if seq > 0 => format!("{base}?since_seq={seq}"),
            _ => base,
        }
    }

    pub fn snapshot_url(&self) -> String {
        format!("{}/api/sessions/{}/snapshot", self.http_base, self.session_encoded)
    }

    pub fn media_url(&self, media_id: &str) -> String {
        format!(
            "{}/api/sessions/{}/media/{}",
            self.http_base,
            self.session_encoded,
            percent_encode_segment(media_id.trim())
        )
    }

    pub fn media_stop_url(&self) -> String {
        format!("{}/api/sessions/{}/media/stop", self.http_base, self.session_encoded)
    }
}

fn percent_encode_segment(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for b in input.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn build_ws_request(
    url: &str,
    origin: &str,
) -> Result<tokio_tungstenite::tungstenite::http::Request<()>, String> {
    let mut req = url
        .into_client_request()
        .map_err(|e| format!("invalid WS URL {url:?}: {e}"))?;
    let val = HeaderValue::from_str(origin)
        .map_err(|e| format!("invalid Origin header {origin:?}: {e}"))?;
    req.headers_mut().insert("Origin", val);
    Ok(req)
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
    pub text: Option<String>,
    pub reply_to: Option<String>,
    pub ttl_sec: Option<f64>,
    pub ts: f64,
}

impl MediaOutEvent {
    pub fn is_expired(&self, now_secs: f64) -> bool {
        self.ttl_sec
            .is_some_and(|ttl| !ttl.is_finite() || ttl <= 0.0 || self.ts + ttl <= now_secs)
    }
}

#[derive(Deserialize)]
struct RawEnvelope {
    #[serde(default)]
    seq: u64,
    #[serde(default)]
    ts: Option<f64>,
    #[serde(rename = "type")]
    event_type: String,
    #[serde(default)]
    payload: serde_json::Value,
}

#[derive(Deserialize)]
struct RawMediaPayload {
    #[serde(default)]
    media_id: Option<String>,
    #[serde(default)]
    action: Option<String>,
    #[serde(default)]
    channel: Option<String>,
    #[serde(default)]
    priority: Option<i32>,
    #[serde(default)]
    replace_key: Option<String>,
    #[serde(default)]
    interrupt: Option<bool>,
    #[serde(default)]
    mime: Option<String>,
    #[serde(default)]
    sample_rate: Option<u32>,
    #[serde(default)]
    text: Option<String>,
    #[serde(default)]
    reply_to: Option<String>,
    #[serde(default)]
    ttl_sec: Option<f64>,
    #[serde(default)]
    ts: Option<f64>,
}

fn opt_trimmed(v: Option<String>) -> Option<String> {
    v.and_then(|s| (!s.trim().is_empty()).then(|| s.trim().to_string()))
}

fn normalize_ts_secs(raw: Option<f64>, fallback: f64) -> f64 {
    match raw {
        Some(ts) if ts.is_finite() && ts > 0.0 => if ts >= 1e12 { ts / 1000.0 } else { ts },
        _ => fallback,
    }
}

/// Parse a Sidear WS event JSON frame, returning `(seq, Some(MediaOutEvent))` for `media.out`.
pub fn parse_event_frame(
    raw: &str,
    now_secs: f64,
) -> Result<(u64, Option<MediaOutEvent>), serde_json::Error> {
    let env: RawEnvelope = serde_json::from_str(raw)?;
    if env.event_type != "media.out" {
        return Ok((env.seq, None));
    }
    let p: RawMediaPayload = serde_json::from_value(env.payload)?;
    let action = match opt_trimmed(p.action).as_deref().unwrap_or("play") {
        "play" => MediaAction::Play,
        "stop" => MediaAction::Stop,
        _ => return Ok((env.seq, None)),
    };
    let channel = match action {
        MediaAction::Play => opt_trimmed(p.channel).unwrap_or_else(|| "default".to_string()),
        MediaAction::Stop => opt_trimmed(p.channel).unwrap_or_default(),
    };
    Ok((
        env.seq,
        Some(MediaOutEvent {
            media_id: opt_trimmed(p.media_id).unwrap_or_default(),
            action,
            channel,
            priority: p.priority.unwrap_or(0),
            replace_key: opt_trimmed(p.replace_key),
            interrupt: p.interrupt.unwrap_or(false),
            mime: opt_trimmed(p.mime),
            sample_rate: p.sample_rate.filter(|&sr| sr > 0),
            text: opt_trimmed(p.text),
            reply_to: opt_trimmed(p.reply_to),
            ttl_sec: p.ttl_sec,
            ts: normalize_ts_secs(p.ts.or(env.ts), now_secs),
        }),
    ))
}

#[derive(Debug)]
enum UploadMsg {
    Pcm(Bytes),
    Eos,
}

/// Auto-reconnecting audio WS uploader for binary PCM16LE frames and persistent JSON `eos`.
#[derive(Clone)]
pub struct AudioUploader {
    tx: mpsc::Sender<UploadMsg>,
}

impl AudioUploader {
    pub fn spawn(
        endpoint: ServerEndpoint,
        track: impl Into<String>,
        role: TrackRole,
        cancel: CancellationToken,
    ) -> (Self, JoinHandle<()>) {
        let (tx, rx) = mpsc::channel(64);
        let handle = tokio::spawn(run_audio_uploader(endpoint, track.into(), role, rx, cancel));
        (Self { tx }, handle)
    }

    pub fn try_send_pcm(&self, pcm: Bytes) -> bool {
        pcm.is_empty() || self.tx.try_send(UploadMsg::Pcm(pcm)).is_ok()
    }

    pub async fn send_eos(&self) {
        let _ = self.tx.send(UploadMsg::Eos).await;
    }
}

async fn run_audio_uploader(
    endpoint: ServerEndpoint,
    track: String,
    role: TrackRole,
    mut rx: mpsc::Receiver<UploadMsg>,
    cancel: CancellationToken,
) {
    let url = endpoint.audio_ws_url(&track, role);
    let eos_text = eos_control_json();
    let mut backoff = INITIAL_BACKOFF;

    while !cancel.is_cancelled() {
        let Ok(req) = build_ws_request(&url, endpoint.origin()) else {
            return;
        };
        let ws = tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            res = connect_async(req) => res,
        };
        let ws_stream = match ws {
            Ok((stream, _)) => stream,
            Err(err) => {
                warn!(track = %track, error = %err, retry_ms = backoff.as_millis() as u64, "audio WS connect failed");
                if !wait_backoff_draining(&mut rx, backoff, &cancel).await {
                    return;
                }
                backoff = (backoff * 2).min(MAX_BACKOFF);
                continue;
            }
        };
        info!(track = %track, role = role.as_str(), "audio WS connected");
        backoff = INITIAL_BACKOFF;

        let (mut sink, mut stream) = ws_stream.split();
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    let _ = sink.send(Message::Close(None)).await;
                    return;
                }
                msg = rx.recv() => {
                    let frame = match msg {
                        Some(UploadMsg::Pcm(pcm)) => Message::Binary(pcm),
                        Some(UploadMsg::Eos) => {
                            debug!(track = %track, "sending persistent WS eos");
                            Message::Text(eos_text.clone().into())
                        }
                        None => {
                            let _ = sink.send(Message::Close(None)).await;
                            return;
                        }
                    };
                    if let Err(err) = sink.send(frame).await {
                        warn!(track = %track, error = %err, "audio WS send failed; reconnecting");
                        break;
                    }
                }
                incoming = stream.next() => match incoming {
                    Some(Ok(Message::Ping(p))) => {
                        if sink.send(Message::Pong(p)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Binary(_) | Message::Text(_) | Message::Pong(_) | Message::Frame(_))) => {}
                    other => {
                        warn!(track = %track, event = ?other.map(|r| r.err()), "audio WS closed; reconnecting");
                        break;
                    }
                }
            }
        }
        if !wait_backoff_draining(&mut rx, backoff, &cancel).await {
            return;
        }
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

async fn wait_backoff_draining(
    rx: &mut mpsc::Receiver<UploadMsg>,
    delay: Duration,
    cancel: &CancellationToken,
) -> bool {
    let sleep = tokio::time::sleep(delay);
    tokio::pin!(sleep);
    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return false,
            _ = &mut sleep => return true,
            msg = rx.recv() => if msg.is_none() { return false; },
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
        tokio::spawn(run_event_subscriber(endpoint, client, media_tx, cancel))
    }
}

fn reconcile_seq(last_seq: u64, seeded: bool, server_seq: Option<u64>) -> (u64, bool) {
    match server_seq {
        Some(s) if !seeded => (s, true),
        Some(s) if s < last_seq => (s, true),
        _ => (last_seq, seeded),
    }
}

async fn run_event_subscriber(
    endpoint: ServerEndpoint,
    client: MediaClient,
    media_tx: mpsc::Sender<MediaOutEvent>,
    cancel: CancellationToken,
) {
    let mut last_seq: u64 = 0;
    let mut seeded = false;
    let mut backoff = INITIAL_BACKOFF;

    while !cancel.is_cancelled() {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            server_seq = client.fetch_last_seq() => {
                let (next_seq, next_seeded) = reconcile_seq(last_seq, seeded, server_seq);
                if seeded && next_seq < last_seq {
                    info!(prev_seq = last_seq, server_seq = next_seq, "server restart detected; resetting event cursor");
                }
                last_seq = next_seq;
                seeded = next_seeded;
            }
        }
        let url = endpoint.events_ws_url((last_seq > 0).then_some(last_seq));
        let Ok(req) = build_ws_request(&url, endpoint.origin()) else {
            return;
        };
        let ws = tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            res = connect_async(req) => res,
        };
        let ws_stream = match ws {
            Ok((stream, _)) => stream,
            Err(err) => {
                warn!(error = %err, retry_ms = backoff.as_millis() as u64, "events WS connect failed");
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return,
                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(MAX_BACKOFF);
                continue;
            }
        };
        info!(since_seq = last_seq, "events WS connected");
        seeded = true;
        backoff = INITIAL_BACKOFF;

        let (mut sink, mut stream) = ws_stream.split();
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    let _ = sink.send(Message::Close(None)).await;
                    return;
                }
                incoming = stream.next() => match incoming {
                    Some(Ok(Message::Text(text))) => match parse_event_frame(text.as_str(), now_epoch_secs()) {
                        Ok((seq, maybe_media)) => {
                            if seq > 0 {
                                if seq <= last_seq { continue; }
                                last_seq = seq;
                            }
                            if let Some(media) = maybe_media {
                                if media_tx.send(media).await.is_err() { return; }
                            }
                        }
                        Err(err) => debug!(error = %err, "ignoring malformed event JSON"),
                    },
                    Some(Ok(Message::Ping(p))) => {
                        if sink.send(Message::Pong(p)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Binary(_) | Message::Pong(_) | Message::Frame(_))) => {}
                    _ => {
                        warn!("events WS disconnected; reconnecting");
                        break;
                    }
                }
            }
        }
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            _ = tokio::time::sleep(backoff) => {}
        }
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

/// Progressive audio byte stream returned by `MediaClient::fetch_stream`.
pub struct MediaStream {
    pub mime: String,
    pub sample_rate: Option<u32>,
    pub stream: Pin<Box<dyn Stream<Item = Result<Bytes, String>> + Send>>,
}

#[derive(Deserialize)]
struct SnapshotCursor {
    #[serde(default)]
    last_seq: u64,
}

#[derive(Serialize)]
struct MediaStopBody<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    channel: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    media_id: Option<&'a str>,
}

/// HTTP client for progressive `MediaStore` streaming, server-side stop, and snapshot cursor.
#[derive(Clone)]
pub struct MediaClient {
    http: reqwest::Client,
    endpoint: ServerEndpoint,
}

impl MediaClient {
    pub fn new(endpoint: ServerEndpoint) -> Result<Self, String> {
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .build()
            .map_err(|e| format!("failed to build HTTP client: {e}"))?;
        Ok(Self { http, endpoint })
    }

    pub async fn fetch_last_seq(&self) -> Option<u64> {
        let resp = self
            .http
            .get(self.endpoint.snapshot_url())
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

    /// Stream audio progressively from `GET /api/sessions/{session}/media/{media_id}`.
    /// Returns `Ok(None)` on `404` (text-only or already-cancelled media).
    pub async fn fetch_stream(&self, media_id: &str) -> Result<Option<MediaStream>, String> {
        let resp = self
            .http
            .get(self.endpoint.media_url(media_id))
            .send()
            .await
            .map_err(|e| format!("GET media/{media_id} failed: {e}"))?;
        if resp.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !resp.status().is_success() {
            return Err(format!("GET media/{media_id} returned HTTP {}", resp.status()));
        }
        let mime = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .trim()
            .to_string();
        let sample_rate = resp
            .headers()
            .get("x-sidear-sample-rate")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u32>().ok())
            .filter(|&sr| sr > 0);
        let stream = resp
            .bytes_stream()
            .map(|item| item.map_err(|e| format!("media stream read error: {e}")));
        Ok(Some(MediaStream {
            mime,
            sample_rate,
            stream: Box::pin(stream),
        }))
    }

    /// Fire `POST /api/sessions/{session}/media/stop` for instant server-side barge-in.
    pub async fn stop_media(
        &self,
        channel: Option<&str>,
        media_id: Option<&str>,
    ) -> Result<(), String> {
        let resp = self
            .http
            .post(self.endpoint.media_stop_url())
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_builds_ws_http_urls_and_origin() {
        let ep = ServerEndpoint::new("http://127.0.0.1:8765/", "default").unwrap();
        assert_eq!(ep.origin(), "http://127.0.0.1:8765");
        assert_eq!(
            ep.audio_ws_url("sys", TrackRole::Ambient),
            "ws://127.0.0.1:8765/ws/sessions/default/audio/sys?role=ambient"
        );
        assert_eq!(
            ep.audio_ws_url("ptt", TrackRole::Query),
            "ws://127.0.0.1:8765/ws/sessions/default/audio/ptt?role=query"
        );
        assert_eq!(
            ep.events_ws_url(None),
            "ws://127.0.0.1:8765/ws/sessions/default/events"
        );
        assert_eq!(
            ep.events_ws_url(Some(42)),
            "ws://127.0.0.1:8765/ws/sessions/default/events?since_seq=42"
        );
        assert_eq!(
            ep.media_url("abc123"),
            "http://127.0.0.1:8765/api/sessions/default/media/abc123"
        );
        assert_eq!(
            ep.media_stop_url(),
            "http://127.0.0.1:8765/api/sessions/default/media/stop"
        );
    }

    #[test]
    fn endpoint_handles_https_prefix_ipv6_and_percent_encoding() {
        let ep = ServerEndpoint::new("https://audio.example.com:8443/prefix/", "team 1").unwrap();
        assert_eq!(ep.origin(), "https://audio.example.com:8443");
        assert_eq!(
            ep.audio_ws_url("ptt", TrackRole::Query),
            "wss://audio.example.com:8443/prefix/ws/sessions/team%201/audio/ptt?role=query"
        );

        let ipv6 = ServerEndpoint::new("ws://[::1]:8765", "s1").unwrap();
        assert_eq!(ipv6.origin(), "http://[::1]:8765");
        assert_eq!(
            ipv6.media_stop_url(),
            "http://[::1]:8765/api/sessions/s1/media/stop"
        );

        assert!(ServerEndpoint::new("127.0.0.1:8765", "default").is_err());
        assert!(ServerEndpoint::new("http://127.0.0.1:8765", "   ").is_err());
    }

    #[test]
    fn eos_control_frame_matches_ws_ingest_contract() {
        let raw = eos_control_json();
        assert_eq!(raw, r#"{"type":"eos"}"#);
        let parsed: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(parsed.get("type").and_then(|v| v.as_str()), Some("eos"));
    }

    #[test]
    fn ws_request_includes_matching_origin_header() {
        let ep = ServerEndpoint::new("http://127.0.0.1:8765", "default").unwrap();
        let req = build_ws_request(&ep.events_ws_url(None), ep.origin()).unwrap();
        assert_eq!(
            req.headers().get("Origin").and_then(|v| v.to_str().ok()),
            Some("http://127.0.0.1:8765")
        );
    }

    #[test]
    fn parse_event_frame_parses_media_play_stop_and_ignores_others() {
        let transcript = r#"{"seq":1,"ts":1700000000.0,"type":"transcript.final","payload":{}}"#;
        assert_eq!(parse_event_frame(transcript, 1700000001.0).unwrap(), (1, None));

        let play_json = r#"{
            "seq": 5, "ts": 1700000010.5, "type": "media.out",
            "payload": {
                "media_id": "m42", "action": "play", "channel": "reply",
                "priority": 10, "replace_key": "sec", "interrupt": true,
                "mime": "audio/wav", "sample_rate": 24000, "ttl_sec": 8.0
            }
        }"#;
        let (seq, ev) = parse_event_frame(play_json, 1700000011.0).unwrap();
        assert_eq!(seq, 5);
        let ev = ev.unwrap();
        assert_eq!(ev.media_id, "m42");
        assert_eq!(ev.action, MediaAction::Play);
        assert_eq!(ev.channel, "reply");
        assert_eq!(ev.priority, 10);
        assert_eq!(ev.replace_key.as_deref(), Some("sec"));
        assert!(ev.interrupt);
        assert_eq!(ev.mime.as_deref(), Some("audio/wav"));
        assert_eq!(ev.sample_rate, Some(24_000));
        assert_eq!(ev.ttl_sec, Some(8.0));
        assert_eq!(ev.ts, 1700000010.5);

        let stop_json = r#"{"seq":6,"ts":1700000012.0,"type":"media.out","payload":{"action":"stop","channel":"","media_id":""}}"#;
        let (seq, stop_ev) = parse_event_frame(stop_json, 1700000012.0).unwrap();
        assert_eq!(seq, 6);
        let stop_ev = stop_ev.unwrap();
        assert_eq!(stop_ev.action, MediaAction::Stop);
        assert_eq!(stop_ev.channel, "");
        assert_eq!(stop_ev.media_id, "");
    }

    #[test]
    fn reconcile_seq_handles_initial_transient_drop_and_server_restart() {
        // Initial connect seeds from snapshot.
        assert_eq!(reconcile_seq(0, false, Some(42)), (42, true));
        assert_eq!(reconcile_seq(0, false, None), (0, false));
        // Transient network drop where server advanced: keep last_seq to replay missed events.
        assert_eq!(reconcile_seq(42, true, Some(50)), (42, true));
        assert_eq!(reconcile_seq(42, true, Some(42)), (42, true));
        // Server restart where server seq reset below last_seq: reset cursor cleanly.
        assert_eq!(reconcile_seq(42, true, Some(3)), (3, true));
        assert_eq!(reconcile_seq(42, true, Some(0)), (0, true));
        // Snapshot unreachable on reconnect: keep existing cursor.
        assert_eq!(reconcile_seq(42, true, None), (42, true));
    }

    #[tokio::test]
    async fn wss_connect_has_tls_enabled() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let accept_task = tokio::spawn(async move {
            let _ = listener.accept().await;
        });

        let ep = ServerEndpoint::new(&format!("https://127.0.0.1:{port}"), "default").unwrap();
        let req = build_ws_request(&ep.events_ws_url(None), ep.origin()).unwrap();
        let err = connect_async(req)
            .await
            .expect_err("raw TCP EOF must fail TLS handshake");
        let _ = accept_task.await;

        assert!(
            !matches!(
                err,
                tokio_tungstenite::tungstenite::Error::Url(
                    tokio_tungstenite::tungstenite::error::UrlError::TlsFeatureNotEnabled
                )
            ),
            "wss:// must have TLS enabled, got {err:?}"
        );
    }
}
