//! Preemptible `media.out` playback scheduler and progressive WAV/PCM stream decoder.
//!
//! Mirrors Sidear L0 (`web/src/store.ts`) identically:
//! - `action="play"`: skip text-only (`mime=None`), drop while PTT is held or expired (`ttl_sec`),
//!   `replace_key` supersedes queued item on the same slot, priority descending with FIFO tiebreak,
//!   `interrupt=true` preempts active item.
//! - `action="stop"`: exact L0 precedence (`media_id` > `channel` > all/`*`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use futures_util::StreamExt;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::backend;
use crate::protocol::{now_epoch_secs, MediaAction, MediaClient, MediaOutEvent};

const MAX_MEDIA_QUEUE: usize = 32;
const MAX_WAV_HEADER_BYTES: usize = 64 * 1024;
const DEFAULT_PCM_SAMPLE_RATE: u32 = 24_000;
const PREEMPT_JOIN_TIMEOUT: Duration = Duration::from_millis(150);

/// Active media item tagged with a monotonic generation ID to prevent stale completions.
#[derive(Debug, Clone, PartialEq)]
pub struct ScheduledMedia {
    pub gen_id: u64,
    pub event: MediaOutEvent,
}

/// Pure scheduling decision returned by `PlaybackScheduler`.
#[derive(Debug, Clone, PartialEq)]
pub enum ScheduleDecision {
    Noop,
    StopActive,
    Start(ScheduledMedia),
}

/// Pure, deterministic `media.out` scheduler matching Sidear L0 semantics.
#[derive(Debug, Default)]
pub struct PlaybackScheduler {
    next_gen: u64,
    suppressed: bool,
    active: Option<ScheduledMedia>,
    queue: Vec<MediaOutEvent>,
}

impl PlaybackScheduler {
    pub fn new() -> Self {
        Self::default()
    }

    #[cfg(test)]
    pub fn active(&self) -> Option<&ScheduledMedia> {
        self.active.as_ref()
    }

    #[cfg(test)]
    pub fn queue(&self) -> &[MediaOutEvent] {
        &self.queue
    }

    /// Suppress playback for the entire duration PTT is held (stops active & clears queue).
    pub fn set_suppressed(&mut self, suppressed: bool, now_secs: f64) -> ScheduleDecision {
        self.suppressed = suppressed;
        if suppressed {
            self.stop_all(now_secs)
        } else {
            ScheduleDecision::Noop
        }
    }

    pub fn apply(&mut self, event: MediaOutEvent, now_secs: f64) -> ScheduleDecision {
        match event.action {
            MediaAction::Play => self.on_play(event, now_secs),
            MediaAction::Stop => {
                let mid = (!event.media_id.is_empty()).then_some(event.media_id.as_str());
                let ch = (!event.channel.is_empty()).then_some(event.channel.as_str());
                self.stop(mid, ch, now_secs)
            }
        }
    }

    /// Stop active and queued items matching L0 precedence (`media_id` > `channel` > all/`*`).
    pub fn stop(
        &mut self,
        media_id: Option<&str>,
        channel: Option<&str>,
        now_secs: f64,
    ) -> ScheduleDecision {
        let mid = media_id.map(str::trim).filter(|s| !s.is_empty());
        let ch = channel.map(str::trim).filter(|s| !s.is_empty());
        let matches = |item: &MediaOutEvent| match (mid, ch) {
            (Some(id), _) => item.media_id == id,
            (None, Some(c)) if c != "*" => item.channel == c,
            _ => true,
        };
        self.queue
            .retain(|q| !matches(q) && !q.is_expired(now_secs));
        if self.active.as_ref().is_some_and(|a| matches(&a.event)) {
            return match self.promote_next(now_secs) {
                Some(next) => ScheduleDecision::Start(next),
                None => ScheduleDecision::StopActive,
            };
        }
        ScheduleDecision::Noop
    }

    pub fn stop_all(&mut self, now_secs: f64) -> ScheduleDecision {
        self.stop(None, None, now_secs)
    }

    pub fn complete(&mut self, gen_id: u64, now_secs: f64) -> ScheduleDecision {
        if self.active.as_ref().map(|a| a.gen_id) != Some(gen_id) {
            return ScheduleDecision::Noop;
        }
        self.promote_next(now_secs)
            .map_or(ScheduleDecision::Noop, ScheduleDecision::Start)
    }

    fn on_play(&mut self, item: MediaOutEvent, now_secs: f64) -> ScheduleDecision {
        self.queue.retain(|q| !q.is_expired(now_secs));
        if self.suppressed
            || item.mime.is_none()
            || item.media_id.is_empty()
            || item.is_expired(now_secs)
        {
            return ScheduleDecision::Noop;
        }
        self.queue.retain(|q| {
            q.media_id != item.media_id
                && (item.replace_key.is_none() || q.replace_key != item.replace_key)
        });
        let should_start = self
            .active
            .as_ref()
            .is_none_or(|a| item.interrupt || a.event.media_id == item.media_id);
        if should_start {
            ScheduleDecision::Start(self.activate(item))
        } else {
            let pos = self
                .queue
                .iter()
                .position(|q| q.priority < item.priority)
                .unwrap_or(self.queue.len());
            self.queue.insert(pos, item);
            self.queue.truncate(MAX_MEDIA_QUEUE);
            ScheduleDecision::Noop
        }
    }

    fn promote_next(&mut self, now_secs: f64) -> Option<ScheduledMedia> {
        self.active = None;
        if self.suppressed {
            self.queue.clear();
            return None;
        }
        while !self.queue.is_empty() {
            let next = self.queue.remove(0);
            if !next.is_expired(now_secs) {
                return Some(self.activate(next));
            }
        }
        None
    }

    fn activate(&mut self, event: MediaOutEvent) -> ScheduledMedia {
        self.next_gen += 1;
        let sched = ScheduledMedia {
            gen_id: self.next_gen,
            event,
        };
        self.active = Some(sched.clone());
        sched
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AudioFormat {
    pub sample_rate: u32,
    pub channels: u16,
}

/// Parse MIME base type and optional `rate=` / `channels=` parameters.
pub fn parse_mime(raw: &str) -> (String, Option<u32>, Option<u16>) {
    let mut parts = raw.split(';');
    let base = parts.next().unwrap_or("").trim().to_ascii_lowercase();
    let (mut rate, mut channels) = (None, None);
    for param in parts {
        if let Some((k, v)) = param.split_once('=') {
            let val = v.trim().trim_matches('"');
            match k.trim().to_ascii_lowercase().as_str() {
                "rate" | "samplerate" => rate = val.parse::<u32>().ok().filter(|&r| r > 0).or(rate),
                "channels" => channels = val.parse::<u16>().ok().filter(|&c| c > 0).or(channels),
                _ => {}
            }
        }
    }
    (base, rate, channels)
}

/// Aligns interleaved PCM16 chunks to `channels * 2` bytes; byte-swaps RFC 2586 `audio/l16`.
#[derive(Debug)]
struct PcmFramer {
    frame_bytes: usize,
    big_endian: bool,
    carry: Vec<u8>,
}

impl PcmFramer {
    fn new(channels: u16, big_endian: bool) -> Self {
        let frame_bytes = (channels.max(1) as usize) * 2;
        Self {
            frame_bytes,
            big_endian,
            carry: Vec::with_capacity(frame_bytes),
        }
    }

    fn push(&mut self, data: &[u8]) -> Option<Bytes> {
        if data.is_empty() {
            return None;
        }
        let mut buf = BytesMut::with_capacity(self.carry.len() + data.len());
        buf.extend_from_slice(&self.carry);
        buf.extend_from_slice(data);
        self.carry.clear();
        let rem = buf.len() % self.frame_bytes;
        if rem != 0 {
            let split = buf.len() - rem;
            self.carry.extend_from_slice(&buf[split..]);
            buf.truncate(split);
        }
        if buf.is_empty() {
            return None;
        }
        if self.big_endian {
            for pair in buf.as_chunks_mut::<2>().0 {
                pair.swap(0, 1);
            }
        }
        Some(buf.freeze())
    }
}

/// Progressive RIFF/WAV (PCM16LE) header parser & frame-aligned PCM stripper.
#[derive(Debug)]
pub struct WavStreamDecoder {
    state: WavState,
}

#[derive(Debug)]
enum WavState {
    Header {
        buf: BytesMut,
        riff_checked: bool,
        skip_remaining: usize,
        format: Option<AudioFormat>,
    },
    Data {
        format: AudioFormat,
        remaining: Option<u64>,
        framer: PcmFramer,
    },
}

const PCM_SUBFORMAT_GUID: [u8; 16] = [
    0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x10, 0x00, 0x80, 0x00, 0x00, 0xAA, 0x00, 0x38, 0x9B, 0x71,
];

impl Default for WavStreamDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl WavStreamDecoder {
    pub fn new() -> Self {
        Self {
            state: WavState::Header {
                buf: BytesMut::new(),
                riff_checked: false,
                skip_remaining: 0,
                format: None,
            },
        }
    }

    pub fn push(
        &mut self,
        mut chunk: &[u8],
    ) -> Result<(Option<AudioFormat>, Option<Bytes>), String> {
        if let WavState::Data {
            format,
            remaining,
            framer,
        } = &mut self.state
        {
            return Ok((Some(*format), emit_data(chunk, remaining, framer)));
        }
        let (format, remaining, leftover) = {
            let WavState::Header {
                buf,
                riff_checked,
                skip_remaining,
                format,
            } = &mut self.state
            else {
                unreachable!()
            };
            if *skip_remaining > 0 {
                let take = chunk.len().min(*skip_remaining);
                *skip_remaining -= take;
                chunk = &chunk[take..];
            }
            if !chunk.is_empty() {
                if buf.len() + chunk.len() > MAX_WAV_HEADER_BYTES {
                    return Err("WAV header exceeded 64 KiB limit".to_string());
                }
                buf.extend_from_slice(chunk);
            }
            if !*riff_checked {
                if buf.len() < 12 {
                    return Ok((None, None));
                }
                if &buf[0..4] != b"RIFF" || &buf[8..12] != b"WAVE" {
                    return Err("invalid WAV header: missing RIFF/WAVE signature".to_string());
                }
                buf.advance(12);
                *riff_checked = true;
            }
            loop {
                if buf.len() < 8 {
                    return Ok((None, None));
                }
                let id: [u8; 4] = buf[0..4].try_into().unwrap();
                let size = u32::from_le_bytes(buf[4..8].try_into().unwrap());
                if &id == b"data" {
                    let fmt = format.ok_or_else(|| "WAV 'data' before 'fmt '".to_string())?;
                    buf.advance(8);
                    let rem = (size > 0 && size < 0xFFFF_FFF0).then_some(size as u64);
                    break (fmt, rem, buf.split().freeze());
                }
                let padded = (size as usize).saturating_add((size as usize) & 1);
                if &id == b"fmt " {
                    if size < 16 {
                        return Err(format!("invalid WAV 'fmt ' chunk size: {size}"));
                    }
                    if buf.len() < 8 + padded {
                        return Ok((None, None));
                    }
                    *format = Some(parse_wav_fmt(&buf[8..8 + size as usize])?);
                    buf.advance(8 + padded);
                } else {
                    buf.advance(8);
                    if buf.len() >= padded {
                        buf.advance(padded);
                    } else {
                        *skip_remaining = padded - buf.len();
                        buf.clear();
                        return Ok((None, None));
                    }
                }
            }
        };
        let mut framer = PcmFramer::new(format.channels, false);
        let mut rem = remaining;
        let first_pcm = emit_data(&leftover, &mut rem, &mut framer);
        self.state = WavState::Data {
            format,
            remaining: rem,
            framer,
        };
        Ok((Some(format), first_pcm))
    }
}

fn parse_wav_fmt(body: &[u8]) -> Result<AudioFormat, String> {
    let audio_fmt = u16::from_le_bytes([body[0], body[1]]);
    let channels = u16::from_le_bytes([body[2], body[3]]);
    let sample_rate = u32::from_le_bytes([body[4], body[5], body[6], body[7]]);
    let bits = u16::from_le_bytes([body[14], body[15]]);
    let is_pcm = audio_fmt == 1
        || (audio_fmt == 0xFFFE && body.len() >= 40 && body[24..40] == PCM_SUBFORMAT_GUID);
    if !is_pcm || bits != 16 {
        return Err(format!(
            "unsupported WAV format (fmt=0x{audio_fmt:04x}, bits={bits})"
        ));
    }
    backend::validate_pcm_format(sample_rate, channels)?;
    Ok(AudioFormat {
        sample_rate,
        channels,
    })
}

fn emit_data(chunk: &[u8], remaining: &mut Option<u64>, framer: &mut PcmFramer) -> Option<Bytes> {
    if chunk.is_empty() {
        return None;
    }
    let slice = match remaining {
        Some(0) => return None,
        Some(rem) => {
            let take = (chunk.len() as u64).min(*rem) as usize;
            *rem -= take as u64;
            &chunk[..take]
        }
        None => chunk,
    };
    framer.push(slice)
}

enum StreamDecoder {
    Wav(WavStreamDecoder),
    Raw {
        format: AudioFormat,
        framer: PcmFramer,
    },
}

impl StreamDecoder {
    fn for_media(mime: &str, hdr_sr: Option<u32>, ev_sr: Option<u32>) -> Result<Self, String> {
        let (base, mime_rate, mime_ch) = parse_mime(mime);
        match base.as_str() {
            "audio/wav" | "audio/x-wav" | "audio/wave" => Ok(Self::Wav(WavStreamDecoder::new())),
            "audio/pcm" | "audio/l16" | "audio/raw" => {
                let format = AudioFormat {
                    sample_rate: hdr_sr
                        .or(ev_sr)
                        .or(mime_rate)
                        .unwrap_or(DEFAULT_PCM_SAMPLE_RATE),
                    channels: mime_ch.unwrap_or(1),
                };
                backend::validate_pcm_format(format.sample_rate, format.channels)?;
                Ok(Self::Raw {
                    format,
                    framer: PcmFramer::new(format.channels, base == "audio/l16"),
                })
            }
            other => Err(format!("unsupported media.out MIME type {other:?}")),
        }
    }

    fn push(&mut self, bytes: &[u8]) -> Result<(Option<AudioFormat>, Option<Bytes>), String> {
        match self {
            Self::Wav(dec) => dec.push(bytes),
            Self::Raw { format, framer } => Ok((Some(*format), framer.push(bytes))),
        }
    }
}

struct PlayingGuard(Option<Arc<AtomicBool>>);
impl PlayingGuard {
    fn activate(flag: Option<Arc<AtomicBool>>) -> Self {
        if let Some(f) = &flag {
            f.store(true, Ordering::Release);
        }
        Self(flag)
    }
}
impl Drop for PlayingGuard {
    fn drop(&mut self) {
        if let Some(f) = &self.0 {
            f.store(false, Ordering::Release);
        }
    }
}

async fn stop_active_handle(active: &mut Option<(CancellationToken, JoinHandle<()>)>) {
    if let Some((tok, handle)) = active.take() {
        tok.cancel();
        let _ = tokio::time::timeout(PREEMPT_JOIN_TIMEOUT, handle).await;
    }
}

/// Run the preemptible playback loop until `cancel` triggers or `media_rx` closes.
pub async fn run_playback_loop(
    client: MediaClient,
    mut media_rx: mpsc::Receiver<MediaOutEvent>,
    mut ptt_hold_rx: Option<mpsc::Receiver<bool>>,
    playing_flag: Option<Arc<AtomicBool>>,
    cancel: CancellationToken,
) {
    let mut scheduler = PlaybackScheduler::new();
    let (done_tx, mut done_rx) = mpsc::channel::<u64>(16);
    let mut active: Option<(CancellationToken, JoinHandle<()>)> = None;

    loop {
        let decision = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                stop_active_handle(&mut active).await;
                return;
            }
            held = async {
                match ptt_hold_rx.as_mut() {
                    Some(r) => match r.recv().await {
                        Some(v) => v,
                        None => { ptt_hold_rx = None; std::future::pending().await }
                    },
                    None => std::future::pending().await,
                }
            } => scheduler.set_suppressed(held, now_epoch_secs()),
            Some(gen_id) = done_rx.recv() => scheduler.complete(gen_id, now_epoch_secs()),
            ev = media_rx.recv() => match ev {
                Some(ev) => scheduler.apply(ev, now_epoch_secs()),
                None => {
                    stop_active_handle(&mut active).await;
                    return;
                }
            },
        };

        match decision {
            ScheduleDecision::Noop => {}
            ScheduleDecision::StopActive => stop_active_handle(&mut active).await,
            ScheduleDecision::Start(sched) => {
                let prev = active.take().map(|(tok, h)| {
                    tok.cancel();
                    h
                });
                let utter_cancel = cancel.child_token();
                let (tc, lc, c, dtx, pf) = (
                    utter_cancel.clone(),
                    cancel.clone(),
                    client.clone(),
                    done_tx.clone(),
                    playing_flag.clone(),
                );
                let handle = tokio::spawn(async move {
                    if let Some(p) = prev {
                        let _ = tokio::time::timeout(PREEMPT_JOIN_TIMEOUT, p).await;
                    }
                    if !tc.is_cancelled() {
                        stream_and_play(&c, &sched.event, pf, tc).await;
                    }
                    tokio::select! {
                        biased;
                        _ = lc.cancelled() => {}
                        _ = dtx.send(sched.gen_id) => {}
                    }
                });
                active = Some((utter_cancel, handle));
            }
        }
    }
}

async fn stream_and_play(
    client: &MediaClient,
    event: &MediaOutEvent,
    playing_flag: Option<Arc<AtomicBool>>,
    cancel: CancellationToken,
) {
    if event.media_id.is_empty() || event.mime.is_none() {
        return;
    }
    let media = tokio::select! {
        biased;
        _ = cancel.cancelled() => return,
        res = client.fetch_stream(&event.media_id) => match res {
            Ok(Some(m)) => m,
            Ok(None) => {
                debug!(media_id = %event.media_id, "media not in MediaStore (text-only or cancelled)");
                return;
            }
            Err(err) => {
                warn!(media_id = %event.media_id, error = %err, "failed to fetch media stream");
                return;
            }
        }
    };

    let raw_mime = if media.mime.is_empty() {
        event.mime.as_deref().unwrap_or("")
    } else {
        media.mime.as_str()
    };
    let mut decoder = match StreamDecoder::for_media(raw_mime, media.sample_rate, event.sample_rate)
    {
        Ok(d) => d,
        Err(err) => {
            warn!(media_id = %event.media_id, error = %err, "skipping media item");
            return;
        }
    };

    let mut stream = media.stream;
    let mut pcm_tx: Option<mpsc::Sender<Bytes>> = None;
    let mut play_handle: Option<JoinHandle<Result<(), String>>> = None;
    let mut _playing_guard: Option<PlayingGuard> = None;

    while let Some(next) = tokio::select! {
        biased;
        _ = cancel.cancelled() => None,
        item = stream.next() => item,
    } {
        match next {
            Ok(bytes) => match decoder.push(&bytes) {
                Ok((Some(fmt), pcm)) => {
                    if pcm_tx.is_none() {
                        _playing_guard = Some(PlayingGuard::activate(playing_flag.clone()));
                        let (tx, rx) = mpsc::channel(32);
                        let pc = cancel.clone();
                        play_handle = Some(tokio::spawn(backend::play_pcm_stream(
                            fmt.sample_rate,
                            fmt.channels,
                            rx,
                            pc,
                        )));
                        pcm_tx = Some(tx);
                    }
                    if let (Some(tx), Some(chunk)) = (&pcm_tx, pcm) {
                        let sent = tokio::select! {
                            biased;
                            _ = cancel.cancelled() => false,
                            res = tx.send(chunk) => res.is_ok(),
                        };
                        if !sent {
                            break;
                        }
                    }
                }
                Ok((None, _)) => {}
                Err(err) => {
                    warn!(media_id = %event.media_id, error = %err, "media decode failed");
                    break;
                }
            },
            Err(err) => {
                warn!(media_id = %event.media_id, error = %err, "media HTTP stream error");
                break;
            }
        }
    }

    drop(pcm_tx);
    if let Some(handle) = play_handle {
        if let Ok(Err(err)) = handle.await {
            warn!(media_id = %event.media_id, error = %err, "audio playback failed");
        }
    }
    drop(_playing_guard);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn play_ev(id: &str) -> MediaOutEvent {
        MediaOutEvent {
            media_id: id.into(),
            action: MediaAction::Play,
            channel: "default".into(),
            priority: 0,
            replace_key: None,
            interrupt: false,
            mime: Some("audio/pcm".into()),
            sample_rate: Some(24_000),
            ttl_sec: None,
            ts: 1000.0,
        }
    }

    fn with(mut ev: MediaOutEvent, f: impl FnOnce(&mut MediaOutEvent)) -> MediaOutEvent {
        f(&mut ev);
        ev
    }

    fn stop_ev(media_id: Option<&str>, channel: Option<&str>) -> MediaOutEvent {
        with(play_ev(""), |e| {
            e.action = MediaAction::Stop;
            e.media_id = media_id.unwrap_or("").into();
            e.channel = channel.unwrap_or("").into();
            e.mime = None;
        })
    }

    #[test]
    fn priority_replace_interrupt_and_stale_complete() {
        let mut s = PlaybackScheduler::new();
        let ScheduleDecision::Start(a) = s.apply(play_ev("m1"), 1000.0) else {
            panic!()
        };
        let items = [
            with(play_ev("low"), |e| e.priority = 1),
            with(play_ev("h1"), |e| e.priority = 10),
            with(play_ev("h2"), |e| e.priority = 10),
            with(play_ev("s1"), |e| {
                e.priority = 5;
                e.replace_key = Some("sec".into());
            }),
            with(play_ev("s2"), |e| {
                e.priority = 5;
                e.replace_key = Some("sec".into());
            }),
        ];
        for ev in items {
            assert_eq!(s.apply(ev, 1000.0), ScheduleDecision::Noop);
        }
        let order: Vec<&str> = s.queue().iter().map(|m| m.media_id.as_str()).collect();
        assert_eq!(order, vec!["h1", "h2", "s2", "low"]);

        let urg = with(play_ev("urg"), |e| e.interrupt = true);
        let ScheduleDecision::Start(b) = s.apply(urg, 1001.0) else {
            panic!()
        };
        assert_eq!(b.event.media_id, "urg");
        assert_eq!(s.complete(a.gen_id, 1001.5), ScheduleDecision::Noop);
        let ScheduleDecision::Start(c) = s.complete(b.gen_id, 1002.0) else {
            panic!()
        };
        assert_eq!(c.event.media_id, "h1");
    }

    #[test]
    fn ptt_suppression_and_text_only_skip() {
        let mut s = PlaybackScheduler::new();
        assert!(matches!(
            s.apply(play_ev("a"), 1000.0),
            ScheduleDecision::Start(_)
        ));
        let txt = with(play_ev("txt"), |e| {
            e.mime = None;
            e.interrupt = true;
        });
        assert_eq!(s.apply(txt, 1000.2), ScheduleDecision::Noop);
        assert_eq!(s.active().unwrap().event.media_id, "a");

        assert_eq!(s.apply(play_ev("q"), 1000.3), ScheduleDecision::Noop);
        assert_eq!(s.set_suppressed(true, 1001.0), ScheduleDecision::StopActive);
        assert!(s.active().is_none() && s.queue().is_empty());
        let bleed = with(play_ev("bleed"), |e| e.interrupt = true);
        assert_eq!(s.apply(bleed, 1002.0), ScheduleDecision::Noop);
        assert_eq!(s.set_suppressed(false, 1003.0), ScheduleDecision::Noop);
        let ScheduleDecision::Start(r) = s.apply(play_ev("reply"), 1003.5) else {
            panic!()
        };
        assert_eq!(r.event.media_id, "reply");
    }

    #[test]
    fn stop_precedence_and_ttl_expiry() {
        let mut s = PlaybackScheduler::new();
        let a1 = with(play_ev("a1"), |e| e.channel = "sec".into());
        let b1 = with(play_ev("b1"), |e| e.channel = "sec".into());
        let c1 = with(play_ev("c1"), |e| {
            e.channel = "reply".into();
            e.ttl_sec = Some(10.0);
        });
        let exp = with(play_ev("exp"), |e| e.ttl_sec = Some(2.0));
        let stale = with(play_ev("stale"), |e| e.ttl_sec = Some(1.0));
        assert!(matches!(s.apply(a1, 1000.0), ScheduleDecision::Start(_)));
        for ev in [b1, c1, exp] {
            assert_eq!(s.apply(ev, 1000.0), ScheduleDecision::Noop);
        }
        assert_eq!(s.apply(stale, 1001.0), ScheduleDecision::Noop);
        assert_eq!(
            s.apply(stop_ev(Some("b1"), Some("reply")), 1001.0),
            ScheduleDecision::Noop
        );
        let ScheduleDecision::Start(p) = s.apply(stop_ev(None, Some("sec")), 1003.0) else {
            panic!()
        };
        assert_eq!(p.event.media_id, "c1");
        assert_eq!(
            s.apply(stop_ev(None, Some("*")), 1004.0),
            ScheduleDecision::StopActive
        );
        assert!(s.active().is_none() && s.queue().is_empty());
    }

    fn build_wav(sample_rate: u32, channels: u16, extra_junk: bool, pcm: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(b"RIFF\0\0\0\0WAVE");
        if extra_junk {
            out.extend_from_slice(b"JUNK");
            out.extend_from_slice(&5u32.to_le_bytes());
            out.extend_from_slice(&[1, 2, 3, 4, 5, 0]);
        }
        out.extend_from_slice(b"fmt ");
        out.extend_from_slice(&16u32.to_le_bytes());
        out.extend_from_slice(&1u16.to_le_bytes());
        out.extend_from_slice(&channels.to_le_bytes());
        out.extend_from_slice(&sample_rate.to_le_bytes());
        out.extend_from_slice(&(sample_rate * channels as u32 * 2).to_le_bytes());
        out.extend_from_slice(&(channels * 2).to_le_bytes());
        out.extend_from_slice(&16u16.to_le_bytes());
        out.extend_from_slice(b"data");
        out.extend_from_slice(&(pcm.len() as u32).to_le_bytes());
        out.extend_from_slice(pcm);
        out.extend_from_slice(b"LIST\x04\0\0\0INFO");
        out
    }

    #[test]
    fn wav_and_l16_decoders_validate_and_decode_correctly() {
        let pcm: Vec<u8> = (0u16..16).flat_map(|s| s.to_le_bytes()).collect();
        let wav = build_wav(24_000, 1, true, &pcm);
        let (mut dec, mut collected, mut detected) = (WavStreamDecoder::new(), Vec::new(), None);
        for piece in wav.chunks(3) {
            let (fmt, out) = dec.push(piece).unwrap();
            detected = fmt.or(detected);
            if let Some(b) = out {
                assert_eq!(b.len() % 2, 0);
                collected.extend_from_slice(&b);
            }
        }
        assert_eq!(
            detected,
            Some(AudioFormat {
                sample_rate: 24_000,
                channels: 1
            })
        );
        assert_eq!(collected, pcm);

        assert!(WavStreamDecoder::new().push(b"OggS000000000000").is_err());
        let mut bad_bits = build_wav(16_000, 1, false, &[0, 0, 0, 0]);
        bad_bits[34..36].copy_from_slice(&8u16.to_le_bytes());
        assert!(WavStreamDecoder::new().push(&bad_bits).is_err());
        assert!(WavStreamDecoder::new()
            .push(&build_wav(500_000, 1, false, &[0, 0]))
            .is_err());
        assert!(WavStreamDecoder::new()
            .push(&build_wav(16_000, 6, false, &[0, 0]))
            .is_err());

        let mut l16 =
            StreamDecoder::for_media("audio/L16; rate=24000; channels=1", None, None).unwrap();
        assert_eq!(
            l16.push(&[0x12, 0x34, 0xAB]).unwrap().1.unwrap().as_ref(),
            &[0x34, 0x12]
        );
        assert_eq!(
            l16.push(&[0xCD]).unwrap().1.unwrap().as_ref(),
            &[0xCD, 0xAB]
        );
        assert!(StreamDecoder::for_media("audio/pcm; rate=999999", None, None).is_err());
        assert!(StreamDecoder::for_media("audio/pcm; channels=4", None, None).is_err());
        assert_eq!(
            parse_mime("audio/L16; rate=24000; channels=2"),
            ("audio/l16".into(), Some(24_000), Some(2))
        );
    }
}
