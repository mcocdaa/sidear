//! Preemptible `media.out` playback scheduler and progressive WAV/PCM stream decoder.
//!
//! Mirrors Sidear L0 (`web/src/store.ts`) identically:
//! - `action="play"`: drop expired (`ttl_sec`), `replace_key` supersedes queued item on the
//!   same slot, priority descending with FIFO tiebreak, `interrupt=true` preempts active item.
//! - `action="stop"`: exact L0 precedence (`media_id` > `channel` > all/`*`).

use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use tokio::sync::{mpsc, Notify};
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

        self.queue.retain(|q| !matches(q) && !q.is_expired(now_secs));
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
        match self.promote_next(now_secs) {
            Some(next) => ScheduleDecision::Start(next),
            None => ScheduleDecision::Noop,
        }
    }

    fn on_play(&mut self, item: MediaOutEvent, now_secs: f64) -> ScheduleDecision {
        self.queue.retain(|q| !q.is_expired(now_secs));
        if item.is_expired(now_secs) {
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

/// Keeps interleaved PCM16LE chunks aligned to `channels * 2` bytes across splits.
#[derive(Debug)]
struct PcmFramer {
    frame_bytes: usize,
    carry: Vec<u8>,
}

impl PcmFramer {
    fn new(channels: u16) -> Self {
        let frame_bytes = (channels.max(1) as usize) * 2;
        Self {
            frame_bytes,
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
        (!buf.is_empty()).then(|| buf.freeze())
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
        buf: Vec<u8>,
        offset: usize,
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
                buf: Vec::new(),
                offset: 0,
                riff_checked: false,
                skip_remaining: 0,
                format: None,
            },
        }
    }

    pub fn push(&mut self, mut chunk: &[u8]) -> Result<(Option<AudioFormat>, Option<Bytes>), String> {
        if let WavState::Data { format, remaining, framer } = &mut self.state {
            return Ok((Some(*format), emit_data(chunk, remaining, framer)));
        }
        let (format, remaining, leftover) = {
            let WavState::Header {
                buf, offset, riff_checked, skip_remaining, format,
            } = &mut self.state else {
                unreachable!()
            };
            if *skip_remaining > 0 {
                let take = chunk.len().min(*skip_remaining);
                *skip_remaining -= take;
                chunk = &chunk[take..];
            }
            if !chunk.is_empty() {
                if buf.len() - *offset + chunk.len() > MAX_WAV_HEADER_BYTES {
                    return Err("WAV header exceeded 64 KiB limit".to_string());
                }
                if *offset > 0 && *offset == buf.len() {
                    buf.clear();
                    *offset = 0;
                }
                buf.extend_from_slice(chunk);
            }
            if !*riff_checked {
                if buf.len() - *offset < 12 {
                    return Ok((None, None));
                }
                let hdr = &buf[*offset..*offset + 12];
                if &hdr[0..4] != b"RIFF" || &hdr[8..12] != b"WAVE" {
                    return Err("invalid WAV header: missing RIFF/WAVE signature".to_string());
                }
                *offset += 12;
                *riff_checked = true;
            }
            loop {
                if buf.len() - *offset < 8 {
                    return Ok((None, None));
                }
                let id: [u8; 4] = buf[*offset..*offset + 4].try_into().unwrap();
                let size = u32::from_le_bytes(buf[*offset + 4..*offset + 8].try_into().unwrap());
                if &id == b"data" {
                    let fmt = format.ok_or_else(|| "WAV 'data' before 'fmt '".to_string())?;
                    *offset += 8;
                    let rem = (size > 0 && size < 0xFFFF_FFF0).then_some(size as u64);
                    break (fmt, rem, buf[*offset..].to_vec());
                }
                let padded = (size as usize).saturating_add((size as usize) & 1);
                if &id == b"fmt " {
                    if size < 16 {
                        return Err(format!("invalid WAV 'fmt ' chunk size: {size}"));
                    }
                    if buf.len() - *offset < 8 + padded {
                        return Ok((None, None));
                    }
                    *format = Some(parse_wav_fmt(&buf[*offset + 8..*offset + 8 + size as usize])?);
                    *offset += 8 + padded;
                } else {
                    *offset += 8;
                    let avail = buf.len() - *offset;
                    if avail >= padded {
                        *offset += padded;
                    } else {
                        *skip_remaining = padded - avail;
                        buf.clear();
                        *offset = 0;
                        return Ok((None, None));
                    }
                }
            }
        };
        let mut framer = PcmFramer::new(format.channels);
        let mut rem = remaining;
        let first_pcm = emit_data(&leftover, &mut rem, &mut framer);
        self.state = WavState::Data { format, remaining: rem, framer };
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
    if !is_pcm || bits != 16 || channels == 0 || sample_rate == 0 {
        return Err(format!(
            "unsupported WAV format (fmt=0x{audio_fmt:04x}, bits={bits}, sr={sample_rate}, ch={channels})"
        ));
    }
    Ok(AudioFormat { sample_rate, channels })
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
    Raw { format: AudioFormat, framer: PcmFramer },
}

impl StreamDecoder {
    fn for_media(mime: &str, hdr_sr: Option<u32>, ev_sr: Option<u32>) -> Result<Self, String> {
        let (base, mime_rate, mime_ch) = parse_mime(mime);
        match base.as_str() {
            "audio/wav" | "audio/x-wav" | "audio/wave" => Ok(Self::Wav(WavStreamDecoder::new())),
            "audio/pcm" | "audio/l16" | "audio/raw" => {
                let format = AudioFormat {
                    sample_rate: hdr_sr.or(ev_sr).or(mime_rate).unwrap_or(DEFAULT_PCM_SAMPLE_RATE),
                    channels: mime_ch.unwrap_or(1),
                };
                Ok(Self::Raw { format, framer: PcmFramer::new(format.channels) })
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

/// Run the preemptible playback loop until `cancel` triggers or `media_rx` closes.
pub async fn run_playback_loop(
    client: MediaClient,
    mut media_rx: mpsc::Receiver<MediaOutEvent>,
    local_stop: Arc<Notify>,
    cancel: CancellationToken,
) {
    let mut scheduler = PlaybackScheduler::new();
    let (done_tx, mut done_rx) = mpsc::channel::<u64>(16);
    let mut active: Option<(CancellationToken, JoinHandle<()>)> = None;

    loop {
        let decision = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                if let Some((tok, handle)) = active.take() {
                    tok.cancel();
                    let _ = tokio::time::timeout(PREEMPT_JOIN_TIMEOUT, handle).await;
                }
                return;
            }
            _ = local_stop.notified() => scheduler.stop_all(now_epoch_secs()),
            Some(ev) = media_rx.recv() => scheduler.apply(ev, now_epoch_secs()),
            Some(gen_id) = done_rx.recv() => scheduler.complete(gen_id, now_epoch_secs()),
            else => {
                if let Some((tok, _)) = active.take() {
                    tok.cancel();
                }
                return;
            }
        };

        match decision {
            ScheduleDecision::Noop => {}
            ScheduleDecision::StopActive => {
                if let Some((tok, _)) = active.take() {
                    tok.cancel();
                }
            }
            ScheduleDecision::Start(sched) => {
                let prev = active.take().map(|(tok, h)| {
                    tok.cancel();
                    h
                });
                let utter_cancel = cancel.child_token();
                let tc = utter_cancel.clone();
                let c = client.clone();
                let dtx = done_tx.clone();
                let handle = tokio::spawn(async move {
                    if let Some(p) = prev {
                        let _ = tokio::time::timeout(PREEMPT_JOIN_TIMEOUT, p).await;
                    }
                    if !tc.is_cancelled() {
                        stream_and_play(&c, &sched.event, tc).await;
                    }
                    let _ = dtx.try_send(sched.gen_id);
                });
                active = Some((utter_cancel, handle));
            }
        }
    }
}

async fn stream_and_play(client: &MediaClient, event: &MediaOutEvent, cancel: CancellationToken) {
    if event.media_id.is_empty() {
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

    loop {
        let next = tokio::select! {
            biased;
            _ = cancel.cancelled() => break,
            item = stream.next() => item,
        };
        match next {
            Some(Ok(bytes)) => match decoder.push(&bytes) {
                Ok((Some(fmt), pcm)) => {
                    if pcm_tx.is_none() {
                        let (tx, rx) = mpsc::channel(32);
                        let pc = cancel.clone();
                        play_handle = Some(tokio::spawn(async move {
                            backend::play_pcm_stream(fmt.sample_rate, fmt.channels, rx, pc).await
                        }));
                        pcm_tx = Some(tx);
                    }
                    if let (Some(tx), Some(chunk)) = (&pcm_tx, pcm) {
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => break,
                            res = tx.send(chunk) => if res.is_err() { break; }
                        }
                    }
                }
                Ok((None, _)) => {}
                Err(err) => {
                    warn!(media_id = %event.media_id, error = %err, "media decode failed");
                    break;
                }
            },
            Some(Err(err)) => {
                warn!(media_id = %event.media_id, error = %err, "media HTTP stream error");
                break;
            }
            None => break,
        }
    }

    drop(pcm_tx);
    if let Some(handle) = play_handle {
        if let Ok(Err(err)) = handle.await {
            warn!(media_id = %event.media_id, error = %err, "audio playback failed");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn play_event(id: &str) -> MediaOutEvent {
        MediaOutEvent {
            media_id: id.to_string(),
            action: MediaAction::Play,
            channel: "default".to_string(),
            priority: 0,
            replace_key: None,
            interrupt: false,
            mime: Some("audio/pcm".to_string()),
            sample_rate: Some(24_000),
            text: None,
            reply_to: None,
            ttl_sec: None,
            ts: 1000.0,
        }
    }

    fn stop_event(media_id: Option<&str>, channel: Option<&str>) -> MediaOutEvent {
        MediaOutEvent {
            media_id: media_id.unwrap_or("").to_string(),
            action: MediaAction::Stop,
            channel: channel.unwrap_or("").to_string(),
            priority: 0,
            replace_key: None,
            interrupt: false,
            mime: None,
            sample_rate: None,
            text: None,
            reply_to: None,
            ttl_sec: None,
            ts: 1000.0,
        }
    }

    #[test]
    fn priority_ordering_and_fifo_tiebreak() {
        let mut sched = PlaybackScheduler::new();
        let gen1 = match sched.apply(play_event("m1"), 1000.0) {
            ScheduleDecision::Start(s) => s.gen_id,
            other => panic!("expected Start, got {other:?}"),
        };

        let mut low = play_event("low");
        low.priority = 1;
        let mut high1 = play_event("high1");
        high1.priority = 10;
        let mut high2 = play_event("high2");
        high2.priority = 10;
        let mut mid = play_event("mid");
        mid.priority = 5;

        assert_eq!(sched.apply(low, 1000.0), ScheduleDecision::Noop);
        assert_eq!(sched.apply(high1, 1000.0), ScheduleDecision::Noop);
        assert_eq!(sched.apply(high2, 1000.0), ScheduleDecision::Noop);
        assert_eq!(sched.apply(mid, 1000.0), ScheduleDecision::Noop);

        let order: Vec<&str> = sched.queue().iter().map(|m| m.media_id.as_str()).collect();
        assert_eq!(order, vec!["high1", "high2", "mid", "low"]);

        match sched.complete(gen1, 1001.0) {
            ScheduleDecision::Start(s) => assert_eq!(s.event.media_id, "high1"),
            other => panic!("expected Start(high1), got {other:?}"),
        }
    }

    #[test]
    fn replace_key_supersedes_queued_slot_only() {
        let mut sched = PlaybackScheduler::new();
        assert!(matches!(
            sched.apply(play_event("active"), 1000.0),
            ScheduleDecision::Start(_)
        ));
        let mut s1 = play_event("sec_1");
        s1.replace_key = Some("secretary".to_string());
        let mut s2 = play_event("sec_2");
        s2.replace_key = Some("secretary".to_string());

        assert_eq!(sched.apply(s1, 1000.0), ScheduleDecision::Noop);
        assert_eq!(sched.apply(s2, 1000.0), ScheduleDecision::Noop);
        assert_eq!(sched.queue().len(), 1);
        assert_eq!(sched.queue()[0].media_id, "sec_2");
        assert_eq!(sched.active().unwrap().event.media_id, "active");
    }

    #[test]
    fn interrupt_preempts_active_immediately_and_ignores_stale_complete() {
        let mut sched = PlaybackScheduler::new();
        let gen1 = match sched.apply(play_event("m1"), 1000.0) {
            ScheduleDecision::Start(s) => s.gen_id,
            _ => panic!("expected Start"),
        };
        let mut urgent = play_event("urgent");
        urgent.interrupt = true;
        let gen2 = match sched.apply(urgent, 1001.0) {
            ScheduleDecision::Start(s) => {
                assert_eq!(s.event.media_id, "urgent");
                s.gen_id
            }
            other => panic!("expected preemptive Start, got {other:?}"),
        };
        assert_ne!(gen1, gen2);
        assert_eq!(sched.complete(gen1, 1001.5), ScheduleDecision::Noop);
        assert_eq!(sched.active().unwrap().event.media_id, "urgent");
    }

    #[test]
    fn stop_precedence_media_id_over_channel_over_all() {
        let mut sched = PlaybackScheduler::new();
        let mut a = play_event("a1");
        a.channel = "secretary".to_string();
        let mut b = play_event("b1");
        b.channel = "secretary".to_string();
        let mut c = play_event("c1");
        c.channel = "reply".to_string();

        assert!(matches!(sched.apply(a, 1000.0), ScheduleDecision::Start(_)));
        assert_eq!(sched.apply(b, 1000.0), ScheduleDecision::Noop);
        assert_eq!(sched.apply(c, 1000.0), ScheduleDecision::Noop);

        // media_id overrides channel.
        assert_eq!(
            sched.apply(stop_event(Some("b1"), Some("reply")), 1001.0),
            ScheduleDecision::Noop
        );
        assert_eq!(sched.active().unwrap().event.media_id, "a1");
        assert_eq!(sched.queue().len(), 1);
        assert_eq!(sched.queue()[0].media_id, "c1");

        // Channel stop cancels active a1 and promotes c1.
        match sched.apply(stop_event(None, Some("secretary")), 1002.0) {
            ScheduleDecision::Start(s) => assert_eq!(s.event.media_id, "c1"),
            other => panic!("expected promotion of c1, got {other:?}"),
        }

        // Wildcard "*" stops everything.
        assert_eq!(
            sched.apply(stop_event(None, Some("*")), 1003.0),
            ScheduleDecision::StopActive
        );
        assert!(sched.active().is_none());
        assert!(sched.queue().is_empty());
    }

    #[test]
    fn ttl_drops_expired_incoming_and_queued_items() {
        let mut sched = PlaybackScheduler::new();
        let mut expired = play_event("stale");
        expired.ttl_sec = Some(5.0);
        assert_eq!(sched.apply(expired, 1005.0), ScheduleDecision::Noop);
        assert!(sched.active().is_none());

        let gen1 = match sched.apply(play_event("active"), 1000.0) {
            ScheduleDecision::Start(s) => s.gen_id,
            _ => panic!("expected Start"),
        };
        let mut short_lived = play_event("short");
        short_lived.ttl_sec = Some(2.0);
        let mut fresh = play_event("fresh");
        fresh.ttl_sec = Some(10.0);

        assert_eq!(sched.apply(short_lived, 1000.5), ScheduleDecision::Noop);
        assert_eq!(sched.apply(fresh, 1000.5), ScheduleDecision::Noop);

        match sched.complete(gen1, 1003.0) {
            ScheduleDecision::Start(s) => assert_eq!(s.event.media_id, "fresh"),
            other => panic!("expected Start(fresh), got {other:?}"),
        }
    }

    fn build_wav(sample_rate: u32, channels: u16, extra_junk: bool, pcm: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(b"RIFF");
        out.extend_from_slice(&0u32.to_le_bytes());
        out.extend_from_slice(b"WAVE");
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
        out.extend_from_slice(b"LIST");
        out.extend_from_slice(&4u32.to_le_bytes());
        out.extend_from_slice(b"INFO");
        out
    }

    #[test]
    fn wav_decoder_handles_fragmented_chunks_and_extra_subchunks() {
        let pcm: Vec<u8> = (0u16..16).flat_map(|s| s.to_le_bytes()).collect();
        let wav = build_wav(24_000, 1, true, &pcm);
        let mut dec = WavStreamDecoder::new();
        let mut collected = Vec::new();
        let mut detected = None;

        for piece in wav.chunks(3) {
            let (fmt, out) = dec.push(piece).unwrap();
            if fmt.is_some() {
                detected = fmt;
            }
            if let Some(b) = out {
                assert_eq!(b.len() % 2, 0);
                collected.extend_from_slice(&b);
            }
        }
        assert_eq!(detected, Some(AudioFormat { sample_rate: 24_000, channels: 1 }));
        assert_eq!(collected, pcm);
    }

    #[test]
    fn wav_decoder_rejects_non_riff_and_non_16bit() {
        let mut bad = WavStreamDecoder::new();
        assert!(bad.push(b"OggS000000000000").is_err());

        let mut wav = build_wav(16_000, 1, false, &[0, 0, 0, 0]);
        wav[34..36].copy_from_slice(&8u16.to_le_bytes());
        let mut dec = WavStreamDecoder::new();
        assert!(dec.push(&wav).is_err());
    }

    #[test]
    fn parse_mime_extracts_rate_and_channels() {
        assert_eq!(
            parse_mime("audio/L16; rate=24000; channels=2"),
            ("audio/l16".to_string(), Some(24_000), Some(2))
        );
        assert_eq!(parse_mime("Audio/WAV"), ("audio/wav".to_string(), None, None));
    }
}
