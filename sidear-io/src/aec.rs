//! Pure-Rust WebRTC AEC3 + noise suppression pipeline for `sidear-io`.
//!
//! When both `--sys` (far-end loopback) and `--mic` (near-end microphone) are active,
//! feeds `sys` frames as the far-end render reference into `sonora` WebRTC AEC3 so
//! loudspeaker echo leaking into the microphone is cancelled before PCM reaches the
//! Sidear kernel or ASR — while preserving full-duplex double-talk.

use bytes::{Bytes, BytesMut};
use sonora::config::{EchoCanceller, HighPassFilter};
use sonora::{AudioProcessing, Config as ApmConfig, StreamConfig};
use tracing::warn;

use crate::backend::CAPTURE_SAMPLE_RATE;

/// WebRTC AEC3 processes 10ms frames: 160 samples (320 bytes) at 16 kHz mono PCM16LE.
pub const AEC_FRAME_SAMPLES: usize = (CAPTURE_SAMPLE_RATE as usize) / 100;

/// Streaming 16 kHz mono PCM16LE acoustic echo canceller backed by pure-Rust `sonora`.
pub struct AecProcessor {
    apm: AudioProcessing,
    render_carry: Vec<i16>,
    capture_carry: Vec<i16>,
    render_scratch: [i16; AEC_FRAME_SAMPLES],
    capture_out: [i16; AEC_FRAME_SAMPLES],
    /// Count of unprocessed render 10ms frames fed since the last capture 10ms frame.
    render_frames_ahead: usize,
}

impl AecProcessor {
    pub fn new() -> Self {
        let config = ApmConfig {
            high_pass_filter: Some(HighPassFilter::default()),
            echo_canceller: Some(EchoCanceller::default()),
            ..Default::default()
        };
        let stream_cfg = StreamConfig::new(CAPTURE_SAMPLE_RATE, 1);
        let apm = AudioProcessing::builder()
            .config(config)
            .render_config(stream_cfg)
            .capture_config(stream_cfg)
            .build();
        Self {
            apm,
            render_carry: Vec::with_capacity(AEC_FRAME_SAMPLES * 4),
            capture_carry: Vec::with_capacity(AEC_FRAME_SAMPLES * 4),
            render_scratch: [0i16; AEC_FRAME_SAMPLES],
            capture_out: [0i16; AEC_FRAME_SAMPLES],
            render_frames_ahead: 0,
        }
    }

    /// Feed far-end (`sys`) PCM16LE mono bytes as the echo reference signal.
    pub fn feed_render_pcm(&mut self, pcm: &[u8]) {
        push_pcm16le(&mut self.render_carry, pcm);
        while self.render_carry.len() >= AEC_FRAME_SAMPLES {
            let frame: [i16; AEC_FRAME_SAMPLES] = self.render_carry[..AEC_FRAME_SAMPLES]
                .try_into()
                .expect("exact 10ms render frame");
            self.render_carry.drain(..AEC_FRAME_SAMPLES);
            if let Err(err) = self
                .apm
                .process_render_i16(&frame, &mut self.render_scratch)
            {
                warn!(error = %err, "AEC render frame processing failed");
            } else {
                self.render_frames_ahead = self.render_frames_ahead.saturating_add(1).min(50);
            }
        }
    }

    /// Process near-end (`mic`) PCM16LE mono bytes, returning echo-cancelled PCM16LE bytes.
    pub fn process_capture_pcm(&mut self, pcm: &[u8]) -> Bytes {
        push_pcm16le(&mut self.capture_carry, pcm);
        let num_frames = self.capture_carry.len() / AEC_FRAME_SAMPLES;
        if num_frames == 0 {
            return Bytes::new();
        }
        let mut out = BytesMut::with_capacity(num_frames * AEC_FRAME_SAMPLES * 2);
        let zero_frame = [0i16; AEC_FRAME_SAMPLES];
        for _ in 0..num_frames {
            // Keep AEC3's render clock ticking when WASAPI loopback emits 0 packets during silence.
            if self.render_frames_ahead == 0 {
                let _ = self
                    .apm
                    .process_render_i16(&zero_frame, &mut self.render_scratch);
            } else {
                self.render_frames_ahead -= 1;
            }
            let frame: [i16; AEC_FRAME_SAMPLES] = self.capture_carry[..AEC_FRAME_SAMPLES]
                .try_into()
                .expect("exact 10ms capture frame");
            self.capture_carry.drain(..AEC_FRAME_SAMPLES);
            match self.apm.process_capture_i16(&frame, &mut self.capture_out) {
                Ok(()) => write_pcm16le(&mut out, &self.capture_out),
                Err(err) => {
                    warn!(error = %err, "AEC capture frame processing failed; passing raw frame");
                    write_pcm16le(&mut out, &frame);
                }
            }
        }
        out.freeze()
    }
}

impl Default for AecProcessor {
    fn default() -> Self {
        Self::new()
    }
}

fn push_pcm16le(dst: &mut Vec<i16>, pcm: &[u8]) {
    let (chunks, _) = pcm.as_chunks::<2>();
    dst.reserve(chunks.len());
    for pair in chunks {
        dst.push(i16::from_le_bytes(*pair));
    }
}

fn write_pcm16le(dst: &mut BytesMut, samples: &[i16]) {
    for &sample in samples {
        dst.extend_from_slice(&sample.to_le_bytes());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pcm_rms(pcm: &[u8]) -> f64 {
        let (chunks, _) = pcm.as_chunks::<2>();
        if chunks.is_empty() {
            return 0.0;
        }
        let sum_sq: f64 = chunks
            .iter()
            .map(|c| f64::from(i16::from_le_bytes(*c)).powi(2))
            .sum();
        (sum_sq / chunks.len() as f64).sqrt()
    }

    fn samples_to_bytes(samples: &[i16]) -> Vec<u8> {
        let mut out = Vec::with_capacity(samples.len() * 2);
        for &s in samples {
            out.extend_from_slice(&s.to_le_bytes());
        }
        out
    }

    /// Generate deterministic speech-burst broadband audio (active syllables + brief pauses)
    /// matching real conversational acoustics for AEC3 delay-estimator convergence.
    fn synth_far_end(total_samples: usize) -> Vec<i16> {
        let mut state: u64 = 0x1234_5678_9abc_def1;
        (0..total_samples)
            .map(|i| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                let noise = ((state >> 40) as f64 / (1u64 << 23) as f64) - 1.0;
                let t = i as f64 / CAPTURE_SAMPLE_RATE as f64;
                let active = (t * 9.4).sin() > -0.3;
                let amp = if active { 10_000.0 } else { 40.0 };
                (noise * amp).clamp(-30_000.0, 30_000.0) as i16
            })
            .collect()
    }

    #[test]
    fn aec3_attenuates_delayed_loudspeaker_echo_strongly() {
        let mut aec = AecProcessor::new();
        let total_frames = 500; // 5.0 seconds
        let total_samples = total_frames * AEC_FRAME_SAMPLES;
        let far = synth_far_end(total_samples);
        let delay_samples = 960; // 60ms acoustic loudspeaker-to-mic delay
        let mut mic_raw = vec![0i16; total_samples];
        for i in delay_samples..total_samples {
            mic_raw[i] = (f64::from(far[i - delay_samples]) * 0.5) as i16;
        }

        let mut raw_tail = Vec::new();
        let mut clean_tail = Vec::new();
        for f in 0..total_frames {
            let start = f * AEC_FRAME_SAMPLES;
            let end = start + AEC_FRAME_SAMPLES;
            let far_bytes = samples_to_bytes(&far[start..end]);
            let mic_bytes = samples_to_bytes(&mic_raw[start..end]);
            aec.feed_render_pcm(&far_bytes);
            let out = aec.process_capture_pcm(&mic_bytes);
            assert_eq!(out.len(), AEC_FRAME_SAMPLES * 2);
            if f >= 350 {
                raw_tail.extend_from_slice(&mic_bytes);
                clean_tail.extend_from_slice(&out);
            }
        }

        let rms_before = pcm_rms(&raw_tail);
        let rms_after = pcm_rms(&clean_tail);
        assert!(
            rms_before > 1500.0,
            "expected strong echo input: {rms_before}"
        );
        let reduction_db = 20.0 * (rms_before / rms_after.max(1.0)).log10();
        assert!(
            reduction_db >= 15.0,
            "expected >=15 dB echo cancellation, got {reduction_db:.1} dB (before={rms_before:.1}, after={rms_after:.1})"
        );
    }

    #[test]
    fn aec3_preserves_near_end_speech_during_silent_render_gaps() {
        let mut aec = AecProcessor::new();
        let total_frames = 100; // 1.0 second with NO render packets (WASAPI silent gap)
        let mut out_tail = Vec::new();
        for f in 0..total_frames {
            let mut near = [0i16; AEC_FRAME_SAMPLES];
            for (j, slot) in near.iter_mut().enumerate() {
                let idx = f * AEC_FRAME_SAMPLES + j;
                let t = idx as f64 / CAPTURE_SAMPLE_RATE as f64;
                let env = 0.6 + 0.4 * (2.0 * std::f64::consts::PI * 4.0 * t).sin();
                *slot = (8000.0 * env * (2.0 * std::f64::consts::PI * 330.0 * t).sin()) as i16;
            }
            let out = aec.process_capture_pcm(&samples_to_bytes(&near));
            assert_eq!(out.len(), AEC_FRAME_SAMPLES * 2);
            if f >= 40 {
                out_tail.extend_from_slice(&out);
            }
        }
        let rms = pcm_rms(&out_tail);
        assert!(
            rms > 3000.0,
            "near-end speech must survive when render is silent, got rms={rms:.1}"
        );
    }
}
