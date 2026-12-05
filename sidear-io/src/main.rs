//! `sidear-io`: thin native Audio I/O sidecar for Sidear.
//!
//! Wires OS-level self-excluded loopback capture (`sys`), optional continuous ambient
//! mic (`mic`), Push-to-Talk private query track (`ptt`, `?role=query`),
//! Single Playback Authority (`media.out`), and optional RAII audio ducking.

mod backend;
mod config;
mod playback;
mod protocol;

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::{mpsc, Notify};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};
use tracing_subscriber::EnvFilter;

use crate::backend::{CaptureConfig, CaptureKind, PttEvent, CAPTURE_SAMPLE_RATE};
use crate::config::Config;
use crate::playback::run_playback_loop;
use crate::protocol::{AudioUploader, EventSubscriber, MediaClient, ServerEndpoint, TrackRole};

const PTT_MIC_JOIN_TIMEOUT: Duration = Duration::from_millis(200);

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("sidear_io=info")),
        )
        .init();

    let cfg = Config::parse_env();
    let endpoint = ServerEndpoint::new(&cfg.server, &cfg.session).unwrap_or_else(|err| {
        eprintln!("error: {err}");
        std::process::exit(2);
    });
    let media_client = MediaClient::new(endpoint.clone()).unwrap_or_else(|err| {
        eprintln!("error: {err}");
        std::process::exit(1);
    });

    let _duck_guard = cfg.duck.and_then(|level| match backend::start_duck(level, cfg.include_pid) {
        Ok(guard) => {
            info!(duck = level, include_pid = ?cfg.include_pid, "audio ducking active");
            Some(guard)
        }
        Err(err) => {
            warn!(duck = level, error = %err, "audio ducking unavailable; continuing");
            None
        }
    });

    let cancel = CancellationToken::new();
    let mut tasks: Vec<JoinHandle<()>> = Vec::new();

    info!(
        server = %cfg.server, session = %cfg.session,
        sys = cfg.sys, mic = cfg.mic, play = cfg.play, ptt = cfg.ptt, chunk_ms = cfg.chunk_ms,
        "starting sidear-io"
    );

    // 1. Preemptible Single Playback Authority (`media.out` -> MediaStore -> OS playback).
    let local_stop = if cfg.play {
        let (media_tx, media_rx) = mpsc::channel(64);
        let notify = Arc::new(Notify::new());
        tasks.push(EventSubscriber::spawn(
            endpoint.clone(),
            media_client.clone(),
            media_tx,
            cancel.clone(),
        ));
        tasks.push(tokio::spawn(run_playback_loop(
            media_client.clone(),
            media_rx,
            notify.clone(),
            cancel.clone(),
        )));
        Some(notify)
    } else {
        None
    };

    // 2. Self-excluded system loopback capture (`sys`, role=ambient).
    if cfg.sys {
        let cap_cfg = CaptureConfig {
            kind: CaptureKind::Loopback {
                exclude_self: cfg.include_pid.is_none(),
                include_pid: cfg.include_pid,
                device: cfg.sys_device.clone(),
            },
            sample_rate: CAPTURE_SAMPLE_RATE,
            chunk_ms: cfg.chunk_ms,
        };
        let (pcm_tx, mut pcm_rx) = mpsc::channel::<Bytes>(64);
        match backend::spawn_capture(cap_cfg, pcm_tx, cancel.clone()) {
            Ok(cap_handle) => {
                let (uploader, up_handle) = AudioUploader::spawn(
                    endpoint.clone(),
                    "sys",
                    TrackRole::Ambient,
                    cancel.clone(),
                );
                let fc = cancel.clone();
                tasks.extend([
                    cap_handle,
                    up_handle,
                    tokio::spawn(async move {
                        loop {
                            tokio::select! {
                                biased;
                                _ = fc.cancelled() => return,
                                chunk = pcm_rx.recv() => match chunk {
                                    Some(pcm) => { let _ = uploader.try_send_pcm(pcm); }
                                    None => return,
                                }
                            }
                        }
                    }),
                ]);
            }
            Err(err) => warn!(track = "sys", error = %err, "system loopback capture unavailable"),
        }
    }

    // 3. Persistent PTT uploader (`ptt`, role=query) + optional continuous ambient mic (`mic`).
    let ptt_uploader = cfg.ptt.then(|| {
        let (up, h) =
            AudioUploader::spawn(endpoint.clone(), "ptt", TrackRole::Query, cancel.clone());
        tasks.push(h);
        up
    });

    let mic_ptt_gate_tx = if cfg.mic {
        let cap_cfg = CaptureConfig {
            kind: CaptureKind::Mic { device: cfg.mic_device.clone() },
            sample_rate: CAPTURE_SAMPLE_RATE,
            chunk_ms: cfg.chunk_ms,
        };
        let (pcm_tx, mut pcm_rx) = mpsc::channel::<Bytes>(64);
        match backend::spawn_capture(cap_cfg, pcm_tx, cancel.clone()) {
            Ok(cap_handle) => {
                let (mic_up, up_handle) = AudioUploader::spawn(
                    endpoint.clone(),
                    "mic",
                    TrackRole::Ambient,
                    cancel.clone(),
                );
                let (gate_tx, mut gate_rx) = mpsc::channel::<bool>(16);
                let ptt_up = ptt_uploader.clone();
                let fc = cancel.clone();
                tasks.extend([
                    cap_handle,
                    up_handle,
                    tokio::spawn(async move {
                        let mut ptt_active = false;
                        loop {
                            tokio::select! {
                                biased;
                                _ = fc.cancelled() => {
                                    if ptt_active {
                                        if let Some(up) = &ptt_up { up.send_eos().await; }
                                    }
                                    return;
                                }
                                gate = gate_rx.recv() => match gate {
                                    Some(true) => ptt_active = true,
                                    Some(false) => if std::mem::take(&mut ptt_active) {
                                        if let Some(up) = &ptt_up { up.send_eos().await; }
                                    },
                                    None => ptt_active = false,
                                },
                                chunk = pcm_rx.recv() => match chunk {
                                    Some(pcm) if ptt_active => {
                                        if let Some(up) = &ptt_up { let _ = up.try_send_pcm(pcm); }
                                    }
                                    Some(pcm) => { let _ = mic_up.try_send_pcm(pcm); }
                                    None => return,
                                }
                            }
                        }
                    }),
                ]);
                Some(gate_tx)
            }
            Err(err) => {
                warn!(track = "mic", error = %err, "ambient mic capture unavailable");
                None
            }
        }
    } else {
        None
    };

    // 4. Push-to-Talk listener: Pressed -> barge-in + gate mic; Released -> send EOS.
    if let Some(ptt_up) = ptt_uploader {
        let (ptt_tx, ptt_rx) = mpsc::channel::<PttEvent>(32);
        match backend::spawn_ptt(&cfg.ptt_key, ptt_tx, cancel.clone()) {
            Ok(ptt_handle) => tasks.extend([
                ptt_handle,
                tokio::spawn(run_ptt_controller(
                    ptt_rx,
                    ptt_up,
                    mic_ptt_gate_tx,
                    local_stop,
                    media_client,
                    cfg.mic_device,
                    cfg.chunk_ms,
                    cancel.clone(),
                )),
            ]),
            Err(err) => warn!(ptt_key = %cfg.ptt_key, error = %err, "PTT listener unavailable"),
        }
    }

    if let Err(err) = tokio::signal::ctrl_c().await {
        warn!(error = %err, "failed to listen for Ctrl-C");
    }
    info!("shutting down sidear-io");
    cancel.cancel();
    for handle in tasks {
        let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_ptt_controller(
    mut ptt_rx: mpsc::Receiver<PttEvent>,
    ptt_uploader: AudioUploader,
    mic_gate_tx: Option<mpsc::Sender<bool>>,
    local_stop: Option<Arc<Notify>>,
    media_client: MediaClient,
    mic_device: Option<String>,
    chunk_ms: u32,
    cancel: CancellationToken,
) {
    let mut pressed = false;
    let mut on_demand_mic: Option<(CancellationToken, JoinHandle<()>)> = None;

    loop {
        let ev = tokio::select! {
            biased;
            _ = cancel.cancelled() => break,
            ev = ptt_rx.recv() => match ev { Some(e) => e, None => break },
        };
        match ev {
            PttEvent::Pressed if !pressed => {
                pressed = true;
                debug!("PTT pressed: barge-in + opening query stream");
                if let Some(stop) = &local_stop {
                    stop.notify_one();
                }
                let stop_client = media_client.clone();
                tokio::spawn(async move {
                    if let Err(err) = stop_client.stop_media(None, None).await {
                        debug!(error = %err, "server media/stop on PTT press failed");
                    }
                });
                if let Some(gate_tx) = &mic_gate_tx {
                    let _ = gate_tx.send(true).await;
                } else {
                    on_demand_mic = spawn_on_demand_ptt_mic(
                        mic_device.clone(),
                        chunk_ms,
                        ptt_uploader.clone(),
                        cancel.child_token(),
                    );
                }
            }
            PttEvent::Released if pressed => {
                pressed = false;
                debug!("PTT released: flushing query stream with eos");
                release_ptt(&mic_gate_tx, &mut on_demand_mic, &ptt_uploader).await;
            }
            _ => {}
        }
    }
    if pressed {
        release_ptt(&mic_gate_tx, &mut on_demand_mic, &ptt_uploader).await;
    }
}

async fn release_ptt(
    mic_gate_tx: &Option<mpsc::Sender<bool>>,
    on_demand_mic: &mut Option<(CancellationToken, JoinHandle<()>)>,
    ptt_uploader: &AudioUploader,
) {
    if let Some(gate_tx) = mic_gate_tx {
        let _ = gate_tx.send(false).await;
    } else {
        if let Some((tok, handle)) = on_demand_mic.take() {
            tok.cancel();
            let _ = tokio::time::timeout(PTT_MIC_JOIN_TIMEOUT, handle).await;
        }
        ptt_uploader.send_eos().await;
    }
}

fn spawn_on_demand_ptt_mic(
    device: Option<String>,
    chunk_ms: u32,
    uploader: AudioUploader,
    cap_cancel: CancellationToken,
) -> Option<(CancellationToken, JoinHandle<()>)> {
    let cap_cfg = CaptureConfig {
        kind: CaptureKind::Mic { device },
        sample_rate: CAPTURE_SAMPLE_RATE,
        chunk_ms,
    };
    let (pcm_tx, mut pcm_rx) = mpsc::channel::<Bytes>(64);
    match backend::spawn_capture(cap_cfg, pcm_tx, cap_cancel.clone()) {
        Ok(cap_handle) => {
            let fwd = tokio::spawn(async move {
                while let Some(pcm) = pcm_rx.recv().await {
                    let _ = uploader.try_send_pcm(pcm);
                }
                let _ = cap_handle.await;
            });
            Some((cap_cancel, fwd))
        }
        Err(err) => {
            warn!(track = "ptt", error = %err, "failed to open on-demand PTT mic");
            None
        }
    }
}
