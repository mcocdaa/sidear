//! `sidear-io`: thin native Audio I/O sidecar for Sidear.
//!
//! Wires OS-level self-excluded loopback capture (`sys`), optional continuous ambient
//! mic (`mic`), Push-to-Talk private query track (`ptt`, `?role=query`),
//! Single Playback Authority (`media.out`), and optional RAII audio ducking.

mod aec;
mod backend;
mod config;
mod playback;
mod protocol;

use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};
use tracing_subscriber::EnvFilter;

use crate::aec::AecProcessor;
use crate::backend::{CaptureConfig, CaptureKind, PttEvent, CAPTURE_SAMPLE_RATE};
use crate::config::Config;
use crate::playback::run_playback_loop;
use crate::protocol::{AudioUploader, EventSubscriber, MediaClient, ServerEndpoint, TrackRole};

/// Must exceed Linux `CAPTURE_STOP_GRACE` (250ms) so in-flight capture finishes before EOS.
const PTT_MIC_JOIN_TIMEOUT: Duration = Duration::from_millis(400);
/// Shared safety auto-release ceiling for both Linux Enter-toggle and Windows global PTT.
const PTT_MAX_HOLD: Duration = Duration::from_secs(60);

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

    // Always recover stale crash duck snapshots on startup, even when `--duck` is not passed.
    backend::recover_stale_duck();
    let _duck_guard =
        cfg.duck
            .and_then(|level| match backend::start_duck(level, cfg.include_pid) {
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
    let explicit_sys_device = cfg
        .sys_device
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty());

    // Linux default monitor shares the playback sink; gate `sys` while playing (+150ms tail).
    let linux_half_duplex_gate =
        (cfg!(target_os = "linux") && cfg.sys && cfg.play && !explicit_sys_device)
            .then(|| Arc::new(AtomicBool::new(false)));
    if linux_half_duplex_gate.is_some() {
        warn!(
            "Linux default loopback shares playback sink; enabling half-duplex playback gate (150ms tail) to prevent TTS->ASR feedback loop (pass --sys-device <isolated-monitor> for full-duplex)"
        );
    }

    let aec_requested = cfg.sys && cfg.mic && cfg.aec;
    info!(
        version = env!("CARGO_PKG_VERSION"), server = %cfg.server, session = %cfg.session,
        sys = cfg.sys, mic = cfg.mic, aec_requested, play = cfg.play, ptt = cfg.ptt,
        chunk_ms = cfg.chunk_ms,
        "starting sidear-io"
    );

    // 1. Preemptible Single Playback Authority (`media.out` -> MediaStore -> OS playback).
    let ptt_hold_tx = if cfg.play {
        let (media_tx, media_rx) = mpsc::channel(64);
        let (hold_tx, hold_rx) = if cfg.ptt {
            let (tx, rx) = mpsc::channel::<bool>(16);
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        tasks.push(EventSubscriber::spawn(
            endpoint.clone(),
            media_client.clone(),
            media_tx,
            cancel.clone(),
        ));
        tasks.push(tokio::spawn(run_playback_loop(
            media_client.clone(),
            media_rx,
            hold_rx,
            linux_half_duplex_gate.clone(),
            cancel.clone(),
        )));
        hold_tx
    } else {
        None
    };

    // 2. Self-excluded system loopback capture (`sys`, role=ambient).
    // When dual-track AEC3 is active, mirror `sys` PCM into a bounded non-blocking channel.
    let mut aec_ref_rx = None;
    if cfg.sys {
        let cap_cfg = CaptureConfig {
            kind: CaptureKind::Loopback {
                exclude_self: cfg.include_pid.is_none() && !explicit_sys_device,
                include_pid: cfg.include_pid,
                device: cfg.sys_device.clone(),
                mute_gate: linux_half_duplex_gate,
            },
            sample_rate: CAPTURE_SAMPLE_RATE,
            chunk_ms: cfg.chunk_ms,
        };
        let (pcm_tx, mut pcm_rx) = mpsc::channel::<Bytes>(64);
        match backend::spawn_capture(cap_cfg, pcm_tx, cancel.clone()).await {
            Ok(cap_handle) => {
                let aec_ref_tx = aec_requested.then(|| {
                    let (tx, rx) = mpsc::channel::<Bytes>(64);
                    aec_ref_rx = Some(rx);
                    tx
                });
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
                        while let Some(pcm) = tokio::select! {
                            biased;
                            _ = fc.cancelled() => None,
                            c = pcm_rx.recv() => c,
                        } {
                            if let Some(ref tx) = aec_ref_tx {
                                let _ = tx.try_send(pcm.clone());
                            }
                            let _ = uploader.try_send_pcm(pcm);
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
            kind: CaptureKind::Mic {
                device: cfg.mic_device.clone(),
            },
            sample_rate: CAPTURE_SAMPLE_RATE,
            chunk_ms: cfg.chunk_ms,
        };
        let (pcm_tx, pcm_rx) = mpsc::channel::<Bytes>(64);
        match backend::spawn_capture(cap_cfg, pcm_tx, cancel.clone()).await {
            Ok(cap_handle) => {
                let (mic_up, up_handle) = AudioUploader::spawn(
                    endpoint.clone(),
                    "mic",
                    TrackRole::Ambient,
                    cancel.clone(),
                );
                let (gate_tx, gate_rx) = mpsc::channel::<bool>(16);
                let aec_pipe = aec_ref_rx.map(|rx| {
                    info!(
                        aec = true,
                        "WebRTC AEC3 echo cancellation active on mic (far-end reference: sys)"
                    );
                    (AecProcessor::new(), rx)
                });
                tasks.extend([
                    cap_handle,
                    up_handle,
                    tokio::spawn(run_mic_router(
                        pcm_rx,
                        gate_rx,
                        mic_up,
                        ptt_uploader.clone(),
                        aec_pipe,
                        cancel.clone(),
                    )),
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

    // 4. Push-to-Talk listener: Pressed -> suppress playback + gate mic; Released -> flush EOS.
    if let Some(ptt_up) = ptt_uploader {
        let (ptt_tx, ptt_rx) = mpsc::channel::<PttEvent>(32);
        match backend::spawn_ptt(&cfg.ptt_key, ptt_tx, cancel.clone()) {
            Ok(ptt_handle) => tasks.extend([
                ptt_handle,
                tokio::spawn(run_ptt_controller(
                    ptt_rx,
                    ptt_up,
                    mic_ptt_gate_tx,
                    ptt_hold_tx,
                    media_client,
                    cfg.mic_device,
                    cfg.chunk_ms,
                    PTT_MAX_HOLD,
                    cancel.clone(),
                )),
            ]),
            Err(err) => warn!(ptt_key = %cfg.ptt_key, error = %err, "PTT listener unavailable"),
        }
    }

    wait_for_shutdown_signal().await;
    info!("shutting down sidear-io");
    cancel.cancel();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    for handle in tasks {
        let _ = tokio::time::timeout_at(deadline, handle).await;
    }
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        tokio::select! {
            res = tokio::signal::ctrl_c() => if let Err(e) = res { warn!(error = %e, "Ctrl-C error"); },
            _ = async { if let Some(s) = sigterm.as_mut() { s.recv().await; } else { std::future::pending::<()>().await; } } => {}
        }
    }
    #[cfg(windows)]
    {
        use tokio::signal::windows::{ctrl_break, ctrl_close};
        let (mut cb, mut cc) = (ctrl_break().ok(), ctrl_close().ok());
        tokio::select! {
            res = tokio::signal::ctrl_c() => if let Err(e) = res { warn!(error = %e, "Ctrl-C error"); },
            _ = async { if let Some(s) = cb.as_mut() { s.recv().await; } else { std::future::pending::<()>().await; } } => {}
            _ = async { if let Some(s) = cc.as_mut() { s.recv().await; } else { std::future::pending::<()>().await; } } => {}
        }
    }
    #[cfg(not(any(unix, windows)))]
    if let Err(e) = tokio::signal::ctrl_c().await {
        warn!(error = %e, "Ctrl-C error");
    }
}

/// Routes continuous mic capture between public `mic` (`ambient`) and private `ptt` (`query`),
/// applying optional WebRTC AEC3 echo cancellation and strictly draining buffered chunks to
/// the outgoing track before flipping `ptt_active`.
async fn run_mic_router(
    mut pcm_rx: mpsc::Receiver<Bytes>,
    mut gate_rx: mpsc::Receiver<bool>,
    mic_up: AudioUploader,
    ptt_up: Option<AudioUploader>,
    mut aec_pipe: Option<(AecProcessor, mpsc::Receiver<Bytes>)>,
    cancel: CancellationToken,
) {
    let mut ptt_active = false;
    let mut gate_open = true;
    loop {
        let uploader = if ptt_active {
            ptt_up.as_ref()
        } else {
            Some(&mic_up)
        };
        let send = |pcm| {
            if let Some(up) = uploader {
                up.try_send_pcm(pcm);
            }
        };
        let deadline = aec_pipe
            .as_ref()
            .and_then(|(aec, _)| aec.capture_deadline());
        let next_gate = tokio::select! {
            biased;
            _ = cancel.cancelled() => None,
            reference = async {
                match aec_pipe.as_mut() {
                    Some((_, rx)) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                if let Some((aec, _)) = aec_pipe.as_mut() {
                    if let Some(far) = reference {
                        aec.feed_render_pcm(&far);
                    } else {
                        while let Some(pcm) = aec.release_capture() { send(pcm); }
                        send(aec.finish_capture());
                        warn!(aec = false, "system loopback reference closed; forwarding mic without AEC");
                        aec_pipe = None;
                    }
                }
                continue;
            }
            _ = async { if let Some(at) = deadline { tokio::time::sleep_until(at.into()).await } },
                if deadline.is_some() => {
                    if let Some((aec, _)) = aec_pipe.as_mut() {
                        if let Some(pcm) = aec.release_capture() { send(pcm); }
                    }
                    continue;
                }
            gate = gate_rx.recv(), if gate_open => {
                gate_open = gate.is_some();
                let private = gate.unwrap_or(false);
                if private == ptt_active { continue; }
                Some(private)
            }
            chunk = pcm_rx.recv() => match chunk {
                Some(pcm) => {
                    match aec_pipe.as_mut() {
                        Some((aec, _)) => aec.hold_capture(std::time::Instant::now(), pcm),
                        None => send(pcm),
                    }
                    continue;
                }
                None => None,
            }
        };

        // Drain to the outgoing track, including the reference wait and any partial 10ms frame.
        if let Some((aec, refs)) = aec_pipe.as_mut() {
            while let Ok(far) = refs.try_recv() {
                aec.feed_render_pcm(&far);
            }
            while let Some(pcm) = aec.release_capture() {
                send(pcm);
            }
            while let Ok(pcm) = pcm_rx.try_recv() {
                send(aec.process_capture_pcm(&pcm));
            }
            send(aec.finish_capture());
            if next_gate.is_some() {
                // AEC's internal filter history also carries samples across calls.
                *aec = AecProcessor::new();
            }
        } else {
            while let Ok(pcm) = pcm_rx.try_recv() {
                send(pcm);
            }
        }
        let Some(private) = next_gate else { return };
        if ptt_active {
            if let Some(up) = uploader {
                up.send_eos().await;
            }
        }
        ptt_active = private;
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_ptt_controller(
    mut ptt_rx: mpsc::Receiver<PttEvent>,
    ptt_uploader: AudioUploader,
    mic_gate_tx: Option<mpsc::Sender<bool>>,
    ptt_hold_tx: Option<mpsc::Sender<bool>>,
    media_client: MediaClient,
    mic_device: Option<String>,
    chunk_ms: u32,
    max_hold: Duration,
    cancel: CancellationToken,
) {
    let mut pressed = false;
    let mut on_demand_mic: Option<(CancellationToken, JoinHandle<()>)> = None;
    let max_hold_timer = tokio::time::sleep(max_hold);
    tokio::pin!(max_hold_timer);

    loop {
        let should_press = tokio::select! {
            biased;
            _ = cancel.cancelled() => break,
            _ = &mut max_hold_timer, if pressed => {
                warn!(max_hold_sec = max_hold.as_secs(), "PTT max-hold reached; auto-releasing");
                false
            }
            ev = ptt_rx.recv() => match ev {
                Some(PttEvent::Pressed) if !pressed => true,
                Some(PttEvent::Released) if pressed => false,
                Some(PttEvent::Toggle) => !pressed,
                Some(_) => continue,
                None => break,
            },
        };

        if should_press {
            pressed = true;
            max_hold_timer
                .as_mut()
                .reset(tokio::time::Instant::now() + max_hold);
            info!(max_hold_sec = max_hold.as_secs(), "PTT active — speaking");
            if let Some(tx) = &ptt_hold_tx {
                let _ = tx.send(true).await;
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
                )
                .await;
            }
        } else {
            pressed = false;
            info!("PTT released");
            release_ptt(
                &mic_gate_tx,
                &mut on_demand_mic,
                &ptt_uploader,
                &ptt_hold_tx,
            )
            .await;
        }
    }

    if pressed {
        release_ptt(
            &mic_gate_tx,
            &mut on_demand_mic,
            &ptt_uploader,
            &ptt_hold_tx,
        )
        .await;
    }
}

async fn release_ptt(
    mic_gate_tx: &Option<mpsc::Sender<bool>>,
    on_demand_mic: &mut Option<(CancellationToken, JoinHandle<()>)>,
    ptt_uploader: &AudioUploader,
    ptt_hold_tx: &Option<mpsc::Sender<bool>>,
) {
    if let Some(gate_tx) = mic_gate_tx {
        let _ = gate_tx.send(false).await;
    } else if let Some((tok, mut handle)) = on_demand_mic.take() {
        tok.cancel();
        if tokio::time::timeout(PTT_MIC_JOIN_TIMEOUT, &mut handle)
            .await
            .is_err()
        {
            handle.abort();
            let _ = handle.await;
        }
        ptt_uploader.send_eos().await;
    }
    if let Some(tx) = ptt_hold_tx {
        let _ = tx.send(false).await;
    }
}

async fn spawn_on_demand_ptt_mic(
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
    match backend::spawn_capture(cap_cfg, pcm_tx, cap_cancel.clone()).await {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::UploadMsg;

    #[tokio::test]
    async fn mic_router_drains_buffered_chunks_before_gate_flip_preventing_privacy_leak() {
        let (pcm_tx, pcm_rx) = mpsc::channel::<Bytes>(16);
        let (gate_tx, gate_rx) = mpsc::channel::<bool>(16);
        let (mic_up, mut mic_out) = AudioUploader::test_pair();
        let (ptt_up, mut ptt_out) = AudioUploader::test_pair();
        let cancel = CancellationToken::new();

        pcm_tx.send(Bytes::from_static(b"amb1")).await.unwrap();
        gate_tx.send(true).await.unwrap();
        let router = tokio::spawn(run_mic_router(
            pcm_rx,
            gate_rx,
            mic_up,
            Some(ptt_up),
            None,
            cancel.clone(),
        ));
        assert_eq!(
            mic_out.recv().await,
            Some(UploadMsg::Pcm(Bytes::from_static(b"amb1")))
        );

        pcm_tx.send(Bytes::from_static(b"priv1")).await.unwrap();
        pcm_tx.send(Bytes::from_static(b"priv2")).await.unwrap();
        gate_tx.send(false).await.unwrap();
        assert_eq!(
            ptt_out.recv().await,
            Some(UploadMsg::Pcm(Bytes::from_static(b"priv1")))
        );
        assert_eq!(
            ptt_out.recv().await,
            Some(UploadMsg::Pcm(Bytes::from_static(b"priv2")))
        );
        assert_eq!(ptt_out.recv().await, Some(UploadMsg::Eos));

        pcm_tx.send(Bytes::from_static(b"amb2")).await.unwrap();
        assert_eq!(
            mic_out.recv().await,
            Some(UploadMsg::Pcm(Bytes::from_static(b"amb2")))
        );
        cancel.cancel();
        router.await.unwrap();
    }

    #[tokio::test]
    async fn aec_flushes_short_private_frames_before_eos_and_leaves_ambient_silent() {
        let (pcm_tx, pcm_rx) = mpsc::channel(16);
        let (gate_tx, gate_rx) = mpsc::channel(16);
        let (_ref_tx, ref_rx) = mpsc::channel(16);
        let (mic_up, mut mic_out) = AudioUploader::test_pair();
        let (ptt_up, mut ptt_out) = AudioUploader::test_pair();
        let router = tokio::spawn(run_mic_router(
            pcm_rx,
            gate_rx,
            mic_up,
            Some(ptt_up),
            Some((AecProcessor::new(), ref_rx)),
            CancellationToken::new(),
        ));
        // The router sends all pre-gate ambient data before enabling private input.
        pcm_tx.send(Bytes::from(vec![0; 320])).await.unwrap();
        gate_tx.send(true).await.unwrap();
        assert!(matches!(mic_out.recv().await, Some(UploadMsg::Pcm(_))));
        // Two legal 13ms chunks leave a 6ms remainder in AEC3's 10ms framing.
        let private = Bytes::from(vec![91; 416]);
        for _ in 0..2 {
            pcm_tx.send(private.clone()).await.unwrap();
        }
        gate_tx.send(false).await.unwrap();
        let mut n = 0;
        while let Some(UploadMsg::Pcm(pcm)) = ptt_out.recv().await {
            n += pcm.len();
        }
        assert_eq!(n, 832);
        pcm_tx.send(Bytes::from(vec![0; 640])).await.unwrap();
        drop(pcm_tx);
        assert_eq!(
            mic_out.recv().await,
            Some(UploadMsg::Pcm(Bytes::from(vec![0; 640])))
        );
        router.await.unwrap();
    }

    #[tokio::test]
    async fn ptt_controller_handles_toggle_max_hold_and_playback_suppression() {
        let (ptt_tx, ptt_rx) = mpsc::channel::<PttEvent>(8);
        let (gate_tx, mut gate_rx) = mpsc::channel::<bool>(8);
        let (hold_tx, mut hold_rx) = mpsc::channel::<bool>(8);
        let (ptt_up, _) = AudioUploader::test_pair();
        let client =
            MediaClient::new(ServerEndpoint::new("http://127.0.0.1:9", "default").unwrap())
                .unwrap();
        let cancel = CancellationToken::new();

        let ctrl = tokio::spawn(run_ptt_controller(
            ptt_rx,
            ptt_up,
            Some(gate_tx),
            Some(hold_tx),
            client,
            None,
            20,
            Duration::from_millis(50),
            cancel.clone(),
        ));

        ptt_tx.send(PttEvent::Toggle).await.unwrap();
        assert_eq!(
            (hold_rx.recv().await, gate_rx.recv().await),
            (Some(true), Some(true))
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_millis(300), gate_rx.recv())
                .await
                .unwrap(),
            Some(false)
        );
        assert_eq!(hold_rx.recv().await, Some(false));

        ptt_tx.send(PttEvent::Toggle).await.unwrap();
        assert_eq!(
            (hold_rx.recv().await, gate_rx.recv().await),
            (Some(true), Some(true))
        );
        ptt_tx.send(PttEvent::Released).await.unwrap();
        assert_eq!(
            (gate_rx.recv().await, hold_rx.recv().await),
            (Some(false), Some(false))
        );
        cancel.cancel();
        ctrl.await.unwrap();
    }

    #[tokio::test]
    async fn release_ptt_skips_eos_when_mic_failed_and_aborts_stuck_forwarder() {
        let (ptt_up, mut ptt_out) = AudioUploader::test_pair();
        let (hold_tx, mut hold_rx) = mpsc::channel::<bool>(4);
        let hold_opt = Some(hold_tx);

        let mut none_mic = None;
        release_ptt(&None, &mut none_mic, &ptt_up, &hold_opt).await;
        assert_eq!(hold_rx.recv().await, Some(false));
        assert!(ptt_out.try_recv().is_err());

        let tok = CancellationToken::new();
        let up_clone = ptt_up.clone();
        let stuck = tokio::spawn(async move {
            std::future::pending::<()>().await;
            let _ = up_clone.try_send_pcm(Bytes::from_static(b"after_eos"));
        });
        let mut some_mic = Some((tok, stuck));
        release_ptt(&None, &mut some_mic, &ptt_up, &hold_opt).await;
        assert_eq!(ptt_out.recv().await, Some(UploadMsg::Eos));
        assert_eq!(hold_rx.recv().await, Some(false));
    }
}
