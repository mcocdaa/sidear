//! `sidear-io`: thin native Audio I/O CLI binary backed by `sidear_io::runtime::CaptureRuntime`.

use sidear_io::config::Config;
use sidear_io::protocol::ServerEndpoint;
use sidear_io::runtime::{CaptureOptions, CaptureRuntime};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("sidear_io=info")),
        )
        .init();

    let cfg = Config::parse_env();
    if let Err(err) = ServerEndpoint::new(&cfg.server, &cfg.session) {
        eprintln!("error: {err}");
        std::process::exit(2);
    }

    let handle = CaptureRuntime::start(CaptureOptions::from(cfg))
        .await
        .unwrap_or_else(|err| {
            eprintln!("error: {err}");
            std::process::exit(1);
        });

    wait_for_shutdown_signal().await;
    info!("shutting down sidear-io");
    handle.stop().await;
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
