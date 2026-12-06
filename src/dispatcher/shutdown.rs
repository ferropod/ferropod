use tokio::signal;
use tracing::info;

/// Reason the server stop future resolved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShutdownReason {
    /// Terminate gracefully without re-executing (SIGINT or SIGTERM).
    Shutdown,
    /// Gracefully drain connections and re-exec with listener FD handoff (SIGUSR2).
    Reload,
}

/// Wait for SIGINT, SIGTERM, or (on Unix) SIGUSR2.
pub async fn shutdown_or_reload_signal() -> ShutdownReason {
    let ctrl_c = async {
        let _ = signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        match signal::unix::signal(signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    #[cfg(unix)]
    let reload = async {
        match signal::unix::signal(signal::unix::SignalKind::user_defined2()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };

    #[cfg(not(unix))]
    let reload = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {
            info!("received SIGINT, initiating graceful shutdown");
            ShutdownReason::Shutdown
        }
        _ = terminate => {
            info!("received SIGTERM, initiating graceful shutdown");
            ShutdownReason::Shutdown
        }
        _ = reload => {
            info!("received SIGUSR2, initiating graceful reload with FD handoff");
            ShutdownReason::Reload
        }
    }
}

/// Wait for SIGINT (Ctrl+C) or SIGTERM.
pub async fn shutdown_signal() {
    let _ = shutdown_or_reload_signal().await;
}
