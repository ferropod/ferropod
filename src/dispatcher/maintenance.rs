use std::time::Duration;

use tokio::sync::watch;
use tracing::{debug, warn};

use crate::config::detect_system_memory_bytes;
use crate::core::service::PlatformService;

fn read_process_rss_bytes() -> Option<u64> {
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        for line in status.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                if let Some(kb) = rest
                    .split_whitespace()
                    .next()
                    .and_then(|s| s.parse::<u64>().ok())
                {
                    return Some(kb.saturating_mul(1024));
                }
            }
        }
    }
    let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
    let resident_pages: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
    Some(resident_pages.saturating_mul(4096))
}

fn is_under_memory_pressure() -> bool {
    let Some(rss_bytes) = read_process_rss_bytes() else {
        return false;
    };
    let budget_bytes = detect_system_memory_bytes();
    if budget_bytes == 0 {
        return false;
    }
    rss_bytes.saturating_mul(100) > budget_bytes.saturating_mul(85)
}

/// Periodically runs maintenance (KV TTL, queue reaper/retention, blob GC, log rotation),
/// polls queue consumers, and triggers due cron jobs.
pub async fn run_maintenance_loop(svc: PlatformService, mut shutdown_rx: watch::Receiver<bool>) {
    let mut maint_interval = tokio::time::interval(Duration::from_secs(
        svc.config().maintenance_interval_secs.max(5),
    ));
    maint_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let mut dispatch_interval = tokio::time::interval(Duration::from_secs(1));
    dispatch_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = maint_interval.tick() => {
                svc.run_maintenance_once().await;
            }
            _ = dispatch_interval.tick() => {
                if is_under_memory_pressure() {
                    warn!("skipping queue dispatch tick due to high RSS memory pressure (>85% budget)");
                } else if let Err(e) = svc.run_queue_dispatch_once().await {
                    warn!(error = %e, "queue dispatcher tick failed");
                }
                if let Err(e) = svc.run_due_cron_jobs_once().await {
                    warn!(error = %e, "cron scheduler tick failed");
                }
            }
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    debug!("maintenance loop stopping for shutdown");
                    break;
                }
            }
        }
    }
}
