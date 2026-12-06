use std::time::Duration;

use tokio::sync::watch;
use tracing::{debug, warn};

use crate::config::detect_system_memory_bytes;
use crate::core::service::PlatformService;

async fn read_process_rss_bytes() -> Option<u64> {
    if let Ok(status) = tokio::fs::read_to_string("/proc/self/status").await {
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
    let statm = tokio::fs::read_to_string("/proc/self/statm").await.ok()?;
    let resident_pages: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
    Some(resident_pages.saturating_mul(4096))
}

async fn is_under_memory_pressure() -> bool {
    let Some(rss_bytes) = read_process_rss_bytes().await else {
        return false;
    };
    let budget_bytes = detect_system_memory_bytes();
    if budget_bytes == 0 {
        return false;
    }
    rss_bytes.saturating_mul(100) > budget_bytes.saturating_mul(85)
}

/// Periodically runs maintenance (KV TTL, queue reaper/retention, blob GC, log rotation),
/// polls queue consumers, and triggers due cron jobs across decoupled concurrent loops.
pub async fn run_maintenance_loop(svc: PlatformService, shutdown_rx: watch::Receiver<bool>) {
    let svc_maint = svc.clone();
    let mut rx_maint = shutdown_rx.clone();
    let maint_fut = async move {
        let mut maint_interval = tokio::time::interval(Duration::from_secs(
            svc_maint.config().maintenance_interval_secs.max(5),
        ));
        maint_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = maint_interval.tick() => {
                    svc_maint.run_maintenance_once().await;
                }
                changed = rx_maint.changed() => {
                    if changed.is_err() || *rx_maint.borrow() {
                        break;
                    }
                }
            }
        }
    };

    let svc_queue = svc.clone();
    let mut rx_queue = shutdown_rx.clone();
    let queue_fut = async move {
        let mut fallback = tokio::time::interval(Duration::from_secs(1));
        fallback.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = svc_queue.queue.notified() => {}
                _ = fallback.tick() => {}
                changed = rx_queue.changed() => {
                    if changed.is_err() || *rx_queue.borrow() {
                        break;
                    }
                }
            }
            if *rx_queue.borrow() {
                break;
            }
            if is_under_memory_pressure().await {
                warn!("skipping queue dispatch tick due to high RSS memory pressure (>85% budget)");
            } else if let Err(e) = svc_queue.spawn_queue_dispatch_tick().await {
                warn!(error = %e, "queue dispatcher tick failed");
            }
        }
    };

    let svc_pitr = svc.clone();
    let mut rx_pitr = shutdown_rx.clone();
    let pitr_fut = async move {
        if !svc_pitr.config().pitr.enabled {
            return;
        }
        let mut pitr_interval = tokio::time::interval(Duration::from_secs(
            svc_pitr.config().pitr.interval_secs.max(1),
        ));
        pitr_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = pitr_interval.tick() => {
                    svc_pitr.run_pitr_tick().await;
                }
                changed = rx_pitr.changed() => {
                    if changed.is_err() || *rx_pitr.borrow() {
                        break;
                    }
                }
            }
        }
    };

    let svc_actor = svc.clone();
    let mut rx_actor = shutdown_rx.clone();
    let actor_fut = async move {
        let mut alarm_interval = tokio::time::interval(Duration::from_millis(200));
        alarm_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = svc_actor.actor_alarm_notified() => {}
                _ = alarm_interval.tick() => {}
                changed = rx_actor.changed() => {
                    if changed.is_err() || *rx_actor.borrow() {
                        break;
                    }
                }
            }
            if *rx_actor.borrow() {
                break;
            }
            if is_under_memory_pressure().await {
                warn!("skipping actor alarm tick due to high RSS memory pressure (>85% budget)");
            } else if let Err(e) = svc_actor.dispatch_due_actor_alarms_tick().await {
                warn!(error = %e, "actor alarm dispatcher tick failed");
            }
        }
    };

    let svc_outbox = svc.clone();
    let mut rx_outbox = shutdown_rx.clone();
    let outbox_fut = async move {
        let mut fallback = tokio::time::interval(Duration::from_secs(5));
        fallback.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = svc_outbox.outbox_notify.notified() => {}
                _ = fallback.tick() => {}
                changed = rx_outbox.changed() => {
                    if changed.is_err() || *rx_outbox.borrow() {
                        break;
                    }
                }
            }
            if *rx_outbox.borrow() {
                break;
            }
            if is_under_memory_pressure().await {
                warn!("skipping outbox relay tick due to high RSS memory pressure (>85% budget)");
            } else if let Err(e) = svc_outbox.relay_all_outboxes_once().await {
                warn!(error = %e, "outbox relay tick failed");
            }
        }
    };

    let mut rx_cron = shutdown_rx;
    let cron_fut = async move {
        let mut cron_interval = tokio::time::interval(Duration::from_secs(1));
        cron_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = cron_interval.tick() => {
                    if is_under_memory_pressure().await {
                        warn!("skipping cron tick due to high RSS memory pressure (>85% budget)");
                    } else if let Err(e) = svc.spawn_due_cron_jobs_tick().await {
                        warn!(error = %e, "cron scheduler tick failed");
                    }
                }
                changed = rx_cron.changed() => {
                    if changed.is_err() || *rx_cron.borrow() {
                        break;
                    }
                }
            }
        }
    };

    tokio::join!(maint_fut, queue_fut, outbox_fut, cron_fut, pitr_fut, actor_fut);
    debug!("maintenance loop stopping for shutdown");
}
