//! Pulls tasks from the broker whenever a concurrency slot is free, and runs
//! the single shared watchdog loop for in-flight deadlines and leases.

use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use rand::RngExt;
use tokio_util::sync::CancellationToken;

use super::{CancelReason, Shared};

pub async fn run(shared: Arc<Shared>, stop: CancellationToken) {
    let mut last_err_log: Option<Instant> = None;
    let pending = shared.rdb.pending_notifier().await;
    let woken = || async {
        match &pending {
            Some(n) => n.notified().await,
            None => std::future::pending().await,
        }
    };
    let max_batch = shared.rdb.max_dequeue_batch().max(1);
    let mut permits = Vec::with_capacity(max_batch);
    let mut qnames: Vec<&str> = Vec::with_capacity(shared.cfg.queues.len());
    loop {
        permits.clear();
        let permit = tokio::select! {
            biased;
            _ = stop.cancelled() => return,
            p = shared.sema.clone().acquire_owned() => p.expect("semaphore closed"),
        };
        permits.push(permit);
        while permits.len() < max_batch {
            match shared.sema.clone().try_acquire_owned() {
                Ok(p) => permits.push(p),
                Err(_) => break,
            }
        }
        shared.queues.fill_order(&mut qnames);
        let dequeued = tokio::select! {
            biased;
            _ = stop.cancelled() => return,
            r = shared.rdb.dequeue_batch(&qnames, shared.cfg.lease_duration, permits.len()) => r,
        };
        match dequeued {
            Ok(tasks) if !tasks.is_empty() => {
                for ((msg, lease_expires_at), permit) in tasks.into_iter().zip(permits.drain(..)) {
                    shared.start_task(msg, lease_expires_at, permit);
                }
            }
            Ok(_) => {
                permits.clear();
                // Polling, like asynq: blocking pops across many queues would
                // put more load on Redis than an occasional empty check.
                // Postgres also wakes us via NOTIFY; the poll stays as a
                // fallback for notifications lost while reconnecting.
                let interval = shared.cfg.task_check_interval;
                let sleep = interval / 2 + jitter(interval);
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => return,
                    _ = tokio::time::sleep(sleep) => {}
                    _ = woken() => {}
                }
            }
            Err(e) => {
                permits.clear();
                if last_err_log.is_none_or(|t| t.elapsed() > Duration::from_secs(3)) {
                    wlog!(error, "dequeue error: {e}");
                    last_err_log = Some(Instant::now());
                }
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => return,
                    _ = tokio::time::sleep(shared.cfg.task_check_interval) => {}
                }
            }
        }
    }
}

fn jitter(d: Duration) -> Duration {
    let ms = d.as_millis().max(1) as u64;
    Duration::from_millis(rand::rng().random_range(0..ms))
}

/// Shared watchdog loop for all in-flight tasks: fires when any task's
/// deadline passes or its lease runs out (i.e. heartbeats could not extend it).
pub async fn watchdog(shared: Arc<Shared>, stop: CancellationToken) {
    loop {
        if stop.is_cancelled() {
            return;
        }
        shared.reset_watchdog_wake();
        let (expired_leases, expired_deadlines, next_ms) = shared.scan_watchdog();
        for exec in expired_leases {
            shared.lease_lost(exec);
        }
        for exec in expired_deadlines {
            shared.request_cancel(exec, CancelReason::DeadlineExceeded);
        }
        let sleep_until_ms = shared.publish_watchdog_next(next_ms);
        if sleep_until_ms == i64::MAX {
            tokio::select! {
                biased;
                _ = stop.cancelled() => return,
                _ = shared.watchdog_notified() => {}
            }
        } else {
            let now_ms = Utc::now().timestamp_millis();
            let wait_ms = sleep_until_ms.saturating_sub(now_ms);
            if wait_ms <= 0 {
                tokio::task::yield_now().await;
                continue;
            }
            tokio::select! {
                biased;
                _ = stop.cancelled() => return,
                _ = shared.watchdog_notified() => {}
                _ = tokio::time::sleep(Duration::from_millis(wait_ms as u64)) => {}
            }
        }
    }
}
