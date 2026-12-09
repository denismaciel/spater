//! The worker engine: everything a Go `asynq.Server` does except calling
//! the handler. Rust owns Redis and every background loop; Python only
//! receives events (`Job`, `Cancel`, ...) and answers with acks.
//!
//! Lock rule: `Shared::inflight` is never held across an `.await` or while
//! logging/calling into Python (both may need the GIL, and Python threads
//! holding the GIL call `ack`, which takes this lock).

macro_rules! wlog {
    ($lvl:ident, $($arg:tt)+) => { ::log::$lvl!(target: "spater.worker", $($arg)+) };
}

pub mod background;
pub mod config;
pub mod processor;
pub mod queues;
pub mod state;
pub mod types;

pub use config::{Config, GroupConfig};
pub use state::{apply, InFlight, Lease, Shared, SyncRequest, WorkerSnapshot};
pub use types::{
    default_retry_delay, failure_outcome, CancelReason, DefaultPolicy, Event, ExecId,
    FailurePolicy, Outcome, Status, ERR_CANCELED, ERR_DEADLINE_EXCEEDED, ERR_LEASE_EXPIRED,
};

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::rdb::{self, Rdb};

/// How long shutdown waits for its last broker writes (requeues, final
/// syncs, clearing the server state) when the broker is unresponsive.
const FINAL_WRITES_TIMEOUT: Duration = Duration::from_secs(5);

/// Awaits a loop that was told to stop, aborting it if its last broker
/// writes hang past `deadline`.
async fn join_within(h: JoinHandle<()>, deadline: tokio::time::Instant) {
    let abort = h.abort_handle();
    if tokio::time::timeout_at(deadline, h).await.is_err() {
        wlog!(
            warn,
            "background loop did not stop within {FINAL_WRITES_TIMEOUT:?}; aborting it"
        );
        abort.abort();
    }
}

struct Loops {
    processor: JoinHandle<()>,
    forwarder: JoinHandle<()>,
    background: Vec<JoinHandle<()>>,
    heartbeater: JoinHandle<()>,
}

pub struct Engine {
    pub shared: Arc<Shared>,
    events_rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<Event>>,
    closed: AtomicBool,
    sync_rx: Mutex<Option<mpsc::UnboundedReceiver<SyncRequest>>>,
    processing: CancellationToken,
    background: CancellationToken,
    heartbeat: CancellationToken,
    loops: tokio::sync::Mutex<Option<Loops>>,
}

impl Engine {
    pub fn new(rdb: Arc<Rdb>, cfg: Config, policy: Arc<dyn FailurePolicy>) -> Self {
        let (events, events_rx) = mpsc::unbounded_channel();
        let (sync_tx, sync_rx) = mpsc::unbounded_channel();
        let shared = Arc::new(Shared::new(rdb, cfg, policy, events, sync_tx));
        Self {
            shared,
            events_rx: tokio::sync::Mutex::new(events_rx),
            closed: AtomicBool::new(false),
            sync_rx: Mutex::new(Some(sync_rx)),
            processing: CancellationToken::new(),
            background: CancellationToken::new(),
            heartbeat: CancellationToken::new(),
            loops: tokio::sync::Mutex::new(None),
        }
    }

    pub async fn start(&self) -> rdb::Result<()> {
        let mut loops = self.loops.lock().await;
        if loops.is_some() || self.shared.status() != Status::New {
            return Err(rdb::Error::FailedPrecondition(
                "engine already started".into(),
            ));
        }
        self.shared.rdb.ping().await?;
        let handle = tokio::runtime::Handle::current();
        self.shared.set_handle(handle.clone());
        self.shared.set_status(Status::Active);
        let s = &self.shared;
        let bg = &self.background;
        let sync_rx = self.sync_rx.lock().unwrap().take().expect("sync receiver");
        let mut background = vec![
            handle.spawn(processor::watchdog(s.clone(), bg.clone())),
            handle.spawn(background::recoverer(s.clone(), bg.clone())),
            handle.spawn(background::syncer(s.clone(), sync_rx, bg.clone())),
            handle.spawn(background::subscriber(s.clone(), bg.clone())),
            handle.spawn(background::janitor(s.clone(), bg.clone())),
        ];
        if s.cfg.group.enabled {
            background.push(handle.spawn(background::aggregator(s.clone(), bg.clone())));
        }
        background.push(handle.spawn(background::healthcheck(s.clone(), bg.clone())));
        *loops = Some(Loops {
            heartbeater: handle.spawn(background::heartbeater(s.clone(), self.heartbeat.clone())),
            forwarder: handle.spawn(background::forwarder(s.clone(), self.processing.clone())),
            processor: handle.spawn(processor::run(s.clone(), self.processing.clone())),
            background,
        });
        wlog!(
            info,
            "worker started: server_id={} queues={:?} concurrency={}",
            s.cfg.server_id,
            s.queues.weights(),
            s.cfg.concurrency
        );
        Ok(())
    }

    /// Stops pulling new tasks; in-flight tasks keep running.
    pub fn stop(&self) {
        if self
            .shared
            .transition_status(Status::Active, Status::Stopped)
        {
            wlog!(info, "stopping processor: no new tasks will be processed");
            self.processing.cancel();
        }
    }

    /// Graceful shutdown in asynq's order. Tasks still running after
    /// `shutdown_timeout` are requeued.
    pub async fn shutdown(&self) {
        let Some(loops) = self.loops.lock().await.take() else {
            if self.shared.swap_status(Status::Closed) != Status::Closed {
                self.shared.emit(Event::Closed);
            }
            return;
        };
        wlog!(info, "starting graceful shutdown");
        self.processing.cancel();
        let _ = self
            .shared
            .transition_status(Status::Active, Status::Stopped);
        let _ = loops.forwarder.await;
        let _ = loops.processor.await;

        let s = &self.shared;
        let all = s.cfg.concurrency as u32;
        wlog!(info, "waiting for all workers to finish...");
        let drained = tokio::time::timeout(s.cfg.shutdown_timeout, s.sema.acquire_many(all)).await;
        if drained.is_err() {
            s.abort_all().await;
            let _ = tokio::time::timeout(Duration::from_secs(5), s.sema.acquire_many(all)).await;
        }
        wlog!(info, "all workers have finished");

        self.background.cancel();
        let bg_deadline = tokio::time::Instant::now() + FINAL_WRITES_TIMEOUT;
        futures_util::future::join_all(
            loops
                .background
                .into_iter()
                .map(|h| join_within(h, bg_deadline)),
        )
        .await;
        self.heartbeat.cancel();
        join_within(
            loops.heartbeater,
            tokio::time::Instant::now() + FINAL_WRITES_TIMEOUT,
        )
        .await;
        s.set_status(Status::Closed);
        s.emit(Event::Closed);
        wlog!(info, "exiting");
    }

    /// Waits for at least one event and returns up to `max`. Returns None
    /// once the engine has closed.
    pub async fn next_events(&self, max: usize) -> Option<Vec<Event>> {
        if self.closed.load(Ordering::Acquire) {
            return None;
        }
        let mut rx = self.events_rx.lock().await;
        if self.closed.load(Ordering::Acquire) {
            return None;
        }
        let limit = max.max(1);
        let mut out = Vec::with_capacity(limit.min(16));
        let n = rx.recv_many(&mut out, limit).await;
        if n == 0 {
            return None;
        }
        if out.iter().any(|e| matches!(e, Event::Closed)) {
            self.closed.store(true, Ordering::Release);
        }
        Some(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::base::TaskMessage;
    use crate::client::DEFAULT_TIMEOUT;
    use chrono::Utc;
    use state::compute_deadline;

    #[test]
    fn lease_extend_and_expiry() {
        let now = Utc::now();
        let t1 = now + chrono::Duration::seconds(10);
        let t2 = now + chrono::Duration::seconds(30);
        let lease = Lease::new(t1);
        assert!(lease.is_valid());
        assert!(lease.extend(t2));
        assert_eq!(lease.expires_at_ms(), t2.timestamp_millis());
        // Extending to an earlier time succeeds without shrinking the lease.
        assert!(lease.extend(t1));
        assert_eq!(lease.expires_at_ms(), t2.timestamp_millis());

        // An expired lease stays expired.
        let expired = Lease::new(now - chrono::Duration::seconds(1));
        assert!(!expired.is_valid());
        assert!(!expired.extend(t2));
        assert!(!expired.is_valid());
    }

    #[test]
    fn compute_deadline_safe_on_overflow_timestamps() {
        let now = Utc::now();
        let msg = TaskMessage {
            id: "t-overflow".into(),
            timeout: 0,
            deadline: i64::MAX,
            ..Default::default()
        };
        assert_eq!(compute_deadline(&msg, now), now + DEFAULT_TIMEOUT);

        let msg2 = TaskMessage {
            id: "t-huge-timeout".into(),
            timeout: i64::MAX,
            deadline: 0,
            ..Default::default()
        };
        assert_eq!(compute_deadline(&msg2, now), now + DEFAULT_TIMEOUT);

        let msg3 = TaskMessage {
            id: "t-both".into(),
            timeout: 60,
            deadline: (now + chrono::Duration::seconds(10)).timestamp(),
            ..Default::default()
        };
        assert!(compute_deadline(&msg3, now) <= now + chrono::Duration::seconds(10));
    }

    #[tokio::test]
    async fn shared_watchdog_wakes_for_earlier_deadline_and_lease_expiry() {
        let rdb = Arc::new(
            Rdb::connect("memory://engine-watchdog-unit-test")
                .await
                .unwrap(),
        );
        let cfg = Config {
            concurrency: 4,
            cancel_grace: Duration::from_secs(30),
            ..Default::default()
        };
        let engine = Engine::new(rdb, cfg, Arc::new(DefaultPolicy));
        let stop = CancellationToken::new();
        let wd = tokio::spawn(processor::watchdog(engine.shared.clone(), stop.clone()));

        let now = Utc::now();
        // Task 1: long deadline & lease -> watchdog sleeps far in the future.
        let p1 = engine.shared.sema.clone().acquire_owned().await.unwrap();
        engine.shared.start_task(
            TaskMessage {
                id: "long".into(),
                timeout: 60,
                ..Default::default()
            },
            now + chrono::Duration::seconds(60),
            p1,
        );
        tokio::time::sleep(Duration::from_millis(20)).await;

        // Task 2: short deadline (<= 1s) -> must wake sleeping watchdog promptly.
        let p2 = engine.shared.sema.clone().acquire_owned().await.unwrap();
        engine.shared.start_task(
            TaskMessage {
                id: "short-deadline".into(),
                deadline: now.timestamp() + 1,
                ..Default::default()
            },
            now + chrono::Duration::seconds(60),
            p2,
        );

        // Task 3: short lease -> must fire LeaseExpired and drop from inflight.
        let p3 = engine.shared.sema.clone().acquire_owned().await.unwrap();
        engine.shared.start_task(
            TaskMessage {
                id: "short-lease".into(),
                timeout: 60,
                ..Default::default()
            },
            now + chrono::Duration::milliseconds(100),
            p3,
        );

        let mut saw_deadline = false;
        let mut saw_lease = false;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while !(saw_deadline && saw_lease) {
            let evs = tokio::time::timeout_at(deadline, engine.next_events(16))
                .await
                .expect("watchdog did not fire in time")
                .expect("events stream closed");
            for ev in evs {
                if let Event::Cancel { id, reason, .. } = ev {
                    if id == "short-deadline" && reason == CancelReason::DeadlineExceeded {
                        saw_deadline = true;
                    }
                    if id == "short-lease" && reason == CancelReason::LeaseExpired {
                        saw_lease = true;
                    }
                }
            }
        }
        // Task 3 was removed on lease loss; tasks 1 and 2 remain inflight.
        assert_eq!(engine.shared.active_count(), 2);

        stop.cancel();
        tokio::time::timeout(Duration::from_secs(1), wd)
            .await
            .expect("watchdog did not stop")
            .unwrap();
    }

    #[tokio::test]
    async fn next_events_batches_and_returns_none_after_closed() {
        let rdb = Arc::new(
            Rdb::connect("memory://engine-events-unit-test")
                .await
                .unwrap(),
        );
        let engine = Engine::new(rdb, Config::default(), Arc::new(DefaultPolicy));
        engine.shared.emit(Event::Health(None));
        engine.shared.emit(Event::Health(Some("err".into())));
        engine.shared.emit(Event::Closed);

        let batch = engine.next_events(16).await.unwrap();
        assert_eq!(batch.len(), 3);
        assert!(matches!(batch[2], Event::Closed));
        assert!(engine.next_events(16).await.is_none());
    }

    #[test]
    fn status_transitions_and_stop_are_lock_free_and_idempotent() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let rdb = rt.block_on(async {
            Arc::new(
                Rdb::connect("memory://engine-status-unit-test")
                    .await
                    .unwrap(),
            )
        });
        let engine = Engine::new(rdb, Config::default(), Arc::new(DefaultPolicy));
        assert_eq!(engine.shared.status(), Status::New);
        // stop() is a no-op while New.
        engine.stop();
        assert_eq!(engine.shared.status(), Status::New);
        assert!(engine.shared.transition_status(Status::New, Status::Active));
        assert!(!engine.shared.transition_status(Status::New, Status::Active));
        engine.stop();
        assert_eq!(engine.shared.status(), Status::Stopped);
        engine.stop();
        assert_eq!(engine.shared.status(), Status::Stopped);
    }
}
