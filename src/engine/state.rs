use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use chrono::{DateTime, Utc};
use tokio::runtime::Handle;
use tokio::sync::{mpsc, Notify, OwnedSemaphorePermit, Semaphore};

use super::config::Config;
use super::queues::QueueOrder;
use super::types::{failure_outcome, CancelReason, Event, ExecId, FailurePolicy, Outcome, Status};
use super::FINAL_WRITES_TIMEOUT;
use crate::base::TaskMessage;
use crate::client::DEFAULT_TIMEOUT;
use crate::rdb::{self, Rdb};

/// Lease expiry in unix milliseconds, extended by the heartbeater.
pub struct Lease(AtomicI64);

impl Lease {
    pub(super) fn new(expires_at: DateTime<Utc>) -> Self {
        Self(AtomicI64::new(expires_at.timestamp_millis()))
    }

    pub fn expires_at_ms(&self) -> i64 {
        self.0.load(Ordering::Acquire)
    }

    pub fn expires_at(&self) -> DateTime<Utc> {
        let ms = self.expires_at_ms();
        DateTime::from_timestamp_millis(ms).unwrap_or_else(Utc::now)
    }

    pub fn is_valid(&self) -> bool {
        Utc::now().timestamp_millis() < self.0.load(Ordering::Acquire)
    }

    /// Like Go's `Lease.Reset`: an expired lease stays expired.
    pub fn extend(&self, to: DateTime<Utc>) -> bool {
        let now = Utc::now().timestamp_millis();
        let target = to.timestamp_millis();
        self.0
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                if now < cur {
                    Some(cur.max(target))
                } else {
                    None
                }
            })
            .is_ok()
    }
}

pub struct InFlight {
    pub msg: Arc<TaskMessage>,
    pub started: DateTime<Utc>,
    pub deadline: DateTime<Utc>,
    pub lease: Arc<Lease>,
    _permit: OwnedSemaphorePermit,
    cancel_sent: bool,
}

/// Snapshot used by the heartbeater.
pub struct WorkerSnapshot {
    pub msg: Arc<TaskMessage>,
    pub started: DateTime<Utc>,
    pub deadline: DateTime<Utc>,
    pub lease: Arc<Lease>,
}

pub struct SyncRequest {
    pub(super) msg: Arc<TaskMessage>,
    pub(super) outcome: Outcome,
    pub(super) deadline: DateTime<Utc>,
}

pub struct Shared {
    pub rdb: Arc<Rdb>,
    pub cfg: Config,
    pub queues: QueueOrder,
    pub policy: Arc<dyn FailurePolicy>,
    pub started: DateTime<Utc>,
    inflight: Mutex<HashMap<ExecId, InFlight>>,
    next_exec: AtomicU64,
    events: mpsc::UnboundedSender<Event>,
    pub(super) sema: Arc<Semaphore>,
    status: AtomicU8,
    sync_tx: mpsc::UnboundedSender<SyncRequest>,
    watchdog_next_ms: AtomicI64,
    watchdog_wake: Notify,
    handle: OnceLock<Handle>,
}

impl Shared {
    pub(super) fn new(
        rdb: Arc<Rdb>,
        cfg: Config,
        policy: Arc<dyn FailurePolicy>,
        events: mpsc::UnboundedSender<Event>,
        sync_tx: mpsc::UnboundedSender<SyncRequest>,
    ) -> Self {
        let queues = QueueOrder::new(&cfg.queues, cfg.strict_priority);
        let concurrency = cfg.concurrency;
        Self {
            rdb,
            cfg,
            queues,
            policy,
            started: Utc::now(),
            inflight: Mutex::new(HashMap::with_capacity(concurrency)),
            next_exec: AtomicU64::new(1),
            events,
            sema: Arc::new(Semaphore::new(concurrency)),
            status: AtomicU8::new(Status::New as u8),
            sync_tx,
            watchdog_next_ms: AtomicI64::new(i64::MAX),
            watchdog_wake: Notify::new(),
            handle: OnceLock::new(),
        }
    }

    pub(super) fn set_handle(&self, handle: Handle) {
        let _ = self.handle.set(handle);
    }

    fn spawn<F>(&self, fut: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        if let Some(handle) = self.handle.get() {
            handle.spawn(fut);
        } else {
            tokio::spawn(fut);
        }
    }

    pub fn status(&self) -> Status {
        Status::from_u8(self.status.load(Ordering::Acquire))
    }

    pub(super) fn set_status(&self, s: Status) {
        self.status.store(s as u8, Ordering::Release);
    }

    pub(super) fn swap_status(&self, s: Status) -> Status {
        Status::from_u8(self.status.swap(s as u8, Ordering::AcqRel))
    }

    pub(super) fn transition_status(&self, from: Status, to: Status) -> bool {
        self.status
            .compare_exchange(from as u8, to as u8, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    pub fn emit(&self, ev: Event) {
        let _ = self.events.send(ev);
    }

    pub fn active_count(&self) -> usize {
        self.inflight.lock().unwrap().len()
    }

    pub fn snapshot(&self) -> Vec<WorkerSnapshot> {
        self.inflight
            .lock()
            .unwrap()
            .values()
            .map(|w| WorkerSnapshot {
                msg: Arc::clone(&w.msg),
                started: w.started,
                deadline: w.deadline,
                lease: Arc::clone(&w.lease),
            })
            .collect()
    }

    fn notify_watchdog(&self, wake_ms: i64) {
        let prev = self.watchdog_next_ms.fetch_min(wake_ms, Ordering::SeqCst);
        if wake_ms < prev {
            self.watchdog_wake.notify_one();
        }
    }

    pub(super) fn reset_watchdog_wake(&self) {
        self.watchdog_next_ms.store(i64::MAX, Ordering::SeqCst);
    }

    pub(super) fn publish_watchdog_next(&self, next_ms: i64) -> i64 {
        self.watchdog_next_ms
            .fetch_min(next_ms, Ordering::SeqCst)
            .min(next_ms)
    }

    pub(super) fn watchdog_notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.watchdog_wake.notified()
    }

    /// Scans all in-flight tasks under the lock, returning executions whose
    /// leases expired, executions whose deadlines passed (and have not yet
    /// been cancelled), and the earliest next wake timestamp in unix ms.
    pub(super) fn scan_watchdog(&self) -> (Vec<ExecId>, Vec<ExecId>, i64) {
        let now_ms = Utc::now().timestamp_millis();
        let mut expired_leases = Vec::new();
        let mut expired_deadlines = Vec::new();
        let mut next_ms = i64::MAX;
        let inflight = self.inflight.lock().unwrap();
        for (&exec, w) in inflight.iter() {
            let lease_ms = w.lease.expires_at_ms();
            if now_ms >= lease_ms {
                expired_leases.push(exec);
                continue;
            }
            let deadline_ms = w.deadline.timestamp_millis();
            if !w.cancel_sent && now_ms >= deadline_ms {
                expired_deadlines.push(exec);
                next_ms = next_ms.min(lease_ms);
            } else {
                let wake_ms = if w.cancel_sent {
                    lease_ms
                } else {
                    deadline_ms.min(lease_ms)
                };
                next_ms = next_ms.min(wake_ms);
            }
        }
        (expired_leases, expired_deadlines, next_ms)
    }

    /// Registers a dequeued task and hands it to Python.
    pub(super) fn start_task(
        self: &Arc<Self>,
        msg: TaskMessage,
        lease_expires_at: DateTime<Utc>,
        permit: OwnedSemaphorePermit,
    ) {
        let now = Utc::now();
        let deadline = compute_deadline(&msg, now);
        let lease = Arc::new(Lease::new(lease_expires_at));
        let wake_ms = deadline
            .timestamp_millis()
            .min(lease_expires_at.timestamp_millis());
        let exec = self.next_exec.fetch_add(1, Ordering::Relaxed);
        let msg = Arc::new(msg);
        let event_msg = Arc::clone(&msg);
        {
            let mut inflight = self.inflight.lock().unwrap();
            inflight.insert(
                exec,
                InFlight {
                    msg,
                    started: now,
                    deadline,
                    lease,
                    _permit: permit,
                    cancel_sent: false,
                },
            );
        }
        self.notify_watchdog(wake_ms);
        self.emit(Event::Job {
            exec,
            msg: event_msg,
            deadline,
        });
    }

    /// Removes a task from the in-flight map. Whoever takes it first
    /// (Python ack, cancel fallback, lease loss, shutdown) decides its fate.
    fn take(&self, exec: ExecId) -> Option<InFlight> {
        self.inflight.lock().unwrap().remove(&exec)
    }

    /// Records the outcome of a task. Returns false if the task is no
    /// longer ours (already finalized, lease lost, requeued on shutdown).
    pub fn ack(self: &Arc<Self>, exec: ExecId, outcome: Outcome) -> bool {
        let Some(w) = self.take(exec) else {
            return false;
        };
        let this = self.clone();
        self.spawn(async move { this.finish(w, outcome).await });
        true
    }

    async fn finish(&self, w: InFlight, outcome: Outcome) {
        if !w.lease.is_valid() {
            wlog!(
                warn,
                "lease expired for task id={}; leaving it to the recoverer",
                w.msg.id
            );
            return;
        }
        if let Err(e) = apply(&self.rdb, &w.msg, &outcome, None).await {
            wlog!(
                warn,
                "could not finalize task id={}: {e}; will retry syncing",
                w.msg.id
            );
            let _ = self.sync_tx.send(SyncRequest {
                msg: w.msg,
                outcome,
                deadline: w.lease.expires_at(),
            });
        }
        // The permit in `w` is released here, after the first write attempt.
    }

    /// Asks Python to stop the handler and ack a failure. If it does not
    /// within `cancel_grace`, the engine records the failure itself.
    pub fn request_cancel(self: &Arc<Self>, exec: ExecId, reason: CancelReason) {
        let id = match self.inflight.lock().unwrap().get_mut(&exec) {
            Some(w) if !w.cancel_sent => {
                w.cancel_sent = true;
                w.msg.id.clone()
            }
            _ => return,
        };
        self.emit(Event::Cancel {
            exec,
            id: id.clone(),
            reason,
        });
        let this = self.clone();
        self.spawn(async move {
            tokio::time::sleep(this.cfg.cancel_grace).await;
            let Some(w) = this.take(exec) else { return };
            wlog!(
                warn,
                "task id={id} was not acked {:?} after cancel; recording failure",
                this.cfg.cancel_grace
            );
            let outcome = this
                .decide_failure(Arc::clone(&w.msg), reason.error_message())
                .await;
            this.finish(w, outcome).await;
        });
    }

    /// Cancels every running execution of task `id` (asynq's
    /// CancelProcessing names tasks by ID only).
    pub fn cancel_task(self: &Arc<Self>, id: &str) {
        let execs: Vec<ExecId> = self
            .inflight
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, w)| w.msg.id == id)
            .map(|(&e, _)| e)
            .collect();
        for exec in execs {
            self.request_cancel(exec, CancelReason::Canceled);
        }
    }

    pub(super) fn lease_lost(&self, exec: ExecId) {
        if let Some(w) = self.take(exec) {
            wlog!(warn, "lease expired for task id={}", w.msg.id);
            self.emit(Event::Cancel {
                exec,
                id: w.msg.id.clone(),
                reason: CancelReason::LeaseExpired,
            });
        }
    }

    /// Runs the (possibly Python-backed, GIL-taking) policy off the async
    /// worker threads.
    pub async fn decide_failure(&self, msg: Arc<TaskMessage>, err: &str) -> Outcome {
        let policy = self.policy.clone();
        let err = err.to_string();
        tokio::task::spawn_blocking(move || failure_outcome(policy.as_ref(), &msg, &err))
            .await
            .unwrap_or_else(|_| Outcome::Archive {
                err: "failure policy panicked".into(),
            })
    }

    /// Shutdown timeout hit: push every unfinished task back to its queue.
    pub(super) async fn abort_all(&self) {
        let tasks: Vec<(ExecId, InFlight)> = {
            let mut inflight = self.inflight.lock().unwrap();
            inflight.drain().collect()
        };
        if tasks.is_empty() {
            return;
        }
        let deadline = tokio::time::Instant::now() + FINAL_WRITES_TIMEOUT;
        futures_util::future::join_all(tasks.into_iter().map(|(exec, w)| async move {
            let id = w.msg.id.clone();
            wlog!(warn, "quitting worker; task id={id}");
            if w.lease.is_valid() {
                match tokio::time::timeout_at(deadline, self.rdb.requeue(&w.msg)).await {
                    Ok(Ok(())) => wlog!(info, "pushed task id={id} back to queue"),
                    Ok(Err(e)) => wlog!(error, "could not push task id={id} back to queue: {e}"),
                    Err(_) => wlog!(error, "timed out pushing task id={id} back to queue"),
                }
            }
            self.emit(Event::Cancel {
                exec,
                id,
                reason: CancelReason::Shutdown,
            });
            // `w` (and its `_permit`) drops here after requeue completes.
        }))
        .await;
    }
}

/// `lease_cutoff` is set by the recoverer; see [`Rdb::retry`].
pub async fn apply(
    rdb: &Rdb,
    msg: &TaskMessage,
    outcome: &Outcome,
    lease_cutoff: Option<DateTime<Utc>>,
) -> rdb::Result<()> {
    match outcome {
        Outcome::Success { result } => {
            if msg.retention > 0 {
                if let Some(data) = result {
                    rdb.write_result(&msg.queue, &msg.id, data).await?;
                }
                rdb.mark_as_complete(msg).await
            } else {
                rdb.done(msg).await
            }
        }
        Outcome::Revoke => rdb.done(msg).await,
        Outcome::Retry {
            err,
            retry_at,
            is_failure,
        } => {
            rdb.retry(msg, *retry_at, err, *is_failure, lease_cutoff)
                .await
        }
        Outcome::Archive { err } => rdb.archive(msg, err, lease_cutoff).await,
    }
}

pub(super) fn compute_deadline(msg: &TaskMessage, now: DateTime<Utc>) -> DateTime<Utc> {
    let from_timeout = (msg.timeout > 0)
        .then(|| {
            chrono::TimeDelta::try_seconds(msg.timeout).and_then(|d| now.checked_add_signed(d))
        })
        .flatten();
    let from_deadline = if msg.deadline > 0 {
        match DateTime::from_timestamp(msg.deadline, 0) {
            Some(d) => Some(d),
            None => {
                wlog!(
                    error,
                    "invalid deadline timestamp {} for task id={}",
                    msg.deadline,
                    msg.id
                );
                None
            }
        }
    } else {
        None
    };
    match (from_timeout, from_deadline) {
        (Some(t), Some(d)) => t.min(d),
        (Some(t), None) => t,
        (None, Some(d)) => d,
        (None, None) => {
            wlog!(
                error,
                "both timeout and deadline are unset for task id={}",
                msg.id
            );
            now + DEFAULT_TIMEOUT
        }
    }
}
