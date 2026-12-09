//! Ergonomic Rust worker runner built directly on [`crate::engine::Engine`].
//!
//! Runs natively on the caller's Tokio runtime with typed JSON tasks
//! ([`crate::TaskDef`]), raw byte handlers, panic isolation, cooperative
//! cancellation via [`TaskContext`], custom retry backoff, graceful shutdown,
//! and an in-process [`Worker::drain`] helper for tests.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::base::TaskMessage;
use crate::engine::{
    default_retry_delay, Config, DefaultPolicy, Engine, Event, ExecId, FailurePolicy, Outcome,
};
use crate::rdb::{self, Rdb};
#[cfg(feature = "json")]
use crate::task::TaskDef;
use crate::task::{TaskContext, TaskError};

type BoxFut<T> = Pin<Box<dyn Future<Output = T> + Send>>;
type RawHandler =
    Arc<dyn Fn(TaskContext) -> BoxFut<Result<Option<Vec<u8>>, TaskError>> + Send + Sync>;

/// Custom retry-delay callback `(retried_so_far, error_message, msg) -> Duration`.
pub type RetryDelayFn = Arc<dyn Fn(i32, &str, &TaskMessage) -> Duration + Send + Sync>;

struct CustomPolicy(RetryDelayFn);

impl FailurePolicy for CustomPolicy {
    fn decide(&self, msg: &TaskMessage, err: &str) -> (Duration, bool) {
        ((self.0)(msg.retried, err, msg), true)
    }
}

/// Builder for a Rust [`Worker`].
pub struct WorkerBuilder {
    rdb: Arc<Rdb>,
    cfg: Config,
    handlers: HashMap<String, RawHandler>,
    retry_delay: Option<RetryDelayFn>,
}

impl WorkerBuilder {
    pub fn new(rdb: Arc<Rdb>) -> Self {
        Self {
            rdb,
            cfg: Config::default(),
            handlers: HashMap::new(),
            retry_delay: None,
        }
    }

    pub fn concurrency(mut self, n: usize) -> Self {
        self.cfg.concurrency = n.max(1);
        self
    }

    /// Sets the exact queue map (replaces the default `"default" => 1`).
    pub fn queues(mut self, queues: impl IntoIterator<Item = (impl Into<String>, u32)>) -> Self {
        self.cfg.queues = queues.into_iter().map(|(k, v)| (k.into(), v)).collect();
        self
    }

    /// Adds or updates a single queue weight. If only the implicit `"default"`
    /// queue was present and `name != "default"`, `"default"` is replaced so
    /// `.queue("notifications", 1)` listens only to `"notifications"`.
    pub fn queue(mut self, name: impl Into<String>, weight: u32) -> Self {
        let name = name.into();
        let weight = weight.max(1);
        if self.cfg.queues.len() == 1 && self.cfg.queues[0].0 == "default" && name != "default" {
            self.cfg.queues.clear();
        }
        if let Some((_, w)) = self.cfg.queues.iter_mut().find(|(q, _)| q == &name) {
            *w = weight;
        } else {
            self.cfg.queues.push((name, weight));
        }
        self
    }

    pub fn strict_priority(mut self, strict: bool) -> Self {
        self.cfg.strict_priority = strict;
        self
    }

    pub fn lease_duration(mut self, d: Duration) -> Self {
        self.cfg.lease_duration = d;
        self
    }

    pub fn shutdown_timeout(mut self, d: Duration) -> Self {
        self.cfg.shutdown_timeout = d;
        self
    }

    pub fn task_check_interval(mut self, d: Duration) -> Self {
        self.cfg.task_check_interval = d;
        self
    }

    pub fn delayed_task_check_interval(mut self, d: Duration) -> Self {
        self.cfg.delayed_task_check_interval = d;
        self
    }

    pub fn recoverer_interval(mut self, d: Duration) -> Self {
        self.cfg.recoverer_interval = d;
        self
    }

    pub fn janitor_interval(mut self, d: Duration) -> Self {
        self.cfg.janitor_interval = d;
        self
    }

    pub fn heartbeat_interval(mut self, d: Duration) -> Self {
        self.cfg.heartbeat_interval = d;
        self
    }

    pub fn config(mut self, cfg: Config) -> Self {
        self.cfg = cfg;
        self
    }

    /// Overrides the default exponential backoff for both handler retries and
    /// engine-initiated recovery retries.
    pub fn retry_delay<F>(mut self, f: F) -> Self
    where
        F: Fn(i32, &str, &TaskMessage) -> Duration + Send + Sync + 'static,
    {
        self.retry_delay = Some(Arc::new(f));
        self
    }

    /// Registers a raw byte handler for `task_type`.
    pub fn handler<F, Fut>(mut self, task_type: impl Into<String>, f: F) -> Self
    where
        F: Fn(TaskContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Option<Vec<u8>>, TaskError>> + Send + 'static,
    {
        let f = Arc::new(f);
        self.handlers.insert(
            task_type.into(),
            Arc::new(move |ctx| {
                let f = Arc::clone(&f);
                Box::pin(async move { f(ctx).await })
            }),
        );
        self
    }

    /// Registers a typed JSON handler for `def`.
    ///
    /// Corrupt JSON payloads are archived immediately (`TaskError::SkipRetry`)
    /// rather than retried. When `msg.retention > 0`, the return value `R` is
    /// serialized to JSON and stored as the task result.
    #[cfg(feature = "json")]
    pub fn task<P, R, F, Fut>(mut self, def: TaskDef<P, R>, f: F) -> Self
    where
        P: serde::de::DeserializeOwned + Send + 'static,
        R: serde::Serialize + Send + 'static,
        F: Fn(P, TaskContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<R, TaskError>> + Send + 'static,
    {
        let f = Arc::new(f);
        self.handlers.insert(
            def.name().to_owned(),
            Arc::new(move |ctx| {
                let f = Arc::clone(&f);
                Box::pin(async move {
                    let payload: P = match serde_json::from_slice(ctx.payload()) {
                        Ok(v) => v,
                        Err(e) => {
                            return Err(TaskError::SkipRetry(format!(
                                "invalid JSON payload for {}: {e}",
                                def.name()
                            )));
                        }
                    };
                    let keep_result = ctx.message().retention > 0;
                    let value = f(payload, ctx).await?;
                    if keep_result {
                        let bytes = serde_json::to_vec(&value)
                            .map_err(|e| TaskError::Retry(format!("result encode failed: {e}")))?;
                        Ok(Some(bytes))
                    } else {
                        Ok(None)
                    }
                })
            }),
        );
        self
    }

    pub fn build(self) -> Worker {
        let policy: Arc<dyn FailurePolicy> = match &self.retry_delay {
            Some(f) => Arc::new(CustomPolicy(Arc::clone(f))),
            None => Arc::new(DefaultPolicy),
        };
        let engine = Arc::new(Engine::new(Arc::clone(&self.rdb), self.cfg, policy));
        Worker {
            rdb: self.rdb,
            engine,
            handlers: Arc::new(self.handlers),
            retry_delay: self.retry_delay,
        }
    }
}

/// Runs registered Rust task handlers against a Spater broker (`Rdb`).
pub struct Worker {
    rdb: Arc<Rdb>,
    engine: Arc<Engine>,
    handlers: Arc<HashMap<String, RawHandler>>,
    retry_delay: Option<RetryDelayFn>,
}

impl Worker {
    pub fn builder(rdb: Arc<Rdb>) -> WorkerBuilder {
        WorkerBuilder::new(rdb)
    }

    pub async fn connect(url: &str) -> rdb::Result<WorkerBuilder> {
        let rdb = Arc::new(Rdb::connect(url).await?);
        Ok(WorkerBuilder::new(rdb))
    }

    pub fn rdb(&self) -> &Arc<Rdb> {
        &self.rdb
    }

    pub fn engine(&self) -> &Arc<Engine> {
        &self.engine
    }

    /// Runs the worker until `shutdown` resolves, then stops claiming new tasks
    /// and drains in-flight handlers up to `shutdown_timeout`.
    pub async fn run_until<S>(&self, shutdown: S) -> rdb::Result<()>
    where
        S: Future<Output = ()> + Send,
    {
        self.engine.start().await?;
        let active: Arc<Mutex<HashMap<ExecId, CancellationToken>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let mut tasks = JoinSet::new();

        tokio::pin!(shutdown);
        let mut shutdown_triggered = false;

        loop {
            let events = if shutdown_triggered {
                self.engine.next_events(64).await
            } else {
                tokio::select! {
                    biased;
                    _ = &mut shutdown => {
                        shutdown_triggered = true;
                        self.engine.stop();
                        let engine = Arc::clone(&self.engine);
                        tokio::spawn(async move { engine.shutdown().await });
                        continue;
                    }
                    ev = self.engine.next_events(64) => ev,
                }
            };

            let Some(events) = events else {
                break;
            };
            let mut closed = false;
            for ev in events {
                match ev {
                    Event::Job {
                        exec,
                        msg,
                        deadline,
                    } => {
                        let cancel = CancellationToken::new();
                        active.lock().unwrap().insert(exec, cancel.clone());
                        let engine = Arc::clone(&self.engine);
                        let handlers = Arc::clone(&self.handlers);
                        let retry_delay = self.retry_delay.clone();
                        let active_ref = Arc::clone(&active);
                        tasks.spawn(async move {
                            let outcome =
                                run_one(&handlers, retry_delay.as_ref(), msg, deadline, cancel)
                                    .await;
                            active_ref.lock().unwrap().remove(&exec);
                            engine.shared.ack(exec, outcome);
                        });
                    }
                    Event::Cancel { exec, .. } => {
                        if let Some(tok) = active.lock().unwrap().get(&exec) {
                            tok.cancel();
                        }
                    }
                    Event::Aggregate {
                        queue,
                        group,
                        set_id,
                        ..
                    } => {
                        let _ = self
                            .rdb
                            .delete_aggregation_set(&queue, &group, &set_id)
                            .await;
                    }
                    Event::Health(_) => {}
                    Event::Closed => {
                        closed = true;
                    }
                }
            }
            while tasks.try_join_next().is_some() {}
            if closed {
                break;
            }
        }

        if !shutdown_triggered {
            self.engine.shutdown().await;
        }
        while tasks.join_next().await.is_some() {}
        Ok(())
    }

    /// Runs the worker until every configured queue has no `pending` or `active`
    /// tasks (or `timeout` elapses), then shuts down cleanly. Useful in tests
    /// alongside `memory://` and `rdb::memory::advance`.
    pub async fn drain(&self, timeout: Duration) -> rdb::Result<()> {
        let rdb = Arc::clone(&self.rdb);
        let engine = Arc::clone(&self.engine);
        let queues: Vec<String> = self
            .engine
            .shared
            .cfg
            .queues
            .iter()
            .map(|(q, _)| q.clone())
            .collect();
        let stop = async move {
            let deadline = tokio::time::Instant::now() + timeout;
            loop {
                let mut idle = engine.shared.active_count() == 0;
                if idle {
                    for q in &queues {
                        match rdb.current_stats(q).await {
                            Ok(s) if s.pending == 0 && s.active == 0 => {}
                            Err(rdb::Error::QueueNotFound(_)) => {}
                            _ => {
                                idle = false;
                                break;
                            }
                        }
                    }
                }
                if idle || tokio::time::Instant::now() >= deadline {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        Box::pin(self.run_until(stop)).await
    }
}

async fn run_one(
    handlers: &HashMap<String, RawHandler>,
    retry_delay: Option<&RetryDelayFn>,
    msg: Arc<TaskMessage>,
    deadline: chrono::DateTime<Utc>,
    cancel: CancellationToken,
) -> Outcome {
    let Some(handler) = handlers.get(&msg.r#type).cloned() else {
        let err = format!("no handler registered for task type {:?}", msg.r#type);
        return failure_outcome(&msg, &err, retry_delay);
    };

    let ctx = TaskContext::new(Arc::clone(&msg), deadline, cancel);
    let handle = tokio::spawn(async move { handler(ctx).await });
    let result = match handle.await {
        Ok(res) => res,
        Err(join_err) if join_err.is_panic() => {
            Err(TaskError::Retry(format!("handler panicked: {join_err}")))
        }
        Err(join_err) => Err(TaskError::Retry(format!("handler aborted: {join_err}"))),
    };

    match result {
        Ok(result) => Outcome::Success { result },
        Err(TaskError::Revoke) => Outcome::Revoke,
        Err(TaskError::SkipRetry(err)) => Outcome::Archive { err },
        Err(TaskError::RateLimited { message, after }) => Outcome::Retry {
            err: message,
            retry_at: Utc::now() + after,
            is_failure: false,
        },
        Err(TaskError::RetryAfter { message, after }) => {
            if msg.retried >= msg.retry {
                Outcome::Archive { err: message }
            } else {
                Outcome::Retry {
                    err: message,
                    retry_at: Utc::now() + after,
                    is_failure: true,
                }
            }
        }
        Err(TaskError::Retry(err)) => failure_outcome(&msg, &err, retry_delay),
    }
}

fn failure_outcome(msg: &TaskMessage, err: &str, retry_delay: Option<&RetryDelayFn>) -> Outcome {
    if msg.retried >= msg.retry {
        Outcome::Archive {
            err: err.to_string(),
        }
    } else {
        let delay = match retry_delay {
            Some(f) => f(msg.retried, err, msg),
            None => default_retry_delay(msg.retried),
        };
        Outcome::Retry {
            err: err.to_string(),
            retry_at: Utc::now() + delay,
            is_failure: true,
        }
    }
}

#[cfg(all(test, feature = "memory", feature = "json"))]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use serde::{Deserialize, Serialize};

    use super::*;
    use crate::base::TaskState;
    use crate::client::EnqueueOptions;
    use crate::rdb::memory;

    #[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
    struct Email {
        to: String,
    }

    #[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
    struct Receipt {
        sent_to: String,
    }

    const SEND_EMAIL: TaskDef<Email, Receipt> = TaskDef::new("email:send")
        .queue("emails")
        .max_retry(3)
        .retention_secs(60);

    #[tokio::test]
    async fn typed_task_roundtrip_retry_revoke_and_panic_isolation() {
        let url = format!("memory://worker-test-{}", uuid::Uuid::new_v4());
        let rdb = Arc::new(Rdb::connect(&url).await.unwrap());
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_c = Arc::clone(&attempts);

        let worker = Worker::builder(Arc::clone(&rdb))
            .queue("emails", 1)
            .concurrency(4)
            .task_check_interval(Duration::from_millis(10))
            .delayed_task_check_interval(Duration::from_millis(10))
            .task(SEND_EMAIL, move |email, ctx| {
                let attempts = Arc::clone(&attempts_c);
                async move {
                    if email.to == "drop@example.com" {
                        return Err(TaskError::revoke());
                    }
                    if email.to == "panic@example.com" {
                        panic!("boom");
                    }
                    if email.to == "flaky@example.com"
                        && attempts.fetch_add(1, Ordering::SeqCst) == 0
                    {
                        return Err(TaskError::retry_after("try again", Duration::from_secs(10)));
                    }
                    assert_eq!(ctx.queue(), "emails");
                    Ok(Receipt { sent_to: email.to })
                }
            })
            .build();

        let ok_info = SEND_EMAIL
            .enqueue(
                &rdb,
                &Email {
                    to: "ok@example.com".into(),
                },
            )
            .await
            .unwrap();
        let drop_info = SEND_EMAIL
            .enqueue(
                &rdb,
                &Email {
                    to: "drop@example.com".into(),
                },
            )
            .await
            .unwrap();
        let flaky_info = SEND_EMAIL
            .enqueue(
                &rdb,
                &Email {
                    to: "flaky@example.com".into(),
                },
            )
            .await
            .unwrap();
        let panic_info = SEND_EMAIL
            .enqueue_with(
                &rdb,
                &Email {
                    to: "panic@example.com".into(),
                },
                EnqueueOptions {
                    max_retry: Some(0),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        worker.drain(Duration::from_secs(5)).await.unwrap();

        let receipt = SEND_EMAIL
            .wait_result(&rdb, &ok_info, Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(
            receipt,
            Receipt {
                sent_to: "ok@example.com".into()
            }
        );

        // Revoked task was deleted completely.
        assert!(matches!(
            rdb.get_task_info("emails", &drop_info.msg.id).await,
            Err(rdb::Error::NotFound)
        ));

        // Panicking task with max_retry=0 was archived (not leaked).
        let panicked = rdb
            .get_task_info("emails", &panic_info.msg.id)
            .await
            .unwrap();
        assert_eq!(panicked.state, TaskState::Archived);
        assert!(panicked.msg.error_msg.contains("panicked"));

        // Flaky task is in retry; advance virtual clock and drain a second worker.
        let flaky = rdb
            .get_task_info("emails", &flaky_info.msg.id)
            .await
            .unwrap();
        assert_eq!(flaky.state, TaskState::Retry);
        assert_eq!(flaky.msg.retried, 1);

        memory::advance(&url, Duration::from_secs(15));
        let worker2 = Worker::builder(Arc::clone(&rdb))
            .queue("emails", 1)
            .task_check_interval(Duration::from_millis(10))
            .task(SEND_EMAIL, move |email, _ctx| async move {
                Ok(Receipt { sent_to: email.to })
            })
            .build();
        worker2.drain(Duration::from_secs(5)).await.unwrap();
        let flaky_res = SEND_EMAIL
            .wait_result(&rdb, &flaky_info, Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(
            flaky_res,
            Receipt {
                sent_to: "flaky@example.com".into()
            }
        );

        memory::reset(Some(&url));
    }
}
