//! Typed task definitions, execution context, and retry-control errors for
//! Rust handlers.

use std::collections::HashMap;
#[cfg(feature = "json")]
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio_util::sync::{CancellationToken, WaitForCancellationFuture};

use crate::base::TaskMessage;
#[cfg(feature = "json")]
use crate::base::TaskState;
#[cfg(feature = "json")]
use crate::client::{self, EnqueueOptions, TaskInfo};
#[cfg(feature = "json")]
use crate::postgres::{enqueue_statement_owned, ParamStyle, PgEnqueueStatement};
#[cfg(feature = "json")]
use crate::rdb::{self, Rdb};

/// Context passed to a running Rust task handler.
///
/// Cloning is cheap (`Arc`-backed). Listen to [`TaskContext::cancelled`] (or
/// check [`TaskContext::is_cancelled`]) to cooperate with timeouts, deadlines,
/// `Inspector::cancel_processing`, and graceful shutdown.
#[derive(Debug, Clone)]
pub struct TaskContext {
    msg: Arc<TaskMessage>,
    deadline: DateTime<Utc>,
    cancel: CancellationToken,
}

impl TaskContext {
    pub(crate) fn new(
        msg: Arc<TaskMessage>,
        deadline: DateTime<Utc>,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            msg,
            deadline,
            cancel,
        }
    }

    pub fn id(&self) -> &str {
        &self.msg.id
    }

    pub fn task_type(&self) -> &str {
        &self.msg.r#type
    }

    pub fn queue(&self) -> &str {
        &self.msg.queue
    }

    pub fn payload(&self) -> &[u8] {
        &self.msg.payload
    }

    pub fn headers(&self) -> &HashMap<String, String> {
        &self.msg.headers
    }

    pub fn retry_count(&self) -> i32 {
        self.msg.retried
    }

    pub fn max_retry(&self) -> i32 {
        self.msg.retry
    }

    pub fn deadline(&self) -> DateTime<Utc> {
        self.deadline
    }

    pub fn message(&self) -> &TaskMessage {
        &self.msg
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancel.is_cancelled()
    }

    pub fn cancelled(&self) -> WaitForCancellationFuture<'_> {
        self.cancel.cancelled()
    }

    pub fn cancellation_token(&self) -> &CancellationToken {
        &self.cancel
    }
}

/// Error returned by a task handler to control retry, archive, or revoke
/// transitions.
#[derive(Debug, thiserror::Error)]
pub enum TaskError {
    /// Retry with the worker's retry delay policy (counts as a failure).
    #[error("{0}")]
    Retry(String),
    /// Retry after an explicit delay (counts as a failure).
    #[error("{message}")]
    RetryAfter { message: String, after: Duration },
    /// Retry after `after` without incrementing `retried` or failure stats.
    #[error("{message}")]
    RateLimited { message: String, after: Duration },
    /// Archive immediately without consuming remaining retries.
    #[error("{0}")]
    SkipRetry(String),
    /// Drop the task immediately without retrying or archiving.
    #[error("task revoked")]
    Revoke,
}

impl TaskError {
    pub fn retry(msg: impl Into<String>) -> Self {
        Self::Retry(msg.into())
    }

    pub fn retry_after(msg: impl Into<String>, after: Duration) -> Self {
        Self::RetryAfter {
            message: msg.into(),
            after,
        }
    }

    pub fn rate_limited(msg: impl Into<String>, after: Duration) -> Self {
        Self::RateLimited {
            message: msg.into(),
            after,
        }
    }

    pub fn skip_retry(msg: impl Into<String>) -> Self {
        Self::SkipRetry(msg.into())
    }

    pub fn revoke() -> Self {
        Self::Revoke
    }

    pub fn from_err(err: impl std::fmt::Display) -> Self {
        Self::Retry(err.to_string())
    }
}

/// Error returned by [`TaskDef::enqueue`], [`TaskDef::enqueue_with`], or
/// [`TaskDef::enqueue_statement`].
#[cfg(feature = "json")]
#[derive(Debug, thiserror::Error)]
pub enum EnqueueError {
    #[error("payload serialization failed: {0}")]
    Serialize(#[from] serde_json::Error),
    #[error(transparent)]
    Client(#[from] client::Error),
}

/// Error returned by [`TaskDef::wait_result`].
#[cfg(feature = "json")]
#[derive(Debug, thiserror::Error)]
pub enum WaitError {
    #[error("timed out waiting for task {0}")]
    Timeout(String),
    #[error("task archived after exhausting retries: {last_err}")]
    Failed {
        info: Box<TaskInfo>,
        last_err: String,
    },
    #[error("result deserialization failed: {0}")]
    Deserialize(#[from] serde_json::Error),
    #[error(transparent)]
    Rdb(#[from] rdb::Error),
}

/// Statically typed JSON task definition (`const`-constructible).
///
/// ```
/// use serde::{Deserialize, Serialize};
/// use spater::TaskDef;
///
/// #[derive(Serialize, Deserialize)]
/// struct Email { to: String }
///
/// pub const SEND_EMAIL: TaskDef<Email> = TaskDef::new("email:send")
///     .queue("critical")
///     .max_retry(5)
///     .timeout_secs(30);
/// ```
#[cfg(feature = "json")]
#[derive(Debug)]
pub struct TaskDef<P, R = ()> {
    name: &'static str,
    default_queue: Option<&'static str>,
    default_max_retry: Option<i32>,
    default_timeout_secs: Option<u64>,
    default_retention_secs: Option<u64>,
    _types: PhantomData<fn(P) -> R>,
}

#[cfg(feature = "json")]
impl<P, R> Clone for TaskDef<P, R> {
    fn clone(&self) -> Self {
        *self
    }
}

#[cfg(feature = "json")]
impl<P, R> Copy for TaskDef<P, R> {}

#[cfg(feature = "json")]
impl<P, R> TaskDef<P, R> {
    pub const fn new(name: &'static str) -> Self {
        Self {
            name,
            default_queue: None,
            default_max_retry: None,
            default_timeout_secs: None,
            default_retention_secs: None,
            _types: PhantomData,
        }
    }

    pub const fn queue(mut self, queue: &'static str) -> Self {
        self.default_queue = Some(queue);
        self
    }

    pub const fn max_retry(mut self, max_retry: i32) -> Self {
        self.default_max_retry = Some(max_retry);
        self
    }

    pub const fn timeout_secs(mut self, secs: u64) -> Self {
        self.default_timeout_secs = Some(secs);
        self
    }

    pub const fn retention_secs(mut self, secs: u64) -> Self {
        self.default_retention_secs = Some(secs);
        self
    }

    pub const fn name(&self) -> &'static str {
        self.name
    }

    fn apply_defaults(&self, mut opts: EnqueueOptions) -> EnqueueOptions {
        if opts.queue.is_none() {
            opts.queue = self.default_queue.map(str::to_owned);
        }
        if opts.max_retry.is_none() {
            opts.max_retry = self.default_max_retry;
        }
        if opts.timeout.is_none() && opts.deadline.is_none() {
            opts.timeout = self.default_timeout_secs.map(Duration::from_secs);
        }
        if opts.retention.is_none() {
            opts.retention = self.default_retention_secs.map(Duration::from_secs);
        }
        opts.headers
            .entry("content-type".to_string())
            .or_insert_with(|| "application/json".to_string());
        opts
    }

    pub fn encode_payload(&self, payload: &P) -> Result<Vec<u8>, serde_json::Error>
    where
        P: serde::Serialize,
    {
        serde_json::to_vec(payload)
    }

    pub fn decode_payload(&self, raw: &[u8]) -> Result<P, serde_json::Error>
    where
        P: serde::de::DeserializeOwned,
    {
        serde_json::from_slice(raw)
    }

    pub async fn enqueue(&self, rdb: &Rdb, payload: &P) -> Result<TaskInfo, EnqueueError>
    where
        P: serde::Serialize,
    {
        self.enqueue_with(rdb, payload, EnqueueOptions::default())
            .await
    }

    pub async fn enqueue_with(
        &self,
        rdb: &Rdb,
        payload: &P,
        opts: EnqueueOptions,
    ) -> Result<TaskInfo, EnqueueError>
    where
        P: serde::Serialize,
    {
        let encoded = self.encode_payload(payload)?;
        let opts = self.apply_defaults(opts);
        Ok(client::enqueue_owned(rdb, self.name.to_owned(), Some(encoded), opts).await?)
    }

    /// Builds a Postgres `INSERT INTO pyasynq_tasks ...` statement using `$1..$8`
    /// placeholders (`ParamStyle::Numeric`), ready to bind onto an application
    /// `sqlx` or `tokio-postgres` transaction.
    pub fn enqueue_statement(
        &self,
        payload: &P,
        opts: EnqueueOptions,
    ) -> Result<PgEnqueueStatement, EnqueueError>
    where
        P: serde::Serialize,
    {
        let encoded = self.encode_payload(payload)?;
        let opts = self.apply_defaults(opts);
        Ok(enqueue_statement_owned(
            self.name.to_owned(),
            Some(encoded),
            opts,
            ParamStyle::Numeric,
        )?)
    }

    /// Polls the broker until the task reaches `Completed` (returning the
    /// decoded JSON result) or `Archived` (returning [`WaitError::Failed`]).
    /// Requires `retention` to be set on the task.
    pub async fn wait_result(
        &self,
        rdb: &Rdb,
        info: &TaskInfo,
        timeout: Duration,
    ) -> Result<R, WaitError>
    where
        R: serde::de::DeserializeOwned,
    {
        let deadline = tokio::time::Instant::now() + timeout;
        let poll = Duration::from_millis(50);
        loop {
            let current = rdb.get_task_info(&info.msg.queue, &info.msg.id).await?;
            match current.state {
                TaskState::Completed => {
                    let raw = current.result.as_deref().unwrap_or(b"null");
                    return Ok(serde_json::from_slice(raw)?);
                }
                TaskState::Archived => {
                    let last_err = if current.msg.error_msg.is_empty() {
                        "task failed".to_string()
                    } else {
                        current.msg.error_msg.clone()
                    };
                    return Err(WaitError::Failed {
                        info: Box::new(current),
                        last_err,
                    });
                }
                _ => {
                    if tokio::time::Instant::now() >= deadline {
                        return Err(WaitError::Timeout(info.msg.id.clone()));
                    }
                    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                    tokio::time::sleep(poll.min(remaining)).await;
                }
            }
        }
    }
}
