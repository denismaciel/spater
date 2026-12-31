//! Port of asynq's `client.go`: turns a task plus options into a
//! `TaskMessage` and picks the right Redis transition for it.

use std::collections::HashMap;
use std::time::Duration;

use chrono::{DateTime, Utc};

use crate::base::{self, TaskMessage, TaskState};
use crate::rdb::{self, Rdb};

pub const DEFAULT_MAX_RETRY: i32 = 25;
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30 * 60);

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    InvalidArgument(String),
    #[error(transparent)]
    Rdb(#[from] rdb::Error),
}

/// Declarative payload merge policy for coalescing queued keyed tasks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoalescePolicy {
    /// Replace the trailing queued task's payload and options with the incoming task.
    KeepLatest,
    /// Preserve the trailing queued task's payload unchanged while incrementing `coalesced_count`.
    KeepFirst,
}

pub(crate) fn merge_coalesced_message(
    tail: &TaskMessage,
    incoming: &TaskMessage,
    policy: CoalescePolicy,
) -> TaskMessage {
    let mut merged = tail.clone();
    match policy {
        CoalescePolicy::KeepFirst => merged,
        CoalescePolicy::KeepLatest => {
            merged.payload = incoming.payload.clone();
            merged.headers = incoming.headers.clone();
            merged.retry = incoming.retry;
            merged.timeout = incoming.timeout;
            merged.deadline = incoming.deadline;
            merged.retention = incoming.retention;
            merged
        }
    }
}

#[derive(Debug, Default, Clone)]
pub struct EnqueueOptions {
    pub queue: Option<String>,
    pub max_retry: Option<i32>,
    pub task_id: Option<String>,
    pub timeout: Option<Duration>,
    pub deadline: Option<DateTime<Utc>>,
    pub unique_ttl: Option<Duration>,
    pub process_at: Option<DateTime<Utc>>,
    pub retention: Option<Duration>,
    pub group: Option<String>,
    pub headers: HashMap<String, String>,
    pub concurrency_key: Option<String>,
    pub coalesce: Option<CoalescePolicy>,
}

#[derive(Debug, Clone)]
pub struct TaskInfo {
    pub msg: TaskMessage,
    pub state: TaskState,
    pub next_process_at: Option<DateTime<Utc>>,
    pub result: Option<Vec<u8>>,
    pub concurrency_key: Option<String>,
    pub coalesced_count: i32,
}

fn invalid(msg: &str) -> Error {
    Error::InvalidArgument(msg.to_string())
}

fn ceil_secs(d: Duration) -> i64 {
    let secs = d.as_secs().saturating_add(u64::from(d.subsec_nanos() > 0));
    i64::try_from(secs).unwrap_or(i64::MAX)
}

/// asynq stores durations as whole seconds, where 0 means unset. Zero stays
/// zero, other values round up, and values under a second are rejected
/// rather than silently truncated to "unset".
fn whole_secs(d: Option<Duration>, name: &str) -> Result<i64, Error> {
    match d {
        None => Ok(0),
        Some(d) if d.is_zero() => Ok(0),
        Some(d) if d < Duration::from_secs(1) => Err(Error::InvalidArgument(format!(
            "{name} cannot be less than 1s (asynq stores whole seconds)"
        ))),
        Some(d) => Ok(ceil_secs(d)),
    }
}

struct ValidatedTiming {
    timeout: i64,
    retention: i64,
    deadline: i64,
}

fn validate_and_timing(task_type: &str, opts: &EnqueueOptions) -> Result<ValidatedTiming, Error> {
    if task_type.trim().is_empty() {
        return Err(invalid("task typename cannot be empty"));
    }
    if let Some(q) = &opts.queue {
        base::validate_queue_name(q).map_err(invalid)?;
    }
    if matches!(&opts.task_id, Some(id) if id.trim().is_empty()) {
        return Err(invalid("task ID cannot be empty"));
    }
    if matches!(&opts.group, Some(g) if g.trim().is_empty()) {
        return Err(invalid("group key cannot be empty"));
    }
    if matches!(opts.unique_ttl, Some(ttl) if ttl < Duration::from_secs(1)) {
        return Err(invalid("unique TTL cannot be less than 1s"));
    }
    if matches!(&opts.concurrency_key, Some(k) if k.trim().is_empty()) {
        return Err(invalid("concurrency_key must be a non-empty string"));
    }
    if opts.coalesce.is_some() && opts.concurrency_key.is_none() {
        return Err(invalid("coalesce requires concurrency_key"));
    }
    if opts.concurrency_key.is_some() {
        if opts.group.is_some() {
            return Err(invalid("concurrency_key cannot be combined with group"));
        }
        if opts.unique_ttl.is_some() {
            return Err(invalid("concurrency_key cannot be combined with unique"));
        }
        if opts.process_at.is_some() {
            return Err(invalid(
                "concurrency_key cannot be combined with process_at or process_in",
            ));
        }
    }

    let mut timeout = opts.timeout.filter(|d| !d.is_zero());
    let deadline = opts.deadline;
    if timeout.is_none() && deadline.is_none() {
        timeout = Some(DEFAULT_TIMEOUT);
    }
    Ok(ValidatedTiming {
        timeout: whole_secs(timeout, "timeout")?,
        retention: whole_secs(opts.retention, "retention")?,
        deadline: deadline.map_or(0, |d| d.timestamp()),
    })
}

/// Validates task type and options without allocating a `TaskMessage` or UUID.
pub fn validate_options(task_type: &str, opts: &EnqueueOptions) -> Result<(), Error> {
    validate_and_timing(task_type, opts).map(|_| ())
}

/// Builds the message the way Go's `EnqueueContext` does, including its
/// defaults: 25 retries, and a 30 minute timeout if neither timeout nor
/// deadline is set.
pub fn build_message(
    task_type: &str,
    payload: Option<&[u8]>,
    opts: &EnqueueOptions,
) -> Result<TaskMessage, Error> {
    let timing = validate_and_timing(task_type, opts)?;
    let queue = opts
        .queue
        .clone()
        .unwrap_or_else(|| base::DEFAULT_QUEUE_NAME.to_string());
    let id = match &opts.task_id {
        Some(id) => id.clone(),
        None => uuid::Uuid::new_v4().to_string(),
    };
    let unique_key = match opts.unique_ttl {
        Some(_) => base::unique_key(&queue, task_type, payload),
        None => String::new(),
    };

    Ok(TaskMessage {
        r#type: task_type.to_string(),
        payload: payload.map(<[u8]>::to_vec).unwrap_or_default(),
        headers: opts.headers.clone(),
        id,
        queue,
        retry: opts.max_retry.unwrap_or(DEFAULT_MAX_RETRY).max(0),
        timeout: timing.timeout,
        deadline: timing.deadline,
        unique_key,
        group_key: opts.group.clone().unwrap_or_default(),
        retention: timing.retention,
        ..Default::default()
    })
}

/// Owned counterpart of [`build_message`] that moves `task_type`, `payload`,
/// `headers`, and string options directly into `TaskMessage` without cloning.
pub fn build_message_owned(
    task_type: String,
    payload: Option<Vec<u8>>,
    opts: EnqueueOptions,
) -> Result<TaskMessage, Error> {
    let timing = validate_and_timing(&task_type, &opts)?;
    let queue = opts
        .queue
        .unwrap_or_else(|| base::DEFAULT_QUEUE_NAME.to_string());
    let id = opts
        .task_id
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let unique_key = match opts.unique_ttl {
        Some(_) => base::unique_key(&queue, &task_type, payload.as_deref()),
        None => String::new(),
    };

    Ok(TaskMessage {
        r#type: task_type,
        payload: payload.unwrap_or_default(),
        headers: opts.headers,
        id,
        queue,
        retry: opts.max_retry.unwrap_or(DEFAULT_MAX_RETRY).max(0),
        timeout: timing.timeout,
        deadline: timing.deadline,
        unique_key,
        group_key: opts.group.unwrap_or_default(),
        retention: timing.retention,
        ..Default::default()
    })
}

async fn dispatch_enqueue(
    rdb: &Rdb,
    msg: TaskMessage,
    unique_ttl: Option<Duration>,
    process_at: Option<DateTime<Utc>>,
    has_group: bool,
    concurrency_key: Option<String>,
    coalesce: Option<CoalescePolicy>,
) -> Result<TaskInfo, Error> {
    if let Some(key) = concurrency_key {
        return Ok(rdb.enqueue_keyed(&msg, &key, coalesce).await?);
    }
    if coalesce.is_some() {
        return Err(invalid("coalesce requires concurrency_key"));
    }
    let now = Utc::now();
    let unique_ttl = unique_ttl.map(ceil_secs);

    match process_at.filter(|t| *t > now) {
        Some(process_at) => {
            match unique_ttl {
                // The lock must outlive the wait until process_at.
                Some(ttl) => {
                    let ttl = (process_at - now).num_seconds() + ttl;
                    rdb.schedule_unique(&msg, process_at.timestamp(), ttl)
                        .await?
                }
                None => rdb.schedule(&msg, process_at.timestamp()).await?,
            }
            Ok(TaskInfo {
                msg,
                state: TaskState::Scheduled,
                next_process_at: Some(process_at),
                result: None,
                concurrency_key: None,
                coalesced_count: 0,
            })
        }
        None if has_group => {
            rdb.add_to_group(&msg, &msg.group_key, unique_ttl).await?;
            Ok(TaskInfo {
                msg,
                state: TaskState::Aggregating,
                next_process_at: None,
                result: None,
                concurrency_key: None,
                coalesced_count: 0,
            })
        }
        None => {
            let now_nanos = now.timestamp_nanos_opt().unwrap_or_default();
            match unique_ttl {
                Some(ttl) => rdb.enqueue_unique(&msg, ttl, now_nanos).await?,
                None => rdb.enqueue(&msg, now_nanos).await?,
            }
            Ok(TaskInfo {
                msg,
                state: TaskState::Pending,
                next_process_at: Some(now),
                result: None,
                concurrency_key: None,
                coalesced_count: 0,
            })
        }
    }
}

pub async fn enqueue(
    rdb: &Rdb,
    task_type: &str,
    payload: Option<&[u8]>,
    opts: &EnqueueOptions,
) -> Result<TaskInfo, Error> {
    let msg = build_message(task_type, payload, opts)?;
    dispatch_enqueue(
        rdb,
        msg,
        opts.unique_ttl,
        opts.process_at,
        opts.group.is_some(),
        opts.concurrency_key.clone(),
        opts.coalesce,
    )
    .await
}

pub async fn enqueue_owned(
    rdb: &Rdb,
    task_type: String,
    payload: Option<Vec<u8>>,
    opts: EnqueueOptions,
) -> Result<TaskInfo, Error> {
    let unique_ttl = opts.unique_ttl;
    let process_at = opts.process_at;
    let has_group = opts.group.is_some();
    let concurrency_key = opts.concurrency_key.clone();
    let coalesce = opts.coalesce;
    let msg = build_message_owned(task_type, payload, opts)?;
    dispatch_enqueue(
        rdb,
        msg,
        unique_ttl,
        process_at,
        has_group,
        concurrency_key,
        coalesce,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_go() {
        let msg = build_message("t", None, &EnqueueOptions::default()).unwrap();
        assert_eq!(msg.queue, "default");
        assert_eq!(msg.retry, 25);
        assert_eq!(msg.timeout, 1800);
        assert_eq!(msg.deadline, 0);
        assert_eq!(msg.id.len(), 36);
    }

    #[test]
    fn deadline_alone_disables_default_timeout() {
        let opts = EnqueueOptions {
            deadline: Some(DateTime::from_timestamp(2_000_000_000, 0).unwrap()),
            ..Default::default()
        };
        let msg = build_message("t", None, &opts).unwrap();
        assert_eq!(msg.timeout, 0);
        assert_eq!(msg.deadline, 2_000_000_000);
    }

    #[test]
    fn rejects_invalid_options() {
        let blank_queue = EnqueueOptions {
            queue: Some(" ".into()),
            ..Default::default()
        };
        let short_unique = EnqueueOptions {
            unique_ttl: Some(Duration::from_millis(500)),
            ..Default::default()
        };
        let short_timeout = EnqueueOptions {
            timeout: Some(Duration::from_millis(100)),
            ..Default::default()
        };
        assert!(build_message("", None, &EnqueueOptions::default()).is_err());
        assert!(build_message("t", None, &blank_queue).is_err());
        assert!(build_message("t", None, &short_unique).is_err());
        assert!(build_message("t", None, &short_timeout).is_err());
        let fractional = EnqueueOptions {
            timeout: Some(Duration::from_millis(1500)),
            ..Default::default()
        };
        assert_eq!(build_message("t", None, &fractional).unwrap().timeout, 2);
    }

    #[test]
    fn build_message_owned_matches_borrowed() {
        let opts = EnqueueOptions {
            queue: Some("critical".into()),
            max_retry: Some(5),
            task_id: Some("task-1".into()),
            timeout: Some(Duration::from_millis(1001)),
            unique_ttl: Some(Duration::from_secs(60)),
            retention: Some(Duration::from_secs(120)),
            group: Some("g1".into()),
            headers: [("x".into(), "y".into())].into(),
            ..Default::default()
        };
        let borrowed = build_message("email:send", Some(b"hi"), &opts).unwrap();
        let owned = build_message_owned("email:send".into(), Some(b"hi".to_vec()), opts).unwrap();
        assert_eq!(borrowed, owned);
        assert_eq!(owned.timeout, 2);
    }

    #[test]
    fn keyed_options_validation_and_coalesce_merge() {
        let blank_key = EnqueueOptions {
            concurrency_key: Some("   ".into()),
            ..Default::default()
        };
        assert!(build_message("t", None, &blank_key).is_err());

        let coalesce_without_key = EnqueueOptions {
            coalesce: Some(CoalescePolicy::KeepLatest),
            ..Default::default()
        };
        assert!(build_message("t", None, &coalesce_without_key).is_err());

        let key_with_group = EnqueueOptions {
            concurrency_key: Some("k".into()),
            group: Some("g".into()),
            ..Default::default()
        };
        assert!(build_message("t", None, &key_with_group).is_err());

        let key_with_unique = EnqueueOptions {
            concurrency_key: Some("k".into()),
            unique_ttl: Some(Duration::from_secs(60)),
            ..Default::default()
        };
        assert!(build_message("t", None, &key_with_unique).is_err());

        let key_with_schedule = EnqueueOptions {
            concurrency_key: Some("k".into()),
            process_at: Some(DateTime::from_timestamp(2_000_000_000, 0).unwrap()),
            ..Default::default()
        };
        assert!(build_message("t", None, &key_with_schedule).is_err());

        let existing = build_message("t", Some(b"old"), &EnqueueOptions::default()).unwrap();
        let incoming = build_message("t", Some(b"new"), &EnqueueOptions::default()).unwrap();
        let kept_first = merge_coalesced_message(&existing, &incoming, CoalescePolicy::KeepFirst);
        assert_eq!(kept_first.payload, b"old");
        let kept_latest = merge_coalesced_message(&existing, &incoming, CoalescePolicy::KeepLatest);
        assert_eq!(kept_latest.payload, b"new");
    }
}
