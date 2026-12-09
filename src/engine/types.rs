use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use rand::RngExt;

use crate::base::TaskMessage;

pub const ERR_LEASE_EXPIRED: &str = "asynq: task lease expired";
pub const ERR_DEADLINE_EXCEEDED: &str = "context deadline exceeded";
pub const ERR_CANCELED: &str = "context canceled";

/// Identifies one attempt at running a task. Task IDs are only unique per
/// queue and repeat across retries, so every event, timer and ack refers
/// to the execution instead.
pub type ExecId = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelReason {
    DeadlineExceeded,
    Canceled,
    LeaseExpired,
    Shutdown,
}

impl CancelReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DeadlineExceeded => "deadline_exceeded",
            Self::Canceled => "canceled",
            Self::LeaseExpired => "lease_expired",
            Self::Shutdown => "shutdown",
        }
    }

    pub(super) fn error_message(self) -> &'static str {
        match self {
            Self::DeadlineExceeded => ERR_DEADLINE_EXCEEDED,
            Self::Canceled | Self::Shutdown => ERR_CANCELED,
            Self::LeaseExpired => ERR_LEASE_EXPIRED,
        }
    }
}

#[derive(Debug)]
pub enum Event {
    Job {
        exec: ExecId,
        msg: Arc<TaskMessage>,
        deadline: DateTime<Utc>,
    },
    /// Stop running the handler. For `DeadlineExceeded`/`Canceled` the
    /// engine still expects a failure ack; for the others the task has
    /// already been taken care of.
    Cancel {
        exec: ExecId,
        id: String,
        reason: CancelReason,
    },
    Aggregate {
        queue: String,
        group: String,
        set_id: String,
        msgs: Vec<TaskMessage>,
    },
    Health(Option<String>),
    Closed,
}

/// What happens to a finished task.
#[derive(Debug, Clone)]
pub enum Outcome {
    Success {
        result: Option<Vec<u8>>,
    },
    Retry {
        err: String,
        retry_at: DateTime<Utc>,
        is_failure: bool,
    },
    Archive {
        err: String,
    },
    /// Delete without retrying or archiving (asynq's `RevokeTask`).
    Revoke,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Status {
    New = 0,
    Active = 1,
    Stopped = 2,
    Closed = 3,
}

impl Status {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::New => "new",
            Self::Active => "active",
            Self::Stopped => "stopped",
            Self::Closed => "closed",
        }
    }

    pub(super) fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::New,
            1 => Self::Active,
            2 => Self::Stopped,
            3 => Self::Closed,
            _ => unreachable!("invalid Status discriminant: {v}"),
        }
    }
}

/// Decides retry delay and whether an error counts as a failure, for the
/// failures the engine records on its own (lease recovery, cancel fallback).
pub trait FailurePolicy: Send + Sync {
    fn decide(&self, msg: &TaskMessage, err: &str) -> (Duration, bool);
}

pub struct DefaultPolicy;

impl FailurePolicy for DefaultPolicy {
    fn decide(&self, msg: &TaskMessage, _err: &str) -> (Duration, bool) {
        (default_retry_delay(msg.retried), true)
    }
}

/// Sidekiq's formula, as used by asynq: n^4 + 15 + rand(30) * (n + 1) seconds.
pub fn default_retry_delay(retried: i32) -> Duration {
    let n = retried.max(0) as u64;
    let jitter = rand::rng().random_range(0..30u64);
    Duration::from_secs(n.saturating_pow(4) + 15 + jitter * (n + 1))
}

/// Retry with the policy's delay; archive once a failure has spent the
/// retry budget. Non-failures are retried without using up the budget.
pub fn failure_outcome(policy: &dyn FailurePolicy, msg: &TaskMessage, err: &str) -> Outcome {
    let (delay, is_failure) = policy.decide(msg, err);
    if is_failure && msg.retried >= msg.retry {
        return Outcome::Archive {
            err: err.to_string(),
        };
    }
    Outcome::Retry {
        err: err.to_string(),
        retry_at: Utc::now() + delay,
        is_failure,
    }
}
