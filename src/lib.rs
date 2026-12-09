#![forbid(unsafe_code)]

//! Distributed task queue compatible with Go's `asynq`, backed by Redis,
//! Postgres, or in-process memory.

pub mod base;
pub mod client;
pub mod engine;
pub mod postgres;
pub mod rdb;
pub mod scheduler;
pub mod task;
pub mod worker;

pub use base::{TaskMessage, TaskState};
pub use client::{EnqueueOptions, TaskInfo};
pub use engine::{Config, GroupConfig};
pub use postgres::{ParamStyle, PgEnqueueParams, PgEnqueueStatement};
pub use rdb::inspect::{DailyStats, QueueStats, ServerDetail};
pub use rdb::Rdb;
#[cfg(feature = "json")]
pub use task::{EnqueueError, TaskDef, WaitError};
pub use task::{TaskContext, TaskError};
pub use tokio_util::sync::CancellationToken;
pub use worker::{RetryDelayFn, Worker, WorkerBuilder};
