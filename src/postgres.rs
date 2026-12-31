//! Postgres helpers for transactional outbox enqueues and schema management.
//!
//! Enqueue tasks inside your own `sqlx` or `tokio-postgres` transaction so
//! application writes and task creation commit or roll back atomically:
//!
//! ```no_run
//! # async fn demo(tx: &mut ()) -> Result<(), spater::client::Error> {
//! use spater::client::EnqueueOptions;
//! use spater::postgres::{enqueue_statement, ParamStyle};
//!
//! let stmt = enqueue_statement(
//!     "email:send",
//!     Some(br#"{"to":"a@b.c"}"#),
//!     &EnqueueOptions::default(),
//!     ParamStyle::Numeric,
//! )?
//! .on_conflict_do_nothing();
//! // sqlx::query(stmt.sql)
//! //     .bind(&stmt.params.queue)
//! //     .bind(&stmt.params.id)
//! //     .bind(stmt.params.state)
//! //     .bind(&stmt.params.msg)
//! //     .bind(stmt.params.pending_since)
//! //     .bind(stmt.params.process_at)
//! //     .bind(&stmt.params.group_key)
//! //     .bind(stmt.params.grouped_at)
//! //     .execute(&mut *tx)
//! //     .await?;
//! # Ok(())
//! # }
//! ```

use chrono::{DateTime, Utc};

use crate::base::{self, TaskMessage, TaskState};
use crate::client::{self, EnqueueOptions, TaskInfo};

const INSERT_PREFIX: &str = "INSERT INTO pyasynq_tasks \
     (queue, id, state, msg, pending_since, process_at, group_key, grouped_at) \
     VALUES ";

const FORMAT_SQL: &str = concat!(
    "INSERT INTO pyasynq_tasks ",
    "(queue, id, state, msg, pending_since, process_at, group_key, grouped_at) ",
    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
);

const NUMERIC_SQL: &str = concat!(
    "INSERT INTO pyasynq_tasks ",
    "(queue, id, state, msg, pending_since, process_at, group_key, grouped_at) ",
    "VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
);

const FORMAT_DO_NOTHING_SQL: &str = concat!(
    "INSERT INTO pyasynq_tasks ",
    "(queue, id, state, msg, pending_since, process_at, group_key, grouped_at) ",
    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s) ",
    "ON CONFLICT (queue, id) DO NOTHING",
);

const NUMERIC_DO_NOTHING_SQL: &str = concat!(
    "INSERT INTO pyasynq_tasks ",
    "(queue, id, state, msg, pending_since, process_at, group_key, grouped_at) ",
    "VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ",
    "ON CONFLICT (queue, id) DO NOTHING",
);

/// Placeholder style for [`PgEnqueueStatement::sql`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ParamStyle {
    /// `$1 .. $8` (`sqlx`, `tokio-postgres`, `asyncpg`).
    #[default]
    Numeric,
    /// `%s .. %s` (`psycopg`).
    Format,
}

/// Positional bind parameters (`$1..$8` / `%s..%s`) for [`PgEnqueueStatement`].
#[derive(Debug, Clone)]
pub struct PgEnqueueParams {
    pub queue: String,
    pub id: String,
    pub state: &'static str,
    pub msg: Vec<u8>,
    pub pending_since: Option<DateTime<Utc>>,
    pub process_at: Option<DateTime<Utc>>,
    pub group_key: Option<String>,
    pub grouped_at: Option<DateTime<Utc>>,
}

/// Ready-to-execute `INSERT INTO pyasynq_tasks ...` statement and parameters.
#[derive(Debug, Clone)]
pub struct PgEnqueueStatement {
    pub sql: &'static str,
    pub params: PgEnqueueParams,
    pub info: TaskInfo,
    param_style: ParamStyle,
}

impl PgEnqueueStatement {
    /// Appends `ON CONFLICT (queue, id) DO NOTHING` so deterministic task IDs
    /// can be inserted idempotently inside an application transaction without
    /// aborting it on duplicate delivery.
    pub fn on_conflict_do_nothing(mut self) -> Self {
        self.sql = match self.param_style {
            ParamStyle::Numeric => NUMERIC_DO_NOTHING_SQL,
            ParamStyle::Format => FORMAT_DO_NOTHING_SQL,
        };
        self
    }
}

fn build_statement(
    msg: TaskMessage,
    req_process_at: Option<DateTime<Utc>>,
    has_group: bool,
    param_style: ParamStyle,
) -> PgEnqueueStatement {
    let _ = INSERT_PREFIX;
    let now = Utc::now();
    let (state, pending_since, process_at, grouped_at) = match req_process_at {
        Some(t) if t > now => (TaskState::Scheduled, None, Some(t), None),
        _ if has_group => (TaskState::Aggregating, None, None, Some(now)),
        _ => (TaskState::Pending, Some(now), None, None),
    };
    let sql = match param_style {
        ParamStyle::Numeric => NUMERIC_SQL,
        ParamStyle::Format => FORMAT_SQL,
    };
    let params = PgEnqueueParams {
        queue: msg.queue.clone(),
        id: msg.id.clone(),
        state: state.as_str(),
        msg: base::encode_message(&msg),
        pending_since,
        process_at,
        group_key: has_group.then(|| msg.group_key.clone()),
        grouped_at,
    };
    let info = TaskInfo {
        msg,
        state,
        next_process_at: process_at.or(pending_since),
        result: None,
        concurrency_key: None,
        coalesced_count: 0,
    };
    PgEnqueueStatement {
        sql,
        params,
        info,
        param_style,
    }
}

/// Builds a transactional Postgres `INSERT` statement for a task.
///
/// Uniqueness locks (`EnqueueOptions::unique_ttl`) are rejected because they
/// require coordinating with `pyasynq_unique_locks`; use deterministic
/// `task_id` + [`PgEnqueueStatement::on_conflict_do_nothing`] for idempotent
/// transactional outbox inserts instead.
pub fn enqueue_statement(
    task_type: &str,
    payload: Option<&[u8]>,
    opts: &EnqueueOptions,
    param_style: ParamStyle,
) -> Result<PgEnqueueStatement, client::Error> {
    if opts.unique_ttl.is_some() {
        return Err(client::Error::InvalidArgument(
            "unique tasks cannot be enqueued via enqueue_statement; use deterministic task_id + on_conflict_do_nothing or Client::enqueue".into(),
        ));
    }
    if opts.concurrency_key.is_some() || opts.coalesce.is_some() {
        return Err(client::Error::InvalidArgument(
            "keyed tasks cannot be enqueued via enqueue_statement; use Client::enqueue".into(),
        ));
    }
    let msg = client::build_message(task_type, payload, opts)?;
    Ok(build_statement(
        msg,
        opts.process_at,
        opts.group.is_some(),
        param_style,
    ))
}

/// Owned counterpart of [`enqueue_statement`] avoiding payload/header clones.
pub fn enqueue_statement_owned(
    task_type: String,
    payload: Option<Vec<u8>>,
    opts: EnqueueOptions,
    param_style: ParamStyle,
) -> Result<PgEnqueueStatement, client::Error> {
    if opts.unique_ttl.is_some() {
        return Err(client::Error::InvalidArgument(
            "unique tasks cannot be enqueued via enqueue_statement; use deterministic task_id + on_conflict_do_nothing or Client::enqueue".into(),
        ));
    }
    if opts.concurrency_key.is_some() || opts.coalesce.is_some() {
        return Err(client::Error::InvalidArgument(
            "keyed tasks cannot be enqueued via enqueue_statement; use Client::enqueue".into(),
        ));
    }
    let req_process_at = opts.process_at;
    let has_group = opts.group.is_some();
    let msg = client::build_message_owned(task_type, payload, opts)?;
    Ok(build_statement(msg, req_process_at, has_group, param_style))
}

/// The complete Postgres schema as a single static SQL script (usable directly
/// with `sqlx::Executor::execute` without intermediate allocations).
#[cfg(feature = "postgres")]
pub fn schema_sql() -> &'static str {
    crate::rdb::pg::migration_sql()
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn enqueue_statement_supports_param_styles_and_do_nothing() {
        let opts = EnqueueOptions {
            queue: Some("notifications".into()),
            task_id: Some("notif-1".into()),
            max_retry: Some(8),
            ..Default::default()
        };
        let stmt = enqueue_statement(
            "notification:deliver",
            Some(b"{}"),
            &opts,
            ParamStyle::Numeric,
        )
        .unwrap();
        assert!(stmt.sql.contains("$8)"));
        assert!(!stmt.sql.contains("ON CONFLICT"));
        assert_eq!(stmt.params.queue, "notifications");
        assert_eq!(stmt.params.id, "notif-1");
        assert_eq!(stmt.params.state, "pending");

        let idempotent = stmt.on_conflict_do_nothing();
        assert!(idempotent
            .sql
            .ends_with("ON CONFLICT (queue, id) DO NOTHING"));

        let fmt = enqueue_statement(
            "notification:deliver",
            Some(b"{}"),
            &opts,
            ParamStyle::Format,
        )
        .unwrap()
        .on_conflict_do_nothing();
        assert!(fmt.sql.contains("(%s, %s, %s, %s, %s, %s, %s, %s)"));
        assert!(fmt.sql.ends_with("ON CONFLICT (queue, id) DO NOTHING"));
    }

    #[test]
    fn enqueue_statement_rejects_unique_ttl() {
        let opts = EnqueueOptions {
            unique_ttl: Some(Duration::from_secs(60)),
            ..Default::default()
        };
        assert!(enqueue_statement("t", None, &opts, ParamStyle::Numeric).is_err());
    }
}
