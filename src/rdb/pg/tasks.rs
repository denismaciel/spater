use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use tokio_postgres::error::SqlState;
use tokio_postgres::types::ToSql;
use tokio_postgres::Row;

use super::{nonempty, today, ts, CancelOnDrop, PgRdb};
use crate::base::{self, MessageOverrides, TaskMessage};
use crate::rdb::{decode, Error, Result};

/// A new row for `pyasynq_tasks`.
struct NewTask<'a> {
    msg: &'a TaskMessage,
    state: &'static str,
    pending_since: Option<DateTime<Utc>>,
    process_at: Option<DateTime<Utc>>,
    group: Option<&'a str>,
    grouped_at: Option<DateTime<Utc>>,
}

const INSERT_TASK: &str = "
    INSERT INTO pyasynq_tasks
        (queue, id, state, msg, pending_since, process_at, group_key, grouped_at, unique_key)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
    ON CONFLICT DO NOTHING";

// Like asynq, an ID conflict wins over a held uniqueness lock. Omitting
// `ON CONFLICT DO NOTHING` on `inserted` ensures a concurrent `(queue, id)`
// race raises `23505`, rolling back `locked` automatically.
const INSERT_UNIQUE_TASK: &str = "
    WITH existing AS (
        SELECT 1 FROM pyasynq_tasks WHERE queue = $1 AND id = $2
    ), locked AS (
        INSERT INTO pyasynq_unique_locks (key, task_id, expires_at)
        SELECT $9, $2, $10
        WHERE NOT EXISTS (SELECT 1 FROM existing)
        ON CONFLICT (key) DO UPDATE
        SET task_id = EXCLUDED.task_id, expires_at = EXCLUDED.expires_at
        WHERE pyasynq_unique_locks.expires_at <= $11
        RETURNING 1
    ), inserted AS (
        INSERT INTO pyasynq_tasks
            (queue, id, state, msg, pending_since, process_at, group_key, grouped_at, unique_key)
        SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9
        FROM locked
        RETURNING 1
    )
    SELECT
        EXISTS (SELECT 1 FROM existing),
        EXISTS (SELECT 1 FROM inserted)";

impl PgRdb {
    async fn insert(&self, t: NewTask<'_>, unique_ttl_secs: Option<i64>) -> Result<()> {
        let msg = t.msg;
        let unique = unique_ttl_secs.and(nonempty(&msg.unique_key));
        let encoded = base::encode_message(msg);
        let (Some(key), Some(ttl)) = (unique, unique_ttl_secs) else {
            let params: [&(dyn ToSql + Sync); 9] = [
                &msg.queue,
                &msg.id,
                &t.state,
                &encoded,
                &t.pending_since,
                &t.process_at,
                &t.group,
                &t.grouped_at,
                &unique,
            ];
            return match self.execute_cached(INSERT_TASK, &params).await? {
                0 => Err(Error::TaskIdConflict),
                _ => Ok(()),
            };
        };
        let now = Utc::now();
        let lock_expires_at = now + chrono::Duration::seconds(ttl);
        let client = self.pool.get().await?;
        let stmt = client.prepare_cached(INSERT_UNIQUE_TASK).await?;
        let params: [&(dyn ToSql + Sync); 11] = [
            &msg.queue,
            &msg.id,
            &t.state,
            &encoded,
            &t.pending_since,
            &t.process_at,
            &t.group,
            &t.grouped_at,
            &key,
            &lock_expires_at,
            &now,
        ];
        let row = match client.query_one(&stmt, &params).await {
            Ok(row) => row,
            Err(e) if e.code() == Some(&SqlState::UNIQUE_VIOLATION) => {
                return Err(Error::TaskIdConflict);
            }
            Err(e) => return Err(e.into()),
        };
        if row.get::<_, bool>(0) {
            Err(Error::TaskIdConflict)
        } else if row.get::<_, bool>(1) {
            Ok(())
        } else {
            Err(Error::DuplicateTask)
        }
    }

    pub async fn enqueue(&self, msg: &TaskMessage, now_nanos: i64) -> Result<()> {
        self.enqueue_with(msg, now_nanos, None).await
    }

    pub async fn enqueue_unique(
        &self,
        msg: &TaskMessage,
        ttl_secs: i64,
        now_nanos: i64,
    ) -> Result<()> {
        self.enqueue_with(msg, now_nanos, Some(ttl_secs)).await
    }

    async fn enqueue_with(
        &self,
        msg: &TaskMessage,
        now_nanos: i64,
        ttl: Option<i64>,
    ) -> Result<()> {
        let task = NewTask {
            msg,
            state: "pending",
            pending_since: Some(Utc.timestamp_nanos(now_nanos)),
            process_at: None,
            group: None,
            grouped_at: None,
        };
        self.insert(task, ttl).await
    }

    pub async fn schedule(&self, msg: &TaskMessage, process_at_unix: i64) -> Result<()> {
        self.schedule_with(msg, process_at_unix, None).await
    }

    pub async fn schedule_unique(
        &self,
        msg: &TaskMessage,
        process_at_unix: i64,
        ttl_secs: i64,
    ) -> Result<()> {
        self.schedule_with(msg, process_at_unix, Some(ttl_secs))
            .await
    }

    async fn schedule_with(&self, msg: &TaskMessage, at: i64, ttl: Option<i64>) -> Result<()> {
        let task = NewTask {
            msg,
            state: "scheduled",
            pending_since: None,
            process_at: Some(ts(at)),
            group: nonempty(&msg.group_key),
            grouped_at: None,
        };
        self.insert(task, ttl).await
    }

    pub async fn add_to_group(
        &self,
        msg: &TaskMessage,
        group: &str,
        unique_ttl_secs: Option<i64>,
    ) -> Result<()> {
        let task = NewTask {
            msg,
            state: "aggregating",
            pending_since: None,
            process_at: None,
            group: Some(group),
            grouped_at: Some(Utc::now()),
        };
        self.insert(task, unique_ttl_secs).await
    }

    pub async fn dequeue_with_lease(
        &self,
        qnames: &[&str],
        lease: Duration,
    ) -> Result<Option<(TaskMessage, DateTime<Utc>)>> {
        Ok(self.dequeue_batch(qnames, lease, 1).await?.pop())
    }

    /// Claims up to `max` of the oldest pending tasks, taking from the
    /// queues in order. One statement per queue, so a batch costs a single
    /// commit (and its WAL flush) instead of one per task.
    pub async fn dequeue_batch(
        &self,
        qnames: &[&str],
        lease: Duration,
        max: usize,
    ) -> Result<Vec<(TaskMessage, DateTime<Utc>)>> {
        if qnames.is_empty() || max == 0 {
            return Ok(Vec::new());
        }
        // Keep the entire batch uncommitted until all queue queries and decoding
        // succeed. Dropping a blocked claim must roll back earlier queues too.
        let mut client = CancelOnDrop::new(self.pool.get().await?, self.tls.clone());
        let tx = client.transaction().await?;
        // RETURNING has no order, hence returning the sort key.
        let stmt = tx
            .prepare_cached(
                "WITH c AS (
                     SELECT queue, id, pending_since FROM pyasynq_tasks
                     WHERE queue = $1 AND state = 'pending'
                       AND NOT EXISTS (SELECT 1 FROM pyasynq_queues WHERE name = $1 AND paused)
                     ORDER BY pending_since, id
                     LIMIT $3
                     FOR UPDATE SKIP LOCKED
                 )
                 UPDATE pyasynq_tasks t
                 SET state = 'active', lease_expires_at = $2, pending_since = NULL
                 FROM c
                 WHERE t.queue = c.queue AND t.id = c.id
                 RETURNING t.msg, c.pending_since, t.id",
            )
            .await?;
        let mut out = Vec::new();
        for qname in qnames {
            let want = (max - out.len()) as i64;
            if want == 0 {
                break;
            }
            let lease_expires_at = Utc::now() + lease;
            let mut rows = tx.query(&stmt, &[qname, &lease_expires_at, &want]).await?;
            fn row_key(r: &Row) -> (Option<DateTime<Utc>>, &str) {
                (r.get(1), r.get(2))
            }
            rows.sort_by(|a, b| row_key(a).cmp(&row_key(b)));
            out.reserve(rows.len());
            for row in rows {
                out.push((decode(row.get(0))?, lease_expires_at));
            }
        }
        // Pre-commit cancellation rolls back via Transaction::drop. Once COMMIT
        // is sent, cancellation can still leave its outcome unknown; ownership
        // handoff after commit is a separate lifecycle boundary.
        tx.commit().await?;
        client.release();
        Ok(out)
    }

    /// Runs a transition of an active task; no returned row means the task
    /// was no longer active.
    async fn finish(&self, sql: &'static str, params: &[&(dyn ToSql + Sync)]) -> Result<()> {
        match self.query_opt_cached(sql, params).await? {
            None => Err(Error::NotFound),
            Some(_) => Ok(()),
        }
    }

    pub async fn done(&self, msg: &TaskMessage) -> Result<()> {
        self.finish(
            "WITH t AS (
                 DELETE FROM pyasynq_tasks
                 WHERE queue = $1 AND id = $2 AND state = 'active'
                 RETURNING unique_key
             ), u AS (
                 DELETE FROM pyasynq_unique_locks l USING t
                 WHERE l.key = t.unique_key AND l.task_id = $2
             )
             SELECT pyasynq_count($1, $3, 1, 0) FROM t",
            &[&msg.queue, &msg.id, &today(Utc::now())],
        )
        .await
    }

    pub async fn mark_as_complete(&self, msg: &TaskMessage) -> Result<()> {
        let now = Utc::now();
        let encoded = base::encode_message_with(
            msg,
            MessageOverrides {
                completed_at: Some(now.timestamp()),
                ..Default::default()
            },
        );
        let expires_at = ts(now.timestamp() + msg.retention);
        self.finish(
            "WITH t AS (
                 UPDATE pyasynq_tasks
                 SET state = 'completed', msg = $3, lease_expires_at = NULL, expires_at = $4
                 WHERE queue = $1 AND id = $2 AND state = 'active'
                 RETURNING unique_key
             ), u AS (
                 DELETE FROM pyasynq_unique_locks l USING t
                 WHERE l.key = t.unique_key AND l.task_id = $2
             )
             SELECT pyasynq_count($1, $5, 1, 0) FROM t",
            &[&msg.queue, &msg.id, &encoded, &expires_at, &today(now)],
        )
        .await
    }

    /// Puts an active task back at the head of its queue.
    pub async fn requeue(&self, msg: &TaskMessage) -> Result<()> {
        let n = self
            .execute_cached(
                "UPDATE pyasynq_tasks
                 SET state = 'pending', lease_expires_at = NULL,
                     pending_since = coalesce(
                         (SELECT min(pending_since) FROM pyasynq_tasks
                          WHERE queue = $1 AND state = 'pending'),
                         $3
                     ) - interval '1 microsecond'
                 WHERE queue = $1 AND id = $2 AND state = 'active'",
                &[&msg.queue, &msg.id, &Utc::now()],
            )
            .await?;
        match n {
            0 => Err(Error::NotFound),
            _ => Ok(()),
        }
    }

    pub async fn retry(
        &self,
        msg: &TaskMessage,
        retry_at: DateTime<Utc>,
        err_msg: &str,
        is_failure: bool,
        lease_cutoff: Option<DateTime<Utc>>,
    ) -> Result<()> {
        let now = Utc::now();
        let encoded = base::encode_message_with(
            msg,
            MessageOverrides {
                retried: is_failure.then_some(msg.retried + 1),
                error_msg: Some(err_msg),
                last_failed_at: Some(now.timestamp()),
                ..Default::default()
            },
        );
        self.finish(
            "WITH t AS (
                 UPDATE pyasynq_tasks
                 SET state = 'retry', msg = $3, process_at = $4, lease_expires_at = NULL
                 WHERE queue = $1 AND id = $2 AND state = 'active'
                     AND ($7::timestamptz IS NULL OR lease_expires_at <= $7)
                 RETURNING 1
             )
             SELECT CASE WHEN $6 THEN pyasynq_count($1, $5, 1, 1) END FROM t",
            &[
                &msg.queue,
                &msg.id,
                &encoded,
                &ts(retry_at.timestamp()),
                &today(now),
                &is_failure,
                &lease_cutoff,
            ],
        )
        .await
    }

    /// Moves an active task to the archive. The janitor trims the archive.
    pub async fn archive(
        &self,
        msg: &TaskMessage,
        err_msg: &str,
        lease_cutoff: Option<DateTime<Utc>>,
    ) -> Result<()> {
        let now = Utc::now();
        let encoded = base::encode_message_with(
            msg,
            MessageOverrides {
                error_msg: Some(err_msg),
                last_failed_at: Some(now.timestamp()),
                ..Default::default()
            },
        );
        self.finish(
            "WITH t AS (
                 UPDATE pyasynq_tasks
                 SET state = 'archived', msg = $3, archived_at = $4, lease_expires_at = NULL
                 WHERE queue = $1 AND id = $2 AND state = 'active'
                     AND ($6::timestamptz IS NULL OR lease_expires_at <= $6)
                 RETURNING 1
             )
             SELECT pyasynq_count($1, $5, 1, 1) FROM t",
            &[
                &msg.queue,
                &msg.id,
                &encoded,
                &now,
                &today(now),
                &lease_cutoff,
            ],
        )
        .await
    }
}
