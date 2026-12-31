use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use tokio_postgres::error::SqlState;
use tokio_postgres::types::ToSql;
use tokio_postgres::Row;

use super::{execute_cached, nonempty, query_opt_cached, today, ts, CancelOnDrop, PgRdb};
use crate::base::{self, MessageOverrides, TaskMessage, TaskState};
use crate::client::{merge_coalesced_message, CoalescePolicy, TaskInfo};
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

const INSERT_KEYED_TASK: &str = "
    INSERT INTO pyasynq_tasks
        (queue, id, state, msg, pending_since, concurrency_key, queued_at, coalescable, coalesced_count)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 0)
    ON CONFLICT (queue, id) DO NOTHING";

const DONE_UNKEYED_SQL: &str = "
    WITH t AS (
        DELETE FROM pyasynq_tasks
        WHERE queue = $1 AND id = $2 AND state = 'active' AND concurrency_key IS NULL
        RETURNING unique_key
    ), u AS (
        DELETE FROM pyasynq_unique_locks l USING t
        WHERE l.key = t.unique_key AND l.task_id = $2
    )
    SELECT pyasynq_count($1, $3, 1, 0) FROM t";

const DONE_SQL: &str = "
    WITH t AS (
        DELETE FROM pyasynq_tasks
        WHERE queue = $1 AND id = $2 AND state = 'active'
        RETURNING unique_key
    ), u AS (
        DELETE FROM pyasynq_unique_locks l USING t
        WHERE l.key = t.unique_key AND l.task_id = $2
    )
    SELECT pyasynq_count($1, $3, 1, 0) FROM t";

const MARK_COMPLETE_UNKEYED_SQL: &str = "
    WITH t AS (
        UPDATE pyasynq_tasks
        SET state = 'completed', msg = $3, lease_expires_at = NULL, expires_at = $4
        WHERE queue = $1 AND id = $2 AND state = 'active' AND concurrency_key IS NULL
        RETURNING unique_key
    ), u AS (
        DELETE FROM pyasynq_unique_locks l USING t
        WHERE l.key = t.unique_key AND l.task_id = $2
    )
    SELECT pyasynq_count($1, $5, 1, 0) FROM t";

const MARK_COMPLETE_SQL: &str = "
    WITH t AS (
        UPDATE pyasynq_tasks
        SET state = 'completed', msg = $3, lease_expires_at = NULL, expires_at = $4
        WHERE queue = $1 AND id = $2 AND state = 'active'
        RETURNING unique_key
    ), u AS (
        DELETE FROM pyasynq_unique_locks l USING t
        WHERE l.key = t.unique_key AND l.task_id = $2
    )
    SELECT pyasynq_count($1, $5, 1, 0) FROM t";

const ARCHIVE_UNKEYED_SQL: &str = "
    WITH t AS (
        UPDATE pyasynq_tasks
        SET state = 'archived', msg = $3, archived_at = $4, lease_expires_at = NULL
        WHERE queue = $1 AND id = $2 AND state = 'active' AND concurrency_key IS NULL
            AND ($6::timestamptz IS NULL OR lease_expires_at <= $6)
        RETURNING 1
    )
    SELECT pyasynq_count($1, $5, 1, 1) FROM t";

const ARCHIVE_SQL: &str = "
    WITH t AS (
        UPDATE pyasynq_tasks
        SET state = 'archived', msg = $3, archived_at = $4, lease_expires_at = NULL
        WHERE queue = $1 AND id = $2 AND state = 'active'
            AND ($6::timestamptz IS NULL OR lease_expires_at <= $6)
        RETURNING 1
    )
    SELECT pyasynq_count($1, $5, 1, 1) FROM t";

pub(super) async fn lock_task_key(
    tx: &deadpool_postgres::Transaction<'_>,
    key: &str,
) -> Result<()> {
    execute_cached(
        tx,
        "SELECT pg_advisory_xact_lock(hashtextextended('spater_task_key:' || $1, 0))",
        &[&key],
    )
    .await?;
    Ok(())
}

pub(super) fn now_micros() -> DateTime<Utc> {
    let now = Utc::now();
    DateTime::from_timestamp_micros(now.timestamp_micros()).unwrap_or(now)
}

pub(super) async fn promote_next_keyed(
    tx: &deadpool_postgres::Transaction<'_>,
    key: &str,
    now: DateTime<Utc>,
) -> Result<bool> {
    let has_owner = query_opt_cached(
        tx,
        "SELECT 1 FROM pyasynq_tasks
         WHERE concurrency_key = $1 AND state IN ('pending', 'active', 'retry')
         LIMIT 1",
        &[&key],
    )
    .await?
    .is_some();
    if has_owner {
        return Ok(false);
    }
    let promoted = execute_cached(
        tx,
        "WITH next_task AS (
             SELECT queue, id FROM pyasynq_tasks
             WHERE concurrency_key = $1 AND state = 'queued'
             ORDER BY queued_at ASC, id ASC
             LIMIT 1
             FOR UPDATE
         )
         UPDATE pyasynq_tasks t
         SET state = 'pending', pending_since = $2, coalescable = false
         FROM next_task n
         WHERE t.queue = n.queue AND t.id = n.id",
        &[&key, &now],
    )
    .await?;
    Ok(promoted > 0)
}

impl PgRdb {
    pub(super) async fn task_concurrency_key(
        &self,
        qname: &str,
        id: &str,
    ) -> Result<Option<String>> {
        Ok(self
            .query_opt_cached(
                "SELECT concurrency_key FROM pyasynq_tasks WHERE queue = $1 AND id = $2",
                &[&qname, &id],
            )
            .await?
            .and_then(|r| r.get(0)))
    }

    pub async fn enqueue_keyed(
        &self,
        msg: &TaskMessage,
        concurrency_key: &str,
        coalesce: Option<CoalescePolicy>,
    ) -> Result<TaskInfo> {
        let mut client = self.pool.get().await?;
        let tx = client.transaction().await?;
        lock_task_key(&tx, concurrency_key).await?;

        if query_opt_cached(
            &tx,
            "SELECT 1 FROM pyasynq_tasks WHERE queue = $1 AND id = $2",
            &[&msg.queue, &msg.id],
        )
        .await?
        .is_some()
        {
            return Err(Error::TaskIdConflict);
        }

        let has_owner = query_opt_cached(
            &tx,
            "SELECT 1 FROM pyasynq_tasks
             WHERE concurrency_key = $1 AND state IN ('pending', 'active', 'retry')
             LIMIT 1",
            &[&concurrency_key],
        )
        .await?
        .is_some();

        let now = now_micros();
        if !has_owner {
            let encoded = base::encode_message(msg);
            let inserted = execute_cached(
                &tx,
                INSERT_KEYED_TASK,
                &[
                    &msg.queue,
                    &msg.id,
                    &"pending",
                    &encoded,
                    &Some(now),
                    &concurrency_key,
                    &now,
                    &false,
                ],
            )
            .await?;
            if inserted == 0 {
                return Err(Error::TaskIdConflict);
            }
            tx.commit().await?;
            return Ok(TaskInfo {
                msg: msg.clone(),
                state: TaskState::Pending,
                next_process_at: Some(now),
                result: None,
                concurrency_key: Some(concurrency_key.to_string()),
                coalesced_count: 0,
            });
        }

        let tail = query_opt_cached(
            &tx,
            "SELECT queue, id, msg, queued_at, coalescable, coalesced_count
             FROM pyasynq_tasks
             WHERE concurrency_key = $1 AND state = 'queued'
             ORDER BY queued_at DESC, id DESC
             LIMIT 1
             FOR UPDATE",
            &[&concurrency_key],
        )
        .await?;

        let coalescable = coalesce.is_some();
        let mut floor_queued_at: Option<DateTime<Utc>> = None;
        if let Some(row) = tail {
            let tail_queue: String = row.get(0);
            let tail_id: String = row.get(1);
            let tail_bytes: &[u8] = row.get(2);
            let tail_queued_at: Option<DateTime<Utc>> = row.get(3);
            let tail_coalescable: bool = row.get(4);
            let tail_coalesced: i32 = row.get(5);
            floor_queued_at = tail_queued_at;

            if let Some(policy) = coalesce {
                let tail_msg = decode(tail_bytes)?;
                if tail_coalescable && tail_queue == msg.queue && tail_msg.r#type == msg.r#type {
                    let merged = merge_coalesced_message(&tail_msg, msg, policy);
                    let encoded = base::encode_message(&merged);
                    let new_count = tail_coalesced + 1;
                    execute_cached(
                        &tx,
                        "UPDATE pyasynq_tasks
                         SET msg = $3, coalesced_count = $4
                         WHERE queue = $1 AND id = $2",
                        &[&tail_queue, &tail_id, &encoded, &new_count],
                    )
                    .await?;
                    tx.commit().await?;
                    return Ok(TaskInfo {
                        msg: merged,
                        state: TaskState::Queued,
                        next_process_at: None,
                        result: None,
                        concurrency_key: Some(concurrency_key.to_string()),
                        coalesced_count: new_count,
                    });
                }
            }
        }

        let queued_at = match floor_queued_at {
            Some(prev) if now <= prev => prev + chrono::Duration::microseconds(1),
            _ => now,
        };
        let encoded = base::encode_message(msg);
        let inserted = execute_cached(
            &tx,
            INSERT_KEYED_TASK,
            &[
                &msg.queue,
                &msg.id,
                &"queued",
                &encoded,
                &None::<DateTime<Utc>>,
                &concurrency_key,
                &queued_at,
                &coalescable,
            ],
        )
        .await?;
        if inserted == 0 {
            return Err(Error::TaskIdConflict);
        }
        tx.commit().await?;
        Ok(TaskInfo {
            msg: msg.clone(),
            state: TaskState::Queued,
            next_process_at: None,
            result: None,
            concurrency_key: Some(concurrency_key.to_string()),
            coalesced_count: 0,
        })
    }

    async fn finish_maybe_keyed(
        &self,
        qname: &str,
        id: &str,
        unkeyed_sql: &'static str,
        keyed_sql: &'static str,
        params: &[&(dyn ToSql + Sync)],
        now: DateTime<Utc>,
    ) -> Result<()> {
        // Fast path: 1 round-trip for non-keyed tasks (`AND concurrency_key IS NULL`).
        if self.query_opt_cached(unkeyed_sql, params).await?.is_some() {
            return Ok(());
        }
        let mut expected_key = self.task_concurrency_key(qname, id).await?;
        for _ in 0..4 {
            let Some(key) = expected_key.clone() else {
                return self.finish(unkeyed_sql, params).await;
            };
            let mut client = self.pool.get().await?;
            let tx = client.transaction().await?;
            lock_task_key(&tx, &key).await?;
            let actual_key: Option<String> = query_opt_cached(
                &tx,
                "SELECT concurrency_key FROM pyasynq_tasks
                 WHERE queue = $1 AND id = $2 AND state = 'active' FOR UPDATE",
                &[&qname, &id],
            )
            .await?
            .ok_or(Error::NotFound)?
            .get(0);
            if actual_key.as_deref() != Some(key.as_str()) {
                drop(tx);
                expected_key = actual_key;
                continue;
            }
            if query_opt_cached(&tx, keyed_sql, params).await?.is_none() {
                return Err(Error::NotFound);
            }
            promote_next_keyed(&tx, &key, now).await?;
            tx.commit().await?;
            return Ok(());
        }
        Err(Error::NotFound)
    }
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
        let now = Utc::now();
        self.finish_maybe_keyed(
            &msg.queue,
            &msg.id,
            DONE_UNKEYED_SQL,
            DONE_SQL,
            &[&msg.queue, &msg.id, &today(now)],
            now,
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
        self.finish_maybe_keyed(
            &msg.queue,
            &msg.id,
            MARK_COMPLETE_UNKEYED_SQL,
            MARK_COMPLETE_SQL,
            &[&msg.queue, &msg.id, &encoded, &expires_at, &today(now)],
            now,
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
        self.finish_maybe_keyed(
            &msg.queue,
            &msg.id,
            ARCHIVE_UNKEYED_SQL,
            ARCHIVE_SQL,
            &[
                &msg.queue,
                &msg.id,
                &encoded,
                &now,
                &today(now),
                &lease_cutoff,
            ],
            now,
        )
        .await
    }
}
