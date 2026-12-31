use std::collections::HashMap;

use chrono::{DateTime, NaiveDate, Utc};
use deadpool_postgres::GenericClient;
use prost::Message;
use tokio_postgres::Row;

use super::tasks::{lock_task_key, promote_next_keyed};
use super::{
    execute_cached, group_required, query_cached, query_one_cached, query_opt_cached, today, PgRdb,
};
use crate::base::{self, pb, TaskState};
use crate::client::TaskInfo;
use crate::rdb::inspect::{DailyStats, QueueStats, ServerDetail};
use crate::rdb::{decode, Error, Result};

const UNSUPPORTED: &str = "unsupported state";

/// Columns cleared when a task leaves its state for pending/archived.
macro_rules! to_pending {
    () => {
        "state = 'pending', pending_since = $3, process_at = NULL, \
         archived_at = NULL, expires_at = NULL, aggregation_set = NULL, coalescable = false"
    };
}

macro_rules! to_archived {
    () => {
        "state = 'archived', archived_at = $3, pending_since = NULL, \
         process_at = NULL, aggregation_set = NULL, coalescable = false"
    };
}

const RUN_TASK_SQL: &str = concat!(
    "UPDATE pyasynq_tasks SET ",
    to_pending!(),
    " WHERE queue = $1 AND id = $2"
);
const ARCHIVE_TASK_SQL: &str = concat!(
    "UPDATE pyasynq_tasks SET ",
    to_archived!(),
    " WHERE queue = $1 AND id = $2"
);
const UPDATE_ALL_TO_PENDING_SQL: &str = concat!(
    "UPDATE pyasynq_tasks SET ",
    to_pending!(),
    " WHERE queue = $1 AND state = $2 AND $4::text IS NULL"
);
const UPDATE_ALL_AGGREGATING_TO_PENDING_SQL: &str = concat!(
    "UPDATE pyasynq_tasks SET ",
    to_pending!(),
    " WHERE queue = $1 AND state = $2 AND group_key = $4 AND aggregation_set IS NULL"
);
const UPDATE_ALL_TO_ARCHIVED_SQL: &str = concat!(
    "UPDATE pyasynq_tasks SET ",
    to_archived!(),
    " WHERE queue = $1 AND state = $2 AND $4::text IS NULL"
);
const UPDATE_ALL_AGGREGATING_TO_ARCHIVED_SQL: &str = concat!(
    "UPDATE pyasynq_tasks SET ",
    to_archived!(),
    " WHERE queue = $1 AND state = $2 AND group_key = $4 AND aggregation_set IS NULL"
);

macro_rules! list_tasks_sql {
    ($filter:literal, $order:literal) => {
        concat!(
            "SELECT msg, state, process_at, result, concurrency_key, coalesced_count FROM pyasynq_tasks \
             WHERE queue = $1 AND state = $2 ",
            $filter,
            " ORDER BY ",
            $order,
            " OFFSET $4 LIMIT $5"
        )
    };
}

const LIST_PENDING_SQL: &str = list_tasks_sql!("AND $3::text IS NULL", "pending_since, id");
const LIST_ACTIVE_SQL: &str = list_tasks_sql!("AND $3::text IS NULL", "lease_expires_at, id");
const LIST_DELAYED_SQL: &str = list_tasks_sql!("AND $3::text IS NULL", "process_at, id");
const LIST_ARCHIVED_SQL: &str = list_tasks_sql!("AND $3::text IS NULL", "archived_at, id");
const LIST_COMPLETED_SQL: &str = list_tasks_sql!("AND $3::text IS NULL", "expires_at, id");
const LIST_QUEUED_SQL: &str = list_tasks_sql!("AND $3::text IS NULL", "queued_at, id");
const LIST_AGGREGATING_SQL: &str = list_tasks_sql!(
    "AND group_key = $3 AND aggregation_set IS NULL",
    "grouped_at, id"
);

const DELETE_ALL_SQL: &str = "
    WITH d AS (
        DELETE FROM pyasynq_tasks WHERE queue = $1 AND state = $2 AND $3::text IS NULL
        RETURNING id, unique_key
    ), u AS (
        DELETE FROM pyasynq_unique_locks l USING d
        WHERE l.key = d.unique_key AND l.task_id = d.id
    )
    SELECT count(*) FROM d";

const DELETE_ALL_AGGREGATING_SQL: &str = "
    WITH d AS (
        DELETE FROM pyasynq_tasks
        WHERE queue = $1 AND state = $2 AND group_key = $3 AND aggregation_set IS NULL
        RETURNING id, unique_key
    ), u AS (
        DELETE FROM pyasynq_unique_locks l USING d
        WHERE l.key = d.unique_key AND l.task_id = d.id
    )
    SELECT count(*) FROM d";

impl PgRdb {
    pub async fn all_queues(&self) -> Result<Vec<String>> {
        let rows = self
            .query_cached("SELECT name FROM pyasynq_queues ORDER BY name", &[])
            .await?;
        Ok(rows.iter().map(|r| r.get(0)).collect())
    }

    async fn check_queue_on(client: &impl GenericClient, qname: &str) -> Result<()> {
        let row = query_opt_cached(
            client,
            "SELECT 1 FROM pyasynq_queues WHERE name = $1",
            &[&qname],
        )
        .await?;
        row.map(|_| ())
            .ok_or_else(|| Error::QueueNotFound(qname.to_string()))
    }

    pub async fn current_stats(&self, qname: &str) -> Result<QueueStats> {
        let now = Utc::now();
        let row = self
            .query_opt_cached(
                "SELECT
                     t.pending,
                     t.active,
                     t.scheduled,
                     t.retry,
                     t.archived,
                     t.completed,
                     t.aggregating,
                     t.queued,
                     t.groups,
                     t.oldest_pending,
                     t.memory_usage,
                     s.processed,
                     s.failed,
                     s.processed_total,
                     s.failed_total,
                     q.paused
                 FROM pyasynq_queues q
                 CROSS JOIN LATERAL (
                     SELECT
                         count(*) FILTER (WHERE state = 'pending') AS pending,
                         count(*) FILTER (WHERE state = 'active') AS active,
                         count(*) FILTER (WHERE state = 'scheduled') AS scheduled,
                         count(*) FILTER (WHERE state = 'retry') AS retry,
                         count(*) FILTER (WHERE state = 'archived') AS archived,
                         count(*) FILTER (WHERE state = 'completed') AS completed,
                         count(*) FILTER (WHERE state = 'aggregating' AND aggregation_set IS NULL) AS aggregating,
                         count(*) FILTER (WHERE state = 'queued') AS queued,
                         count(DISTINCT group_key)
                             FILTER (WHERE state = 'aggregating' AND aggregation_set IS NULL) AS groups,
                         min(pending_since) FILTER (WHERE state = 'pending') AS oldest_pending,
                         coalesce(sum(octet_length(msg) + coalesce(octet_length(result), 0)), 0)::bigint AS memory_usage
                     FROM pyasynq_tasks
                     WHERE queue = q.name
                 ) t
                 CROSS JOIN LATERAL (
                     SELECT
                         coalesce(sum(processed) FILTER (WHERE day = $2), 0)::bigint AS processed,
                         coalesce(sum(failed) FILTER (WHERE day = $2), 0)::bigint AS failed,
                         coalesce(sum(processed), 0)::bigint AS processed_total,
                         coalesce(sum(failed), 0)::bigint AS failed_total
                     FROM pyasynq_stats
                     WHERE queue = q.name
                 ) s
                 WHERE q.name = $1",
                &[&qname, &today(now)],
            )
            .await?
            .ok_or_else(|| Error::QueueNotFound(qname.to_string()))?;
        let mut stats = QueueStats {
            queue: qname.to_string(),
            memory_usage: row.get(10),
            latency: row
                .get::<_, Option<DateTime<Utc>>>(9)
                .and_then(|since| (now - since).to_std().ok())
                .unwrap_or_default(),
            groups: row.get(8),
            pending: row.get(0),
            active: row.get(1),
            scheduled: row.get(2),
            retry: row.get(3),
            archived: row.get(4),
            completed: row.get(5),
            aggregating: row.get(6),
            queued: row.get(7),
            processed: row.get(11),
            failed: row.get(12),
            processed_total: row.get(13),
            failed_total: row.get(14),
            paused: row.get(15),
            timestamp: now,
            ..Default::default()
        };
        stats.size = stats.pending
            + stats.active
            + stats.scheduled
            + stats.retry
            + stats.archived
            + stats.completed
            + stats.aggregating
            + stats.queued;
        Ok(stats)
    }

    pub async fn historical_stats(&self, qname: &str, days: usize) -> Result<Vec<DailyStats>> {
        if days < 1 {
            return Err(Error::FailedPrecondition(
                "the number of days must be positive".into(),
            ));
        }
        let client = self.pool.get().await?;
        Self::check_queue_on(&client, qname).await?;
        let now = Utc::now();
        let dates: Vec<DateTime<Utc>> = (0..days)
            .map(|i| now - chrono::Duration::days(i as i64))
            .collect();
        let rows = query_cached(
            &client,
            "SELECT day, sum(processed)::bigint, sum(failed)::bigint FROM pyasynq_stats
             WHERE queue = $1 AND day >= $2 GROUP BY day",
            &[&qname, &today(dates[days - 1])],
        )
        .await?;
        let by_day: HashMap<NaiveDate, (i64, i64)> = rows
            .iter()
            .map(|r| (r.get(0), (r.get(1), r.get(2))))
            .collect();
        Ok(dates
            .into_iter()
            .map(|date| {
                let (processed, failed) = by_day.get(&today(date)).copied().unwrap_or_default();
                DailyStats {
                    queue: qname.to_string(),
                    processed,
                    failed,
                    date,
                }
            })
            .collect())
    }

    pub async fn get_task_info(&self, qname: &str, id: &str) -> Result<TaskInfo> {
        let row = self
            .query_opt_cached(
                "SELECT t.msg, t.state, t.process_at, t.result, t.concurrency_key, t.coalesced_count
                 FROM pyasynq_queues q
                 LEFT JOIN pyasynq_tasks t ON t.queue = q.name AND t.id = $2
                 WHERE q.name = $1",
                &[&qname, &id],
            )
            .await?
            .ok_or_else(|| Error::QueueNotFound(qname.to_string()))?;
        if row.get::<_, Option<&str>>(1).is_none() {
            return Err(Error::NotFound);
        }
        task_info(&row)
    }

    pub async fn list_by_concurrency_key(
        &self,
        concurrency_key: &str,
        queue: Option<&str>,
    ) -> Result<Vec<TaskInfo>> {
        let rows = self
            .query_cached(
                "SELECT msg, state, process_at, result, concurrency_key, coalesced_count
                 FROM pyasynq_tasks
                 WHERE concurrency_key = $1
                   AND state IN ('active', 'pending', 'retry', 'queued')
                   AND ($2::text IS NULL OR queue = $2)
                 ORDER BY CASE WHEN state = 'queued' THEN 1 ELSE 0 END, queued_at ASC, id ASC",
                &[&concurrency_key, &queue],
            )
            .await?;
        rows.iter().map(task_info).collect()
    }

    pub async fn group_stats(&self, qname: &str) -> Result<Vec<(String, i64)>> {
        let rows = self
            .query_cached(
                "SELECT group_key, count(*) FROM pyasynq_tasks
                 WHERE queue = $1 AND state = 'aggregating' AND aggregation_set IS NULL
                 GROUP BY group_key ORDER BY group_key",
                &[&qname],
            )
            .await?;
        Ok(rows.iter().map(|r| (r.get(0), r.get(1))).collect())
    }

    /// Tasks in a given state, oldest first, `size` per page.
    pub async fn list_tasks(
        &self,
        qname: &str,
        state: TaskState,
        group: Option<&str>,
        page: usize,
        size: usize,
    ) -> Result<Vec<TaskInfo>> {
        let client = self.pool.get().await?;
        Self::check_queue_on(&client, qname).await?;
        let (sql, group) = match state {
            TaskState::Pending => (LIST_PENDING_SQL, None),
            TaskState::Active => (LIST_ACTIVE_SQL, None),
            TaskState::Scheduled | TaskState::Retry => (LIST_DELAYED_SQL, None),
            TaskState::Archived => (LIST_ARCHIVED_SQL, None),
            TaskState::Completed => (LIST_COMPLETED_SQL, None),
            TaskState::Queued => (LIST_QUEUED_SQL, None),
            TaskState::Aggregating => {
                let g = group.ok_or_else(|| {
                    Error::FailedPrecondition("listing aggregating tasks needs a group".into())
                })?;
                (LIST_AGGREGATING_SQL, Some(g))
            }
        };
        let offset = page.saturating_mul(size).min(i64::MAX as usize) as i64;
        let rows = query_cached(
            &client,
            sql,
            &[&qname, &state.as_str(), &group, &offset, &(size as i64)],
        )
        .await?;
        rows.iter().map(task_info).collect()
    }

    /// Locks a task for an Inspector action, returning `(state, concurrency_key)`. Checks
    /// `pyasynq_queues` only on a miss so the happy path avoids an extra query.
    async fn lock_state(
        tx: &deadpool_postgres::Transaction<'_>,
        qname: &str,
        id: &str,
    ) -> Result<(String, Option<String>)> {
        if let Some(row) = query_opt_cached(
            tx,
            "SELECT state, concurrency_key FROM pyasynq_tasks
             WHERE queue = $1 AND id = $2 FOR UPDATE",
            &[&qname, &id],
        )
        .await?
        {
            return Ok((row.get(0), row.get(1)));
        }
        Self::check_queue_on(tx, qname).await?;
        Err(Error::NotFound)
    }

    pub async fn run_task(&self, qname: &str, id: &str) -> Result<()> {
        let mut expected_key = self.task_concurrency_key(qname, id).await?;
        loop {
            let mut client = self.pool.get().await?;
            let tx = client.transaction().await?;
            if let Some(ref k) = expected_key {
                lock_task_key(&tx, k).await?;
            }
            let (prev_state, actual_key) = Self::lock_state(&tx, qname, id).await?;
            if actual_key != expected_key {
                drop(tx);
                expected_key = actual_key;
                continue;
            }
            match prev_state.as_str() {
                "active" => {
                    return Err(Error::FailedPrecondition("task is already running".into()))
                }
                "pending" => {
                    return Err(Error::FailedPrecondition(
                        "task is already in pending state".into(),
                    ))
                }
                _ => {}
            }
            if let Some(ref k) = actual_key {
                let has_other_owner = query_opt_cached(
                    &tx,
                    "SELECT 1 FROM pyasynq_tasks
                     WHERE concurrency_key = $1
                       AND state IN ('pending', 'active', 'retry')
                       AND NOT (queue = $2 AND id = $3)
                     LIMIT 1",
                    &[k, &qname, &id],
                )
                .await?
                .is_some();
                if has_other_owner {
                    return Err(Error::FailedPrecondition(
                        "another task is already active for this concurrency_key".into(),
                    ));
                }
            }
            execute_cached(&tx, RUN_TASK_SQL, &[&qname, &id, &Utc::now()]).await?;
            tx.commit().await?;
            return Ok(());
        }
    }

    pub async fn archive_task(&self, qname: &str, id: &str) -> Result<()> {
        let mut expected_key = self.task_concurrency_key(qname, id).await?;
        loop {
            let mut client = self.pool.get().await?;
            let tx = client.transaction().await?;
            if let Some(ref k) = expected_key {
                lock_task_key(&tx, k).await?;
            }
            let (prev_state, actual_key) = Self::lock_state(&tx, qname, id).await?;
            if actual_key != expected_key {
                drop(tx);
                expected_key = actual_key;
                continue;
            }
            match prev_state.as_str() {
                "active" => {
                    return Err(Error::FailedPrecondition(
                        "cannot archive task in active state. use cancel_processing instead."
                            .into(),
                    ))
                }
                "archived" => {
                    return Err(Error::FailedPrecondition("task is already archived".into()))
                }
                _ => {}
            }
            let now = Utc::now();
            execute_cached(&tx, ARCHIVE_TASK_SQL, &[&qname, &id, &now]).await?;
            if let Some(ref k) = actual_key {
                if matches!(prev_state.as_str(), "pending" | "retry") {
                    promote_next_keyed(&tx, k, now).await?;
                }
            }
            tx.commit().await?;
            return Ok(());
        }
    }

    pub async fn delete_task(&self, qname: &str, id: &str) -> Result<()> {
        let mut expected_key = self.task_concurrency_key(qname, id).await?;
        loop {
            let mut client = self.pool.get().await?;
            let tx = client.transaction().await?;
            if let Some(ref k) = expected_key {
                lock_task_key(&tx, k).await?;
            }
            let (prev_state, actual_key) = Self::lock_state(&tx, qname, id).await?;
            if actual_key != expected_key {
                drop(tx);
                expected_key = actual_key;
                continue;
            }
            if prev_state == "active" {
                return Err(Error::FailedPrecondition(
                    "cannot delete task in active state. use cancel_processing instead.".into(),
                ));
            }
            execute_cached(
                &tx,
                "WITH d AS (
                     DELETE FROM pyasynq_tasks WHERE queue = $1 AND id = $2 RETURNING id, unique_key
                 )
                 DELETE FROM pyasynq_unique_locks l USING d
                 WHERE l.key = d.unique_key AND l.task_id = d.id",
                &[&qname, &id],
            )
            .await?;
            if let Some(ref k) = actual_key {
                if matches!(prev_state.as_str(), "pending" | "retry") {
                    promote_next_keyed(&tx, k, Utc::now()).await?;
                }
            }
            tx.commit().await?;
            return Ok(());
        }
    }

    pub async fn update_task_payload(&self, qname: &str, id: &str, payload: &[u8]) -> Result<()> {
        let mut client = self.pool.get().await?;
        let tx = client.transaction().await?;
        let Some(row) = query_opt_cached(
            &tx,
            "SELECT msg, state FROM pyasynq_tasks WHERE queue = $1 AND id = $2 FOR UPDATE",
            &[&qname, &id],
        )
        .await?
        else {
            Self::check_queue_on(&tx, qname).await?;
            return Err(Error::NotFound);
        };
        if row.get::<_, &str>(1) != "scheduled" {
            return Err(Error::FailedPrecondition(
                "cannot update task that is not in scheduled state.".into(),
            ));
        }
        let mut msg = decode(row.get(0))?;
        msg.payload = payload.to_vec();
        execute_cached(
            &tx,
            "UPDATE pyasynq_tasks SET msg = $3 WHERE queue = $1 AND id = $2",
            &[&qname, &id, &base::encode_message(&msg)],
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Updates every task in `state` (or in `group` for aggregating tasks);
    /// `$3` is the current time.
    async fn update_all(
        client: &impl GenericClient,
        qname: &str,
        state: TaskState,
        group: Option<&str>,
        sql_other: &'static str,
        sql_aggregating: &'static str,
    ) -> Result<i64> {
        let (sql, group) = match state {
            TaskState::Aggregating => (sql_aggregating, Some(group_required(group)?)),
            _ => (sql_other, None),
        };
        let n =
            execute_cached(client, sql, &[&qname, &state.as_str(), &Utc::now(), &group]).await?;
        Ok(n as i64)
    }

    /// Moves every task in `state` (or in `group`) to pending (or queued when a
    /// keyed task already has an active owner).
    pub async fn run_all(&self, qname: &str, state: TaskState, group: Option<&str>) -> Result<i64> {
        let mut client = self.pool.get().await?;
        Self::check_queue_on(&client, qname).await?;
        match state {
            TaskState::Pending | TaskState::Active | TaskState::Queued => Err(
                Error::FailedPrecondition(format!("{UNSUPPORTED} {}", state.as_str())),
            ),
            TaskState::Archived | TaskState::Completed => {
                let tx = client.transaction().await?;
                let now = super::tasks::now_micros();
                let pre_keys: Vec<String> = query_cached(
                    &tx,
                    "SELECT concurrency_key FROM (
                         SELECT DISTINCT concurrency_key FROM pyasynq_tasks
                         WHERE queue = $1 AND state = $2 AND concurrency_key IS NOT NULL
                     ) k
                     ORDER BY hashtextextended('spater_task_key:' || concurrency_key, 0), concurrency_key",
                    &[&qname, &state.as_str()],
                )
                .await?
                .into_iter()
                .map(|r| r.get(0))
                .collect();
                for k in &pre_keys {
                    lock_task_key(&tx, k).await?;
                }
                let mut total = execute_cached(
                    &tx,
                    concat!(
                        "UPDATE pyasynq_tasks SET ",
                        to_pending!(),
                        " WHERE queue = $1 AND state = $2 AND concurrency_key IS NULL"
                    ),
                    &[&qname, &state.as_str(), &now],
                )
                .await? as i64;
                for k in &pre_keys {
                    let rows = query_cached(
                        &tx,
                        "SELECT id FROM pyasynq_tasks
                         WHERE queue = $1 AND state = $2 AND concurrency_key = $3
                         ORDER BY queued_at ASC NULLS LAST, id ASC
                         FOR UPDATE",
                        &[&qname, &state.as_str(), k],
                    )
                    .await?;
                    if rows.is_empty() {
                        continue;
                    }
                    let mut has_owner = query_opt_cached(
                        &tx,
                        "SELECT 1 FROM pyasynq_tasks
                         WHERE concurrency_key = $1 AND state IN ('pending', 'active', 'retry')
                         LIMIT 1",
                        &[k],
                    )
                    .await?
                    .is_some();
                    let mut floor_queued_at: Option<DateTime<Utc>> = query_opt_cached(
                        &tx,
                        "SELECT queued_at FROM pyasynq_tasks
                         WHERE concurrency_key = $1 AND state = 'queued'
                         ORDER BY queued_at DESC, id DESC
                         LIMIT 1",
                        &[k],
                    )
                    .await?
                    .and_then(|r| r.get(0));
                    for row in rows {
                        let id: String = row.get(0);
                        if !has_owner {
                            execute_cached(&tx, RUN_TASK_SQL, &[&qname, &id, &now]).await?;
                            has_owner = true;
                        } else {
                            let next_ts = match floor_queued_at {
                                Some(prev) if now <= prev => {
                                    prev + chrono::Duration::microseconds(1)
                                }
                                _ => now,
                            };
                            floor_queued_at = Some(next_ts);
                            execute_cached(
                                &tx,
                                "UPDATE pyasynq_tasks
                                 SET state = 'queued', pending_since = NULL, process_at = NULL,
                                     archived_at = NULL, expires_at = NULL,
                                     queued_at = $3, coalescable = false
                                 WHERE queue = $1 AND id = $2",
                                &[&qname, &id, &next_ts],
                            )
                            .await?;
                        }
                        total += 1;
                    }
                }
                tx.commit().await?;
                Ok(total)
            }
            _ => {
                Self::update_all(
                    &client,
                    qname,
                    state,
                    group,
                    UPDATE_ALL_TO_PENDING_SQL,
                    UPDATE_ALL_AGGREGATING_TO_PENDING_SQL,
                )
                .await
            }
        }
    }

    pub async fn archive_all(
        &self,
        qname: &str,
        state: TaskState,
        group: Option<&str>,
    ) -> Result<i64> {
        let mut client = self.pool.get().await?;
        Self::check_queue_on(&client, qname).await?;
        match state {
            TaskState::Pending | TaskState::Retry | TaskState::Queued => {
                let tx = client.transaction().await?;
                let now = Utc::now();
                let pre_keys: Vec<String> = query_cached(
                    &tx,
                    "SELECT concurrency_key FROM (
                         SELECT DISTINCT concurrency_key FROM pyasynq_tasks
                         WHERE queue = $1 AND state = $2 AND concurrency_key IS NOT NULL
                     ) k
                     ORDER BY hashtextextended('spater_task_key:' || concurrency_key, 0), concurrency_key",
                    &[&qname, &state.as_str()],
                )
                .await?
                .into_iter()
                .map(|r| r.get(0))
                .collect();
                for k in &pre_keys {
                    lock_task_key(&tx, k).await?;
                }
                let rows = query_cached(
                    &tx,
                    concat!(
                        "UPDATE pyasynq_tasks SET ",
                        to_archived!(),
                        " WHERE queue = $1 AND state = $2
                          AND (concurrency_key IS NULL OR concurrency_key = ANY($4))
                          RETURNING concurrency_key"
                    ),
                    &[&qname, &state.as_str(), &now, &pre_keys],
                )
                .await?;
                if matches!(state, TaskState::Pending | TaskState::Retry) {
                    let mut keys: Vec<String> = rows
                        .iter()
                        .filter_map(|r| r.get::<_, Option<String>>(0))
                        .collect();
                    keys.sort();
                    keys.dedup();
                    for k in &keys {
                        promote_next_keyed(&tx, k, now).await?;
                    }
                }
                tx.commit().await?;
                Ok(rows.len() as i64)
            }
            TaskState::Aggregating | TaskState::Scheduled => {
                Self::update_all(
                    &client,
                    qname,
                    state,
                    group,
                    UPDATE_ALL_TO_ARCHIVED_SQL,
                    UPDATE_ALL_AGGREGATING_TO_ARCHIVED_SQL,
                )
                .await
            }
            s => Err(Error::FailedPrecondition(format!(
                "cannot archive {} tasks",
                s.as_str()
            ))),
        }
    }

    pub async fn delete_all(
        &self,
        qname: &str,
        state: TaskState,
        group: Option<&str>,
    ) -> Result<i64> {
        let mut client = self.pool.get().await?;
        Self::check_queue_on(&client, qname).await?;
        if matches!(
            state,
            TaskState::Pending | TaskState::Retry | TaskState::Queued
        ) {
            let tx = client.transaction().await?;
            let now = Utc::now();
            let pre_keys: Vec<String> = query_cached(
                &tx,
                "SELECT concurrency_key FROM (
                     SELECT DISTINCT concurrency_key FROM pyasynq_tasks
                     WHERE queue = $1 AND state = $2 AND concurrency_key IS NOT NULL
                 ) k
                 ORDER BY hashtextextended('spater_task_key:' || concurrency_key, 0), concurrency_key",
                &[&qname, &state.as_str()],
            )
            .await?
            .into_iter()
            .map(|r| r.get(0))
            .collect();
            for k in &pre_keys {
                lock_task_key(&tx, k).await?;
            }
            let rows = query_cached(
                &tx,
                "WITH d AS (
                     DELETE FROM pyasynq_tasks
                     WHERE queue = $1 AND state = $2
                       AND (concurrency_key IS NULL OR concurrency_key = ANY($3))
                     RETURNING id, unique_key, concurrency_key
                 ), u AS (
                     DELETE FROM pyasynq_unique_locks l USING d
                     WHERE l.key = d.unique_key AND l.task_id = d.id
                 )
                 SELECT concurrency_key FROM d",
                &[&qname, &state.as_str(), &pre_keys],
            )
            .await?;
            if matches!(state, TaskState::Pending | TaskState::Retry) {
                let mut keys: Vec<String> = rows
                    .iter()
                    .filter_map(|r| r.get::<_, Option<String>>(0))
                    .collect();
                keys.sort();
                keys.dedup();
                for k in &keys {
                    promote_next_keyed(&tx, k, now).await?;
                }
            }
            tx.commit().await?;
            return Ok(rows.len() as i64);
        }
        let (sql, group) = match state {
            TaskState::Active => {
                return Err(Error::FailedPrecondition(format!(
                    "{UNSUPPORTED} {}",
                    state.as_str()
                )))
            }
            TaskState::Aggregating => (DELETE_ALL_AGGREGATING_SQL, Some(group_required(group)?)),
            _ => (DELETE_ALL_SQL, None),
        };
        let row = query_one_cached(&client, sql, &[&qname, &state.as_str(), &group]).await?;
        Ok(row.get(0))
    }

    /// Removes a queue. Without `force` the queue must be empty; active
    /// tasks always block removal.
    pub async fn remove_queue(&self, qname: &str, force: bool) -> Result<()> {
        loop {
            let mut client = self.pool.get().await?;
            let tx = client.transaction().await?;
            // Acquire key advisory locks in hash order BEFORE locking pyasynq_queues FOR UPDATE
            // so lock order matches enqueue_keyed (key -> queue) and cannot AB-BA deadlock.
            let pre_keys: Vec<String> = query_cached(
                &tx,
                "SELECT concurrency_key FROM (
                     SELECT DISTINCT concurrency_key FROM pyasynq_tasks
                     WHERE queue = $1 AND concurrency_key IS NOT NULL
                 ) k
                 ORDER BY hashtextextended('spater_task_key:' || concurrency_key, 0), concurrency_key",
                &[&qname],
            )
            .await?
            .into_iter()
            .map(|r| r.get(0))
            .collect();
            for k in &pre_keys {
                lock_task_key(&tx, k).await?;
            }
            if query_opt_cached(
                &tx,
                "SELECT 1 FROM pyasynq_queues WHERE name = $1 FOR UPDATE",
                &[&qname],
            )
            .await?
            .is_none()
            {
                return Err(Error::QueueNotFound(qname.to_string()));
            }
            let unlocked_key_exists: bool = query_one_cached(
                &tx,
                "SELECT EXISTS (
                     SELECT 1 FROM pyasynq_tasks
                     WHERE queue = $1 AND concurrency_key IS NOT NULL
                       AND NOT (concurrency_key = ANY($2))
                 )",
                &[&qname, &pre_keys],
            )
            .await?
            .get(0);
            if unlocked_key_exists {
                drop(tx);
                continue;
            }
            let row = query_one_cached(
                &tx,
                "SELECT count(*), count(*) FILTER (WHERE state = 'active')
                 FROM pyasynq_tasks WHERE queue = $1",
                &[&qname],
            )
            .await?;
            let (total, active): (i64, i64) = (row.get(0), row.get(1));
            if !force && total > 0 {
                return Err(Error::FailedPrecondition(format!(
                    "queue {qname:?} is not empty"
                )));
            }
            if active > 0 {
                return Err(Error::FailedPrecondition(
                    "cannot remove queue with active tasks".into(),
                ));
            }
            // A claim committing while we wait for its row lock turns the row
            // active; the DELETE then skips it and the check below aborts.
            let deleted_rows = query_cached(
                &tx,
                "WITH d AS (
                     DELETE FROM pyasynq_tasks WHERE queue = $1 AND state <> 'active'
                     RETURNING id, unique_key, concurrency_key
                 ), u AS (
                     DELETE FROM pyasynq_unique_locks l USING d
                     WHERE l.key = d.unique_key AND l.task_id = d.id
                 )
                 SELECT concurrency_key FROM d WHERE concurrency_key IS NOT NULL",
                &[&qname],
            )
            .await?;
            let mut keys: Vec<String> = deleted_rows.iter().map(|r| r.get(0)).collect();
            keys.sort();
            keys.dedup();
            let now = Utc::now();
            for k in &keys {
                promote_next_keyed(&tx, k, now).await?;
            }
            let claimed: bool = query_one_cached(
                &tx,
                "SELECT EXISTS (SELECT 1 FROM pyasynq_tasks WHERE queue = $1)",
                &[&qname],
            )
            .await?
            .get(0);
            if claimed {
                return Err(Error::FailedPrecondition(
                    "cannot remove queue with active tasks".into(),
                ));
            }
            execute_cached(
                &tx,
                "WITH a AS (
                     DELETE FROM pyasynq_aggregation_sets WHERE queue = $1
                 )
                 DELETE FROM pyasynq_queues WHERE name = $1",
                &[&qname],
            )
            .await?;
            tx.commit().await?;
            return Ok(());
        }
    }

    pub async fn pause(&self, qname: &str) -> Result<()> {
        let n = self
            .execute_cached(
                "INSERT INTO pyasynq_queues (name, paused) VALUES ($1, true)
                 ON CONFLICT (name) DO UPDATE SET paused = true
                 WHERE NOT pyasynq_queues.paused",
                &[&qname],
            )
            .await?;
        match n {
            0 => Err(Error::FailedPrecondition(format!(
                "queue {qname:?} is already paused"
            ))),
            _ => Ok(()),
        }
    }

    pub async fn unpause(&self, qname: &str) -> Result<()> {
        let n = self
            .execute_cached(
                "UPDATE pyasynq_queues SET paused = false WHERE name = $1 AND paused",
                &[&qname],
            )
            .await?;
        match n {
            0 => Err(Error::FailedPrecondition(format!(
                "queue {qname:?} is not paused"
            ))),
            _ => Ok(()),
        }
    }

    pub async fn list_servers(&self) -> Result<Vec<ServerDetail>> {
        let rows = self
            .query_cached(
                "SELECT info, workers FROM pyasynq_servers WHERE expires_at > $1 ORDER BY key",
                &[&Utc::now()],
            )
            .await?;
        Ok(rows
            .iter()
            .filter_map(|r| {
                let info = pb::ServerInfo::decode(r.get::<_, &[u8]>(0)).ok()?;
                let workers = r
                    .get::<_, Vec<&[u8]>>(1)
                    .into_iter()
                    .filter_map(|w| pb::WorkerInfo::decode(w).ok())
                    .collect();
                Some(ServerDetail { info, workers })
            })
            .collect())
    }

    pub async fn list_scheduler_entries(&self) -> Result<Vec<pb::SchedulerEntry>> {
        let rows = self
            .query_cached(
                "SELECT entry FROM pyasynq_scheduler_entries WHERE expires_at > $1
                 ORDER BY scheduler_id, position",
                &[&Utc::now()],
            )
            .await?;
        Ok(rows
            .iter()
            .filter_map(|r| pb::SchedulerEntry::decode(r.get::<_, &[u8]>(0)).ok())
            .collect())
    }

    pub async fn list_scheduler_enqueue_events(
        &self,
        entry_id: &str,
        page: usize,
        size: usize,
    ) -> Result<Vec<pb::SchedulerEnqueueEvent>> {
        let offset = page.saturating_mul(size).min(i64::MAX as usize) as i64;
        let rows = self
            .query_cached(
                "SELECT event FROM pyasynq_scheduler_events WHERE entry_id = $1
                 ORDER BY enqueued_at DESC OFFSET $2 LIMIT $3",
                &[&entry_id, &offset, &(size as i64)],
            )
            .await?;
        rows.iter()
            .map(|r| pb::SchedulerEnqueueEvent::decode(r.get::<_, &[u8]>(0)).map_err(Error::from))
            .collect()
    }
}

fn task_info(row: &Row) -> Result<TaskInfo> {
    let state: &str = row.get(1);
    let state =
        TaskState::parse(state).ok_or_else(|| Error::Internal(format!("unknown state {state}")))?;
    let next_process_at = match state {
        TaskState::Pending => Some(Utc::now()),
        TaskState::Scheduled | TaskState::Retry => row.get(2),
        _ => None,
    };
    Ok(TaskInfo {
        msg: decode(row.get(0))?,
        state,
        next_process_at,
        result: row.get(3),
        concurrency_key: row.get(4),
        coalesced_count: row.get(5),
    })
}
