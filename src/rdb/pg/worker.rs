use std::time::Duration;

use chrono::{DateTime, Utc};
use prost::Message;

use super::{execute_cached, msgs, PgRdb};
use crate::base::{pb, TaskMessage};
use crate::rdb::{Result, ARCHIVED_EXPIRATION, MAX_ARCHIVE_SIZE};

fn server_key(host: &str, pid: u32, server_id: &str) -> String {
    format!("{host}:{pid}:{server_id}")
}

impl PgRdb {
    pub async fn forward_if_ready(&self, qname: &str) -> Result<u64> {
        let client = self.pool.get().await?;
        let stmt = client
            .prepare_cached(
                "UPDATE pyasynq_tasks t
                 SET state = CASE WHEN t.group_key IS NULL THEN 'pending' ELSE 'aggregating' END,
                     pending_since = CASE WHEN t.group_key IS NULL THEN $2::timestamptz END,
                     grouped_at = CASE WHEN t.group_key IS NOT NULL THEN $2::timestamptz END,
                     process_at = NULL
                 FROM (
                     SELECT queue, id FROM pyasynq_tasks
                     WHERE queue = $1 AND state IN ('scheduled', 'retry') AND process_at <= $2
                     ORDER BY process_at
                     LIMIT 100
                     FOR UPDATE SKIP LOCKED
                 ) due
                 WHERE t.queue = due.queue AND t.id = due.id",
            )
            .await?;
        let mut total = 0;
        loop {
            let n = client.execute(&stmt, &[&qname, &Utc::now()]).await?;
            total += n;
            if n < 100 {
                return Ok(total);
            }
        }
    }

    pub async fn extend_lease(
        &self,
        qname: &str,
        ids: &[String],
        lease: Duration,
    ) -> Result<DateTime<Utc>> {
        let expires_at = Utc::now() + lease;
        if ids.is_empty() {
            return Ok(expires_at);
        }
        self.execute_cached(
            "UPDATE pyasynq_tasks SET lease_expires_at = $3
             WHERE queue = $1 AND id = ANY($2) AND state = 'active'",
            &[&qname, &ids, &expires_at],
        )
        .await?;
        Ok(expires_at)
    }

    pub async fn list_lease_expired(
        &self,
        cutoff: DateTime<Utc>,
        qnames: &[String],
    ) -> Result<Vec<TaskMessage>> {
        if qnames.is_empty() {
            return Ok(Vec::new());
        }
        let rows = self
            .query_cached(
                "SELECT msg FROM pyasynq_tasks
                 WHERE queue = ANY($1) AND state = 'active' AND lease_expires_at <= $2",
                &[&qnames, &cutoff],
            )
            .await?;
        msgs(rows)
    }

    pub async fn write_server_state(
        &self,
        info: &pb::ServerInfo,
        workers: &[pb::WorkerInfo],
        ttl: Duration,
    ) -> Result<()> {
        let key = server_key(&info.host, info.pid as u32, &info.server_id);
        let workers: Vec<Vec<u8>> = workers.iter().map(|w| w.encode_to_vec()).collect();
        let now = Utc::now();
        self.execute_cached(
            "WITH gone AS (
                 DELETE FROM pyasynq_servers WHERE expires_at < $5 AND key <> $1
             )
             INSERT INTO pyasynq_servers (key, info, workers, expires_at)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (key) DO UPDATE
             SET info = EXCLUDED.info, workers = EXCLUDED.workers,
                 expires_at = EXCLUDED.expires_at",
            &[&key, &info.encode_to_vec(), &workers, &(now + ttl), &now],
        )
        .await?;
        Ok(())
    }

    pub async fn clear_server_state(&self, host: &str, pid: u32, server_id: &str) -> Result<()> {
        self.execute_cached(
            "DELETE FROM pyasynq_servers WHERE key = $1",
            &[&server_key(host, pid, server_id)],
        )
        .await?;
        Ok(())
    }

    /// The janitor: deletes completed tasks past their retention, trims the
    /// archive by age and size, and drops expired uniqueness locks.
    pub async fn delete_expired_completed_tasks(
        &self,
        qname: &str,
        batch_size: usize,
    ) -> Result<u64> {
        let now = Utc::now();
        let client = self.pool.get().await?;
        execute_cached(
            &client,
            "WITH trimmed AS (
                 DELETE FROM pyasynq_tasks
                 WHERE queue = $1 AND state = 'archived' AND (
                     archived_at < $2 OR id IN (
                         SELECT id FROM pyasynq_tasks
                         WHERE queue = $1 AND state = 'archived'
                         ORDER BY archived_at DESC
                         OFFSET $3
                     )
                 )
             )
             DELETE FROM pyasynq_unique_locks WHERE expires_at <= $4",
            &[
                &qname,
                &(now - ARCHIVED_EXPIRATION),
                &MAX_ARCHIVE_SIZE,
                &now,
            ],
        )
        .await?;
        let stmt = client
            .prepare_cached(
                "DELETE FROM pyasynq_tasks t
                 USING (
                     SELECT queue, id FROM pyasynq_tasks
                     WHERE queue = $1 AND state = 'completed' AND expires_at <= $2
                     LIMIT $3
                 ) d
                 WHERE t.queue = d.queue AND t.id = d.id
                     -- Rechecked against the latest row version if it was updated
                     -- while we waited for its lock (e.g. requeued by run_task).
                     AND t.state = 'completed' AND t.expires_at <= $2",
            )
            .await?;
        let mut total = 0;
        loop {
            let n = client
                .execute(&stmt, &[&qname, &now, &(batch_size as i64)])
                .await?;
            total += n;
            if n == 0 {
                return Ok(total);
            }
        }
    }

    pub async fn write_result(&self, qname: &str, id: &str, data: &[u8]) -> Result<()> {
        self.execute_cached(
            "UPDATE pyasynq_tasks SET result = $3 WHERE queue = $1 AND id = $2",
            &[&qname, &id, &data],
        )
        .await?;
        Ok(())
    }
}
