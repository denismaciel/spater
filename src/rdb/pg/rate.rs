use chrono::{DateTime, Utc};

use super::{execute_cached, query_one_cached, ts, PgRdb};
use crate::rdb::Result;

impl PgRdb {
    pub async fn semaphore_acquire(
        &self,
        scope: &str,
        max_tokens: u32,
        deadline: DateTime<Utc>,
        task_id: &str,
    ) -> Result<bool> {
        let mut client = self.pool.get().await?;
        let tx = client.transaction().await?;
        // Acquire the advisory lock in its own statement before the CTE so
        // READ COMMITTED takes a fresh snapshot after serialization.
        execute_cached(
            &tx,
            "SELECT pg_advisory_xact_lock(hashtextextended('pyasynq_sema:' || $1, 0))",
            &[&scope],
        )
        .await?;
        let now = ts(Utc::now().timestamp());
        let expires_at = ts(deadline.timestamp());
        let max_tokens = i64::from(max_tokens);
        let acquired: bool = query_one_cached(
            &tx,
            "WITH can_acquire AS (
                 SELECT (
                     SELECT count(*) FROM pyasynq_semaphores
                     WHERE scope = $1 AND expires_at >= $2
                 ) < $5 AS ok
             ), pruned AS (
                 DELETE FROM pyasynq_semaphores
                 WHERE scope = $1 AND expires_at < $2
                   AND NOT (task_id = $3 AND (SELECT ok FROM can_acquire))
             ), acquired AS (
                 INSERT INTO pyasynq_semaphores (scope, task_id, expires_at)
                 SELECT $1, $3, $4
                 FROM can_acquire
                 WHERE ok
                 ON CONFLICT (scope, task_id) DO UPDATE SET expires_at = EXCLUDED.expires_at
                 RETURNING 1
             )
             SELECT EXISTS (SELECT 1 FROM acquired)",
            &[&scope, &now, &task_id, &expires_at, &max_tokens],
        )
        .await?
        .get(0);
        tx.commit().await?;
        Ok(acquired)
    }

    pub async fn semaphore_release(&self, scope: &str, task_id: &str) -> Result<bool> {
        let n = self
            .execute_cached(
                "DELETE FROM pyasynq_semaphores WHERE scope = $1 AND task_id = $2",
                &[&scope, &task_id],
            )
            .await?;
        Ok(n == 1)
    }
}
