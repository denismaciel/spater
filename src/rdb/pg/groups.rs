use std::time::Duration;

use chrono::{DateTime, Utc};

use super::{execute_cached, msgs, query_one_cached, PgRdb};
use crate::base::TaskMessage;
use crate::rdb::{Result, AGGREGATION_TIMEOUT};

impl PgRdb {
    pub async fn list_groups(&self, qname: &str) -> Result<Vec<String>> {
        let rows = self
            .query_cached(
                "SELECT DISTINCT group_key FROM pyasynq_tasks
                 WHERE queue = $1 AND state = 'aggregating' AND aggregation_set IS NULL",
                &[&qname],
            )
            .await?;
        Ok(rows.iter().map(|r| r.get(0)).collect())
    }

    /// Same rules as asynq's `aggregation_check.lua`: a set is created when
    /// the group is full, its oldest task waited `max_delay`, or nothing
    /// joined it for `grace_period`.
    #[allow(clippy::too_many_arguments)]
    pub async fn aggregation_check(
        &self,
        qname: &str,
        group: &str,
        now: DateTime<Utc>,
        set_id: &str,
        grace_period: Duration,
        max_delay: Duration,
        max_size: usize,
    ) -> Result<bool> {
        let mut client = self.pool.get().await?;
        let tx = client.transaction().await?;
        // Acquire the advisory lock in its own statement before the CTE so
        // READ COMMITTED takes a fresh snapshot after serialization.
        execute_cached(
            &tx,
            "SELECT pg_advisory_xact_lock(hashtextextended($1 || chr(1) || $2, 0))",
            &[&qname, &group],
        )
        .await?;
        let max_size_limit = (max_size != 0).then_some(max_size as i64);
        let max_delay_cutoff = (!max_delay.is_zero()).then(|| now - max_delay);
        let grace_cutoff = now - grace_period;
        let deadline = Utc::now() + AGGREGATION_TIMEOUT;
        let created: bool = query_one_cached(
            &tx,
            "WITH stats AS (
                 SELECT count(*) AS cnt, min(grouped_at) AS oldest, max(grouped_at) AS latest
                 FROM pyasynq_tasks
                 WHERE queue = $1 AND group_key = $2
                   AND state = 'aggregating' AND aggregation_set IS NULL
             ), ready AS (
                 SELECT 1 AS ok FROM stats
                 WHERE oldest IS NOT NULL AND latest IS NOT NULL
                   AND (
                       ($4::bigint IS NOT NULL AND cnt >= $4)
                       OR ($5::timestamptz IS NOT NULL AND oldest <= $5)
                       OR latest <= $6
                   )
             ), claimed AS (
                 UPDATE pyasynq_tasks t SET aggregation_set = $3
                 FROM (
                     SELECT queue, id FROM pyasynq_tasks
                     WHERE queue = $1 AND group_key = $2
                       AND state = 'aggregating' AND aggregation_set IS NULL
                       AND EXISTS (SELECT 1 FROM ready)
                     ORDER BY grouped_at, id
                     LIMIT $4
                 ) c
                 WHERE t.queue = c.queue AND t.id = c.id
                 RETURNING 1
             ), recorded AS (
                 INSERT INTO pyasynq_aggregation_sets (queue, group_key, set_id, deadline)
                 SELECT $1, $2, $3, $7
                 FROM ready
                 RETURNING 1
             )
             SELECT EXISTS (SELECT 1 FROM recorded)",
            &[
                &qname,
                &group,
                &set_id,
                &max_size_limit,
                &max_delay_cutoff,
                &grace_cutoff,
                &deadline,
            ],
        )
        .await?
        .get(0);
        tx.commit().await?;
        Ok(created)
    }

    pub async fn read_aggregation_set(
        &self,
        qname: &str,
        group: &str,
        set_id: &str,
    ) -> Result<Vec<TaskMessage>> {
        let rows = self
            .query_cached(
                "SELECT msg FROM pyasynq_tasks
                 WHERE queue = $1 AND state = 'aggregating'
                   AND group_key = $2 AND aggregation_set = $3
                 ORDER BY grouped_at, id",
                &[&qname, &group, &set_id],
            )
            .await?;
        msgs(rows)
    }

    pub async fn delete_aggregation_set(
        &self,
        qname: &str,
        group: &str,
        set_id: &str,
    ) -> Result<()> {
        self.execute_cached(
            "WITH d AS (
                 DELETE FROM pyasynq_tasks
                 WHERE queue = $1 AND state = 'aggregating'
                   AND group_key = $2 AND aggregation_set = $3
             )
             DELETE FROM pyasynq_aggregation_sets
             WHERE queue = $1 AND group_key = $2 AND set_id = $3",
            &[&qname, &group, &set_id],
        )
        .await?;
        Ok(())
    }

    pub async fn reclaim_stale_aggregation_sets(&self, qname: &str) -> Result<()> {
        self.execute_cached(
            "WITH stale AS (
                 DELETE FROM pyasynq_aggregation_sets
                 WHERE queue = $1 AND deadline <= $2
                 RETURNING group_key, set_id
             )
             UPDATE pyasynq_tasks t SET aggregation_set = NULL
             FROM stale
             WHERE t.queue = $1 AND t.state = 'aggregating'
               AND t.group_key = stale.group_key
               AND t.aggregation_set = stale.set_id",
            &[&qname, &Utc::now()],
        )
        .await?;
        Ok(())
    }
}
