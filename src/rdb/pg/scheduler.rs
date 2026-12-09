use std::time::Duration;

use chrono::{DateTime, Utc};
use prost::Message;

use super::{execute_cached, PgRdb};
use crate::base::{self, pb};
use crate::rdb::{Result, MAX_EVENTS};

impl PgRdb {
    pub async fn write_scheduler_entries(
        &self,
        scheduler_id: &str,
        entries: &[pb::SchedulerEntry],
        ttl: Duration,
    ) -> Result<()> {
        let now = Utc::now();
        let entries: Vec<Vec<u8>> = entries.iter().map(|e| e.encode_to_vec()).collect();
        let mut client = self.pool.get().await?;
        let tx = client.transaction().await?;
        // Keep DELETE and INSERT as two statements to avoid PK collision on
        // `(scheduler_id, position)` within a single CTE snapshot.
        execute_cached(
            &tx,
            "DELETE FROM pyasynq_scheduler_entries WHERE scheduler_id = $1 OR expires_at < $2",
            &[&scheduler_id, &now],
        )
        .await?;
        execute_cached(
            &tx,
            "INSERT INTO pyasynq_scheduler_entries (scheduler_id, position, entry, expires_at)
             SELECT $1, e.pos::integer, e.entry, $3
             FROM unnest($2::bytea[]) WITH ORDINALITY AS e(entry, pos)",
            &[&scheduler_id, &entries, &(now + ttl)],
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn clear_scheduler_entries(&self, scheduler_id: &str) -> Result<()> {
        self.execute_cached(
            "DELETE FROM pyasynq_scheduler_entries WHERE scheduler_id = $1",
            &[&scheduler_id],
        )
        .await?;
        Ok(())
    }

    pub async fn record_scheduler_enqueue_event(
        &self,
        entry_id: &str,
        task_id: &str,
        enqueued_at: DateTime<Utc>,
    ) -> Result<()> {
        let event = pb::SchedulerEnqueueEvent {
            task_id: task_id.to_string(),
            enqueue_time: Some(base::proto_timestamp(enqueued_at)),
        };
        let client = self.pool.get().await?;
        execute_cached(
            &client,
            "INSERT INTO pyasynq_scheduler_events (entry_id, enqueued_at, event)
             VALUES ($1, $2, $3)",
            &[&entry_id, &enqueued_at, &event.encode_to_vec()],
        )
        .await?;
        execute_cached(
            &client,
            "DELETE FROM pyasynq_scheduler_events
             WHERE entry_id = $1 AND enqueued_at < (
                 SELECT enqueued_at FROM pyasynq_scheduler_events
                 WHERE entry_id = $1
                 ORDER BY enqueued_at DESC
                 OFFSET $2 LIMIT 1
             )",
            &[&entry_id, &(MAX_EVENTS - 1)],
        )
        .await?;
        Ok(())
    }

    pub async fn clear_scheduler_history(&self, entry_id: &str) -> Result<()> {
        self.execute_cached(
            "DELETE FROM pyasynq_scheduler_events WHERE entry_id = $1",
            &[&entry_id],
        )
        .await?;
        Ok(())
    }
}
