//! State transitions used by the worker engine (processor, heartbeater,
//! forwarder, recoverer, janitor).

use std::time::Duration;

use chrono::{DateTime, Utc};
use redis::AsyncCommands;

use super::{
    decode, pipe_scripts, stats_expire_at, RedisRdb, Result, ARCHIVED_EXPIRATION, MAX_ARCHIVE_SIZE,
};
use crate::base::{self, pb, MessageOverrides, TaskMessage, UtcDate};

lua!(REQUEUE, "requeue.lua");
lua!(RETRY, "retry.lua");
lua!(ARCHIVE, "archive.lua");
lua!(FORWARD, "forward.lua");
lua!(WRITE_SERVER_STATE, "write_server_state.lua");
lua!(DELETE_EXPIRED_COMPLETED, "delete_expired_completed.lua");
lua!(LIST_LEASE_EXPIRED, "list_lease_expired.lua");

/// Must match the `LIMIT 0 100` batch cap in `lua/forward.lua`.
const FORWARD_BATCH_LIMIT: u64 = 100;

impl RedisRdb {
    pub async fn subscribe_cancellations(&self) -> Result<super::Cancellations> {
        let mut ps = self.client.get_async_pubsub().await?;
        ps.subscribe(base::CANCEL_CHANNEL).await?;
        Ok(super::Cancellations::Redis(Box::pin(ps.into_on_message())))
    }

    /// Puts an active task back at the head of its pending list.
    pub async fn requeue(&self, msg: &TaskMessage) -> Result<()> {
        let mut conn = self.conn.clone();
        let _: () = REQUEUE
            .key(base::active_key(&msg.queue))
            .key(base::lease_key(&msg.queue))
            .key(base::pending_key(&msg.queue))
            .key(base::task_key(&msg.queue, &msg.id))
            .arg(&msg.id)
            .invoke_async(&mut conn)
            .await?;
        Ok(())
    }

    /// Moves an active task to the retry set, to run again at `retry_at`.
    /// Only failures (`is_failure`) count against the retry budget and the
    /// failed stats.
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
        let q = &msg.queue;
        let date = UtcDate::from_datetime(now);
        let mut conn = self.conn.clone();
        let _: () = RETRY
            .key(base::task_key(q, &msg.id))
            .key(base::active_key(q))
            .key(base::lease_key(q))
            .key(base::retry_key(q))
            .key(base::processed_key(q, date.as_str()))
            .key(base::failed_key(q, date.as_str()))
            .key(base::processed_total_key(q))
            .key(base::failed_total_key(q))
            .arg(&msg.id)
            .arg(encoded)
            .arg(retry_at.timestamp())
            .arg(stats_expire_at(now))
            .arg(is_failure as i64)
            .arg(i64::MAX)
            .arg(lease_cutoff.map_or(-1, |c| c.timestamp()))
            .invoke_async(&mut conn)
            .await?;
        Ok(())
    }

    /// Moves an active task to the archive (dead letters), trimming the
    /// archive by age and size.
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
        let q = &msg.queue;
        let date = UtcDate::from_datetime(now);
        let mut conn = self.conn.clone();
        let _: () = ARCHIVE
            .key(base::task_key(q, &msg.id))
            .key(base::active_key(q))
            .key(base::lease_key(q))
            .key(base::archived_key(q))
            .key(base::processed_key(q, date.as_str()))
            .key(base::failed_key(q, date.as_str()))
            .key(base::processed_total_key(q))
            .key(base::failed_total_key(q))
            .key(base::task_key_prefix(q))
            .arg(&msg.id)
            .arg(encoded)
            .arg(now.timestamp())
            .arg((now - ARCHIVED_EXPIRATION).timestamp())
            .arg(MAX_ARCHIVE_SIZE)
            .arg(stats_expire_at(now))
            .arg(i64::MAX)
            .arg(lease_cutoff.map_or(-1, |c| c.timestamp()))
            .invoke_async(&mut conn)
            .await?;
        Ok(())
    }

    /// Moves due scheduled/retry tasks of `qname` to pending (or to their
    /// group). Returns how many moved.
    pub async fn forward_if_ready(&self, qname: &str) -> Result<u64> {
        let scheduled_key = base::scheduled_key(qname);
        let retry_key = base::retry_key(qname);
        let pending_key = base::pending_key(qname);
        let all_groups = base::all_groups(qname);
        let task_prefix = base::task_key_prefix(qname);
        let group_prefix = base::group_key_prefix(qname);
        let mut conn = self.conn.clone();

        // First pass checks both delayed sets in a single pipelined RTT.
        let now = Utc::now();
        let now_secs = now.timestamp();
        let now_nanos = now.timestamp_nanos_opt().unwrap_or_default();
        let mut sched_inv = FORWARD.prepare_invoke();
        sched_inv
            .key(&scheduled_key)
            .key(&pending_key)
            .key(&all_groups)
            .arg(now_secs)
            .arg(&task_prefix)
            .arg(now_nanos)
            .arg(&group_prefix);
        let mut retry_inv = FORWARD.prepare_invoke();
        retry_inv
            .key(&retry_key)
            .key(&pending_key)
            .key(&all_groups)
            .arg(now_secs)
            .arg(&task_prefix)
            .arg(now_nanos)
            .arg(&group_prefix);
        let mut pipe = redis::pipe();
        pipe.invoke_script(&sched_inv).invoke_script(&retry_inv);
        let (n_sched, n_retry): (u64, u64) = pipe_scripts(&mut conn, &pipe, &[&FORWARD]).await?;

        let mut total = n_sched + n_retry;
        for (delayed, first_n) in [(&scheduled_key, n_sched), (&retry_key, n_retry)] {
            if first_n < FORWARD_BATCH_LIMIT {
                continue;
            }
            loop {
                let now = Utc::now();
                let n: u64 = FORWARD
                    .key(delayed)
                    .key(&pending_key)
                    .key(&all_groups)
                    .arg(now.timestamp())
                    .arg(&task_prefix)
                    .arg(now.timestamp_nanos_opt().unwrap_or_default())
                    .arg(&group_prefix)
                    .invoke_async(&mut conn)
                    .await?;
                total += n;
                if n < FORWARD_BATCH_LIMIT {
                    break;
                }
            }
        }
        Ok(total)
    }

    /// Extends the leases of the given active tasks. `ZADD XX` only updates
    /// members that still exist, so a lease the recoverer already reclaimed
    /// is not resurrected.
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
        let mut cmd = redis::cmd("ZADD");
        cmd.arg(base::lease_key(qname)).arg("XX");
        for id in ids {
            cmd.arg(expires_at.timestamp()).arg(id);
        }
        let mut conn = self.conn.clone();
        let _: i64 = cmd.query_async(&mut conn).await?;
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
        let cutoff_ts = cutoff.timestamp();
        let mut pipe = redis::pipe();
        for qname in qnames {
            let mut inv = LIST_LEASE_EXPIRED.prepare_invoke();
            inv.key(base::lease_key(qname))
                .arg(cutoff_ts)
                .arg(base::task_key_prefix(qname));
            pipe.invoke_script(&inv);
        }
        let mut conn = self.conn.clone();
        let batches: Vec<Vec<Vec<u8>>> =
            pipe_scripts(&mut conn, &pipe, &[&LIST_LEASE_EXPIRED]).await?;
        let total: usize = batches.iter().map(Vec::len).sum();
        let mut msgs = Vec::with_capacity(total);
        for data in batches {
            for d in data {
                msgs.push(decode(&d)?);
            }
        }
        Ok(msgs)
    }

    pub async fn write_server_state(
        &self,
        info: &pb::ServerInfo,
        workers: &[pb::WorkerInfo],
        ttl: Duration,
    ) -> Result<()> {
        use prost::Message;
        let skey = base::server_info_key(&info.host, info.pid as u32, &info.server_id);
        let wkey = base::workers_key(&info.host, info.pid as u32, &info.server_id);
        let exp = (Utc::now() + ttl).timestamp();
        let mut inv = WRITE_SERVER_STATE.prepare_invoke();
        inv.key(&skey)
            .key(&wkey)
            .arg(ttl.as_secs().max(1))
            .arg(info.encode_to_vec());
        for w in workers {
            inv.arg(&w.task_id).arg(w.encode_to_vec());
        }
        let mut pipe = redis::pipe();
        pipe.zadd(base::ALL_SERVERS, &skey, exp)
            .ignore()
            .zadd(base::ALL_WORKERS, &wkey, exp)
            .ignore()
            .invoke_script(&inv)
            .ignore();
        let mut conn = self.conn.clone();
        pipe_scripts::<()>(&mut conn, &pipe, &[&WRITE_SERVER_STATE]).await
    }

    pub async fn clear_server_state(&self, host: &str, pid: u32, server_id: &str) -> Result<()> {
        let skey = base::server_info_key(host, pid, server_id);
        let wkey = base::workers_key(host, pid, server_id);
        let mut pipe = redis::pipe();
        pipe.zrem(base::ALL_SERVERS, &skey)
            .ignore()
            .zrem(base::ALL_WORKERS, &wkey)
            .ignore()
            .del(&[&skey, &wkey])
            .ignore();
        let mut conn = self.conn.clone();
        pipe.exec_async(&mut conn).await?;
        Ok(())
    }

    pub async fn delete_expired_completed_tasks(
        &self,
        qname: &str,
        batch_size: usize,
    ) -> Result<u64> {
        if batch_size == 0 {
            return Ok(0);
        }
        let completed_key = base::completed_key(qname);
        let task_prefix = base::task_key_prefix(qname);
        let mut conn = self.conn.clone();
        let mut total = 0;
        loop {
            let n: u64 = DELETE_EXPIRED_COMPLETED
                .key(&completed_key)
                .arg(Utc::now().timestamp())
                .arg(&task_prefix)
                .arg(batch_size)
                .invoke_async(&mut conn)
                .await?;
            total += n;
            if (n as usize) < batch_size {
                return Ok(total);
            }
        }
    }

    pub async fn write_result(&self, qname: &str, id: &str, data: &[u8]) -> Result<()> {
        let mut conn = self.conn.clone();
        let _: i64 = conn.hset(base::task_key(qname, id), "result", data).await?;
        Ok(())
    }

    pub async fn publish_cancelation(&self, id: &str) -> Result<()> {
        let mut conn = self.conn.clone();
        let _: i64 = conn.publish(base::CANCEL_CHANNEL, id).await?;
        Ok(())
    }
}
