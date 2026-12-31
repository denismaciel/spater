//! Read and admin operations behind the Inspector (port of asynq's
//! `internal/rdb/inspect.go`).

#[cfg(feature = "redis")]
mod cluster;
#[cfg(feature = "redis")]
mod tasks;

use std::time::Duration;

use chrono::{DateTime, Utc};
#[cfg(feature = "redis")]
use redis::{AsyncCommands, Value};

#[cfg(feature = "redis")]
use super::{pipe_scripts, Error, RedisRdb, Result};
use crate::base::pb;
#[cfg(feature = "redis")]
use crate::base::{self, TaskState, UtcDate};

#[cfg(feature = "redis")]
lua!(CURRENT_STATS, "inspect/current_stats.lua");
#[cfg(feature = "redis")]
lua!(MEMORY_USAGE, "inspect/memory_usage.lua");
#[cfg(feature = "redis")]
lua!(GROUP_STATS, "inspect/group_stats.lua");
#[cfg(feature = "redis")]
lua!(REMOVE_QUEUE, "inspect/remove_queue.lua");
#[cfg(feature = "redis")]
lua!(REMOVE_QUEUE_FORCE, "inspect/remove_queue_force.lua");

#[derive(Debug, Clone, Default)]
pub struct QueueStats {
    pub queue: String,
    pub memory_usage: i64,
    pub latency: Duration,
    pub size: i64,
    pub groups: i64,
    pub pending: i64,
    pub active: i64,
    pub scheduled: i64,
    pub retry: i64,
    pub archived: i64,
    pub completed: i64,
    pub aggregating: i64,
    pub queued: i64,
    pub processed: i64,
    pub failed: i64,
    pub processed_total: i64,
    pub failed_total: i64,
    pub paused: bool,
    pub timestamp: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct DailyStats {
    pub queue: String,
    pub processed: i64,
    pub failed: i64,
    pub date: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct ServerDetail {
    pub info: pb::ServerInfo,
    pub workers: Vec<pb::WorkerInfo>,
}

#[cfg(feature = "redis")]
fn parse<T: redis::FromRedisValue>(v: Value) -> Result<T> {
    redis::from_redis_value(v).map_err(|e| Error::Internal(e.to_string()))
}

#[cfg(feature = "redis")]
fn opt_bytes(v: Value) -> Result<Option<Vec<u8>>> {
    parse(v)
}

/// Redis list/zset ranges for page `page` of `size` items.
#[cfg(feature = "redis")]
fn range(page: usize, size: usize) -> (i64, i64) {
    let start = (page * size) as i64;
    (start, start + size as i64 - 1)
}

#[cfg(feature = "redis")]
fn timestamp_from_unix(secs: i64) -> Result<DateTime<Utc>> {
    DateTime::from_timestamp(secs, 0)
        .ok_or_else(|| Error::Internal(format!("invalid unix timestamp {secs}")))
}

#[cfg(feature = "redis")]
fn state_zset(qname: &str, state: TaskState) -> Result<String> {
    Ok(match state {
        TaskState::Scheduled => base::scheduled_key(qname),
        TaskState::Retry => base::retry_key(qname),
        TaskState::Archived => base::archived_key(qname),
        TaskState::Completed => base::completed_key(qname),
        s => {
            return Err(Error::FailedPrecondition(format!(
                "unsupported state {}",
                s.as_str()
            )))
        }
    })
}

/// Sampled estimate, like asynq (20 tasks per state, 5 groups).
#[cfg(feature = "redis")]
fn memory_usage_invocation(qname: &str) -> redis::ScriptInvocation<'static> {
    let mut inv = MEMORY_USAGE.prepare_invoke();
    inv.key(base::active_key(qname))
        .key(base::pending_key(qname))
        .key(base::scheduled_key(qname))
        .key(base::retry_key(qname))
        .key(base::archived_key(qname))
        .key(base::completed_key(qname))
        .key(base::all_groups(qname))
        .arg(base::task_key_prefix(qname))
        .arg(20)
        .arg(5)
        .arg(base::group_key_prefix(qname));
    inv
}

#[cfg(feature = "redis")]
impl RedisRdb {
    pub async fn all_queues(&self) -> Result<Vec<String>> {
        let mut conn = self.conn.clone();
        let mut qs: Vec<String> = conn.smembers(base::ALL_QUEUES).await?;
        qs.sort();
        Ok(qs)
    }

    async fn check_queue(&self, qname: &str) -> Result<()> {
        let mut conn = self.conn.clone();
        let exists: bool = conn.sismember(base::ALL_QUEUES, qname).await?;
        if exists {
            Ok(())
        } else {
            Err(Error::QueueNotFound(qname.to_string()))
        }
    }

    pub async fn current_stats(&self, qname: &str) -> Result<QueueStats> {
        let now = Utc::now();
        let date = UtcDate::from_datetime(now);
        let keys = [
            base::pending_key(qname),
            base::active_key(qname),
            base::scheduled_key(qname),
            base::retry_key(qname),
            base::archived_key(qname),
            base::completed_key(qname),
            base::processed_key(qname, date.as_str()),
            base::failed_key(qname, date.as_str()),
            base::processed_total_key(qname),
            base::failed_total_key(qname),
            base::paused_key(qname),
            base::all_groups(qname),
        ];
        let mut stats_inv = CURRENT_STATS.prepare_invoke();
        for k in &keys {
            stats_inv.key(k);
        }
        stats_inv
            .arg(base::task_key_prefix(qname))
            .arg(base::group_key_prefix(qname));
        let mem_inv = memory_usage_invocation(qname);

        let mut pipe = redis::pipe();
        pipe.sismember(base::ALL_QUEUES, qname)
            .invoke_script(&stats_inv)
            .invoke_script(&mem_inv);
        let mut conn = self.conn.clone();
        let (exists, data, memory_usage): (bool, Vec<Value>, i64) =
            pipe_scripts(&mut conn, &pipe, &[&CURRENT_STATS, &MEMORY_USAGE]).await?;
        if !exists {
            return Err(Error::QueueNotFound(qname.to_string()));
        }

        let mut s = QueueStats {
            queue: qname.to_string(),
            memory_usage,
            timestamp: now,
            ..Default::default()
        };
        let mut it = data.into_iter();
        while let (Some(k), Some(v)) = (it.next(), it.next()) {
            let key: String = parse(k)?;
            let val: i64 = parse::<Option<i64>>(v)?.unwrap_or(0);
            match key.as_str() {
                "oldest_pending_since" if val > 0 => {
                    let since = DateTime::from_timestamp_nanos(val);
                    s.latency = (now - since).to_std().unwrap_or_default();
                }
                "group_size" => s.groups = val,
                "aggregating_count" => s.aggregating = val,
                k if k == keys[0] => s.pending = val,
                k if k == keys[1] => s.active = val,
                k if k == keys[2] => s.scheduled = val,
                k if k == keys[3] => s.retry = val,
                k if k == keys[4] => s.archived = val,
                k if k == keys[5] => s.completed = val,
                k if k == keys[6] => s.processed = val,
                k if k == keys[7] => s.failed = val,
                k if k == keys[8] => s.processed_total = val,
                k if k == keys[9] => s.failed_total = val,
                k if k == keys[10] => s.paused = val != 0,
                _ => {}
            }
        }
        s.size =
            s.pending + s.active + s.scheduled + s.retry + s.archived + s.completed + s.aggregating;
        Ok(s)
    }

    pub async fn historical_stats(&self, qname: &str, days: usize) -> Result<Vec<DailyStats>> {
        if days < 1 {
            return Err(Error::FailedPrecondition(
                "the number of days must be positive".into(),
            ));
        }
        let now = Utc::now();
        let mut dates = Vec::with_capacity(days);
        let mut keys = Vec::with_capacity(days * 2);
        for i in 0..days {
            let d = now - chrono::Duration::days(i as i64);
            let day = UtcDate::from_datetime(d);
            keys.push(base::processed_key(qname, day.as_str()));
            keys.push(base::failed_key(qname, day.as_str()));
            dates.push(d);
        }
        let mut pipe = redis::pipe();
        pipe.sismember(base::ALL_QUEUES, qname).mget(&keys);
        let mut conn = self.conn.clone();
        let (exists, data): (bool, Vec<Option<i64>>) = pipe.query_async(&mut conn).await?;
        if !exists {
            return Err(Error::QueueNotFound(qname.to_string()));
        }
        Ok(data
            .as_chunks::<2>()
            .0
            .iter()
            .zip(dates)
            .map(|(&[processed, failed], date)| DailyStats {
                queue: qname.to_string(),
                processed: processed.unwrap_or(0),
                failed: failed.unwrap_or(0),
                date,
            })
            .collect())
    }

    pub async fn group_stats(&self, qname: &str) -> Result<Vec<(String, i64)>> {
        let mut conn = self.conn.clone();
        let data: Vec<Value> = GROUP_STATS
            .key(base::all_groups(qname))
            .arg(base::group_key_prefix(qname))
            .invoke_async(&mut conn)
            .await?;
        let mut out = Vec::with_capacity(data.len() / 2);
        let mut it = data.into_iter();
        while let (Some(g), Some(n)) = (it.next(), it.next()) {
            out.push((parse(g)?, parse(n)?));
        }
        out.sort();
        Ok(out)
    }

    /// Removes a queue. Without `force` the queue must be empty; active
    /// tasks always block removal.
    pub async fn remove_queue(&self, qname: &str, force: bool) -> Result<()> {
        self.check_queue(qname).await?;
        let script = if force {
            &*REMOVE_QUEUE_FORCE
        } else {
            &*REMOVE_QUEUE
        };
        let mut conn = self.conn.clone();
        let n: i64 = script
            .key(base::pending_key(qname))
            .key(base::active_key(qname))
            .key(base::scheduled_key(qname))
            .key(base::retry_key(qname))
            .key(base::archived_key(qname))
            .key(base::lease_key(qname))
            .key(base::completed_key(qname))
            .key(base::all_groups(qname))
            .key(base::all_aggregation_sets(qname))
            .arg(base::task_key_prefix(qname))
            .arg(base::group_key_prefix(qname))
            .invoke_async(&mut conn)
            .await?;
        match n {
            1 => {
                let _: i64 = conn.srem(base::ALL_QUEUES, qname).await?;
                Ok(())
            }
            -1 => Err(Error::FailedPrecondition(format!(
                "queue {qname:?} is not empty"
            ))),
            -2 => Err(Error::FailedPrecondition(
                "cannot remove queue with active tasks".into(),
            )),
            n => Err(Error::Internal(format!("unexpected return value {n}"))),
        }
    }

    pub async fn pause(&self, qname: &str) -> Result<()> {
        let mut conn = self.conn.clone();
        let ok: bool = conn
            .set_nx(base::paused_key(qname), Utc::now().timestamp())
            .await?;
        if ok {
            Ok(())
        } else {
            Err(Error::FailedPrecondition(format!(
                "queue {qname:?} is already paused"
            )))
        }
    }

    pub async fn unpause(&self, qname: &str) -> Result<()> {
        let mut conn = self.conn.clone();
        let n: i64 = conn.del(base::paused_key(qname)).await?;
        if n == 1 {
            Ok(())
        } else {
            Err(Error::FailedPrecondition(format!(
                "queue {qname:?} is not paused"
            )))
        }
    }
}
