//! Task storage. [`Rdb`] dispatches to a backend chosen by URL: the Redis
//! port of asynq's `internal/rdb` (every state transition is one Lua
//! script, wire-compatible with Go asynq), [`pg::PgRdb`] (one table,
//! `FOR UPDATE SKIP LOCKED` dequeues and LISTEN/NOTIFY wakeups), or
//! [`memory::MemoryRdb`] for tests.

use std::time::Duration;

#[cfg(feature = "redis")]
use chrono::{DateTime, Utc};
#[cfg(feature = "redis")]
use redis::aio::ConnectionManager;
#[cfg(feature = "redis")]
use redis::Script;

#[cfg(any(feature = "redis", feature = "postgres"))]
use crate::base::{self, TaskMessage};
#[cfg(feature = "redis")]
use crate::base::{MessageOverrides, UtcDate};

#[cfg(feature = "redis")]
macro_rules! lua {
    ($name:ident, $file:literal) => {
        static $name: std::sync::LazyLock<redis::Script> = std::sync::LazyLock::new(|| {
            redis::Script::new(include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/src/rdb/lua/",
                $file
            )))
        });
    };
}

mod facade;
#[cfg(feature = "redis")]
mod groups;
pub mod inspect;
#[cfg(feature = "memory")]
pub mod memory;
#[cfg(feature = "postgres")]
pub mod pg;
#[cfg(feature = "redis")]
pub mod rate;
#[cfg(feature = "redis")]
mod scheduler;
#[cfg(feature = "redis")]
mod worker;

pub use facade::{Cancellations, Rdb};

/// An aggregation set not deleted within this time is put back into its
/// group by the recoverer.
pub const AGGREGATION_TIMEOUT: Duration = Duration::from_secs(120);

/// Maximum number of archived tasks retained per queue.
pub const MAX_ARCHIVE_SIZE: i64 = 10_000;

/// Archived tasks older than this are pruned.
pub const ARCHIVED_EXPIRATION: Duration = Duration::from_secs(90 * 24 * 60 * 60);

/// Maximum number of scheduler enqueue events retained per entry.
pub const MAX_EVENTS: i64 = 1000;

#[cfg(feature = "redis")]
lua!(ENQUEUE, "enqueue.lua");
#[cfg(feature = "redis")]
lua!(ENQUEUE_UNIQUE, "enqueue_unique.lua");
#[cfg(feature = "redis")]
lua!(SCHEDULE, "schedule.lua");
#[cfg(feature = "redis")]
lua!(SCHEDULE_UNIQUE, "schedule_unique.lua");
#[cfg(feature = "redis")]
lua!(DEQUEUE, "dequeue.lua");
#[cfg(feature = "redis")]
lua!(DEQUEUE_BATCH, "dequeue_batch.lua");
#[cfg(feature = "redis")]
lua!(DONE, "done.lua");
#[cfg(feature = "redis")]
lua!(DONE_UNIQUE, "done_unique.lua");
#[cfg(feature = "redis")]
lua!(MARK_AS_COMPLETE, "mark_as_complete.lua");
#[cfg(feature = "redis")]
lua!(MARK_AS_COMPLETE_UNIQUE, "mark_as_complete_unique.lua");

/// How long a dequeued task belongs to its worker before it must be
/// extended by a heartbeat; after that the recoverer may take it back.
pub const LEASE_DURATION: Duration = Duration::from_secs(30);

/// Daily processed/failed counters are kept for 90 days.
#[cfg_attr(not(feature = "redis"), allow(dead_code))]
pub(crate) const STATS_TTL: Duration = Duration::from_secs(90 * 24 * 60 * 60);

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("task already exists")]
    DuplicateTask,
    #[error("task ID conflicts with another task")]
    TaskIdConflict,
    #[error("task not found")]
    NotFound,
    #[error("{0}")]
    FailedPrecondition(String),
    #[error("queue {0:?} does not exist")]
    QueueNotFound(String),
    #[error("internal error: {0}")]
    Internal(String),
    #[cfg(feature = "redis")]
    #[error("redis error: {0}")]
    Redis(redis::RedisError),
    #[error("postgres error: {0}")]
    Postgres(String),
}

#[cfg(feature = "postgres")]
impl From<tokio_postgres::Error> for Error {
    fn from(e: tokio_postgres::Error) -> Self {
        Error::Postgres(e.to_string())
    }
}

#[cfg(feature = "postgres")]
impl From<deadpool_postgres::PoolError> for Error {
    fn from(e: deadpool_postgres::PoolError) -> Self {
        Error::Postgres(e.to_string())
    }
}

#[cfg(feature = "redis")]
impl From<redis::RedisError> for Error {
    fn from(e: redis::RedisError) -> Self {
        // Scripts signal a missing task with `redis.error_reply("NOT FOUND")`.
        if e.code() == Some("NOT") {
            Error::NotFound
        } else {
            Error::Redis(e)
        }
    }
}

impl From<prost::DecodeError> for Error {
    fn from(e: prost::DecodeError) -> Self {
        Error::Internal(e.to_string())
    }
}

pub type Result<T> = std::result::Result<T, Error>;

#[cfg(feature = "redis")]
pub struct RedisRdb {
    client: redis::Client,
    conn: ConnectionManager,
}

/// redis-rs gives up on a response after 500ms by default, which fails
/// bursts of enqueues on a loaded Redis. These are go-redis's dial timeout
/// and a more forgiving response timeout.
#[cfg(feature = "redis")]
fn connection_config() -> redis::aio::ConnectionManagerConfig {
    redis::aio::ConnectionManagerConfig::new()
        .set_connection_timeout(Some(Duration::from_secs(5)))
        .set_response_timeout(Some(Duration::from_secs(10)))
}

#[cfg(feature = "redis")]
pub(crate) fn is_noscript(err: &redis::RedisError) -> bool {
    err.kind() == redis::ErrorKind::Server(redis::ServerErrorKind::NoScript)
}

/// Executes a pipeline containing one or more `EVALSHA` calls
/// (`Pipeline::invoke_script`). If Redis replies `NOSCRIPT`, loads every
/// script in `scripts` via `SCRIPT LOAD` and retries the pipeline once.
#[cfg(feature = "redis")]
pub(crate) async fn pipe_scripts<T: redis::FromRedisValue>(
    conn: &mut ConnectionManager,
    pipe: &redis::Pipeline,
    scripts: &[&Script],
) -> Result<T> {
    match pipe.query_async(conn).await {
        Ok(val) => Ok(val),
        Err(err) if is_noscript(&err) && !scripts.is_empty() => {
            for script in scripts {
                script.load_async(conn).await?;
            }
            Ok(pipe.query_async(conn).await?)
        }
        Err(err) => Err(err.into()),
    }
}

#[cfg(feature = "redis")]
impl RedisRdb {
    pub async fn connect(url: &str) -> Result<Self> {
        let client = redis::Client::open(url)?;
        let conn = ConnectionManager::new_with_config(client.clone(), connection_config()).await?;
        Ok(Self { client, conn })
    }

    pub async fn ping(&self) -> Result<()> {
        let mut conn = self.conn.clone();
        let _: String = redis::cmd("PING").query_async(&mut conn).await?;
        Ok(())
    }

    /// Registers the queue on every enqueue (not cached like Go's client,
    /// so a queue deleted with the Inspector reappears when used again;
    /// kept outside the `{qname}` Lua script for Redis Cluster) and invokes
    /// the write script in a single pipelined RTT.
    pub(super) async fn publish_and_invoke<T: redis::FromRedisValue>(
        &self,
        qname: &str,
        script: &Script,
        inv: &redis::ScriptInvocation<'_>,
    ) -> Result<T> {
        let mut pipe = redis::pipe();
        pipe.sadd(base::ALL_QUEUES, qname)
            .ignore()
            .invoke_script(inv);
        let mut conn = self.conn.clone();
        let (val,): (T,) = pipe_scripts(&mut conn, &pipe, &[script]).await?;
        Ok(val)
    }

    pub async fn enqueue(&self, msg: &TaskMessage, now_nanos: i64) -> Result<()> {
        let mut inv = ENQUEUE.prepare_invoke();
        inv.key(base::task_key(&msg.queue, &msg.id))
            .key(base::pending_key(&msg.queue))
            .arg(base::encode_message(msg))
            .arg(&msg.id)
            .arg(now_nanos);
        let n: i64 = self.publish_and_invoke(&msg.queue, &ENQUEUE, &inv).await?;
        status_to_result(n)
    }

    pub async fn enqueue_unique(
        &self,
        msg: &TaskMessage,
        ttl_secs: i64,
        now_nanos: i64,
    ) -> Result<()> {
        let mut inv = ENQUEUE_UNIQUE.prepare_invoke();
        inv.key(&msg.unique_key)
            .key(base::task_key(&msg.queue, &msg.id))
            .key(base::pending_key(&msg.queue))
            .arg(&msg.id)
            .arg(ttl_secs)
            .arg(base::encode_message(msg))
            .arg(now_nanos);
        let n: i64 = self
            .publish_and_invoke(&msg.queue, &ENQUEUE_UNIQUE, &inv)
            .await?;
        status_to_result(n)
    }

    pub async fn enqueue_keyed(
        &self,
        _msg: &TaskMessage,
        _concurrency_key: &str,
        _coalesce: Option<crate::client::CoalescePolicy>,
    ) -> Result<crate::client::TaskInfo> {
        Err(Error::FailedPrecondition(
            "concurrency_key is only supported on Postgres and memory:// backends".into(),
        ))
    }

    pub async fn list_by_concurrency_key(
        &self,
        _concurrency_key: &str,
        _queue: Option<&str>,
    ) -> Result<Vec<crate::client::TaskInfo>> {
        Err(Error::FailedPrecondition(
            "concurrency_key is only supported on Postgres and memory:// backends".into(),
        ))
    }

    pub async fn schedule(&self, msg: &TaskMessage, process_at_unix: i64) -> Result<()> {
        let mut inv = SCHEDULE.prepare_invoke();
        inv.key(base::task_key(&msg.queue, &msg.id))
            .key(base::scheduled_key(&msg.queue))
            .arg(base::encode_message(msg))
            .arg(process_at_unix)
            .arg(&msg.id)
            .arg(&msg.group_key);
        let n: i64 = self.publish_and_invoke(&msg.queue, &SCHEDULE, &inv).await?;
        status_to_result(n)
    }

    pub async fn schedule_unique(
        &self,
        msg: &TaskMessage,
        process_at_unix: i64,
        ttl_secs: i64,
    ) -> Result<()> {
        let mut inv = SCHEDULE_UNIQUE.prepare_invoke();
        inv.key(&msg.unique_key)
            .key(base::task_key(&msg.queue, &msg.id))
            .key(base::scheduled_key(&msg.queue))
            .arg(&msg.id)
            .arg(ttl_secs)
            .arg(process_at_unix)
            .arg(base::encode_message(msg))
            .arg(&msg.group_key);
        let n: i64 = self
            .publish_and_invoke(&msg.queue, &SCHEDULE_UNIQUE, &inv)
            .await?;
        status_to_result(n)
    }

    pub async fn dequeue_with_lease(
        &self,
        qnames: &[&str],
        lease: Duration,
    ) -> Result<Option<(TaskMessage, DateTime<Utc>)>> {
        let mut conn = self.conn.clone();
        for &qname in qnames {
            let lease_expires_at = Utc::now() + lease;
            let encoded: Option<Vec<u8>> = DEQUEUE
                .key(base::pending_key(qname))
                .key(base::paused_key(qname))
                .key(base::active_key(qname))
                .key(base::lease_key(qname))
                .arg(lease_expires_at.timestamp())
                .arg(base::task_key_prefix(qname))
                .invoke_async(&mut conn)
                .await?;
            if let Some(encoded) = encoded {
                return Ok(Some((decode(&encoded)?, lease_expires_at)));
            }
        }
        Ok(None)
    }

    /// Claims up to `max` pending tasks across `qnames` in priority order.
    pub async fn dequeue_batch(
        &self,
        qnames: &[&str],
        lease: Duration,
        max: usize,
    ) -> Result<Vec<(TaskMessage, DateTime<Utc>)>> {
        if qnames.is_empty() || max == 0 {
            return Ok(Vec::new());
        }
        if max == 1 {
            return Ok(self
                .dequeue_with_lease(qnames, lease)
                .await?
                .into_iter()
                .collect());
        }
        let mut conn = self.conn.clone();
        let mut out = Vec::with_capacity(max.min(64));
        for &qname in qnames {
            let remaining = max - out.len();
            if remaining == 0 {
                break;
            }
            let lease_expires_at = Utc::now() + lease;
            let encoded_list: Vec<Vec<u8>> = DEQUEUE_BATCH
                .key(base::pending_key(qname))
                .key(base::paused_key(qname))
                .key(base::active_key(qname))
                .key(base::lease_key(qname))
                .arg(lease_expires_at.timestamp())
                .arg(base::task_key_prefix(qname))
                .arg(remaining)
                .invoke_async(&mut conn)
                .await?;
            for encoded in encoded_list {
                out.push((decode(&encoded)?, lease_expires_at));
            }
        }
        Ok(out)
    }

    /// Deletes a successfully processed task (no retention) and releases
    /// its uniqueness lock.
    pub async fn done(&self, msg: &TaskMessage) -> Result<()> {
        let now = Utc::now();
        let date = UtcDate::from_datetime(now);
        let script = if msg.unique_key.is_empty() {
            &DONE
        } else {
            &DONE_UNIQUE
        };
        let mut inv = script.prepare_invoke();
        inv.key(base::active_key(&msg.queue))
            .key(base::lease_key(&msg.queue))
            .key(base::task_key(&msg.queue, &msg.id))
            .key(base::processed_key(&msg.queue, date.as_str()))
            .key(base::processed_total_key(&msg.queue));
        // Redis Cluster rejects empty key names, hence two scripts.
        if !msg.unique_key.is_empty() {
            inv.key(&msg.unique_key);
        }
        inv.arg(&msg.id).arg(stats_expire_at(now)).arg(i64::MAX);
        let mut conn = self.conn.clone();
        let _: () = inv.invoke_async(&mut conn).await?;
        Ok(())
    }

    /// Moves a successfully processed task with retention to the completed
    /// set, where the janitor deletes it once `retention` has passed.
    pub async fn mark_as_complete(&self, msg: &TaskMessage) -> Result<()> {
        let now = Utc::now();
        let date = UtcDate::from_datetime(now);
        let encoded = base::encode_message_with(
            msg,
            MessageOverrides {
                completed_at: Some(now.timestamp()),
                ..Default::default()
            },
        );
        let script = if msg.unique_key.is_empty() {
            &MARK_AS_COMPLETE
        } else {
            &MARK_AS_COMPLETE_UNIQUE
        };
        let mut inv = script.prepare_invoke();
        inv.key(base::active_key(&msg.queue))
            .key(base::lease_key(&msg.queue))
            .key(base::completed_key(&msg.queue))
            .key(base::task_key(&msg.queue, &msg.id))
            .key(base::processed_key(&msg.queue, date.as_str()))
            .key(base::processed_total_key(&msg.queue));
        if !msg.unique_key.is_empty() {
            inv.key(&msg.unique_key);
        }
        inv.arg(&msg.id)
            .arg(stats_expire_at(now))
            .arg(now.timestamp() + msg.retention)
            .arg(encoded)
            .arg(i64::MAX);
        let mut conn = self.conn.clone();
        let _: () = inv.invoke_async(&mut conn).await?;
        Ok(())
    }
}

#[cfg(any(feature = "redis", feature = "postgres"))]
pub(crate) fn decode(data: &[u8]) -> Result<TaskMessage> {
    base::decode_message(data)
        .map_err(|e| Error::Internal(format!("cannot decode task message: {e}")))
}

#[cfg(feature = "redis")]
pub(crate) fn stats_expire_at(now: DateTime<Utc>) -> i64 {
    (now + STATS_TTL).timestamp()
}

#[cfg(feature = "redis")]
fn status_to_result(n: i64) -> Result<()> {
    match n {
        1 => Ok(()),
        0 => Err(Error::TaskIdConflict),
        _ => Err(Error::DuplicateTask),
    }
}

#[cfg(all(test, feature = "redis"))]
mod tests {
    use std::collections::HashMap;
    use std::net::TcpListener;
    use std::process::{Child, Command, Stdio};
    use std::time::Duration;

    use chrono::{DateTime, Utc};
    use redis::AsyncCommands;

    use super::*;
    use crate::base::{pb, TaskMessage, TaskState};

    struct EphemeralRedis {
        child: Child,
        url: String,
    }

    impl EphemeralRedis {
        fn start() -> Option<Self> {
            let listener = TcpListener::bind("127.0.0.1:0").ok()?;
            let port = listener.local_addr().ok()?.port();
            drop(listener);

            let child = Command::new("redis-server")
                .args([
                    "--port",
                    &port.to_string(),
                    "--save",
                    "",
                    "--appendonly",
                    "no",
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .ok()?;

            Some(Self {
                child,
                url: format!("redis://127.0.0.1:{port}"),
            })
        }

        async fn connect(&self) -> RedisRdb {
            for _ in 0..50 {
                if let Ok(rdb) = RedisRdb::connect(&self.url).await {
                    if rdb.ping().await.is_ok() {
                        return rdb;
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            panic!(
                "ephemeral redis-server did not become ready at {}",
                self.url
            );
        }
    }

    impl Drop for EphemeralRedis {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    fn make_msg(queue: &str, id: &str) -> TaskMessage {
        let mut headers = HashMap::new();
        headers.insert("trace".to_string(), "abc".to_string());
        TaskMessage {
            r#type: "email:send".into(),
            payload: b"{\"k\":1}".to_vec(),
            id: id.into(),
            queue: queue.into(),
            retry: 5,
            timeout: 60,
            headers,
            ..Default::default()
        }
    }

    async fn flush_scripts(rdb: &RedisRdb) {
        let mut conn = rdb.conn.clone();
        let _: String = redis::cmd("SCRIPT")
            .arg("FLUSH")
            .query_async(&mut conn)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn redis_pipelined_scripts_batch_dequeue_and_inspect() {
        let Some(srv) = EphemeralRedis::start() else {
            return;
        };
        let rdb = srv.connect().await;

        // 1. Cold-start NOSCRIPT safety on pipelined enqueue / schedule / add_to_group.
        flush_scripts(&rdb).await;
        let now = Utc::now();
        let now_nanos = now.timestamp_nanos_opt().unwrap();
        for i in 0..4 {
            rdb.enqueue(&make_msg("q1", &format!("t{i}")), now_nanos + i)
                .await
                .unwrap();
        }
        let mut umsg = make_msg("q1", "tu1");
        umsg.unique_key = base::unique_key("q1", "email:send", Some(&umsg.payload));
        flush_scripts(&rdb).await;
        rdb.enqueue_unique(&umsg, 60, now_nanos).await.unwrap();
        assert!(matches!(
            rdb.enqueue_unique(&umsg, 60, now_nanos).await,
            Err(Error::TaskIdConflict)
        ));
        let mut umsg2 = umsg.clone();
        umsg2.id = "tu2".into();
        assert!(matches!(
            rdb.enqueue_unique(&umsg2, 60, now_nanos).await,
            Err(Error::DuplicateTask)
        ));

        flush_scripts(&rdb).await;
        rdb.enqueue(&make_msg("q2", "q2-1"), now_nanos)
            .await
            .unwrap();
        rdb.enqueue(&make_msg("q2", "q2-2"), now_nanos)
            .await
            .unwrap();
        rdb.enqueue(&make_msg("paused_q", "p1"), now_nanos)
            .await
            .unwrap();
        rdb.pause("paused_q").await.unwrap();

        // 2. dequeue_batch edge cases + cross-queue priority + paused skip.
        assert!(rdb
            .dequeue_batch(&[], LEASE_DURATION, 5)
            .await
            .unwrap()
            .is_empty());
        assert!(rdb
            .dequeue_batch(&["q1"], LEASE_DURATION, 0)
            .await
            .unwrap()
            .is_empty());

        let one = rdb
            .dequeue_batch(&["paused_q", "q1"], LEASE_DURATION, 1)
            .await
            .unwrap();
        assert_eq!(one.len(), 1);
        assert_eq!(one[0].0.id, "t0");

        let batch = rdb
            .dequeue_batch(&["paused_q", "q1", "q2"], LEASE_DURATION, 5)
            .await
            .unwrap();
        let ids: Vec<&str> = batch.iter().map(|(m, _)| m.id.as_str()).collect();
        assert_eq!(ids, vec!["t1", "t2", "t3", "tu1", "q2-1"]);

        // 3. Zero-clone mark_as_complete, retry, archive preserve payload/headers & overrides.
        let mut retained = batch[0].0.clone();
        retained.retention = 3600;
        rdb.mark_as_complete(&retained).await.unwrap();
        let comp_info = rdb.get_task_info("q1", "t1").await.unwrap();
        assert_eq!(comp_info.state, TaskState::Completed);
        assert!(comp_info.msg.completed_at > 0);
        assert_eq!(comp_info.msg.payload, b"{\"k\":1}");
        assert_eq!(
            comp_info.msg.headers.get("trace").map(String::as_str),
            Some("abc")
        );

        let retry_at = Utc::now() + Duration::from_secs(30);
        rdb.retry(&batch[1].0, retry_at, "boom", true, None)
            .await
            .unwrap();
        let retry_info = rdb.get_task_info("q1", "t2").await.unwrap();
        assert_eq!(retry_info.state, TaskState::Retry);
        assert_eq!(retry_info.msg.retried, 1);
        assert_eq!(retry_info.msg.error_msg, "boom");
        assert!(retry_info.msg.last_failed_at > 0);
        assert_eq!(retry_info.msg.payload, b"{\"k\":1}");

        rdb.archive(&batch[2].0, "fatal", None).await.unwrap();
        let arch_info = rdb.get_task_info("q1", "t3").await.unwrap();
        assert_eq!(arch_info.state, TaskState::Archived);
        assert_eq!(arch_info.msg.error_msg, "fatal");
        assert!(arch_info.msg.last_failed_at > 0);

        // 4. get_task_info: missing queue, missing task (after SCRIPT FLUSH), existing task.
        flush_scripts(&rdb).await;
        assert!(matches!(
            rdb.get_task_info("no_such_q", "x").await,
            Err(Error::QueueNotFound(_))
        ));
        flush_scripts(&rdb).await;
        assert!(matches!(
            rdb.get_task_info("q1", "missing_id").await,
            Err(Error::NotFound)
        ));
        flush_scripts(&rdb).await;
        assert_eq!(
            rdb.get_task_info("q1", "t0").await.unwrap().state,
            TaskState::Active
        );

        // 5. current_stats & historical_stats (pipelined 1 RTT + NOSCRIPT + missing queue).
        flush_scripts(&rdb).await;
        assert!(matches!(
            rdb.current_stats("no_such_q").await,
            Err(Error::QueueNotFound(_))
        ));
        flush_scripts(&rdb).await;
        let stats = rdb.current_stats("q1").await.unwrap();
        assert_eq!(stats.active, 2); // t0, tu1
        assert_eq!(stats.completed, 1);
        assert_eq!(stats.retry, 1);
        assert_eq!(stats.archived, 1);
        assert_eq!(stats.processed, 3);
        assert_eq!(stats.failed, 2);
        assert!(stats.memory_usage > 0);

        assert!(matches!(
            rdb.historical_stats("no_such_q", 2).await,
            Err(Error::QueueNotFound(_))
        ));
        assert!(matches!(
            rdb.historical_stats("q1", 0).await,
            Err(Error::FailedPrecondition(_))
        ));
        let hist = rdb.historical_stats("q1", 3).await.unwrap();
        assert_eq!(hist.len(), 3);
        assert_eq!(hist[0].processed, 3);
        assert_eq!(hist[0].failed, 2);
        assert_eq!(hist[1].processed, 0);

        // 6. list_tasks (NOSCRIPT, missing queue, group=None precedence).
        flush_scripts(&rdb).await;
        assert!(matches!(
            rdb.list_tasks("no_such_q", TaskState::Pending, None, 0, 10)
                .await,
            Err(Error::QueueNotFound(_))
        ));
        assert!(matches!(
            rdb.list_tasks("no_such_q", TaskState::Aggregating, None, 0, 10)
                .await,
            Err(Error::QueueNotFound(_))
        ));
        assert!(matches!(
            rdb.list_tasks("q1", TaskState::Aggregating, None, 0, 10)
                .await,
            Err(Error::FailedPrecondition(_))
        ));
        flush_scripts(&rdb).await;
        let pending_q2 = rdb
            .list_tasks("q2", TaskState::Pending, None, 0, 10)
            .await
            .unwrap();
        assert_eq!(pending_q2.len(), 1);
        assert_eq!(pending_q2[0].msg.id, "q2-2");
        assert!(pending_q2[0].next_process_at.is_some());

        // 7. update_task_payload fast-fail on non-scheduled + success on scheduled.
        assert!(matches!(
            rdb.update_task_payload("q2", "q2-2", b"new").await,
            Err(Error::FailedPrecondition(_))
        ));
        flush_scripts(&rdb).await;
        let future = (Utc::now() + Duration::from_secs(600)).timestamp();
        rdb.schedule(&make_msg("q2", "sched-1"), future)
            .await
            .unwrap();
        rdb.update_task_payload("q2", "sched-1", b"updated")
            .await
            .unwrap();
        assert_eq!(
            rdb.get_task_info("q2", "sched-1")
                .await
                .unwrap()
                .msg
                .payload,
            b"updated"
        );

        // 8. extend_lease with empty ids & list_lease_expired pipelined.
        rdb.extend_lease("q1", &[], LEASE_DURATION).await.unwrap();
        assert!(rdb
            .list_lease_expired(Utc::now() + Duration::from_secs(120), &[])
            .await
            .unwrap()
            .is_empty());
        flush_scripts(&rdb).await;
        let expired_one = rdb
            .list_lease_expired(Utc::now() + Duration::from_secs(120), &["q2".into()])
            .await
            .unwrap();
        assert_eq!(expired_one.len(), 1);
        assert_eq!(expired_one[0].id, "q2-1");
        let expired_two = rdb
            .list_lease_expired(
                Utc::now() + Duration::from_secs(120),
                &["q1".into(), "q2".into()],
            )
            .await
            .unwrap();
        assert_eq!(expired_two.len(), 3);

        // 9. forward_if_ready: 0 due, 1 due, and >100 due tasks.
        flush_scripts(&rdb).await;
        assert_eq!(rdb.forward_if_ready("q2").await.unwrap(), 0);
        let past = (Utc::now() - Duration::from_secs(10)).timestamp();
        for i in 0..105 {
            rdb.schedule(&make_msg("fwd", &format!("f{i}")), past)
                .await
                .unwrap();
        }
        flush_scripts(&rdb).await;
        assert_eq!(rdb.forward_if_ready("fwd").await.unwrap(), 105);

        // 10. delete_expired_completed_tasks: batch_size=0, <batch_size, >batch_size.
        assert_eq!(
            rdb.delete_expired_completed_tasks("q1", 0).await.unwrap(),
            0
        );
        let mut exp_task = make_msg("exp", "e1");
        exp_task.retention = -10;
        rdb.enqueue(&exp_task, now_nanos).await.unwrap();
        let (claimed, _) = rdb
            .dequeue_with_lease(&["exp"], LEASE_DURATION)
            .await
            .unwrap()
            .unwrap();
        rdb.mark_as_complete(&claimed).await.unwrap();
        assert_eq!(
            rdb.delete_expired_completed_tasks("exp", 10).await.unwrap(),
            1
        );

        // 11. write_server_state -> list_servers (1 and 2 servers) -> clear_server_state.
        flush_scripts(&rdb).await;
        let s1 = pb::ServerInfo {
            host: "h1".into(),
            pid: 10,
            server_id: "s1".into(),
            ..Default::default()
        };
        let w1 = pb::WorkerInfo {
            host: "h1".into(),
            pid: 10,
            server_id: "s1".into(),
            task_id: "t0".into(),
            ..Default::default()
        };
        rdb.write_server_state(&s1, &[w1], Duration::from_secs(60))
            .await
            .unwrap();
        flush_scripts(&rdb).await;
        let servers = rdb.list_servers().await.unwrap();
        assert_eq!(servers.len(), 1);
        assert_eq!(servers[0].info.server_id, "s1");
        assert_eq!(servers[0].workers.len(), 1);

        let s2 = pb::ServerInfo {
            host: "h2".into(),
            pid: 20,
            server_id: "s2".into(),
            ..Default::default()
        };
        rdb.write_server_state(&s2, &[], Duration::from_secs(60))
            .await
            .unwrap();
        let servers2 = rdb.list_servers().await.unwrap();
        assert_eq!(servers2.len(), 2);

        rdb.clear_server_state("h1", 10, "s1").await.unwrap();
        rdb.clear_server_state("h2", 20, "s2").await.unwrap();
        assert!(rdb.list_servers().await.unwrap().is_empty());

        // 12. write_scheduler_entries -> list_scheduler_entries (1 and 2) -> clear_scheduler_entries.
        flush_scripts(&rdb).await;
        let entry1 = pb::SchedulerEntry {
            id: "e1".into(),
            spec: "* * * * *".into(),
            task_type: "t".into(),
            ..Default::default()
        };
        let entry2 = pb::SchedulerEntry {
            id: "e2".into(),
            spec: "* * * * *".into(),
            task_type: "t".into(),
            ..Default::default()
        };
        rdb.write_scheduler_entries("sched-a", &[entry1], Duration::from_secs(60))
            .await
            .unwrap();
        let entries = rdb.list_scheduler_entries().await.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].id, "e1");
        rdb.write_scheduler_entries("sched-b", &[entry2], Duration::from_secs(60))
            .await
            .unwrap();
        assert_eq!(rdb.list_scheduler_entries().await.unwrap().len(), 2);
        rdb.clear_scheduler_entries("sched-a").await.unwrap();
        rdb.clear_scheduler_entries("sched-b").await.unwrap();
        assert!(rdb.list_scheduler_entries().await.unwrap().is_empty());

        // 13. add_to_group (pipelined + NOSCRIPT) and aggregation_check uses `now`.
        flush_scripts(&rdb).await;
        rdb.add_to_group(&make_msg("grp", "g1"), "mygrp", None)
            .await
            .unwrap();
        let custom_now = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        let created = rdb
            .aggregation_check(
                "grp",
                "mygrp",
                custom_now,
                "set1",
                Duration::from_secs(60),
                Duration::from_secs(60),
                1,
            )
            .await
            .unwrap();
        assert!(created);
        let mut conn = rdb.conn.clone();
        let score: f64 = conn
            .zscore(
                base::all_aggregation_sets("grp"),
                base::aggregation_set_key("grp", "mygrp", "set1"),
            )
            .await
            .unwrap();
        assert_eq!(score as i64, (custom_now + AGGREGATION_TIMEOUT).timestamp());
    }
}
