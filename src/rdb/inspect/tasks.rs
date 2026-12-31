//! Task read, mutation, and bulk inspection operations.

use chrono::Utc;
use redis::Value;

use super::{opt_bytes, parse, range, state_zset, timestamp_from_unix};
use crate::base::{self, TaskState};
use crate::client::TaskInfo;
use crate::rdb::{
    decode, is_noscript, pipe_scripts, Error, RedisRdb, Result, ARCHIVED_EXPIRATION,
    MAX_ARCHIVE_SIZE,
};

lua!(GET_TASK_INFO, "inspect/get_task_info.lua");
lua!(LIST_MESSAGES, "inspect/list_messages.lua");
lua!(LIST_ZSET_ENTRIES, "inspect/list_z_set_entries.lua");
lua!(RUN_TASK, "inspect/run_task.lua");
lua!(RUN_ALL, "inspect/run_all.lua");
lua!(RUN_ALL_AGGREGATING, "inspect/run_all_aggregating.lua");
lua!(ARCHIVE_TASK, "inspect/archive_task.lua");
lua!(ARCHIVE_ALL, "inspect/archive_all.lua");
lua!(ARCHIVE_ALL_PENDING, "inspect/archive_all_pending.lua");
lua!(
    ARCHIVE_ALL_AGGREGATING,
    "inspect/archive_all_aggregating.lua"
);
lua!(UPDATE_TASK_PAYLOAD, "inspect/update_task_payload.lua");
lua!(DELETE_TASK, "inspect/delete_task.lua");
lua!(DELETE_ALL, "inspect/delete_all.lua");
lua!(DELETE_ALL_PENDING, "inspect/delete_all_pending.lua");
lua!(DELETE_ALL_AGGREGATING, "inspect/delete_all_aggregating.lua");

impl RedisRdb {
    pub async fn get_task_info(&self, qname: &str, id: &str) -> Result<TaskInfo> {
        let mut inv = GET_TASK_INFO.prepare_invoke();
        inv.key(base::task_key(qname, id))
            .arg(id)
            .arg(Utc::now().timestamp())
            .arg(base::queue_key_prefix(qname));
        let mut pipe = redis::pipe();
        pipe.ignore_errors()
            .sismember(base::ALL_QUEUES, qname)
            .invoke_script(&inv);
        let mut conn = self.conn.clone();
        let (exists, res): (redis::RedisResult<bool>, redis::RedisResult<Vec<Value>>) =
            pipe.query_async(&mut conn).await?;
        if !exists? {
            return Err(Error::QueueNotFound(qname.to_string()));
        }
        let vals = match res {
            Ok(v) => v,
            Err(err) if is_noscript(&err) => {
                GET_TASK_INFO.load_async(&mut conn).await?;
                inv.invoke_async(&mut conn).await?
            }
            Err(err) => return Err(err.into()),
        };
        let [msg, state, process_at, result]: [Value; 4] = vals
            .try_into()
            .map_err(|_| Error::Internal("unexpected reply from get_task_info".into()))?;
        let msg = decode(&parse::<Vec<u8>>(msg)?)?;
        let state: String = parse(state)?;
        let state = TaskState::parse(&state)
            .ok_or_else(|| Error::Internal(format!("unknown state {state}")))?;
        let process_at: i64 = parse(process_at)?;
        Ok(TaskInfo {
            msg,
            state,
            next_process_at: (process_at != 0)
                .then(|| timestamp_from_unix(process_at))
                .transpose()?,
            result: opt_bytes(result)?,
            concurrency_key: None,
            coalesced_count: 0,
        })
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
        match state {
            TaskState::Pending | TaskState::Active => {
                let key = if state == TaskState::Pending {
                    base::pending_key(qname)
                } else {
                    base::active_key(qname)
                };
                // Lists are pushed on the left, so the oldest are at the end.
                let (start, stop) = range(page, size);
                let mut inv = LIST_MESSAGES.prepare_invoke();
                inv.key(key)
                    .arg(-stop - 1)
                    .arg(-start - 1)
                    .arg(base::task_key_prefix(qname));
                let mut pipe = redis::pipe();
                pipe.sismember(base::ALL_QUEUES, qname).invoke_script(&inv);
                let mut conn = self.conn.clone();
                let (exists, data): (bool, Vec<Value>) =
                    pipe_scripts(&mut conn, &pipe, &[&LIST_MESSAGES]).await?;
                if !exists {
                    return Err(Error::QueueNotFound(qname.to_string()));
                }
                let pending_next = (state == TaskState::Pending).then(Utc::now);
                let mut out = Vec::with_capacity(data.len() / 2);
                let mut it = data.into_iter();
                while let (Some(m), Some(r)) = (it.next(), it.next()) {
                    let Some(raw) = parse::<Option<Vec<u8>>>(m)? else {
                        continue;
                    };
                    let Ok(msg) = decode(&raw) else { continue };
                    out.push(TaskInfo {
                        msg,
                        state,
                        next_process_at: pending_next,
                        result: opt_bytes(r)?,
                        concurrency_key: None,
                        coalesced_count: 0,
                    });
                }
                out.reverse();
                Ok(out)
            }
            _ => {
                let key = match state {
                    TaskState::Scheduled => base::scheduled_key(qname),
                    TaskState::Retry => base::retry_key(qname),
                    TaskState::Archived => base::archived_key(qname),
                    TaskState::Completed => base::completed_key(qname),
                    TaskState::Aggregating => match group {
                        Some(g) => base::group_key(qname, g),
                        None => {
                            self.check_queue(qname).await?;
                            return Err(Error::FailedPrecondition(
                                "listing aggregating tasks needs a group".into(),
                            ));
                        }
                    },
                    TaskState::Queued => {
                        self.check_queue(qname).await?;
                        return Err(Error::FailedPrecondition("unsupported state queued".into()));
                    }
                    _ => unreachable!(),
                };
                let (start, stop) = range(page, size);
                let mut inv = LIST_ZSET_ENTRIES.prepare_invoke();
                inv.key(key)
                    .arg(start)
                    .arg(stop)
                    .arg(base::task_key_prefix(qname));
                let mut pipe = redis::pipe();
                pipe.sismember(base::ALL_QUEUES, qname).invoke_script(&inv);
                let mut conn = self.conn.clone();
                let (exists, data): (bool, Vec<Value>) =
                    pipe_scripts(&mut conn, &pipe, &[&LIST_ZSET_ENTRIES]).await?;
                if !exists {
                    return Err(Error::QueueNotFound(qname.to_string()));
                }
                let mut out = Vec::with_capacity(data.len() / 3);
                let mut it = data.into_iter();
                while let (Some(m), Some(score), Some(r)) = (it.next(), it.next(), it.next()) {
                    let Some(raw) = parse::<Option<Vec<u8>>>(m)? else {
                        continue;
                    };
                    let Ok(msg) = decode(&raw) else { continue };
                    let score: f64 = parse(score)?;
                    let next = matches!(state, TaskState::Scheduled | TaskState::Retry)
                        .then(|| timestamp_from_unix(score as i64))
                        .transpose()?;
                    out.push(TaskInfo {
                        msg,
                        state,
                        next_process_at: next,
                        result: opt_bytes(r)?,
                        concurrency_key: None,
                        coalesced_count: 0,
                    });
                }
                Ok(out)
            }
        }
    }

    pub async fn run_task(&self, qname: &str, id: &str) -> Result<()> {
        self.check_queue(qname).await?;
        let mut conn = self.conn.clone();
        let n: i64 = RUN_TASK
            .key(base::task_key(qname, id))
            .key(base::pending_key(qname))
            .key(base::all_groups(qname))
            .arg(id)
            .arg(base::queue_key_prefix(qname))
            .arg(base::group_key_prefix(qname))
            .invoke_async(&mut conn)
            .await?;
        match n {
            1 => Ok(()),
            0 => Err(Error::NotFound),
            -1 => Err(Error::FailedPrecondition("task is already running".into())),
            -2 => Err(Error::FailedPrecondition(
                "task is already in pending state".into(),
            )),
            n => Err(Error::Internal(format!("unexpected return value {n}"))),
        }
    }

    pub async fn archive_task(&self, qname: &str, id: &str) -> Result<()> {
        self.check_queue(qname).await?;
        let now = Utc::now();
        let mut conn = self.conn.clone();
        let n: i64 = ARCHIVE_TASK
            .key(base::task_key(qname, id))
            .key(base::archived_key(qname))
            .key(base::all_groups(qname))
            .arg(id)
            .arg(now.timestamp())
            .arg((now - ARCHIVED_EXPIRATION).timestamp())
            .arg(MAX_ARCHIVE_SIZE)
            .arg(base::queue_key_prefix(qname))
            .arg(base::group_key_prefix(qname))
            .invoke_async(&mut conn)
            .await?;
        match n {
            1 => Ok(()),
            0 => Err(Error::NotFound),
            -1 => Err(Error::FailedPrecondition("task is already archived".into())),
            -2 => Err(Error::FailedPrecondition(
                "cannot archive task in active state. use cancel_processing instead.".into(),
            )),
            n => Err(Error::Internal(format!("unexpected return value {n}"))),
        }
    }

    pub async fn delete_task(&self, qname: &str, id: &str) -> Result<()> {
        self.check_queue(qname).await?;
        let mut conn = self.conn.clone();
        let n: i64 = DELETE_TASK
            .key(base::task_key(qname, id))
            .key(base::all_groups(qname))
            .arg(id)
            .arg(base::queue_key_prefix(qname))
            .arg(base::group_key_prefix(qname))
            .invoke_async(&mut conn)
            .await?;
        match n {
            1 => Ok(()),
            0 => Err(Error::NotFound),
            -1 => Err(Error::FailedPrecondition(
                "cannot delete task in active state. use cancel_processing instead.".into(),
            )),
            n => Err(Error::Internal(format!("unexpected return value {n}"))),
        }
    }

    pub async fn update_task_payload(&self, qname: &str, id: &str, payload: &[u8]) -> Result<()> {
        let mut info = self.get_task_info(qname, id).await?;
        if info.state != TaskState::Scheduled {
            return Err(Error::FailedPrecondition(
                "cannot update task that is not in scheduled state.".into(),
            ));
        }
        info.msg.payload = payload.to_vec();
        let mut conn = self.conn.clone();
        let n: i64 = UPDATE_TASK_PAYLOAD
            .key(base::task_key(qname, id))
            .arg(base::encode_message(&info.msg))
            .invoke_async(&mut conn)
            .await?;
        match n {
            1 => Ok(()),
            0 => Err(Error::NotFound),
            _ => Err(Error::FailedPrecondition(
                "cannot update task that is not in scheduled state.".into(),
            )),
        }
    }

    /// Moves every task in `state` (or in `group`) to pending.
    pub async fn run_all(&self, qname: &str, state: TaskState, group: Option<&str>) -> Result<i64> {
        self.check_queue(qname).await?;
        let mut conn = self.conn.clone();
        if state == TaskState::Aggregating {
            let g = group.ok_or_else(|| Error::FailedPrecondition("group required".into()))?;
            return Ok(RUN_ALL_AGGREGATING
                .key(base::group_key(qname, g))
                .key(base::pending_key(qname))
                .key(base::all_groups(qname))
                .arg(base::task_key_prefix(qname))
                .arg(g)
                .invoke_async(&mut conn)
                .await?);
        }
        Ok(RUN_ALL
            .key(state_zset(qname, state)?)
            .key(base::pending_key(qname))
            .arg(base::task_key_prefix(qname))
            .invoke_async(&mut conn)
            .await?)
    }

    pub async fn archive_all(
        &self,
        qname: &str,
        state: TaskState,
        group: Option<&str>,
    ) -> Result<i64> {
        self.check_queue(qname).await?;
        let now = Utc::now();
        let cutoff = (now - ARCHIVED_EXPIRATION).timestamp();
        let mut conn = self.conn.clone();
        let (mut inv, extra) = match state {
            TaskState::Pending => {
                let mut inv = ARCHIVE_ALL_PENDING.prepare_invoke();
                inv.key(base::pending_key(qname))
                    .key(base::archived_key(qname));
                (inv, None)
            }
            TaskState::Aggregating => {
                let g = group.ok_or_else(|| Error::FailedPrecondition("group required".into()))?;
                let mut inv = ARCHIVE_ALL_AGGREGATING.prepare_invoke();
                inv.key(base::group_key(qname, g))
                    .key(base::archived_key(qname))
                    .key(base::all_groups(qname));
                (inv, Some(g.to_string()))
            }
            TaskState::Scheduled | TaskState::Retry => {
                let mut inv = ARCHIVE_ALL.prepare_invoke();
                inv.key(state_zset(qname, state)?)
                    .key(base::archived_key(qname));
                (inv, Some(qname.to_string()))
            }
            s => {
                return Err(Error::FailedPrecondition(format!(
                    "cannot archive {} tasks",
                    s.as_str()
                )))
            }
        };
        inv.arg(now.timestamp())
            .arg(cutoff)
            .arg(MAX_ARCHIVE_SIZE)
            .arg(base::task_key_prefix(qname));
        if let Some(e) = extra {
            inv.arg(e);
        }
        Ok(inv.invoke_async(&mut conn).await?)
    }

    pub async fn delete_all(
        &self,
        qname: &str,
        state: TaskState,
        group: Option<&str>,
    ) -> Result<i64> {
        self.check_queue(qname).await?;
        let mut conn = self.conn.clone();
        match state {
            TaskState::Pending => Ok(DELETE_ALL_PENDING
                .key(base::pending_key(qname))
                .arg(base::task_key_prefix(qname))
                .invoke_async(&mut conn)
                .await?),
            TaskState::Aggregating => {
                let g = group.ok_or_else(|| Error::FailedPrecondition("group required".into()))?;
                Ok(DELETE_ALL_AGGREGATING
                    .key(base::group_key(qname, g))
                    .key(base::all_groups(qname))
                    .arg(base::task_key_prefix(qname))
                    .arg(g)
                    .invoke_async(&mut conn)
                    .await?)
            }
            s => Ok(DELETE_ALL
                .key(state_zset(qname, s)?)
                .arg(base::task_key_prefix(qname))
                .arg(qname)
                .invoke_async(&mut conn)
                .await?),
        }
    }
}
