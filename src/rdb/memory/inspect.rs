use chrono::Utc;

use super::state::{release_unique_lock, Queue, Target};
use super::{group_required, unsupported, MemoryRdb};
use crate::base::TaskState;
use crate::client::TaskInfo;
use crate::rdb::inspect::{DailyStats, QueueStats, ServerDetail};
use crate::rdb::{Error, Result};

impl MemoryRdb {
    pub async fn all_queues(&self) -> Result<Vec<String>> {
        Ok(self.data().queues.keys().cloned().collect())
    }

    pub async fn current_stats(&self, qname: &str) -> Result<QueueStats> {
        let d = self.data();
        let now = d.now();
        let q = d.queue(qname)?;
        let pending = q.pending.len() as i64;
        let active = q.active.len() as i64;
        let scheduled = q.scheduled.len() as i64;
        let retry = q.retry.len() as i64;
        let archived = q.archived.len() as i64;
        let completed = q.completed.len() as i64;
        let aggregating: i64 = q.groups.values().map(|g| g.len() as i64).sum();
        let groups = q.groups.len() as i64;
        let latency = q
            .pending
            .first()
            .and_then(|(since, _)| (now - *since).to_std().ok())
            .unwrap_or_default();
        let (processed, failed) = q.stats.get(&now.date_naive()).copied().unwrap_or_default();
        let processed_total = q.stats.values().map(|day| day.0).sum();
        let failed_total = q.stats.values().map(|day| day.1).sum();
        let size = pending + active + scheduled + retry + archived + completed + aggregating;
        Ok(QueueStats {
            queue: qname.to_string(),
            memory_usage: q.memory_usage,
            latency,
            size,
            groups,
            pending,
            active,
            scheduled,
            retry,
            archived,
            completed,
            aggregating,
            processed,
            failed,
            processed_total,
            failed_total,
            paused: q.paused,
            timestamp: now,
        })
    }

    pub async fn historical_stats(&self, qname: &str, days: usize) -> Result<Vec<DailyStats>> {
        if days < 1 {
            return Err(Error::FailedPrecondition(
                "the number of days must be positive".into(),
            ));
        }
        let d = self.data();
        let now = d.now();
        let q = d.queue(qname)?;
        Ok((0..days)
            .map(|i| {
                let date = now - chrono::Duration::days(i as i64);
                let (processed, failed) =
                    q.stats.get(&date.date_naive()).copied().unwrap_or_default();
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
        let d = self.data();
        let now = d.now();
        d.queue(qname)?
            .tasks
            .get(id)
            .map(|t| t.info(now))
            .ok_or(Error::NotFound)
    }

    pub async fn group_stats(&self, qname: &str) -> Result<Vec<(String, i64)>> {
        let d = self.data();
        Ok(d.queues
            .get(qname)
            .map(|q| {
                q.groups
                    .iter()
                    .map(|(g, members)| (g.clone(), members.len() as i64))
                    .collect()
            })
            .unwrap_or_default())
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
        let d = self.data();
        let now = d.now();
        let q = d.queue(qname)?;
        let target = match state {
            TaskState::Aggregating => Target::Group(group.ok_or_else(|| {
                Error::FailedPrecondition("listing aggregating tasks needs a group".into())
            })?),
            s => Target::State(s),
        };
        let Some(index) = q.index_for(target) else {
            return Ok(Vec::new());
        };
        Ok(index
            .iter()
            .skip(page.saturating_mul(size))
            .take(size)
            .filter_map(|(_, id)| q.tasks.get(id).map(|t| t.info(now)))
            .collect())
    }

    pub async fn run_task(&self, qname: &str, id: &str) -> Result<()> {
        let mut d = self.data();
        let now = d.now();
        let q = d.queue_mut(qname)?;
        q.transition(id, |t| match t.state {
            TaskState::Active => Err(Error::FailedPrecondition("task is already running".into())),
            TaskState::Pending => Err(Error::FailedPrecondition(
                "task is already in pending state".into(),
            )),
            _ => {
                t.make_pending(now);
                Ok(())
            }
        })?;
        drop(d);
        self.wake();
        Ok(())
    }

    pub async fn archive_task(&self, qname: &str, id: &str) -> Result<()> {
        let mut d = self.data();
        let now = d.now();
        let q = d.queue_mut(qname)?;
        q.transition(id, |t| match t.state {
            TaskState::Active => Err(Error::FailedPrecondition(
                "cannot archive task in active state. use cancel_processing instead.".into(),
            )),
            TaskState::Archived => {
                Err(Error::FailedPrecondition("task is already archived".into()))
            }
            _ => {
                t.make_archived(now);
                Ok(())
            }
        })
    }

    pub async fn delete_task(&self, qname: &str, id: &str) -> Result<()> {
        let mut guard = self.data();
        let d = &mut *guard;
        let q = d.queue_mut(qname)?;
        match q.tasks.get(id) {
            None => return Err(Error::NotFound),
            Some(t) if t.state == TaskState::Active => {
                return Err(Error::FailedPrecondition(
                    "cannot delete task in active state. use cancel_processing instead.".into(),
                ));
            }
            Some(_) => {}
        }
        if let Some(t) = q.remove_task(id) {
            if t.has_unique_lock {
                release_unique_lock(&mut d.unique_locks, &t.msg.unique_key, &t.msg.id);
            }
        }
        Ok(())
    }

    pub async fn update_task_payload(&self, qname: &str, id: &str, payload: &[u8]) -> Result<()> {
        let mut d = self.data();
        let q = d.queue_mut(qname)?;
        q.transition(id, |t| {
            if t.state != TaskState::Scheduled {
                return Err(Error::FailedPrecondition(
                    "cannot update task that is not in scheduled state.".into(),
                ));
            }
            t.msg.payload = payload.to_vec();
            Ok(())
        })
    }

    /// Moves every task in `state` (or in `group`) to pending.
    pub async fn run_all(&self, qname: &str, state: TaskState, group: Option<&str>) -> Result<i64> {
        let mut d = self.data();
        let now = d.now();
        let q = d.queue_mut(qname)?;
        let target = match state {
            TaskState::Pending | TaskState::Active => return Err(unsupported(state)),
            TaskState::Aggregating => Target::Group(group_required(group)?),
            s => Target::State(s),
        };
        let entries = q.take_index(target);
        let mut n = 0i64;
        for (_, id) in entries {
            if let Some(t) = q.tasks.get_mut(&id) {
                t.make_pending(now);
                q.pending.insert((now, id));
                n += 1;
            }
        }
        drop(d);
        if n > 0 {
            self.wake();
        }
        Ok(n)
    }

    pub async fn archive_all(
        &self,
        qname: &str,
        state: TaskState,
        group: Option<&str>,
    ) -> Result<i64> {
        let mut d = self.data();
        let now = d.now();
        let q = d.queue_mut(qname)?;
        let target = match state {
            TaskState::Pending | TaskState::Scheduled | TaskState::Retry => Target::State(state),
            TaskState::Aggregating => Target::Group(group_required(group)?),
            s => {
                return Err(Error::FailedPrecondition(format!(
                    "cannot archive {} tasks",
                    s.as_str()
                )));
            }
        };
        let entries = q.take_index(target);
        let mut n = 0i64;
        for (_, id) in entries {
            if let Some(t) = q.tasks.get_mut(&id) {
                t.make_archived(now);
                q.archived.insert((now, id));
                n += 1;
            }
        }
        Ok(n)
    }

    pub async fn delete_all(
        &self,
        qname: &str,
        state: TaskState,
        group: Option<&str>,
    ) -> Result<i64> {
        let mut guard = self.data();
        let d = &mut *guard;
        let q = d
            .queues
            .get_mut(qname)
            .ok_or_else(|| Error::QueueNotFound(qname.to_string()))?;
        let target = match state {
            TaskState::Active => return Err(unsupported(state)),
            TaskState::Aggregating => Target::Group(group_required(group)?),
            s => Target::State(s),
        };
        let entries = q.take_index(target);
        let mut deleted = 0i64;
        for (_, id) in entries {
            if let Some(t) = q.tasks.remove(&id) {
                q.memory_usage -= t.encoded_size;
                if t.has_unique_lock {
                    release_unique_lock(&mut d.unique_locks, &t.msg.unique_key, &t.msg.id);
                }
                deleted += 1;
            }
        }
        Ok(deleted)
    }

    /// Removes a queue. Without `force` the queue must be empty; active
    /// tasks always block removal.
    pub async fn remove_queue(&self, qname: &str, force: bool) -> Result<()> {
        let mut guard = self.data();
        let d = &mut *guard;
        {
            let q = d.queue(qname)?;
            if !force && !q.tasks.is_empty() {
                return Err(Error::FailedPrecondition(format!(
                    "queue {qname:?} is not empty"
                )));
            }
            if !q.active.is_empty() {
                return Err(Error::FailedPrecondition(
                    "cannot remove queue with active tasks".into(),
                ));
            }
        }
        if let Some(q) = d.queues.remove(qname) {
            for t in q.tasks.into_values() {
                if t.has_unique_lock {
                    release_unique_lock(&mut d.unique_locks, &t.msg.unique_key, &t.msg.id);
                }
            }
        }
        Ok(())
    }

    pub async fn pause(&self, qname: &str) -> Result<()> {
        let mut d = self.data();
        if let Some(q) = d.queues.get_mut(qname) {
            if q.paused {
                return Err(Error::FailedPrecondition(format!(
                    "queue {qname:?} is already paused"
                )));
            }
            q.paused = true;
        } else {
            d.queues.insert(
                qname.to_string(),
                Queue {
                    paused: true,
                    ..Default::default()
                },
            );
        }
        Ok(())
    }

    pub async fn unpause(&self, qname: &str) -> Result<()> {
        let mut d = self.data();
        match d.queues.get_mut(qname).filter(|q| q.paused) {
            Some(q) => {
                q.paused = false;
                drop(d);
                self.wake();
                Ok(())
            }
            None => Err(Error::FailedPrecondition(format!(
                "queue {qname:?} is not paused"
            ))),
        }
    }

    pub async fn list_servers(&self) -> Result<Vec<ServerDetail>> {
        let now = Utc::now();
        Ok(self
            .servers()
            .values()
            .filter(|s| s.expires_at > now)
            .map(|s| ServerDetail {
                info: s.info.clone(),
                workers: s.workers.clone(),
            })
            .collect())
    }
}
