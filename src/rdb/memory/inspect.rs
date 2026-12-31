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
        let queued = q.queued.len() as i64;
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
        let size =
            pending + active + scheduled + retry + archived + completed + aggregating + queued;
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
            queued,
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

    pub async fn list_by_concurrency_key(
        &self,
        concurrency_key: &str,
        queue: Option<&str>,
    ) -> Result<Vec<TaskInfo>> {
        let d = self.data();
        let now = d.now();
        let mut entries: Vec<(u8, chrono::DateTime<Utc>, String, TaskInfo)> = Vec::new();
        for (qname, q) in &d.queues {
            if let Some(filter_q) = queue {
                if qname != filter_q {
                    continue;
                }
            }
            for t in q.tasks.values() {
                if t.concurrency_key.as_deref() != Some(concurrency_key) {
                    continue;
                }
                if !matches!(
                    t.state,
                    TaskState::Active | TaskState::Pending | TaskState::Retry | TaskState::Queued
                ) {
                    continue;
                }
                let rank = if t.state == TaskState::Queued { 1 } else { 0 };
                entries.push((
                    rank,
                    t.queued_at.unwrap_or(now),
                    t.msg.id.clone(),
                    t.info(now),
                ));
            }
        }
        entries.sort_by(|a, b| (a.0, a.1, &a.2).cmp(&(b.0, b.1, &b.2)));
        Ok(entries.into_iter().map(|(_, _, _, info)| info).collect())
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
        let key = d
            .queue(qname)?
            .tasks
            .get(id)
            .and_then(|t| t.concurrency_key.clone());
        if let Some(ref k) = key {
            if d.has_active_owner(k, Some((qname, id))) {
                return Err(Error::FailedPrecondition(
                    "another task is already active for this concurrency_key".into(),
                ));
            }
        }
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
        let (prev_state, key) = q.transition(id, |t| match t.state {
            TaskState::Active => Err(Error::FailedPrecondition(
                "cannot archive task in active state. use cancel_processing instead.".into(),
            )),
            TaskState::Archived => {
                Err(Error::FailedPrecondition("task is already archived".into()))
            }
            prev => {
                let key = t.concurrency_key.clone();
                t.make_archived(now);
                Ok((prev, key))
            }
        })?;
        let woke = matches!(prev_state, TaskState::Pending | TaskState::Retry)
            && key.as_deref().is_some_and(|k| d.promote_next_keyed(k));
        drop(d);
        if woke {
            self.wake();
        }
        Ok(())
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
        let mut promote_key: Option<String> = None;
        if let Some(t) = q.remove_task(id) {
            if t.has_unique_lock {
                release_unique_lock(&mut d.unique_locks, &t.msg.unique_key, &t.msg.id);
            }
            if matches!(t.state, TaskState::Pending | TaskState::Retry) {
                promote_key = t.concurrency_key;
            }
        }
        let woke = promote_key
            .as_deref()
            .is_some_and(|k| d.promote_next_keyed(k));
        drop(guard);
        if woke {
            self.wake();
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

    /// Moves every task in `state` (or in `group`) to pending (or queued when a
    /// keyed task already has an active owner).
    pub async fn run_all(&self, qname: &str, state: TaskState, group: Option<&str>) -> Result<i64> {
        let mut d = self.data();
        let now = d.now();
        let target = match state {
            TaskState::Pending | TaskState::Active | TaskState::Queued => {
                return Err(unsupported(state))
            }
            TaskState::Aggregating => Target::Group(group_required(group)?),
            s => Target::State(s),
        };
        let entries = d.queue_mut(qname)?.take_index(target);
        let mut n = 0i64;
        let mut woke = false;
        for (_, id) in entries {
            let key = d
                .queues
                .get(qname)
                .and_then(|q| q.tasks.get(&id))
                .and_then(|t| t.concurrency_key.clone());
            let has_other_owner = key
                .as_deref()
                .is_some_and(|k| d.has_active_owner(k, Some((qname, &id))));
            if !has_other_owner {
                if let Some(q) = d.queues.get_mut(qname) {
                    if let Some(t) = q.tasks.get_mut(&id) {
                        t.make_pending(now);
                        q.pending.insert((now, id));
                        n += 1;
                        woke = true;
                    }
                }
                continue;
            }
            let k = key.as_deref().expect("key present when has_other_owner");
            let mut floor_queued_at: Option<chrono::DateTime<Utc>> = None;
            for q_any in d.queues.values() {
                for (qts, qid) in &q_any.queued {
                    if q_any
                        .tasks
                        .get(qid)
                        .is_some_and(|t| t.concurrency_key.as_deref() == Some(k))
                    {
                        floor_queued_at = Some(floor_queued_at.map_or(*qts, |cur| cur.max(*qts)));
                    }
                }
            }
            let next_ts = match floor_queued_at {
                Some(prev) if now <= prev => prev + chrono::Duration::microseconds(1),
                _ => now,
            };
            if let Some(q) = d.queues.get_mut(qname) {
                if let Some(t) = q.tasks.get_mut(&id) {
                    t.state = TaskState::Queued;
                    t.pending_since = None;
                    t.process_at = None;
                    t.archived_at = None;
                    t.expires_at = None;
                    t.aggregation_set = None;
                    t.queued_at = Some(next_ts);
                    t.coalescable = false;
                    q.queued.insert((next_ts, id));
                    n += 1;
                }
            }
        }
        drop(d);
        if woke {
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
            TaskState::Pending | TaskState::Scheduled | TaskState::Retry | TaskState::Queued => {
                Target::State(state)
            }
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
        let mut affected_keys: Vec<String> = Vec::new();
        for (_, id) in entries {
            if let Some(t) = q.tasks.get_mut(&id) {
                if matches!(state, TaskState::Pending | TaskState::Retry) {
                    if let Some(ref k) = t.concurrency_key {
                        affected_keys.push(k.clone());
                    }
                }
                t.make_archived(now);
                q.archived.insert((now, id));
                n += 1;
            }
        }
        let mut woke = false;
        for k in affected_keys {
            woke |= d.promote_next_keyed(&k);
        }
        drop(d);
        if woke {
            self.wake();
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
        let mut affected_keys: Vec<String> = Vec::new();
        for (_, id) in entries {
            if let Some(t) = q.tasks.remove(&id) {
                q.memory_usage -= t.encoded_size;
                if t.has_unique_lock {
                    release_unique_lock(&mut d.unique_locks, &t.msg.unique_key, &t.msg.id);
                }
                if matches!(state, TaskState::Pending | TaskState::Retry) {
                    if let Some(k) = t.concurrency_key {
                        affected_keys.push(k);
                    }
                }
                deleted += 1;
            }
        }
        let mut woke = false;
        for k in affected_keys {
            woke |= d.promote_next_keyed(&k);
        }
        drop(guard);
        if woke {
            self.wake();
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
        let mut affected_keys: Vec<String> = Vec::new();
        if let Some(q) = d.queues.remove(qname) {
            for t in q.tasks.into_values() {
                if t.has_unique_lock {
                    release_unique_lock(&mut d.unique_locks, &t.msg.unique_key, &t.msg.id);
                }
                if matches!(t.state, TaskState::Pending | TaskState::Retry) {
                    if let Some(k) = t.concurrency_key {
                        affected_keys.push(k);
                    }
                }
            }
        }
        let mut woke = false;
        for k in affected_keys {
            woke |= d.promote_next_keyed(&k);
        }
        drop(guard);
        if woke {
            self.wake();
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
