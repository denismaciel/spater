use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};

use super::state::{Queue, Task, UniqueLock};
use super::{nonempty, ts, MemoryRdb};
use crate::base::{TaskMessage, TaskState};
use crate::client::{merge_coalesced_message, CoalescePolicy, TaskInfo};
use crate::rdb::{Error, Result};

impl MemoryRdb {
    /// Inserts a task whose `pending_since`/`process_at` are in real time.
    pub(super) fn insert(&self, mut task: Task, unique_ttl_secs: Option<i64>) -> Result<()> {
        let mut d = self.data();
        let now = d.now();
        let offset = d.offset;
        task.pending_since = task.pending_since.map(|t| t + offset);
        task.process_at = task.process_at.map(|t| t + offset);
        if task.state == TaskState::Aggregating {
            task.grouped_at = Some(now);
        }
        if d.queues
            .get(&task.msg.queue)
            .is_some_and(|q| q.tasks.contains_key(&task.msg.id))
        {
            return Err(Error::TaskIdConflict);
        }
        let unique = unique_ttl_secs.and(nonempty(&task.msg.unique_key));
        if let (Some(key), Some(ttl)) = (unique, unique_ttl_secs) {
            if d.unique_locks.get(key).is_some_and(|l| l.expires_at > now) {
                return Err(Error::DuplicateTask);
            }
            d.unique_locks.insert(
                key.to_string(),
                UniqueLock {
                    task_id: task.msg.id.clone(),
                    expires_at: now + chrono::Duration::seconds(ttl),
                },
            );
            task.has_unique_lock = true;
        }
        let pending = task.state == TaskState::Pending;
        if let Some(q) = d.queues.get_mut(&task.msg.queue) {
            q.insert_task(task);
        } else {
            let qname = task.msg.queue.clone();
            let mut q = Queue::default();
            q.insert_task(task);
            d.queues.insert(qname, q);
        }
        drop(d);
        if pending {
            self.wake();
        }
        Ok(())
    }

    pub async fn enqueue(&self, msg: &TaskMessage, now_nanos: i64) -> Result<()> {
        self.enqueue_with(msg, now_nanos, None)
    }

    pub async fn enqueue_unique(
        &self,
        msg: &TaskMessage,
        ttl_secs: i64,
        now_nanos: i64,
    ) -> Result<()> {
        self.enqueue_with(msg, now_nanos, Some(ttl_secs))
    }

    fn enqueue_with(&self, msg: &TaskMessage, now_nanos: i64, ttl: Option<i64>) -> Result<()> {
        let mut task = Task::new(msg, TaskState::Pending);
        task.pending_since = Some(Utc.timestamp_nanos(now_nanos));
        self.insert(task, ttl)
    }

    pub async fn enqueue_keyed(
        &self,
        msg: &TaskMessage,
        concurrency_key: &str,
        coalesce: Option<CoalescePolicy>,
    ) -> Result<TaskInfo> {
        let mut d = self.data();
        let now = d.now();
        if d.queues
            .get(&msg.queue)
            .is_some_and(|q| q.tasks.contains_key(&msg.id))
        {
            return Err(Error::TaskIdConflict);
        }

        if !d.has_active_owner(concurrency_key, None) {
            let mut task = Task::new(msg, TaskState::Pending);
            task.pending_since = Some(now);
            task.concurrency_key = Some(concurrency_key.to_string());
            task.queued_at = Some(now);
            task.coalescable = false;
            let info = task.info(now);
            d.queues
                .entry(msg.queue.clone())
                .or_default()
                .insert_task(task);
            drop(d);
            self.wake();
            return Ok(info);
        }

        // Find the trailing queued task for this key across all queues.
        let mut tail: Option<(DateTime<Utc>, String, String)> = None;
        for (qname, q) in &d.queues {
            for (queued_at, id) in &q.queued {
                let Some(t) = q.tasks.get(id) else {
                    continue;
                };
                if t.concurrency_key.as_deref() != Some(concurrency_key) {
                    continue;
                }
                let candidate = (*queued_at, id.clone(), qname.clone());
                if tail
                    .as_ref()
                    .is_none_or(|best| (candidate.0, &candidate.1) > (best.0, &best.1))
                {
                    tail = Some(candidate);
                }
            }
        }

        let floor_queued_at = tail.as_ref().map(|(ts, _, _)| *ts);
        let coalescable = coalesce.is_some();

        if let (Some(policy), Some((_, tail_id, tail_queue))) = (coalesce, tail) {
            let matches_tail = d
                .queues
                .get(&tail_queue)
                .and_then(|q| q.tasks.get(&tail_id))
                .is_some_and(|t| {
                    t.coalescable && tail_queue == msg.queue && t.msg.r#type == msg.r#type
                });
            if matches_tail {
                let q = d.queues.get_mut(&tail_queue).expect("tail queue exists");
                let info = q.transition(&tail_id, |t| {
                    t.msg = merge_coalesced_message(&t.msg, msg, policy);
                    t.coalesced_count += 1;
                    Ok(t.info(now))
                })?;
                return Ok(info);
            }
        }

        let queued_at = match floor_queued_at {
            Some(prev) if now <= prev => prev + chrono::Duration::microseconds(1),
            _ => now,
        };
        let mut task = Task::new(msg, TaskState::Queued);
        task.concurrency_key = Some(concurrency_key.to_string());
        task.queued_at = Some(queued_at);
        task.coalescable = coalescable;
        let info = task.info(now);
        d.queues
            .entry(msg.queue.clone())
            .or_default()
            .insert_task(task);
        Ok(info)
    }

    pub async fn schedule(&self, msg: &TaskMessage, process_at_unix: i64) -> Result<()> {
        self.schedule_with(msg, process_at_unix, None)
    }

    pub async fn schedule_unique(
        &self,
        msg: &TaskMessage,
        process_at_unix: i64,
        ttl_secs: i64,
    ) -> Result<()> {
        self.schedule_with(msg, process_at_unix, Some(ttl_secs))
    }

    fn schedule_with(&self, msg: &TaskMessage, at: i64, ttl: Option<i64>) -> Result<()> {
        let mut task = Task::new(msg, TaskState::Scheduled);
        task.process_at = Some(ts(at));
        task.group_key = nonempty(&msg.group_key).map(str::to_string);
        self.insert(task, ttl)
    }

    pub async fn dequeue_with_lease(
        &self,
        qnames: &[&str],
        lease: Duration,
    ) -> Result<Option<(TaskMessage, DateTime<Utc>)>> {
        Ok(self.dequeue_batch(qnames, lease, 1).await?.pop())
    }

    /// Claims up to `max` of the oldest pending tasks, taking from the
    /// queues in order.
    pub async fn dequeue_batch(
        &self,
        qnames: &[&str],
        lease: Duration,
        max: usize,
    ) -> Result<Vec<(TaskMessage, DateTime<Utc>)>> {
        if max == 0 {
            return Ok(Vec::new());
        }
        let lease_expires_at = Utc::now() + lease;
        let mut d = self.data();
        let mut out = Vec::new();
        for &qname in qnames {
            let Some(q) = d.queues.get_mut(qname).filter(|q| !q.paused) else {
                continue;
            };
            while out.len() < max {
                let Some((_, id)) = q.pending.pop_first() else {
                    break;
                };
                let t = q.tasks.get_mut(&id).expect("indexed pending task missing");
                t.state = TaskState::Active;
                t.lease_expires_at = Some(lease_expires_at);
                t.pending_since = None;
                out.push((t.msg.clone(), lease_expires_at));
                q.active.insert((lease_expires_at, id));
            }
            if out.len() == max {
                break;
            }
        }
        Ok(out)
    }
}
