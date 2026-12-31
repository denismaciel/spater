use std::collections::{BTreeMap, BTreeSet, HashMap};

use chrono::{DateTime, NaiveDate, Utc};
use prost::Message;

use crate::base::{pb, TaskMessage, TaskState};
use crate::client::TaskInfo;
use crate::rdb::{Error, Result, ARCHIVED_EXPIRATION, MAX_ARCHIVE_SIZE};

#[derive(Default)]
pub(super) struct Data {
    /// How far tests moved this store's clock ahead of real time.
    pub(super) offset: chrono::Duration,
    pub(super) queues: BTreeMap<String, Queue>,
    pub(super) unique_locks: HashMap<String, UniqueLock>,
}

pub(super) struct AggregationSet {
    pub(super) deadline: DateTime<Utc>,
    pub(super) members: BTreeSet<(DateTime<Utc>, String)>,
}

#[derive(Default)]
pub(super) struct Queue {
    pub(super) paused: bool,
    pub(super) tasks: HashMap<String, Task>,
    pub(super) pending: BTreeSet<(DateTime<Utc>, String)>,
    pub(super) active: BTreeSet<(DateTime<Utc>, String)>,
    pub(super) scheduled: BTreeSet<(DateTime<Utc>, String)>,
    pub(super) retry: BTreeSet<(DateTime<Utc>, String)>,
    pub(super) archived: BTreeSet<(DateTime<Utc>, String)>,
    pub(super) completed: BTreeSet<(DateTime<Utc>, String)>,
    pub(super) queued: BTreeSet<(DateTime<Utc>, String)>,
    /// Unclaimed `Aggregating` tasks grouped by `group_key`. Empty groups are dropped.
    pub(super) groups: BTreeMap<String, BTreeSet<(DateTime<Utc>, String)>>,
    /// `(group, set_id)` -> deadline and claimed members `(grouped_at, task_id)`.
    pub(super) aggregation_sets: HashMap<(String, String), AggregationSet>,
    /// Day -> `(processed, failed)`.
    pub(super) stats: BTreeMap<NaiveDate, (i64, i64)>,
    /// Cached sum of `msg.encoded_len() + result.len()` across all tasks in `tasks`.
    pub(super) memory_usage: i64,
}

pub(super) struct Task {
    pub(super) msg: TaskMessage,
    pub(super) state: TaskState,
    pub(super) pending_since: Option<DateTime<Utc>>,
    pub(super) process_at: Option<DateTime<Utc>>,
    pub(super) lease_expires_at: Option<DateTime<Utc>>,
    pub(super) group_key: Option<String>,
    pub(super) grouped_at: Option<DateTime<Utc>>,
    pub(super) aggregation_set: Option<String>,
    pub(super) has_unique_lock: bool,
    pub(super) result: Option<Vec<u8>>,
    pub(super) archived_at: Option<DateTime<Utc>>,
    pub(super) expires_at: Option<DateTime<Utc>>,
    pub(super) concurrency_key: Option<String>,
    pub(super) queued_at: Option<DateTime<Utc>>,
    pub(super) coalescable: bool,
    pub(super) coalesced_count: i32,
    pub(super) encoded_size: i64,
}

pub(super) struct UniqueLock {
    pub(super) task_id: String,
    pub(super) expires_at: DateTime<Utc>,
}

pub(super) struct Server {
    pub(super) info: pb::ServerInfo,
    pub(super) workers: Vec<pb::WorkerInfo>,
    pub(super) expires_at: DateTime<Utc>,
}

#[derive(Clone, Copy)]
pub(super) enum Target<'a> {
    State(TaskState),
    Group(&'a str),
}

#[derive(PartialEq, Eq)]
enum IndexLoc {
    Pending(DateTime<Utc>),
    Active(DateTime<Utc>),
    Scheduled(DateTime<Utc>),
    Retry(DateTime<Utc>),
    Archived(DateTime<Utc>),
    Completed(DateTime<Utc>),
    Queued(DateTime<Utc>),
    Group(String, DateTime<Utc>),
    AggregationSet(String, String, DateTime<Utc>),
    None,
}

impl IndexLoc {
    fn from_task(task: &Task) -> Self {
        let ts = task.index_ts();
        match task.state {
            TaskState::Pending => Self::Pending(ts),
            TaskState::Active => Self::Active(ts),
            TaskState::Scheduled => Self::Scheduled(ts),
            TaskState::Retry => Self::Retry(ts),
            TaskState::Archived => Self::Archived(ts),
            TaskState::Completed => Self::Completed(ts),
            TaskState::Queued => Self::Queued(ts),
            TaskState::Aggregating => match (&task.group_key, &task.aggregation_set) {
                (Some(group), Some(set_id)) => {
                    Self::AggregationSet(group.clone(), set_id.clone(), ts)
                }
                (Some(group), None) => Self::Group(group.clone(), ts),
                (None, _) => Self::None,
            },
        }
    }
}

fn compute_encoded_size(msg: &TaskMessage, result: Option<&Vec<u8>>) -> i64 {
    (msg.encoded_len() + result.map_or(0, Vec::len)) as i64
}

impl Task {
    pub(super) fn new(msg: &TaskMessage, state: TaskState) -> Self {
        let encoded_size = msg.encoded_len() as i64;
        Self {
            msg: msg.clone(),
            state,
            pending_since: None,
            process_at: None,
            lease_expires_at: None,
            group_key: None,
            grouped_at: None,
            aggregation_set: None,
            has_unique_lock: false,
            result: None,
            archived_at: None,
            expires_at: None,
            concurrency_key: None,
            queued_at: None,
            coalescable: false,
            coalesced_count: 0,
            encoded_size,
        }
    }

    pub(super) fn info(&self, now: DateTime<Utc>) -> TaskInfo {
        TaskInfo {
            msg: self.msg.clone(),
            state: self.state,
            next_process_at: match self.state {
                TaskState::Pending => Some(now),
                TaskState::Scheduled | TaskState::Retry => self.process_at,
                _ => None,
            },
            result: self.result.clone(),
            concurrency_key: self.concurrency_key.clone(),
            coalesced_count: self.coalesced_count,
        }
    }

    pub(super) fn make_pending(&mut self, now: DateTime<Utc>) {
        self.state = TaskState::Pending;
        self.pending_since = Some(now);
        self.process_at = None;
        self.archived_at = None;
        self.expires_at = None;
        self.aggregation_set = None;
        self.coalescable = false;
    }

    pub(super) fn make_archived(&mut self, now: DateTime<Utc>) {
        self.state = TaskState::Archived;
        self.archived_at = Some(now);
        self.pending_since = None;
        self.process_at = None;
        self.aggregation_set = None;
        self.coalescable = false;
    }

    pub(super) fn is_active(&self, lease_cutoff: Option<DateTime<Utc>>) -> bool {
        let expired = match (lease_cutoff, self.lease_expires_at) {
            (None, _) => true,
            (Some(cutoff), Some(lease)) => lease <= cutoff,
            (Some(_), None) => false,
        };
        self.state == TaskState::Active && expired
    }

    fn sort_key(&self) -> Option<DateTime<Utc>> {
        match self.state {
            TaskState::Pending => self.pending_since,
            TaskState::Active => self.lease_expires_at,
            TaskState::Scheduled | TaskState::Retry => self.process_at,
            TaskState::Archived => self.archived_at,
            TaskState::Completed => self.expires_at,
            TaskState::Queued => self.queued_at,
            TaskState::Aggregating => self.grouped_at,
        }
    }

    fn index_ts(&self) -> DateTime<Utc> {
        self.sort_key().unwrap_or_default()
    }
}

impl Queue {
    fn update_task_size(memory_usage: &mut i64, task: &mut Task) {
        let new_size = compute_encoded_size(&task.msg, task.result.as_ref());
        *memory_usage += new_size - task.encoded_size;
        task.encoded_size = new_size;
    }

    fn insert_into_index(&mut self, loc: IndexLoc, id: String) {
        match loc {
            IndexLoc::Pending(ts) => {
                self.pending.insert((ts, id));
            }
            IndexLoc::Active(ts) => {
                self.active.insert((ts, id));
            }
            IndexLoc::Scheduled(ts) => {
                self.scheduled.insert((ts, id));
            }
            IndexLoc::Retry(ts) => {
                self.retry.insert((ts, id));
            }
            IndexLoc::Archived(ts) => {
                self.archived.insert((ts, id));
            }
            IndexLoc::Completed(ts) => {
                self.completed.insert((ts, id));
            }
            IndexLoc::Queued(ts) => {
                self.queued.insert((ts, id));
            }
            IndexLoc::Group(group, ts) => {
                if let Some(members) = self.groups.get_mut(&group) {
                    members.insert((ts, id));
                } else {
                    let mut members = BTreeSet::new();
                    members.insert((ts, id));
                    self.groups.insert(group, members);
                }
            }
            IndexLoc::AggregationSet(group, set_id, ts) => {
                if let Some(set) = self.aggregation_sets.get_mut(&(group, set_id)) {
                    set.members.insert((ts, id));
                }
            }
            IndexLoc::None => {}
        }
    }

    fn remove_from_index(&mut self, loc: IndexLoc, id: &str) {
        match loc {
            IndexLoc::Pending(ts) => {
                self.pending.remove(&(ts, id.to_string()));
            }
            IndexLoc::Active(ts) => {
                self.active.remove(&(ts, id.to_string()));
            }
            IndexLoc::Scheduled(ts) => {
                self.scheduled.remove(&(ts, id.to_string()));
            }
            IndexLoc::Retry(ts) => {
                self.retry.remove(&(ts, id.to_string()));
            }
            IndexLoc::Archived(ts) => {
                self.archived.remove(&(ts, id.to_string()));
            }
            IndexLoc::Completed(ts) => {
                self.completed.remove(&(ts, id.to_string()));
            }
            IndexLoc::Queued(ts) => {
                self.queued.remove(&(ts, id.to_string()));
            }
            IndexLoc::Group(group, ts) => {
                if let Some(members) = self.groups.get_mut(&group) {
                    members.remove(&(ts, id.to_string()));
                    if members.is_empty() {
                        self.groups.remove(&group);
                    }
                }
            }
            IndexLoc::AggregationSet(group, set_id, ts) => {
                let set_key = (group, set_id);
                if let Some(set) = self.aggregation_sets.get_mut(&set_key) {
                    set.members.remove(&(ts, id.to_string()));
                    if set.members.is_empty() {
                        self.aggregation_sets.remove(&set_key);
                    }
                }
            }
            IndexLoc::None => {}
        }
    }

    pub(super) fn insert_task(&mut self, task: Task) {
        let id = task.msg.id.clone();
        self.memory_usage += task.encoded_size;
        let loc = IndexLoc::from_task(&task);
        self.insert_into_index(loc, id.clone());
        self.tasks.insert(id, task);
    }

    pub(super) fn remove_task(&mut self, id: &str) -> Option<Task> {
        let task = self.tasks.remove(id)?;
        let loc = IndexLoc::from_task(&task);
        self.remove_from_index(loc, id);
        self.memory_usage -= task.encoded_size;
        Some(task)
    }

    pub(super) fn transition<R>(
        &mut self,
        id: &str,
        f: impl FnOnce(&mut Task) -> Result<R>,
    ) -> Result<R> {
        let task = self.tasks.get_mut(id).ok_or(Error::NotFound)?;
        let old_loc = IndexLoc::from_task(task);
        let res = f(task)?;
        Self::update_task_size(&mut self.memory_usage, task);
        let new_loc = IndexLoc::from_task(task);
        if old_loc != new_loc {
            self.remove_from_index(old_loc, id);
            self.insert_into_index(new_loc, id.to_string());
        }
        Ok(res)
    }

    pub(super) fn update_lease(&mut self, id: &str, expires_at: DateTime<Utc>) {
        let Some(t) = self
            .tasks
            .get_mut(id)
            .filter(|t| t.state == TaskState::Active)
        else {
            return;
        };
        let old = t.lease_expires_at.unwrap_or_default();
        if old != expires_at {
            t.lease_expires_at = Some(expires_at);
            self.active.remove(&(old, id.to_string()));
            self.active.insert((expires_at, id.to_string()));
        }
    }

    pub(super) fn write_result(&mut self, id: &str, data: &[u8]) {
        if let Some(t) = self.tasks.get_mut(id) {
            t.result = Some(data.to_vec());
            Self::update_task_size(&mut self.memory_usage, t);
        }
    }

    pub(super) fn record_stats(&mut self, now: DateTime<Utc>, processed: i64, failed: i64) {
        let day = self.stats.entry(now.date_naive()).or_default();
        day.0 += processed;
        day.1 += failed;
    }

    pub(super) fn index_for(
        &self,
        target: Target<'_>,
    ) -> Option<&BTreeSet<(DateTime<Utc>, String)>> {
        match target {
            Target::State(TaskState::Pending) => Some(&self.pending),
            Target::State(TaskState::Active) => Some(&self.active),
            Target::State(TaskState::Scheduled) => Some(&self.scheduled),
            Target::State(TaskState::Retry) => Some(&self.retry),
            Target::State(TaskState::Archived) => Some(&self.archived),
            Target::State(TaskState::Completed) => Some(&self.completed),
            Target::State(TaskState::Queued) => Some(&self.queued),
            Target::State(TaskState::Aggregating) => None,
            Target::Group(g) => self.groups.get(g),
        }
    }

    pub(super) fn take_index(&mut self, target: Target<'_>) -> BTreeSet<(DateTime<Utc>, String)> {
        match target {
            Target::State(TaskState::Pending) => std::mem::take(&mut self.pending),
            Target::State(TaskState::Active) => std::mem::take(&mut self.active),
            Target::State(TaskState::Scheduled) => std::mem::take(&mut self.scheduled),
            Target::State(TaskState::Retry) => std::mem::take(&mut self.retry),
            Target::State(TaskState::Archived) => std::mem::take(&mut self.archived),
            Target::State(TaskState::Completed) => std::mem::take(&mut self.completed),
            Target::State(TaskState::Queued) => std::mem::take(&mut self.queued),
            Target::State(TaskState::Aggregating) => BTreeSet::new(),
            Target::Group(g) => self.groups.remove(g).unwrap_or_default(),
        }
    }

    /// Moves due scheduled and retry tasks to pending (or their group).
    /// Returns how many moved and whether any became pending.
    pub(super) fn forward(&mut self, now: DateTime<Utc>) -> (u64, bool) {
        let mut moved = 0;
        let mut woke_pending = false;
        for source in [TaskState::Scheduled, TaskState::Retry] {
            loop {
                let set = match source {
                    TaskState::Scheduled => &mut self.scheduled,
                    TaskState::Retry => &mut self.retry,
                    _ => unreachable!(),
                };
                if !set.first().is_some_and(|(at, _)| *at <= now) {
                    break;
                }
                let (_, id) = set.pop_first().expect("checked above");
                let t = self.tasks.get_mut(&id).expect("indexed due task missing");
                t.process_at = None;
                if let Some(group) = &t.group_key {
                    t.state = TaskState::Aggregating;
                    t.grouped_at = Some(now);
                    if let Some(members) = self.groups.get_mut(group) {
                        members.insert((now, id));
                    } else {
                        let mut members = BTreeSet::new();
                        members.insert((now, id));
                        self.groups.insert(group.clone(), members);
                    }
                } else {
                    t.state = TaskState::Pending;
                    t.pending_since = Some(now);
                    self.pending.insert((now, id));
                    woke_pending = true;
                }
                moved += 1;
            }
        }
        (moved, woke_pending)
    }

    /// Trims archived tasks by age and size, and deletes completed tasks past
    /// their retention (releasing their uniqueness locks). Returns how many
    /// completed tasks were deleted.
    pub(super) fn expire(
        &mut self,
        now: DateTime<Utc>,
        unique_locks: &mut HashMap<String, UniqueLock>,
    ) -> u64 {
        let too_old = now - ARCHIVED_EXPIRATION;
        while let Some((at, _)) = self.archived.first() {
            if (self.archived.len() as i64) > MAX_ARCHIVE_SIZE || *at < too_old {
                let (_, id) = self.archived.pop_first().expect("checked above");
                if let Some(t) = self.tasks.remove(&id) {
                    self.memory_usage -= t.encoded_size;
                }
            } else {
                break;
            }
        }

        let mut deleted = 0u64;
        while let Some((expires_at, _)) = self.completed.first() {
            if *expires_at <= now {
                let (_, id) = self.completed.pop_first().expect("checked above");
                if let Some(t) = self.tasks.remove(&id) {
                    self.memory_usage -= t.encoded_size;
                    if t.has_unique_lock {
                        release_unique_lock(unique_locks, &t.msg.unique_key, &t.msg.id);
                    }
                    deleted += 1;
                }
            } else {
                break;
            }
        }
        deleted
    }
}

pub(super) fn release_unique_lock(
    unique_locks: &mut HashMap<String, UniqueLock>,
    key: &str,
    id: &str,
) {
    if unique_locks.get(key).is_some_and(|l| l.task_id == id) {
        unique_locks.remove(key);
    }
}

impl Data {
    /// The store's clock, which task timestamps (due times, retention,
    /// uniqueness, grouping) follow. Leases, heartbeats and semaphores stay
    /// on real time, so advancing the clock never abandons a running task.
    pub(super) fn now(&self) -> DateTime<Utc> {
        Utc::now() + self.offset
    }

    pub(super) fn queue(&self, qname: &str) -> Result<&Queue> {
        self.queues
            .get(qname)
            .ok_or_else(|| Error::QueueNotFound(qname.to_string()))
    }

    pub(super) fn queue_mut(&mut self, qname: &str) -> Result<&mut Queue> {
        self.queues
            .get_mut(qname)
            .ok_or_else(|| Error::QueueNotFound(qname.to_string()))
    }

    /// Moves due scheduled and retry tasks to pending (or their group).
    /// Returns how many moved and whether any became pending.
    pub(super) fn forward(&mut self, qname: &str) -> (u64, bool) {
        let now = self.now();
        let Some(q) = self.queues.get_mut(qname) else {
            return (0, false);
        };
        q.forward(now)
    }

    /// The janitor's work: deletes completed tasks past their retention,
    /// trims the archive by age and size, and drops expired uniqueness locks.
    /// Returns how many completed tasks were deleted.
    pub(super) fn expire(&mut self, qname: &str) -> u64 {
        let now = self.now();
        self.unique_locks.retain(|_, l| l.expires_at > now);
        let Some(q) = self.queues.get_mut(qname) else {
            return 0;
        };
        q.expire(now, &mut self.unique_locks)
    }

    pub(super) fn has_active_owner(&self, key: &str, exclude: Option<(&str, &str)>) -> bool {
        self.queues.iter().any(|(qname, q)| {
            q.tasks.values().any(|t| {
                t.concurrency_key.as_deref() == Some(key)
                    && matches!(
                        t.state,
                        TaskState::Pending | TaskState::Active | TaskState::Retry
                    )
                    && exclude != Some((qname.as_str(), t.msg.id.as_str()))
            })
        })
    }

    /// Promotes the oldest `queued` task for `key` to `pending` if no owner remains.
    pub(super) fn promote_next_keyed(&mut self, key: &str) -> bool {
        if self.has_active_owner(key, None) {
            return false;
        }
        let mut oldest: Option<(DateTime<Utc>, String, String)> = None;
        for (qname, q) in &self.queues {
            for (queued_at, id) in &q.queued {
                let Some(t) = q.tasks.get(id) else {
                    continue;
                };
                if t.concurrency_key.as_deref() != Some(key) {
                    continue;
                }
                let candidate = (*queued_at, id.clone(), qname.clone());
                if oldest
                    .as_ref()
                    .is_none_or(|best| (candidate.0, &candidate.1) < (best.0, &best.1))
                {
                    oldest = Some(candidate);
                }
            }
        }
        let Some((_, id, qname)) = oldest else {
            return false;
        };
        let now = self.now();
        let Some(q) = self.queues.get_mut(&qname) else {
            return false;
        };
        let _ = q.transition(&id, |t| {
            t.make_pending(now);
            Ok(())
        });
        true
    }
}
