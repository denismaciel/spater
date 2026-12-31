use std::time::Duration;

use chrono::{DateTime, Utc};

use super::state::{release_unique_lock, Server};
use super::{ts, MemoryRdb};
use crate::base::{pb, TaskMessage, TaskState};
use crate::rdb::{Cancellations, Error, Result};

impl MemoryRdb {
    pub async fn done(&self, msg: &TaskMessage) -> Result<()> {
        let mut guard = self.data();
        let now = guard.now();
        let d = &mut *guard;
        let q = d.queues.get_mut(&msg.queue).ok_or(Error::NotFound)?;
        if !q.tasks.get(&msg.id).is_some_and(|t| t.is_active(None)) {
            return Err(Error::NotFound);
        }
        let mut key: Option<String> = None;
        if let Some(t) = q.remove_task(&msg.id) {
            if t.has_unique_lock {
                release_unique_lock(&mut d.unique_locks, &t.msg.unique_key, &t.msg.id);
            }
            key = t.concurrency_key;
        }
        q.record_stats(now, 1, 0);
        let woke = key.as_deref().is_some_and(|k| d.promote_next_keyed(k));
        drop(guard);
        if woke {
            self.wake();
        }
        Ok(())
    }

    pub async fn mark_as_complete(&self, msg: &TaskMessage) -> Result<()> {
        let mut guard = self.data();
        let now = guard.now();
        let d = &mut *guard;
        let q = d.queues.get_mut(&msg.queue).ok_or(Error::NotFound)?;
        let key = q.transition(&msg.id, |t| {
            if !t.is_active(None) {
                return Err(Error::NotFound);
            }
            if t.has_unique_lock {
                release_unique_lock(&mut d.unique_locks, &t.msg.unique_key, &t.msg.id);
                t.has_unique_lock = false;
            }
            let mut completed_msg = msg.clone();
            completed_msg.completed_at = now.timestamp();
            t.state = TaskState::Completed;
            t.lease_expires_at = None;
            t.expires_at = Some(ts(now.timestamp() + completed_msg.retention));
            t.msg = completed_msg;
            Ok(t.concurrency_key.clone())
        })?;
        q.record_stats(now, 1, 0);
        let woke = key.as_deref().is_some_and(|k| d.promote_next_keyed(k));
        drop(guard);
        if woke {
            self.wake();
        }
        Ok(())
    }

    /// Puts an active task back at the head of its queue.
    pub async fn requeue(&self, msg: &TaskMessage) -> Result<()> {
        let mut d = self.data();
        let now = d.now();
        let q = d.queue_mut(&msg.queue)?;
        let head = q.pending.first().map_or(now, |(since, _)| *since);
        q.transition(&msg.id, |t| {
            if !t.is_active(None) {
                return Err(Error::NotFound);
            }
            t.state = TaskState::Pending;
            t.lease_expires_at = None;
            t.pending_since = Some(head - chrono::Duration::microseconds(1));
            Ok(())
        })?;
        drop(d);
        self.wake();
        Ok(())
    }

    pub async fn retry(
        &self,
        msg: &TaskMessage,
        retry_at: DateTime<Utc>,
        err_msg: &str,
        is_failure: bool,
        lease_cutoff: Option<DateTime<Utc>>,
    ) -> Result<()> {
        let mut d = self.data();
        let now = d.now();
        let process_at = ts(retry_at.timestamp()) + d.offset;
        let q = d.queues.get_mut(&msg.queue).ok_or(Error::NotFound)?;
        q.transition(&msg.id, |t| {
            if !t.is_active(lease_cutoff) {
                return Err(Error::NotFound);
            }
            let mut modified = msg.clone();
            if is_failure {
                modified.retried += 1;
            }
            modified.error_msg = err_msg.to_string();
            modified.last_failed_at = now.timestamp();
            t.state = TaskState::Retry;
            t.msg = modified;
            t.process_at = Some(process_at);
            t.lease_expires_at = None;
            Ok(())
        })?;
        if is_failure {
            q.record_stats(now, 1, 1);
        }
        Ok(())
    }

    /// Moves an active task to the archive. The janitor trims the archive.
    pub async fn archive(
        &self,
        msg: &TaskMessage,
        err_msg: &str,
        lease_cutoff: Option<DateTime<Utc>>,
    ) -> Result<()> {
        let mut d = self.data();
        let now = d.now();
        let q = d.queues.get_mut(&msg.queue).ok_or(Error::NotFound)?;
        let key = q.transition(&msg.id, |t| {
            if !t.is_active(lease_cutoff) {
                return Err(Error::NotFound);
            }
            let mut modified = msg.clone();
            modified.error_msg = err_msg.to_string();
            modified.last_failed_at = now.timestamp();
            t.state = TaskState::Archived;
            t.msg = modified;
            t.archived_at = Some(now);
            t.lease_expires_at = None;
            t.coalescable = false;
            Ok(t.concurrency_key.clone())
        })?;
        q.record_stats(now, 1, 1);
        let woke = key.as_deref().is_some_and(|k| d.promote_next_keyed(k));
        drop(d);
        if woke {
            self.wake();
        }
        Ok(())
    }

    pub async fn forward_if_ready(&self, qname: &str) -> Result<u64> {
        let mut d = self.data();
        let (moved, woke_pending) = d.forward(qname);
        drop(d);
        if woke_pending {
            self.wake();
        }
        Ok(moved)
    }

    pub async fn extend_lease(
        &self,
        qname: &str,
        ids: &[String],
        lease: Duration,
    ) -> Result<DateTime<Utc>> {
        let expires_at = Utc::now() + lease;
        let mut d = self.data();
        if let Some(q) = d.queues.get_mut(qname) {
            for id in ids {
                q.update_lease(id, expires_at);
            }
        }
        Ok(expires_at)
    }

    pub async fn list_lease_expired(
        &self,
        cutoff: DateTime<Utc>,
        qnames: &[String],
    ) -> Result<Vec<TaskMessage>> {
        let d = self.data();
        let mut expired = Vec::new();
        for qname in qnames {
            let Some(q) = d.queues.get(qname) else {
                continue;
            };
            for (lease, id) in &q.active {
                if *lease > cutoff {
                    break;
                }
                if let Some(t) = q.tasks.get(id) {
                    expired.push(t.msg.clone());
                }
            }
        }
        Ok(expired)
    }

    /// The janitor: deletes completed tasks past their retention, trims the
    /// archive by age and size, and drops expired uniqueness locks.
    pub async fn delete_expired_completed_tasks(
        &self,
        qname: &str,
        _batch_size: usize,
    ) -> Result<u64> {
        Ok(self.data().expire(qname))
    }

    pub async fn write_result(&self, qname: &str, id: &str, data: &[u8]) -> Result<()> {
        let mut d = self.data();
        if let Some(q) = d.queues.get_mut(qname) {
            q.write_result(id, data);
        }
        Ok(())
    }

    pub async fn publish_cancelation(&self, id: &str) -> Result<()> {
        let _ = self.cancels().send(id.to_string());
        Ok(())
    }

    pub async fn subscribe_cancellations(&self) -> Result<Cancellations> {
        Ok(Cancellations::Channel(self.cancels().subscribe()))
    }

    pub async fn write_server_state(
        &self,
        info: &pb::ServerInfo,
        workers: &[pb::WorkerInfo],
        ttl: Duration,
    ) -> Result<()> {
        let key = server_key(&info.host, info.pid as u32, &info.server_id);
        let now = Utc::now();
        let server = Server {
            info: info.clone(),
            workers: workers.to_vec(),
            expires_at: now + ttl,
        };
        let mut servers = self.servers();
        servers.retain(|k, s| s.expires_at >= now || *k == key);
        servers.insert(key, server);
        Ok(())
    }

    pub async fn clear_server_state(&self, host: &str, pid: u32, server_id: &str) -> Result<()> {
        self.servers().remove(&server_key(host, pid, server_id));
        Ok(())
    }
}

fn server_key(host: &str, pid: u32, server_id: &str) -> String {
    format!("{host}:{pid}:{server_id}")
}
