use std::collections::{BTreeMap, HashMap, VecDeque};
use std::time::Duration;

use chrono::{DateTime, Utc};

use super::MemoryRdb;
use crate::base::pb;
use crate::rdb::{Result, MAX_EVENTS};

pub(super) struct Expiring<T> {
    pub(super) value: T,
    pub(super) expires_at: DateTime<Utc>,
}

#[derive(Default)]
pub(super) struct SchedulerState {
    entries: BTreeMap<String, Expiring<Vec<pb::SchedulerEntry>>>,
    events: HashMap<String, VecDeque<(DateTime<Utc>, pb::SchedulerEnqueueEvent)>>,
}

impl MemoryRdb {
    pub async fn write_scheduler_entries(
        &self,
        scheduler_id: &str,
        entries: &[pb::SchedulerEntry],
        ttl: Duration,
    ) -> Result<()> {
        let now = Utc::now();
        let expiring = Expiring {
            value: entries.to_vec(),
            expires_at: now + ttl,
        };
        let mut s = self.scheduler();
        s.entries.retain(|_, e| e.expires_at >= now);
        if let Some(slot) = s.entries.get_mut(scheduler_id) {
            *slot = expiring;
        } else {
            s.entries.insert(scheduler_id.to_string(), expiring);
        }
        Ok(())
    }

    pub async fn clear_scheduler_entries(&self, scheduler_id: &str) -> Result<()> {
        self.scheduler().entries.remove(scheduler_id);
        Ok(())
    }

    pub async fn record_scheduler_enqueue_event(
        &self,
        entry_id: &str,
        task_id: &str,
        enqueued_at: DateTime<Utc>,
    ) -> Result<()> {
        let max_events = MAX_EVENTS as usize;
        if max_events == 0 {
            return Ok(());
        }
        let event = pb::SchedulerEnqueueEvent {
            task_id: task_id.to_string(),
            enqueue_time: Some(prost_types::Timestamp {
                seconds: enqueued_at.timestamp(),
                nanos: enqueued_at.timestamp_subsec_nanos() as i32,
            }),
        };
        let mut s = self.scheduler();
        let events = if let Some(events) = s.events.get_mut(entry_id) {
            events
        } else {
            s.events.entry(entry_id.to_string()).or_default()
        };
        if events.front().is_none_or(|(ts, _)| enqueued_at >= *ts) {
            events.push_front((enqueued_at, event));
            if events.len() > max_events {
                events.pop_back();
            }
        } else {
            let pos = events.partition_point(|(ts, _)| *ts >= enqueued_at);
            if pos < max_events {
                events.insert(pos, (enqueued_at, event));
                if events.len() > max_events {
                    events.pop_back();
                }
            }
        }
        Ok(())
    }

    pub async fn clear_scheduler_history(&self, entry_id: &str) -> Result<()> {
        self.scheduler().events.remove(entry_id);
        Ok(())
    }

    pub async fn list_scheduler_entries(&self) -> Result<Vec<pb::SchedulerEntry>> {
        let now = Utc::now();
        Ok(self
            .scheduler()
            .entries
            .values()
            .filter(|e| e.expires_at > now)
            .flat_map(|e| e.value.iter().cloned())
            .collect())
    }

    pub async fn list_scheduler_enqueue_events(
        &self,
        entry_id: &str,
        page: usize,
        size: usize,
    ) -> Result<Vec<pb::SchedulerEnqueueEvent>> {
        Ok(self
            .scheduler()
            .events
            .get(entry_id)
            .into_iter()
            .flatten()
            .skip(page.saturating_mul(size))
            .take(size)
            .map(|(_, e)| e.clone())
            .collect())
    }
}
