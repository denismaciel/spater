use std::collections::BTreeSet;
use std::time::Duration;

use chrono::{DateTime, Utc};

use super::state::{AggregationSet, Task};
use super::MemoryRdb;
use crate::base::{TaskMessage, TaskState};
use crate::rdb::{Result, AGGREGATION_TIMEOUT};

impl MemoryRdb {
    pub async fn add_to_group(
        &self,
        msg: &TaskMessage,
        group: &str,
        unique_ttl_secs: Option<i64>,
    ) -> Result<()> {
        let mut task = Task::new(msg, TaskState::Aggregating);
        task.group_key = Some(group.to_string());
        self.insert(task, unique_ttl_secs)
    }

    pub async fn list_groups(&self, qname: &str) -> Result<Vec<String>> {
        let d = self.data();
        Ok(d.queues
            .get(qname)
            .map(|q| q.groups.keys().cloned().collect())
            .unwrap_or_default())
    }

    /// A set is created when the group is full, its oldest task waited
    /// `max_delay`, or nothing joined it for `grace_period`.
    #[allow(clippy::too_many_arguments)]
    pub async fn aggregation_check(
        &self,
        qname: &str,
        group: &str,
        _now: DateTime<Utc>,
        set_id: &str,
        grace_period: Duration,
        max_delay: Duration,
        max_size: usize,
    ) -> Result<bool> {
        let mut d = self.data();
        let now = d.now();
        let Some(q) = d.queues.get_mut(qname) else {
            return Ok(false);
        };
        let Some(members) = q.groups.get_mut(group) else {
            return Ok(false);
        };
        let (Some((oldest, _)), Some((latest, _))) = (members.first(), members.last()) else {
            return Ok(false);
        };
        let ready = (max_size != 0 && members.len() >= max_size)
            || (!max_delay.is_zero() && *oldest <= now - max_delay)
            || *latest <= now - grace_period;
        if !ready {
            return Ok(false);
        }
        let take = if max_size == 0 {
            members.len()
        } else {
            max_size.min(members.len())
        };
        let mut claimed = BTreeSet::new();
        for _ in 0..take {
            let (ts, id) = members.pop_first().expect("bounded by members.len()");
            let t = q
                .tasks
                .get_mut(&id)
                .expect("indexed aggregating task missing");
            t.aggregation_set = Some(set_id.to_string());
            claimed.insert((ts, id));
        }
        if members.is_empty() {
            q.groups.remove(group);
        }
        let deadline = Utc::now() + AGGREGATION_TIMEOUT;
        q.aggregation_sets
            .entry((group.to_string(), set_id.to_string()))
            .and_modify(|set| {
                set.deadline = deadline;
                set.members.extend(claimed.iter().cloned());
            })
            .or_insert(AggregationSet {
                deadline,
                members: claimed,
            });
        Ok(true)
    }

    pub async fn read_aggregation_set(
        &self,
        qname: &str,
        group: &str,
        set_id: &str,
    ) -> Result<Vec<TaskMessage>> {
        let d = self.data();
        let Some(q) = d.queues.get(qname) else {
            return Ok(Vec::new());
        };
        let Some(set) = q
            .aggregation_sets
            .get(&(group.to_string(), set_id.to_string()))
        else {
            return Ok(Vec::new());
        };
        Ok(set
            .members
            .iter()
            .filter_map(|(_, id)| q.tasks.get(id).map(|t| t.msg.clone()))
            .collect())
    }

    pub async fn delete_aggregation_set(
        &self,
        qname: &str,
        group: &str,
        set_id: &str,
    ) -> Result<()> {
        let mut d = self.data();
        if let Some(q) = d.queues.get_mut(qname) {
            if let Some(set) = q
                .aggregation_sets
                .remove(&(group.to_string(), set_id.to_string()))
            {
                for (_, id) in set.members {
                    if let Some(t) = q.tasks.remove(&id) {
                        q.memory_usage -= t.encoded_size;
                    }
                }
            }
        }
        Ok(())
    }

    pub async fn reclaim_stale_aggregation_sets(&self, qname: &str) -> Result<()> {
        let now = Utc::now();
        let mut d = self.data();
        if let Some(q) = d.queues.get_mut(qname) {
            let stale: Vec<(String, String)> = q
                .aggregation_sets
                .iter()
                .filter(|(_, set)| set.deadline <= now)
                .map(|(k, _)| k.clone())
                .collect();
            for key in stale {
                let Some(set) = q.aggregation_sets.remove(&key) else {
                    continue;
                };
                let (group, set_id) = key;
                let mut reclaimed = Vec::new();
                for (ts, id) in set.members {
                    if let Some(t) = q.tasks.get_mut(&id).filter(|t| {
                        t.state == TaskState::Aggregating
                            && t.aggregation_set.as_deref() == Some(set_id.as_str())
                    }) {
                        t.aggregation_set = None;
                        reclaimed.push((ts, id));
                    }
                }
                if !reclaimed.is_empty() {
                    if let Some(members) = q.groups.get_mut(&group) {
                        members.extend(reclaimed);
                    } else {
                        q.groups.insert(group, reclaimed.into_iter().collect());
                    }
                }
            }
        }
        Ok(())
    }
}
