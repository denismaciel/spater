use std::collections::HashMap;

use chrono::{DateTime, Utc};

use super::{ts, MemoryRdb};
use crate::rdb::Result;

#[derive(Default)]
pub(super) struct SemaphoreState {
    scopes: HashMap<String, HashMap<String, DateTime<Utc>>>,
}

#[cfg(test)]
impl SemaphoreState {
    pub(super) fn is_empty(&self) -> bool {
        self.scopes.is_empty()
    }
}

impl MemoryRdb {
    pub async fn semaphore_acquire(
        &self,
        scope: &str,
        max_tokens: u32,
        deadline: DateTime<Utc>,
        task_id: &str,
    ) -> Result<bool> {
        let now = ts(Utc::now().timestamp());
        let mut sem = self.semaphores();
        if let Some(holders) = sem.scopes.get_mut(scope) {
            holders.retain(|_, expires_at| *expires_at >= now);
            let acquired = holders.len() < max_tokens as usize;
            if acquired {
                holders.insert(task_id.to_string(), ts(deadline.timestamp()));
            } else if holders.is_empty() {
                sem.scopes.remove(scope);
            }
            Ok(acquired)
        } else if max_tokens > 0 {
            let mut holders = HashMap::new();
            holders.insert(task_id.to_string(), ts(deadline.timestamp()));
            sem.scopes.insert(scope.to_string(), holders);
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub async fn semaphore_release(&self, scope: &str, task_id: &str) -> Result<bool> {
        let mut sem = self.semaphores();
        let Some(holders) = sem.scopes.get_mut(scope) else {
            return Ok(false);
        };
        let removed = holders.remove(task_id).is_some();
        if holders.is_empty() {
            sem.scopes.remove(scope);
        }
        Ok(removed)
    }
}
