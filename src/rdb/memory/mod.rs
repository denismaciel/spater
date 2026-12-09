//! In-process backend (`memory://<name>`) for tests: the Postgres backend's
//! data model held in memory. Every client, worker and inspector in the
//! process that opens the same URL shares one store; nothing is persisted.

mod groups;
mod inspect;
mod queue;
mod rate;
mod scheduler;
mod state;
#[cfg(test)]
mod tests;
mod worker;

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard};
use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use tokio::sync::{broadcast, Notify};

use self::rate::SemaphoreState;
use self::scheduler::SchedulerState;
use self::state::{Data, Server};
use super::{Error, Result};
use crate::base::TaskState;

pub fn is_memory_url(url: &str) -> bool {
    url.starts_with("memory://")
}

static STORES: LazyLock<Mutex<HashMap<String, Arc<Store>>>> = LazyLock::new(Default::default);

/// Drops the store behind `url`, or every store; open handles keep theirs.
pub fn reset(url: Option<&str>) {
    let mut stores = STORES.lock().unwrap();
    match url {
        Some(url) => {
            stores.remove(url);
        }
        None => stores.clear(),
    }
}

/// Moves the clock of the store behind `url` forward; see [`MemoryRdb::advance`].
pub fn advance(url: &str, by: Duration) {
    MemoryRdb::open(url).advance(by);
}

struct Store {
    data: Mutex<Data>,
    servers: Mutex<BTreeMap<String, Server>>,
    scheduler: Mutex<SchedulerState>,
    semaphores: Mutex<SemaphoreState>,
    pending: Arc<Notify>,
    /// Signaled when a test advances the clock.
    advanced: Arc<Notify>,
    cancels: broadcast::Sender<String>,
}

impl Store {
    fn new() -> Self {
        Self {
            data: Mutex::default(),
            servers: Mutex::default(),
            scheduler: Mutex::default(),
            semaphores: Mutex::default(),
            pending: Arc::new(Notify::new()),
            advanced: Arc::new(Notify::new()),
            cancels: broadcast::channel(256).0,
        }
    }
}

pub struct MemoryRdb {
    store: Arc<Store>,
}

impl MemoryRdb {
    pub async fn connect(url: &str) -> Result<Self> {
        Ok(Self::open(url))
    }

    fn open(url: &str) -> Self {
        let mut stores = STORES.lock().unwrap();
        let store = if let Some(store) = stores.get(url) {
            store.clone()
        } else {
            let store = Arc::new(Store::new());
            stores.insert(url.to_string(), store.clone());
            store
        };
        Self { store }
    }

    fn data(&self) -> MutexGuard<'_, Data> {
        self.store.data.lock().unwrap()
    }

    fn servers(&self) -> MutexGuard<'_, BTreeMap<String, Server>> {
        self.store.servers.lock().unwrap()
    }

    fn scheduler(&self) -> MutexGuard<'_, SchedulerState> {
        self.store.scheduler.lock().unwrap()
    }

    fn semaphores(&self) -> MutexGuard<'_, SemaphoreState> {
        self.store.semaphores.lock().unwrap()
    }

    fn cancels(&self) -> &broadcast::Sender<String> {
        &self.store.cancels
    }

    fn wake(&self) {
        self.store.pending.notify_waiters();
        self.store.pending.notify_one();
    }

    /// Moves the store's clock forward by `by`, then does what the
    /// forwarder and janitor would do at the new time.
    pub fn advance(&self, by: Duration) {
        let mut guard = self.data();
        guard.offset += chrono::Duration::from_std(by).unwrap_or(chrono::Duration::MAX);
        let now = guard.now();
        let d = &mut *guard;
        d.unique_locks.retain(|_, l| l.expires_at > now);
        for q in d.queues.values_mut() {
            q.forward(now);
            q.expire(now, &mut d.unique_locks);
        }
        drop(guard);
        self.wake();
        self.store.advanced.notify_waiters();
        self.store.advanced.notify_one();
    }

    pub fn clock_notifier(&self) -> Arc<Notify> {
        self.store.advanced.clone()
    }

    pub async fn ping(&self) -> Result<()> {
        Ok(())
    }

    pub fn pending_notifier(&self) -> Arc<Notify> {
        self.store.pending.clone()
    }
}

fn ts(unix: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(unix, 0).single().unwrap_or_default()
}

fn nonempty(s: &str) -> Option<&str> {
    (!s.is_empty()).then_some(s)
}

fn group_required(group: Option<&str>) -> Result<&str> {
    group.ok_or_else(|| Error::FailedPrecondition("group required".into()))
}

fn unsupported(state: TaskState) -> Error {
    Error::FailedPrecondition(format!("unsupported state {}", state.as_str()))
}
