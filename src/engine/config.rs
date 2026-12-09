use std::time::Duration;

use crate::rdb;

#[derive(Debug, Clone)]
pub struct Config {
    pub concurrency: usize,
    pub queues: Vec<(String, u32)>,
    pub strict_priority: bool,
    pub task_check_interval: Duration,
    pub delayed_task_check_interval: Duration,
    pub shutdown_timeout: Duration,
    pub health_check_interval: Duration,
    pub heartbeat_interval: Duration,
    pub lease_duration: Duration,
    pub recoverer_interval: Duration,
    /// Only lease-expired tasks older than this are recovered (clock skew).
    pub recoverer_skew: Duration,
    pub janitor_interval: Duration,
    pub janitor_batch_size: usize,
    pub sync_interval: Duration,
    /// How long Python gets to ack a cancelled task before Rust records the
    /// failure itself.
    pub cancel_grace: Duration,
    pub group: GroupConfig,
    pub host: String,
    pub pid: u32,
    pub server_id: String,
}

#[derive(Debug, Clone)]
pub struct GroupConfig {
    pub enabled: bool,
    pub grace_period: Duration,
    pub max_delay: Duration,
    pub max_size: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            concurrency: std::thread::available_parallelism().map_or(4, |n| n.get()),
            queues: vec![(crate::base::DEFAULT_QUEUE_NAME.to_string(), 1)],
            strict_priority: false,
            task_check_interval: Duration::from_secs(1),
            delayed_task_check_interval: Duration::from_secs(5),
            shutdown_timeout: Duration::from_secs(8),
            health_check_interval: Duration::from_secs(15),
            heartbeat_interval: Duration::from_secs(5),
            lease_duration: rdb::LEASE_DURATION,
            recoverer_interval: Duration::from_secs(60),
            recoverer_skew: Duration::from_secs(30),
            janitor_interval: Duration::from_secs(8),
            janitor_batch_size: 100,
            sync_interval: Duration::from_secs(5),
            cancel_grace: Duration::from_secs(5),
            group: GroupConfig {
                enabled: false,
                grace_period: Duration::from_secs(60),
                max_delay: Duration::ZERO,
                max_size: 0,
            },
            host: gethostname::gethostname().to_string_lossy().into_owned(),
            pid: std::process::id(),
            server_id: uuid::Uuid::new_v4().to_string(),
        }
    }
}
