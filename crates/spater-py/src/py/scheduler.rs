use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use super::client::{enqueue_options, parse_coalesce, PyTaskInfo};
use super::{future_rdb, positive_secs_f64, resolve_rdb, PyBackend, Secs};
use spater::scheduler::{PostEnqueue, Scheduler};

/// Enqueues tasks periodically. Entries are visible to asynq's Inspector
/// and asynqmon; run one scheduler per set of entries.
#[pyclass(name = "Scheduler", module = "spater._core", frozen, subclass)]
pub struct PyScheduler {
    inner: Arc<Scheduler>,
}

#[pymethods]
impl PyScheduler {
    #[new]
    #[pyo3(signature = (
        url = "redis://127.0.0.1:6379/0",
        *,
        location = "UTC",
        heartbeat_interval = 10.0,
        post_enqueue = None,
        pool_size = None,
        _backend = None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        py: Python<'_>,
        url: &str,
        location: &str,
        heartbeat_interval: f64,
        post_enqueue: Option<Py<PyAny>>,
        pool_size: Option<usize>,
        _backend: Option<PyRef<'_, PyBackend>>,
    ) -> PyResult<Self> {
        let tz = Tz::from_str(location).map_err(|e| PyValueError::new_err(e.to_string()))?;
        let heartbeat = positive_secs_f64(heartbeat_interval, "heartbeat_interval")?;
        let rdb = resolve_rdb(py, url, pool_size, _backend)?;
        let cb: Option<PostEnqueue> = post_enqueue.map(|f| {
            Arc::new(
                move |entry_id: &str, res: Result<&spater::client::TaskInfo, String>| {
                    Python::attach(|py| {
                        let (info, err) = match res {
                            Ok(i) => (Some(PyTaskInfo(i.clone())), None),
                            Err(e) => (None, Some(e)),
                        };
                        if let Err(e) = f.call1(py, (entry_id, info, err)) {
                            e.print(py);
                        }
                    })
                },
            ) as PostEnqueue
        });
        Ok(Self {
            inner: Arc::new(Scheduler::new(rdb, tz, heartbeat, cb)),
        })
    }

    #[getter]
    fn id(&self) -> &str {
        &self.inner.id
    }

    /// Registers a periodic task; returns the entry id. Options are the
    /// same as `Client.enqueue` (except process_at/process_in).
    #[pyo3(signature = (
        cronspec, task_type, payload = None, *, queue = None, max_retry = None,
        task_id = None, timeout = None, deadline = None, unique = None,
        retention = None, group = None, headers = None,
        concurrency_key = None, coalesce = None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn register(
        &self,
        cronspec: &str,
        task_type: &str,
        payload: Option<Vec<u8>>,
        queue: Option<String>,
        max_retry: Option<i32>,
        task_id: Option<String>,
        timeout: Option<Secs>,
        deadline: Option<DateTime<Utc>>,
        unique: Option<Secs>,
        retention: Option<Secs>,
        group: Option<String>,
        headers: Option<HashMap<String, String>>,
        concurrency_key: Option<String>,
        coalesce: Option<&str>,
    ) -> PyResult<String> {
        let policy = parse_coalesce(coalesce)?;
        let opts = enqueue_options(
            queue,
            max_retry,
            task_id,
            timeout,
            deadline,
            unique,
            None,
            None,
            retention,
            group,
            headers,
            concurrency_key,
            policy,
        )?;
        self.inner
            .register(cronspec, task_type, payload.unwrap_or_default(), opts)
            .map_err(PyValueError::new_err)
    }

    fn unregister(&self, entry_id: &str) -> bool {
        self.inner.unregister(entry_id)
    }

    fn _arun<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        future_rdb(py, async move { inner.run().await })
    }

    fn shutdown(&self) {
        self.inner.shutdown();
    }
}

pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyScheduler>()
}
