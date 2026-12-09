use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{IntoPyDict, PyDict, PyList};
use pyo3::IntoPyObjectExt;

use super::aio::future_into_py;
use super::base::PyTaskMessage;
use super::{future_rdb, non_negative_secs, resolve_rdb, PyBackend};
use spater::base::TaskMessage;
use spater::engine::{
    default_retry_delay, Config, DefaultPolicy, Engine, Event, FailurePolicy, Outcome,
};

/// Calls `policy(retried, error, msg) -> (delay_seconds, is_failure)` for
/// failures the engine records without Python's help (lease recovery,
/// cancel fallback).
struct PyPolicy(Py<PyAny>);

impl FailurePolicy for PyPolicy {
    fn decide(&self, msg: &TaskMessage, err: &str) -> (Duration, bool) {
        let res = Python::attach(|py| -> PyResult<(f64, bool)> {
            let m = PyTaskMessage::from(msg.clone());
            self.0.call1(py, (msg.retried, err, m))?.extract(py)
        });
        match res {
            Ok((secs, is_failure)) => (
                Duration::try_from_secs_f64(secs.max(0.0))
                    .unwrap_or_else(|_| default_retry_delay(msg.retried)),
                is_failure,
            ),
            Err(e) => {
                log::error!(target: "spater.worker", "failure policy raised: {e}; using default");
                (default_retry_delay(msg.retried), true)
            }
        }
    }
}

struct Events(Vec<Event>);

impl<'py> IntoPyObject<'py> for Events {
    type Target = PyList;
    type Output = Bound<'py, PyList>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        let mut items = Vec::with_capacity(self.0.len());
        for ev in self.0 {
            let item = match ev {
                Event::Job {
                    exec,
                    msg,
                    deadline,
                } => (
                    pyo3::intern!(py, "job"),
                    exec,
                    PyTaskMessage::from(msg),
                    deadline,
                )
                    .into_bound_py_any(py)?,
                Event::Cancel { exec, id, reason } => {
                    (pyo3::intern!(py, "cancel"), exec, id, reason.as_str())
                        .into_bound_py_any(py)?
                }
                Event::Aggregate {
                    queue,
                    group,
                    set_id,
                    msgs,
                } => {
                    let msgs = PyList::new(py, msgs.into_iter().map(PyTaskMessage::from))?;
                    (pyo3::intern!(py, "aggregate"), queue, group, set_id, msgs)
                        .into_bound_py_any(py)?
                }
                Event::Health(err) => (pyo3::intern!(py, "health"), err).into_bound_py_any(py)?,
                Event::Closed => (pyo3::intern!(py, "closed"),).into_bound_py_any(py)?,
            };
            items.push(item);
        }
        PyList::new(py, items)
    }
}

/// The Rust worker engine. Python drives it: start it, pull events, ack
/// jobs, shut it down. See `spater.worker` for the user-facing API.
#[pyclass(name = "Engine", module = "spater._core", frozen, subclass)]
pub struct PyEngine {
    engine: Arc<Engine>,
}

#[pymethods]
impl PyEngine {
    #[new]
    #[pyo3(signature = (
        url = "redis://127.0.0.1:6379/0",
        *,
        concurrency = None,
        queues = None,
        strict_priority = false,
        task_check_interval = 1.0,
        delayed_task_check_interval = 5.0,
        shutdown_timeout = 8.0,
        health_check_interval = 15.0,
        heartbeat_interval = 5.0,
        lease_duration = 30.0,
        recoverer_interval = 60.0,
        recoverer_skew = 30.0,
        janitor_interval = 8.0,
        janitor_batch_size = 100,
        sync_interval = 5.0,
        cancel_grace = 5.0,
        group_aggregation = false,
        group_grace_period = 60.0,
        group_max_delay = 0.0,
        group_max_size = 0,
        failure_policy = None,
        pool_size = None,
        _backend = None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        py: Python<'_>,
        url: &str,
        concurrency: Option<usize>,
        queues: Option<HashMap<String, u32>>,
        strict_priority: bool,
        task_check_interval: f64,
        delayed_task_check_interval: f64,
        shutdown_timeout: f64,
        health_check_interval: f64,
        heartbeat_interval: f64,
        lease_duration: f64,
        recoverer_interval: f64,
        recoverer_skew: f64,
        janitor_interval: f64,
        janitor_batch_size: usize,
        sync_interval: f64,
        cancel_grace: f64,
        group_aggregation: bool,
        group_grace_period: f64,
        group_max_delay: f64,
        group_max_size: usize,
        failure_policy: Option<Py<PyAny>>,
        pool_size: Option<usize>,
        _backend: Option<PyRef<'_, PyBackend>>,
    ) -> PyResult<Self> {
        let mut cfg = Config::default();
        if let Some(c) = concurrency {
            if c == 0 {
                return Err(PyValueError::new_err("concurrency must be > 0"));
            }
            cfg.concurrency = c;
        }
        if let Some(q) = queues {
            let mut q: Vec<(String, u32)> = q.into_iter().filter(|(_, w)| *w > 0).collect();
            for (name, _) in &q {
                spater::base::validate_queue_name(name).map_err(PyValueError::new_err)?;
            }
            if q.is_empty() {
                q = Config::default().queues;
            }
            q.sort();
            cfg.queues = q;
        }
        cfg.strict_priority = strict_priority;
        cfg.task_check_interval = non_negative_secs(task_check_interval, "task_check_interval")?;
        cfg.delayed_task_check_interval =
            non_negative_secs(delayed_task_check_interval, "delayed_task_check_interval")?;
        cfg.shutdown_timeout = non_negative_secs(shutdown_timeout, "shutdown_timeout")?;
        cfg.health_check_interval =
            non_negative_secs(health_check_interval, "health_check_interval")?;
        cfg.heartbeat_interval = non_negative_secs(heartbeat_interval, "heartbeat_interval")?;
        cfg.lease_duration = non_negative_secs(lease_duration, "lease_duration")?;
        cfg.recoverer_interval = non_negative_secs(recoverer_interval, "recoverer_interval")?;
        cfg.recoverer_skew = non_negative_secs(recoverer_skew, "recoverer_skew")?;
        cfg.janitor_interval = non_negative_secs(janitor_interval, "janitor_interval")?;
        cfg.janitor_batch_size = janitor_batch_size.max(1);
        cfg.sync_interval = non_negative_secs(sync_interval, "sync_interval")?;
        cfg.cancel_grace = non_negative_secs(cancel_grace, "cancel_grace")?;
        cfg.group.enabled = group_aggregation;
        cfg.group.grace_period = non_negative_secs(group_grace_period, "group_grace_period")?
            .max(Duration::from_secs(1));
        cfg.group.max_delay = non_negative_secs(group_max_delay, "group_max_delay")?;
        cfg.group.max_size = group_max_size;

        let rdb = resolve_rdb(py, url, pool_size, _backend)?;
        let policy: Arc<dyn FailurePolicy> = match failure_policy {
            Some(p) => Arc::new(PyPolicy(p)),
            None => Arc::new(DefaultPolicy),
        };
        Ok(Self {
            engine: Arc::new(Engine::new(rdb, cfg, policy)),
        })
    }

    fn _astart<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let engine = self.engine.clone();
        future_rdb(py, async move { engine.start().await })
    }

    /// Resolves to a list of event tuples, or None once the engine closed.
    #[pyo3(signature = (max = 256))]
    fn _anext_events<'py>(&self, py: Python<'py>, max: usize) -> PyResult<Bound<'py, PyAny>> {
        let engine = self.engine.clone();
        future_into_py(py, async move {
            Ok(engine.next_events(max.max(1)).await.map(Events))
        })
    }

    /// Records the outcome of execution `exec` (from its "job" event); never
    /// blocks. `kind` is one of "success", "retry", "archive", "revoke".
    /// Returns False if the execution is no longer owned by this worker
    /// (e.g. its deadline already failed it).
    #[pyo3(signature = (exec, kind, *, error = "", retry_in = 0.0, is_failure = true, result = None))]
    fn ack(
        &self,
        exec: u64,
        kind: &str,
        error: &str,
        retry_in: f64,
        is_failure: bool,
        result: Option<Vec<u8>>,
    ) -> PyResult<bool> {
        let outcome = match kind {
            "success" => Outcome::Success { result },
            "revoke" => Outcome::Revoke,
            "archive" => Outcome::Archive {
                err: error.to_string(),
            },
            "retry" => {
                let delay = non_negative_secs(retry_in, "retry_in")?;
                let delta = chrono::Duration::from_std(delay)
                    .map_err(|_| PyValueError::new_err("retry_in is too large"))?;
                Outcome::Retry {
                    err: error.to_string(),
                    retry_at: Utc::now() + delta,
                    is_failure,
                }
            }
            other => return Err(PyValueError::new_err(format!("unknown ack kind {other:?}"))),
        };
        Ok(self.engine.shared.ack(exec, outcome))
    }

    fn _awrite_result<'py>(
        &self,
        py: Python<'py>,
        queue: String,
        task_id: String,
        data: Vec<u8>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let rdb = self.engine.shared.rdb.clone();
        future_rdb(py, async move {
            rdb.write_result(&queue, &task_id, &data).await?;
            Ok(data.len())
        })
    }

    /// Deletes an aggregation set after its aggregated task was enqueued.
    fn _acomplete_aggregation<'py>(
        &self,
        py: Python<'py>,
        queue: String,
        group: String,
        set_id: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let rdb = self.engine.shared.rdb.clone();
        future_rdb(py, async move {
            rdb.delete_aggregation_set(&queue, &group, &set_id).await
        })
    }

    fn stop(&self) {
        self.engine.stop();
    }

    fn _ashutdown<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let engine = self.engine.clone();
        future_into_py(py, async move {
            engine.shutdown().await;
            Ok(())
        })
    }

    #[getter]
    fn status(&self) -> &'static str {
        self.engine.shared.status().as_str()
    }

    #[getter]
    fn server_id(&self) -> &str {
        &self.engine.shared.cfg.server_id
    }

    #[getter]
    fn host(&self) -> &str {
        &self.engine.shared.cfg.host
    }

    #[getter]
    fn pid(&self) -> u32 {
        self.engine.shared.cfg.pid
    }

    #[getter]
    fn concurrency(&self) -> usize {
        self.engine.shared.cfg.concurrency
    }

    #[getter]
    fn queues<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        self.engine
            .shared
            .cfg
            .queues
            .iter()
            .map(|(name, weight)| (name.as_str(), *weight))
            .into_py_dict(py)
    }

    #[getter]
    fn active_count(&self) -> usize {
        self.engine.shared.active_count()
    }
}

/// Default asynq retry delay in seconds for `retried` previous attempts.
#[pyfunction]
fn default_retry_delay_seconds(retried: i32) -> f64 {
    default_retry_delay(retried).as_secs_f64()
}

pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyEngine>()?;
    m.add_function(wrap_pyfunction!(default_retry_delay_seconds, m)?)
}
