use std::sync::Arc;

use chrono::{DateTime, Utc};
use pyo3::prelude::*;

use super::base::PyTaskMessage;
use super::{block_rdb, connect_rdb, non_negative_secs};
use spater::base::TaskMessage;
use spater::rdb::{Rdb, LEASE_DURATION};

/// Low-level access to the task state transitions the worker performs.
/// Not part of the public API; used by tests and for exploring.
#[pyclass(name = "Broker", module = "spater._core", frozen)]
pub struct PyBroker {
    rdb: Arc<Rdb>,
}

#[pymethods]
impl PyBroker {
    #[new]
    #[pyo3(signature = (url = "redis://127.0.0.1:6379/0"))]
    fn new(py: Python<'_>, url: &str) -> PyResult<Self> {
        let rdb = connect_rdb(py, url, None)?;
        Ok(Self { rdb })
    }

    /// Returns `(message, lease_expires_at)` from the first non-paused,
    /// non-empty queue, or None. `lease` is in seconds.
    #[pyo3(signature = (*queues, lease = None))]
    fn dequeue(
        &self,
        py: Python<'_>,
        queues: Vec<String>,
        lease: Option<f64>,
    ) -> PyResult<Option<(PyTaskMessage, DateTime<Utc>)>> {
        let lease = match lease {
            Some(secs) => non_negative_secs(secs, "lease")?,
            None => LEASE_DURATION,
        };
        let qrefs: Vec<&str> = queues.iter().map(String::as_str).collect();
        let res = block_rdb(py, self.rdb.dequeue_with_lease(&qrefs, lease))?;
        Ok(res.map(|(msg, lease)| (msg.into(), lease)))
    }

    fn done(&self, py: Python<'_>, msg: PyRef<'_, PyTaskMessage>) -> PyResult<()> {
        let msg: TaskMessage = msg.message();
        block_rdb(py, self.rdb.done(&msg))
    }

    fn mark_as_complete(&self, py: Python<'_>, msg: PyRef<'_, PyTaskMessage>) -> PyResult<()> {
        let msg: TaskMessage = msg.message();
        block_rdb(py, self.rdb.mark_as_complete(&msg))
    }
}

pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyBroker>()
}
