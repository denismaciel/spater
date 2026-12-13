use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;

use crate::runtime;
use spater::rdb::{self, Rdb};

mod aio;
mod base;
mod broker;
mod client;
mod engine;
mod errors;
mod flow;
mod inspector;
mod rate;
mod scheduler;

/// A duration argument: `datetime.timedelta` or a number of seconds.
pub(crate) struct Secs(pub Duration);

impl<'a, 'py> FromPyObject<'a, 'py> for Secs {
    type Error = PyErr;

    fn extract(obj: Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
        if let Ok(d) = obj.extract::<Duration>() {
            return Ok(Secs(d));
        }
        let secs: f64 = obj
            .extract()
            .map_err(|_| PyTypeError::new_err("expected a timedelta or a number of seconds"))?;
        non_negative_secs(secs, "duration").map(Secs)
    }
}

pub(crate) fn non_negative_secs(v: f64, name: &str) -> PyResult<Duration> {
    Duration::try_from_secs_f64(v)
        .map_err(|_| PyValueError::new_err(format!("{name} must be >= 0")))
}

pub(crate) fn positive_secs_f64(v: f64, name: &str) -> PyResult<Duration> {
    Duration::try_from_secs_f64(v)
        .ok()
        .filter(|d| !d.is_zero())
        .ok_or_else(|| PyValueError::new_err(format!("{name} must be > 0")))
}

pub(crate) fn positive_ts(secs: i64) -> Option<DateTime<Utc>> {
    (secs > 0)
        .then(|| DateTime::from_timestamp(secs, 0))
        .flatten()
}

pub(crate) fn block_rdb<F, T>(py: Python<'_>, fut: F) -> PyResult<T>
where
    F: Future<Output = rdb::Result<T>> + Send,
    T: Send,
{
    runtime::block_on(py, fut).map_err(errors::rdb_err)
}

pub(crate) fn future_rdb<'py, F, T>(py: Python<'py>, fut: F) -> PyResult<Bound<'py, PyAny>>
where
    F: Future<Output = rdb::Result<T>> + Send + 'static,
    T: for<'a> IntoPyObject<'a> + Send + 'static,
{
    aio::future_into_py(py, async move { fut.await.map_err(errors::rdb_err) })
}

/// Shared storage handle reused across Client, Inspector, Engine and Scheduler.
#[pyclass(name = "Backend", module = "spater._core", frozen)]
pub struct PyBackend {
    pub(crate) rdb: Arc<Rdb>,
}

#[pymethods]
impl PyBackend {
    #[new]
    #[pyo3(signature = (url = "redis://127.0.0.1:6379/0", *, pool_size = None))]
    fn new(py: Python<'_>, url: &str, pool_size: Option<usize>) -> PyResult<Self> {
        let rdb = connect_rdb(py, url, pool_size)?;
        Ok(Self { rdb })
    }
}

pub(crate) fn connect_rdb(
    py: Python<'_>,
    url: &str,
    pool_size: Option<usize>,
) -> PyResult<Arc<Rdb>> {
    if pool_size == Some(0) {
        return Err(PyValueError::new_err("pool_size must be > 0"));
    }
    let rdb = block_rdb(py, Rdb::connect_with_pool_size(url, pool_size))?;
    Ok(Arc::new(rdb))
}

pub(crate) fn resolve_rdb(
    py: Python<'_>,
    url: &str,
    pool_size: Option<usize>,
    backend: Option<PyRef<'_, PyBackend>>,
) -> PyResult<Arc<Rdb>> {
    match backend {
        Some(b) if pool_size != Some(0) => Ok(b.rdb.clone()),
        _ => connect_rdb(py, url, pool_size),
    }
}

pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyBackend>()?;
    m.add_class::<flow::Store>()?;
    m.add_class::<flow::Transaction>()?;
    engine::register(m)?;
    errors::register(m)?;
    base::register(m)?;
    client::register(m)?;
    broker::register(m)?;
    inspector::register(m)?;
    scheduler::register(m)?;
    rate::register(m)?;
    Ok(())
}
