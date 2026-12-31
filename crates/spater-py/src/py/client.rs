use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyType;

use super::aio::future_into_py;
use super::errors::rdb_err;
use super::{block_rdb, future_rdb, non_negative_secs, positive_ts, resolve_rdb, PyBackend, Secs};
use crate::runtime;
use spater::client::{self, CoalescePolicy, EnqueueOptions, TaskInfo};
use spater::postgres::{self, ParamStyle};
use spater::rdb::Rdb;

fn client_err(e: client::Error) -> PyErr {
    match e {
        client::Error::InvalidArgument(msg) => PyValueError::new_err(msg),
        client::Error::Rdb(e) => rdb_err(e),
    }
}

#[pyclass(name = "TaskInfo", module = "spater._core", frozen)]
pub struct PyTaskInfo(pub(crate) TaskInfo);

#[pymethods]
impl PyTaskInfo {
    #[getter]
    fn id(&self) -> &str {
        &self.0.msg.id
    }
    #[getter]
    fn queue(&self) -> &str {
        &self.0.msg.queue
    }
    #[getter]
    fn r#type(&self) -> &str {
        &self.0.msg.r#type
    }
    #[getter]
    fn payload(&self) -> &[u8] {
        &self.0.msg.payload
    }
    #[getter]
    fn headers(&self) -> &HashMap<String, String> {
        &self.0.msg.headers
    }
    #[getter]
    fn state(&self) -> &'static str {
        self.0.state.as_str()
    }
    #[getter]
    fn max_retry(&self) -> i32 {
        self.0.msg.retry
    }
    #[getter]
    fn retried(&self) -> i32 {
        self.0.msg.retried
    }
    #[getter]
    fn last_err(&self) -> Option<&str> {
        Some(self.0.msg.error_msg.as_str()).filter(|s| !s.is_empty())
    }
    #[getter]
    fn timeout(&self) -> Option<Duration> {
        positive_secs(self.0.msg.timeout)
    }
    #[getter]
    fn deadline(&self) -> Option<DateTime<Utc>> {
        positive_ts(self.0.msg.deadline)
    }
    #[getter]
    fn group(&self) -> Option<&str> {
        Some(self.0.msg.group_key.as_str()).filter(|s| !s.is_empty())
    }
    #[getter]
    fn retention(&self) -> Option<Duration> {
        positive_secs(self.0.msg.retention)
    }
    #[getter]
    fn next_process_at(&self) -> Option<DateTime<Utc>> {
        self.0.next_process_at
    }
    /// Bytes written by the handler, while the task is retained.
    #[getter]
    fn result(&self) -> Option<&[u8]> {
        self.0.result.as_deref()
    }
    #[getter]
    fn completed_at(&self) -> Option<DateTime<Utc>> {
        positive_ts(self.0.msg.completed_at)
    }
    #[getter]
    fn last_failed_at(&self) -> Option<DateTime<Utc>> {
        positive_ts(self.0.msg.last_failed_at)
    }
    #[getter]
    fn concurrency_key(&self) -> Option<&str> {
        self.0.concurrency_key.as_deref()
    }
    #[getter]
    fn coalesced_count(&self) -> i32 {
        self.0.coalesced_count
    }

    /// `TaskInfo[R]` in annotations names the task's decoded result type.
    #[classmethod]
    fn __class_getitem__<'py>(
        cls: &Bound<'py, PyType>,
        item: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let py = cls.py();
        let alias = py
            .import(pyo3::intern!(py, "types"))?
            .getattr(pyo3::intern!(py, "GenericAlias"))?;
        alias.call1((cls, item))
    }

    fn __repr__(&self) -> String {
        format!(
            "TaskInfo(id={:?}, type={:?}, queue={:?}, state={:?})",
            self.0.msg.id,
            self.0.msg.r#type,
            self.0.msg.queue,
            self.0.state.as_str()
        )
    }
}

fn positive_secs(secs: i64) -> Option<Duration> {
    (secs > 0).then(|| Duration::from_secs(secs as u64))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn enqueue_options(
    queue: Option<String>,
    max_retry: Option<i32>,
    task_id: Option<String>,
    timeout: Option<Secs>,
    deadline: Option<DateTime<Utc>>,
    unique: Option<Secs>,
    process_at: Option<DateTime<Utc>>,
    process_in: Option<Secs>,
    retention: Option<Secs>,
    group: Option<String>,
    headers: Option<HashMap<String, String>>,
    concurrency_key: Option<String>,
    coalesce: Option<CoalescePolicy>,
) -> PyResult<EnqueueOptions> {
    let (timeout, unique, retention) = (
        timeout.map(|s| s.0),
        unique.map(|s| s.0),
        retention.map(|s| s.0),
    );
    let process_at = match (process_at, process_in.map(|s| s.0)) {
        (Some(_), Some(_)) => {
            return Err(PyValueError::new_err(
                "pass either process_at or process_in, not both",
            ))
        }
        (Some(t), None) => Some(t),
        (None, Some(d)) => Some(
            Utc::now()
                + chrono::Duration::from_std(d)
                    .map_err(|_| PyValueError::new_err("process_in is too large"))?,
        ),
        (None, None) => None,
    };
    Ok(EnqueueOptions {
        queue,
        max_retry,
        task_id,
        timeout,
        deadline,
        unique_ttl: unique,
        process_at,
        retention,
        group,
        headers: headers.unwrap_or_default(),
        concurrency_key,
        coalesce,
    })
}

pub(crate) fn parse_coalesce(coalesce: Option<&str>) -> PyResult<Option<CoalescePolicy>> {
    match coalesce {
        None => Ok(None),
        Some("keep_latest") => Ok(Some(CoalescePolicy::KeepLatest)),
        Some("keep_first") => Ok(Some(CoalescePolicy::KeepFirst)),
        Some(_) => Err(PyValueError::new_err(
            "coalesce must be 'keep_latest' or 'keep_first'",
        )),
    }
}

/// Enqueues tasks. Safe to share between threads and event loops.
#[pyclass(name = "Client", module = "spater._core", frozen, subclass)]
pub struct PyClient {
    rdb: Arc<Rdb>,
}

#[pymethods]
impl PyClient {
    #[new]
    #[pyo3(signature = (url = "redis://127.0.0.1:6379/0", *, pool_size = None, _backend = None))]
    fn new(
        py: Python<'_>,
        url: &str,
        pool_size: Option<usize>,
        _backend: Option<PyRef<'_, PyBackend>>,
    ) -> PyResult<Self> {
        let rdb = resolve_rdb(py, url, pool_size, _backend)?;
        Ok(Self { rdb })
    }

    fn ping(&self, py: Python<'_>) -> PyResult<()> {
        block_rdb(py, self.rdb.ping())
    }

    fn _aping<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let rdb = self.rdb.clone();
        future_rdb(py, async move { rdb.ping().await })
    }

    /// Enqueues a task. `process_at`/`process_in` in the future schedule it
    /// instead of making it pending right away.
    #[pyo3(signature = (
        task_type, payload = None, *, queue = None, max_retry = None, task_id = None,
        timeout = None, deadline = None, unique = None, process_at = None,
        process_in = None, retention = None, group = None, headers = None,
        concurrency_key = None, coalesce = None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn enqueue(
        &self,
        py: Python<'_>,
        task_type: String,
        payload: Option<Vec<u8>>,
        queue: Option<String>,
        max_retry: Option<i32>,
        task_id: Option<String>,
        timeout: Option<Secs>,
        deadline: Option<DateTime<Utc>>,
        unique: Option<Secs>,
        process_at: Option<DateTime<Utc>>,
        process_in: Option<Secs>,
        retention: Option<Secs>,
        group: Option<String>,
        headers: Option<HashMap<String, String>>,
        concurrency_key: Option<String>,
        coalesce: Option<&str>,
    ) -> PyResult<PyTaskInfo> {
        let policy = parse_coalesce(coalesce)?;
        let opts = enqueue_options(
            queue,
            max_retry,
            task_id,
            timeout,
            deadline,
            unique,
            process_at,
            process_in,
            retention,
            group,
            headers,
            concurrency_key,
            policy,
        )?;
        runtime::block_on(
            py,
            client::enqueue_owned(&self.rdb, task_type, payload, opts),
        )
        .map(PyTaskInfo)
        .map_err(client_err)
    }

    /// Returns an `asyncio.Future`; `spater.Client.aenqueue` wraps it in a
    /// coroutine.
    #[pyo3(signature = (
        task_type, payload = None, *, queue = None, max_retry = None, task_id = None,
        timeout = None, deadline = None, unique = None, process_at = None,
        process_in = None, retention = None, group = None, headers = None,
        concurrency_key = None, coalesce = None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn _aenqueue<'py>(
        &self,
        py: Python<'py>,
        task_type: String,
        payload: Option<Vec<u8>>,
        queue: Option<String>,
        max_retry: Option<i32>,
        task_id: Option<String>,
        timeout: Option<Secs>,
        deadline: Option<DateTime<Utc>>,
        unique: Option<Secs>,
        process_at: Option<DateTime<Utc>>,
        process_in: Option<Secs>,
        retention: Option<Secs>,
        group: Option<String>,
        headers: Option<HashMap<String, String>>,
        concurrency_key: Option<String>,
        coalesce: Option<&str>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let policy = parse_coalesce(coalesce)?;
        let opts = enqueue_options(
            queue,
            max_retry,
            task_id,
            timeout,
            deadline,
            unique,
            process_at,
            process_in,
            retention,
            group,
            headers,
            concurrency_key,
            policy,
        )?;
        let rdb = self.rdb.clone();
        future_into_py(py, async move {
            client::enqueue_owned(&rdb, task_type, payload, opts)
                .await
                .map(PyTaskInfo)
                .map_err(client_err)
        })
    }
}

type PgRow = (
    String,
    String,
    &'static str,
    Vec<u8>,
    Option<DateTime<Utc>>,
    Option<DateTime<Utc>>,
    Option<String>,
    Option<DateTime<Utc>>,
);

/// The `INSERT` that enqueues a task on the Postgres backend, for running
/// on the application's own connection inside its transaction. Returns the
/// SQL (`%s` or `$n` placeholders), its parameters, and the task's info.
#[pyfunction]
#[pyo3(signature = (
    task_type, payload = None, *, queue = None, max_retry = None, task_id = None,
    timeout = None, deadline = None, process_at = None, process_in = None,
    retention = None, group = None, headers = None, paramstyle = "format",
))]
#[allow(clippy::too_many_arguments)]
fn pg_enqueue_statement(
    task_type: String,
    payload: Option<Vec<u8>>,
    queue: Option<String>,
    max_retry: Option<i32>,
    task_id: Option<String>,
    timeout: Option<Secs>,
    deadline: Option<DateTime<Utc>>,
    process_at: Option<DateTime<Utc>>,
    process_in: Option<Secs>,
    retention: Option<Secs>,
    group: Option<String>,
    headers: Option<HashMap<String, String>>,
    paramstyle: &str,
) -> PyResult<(&'static str, PgRow, PyTaskInfo)> {
    let opts = enqueue_options(
        queue, max_retry, task_id, timeout, deadline, None, process_at, process_in, retention,
        group, headers, None, None,
    )?;
    let style = match paramstyle {
        "format" => ParamStyle::Format,
        "numeric" => ParamStyle::Numeric,
        _ => {
            return Err(PyValueError::new_err(
                "paramstyle must be \"format\" (psycopg) or \"numeric\" (asyncpg)",
            ))
        }
    };
    let stmt =
        postgres::enqueue_statement_owned(task_type, payload, opts, style).map_err(client_err)?;
    let p = stmt.params;
    let row = (
        p.queue,
        p.id,
        p.state,
        p.msg,
        p.pending_since,
        p.process_at,
        p.group_key,
        p.grouped_at,
    );
    Ok((stmt.sql, row, PyTaskInfo(stmt.info)))
}

/// The Postgres schema as one SQL script.
#[pyfunction]
fn pg_schema() -> &'static str {
    spater::rdb::pg::migration_sql()
}

/// Drops the in-process store behind a `memory://` URL, or every store.
#[pyfunction]
#[pyo3(signature = (url = None))]
fn memory_reset(url: Option<&str>) {
    spater::rdb::memory::reset(url);
}

/// Moves the clock of the in-process store behind a `memory://` URL forward.
#[pyfunction]
fn memory_advance(url: &str, seconds: f64) -> PyResult<()> {
    let by = non_negative_secs(seconds, "seconds")?;
    spater::rdb::memory::advance(url, by);
    Ok(())
}

pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyClient>()?;
    m.add_class::<PyTaskInfo>()?;
    m.add_function(wrap_pyfunction!(pg_enqueue_statement, m)?)?;
    m.add_function(wrap_pyfunction!(pg_schema, m)?)?;
    m.add_function(wrap_pyfunction!(memory_reset, m)?)?;
    m.add_function(wrap_pyfunction!(memory_advance, m)?)?;
    Ok(())
}
