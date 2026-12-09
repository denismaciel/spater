use std::sync::Arc;

use chrono::{DateTime, Utc};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use super::{block_rdb, connect_rdb, future_rdb};
use spater::rdb::Rdb;

/// Redis-backed counting semaphore shared by all workers (asynq `x/rate`).
#[pyclass(name = "Semaphore", module = "spater._core", frozen, subclass)]
pub struct PySemaphore {
    rdb: Arc<Rdb>,
    scope: Arc<str>,
    #[pyo3(get)]
    max_tokens: u32,
}

#[pymethods]
impl PySemaphore {
    #[new]
    #[pyo3(signature = (url, scope, max_tokens))]
    fn new(py: Python<'_>, url: &str, scope: &str, max_tokens: u32) -> PyResult<Self> {
        if max_tokens < 1 {
            return Err(PyValueError::new_err("max_tokens cannot be less than 1"));
        }
        if scope.trim().is_empty() {
            return Err(PyValueError::new_err("scope should not be empty"));
        }
        let rdb = connect_rdb(py, url, None)?;
        Ok(Self {
            rdb,
            scope: Arc::from(scope),
            max_tokens,
        })
    }

    #[getter]
    fn scope(&self) -> &str {
        &self.scope
    }

    fn _aacquire<'py>(
        &self,
        py: Python<'py>,
        task_id: String,
        deadline: DateTime<Utc>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let (rdb, scope, max) = (self.rdb.clone(), self.scope.clone(), self.max_tokens);
        future_rdb(py, async move {
            rdb.semaphore_acquire(&scope, max, deadline, &task_id).await
        })
    }

    fn _arelease<'py>(&self, py: Python<'py>, task_id: String) -> PyResult<Bound<'py, PyAny>> {
        let (rdb, scope) = (self.rdb.clone(), self.scope.clone());
        future_rdb(
            py,
            async move { rdb.semaphore_release(&scope, &task_id).await },
        )
    }

    fn acquire_sync(
        &self,
        py: Python<'_>,
        task_id: &str,
        deadline: DateTime<Utc>,
    ) -> PyResult<bool> {
        block_rdb(
            py,
            self.rdb
                .semaphore_acquire(&self.scope, self.max_tokens, deadline, task_id),
        )
    }

    fn release_sync(&self, py: Python<'_>, task_id: &str) -> PyResult<bool> {
        block_rdb(py, self.rdb.semaphore_release(&self.scope, task_id))
    }
}

pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PySemaphore>()
}
