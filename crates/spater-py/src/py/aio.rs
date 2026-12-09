//! Bridge from tokio futures to asyncio awaitables.
//!
//! The Rust future runs on a tokio worker thread. When it finishes, we hand
//! the result back to the asyncio loop with `loop.call_soon_threadsafe`,
//! because asyncio futures may only be touched from their loop's thread.

use std::future::Future;
use std::sync::OnceLock;

use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::PyDict;
use pyo3::IntoPyObjectExt;
use tokio::task::AbortHandle;

use crate::runtime;

struct AsyncioHelpers {
    get_running_loop: Py<PyAny>,
    resolve_ok: Py<PyAny>,
    resolve_err: Py<PyAny>,
}

static HELPERS: PyOnceLock<AsyncioHelpers> = PyOnceLock::new();

fn helpers(py: Python<'_>) -> PyResult<&'static AsyncioHelpers> {
    HELPERS.get_or_try_init(py, || {
        let asyncio = py.import(pyo3::intern!(py, "asyncio"))?;
        let get_running_loop = asyncio
            .getattr(pyo3::intern!(py, "get_running_loop"))?
            .unbind();
        let ns = PyDict::new(py);
        py.run(
            c"
def resolve_ok(fut, val, cb):
    if not fut.done():
        fut.remove_done_callback(cb)
        fut.set_result(val)

def resolve_err(fut, exc, cb):
    if not fut.done():
        fut.remove_done_callback(cb)
        fut.set_exception(exc)
",
            Some(&ns),
            None,
        )?;
        let resolve_ok = ns
            .get_item(pyo3::intern!(py, "resolve_ok"))?
            .expect("resolve_ok defined")
            .unbind();
        let resolve_err = ns
            .get_item(pyo3::intern!(py, "resolve_err"))?
            .expect("resolve_err defined")
            .unbind();
        Ok(AsyncioHelpers {
            get_running_loop,
            resolve_ok,
            resolve_err,
        })
    })
}

/// Wraps `fut` in an `asyncio.Future` bound to the running event loop.
/// Cancelling the asyncio future aborts the tokio task.
pub fn future_into_py<'py, F, T>(py: Python<'py>, fut: F) -> PyResult<Bound<'py, PyAny>>
where
    F: Future<Output = PyResult<T>> + Send + 'static,
    T: for<'a> IntoPyObject<'a> + Send + 'static,
{
    let h = helpers(py)?;
    let event_loop = h.get_running_loop.bind(py).call0()?;
    let py_fut = event_loop.call_method0(pyo3::intern!(py, "create_future"))?;

    let cb = Py::new(py, AbortOnCancel(OnceLock::new()))?;
    py_fut.call_method1(pyo3::intern!(py, "add_done_callback"), (&cb,))?;

    let loop_ref = event_loop.unbind();
    let fut_ref = py_fut.clone().unbind();
    let cb_ref = cb.clone_ref(py);
    let handle = runtime::spawn(async move {
        let result = fut.await;
        Python::attach(|py| {
            let h = HELPERS.get(py).expect("asyncio helpers initialized");
            let (resolver, arg) = match result.and_then(|v| v.into_py_any(py)) {
                Ok(val) => (&h.resolve_ok, val),
                Err(err) => (&h.resolve_err, err.into_value(py).into_any()),
            };
            // Fails only if the loop is already closed; nobody is waiting then.
            let _ = loop_ref.call_method1(
                py,
                pyo3::intern!(py, "call_soon_threadsafe"),
                (resolver, fut_ref, arg, cb_ref),
            );
            drop(loop_ref);
        });
    });

    let _ = cb.get().0.set(handle.abort_handle());
    Ok(py_fut)
}

#[pyclass(frozen)]
struct AbortOnCancel(OnceLock<AbortHandle>);

#[pymethods]
impl AbortOnCancel {
    fn __call__(&self, fut: &Bound<'_, PyAny>) -> PyResult<()> {
        if fut
            .call_method0(pyo3::intern!(fut.py(), "cancelled"))?
            .is_truthy()?
        {
            if let Some(handle) = self.0.get() {
                handle.abort();
            }
        }
        Ok(())
    }
}
