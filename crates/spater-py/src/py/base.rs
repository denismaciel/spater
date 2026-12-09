use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyString};

use spater::base;

/// Python view of `base::TaskMessage`, the protobuf stored under the `msg`
/// field of every task hash.
///
/// Frozen with a lock inside rather than a mutable pyclass: on free-threaded
/// Python a mutable pyclass raises "Already borrowed" when one thread reads
/// an attribute while another sets one. Storing `Arc<TaskMessage>` lets the
/// engine hand dequeued tasks to Python without cloning payloads or headers
/// (setters copy-on-write via `Arc::make_mut`).
#[pyclass(name = "TaskMessage", module = "spater._core", frozen, eq)]
pub struct PyTaskMessage(Mutex<Arc<base::TaskMessage>>);

impl PyTaskMessage {
    fn lock(&self) -> MutexGuard<'_, Arc<base::TaskMessage>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn message(&self) -> base::TaskMessage {
        (**self.lock()).clone()
    }
}

impl From<Arc<base::TaskMessage>> for PyTaskMessage {
    fn from(m: Arc<base::TaskMessage>) -> Self {
        Self(Mutex::new(m))
    }
}

impl From<base::TaskMessage> for PyTaskMessage {
    fn from(m: base::TaskMessage) -> Self {
        Self(Mutex::new(Arc::new(m)))
    }
}

impl PartialEq for PyTaskMessage {
    fn eq(&self, other: &Self) -> bool {
        if std::ptr::eq(self, other) {
            return true;
        }
        // Lock in ascending address order to prevent AB-BA deadlocks without cloning.
        let (a, b) = if std::ptr::from_ref(self).addr() < std::ptr::from_ref(other).addr() {
            (self.lock(), other.lock())
        } else {
            let b = other.lock();
            let a = self.lock();
            (a, b)
        };
        Arc::ptr_eq(&a, &b) || **a == **b
    }
}

/// The `#[pymethods]` block, with zero-clone getters and setters per field.
macro_rules! task_message_methods {
    (
        { $($methods:tt)* }
        str { $($sname:literal $sget:ident $sset:ident $sfield:ident),* $(,)? }
        copy { $($cname:literal $cget:ident $cset:ident $cfield:ident: $cty:ty),* $(,)? }
    ) => {
        #[pymethods]
        impl PyTaskMessage {
            $($methods)*

            $(
                #[getter]
                #[pyo3(name = $sname)]
                fn $sget<'py>(&self, py: Python<'py>) -> Bound<'py, PyString> {
                    PyString::new(py, &self.lock().$sfield)
                }

                #[setter]
                #[pyo3(name = $sname)]
                fn $sset(&self, value: String) {
                    Arc::make_mut(&mut self.lock()).$sfield = value;
                }
            )*

            $(
                #[getter]
                #[pyo3(name = $cname)]
                fn $cget(&self) -> $cty {
                    self.lock().$cfield
                }

                #[setter]
                #[pyo3(name = $cname)]
                fn $cset(&self, value: $cty) {
                    Arc::make_mut(&mut self.lock()).$cfield = value;
                }
            )*
        }
    };
}

task_message_methods! {
    {
        #[new]
        #[pyo3(signature = (
            task_type, payload = Vec::new(), *, headers = HashMap::new(), id = String::new(),
            queue = String::new(), retry = 0, retried = 0, error_msg = String::new(),
            last_failed_at = 0, timeout = 0, deadline = 0, unique_key = String::new(),
            group_key = String::new(), retention = 0, completed_at = 0,
        ))]
        #[allow(clippy::too_many_arguments)]
        fn new(
            task_type: String,
            payload: Vec<u8>,
            headers: HashMap<String, String>,
            id: String,
            queue: String,
            retry: i32,
            retried: i32,
            error_msg: String,
            last_failed_at: i64,
            timeout: i64,
            deadline: i64,
            unique_key: String,
            group_key: String,
            retention: i64,
            completed_at: i64,
        ) -> Self {
            base::TaskMessage {
                r#type: task_type,
                payload,
                headers,
                id,
                queue,
                retry,
                retried,
                error_msg,
                last_failed_at,
                timeout,
                deadline,
                unique_key,
                group_key,
                retention,
                completed_at,
            }
            .into()
        }

        #[getter]
        #[pyo3(name = "payload")]
        fn get_payload<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
            PyBytes::new(py, &self.lock().payload)
        }

        #[setter]
        #[pyo3(name = "payload")]
        fn set_payload(&self, value: Vec<u8>) {
            Arc::make_mut(&mut self.lock()).payload = value;
        }

        #[getter]
        #[pyo3(name = "headers")]
        fn get_headers<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
            // Allocate the GC-tracked dict before taking the mutex to avoid GC reentrancy deadlocks.
            let d = PyDict::new(py);
            let m = self.lock();
            for (k, v) in &m.headers {
                d.set_item(PyString::new(py, k), PyString::new(py, v))?;
            }
            Ok(d)
        }

        #[setter]
        #[pyo3(name = "headers")]
        fn set_headers(&self, value: HashMap<String, String>) {
            Arc::make_mut(&mut self.lock()).headers = value;
        }

        fn encode(&self) -> Vec<u8> {
            base::encode_message(&self.lock())
        }

        #[staticmethod]
        fn decode(data: &[u8]) -> PyResult<Self> {
            base::decode_message(data)
                .map(Into::into)
                .map_err(|e| PyValueError::new_err(format!("invalid TaskMessage: {e}")))
        }

        fn __repr__(&self) -> String {
            let m = self.lock();
            format!(
                "TaskMessage(id={:?}, type={:?}, queue={:?}, retried={}/{})",
                m.id, m.r#type, m.queue, m.retried, m.retry
            )
        }
    }
    str {
        "type" get_type set_type r#type,
        "id" get_id set_id id,
        "queue" get_queue set_queue queue,
        "error_msg" get_error_msg set_error_msg error_msg,
        "unique_key" get_unique_key set_unique_key unique_key,
        "group_key" get_group_key set_group_key group_key,
    }
    copy {
        "retry" get_retry set_retry retry: i32,
        "retried" get_retried set_retried retried: i32,
        "last_failed_at" get_last_failed_at set_last_failed_at last_failed_at: i64,
        "timeout" get_timeout set_timeout timeout: i64,
        "deadline" get_deadline set_deadline deadline: i64,
        "retention" get_retention set_retention retention: i64,
        "completed_at" get_completed_at set_completed_at completed_at: i64,
    }
}

#[pyfunction]
fn queue_key_prefix(qname: &str) -> String {
    base::queue_key_prefix(qname)
}

#[pyfunction]
fn task_key(qname: &str, id: &str) -> String {
    base::task_key(qname, id)
}

#[pyfunction]
fn pending_key(qname: &str) -> String {
    base::pending_key(qname)
}

pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyTaskMessage>()?;
    m.add_function(wrap_pyfunction!(queue_key_prefix, m)?)?;
    m.add_function(wrap_pyfunction!(task_key, m)?)?;
    m.add_function(wrap_pyfunction!(pending_key, m)?)?;
    m.add("ALL_QUEUES", base::ALL_QUEUES)?;
    m.add("ASYNQ_VERSION", base::ASYNQ_VERSION)?;
    Ok(())
}
