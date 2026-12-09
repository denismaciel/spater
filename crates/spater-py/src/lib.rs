use pyo3::prelude::*;

mod py;
mod runtime;

#[pyfunction]
fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

static LOG_RESET: std::sync::OnceLock<Option<pyo3_log::ResetHandle>> = std::sync::OnceLock::new();

/// Rust log records go to Python `logging` (loggers "spater.*"). Levels
/// are cached; call this after reconfiguring logging.
#[pyfunction]
fn reset_log_cache() {
    if let Some(Some(h)) = LOG_RESET.get() {
        h.reset();
    }
}

/// Free-threaded Python keeps the GIL off with this module loaded: every
/// pyclass is frozen (state behind locks or immutable), and pyo3 requires
/// them all to be `Sync`.
#[pymodule(gil_used = false)]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    LOG_RESET.get_or_init(|| pyo3_log::try_init().ok());
    m.add_function(wrap_pyfunction!(version, m)?)?;
    m.add_function(wrap_pyfunction!(reset_log_cache, m)?)?;
    py::register(m)?;
    Ok(())
}
