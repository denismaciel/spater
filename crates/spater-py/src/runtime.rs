use std::future::Future;
use std::sync::LazyLock;

use pyo3::prelude::*;
use tokio::runtime::Runtime;

fn worker_threads() -> usize {
    if let Ok(val) = std::env::var("SPATER_TOKIO_THREADS") {
        if let Ok(n) = val.trim().parse::<usize>() {
            if n > 0 {
                return n;
            }
        }
        log::warn!(
            target: "spater.runtime",
            "ignoring invalid SPATER_TOKIO_THREADS={val:?}; expected positive integer"
        );
    }
    std::thread::available_parallelism().map_or(2, |n| n.get().clamp(2, 4))
}

/// One tokio runtime per process, created on first use. Its threads only
/// enter Python via `Python::attach` (logging, policy callbacks, resolving
/// asyncio futures), never while holding engine locks.
static RUNTIME: LazyLock<Runtime> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads())
        .enable_all()
        .thread_name("spater-tokio")
        .build()
        .expect("failed to start tokio runtime")
});

pub fn spawn<F>(fut: F) -> tokio::task::JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    RUNTIME.spawn(fut)
}

/// Runs `fut` to completion on the runtime while the calling thread has
/// released the GIL, so other Python threads keep running meanwhile.
pub fn block_on<F>(py: Python<'_>, fut: F) -> F::Output
where
    F: Future + Send,
    F::Output: Send,
{
    py.detach(|| RUNTIME.block_on(fut))
}
