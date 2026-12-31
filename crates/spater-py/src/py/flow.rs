//! Private async adapter for the durable workflow store. No Python callback
//! runs on an I/O thread or while a connection mutex is held.
use super::{errors::rdb_err, future_rdb};
use pyo3::prelude::*;
use spater::rdb::pg::flow::{
    Attempt, Dates, Filters, FlowStore, FlowTransaction, History, Parent, Search,
};
use std::sync::Arc;

#[pyclass(name = "_FlowStore", module = "spater._core", frozen)]
pub(super) struct Store(Arc<FlowStore>);

#[pymethods]
impl Store {
    #[new]
    fn new(url: &str, size: usize, tables: &str, indexes: &str) -> PyResult<Self> {
        Ok(Self(Arc::new(
            FlowStore::new(url, size, tables, indexes).map_err(rdb_err)?,
        )))
    }

    fn begin<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let store = self.0.clone();
        future_rdb(py, async move {
            Ok(Transaction(Arc::new(store.begin().await?)))
        })
    }

    fn close(&self) {
        self.0.close();
    }
}

#[pyclass(name = "_FlowTransaction", module = "spater._core", frozen)]
pub(super) struct Transaction(Arc<FlowTransaction>);

// Each method copies owned values across the same Tokio/asyncio bridge.
macro_rules! transaction_methods {
    ($($name:ident($($arg:ident: $ty:ty),*);)*) => {
        #[pymethods]
        impl Transaction {
            $(
                fn $name<'py>(&self, py: Python<'py>, $($arg: $ty),*) -> PyResult<Bound<'py, PyAny>> {
                    let tx = self.0.clone();
                    future_rdb(py, async move { tx.$name($($arg),*).await })
                }
            )*
        }
    };
}

transaction_methods! {
    finish(commit: bool);
    definition(digest: String, graph: bool);
    register(digest: String, definition: String, graph: Option<String>);
    insert_run(ids: (String,String,String), parent: Parent, state: (i64,String,String), history: (String,f64,String,Option<String>));
    concurrency_key(id: String);
    lock_key(key: String);
    active_for_key(key: String);
    queued_for_key(key: String, newest: bool);
    waiter_target(waiter_run_id: String, waiter_node_id: String);
    add_waiter(target_run_id: String, waiter_root_id: String, waiter_run_id: String, waiter_node_id: String);
    remove_waiter(waiter_run_id: String, waiter_node_id: String);
    remove_waiters_for_root(waiter_root_id: String);
    waiters_for_target(target_run_id: String);
    lock_root(id: String, share: bool, record: bool);
    run(id: String);
    save(id: String, status: String, record: String, fence: bool);
    children(id: String);
    active(id: String);
    watches(after: String);
    watch(id: String, lock: bool);
    attempt(key: Attempt);
    attempts(id: String, payloads: bool);
    save_attempt(key: Attempt, record: String, payload: Option<String>);
    release(id: String);
    unindexed();
    index(batch: Vec<History>);
    latest(workflow: Option<String>);
    page(bounds: (i64,i64), filters: Filters, search: Search, dates: Dates);
}
