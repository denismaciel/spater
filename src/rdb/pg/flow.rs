//! Durable flow storage. The broker and workflow store share the PostgreSQL
//! driver and TLS configuration, but have independent connection budgets.
//! Encoded records remain opaque text to preserve Python's JSON representation.

use deadpool_postgres::{Object, Pool, RecyclingMethod};
use tokio::sync::{MappedMutexGuard, Mutex, OnceCell};
use tokio_postgres::types::ToSql;

use super::{execute_cached, pool, query_cached, query_opt_cached, tls};
use crate::rdb::{Error, Result};

pub struct FlowStore {
    pool: Pool,
    schema: String,
    ready: OnceCell<()>,
}

impl FlowStore {
    /// The table and index definitions are shared with the SQLite store.
    pub fn new(url: &str, size: usize, tables: &str, indexes: &str) -> Result<Self> {
        if size == 0 {
            return Err(Error::Postgres("pool_size must be > 0".into()));
        }
        let pool = pool(&url.parse()?, &tls(), size, RecyclingMethod::Verified)?;
        let schema = format!(
            "{tables};
            ALTER TABLE flow_runs ADD COLUMN IF NOT EXISTS workflow_key text,
                ADD COLUMN IF NOT EXISTS rerun_source text,
                ADD COLUMN IF NOT EXISTS started_at double precision,
                ADD COLUMN IF NOT EXISTS concurrency_key text;
            {indexes}"
        );
        Ok(Self {
            pool,
            schema,
            ready: OnceCell::new(),
        })
    }

    async fn migrate(&self, conn: &mut Object) -> Result<()> {
        // Read the catalog in the current statement snapshot after waiting
        // for the advisory lock. A lookup by the index name alone can reuse
        // a negative catalog cache entry from before another writer's DDL.
        const READY: &str = "SELECT count(*) = 6 FROM pg_index i
            JOIN pg_class c ON c.oid = i.indexrelid
            WHERE i.indrelid IN (to_regclass('flow_runs'), to_regclass('flow_waiters'))
            AND c.relname IN (
                'flow_runs_lineage_unindexed',
                'flow_runs_active_key',
                'flow_runs_queued_key',
                'flow_runs_concurrency_key_started',
                'flow_waiters_target',
                'flow_waiters_root'
            )
            AND i.indisvalid";
        if conn.query_one(READY, &[]).await?.get::<_, bool>(0) {
            return Ok(());
        }
        let tx = conn.transaction().await?;
        tx.execute(
            "SELECT pg_advisory_xact_lock(hashtext('spater_flow_schema'))",
            &[],
        )
        .await?;
        if !tx.query_one(READY, &[]).await?.get::<_, bool>(0) {
            tx.batch_execute(&self.schema).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn begin(&self) -> Result<FlowTransaction> {
        let mut client = self.pool.get().await?;
        self.ready
            .get_or_try_init(|| self.migrate(&mut client))
            .await?;
        // Own the checkout before sending BEGIN. Dropping this future at any
        // point must never recycle a connection with an outstanding transaction.
        let tx = FlowTransaction(Mutex::new(Some(client)));
        tx.client().await?.batch_execute("BEGIN").await?;
        Ok(tx)
    }

    pub fn close(&self) {
        self.pool.close();
    }
}

/// A checkout that can span multiple awaited calls from the workflow runner.
/// Only a confirmed COMMIT or ROLLBACK releases the connection for reuse.
pub struct FlowTransaction(Mutex<Option<Object>>);

impl Drop for FlowTransaction {
    fn drop(&mut self) {
        if let Some(client) = self.0.get_mut().take() {
            drop(Object::take(client));
        }
    }
}

pub type Parent = (Option<String>, Option<String>, Option<i32>, Option<i32>);
pub type Attempt = (String, String, i32);
pub type Watch = (String, i64, String);
pub type History = (String, f64, String, String);

impl FlowTransaction {
    async fn client(&self) -> Result<MappedMutexGuard<'_, Object>> {
        tokio::sync::MutexGuard::try_map(self.0.lock().await, Option::as_mut)
            .map_err(|_| Error::Postgres("flow transaction has ended".into()))
    }

    pub async fn finish(&self, commit: bool) -> Result<()> {
        let mut slot = self.0.lock().await;
        let client = slot
            .as_ref()
            .ok_or_else(|| Error::Postgres("flow transaction has ended".into()))?;
        let result = client
            .batch_execute(if commit { "COMMIT" } else { "ROLLBACK" })
            .await;
        // A failed commit can have an unknown outcome. Never replay it or
        // leave its connection pinned by a Python exception traceback.
        if let Some(client) = slot.take() {
            if result.is_err() {
                drop(Object::take(client));
            }
        }
        result.map_err(Into::into)
    }

    async fn records(
        &self,
        sql: &'static str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Vec<String>> {
        let client = self.client().await?;
        Ok(query_cached(&*client, sql, params)
            .await?
            .into_iter()
            .map(|r| r.get(0))
            .collect())
    }

    pub async fn definition(&self, digest: String, graph: bool) -> Result<Option<String>> {
        let sql = if graph {
            "SELECT graph_json FROM flow_definitions WHERE digest = $1"
        } else {
            "SELECT definition_json FROM flow_definitions WHERE digest = $1"
        };
        let client = self.client().await?;
        Ok(query_opt_cached(&*client, sql, &[&digest])
            .await?
            .and_then(|r| r.get(0)))
    }

    pub async fn register(
        &self,
        digest: String,
        definition: String,
        graph: Option<String>,
    ) -> Result<()> {
        let client = self.client().await?;
        execute_cached(
            &*client,
            "INSERT INTO flow_definitions (digest, definition_json, graph_json)
            VALUES ($1,$2,$3) ON CONFLICT (digest) DO NOTHING",
            &[&digest, &definition, &graph],
        )
        .await?;
        if let Some(graph) = graph {
            execute_cached(
                &*client,
                "UPDATE flow_definitions SET graph_json=$1 WHERE digest=$2 AND graph_json IS NULL",
                &[&graph, &digest],
            )
            .await?;
        }
        Ok(())
    }

    pub async fn insert_run(
        &self,
        ids: (String, String, String),
        parent: Parent,
        state: (i64, String, String),
        history: (String, f64, String, Option<String>),
    ) -> Result<bool> {
        let (id, root, digest) = ids;
        let (parent, node, attempt, item) = parent;
        let (generation, status, record) = state;
        let (job, started, rerun, concurrency_key) = history;
        let client = self.client().await?;
        let sql = if parent.is_none() {
            "INSERT INTO flow_runs
                (id, root_id, definition, parent_id, parent_node, parent_attempt, item_index,
                 generation, status, record, workflow_key, started_at, rerun_source, concurrency_key)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14) ON CONFLICT (id) DO NOTHING"
        } else {
            "INSERT INTO flow_runs
                (id, root_id, definition, parent_id, parent_node, parent_attempt, item_index,
                 generation, status, record, workflow_key, started_at, rerun_source, concurrency_key)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14) ON CONFLICT DO NOTHING"
        };
        let inserted = execute_cached(
            &*client,
            sql,
            &[
                &id,
                &root,
                &digest,
                &parent,
                &node,
                &attempt,
                &item,
                &generation,
                &status,
                &record,
                &job,
                &started,
                &rerun,
                &concurrency_key,
            ],
        )
        .await?;
        Ok(inserted == 1)
    }

    pub async fn concurrency_key(&self, id: String) -> Result<Option<String>> {
        let client = self.client().await?;
        Ok(query_opt_cached(
            &*client,
            "SELECT concurrency_key FROM flow_runs WHERE id = $1 AND id = root_id",
            &[&id],
        )
        .await?
        .and_then(|r| r.get(0)))
    }

    pub async fn lock_key(&self, key: String) -> Result<()> {
        let client = self.client().await?;
        execute_cached(
            &*client,
            "SELECT pg_advisory_xact_lock(hashtextextended('spater_flow_key:' || $1, 0))",
            &[&key],
        )
        .await?;
        Ok(())
    }

    pub async fn active_for_key(&self, key: String) -> Result<Option<String>> {
        let client = self.client().await?;
        Ok(query_opt_cached(
            &*client,
            "SELECT record FROM flow_runs
             WHERE id = root_id AND concurrency_key = $1 AND status IN ('running', 'cancelling')
             LIMIT 1",
            &[&key],
        )
        .await?
        .map(|r| r.get(0)))
    }

    pub async fn queued_for_key(&self, key: String, newest: bool) -> Result<Option<String>> {
        let sql = if newest {
            "SELECT record FROM flow_runs
             WHERE id = root_id AND concurrency_key = $1 AND status = 'queued'
             ORDER BY started_at DESC, id DESC LIMIT 1"
        } else {
            "SELECT record FROM flow_runs
             WHERE id = root_id AND concurrency_key = $1 AND status = 'queued'
             ORDER BY started_at ASC, id ASC LIMIT 1"
        };
        let client = self.client().await?;
        Ok(query_opt_cached(&*client, sql, &[&key])
            .await?
            .map(|r| r.get(0)))
    }

    pub async fn waiter_target(
        &self,
        waiter_run_id: String,
        waiter_node_id: String,
    ) -> Result<Option<String>> {
        let client = self.client().await?;
        Ok(query_opt_cached(
            &*client,
            "SELECT target_run_id FROM flow_waiters WHERE waiter_run_id = $1 AND waiter_node_id = $2",
            &[&waiter_run_id, &waiter_node_id],
        )
        .await?
        .map(|r| r.get(0)))
    }

    pub async fn add_waiter(
        &self,
        target_run_id: String,
        waiter_root_id: String,
        waiter_run_id: String,
        waiter_node_id: String,
    ) -> Result<()> {
        let client = self.client().await?;
        execute_cached(
            &*client,
            "INSERT INTO flow_waiters (target_run_id, waiter_root_id, waiter_run_id, waiter_node_id)
             VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING",
            &[&target_run_id, &waiter_root_id, &waiter_run_id, &waiter_node_id],
        )
        .await?;
        Ok(())
    }

    pub async fn remove_waiter(&self, waiter_run_id: String, waiter_node_id: String) -> Result<()> {
        let client = self.client().await?;
        execute_cached(
            &*client,
            "DELETE FROM flow_waiters WHERE waiter_run_id = $1 AND waiter_node_id = $2",
            &[&waiter_run_id, &waiter_node_id],
        )
        .await?;
        Ok(())
    }

    pub async fn remove_waiters_for_root(&self, waiter_root_id: String) -> Result<()> {
        let client = self.client().await?;
        execute_cached(
            &*client,
            "DELETE FROM flow_waiters WHERE waiter_root_id = $1",
            &[&waiter_root_id],
        )
        .await?;
        Ok(())
    }

    pub async fn waiters_for_target(&self, target_run_id: String) -> Result<Vec<String>> {
        self.records(
            "SELECT DISTINCT waiter_root_id FROM flow_waiters WHERE target_run_id = $1 ORDER BY waiter_root_id",
            &[&target_run_id],
        )
        .await
    }

    pub async fn lock_root(
        &self,
        id: String,
        share: bool,
        record: bool,
    ) -> Result<Option<(i64, String)>> {
        let sql = match (share, record) {
            (true, false) => {
                "SELECT generation, status FROM flow_runs WHERE id = $1 AND root_id = id FOR SHARE"
            }
            (true, true) => {
                "SELECT generation, record FROM flow_runs WHERE id = $1 AND root_id = id FOR SHARE"
            }
            (false, true) => {
                "SELECT generation, record FROM flow_runs WHERE id = $1 AND root_id = id FOR UPDATE"
            }
            (false, false) => {
                "SELECT generation, status FROM flow_runs WHERE id = $1 AND root_id = id FOR UPDATE"
            }
        };
        let client = self.client().await?;
        Ok(query_opt_cached(&*client, sql, &[&id])
            .await?
            .map(|r| (r.get(0), r.get(1))))
    }

    pub async fn run(&self, id: String) -> Result<Option<String>> {
        let client = self.client().await?;
        Ok(query_opt_cached(
            &*client,
            "SELECT record FROM flow_runs WHERE id = $1",
            &[&id],
        )
        .await?
        .map(|r| r.get(0)))
    }

    pub async fn save(
        &self,
        id: String,
        status: String,
        record: String,
        fence: bool,
    ) -> Result<()> {
        let client = self.client().await?;
        execute_cached(
            &*client,
            "UPDATE flow_runs SET status=$2, record=$3, generation=generation+$4 WHERE id=$1",
            &[&id, &status, &record, &i64::from(fence)],
        )
        .await?;
        Ok(())
    }

    pub async fn children(&self, id: String) -> Result<Vec<String>> {
        self.records("SELECT record FROM flow_runs WHERE parent_id=$1 ORDER BY parent_node, parent_attempt, item_index", &[&id]).await
    }

    pub async fn active(&self, id: String) -> Result<Vec<String>> {
        self.records("SELECT record FROM flow_runs WHERE root_id=$1 AND status NOT IN ('succeeded','failed','cancelled')", &[&id]).await
    }

    pub async fn watches(&self, after: String) -> Result<Vec<Watch>> {
        let client = self.client().await?;
        let rows = query_cached(
            &*client,
            "SELECT id, generation, record FROM flow_runs
             WHERE id=root_id AND status='running' AND id > $1 ORDER BY id LIMIT 64",
            &[&after],
        )
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| (r.get(0), r.get(1), r.get(2)))
            .collect())
    }

    pub async fn watch(&self, id: String, lock: bool) -> Result<Option<Watch>> {
        let sql = if lock {
            "SELECT id,generation,record FROM flow_runs WHERE id=$1 AND id=root_id AND status='running' FOR UPDATE"
        } else {
            "SELECT id,generation,record FROM flow_runs WHERE id=$1 AND id=root_id AND status='running'"
        };
        let client = self.client().await?;
        Ok(query_opt_cached(&*client, sql, &[&id])
            .await?
            .map(|r| (r.get(0), r.get(1), r.get(2))))
    }

    pub async fn attempt(&self, key: Attempt) -> Result<Option<(String, Option<String>)>> {
        let client = self.client().await?;
        let row = query_opt_cached(
            &*client,
            "SELECT record,payload FROM flow_node_runs WHERE run_id=$1 AND node_id=$2 AND attempt=$3",
            &[&key.0,&key.1,&key.2],
        ).await?;
        Ok(row.map(|r| (r.get(0), r.get(1))))
    }

    pub async fn attempts(
        &self,
        id: String,
        payloads: bool,
    ) -> Result<Vec<(String, Option<String>)>> {
        let client = self.client().await?;
        let sql = if payloads {
            "SELECT record,payload FROM flow_node_runs WHERE run_id=$1 ORDER BY node_id,attempt"
        } else {
            "SELECT record,NULL::text FROM flow_node_runs WHERE run_id=$1 ORDER BY node_id,attempt"
        };
        Ok(query_cached(&*client, sql, &[&id])
            .await?
            .into_iter()
            .map(|r| (r.get(0), r.get(1)))
            .collect())
    }

    pub async fn save_attempt(
        &self,
        key: Attempt,
        record: String,
        payload: Option<String>,
    ) -> Result<()> {
        let client = self.client().await?;
        execute_cached(
            &*client,
            "INSERT INTO flow_node_runs (run_id,node_id,attempt,record,payload)
            VALUES ($1,$2,$3,$4,$5) ON CONFLICT (run_id,node_id,attempt)
            DO UPDATE SET record=excluded.record,payload=excluded.payload",
            &[&key.0, &key.1, &key.2, &record, &payload],
        )
        .await?;
        Ok(())
    }

    pub async fn release(&self, id: String) -> Result<()> {
        let client = self.client().await?;
        execute_cached(
            &*client,
            "UPDATE flow_node_runs SET payload=NULL WHERE run_id=$1 AND payload IS NOT NULL",
            &[&id],
        )
        .await?;
        Ok(())
    }

    pub async fn unindexed(&self) -> Result<Vec<(String, String)>> {
        let client = self.client().await?;
        let rows = query_cached(
            &*client,
            "SELECT id, record FROM flow_runs WHERE workflow_key IS NULL OR rerun_source IS NULL
             ORDER BY id LIMIT 128 FOR UPDATE",
            &[],
        )
        .await?;
        Ok(rows.into_iter().map(|r| (r.get(0), r.get(1))).collect())
    }

    pub async fn index(&self, batch: Vec<History>) -> Result<()> {
        let client = self.client().await?;
        let (mut jobs, mut starts, mut sources, mut ids) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for (job, start, source, id) in batch {
            jobs.push(job);
            starts.push(start);
            sources.push(source);
            ids.push(id);
        }
        execute_cached(
            &*client,
            "UPDATE flow_runs SET workflow_key=b.job, started_at=b.started, rerun_source=b.source
            FROM unnest($1::text[], $2::float8[], $3::text[], $4::text[]) AS b(job,started,source,id)
            WHERE flow_runs.id=b.id",
            &[&jobs,&starts,&sources,&ids],
        ).await?;
        Ok(())
    }

    pub async fn latest(&self, workflow: Option<String>) -> Result<Vec<String>> {
        if let Some(job) = workflow {
            self.records("SELECT record FROM flow_runs WHERE workflow_key=$1 ORDER BY started_at DESC,id DESC LIMIT 1", &[&job]).await
        } else {
            self.records("SELECT DISTINCT ON (workflow_key) record FROM flow_runs ORDER BY workflow_key,started_at DESC,id DESC", &[]).await
        }
    }
}

/// Encoded workflow names and rerun IDs use the same JSON text as the records.
/// Search terms are escaped for LIKE by the caller before binding.
pub type Filters = (
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);
pub type Search = (Option<String>, Option<String>);
pub type Dates = (Option<f64>, Option<f64>);

impl FlowTransaction {
    pub async fn page(
        &self,
        bounds: (i64, i64),
        filters: Filters,
        search: Search,
        dates: Dates,
    ) -> Result<(Vec<String>, i64)> {
        let (offset, limit) = bounds;
        let (parent, status, rerun, node, workflow, concurrency_key) = filters;
        let (exact, pattern) = search;
        let (since, until) = dates;
        let order = if parent.is_some() {
            "parent_node, parent_attempt, item_index, id"
        } else {
            "started_at DESC, id DESC"
        };
        let clause = "FROM flow_runs WHERE
            (($1::text IS NULL AND (id=root_id OR id=$2)) OR parent_id=$1)
            AND ($3::text IS NULL OR status=$3)
            AND ($4::text IS NULL OR (rerun_source <> 'null' AND rerun_source=$4))
            AND ($5::text IS NULL OR parent_node=$5)
            AND ($6::text IS NULL OR workflow_key=$6)
            AND ($7::float8 IS NULL OR started_at >= $7)
            AND ($8::float8 IS NULL OR started_at <= $8)
            AND ($9::text IS NULL OR lower(id) LIKE $9 ESCAPE '!' OR lower(workflow_key) LIKE $9 ESCAPE '!')
            AND ($10::text IS NULL OR concurrency_key=$10)";
        let client = self.client().await?;
        let mut params: Vec<&(dyn ToSql + Sync)> = vec![
            &parent,
            &exact,
            &status,
            &rerun,
            &node,
            &workflow,
            &since,
            &until,
            &pattern,
            &concurrency_key,
        ];
        let count = client
            .query_one(&format!("SELECT count(*) {clause}"), &params)
            .await?;
        params.push(&limit);
        params.push(&offset);
        let rows = client
            .query(
                &format!("SELECT record {clause} ORDER BY {order} LIMIT $11 OFFSET $12"),
                &params,
            )
            .await?;
        Ok((rows.into_iter().map(|r| r.get(0)).collect(), count.get(0)))
    }
}
