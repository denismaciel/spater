//! Postgres backend, modeled on procrastinate: every task is a row in
//! `pyasynq_tasks`, workers claim pending rows with `FOR UPDATE SKIP LOCKED`,
//! and triggers `NOTIFY` LISTENing workers so they don't wait for the next
//! poll. Each state transition is one statement (data-modifying CTEs), so it
//! is atomic and costs one round trip, like the Lua scripts on Redis.
//!
//! Tasks are still stored as encoded asynq `TaskMessage`s, so everything
//! above this layer is shared with the Redis backend.

pub mod flow;
mod groups;
mod inspect;
mod listener;
mod rate;
mod scheduler;
mod schema;
mod tasks;
mod worker;

use std::sync::{Arc, LazyLock};
use std::time::Duration;

use chrono::{DateTime, NaiveDate, TimeZone, Utc};
use deadpool_postgres::{GenericClient, Manager, ManagerConfig, Pool, RecyclingMethod, Runtime};
use tokio::sync::OnceCell;
use tokio_postgres::types::ToSql;
use tokio_postgres::{Config, Row};
use tokio_postgres_rustls::MakeRustlsConnect;
use tokio_util::sync::CancellationToken;

use super::{decode, Error, Result};
use crate::base::TaskMessage;

pub use schema::migration_sql;

pub const DEFAULT_POOL_SIZE: usize = 16;

static TLS: LazyLock<MakeRustlsConnect> = LazyLock::new(|| {
    let roots = rustls::RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    let config = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .expect("ring supports the default TLS versions")
    .with_root_certificates(roots)
    .with_no_client_auth();
    MakeRustlsConnect::new(config)
});

/// TLS with the Mozilla root store. With the default `sslmode=prefer` this
/// falls back to plaintext for servers without TLS.
fn tls() -> MakeRustlsConnect {
    TLS.clone()
}

fn pool(
    config: &Config,
    tls: &MakeRustlsConnect,
    max_size: usize,
    recycling_method: RecyclingMethod,
) -> Result<Pool> {
    let manager = Manager::from_config(
        config.clone(),
        tls.clone(),
        ManagerConfig { recycling_method },
    );
    Pool::builder(manager)
        .max_size(max_size)
        .runtime(Runtime::Tokio1)
        .create_timeout(Some(Duration::from_secs(5)))
        .wait_timeout(Some(Duration::from_secs(10)))
        .build()
        .map_err(|e| Error::Postgres(e.to_string()))
}

pub struct PgRdb {
    pool: Pool,
    config: Config,
    tls: MakeRustlsConnect,
    listener: OnceCell<listener::Listener>,
    stop: CancellationToken,
}

impl Drop for PgRdb {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

impl PgRdb {
    pub async fn connect(url: &str) -> Result<Self> {
        Self::connect_with_pool_size(url, None).await
    }

    pub async fn connect_with_pool_size(url: &str, pool_size: Option<usize>) -> Result<Self> {
        let max_size = match pool_size {
            Some(0) => return Err(Error::Postgres("pool_size must be > 0".into())),
            Some(n) => n,
            None => DEFAULT_POOL_SIZE,
        };
        let config: Config = url.parse()?;
        let tls = tls();
        let pool = pool(&config, &tls, max_size, RecyclingMethod::Fast)?;
        let rdb = Self {
            pool,
            config,
            tls,
            listener: OnceCell::new(),
            stop: CancellationToken::new(),
        };
        rdb.migrate().await?;
        Ok(rdb)
    }

    pub async fn ping(&self) -> Result<()> {
        self.execute_cached("SELECT 1", &[]).await?;
        Ok(())
    }

    async fn execute_cached(
        &self,
        sql: &'static str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<u64> {
        let client = self.pool.get().await?;
        execute_cached(&client, sql, params).await
    }

    async fn query_cached(
        &self,
        sql: &'static str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Vec<Row>> {
        let client = self.pool.get().await?;
        query_cached(&client, sql, params).await
    }

    async fn query_opt_cached(
        &self,
        sql: &'static str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Option<Row>> {
        let client = self.pool.get().await?;
        query_opt_cached(&client, sql, params).await
    }
}

async fn execute_cached(
    client: &impl GenericClient,
    sql: &'static str,
    params: &[&(dyn ToSql + Sync)],
) -> Result<u64> {
    let stmt = client.prepare_cached(sql).await?;
    Ok(client.execute(&stmt, params).await?)
}

async fn query_cached(
    client: &impl GenericClient,
    sql: &'static str,
    params: &[&(dyn ToSql + Sync)],
) -> Result<Vec<Row>> {
    let stmt = client.prepare_cached(sql).await?;
    Ok(client.query(&stmt, params).await?)
}

async fn query_one_cached(
    client: &impl GenericClient,
    sql: &'static str,
    params: &[&(dyn ToSql + Sync)],
) -> Result<Row> {
    let stmt = client.prepare_cached(sql).await?;
    Ok(client.query_one(&stmt, params).await?)
}

async fn query_opt_cached(
    client: &impl GenericClient,
    sql: &'static str,
    params: &[&(dyn ToSql + Sync)],
) -> Result<Option<Row>> {
    let stmt = client.prepare_cached(sql).await?;
    Ok(client.query_opt(&stmt, params).await?)
}

fn ts(unix: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(unix, 0).single().unwrap_or_default()
}

fn nonempty(s: &str) -> Option<&str> {
    (!s.is_empty()).then_some(s)
}

fn today(now: DateTime<Utc>) -> NaiveDate {
    now.date_naive()
}

fn msgs(rows: Vec<Row>) -> Result<Vec<TaskMessage>> {
    rows.iter().map(|r| decode(r.get(0))).collect()
}

fn group_required(group: Option<&str>) -> Result<&str> {
    group.ok_or_else(|| Error::FailedPrecondition("group required".into()))
}

/// Discards a pooled connection and requests cancellation when dropped mid-query.
/// Cancellation alone cannot prevent autocommit; claims use an explicit
/// transaction so dropping them before commit also queues rollback.
struct CancelOnDrop {
    client: Option<deadpool_postgres::Object>,
    tls: MakeRustlsConnect,
}

impl CancelOnDrop {
    fn new(client: deadpool_postgres::Object, tls: MakeRustlsConnect) -> Self {
        Self {
            client: Some(client),
            tls,
        }
    }

    /// Returns the connection to the pool.
    fn release(mut self) {
        self.client.take();
    }
}

impl std::ops::Deref for CancelOnDrop {
    type Target = deadpool_postgres::Object;

    fn deref(&self) -> &Self::Target {
        self.client.as_ref().expect("connection released")
    }
}

impl std::ops::DerefMut for CancelOnDrop {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.client.as_mut().expect("connection released")
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        let Some(obj) = self.client.take() else {
            return;
        };
        let token = obj.cancel_token();
        let client = deadpool_postgres::Object::take(obj);
        let tls = self.tls.clone();
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            rt.spawn(async move {
                let _ = token.cancel_query(tls).await;
                drop(client);
            });
        }
    }
}
