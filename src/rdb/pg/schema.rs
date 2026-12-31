use tokio_postgres::Row;

use super::PgRdb;
use crate::rdb::Result;

/// Schema migrations, applied on connect; migration N brings the database
/// to version N.
const MIGRATIONS: &[&str] = &[
    include_str!("schema.sql"),
    include_str!("schema_2.sql"),
    include_str!("schema_3.sql"),
];
const SCHEMA_VERSION: i32 = MIGRATIONS.len() as i32;
const VERSION_TABLE: &str = "CREATE TABLE IF NOT EXISTS pyasynq_schema_version (
    version integer PRIMARY KEY,
    applied_at timestamptz NOT NULL DEFAULT now()
);";

const FULL_SCHEMA_SQL: &str = concat!(
    "CREATE TABLE IF NOT EXISTS pyasynq_schema_version (\n",
    "    version integer PRIMARY KEY,\n",
    "    applied_at timestamptz NOT NULL DEFAULT now()\n",
    ");\n\n",
    include_str!("schema.sql"),
    "\nINSERT INTO pyasynq_schema_version (version) VALUES (1);\n\n",
    include_str!("schema_2.sql"),
    "\nINSERT INTO pyasynq_schema_version (version) VALUES (2);\n\n",
    include_str!("schema_3.sql"),
    "\nINSERT INTO pyasynq_schema_version (version) VALUES (3);\n",
);

/// The full migration as one static SQL script, for applying it with an
/// external tool (such as `sqlx::Executor::execute`) instead of letting spater
/// migrate on connect.
pub fn migration_sql() -> &'static str {
    FULL_SCHEMA_SQL
}

impl PgRdb {
    pub(super) async fn migrate(&self) -> Result<()> {
        let mut client = self.pool.get().await?;
        let current = |row: Row| row.get::<_, Option<i32>>(0).unwrap_or(0);
        let installed: bool = client
            .query_one(
                "SELECT to_regclass('pyasynq_schema_version') IS NOT NULL",
                &[],
            )
            .await?
            .get(0);
        if installed {
            let row = client
                .query_one("SELECT max(version) FROM pyasynq_schema_version", &[])
                .await?;
            if current(row) >= SCHEMA_VERSION {
                return Ok(());
            }
        }
        let tx = client.transaction().await?;
        tx.execute(
            "SELECT pg_advisory_xact_lock(hashtext('pyasynq_schema'))",
            &[],
        )
        .await?;
        tx.batch_execute(VERSION_TABLE).await?;
        let row = tx
            .query_one("SELECT max(version) FROM pyasynq_schema_version", &[])
            .await?;
        for version in current(row) + 1..=SCHEMA_VERSION {
            tx.batch_execute(MIGRATIONS[version as usize - 1]).await?;
            tx.execute(
                "INSERT INTO pyasynq_schema_version (version) VALUES ($1)",
                &[&version],
            )
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }
}
