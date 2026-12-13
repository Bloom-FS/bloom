//! The server-level catalog in PostgreSQL: which volumes exist, at which model generation and with which quota, and the leases the background jobs elect their leader with.
//! It holds the volume directory (with each volume's model generation and quota) and the election rows. One schema (`bloom_meta`) per database; a volume's data lives in
//! its own schema `v_<id>` of the same database (one database per server process; isolating tenants = giving each its own database).
use tokio_postgres::{Client, NoTls};

use crate::errors::{RecordError, pg_error};

/// The PG schema of a volume.
#[must_use]
pub fn schema_of(vol: &str) -> String {
    format!("v_{vol}")
}

pub struct Catalog {
    client: Client,
}

fn pe(e: tokio_postgres::Error) -> RecordError {
    pg_error(&e)
}

impl Catalog {
    pub async fn connect(dsn: &str) -> Result<Self, RecordError> {
        let (client, conn) = tokio_postgres::connect(dsn, NoTls).await.map_err(pe)?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        // concurrent first starts race inside CREATE ... IF NOT EXISTS: one batch at a time
        client.batch_execute("SELECT pg_advisory_xact_lock(hashtext('bloom_meta_ddl')); \
            CREATE SCHEMA IF NOT EXISTS bloom_meta; \
            CREATE TABLE IF NOT EXISTS bloom_meta.volumes (id text PRIMARY KEY, generation bigint NOT NULL, quota bigint, created timestamptz NOT NULL DEFAULT now()); \
            CREATE TABLE IF NOT EXISTS bloom_meta.election (name text PRIMARY KEY, holder text NOT NULL, until timestamptz NOT NULL)").await.map_err(pe)?;
        Ok(Self { client })
    }

    /// Registers the volume if new (born at `born` model generation) and returns its current generation.
    pub async fn ensure_volume(&self, id: &str, born: u64) -> Result<u64, RecordError> {
        self.client
            .execute(
                "INSERT INTO bloom_meta.volumes (id, generation) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING",
                &[&id, &(born as i64)],
            )
            .await
            .map_err(pe)?;
        let r = self
            .client
            .query_one("SELECT generation FROM bloom_meta.volumes WHERE id = $1", &[&id])
            .await
            .map_err(pe)?;
        Ok(r.get::<_, i64>(0) as u64)
    }
    /// The model generation of a registered volume.
    pub async fn generation(&self, id: &str) -> Result<Option<u64>, RecordError> {
        Ok(self
            .client
            .query_opt("SELECT generation FROM bloom_meta.volumes WHERE id = $1", &[&id])
            .await
            .map_err(pe)?
            .map(|r| r.get::<_, i64>(0) as u64))
    }
    pub async fn exists(&self, id: &str) -> Result<bool, RecordError> {
        Ok(self
            .client
            .query_opt("SELECT 1 FROM bloom_meta.volumes WHERE id = $1", &[&id])
            .await
            .map_err(pe)?
            .is_some())
    }
    /// Moves the volume's model generation to `to` (never down); returns the generation after the call.
    pub async fn bump_generation(&self, id: &str, to: u64) -> Result<u64, RecordError> {
        let r = self.client.query_one("UPDATE bloom_meta.volumes SET generation = GREATEST(generation, $2) WHERE id = $1 RETURNING generation", &[&id, &(to as i64)]).await.map_err(pe)?;
        Ok(r.get::<_, i64>(0) as u64)
    }
    pub async fn volumes(&self) -> Result<Vec<(String, u64, Option<u64>)>, RecordError> {
        let rows = self
            .client
            .query("SELECT id, generation, quota FROM bloom_meta.volumes ORDER BY id", &[])
            .await
            .map_err(pe)?;
        Ok(rows
            .iter()
            .map(|r| {
                (
                    r.get::<_, String>(0),
                    r.get::<_, i64>(1) as u64,
                    r.get::<_, Option<i64>>(2).map(|q| q as u64),
                )
            })
            .collect())
    }
    pub async fn quota(&self, id: &str) -> Result<Option<u64>, RecordError> {
        Ok(self
            .client
            .query_opt("SELECT quota FROM bloom_meta.volumes WHERE id = $1", &[&id])
            .await
            .map_err(pe)?
            .and_then(|r| r.get::<_, Option<i64>>(0))
            .map(|q| q as u64))
    }
    /// `None` removes the limit.
    pub async fn set_quota(&self, id: &str, limit: Option<u64>) -> Result<(), RecordError> {
        self.client
            .execute(
                "UPDATE bloom_meta.volumes SET quota = $2 WHERE id = $1",
                &[&id, &limit.map(|q| q as i64)],
            )
            .await
            .map_err(pe)?;
        Ok(())
    }
    /// Deletes the volume: its schema (all its data) and its catalog row, in ONE transaction (a multi-statement simple query runs as one implicit transaction,
    /// and nothing else on this shared session can run between its statements). The id must be a volume id (`[A-Za-z0-9_-]`, 1..=64), so it is safe as a literal.
    pub async fn delete_volume(&self, id: &str) -> Result<(), RecordError> {
        if id.is_empty() || id.len() > 64 || !id.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_') {
            return Err(RecordError::UnsupportedType(format!("bad volume id {id:?}")));
        }
        self.client
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS \"{}\" CASCADE; DELETE FROM bloom_meta.volumes WHERE id = '{id}'",
                schema_of(id)
            ))
            .await
            .map_err(pe)?;
        Ok(())
    }
    /// Lease election: true when `holder` now holds the lease `name` (it was free, expired, or already `holder`'s) for `ttl_ms` more milliseconds.
    pub async fn lead(&self, name: &str, holder: &str, ttl_ms: i64) -> Result<bool, RecordError> {
        let r = self.client.query_opt("INSERT INTO bloom_meta.election (name, holder, until) VALUES ($1, $2, now() + make_interval(secs => $3::double precision / 1000.0)) \
            ON CONFLICT (name) DO UPDATE SET holder = EXCLUDED.holder, until = EXCLUDED.until WHERE bloom_meta.election.holder = EXCLUDED.holder OR bloom_meta.election.until < now() RETURNING holder", &[&name, &holder, &(ttl_ms as f64)]).await.map_err(pe)?;
        Ok(r.is_some())
    }
    pub async fn resign(&self, name: &str, holder: &str) -> Result<(), RecordError> {
        self.client
            .execute(
                "DELETE FROM bloom_meta.election WHERE name = $1 AND holder = $2",
                &[&name, &holder],
            )
            .await
            .map_err(pe)?;
        Ok(())
    }
    /// The session (tests, tools).
    pub fn client(&self) -> &Client {
        &self.client
    }
}
