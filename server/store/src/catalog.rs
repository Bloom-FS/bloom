//! The server-level catalog in PostgreSQL: which volumes exist, at which model generation and with which quota, and the leases the background jobs elect their leader with.
//! It holds the volume directory (with each volume's model generation and quota) and the election rows. One schema (`bloom_meta`) per database; a volume's data lives in
//! its own schema `v_<id>` of the same database (one database per server process; isolating tenants = giving each its own database).
use std::future::Future;
use std::sync::{Arc, Mutex};

use tokio_postgres::{Client, NoTls};

use crate::errors::{RecordError, pg_error};
use crate::poison::MutexExt;

/// The PG schema of a volume.
#[must_use]
pub fn schema_of(vol: &str) -> String {
    format!("v_{vol}")
}

/// The catalog's own PostgreSQL session, kept for the life of the process. When PostgreSQL restarts or fails over, or the session's backend is
/// terminated, the session closes; the next call opens a new one (the pool's connections, by contrast, are simply dropped when closed).
pub struct Catalog {
    dsn: String,
    client: Mutex<Arc<Client>>,
    /// held while a new session is opened: callers that find the session closed at the same time open one, not one each
    reopen: tokio::sync::Mutex<()>,
}

fn pe(e: tokio_postgres::Error) -> RecordError {
    pg_error(&e)
}

async fn open(dsn: &str) -> Result<Client, RecordError> {
    let (client, conn) = tokio_postgres::connect(dsn, NoTls).await.map_err(pe)?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(client)
}

impl Catalog {
    pub async fn connect(dsn: &str) -> Result<Self, RecordError> {
        let client = open(dsn).await?;
        // concurrent first starts race inside CREATE ... IF NOT EXISTS: one batch at a time
        client.batch_execute("SELECT pg_advisory_xact_lock(hashtext('bloom_meta_ddl')); \
            CREATE SCHEMA IF NOT EXISTS bloom_meta; \
            CREATE TABLE IF NOT EXISTS bloom_meta.volumes (id text PRIMARY KEY, generation bigint NOT NULL, quota bigint, created timestamptz NOT NULL DEFAULT now()); \
            CREATE TABLE IF NOT EXISTS bloom_meta.election (name text PRIMARY KEY, holder text NOT NULL, until timestamptz NOT NULL)").await.map_err(pe)?;
        Ok(Self {
            dsn: dsn.to_string(),
            client: Mutex::new(Arc::new(client)),
            reopen: tokio::sync::Mutex::new(()),
        })
    }

    /// The session (tests, tools): the current one, or a new one if it was closed.
    pub async fn client(&self) -> Result<Arc<Client>, RecordError> {
        let c = Arc::clone(&self.client.lock_unpoisoned());
        if !c.is_closed() {
            return Ok(c);
        }
        let _one = self.reopen.lock().await;
        let c = Arc::clone(&self.client.lock_unpoisoned());
        if !c.is_closed() {
            return Ok(c); // another caller opened it meanwhile
        }
        let fresh = Arc::new(open(&self.dsn).await?);
        *self.client.lock_unpoisoned() = Arc::clone(&fresh);
        tracing::warn!("the catalog's PostgreSQL session was closed (PostgreSQL restarted?): opened a new one");
        Ok(fresh)
    }

    /// Runs `op` on the session; if the session closes during it, runs it once more on a new session. Every catalog statement can run twice: each
    /// insert, update and delete is idempotent (a second run of one already applied changes nothing), so the retry is safe even when the first run
    /// was applied before the connection dropped.
    async fn run<T, F, Fut>(&self, op: F) -> Result<T, RecordError>
    where
        F: Fn(Arc<Client>) -> Fut,
        Fut: Future<Output = Result<T, tokio_postgres::Error>>,
    {
        match op(self.client().await?).await {
            Err(e) if e.is_closed() => op(self.client().await?).await.map_err(pe),
            r => r.map_err(pe),
        }
    }

    /// Registers the volume if new (born at `born` model generation) and returns its current generation.
    pub async fn ensure_volume(&self, id: &str, born: u64) -> Result<u64, RecordError> {
        let born = born as i64;
        let r = self
            .run(move |c| async move {
                c.execute(
                    "INSERT INTO bloom_meta.volumes (id, generation) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING",
                    &[&id, &born],
                )
                .await?;
                c.query_one("SELECT generation FROM bloom_meta.volumes WHERE id = $1", &[&id])
                    .await
            })
            .await?;
        Ok(r.get::<_, i64>(0) as u64)
    }
    /// The model generation of a registered volume.
    pub async fn generation(&self, id: &str) -> Result<Option<u64>, RecordError> {
        Ok(self
            .run(move |c| async move {
                c.query_opt("SELECT generation FROM bloom_meta.volumes WHERE id = $1", &[&id])
                    .await
            })
            .await?
            .map(|r| r.get::<_, i64>(0) as u64))
    }
    pub async fn exists(&self, id: &str) -> Result<bool, RecordError> {
        Ok(self
            .run(move |c| async move {
                c.query_opt("SELECT 1 FROM bloom_meta.volumes WHERE id = $1", &[&id])
                    .await
            })
            .await?
            .is_some())
    }
    /// Moves the volume's model generation to `to` (never down); returns the generation after the call.
    pub async fn bump_generation(&self, id: &str, to: u64) -> Result<u64, RecordError> {
        let to = to as i64;
        let r = self
            .run(move |c| async move {
                c.query_one(
                    "UPDATE bloom_meta.volumes SET generation = GREATEST(generation, $2) WHERE id = $1 RETURNING generation",
                    &[&id, &to],
                )
                .await
            })
            .await?;
        Ok(r.get::<_, i64>(0) as u64)
    }
    pub async fn volumes(&self) -> Result<Vec<(String, u64, Option<u64>)>, RecordError> {
        let rows = self
            .run(|c| async move {
                c.query("SELECT id, generation, quota FROM bloom_meta.volumes ORDER BY id", &[])
                    .await
            })
            .await?;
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
            .run(move |c| async move {
                c.query_opt("SELECT quota FROM bloom_meta.volumes WHERE id = $1", &[&id])
                    .await
            })
            .await?
            .and_then(|r| r.get::<_, Option<i64>>(0))
            .map(|q| q as u64))
    }
    /// `None` removes the limit.
    pub async fn set_quota(&self, id: &str, limit: Option<u64>) -> Result<(), RecordError> {
        let limit = limit.map(|q| q as i64);
        self.run(move |c| async move {
            c.execute("UPDATE bloom_meta.volumes SET quota = $2 WHERE id = $1", &[&id, &limit])
                .await
        })
        .await?;
        Ok(())
    }
    /// Deletes the volume: its schema (all its data) and its catalog row, in ONE transaction (a multi-statement simple query runs as one implicit transaction,
    /// and nothing else on this shared session can run between its statements). The id must be a volume id (`[A-Za-z0-9_-]`, 1..=64), so it is safe as a literal.
    pub async fn delete_volume(&self, id: &str) -> Result<(), RecordError> {
        if id.is_empty() || id.len() > 64 || !id.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_') {
            return Err(RecordError::UnsupportedType(format!("bad volume id {id:?}")));
        }
        let sql = format!(
            "DROP SCHEMA IF EXISTS \"{}\" CASCADE; DELETE FROM bloom_meta.volumes WHERE id = '{id}'",
            schema_of(id)
        );
        let sql = sql.as_str();
        self.run(move |c| async move { c.batch_execute(sql).await }).await?;
        Ok(())
    }
    /// Lease election: true when `holder` now holds the lease `name` (it was free, expired, or already `holder`'s) for `ttl_ms` more milliseconds.
    pub async fn lead(&self, name: &str, holder: &str, ttl_ms: i64) -> Result<bool, RecordError> {
        let ttl_ms = ttl_ms as f64;
        let r = self.run(move |c| async move {
            c.query_opt("INSERT INTO bloom_meta.election (name, holder, until) VALUES ($1, $2, now() + make_interval(secs => $3::double precision / 1000.0)) \
                ON CONFLICT (name) DO UPDATE SET holder = EXCLUDED.holder, until = EXCLUDED.until WHERE bloom_meta.election.holder = EXCLUDED.holder OR bloom_meta.election.until < now() RETURNING holder", &[&name, &holder, &ttl_ms]).await
        }).await?;
        Ok(r.is_some())
    }
    pub async fn resign(&self, name: &str, holder: &str) -> Result<(), RecordError> {
        self.run(move |c| async move {
            c.execute(
                "DELETE FROM bloom_meta.election WHERE name = $1 AND holder = $2",
                &[&name, &holder],
            )
            .await
        })
        .await?;
        Ok(())
    }
}
