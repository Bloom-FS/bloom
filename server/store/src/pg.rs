//! PostgreSQL implementation of [`crate::store::Store`].
//!
//! Layout: one PG schema per volume; one table per record type, `"<schema>"."<type>"(k0.., fp text, val bytea, ver bigint)` (plus `v0 bigint`, the summed field, for a type with a sum index: Chunk) whose
//! primary key columns are the record's primary-key elements in declaration order (so a prefix scan is an index range scan)
//! and whose `val` is an Avro datum (writer schema pinned by the stored model generation,
//! reshaped like `codec::encode`), with the writer fingerprint beside it (`fp`, the same SHA-256 hex) for read-time resolution.
//! Indexes the model uses are maintained in the writing transaction in side tables as append-only delta rows (no unique key, nothing to wait for): `sum` (chunk_ext_bytes)
//! and `max_ever` (dirent_dir_mtime), compacted by `bloom_fold()`.
//! Transactions: READ COMMITTED on one session. Round trips are the cost that matters at a network distance, so: BEGIN is pipelined with the first statement,
//! writes are BUFFERED (read-your-writes through an overlay) and leave in one pipelined flight together with COMMIT, a read-only COMMIT is not awaited,
//! and every write is ONE statement (the index update is a CTE in it). Serializable reads of counters take `FOR UPDATE`.
//!
//! Sessions are volume-agnostic. What belongs to a CONNECTION is [`PgConn`]: the client and its prepared statements (an LRU keyed by the SQL text, which names the
//! schema). What belongs to a VOLUME is [`PgVolume`], one per volume per process, shared by every connection that serves it: the schema, the model generation, the
//! tables known to exist, whether this process set the schema up (CREATE SCHEMA + tables + functions: once per volume per process, not per connection), the
//! quota/statistics snapshot. A [`PgStore`] binds one connection to one volume for the time of a transaction (or of a test's session).
use crate::poison::MutexExt;
use futures::future::BoxFuture;
use std::collections::{HashMap, HashSet};
use std::fmt::Debug;
use std::sync::atomic::{
    AtomicBool, AtomicU32, AtomicU64,
    Ordering::{Acquire, Relaxed, Release},
};
use std::sync::{Arc, Mutex};

use crate::codec::CodecDefinition;
use crate::errors::{RecordError, pg_error};
use crate::index::Index;
use crate::key::{ElementOwned, PrimaryKey};
use crate::metadata::{ModelGeneration, RecordMetadata};
use crate::scan::{
    IndexRecord, RawScanEndKey, RawScanStartKey, ReadMode as RecordReadMode, ScanLimit, ScanProperty, Statistics,
    TupleRange,
};
use apache_avro::types::Value;
use apache_avro::{Schema, from_avro_datum, from_value, to_avro_datum, to_value};
use async_trait::async_trait;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, NoTls, Row, Statement};

use crate::store::Store;

pub const SUM_SHARDS: i32 = 16;

fn pgerr(e: tokio_postgres::Error) -> RecordError {
    pg_error(&e)
}
fn aerr(e: apache_avro::Error) -> RecordError {
    RecordError::GenericAvroError(Box::new(e))
}
fn unsup(m: impl Into<String>) -> RecordError {
    RecordError::UnsupportedType(m.into())
}
/// True when the error is a PG serialization failure / deadlock (SQLSTATE 40001 / 40P01): the caller retries the transaction.
#[must_use]
pub fn is_retryable(e: &RecordError) -> bool {
    e.is_retryable()
}

/// Parsed writer/reader schemas by fingerprint (built once from the model).
pub struct PgCodec {
    by_fp: HashMap<String, Schema>,
}
impl PgCodec {
    pub fn new(meta: &RecordMetadata) -> Result<Self, RecordError> {
        let mut by_fp = HashMap::new();
        for rev in meta.schemas() {
            let s = Schema::parse_str(rev.schema()).map_err(aerr)?;
            by_fp.insert(rev.fingerprint().as_str().to_string(), s);
        }
        Ok(Self { by_fp })
    }
}

/// Which side tables an indexed record type feeds (the model's two indexes; not derived from the `Index` declarations).
#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Sum,
    MaxEver,
}
struct Spec {
    rtype: &'static str,
    name: &'static str,
    kind: Kind,
    value_field: &'static str,
    group: &'static [&'static str],
}
const SPECS: &[Spec] = &[
    Spec {
        rtype: "Chunk",
        name: "chunk_ext_bytes",
        kind: Kind::Sum,
        value_field: "ext_len",
        group: &["layer"],
    },
    Spec {
        rtype: "Dirent",
        name: "dirent_dir_mtime",
        kind: Kind::MaxEver,
        value_field: "mtime_ns",
        group: &["layer", "parent"],
    },
];

/// Pool connections opened and closed by this process (every [`PgConn`]), prepared statements and the ones the LRU closed: the server's metrics read them.
pub static CONNS_OPENED: AtomicU64 = AtomicU64::new(0);
pub static CONNS_CLOSED: AtomicU64 = AtomicU64::new(0);
pub static STMTS_PREPARED: AtomicU64 = AtomicU64::new(0);
pub static STMTS_EVICTED: AtomicU64 = AtomicU64::new(0);

/// `BEGIN` text: READ COMMITTED by default, `PG_ISO=serializable|repeatable` to run the whole workload under a stronger isolation level (read once).
fn begin_sql() -> &'static str {
    static B: std::sync::OnceLock<&'static str> = std::sync::OnceLock::new();
    B.get_or_init(|| match std::env::var("PG_ISO").as_deref() {
        Ok("serializable") => "BEGIN ISOLATION LEVEL SERIALIZABLE",
        Ok("repeatable") => "BEGIN ISOLATION LEVEL REPEATABLE READ",
        _ => "BEGIN",
    })
}
/// How old a quota/statistics snapshot may be (`BLOOMD_PG_STATS_TTL_MS`, default 20 ms; read once).
fn stats_ttl() -> std::time::Duration {
    static T: std::sync::OnceLock<std::time::Duration> = std::sync::OnceLock::new();
    *T.get_or_init(|| {
        std::time::Duration::from_millis(
            std::env::var("BLOOMD_PG_STATS_TTL_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(20),
        )
    })
}
/// Prepared statements one connection keeps (`BLOOMD_PG_STMT_CACHE`, default 256, at least 16; read once; a volume uses about 75 to 160, the server holds
/// some 25 to 50 KB per statement). Each is a prepared statement held by the server
/// session; the least recently used one is closed when a new one needs the room, so a connection that served many volumes holds at most this many.
pub fn stmt_cache_cap() -> usize {
    static N: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *N.get_or_init(|| {
        std::env::var("BLOOMD_PG_STMT_CACHE")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(256)
            .max(16)
    })
}

/// The prepared statements of one connection by SQL text (the text names the schema), least recently used out first. Each entry belongs to one incarnation
/// (`epoch`) of its volume: a statement prepared before the volume was deleted (or before its schema was found missing) is never handed out again.
#[derive(Default)]
struct StmtCache {
    map: HashMap<String, Cached>,
    tick: u64,
}
struct Cached {
    st: Statement,
    epoch: u64,
    used: u64,
}
impl StmtCache {
    fn get(&mut self, sql: &str, epoch: u64) -> Option<Statement> {
        self.tick += 1;
        let t = self.tick;
        match self.map.get_mut(sql) {
            Some(c) if c.epoch == epoch => {
                c.used = t;
                Some(c.st.clone())
            }
            _ => None,
        }
    }
    /// Keeps `st`; when full, closes the least recently used statement (dropping the last handle of a tokio-postgres `Statement` closes it on the server).
    fn put(&mut self, sql: &str, epoch: u64, st: Statement, cap: usize) {
        self.tick += 1;
        if !self.map.contains_key(sql) {
            while self.map.len() >= cap {
                let Some(old) = self.map.iter().min_by_key(|(_, c)| c.used).map(|(k, _)| k.clone()) else {
                    break;
                };
                self.map.remove(&old);
                STMTS_EVICTED.fetch_add(1, Relaxed);
            }
        }
        self.map.insert(
            sql.to_string(),
            Cached {
                st,
                epoch,
                used: self.tick,
            },
        );
    }
}

/// One PostgreSQL connection, usable for any volume (every statement is schema-qualified), one transaction at a time: the client and its statement cache.
pub struct PgConn {
    client: Client,
    stmts: Mutex<StmtCache>,
    /// the epoch of the volume it served last (the pool prefers a connection whose statements are already prepared)
    last_epoch: AtomicU64,
}
impl PgConn {
    /// Opens a connection. Nothing else: no schema work (see [`PgVolume::ensure_ready`]).
    pub async fn connect(dsn: &str) -> Result<Arc<Self>, RecordError> {
        let (client, conn) = tokio_postgres::connect(dsn, NoTls).await.map_err(pgerr)?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        CONNS_OPENED.fetch_add(1, Relaxed);
        Ok(Arc::new(Self {
            client,
            stmts: Mutex::new(StmtCache::default()),
            last_epoch: AtomicU64::new(0),
        }))
    }
    pub fn client(&self) -> &Client {
        &self.client
    }
    /// True when the connection to the database is gone.
    pub fn is_closed(&self) -> bool {
        self.client.is_closed()
    }
    /// The epoch of the volume this connection served last.
    pub fn last_epoch(&self) -> u64 {
        self.last_epoch.load(Relaxed)
    }
    /// Prepared statements held now.
    pub fn cached_statements(&self) -> usize {
        self.stmts.lock_unpoisoned().map.len()
    }
    /// The prepared statement of `sql` for incarnation `epoch` of its volume: from the cache, else prepared now (one round trip) and kept.
    pub async fn stmt(&self, epoch: u64, sql: &str) -> Result<Statement, tokio_postgres::Error> {
        if let Some(s) = self.stmts.lock_unpoisoned().get(sql, epoch) {
            return Ok(s);
        }
        let s = self.client.prepare(sql).await?;
        STMTS_PREPARED.fetch_add(1, Relaxed);
        self.stmts
            .lock_unpoisoned()
            .put(sql, epoch, s.clone(), stmt_cache_cap());
        Ok(s)
    }
}
impl Drop for PgConn {
    fn drop(&mut self) {
        CONNS_CLOSED.fetch_add(1, Relaxed);
    }
}

/// Process-unique incarnation numbers of volumes (part of the statement cache key).
static EPOCHS: AtomicU64 = AtomicU64::new(1);
fn fresh_epoch() -> u64 {
    EPOCHS.fetch_add(1, Relaxed)
}

/// A quota/statistics snapshot: when it was read, the volume's commit count it was read at, (quota limit, record count, bytes).
#[derive(Clone, Copy)]
struct StatsSnap {
    at: std::time::Instant,
    commits: u64,
    quota: Option<u64>,
    cnt: i64,
    bytes: i64,
}

/// What this process knows about one volume, shared by every connection that serves it (one per volume per process; a deleted volume's goes with it).
pub struct PgVolume {
    schema: String,
    /// the volume id (the schema is `v_<id>`)
    volume: String,
    meta: Arc<RecordMetadata>,
    codec: Arc<PgCodec>,
    /// the model generation the next transactions are opened at
    generation: AtomicU64,
    /// this incarnation of the volume (process-unique): part of the statement cache key, renewed by [`Self::invalidate`]
    epoch: AtomicU64,
    /// the schema, its tables and its functions were set up (or checked) by this process
    ready: AtomicBool,
    init: tokio::sync::Mutex<()>,
    /// record types whose table is known to exist (a table never disappears while the volume lives)
    tables: Mutex<HashSet<String>>,
    /// round-robin shard of the index delta rows
    shard: AtomicU32,
    /// the last read of (quota limit, record count, bytes): racy by design (a snapshot at most `stats_ttl` old, the deletion reserve absorbs it), a transaction's
    /// own growth is added on top; a commit with writes on the volume (`commits`) makes it stale
    stats: Mutex<Option<StatsSnap>>,
    commits: AtomicU64,
}
impl PgVolume {
    pub fn new(schema: &str, meta: Arc<RecordMetadata>, codec: Arc<PgCodec>, generation: ModelGeneration) -> Arc<Self> {
        Arc::new(Self {
            schema: schema.to_string(),
            volume: schema.strip_prefix("v_").unwrap_or(schema).to_string(),
            meta,
            codec,
            generation: AtomicU64::new(generation.0),
            epoch: AtomicU64::new(fresh_epoch()),
            ready: AtomicBool::new(false),
            init: tokio::sync::Mutex::new(()),
            tables: Mutex::new(HashSet::new()),
            shard: AtomicU32::new(0),
            stats: Mutex::new(None),
            commits: AtomicU64::new(0),
        })
    }
    pub fn schema(&self) -> &str {
        &self.schema
    }
    pub fn generation(&self) -> ModelGeneration {
        ModelGeneration(self.generation.load(Acquire))
    }
    /// The next transactions of the volume run at `g` (the ones in flight keep the generation they started with).
    pub fn set_generation(&self, g: ModelGeneration) {
        self.generation.store(g.0, Release);
    }
    pub fn epoch(&self) -> u64 {
        self.epoch.load(Acquire)
    }
    /// Forgets that the schema was set up and starts a new incarnation: the next transaction sets the schema up again (idempotent) and no connection uses a
    /// statement prepared before. For a volume whose schema was dropped (or found missing).
    pub fn invalidate(&self) {
        self.ready.store(false, Release);
        self.epoch.store(fresh_epoch(), Release);
        *self.stats.lock_unpoisoned() = None;
    }
    fn next_shard(&self) -> i32 {
        (self.shard.fetch_add(1, Relaxed) % SUM_SHARDS as u32) as i32
    }
    fn tbl(&self, rt: &str) -> String {
        format!("\"{}\".\"{}\"", self.schema, rt.to_lowercase())
    }
    fn idx_tbl(&self, name: &str) -> String {
        format!("\"{}\".\"idx_{}\"", self.schema, name)
    }
    fn stats_tbl(&self, name: &str) -> String {
        format!("\"{}\".\"{name}\"", self.schema)
    }

    /// Sets the volume up once per process (and again after [`Self::invalidate`]): the schema, the tables of the model and the functions. Runs on `client`
    /// outside any transaction; concurrent callers wait for the first one.
    pub async fn ensure_ready(&self, client: &Client) -> Result<(), RecordError> {
        if self.ready.load(Acquire) {
            return Ok(());
        }
        let _g = self.init.lock().await;
        if self.ready.load(Acquire) {
            return Ok(());
        }
        self.setup(client).await?;
        self.ready.store(true, Release);
        Ok(())
    }
    async fn setup(&self, client: &Client) -> Result<(), RecordError> {
        let schema = &self.schema;
        client
            .batch_execute(&format!("CREATE SCHEMA IF NOT EXISTS \"{schema}\""))
            .await
            .map_err(pgerr)?;
        // `bloom_require(ok)`: raises SQLSTATE 40001 when `ok` is false. A guarded write or a read validation fails through it, which aborts the whole transaction (the COMMIT that
        // follows in the same flight then rolls back) and makes the runner redo it.
        let have: bool = client
            .query_one(
                "SELECT to_regprocedure($1) IS NOT NULL",
                &[&format!("\"{schema}\".bloom_require(boolean)")],
            )
            .await
            .map_err(pgerr)?
            .get(0);
        if !have {
            let _ = client.batch_execute(&format!("CREATE FUNCTION \"{schema}\".bloom_require(ok boolean) RETURNS int LANGUAGE plpgsql AS $f$ BEGIN IF ok THEN RETURN 1; END IF; RAISE EXCEPTION 'serialization conflict' USING ERRCODE = '40001'; END $f$")).await;
        }
        // `bloom_fold()`: moves the size deltas the writes appended into the totals (one folder at a time per volume)
        self.ensure_all(client).await?;
        // Replace the function only when its stored body differs from this binary's: `CREATE OR REPLACE` on every connect raced with other connects ("tuple concurrently updated").
        let fold_src = format!(
            "BEGIN \
                IF NOT pg_try_advisory_xact_lock(hashtext('bloom_fold:{schema}')) THEN RETURN 0; END IF; \
                WITH d AS (DELETE FROM \"{schema}\".stats_delta RETURNING name, cnt, bytes), a AS (SELECT name, sum(cnt) AS c, sum(bytes) AS b FROM d GROUP BY name) \
                INSERT INTO \"{schema}\".stats (name, cnt, bytes) SELECT name, c, b FROM a ON CONFLICT (name) DO UPDATE SET cnt = \"{schema}\".stats.cnt + EXCLUDED.cnt, bytes = \"{schema}\".stats.bytes + EXCLUDED.bytes; \
                WITH d AS (DELETE FROM \"{schema}\".idx_chunk_ext_bytes WHERE g0 IN (SELECT g0 FROM \"{schema}\".idx_chunk_ext_bytes GROUP BY g0 HAVING count(*) > 64) RETURNING g0, v) \
                INSERT INTO \"{schema}\".idx_chunk_ext_bytes (g0, shard, v) SELECT g0, 0, sum(v) FROM d GROUP BY g0; \
                WITH d AS (DELETE FROM \"{schema}\".idx_dirent_dir_mtime WHERE (g0, g1) IN (SELECT g0, g1 FROM \"{schema}\".idx_dirent_dir_mtime GROUP BY g0, g1 HAVING count(*) > 64) RETURNING g0, g1, v) \
                INSERT INTO \"{schema}\".idx_dirent_dir_mtime (g0, g1, shard, v) SELECT g0, g1, 0, max(v) FROM d GROUP BY g0, g1; \
                RETURN 1; END"
        );
        let same: bool = client
            .query_one(
                "SELECT COALESCE((SELECT prosrc = $2 FROM pg_proc WHERE oid = to_regprocedure($1)), false)",
                &[&format!("\"{schema}\".bloom_fold()"), &fold_src],
            )
            .await
            .map_err(pgerr)?
            .get(0);
        if !same {
            let _ = client.batch_execute(&format!("CREATE OR REPLACE FUNCTION \"{schema}\".bloom_fold() RETURNS int LANGUAGE plpgsql AS $f${fold_src}$f$")).await;
        }
        Ok(())
    }
    /// SQL column type of the primary-key fields of a record type, from its reader schema.
    fn pk_types(&self, t: &crate::metadata::RecordType) -> Result<Vec<&'static str>, RecordError> {
        let rev = self
            .meta
            .schema_for(t.name())
            .ok_or_else(|| unsup(format!("pg: no reader schema for {}", t.name())))?;
        let schema = self
            .codec
            .by_fp
            .get(rev.fingerprint().as_str())
            .ok_or_else(|| unsup("pg: reader schema not in codec"))?;
        let Schema::Record(rec) = schema else {
            return Err(unsup("pg: record schema expected"));
        };
        t.primary_key_fields()
            .iter()
            .map(|pk| {
                let f = rec
                    .fields
                    .iter()
                    .find(|f| &f.name == pk)
                    .ok_or_else(|| unsup(format!("pg: primary key field {pk} missing")))?;
                Ok(match f.schema {
                    Schema::Long | Schema::Int => "bigint",
                    Schema::String => "text COLLATE \"C\"",
                    Schema::Bytes => "bytea",
                    Schema::Boolean => "boolean",
                    _ => return Err(unsup(format!("pg: unsupported key type of {pk}"))),
                })
            })
            .collect()
    }
    /// Creates the tables of every record type of the model, and the side tables of the indexes, in ONE batch under an advisory lock (concurrent first connections take turns).
    /// Idempotent; runs outside any transaction.
    async fn ensure_all(&self, client: &Client) -> Result<(), RecordError> {
        // Every relation already there (the normal case: a volume this process meets again): no DDL at all. `CREATE INDEX IF NOT EXISTS` takes a SHARE lock on its table before it notices the
        // index exists, which waits for in-flight writers and has produced deadlocks (40P01) between a new connection and busy transactions.
        let mut want: Vec<String> = Vec::new();
        for t in self.meta.types() {
            want.push(self.tbl(t.name()));
            for sp in SPECS.iter().filter(|s| s.rtype == t.name()) {
                want.push(self.idx_tbl(sp.name));
            }
        }
        want.push(self.stats_tbl("stats"));
        want.push(self.stats_tbl("stats_delta"));
        let first: i64 = client
            .query_one(
                "SELECT count(*) FROM unnest($1::text[]) AS n WHERE to_regclass(n) IS NOT NULL",
                &[&want],
            )
            .await
            .map_err(pgerr)?
            .get(0);
        let all_types = || {
            self.meta
                .types()
                .iter()
                .map(|t| t.name().to_string())
                .collect::<Vec<_>>()
        };
        if first as usize == want.len() {
            self.tables.lock_unpoisoned().extend(all_types());
            return Ok(());
        }
        // Missing relations: take the per-volume DDL lock for the whole session, look again (the connection that held it may just have created everything: a second full run of the
        // CREATE ... IF NOT EXISTS batch would again take the table locks that deadlock with a running bloom_fold()), and only then run the DDL.
        let key = format!("bloom_ddl:{}", self.schema);
        client
            .execute("SELECT pg_advisory_lock(hashtext($1))", &[&key])
            .await
            .map_err(pgerr)?;
        let r = self.ensure_all_locked(client, &want).await;
        let _ = client.execute("SELECT pg_advisory_unlock(hashtext($1))", &[&key]).await;
        r?;
        self.tables.lock_unpoisoned().extend(all_types());
        Ok(())
    }
    async fn ensure_all_locked(&self, client: &Client, want: &[String]) -> Result<(), RecordError> {
        let present: i64 = client
            .query_one(
                "SELECT count(*) FROM unnest($1::text[]) AS n WHERE to_regclass(n) IS NOT NULL",
                &[&want],
            )
            .await
            .map_err(pgerr)?
            .get(0);
        if present as usize == want.len() {
            return Ok(());
        }
        let mut ddl = format!("SELECT pg_advisory_xact_lock(hashtext('bloom_ddl:{}')); ", self.schema);
        for t in self.meta.types() {
            let types = self.pk_types(t)?;
            let rt = t.name();
            let cols: Vec<String> = types.iter().enumerate().map(|(i, ty)| format!("k{i} {ty}")).collect();
            let pkc: Vec<String> = (0..types.len()).map(|i| format!("k{i}")).collect();
            let v0 = if SPECS.iter().any(|s| s.rtype == rt && s.kind == Kind::Sum) {
                ", v0 bigint NOT NULL DEFAULT 0"
            } else {
                ""
            };
            ddl.push_str(&format!("CREATE TABLE IF NOT EXISTS {} ({}, fp text NOT NULL, val bytea NOT NULL, ver bigint NOT NULL DEFAULT 0{v0}, PRIMARY KEY({})) WITH (fillfactor=70, autovacuum_vacuum_scale_factor=0.05, autovacuum_vacuum_threshold=100, autovacuum_analyze_scale_factor=0.1); ", self.tbl(rt), cols.join(", "), pkc.join(", ")));
            for sp in SPECS.iter().filter(|s| s.rtype == rt) {
                let g: Vec<String> = (0..sp.group.len()).map(|i| format!("g{i} bigint")).collect();
                let gp: Vec<String> = (0..sp.group.len()).map(|i| format!("g{i}")).collect();
                // append-only deltas (no unique key, so concurrent writers never wait on one another); bloom_fold() compacts them
                ddl.push_str(&format!("CREATE TABLE IF NOT EXISTS {t} ({}, shard int, v bigint NOT NULL) WITH (fillfactor=100, autovacuum_vacuum_scale_factor=0.0, autovacuum_vacuum_threshold=200); CREATE INDEX IF NOT EXISTS \"{}_g\" ON {t} ({}); ", g.join(", "), format!("ix_{}", sp.name), gp.join(", "), t = self.idx_tbl(sp.name)));
            }
        }
        ddl.push_str(&format!("CREATE TABLE IF NOT EXISTS {} (name text PRIMARY KEY, cnt bigint NOT NULL, bytes bigint NOT NULL); CREATE TABLE IF NOT EXISTS {} (name text NOT NULL, cnt bigint NOT NULL, bytes bigint NOT NULL) WITH (autovacuum_vacuum_scale_factor=0.0, autovacuum_vacuum_threshold=500, autovacuum_vacuum_cost_delay=0);", self.stats_tbl("stats"), self.stats_tbl("stats_delta")));
        client.batch_execute(&ddl).await.map_err(pgerr)?;
        Ok(())
    }
}

/// One connection bound to one volume: the transaction state (what `Store` calls run against). The retry runner binds a pooled connection to the volume for
/// the time of one `run`; a standalone [`PgStore::connect`] binds a connection of its own (tests, tools).
pub struct Inner {
    conn: Arc<PgConn>,
    vol: Arc<PgVolume>,
    /// the model generation of this binding (the volume's when it was bound): stable for every attempt of a transaction
    generation: ModelGeneration,
    /// serializable reads take `FOR UPDATE` (pessimistic read conflict): a test knob of the handle, off in the server
    ser_for_update: AtomicBool,
    tx: Mutex<Tx>,
}

type Params = Vec<Box<dyn ToSql + Sync + Send>>;
struct Write {
    st: Statement,
    params: Params,
    what: String,
}
/// The open transaction: BEGIN not yet sent, the buffered writes, and the overlay of what they wrote (`None` = deleted) for read-your-writes.
#[derive(Default)]
struct Tx {
    need_begin: bool,
    /// BEGIN has been sent and the transaction has not ended yet
    open: bool,
    writes: Vec<Write>,
    overlay: HashMap<String, Option<(String, Vec<u8>)>>,
    dirty: HashSet<String>,
    /// rows read in this transaction with their version (a repeated read of a key is served locally: it also makes a concurrent prefetch pay off)
    cache: HashMap<String, Option<(String, Vec<u8>, i64)>>,
    /// the keys read in SERIALIZABLE mode: `ver` is the version read, `None` = the key was absent. A write of such a key is a compare-and-set,
    /// and at commit the ones this transaction did not write are re-validated in the same flight as COMMIT.
    reads: HashMap<String, ReadRec>,
    /// range reads: re-run at commit, the answer must be the same (row count and sum of row versions)
    scans: Vec<ScanRec>,
    /// the keys this transaction wrote or deleted, by type: a range validation leaves them out (they are compare-and-set, and a transaction never conflicts with itself)
    written: HashMap<String, Vec<Vec<ElementOwned>>>,
    /// what this transaction added to the record count and bytes so far (the statistics it reads include it: read-your-writes on a counter)
    own_cnt: i64,
    own_bytes: i64,
}
/// A serializable range read: what it returned (key, version of each row) and, when a limit cut it, the last key (the range actually read ends there).
struct ScanRec {
    rt: String,
    start: RawScanStartKey,
    end: RawScanEndKey,
    ncols: usize,
    rows: Vec<(Vec<ElementOwned>, i64)>,
    last: Option<Vec<ElementOwned>>,
}
struct ReadRec {
    rt: String,
    pk: Vec<ElementOwned>,
    ver: Option<i64>,
    from_scan: bool,
}
#[derive(Clone, Copy)]
enum Guard {
    Blind,
    Cas(i64),
    New,
}
fn overlay_key(rt: &str, pk: &[ElementOwned]) -> String {
    format!("{rt}\u{1}{pk:?}")
}
/// Order of two key elements as PostgreSQL orders the key columns (bigint; text COLLATE "C" = bytes; bytea; boolean); `None` for anything else.
fn cmp_element(a: &ElementOwned, b: &ElementOwned) -> Option<std::cmp::Ordering> {
    match (a, b) {
        (ElementOwned::Int(x), ElementOwned::Int(y)) => Some(x.cmp(y)),
        (ElementOwned::String(x), ElementOwned::String(y)) => Some(x.as_bytes().cmp(y.as_bytes())),
        (ElementOwned::Bytes(x), ElementOwned::Bytes(y)) => Some(x.cmp(y)),
        (ElementOwned::Bool(x), ElementOwned::Bool(y)) => Some(x.cmp(y)),
        _ => None,
    }
}
/// The SQL row comparison `(k0..km) <op> (b0..bm)` of the first `b.len()` elements of key `k` with bound `b`, as an ordering (`None`: not comparable).
fn cmp_prefix(k: &[ElementOwned], b: &[ElementOwned]) -> Option<std::cmp::Ordering> {
    if b.is_empty() || b.len() > k.len() {
        return None;
    }
    for (x, y) in k.iter().zip(b) {
        match cmp_element(x, y)? {
            std::cmp::Ordering::Equal => {}
            o => return Some(o),
        }
    }
    Some(std::cmp::Ordering::Equal)
}
impl ScanRec {
    /// Whether key `k` lies in the range this read actually covered: the bounds of `scan_where` and, for a read cut by its limit, up to its last key. Must never say yes for a key
    /// outside the SQL range (a key it covers and did not return is written as a plain INSERT); an element it cannot order counts as outside.
    fn covers(&self, k: &[ElementOwned]) -> bool {
        use std::cmp::Ordering::{Greater, Less};
        let at = |b: &[ElementOwned], f: fn(std::cmp::Ordering) -> bool| cmp_prefix(k, b).is_some_and(f);
        let start = match &self.start {
            RawScanStartKey::Beginning => true,
            RawScanStartKey::From(b) => at(b, |o| o != Less),
            RawScanStartKey::After(b) => at(b, |o| o == Greater),
        };
        let end = match &self.end {
            RawScanEndKey::End => true,
            RawScanEndKey::KeyPrefix(b) => at(b, |o| o != Greater),
            RawScanEndKey::Before(b) => at(b, |o| o == Less),
            RawScanEndKey::ElementPrefix(e) => match e.split_last() {
                Some((ElementOwned::String(last), head)) => {
                    let mut upper = head.to_vec();
                    upper.push(ElementOwned::String(format!("{last}\u{10FFFF}")));
                    let mut lower = head.to_vec();
                    lower.push(ElementOwned::String(last.clone()));
                    at(&upper, |o| o == Less) && at(&lower, |o| o != Less)
                }
                _ => false,
            },
        };
        start && end && self.last.as_ref().map_or(true, |l| at(l, |o| o != Greater))
    }
}

impl Inner {
    /// Drops the whole volume (tests): its schema, and what this process knew about it.
    pub async fn drop_schema(&self) -> Result<(), RecordError> {
        self.conn
            .client
            .batch_execute(&format!("DROP SCHEMA IF EXISTS \"{}\" CASCADE", self.vol.schema))
            .await
            .map_err(pgerr)?;
        self.vol.tables.lock_unpoisoned().clear();
        self.vol.invalidate();
        Ok(())
    }
    /// Starts a transaction. Nothing is sent: BEGIN leaves with the first statement. A volume this process has not set up yet (or whose schema was found
    /// missing) is set up first, on this connection, outside the transaction.
    pub async fn begin(&self) -> Result<(), RecordError> {
        if std::env::var_os("PG_TRACE").is_some() {
            eprintln!("  (begin: lazy)");
        }
        self.vol.ensure_ready(&self.conn.client).await?;
        *self.tx.lock_unpoisoned() = Tx {
            need_begin: true,
            ..Tx::default()
        };
        Ok(())
    }
    /// A PostgreSQL error of a statement of this volume. A missing schema, table or function (3F000, 42P01, 42883: the schema was dropped behind this process's
    /// back) makes the volume set itself up again at the next transaction, with statements prepared anew.
    fn pgerr(&self, e: tokio_postgres::Error) -> RecordError {
        let missing = e
            .code()
            .is_some_and(|c| matches!(c.code(), "3F000" | "42P01" | "42883"));
        let r = pgerr(e);
        if missing {
            tracing::warn!(schema = %self.vol.schema, error = %r, "volume schema incomplete: it is set up again at the next transaction");
            self.vol.invalidate();
        }
        r
    }
    /// Ends the transaction: the buffered writes and COMMIT leave in ONE pipelined flight (one round trip); a transaction that only read is committed without waiting.
    pub async fn commit(&self) -> Result<(), RecordError> {
        self.flush(true).await
    }
    pub async fn rollback(&self) -> Result<(), RecordError> {
        let began = {
            let mut t = self.tx.lock_unpoisoned();
            let began = t.open;
            *t = Tx::default();
            began
        };
        if began {
            self.fire("ROLLBACK").await;
        }
        Ok(())
    }
    /// The body of a WRITE transaction failed with a permanent error (an errno): re-validates the reads it recorded (point reads FOR SHARE, ranges by count + hash, its own keys left
    /// out, as at commit) in ONE flight that ends with ROLLBACK, before the error is answered. `Err(40001)` when a read changed since it was taken: the error may come from that stale
    /// read (a duplicate Batch that read its seq marker before the first copy committed meets the first copy's effects), the caller redoes the body. `Ok` otherwise, also when
    /// nothing was read or sent or the check could not run (an aborted transaction): the error stands as it is. Nothing is written either way; the transaction is over.
    pub async fn recheck_and_rollback(&self) -> Result<(), RecordError> {
        let (reads, scans, written, open) = {
            let mut t = self.tx.lock_unpoisoned();
            let reads = t
                .reads
                .values()
                .filter(|r| !r.from_scan && !t.overlay.contains_key(&overlay_key(&r.rt, &r.pk)))
                .map(|r| (r.rt.clone(), r.pk.clone(), r.ver))
                .collect::<Vec<_>>();
            let scans = std::mem::take(&mut t.scans);
            let written = t.written.clone();
            let open = t.open;
            *t = Tx::default();
            (reads, scans, written, open)
        };
        if !open {
            return Ok(());
        }
        let built: Result<Vec<Write>, RecordError> = async {
            let mut out = if reads.is_empty() {
                Vec::new()
            } else {
                self.validations(reads).await?
            };
            for sc in &scans {
                out.push(
                    self.scan_validation(sc, written.get(&sc.rt).map_or(&[][..], |v| v.as_slice()))
                        .await?,
                );
            }
            Ok(out)
        }
        .await;
        let stmts = match built {
            Ok(s) if !s.is_empty() => s,
            _ => {
                self.fire("ROLLBACK").await;
                return Ok(());
            }
        };
        let refs: Vec<Vec<&(dyn ToSql + Sync)>> = stmts
            .iter()
            .map(|w| w.params.iter().map(|b| &**b as &(dyn ToSql + Sync)).collect())
            .collect();
        let mut futs: Vec<BoxFuture<'_, Result<(), tokio_postgres::Error>>> = Vec::with_capacity(stmts.len() + 1);
        for (w, r) in stmts.iter().zip(&refs) {
            futs.push(Box::pin(
                async move { self.conn.client.query(&w.st, r).await.map(|_| ()) },
            ));
        }
        futs.push(Box::pin(async { self.conn.client.batch_execute("ROLLBACK").await }));
        let results = futures::future::join_all(futs).await;
        if results
            .iter()
            .any(|r| matches!(r, Err(e) if e.code().is_some_and(|c| c.code() == "40001")))
        {
            return Err(RecordError::Pg {
                code: "40001".into(),
                message: "a read changed before the error was answered".into(),
            });
        }
        Ok(())
    }
    /// Sends a statement without waiting for its answer (the request is queued on the connection before this returns; the answer is discarded).
    async fn fire(&self, sql: &'static str) {
        if std::env::var_os("PG_TRACE").is_some() {
            eprintln!("  SQL {sql} (not awaited)");
        }
        let mut f = Box::pin(self.conn.client.batch_execute(sql));
        let _ = futures::poll!(f.as_mut());
    }
    fn take_begin(&self) -> bool {
        let mut t = self.tx.lock_unpoisoned();
        let nb = std::mem::replace(&mut t.need_begin, false);
        if nb {
            t.open = true;
        }
        nb
    }
    /// A read; BEGIN, if still owed, is pipelined with it.
    async fn read_query(&self, st: &Statement, params: &[&(dyn ToSql + Sync)]) -> Result<Vec<Row>, RecordError> {
        if self.take_begin() {
            let (b, r) = futures::join!(
                self.conn.client.batch_execute(begin_sql()),
                self.conn.client.query(st, params)
            );
            b.map_err(|e| self.pgerr(e))?;
            r.map_err(|e| self.pgerr(e))
        } else {
            self.conn.client.query(st, params).await.map_err(|e| self.pgerr(e))
        }
    }
    /// A scan of `rt` must see this transaction's writes to `rt`: they are sent first. Writes to other types stay buffered (no round trip).
    async fn flush_if_dirty(&self, rt: &str) -> Result<(), RecordError> {
        if self.tx.lock_unpoisoned().dirty.contains(rt) {
            self.flush(false).await
        } else {
            Ok(())
        }
    }
    /// Sends the buffered writes (and, when `commit`, the read validation and COMMIT) as one pipelined flight and waits for all answers.
    async fn flush(&self, commit: bool) -> Result<(), RecordError> {
        let (mut writes, nb, reads, scans, written, check) = {
            let mut t = self.tx.lock_unpoisoned();
            if t.writes.is_empty() && !commit {
                return Ok(());
            }
            t.dirty.clear();
            let writes = std::mem::take(&mut t.writes);
            // A transaction that wrote ANYTHING re-validates its reads in its final flight: also when every write already left before it (a scan of a type it had written sends
            // the buffered writes early, e.g. the quota re-check's Chunk-index scan), so the final flight carries no write. `written` holds every key written over the
            // transaction's life (it is only cleared at commit): the range checks leave all of them out.
            let check = commit && (!writes.is_empty() || !t.written.is_empty());
            let reads = if check {
                t.reads
                    .values()
                    .filter(|r| !r.from_scan && !t.overlay.contains_key(&overlay_key(&r.rt, &r.pk)))
                    .map(|r| (r.rt.clone(), r.pk.clone(), r.ver))
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            };
            let scans = if check {
                std::mem::take(&mut t.scans)
            } else {
                Vec::new()
            };
            let written = if check { t.written.clone() } else { HashMap::new() };
            let nb = std::mem::replace(&mut t.need_begin, false);
            if nb {
                t.open = true;
            }
            (writes, nb, reads, scans, written, check)
        };
        if commit {
            let mut t = self.tx.lock_unpoisoned();
            t.overlay.clear();
            t.cache.clear();
            t.reads.clear();
            t.scans.clear();
            t.written.clear();
            t.own_cnt = 0;
            t.own_bytes = 0;
            t.open = false;
        }
        if writes.is_empty() && !check {
            if commit && !nb {
                self.fire("COMMIT").await;
            } // read-only: nothing to validate, nothing to wait for
            return Ok(());
        }
        if std::env::var_os("PG_TRACE_READS").is_some() {
            for (rt, pk, ver) in &reads {
                eprintln!("  VALIDATE {rt} {pk:?} ver={ver:?}");
            }
        }
        // The flight order is what makes validation atomic with the commit: (1) an advisory lock per scanned range (two check-then-insert transactions on one range take turns),
        // (2) the point reads re-validated with FOR SHARE (a concurrent writer of the row waits for us, or we see its new version), (3) our writes (compare-and-set takes the row
        // locks, waiting for any validator), (4) the range reads re-validated LAST, after every wait, leaving out our own written keys, (5) COMMIT.
        let mut head: Vec<Write> = Vec::new();
        let mut lock_keys: Vec<String> = scans.iter().map(|sc| self.scan_lock_key(sc)).collect();
        lock_keys.sort();
        lock_keys.dedup();
        for k in lock_keys {
            let sql = "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))".to_string();
            head.push(Write {
                st: self.stmt(&sql).await?,
                params: vec![Box::new(k)],
                what: sql,
            });
        }
        if !reads.is_empty() {
            head.extend(self.validations(reads).await?);
        }
        let mut tail: Vec<Write> = Vec::new();
        for sc in &scans {
            tail.push(
                self.scan_validation(sc, written.get(&sc.rt).map_or(&[][..], |v| v.as_slice()))
                    .await?,
            );
        }
        head.append(&mut writes);
        head.append(&mut tail);
        writes = head;
        let trace = std::env::var_os("PG_TRACE").is_some();
        if trace {
            eprintln!(
                "  FLUSH {} statements{}{}",
                writes.len(),
                if nb { " +BEGIN" } else { "" },
                if commit { " +COMMIT" } else { "" }
            );
        }
        let refs: Vec<Vec<&(dyn ToSql + Sync)>> = writes
            .iter()
            .map(|w| w.params.iter().map(|b| &**b as &(dyn ToSql + Sync)).collect())
            .collect();
        let mut futs: Vec<BoxFuture<'_, Result<u64, tokio_postgres::Error>>> = Vec::with_capacity(writes.len() + 2);
        if nb {
            futs.push(Box::pin(async {
                self.conn.client.batch_execute(begin_sql()).await.map(|()| 0u64)
            }));
        }
        for (w, r) in writes.iter().zip(&refs) {
            futs.push(Box::pin(
                async move { self.conn.client.query(&w.st, r).await.map(|_| 0u64) },
            ));
        }
        if commit {
            futs.push(Box::pin(async {
                self.conn.client.batch_execute("COMMIT").await.map(|()| 0u64)
            }));
        }
        let results = futures::future::join_all(futs).await;
        let mut first: Option<tokio_postgres::Error> = None;
        let off = usize::from(nb);
        for (ri, r) in results.into_iter().enumerate() {
            if let Err(e) = r {
                if std::env::var_os("PG_DEBUG").is_some() && e.code().is_some_and(|c| c.code() != "25P02") {
                    eprintln!(
                        "  FAILED stmt: {}",
                        ri.checked_sub(off)
                            .and_then(|x| writes.get(x))
                            .map_or("(begin/commit)", |w| w.what.as_str())
                    );
                }
                let aborted = e.code().is_some_and(|c| c.code() == "25P02");
                if first.is_none()
                    || (!aborted
                        && first
                            .as_ref()
                            .and_then(|f| f.code())
                            .is_some_and(|c| c.code() == "25P02"))
                {
                    first = Some(e);
                }
            }
        }
        if let Some(e) = first {
            self.fire("ROLLBACK").await;
            // a plain INSERT of a key that was read as absent hit an existing row: somebody created it first, which is a conflict
            if e.code().is_some_and(|c| c.code() == "23505") {
                return Err(RecordError::Pg {
                    code: "40001".into(),
                    message: format!("create race: {e}"),
                });
            }
            return Err(self.pgerr(e));
        }
        // a commit with writes changed the volume's totals: a quota or statistics snapshot read before it is stale (for every connection of the volume)
        if commit {
            self.vol.commits.fetch_add(1, Release);
        }
        Ok(())
    }
    /// The advisory-lock name of a scanned range: the table and the key prefix the scan starts at (two transactions that scan the same directory, lock set or branch range take turns).
    fn scan_lock_key(&self, sc: &ScanRec) -> String {
        let prefix = match &sc.start {
            RawScanStartKey::From(k) | RawScanStartKey::After(k) => format!("{k:?}"),
            RawScanStartKey::Beginning => String::new(),
        };
        format!("{}|{}|{prefix}", self.vol.schema, sc.rt)
    }
    /// Re-runs a serializable range read and requires the range to hold EXACTLY the rows it returned, at the versions it returned: the same row count, and every row
    /// of the range matching one returned (key, version) pair. Keys are unique, so this is set equality: any insert, delete or update in the range fails the commit
    /// (an exact comparison, no hash: nothing can collide). The keys this transaction wrote itself are left out on BOTH sides, whenever it wrote them (a key it read is
    /// compare-and-set, a key it saw absent is a plain insert, and a transaction never conflicts with its own writes). A read cut by a limit is re-checked only up to its
    /// last key (the range actually read).
    async fn scan_validation(&self, sc: &ScanRec, own: &[Vec<ElementOwned>]) -> Result<Write, RecordError> {
        // a key written several times is listed once
        let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
        let own: Vec<Vec<ElementOwned>> = own.iter().filter(|k| seen.insert(format!("{k:?}"))).cloned().collect();
        let own = own.as_slice();
        let mut params: Params = Vec::new();
        let wh = Self::scan_where(&sc.start, &sc.end, &mut params, sc.ncols)?;
        let mut conds: Vec<String> = Vec::new();
        if let Some(last) = &sc.last {
            let cols: Vec<String> = (0..last.len()).map(|i| format!("t.k{i}")).collect();
            let mut ph = Vec::new();
            for e in last {
                params.push(Self::param(e)?);
                ph.push(format!("${}", params.len()));
            }
            conds.push(format!("({}) <= ({})", cols.join(","), ph.join(",")));
        }
        let own_set: std::collections::HashSet<String> = own.iter().map(|k| format!("{k:?}")).collect();
        if !own.is_empty() {
            let (frag, names, ons, arrays) = Self::key_arrays(own, params.len())?;
            params.extend(arrays);
            conds.push(format!(
                "NOT EXISTS (SELECT 1 FROM unnest({}) AS w({}) WHERE {})",
                frag.join(", "),
                names.join(", "),
                ons.join(" AND ").replace("e.", "w.")
            ));
        }
        // the rows the read returned, minus the keys this transaction wrote: the range must hold exactly these (key, version) pairs
        let expect: Vec<&(Vec<ElementOwned>, i64)> = sc
            .rows
            .iter()
            .filter(|(k, _)| !own_set.contains(&format!("{k:?}")))
            .collect();
        let join = if expect.is_empty() {
            String::new()
        } else {
            let keys: Vec<Vec<ElementOwned>> = expect.iter().map(|(k, _)| k.clone()).collect();
            let (frag, names, ons, arrays) = Self::key_arrays(&keys, params.len())?;
            params.extend(arrays);
            params.push(Box::new(expect.iter().map(|(_, v)| *v).collect::<Vec<i64>>()));
            let vpos = params.len();
            // the expected pairs are columns o.ok0.., o.over (not k0.., which the bare scan_where fragment names on t)
            let names: Vec<String> = names
                .iter()
                .map(|c| format!("o{c}"))
                .chain(std::iter::once("over".to_string()))
                .collect();
            let ons: Vec<String> = ons
                .iter()
                .map(|o| o.replace("e.k", "o.ok"))
                .chain(std::iter::once("t.ver = o.over".to_string()))
                .collect();
            format!(
                " LEFT JOIN unnest({}, ${vpos}::bigint[]) AS o({}) ON {}",
                frag.join(", "),
                names.join(", "),
                ons.join(" AND ")
            )
        };
        params.push(Box::new(expect.len() as i64));
        let m = params.len();
        let extra = if conds.is_empty() {
            String::new()
        } else if wh.is_empty() {
            format!(" WHERE {}", conds.join(" AND "))
        } else {
            format!(" AND {}", conds.join(" AND "))
        };
        // count(*) = rows in the range now; count(o.over) = those that match an expected (key, version): both equal to the expected count = the same set
        let matched = if expect.is_empty() {
            String::new()
        } else {
            format!(" AND count(o.over) = ${m}::bigint")
        };
        let sql = format!(
            "SELECT \"{}\".bloom_require(count(*) = ${m}::bigint{matched}) FROM {} t{join}{wh}{extra}",
            self.vol.schema,
            self.tbl(&sc.rt)
        );
        Ok(Write {
            st: self.stmt(&sql).await?,
            params,
            what: sql.chars().take(90).collect(),
        })
    }
    /// Typed array parameters for a list of keys (one `unnest` column per key element), numbered from `$base + 1`: returns the unnest fragments, the column names, the join
    /// conditions (`t.kN = e.kN`) and the parameters.
    #[allow(clippy::type_complexity)]
    fn key_arrays(
        keys: &[Vec<ElementOwned>],
        base: usize,
    ) -> Result<(Vec<String>, Vec<String>, Vec<String>, Params), RecordError> {
        let n = keys[0].len();
        let (mut ps, mut unn, mut names, mut ons): (Params, Vec<String>, Vec<String>, Vec<String>) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for c in 0..n {
            let (ty, coll) = match keys[0][c] {
                ElementOwned::Int(_) => ("bigint", ""),
                ElementOwned::String(_) => ("text", " COLLATE \"C\""),
                ElementOwned::Bytes(_) => ("bytea", ""),
                ElementOwned::Bool(_) => ("boolean", ""),
                _ => return Err(unsup("pg: unsupported key element")),
            };
            match &keys[0][c] {
                ElementOwned::Int(_) => ps.push(Box::new(
                    keys.iter()
                        .map(|k| if let ElementOwned::Int(i) = k[c] { i } else { 0 })
                        .collect::<Vec<i64>>(),
                )),
                ElementOwned::String(_) => ps.push(Box::new(
                    keys.iter()
                        .map(|k| {
                            if let ElementOwned::String(x) = &k[c] {
                                x.clone()
                            } else {
                                String::new()
                            }
                        })
                        .collect::<Vec<String>>(),
                )),
                ElementOwned::Bytes(_) => ps.push(Box::new(
                    keys.iter()
                        .map(|k| {
                            if let ElementOwned::Bytes(x) = &k[c] {
                                x.clone()
                            } else {
                                Vec::new()
                            }
                        })
                        .collect::<Vec<Vec<u8>>>(),
                )),
                _ => ps.push(Box::new(
                    keys.iter()
                        .map(|k| matches!(k[c], ElementOwned::Bool(true)))
                        .collect::<Vec<bool>>(),
                )),
            }
            unn.push(format!("${}::{ty}[]", base + c + 1));
            names.push(format!("k{c}"));
            ons.push(format!("t.k{c} = e.k{c}{coll}"));
        }
        Ok((unn, names, ons, ps))
    }
    /// The statements that re-validate, in the commit flight, every key this transaction read in SERIALIZABLE mode and did not write: still at the version read (or still absent).
    /// They run at the head of the final flight, after the range advisory locks and BEFORE the writes (a concurrent writer of such a row then waits for this transaction, or this
    /// check sees its new version); a violated one raises 40001 and the transaction rolls back.
    async fn validations(
        &self,
        reads: Vec<(String, Vec<ElementOwned>, Option<i64>)>,
    ) -> Result<Vec<Write>, RecordError> {
        let mut by_type: std::collections::BTreeMap<String, (Vec<(Vec<ElementOwned>, i64)>, Vec<Vec<ElementOwned>>)> =
            std::collections::BTreeMap::new();
        let mut missing: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        for (rt, pk, ver) in reads {
            if !self.vol.tables.lock_unpoisoned().contains(&rt) {
                missing.insert(rt);
                continue;
            }
            let e = by_type.entry(rt).or_default();
            match ver {
                Some(v) => e.0.push((pk, v)),
                None => e.1.push(pk),
            }
        }
        for (present, absent) in by_type.values_mut() {
            present.sort_by(|a, b| format!("{:?}", a.0).cmp(&format!("{:?}", b.0)));
            absent.sort_by_key(|k| format!("{k:?}"));
        } // one lock order for every transaction
        let mut out = Vec::new();
        for rt in missing {
            let sql = format!(
                "SELECT {}.bloom_require(to_regclass($1) IS NULL)",
                format!("\"{}\"", self.vol.schema)
            );
            out.push(Write {
                st: self.stmt(&sql).await?,
                params: vec![Box::new(self.tbl(&rt))],
                what: sql.chars().take(90).collect(),
            });
        }
        for (rt, (present, absent)) in by_type {
            let t = self.tbl(&rt);
            let s = format!("\"{}\"", self.vol.schema);
            for (keys, with_ver) in [
                (present.iter().map(|(k, _)| k.clone()).collect::<Vec<_>>(), true),
                (absent, false),
            ] {
                if keys.is_empty() {
                    continue;
                }
                let n = keys[0].len();
                let mut ps: Params = Vec::new();
                let mut unn = Vec::new();
                let mut names = Vec::new();
                let mut ons = Vec::new();
                for c in 0..n {
                    let (ty, coll) = match keys[0][c] {
                        ElementOwned::Int(_) => ("bigint", ""),
                        ElementOwned::String(_) => ("text", " COLLATE \"C\""),
                        ElementOwned::Bytes(_) => ("bytea", ""),
                        ElementOwned::Bool(_) => ("boolean", ""),
                        _ => return Err(unsup("pg: unsupported key element")),
                    };
                    match &keys[0][c] {
                        ElementOwned::Int(_) => ps.push(Box::new(
                            keys.iter()
                                .map(|k| if let ElementOwned::Int(i) = k[c] { i } else { 0 })
                                .collect::<Vec<i64>>(),
                        )),
                        ElementOwned::String(_) => ps.push(Box::new(
                            keys.iter()
                                .map(|k| {
                                    if let ElementOwned::String(x) = &k[c] {
                                        x.clone()
                                    } else {
                                        String::new()
                                    }
                                })
                                .collect::<Vec<String>>(),
                        )),
                        ElementOwned::Bytes(_) => ps.push(Box::new(
                            keys.iter()
                                .map(|k| {
                                    if let ElementOwned::Bytes(x) = &k[c] {
                                        x.clone()
                                    } else {
                                        Vec::new()
                                    }
                                })
                                .collect::<Vec<Vec<u8>>>(),
                        )),
                        _ => ps.push(Box::new(
                            keys.iter()
                                .map(|k| matches!(k[c], ElementOwned::Bool(true)))
                                .collect::<Vec<bool>>(),
                        )),
                    }
                    unn.push(format!("${}::{ty}[]", c + 1));
                    names.push(format!("k{c}"));
                    ons.push(format!("t.k{c} = e.k{c}{coll}"));
                }
                let sql = if with_ver {
                    ps.push(Box::new(present.iter().map(|(_, v)| *v).collect::<Vec<i64>>()));
                    unn.push(format!("${}::bigint[]", n + 1));
                    names.push("ver".into());
                    ons.push("t.ver = e.ver".into());
                    ps.push(Box::new(present.len() as i64));
                    format!(
                        "SELECT {s}.bloom_require(count(*) = ${}::bigint) FROM (SELECT 1 FROM {t} t JOIN unnest({}) AS e({}) ON {} FOR SHARE OF t) x",
                        n + 2,
                        unn.join(", "),
                        names.join(", "),
                        ons.join(" AND ")
                    )
                } else {
                    format!(
                        "SELECT {s}.bloom_require(NOT EXISTS (SELECT 1 FROM {t} t JOIN unnest({}) AS e({}) ON {}))",
                        unn.join(", "),
                        names.join(", "),
                        ons.join(" AND ")
                    )
                };
                out.push(Write {
                    st: self.stmt(&sql).await?,
                    params: ps,
                    what: sql.chars().take(90).collect(),
                });
            }
        }
        Ok(out)
    }

    /// The session (tests, tools).
    pub fn client(&self) -> &Client {
        &self.conn.client
    }

    fn tbl(&self, rt: &str) -> String {
        self.vol.tbl(rt)
    }
    fn idx_tbl(&self, name: &str) -> String {
        self.vol.idx_tbl(name)
    }
    fn stats_tbl(&self, name: &str) -> String {
        self.vol.stats_tbl(name)
    }
    /// The prepared statement of `sql` on this connection, for this incarnation of the volume (see [`PgConn::stmt`]).
    async fn stmt(&self, sql: &str) -> Result<Statement, RecordError> {
        if std::env::var_os("PG_TRACE").is_some() {
            eprintln!(
                "  SQL {}",
                sql.split(" FROM ")
                    .next()
                    .unwrap_or(sql)
                    .chars()
                    .take(110)
                    .collect::<String>()
                    + &sql
                        .find(" FROM ")
                        .map(|i| format!(" ..{}", sql[i..].chars().take(70).collect::<String>()))
                        .unwrap_or_default()
            );
        }
        self.conn.stmt(self.vol.epoch(), sql).await.map_err(|e| self.pgerr(e))
    }
    fn pgtype(e: &ElementOwned) -> Result<&'static str, RecordError> {
        Ok(match e {
            ElementOwned::Int(_) => "bigint",
            ElementOwned::String(_) => "text COLLATE \"C\"",
            ElementOwned::Bytes(_) => "bytea",
            ElementOwned::Bool(_) => "boolean",
            _ => return Err(unsup("pg: unsupported primary-key element type")),
        })
    }
    fn param(e: &ElementOwned) -> Result<Box<dyn ToSql + Sync + Send>, RecordError> {
        Ok(match e {
            ElementOwned::Int(i) => Box::new(*i),
            ElementOwned::String(s) => Box::new(s.clone()),
            ElementOwned::Bytes(b) => Box::new(b.clone()),
            ElementOwned::Bool(b) => Box::new(*b),
            _ => return Err(unsup("pg: unsupported primary-key element type")),
        })
    }
    /// The record table of `rt` must exist (all of the model's tables are created when the volume is set up, outside any transaction: a table created inside a transaction
    /// vanishes when that transaction is rolled back by a conflict, while a cache still says it exists).
    async fn ensure(&self, rt: &str, _pk: &[ElementOwned]) -> Result<(), RecordError> {
        if self.vol.tables.lock_unpoisoned().contains(rt) {
            return Ok(());
        }
        Err(unsup(format!(
            "pg: record type {rt} is not part of the model of this volume"
        )))
    }
    async fn exists(&self, rt: &str) -> Result<bool, RecordError> {
        if self.vol.tables.lock_unpoisoned().contains(rt) {
            return Ok(true);
        }
        let r = self
            .conn
            .client
            .query_one("SELECT to_regclass($1) IS NOT NULL", &[&self.tbl(rt)])
            .await
            .map_err(|e| self.pgerr(e))?;
        let found: bool = r.get(0);
        if found {
            self.vol.tables.lock_unpoisoned().insert(rt.to_string());
        } // a table never disappears: remember it
        Ok(found)
    }
    async fn exists_rel(&self, qualified: &str) -> Result<bool, RecordError> {
        let r = self
            .conn
            .client
            .query_one("SELECT to_regclass($1) IS NOT NULL", &[&qualified])
            .await
            .map_err(|e| self.pgerr(e))?;
        Ok(r.get(0))
    }
    // ---- value codec: the Avro datum ----
    fn encode<T: Serialize>(&self, rt: &str, data: &T) -> Result<(String, Vec<u8>), RecordError> {
        let w = self
            .vol
            .meta
            .writer_schema(rt, self.generation)
            .ok_or_else(|| unsup(format!("pg: no writer schema for {rt} at the stored generation")))?;
        let ws = self
            .vol
            .codec
            .by_fp
            .get(w.fingerprint().as_str())
            .ok_or_else(|| unsup("pg: writer schema not in codec"))?;
        let mut v = to_value(data).map_err(aerr)?;
        let reader_fp = self
            .vol
            .meta
            .schema_for(rt)
            .map(|r| r.fingerprint().as_str().to_string());
        if reader_fp.as_deref() != Some(w.fingerprint().as_str()) {
            v = v.resolve(ws).map_err(aerr)?;
        }
        Ok((
            w.fingerprint().as_str().to_string(),
            to_avro_datum(ws, v).map_err(aerr)?,
        ))
    }
    fn decode_value(&self, rt: &str, fp: &str, bytes: &[u8]) -> Result<Value, RecordError> {
        let ws = self
            .vol
            .codec
            .by_fp
            .get(fp)
            .ok_or_else(|| unsup(format!("pg: unknown writer fingerprint {fp}")))?;
        let reader = self
            .vol
            .meta
            .schema_for(rt)
            .filter(|r| r.fingerprint().as_str() != fp)
            .and_then(|r| self.vol.codec.by_fp.get(r.fingerprint().as_str()));
        from_avro_datum(ws, &mut &bytes[..], reader).map_err(aerr)
    }
    fn decode<T: DeserializeOwned>(&self, rt: &str, fp: &str, bytes: &[u8]) -> Result<T, RecordError> {
        let v = self.decode_value(rt, fp, bytes)?;
        from_value::<T>(&v).map_err(aerr)
    }
    fn field_i64(v: &Value, name: &str) -> Option<i64> {
        let Value::Record(fields) = v else { return None };
        fields.iter().find(|(n, _)| n == name).and_then(|(_, f)| match f {
            Value::Long(x) => Some(*x),
            Value::Int(x) => Some(i64::from(*x)),
            Value::Union(_, b) => match b.as_ref() {
                Value::Long(x) => Some(*x),
                Value::Int(x) => Some(i64::from(*x)),
                _ => None,
            },
            _ => None,
        })
    }
    fn next_shard(&self) -> i32 {
        self.vol.next_shard()
    }

    fn indexed(rt: &str) -> bool {
        SPECS.iter().any(|s| s.rtype == rt)
    }

    /// `WHERE` for a raw scan: start/end bounds as lexicographic row comparisons on the leading key columns.
    fn scan_where(
        start: &RawScanStartKey,
        end: &RawScanEndKey,
        params: &mut Vec<Box<dyn ToSql + Sync + Send>>,
        ncols: usize,
    ) -> Result<String, RecordError> {
        let mut conds: Vec<String> = Vec::new();
        let row = |op: &str,
                   elems: &[ElementOwned],
                   params: &mut Vec<Box<dyn ToSql + Sync + Send>>,
                   conds: &mut Vec<String>|
         -> Result<(), RecordError> {
            if elems.is_empty() || elems.len() > ncols {
                return Err(unsup("pg: bad scan bound arity"));
            }
            let cols: Vec<String> = (0..elems.len()).map(|i| format!("k{i}")).collect();
            let mut ph = Vec::new();
            for e in elems {
                params.push(Self::param(e)?);
                ph.push(format!("${}", params.len()));
            }
            conds.push(format!("({}) {op} ({})", cols.join(","), ph.join(",")));
            Ok(())
        };
        match start {
            RawScanStartKey::Beginning => {}
            RawScanStartKey::From(e) => row(">=", e, params, &mut conds)?,
            RawScanStartKey::After(e) => row(">", e, params, &mut conds)?,
        }
        match end {
            RawScanEndKey::End => {}
            RawScanEndKey::KeyPrefix(e) => row("<=", e, params, &mut conds)?,
            RawScanEndKey::Before(e) => row("<", e, params, &mut conds)?,
            RawScanEndKey::ElementPrefix(e) => {
                let Some((ElementOwned::String(last), head)) = e.split_last().map(|(l, h)| (l.clone(), h)) else {
                    return Err(unsup("pg: ElementPrefix needs a string element"));
                };
                let mut upper: Vec<ElementOwned> = head.to_vec();
                upper.push(ElementOwned::String(format!("{last}\u{10FFFF}")));
                row("<", &upper, params, &mut conds)?;
                let mut lower: Vec<ElementOwned> = head.to_vec();
                lower.push(ElementOwned::String(last));
                row(">=", &lower, params, &mut conds)?;
            }
        }
        Ok(if conds.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", conds.join(" AND "))
        })
    }
}

impl Inner {
    /// Records a serializable range read: the rows it returned become tracked reads (a later write of one of them is a compare-and-set), the range itself is re-validated at commit.
    fn note_scan<T: PrimaryKey>(
        &self,
        rt: &str,
        start: &RawScanStartKey,
        end: &RawScanEndKey,
        limit: ScanLimit,
        ncols: usize,
        rows: &[T],
        vers: Vec<i64>,
    ) -> Result<(), RecordError> {
        let refs: Vec<&T> = rows.iter().collect();
        self.note_scan_refs::<T>(rt, start, end, limit, ncols, &refs, vers)
    }
    #[allow(clippy::too_many_arguments)]
    fn note_scan_refs<T: PrimaryKey>(
        &self,
        rt: &str,
        start: &RawScanStartKey,
        end: &RawScanEndKey,
        limit: ScanLimit,
        ncols: usize,
        rows: &[&T],
        vers: Vec<i64>,
    ) -> Result<(), RecordError> {
        let mut keyed: Vec<(Vec<ElementOwned>, i64)> = Vec::with_capacity(rows.len());
        for (r, v) in rows.iter().zip(vers) {
            keyed.push((r.get_primary_key()?, v));
        }
        let last = if matches!(limit, ScanLimit::Count(n) if keyed.len() >= n) {
            keyed.last().map(|(k, _)| k.clone())
        } else {
            None
        };
        let mut t = self.tx.lock_unpoisoned();
        for (k, v) in &keyed {
            t.reads.entry(overlay_key(rt, k)).or_insert_with(|| ReadRec {
                rt: rt.to_string(),
                pk: k.clone(),
                ver: Some(*v),
                from_scan: true,
            });
        }
        t.scans.push(ScanRec {
            rt: rt.to_string(),
            start: start.clone(),
            end: end.clone(),
            ncols,
            rows: keyed,
            last,
        });
        Ok(())
    }
    /// (quota limit, record count, record bytes) of the volume as of at most `stats_ttl` ago: the folded totals plus the deltas not yet folded. One statement.
    async fn stats_snapshot(&self) -> Result<(Option<u64>, i64, i64), RecordError> {
        // one snapshot per volume for every connection: valid while no commit with writes landed since it was read, and for at most `stats_ttl`
        let seen = self.vol.commits.load(Acquire);
        if let Some(s) = *self.vol.stats.lock_unpoisoned() {
            if s.commits == seen && s.at.elapsed() < stats_ttl() {
                return Ok((s.quota, s.cnt, s.bytes));
            }
        }
        let st = self.stmt(&format!("SELECT (SELECT quota FROM bloom_meta.volumes WHERE id = $1), COALESCE(sum(cnt), 0)::bigint, COALESCE(sum(bytes), 0)::bigint FROM (SELECT cnt, bytes FROM {} UNION ALL SELECT cnt, bytes FROM {}) x", self.stats_tbl("stats"), self.stats_tbl("stats_delta"))).await?;
        let rows = self.read_query(&st, &[&self.vol.volume]).await?;
        let r = &rows[0];
        let q: Option<u64> = r.get::<_, Option<i64>>(0).map(|x| x as u64);
        let (c, b): (i64, i64) = (r.get(1), r.get(2));
        *self.vol.stats.lock_unpoisoned() = Some(StatsSnap {
            at: std::time::Instant::now(),
            commits: seen,
            quota: q,
            cnt: c,
            bytes: b,
        });
        Ok((q, c, b))
    }
    /// Moves the size deltas appended by the writes into the totals (the server does it every BLOOMD_PG_FOLD_MS, 250 ms by default, per busy volume).
    pub async fn fold(&self) -> Result<(), RecordError> {
        let st = self
            .stmt(&format!("SELECT \"{}\".bloom_fold()", self.vol.schema))
            .await?;
        self.read_query(&st, &[]).await?;
        Ok(())
    }
    fn pk_conds(n: usize) -> String {
        (0..n)
            .map(|i| format!("k{i}=${}", i + 1))
            .collect::<Vec<_>>()
            .join(" AND ")
    }
    fn req(&self) -> String {
        format!("\"{}\".bloom_require", self.vol.schema)
    }
    /// The ONE statement of a write and its parameters. `guard`: `Blind` = an upsert (blind write); `Cas(v)` = the key was read at version `v`: update only if still at `v`;
    /// `New` = the key was read as absent: a plain INSERT (a concurrent creator makes it fail). A failed guard raises 40001 through `bloom_require`. The statement is a chain of CTEs:
    /// the previous row (locked, for its size and its summed field), the row write, the size delta into `stats_delta`, the index update of an indexed type.
    fn write_sql(
        &self,
        rt: &str,
        pk: &[ElementOwned],
        fp: String,
        bytes: Vec<u8>,
        nv: &Value,
        guard: Guard,
    ) -> Result<(String, Params), RecordError> {
        let n = pk.len();
        let cols: Vec<String> = (0..n).map(|i| format!("k{i}")).collect();
        let (t, c, w, rq, sd) = (
            self.tbl(rt),
            cols.join(","),
            Self::pk_conds(n),
            self.req(),
            self.stats_tbl("stats_delta"),
        );
        let mut ps: Params = pk.iter().map(Self::param).collect::<Result<_, _>>()?;
        ps.push(Box::new(fp));
        ps.push(Box::new(bytes));
        let (pfp, pval) = (n + 1, n + 2);
        let p: String = (1..=n + 2).map(|i| format!("${i}")).collect::<Vec<_>>().join(",");
        let sp = SPECS.iter().find(|s| s.rtype == rt);
        let sum = sp.filter(|s| s.kind == Kind::Sum);
        let mut next = n + 3; // the next free parameter number
        let mut take = |ps: &mut Params, v: Box<dyn ToSql + Sync + Send>| {
            ps.push(v);
            next += 1;
            next - 1
        };
        // optional extra parameters of an indexed type
        let (v0p, gp, shp, mep): (Option<usize>, Option<usize>, Option<usize>, Option<[usize; 4]>) = match sp {
            None => (None, None, None, None),
            Some(sp) => {
                let grp: Vec<i64> = sp
                    .group
                    .iter()
                    .map(|g| Self::field_i64(nv, g))
                    .collect::<Option<_>>()
                    .ok_or_else(|| unsup(format!("pg: index group of {rt} missing")))?;
                let value = Self::field_i64(nv, sp.value_field).unwrap_or(0);
                match sp.kind {
                    Kind::Sum => {
                        let v = take(&mut ps, Box::new(value));
                        let g = take(&mut ps, Box::new(grp[0]));
                        let sh = take(&mut ps, Box::new(self.next_shard()));
                        (Some(v), Some(g), Some(sh), None)
                    }
                    Kind::MaxEver => {
                        let a = take(&mut ps, Box::new(grp[0]));
                        let b = take(&mut ps, Box::new(grp[1]));
                        let sh = take(&mut ps, Box::new(self.next_shard()));
                        let v = take(&mut ps, Box::new(value));
                        (None, None, None, Some([a, b, sh, v]))
                    }
                }
            }
        };
        let ver_p = if let Guard::Cas(v) = guard {
            Some(take(&mut ps, Box::new(v)))
        } else {
            None
        };
        let mut ctes: Vec<String> = Vec::new();
        // the previous row: its size (stats) and, for a summed type, its summed field; locked so a concurrent writer of the same key waits and the delta is exact
        if !matches!(guard, Guard::New) {
            let v0 = if sum.is_some() { "v0, " } else { "" };
            let vc = ver_p.map_or(String::new(), |v| format!(" AND ver = ${v}"));
            ctes.push(format!(
                "old AS (SELECT {v0}octet_length(val)::bigint AS sz FROM {t} WHERE {w}{vc} FOR UPDATE)"
            ));
        }
        let v0col = if sum.is_some() { ", v0" } else { "" };
        let v0val = v0p.map_or(String::new(), |v| format!(", ${v}"));
        let v0set = if sum.is_some() { ", v0 = EXCLUDED.v0" } else { "" };
        ctes.push(match guard {
            // `up` reads `old` (WHERE ...) on purpose: sibling data-modifying CTEs run in no defined order, and a FOR UPDATE that runs AFTER the update of the same row skips it (empty `old`, the
            // size delta then counts an update as an insert). Reading it first materialises it (locked, once) before the write.
            Guard::Blind => format!("up AS (INSERT INTO {t} ({c}, fp, val{v0col}) SELECT {p}{v0val} WHERE (SELECT count(*) FROM old) >= 0 ON CONFLICT ({c}) DO UPDATE SET fp = EXCLUDED.fp, val = EXCLUDED.val{v0set}, ver = {t}.ver + 1 RETURNING 1)"),
            Guard::New => format!("up AS (INSERT INTO {t} ({c}, fp, val{v0col}) VALUES ({p}{v0val}) RETURNING 1)"),
            Guard::Cas(_) => { let v0u = v0p.map_or(String::new(), |v| format!(", v0 = ${v}")); format!("up AS (UPDATE {t} SET fp = ${pfp}, val = ${pval}{v0u}, ver = ver + 1 WHERE {w} AND ver = ${} AND (SELECT count(*) FROM old) >= 0 RETURNING 1)", ver_p.ok_or_else(|| unsup("pg: compare-and-set write without its version parameter"))?) }
        });
        // size delta: +1 row when there was none; new size minus old size
        let (cnt, old_sz) = if matches!(guard, Guard::New) {
            ("1::bigint".to_string(), "0::bigint".to_string())
        } else {
            (
                "CASE WHEN EXISTS (SELECT 1 FROM old) THEN 0 ELSE 1 END::bigint".to_string(),
                "COALESCE((SELECT sz FROM old), 0)".to_string(),
            )
        };
        ctes.push(format!("st AS (INSERT INTO {sd} (name, cnt, bytes) SELECT '{rt}', {cnt}, octet_length(${pval})::bigint - {old_sz} WHERE {cnt} <> 0 OR octet_length(${pval})::bigint <> {old_sz})"));
        if let (Some(sp), Some(v), Some(g), Some(sh)) = (sum, v0p, gp, shp) {
            let it = self.idx_tbl(sp.name);
            let old_v0 = if matches!(guard, Guard::New) {
                "0".to_string()
            } else {
                "COALESCE((SELECT v0 FROM old), 0)".to_string()
            };
            ctes.push(format!("idx AS (INSERT INTO {it} (g0, shard, v) SELECT ${g}, ${sh}, ${v}::bigint - {old_v0} WHERE ${v}::bigint - {old_v0} <> 0)"));
        }
        if let (Some(sp), Some([g0, g1, sh, v])) = (sp.filter(|s| s.kind == Kind::MaxEver), mep) {
            let it = self.idx_tbl(sp.name);
            ctes.push(format!(
                "idx AS (INSERT INTO {it} (g0, g1, shard, v) VALUES (${g0}, ${g1}, ${sh}, ${v}))"
            ));
        }
        let fin = if matches!(guard, Guard::Cas(_)) {
            format!("SELECT {rq}((SELECT count(*) FROM up) = 1)")
        } else {
            "SELECT count(*) FROM up".to_string()
        };
        Ok((format!("WITH {} {fin}", ctes.join(", ")), ps))
    }
    /// The statement of a delete (blind, or compare-and-set when the row was read at a version) and its parameters: the row goes, its size and (for a summed type) its summed
    /// field are taken out of the counters.
    fn delete_sql(
        &self,
        rt: &str,
        pk: &[ElementOwned],
        data_value: &Value,
        guard: Guard,
    ) -> Result<(String, Params), RecordError> {
        let n = pk.len();
        let (t, w, rq, sd) = (
            self.tbl(rt),
            Self::pk_conds(n),
            self.req(),
            self.stats_tbl("stats_delta"),
        );
        let mut ps: Params = pk.iter().map(Self::param).collect::<Result<_, _>>()?;
        let sum = SPECS.iter().find(|s| s.rtype == rt && s.kind == Kind::Sum);
        let mut next = n + 1;
        let (gsh, ver_p) = match sum {
            Some(sp) => {
                let g = Self::field_i64(data_value, sp.group[0]).ok_or_else(|| unsup("pg: index group missing"))?;
                ps.push(Box::new(g));
                ps.push(Box::new(self.next_shard()));
                next += 2;
                (Some((n + 1, n + 2)), ())
            }
            None => (None, ()),
        };
        let _ = ver_p;
        let vc = if let Guard::Cas(v) = guard {
            ps.push(Box::new(v));
            next += 1;
            format!(" AND ver = ${}", next - 1)
        } else {
            String::new()
        };
        let v0ret = if sum.is_some() { ", v0" } else { "" };
        let mut ctes = vec![
            format!("d AS (DELETE FROM {t} WHERE {w}{vc} RETURNING octet_length(val)::bigint AS sz{v0ret})"),
            format!("st AS (INSERT INTO {sd} (name, cnt, bytes) SELECT '{rt}', -1, -sz FROM d)"),
        ];
        if let (Some(sp), Some((g, sh))) = (sum, gsh) {
            let it = self.idx_tbl(sp.name);
            ctes.push(format!(
                "idx AS (INSERT INTO {it} (g0, shard, v) SELECT ${g}, ${sh}, -v0 FROM d WHERE v0 <> 0)"
            ));
        }
        let fin = match guard {
            Guard::Cas(_) => format!("SELECT {rq}((SELECT count(*) FROM d) = 1)"),
            Guard::New => format!("SELECT {rq}((SELECT count(*) FROM d) = 0)"),
            Guard::Blind => "SELECT count(*) FROM d".to_string(),
        };
        Ok((format!("WITH {} {fin}", ctes.join(", ")), ps))
    }
    /// How a write of `ck` relates to what this transaction read: compare-and-set against the version read, plain insert of a key read as absent, or blind.
    /// A key this transaction did not read by key but that lies in a range it scanned (up to the last key of a limited scan) and was not returned was ABSENT there: it is `New`
    /// too, so a concurrent creator of the key is a conflict instead of being overwritten (the range check leaves own keys out, it cannot see that creation).
    fn guard_for(&self, rt: &str, pk: &[ElementOwned], ck: &str) -> Guard {
        let t = self.tx.lock_unpoisoned();
        if t.overlay.contains_key(ck) {
            return Guard::Blind;
        } // already written by this transaction: it holds the newest version
        match t.reads.get(ck) {
            Some(ReadRec { ver: Some(v), .. }) => Guard::Cas(*v),
            Some(ReadRec { ver: None, .. }) => Guard::New,
            None if t.scans.iter().any(|sc| sc.rt == rt && sc.covers(pk)) => Guard::New,
            None => Guard::Blind,
        }
    }
}

#[async_trait]
impl Store for Inner {
    async fn load_record<T: DeserializeOwned + Send + Sync + Debug + PrimaryKey + CodecDefinition>(
        &self,
        pk: &[ElementOwned],
        mode: RecordReadMode,
    ) -> Result<Option<T>, RecordError> {
        let rt = T::get_record_type()?;
        let ck = overlay_key(&rt, pk);
        let serializable = matches!(mode, RecordReadMode::Serializable);
        let cacheable = rt != "Counter"; // counters are read FOR UPDATE: always ask the database
        let hit = {
            let mut t = self.tx.lock_unpoisoned();
            if let Some(w) = t.overlay.get(&ck) {
                Some(w.clone().map(|(f, v)| (f, v, -1)))
            } else if let Some(c) = cacheable.then(|| t.cache.get(&ck).cloned()).flatten() {
                if serializable {
                    t.reads.entry(ck.clone()).or_insert_with(|| ReadRec {
                        rt: rt.clone(),
                        pk: pk.to_vec(),
                        ver: c.as_ref().map(|x| x.2),
                        from_scan: false,
                    });
                }
                Some(c)
            } else {
                None
            }
        };
        if let Some(hit) = hit {
            return match hit {
                Some((fp, val, _)) => Ok(Some(self.decode::<T>(&rt, &fp, &val)?)),
                None => Ok(None),
            };
        }
        if !self.exists(&rt).await? {
            if serializable {
                self.tx.lock_unpoisoned().reads.entry(ck).or_insert_with(|| ReadRec {
                    rt: rt.clone(),
                    pk: pk.to_vec(),
                    ver: None,
                    from_scan: false,
                });
            }
            return Ok(None);
        }
        // A serializable read followed by a write of the same key must conflict (and retry); READ COMMITTED alone does not do that. Here a serializable read is TRACKED (the version
        // read, or absent): the write of that key becomes a compare-and-set, the other tracked reads are re-validated at commit. A counter additionally locks its row (FOR UPDATE).
        let lock = if serializable && (self.ser_for_update.load(Relaxed) || rt == "Counter") {
            " FOR UPDATE"
        } else {
            ""
        };
        let st = self
            .stmt(&format!(
                "SELECT fp, val, ver FROM {} WHERE {}{lock}",
                self.tbl(&rt),
                Self::pk_conds(pk.len())
            ))
            .await?;
        let ps: Params = pk.iter().map(Self::param).collect::<Result<_, _>>()?;
        let refs: Vec<&(dyn ToSql + Sync)> = ps.iter().map(|b| &**b as &(dyn ToSql + Sync)).collect();
        let rows = self.read_query(&st, &refs).await?;
        let got: Option<(String, Vec<u8>, i64)> = rows.first().map(|r| (r.get(0), r.get(1), r.get(2)));
        {
            let mut t = self.tx.lock_unpoisoned();
            if cacheable {
                t.cache.insert(ck.clone(), got.clone());
            }
            if serializable {
                t.reads.entry(ck).or_insert_with(|| ReadRec {
                    rt: rt.clone(),
                    pk: pk.to_vec(),
                    ver: got.as_ref().map(|x| x.2),
                    from_scan: false,
                });
            }
        }
        match got {
            Some((fp, val, _)) => Ok(Some(self.decode::<T>(&rt, &fp, &val)?)),
            None => Ok(None),
        }
    }

    async fn scan_raw_records<T: DeserializeOwned + Send + Sync + Debug + PrimaryKey + CodecDefinition>(
        &self,
        start: &RawScanStartKey,
        end: &RawScanEndKey,
        limit: ScanLimit,
    ) -> Result<Vec<T>, RecordError> {
        let rt = T::get_record_type()?;
        self.flush_if_dirty(&rt).await?; // a scan must see this transaction's writes to the type: they are sent first (the overlay does not merge ranges)
        if !self.exists(&rt).await? {
            return Ok(Vec::new());
        }
        let ncols = T::get_primary_length();
        let mut params: Params = Vec::new();
        let wh = Self::scan_where(start, end, &mut params, ncols)?;
        let order: Vec<String> = (0..ncols).map(|i| format!("k{i}")).collect();
        let lim = match limit {
            ScanLimit::Count(n) => format!(" LIMIT {n}"),
            _ => String::new(),
        };
        let st = self
            .stmt(&format!(
                "SELECT fp, val, ver FROM {}{wh} ORDER BY {}{lim}",
                self.tbl(&rt),
                order.join(",")
            ))
            .await?;
        let refs: Vec<&(dyn ToSql + Sync)> = params.iter().map(|b| &**b as &(dyn ToSql + Sync)).collect();
        let rows = self.read_query(&st, &refs).await?;
        let out: Vec<T> = rows
            .iter()
            .map(|r| {
                let (fp, val): (String, Vec<u8>) = (r.get(0), r.get(1));
                self.decode::<T>(&rt, &fp, &val)
            })
            .collect::<Result<_, _>>()?;
        self.note_scan::<T>(
            &rt,
            start,
            end,
            limit,
            ncols,
            &out,
            rows.iter().map(|r| r.get::<_, i64>(2)).collect(),
        )?;
        Ok(out)
    }

    async fn scan_raw_records_sized<T: DeserializeOwned + Send + Sync + Debug + PrimaryKey + CodecDefinition>(
        &self,
        start: &RawScanStartKey,
        end: &RawScanEndKey,
        limit: ScanLimit,
        mode: RecordReadMode,
        dir: ScanProperty,
    ) -> Result<Vec<(T, i64)>, RecordError> {
        // only forward scans are recorded for the commit-time re-check: a serializable reverse scan would be a read no commit validates
        if matches!(mode, RecordReadMode::Serializable) && matches!(dir, ScanProperty::Reverse) {
            return Err(RecordError::UnsupportedRead("a reverse scan cannot be serializable: only forward scans are re-checked at commit (scan forward, or read in snapshot mode)".into()));
        }
        let rt = T::get_record_type()?;
        self.flush_if_dirty(&rt).await?;
        if !self.exists(&rt).await? {
            return Ok(Vec::new());
        }
        let ncols = T::get_primary_length();
        let mut params: Params = Vec::new();
        let wh = Self::scan_where(start, end, &mut params, ncols)?;
        let ord = if matches!(dir, ScanProperty::Reverse) {
            " DESC"
        } else {
            ""
        };
        let order: Vec<String> = (0..ncols).map(|i| format!("k{i}{ord}")).collect();
        let lim = match limit {
            ScanLimit::Count(n) => format!(" LIMIT {n}"),
            _ => String::new(),
        };
        let st = self
            .stmt(&format!(
                "SELECT fp, val, ver, octet_length(val)::bigint FROM {}{wh} ORDER BY {}{lim}",
                self.tbl(&rt),
                order.join(",")
            ))
            .await?;
        let refs: Vec<&(dyn ToSql + Sync)> = params.iter().map(|b| &**b as &(dyn ToSql + Sync)).collect();
        let rows = self.read_query(&st, &refs).await?;
        let out: Vec<(T, i64)> = rows
            .iter()
            .map(|r| {
                let (fp, val): (String, Vec<u8>) = (r.get(0), r.get(1));
                Ok((self.decode::<T>(&rt, &fp, &val)?, r.get::<_, i64>(3)))
            })
            .collect::<Result<_, RecordError>>()?;
        if matches!(mode, RecordReadMode::Serializable) {
            // forward (a serializable reverse scan was refused above)
            let vals: Vec<&T> = out.iter().map(|(t, _)| t).collect();
            self.note_scan_refs::<T>(
                &rt,
                start,
                end,
                limit,
                ncols,
                &vals,
                rows.iter().map(|r| r.get::<_, i64>(2)).collect(),
            )?;
        }
        Ok(out)
    }

    async fn store_record<T: Serialize + DeserializeOwned + PrimaryKey + CodecDefinition + Sync + Send + Debug>(
        &self,
        data: &T,
    ) -> Result<(), RecordError> {
        let rt = T::get_record_type()?;
        let pk = data.get_primary_key()?;
        self.ensure(&rt, &pk).await?;
        let (fp, bytes) = self.encode(&rt, data)?;
        let nv = if Self::indexed(&rt) {
            to_value(data).map_err(aerr)?
        } else {
            Value::Null
        };
        let ck = overlay_key(&rt, &pk);
        let guard = self.guard_for(&rt, &pk, &ck);
        let (sql, params) = self.write_sql(&rt, &pk, fp.clone(), bytes.clone(), &nv, guard)?;
        let st = self.stmt(&sql).await?;
        let mut t = self.tx.lock_unpoisoned();
        // what the row held before, as far as this transaction knows (its own earlier write, or the row it read)
        let old_len: Option<i64> = match t.overlay.get(&ck) {
            Some(Some((_, b))) => Some(b.len() as i64),
            Some(None) => None,
            None => t.cache.get(&ck).and_then(|c| c.as_ref().map(|x| x.1.len() as i64)),
        };
        t.own_bytes += bytes.len() as i64 - old_len.unwrap_or(0);
        t.own_cnt += i64::from(old_len.is_none());
        t.written.entry(rt.clone()).or_default().push(pk.clone());
        t.overlay.insert(ck, Some((fp, bytes)));
        t.dirty.insert(rt.clone());
        t.writes.push(Write {
            st,
            params,
            what: sql.chars().take(90).collect(),
        });
        Ok(())
    }

    /// Buffered like every write: answers `Some(())` without asking the database whether the row existed (no caller uses the answer).
    async fn delete_record<T: Serialize + DeserializeOwned + PrimaryKey + Sync + Send + Debug + CodecDefinition>(
        &self,
        data: &T,
    ) -> Result<Option<()>, RecordError> {
        let rt = T::get_record_type()?;
        if !self.exists(&rt).await? {
            return Ok(None);
        }
        let pk = data.get_primary_key()?;
        let ck = overlay_key(&rt, &pk);
        // a key known absent (read absent, or not returned by a scan of its range) must still be absent: deleting a row there is a conflict (`New`: nothing may be deleted)
        let guard = self.guard_for(&rt, &pk, &ck);
        let nv = if SPECS.iter().any(|s| s.rtype == rt && s.kind == Kind::Sum) {
            to_value(data).map_err(aerr)?
        } else {
            Value::Null
        };
        let (sql, ps) = self.delete_sql(&rt, &pk, &nv, guard)?;
        let st = self.stmt(&sql).await?;
        let mut tx = self.tx.lock_unpoisoned();
        let old_len: Option<i64> = match tx.overlay.get(&ck) {
            Some(Some((_, b))) => Some(b.len() as i64),
            Some(None) => None,
            None => tx.cache.get(&ck).and_then(|c| c.as_ref().map(|x| x.1.len() as i64)),
        };
        if let Some(l) = old_len {
            tx.own_bytes -= l;
            tx.own_cnt -= 1;
        }
        tx.written.entry(rt.clone()).or_default().push(pk.clone());
        tx.overlay.insert(ck, None);
        tx.dirty.insert(rt.clone());
        tx.writes.push(Write {
            st,
            params: ps,
            what: sql.chars().take(90).collect(),
        });
        Ok(Some(()))
    }

    async fn scan_index(
        &self,
        index: &Index,
        range: &TupleRange,
        limit: ScanLimit,
        prop: ScanProperty,
        mode: RecordReadMode,
    ) -> Result<Vec<IndexRecord>, RecordError> {
        // index reads are never recorded for the commit-time re-check: a serializable one is refused, not silently weakened
        if matches!(mode, RecordReadMode::Serializable) {
            return Err(RecordError::UnsupportedRead(format!(
                "index {} cannot be read serializable: index scans are not re-checked at commit (read it in snapshot mode)",
                index.name
            )));
        }
        let Some(sp) = SPECS.iter().find(|s| index.name.contains(s.name)) else {
            return Err(RecordError::CannotFindIndex(index.name.clone()));
        };
        self.flush_if_dirty(sp.rtype).await?;
        let t = self.idx_tbl(sp.name);
        if !self.exists_rel(&t).await? {
            return Err(RecordError::CannotFindIndex(index.name.clone()));
        }
        let ng = sp.group.len();
        let mut conds = Vec::new();
        let mut params: Params = Vec::new();
        for (i, e) in range.start.iter().enumerate().take(ng) {
            params.push(Self::param(e)?);
            conds.push(format!("g{i}=${}", params.len()));
        }
        let wh = if conds.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", conds.join(" AND "))
        };
        let gl: Vec<String> = (0..ng).map(|i| format!("g{i}")).collect();
        let lim = match limit {
            ScanLimit::Count(n) => format!(" LIMIT {n}"),
            _ => String::new(),
        };
        let ord = if matches!(prop, ScanProperty::Reverse) {
            " DESC"
        } else {
            ""
        };
        let ob = gl.iter().map(|c| format!("{c}{ord}")).collect::<Vec<_>>().join(",");
        let sql = match sp.kind {
            Kind::Sum => format!(
                "SELECT {g}, sum(v)::bigint FROM {t}{wh} GROUP BY {g} ORDER BY {ob}{lim}",
                g = gl.join(",")
            ),
            Kind::MaxEver => format!(
                "SELECT {g}, max(v)::bigint FROM {t}{wh} GROUP BY {g} ORDER BY {ob}{lim}",
                g = gl.join(",")
            ),
        };
        let st = self.stmt(&sql).await?;
        let refs: Vec<&(dyn ToSql + Sync)> = params.iter().map(|b| &**b as &(dyn ToSql + Sync)).collect();
        let rows = self.read_query(&st, &refs).await?;
        Ok(rows
            .iter()
            .map(|r| IndexRecord {
                key: (0..ng).map(|i| ElementOwned::Int(r.get::<_, i64>(i))).collect(),
                value: r.get::<_, i64>(ng).to_le_bytes().to_vec(),
            })
            .collect())
    }

    async fn record_global_statistics(&self) -> Result<Statistics, RecordError> {
        let (_, c, b) = self.stats_snapshot().await?;
        let (oc, ob) = {
            let t = self.tx.lock_unpoisoned();
            (t.own_cnt, t.own_bytes)
        };
        Ok(Statistics {
            count: c + oc,
            storage: b + ob,
        })
    }
    async fn record_storage_quota(&self) -> Result<Option<u64>, RecordError> {
        Ok(self.stats_snapshot().await?.0)
    }
    async fn record_statistics_for(&self, rt: &str) -> Result<Statistics, RecordError> {
        let st = self.stmt(&format!("SELECT COALESCE(sum(cnt), 0)::bigint, COALESCE(sum(bytes), 0)::bigint FROM (SELECT cnt, bytes FROM {} WHERE name = $1 UNION ALL SELECT cnt, bytes FROM {} WHERE name = $1) x", self.stats_tbl("stats"), self.stats_tbl("stats_delta"))).await?;
        let rows = self.read_query(&st, &[&rt]).await?;
        Ok(Statistics {
            count: rows[0].get(0),
            storage: rows[0].get(1),
        })
    }
    fn stored_data_generation(&self) -> Option<ModelGeneration> {
        Some(self.generation)
    }
}

/// A connection bound to one volume: a cheap clonable handle (the retry runner hands a clone to the transaction body and commits the original).
#[derive(Clone)]
pub struct PgStore(Arc<Inner>);

impl std::ops::Deref for PgStore {
    type Target = Inner;
    fn deref(&self) -> &Inner {
        &self.0
    }
}

impl PgStore {
    /// A session of its own on one volume (tests, tools): a new connection and a new [`PgVolume`] for `schema`, set up at once.
    pub async fn connect(
        dsn: &str,
        schema: &str,
        meta: Arc<RecordMetadata>,
        generation: ModelGeneration,
    ) -> Result<Self, RecordError> {
        let conn = PgConn::connect(dsn).await?;
        let codec = Arc::new(PgCodec::new(&meta)?);
        let vol = PgVolume::new(schema, meta, codec, generation);
        vol.ensure_ready(conn.client()).await?;
        Ok(Self::bind(conn, vol))
    }
    /// Binds `conn` (idle: no transaction open) to `vol` at the volume's current model generation. Nothing is sent; the volume is set up, if this process has
    /// not done it yet, by the first `begin`.
    pub fn bind(conn: Arc<PgConn>, vol: Arc<PgVolume>) -> Self {
        conn.last_epoch.store(vol.epoch(), Relaxed);
        Self(Arc::new(Inner {
            generation: vol.generation(),
            conn,
            vol,
            ser_for_update: AtomicBool::new(false),
            tx: Mutex::new(Tx::default()),
        }))
    }
    /// The connection of this binding (the pool takes it back after the transaction).
    pub fn conn(&self) -> &Arc<PgConn> {
        &self.0.conn
    }
    /// The volume of this binding.
    pub fn volume(&self) -> &Arc<PgVolume> {
        &self.0.vol
    }
    /// Folds the volume's pending size deltas into its totals (see `Inner::fold`).
    pub async fn fold(&self) -> Result<(), RecordError> {
        self.0.fold().await
    }
    /// True when the connection to the database is gone (the pool drops such a connection).
    pub fn is_closed(&self) -> bool {
        self.0.conn.is_closed()
    }
    /// Serializable reads of every type take FOR UPDATE (counters always do); a setting of this handle.
    pub fn set_ser_for_update(&self, on: bool) {
        self.0.ser_for_update.store(on, Relaxed);
    }
}

#[async_trait]
impl Store for PgStore {
    async fn load_record<T: DeserializeOwned + Send + Sync + Debug + PrimaryKey + CodecDefinition>(
        &self,
        pk: &[ElementOwned],
        mode: RecordReadMode,
    ) -> Result<Option<T>, RecordError> {
        Store::load_record::<T>(&*self.0, pk, mode).await
    }
    async fn scan_raw_records<T: DeserializeOwned + Send + Sync + Debug + PrimaryKey + CodecDefinition>(
        &self,
        start: &RawScanStartKey,
        end: &RawScanEndKey,
        limit: ScanLimit,
    ) -> Result<Vec<T>, RecordError> {
        Store::scan_raw_records::<T>(&*self.0, start, end, limit).await
    }
    async fn scan_raw_records_sized<T: DeserializeOwned + Send + Sync + Debug + PrimaryKey + CodecDefinition>(
        &self,
        start: &RawScanStartKey,
        end: &RawScanEndKey,
        limit: ScanLimit,
        mode: RecordReadMode,
        dir: ScanProperty,
    ) -> Result<Vec<(T, i64)>, RecordError> {
        Store::scan_raw_records_sized::<T>(&*self.0, start, end, limit, mode, dir).await
    }
    async fn store_record<T: Serialize + DeserializeOwned + PrimaryKey + CodecDefinition + Sync + Send + Debug>(
        &self,
        data: &T,
    ) -> Result<(), RecordError> {
        Store::store_record(&*self.0, data).await
    }
    async fn delete_record<T: Serialize + DeserializeOwned + PrimaryKey + Sync + Send + Debug + CodecDefinition>(
        &self,
        data: &T,
    ) -> Result<Option<()>, RecordError> {
        Store::delete_record(&*self.0, data).await
    }
    async fn scan_index(
        &self,
        index: &Index,
        range: &TupleRange,
        limit: ScanLimit,
        prop: ScanProperty,
        mode: RecordReadMode,
    ) -> Result<Vec<IndexRecord>, RecordError> {
        Store::scan_index(&*self.0, index, range, limit, prop, mode).await
    }
    async fn record_global_statistics(&self) -> Result<Statistics, RecordError> {
        Store::record_global_statistics(&*self.0).await
    }
    async fn record_statistics_for(&self, rt: &str) -> Result<Statistics, RecordError> {
        Store::record_statistics_for(&*self.0, rt).await
    }
    async fn record_storage_quota(&self) -> Result<Option<u64>, RecordError> {
        Store::record_storage_quota(&*self.0).await
    }
    fn stored_data_generation(&self) -> Option<ModelGeneration> {
        Store::stored_data_generation(&*self.0)
    }
}
