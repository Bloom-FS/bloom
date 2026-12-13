//! The PostgreSQL backend of the server: ONE pool of volume-agnostic connections serving every volume, the retrying transaction runner, the
//! volume catalog and the lease election.
//!
//! Call sites get a volume handle with `fleet.db(vol)` and run a transaction with `db.run(|ldb| ..)`: the closure gets a session (an idle connection of the shared
//! pool bound to the volume), runs in a transaction that is committed, and is redone whole on a serialization failure or a deadlock (SQLSTATE 40001 / 40P01).
//! A connection is not tied to a volume (every statement names its schema): a transaction on volume V takes any idle connection, preferably one that served V
//! last (its statements are prepared). What is per volume lives once per process in [`PgVolume`]: the schema, the model generation, the tables known to exist,
//! whether the schema was set up.
use crate::poison::MutexExt;
use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

use bloom_fs_core::error::BloomFsError;
use bloom_fs_core::model::CHUNKS_GENERATION;
use bloom_fs_store::{
    Catalog, ModelGeneration, PgCodec, PgConn, PgStore, PgVolume, RecordError, RecordMetadata, schema_of,
};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};

/// Transactions of this process: committed, retried (an attempt redone after 40001 / 40P01), failed (a store failure, retries exhausted, a commit without an answer, an internal error),
/// and errno (the body ended with a POSIX errno answered to the client, ENOENT, EEXIST, EDQUOT...: a normal file-system answer, not a failure).
pub static TX_COMMITS: AtomicU64 = AtomicU64::new(0);
pub static TX_RETRIES: AtomicU64 = AtomicU64::new(0);
pub static TX_FAILED: AtomicU64 = AtomicU64::new(0);
pub static TX_ERRNO: AtomicU64 = AtomicU64::new(0);
/// Write transactions whose permanent error was turned into a redo because a read they had recorded changed before the error was answered.
pub static TX_RECHECKS: AtomicU64 = AtomicU64::new(0);
/// Transactions that found no idle connection with the pool at its cap, and waited for one.
pub static CONN_WAITS: AtomicU64 = AtomicU64::new(0);

/// What the runner needs to know about a failed transaction body.
pub trait Retry {
    /// The whole transaction is redone (serialization failure, deadlock).
    fn retryable(&self) -> bool;
    /// The body ended with a POSIX errno answered to the client (ENOENT, EEXIST, EDQUOT, ...): a file-system answer, not a failure of the transaction.
    fn fs_errno(&self) -> bool {
        false
    }
}
impl Retry for RecordError {
    fn retryable(&self) -> bool {
        self.is_retryable()
    }
    fn fs_errno(&self) -> bool {
        matches!(self, RecordError::QuotaExceeded { .. })
    }
}
impl Retry for BloomFsError {
    fn retryable(&self) -> bool {
        self.is_retryable()
    }
    fn fs_errno(&self) -> bool {
        matches!(self, BloomFsError::Errno(_) | BloomFsError::BatchOp { .. }) || self.quota_exceeded().is_some()
    }
}

/// The connection budget and policy (from the environment, see [`Limits::from_env`]).
#[derive(Clone, Debug)]
pub struct Limits {
    /// `BLOOMD_PG_MAX_CONNS` (default 60, at least 3): every connection of the process, the catalog's own session included
    pub max_conns: usize,
    /// `BLOOMD_PG_CONNS_PER_VOLUME` (default 16): transactions of ONE volume in flight at once (nested ones not counted), so one busy volume cannot take every connection
    pub per_vol: usize,
    /// `BLOOMD_PG_IDLE_S` (default 20): an idle connection is closed after this many seconds
    pub idle_s: u64,
    /// `BLOOMD_PG_MAX_TRIES` (default 50): transaction attempts
    pub max_tries: u32,
    /// `BLOOMD_PG_BORN_GENERATION`: model generation of a NEW volume (default the binary's own)
    pub born: u64,
}
impl Limits {
    pub fn from_env() -> Self {
        let max: usize = env("BLOOMD_PG_MAX_CONNS", "60").parse().unwrap_or(60);
        if max < 3 {
            tracing::warn!(
                max,
                "BLOOMD_PG_MAX_CONNS below 3: using 3 (the catalog's session, one transaction, one nested inode-number reservation)"
            );
        }
        Self {
            max_conns: max.max(3),
            per_vol: env("BLOOMD_PG_CONNS_PER_VOLUME", "16")
                .parse::<usize>()
                .unwrap_or(16)
                .max(1),
            idle_s: env("BLOOMD_PG_IDLE_S", "20").parse().unwrap_or(20),
            max_tries: env("BLOOMD_PG_MAX_TRIES", "50").parse().unwrap_or(50),
            born: env("BLOOMD_PG_BORN_GENERATION", &CHUNKS_GENERATION.to_string())
                .parse()
                .unwrap_or(CHUNKS_GENERATION),
        }
    }
}

/// Connection settings and policy: `BLOOMD_PG_DSN` (default a local instance) and [`Limits`].
pub struct Backend {
    dsn: String,
    meta: Arc<RecordMetadata>,
    codec: Arc<PgCodec>,
    catalog: Catalog,
    vols: Mutex<HashMap<String, Arc<Vol>>>,
    dbs: Mutex<HashMap<String, &'static Db>>,
    limits: Limits,
    /// every pool connection (busy or idle) holds one permit: `max_conns - 1` (the catalog's session is the other one), whatever the number of volumes
    conns: Arc<Semaphore>,
    /// transactions in flight that are not nested in another one: one fewer than the pool, so a nested transaction (an inode-number block reserved while the
    /// caller's transaction is open) always finds a connection and cannot deadlock against the transactions waiting for it
    outer: Arc<Semaphore>,
    /// idle connections, most recently used last
    free: Mutex<Vec<Idle>>,
    /// a connection went back to `free`
    returned: Notify,
}

/// A volume of this process: its concurrency limit, its state shared by every connection (see [`PgVolume`]), and its commits since the last fold.
struct Vol {
    id: String,
    sem: Arc<Semaphore>,
    state: Arc<PgVolume>,
    commits: AtomicU64,
}
/// An idle connection with the permit that counts it against the cap, and when it went idle.
struct Idle {
    conn: Arc<PgConn>,
    permit: OwnedSemaphorePermit,
    since: std::time::Instant,
}

fn env(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

impl Backend {
    pub async fn connect(meta: Arc<RecordMetadata>) -> Result<Arc<Self>, RecordError> {
        let dsn = env(
            "BLOOMD_PG_DSN",
            "host=127.0.0.1 port=5432 user=postgres dbname=postgres",
        );
        let me = Self::open(&dsn, meta, Limits::from_env()).await?;
        // idle connections are closed after BLOOMD_PG_IDLE_S seconds, so a server does not keep connections it no longer needs
        let w = Arc::downgrade(&me);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                let Some(be) = w.upgrade() else { return };
                be.reap_idle();
            }
        });
        // every volume that committed something is folded every BLOOMD_PG_FOLD_MS (250 ms by default): the size deltas its writes appended become part of its totals (quota and statistics read totals + pending deltas)
        let w = Arc::downgrade(&me);
        let every = std::time::Duration::from_millis(env("BLOOMD_PG_FOLD_MS", "250").parse().unwrap_or(250));
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(every).await;
                let Some(be) = w.upgrade() else { return };
                be.fold_busy().await;
            }
        });
        Ok(me)
    }
    /// The backend without its background jobs (tests).
    pub async fn open(dsn: &str, meta: Arc<RecordMetadata>, limits: Limits) -> Result<Arc<Self>, RecordError> {
        let catalog = Catalog::connect(dsn).await?;
        let codec = Arc::new(PgCodec::new(&meta)?);
        let pool = limits.max_conns.max(3) - 1;
        Ok(Arc::new(Self {
            dsn: dsn.to_string(),
            meta,
            codec,
            catalog,
            vols: Mutex::new(HashMap::new()),
            dbs: Mutex::new(HashMap::new()),
            conns: Arc::new(Semaphore::new(pool)),
            outer: Arc::new(Semaphore::new(pool - 1)),
            free: Mutex::new(Vec::new()),
            returned: Notify::new(),
            limits,
        }))
    }
    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }
    pub fn meta(&self) -> &Arc<RecordMetadata> {
        &self.meta
    }
    pub fn dsn(&self) -> &str {
        &self.dsn
    }
    /// (pool connections allowed, open now, idle now): the catalog's session is not counted.
    pub fn pool_stats(&self) -> (usize, usize, usize) {
        let cap = self.limits.max_conns.max(3) - 1;
        (
            cap,
            cap - self.conns.available_permits(),
            self.free.lock_unpoisoned().len(),
        )
    }

    /// Registers the volume if new and returns its model generation (the next transactions of the volume run at it).
    pub async fn provision(&self, vol: &str) -> Result<u64, RecordError> {
        let g = self.catalog.ensure_volume(vol, self.limits.born).await?;
        self.vol_with(vol, g).state.set_generation(ModelGeneration(g));
        Ok(g)
    }
    /// Opens a volume the catalog already knows, WITHOUT registering anything: its model generation, or None for a name the catalog does not know (the read-only RPCs:
    /// they never create a volume, see `Svc::open_volume`).
    pub async fn open_existing(&self, vol: &str) -> Result<Option<u64>, RecordError> {
        let Some(g) = self.catalog.generation(vol).await? else {
            return Ok(None);
        };
        self.vol_with(vol, g).state.set_generation(ModelGeneration(g));
        Ok(Some(g))
    }
    /// Moves the volume to model generation `to` (never down): the next transactions of the volume run at the new generation (the ones in flight finish at theirs).
    pub async fn bump_generation(&self, vol: &str, to: u64) -> Result<u64, RecordError> {
        let g = self.catalog.bump_generation(vol, to).await?;
        self.vol_with(vol, g).state.set_generation(ModelGeneration(g));
        Ok(g)
    }
    fn vol_with(&self, vol: &str, generation: u64) -> Arc<Vol> {
        self.vols
            .lock_unpoisoned()
            .entry(vol.to_string())
            .or_insert_with(|| {
                Arc::new(Vol {
                    id: vol.to_string(),
                    sem: Arc::new(Semaphore::new(self.limits.per_vol)),
                    commits: AtomicU64::new(0),
                    state: PgVolume::new(
                        &schema_of(vol),
                        self.meta.clone(),
                        self.codec.clone(),
                        ModelGeneration(generation),
                    ),
                })
            })
            .clone()
    }
    async fn vol(&self, vol: &str) -> Result<Arc<Vol>, RecordError> {
        if let Some(v) = self.vols.lock_unpoisoned().get(vol) {
            return Ok(v.clone());
        }
        let g = self.catalog.ensure_volume(vol, self.limits.born).await?; // a volume first met by a tool or the GC is registered like a first RPC would
        Ok(self.vol_with(vol, g))
    }
    /// Folds the volumes that committed since the last fold.
    async fn fold_busy(&self) {
        let vols: Vec<Arc<Vol>> = self.vols.lock_unpoisoned().values().cloned().collect();
        for v in vols {
            if v.commits.swap(0, Relaxed) == 0 {
                continue;
            }
            let r: Result<(), RecordError> = self.run(&v.id, |s| async move { s.fold().await }).await;
            v.commits.store(0, Relaxed); // the fold's own commit is not activity
            if let Err(e) = r {
                tracing::warn!(vol = %v.id, error = %e, "folding the size deltas into the volume totals failed (retried at the next fold)");
                v.commits.fetch_add(1, Relaxed);
            }
        }
    }
    /// Deletes the volume: its data (the schema) and its catalog row, and what this process knew about it (its state goes before and after the DROP: a
    /// transaction that began in between met the old schema, its state must not survive). A volume created later with the same name starts from a new state, at a
    /// new epoch, so no connection uses a statement prepared against the dropped tables.
    pub async fn drop_volume(&self, vol: &str) -> Result<(), RecordError> {
        self.forget(vol);
        let r = self.catalog.delete_volume(vol).await;
        self.forget(vol);
        r
    }
    fn forget(&self, vol: &str) {
        if let Some(v) = self.vols.lock_unpoisoned().remove(vol) {
            v.state.invalidate();
        }
    }
    /// Folds one volume now (tools, tests).
    pub async fn fold_now(&self, vol: &str) -> Result<(), RecordError> {
        self.run(vol, |s| async move { s.fold().await }).await
    }
    /// Closes the connections that have been idle for `idle_s` seconds (and the broken ones).
    fn reap_idle(&self) {
        let idle_s = self.limits.idle_s;
        self.free
            .lock_unpoisoned()
            .retain(|i| i.since.elapsed().as_secs() < idle_s && !i.conn.is_closed());
    }
    /// An idle connection, preferably the most recent one that served the volume of `epoch` last (its statements are prepared), else the most recent one.
    fn take_idle(&self, epoch: u64) -> Option<(Arc<PgConn>, OwnedSemaphorePermit)> {
        let mut f = self.free.lock_unpoisoned();
        f.retain(|i| !i.conn.is_closed());
        let ix = f
            .iter()
            .rposition(|i| i.conn.last_epoch() == epoch)
            .or_else(|| f.len().checked_sub(1))?;
        let i = f.remove(ix);
        Some((i.conn, i.permit))
    }
    /// A connection with its permit against the cap: an idle one, else a new one while under the cap, else the first that goes back to the pool (or the first
    /// free slot).
    async fn checkout(&self, epoch: u64) -> Result<(Arc<PgConn>, OwnedSemaphorePermit), RecordError> {
        let mut waited = false;
        loop {
            let notified = self.returned.notified();
            tokio::pin!(notified);
            notified.as_mut().enable(); // registered before looking: a connection returned after the look wakes us
            if let Some(c) = self.take_idle(epoch) {
                return Ok(c);
            }
            if let Ok(pm) = self.conns.clone().try_acquire_owned() {
                return Ok((PgConn::connect(&self.dsn).await?, pm));
            }
            if !waited {
                waited = true;
                CONN_WAITS.fetch_add(1, Relaxed);
            }
            tokio::select! {
                () = &mut notified => {}
                pm = self.conns.clone().acquire_owned() => {
                    let pm = pm.map_err(|_| RecordError::UnsupportedType("connection cap closed".into()))?;
                    return Ok((PgConn::connect(&self.dsn).await?, pm));
                }
            }
        }
    }
    /// Gives a connection back (a broken one is dropped, which frees its slot).
    fn checkin(&self, conn: Arc<PgConn>, permit: OwnedSemaphorePermit) {
        if conn.is_closed() {
            return;
        }
        self.free.lock_unpoisoned().push(Idle {
            conn,
            permit,
            since: std::time::Instant::now(),
        });
        self.returned.notify_one();
    }

    /// Runs `f` in a transaction on a connection bound to `vol`, commits, and redoes `f` from the start on a retryable failure (back-off 1 ms doubling to 40 ms,
    /// `BLOOMD_PG_MAX_TRIES` attempts). At most `BLOOMD_PG_CONNS_PER_VOLUME` of them run at once per volume. The body must not start another transaction
    /// and wait for it (see [`Self::run_nested`]).
    pub async fn run<F, Fut, T, E>(&self, vol: &str, f: F) -> Result<T, E>
    where
        F: FnMut(PgStore) -> Fut,
        Fut: Future<Output = Result<T, E>>,
        E: From<RecordError> + Retry,
    {
        self.run_in(vol, false, false, f).await
    }
    /// [`Self::run`] for a WRITE RPC: a body that fails with a permanent error (an errno) re-validates the reads it recorded before the error is answered; when one changed, the
    /// body is redone like after a conflict (see `PgStore::recheck_and_rollback`). Only that error path pays (one round trip); success and read-only RPCs pay nothing.
    pub async fn run_write<F, Fut, T, E>(&self, vol: &str, f: F) -> Result<T, E>
    where
        F: FnMut(PgStore) -> Fut,
        Fut: Future<Output = Result<T, E>>,
        E: From<RecordError> + Retry,
    {
        self.run_in(vol, false, true, f).await
    }
    /// [`Self::run`] for a short transaction that is started (and awaited) while the caller holds a connection in a transaction of its own (the inode-number block
    /// reservation): it is not counted against the per-volume limit and may take the connection the others leave free, so it always gets one. Its body must
    /// not start another transaction.
    pub async fn run_nested<F, Fut, T, E>(&self, vol: &str, f: F) -> Result<T, E>
    where
        F: FnMut(PgStore) -> Fut,
        Fut: Future<Output = Result<T, E>>,
        E: From<RecordError> + Retry,
    {
        self.run_in(vol, true, false, f).await
    }
    async fn run_in<F, Fut, T, E>(&self, vol: &str, nested: bool, recheck: bool, mut f: F) -> Result<T, E>
    where
        F: FnMut(PgStore) -> Fut,
        Fut: Future<Output = Result<T, E>>,
        E: From<RecordError> + Retry,
    {
        let v = self.vol(vol).await.map_err(E::from)?;
        let closed = || E::from(RecordError::UnsupportedType("pool closed".into()));
        let _vol_permit = if nested {
            None
        } else {
            Some(v.sem.clone().acquire_owned().await.map_err(|_| closed())?)
        };
        let _outer_permit = if nested {
            None
        } else {
            Some(self.outer.clone().acquire_owned().await.map_err(|_| closed())?)
        };
        let (conn, permit) = self.checkout(v.state.epoch()).await.map_err(E::from)?;
        let store = PgStore::bind(conn.clone(), v.state.clone()); // at the volume's generation now, for every attempt
        let mut tries = 0u32;
        let out = loop {
            tries += 1;
            if let Err(e) = store.begin().await {
                break Err(E::from(e));
            }
            match f(store.clone()).await {
                Ok(v2) => match store.commit().await {
                    Ok(()) => {
                        TX_COMMITS.fetch_add(1, Relaxed);
                        v.commits.fetch_add(1, Relaxed);
                        break Ok(v2);
                    }
                    Err(e) => {
                        if e.is_retryable() && tries < self.limits.max_tries {
                            self.retry_pause(tries).await;
                            continue;
                        }
                        break Err(E::from(e));
                    }
                },
                Err(e) => {
                    // a write's permanent error is answered only if what it read still holds (else the error may come from a stale read: redo the body)
                    if recheck && !e.retryable() && tries < self.limits.max_tries {
                        if let Err(re) = store.recheck_and_rollback().await {
                            if re.is_retryable() {
                                TX_RECHECKS.fetch_add(1, Relaxed);
                                self.retry_pause(tries).await;
                                continue;
                            }
                        }
                    }
                    let _ = store.rollback().await;
                    if e.retryable() && tries < self.limits.max_tries {
                        self.retry_pause(tries).await;
                        continue;
                    }
                    break Err(e);
                }
            }
        };
        if let Err(e) = &out {
            if e.fs_errno() {
                TX_ERRNO.fetch_add(1, Relaxed);
            } else {
                TX_FAILED.fetch_add(1, Relaxed);
            }
        }
        let _ = store.rollback().await; // a connection goes back without an open transaction (no-op when committed)
        drop(store);
        self.checkin(conn, permit); // a cancelled run never gets here: its connection is dropped (closed), its slot freed
        out
    }
    async fn retry_pause(&self, tries: u32) {
        TX_RETRIES.fetch_add(1, Relaxed);
        let ms = (1u64 << tries.min(6)).min(40);
        tokio::time::sleep(std::time::Duration::from_millis(ms + (tries as u64 * 7) % 5)).await;
    }
}

/// The set of volumes of this process.
#[derive(Clone)]
pub struct Fleet {
    be: Arc<Backend>,
}
impl Fleet {
    pub fn new(be: Arc<Backend>) -> Self {
        Self { be }
    }
    pub fn backend(&self) -> &Arc<Backend> {
        &self.be
    }
    /// The handle of volume `vol` (one per volume per process, never freed: volumes are bounded).
    pub fn db(&self, vol: &str) -> &'static Db {
        let mut dbs = self.be.dbs.lock_unpoisoned();
        dbs.entry(vol.to_string()).or_insert_with(|| {
            Box::leak(Box::new(Db {
                be: self.be.clone(),
                vol: vol.to_string(),
            }))
        })
    }
}
/// A volume's handle.
pub struct Db {
    be: Arc<Backend>,
    vol: String,
}
impl Db {
    pub fn vol(&self) -> &str {
        &self.vol
    }
    pub fn backend(&self) -> &Arc<Backend> {
        &self.be
    }
    /// Runs `f` in one transaction of the volume; see [`Backend::run`].
    pub async fn run<F, Fut, T, E>(&self, f: F) -> Result<T, E>
    where
        F: FnMut(PgStore) -> Fut,
        Fut: Future<Output = Result<T, E>>,
        E: From<RecordError> + Retry,
    {
        self.be.run(&self.vol, f).await
    }
    /// Runs `f` as a WRITE transaction; see [`Backend::run_write`].
    pub async fn run_write<F, Fut, T, E>(&self, f: F) -> Result<T, E>
    where
        F: FnMut(PgStore) -> Fut,
        Fut: Future<Output = Result<T, E>>,
        E: From<RecordError> + Retry,
    {
        self.be.run_write(&self.vol, f).await
    }
}

// ---- election: a lease row in the catalog ----

/// One participant (a process incarnation) of an election.
#[derive(Clone, Debug)]
pub struct ParticipantId(String);
impl ParticipantId {
    pub fn new(s: String) -> Result<Self, String> {
        if s.is_empty() {
            Err("empty participant id".into())
        } else {
            Ok(Self(s))
        }
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// What a participant remembers between polls: the lease length it asks for.
#[derive(Clone, Debug)]
pub struct LocalState {
    pub lease: std::time::Duration,
}
impl LocalState {
    pub fn unknown() -> Self {
        Self {
            lease: std::time::Duration::from_secs(30),
        }
    }
    pub fn with_lease(lease: std::time::Duration) -> Self {
        Self { lease }
    }
}

impl Fleet {
    /// Asks for (or renews) the lease `name` for `holder`: true when it holds it now.
    pub async fn lead(
        &self,
        name: &str,
        holder: &ParticipantId,
        lease: std::time::Duration,
    ) -> Result<bool, RecordError> {
        self.be
            .catalog()
            .lead(
                name,
                holder.as_str(),
                i64::try_from(lease.as_millis()).unwrap_or(30_000),
            )
            .await
    }
    /// The ids of the registered volumes.
    pub async fn volume_ids(&self) -> Result<Vec<String>, RecordError> {
        Ok(self
            .be
            .catalog()
            .volumes()
            .await?
            .into_iter()
            .map(|(id, _, _)| id)
            .collect())
    }
}

#[cfg(test)]
mod tests {
    //! The shared pool against a real PostgreSQL (skipped unless BLOOMD_TEST_PG_URL is set, like the core's contract tests).
    use super::*;
    use bloom_fs_core::model::{Dirent, record_metadata};
    use bloom_fs_store::{RecordReadMode, Store};

    fn test_dsn() -> Option<String> {
        let v = std::env::var("BLOOMD_TEST_PG_URL").ok();
        if v.is_none() {
            eprintln!("SKIPPED: BLOOMD_TEST_PG_URL is not set (needs a PostgreSQL, see docs/TESTING.md)");
        }
        v
    }
    fn limits(max_conns: usize, born: u64) -> Limits {
        Limits {
            max_conns,
            per_vol: 16,
            idle_s: 20,
            max_tries: 50,
            born,
        }
    }
    fn dirent(name: &str, ino: i64) -> Dirent {
        Dirent {
            layer: 1,
            parent: 1,
            name: name.into(),
            ino,
            kind: 8,
            whiteout: false,
            mtime_ns: 1,
        }
    }
    fn conn_id(s: &PgStore) -> usize {
        Arc::as_ptr(s.conn()) as usize
    }

    /// One connection for every transaction: volume V is written and read (statements prepared on it), its generation bumped, V is deleted and created again
    /// with the same name. The SAME connection serves the new V: the old rows are gone, writes and reads work, the new V starts at its born generation, and
    /// the statement it uses for the same SQL text is a new prepared statement, never the one prepared against the dropped tables.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_volume_deleted_and_created_again_never_uses_the_statements_of_the_dropped_one() {
        let Some(dsn) = test_dsn() else { return };
        let be = Backend::open(&dsn, record_metadata().unwrap(), limits(3, 1))
            .await
            .unwrap(); // the catalog + ONE connection for transactions + one for nested ones
        let vol = format!("recreate-{}", std::process::id());
        let _ = be.drop_volume(&vol).await;
        let load_sql = format!(
            "SELECT fp, val, ver FROM \"{}\".\"dirent\" WHERE k0=$1 AND k1=$2 AND k2=$3",
            schema_of(&vol)
        );
        // (connection, generation, the prepared statement of `load_sql` as cached, the rows read)
        let probe = |be: &Arc<Backend>, write: Option<Dirent>| {
            let (be, vol, sql) = (be.clone(), vol.clone(), load_sql.clone());
            async move {
                be.run(&vol, |s| {
                    let (write, sql) = (write.clone(), sql.clone());
                    async move {
                        if let Some(d) = &write {
                            s.store_record(d).await?;
                        }
                        let old = s
                            .load_record::<Dirent>(&Dirent::key(1, 1, "old".to_string())?, RecordReadMode::Snapshot)
                            .await?;
                        let new = s
                            .load_record::<Dirent>(&Dirent::key(1, 1, "new".to_string())?, RecordReadMode::Snapshot)
                            .await?;
                        let st = s
                            .conn()
                            .stmt(s.volume().epoch(), &sql)
                            .await
                            .map_err(|e| bloom_fs_store::errors::pg_error(&e))?;
                        Ok::<_, RecordError>((
                            conn_id(&s),
                            s.stored_data_generation().map_or(0, |g| g.0),
                            format!("{st:?}"),
                            old.map(|d| d.ino),
                            new.map(|d| d.ino),
                        ))
                    }
                })
                .await
                .unwrap()
            }
        };
        assert_eq!(be.provision(&vol).await.unwrap(), 1);
        let (c1, g1, st1, old1, _) = probe(&be, Some(dirent("old", 7))).await;
        assert_eq!((g1, old1), (1, Some(7)));
        assert_eq!(be.bump_generation(&vol, 2).await.unwrap(), 2);
        let (c2, g2, st2, ..) = probe(&be, None).await;
        assert_eq!(
            (c2, g2),
            (c1, 2),
            "the same connection, and the next transaction runs at the bumped generation"
        );
        assert_eq!(st2, st1, "same volume, same SQL: the cached statement is reused");
        be.drop_volume(&vol).await.unwrap();
        assert!(!be.catalog().exists(&vol).await.unwrap());
        // the volume again, same name: registered anew (born at generation 1), set up on the same connection
        assert_eq!(be.provision(&vol).await.unwrap(), 1);
        let (c3, g3, st3, old3, new3) = probe(&be, Some(dirent("new", 9))).await;
        assert_eq!(c3, c1, "the one connection of the pool serves the new volume");
        assert_eq!(g3, 1, "the new volume runs at its own generation");
        assert_eq!(
            (old3, new3),
            (None, Some(9)),
            "the old rows are gone, the new ones are there"
        );
        assert_ne!(
            st3, st1,
            "a statement prepared against the dropped tables must not be used for the new volume"
        );
        let (_, _, st4, ..) = probe(&be, None).await;
        assert_eq!(st4, st3, "the new volume's statements are cached in turn");
        let stats = be
            .run(&vol, |s| async move { s.record_global_statistics().await })
            .await
            .unwrap();
        assert_eq!(stats.count, 1, "the statistics are the new volume's (one dirent)");
        be.drop_volume(&vol).await.unwrap();
        let name = |d: &str| d.split('"').nth(1).unwrap_or("?").to_string();
        println!(
            "delete + create again on one connection: dirent read prepared as {} before, as {} after",
            name(&st1),
            name(&st3)
        );
    }

    /// Many volumes over the smallest pool (one connection for transactions, one for nested ones): concurrent transactions on 6 volumes, each starting a NESTED
    /// transaction (as an inode-number reservation does) while its own is open, all complete, on at most 2 connections.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn many_volumes_and_nested_transactions_share_two_connections() {
        let Some(dsn) = test_dsn() else { return };
        let be = Backend::open(&dsn, record_metadata().unwrap(), limits(3, CHUNKS_GENERATION))
            .await
            .unwrap();
        let vols: Vec<String> = (0..6).map(|i| format!("share{i}-{}", std::process::id())).collect();
        for v in &vols {
            let _ = be.drop_volume(v).await;
            be.provision(v).await.unwrap();
        }
        let used = Arc::new(Mutex::new(std::collections::HashSet::new()));
        let mut hs = Vec::new();
        for k in 0..36 {
            let (be, vol, used) = (be.clone(), vols[k % vols.len()].clone(), used.clone());
            hs.push(tokio::spawn(async move {
                be.run(&vol, |s| {
                    let (be, vol, used) = (be.clone(), vol.clone(), used.clone());
                    async move {
                        used.lock().unwrap().insert(conn_id(&s));
                        s.store_record(&dirent(&format!("f{k}"), k as i64)).await?;
                        let inner = be
                            .run_nested(&vol, |n| {
                                let used = used.clone();
                                async move {
                                    used.lock().unwrap().insert(conn_id(&n));
                                    n.load_record::<Dirent>(
                                        &Dirent::key(1, 1, format!("f{k}"))?,
                                        RecordReadMode::Snapshot,
                                    )
                                    .await
                                }
                            })
                            .await?;
                        assert!(
                            inner.is_none(),
                            "the nested transaction does not see the open one's write"
                        );
                        Ok::<_, RecordError>(())
                    }
                })
                .await
            }));
        }
        let all = tokio::time::timeout(std::time::Duration::from_secs(60), futures::future::join_all(hs))
            .await
            .expect("no deadlock: every transaction completes");
        for r in all {
            r.unwrap().unwrap();
        }
        for v in &vols {
            let n = be
                .run(v, |s| async move {
                    s.scan_raw_records::<Dirent>(
                        &bloom_fs_store::RawScanStartKey::Beginning,
                        &bloom_fs_store::RawScanEndKey::End,
                        bloom_fs_store::ScanLimit::Count(100),
                    )
                    .await
                })
                .await
                .unwrap()
                .len();
            assert_eq!(n, 6, "every write of {v} committed");
        }
        let n = used.lock().unwrap().len();
        let (cap, open, _) = be.pool_stats();
        println!(
            "36 transactions + 36 nested ones on 6 volumes: {n} distinct connections, pool cap {cap}, open now {open}"
        );
        assert!(n <= 2 && open <= 2 && cap == 2);
        for v in &vols {
            be.drop_volume(v).await.unwrap();
        }
    }
}
