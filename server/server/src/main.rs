//! bloom-server: the gRPC server of Bloom (tonic + rustls). Metadata in PostgreSQL, file data in an object store; static or signed bearer tokens.
#![recursion_limit = "256"]
mod blocks;
mod chunkstore;
#[macro_use]
mod pagedscan;
mod blockstats;
mod gc;
mod metrics;
mod poison;
mod repack;
mod scheduler;
mod spiller;
pub mod pb {
    tonic::include_proto!("bloomfs.v1");
}

#[allow(dead_code)]
mod auth;
mod authlayer;
mod backend;
mod config;
mod init;
mod token;
use crate::poison::{MutexExt, RwLockExt};
use std::sync::Arc;
use tonic::metadata::MetadataValue;

use crate::backend::Fleet;
use bloom_fs_core::error::BloomFsError;
use bloom_fs_core::fsops::{self, SetAttr};
use bloom_fs_core::layersum;
use bloom_fs_core::locks;
use bloom_fs_core::merge as core_merge;
use bloom_fs_core::model::{Inode, record_metadata};
use bloom_fs_store::Store as _;
use pb::bloom_fs_server::{BloomFs, BloomFsServer};
use pb::*;
use tonic::transport::{Identity, Server, ServerTlsConfig};
use tonic::{Request, Response, Status};

#[derive(Clone)]
struct Svc {
    fleet: Arc<Fleet>,
    writes: Arc<tokio::sync::Semaphore>,
    default_volume: String,
    ready: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    sum_sem: Arc<tokio::sync::Semaphore>,
}

fn to_attr(i: &Inode) -> Attr {
    Attr {
        ino: i.ino as u64,
        mode: i.mode as u32,
        nlink: i.nlink as u32,
        uid: i.uid as u32,
        gid: i.gid as u32,
        size: i.size as u64,
        blocks: (i.size as u64).div_ceil(512),
        atime_ns: i.atime_ns,
        mtime_ns: i.mtime_ns,
        ctime_ns: i.ctime_ns,
        crtime_ns: i.crtime_ns,
        generation: i.generation as u64,
        rdev: i.rdev as u32,
    }
}
fn to_entry(i: &Inode) -> Entry {
    Entry {
        ino: i.ino as u64,
        attr: Some(to_attr(i)),
        generation: i.generation as u64,
        attr_ttl_ms: 1000,
        entry_ttl_ms: 1000,
    }
}

/// `BLOOMD_TAGS=1`: CreateTag / DeleteTag are served (default off: readers first, every server that can serve the volume must run a build that knows the Tag record before tags are created). ListTags / ResolveRef / tag refs always work.
/// BLOOMD_BRANCH_GC=1: DeleteBranch (soft delete), UndeleteBranch and the branch/layer GC. Off by default like BLOOMD_TAGS: the DeadBranch/DeadLayer record types are unknown to older binaries (they never scan them: a deleted
/// branch is simply gone for them), so enable it only once every binary that can serve the volume has been replaced by a build that knows the types (readers first).
fn branch_gc_enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| matches!(std::env::var("BLOOMD_BRANCH_GC").as_deref(), Ok("1")))
}
/// Grace window of a soft-deleted branch (BLOOMD_BRANCH_GRACE_S, default 7 days; seconds for tests).
fn branch_grace_ns() -> i64 {
    static G: std::sync::OnceLock<i64> = std::sync::OnceLock::new();
    *G.get_or_init(|| {
        std::env::var("BLOOMD_BRANCH_GRACE_S")
            .ok()
            .and_then(|v| v.parse::<i64>().ok())
            .filter(|v| *v >= 0)
            .unwrap_or(7 * 86_400)
            .saturating_mul(1_000_000_000)
    })
}
fn tags_enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| matches!(std::env::var("BLOOMD_TAGS").as_deref(), Ok("1")))
}
fn tag_pb(t: bloom_fs_core::model::Tag) -> Tag {
    Tag {
        name: t.name,
        commit_id: format!("c{}", t.commit),
        message: t.message,
        time_ns: t.time_ns,
    }
}
fn errno_code(n: i32) -> tonic::Code {
    match n {
        2 => tonic::Code::NotFound,
        1 | 30 => tonic::Code::PermissionDenied,
        31 => tonic::Code::ResourceExhausted,
        17 | 39 => tonic::Code::AlreadyExists,
        13 => tonic::Code::PermissionDenied,
        22 | 20 | 21 | 36 | 27 => tonic::Code::InvalidArgument,
        37 => tonic::Code::ResourceExhausted,
        28 => tonic::Code::ResourceExhausted,
        38 | 95 => tonic::Code::Unimplemented,
        61 => tonic::Code::NotFound,
        34 | 7 => tonic::Code::InvalidArgument,
        _ => tonic::Code::Internal,
    }
}
fn holder_info(h: &locks::Holder) -> LockInfo {
    let id = authlayer::caller().map_or_else(|| h.client_id.clone(), |c| c.unbind(&h.client_id).to_string());
    LockInfo {
        r#type: i32::from(h.rng.t),
        start: h.rng.start,
        end: h.rng.end,
        pid: h.pid,
        client_id: id,
    }
}

/// ResourceExhausted, NOT retryable (no `x-retryable`), `x-errno` 27 (EFBIG): the request does not fit one store transaction (size limit).
fn too_large_status(detail: &str, errno: i32, method: &str) -> Status {
    let what = match method {
        "Merge" => {
            "merge too large: the changed paths and data do not fit one store transaction; merge a smaller set of changes (commit and merge in steps)"
        }
        "Diff" => "diff too large: the two trees are too big to compare in one store transaction",
        _ => "request too large for one store transaction",
    };
    let mut s = Status::new(tonic::Code::ResourceExhausted, format!("{what} [{detail}]"));
    s.metadata_mut().insert("x-errno", MetadataValue::from(errno));
    s.metadata_mut()
        .insert("x-outcome", MetadataValue::from_static("not-applied")); // the limit is checked before anything is sent to the database
    s
}

// ---- chunk store: presign policy, budget of presigned but uncommitted bytes, recently verified objects ----
static CHUNK_POLICY: std::sync::OnceLock<chunkstore::Policy> = std::sync::OnceLock::new();
/// Presigned-but-not-yet-committed bytes per volume (in memory, window = the URL TTL): bounds the garbage a client can upload without ever committing.
static OUTSTANDING: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, Vec<(std::time::Instant, u64)>>>,
> = std::sync::LazyLock::new(Default::default);
fn outstanding_sum(vol: &str, ttl: std::time::Duration) -> u64 {
    let mut m = OUTSTANDING.lock_unpoisoned();
    let v = m.entry(vol.to_string()).or_default();
    v.retain(|(t, _)| t.elapsed() < ttl);
    v.iter().map(|(_, b)| *b).sum()
}
fn outstanding_add(vol: &str, bytes: u64) {
    OUTSTANDING
        .lock_unpoisoned()
        .entry(vol.to_string())
        .or_default()
        .push((std::time::Instant::now(), bytes));
}
/// An object counts as "already stored" for dedupe only while it is younger than this (object GC never marks an object younger than BLOOMD_GC_GRACE_S, 1 h by default, so a younger object is safe to reference).
const CHUNK_FRESH_MS: i64 = 30 * 60 * 1000;
/// File entries of one CommitBlock (and rows: at most 6000 pointer rows per call).
const BLOCK_MAX_ENTRIES: usize = 2000;
const BLOCK_MAX_ROWS: u64 = 6000;
/// (volume, sha, len) objects HEAD-verified in the last 10 minutes.
static VERIFIED: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<(String, Vec<u8>, u32), std::time::Instant>>,
> = std::sync::LazyLock::new(Default::default);
fn verified_recent(vol: &str, sha: &[u8], len: u32) -> bool {
    VERIFIED
        .lock_unpoisoned()
        .get(&(vol.to_string(), sha.to_vec(), len))
        .is_some_and(|t| t.elapsed() < std::time::Duration::from_secs(600))
}
fn verified_note(vol: &str, sha: &[u8], len: u32) {
    let mut m = VERIFIED.lock_unpoisoned();
    if m.len() > 4096 {
        m.retain(|_, t| t.elapsed() < std::time::Duration::from_secs(600));
    }
    m.insert((vol.to_string(), sha.to_vec(), len), std::time::Instant::now());
}
/// A commit consumed `bytes` of the presigned-outstanding budget of the volume (oldest entries first).
fn outstanding_sub(vol: &str, mut bytes: u64) {
    let mut m = OUTSTANDING.lock_unpoisoned();
    if let Some(v) = m.get_mut(vol) {
        while bytes > 0 && !v.is_empty() {
            if v[0].1 <= bytes {
                bytes -= v[0].1;
                v.remove(0);
            } else {
                v[0].1 -= bytes;
                bytes = 0;
            }
        }
    }
}
fn chunkstore_status(e: &bloom_fs_core::chunkstore::StoreError) -> Status {
    use bloom_fs_core::chunkstore::StoreError;
    let (code, retry) = match e {
        StoreError::Transient(_) => (tonic::Code::Unavailable, true),
        StoreError::Permanent(_) => (tonic::Code::Internal, false),
    };
    let mut s = Status::new(code, e.to_string());
    s.metadata_mut().insert("x-errno", MetadataValue::from_static("5"));
    if retry {
        s.metadata_mut().insert("x-retryable", MetadataValue::from_static("1"));
    }
    s.metadata_mut()
        .insert("x-outcome", MetadataValue::from_static("not-applied"));
    s
}
/// Disk quota exceeded: ResourceExhausted + `x-errno 122` (EDQUOT), `x-outcome not-applied` (the gate runs before any mutation), NO `x-retryable`.
fn quota_status(consumed: u64, limit: u64) -> Status {
    let mut s = Status::new(
        tonic::Code::ResourceExhausted,
        format!("disk quota exceeded: {consumed} bytes consumed, the volume limit is {limit}"),
    );
    s.metadata_mut().insert("x-errno", MetadataValue::from_static("122"));
    s.metadata_mut()
        .insert("x-outcome", MetadataValue::from_static("not-applied"));
    s
}
/// A stored record whose writer schema this binary does not know (`CodecError::SchemaNotExists`): a permanent data problem, so gRPC Internal + x-errno 5 (EIO), NO `x-retryable`
/// (not Unavailable + retryable: a client would retry it forever), x-outcome not-applied (the decode fails on a read, before any mutation commits).
fn schema_missing_status(fp: &str) -> Status {
    let mut s = Status::new(
        tonic::Code::Internal,
        format!(
            "a stored record cannot be decoded: its writer schema {fp} is unknown to this server (the volume holds rows written by a newer or different build of the server: run a build that knows this schema)"
        ),
    );
    s.metadata_mut().insert("x-errno", MetadataValue::from_static("5"));
    s.metadata_mut()
        .insert("x-outcome", MetadataValue::from_static("not-applied"));
    s
}
/// A reply built by `quota_status` (the handlers use it to decide on a reclaim-on-demand retry).
fn is_quota_status(s: &Status) -> bool {
    s.code() == tonic::Code::ResourceExhausted && s.metadata().get("x-errno").is_some_and(|v| v.as_bytes() == b"122")
}

fn status_of(e: BloomFsError) -> Status {
    status_of_m(e, &metrics::METHOD.try_with(|m| m.clone()).unwrap_or_default())
}

// ---- diff paging cache ----
const DIFF_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(120);
const DIFF_CACHE_MAX_ENTRIES: usize = 8;
/// Changes kept across all cached diffs (a Change is ~100-200 B: 600k is ~100 MB at most).
const DIFF_CACHE_MAX_CHANGES: usize = 600_000;
struct DiffCacheEntry {
    id: u64,
    fp: u64,
    at: std::time::Instant,
    changes: Arc<Vec<fsops::Change>>,
}
static DIFF_CACHE: std::sync::LazyLock<std::sync::Mutex<Vec<DiffCacheEntry>>> =
    std::sync::LazyLock::new(Default::default);
static DIFF_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
/// Candidate sets of FROZEN layers for the diff (per process): (volume, layer) -> (dirent keys, inode numbers, xattr inodes). A frozen layer never changes, so a diff after the first one skips its scans.
fn diff_cand_cache()
-> &'static std::sync::Mutex<std::collections::HashMap<(String, i64), Arc<(Vec<(i64, String)>, Vec<i64>, Vec<i64>)>>> {
    static C: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<(String, i64), Arc<(Vec<(i64, String)>, Vec<i64>, Vec<i64>)>>>,
    > = std::sync::OnceLock::new();
    C.get_or_init(Default::default)
}
fn diff_fingerprint(ctx: &Option<pb::Ctx>, ref_a: &str, ref_b: &str, va: &fsops::View, vb: &fsops::View) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    (
        ctx.as_ref().map(|c| c.volume.as_str()),
        ref_a,
        ref_b,
        &va.stack,
        &vb.stack,
    )
        .hash(&mut h);
    h.finish()
}
/// `d1.<id hex>.<fp hex>.<path>` -> (id, fp, path); None for an empty cursor or a bare path (no cache id: the diff is recomputed and continues after that path).
fn parse_diff_cursor(c: &str) -> Option<(u64, u64, String)> {
    let rest = c.strip_prefix("d1.")?;
    let mut it = rest.splitn(3, '.');
    let (id, fp, path) = (
        u64::from_str_radix(it.next()?, 16).ok()?,
        u64::from_str_radix(it.next()?, 16).ok()?,
        it.next()?,
    );
    Some((id, fp, path.to_string()))
}
fn diff_cache_get(id: u64, fp: u64) -> Option<Arc<Vec<fsops::Change>>> {
    let mut c = DIFF_CACHE.lock_unpoisoned();
    c.retain(|e| e.at.elapsed() < DIFF_CACHE_TTL);
    c.iter().find(|e| e.id == id && e.fp == fp).map(|e| e.changes.clone())
}
fn diff_cache_put(fp: u64, changes: Arc<Vec<fsops::Change>>) -> u64 {
    let mut c = DIFF_CACHE.lock_unpoisoned();
    c.retain(|e| e.at.elapsed() < DIFF_CACHE_TTL);
    while c.len() >= DIFF_CACHE_MAX_ENTRIES
        || c.iter().map(|e| e.changes.len()).sum::<usize>() + changes.len() > DIFF_CACHE_MAX_CHANGES
    {
        if c.is_empty() {
            return 0;
        }
        c.remove(0);
    }
    let id = DIFF_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    c.push(DiffCacheEntry {
        id,
        fp,
        at: std::time::Instant::now(),
        changes,
    });
    id
}
fn diff_changed_status() -> Status {
    let mut s = Status::new(
        tonic::Code::FailedPrecondition,
        "diff changed since the first page (a commit, fork or merge moved one of the two refs): restart from the first page",
    );
    s.metadata_mut().insert("x-errno", MetadataValue::from_static("11"));
    s.metadata_mut()
        .insert("x-diff-changed", MetadataValue::from_static("1"));
    s.metadata_mut()
        .insert("x-outcome", MetadataValue::from_static("not-applied"));
    s
}
/// `method` is passed explicitly because the detached write tasks do not inherit the task-local method name.
fn status_of_m(e: BloomFsError, method: &str) -> Status {
    let mut failed_op: Option<usize> = None;
    let (code, errno, retry) = match &e {
        BloomFsError::Errno(n) => (errno_code(*n), *n, false),
        BloomFsError::BatchOp { index, errno } => {
            failed_op = Some(*index);
            (errno_code(*errno), *errno, false)
        }
        BloomFsError::Invalid(_) => (tonic::Code::InvalidArgument, 22, false),
        BloomFsError::Stale(_) => (tonic::Code::FailedPrecondition, 5, false),
        BloomFsError::Busy(_) => (tonic::Code::Unavailable, 11, true),
        BloomFsError::TooLarge(m) => {
            metrics::too_large();
            return too_large_status(m, 27, "Merge");
        }
        BloomFsError::LeaseLost(_) => (tonic::Code::FailedPrecondition, 5, false),
        BloomFsError::Internal(_) => (tonic::Code::Internal, 5, false),
        // the batch spent its time budget before the commit: known outcome (nothing applied); the client must SPLIT (x-batch-fit-ops), so NOT x-retryable
        BloomFsError::BatchSlow {
            fit_ops,
            elapsed_ms,
            open_ms,
            ..
        } => {
            metrics::batch_slow();
            let mut s = Status::new(tonic::Code::ResourceExhausted, e.to_string());
            let md = s.metadata_mut();
            md.insert("x-errno", MetadataValue::from_static("5"));
            md.insert("x-batch-slow", MetadataValue::from_static("1"));
            md.insert("x-batch-fit-ops", MetadataValue::from(*fit_ops));
            md.insert("x-batch-open-ms", MetadataValue::from(*open_ms));
            md.insert("x-batch-elapsed-ms", MetadataValue::from(*elapsed_ms));
            md.insert("x-outcome", MetadataValue::from_static("not-applied"));
            return s;
        }
        // the database is overloaded (opening the transaction took too long): retry with backoff, do NOT split (splitting multiplies the load)
        BloomFsError::Overloaded(_) => {
            metrics::batch_overloaded();
            (tonic::Code::Unavailable, 5, true)
        }
        BloomFsError::Store(inner) => {
            // the VOLUME QUOTA refused the write: permanent (EDQUOT 122), nothing applied, never x-retryable (a retry would meet the same refusal)
            if let Some((consumed, limit)) = e.quota_exceeded() {
                metrics::quota_refused();
                return quota_status(consumed, limit);
            }
            if let Some(fp) = e.schema_missing() {
                return schema_missing_status(&fp);
            }
            let m = inner.to_string();
            // retries exhausted on a serialization failure or a deadlock (SQLSTATE 40001 / 40P01): the client retries the request
            if e.is_retryable() {
                metrics::conflict_exhausted();
            }
            // Deterministic overruns are PERMANENT: the same request hits the same limit again (SQLSTATE class 54, program limit exceeded: a row, a statement or an index entry too big),
            // so a retry loop would never end. Everything else store-side is load or a lost connection: Unavailable + x-retryable (the class and code stay in the message).
            if matches!(e.pg_sqlstate(), Some(c) if c.starts_with("54")) {
                metrics::too_large();
                return too_large_status(&m, 27, method);
            }
            (tonic::Code::Unavailable, 5, true)
        }
    };
    let mut s = Status::new(code, e.to_string());
    if let Some(i) = failed_op {
        s.metadata_mut().insert("x-failed-op", MetadataValue::from(i));
    }
    s.metadata_mut().insert("x-errno", MetadataValue::from(errno));
    if retry {
        s.metadata_mut().insert("x-retryable", MetadataValue::from_static("1"));
    }
    // x-outcome (every failing reply built here): did the request change anything? (x-outcome in proto/bloom_fs.proto)
    s.metadata_mut().insert(
        "x-outcome",
        MetadataValue::from_static(bloom_fs_core::error::outcome_of(&e)),
    );
    s
}

/// A session id names a branch (or `c<N>`): at most 64 bytes, no control characters. Longer ones can never exist and would only grow the per-branch read-session map.
fn check_sess(sess: &str) -> Result<(), Status> {
    if sess.len() > 64 || sess.chars().any(char::is_control) {
        return Err(Status::invalid_argument("bad session id"));
    }
    Ok(())
}
impl Svc {
    /// The auth layer has already verified the request and scoped the caller; a handler running without one (a bug, or a spawned task without a scope) is refused.
    fn auth<T>(&self, _r: &Request<T>) -> Result<(), Status> {
        if authlayer::caller().is_some() {
            Ok(())
        } else {
            Err(Status::unauthenticated("bad token"))
        }
    }
    /// The writer identity stored for `raw` (`<sub>/<client_id>` for signed tokens, unchanged for the static token); `raw` is at most 64 bytes.
    fn bound(&self, raw: &str) -> Result<String, Status> {
        if raw.len() > 64 {
            return Err(status_of(BloomFsError::Invalid("client_id over 64 bytes".into())));
        }
        Ok(authlayer::caller()
            .ok_or_else(|| Status::unauthenticated("no authenticated caller"))?
            .bind(raw))
    }
    /// A write to a branch that a merge in this process is filling waits (up to BLOOMD_MERGE_WRITE_WAIT_S, default 30) for the merge to end instead of failing; the
    /// transaction then re-resolves the branch, so the write lands on the merged result. After the wait: retryable Unavailable.
    async fn wait_unlocked(&self, vol: &str, sess: &str) -> Result<(), Status> {
        let b = if sess.is_empty() { "main" } else { sess };
        if !core_merge::is_active(vol, b) {
            return Ok(());
        }
        static WAIT: std::sync::OnceLock<std::time::Duration> = std::sync::OnceLock::new();
        let wait = *WAIT.get_or_init(|| {
            std::time::Duration::from_secs(
                std::env::var("BLOOMD_MERGE_WRITE_WAIT_S")
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(30),
            )
        });
        let deadline = tokio::time::Instant::now() + wait;
        let t0 = std::time::Instant::now();
        loop {
            let n = MERGE_NOTIFY.notified();
            tokio::pin!(n);
            n.as_mut().enable();
            if !core_merge::is_active(vol, b) {
                metrics::merge_write_wait(t0.elapsed());
                return Ok(());
            }
            if tokio::time::timeout_at(deadline, n).await.is_err() {
                metrics::merge_write_wait(t0.elapsed());
                return Err(status_of(BloomFsError::Busy(
                    "the branch is being merged; retry".into(),
                )));
            }
        }
    }
    /// Block volumes (BLOOMD_BLOCK_VOLUMES): file data never goes to PostgreSQL through Write / WriteBlocks / Batch. A zero-length write is harmless and allowed.
    fn refuse_data_on_block_volume(&self, sid: &str, data_len: usize) -> Result<(), Status> {
        if data_len == 0 {
            return Ok(());
        }
        let vol = match sid.split_once('|') {
            Some((a, _)) if !a.is_empty() => a.to_string(),
            _ => self.default_volume.clone(),
        };
        if blockstats::is_block_volume(&vol) {
            return Err(blockstats::refuse_status(&vol));
        }
        Ok(())
    }
    /// A write was refused by the volume quota (`quota_status`): once, reap this volume's orphans (deleted-but-retained inodes, counted against the quota for BLOOMD_ORPHAN_TTL_S) that are
    /// older than the grace (BLOOMD_QUOTA_RECLAIM_GRACE_S, default 10 s, 0 = off), then the caller retries ONCE. Single flight: concurrent refused writes wait for one sweep and all retry
    /// when ANY bytes were freed meanwhile. Returns whether the retry is worth it. Trade-off: a file deleted while still open for more than the grace can lose its retained data when the
    /// quota is hit (without quota pressure, BLOOMD_ORPHAN_TTL_S applies).
    async fn reclaim_for_quota(&self, sid: &str) -> bool {
        static GRACE: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
        static FREED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        static FLIGHT: std::sync::LazyLock<tokio::sync::Mutex<()>> =
            std::sync::LazyLock::new(|| tokio::sync::Mutex::new(()));
        let grace = *GRACE.get_or_init(|| env("BLOOMD_QUOTA_RECLAIM_GRACE_S", "10").parse().unwrap_or(10));
        if grace == 0 {
            return false;
        }
        let vol = match sid.split_once('|') {
            Some((a, _)) if !a.is_empty() => a.to_string(),
            _ => self.default_volume.clone(),
        };
        let before = FREED.load(std::sync::atomic::Ordering::SeqCst);
        let _g = FLIGHT.lock().await;
        if FREED.load(std::sync::atomic::Ordering::SeqCst) == before {
            let cutoff = fsops::now_ns() - i64::try_from(grace).unwrap_or(i64::MAX).saturating_mul(1_000_000_000);
            let (_, _, done, bytes, _) = sweep_volume(&self.fleet, &vol, cutoff).await;
            if done > 0 {
                FREED.fetch_add(
                    u64::try_from(bytes.max(1)).unwrap_or(1),
                    std::sync::atomic::Ordering::SeqCst,
                );
                metrics::quota_reclaim(done as u64, bytes.max(0) as u64);
                tracing::info!(%vol, orphans = done, bytes, grace_s = grace, "quota reclaim: orphans reaped on demand, the refused write is retried");
            }
        }
        FREED.load(std::sync::atomic::Ordering::SeqCst) != before
    }
    /// A volume is created by its first WRITE (see `open_volume`). Idempotent.
    async fn ensure_volume(&self, vol: &str) -> Result<(), Status> {
        self.open_volume(vol, true).await
    }
    /// Opens `vol` for this process. `create` = true (writes, and the calls that start a mount: see `creates_on_open`): a new name is registered and set up (catalog row, schema,
    /// root, main branch). `create` = false (read-only RPCs): only a volume the catalog already knows is opened; any other name answers NotFound "no such volume" (x-errno 2,
    /// `no_such_volume`) and NOTHING is created (no catalog row, no schema): a typo such as `bloom scratch list` must not leave a volume `scratch` behind. Idempotent.
    async fn open_volume(&self, vol: &str, create: bool) -> Result<(), Status> {
        if self.ready.lock_unpoisoned().contains(vol) {
            return Ok(());
        }
        check_volume_id(vol)?;
        // an unknown name on a read is answered before any per-volume state exists (no single-flight gate is kept for it: unknown names cannot grow this process's maps)
        if !create
            && !self
                .fleet
                .backend()
                .catalog()
                .exists(vol)
                .await
                .map_err(|e| status_of_m(BloomFsError::from(e), "Provision"))?
        {
            tracing::debug!(%vol, "read-only RPC on a volume that does not exist: no such volume (nothing created)");
            return Err(no_such_volume());
        }
        if self.ready.lock_unpoisoned().len() >= metrics::max_volumes() {
            return Err(Status::resource_exhausted("too many volumes on this server"));
        }
        // single flight per volume: concurrent first RPCs wait for ONE provision (a paged counter repair of a big volume takes seconds and must not run twice in parallel)
        static GATES: std::sync::LazyLock<
            std::sync::Mutex<std::collections::HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
        > = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));
        let gate = GATES
            .lock_unpoisoned()
            .entry(vol.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let _g = gate.lock().await;
        if self.ready.lock_unpoisoned().contains(vol) {
            return Ok(());
        }
        // typed: a store failure under load is Unavailable + x-retryable (the client retries), never `internal`
        // (read-only: the volume can vanish between the check above and here, a DeleteVolume: still nothing is created)
        if !provision(&self.fleet, vol, create)
            .await
            .map_err(|e| status_of_m(e, "Provision"))?
        {
            return Err(no_such_volume());
        }
        let n = {
            let mut r = self.ready.lock_unpoisoned();
            r.insert(vol.to_string());
            r.len()
        };
        metrics::volumes_opened(n);
        Ok(())
    }
    /// (volume, session) of a `<volume>|<session>` id; an empty volume is the server's default volume.
    fn split_sid(&self, sid: &str) -> (String, String) {
        match sid.split_once('|') {
            Some((a, b)) => (
                if a.is_empty() {
                    self.default_volume.clone()
                } else {
                    a.to_string()
                },
                b.to_string(),
            ),
            None => (self.default_volume.clone(), sid.to_string()),
        }
    }
    /// The volume of `sid`, access-checked for `method` and opened WITHOUT creating it (NotFound "no such volume" when the catalog does not know it): for the calls that
    /// read, and for the writes that can never succeed on a brand-new volume (Merge, DeleteBranch, UndeleteBranch, DeleteTag: a typo there must not create a volume either).
    async fn existing_volume(&self, sid: &str, method: &str) -> Result<String, Status> {
        let (vol, sess) = self.split_sid(sid);
        check_sess(&sess)?;
        authlayer::check_access(&vol, method)?;
        self.open_volume(&vol, false).await?;
        Ok(vol)
    }
}

/// `x-reason` of a DeleteBranch refused with EPERM: `protected` (the default branch, fsops::is_protected_branch) or `unmerged` (the only other EPERM: unmerged work without force).
fn delete_refusal_reason(branch: &str) -> &'static str {
    if fsops::is_protected_branch(branch) {
        "protected"
    } else {
        "unmerged"
    }
}
/// NotFound "no such volume", `x-errno` 2 (ENOENT), `x-outcome` not-applied: a read-only RPC (or an administration call) named a volume the catalog does not know. Nothing was created.
fn no_such_volume() -> Status {
    let mut s = Status::not_found("no such volume");
    s.metadata_mut().insert("x-errno", MetadataValue::from_static("2"));
    s.metadata_mut()
        .insert("x-outcome", MetadataValue::from_static("not-applied"));
    s
}
/// Do the calls that START a mount create a new volume? ChunkStoreInfo (the mount's first call: `bloom <vol> mount <dir>` on a new name must work at once) and OpenSession with
/// mode WRITABLE do, when the caller may write and the session is writable (a branch; a commit `c<N>` is read-only). Anything else on an unknown name is NotFound.
fn creates_on_open(caller_writes: bool, writable_mode: bool, session: &str) -> bool {
    caller_writes && writable_mode && fsops::writable(session)
}

/// Woken when a merge ends (writers waiting on its target branch re-check).
static MERGE_NOTIFY: std::sync::LazyLock<tokio::sync::Notify> = std::sync::LazyLock::new(tokio::sync::Notify::new);
/// One WARN line for a Batch abandoned over its time budget (`x-batch-slow`, nothing applied): which volume and session, how big, where the time went (transaction open, op execution; the
/// commit was never sent), and how long the request waited for the write permit. At most one line per second (the others are counted into the next one); runs only on that error path.
fn warn_slow_batch(
    vol: &str,
    sess: &str,
    ops: usize,
    bytes: usize,
    st: &Status,
    handler_ms: u128,
    permit_wait_ms: u64,
) {
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
    static LAST_S: AtomicU64 = AtomicU64::new(0);
    static SUPPRESSED: AtomicU64 = AtomicU64::new(0);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    if LAST_S.swap(now, Relaxed) == now {
        SUPPRESSED.fetch_add(1, Relaxed);
        return;
    }
    let md = |k: &str| {
        st.metadata()
            .get(k)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("?")
            .to_string()
    };
    let (elapsed, open, fit) = (md("x-batch-elapsed-ms"), md("x-batch-open-ms"), md("x-batch-fit-ops"));
    let exec = match (elapsed.parse::<u64>(), open.parse::<u64>()) {
        (Ok(e), Ok(o)) => e.saturating_sub(o).to_string(),
        _ => "?".into(),
    };
    tracing::warn!(target: "bloom_slow_batch", "batch abandoned over budget vol={vol} session={sess} ops={ops} payload_bytes={bytes} open_ms={open} exec_ms={exec} commit_ms=not_sent elapsed_ms={elapsed} handler_ms={handler_ms} permit_wait_ms={permit_wait_ms} fit_ops={fit} suppressed_since_last={}", SUPPRESSED.swap(0, Relaxed));
}
/// Outcome of one merge attempt: done (merged, refused, fast-forwarded...) or, optimistic only, an overlap with writes on the target (redo it locked).
enum Attempt {
    Done(MergeResp),
    Overlap(String),
}
/// The effective line-merge mode of a request: `lines_mode` when set, else 1 for the older bool `lines`, else 0 (off).
fn lines_mode_of(q: &MergeReq) -> u32 {
    if q.lines_mode > 0 {
        q.lines_mode.min(2)
    } else {
        u32::from(q.lines)
    }
}
/// BLOOMD_MERGE_OPTIMISTIC=1: build the merge without locking the target; only the final swap holds its writers back (default 0 = lock the target for the whole merge).
fn merge_optimistic() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| matches!(std::env::var("BLOOMD_MERGE_OPTIMISTIC").as_deref(), Ok("1")))
}
/// Marks a merge into `branch` as running in this process (exclusion between merges) while alive.
struct RunGuard {
    vol: String,
    branch: String,
}
impl Drop for RunGuard {
    fn drop(&mut self) {
        core_merge::run_end(&self.vol, &self.branch);
    }
}
/// Marks `branch` of `vol` as being merged into while alive; dropping it (also on panic or a cancelled RPC) unlocks and wakes the writers.
struct MergeLock {
    vol: String,
    branch: String,
}
impl Drop for MergeLock {
    fn drop(&mut self) {
        core_merge::deactivate(&self.vol, &self.branch);
        MERGE_NOTIFY.notify_waiters();
    }
}

/// Detached write tasks currently running (drained at shutdown).
static INFLIGHT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
struct InFlight;
impl InFlight {
    fn new() -> Self {
        INFLIGHT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Self
    }
}
impl Drop for InFlight {
    fn drop(&mut self) {
        INFLIGHT.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

tokio::task_local! { /// the current transaction attempt's (start, open time): read by fsops::batch for its time budget (a task-local: it follows the task across worker threads)
static ATTEMPT: (std::time::Instant, std::time::Duration); }
/// Run `$body` (an async block using `ldb`) in one transaction. `$body` is re-run on retry.
macro_rules! tx {
    ($self:ident, $sid:ident, $w:expr, [$($cap:ident),*], |$ldb:ident, $v:ident| $body:expr) => { tx!(@write true, $self, $sid, $w, [$($cap),*], |$ldb, $v| $body) };
    // `$write` = a WRITE: the whole unit (transaction and commit) runs as a DETACHED task and the RPC only awaits its JoinHandle, so a client that cancels
    // the RPC cannot abandon a write half way. At most BLOOMD_WRITE_CONCURRENCY such tasks run at once (a semaphore, taken BEFORE the spawn: a cancelled RPC
    // that was still waiting for its permit never starts anything).
    (@write $write:expr, $self:ident, $sid:ident, $w:expr, [$($cap:ident),*], |$ldb:ident, $v:ident| $body:expr) => {{
        let (vol, sess) = match $sid.split_once('|') { Some((a, b)) => (if a.is_empty() { $self.default_volume.clone() } else { a.to_string() }, b.to_string()), None => ($self.default_volume.clone(), $sid.clone()) };
        check_sess(&sess)?;
        authlayer::check_access(&vol, &metrics::METHOD.try_with(|m| m.clone()).unwrap_or_default())?;
        // a WRITE creates the volume on first use; a read (rtx!, tx!(@write false ..)) only opens an existing one (NotFound "no such volume" otherwise, nothing created)
        $self.open_volume(&vol, $write).await?;
        let me: Svc = $self.clone();
        let method = metrics::METHOD.try_with(|m| m.clone()).unwrap_or_default();
        if $w { $self.wait_unlocked(&vol, &sess).await?; }
        let t_pw = std::time::Instant::now();
        let permit = if $write { Some($self.writes.clone().acquire_owned().await.map_err(|_| Status::unavailable("shutting down"))?) } else { None };
        if $write { metrics::add_permit_wait(t_pw.elapsed()); }
        $(let $cap = $cap.clone();)*
        let task = async move {
            let _permit = permit;
            if test_fail_ns(&method) { metrics::conflict_exhausted(); return Err(status_of_m(BloomFsError::from(bloom_fs_store::RecordError::Pg { code: "40001".into(), message: "test hook".into() }), &method)); }
            let _inflight = InFlight::new();
            let t_start = std::time::Instant::now();
            let db = me.fleet.db(&vol);
            let vol_c = vol.clone();
            // BLOOMD_PHASE_TRACE=1: where the time of one RPC goes (last attempt): open = getting a connection and opening the transaction, view = branch + layer chain, rest = the operation
            let marks = std::sync::Arc::new(std::sync::Mutex::new((std::time::Duration::ZERO, std::time::Duration::ZERO, std::time::Duration::ZERO)));
            let marks_c = marks.clone();
            let is_batch = method == "Batch";
            let t_run = std::time::Instant::now();
            let sumctx = (me.fleet.clone(), me.sum_sem.clone());
            // a WRITE re-validates its reads before answering a permanent error (backend.rs `run_write`); a read-only RPC never pays for that
            let body = |store: bloom_fs_store::PgStore| { let sumctx = sumctx.clone(); let $sid = sess.clone(); let vol = vol_c.clone(); let marks = marks_c.clone(); $(let $cap = $cap.clone();)* async move {
                let t_attempt = std::time::Instant::now();
                #[allow(unused_mut)] let mut $ldb = store;
                if let Some(d) = fsops::test_open_delay() { if is_batch { tokio::time::sleep(d).await; } }
                let t_open = t_run.elapsed();
                let open_d = t_attempt.elapsed();
                if $w && !fsops::writable(&$sid) { return Err(BloomFsError::Errno(30)); }
                let $v = fsops::ref_view(&$ldb, &vol, &$sid).await?;
                kick_summaries(&sumctx.0, &sumctx.1, &$v);
                if $w && $v.read_only { return Err(BloomFsError::Errno(30)); }
                if $w && $v.locked { return Err(BloomFsError::Busy("the branch is being merged".into())); }
                if phase_on() { *marks.lock_unpoisoned() = (t_open, t_run.elapsed(), std::time::Duration::ZERO); }
                // the attempt's start and open time reach `fsops::batch` through a thread-local that is set HERE, immediately before the body is polled, and read at the body's synchronous entry:
                // no await in between, so the task cannot move to another thread and read a stale mark (a mark set earlier on another thread once made a 1-op batch look 6.9 s old in the oracle suite)
                let out: Result<_, BloomFsError> = ATTEMPT.scope((t_attempt, open_d), async { $body }).await;
                out } };
            let res = if $write { db.run_write(body).await } else { db.run(body).await };
            let res = match res { Ok(x) => Ok(x), Err(e) => Err(status_of_m(e, &method)) };
            if phase_on() {
                let (o, vw, _) = *marks.lock_unpoisoned(); let tot = t_run.elapsed();
                tracing::info!(target: "bloom_phase", "phase method={} open_us={} view_us={} rest_us={} total_us={}", method, o.as_micros(), vw.saturating_sub(o).as_micros(), tot.saturating_sub(vw).as_micros(), t_start.elapsed().as_micros());
            }
            res
        };
        if $write { match tokio::spawn(task).await { Ok(r) => r, Err(e) => { let mut s = Status::internal(format!("write task failed: {e}")); s.metadata_mut().insert("x-outcome", tonic::metadata::MetadataValue::from_static("unknown")); Err(s) } } } else { task.await }
    }};
}

/// `tx!` for a PURE READ: runs inline in the RPC future (no write permit, no detached task). Never use it for anything that writes.
macro_rules! rtx {
    ($self:ident, $sid:ident, [$($cap:ident),*], |$ldb:ident, $v:ident| $body:expr) => {{
        tx!(@write false, $self, $sid, false, [$($cap),*], |$ldb, $v| $body)
    }};
}

/// Like `tx!` for the lock RPCs: no layer view is read (locks are keyed by branch NAME), `$branch` is the session name ("" = main).
/// Taking a lock or a lease (RenewLease, SetLock) creates the volume on first use; `ltx!(@existing ..)` (GetLock, ReleaseOwner, ReleaseClient) only opens an existing one.
macro_rules! ltx {
    ($self:ident, $sid:ident, [$($cap:ident),*], |$ldb:ident, $branch:ident| $body:expr) => { ltx!(@open true, $self, $sid, [$($cap),*], |$ldb, $branch| $body) };
    (@existing $self:ident, $sid:ident, [$($cap:ident),*], |$ldb:ident, $branch:ident| $body:expr) => { ltx!(@open false, $self, $sid, [$($cap),*], |$ldb, $branch| $body) };
    (@open $create:expr, $self:ident, $sid:ident, [$($cap:ident),*], |$ldb:ident, $branch:ident| $body:expr) => {{
        let (vol, sess) = match $sid.split_once('|') { Some((a, b)) => (if a.is_empty() { $self.default_volume.clone() } else { a.to_string() }, b.to_string()), None => ($self.default_volume.clone(), $sid.clone()) };
        check_sess(&sess)?;
        authlayer::check_access(&vol, &metrics::METHOD.try_with(|m| m.clone()).unwrap_or_default())?;
        $self.open_volume(&vol, $create).await?;
        let db = $self.fleet.db(&vol);
        db.run(|#[allow(unused_mut)] mut $ldb| { let $branch = if sess.is_empty() { "main".to_string() } else { sess.clone() }; $(let $cap = $cap.clone();)* async move { $body } }).await.map_err(status_of)
    }};
}

fn phase_on() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| matches!(std::env::var("BLOOMD_PHASE_TRACE").as_deref(), Ok("1" | "true")))
}
/// BLOOMD_TRACE_BATCH=1: one log line per Batch call and per op, and per plain-path create/mkdir/symlink/unlink/rmdir/rename.
/// Off by default: a single relaxed bool load per call. Lines go to tracing target `bloom_trace` at INFO.
fn trace_on() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| matches!(std::env::var("BLOOMD_TRACE_BATCH").as_deref(), Ok("1" | "true")))
}
fn ctx_ids(c: &Option<Ctx>) -> (String, String) {
    c.as_ref()
        .map(|c| (c.volume.clone(), c.session_id.clone()))
        .unwrap_or_default()
}
fn st_info(s: &Status) -> (i32, Option<usize>) {
    let g = |k: &str| s.metadata().get(k).and_then(|v| v.to_str().ok()).map(str::to_string);
    (
        g("x-errno").and_then(|v| v.parse().ok()).unwrap_or(-1),
        g("x-failed-op").and_then(|v| v.parse().ok()),
    )
}
fn res_str<T>(r: &Result<T, Status>) -> String {
    match r {
        Ok(_) => "ok".into(),
        Err(s) => {
            let (e, _) = st_info(s);
            format!("errno={e} code={:?}", s.code())
        }
    }
}
/// Plain-path trace line (volume, session, kind, parent, name, ino, result).
fn trace_plain<T>(kind: &str, c: &Option<Ctx>, parent: u64, name: &str, ino: Option<u64>, r: &Result<T, Status>) {
    if !trace_on() {
        return;
    }
    let (v, s) = ctx_ids(c);
    tracing::info!(target: "bloom_trace", "plain vol={v} session={s} kind={kind} parent={parent} name={name:?} ino={} result={}", ino.map_or("-".into(), |i| i.to_string()), res_str(r));
}
fn op_desc(o: &fsops::BatchOp) -> (&'static str, i64, String, i64) {
    match o {
        fsops::BatchOp::Create(c) => (
            if c.symlink.is_empty() {
                match c.mode & 0o170_000 {
                    0o040_000 => "mkdir",
                    0o100_000 => "create",
                    _ => "mknod",
                }
            } else {
                "symlink"
            },
            c.parent,
            c.name.clone(),
            c.ino,
        ),
        fsops::BatchOp::Write { ino, .. } => ("write", 0, String::new(), *ino),
        fsops::BatchOp::SetAttr { ino, .. } => ("setattr", 0, String::new(), *ino),
        fsops::BatchOp::Unlink { parent, name } => ("unlink", *parent, name.clone(), 0),
        fsops::BatchOp::Rmdir { parent, name } => ("rmdir", *parent, name.clone(), 0),
        fsops::BatchOp::Rename {
            old_parent,
            old_name,
            new_parent,
            new_name,
            ..
        } => (
            "rename",
            *old_parent,
            format!("{old_name:?}->{new_parent}/{new_name}"),
            0,
        ),
        fsops::BatchOp::Link {
            ino,
            new_parent,
            new_name,
        } => ("link", *new_parent, new_name.clone(), *ino),
    }
}
const BATCH_MAX_OPS_DEFAULT: usize = 512;
const BATCH_MAX_PAYLOAD_DEFAULT: usize = 4 << 20;
/// BLOOMD_BATCH_MAX_OPS / BLOOMD_BATCH_MAX_BYTES lower the batch limits (never raise them above 512 ops / 4 MiB): a knob to see a client split against the real executor.
fn batch_max_ops() -> usize {
    static N: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *N.get_or_init(|| {
        env("BLOOMD_BATCH_MAX_OPS", "512")
            .parse::<usize>()
            .unwrap_or(BATCH_MAX_OPS_DEFAULT)
            .clamp(1, BATCH_MAX_OPS_DEFAULT)
    })
}
fn batch_max_payload() -> usize {
    static N: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *N.get_or_init(|| {
        env("BLOOMD_BATCH_MAX_BYTES", "4194304")
            .parse::<usize>()
            .unwrap_or(BATCH_MAX_PAYLOAD_DEFAULT)
            .clamp(1, BATCH_MAX_PAYLOAD_DEFAULT)
    })
}
/// BLOOMD_TEST_FAIL_NS=<N>: the next N namespace calls (create, mkdir, unlink, rmdir, rename, link, symlink, mknod) fail with the real wire format of exhausted transaction retries
/// (Unavailable, x-errno 5, x-retryable 1, x-outcome not-applied) BEFORE doing anything. BLOOMD_TEST_FAIL_NS=p<0..1> fails each call with that probability. Tests only.
fn test_fail_ns(method: &str) -> bool {
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
    static CFG: std::sync::OnceLock<(Option<u64>, f64)> = std::sync::OnceLock::new();
    static LEFT: AtomicU64 = AtomicU64::new(u64::MAX);
    static RNG: AtomicU64 = AtomicU64::new(0x9E37_79B9_7F4A_7C15);
    let (n, p) = *CFG.get_or_init(|| {
        let v = env("BLOOMD_TEST_FAIL_NS", "");
        if let Some(p) = v.strip_prefix('p') {
            (None, p.parse().unwrap_or(0.0))
        } else {
            (v.parse().ok(), 0.0)
        }
    });
    if !matches!(
        method,
        "Create" | "Mkdir" | "Unlink" | "Rmdir" | "Rename" | "Link" | "Symlink" | "Mknod"
    ) {
        return false;
    }
    if let Some(n) = n {
        let _ = LEFT.compare_exchange(u64::MAX, n, Relaxed, Relaxed);
        return LEFT.try_update(Relaxed, Relaxed, |x| x.checked_sub(1)).is_ok();
    }
    if p <= 0.0 {
        return false;
    }
    let mut x = RNG.load(Relaxed);
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    RNG.store(x, Relaxed);
    ((x >> 11) as f64 / (1u64 << 53) as f64) < p
}
fn batch_op_of(o: BatchOp) -> Result<fsops::BatchOp, &'static str> {
    Ok(match o.op.ok_or("empty op")? {
        batch_op::Op::Create(c) => fsops::BatchOp::Create(fsops::CreateNode {
            parent: c.parent as i64,
            name: c.name,
            ino: c.ino as i64,
            mode: c.mode,
            uid: c.uid,
            gid: c.gid,
            atime_ns: c.atime_ns,
            mtime_ns: c.mtime_ns,
            excl: c.excl,
            data: c.data,
            symlink: c.symlink,
            rdev: c.rdev,
        }),
        batch_op::Op::Write(w) => fsops::BatchOp::Write {
            ino: w.ino as i64,
            offset: w.offset,
            data: w.data,
            append: w.append,
        },
        batch_op::Op::Setattr(a) => fsops::BatchOp::SetAttr {
            ino: a.ino as i64,
            attr: SetAttr {
                mask: a.mask,
                mode: a.mode,
                uid: a.uid,
                gid: a.gid,
                size: a.size,
                atime_ns: a.atime_ns,
                mtime_ns: a.mtime_ns,
            },
        },
        batch_op::Op::Unlink(n) => fsops::BatchOp::Unlink {
            parent: n.parent as i64,
            name: n.name,
        },
        batch_op::Op::Rmdir(n) => fsops::BatchOp::Rmdir {
            parent: n.parent as i64,
            name: n.name,
        },
        batch_op::Op::Rename(m) => fsops::BatchOp::Rename {
            old_parent: m.old_parent as i64,
            old_name: m.old_name,
            new_parent: m.new_parent as i64,
            new_name: m.new_name,
            flags: m.flags,
        },
        batch_op::Op::Link(l) => fsops::BatchOp::Link {
            ino: l.ino as i64,
            new_parent: l.new_parent as i64,
            new_name: l.new_name,
        },
    })
}
fn sid_of(c: &Option<Ctx>) -> String {
    c.as_ref()
        .map(|c| format!("{}|{}", c.volume, c.session_id))
        .unwrap_or_default()
}

impl Svc {
    /// Paths of the inodes `need` in one view: parent hints first (a verified climb), the wave walk (resumable, 2 s per transaction) only for what the hints cannot place. Used by Diff and the merge conflict list.
    async fn resolve_paths(
        &self,
        sid: &str,
        view: fsops::View,
        need: std::collections::BTreeSet<i64>,
    ) -> Result<std::collections::BTreeMap<i64, String>, Status> {
        let sid = sid.to_string();
        let (n0, v0h) = (Arc::new(need), view.clone());
        let (mut found, missing) = tx!(@write false, self, sid, false, [n0, v0h], |ldb, v| core_merge::paths_from_hints(&ldb, &v0h, &n0).await)?;
        if !missing.is_empty() {
            let mut w = core_merge::PathWalk::new(missing);
            while !w.done() {
                let (w0, v0) = (Arc::new(w.clone()), view.clone());
                w = tx!(@write false, self, sid, false, [w0, v0], |ldb, v| (*w0).clone().step(&ldb, &v0).await)?;
            }
            found.extend(w.found);
        }
        Ok(found)
    }

    /// begin (1 txn: fast-forward, or freeze both sides + staging layer + lock) -> plan (read txns) -> apply (write txns into the invisible staging layer) -> finish (1 txn: swap).
    async fn run_merge(&self, sid: String, q: MergeReq) -> Result<MergeResp, Status> {
        use std::time::Instant;
        let t0 = Instant::now();
        let vol = match sid.split_once('|') {
            Some((a, _)) if !a.is_empty() => a.to_string(),
            _ => self.default_volume.clone(),
        };
        let (src, dst) = (q.source.clone(), q.target.clone());
        let dst_name = if dst.is_empty() {
            "main".to_string()
        } else {
            dst.clone()
        };
        let src_name = if src.is_empty() {
            "main".to_string()
        } else {
            src.clone()
        };
        authlayer::check_access(&vol, "Merge")?; // before anything else: another tenant's volume is NOT_FOUND whatever the branch names
        self.open_volume(&vol, false).await?; // a merge needs two branches: it never creates a volume (a typo in the volume name is NotFound "no such volume")
        if src_name == dst_name {
            return Err(status_of(BloomFsError::Errno(22)));
        }
        // merges are mutually exclusive per target (and a branch being merged into cannot be a source meanwhile)
        if core_merge::is_running(&vol, &src_name) || !core_merge::run_start(&vol, &dst_name) {
            return Err(status_of(BloomFsError::Busy(
                "another merge involving this branch is running".into(),
            )));
        }
        core_merge::note_source(&vol, &dst_name, &src_name);
        let _run = RunGuard {
            vol: vol.clone(),
            branch: dst_name.clone(),
        };
        let mut fallback = false;
        if merge_optimistic() {
            // test knob: the optimistic attempt fails like exhausted serialization-failure (40001) retries (Unavailable, x-retryable, x-outcome not-applied), to prove the fallback
            let first = if matches!(std::env::var("BLOOMD_TEST_OPTIMISTIC_FAIL").as_deref(), Ok("1")) {
                Err(status_of_m(
                    BloomFsError::from(bloom_fs_store::RecordError::Pg {
                        code: "40001".into(),
                        message: "test hook".into(),
                    }),
                    "Merge",
                ))
            } else {
                self.merge_attempt(&sid, &vol, &src, &dst, true, lines_mode_of(&q), t0)
                    .await
            };
            match first {
                Ok(Attempt::Done(mut r)) => {
                    r.optimistic = r.applied && !r.fast_forwarded && !r.up_to_date;
                    if r.optimistic {
                        metrics::merge_done("optimistic_ok");
                    }
                    return Ok(r);
                }
                Ok(Attempt::Overlap(why)) => {
                    fallback = true;
                    metrics::merge_done("optimistic_fallback");
                    tracing::info!(%vol, %dst_name, %src_name, "optimistic merge overlapped with writes on the target, redoing it locked: {why}");
                }
                // the optimistic attempt ran out of retries against a busy target BEFORE anything was committed (x-outcome not-applied): the merge is not refused, it is redone locked.
                // Never for an unknown outcome (a swap that may have committed must not be redone blindly).
                Err(s)
                    if s.metadata().get("x-retryable").is_some()
                        && s.metadata().get("x-outcome").is_some_and(|v| v == "not-applied") =>
                {
                    fallback = true;
                    metrics::merge_done("optimistic_fallback");
                    tracing::warn!(%vol, %dst_name, %src_name, "optimistic merge attempt failed before committing ({}), redoing it locked", s.message());
                }
                Err(s) => return Err(s),
            }
        }
        // locked merge (the default): the target is marked BEFORE the first transaction, writers that start after this wait, writers already in flight conflict with the lock write
        if !core_merge::activate(&vol, &dst_name) {
            return Err(status_of(BloomFsError::Busy(
                "another merge into this branch is running".into(),
            )));
        }
        let _lock = MergeLock {
            vol: vol.clone(),
            branch: dst_name.clone(),
        };
        match self
            .merge_attempt(&sid, &vol, &src, &dst, false, lines_mode_of(&q), t0)
            .await?
        {
            Attempt::Done(mut r) => {
                r.locked_fallback = fallback;
                Ok(r)
            }
            Attempt::Overlap(why) => Err(status_of(BloomFsError::Busy(format!(
                "unexpected overlap in a locked merge: {why}"
            )))),
        }
    }
    /// begin -> plan -> apply -> swap, once. `optimistic`: the target is not locked until the final swap.
    async fn merge_attempt(
        &self,
        sid: &str,
        vol: &str,
        src: &str,
        dst: &str,
        optimistic: bool,
        lines: u32,
        t0: std::time::Instant,
    ) -> Result<Attempt, Status> {
        let sid = sid.to_owned();
        let (src, dst) = (src.to_string(), dst.to_string());
        // optimistic: the target's writers are held back for the BEGIN transaction too (it freezes the target's head and scans it; against a continuously written target it would conflict until the
        // retries run out: in a test writing 50 and 1,000 files to the target during a merge, begin failed 6 times with 40001 and the merge answered Unavailable). The hold ends as soon as begin returns; the plan and apply phases run unlocked.
        let hold = if optimistic {
            let dst_name = if dst.is_empty() {
                "main".to_string()
            } else {
                dst.to_string()
            };
            if !core_merge::activate(vol, &dst_name) {
                return Err(status_of(BloomFsError::Busy(
                    "another merge into this branch is running".into(),
                )));
            }
            Some(MergeLock {
                vol: vol.to_string(),
                branch: dst_name,
            })
        } else {
            None
        };
        let t_b0 = std::time::Instant::now();
        let begin = {
            let (src, dst) = (src.clone(), dst.clone());
            tx!(self, sid, false, [src, dst], |ldb, v| core_merge::begin(
                &mut ldb, &v.vol, &src, &dst, optimistic
            )
            .await)
        };
        let begin = match begin {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!(target: "bloom_trace", "merge begin failed vol={vol} begin_ms={}: {e}", t_b0.elapsed().as_millis());
                return Err(e);
            }
        };
        drop(hold);
        let t_begin = t0.elapsed();
        let mut resp = MergeResp::default();
        let mut job = match begin {
            core_merge::Begin::UpToDate => {
                metrics::merge_done("up_to_date");
                resp.applied = true;
                resp.up_to_date = true;
                resp.elapsed_ms = t0.elapsed().as_millis() as u64;
                return Ok(Attempt::Done(resp));
            }
            core_merge::Begin::FastForward {
                commit,
                abandoned,
                changed,
            } => {
                metrics::merge_done("fast_forward");
                metrics::layers_abandoned(abandoned);
                resp.applied = true;
                resp.fast_forwarded = true;
                resp.changed_paths = changed;
                resp.merge_id = format!("m{commit}");
                resp.commit_id = format!("c{commit}");
                resp.elapsed_ms = t0.elapsed().as_millis() as u64;
                resp.phases = format!("begin={}ms", t_begin.as_millis());
                return Ok(Attempt::Done(resp));
            }
            core_merge::Begin::Ambiguous(bases) => {
                metrics::merge_done("conflict");
                resp.conflicts_total = 1;
                resp.conflicts = vec![pb::Conflict {
                    path: String::new(),
                    reason: format!(
                        "ambiguous merge base: the histories of the two branches merged each other ({} equally good common ancestors, commits {:?}); merge in one direction first, or merge from a fresh branch",
                        bases.len(),
                        bases.iter().map(|b| format!("c{b}")).collect::<Vec<_>>()
                    ),
                }];
                resp.elapsed_ms = t0.elapsed().as_millis() as u64;
                return Ok(Attempt::Done(resp));
            }
            core_merge::Begin::Job(j) => *j,
        };
        job.lines = lines > 0;
        job.lines_union = lines >= 2; // opt-in line-level merge (MergeReq.lines / lines_mode: 1 = diff3, 2 = diff3 + union); 0 = whole-file merge only
        let r = self.run_merge_job(&sid, &job, t0, t_begin).await;
        match r {
            Ok(Attempt::Done(resp)) if resp.applied => Ok(Attempt::Done(resp)),
            other => {
                // conflicts, overlap or an error: unlock the target if it was locked (the staging layer is abandoned)
                if !job.optimistic {
                    let j = job.clone();
                    let ab = tx!(self, sid, false, [j], |ldb, v| core_merge::abort(&mut ldb, &j).await);
                    if let Err(e) = ab {
                        tracing::warn!(
                            "merge abort failed (the stale lock is ignored once this process forgets it): {e}"
                        );
                    }
                }
                metrics::layers_abandoned(1);
                other
            }
        }
    }
    async fn run_merge_job(
        &self,
        sid: &str,
        job: &core_merge::Job,
        t0: std::time::Instant,
        t_begin: std::time::Duration,
    ) -> Result<Attempt, Status> {
        let sid = sid.to_string();
        let pl = Arc::new(tokio::sync::Mutex::new(core_merge::Planner::new(job.clone())));
        let mut step_stats: std::collections::BTreeMap<&'static str, (u32, u128)> = Default::default(); // phase -> (steps, ms): where the planning time goes
        loop {
            let pl2 = pl.clone();
            let ph = pl.lock().await.phase_name();
            let ts = std::time::Instant::now();
            let out =
                tx!(@write false, self, sid, false, [pl2], |ldb, v| { let g = pl2.lock().await; g.step(&ldb).await });
            let out = match out {
                Ok(o) => o,
                Err(e) => {
                    tracing::warn!(target: "bloom_trace", "merge step failed vol={} phase={ph} step_ms={} steps_so_far[{}]: {e}", job.vol, ts.elapsed().as_millis(), step_stats.iter().map(|(k, (n, ms))| format!("{k}={n}x/{ms}ms")).collect::<Vec<_>>().join(" "));
                    return Err(e);
                }
            };
            let e = step_stats.entry(ph).or_default();
            e.0 += 1;
            e.1 += ts.elapsed().as_millis();
            if !pl.lock().await.absorb(out).map_err(status_of)? {
                break;
            }
        }
        let steps_line = step_stats
            .iter()
            .map(|(k, (n, ms))| format!("{k}={n}x/{ms}ms"))
            .collect::<Vec<_>>()
            .join(" ");
        let t_plan = t0.elapsed();
        let (
            work,
            conflicts,
            conflicts_total,
            auto,
            changed,
            phase,
            (lines_merged, lines_union, xattr_changes),
            lines_conflicts,
            lines_refused,
        ) = {
            let g = pl.lock().await;
            (
                Arc::new(g.work.clone()),
                g.conflicts.clone(),
                g.conflicts_total,
                g.auto_resolved,
                g.changed_paths(),
                g.phase,
                (g.lines_merged, g.lines_union, g.xattr_changes),
                g.lines_conflicts,
                g.lines_refused,
            )
        };
        let mut resp = MergeResp {
            conflicts_total,
            auto_resolved: auto,
            changed_paths: changed,
            lines_merged,
            lines_union,
            xattr_changes,
            ..Default::default()
        };
        if phase == core_merge::Phase::Conflicted || conflicts_total > 0 {
            metrics::merge_done("conflict");
            if job.lines {
                metrics::lines_files("conflict", lines_conflicts);
                metrics::lines_files("refused", lines_refused);
                tracing::info!(target: "bloom_trace", "merge-lines vol={} source={} target={} result=conflict line_conflict_files={} refused_files={} conflicts_total={}", job.vol, job.source, job.target, lines_conflicts, lines_refused, conflicts_total);
            }
            let (j, cs) = (job.clone(), conflicts.clone());
            let t_c0 = t0.elapsed();
            let need: std::collections::BTreeSet<i64> =
                cs.iter().flat_map(|c| [c.parent, c.ino]).filter(|i| *i > 0).collect();
            let (po, pt) = futures::future::join(
                self.resolve_paths(&sid, j.ours.clone(), need.clone()),
                self.resolve_paths(&sid, j.theirs.clone(), need.clone()),
            )
            .await;
            let mut paths = po.unwrap_or_default();
            for (k, p) in pt.unwrap_or_default() {
                paths.entry(k).or_insert(p);
            }
            resp.conflicts = conflicts
                .iter()
                .map(|c| {
                    let dir = paths.get(&c.parent).cloned().unwrap_or_else(|| {
                        if c.parent > 0 {
                            format!("<dir ino {}>", c.parent)
                        } else {
                            String::new()
                        }
                    });
                    let path = if !c.name.is_empty() {
                        format!("{dir}/{}", c.name)
                    } else if let Some(p) = paths.get(&c.ino) {
                        p.clone()
                    } else {
                        format!("<ino {}>", c.ino)
                    };
                    pb::Conflict {
                        path,
                        reason: c.reason.clone(),
                    }
                })
                .collect();
            resp.elapsed_ms = t0.elapsed().as_millis() as u64;
            let (fh, fm) = fsops::frozen_cache_stats();
            tracing::info!(target: "bloom_trace", "frozen-cache hits={fh} misses={fm}");
            tracing::info!(target: "bloom_trace", "merge conflict phases vol={} begin={}ms plan={}ms (begin+scan+decide) steps[{}] conflict_paths={}ms total={}ms conflicts={} changed_paths={}", job.vol, t_begin.as_millis(), t_c0.as_millis(), steps_line, (t0.elapsed() - t_c0).as_millis(), resp.elapsed_ms, conflicts_total, changed);
            return Ok(Attempt::Done(resp)); // applied = false
        }
        // BLOCK volumes (BLOOMD_BLOCK_VOLUMES): the line-merged texts must not become inline rows in PostgreSQL: upload them as ONE block per merge (<= 8 MiB each) and apply pointer rows instead
        let work = if blockstats::is_block_volume(&job.vol)
            && work.iter().any(|w| matches!(w, core_merge::Work::Content { .. }))
        {
            let store = bloom_fs_core::chunkstore::chunk_store()
                .ok_or_else(|| Status::unimplemented("the chunk store is off (block volume merge needs it)"))?;
            let ck = fsops::chunk().max(1);
            let mut out: Vec<core_merge::Work> = Vec::with_capacity(work.len());
            let (mut block, mut pend): (Vec<u8>, Vec<(usize, i64, i64, Vec<(usize, usize, u32)>)>) =
                (Vec::new(), Vec::new()); // pend: (position in `out`, ino, old_last, (off, len, crc) per chunk)
            let flush = |block: &mut Vec<u8>,
                         pend: &mut Vec<(usize, i64, i64, Vec<(usize, usize, u32)>)>,
                         out: &mut Vec<core_merge::Work>| {
                let b = std::mem::take(block);
                let p = std::mem::take(pend);
                (b, p, out.len())
            };
            let _ = flush;
            async fn upload(
                store: &Arc<dyn bloom_fs_core::chunkstore::ChunkStore>,
                vol: &str,
                block: Vec<u8>,
                pend: Vec<(usize, i64, i64, Vec<(usize, usize, u32)>)>,
                out: &mut [core_merge::Work],
            ) -> Result<(), Status> {
                if pend.is_empty() {
                    return Ok(());
                }
                let bytes = Arc::new(block);
                let r = spiller::put_hedged(
                    store,
                    vol,
                    &bytes,
                    std::time::Duration::from_millis(1500),
                    std::time::Duration::from_secs(20),
                )
                .await
                .map_err(|e| chunkstore_status(&e))?;
                blockstats::count_bytes(vol, bytes.len() as u64);
                for (pos, ino, old_last, parts) in pend {
                    let refs = parts
                        .into_iter()
                        .map(|(off, len, crc)| bloom_fs_core::model::ObjRef {
                            sha256: r.sha256.clone(),
                            obj_len: bytes.len() as i32,
                            off: off as i32,
                            len: len as i32,
                            crc32c: crc as i32,
                        })
                        .collect();
                    out[pos] = core_merge::Work::Ptr { ino, refs, old_last };
                }
                Ok(())
            }
            for w in work.iter() {
                match w {
                    core_merge::Work::Content {
                        ino, data, old_last, ..
                    } => {
                        if block.len() + data.len() > (8 << 20) && !pend.is_empty() {
                            let (b, p) = (std::mem::take(&mut block), std::mem::take(&mut pend));
                            upload(&store, &job.vol, b, p, &mut out).await?;
                        }
                        let mut parts = Vec::new();
                        for part in data.chunks(ck) {
                            parts.push((block.len(), part.len(), bloom_fs_core::chunkstore::crc32c(part)));
                            block.extend_from_slice(part);
                        }
                        pend.push((out.len(), *ino, *old_last, parts));
                        out.push(w.clone()); // placeholder, replaced by Ptr at upload
                    }
                    other => out.push(other.clone()),
                }
            }
            let (b, p) = (std::mem::take(&mut block), std::mem::take(&mut pend));
            upload(&store, &job.vol, b, p, &mut out).await?;
            tracing::info!(vol = %job.vol, files = out.iter().filter(|w| matches!(w, core_merge::Work::Ptr { .. })).count(), "merge on a block volume: line-merged texts uploaded as block(s), pointer rows applied");
            Arc::new(out)
        } else {
            work
        };
        // the work items are independent (disjoint keys of the invisible staging layer): apply them in parallel transactions
        {
            use futures::StreamExt;
            static PAR: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
            let par = *PAR.get_or_init(|| {
                std::env::var("BLOOMD_MERGE_APPLY_PAR")
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(16)
            });
            let segs: Vec<Arc<Vec<core_merge::Work>>> = work.chunks(250).map(|c| Arc::new(c.to_vec())).collect();
            let results: Vec<Result<(), Status>> = futures::stream::iter(segs).map(|w| {
                let (j, sid) = (job.clone(), sid.clone());
                async move {
                    let mut pos = (0usize, 0i64);
                    while pos.0 < w.len() {
                        let (w2, j2) = (w.clone(), j.clone());
                        pos = tx!(@write false, self, sid, false, [w2, j2, pos], |ldb, v| core_merge::apply_step(&mut ldb, &j2, &w2, pos).await)?;
                    }
                    Ok(())
                }
            }).buffer_unordered(par).collect().await;
            for r in results {
                r?;
            }
        }
        let t_apply = t0.elapsed();
        let j = job.clone();
        let (mut t_touch, mut t_swap) = (std::time::Duration::ZERO, std::time::Duration::ZERO);
        let id = if job.optimistic {
            // the only moment the target's writers are held back: validate that their records are disjoint from the merge, then swap
            // TEST HOOK (never set in a deployment): BLOOMD_TEST_MERGE_PAUSE_S pauses an optimistic merge after its staging layer is built and before the swap, so a collector in ANOTHER process can be shown to kill the unmarked staging layer
            if let Some(secs) = std::env::var("BLOOMD_TEST_MERGE_PAUSE_S")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
            {
                tokio::time::sleep(std::time::Duration::from_secs(secs)).await;
            }
            let t_tt = std::time::Instant::now();
            let touch = Arc::new(pl.lock().await.touch());
            t_touch = t_tt.elapsed();
            let (vol, dst) = (job.vol.clone(), job.target.clone());
            core_merge::activate(&vol, &dst);
            let _hold = MergeLock { vol, branch: dst };
            let t_sw = std::time::Instant::now();
            let swapped = tx!(self, sid, false, [j, touch], |ldb, v| core_merge::finish_optimistic(
                &mut ldb, &j, &touch
            )
            .await)?;
            t_swap = t_sw.elapsed(); // writers are held back for this long (the swap transaction incl. its retries)
            match swapped {
                Ok(id) => id,
                Err(why) => return Ok(Attempt::Overlap(why)),
            }
        } else {
            let id = tx!(self, sid, false, [j], |ldb, v| core_merge::finish(&mut ldb, &j).await)?;
            metrics::layers_abandoned(1); // the target's empty head from before the merge
            id
        };
        metrics::merge_done("merged");
        if job.lines {
            metrics::lines_files("merged", resp.lines_merged);
            metrics::lines_files("union", resp.lines_union);
            tracing::info!(target: "bloom_trace", "merge-lines vol={} source={} target={} result=merged lines_merged={} union_files={} union_mode={} optimistic={}", job.vol, job.source, job.target, resp.lines_merged, resp.lines_union, job.lines_union, job.optimistic);
        }
        resp.applied = true;
        resp.merge_id = format!("m{id}");
        resp.commit_id = format!("c{id}");
        resp.elapsed_ms = t0.elapsed().as_millis() as u64;
        resp.phases = format!(
            "begin={}ms plan={}ms apply={}ms finish={}ms",
            t_begin.as_millis(),
            (t_plan - t_begin).as_millis(),
            (t_apply - t_plan).as_millis(),
            (t0.elapsed() - t_apply).as_millis()
        );
        if job.optimistic {
            resp.phases.push_str(&format!(
                " [touch-set={}ms swap-txn={}ms; writers held back: begin + swap-txn]",
                t_touch.as_millis(),
                t_swap.as_millis()
            ));
        }
        Ok(Attempt::Done(resp))
    }
}

#[tonic::async_trait]
impl BloomFs for Svc {
    async fn open_session(&self, r: Request<OpenSessionReq>) -> Result<Response<OpenSessionResp>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let rf = if q.r#ref.is_empty() {
            "main".to_string()
        } else {
            q.r#ref.clone()
        };
        let sid = format!(
            "{}|{}",
            q.ctx.as_ref().map(|c| c.volume.clone()).unwrap_or_default(),
            rf
        );
        // a WRITABLE session on a branch (what starts a mount) creates the volume on first use; READ_ONLY, a commit or a tag only opens an existing one (NotFound "no such volume" otherwise)
        {
            let (vol, sess) = self.split_sid(&sid);
            check_sess(&sess)?;
            let who = authlayer::check_access(&vol, "OpenSession")?;
            self.open_volume(
                &vol,
                creates_on_open(who.write, q.mode == SessionMode::Writable as i32, &sess),
            )
            .await?;
        }
        let rfc = rf.clone();
        let (top, canon) = tx!(@write false, self, sid, false, [rfc], |ldb, v| { let (kind, _, canon, _) = fsops::resolve_ref(&ldb, &rfc).await?; Ok::<_, BloomFsError>((v.top(), if kind == "tag" { canon } else { rfc.clone() })) })?;
        Ok(Response::new(OpenSessionResp {
            session_id: canon.clone(),
            branch: canon,
            layer: top.to_string(),
            lease_ttl_s: 3600,
            fence: 1,
            root_ino: 1,
        }))
    }
    async fn renew_session(&self, r: Request<SessionReq>) -> Result<Response<SessionResp>, Status> {
        self.auth(&r)?;
        Ok(Response::new(SessionResp {}))
    }
    async fn close_session(&self, r: Request<SessionReq>) -> Result<Response<SessionResp>, Status> {
        self.auth(&r)?;
        Ok(Response::new(SessionResp {}))
    }
    async fn list_branches(&self, r: Request<ListBranchesReq>) -> Result<Response<ListBranchesResp>, Status> {
        self.auth(&r)?;
        let sid = sid_of(&r.get_ref().ctx);
        let bs = tx!(@write false, self, sid, false, [], |ldb, v| fsops::list_branches(&ldb).await)?;
        Ok(Response::new(ListBranchesResp {
            branches: bs
                .into_iter()
                .map(|b| pb::Branch {
                    name: b.name,
                    head_layer: b.head_layer.to_string(),
                    base_commit: if b.base_commit == 0 {
                        String::new()
                    } else {
                        format!("c{}", b.base_commit)
                    },
                    state: b.state,
                })
                .collect(),
        }))
    }
    async fn create_branch(&self, r: Request<CreateBranchReq>) -> Result<Response<CreateBranchResp>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let b = tx!(self, sid, false, [q], |ldb, v| fsops::create_branch(
            &mut ldb,
            &q.from_ref,
            &q.name
        )
        .await)?;
        Ok(Response::new(CreateBranchResp {
            branch: Some(pb::Branch {
                name: b.name,
                head_layer: b.head_layer.to_string(),
                base_commit: format!("c{}", b.base_commit),
                state: b.state,
            }),
        }))
    }
    async fn create_tag(&self, r: Request<CreateTagReq>) -> Result<Response<Tag>, Status> {
        self.auth(&r)?;
        if !tags_enabled() {
            return Err(Status::unimplemented(
                "tags are disabled on this server (BLOOMD_TAGS=1 enables CreateTag / DeleteTag)",
            ));
        }
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let t = tx!(self, sid, false, [q], |ldb, v| fsops::create_tag(
            &mut ldb, &q.r#ref, &q.name, &q.message
        )
        .await)?;
        Ok(Response::new(tag_pb(t)))
    }
    async fn list_tags(&self, r: Request<ListTagsReq>) -> Result<Response<ListTagsResp>, Status> {
        self.auth(&r)?;
        let sid = sid_of(&r.get_ref().ctx);
        let ts = tx!(@write false, self, sid, false, [], |ldb, v| fsops::list_tags(&ldb).await)?;
        Ok(Response::new(ListTagsResp {
            tags: ts.into_iter().map(tag_pb).collect(),
        }))
    }
    async fn delete_tag(&self, r: Request<DeleteTagReq>) -> Result<Response<Empty>, Status> {
        self.auth(&r)?;
        if !tags_enabled() {
            return Err(Status::unimplemented(
                "tags are disabled on this server (BLOOMD_TAGS=1 enables CreateTag / DeleteTag)",
            ));
        }
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        self.existing_volume(&sid, "DeleteTag").await?; // never creates a volume (nothing to delete in a new one)
        // without force: PermissionDenied + x-errno 1, permanent, not-applied (errno 1 through status_of_m)
        tx!(self, sid, false, [q], |ldb, v| fsops::delete_tag(
            &mut ldb, &q.name, q.force
        )
        .await)?;
        Ok(Response::new(Empty {}))
    }
    async fn resolve_ref(&self, r: Request<ResolveRefReq>) -> Result<Response<ResolveRefResp>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let (kind, commit, session, head) =
            tx!(@write false, self, sid, false, [q], |ldb, v| fsops::resolve_ref(&ldb, &q.r#ref).await)?;
        Ok(Response::new(ResolveRefResp {
            kind: kind.to_string(),
            commit_id: if commit == 0 {
                String::new()
            } else {
                format!("c{commit}")
            },
            session_id: session,
            branch_head_layer: if head == 0 { String::new() } else { head.to_string() },
        }))
    }
    async fn commit(&self, r: Request<CommitReq>) -> Result<Response<CommitResp>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let id = tx!(self, sid, false, [q], |ldb, v| fsops::commit(
            &mut ldb, &q.branch, &q.message, 0
        )
        .await)?;
        Ok(Response::new(CommitResp {
            commit_id: format!("c{id}"),
        }))
    }
    async fn delete_branch(&self, r: Request<DeleteBranchReq>) -> Result<Response<SessionResp>, Status> {
        self.auth(&r)?;
        if !branch_gc_enabled() {
            return Err(Status::unimplemented(
                "DeleteBranch is disabled on this server (BLOOMD_BRANCH_GC=1 enables the soft delete and the branch GC)",
            ));
        }
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let grace = branch_grace_ns();
        let q_branch = q.branch.clone();
        self.existing_volume(&sid, "DeleteBranch").await?; // never creates a volume (nothing to delete in a new one)
        let res = tx!(self, sid, false, [q], |ldb, v| fsops::delete_branch(
            &mut ldb, &v.vol, &q.branch, q.force, grace
        )
        .await);
        // the two EPERM refusals are told apart by a trailer: `x-reason: protected` (the default branch) or `x-reason: unmerged` (work not merged anywhere, `force` deletes it anyway)
        let res = res.map_err(|mut st| {
            if st.code() == tonic::Code::PermissionDenied && st.metadata().get("x-errno").is_some_and(|v| v == "1") {
                st.metadata_mut()
                    .insert("x-reason", MetadataValue::from_static(delete_refusal_reason(&q_branch)));
            }
            st
        });
        match &res {
            Ok(d) => {
                chunkstore::count_branch_event("deleted");
                tracing::info!(branch = %d.name, head = d.head_layer, "bloom_trace branch-gc: branch soft-deleted");
            }
            Err(st) => chunkstore::count_branch_event(if st.code() == tonic::Code::PermissionDenied {
                "refused"
            } else {
                "refused_other"
            }),
        }
        res?;
        Ok(Response::new(SessionResp {}))
    }
    async fn undelete_branch(&self, r: Request<UndeleteBranchReq>) -> Result<Response<SessionResp>, Status> {
        self.auth(&r)?;
        if !branch_gc_enabled() {
            return Err(Status::unimplemented(
                "UndeleteBranch is disabled on this server (BLOOMD_BRANCH_GC=1)",
            ));
        }
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        self.existing_volume(&sid, "UndeleteBranch").await?; // never creates a volume (nothing to undelete in a new one)
        let b = tx!(self, sid, false, [q], |ldb, v| fsops::undelete_branch(
            &mut ldb, &q.branch
        )
        .await)?;
        chunkstore::count_branch_event("undeleted");
        tracing::info!(branch = %b.name, head = b.head_layer, "bloom_trace branch-gc: branch undeleted");
        Ok(Response::new(SessionResp {}))
    }
    async fn gc_status(&self, r: Request<GcStatusReq>) -> Result<Response<GcStatusResp>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        self.existing_volume(&sid, "GcStatus").await?; // read-only: NotFound "no such volume" for an unknown name, also when the branch GC is off
        if !branch_gc_enabled() {
            return Ok(Response::new(GcStatusResp {
                branch_gc_enabled: false,
                ..Default::default()
            }));
        }
        let grace = branch_grace_ns();
        let now = fsops::now_ns();
        let (live, dead, pending) = tx!(@write false, self, sid, false, [], |ldb, v| {
            let (live, dead) = fsops::branch_graph(&ldb, now, grace, None).await?;
            let pending = fsops::count_dead_layers(&ldb).await?;
            Ok::<_, BloomFsError>((live, dead, pending))
        })?;
        Ok(Response::new(GcStatusResp {
            branch_gc_enabled: true,
            dead_branches: dead
                .into_iter()
                .map(|d| DeadBranchInfo {
                    name: d.name,
                    head_layer: d.head_layer.to_string(),
                    base_commit: format!("c{}", d.base_commit),
                    deleted_at_ns: d.deleted_at_ns,
                    grace_remaining_s: ((grace - (now - d.deleted_at_ns)).max(0) / 1_000_000_000),
                })
                .collect(),
            layers_total: (live.layers.len() + live.dead_layers.len()) as u32,
            layers_live: live.layers.len() as u32,
            layers_dead: live.dead_layers.len() as u32,
            commits_total: (live.commits.len() + live.dead_commits.len()) as u32,
            commits_live: live.commits.len() as u32,
            dead_layers_pending: pending as u32,
        }))
    }
    async fn diff(&self, r: Request<DiffReq>) -> Result<Response<DiffResp>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let limit = if q.limit == 0 { 10_000 } else { q.limit.min(100_000) } as usize;
        let t_all = std::time::Instant::now();
        // views once, then the candidate scan / decisions / path walk in bounded read transactions (cost ~ what differs, not the tree)
        let (va, vb) = tx!(@write false, self, sid, false, [q], |ldb, v| { let a = fsops::ref_view(&ldb, &v.vol, &q.ref_a).await?; let b = fsops::ref_view(&ldb, &v.vol, &q.ref_b).await?; Ok::<_, BloomFsError>((a, b)) })?;
        // Paging: the first page computes the whole diff once and keeps it for DIFF_CACHE_TTL; a cursor `d1.<id>.<fp>.<last path>` continues from that snapshot in O(page).
        // `fp` fingerprints both views' layer stacks: a commit, fork or merge that changed either side makes the cursor stale (FAILED_PRECONDITION, restart). A cache miss (expired,
        // restart, another replica) recomputes the diff. A bare-path cursor (no cache id) recomputes the diff and continues after that path.
        let t_views = t_all.elapsed();
        let fp = diff_fingerprint(&q.ctx, &q.ref_a, &q.ref_b, &va, &vb);
        let cur = parse_diff_cursor(&q.cursor);
        if let Some((_, cfp, _)) = &cur
            && *cfp != fp
        {
            return Err(diff_changed_status());
        }
        let cached = cur.as_ref().and_then(|(id, _, _)| diff_cache_get(*id, fp));
        let (all, cache_id): (Arc<Vec<fsops::Change>>, u64) = match cached {
            Some(a) => (a, cur.as_ref().map_or(0, |c| c.0)),
            None => {
                let layers = Arc::new(core_merge::delta_layers(&[&va, &vb]));
                // candidate scan, BATCHED: the delta layers are looked up in the per-process candidate cache (FROZEN layers are immutable: a scanned frozen layer is remembered as (dirent keys, inode numbers, xattr inodes));
                // the rest are scanned CONCURRENTLY, up to 64 (layer, kind) pages per transaction, continuing pages in later waves. Superset candidates are harmless: every candidate is re-read in both views below.
                type Cand = (Vec<(i64, String)>, Vec<i64>, Vec<i64>);
                let delta_ids: Vec<i64> = {
                    let mut v: Vec<i64> = layers.iter().map(|(l, _)| *l).collect();
                    v.sort_unstable();
                    v.dedup();
                    v
                };
                let mut cands: Vec<Arc<Cand>> = Vec::new();
                let mut todo: Vec<i64> = Vec::new();
                {
                    let c = diff_cand_cache().lock_unpoisoned();
                    for l in &delta_ids {
                        match c.get(&(va.vol.clone(), *l)) {
                            Some(x) => cands.push(x.clone()),
                            None => todo.push(*l),
                        }
                    }
                }
                let want_x = fsops::xattr_enabled();
                if !todo.is_empty() {
                    let td = Arc::new(todo.clone());
                    let frozen: Vec<bool> = tx!(@write false, self, sid, false, [td], |ldb, v| {
                        let r = &ldb;
                        let got = futures::future::join_all(td.iter().map(|l| async move { Ok::<_, BloomFsError>(r.load_record::<bloom_fs_core::model::Layer>(&bloom_fs_core::model::Layer::key(*l)?, bloom_fs_store::RecordReadMode::Snapshot).await?.is_some_and(|r| r.frozen)) })).await;
                        got.into_iter().collect::<Result<Vec<bool>, BloomFsError>>()
                    })?;
                    let mut acc: std::collections::HashMap<i64, Cand> =
                        todo.iter().map(|l| (*l, (vec![], vec![], vec![]))).collect();
                    let mut work: Vec<(i64, u8, Option<Vec<bloom_fs_store::ElementOwned>>)> = Vec::new();
                    for l in &todo {
                        work.push((*l, 0, None));
                        work.push((*l, 1, None));
                        if want_x {
                            work.push((*l, 2, None));
                        }
                    }
                    while !work.is_empty() {
                        let n = work.len().min(64);
                        let wave: Arc<Vec<(i64, u8, Option<Vec<bloom_fs_store::ElementOwned>>)>> =
                            Arc::new(work.drain(..n).collect());
                        type Page = (
                            i64,
                            u8,
                            Vec<(i64, String)>,
                            Vec<i64>,
                            Option<Vec<bloom_fs_store::ElementOwned>>,
                        );
                        let res: Vec<Page> = tx!(@write false, self, sid, false, [wave], |ldb, v| {
                            let got = futures::future::join_all(wave.iter().map(|(l, k, af)| { let ldb = &ldb; async move {
                                Ok::<Page, BloomFsError>(match *k {
                                    0 => { let (d, _, nx) = core_merge::scan_page(ldb, &[(*l, true)], 0, af).await?; (*l, 0, d, vec![], nx) }
                                    1 => { let (_, i, nx) = core_merge::scan_page(ldb, &[(*l, false)], 0, af).await?; (*l, 1, vec![], i, nx) }
                                    _ => { let (i, nx) = core_merge::xattr_scan_page(ldb, *l, af).await?; (*l, 2, vec![], i, nx) }
                                })
                            } })).await;
                            got.into_iter().collect::<Result<Vec<Page>, BloomFsError>>()
                        })?;
                        for (l, k, d, i, nx) in res {
                            let e = acc.get_mut(&l).ok_or_else(|| {
                                status_of(BloomFsError::Internal(format!(
                                    "diff: candidate page of layer {l} that was not asked for"
                                )))
                            })?;
                            match k {
                                0 => e.0.extend(d),
                                1 => e.1.extend(i),
                                _ => e.2.extend(i),
                            }
                            if let Some(nx) = nx {
                                work.push((l, k, Some(nx)));
                            }
                        }
                        if acc.values().map(|e| e.0.len() + e.1.len()).sum::<usize>() > core_merge::MAX_CHANGED_PATHS {
                            return Err(status_of(BloomFsError::TooLarge(
                                "diff too large: more than 500000 candidate paths".into(),
                            )));
                        }
                    }
                    let mut c = diff_cand_cache().lock_unpoisoned();
                    if c.len() > 8192 {
                        c.clear();
                    }
                    for (idx, l) in todo.iter().enumerate() {
                        let e = Arc::new(acc.remove(l).ok_or_else(|| {
                            status_of(BloomFsError::Internal(format!("diff: candidates of layer {l} missing")))
                        })?);
                        if frozen[idx] {
                            c.insert((va.vol.clone(), *l), e.clone());
                        }
                        cands.push(e);
                    }
                }
                let (mut dirents, mut inos, mut xinos): (
                    std::collections::BTreeSet<(i64, String)>,
                    std::collections::BTreeSet<i64>,
                    std::collections::BTreeSet<i64>,
                ) = Default::default();
                for c in &cands {
                    dirents.extend(c.0.iter().cloned());
                    inos.extend(c.1.iter().copied());
                    xinos.extend(c.2.iter().copied());
                }
                let t_scan = t_all.elapsed();
                let (n_dirents, n_inos0) = (dirents.len(), inos.len());
                let keys: Vec<(i64, String)> = dirents.into_iter().collect();
                let ino_list: Vec<i64> = inos.into_iter().collect();
                let xl: Vec<i64> = if want_x { xinos.into_iter().collect() } else { vec![] };
                // the three decisions are independent reads: ONE wave, concurrent transactions
                let (kr, ir, xr) = futures::future::join3(
                async { let mut decided: Vec<core_merge::DiffKey> = vec![]; for c in keys.chunks(500) { let (c, a, b) = (c.to_vec(), va.clone(), vb.clone()); let part = tx!(@write false, self, sid, false, [c, a, b], |ldb, v| core_merge::diff_keys(&ldb, &a, &b, &c).await)?; decided.extend(part.into_iter().filter(|k| k.a != k.b)); } Ok::<_, Status>(decided) },
                async { let mut changed: Vec<i64> = vec![]; for c in ino_list.chunks(500) { let (c, a, b) = (c.to_vec(), va.clone(), vb.clone()); changed.extend(tx!(@write false, self, sid, false, [c, a, b], |ldb, v| core_merge::diff_inodes(&ldb, &a, &b, &c).await)?); } Ok::<_, Status>(changed) },
                async { let mut xd: std::collections::BTreeMap<i64, Vec<String>> = Default::default(); for c in xl.chunks(500) { let (c, a, b) = (c.to_vec(), va.clone(), vb.clone()); xd.extend(tx!(@write false, self, sid, false, [c, a, b], |ldb, v| core_merge::diff_xattrs(&ldb, &a, &b, &c).await)?); } Ok::<_, Status>(xd) },
            ).await;
                let (decided, changed_inos, xdiff) = (kr?, ir?, xr?);
                let (t_keys, t_inos, t_xattr) = (t_all.elapsed(), t_all.elapsed(), t_all.elapsed());
                let mut need: std::collections::BTreeSet<i64> = decided.iter().map(|k| k.key.0).collect();
                need.extend(changed_inos.iter().copied());
                need.extend(xdiff.keys().copied());
                // both views walked CONCURRENTLY (each walk is itself wave-parallel, see PathWalk::step_budget)
                let t_walk = std::time::Instant::now();
                let (pa_, pb_) = futures::future::join(
                    self.resolve_paths(&sid, va.clone(), need.clone()),
                    self.resolve_paths(&sid, vb.clone(), need.clone()),
                )
                .await;
                let (pa, pb) = (pa_?, pb_?);
                tracing::debug!(
                    need = need.len(),
                    ms = t_walk.elapsed().as_millis() as u64,
                    "diff: path walk of both views"
                );
                let t_paths = t_all.elapsed();
                let all = core_merge::diff_assemble(&decided, &changed_inos, &pa, &pb, &xdiff);
                let all = Arc::new(all);
                let ms = |d: std::time::Duration| d.as_millis() as u64;
                tracing::info!(target: "bloom_trace", "diff phases vol={} views={}ms scan={}ms(delta_layers={} dirent_cands={} ino_cands={}) keys={}ms(decided={}) inodes={}ms(changed={}) xattr={}ms paths={}ms(need={}) assemble={}ms total={}ms changes={}", va.vol, ms(t_views), ms(t_scan - t_views), layers.len(), n_dirents, n_inos0, ms(t_keys - t_scan), decided.len(), ms(t_inos - t_keys), changed_inos.len(), ms(t_xattr - t_inos), ms(t_paths - t_xattr), need.len(), ms(t_all.elapsed() - t_paths), ms(t_all.elapsed()), all.len());
                let id = if all.len() > limit {
                    diff_cache_put(fp, all.clone())
                } else {
                    0
                };
                (all, id)
            }
        };

        let total = all.len() as u64;
        let after = cur.as_ref().map_or(q.cursor.as_str(), |(_, _, p)| p.as_str());
        let start = if after.is_empty() {
            0
        } else {
            all.partition_point(|c| c.path.as_str() <= after)
        };
        let page: Vec<&fsops::Change> = all.iter().skip(start).take(limit + 1).collect();
        let more = page.len() > limit;
        let page: Vec<&fsops::Change> = page.into_iter().take(limit).collect();
        let next_cursor = if more {
            let last = page.last().map(|c| c.path.as_str()).unwrap_or_default();
            if cache_id != 0 {
                format!("d1.{cache_id:x}.{fp:x}.{last}")
            } else {
                last.to_string()
            }
        } else {
            String::new()
        };
        Ok(Response::new(DiffResp {
            changes: page
                .into_iter()
                .map(|c| pb::Change {
                    path: c.path.clone(),
                    kind: c.kind,
                    old_path: c.old_path.clone(),
                    xattr_names: c.xattr_names.clone(),
                })
                .collect(),
            next_cursor,
            total,
        }))
    }
    async fn merge(&self, r: Request<MergeReq>) -> Result<Response<MergeResp>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        if !q.strategy.is_empty() && q.strategy != "fail" {
            return Err(Status::unimplemented("only strategy fail"));
        }
        // the whole pipeline is one detached task: a client that gives up cannot leave the target locked or half merged
        let me = self.clone();
        let who = authlayer::caller().ok_or_else(|| Status::unauthenticated("no authenticated caller"))?;
        // the spawned task does not inherit the task-locals: carry the method name (metrics and access checks read it)
        let method = metrics::METHOD
            .try_with(|m| m.clone())
            .unwrap_or_else(|_| "Merge".to_string());
        match tokio::spawn(authlayer::scope(
            who,
            metrics::METHOD.scope(method, async move { me.run_merge(sid, q).await }),
        ))
        .await
        {
            Ok(r) => r.map(Response::new),
            Err(e) => Err(Status::internal(format!("merge task failed: {e}"))),
        }
    }

    async fn lookup(&self, r: Request<LookupReq>) -> Result<Response<Entry>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let i = rtx!(self, sid, [q], |ldb, v| {
            fsops::lookup(&ldb, &v, q.parent as i64, &q.name).await
        })?;
        Ok(Response::new(to_entry(&i)))
    }
    async fn get_attr(&self, r: Request<GetAttrReq>) -> Result<Response<Attr>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let _sid = sid_of(&q.ctx);
        let ino = q.ino as i64;
        let sid = sid_of(&q.ctx);
        let i = rtx!(self, sid, [], |ldb, v| fsops::getattr(&ldb, &v, ino).await)?;
        Ok(Response::new(to_attr(&i)))
    }
    async fn set_attr(&self, r: Request<SetAttrReq>) -> Result<Response<Attr>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let a = SetAttr {
            mask: q.mask,
            mode: q.mode,
            uid: q.uid,
            gid: q.gid,
            size: q.size,
            atime_ns: q.atime_ns,
            mtime_ns: q.mtime_ns,
        };
        let i = tx!(self, sid, true, [q, a], |ldb, v| fsops::setattr(
            &mut ldb,
            &v,
            q.ino as i64,
            &a
        )
        .await)?;
        Ok(Response::new(to_attr(&i)))
    }
    async fn read_dir(&self, r: Request<ReadDirReq>) -> Result<Response<ReadDirResp>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let (rows, eof) = rtx!(self, sid, [q], |ldb, v| fsops::readdir(
            &ldb,
            &v,
            q.ino as i64,
            &q.cookie,
            q.limit as usize,
            q.plus
        )
        .await)?;
        let dangling = fsops::dangling_entries();
        if dangling > 0 {
            metrics::dangling_entries(dangling);
        }
        let entries = rows
            .into_iter()
            .map(|(d, i)| DirEntry {
                name: d.name,
                ino: d.ino as u64,
                kind: d.kind as u32,
                attr: i.as_ref().map(to_attr),
            })
            .collect();
        Ok(Response::new(ReadDirResp { entries, eof }))
    }
    async fn read_link(&self, r: Request<GetAttrReq>) -> Result<Response<ReadLinkResp>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let _sid = sid_of(&q.ctx);
        let ino = q.ino as i64;
        let sid = sid_of(&q.ctx);
        let i = rtx!(self, sid, [], |ldb, v| fsops::get_inode(&ldb, &v, ino).await)?;
        Ok(Response::new(ReadLinkResp { target: i.symlink }))
    }
    async fn stat_fs(&self, r: Request<StatFsReq>) -> Result<Response<StatFsResp>, Status> {
        self.auth(&r)?; // CONSTANT numbers, 1 TiB total and free: nothing is accounted here (the quota is enforced on write, only not reported here, docs/LIMITS.md)
        Ok(Response::new(StatFsResp {
            blocks: 268_435_456,
            bfree: 268_435_456,
            bavail: 268_435_456,
            files: 1 << 28,
            ffree: 1 << 28,
            bsize: 4096,
            namelen: 255,
        }))
    }
    async fn mknod(&self, r: Request<MknodReq>) -> Result<Response<Entry>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let c = q.ctx.clone().and_then(|c| c.caller).unwrap_or_default();
        let ctx = q.ctx.clone();
        let (par, nm) = (q.parent, q.name.clone());
        let res = tx!(self, sid, true, [q, c], |ldb, v| {
            let qm = fsops::quota_begin_v(&ldb, &v.vol).await?;
            let r = fsops::mknod(&mut ldb, &v, q.parent as i64, &q.name, q.mode, q.rdev, c.uid, c.gid).await?;
            fsops::quota_end(&ldb, &qm, 64 << 10).await?;
            Ok::<_, BloomFsError>(r)
        });
        trace_plain("mknod", &ctx, par, &nm, res.as_ref().ok().map(|i| i.ino as u64), &res);
        let i = res?;
        Ok(Response::new(to_entry(&i)))
    }
    async fn link(&self, r: Request<LinkReq>) -> Result<Response<Entry>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let ctx = q.ctx.clone();
        let (par, nm) = (q.new_parent, q.new_name.clone());
        let res = tx!(self, sid, true, [q], |ldb, v| {
            let qm = fsops::quota_begin_v(&ldb, &v.vol).await?;
            let r = fsops::link(&mut ldb, &v, q.ino as i64, q.new_parent as i64, &q.new_name).await?;
            fsops::quota_end(&ldb, &qm, 64 << 10).await?;
            Ok::<_, BloomFsError>(r)
        });
        trace_plain("link", &ctx, par, &nm, Some(q.ino), &res);
        let i = res?;
        Ok(Response::new(to_entry(&i)))
    }
    async fn create(&self, r: Request<CreateReq>) -> Result<Response<Entry>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let c = q.ctx.clone().and_then(|c| c.caller).unwrap_or_default();
        let ctx = q.ctx.clone();
        let (par, nm) = (q.parent, q.name.clone());
        let res = tx!(self, sid, true, [q, c], |ldb, v| {
            let qm = fsops::quota_begin_v(&ldb, &v.vol).await?;
            let r = fsops::create(&mut ldb, &v, q.parent as i64, &q.name, q.mode, c.uid, c.gid, q.excl).await?;
            fsops::quota_end(&ldb, &qm, 64 << 10).await?;
            Ok::<_, BloomFsError>(r)
        });
        trace_plain("create", &ctx, par, &nm, res.as_ref().ok().map(|i| i.ino as u64), &res);
        let i = res?;
        Ok(Response::new(to_entry(&i)))
    }
    async fn mkdir(&self, r: Request<MkdirReq>) -> Result<Response<Entry>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let c = q.ctx.clone().and_then(|c| c.caller).unwrap_or_default();
        let ctx = q.ctx.clone();
        let (par, nm) = (q.parent, q.name.clone());
        let res = tx!(self, sid, true, [q, c], |ldb, v| {
            let qm = fsops::quota_begin_v(&ldb, &v.vol).await?;
            let r = fsops::mkdir(&mut ldb, &v, q.parent as i64, &q.name, q.mode, c.uid, c.gid).await?;
            fsops::quota_end(&ldb, &qm, 64 << 10).await?;
            Ok::<_, BloomFsError>(r)
        });
        trace_plain("mkdir", &ctx, par, &nm, res.as_ref().ok().map(|i| i.ino as u64), &res);
        let i = res?;
        Ok(Response::new(to_entry(&i)))
    }
    async fn symlink(&self, r: Request<SymlinkReq>) -> Result<Response<Entry>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let c = q.ctx.clone().and_then(|c| c.caller).unwrap_or_default();
        let ctx = q.ctx.clone();
        let (par, nm) = (q.parent, q.name.clone());
        let res = tx!(self, sid, true, [q, c], |ldb, v| {
            let qm = fsops::quota_begin_v(&ldb, &v.vol).await?;
            let r = fsops::symlink(&mut ldb, &v, q.parent as i64, &q.name, &q.target, c.uid, c.gid).await?;
            fsops::quota_end(&ldb, &qm, 64 << 10).await?;
            Ok::<_, BloomFsError>(r)
        });
        trace_plain("symlink", &ctx, par, &nm, res.as_ref().ok().map(|i| i.ino as u64), &res);
        let i = res?;
        Ok(Response::new(to_entry(&i)))
    }
    async fn unlink(&self, r: Request<NameReq>) -> Result<Response<Empty>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let ctx = q.ctx.clone();
        let (par, nm) = (q.parent, q.name.clone());
        let res = tx!(self, sid, true, [q], |ldb, v| fsops::unlink(
            &mut ldb,
            &v,
            q.parent as i64,
            &q.name
        )
        .await);
        trace_plain("unlink", &ctx, par, &nm, None, &res);
        res?;
        Ok(Response::new(Empty {}))
    }
    async fn rmdir(&self, r: Request<NameReq>) -> Result<Response<Empty>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let ctx = q.ctx.clone();
        let (par, nm) = (q.parent, q.name.clone());
        let res = tx!(self, sid, true, [q], |ldb, v| fsops::rmdir(
            &mut ldb,
            &v,
            q.parent as i64,
            &q.name
        )
        .await);
        trace_plain("rmdir", &ctx, par, &nm, None, &res);
        res?;
        Ok(Response::new(Empty {}))
    }
    async fn rename(&self, r: Request<RenameReq>) -> Result<Response<Empty>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let c = q.ctx.clone().and_then(|c| c.caller).unwrap_or_default();
        // flags: 1 NOREPLACE, 2 EXCHANGE (swap two existing entries), 4 WHITEOUT (rename + a 0:0 character device at the old name in the same transaction, allowed with NOREPLACE);
        // EXCHANGE excludes the other two; any other bit is EINVAL
        if q.flags & !7 != 0 || (q.flags & 2 != 0 && q.flags & 5 != 0) {
            return Err(status_of(BloomFsError::Errno(22)));
        }
        let ctx = q.ctx.clone();
        let nm = format!("{:?}->{}/{}", q.old_name, q.new_parent, q.new_name);
        let par = q.old_parent;
        let res = if q.flags & 2 != 0 {
            tx!(self, sid, true, [q], |ldb, v| fsops::exchange(
                &mut ldb,
                &v,
                q.old_parent as i64,
                &q.old_name,
                q.new_parent as i64,
                &q.new_name
            )
            .await)
        } else {
            let wh = q.flags & 4 != 0;
            tx!(self, sid, true, [q, c], |ldb, v| {
                let qm = if wh {
                    Some(fsops::quota_begin_v(&ldb, &v.vol).await?)
                } else {
                    None
                };
                fsops::rename_ex(
                    &mut ldb,
                    &v,
                    q.old_parent as i64,
                    &q.old_name,
                    q.new_parent as i64,
                    &q.new_name,
                    q.flags & 1 != 0,
                    if wh {
                        Some((i64::from(c.uid), i64::from(c.gid)))
                    } else {
                        None
                    },
                )
                .await?;
                if let Some(qm) = qm {
                    fsops::quota_end(&ldb, &qm, 64 << 10).await?;
                }
                Ok::<(), BloomFsError>(())
            })
        };
        trace_plain("rename", &ctx, par, &nm, None, &res);
        res?;
        Ok(Response::new(Empty {}))
    }
    async fn read(&self, r: Request<ReadReq>) -> Result<Response<ReadResp>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let (data, eof) = rtx!(self, sid, [q], |ldb, v| fsops::read(
            &ldb,
            &v,
            q.ino as i64,
            q.offset,
            q.len
        )
        .await)?;
        Ok(Response::new(ReadResp { data, eof }))
    }
    async fn write(&self, r: Request<WriteReq>) -> Result<Response<WriteResp>, Status> {
        self.auth(&r)?;
        spiller::backpressure().await?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        self.refuse_data_on_block_volume(&sid, q.data.len())?;
        let (ino, off, app) = (q.ino as i64, q.offset, q.append);
        let data = Arc::new(q.data);
        let n = data.len() as u32;
        let mut reclaimed = false;
        let res = loop {
            let r = tx!(self, sid, true, [data], |ldb, v| {
                let qm = fsops::quota_begin_v(&ldb, &v.vol).await?;
                let r = fsops::write_ex(&mut ldb, &v, ino, off, app, &data).await?;
                fsops::quota_end(&ldb, &qm, fsops::growth_bound(data.len())).await?;
                Ok::<_, BloomFsError>(r)
            });
            if let Err(st) = &r
                && !reclaimed
                && is_quota_status(st)
                && self.reclaim_for_quota(&sid).await
            {
                reclaimed = true;
                continue;
            }
            break r;
        };
        let (size, used) = res?;
        Ok(Response::new(WriteResp {
            written: n,
            new_size: size as u64,
            offset: used,
        }))
    }
    async fn write_blocks(&self, r: Request<WriteBlocksReq>) -> Result<Response<WriteBlocksResp>, Status> {
        self.auth(&r)?;
        spiller::backpressure().await?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        self.refuse_data_on_block_volume(&sid, q.data.len())?;
        let (ino, first) = (q.ino as i64, q.first_chunk as i64);
        let data = Arc::new(q.data);
        let bytes = data.len() as u64;
        let mut reclaimed = false;
        let res = loop {
            let r = tx!(self, sid, true, [data], |ldb, v| {
                let qm = fsops::quota_begin_v(&ldb, &v.vol).await?;
                let r = fsops::write_blocks(&mut ldb, &v, ino, first, &data).await?;
                fsops::quota_end(&ldb, &qm, fsops::growth_bound(data.len())).await?;
                Ok::<_, BloomFsError>(r)
            });
            if let Err(st) = &r
                && !reclaimed
                && is_quota_status(st)
                && self.reclaim_for_quota(&sid).await
            {
                reclaimed = true;
                continue;
            }
            break r;
        };
        let n = res?;
        Ok(Response::new(WriteBlocksResp {
            chunks: n as u32,
            bytes,
        }))
    }
    // ---- administration ----
    async fn list_volumes(&self, r: Request<ListVolumesReq>) -> Result<Response<ListVolumesResp>, Status> {
        self.auth(&r)?;
        let who = authlayer::caller().ok_or_else(|| Status::unauthenticated("no authenticated caller"))?;
        let be = self.fleet.backend().clone();
        let vols = be.catalog().volumes().await.map_err(admin_err)?;
        let mut out = Vec::new();
        for (id, generation, quota) in vols.into_iter().filter(|(id, _, _)| who.allows_volume(id)) {
            let _ = be.fold_now(&id).await; // pending size deltas into the totals
            let r: Result<(i64, i64), bloom_fs_store::RecordError> = be
                .run(&id, |s| async move {
                    let st = s.record_global_statistics().await?;
                    Ok((st.storage, st.count))
                })
                .await;
            let (stored_bytes, records, error) = match r {
                Ok((b, n)) => (b, n, String::new()),
                Err(e) => (-1, -1, e.to_string().chars().take(200).collect()),
            };
            out.push(VolumeInfo {
                volume: id,
                stored_bytes,
                records,
                generation,
                quota_bytes: quota.unwrap_or(0),
                error,
            });
        }
        Ok(Response::new(ListVolumesResp { volumes: out }))
    }
    async fn delete_volume(&self, r: Request<DeleteVolumeReq>) -> Result<Response<DeleteVolumeResp>, Status> {
        self.auth(&r)?;
        let vol = r.into_inner().volume;
        check_volume_id(&vol)?;
        authlayer::check_admin(&vol)?;
        if vol == self.default_volume {
            return Err(Status::failed_precondition(
                "the server's default volume cannot be deleted",
            ));
        }
        let be = self.fleet.backend().clone();
        let registered = be.catalog().exists(&vol).await.map_err(admin_err)?;
        let mut stored_bytes = -1;
        if registered {
            let _ = be.fold_now(&vol).await;
            stored_bytes = be
                .run(&vol, |s| async move {
                    Ok::<_, bloom_fs_store::RecordError>(s.record_global_statistics().await?.storage)
                })
                .await
                .unwrap_or(-1);
            // forget it first, so the sweepers stop visiting it; an RPC that arrives after this re-provisions an empty volume (as for any new name)
            self.ready.lock_unpoisoned().remove(&vol);
            be.drop_volume(&vol).await.map_err(admin_err)?; // schema + catalog row: one transaction
            forget_volume(&vol);
            tracing::info!(%vol, stored_bytes, "volume deleted (rows)");
        }
        // the objects go AFTER the rows: no pointer row can reference them any more; a failure leaves objects only, which a resend removes
        let keys = match bloom_fs_core::chunkstore::chunk_store() {
            Some(store) => store
                .list(&vol)
                .await
                .map_err(|e| Status::unavailable(format!("object store listing: {e}")))?
                .into_iter()
                .map(|(k, _)| k)
                .collect(),
            None => Vec::new(),
        };
        if !registered && keys.is_empty() {
            return Err(no_such_volume());
        }
        let (mut objects_deleted, mut objects_failed) = (0u64, 0u64);
        if let Some(store) = bloom_fs_core::chunkstore::chunk_store() {
            use futures::StreamExt as _;
            let mut results = futures::stream::iter(keys)
                .map(|k| {
                    let store = store.clone();
                    async move { store.delete(&k).await }
                })
                .buffer_unordered(16);
            while let Some(res) = results.next().await {
                if res.is_ok() {
                    objects_deleted += 1;
                } else {
                    objects_failed += 1;
                }
            }
        }
        tracing::info!(%vol, objects_deleted, objects_failed, "volume deleted (objects)");
        Ok(Response::new(DeleteVolumeResp {
            rows_deleted: registered,
            stored_bytes,
            objects_deleted,
            objects_failed,
        }))
    }
    async fn get_quota(&self, r: Request<GetQuotaReq>) -> Result<Response<QuotaInfo>, Status> {
        self.auth(&r)?;
        let vol = r.into_inner().volume;
        check_volume_id(&vol)?;
        authlayer::check_access(&vol, "GetQuota")?;
        Ok(Response::new(quota_info(&self.fleet, &vol).await?))
    }
    async fn set_quota(&self, r: Request<SetQuotaReq>) -> Result<Response<QuotaInfo>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        check_volume_id(&q.volume)?;
        authlayer::check_admin(&q.volume)?;
        let be = self.fleet.backend();
        if !be.catalog().exists(&q.volume).await.map_err(admin_err)? {
            return Err(no_such_volume());
        }
        let limit = (q.limit_bytes > 0).then_some(q.limit_bytes);
        be.catalog().set_quota(&q.volume, limit).await.map_err(admin_err)?;
        tracing::info!(vol = %q.volume, ?limit, "quota set");
        Ok(Response::new(quota_info(&self.fleet, &q.volume).await?))
    }
    async fn chunk_store_info(&self, r: Request<ChunkStoreInfoReq>) -> Result<Response<ChunkStoreInfoResp>, Status> {
        self.auth(&r)?;
        let (info_vol, sess) = self.split_sid(&sid_of(&r.get_ref().ctx));
        check_sess(&sess)?;
        // the FIRST call of a mount (mount.rs probes it before mounting): a caller that may write, on a writable session, creates a new volume HERE, so `bloom <new-volume> mount <dir>`
        // works at once (the kernel's first GetAttr / ReadDir of the root would otherwise meet "no such volume"). A read-only token or a commit session only opens an existing volume.
        let who = authlayer::check_access(&info_vol, "ChunkStoreInfo")?;
        self.open_volume(&info_vol, creates_on_open(who.write, true, &sess))
            .await?;
        let (store, pol) = (bloom_fs_core::chunkstore::chunk_store(), CHUNK_POLICY.get());
        let (Some(store), Some(pol)) = (store, pol) else {
            return Ok(Response::new(ChunkStoreInfoResp {
                enabled: false,
                ..Default::default()
            }));
        };
        use bloom_fs_core::chunkstore as cs;
        Ok(Response::new(ChunkStoreInfoResp {
            enabled: true,
            chunk_size: fsops::chunk() as u32,
            extent_min_chunks: cs::EXTENT_MIN_CHUNKS,
            extent_max_chunks: cs::EXTENT_MAX_CHUNKS,
            extent_pref_chunks: cs::EXTENT_PREF_CHUNKS,
            max_extents_per_call: cs::MAX_EXTENTS_PER_CALL as u32,
            url_ttl_s: pol.url_ttl_s,
            scheme: store.scheme(),
            read_plan_max_bytes: 64 << 20,
            hash_algo: 1,
            blocks_enabled: true,
            block_min_bytes: 1,
            block_max_bytes: 8 << 20,
            block_pref_bytes: 4 << 20,
            max_entries_per_commit: BLOCK_MAX_ENTRIES as u32,
            data_in_store: !blockstats::is_block_volume(&info_vol),
        }))
    }
    async fn prepare_upload(&self, r: Request<PrepareUploadReq>) -> Result<Response<PrepareUploadResp>, Status> {
        use bloom_fs_core::chunkstore as cs;
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let (Some(store), Some(pol)) = (cs::chunk_store(), CHUNK_POLICY.get().cloned()) else {
            return Err(Status::unimplemented("the chunk store is off"));
        };
        let (vol, sess) = match sid.split_once('|') {
            Some((a, b)) => (
                if a.is_empty() {
                    self.default_volume.clone()
                } else {
                    a.to_string()
                },
                b.to_string(),
            ),
            None => (self.default_volume.clone(), sid.clone()),
        };
        check_sess(&sess)?;
        authlayer::check_access(&vol, "PrepareUpload")?;
        self.ensure_volume(&vol).await?;
        if q.extents.is_empty() || q.extents.len() > cs::MAX_EXTENTS_PER_CALL {
            return Err(status_of(BloomFsError::Invalid(format!(
                "PrepareUpload takes 1..{} extents",
                cs::MAX_EXTENTS_PER_CALL
            ))));
        }
        let ck = fsops::chunk() as u64;
        let mut keys = Vec::with_capacity(q.extents.len());
        for e in &q.extents {
            let Some(k) = cs::object_key(&vol, &e.sha256) else {
                return Err(status_of(BloomFsError::Invalid("sha256 must be 32 bytes".into())));
            };
            if e.block {
                if e.len == 0 || e.len > (8 << 20) {
                    return Err(status_of(BloomFsError::Invalid("a block is 1 byte .. 8 MiB".into())));
                }
            } else if !cs::extent_len_ok(u64::from(e.len), ck) {
                return Err(status_of(BloomFsError::Invalid(format!(
                    "an extent is {}..{} whole chunks of {ck} bytes",
                    cs::EXTENT_MIN_CHUNKS,
                    cs::EXTENT_MAX_CHUNKS
                ))));
            }
            keys.push(k);
        }
        // the collector's rows: an object being collected (DELETING/DELETED) cannot be uploaded or referenced until the row is gone (retryable); a merely MARKED one is resurrected first
        let shas: Arc<Vec<String>> = Arc::new(q.extents.iter().map(|e| cs::hex(&e.sha256)).collect());
        let sid_r = sid.clone();
        let states = rtx!(self, sid_r, [shas], |ldb, _v| fsops::objgc_states(&ldb, &shas).await)?;
        if states
            .iter()
            .any(|s| s.is_some_and(|x| x != bloom_fs_core::model::GC_MARKED))
        {
            return Err(status_of(BloomFsError::Busy(
                "an object of this upload is being collected: retry in a few seconds".into(),
            )));
        }
        if states.iter().any(Option::is_some) {
            let sid_w = sid.clone();
            tx!(self, sid_w, true, [shas], |ldb, _v| {
                for s in shas.iter() {
                    fsops::objgc_guard(&mut ldb, s).await?;
                }
                Ok::<_, BloomFsError>(())
            })?;
        }
        // HEAD every object (parallel): exists with this length and fresh enough => no upload
        let heads = futures::future::join_all(keys.iter().map(|k| store.head(k))).await;
        let now = chunkstore::now_ms();
        let mut exists = Vec::with_capacity(heads.len());
        for h in &heads {
            match h {
                Ok(Some(_)) | Ok(None) => {}
                Err(e) => {
                    chunkstore::count_prepare("store_error", q.extents.len() as u64);
                    return Err(chunkstore_status(e));
                }
            }
        }
        for (h, e) in heads.iter().zip(&q.extents) {
            exists.push(matches!(h, Ok(Some(m)) if m.len == u64::from(e.len) && m.last_modified_ms > 0 && now - m.last_modified_ms < CHUNK_FRESH_MS));
        }
        let new_bytes: u64 = q
            .extents
            .iter()
            .zip(&exists)
            .filter(|(_, x)| !**x)
            .map(|(e, _)| u64::from(e.len))
            .sum();
        if new_bytes > 0 {
            let outstanding = outstanding_sum(&vol, std::time::Duration::from_secs(u64::from(pol.url_ttl_s)));
            let sid2 = sid.clone();
            let usage = rtx!(self, sid2, [], |ldb, _v| fsops::quota_usage(&ldb).await)?;
            if let Some((used, nominal)) = usage
                && used.saturating_add(outstanding).saturating_add(new_bytes) > nominal
            {
                metrics::quota_refused();
                metrics::quota_refused_for(&vol);
                chunkstore::count_prepare("refused_quota", q.extents.len() as u64);
                return Err(quota_status(
                    used.saturating_add(outstanding).saturating_add(new_bytes),
                    nominal,
                ));
            }
            if outstanding.saturating_add(new_bytes) > pol.outstanding_cap {
                chunkstore::count_prepare("refused_cap", q.extents.len() as u64);
                let mut s = Status::new(
                    tonic::Code::ResourceExhausted,
                    "too many presigned bytes outstanding for this volume: commit or wait for the URLs to expire",
                );
                s.metadata_mut().insert("x-errno", MetadataValue::from_static("11"));
                s.metadata_mut().insert("x-retryable", MetadataValue::from_static("1"));
                s.metadata_mut()
                    .insert("x-outcome", MetadataValue::from_static("not-applied"));
                return Err(s);
            }
            outstanding_add(&vol, new_bytes);
        }
        let mut targets = Vec::with_capacity(q.extents.len());
        for ((e, k), x) in q.extents.iter().zip(&keys).zip(&exists) {
            if *x {
                chunkstore::count_prepare("exists", 1);
                targets.push(UploadTarget {
                    sha256: e.sha256.clone(),
                    exists: true,
                    ..Default::default()
                });
                continue;
            }
            let p = store.presign("PUT", k, Some(u64::from(e.len)), pol.url_ttl_s, now);
            chunkstore::count_presigned("PUT");
            chunkstore::count_prepare("to_upload", 1);
            chunkstore::count_prepare_bytes(u64::from(e.len));
            chunkstore::count_volume_presigned(&vol, u64::from(e.len));
            targets.push(UploadTarget {
                sha256: e.sha256.clone(),
                exists: false,
                url: p.url,
                method: p.method,
                headers: p
                    .headers
                    .into_iter()
                    .map(|(name, value)| Header { name, value })
                    .collect(),
                expires_unix_ms: p.expires_unix_ms,
            });
        }
        Ok(Response::new(PrepareUploadResp { targets }))
    }
    async fn commit_extents(&self, r: Request<CommitExtentsReq>) -> Result<Response<CommitExtentsResp>, Status> {
        use bloom_fs_core::chunkstore as cs;
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let (Some(store), Some(_pol)) = (cs::chunk_store(), CHUNK_POLICY.get().cloned()) else {
            return Err(Status::unimplemented("the chunk store is off"));
        };
        let vol = match sid.split_once('|') {
            Some((a, _)) if !a.is_empty() => a.to_string(),
            _ => self.default_volume.clone(),
        };
        let ck = fsops::chunk() as u64;
        // validation (nothing is read from S3 or PostgreSQL before the request is well formed)
        if q.extents.is_empty() || q.extents.len() > cs::MAX_EXTENTS_PER_CALL {
            return Err(status_of(BloomFsError::Invalid(format!(
                "CommitExtents takes 1..{} extents",
                cs::MAX_EXTENTS_PER_CALL
            ))));
        }
        let mut spans: Vec<(u64, u64)> = Vec::new();
        let mut rows = 0u64;
        let mut keys = Vec::new();
        for e in &q.extents {
            let Some(k) = cs::object_key(&vol, &e.sha256) else {
                return Err(status_of(BloomFsError::Invalid("sha256 must be 32 bytes".into())));
            };
            if !cs::extent_len_ok(u64::from(e.len), ck) {
                return Err(status_of(BloomFsError::Invalid(format!(
                    "an extent is {}..{} whole chunks of {ck} bytes",
                    cs::EXTENT_MIN_CHUNKS,
                    cs::EXTENT_MAX_CHUNKS
                ))));
            }
            let n = u64::from(e.len) / ck;
            if e.chunk_crc32c.len() as u64 != n {
                return Err(status_of(BloomFsError::Invalid(
                    "chunk_crc32c needs one entry per chunk".into(),
                )));
            }
            spans.push((e.first_chunk, e.first_chunk.saturating_add(n)));
            rows += n;
            keys.push(k);
        }
        if rows > 2400 {
            return Err(status_of(BloomFsError::Invalid(
                "at most 2400 chunks per CommitExtents".into(),
            )));
        }
        spans.sort_unstable();
        if spans.windows(2).any(|w| w[0].1 > w[1].0) {
            return Err(status_of(BloomFsError::Invalid("extents overlap".into())));
        }
        // verify every object (HEAD, parallel, outside the transaction): same length, younger than 30 min. A (volume, sha, len) verified in the last 10 min is trusted.
        let now = chunkstore::now_ms();
        let todo: Vec<usize> = (0..q.extents.len())
            .filter(|i| !verified_recent(&vol, &q.extents[*i].sha256, q.extents[*i].len))
            .collect();
        let heads = futures::future::join_all(todo.iter().map(|i| store.head(&keys[*i]))).await;
        let mut missing: Vec<Vec<u8>> = Vec::new();
        for (i, h) in todo.iter().zip(&heads) {
            match h {
                Ok(Some(m))
                    if m.len == u64::from(q.extents[*i].len)
                        && m.last_modified_ms > 0
                        && now - m.last_modified_ms < CHUNK_FRESH_MS =>
                {
                    verified_note(&vol, &q.extents[*i].sha256, q.extents[*i].len)
                }
                Ok(_) => missing.push(q.extents[*i].sha256.clone()),
                Err(e) => return Err(chunkstore_status(e)),
            }
        }
        if !missing.is_empty() {
            chunkstore::count_commit("missing", 1);
            return Ok(Response::new(CommitExtentsResp {
                applied: false,
                missing,
                chunks: 0,
            }));
        }
        let ext: Vec<(i64, u32, Vec<u8>, Vec<u32>)> = q
            .extents
            .iter()
            .map(|e| (e.first_chunk as i64, e.len, e.sha256.clone(), e.chunk_crc32c.clone()))
            .collect();
        let (ino, publish) = (q.ino as i64, if q.publish_size { Some(q.new_size) } else { None });
        let bytes: u64 = q.extents.iter().map(|e| u64::from(e.len)).sum();
        let ext = Arc::new(ext);
        let mut reclaimed = false;
        let res = loop {
            let r = tx!(self, sid, true, [ext], |ldb, v| {
                let qm = fsops::quota_begin_v(&ldb, &v.vol).await?;
                let r = fsops::commit_extents(&mut ldb, &v, ino, &ext, publish).await?;
                fsops::quota_end(&ldb, &qm, bytes + (rows + 1) * 512 + (64 << 10)).await?;
                Ok::<_, BloomFsError>(r)
            });
            if let Err(st) = &r
                && !reclaimed
                && is_quota_status(st)
                && self.reclaim_for_quota(&sid).await
            {
                reclaimed = true;
                continue;
            }
            break r;
        };
        let n = res?;
        outstanding_sub(&vol, bytes);
        chunkstore::count_commit("applied", 1);
        chunkstore::count_volume_committed(&vol, bytes);
        Ok(Response::new(CommitExtentsResp {
            applied: true,
            missing: vec![],
            chunks: n as u32,
        }))
    }
    async fn commit_block(&self, r: Request<CommitBlockReq>) -> Result<Response<CommitBlockResp>, Status> {
        use bloom_fs_core::chunkstore as cs;
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let (Some(store), Some(_pol)) = (cs::chunk_store(), CHUNK_POLICY.get().cloned()) else {
            return Err(Status::unimplemented("the chunk store is off"));
        };
        let vol = match sid.split_once('|') {
            Some((a, _)) if !a.is_empty() => a.to_string(),
            _ => self.default_volume.clone(),
        };
        let ck = fsops::chunk() as u64;
        let bad = |m: String| {
            blockstats::count_commit("invalid");
            status_of(BloomFsError::Invalid(m))
        };
        let Some(block) = q.block.clone() else {
            return Err(bad("CommitBlock needs a block".into()));
        };
        let Some(key) = cs::object_key(&vol, &block.sha256) else {
            return Err(bad("block sha256 must be 32 bytes".into()));
        };
        if block.len == 0 || block.len > (8 << 20) {
            return Err(bad("a block is 1 byte .. 8 MiB".into()));
        }
        if q.entries.is_empty() || q.entries.len() > BLOCK_MAX_ENTRIES {
            return Err(bad(format!("CommitBlock takes 1..{BLOCK_MAX_ENTRIES} entries")));
        }
        let mut specs: Vec<fsops::BlockEntrySpec> = Vec::with_capacity(q.entries.len());
        let mut rows = 0u64;
        for (i, e) in q.entries.iter().enumerate() {
            let sp = fsops::BlockEntrySpec {
                ino: e.ino as i64,
                create: e.create.as_ref().map(|c| fsops::BlockCreate {
                    parent: c.parent as i64,
                    name: c.name.clone(),
                    mode: c.mode,
                    uid: c.uid,
                    gid: c.gid,
                    excl: c.excl,
                }),
                first_chunk: e.first_chunk as i64,
                block_off: e.block_off,
                len: e.len,
                crcs: e.chunk_crc32c.clone(),
                publish_size: e.publish_size,
                new_size: e.new_size,
                mtime_ns: e.mtime_ns,
                expect_ctime_ns: e.expect_ctime_ns,
            };
            if let Err(m) = fsops::block_entry_check(&sp, block.len, ck) {
                return Err(bad(format!("entry {i}: {m}")));
            }
            rows += u64::from(e.len).div_ceil(ck);
            specs.push(sp);
        }
        if rows > BLOCK_MAX_ROWS {
            return Err(bad(format!("at most {BLOCK_MAX_ROWS} chunk rows per CommitBlock")));
        }
        // the object must exist with this exact length and be younger than 30 min (the GC safety rule), HEAD outside the transaction; a (volume, sha, len) verified in the last 10 min is trusted
        let now = chunkstore::now_ms();
        if !verified_recent(&vol, &block.sha256, block.len) {
            match store.head(&key).await {
                Ok(Some(m))
                    if m.len == u64::from(block.len)
                        && m.last_modified_ms > 0
                        && now - m.last_modified_ms < CHUNK_FRESH_MS =>
                {
                    verified_note(&vol, &block.sha256, block.len)
                }
                Ok(_) => {
                    blockstats::count_commit("missing");
                    return Ok(Response::new(CommitBlockResp {
                        applied: false,
                        missing: true,
                        results: vec![],
                        rows: 0,
                    }));
                }
                Err(e) => return Err(chunkstore_status(&e)),
            }
        }
        let specs = Arc::new(specs);
        let (sha, blen) = (block.sha256.clone(), block.len);
        let mut reclaimed = false;
        let res = loop {
            let r = tx!(self, sid, true, [specs, sha], |ldb, v| {
                let qm = fsops::quota_begin_v(&ldb, &v.vol).await?;
                let r = fsops::commit_block(&mut ldb, &v, &sha, blen, &specs).await?;
                fsops::quota_end(
                    &ldb,
                    &qm,
                    u64::from(blen) + (rows + specs.len() as u64 + 1) * 512 + (64 << 10),
                )
                .await?;
                Ok::<_, BloomFsError>(r)
            });
            if let Err(st) = &r
                && !reclaimed
                && is_quota_status(st)
                && self.reclaim_for_quota(&sid).await
            {
                reclaimed = true;
                continue;
            }
            break r;
        };
        let (results, written) = res?;
        blockstats::count_commit("applied");
        blockstats::count_rows(written as u64);
        blockstats::count_bytes(&vol, u64::from(block.len));
        for (st, _, _) in &results {
            if *st == 0 {
                blockstats::count_entry("ok", 1);
            } else {
                blockstats::count_entry(&format!("errno_{st}"), 1);
            }
        }
        outstanding_sub(&vol, u64::from(block.len));
        chunkstore::count_volume_committed(&vol, u64::from(block.len));
        Ok(Response::new(CommitBlockResp {
            applied: true,
            missing: false,
            results: results
                .into_iter()
                .map(|(status, ino, ct)| BlockEntryResult {
                    status,
                    ino: ino as u64,
                    ctime_ns: ct,
                })
                .collect(),
            rows: written as u32,
        }))
    }
    async fn read_plan_many(&self, r: Request<ReadPlanManyReq>) -> Result<Response<ReadPlanManyResp>, Status> {
        use bloom_fs_core::chunkstore as cs;
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let (Some(store), Some(pol)) = (cs::chunk_store(), CHUNK_POLICY.get().cloned()) else {
            return Err(Status::unimplemented("the chunk store is off"));
        };
        let vol = match sid.split_once('|') {
            Some((a, _)) if !a.is_empty() => a.to_string(),
            _ => self.default_volume.clone(),
        };
        if q.inos.is_empty() || q.inos.len() > 256 {
            return Err(status_of(BloomFsError::Invalid(
                "ReadPlanMany takes 1..256 inodes".into(),
            )));
        }
        let per_file = if q.per_file_max_bytes == 0 {
            64 << 20
        } else {
            q.per_file_max_bytes.min(64 << 20)
        };
        let mut inline_left = if q.total_max_bytes == 0 {
            8usize << 20
        } else {
            usize::try_from(q.total_max_bytes).unwrap_or(8 << 20).min(64 << 20)
        };
        let inos: Arc<Vec<i64>> = Arc::new(q.inos.iter().map(|i| *i as i64).collect());
        // ONE read transaction for every file: the row reads of all files run concurrently
        let plans = rtx!(self, sid, [inos], |ldb, v| {
            let got = futures::future::join_all(
                inos.iter()
                    .map(|ino| fsops::read_plan_rows(&ldb, &v, *ino, 0, per_file)),
            )
            .await;
            Ok::<_, BloomFsError>(got)
        })?;
        let ck = fsops::chunk() as u64;
        let now = chunkstore::now_ms();
        let mut urls: std::collections::HashMap<Vec<u8>, cs::Presigned> = std::collections::HashMap::new();
        let mut files = Vec::with_capacity(plans.len());
        let mut nseg = 0u64;
        for (ino, p) in q.inos.iter().zip(plans) {
            let (size, first, last, rows) = match p {
                Ok(x) => x,
                Err(BloomFsError::Errno(c)) => {
                    blockstats::count_plan_file(&format!("errno_{c}"));
                    files.push(FilePlan {
                        ino: *ino,
                        status: c as u32,
                        ..Default::default()
                    });
                    continue;
                }
                Err(e) => return Err(status_of(e)),
            };
            if first > last {
                blockstats::count_plan_file("ok");
                files.push(FilePlan {
                    ino: *ino,
                    size,
                    next_offset: size,
                    eof: true,
                    ..Default::default()
                });
                continue;
            }
            let (specs, next, eof) = cs::plan_segments(&rows, first, last, ck, size, inline_left);
            let mut segments = Vec::with_capacity(specs.len());
            for sp in specs {
                let kind = match sp.kind {
                    cs::SegKind::Inline(b) => {
                        inline_left = inline_left.saturating_sub(b.len());
                        Some(segment::Kind::InlineData(b))
                    }
                    cs::SegKind::Hole => None,
                    cs::SegKind::Remote {
                        sha256,
                        obj_len,
                        obj_off,
                        crcs,
                    } => {
                        let Some(key) = cs::object_key(&vol, &sha256) else {
                            return Err(status_of(BloomFsError::Internal(
                                "a pointer chunk carries a malformed object hash".into(),
                            )));
                        };
                        let p = urls
                            .entry(sha256.clone())
                            .or_insert_with(|| {
                                chunkstore::count_presigned("GET");
                                store.presign("GET", &key, None, pol.url_ttl_s, now)
                            })
                            .clone();
                        Some(segment::Kind::Remote(Remote {
                            sha256,
                            obj_len,
                            obj_off,
                            url: p.url,
                            method: p.method,
                            headers: p
                                .headers
                                .into_iter()
                                .map(|(name, value)| Header { name, value })
                                .collect(),
                            expires_unix_ms: p.expires_unix_ms,
                            chunk_crc32c: crcs,
                        }))
                    }
                };
                segments.push(Segment {
                    offset: sp.offset,
                    len: sp.len,
                    kind,
                });
            }
            nseg += segments.len() as u64;
            blockstats::count_plan_file("ok");
            files.push(FilePlan {
                ino: *ino,
                status: 0,
                size,
                segments,
                next_offset: next,
                eof,
            });
        }
        blockstats::count_plan_segments(nseg);
        Ok(Response::new(ReadPlanManyResp { files }))
    }
    async fn read_plan(&self, r: Request<ReadPlanReq>) -> Result<Response<ReadPlanResp>, Status> {
        use bloom_fs_core::chunkstore as cs;
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let (Some(store), Some(pol)) = (cs::chunk_store(), CHUNK_POLICY.get().cloned()) else {
            return Err(Status::unimplemented("the chunk store is off"));
        };
        let vol = match sid.split_once('|') {
            Some((a, _)) if !a.is_empty() => a.to_string(),
            _ => self.default_volume.clone(),
        };
        if q.len > (64 << 20) {
            return Err(status_of(BloomFsError::Invalid(
                "ReadPlan window is at most 64 MiB".into(),
            )));
        }
        let (ino, off, len) = (q.ino as i64, q.offset, q.len);
        let (size, first, last, rows) = rtx!(self, sid, [], |ldb, v| fsops::read_plan_rows(&ldb, &v, ino, off, len)
            .await)?;
        let ck = fsops::chunk() as u64;
        // a window that starts at or past the end of the file: nothing to plan, the file is done (never a next_offset BEHIND the request: a client loop must terminate)
        if first > last {
            return Ok(Response::new(ReadPlanResp {
                segments: vec![],
                next_offset: off.max(size.min(off)),
                eof: true,
            }));
        }
        let (specs, next, eof) = cs::plan_segments(&rows, first, last, ck, size, 4 << 20);
        let now = chunkstore::now_ms();
        let mut urls: std::collections::HashMap<Vec<u8>, cs::Presigned> = std::collections::HashMap::new();
        let mut segments = Vec::with_capacity(specs.len());
        for sp in specs {
            let kind = match sp.kind {
                cs::SegKind::Inline(b) => Some(segment::Kind::InlineData(b)),
                cs::SegKind::Hole => None,
                cs::SegKind::Remote {
                    sha256,
                    obj_len,
                    obj_off,
                    crcs,
                } => {
                    let Some(key) = cs::object_key(&vol, &sha256) else {
                        return Err(status_of(BloomFsError::Internal(
                            "a pointer chunk carries a malformed object hash".into(),
                        )));
                    };
                    let p = urls
                        .entry(sha256.clone())
                        .or_insert_with(|| {
                            chunkstore::count_presigned("GET");
                            store.presign("GET", &key, None, pol.url_ttl_s, now)
                        })
                        .clone();
                    Some(segment::Kind::Remote(Remote {
                        sha256,
                        obj_len,
                        obj_off,
                        url: p.url,
                        method: p.method,
                        headers: p
                            .headers
                            .into_iter()
                            .map(|(name, value)| Header { name, value })
                            .collect(),
                        expires_unix_ms: p.expires_unix_ms,
                        chunk_crc32c: crcs,
                    }))
                }
            };
            segments.push(Segment {
                offset: sp.offset,
                len: sp.len,
                kind,
            });
        }
        Ok(Response::new(ReadPlanResp {
            segments,
            next_offset: next,
            eof,
        }))
    }
    async fn reserve_inos(&self, r: Request<ReserveInosReq>) -> Result<Response<ReserveInosResp>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let (vol, sess) = match sid.split_once('|') {
            Some((a, b)) => (
                if a.is_empty() {
                    self.default_volume.clone()
                } else {
                    a.to_string()
                },
                b.to_string(),
            ),
            None => (self.default_volume.clone(), sid.clone()),
        };
        check_sess(&sess)?;
        authlayer::check_access(&vol, &metrics::METHOD.try_with(|m| m.clone()).unwrap_or_default())?;
        self.ensure_volume(&vol).await?;
        if !fsops::writable(&sess) {
            return Err(status_of(BloomFsError::Errno(30)));
        }
        let count = i64::from(if q.count == 0 { 256 } else { q.count.min(4096) });
        let first = fsops::reserve_inos(&vol, count).await.map_err(status_of)?;
        Ok(Response::new(ReserveInosResp {
            first: first as u64,
            count: count as u32,
        }))
    }
    async fn batch(&self, r: Request<BatchReq>) -> Result<Response<BatchResp>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        if q.ops.is_empty() {
            return Err(status_of(BloomFsError::Invalid("a batch holds at least 1 op".into())));
        }
        // over a limit: ResourceExhausted + x-errno 27, nothing applied (x-outcome not-applied): the client splits
        if q.ops.len() > batch_max_ops() {
            return Err(status_of_m(
                BloomFsError::TooLarge(format!(
                    "a batch holds at most {} ops, got {}",
                    batch_max_ops(),
                    q.ops.len()
                )),
                "Batch",
            ));
        }
        let payload: usize = q
            .ops
            .iter()
            .map(|o| match &o.op {
                Some(batch_op::Op::Create(c)) => c.data.len() + c.name.len() + c.symlink.len(),
                Some(batch_op::Op::Write(w)) => w.data.len(),
                Some(batch_op::Op::Unlink(n) | batch_op::Op::Rmdir(n)) => n.name.len(),
                Some(batch_op::Op::Rename(m)) => m.old_name.len() + m.new_name.len(),
                Some(batch_op::Op::Link(l)) => l.new_name.len(),
                _ => 0,
            })
            .sum();
        {
            let data_bytes: usize = q
                .ops
                .iter()
                .map(|o| match &o.op {
                    Some(batch_op::Op::Create(c)) => c.data.len(),
                    Some(batch_op::Op::Write(w)) => w.data.len(),
                    _ => 0,
                })
                .sum();
            self.refuse_data_on_block_volume(&sid, data_bytes)?;
        }
        if payload > batch_max_payload() {
            return Err(status_of_m(
                BloomFsError::TooLarge(format!("batch payload {payload} bytes exceeds {}", batch_max_payload())),
                "Batch",
            ));
        }
        // hash of the encoded operations (FNV-1a over the protobuf bytes): a resend of a consumed seq with other operations is refused
        let ops_hash = fsops::ops_hash_of(&q.ops.iter().map(prost::Message::encode_to_vec).collect::<Vec<_>>());
        let ops = Arc::new(
            q.ops
                .into_iter()
                .enumerate()
                .map(|(i, o)| batch_op_of(o).map_err(|e| status_of(BloomFsError::Invalid(format!("op {i}: {e}")))))
                .collect::<Result<Vec<_>, _>>()?,
        );
        if q.client_id.len() > 64 {
            return Err(status_of(BloomFsError::Invalid("client_id over 64 bytes".into())));
        }
        let (seq, fence) = (q.batch_seq, q.fence);
        let ctx = q.ctx.clone();
        let cid = self.bound(&q.client_id)?;
        let t_batch = std::time::Instant::now();
        let mut reclaimed = false;
        let res = loop {
            let r = tx!(self, sid, true, [ops, cid, ops_hash], |ldb, v| {
                let base = if sid.is_empty() { "main" } else { &sid };
                let key = if cid.is_empty() {
                    base.to_string()
                } else {
                    format!("{base}#{cid}")
                };
                let guard = fsops::batch_adds_bytes(&ops);
                let qm = if guard {
                    Some(fsops::quota_begin_v(&ldb, &v.vol).await?)
                } else {
                    None
                };
                let out = fsops::batch(&mut ldb, &v, &key, seq, fence, &ops, ops_hash).await?;
                if let Some(qm) = &qm {
                    fsops::quota_end(&ldb, qm, fsops::batch_growth_bound(&ops)).await?;
                }
                Ok::<_, BloomFsError>(out)
            });
            if let Err(st) = &r
                && !reclaimed
                && is_quota_status(st)
                && self.reclaim_for_quota(&sid).await
            {
                reclaimed = true;
                continue;
            }
            break r;
        };
        if let Err(st) = &res
            && st.metadata().get("x-batch-slow").is_some()
        {
            let (v, s) = ctx_ids(&ctx);
            warn_slow_batch(
                &v,
                &s,
                ops.len(),
                payload,
                st,
                t_batch.elapsed().as_millis(),
                metrics::permit_wait_ms(),
            );
        }
        if trace_on() {
            let (v, s) = ctx_ids(&ctx);
            let (replayed, failed) = match &res {
                Ok(o) => (o.replayed, None),
                Err(e) => (false, Some(st_info(e))),
            };
            tracing::info!(target: "bloom_trace", "batch vol={v} session={s} batch_seq={seq} fence={fence} ops={} replayed={} result={}{}", ops.len(), if replayed { "yes" } else { "no" }, res_str(&res),
                failed.and_then(|f| f.1).map_or(String::new(), |i| format!(" x-failed-op={i}")));
            for (i, o) in ops.iter().enumerate() {
                let (kind, parent, name, ino) = op_desc(o);
                let (rino, r) = match &res {
                    Ok(out) => (
                        out.results.get(i).and_then(|a| a.as_ref()).map(|a| a.ino),
                        if out.replayed {
                            "ok(replayed,not executed)".to_string()
                        } else {
                            "ok".to_string()
                        },
                    ),
                    Err(e) => {
                        let (en, fi) = st_info(e);
                        (
                            None,
                            match fi {
                                Some(f) if f == i => format!("errno={en} FAILED"),
                                Some(f) if i < f => "not committed (batch aborted)".into(),
                                Some(_) => "not run".into(),
                                None => format!("errno={en} batch-level"),
                            },
                        )
                    }
                };
                tracing::info!(target: "bloom_trace", "batch-op vol={v} session={s} batch_seq={seq} index={i} kind={kind} parent={parent} name={name:?} ino={} result_ino={} result={r}", ino, rino.map_or("-".into(), |x| x.to_string()));
            }
        }
        metrics::batch_elapsed(t_batch.elapsed());
        let out = res?;
        if !out.replayed {
            for o in ops.iter() {
                metrics::batch_op(op_desc(o).0);
            }
        }
        Ok(Response::new(BatchResp {
            replayed: out.replayed,
            results: out
                .results
                .iter()
                .map(|i| OpResult {
                    attr: i.as_ref().map(to_attr),
                })
                .collect(),
        }))
    }
    async fn hold(&self, r: Request<GetAttrReq>) -> Result<Response<Empty>, Status> {
        self.auth(&r)?;
        Ok(Response::new(Empty {}))
    }
    // ---------------- cross-mount locks (see core/src/locks.rs) ----------------
    async fn renew_lease(&self, r: Request<RenewLeaseReq>) -> Result<Response<RenewLeaseResp>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let cid = self.bound(&q.client_id)?;
        let mut lost_any = false;
        let out = loop {
            let res = ltx!(self, sid, [cid], |ldb, _b| locks::renew_lease(&mut ldb, &cid).await);
            match res {
                Ok(o) if o.pending => {
                    lost_any = true;
                }
                Ok(o) => break o,
                Err(e) => {
                    locks::note_call(4, 3);
                    return Err(e);
                }
            }
        };
        locks::note_call(4, 0);
        if trace_on() {
            let (v, s) = ctx_ids(&q.ctx);
            tracing::info!(target: "bloom_trace", "lock-renew vol={v} branch={s} client={} epoch={} lost={}", q.client_id, out.epoch, out.lost || lost_any);
        }
        Ok(Response::new(RenewLeaseResp {
            ttl_s: out.ttl_s as u32,
            lease_epoch: out.epoch,
            lost: out.lost || lost_any,
        }))
    }
    async fn set_lock(&self, r: Request<SetLockReq>) -> Result<Response<SetLockResp>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let cid = self.bound(&q.client_id)?;
        let (ino, epoch, owner, cls, t, s0, e0, pid) = (
            q.ino as i64,
            q.lease_epoch,
            q.owner,
            q.cls as i64,
            q.r#type as u8,
            q.start,
            q.end,
            q.pid,
        );
        let res = ltx!(self, sid, [cid], |ldb, b| {
            locks::set_lock(&mut ldb, &b, ino, &cid, epoch, owner, cls, t, s0, e0, pid).await
        });
        let tn = ["unlock", "read", "write"].get(t as usize).copied().unwrap_or("?");
        let (rc, outcome) = match &res {
            Ok(o) if o.granted => (0, "granted".to_string()),
            Ok(o) => (
                1,
                format!(
                    "conflict(by client={} [{},{}] {})",
                    o.conflict.as_ref().map_or("?", |h| h.client_id.as_str()),
                    o.conflict.as_ref().map_or(0, |h| h.rng.start),
                    o.conflict.as_ref().map_or(0, |h| h.rng.end),
                    o.conflict
                        .as_ref()
                        .map_or("?", |h| if h.rng.t == locks::T_WRITE { "write" } else { "read" })
                ),
            ),
            Err(e) => (
                if e.code() == tonic::Code::FailedPrecondition {
                    2
                } else {
                    3
                },
                format!("error {}", e.message()),
            ),
        };
        locks::note_call(0, rc);
        if trace_on() {
            let (v, s) = ctx_ids(&q.ctx);
            tracing::info!(target: "bloom_trace", "lock vol={v} branch={s} ino={ino} client={cid} owner={owner} cls={} type={tn} [{s0},{e0}] -> {outcome}", if cls == 1 { "flock" } else { "posix" });
        }
        let o = res?;
        Ok(Response::new(SetLockResp {
            granted: o.granted,
            conflict: o.conflict.map(|h| holder_info(&h)),
        }))
    }
    async fn get_lock(&self, r: Request<GetLockReq>) -> Result<Response<GetLockResp>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let cid = self.bound(&q.client_id)?;
        let (ino, epoch, owner, cls, t, s0, e0) = (
            q.ino as i64,
            q.lease_epoch,
            q.owner,
            q.cls as i64,
            q.r#type as u8,
            q.start,
            q.end,
        );
        let res = ltx!(@existing self, sid, [cid], |ldb, b| locks::get_lock(&mut ldb, &b, ino, &cid, epoch, owner, cls, t, s0, e0).await);
        locks::note_call(
            1,
            match &res {
                Ok(Some(_)) => 1,
                Ok(None) => 0,
                Err(e) if e.code() == tonic::Code::FailedPrecondition => 2,
                Err(_) => 3,
            },
        );
        if trace_on() {
            let (v, s) = ctx_ids(&q.ctx);
            tracing::info!(target: "bloom_trace", "lock-get vol={v} branch={s} ino={ino} client={cid} owner={owner} [{s0},{e0}] -> {}", match &res { Ok(Some(h)) => format!("conflict(by client={} [{},{}])", h.client_id, h.rng.start, h.rng.end), Ok(None) => "none".into(), Err(e) => format!("error {}", e.message()) });
        }
        let h = res?;
        Ok(Response::new(GetLockResp {
            lock: Some(h.map_or(
                LockInfo {
                    r#type: 0,
                    start: 0,
                    end: 0,
                    pid: 0,
                    client_id: String::new(),
                },
                |h| holder_info(&h),
            )),
        }))
    }
    async fn release_owner(&self, r: Request<ReleaseOwnerReq>) -> Result<Response<Empty>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let cid = self.bound(&q.client_id)?;
        let (ino, owner) = (q.ino as i64, q.owner);
        let cls = if q.all_classes { None } else { Some(q.cls as i64) };
        let res =
            ltx!(@existing self, sid, [cid], |ldb, b| locks::release_owner(&mut ldb, &b, &cid, owner, ino, cls).await);
        locks::note_call(2, if res.is_ok() { 0 } else { 3 });
        if trace_on() {
            let (v, s) = ctx_ids(&q.ctx);
            tracing::info!(target: "bloom_trace", "lock-release-owner vol={v} branch={s} ino={ino} client={cid} owner={owner} -> {}", match &res { Ok(n) => format!("{n} row(s)"), Err(e) => format!("error {}", e.message()) });
        }
        res?;
        Ok(Response::new(Empty {}))
    }
    async fn release_client(&self, r: Request<ReleaseClientReq>) -> Result<Response<Empty>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let cid = self.bound(&q.client_id)?;
        let mut total = 0;
        loop {
            let res = ltx!(@existing self, sid, [cid], |ldb, _b| locks::release_client_page(&mut ldb, &cid, 500).await);
            match res {
                Ok((n, more)) => {
                    total += n;
                    if !more {
                        break;
                    }
                }
                Err(e) => {
                    locks::note_call(3, 3);
                    return Err(e);
                }
            }
        }
        let res = ltx!(@existing self, sid, [cid], |ldb, _b| locks::end_lease(&mut ldb, &cid).await);
        locks::note_call(3, if res.is_ok() { 0 } else { 3 });
        if trace_on() {
            let (v, s) = ctx_ids(&q.ctx);
            tracing::info!(target: "bloom_trace", "lock-release-client vol={v} branch={s} client={cid} -> {total} row(s)");
        }
        res?;
        Ok(Response::new(Empty {}))
    }
    async fn release(&self, r: Request<GetAttrReq>) -> Result<Response<Empty>, Status> {
        self.auth(&r)?;
        Ok(Response::new(Empty {}))
    }
    async fn get_xattr(&self, r: Request<XattrReq>) -> Result<Response<XattrResp>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let c = q.ctx.clone().and_then(|c| c.caller).unwrap_or_default();
        let val = rtx!(self, sid, [q, c], |ldb, v| fsops::get_xattr(
            &ldb,
            &v,
            q.ino as i64,
            &q.name,
            i64::from(c.uid)
        )
        .await)?;
        let len = u32::try_from(val.len()).unwrap_or(u32::MAX);
        if q.size == 0 {
            return Ok(Response::new(XattrResp {
                value: vec![],
                value_len: len,
            }));
        } // size probe
        if val.len() > q.size as usize {
            return Err(status_of(BloomFsError::Errno(34)));
        } // ERANGE
        Ok(Response::new(XattrResp {
            value: val,
            value_len: len,
        }))
    }
    async fn set_xattr(&self, r: Request<XattrReq>) -> Result<Response<Empty>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let c = q.ctx.clone().and_then(|c| c.caller).unwrap_or_default();
        tx!(self, sid, true, [q, c], |ldb, v| {
            let qm = fsops::quota_begin_v(&ldb, &v.vol).await?;
            fsops::set_xattr(&mut ldb, &v, q.ino as i64, &q.name, &q.value, q.flags, i64::from(c.uid)).await?;
            fsops::quota_end(&ldb, &qm, (q.value.len() + q.name.len() + 512) as u64).await?;
            Ok::<(), BloomFsError>(())
        })?;
        Ok(Response::new(Empty {}))
    }
    async fn list_xattr(&self, r: Request<GetAttrReq>) -> Result<Response<ListXattrResp>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let c = q.ctx.clone().and_then(|c| c.caller).unwrap_or_default();
        let names = rtx!(self, sid, [q, c], |ldb, v| fsops::list_xattr(
            &ldb,
            &v,
            q.ino as i64,
            i64::from(c.uid)
        )
        .await)?;
        let total = names.iter().map(|n| n.len() as u32 + 1).sum();
        Ok(Response::new(ListXattrResp {
            names,
            total_bytes: total,
        }))
    }
    async fn remove_xattr(&self, r: Request<XattrReq>) -> Result<Response<Empty>, Status> {
        self.auth(&r)?;
        let q = r.into_inner();
        let sid = sid_of(&q.ctx);
        let c = q.ctx.clone().and_then(|c| c.caller).unwrap_or_default();
        tx!(self, sid, true, [q, c], |ldb, v| fsops::remove_xattr(
            &mut ldb,
            &v,
            q.ino as i64,
            &q.name,
            i64::from(c.uid)
        )
        .await)?;
        Ok(Response::new(Empty {}))
    }
}

/// The DSN without its password, for messages: `password=...` (key/value form) and `user:password@` (URL form) become `***`.
fn redact_dsn(dsn: &str) -> String {
    if let Some((scheme, rest)) = dsn.split_once("://") {
        if let Some((cred, host)) = rest.split_once('@')
            && let Some((user, _)) = cred.split_once(':')
        {
            return format!("{scheme}://{user}:***@{host}");
        }
        return dsn.to_string();
    }
    dsn.split_whitespace()
        .map(|kv| {
            if kv.to_ascii_lowercase().starts_with("password=") {
                "password=***".to_string()
            } else {
                kv.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}
/// Everything this process remembers about a deleted volume goes: a new volume with the same name must not see the old one's inode block,
/// layer parents or summaries, commit graph, merge markers, verified objects or diff candidates (its layer and inode numbers start again).
fn forget_volume(vol: &str) {
    blockstats::forget(vol);
    fsops::forget_volume(vol);
    layersum::forget_volume(vol);
    core_merge::forget_volume(vol);
    OUTSTANDING.lock_unpoisoned().remove(vol);
    VERIFIED.lock_unpoisoned().retain(|(v, _, _), _| v != vol);
    diff_cand_cache().lock_unpoisoned().retain(|(v, _), _| v != vol);
}
/// A volume id as the server accepts it (see `Svc::ensure_volume`).
fn check_volume_id(vol: &str) -> Result<(), Status> {
    if vol.is_empty() || vol.len() > 64 || !vol.chars().all(|c| c.is_ascii_alphanumeric() || c == '-') {
        return Err(Status::invalid_argument("bad volume id"));
    }
    Ok(())
}
fn admin_err(e: bloom_fs_store::RecordError) -> Status {
    status_of(BloomFsError::from(e))
}
/// The quota of a registered volume: the catalog limit and the usage the quota compares (record storage + object-store bytes), folded first.
async fn quota_info(fleet: &Fleet, vol: &str) -> Result<QuotaInfo, Status> {
    let be = fleet.backend();
    if !be.catalog().exists(vol).await.map_err(admin_err)? {
        return Err(no_such_volume());
    }
    let limit = be.catalog().quota(vol).await.map_err(admin_err)?;
    be.fold_now(vol).await.map_err(admin_err)?;
    let (record_bytes, records, external_bytes) = be
        .run(vol, |s| async move {
            let st = s.record_global_statistics().await.map_err(BloomFsError::from)?;
            let ext = fsops::ext_bytes(&s).await?;
            Ok::<_, BloomFsError>((st.storage, st.count, ext))
        })
        .await
        .map_err(status_of)?;
    Ok(QuotaInfo {
        volume: vol.to_string(),
        limit_bytes: limit.unwrap_or(0),
        record_bytes,
        records,
        external_bytes,
        usage_bytes: record_bytes + external_bytes,
        nominal_bytes: limit.map_or(0, |l| fsops::nominal_quota(l, fsops::quota_reserve())),
    })
}

async fn svc_ready(svc: &Svc, vol: &str) -> Result<(), Box<dyn std::error::Error>> {
    svc.ensure_volume(vol).await.map_err(|e| e.to_string())?;
    Ok(())
}

/// The record quota of a NEW volume: 2 GiB unless BLOOMD_VOLUME_QUOTA_BYTES (> 0) overrides it. Existing volumes are not touched.
fn volume_quota() -> u64 {
    static Q: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *Q.get_or_init(|| {
        env("BLOOMD_VOLUME_QUOTA_BYTES", "0")
            .parse::<u64>()
            .ok()
            .filter(|q| *q > 0)
            .unwrap_or(2 << 30)
    })
}

/// Sets the volume up for this process. `create`: a name the catalog does not know is registered (born at BLOOMD_PG_BORN_GENERATION, default quota) and initialized;
/// without it only a registered volume is opened and Ok(false) means "no such volume" (nothing registered, no schema created).
async fn provision(fleet: &Fleet, addon: &str, create: bool) -> Result<bool, BloomFsError> {
    let be = fleet.backend();
    let (generation, new_volume) = if create {
        let known = be.catalog().exists(addon).await?;
        // registers the volume in the catalog (born at BLOOMD_PG_BORN_GENERATION) and runs its next transactions at its stored model generation
        (be.provision(addon).await?, !known)
    } else {
        match be.open_existing(addon).await? {
            Some(g) => (g, false),
            None => return Ok(false),
        }
    };
    if new_volume {
        be.catalog().set_quota(addon, Some(volume_quota())).await?;
        tracing::info!(vol = addon, generation, "volume provisioned");
    } else {
        tracing::debug!(vol = addon, generation, "volume already provisioned");
    }
    let db = fleet.db(addon);
    let t_prov = std::time::Instant::now();
    // counter repair: a volume whose `ino` counter is missing (or BLOOMD_REPAIR_COUNTERS=1) is scanned PAGE BY PAGE, one transaction per page (never one whole-volume scan)
    let present = db
        .run(|ldb| async move { fsops::ino_counter_present(&ldb).await })
        .await?;
    if !present || env("BLOOMD_REPAIR_COUNTERS", "") == "1" {
        let (mut cursor, mut floor, mut pages) = (None, 1i64, 0u32);
        loop {
            let (c2, f2) = (cursor, floor);
            let (mx, next) = db
                .run(move |ldb| async move { fsops::inode_scan_page(&ldb, c2, 5_000).await })
                .await?;
            floor = f2.max(mx);
            pages += 1;
            match next {
                Some(n) => cursor = Some(n),
                None => break,
            }
        }
        db.run(move |mut ldb| async move { fsops::raise_ino_counter(&mut ldb, floor).await })
            .await?;
        tracing::info!(vol = addon, floor, pages, "ino counter repaired (paged scan)");
    }
    db.run(|mut ldb| async move { fsops::init_volume(&mut ldb).await })
        .await?;
    // block marker: read it; a server whose policy covers the volume writes it (once, never removed)
    let marked = db
        .run(|ldb| async move { fsops::block_marker_present(&ldb).await })
        .await?;
    if marked {
        blockstats::mark_known(addon);
    } else if blockstats::env_policy_covers(addon) {
        db.run(|mut ldb| async move { fsops::set_block_marker(&mut ldb).await })
            .await?;
        blockstats::mark_known(addon);
        tracing::info!(vol = addon, "block volume marker written");
    }
    metrics::provision_seconds(addon, t_prov.elapsed().as_secs_f64());
    // TEST KNOB BLOOMD_CHUNK_AUTO_ENABLE=1: a volume born below model generation 2 moves to it at once (it is empty: the indexes are exact from the start)
    if new_volume && env("BLOOMD_CHUNK_AUTO_ENABLE", "") == "1" {
        let g = be
            .bump_generation(addon, bloom_fs_core::model::CHUNKS_GENERATION)
            .await?;
        tracing::info!(
            vol = addon,
            generation = g,
            "chunk store: volume enabled at model generation 2 (BLOOMD_CHUNK_AUTO_ENABLE)"
        );
    }
    Ok(true)
}

/// Layer summaries (see `layersum`): after a view resolved, build in the background the summaries of its frozen layers that have none yet (at most 2 builds at a time).
fn kick_summaries(fleet: &Arc<Fleet>, sem: &Arc<tokio::sync::Semaphore>, v: &fsops::View) {
    if !layersum::enabled() {
        return;
    }
    let todo = layersum::claim_missing(v, 2);
    if todo.is_empty() {
        return;
    }
    let (fleet, vol, sem) = (fleet.clone(), v.vol.clone(), sem.clone());
    tokio::spawn(async move {
        for layer in todo {
            let Ok(_permit) = sem.acquire().await else { return };
            // 3 s per build, no retry inside it: a saturated database must not hold the 2 build slots for 10 s each
            let r = match tokio::time::timeout(std::time::Duration::from_secs(3), build_summary(&fleet, &vol, layer))
                .await
            {
                Ok(r) => r,
                Err(_) => Err("timed out after 3 s".to_string()),
            };
            match r {
                Ok(Some(s)) => {
                    tracing::debug!(%vol, layer, entries = s.size(), "layer summary built");
                    layersum::install(&vol, layer, s);
                }
                Ok(None) => {
                    tracing::debug!(%vol, layer, "layer too big to summarize: always read");
                    layersum::build_too_big(&vol, layer);
                }
                Err(e) => {
                    layersum::build_failed(&vol, layer);
                    tracing::warn!(%vol, layer, "layer summary failed (reads probe every layer meanwhile; retried later; 3 failures in a row pause the builds): {e}");
                }
            }
        }
    });
}

/// Scans a FROZEN layer (inodes, then dirents) in pages of 3000 rows, one read transaction per page; None when it holds more than MAX_ROWS_PER_LAYER rows.
async fn build_summary(fleet: &Arc<Fleet>, vol: &str, layer: i64) -> Result<Option<layersum::LayerSummary>, String> {
    // test hook only (never set in a deployment): builds fail during the first N seconds of the process, to prove the breaker and the recovery
    if let Ok(n) = std::env::var("BLOOMD_TEST_SUMMARY_FAIL_FOR_S")
        && let Ok(n) = n.parse::<u64>()
    {
        static T0: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
        if T0.get_or_init(std::time::Instant::now).elapsed().as_secs() < n {
            return Err("injected failure (BLOOMD_TEST_SUMMARY_FAIL_FOR_S)".into());
        }
    }
    let db = fleet.db(vol);
    let layers = Arc::new(vec![(layer, true), (layer, false)]);
    let mut s = layersum::LayerSummary::default();
    let mut rows = 0usize;
    for i in 0..2usize {
        let mut after = None;
        loop {
            let (ls, af) = (layers.clone(), after.clone());
            let (d, n, next) = db
                .run(move |ldb| {
                    let (ls, af) = (ls.clone(), af.clone());
                    async move { core_merge::scan_page(&ldb, &ls, i, &af).await }
                })
                .await
                .map_err(|e: BloomFsError| e.to_string())?;
            rows += d.len() + n.len();
            if rows > layersum::MAX_ROWS_PER_LAYER {
                return Ok(None);
            }
            for (p, name) in d {
                s.dparents.insert(p);
                s.dkeys.insert(layersum::dkey(p, &name));
            }
            s.inos.extend(n);
            match next {
                Some(k) => after = Some(k),
                None => break,
            }
        }
    }
    // inodes with xattr rows in this layer (one more scan, bounded by the same row cap)
    let xs = db
        .run(move |ldb| async move { fsops::xattr_inos_of_layer(&ldb, layer, layersum::MAX_ROWS_PER_LAYER + 1).await })
        .await
        .map_err(|e: BloomFsError| e.to_string())?;
    rows += xs.len();
    if rows > layersum::MAX_ROWS_PER_LAYER {
        return Ok(None);
    }
    s.xinos.extend(xs);
    Ok(Some(s))
}

fn env(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

const USAGE: &str = "bloom-server: the bloom file system server (gRPC over TLS; metadata in PostgreSQL, file data in an object store)

usage:
  bloom-server                    serve, configured by environment variables only
  bloom-server --config FILE      serve; the TOML FILE fills in every variable the environment does not set
                                  (the environment wins; also BLOOM_SERVER_CONFIG=FILE)
  bloom-server init [DIR] [--san NAME]... [--dsn DSN] [--listen ADDR] [--ttl 30d] [--force]
                                  write a ready-to-run setup into DIR (default ./bloom-server): CA, server certificate,
                                  token signing key, admin token and bloom.toml; prints the next steps (init --help)
  bloom-server token mint --key KEY.pk8 --kid KID --sub NAME --volume A,B [--mode rw|ro] [--ttl 24h] [--admin]
                                  print an access token signed with the key init wrote (signing.pk8, kid k1);
                                  also token keygen (a new key pair) and token show (what a token allows): token --help
  bloom-server --help

Every setting is an environment variable (LISTEN, BLOOMD_PG_DSN, TLS_CERT, BLOOMD_CHUNK_STORE, ...), documented in
docs/OPERATIONS.md. Config file sections: [server] [database] [tls] [auth] [object_store] [volumes] [features], and [env]
for any other variable; unknown keys are refused, relative paths are relative to the file.";

/// What the command line asks for.
#[derive(Debug, PartialEq, Eq)]
enum Cmd {
    Help,
    Init(Vec<String>),
    Token(Vec<String>),
    Serve { config: Option<std::path::PathBuf> },
}

fn parse_cmd(args: &[String]) -> Result<Cmd, String> {
    match args.first().map(String::as_str) {
        Some("init") => return Ok(Cmd::Init(args[1..].to_vec())),
        Some("token") => return Ok(Cmd::Token(args[1..].to_vec())),
        Some("help") => return Ok(Cmd::Help),
        _ => {}
    }
    let mut config = None;
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "-h" | "--help" => return Ok(Cmd::Help),
            "--config" | "-c" => {
                config = Some(
                    it.next()
                        .filter(|v| !v.is_empty())
                        .ok_or("--config needs a file")?
                        .into(),
                )
            }
            x if x.starts_with("--config=") => {
                let v = &x["--config=".len()..];
                if v.is_empty() {
                    return Err("--config needs a file".into());
                }
                config = Some(v.into());
            }
            x => return Err(format!("unknown argument {x:?}")),
        }
    }
    Ok(Cmd::Serve { config })
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Runs BEFORE any thread exists: the config file sets environment variables (set_var is only sound without other threads),
    // so the tokio runtime is built afterwards.
    let args: Vec<String> = std::env::args().skip(1).collect();
    let config = match parse_cmd(&args) {
        Ok(Cmd::Help) => {
            println!("{USAGE}");
            return Ok(());
        }
        Ok(Cmd::Init(a)) => match init::parse(&a) {
            Ok(None) => {
                println!("{}", init::USAGE);
                return Ok(());
            }
            Ok(Some(o)) => match init::run(&o) {
                Ok(text) => {
                    print!("{text}");
                    return Ok(());
                }
                Err(e) => {
                    eprintln!("bloom-server init: {e}");
                    std::process::exit(1);
                }
            },
            Err(e) => {
                eprintln!("bloom-server init: {e}\n{}", init::USAGE);
                std::process::exit(2);
            }
        },
        Ok(Cmd::Token(a)) => match token::run(&a) {
            Ok(text) => {
                print!("{text}");
                return Ok(());
            }
            Err(token::Error::Usage(e)) => {
                eprintln!("bloom-server token: {e}\n\n{}", token::USAGE);
                std::process::exit(2);
            }
            Err(token::Error::Failed(e)) => {
                eprintln!("bloom-server token: {e}");
                std::process::exit(1);
            }
        },
        Ok(Cmd::Serve { config }) => config.or_else(|| {
            std::env::var_os("BLOOM_SERVER_CONFIG")
                .filter(|v| !v.is_empty())
                .map(Into::into)
        }),
        Err(e) => {
            eprintln!("bloom-server: {e}\n\n{USAGE}");
            std::process::exit(2);
        }
    };
    // SAFETY: single-threaded here (no runtime, no spawned thread yet).
    let loaded = match config {
        Some(p) => match unsafe { config::apply(&p) } {
            Ok(l) => Some(l),
            Err(e) => {
                eprintln!("bloom-server: {e}");
                std::process::exit(2);
            }
        },
        None => None,
    };
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(serve(loaded))
}

async fn serve(loaded: Option<config::Loaded>) -> Result<(), Box<dyn std::error::Error>> {
    // Err = a process-wide provider is already installed: TLS uses that one
    // rustls 0.23.48 deprecates its ring provider (no post-quantum key exchange); moving to aws-lc-rs is a separate decision
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    tracing_subscriber::fmt()
        .with_env_filter(env("RUST_LOG", "info,tokio_postgres=warn"))
        .init();
    if let Some(l) = &loaded {
        l.log();
    }
    let addon = env("BLOOM_FS_VOLUME", "vol-1");
    // PostgreSQL: BLOOMD_PG_DSN (one database per server process; its volumes are schemas of it)
    let backend = backend::Backend::connect(record_metadata()?).await.map_err(|e| {
        format!(
            "cannot reach PostgreSQL ({}): {e}",
            redact_dsn(&env(
                "BLOOMD_PG_DSN",
                "host=127.0.0.1 port=5432 user=postgres dbname=postgres"
            ))
        )
    })?;
    let fleet = Arc::new(Fleet::new(backend));
    // contention fixes, all on by default (BLOOMD_FIX=block,dirtime,dirnlink): inode-number blocks, lazy directory-time index, directory nlink 1
    let fix = env("BLOOMD_FIX", "block,dirtime,dirnlink");
    let (fix_block, fix_dirtime) = (fix.contains("block"), fix.contains("dirtime"));
    fsops::set_block_source(Arc::new(blocks::FleetBlocks { fleet: fleet.clone() }));
    fsops::set_fixes(fix_block, fix_dirtime);
    fsops::set_dir_nlink1(fix.contains("dirnlink"));
    {
        // identity of the binary that answers (metric bloomfs_build_info + one log line): a client or an operator can assert which build sits behind a port
        let path = std::env::args().next().unwrap_or_default();
        let sha = std::fs::read(&path)
            .map(|b| {
                ring::digest::digest(&ring::digest::SHA256, &b)
                    .as_ref()
                    .iter()
                    .take(8)
                    .map(|x| format!("{x:02x}"))
                    .collect::<String>()
            })
            .unwrap_or_else(|_| "unknown".into());
        metrics::set_build_info(&sha, path.rsplit('/').next().unwrap_or(&path));
        tracing::info!(sha256_16 = %sha, exe = %path, version = env!("CARGO_PKG_VERSION"), block_volumes = %env("BLOOMD_BLOCK_VOLUMES", ""), chunk_prefix = %env("BLOOMD_CHUNK_PREFIX", ""), "build identity");
    }
    let _ = fsops::BLOCK_EINVAL_HOOK.set(Box::new(|vol, reason, ino, detail| {
        blockstats::count_einval(reason);
        tracing::warn!(target: "bloom_block_einval", vol, ino, reason, detail, "CommitBlock entry refused EINVAL");
    }));
    let _ = fsops::BLOCK_ENOENT_HOOK.set(Box::new(|vol, reason, ino| { blockstats::count_enoent(reason); tracing::info!(target: "bloom_block_enoent", vol, ino, reason, "CommitBlock entry answered ENOENT (the rest of the block applies)"); }));
    let _ = fsops::QUOTA_REFUSED_HOOK.set(Box::new(metrics::quota_refused_for));
    let _ = fsops::QUOTA_HOOK.set(Box::new(metrics::quota_observe));
    {
        let reserve: u64 = env("BLOOMD_QUOTA_RESERVE_BYTES", "8388608").parse().unwrap_or(8 << 20);
        fsops::set_quota_reserve(reserve);
        tracing::info!(
            reserve_bytes = reserve,
            "quota reserve (writes that add bytes are refused at the limit minus this reserve, so deletions still fit; 0 = off)"
        );
    }
    tracing::info!(
        fix_block,
        fix_dirtime,
        fix_dirnlink = fix.contains("dirnlink"),
        "contention fixes"
    );
    // deferred reclaim of unlinked inodes (orphans): BLOOMD_ORPHAN_TTL_S seconds, default 600, 0 = delete at once.
    // BLOOMD_ORPHAN_MAX_BYTES caps the bytes held (default 8 GiB, 0 = no cap): over it a new orphan is deleted at once.
    let orphan_ttl: u64 = env("BLOOMD_ORPHAN_TTL_S", "600").parse().unwrap_or(600);
    let orphan_max: u64 = env("BLOOMD_ORPHAN_MAX_BYTES", "8589934592")
        .parse()
        .unwrap_or(8_589_934_592);
    fsops::set_orphan_max_bytes(orphan_max);
    // cross-mount lock leases: BLOOMD_LOCK_LEASE_S seconds (default 20), renewed by the client heartbeat
    let lease_s: u64 = env("BLOOMD_LOCK_LEASE_S", "20").parse().unwrap_or(20);
    locks::set_lease_ttl_s(lease_s);
    tracing::info!(lock_lease_s = lease_s, "lock leases");
    // Batch executor: merged (the default) = a run of creates is applied in memory over rows read in one prefetch round, every other op is a barrier replayed one at a time inside the
    // same transaction; naive = replay every op like the plain RPC (BLOOMD_BATCH_EXEC=naive). The merged executor needs the dirtime and dirnlink fixes, else it falls back per batch.
    let sums = env("BLOOMD_LAYER_SUMMARY", "1") != "0";
    layersum::set_enabled(sums);
    layersum::set_failure_policy(
        env("BLOOMD_LAYER_SUMMARY_RETRY_S", "300").parse().unwrap_or(300),
        env("BLOOMD_LAYER_SUMMARY_BREAKER_S", "60").parse().unwrap_or(60),
    );
    tracing::info!(layer_summary = sums, "layer summaries");
    let exec = env("BLOOMD_BATCH_EXEC", "merged");
    fsops::set_batch_merged(exec == "merged");
    // BLOOMD_BATCH_BUDGET_MS (default 3000, 0 = off): a batch still running after the budget is abandoned before the commit (x-batch-slow); BLOOMD_BATCH_OPEN_LIMIT_MS (default 1500): a slower transaction open means an overloaded database
    let batch_budget: u64 = env("BLOOMD_BATCH_BUDGET_MS", "3000").parse().unwrap_or(3000);
    fsops::set_attempt_getter(|| ATTEMPT.try_with(|a| *a).ok());
    fsops::set_batch_budget(
        batch_budget,
        env("BLOOMD_BATCH_OPEN_LIMIT_MS", "1500").parse().unwrap_or(1500),
        env("BLOOMD_TEST_BATCH_DELAY_MS", "0").parse().unwrap_or(0),
        env("BLOOMD_TEST_OPEN_DELAY_MS", "0").parse().unwrap_or(0),
    );
    let _ = fsops::TEST_SLEEPER.set(|ms| Box::pin(tokio::time::sleep(std::time::Duration::from_millis(ms))));
    tracing::info!(batch_budget_ms = batch_budget, "batch time budget");
    tracing::info!(batch_exec = %exec, "batch executor");
    fsops::set_orphan_ttl_s(orphan_ttl);
    // BLOOMD_XATTR=1: extended attributes are served (default off: every xattr call answers ENOTSUP). Roll out like tags (readers first): every server that can serve the volume must run a build that knows the Xattr record BEFORE it is enabled.
    let xattr_on = env("BLOOMD_XATTR", "0") == "1";
    fsops::set_xattr_enabled(xattr_on);
    tracing::info!(xattr = xattr_on, "extended attributes");
    fsops::set_trace(trace_on());
    tracing::info!(
        orphan_ttl_s = orphan_ttl,
        orphan_max_bytes = orphan_max,
        "orphan retention"
    );
    let svc = Svc {
        writes: Arc::new(tokio::sync::Semaphore::new(
            env("BLOOMD_WRITE_CONCURRENCY", "256").parse().unwrap_or(256),
        )),
        default_volume: addon.clone(),
        ready: Default::default(),
        sum_sem: Arc::new(tokio::sync::Semaphore::new(2)),
        fleet: fleet.clone(),
    };
    // Authentication (docs/ARCHITECTURE.md "Auth", docs/OPERATIONS.md "Users"). Signed tokens (`bloom2.`) are verified against the PUBLIC keys of BLOOMD_TOKEN_PUBKEYS_FILE (kid + key per line,
    // re-read on SIGHUP); the static token (TOKEN_FILE) is accepted while BLOOMD_STATIC_TOKEN=on (default; switch to off once every client carries signed tokens).
    let static_on = env("BLOOMD_STATIC_TOKEN", "on") != "off";
    let keys_file = env("BLOOMD_TOKEN_PUBKEYS_FILE", "");
    let keys = if keys_file.is_empty() {
        auth::KeySet::default()
    } else {
        auth::KeySet::parse(&std::fs::read_to_string(&keys_file)?)?
    };
    let static_token = if static_on {
        let t = std::fs::read_to_string(env("TOKEN_FILE", "/etc/bloom-fs/token"))?
            .trim()
            .to_string();
        if t.is_empty() {
            return Err("TOKEN_FILE is empty: refusing to start without a token".into());
        }
        if t.starts_with(auth::PREFIX) {
            return Err("the static token must not start with the signed-token prefix bloom2.".into());
        }
        Some(t)
    } else {
        None
    };
    if static_token.is_none() && keys.is_empty() {
        return Err(
            "BLOOMD_STATIC_TOKEN=off needs BLOOMD_TOKEN_PUBKEYS_FILE with at least one key: nobody could authenticate"
                .into(),
        );
    }
    tracing::info!(static_token = static_on, signed_keys = keys.len(), "authentication");
    let auth_state = Arc::new(authlayer::AuthState {
        keys: std::sync::RwLock::new(Arc::new(keys)),
        static_token,
    });
    if !keys_file.is_empty() {
        let (st, file) = (auth_state.clone(), keys_file.clone());
        tokio::spawn(async move {
            let Ok(mut hup) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()) else {
                return;
            };
            while hup.recv().await.is_some() {
                match std::fs::read_to_string(&file)
                    .map_err(|e| e.to_string())
                    .and_then(|t| auth::KeySet::parse(&t))
                {
                    Ok(k) => {
                        tracing::info!(keys = k.len(), "token public keys reloaded");
                        *st.keys.write_unpoisoned() = Arc::new(k);
                    }
                    Err(e) => tracing::warn!("token public keys NOT reloaded (the previous set stays): {e}"),
                }
            }
        });
    }

    let default_volume = addon.clone();
    svc_ready(&svc, &default_volume).await?;
    if orphan_ttl > 0 {
        tokio::spawn(sweeper(fleet.clone(), svc.ready.clone(), orphan_ttl));
    }
    tokio::spawn(lock_sweeper(fleet.clone(), svc.ready.clone()));
    // BLOOMD_PLAINTEXT=1: plaintext on a loopback address only; =any: on any address (a container whose port is published on loopback, or behind a TLS-terminating proxy)
    let plain_mode = env("BLOOMD_PLAINTEXT", "");
    let plaintext = plain_mode == "1" || plain_mode == "any";
    let (cert, key) = if plaintext {
        (vec![], vec![])
    } else {
        (
            std::fs::read(env("TLS_CERT", "/etc/bloom-fs/tls.crt"))?,
            std::fs::read(env("TLS_KEY", "/etc/bloom-fs/tls.key"))?,
        )
    };
    let addr: std::net::SocketAddr = env("LISTEN", "0.0.0.0:8443").parse()?;
    if plaintext && plain_mode != "any" && !addr.ip().is_loopback() {
        return Err(format!("BLOOMD_PLAINTEXT=1 refused: {addr} is not a loopback address (plain gRPC would carry the bearer token in the clear); BLOOMD_PLAINTEXT=any allows it when the port is reachable only locally or through a TLS proxy").into());
    }
    if plaintext && plain_mode == "any" && !addr.ip().is_loopback() {
        tracing::warn!(%addr, "plaintext gRPC on a non-loopback address (BLOOMD_PLAINTEXT=any): tokens travel in the clear unless the port is only reachable locally or through a TLS proxy");
    }
    let maddr: std::net::SocketAddr = env("METRICS_LISTEN", "0.0.0.0:9090").parse()?;
    // chunk store (BLOOMD_CHUNK_STORE=off|mem|dir|s3, default off): the core gets the store, the stand-in listener starts for mem/dir
    if let Some(c) = chunkstore::configure() {
        bloom_fs_core::chunkstore::set_chunk_store(c.store.clone());
        let _ = CHUNK_POLICY.set(c.policy.clone());
        if let Some((st, addr)) = c.standin {
            tokio::spawn(async move {
                if let Err(e) = chunkstore::serve_standin(addr, st).await {
                    tracing::error!("chunk store stand-in listener: {e}");
                }
            });
        }
        tracing::info!(
            store = c.store.name(),
            url_ttl_s = c.policy.url_ttl_s,
            "chunk store enabled"
        );
        if env("BLOOMD_CHUNK_SPILL_ALL", "") == "1" {
            bloom_fs_core::chunkstore::set_spill_all(true);
            tracing::warn!(
                "BLOOMD_CHUNK_SPILL_ALL=1 (TEST KNOB): every chunk written on a generation-2 volume becomes a pointer chunk"
            );
        }
        if env("BLOOMD_REPACK", "") == "1" {
            let (f, st) = (fleet.clone(), c.store.clone());
            let rc = repack::config_from_env();
            tokio::spawn(async move {
                repack::run(f, st, rc).await;
            });
        }
        if env("BLOOMD_SPILLER", "") == "1" {
            let (f, st) = (fleet.clone(), c.store.clone());
            let sc = spiller::config_from_env();
            tokio::spawn(async move {
                spiller::run(f, st, sc).await;
            });
        }
        if env("BLOOMD_GC_SCHEDULER", "") == "1" {
            let (f, st, sc) = (fleet.clone(), c.store.clone(), scheduler::config_from_env());
            tokio::spawn(async move {
                scheduler::run(f, st, sc).await;
            });
        }
        if env("BLOOMD_CHUNK_SELFTEST", "") == "1" {
            let st = c.store.clone();
            tokio::spawn(async move {
                chunkstore::selftest(st).await;
            });
        }
    } else {
        tracing::info!("chunk store off");
    }
    std::sync::LazyLock::force(&metrics::METRICS);
    tokio::spawn(async move {
        if let Err(e) = metrics::serve(maddr).await {
            tracing::error!("metrics server: {e}");
        }
    });
    tracing::info!(%addr, %maddr, "serving");
    // SIGTERM (systemd, docker stop, Kubernetes) drains like Ctrl-C
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(|e| format!("cannot install the SIGTERM handler: {e}"))?;
    let mut builder = if plaintext {
        Server::builder()
    } else {
        Server::builder().tls_config(ServerTlsConfig::new().identity(Identity::from_pem(cert, key)))?
    };
    // Server-side limits. BLOOMD_REQUEST_TIMEOUT_S (default 300, 0 = off): a request that runs longer is answered DEADLINE_EXCEEDED (a merge runs in a detached task, so
    // it still completes); BLOOMD_CONN_CONCURRENCY (default 512, 0 = off): requests in flight per connection (the FUSE client multiplexes everything of one mount over one connection).
    let req_timeout: u64 = env("BLOOMD_REQUEST_TIMEOUT_S", "300").parse().unwrap_or(300);
    let conn_conc: usize = env("BLOOMD_CONN_CONCURRENCY", "512").parse().unwrap_or(512);
    if req_timeout > 0 {
        builder = builder.timeout(std::time::Duration::from_secs(req_timeout));
    }
    if conn_conc > 0 {
        builder = builder.concurrency_limit_per_connection(conn_conc);
    }
    tracing::info!(
        req_timeout_s = req_timeout,
        conn_concurrency = conn_conc,
        "server limits"
    );
    builder
        .layer(metrics::TimingLayer)
        // authentication runs BEFORE the request body is decoded (an unauthenticated peer cannot make the server allocate an 8 MiB message); handlers also check the scoped caller
        .layer(authlayer::AuthLayer(auth_state))
        .http2_keepalive_interval(Some(std::time::Duration::from_secs(30)))
        .add_service(BloomFsServer::new(svc).max_decoding_message_size((8 << 20) + (64 << 10)))
        .serve_with_shutdown(addr, async move {
            tokio::select! { _ = term.recv() => {}, _ = tokio::signal::ctrl_c() => {} }
            tracing::info!("shutdown requested: draining");
        }).await?;
    // detached write tasks (a client may have cancelled its RPC after the commit started): let them finish
    let t0 = std::time::Instant::now();
    while INFLIGHT.load(std::sync::atomic::Ordering::SeqCst) > 0 && t0.elapsed() < std::time::Duration::from_secs(15) {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    tracing::info!(inflight = INFLIGHT.load(std::sync::atomic::Ordering::SeqCst), "stopped");
    Ok(())
}

/// Lock lease sweeper: every `lease/2` seconds, per served volume, removes the lock rows of clients whose lease expired (small slices,
/// a pause between them) and refreshes the lock gauges. Correctness never depends on it: an expired holder does not block anybody.
async fn lock_sweeper(fleet: Arc<Fleet>, ready: Arc<std::sync::Mutex<std::collections::HashSet<String>>>) {
    loop {
        tokio::time::sleep(std::time::Duration::from_secs((locks::lease_ttl_s() / 2).clamp(1, 10))).await;
        let vols: Vec<String> = ready.lock_unpoisoned().iter().cloned().collect();
        // every ~60 s: pick up block markers another server wrote after this process provisioned the volume
        {
            static CYCLE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            if CYCLE
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                .is_multiple_of(6)
            {
                for vol in &vols {
                    if blockstats::is_block_volume(vol) {
                        continue;
                    }
                    let db = fleet.db(vol);
                    if let Ok(true) = db
                        .run(|ldb| async move { fsops::block_marker_present(&ldb).await })
                        .await
                    {
                        blockstats::mark_known(vol);
                        tracing::info!(vol = %vol, "block volume marker picked up");
                    }
                }
            }
        }
        let (mut held, mut active) = (0u64, 0u64);
        for vol in vols {
            let db = fleet.db(&vol);
            let mut after: Option<String> = None;
            let mut removed = 0usize;
            loop {
                let a2 = after.clone();
                let page = match db
                    .run(move |ldb| {
                        let a2 = a2.clone();
                        async move { locks::lease_page(&ldb, a2, 100).await }
                    })
                    .await
                {
                    Ok(p) => p,
                    Err(e) => {
                        tracing::warn!(%vol, "lock sweep scan: {e}");
                        break;
                    }
                };
                let now = locks::now_ms();
                for l in page.iter().filter(|l| l.expires_ms <= now) {
                    loop {
                        let c = l.client_id.clone();
                        match db
                            .run(move |mut ldb| {
                                let c = c.clone();
                                async move { locks::reap_expired_client(&mut ldb, &c, 200).await }
                            })
                            .await
                        {
                            Ok((n, more)) => {
                                removed += n;
                                if !more {
                                    break;
                                }
                                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                            }
                            Err(e) => {
                                tracing::debug!(%vol, client = %l.client_id, "lock sweep skipped: {e}");
                                break;
                            }
                        }
                    }
                }
                match page.last() {
                    Some(l) if page.len() >= 100 => after = Some(l.client_id.clone()),
                    _ => break,
                }
            }
            if let Ok((n, a)) = db.run(|ldb| async move { locks::census(&ldb).await }).await {
                held += n;
                active += a;
            }
            if removed > 0 {
                tracing::info!(%vol, removed, "lock lease sweep: rows of expired clients removed");
            }
        }
        locks::set_census(held, active);
    }
}

/// Background orphan sweeper: every `ttl/5` seconds (1..10) walks the orphans of each served volume page by page (read-only, 200 rows),
/// and deletes the expired ones, `PAR` at a time, each in its own small transaction (serializable re-check, skipped on conflict).
/// At most `SWEEP_PER_PASS` deletions per volume and pass (a pause between waves), so a big backlog never starves the foreground.
/// A pass that scanned every volume completely also resets the process totals (orphan count and bytes) to the exact values.
/// One orphan sweep of ONE volume: reaps the orphans noted before `cutoff` (ns since the epoch). Returns (orphans left, bytes left, orphans reaped, bytes reaped, complete).
/// Shared by the periodic sweeper (cutoff = now - TTL) and by the reclaim-on-demand of a write refused by the quota (cutoff = now - grace).
async fn sweep_volume(fleet: &Arc<Fleet>, vol: &str, cutoff: i64) -> (i64, i64, usize, i64, bool) {
    const SWEEP_PER_PASS: usize = 4000;
    const PAR: usize = 8;
    let vol = vol.to_string();
    let mut complete = true;
    let db = fleet.db(&vol);
    let (mut cursor, mut done, mut skipped) = (None, 0usize, 0usize);
    let (mut vn, mut vb, mut vdone_bytes) = (0i64, 0i64, 0i64);
    let t0 = std::time::Instant::now();
    'pages: loop {
        let page = db
            .run(move |ldb| async move { fsops::orphan_page(&ldb, cursor, cutoff, 200).await })
            .await;
        let page = match page {
            Ok(p) => p,
            Err(e) => {
                tracing::warn!(%vol, "orphan sweep scan: {e}");
                complete = false;
                break;
            }
        };
        vn += page.count;
        vb += page.bytes;
        for wave in page.cands.chunks(PAR) {
            if done >= SWEEP_PER_PASS {
                complete = false;
                break 'pages;
            }
            let results = futures::future::join_all(wave.iter().map(|o| {
                let (o2, v3) = (o.clone(), vol.clone());
                let db2 = db;
                async move {
                    loop {
                        let (v4, o4) = (v3.clone(), o2.clone());
                        match db2
                            .run(move |mut ldb| {
                                let (v3, o3) = (v4.clone(), o4.clone());
                                async move { fsops::orphan_reap(&mut ldb, &v3, &o3, cutoff).await }
                            })
                            .await
                        {
                            Ok(fsops::Reap::Partial) => {}
                            Ok(fsops::Reap::Done(sz)) => break Ok(Some(sz)),
                            Ok(fsops::Reap::Gone) => break Ok(None),
                            Err(e) => break Err(e),
                        }
                    }
                }
            }))
            .await;
            for (o, r) in wave.iter().zip(results) {
                match r {
                    Ok(Some(sz)) => {
                        done += 1;
                        vdone_bytes += sz;
                        fsops::orphan_note_reaped(sz);
                        if trace_on() {
                            tracing::info!(target: "bloom_trace", "orphan-sweep vol={vol} layer={} ino={} age_s={}", o.layer, o.ino, (fsops::now_ns() - o.since_ns) / 1_000_000_000);
                        }
                    }
                    Ok(None) => {}
                    Err(e) => {
                        skipped += 1;
                        tracing::debug!(%vol, ino = o.ino, "orphan sweep skipped: {e}");
                    }
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        match page.next {
            Some(n) => cursor = Some(n),
            None => break,
        }
    }
    if done > 0 || skipped > 0 {
        tracing::info!(%vol, deleted = done, skipped, bytes = vdone_bytes, ms = t0.elapsed().as_millis() as u64, "orphan sweep");
    }
    (
        vn - i64::try_from(done).unwrap_or(0),
        vb - vdone_bytes,
        done,
        vdone_bytes,
        complete,
    )
}

async fn sweeper(fleet: Arc<Fleet>, ready: Arc<std::sync::Mutex<std::collections::HashSet<String>>>, ttl_s: u64) {
    let every = std::time::Duration::from_secs((ttl_s / 5).clamp(1, 10));
    loop {
        tokio::time::sleep(every).await;
        let vols: Vec<String> = ready.lock_unpoisoned().iter().cloned().collect();
        let (mut tot_n, mut tot_b, mut complete) = (0i64, 0i64, true);
        for vol in vols {
            let cutoff = fsops::now_ns() - i64::try_from(ttl_s).unwrap_or(i64::MAX).saturating_mul(1_000_000_000);
            let (n, b, _, _, c) = sweep_volume(&fleet, &vol, cutoff).await;
            tot_n += n;
            tot_b += b;
            if !c {
                complete = false;
            }
        }
        if complete {
            fsops::orphan_set_totals(tot_n, tot_b);
        }
    }
}

#[cfg(test)]
mod cmd_tests {
    use super::*;
    fn cmd(s: &str) -> Result<Cmd, String> {
        parse_cmd(&s.split_whitespace().map(str::to_string).collect::<Vec<_>>())
    }
    #[test]
    fn command_line() {
        assert_eq!(
            cmd(""),
            Ok(Cmd::Serve { config: None }),
            "no argument = serve, configured by the environment only"
        );
        assert_eq!(
            cmd("--config /etc/b.toml"),
            Ok(Cmd::Serve {
                config: Some("/etc/b.toml".into())
            })
        );
        assert_eq!(
            cmd("--config=b.toml"),
            Ok(Cmd::Serve {
                config: Some("b.toml".into())
            })
        );
        assert_eq!(
            cmd("-c b.toml"),
            Ok(Cmd::Serve {
                config: Some("b.toml".into())
            })
        );
        for h in ["--help", "-h", "help", "--config x --help"] {
            assert_eq!(cmd(h), Ok(Cmd::Help), "{h}");
        }
        assert_eq!(
            cmd("init /srv/b --force"),
            Ok(Cmd::Init(vec!["/srv/b".into(), "--force".into()]))
        );
        assert_eq!(
            cmd("token mint --sub alice"),
            Ok(Cmd::Token(vec!["mint".into(), "--sub".into(), "alice".into()]))
        );
        assert!(cmd("--config").is_err() && cmd("--config=").is_err());
        assert!(cmd("--confg b.toml").unwrap_err().contains("--confg"));
        assert!(
            USAGE.contains("docs/OPERATIONS.md")
                && USAGE.contains("init")
                && USAGE.contains("token mint")
                && USAGE.contains("--config")
        );
    }
}

#[cfg(test)]
mod status_tests {
    use super::*;
    /// A PostgreSQL failure with the given SQLSTATE.
    fn pg(code: &str) -> BloomFsError {
        BloomFsError::from(bloom_fs_store::RecordError::Pg {
            code: code.into(),
            message: "test".into(),
        })
    }

    fn flags(e: BloomFsError, method: &str) -> (tonic::Code, bool, Option<String>) {
        let s = status_of_m(e, method);
        let retry = s.metadata().get("x-retryable").is_some_and(|v| v.as_bytes() == b"1");
        (
            s.code(),
            retry,
            s.metadata()
                .get("x-errno")
                .and_then(|v| v.to_str().ok())
                .map(String::from),
        )
    }

    /// A missing writer schema is permanent too (EIO 5, Internal), nothing applied, never x-retryable: never Unavailable + retryable (a client would retry it forever).
    #[test]
    fn a_missing_writer_schema_is_permanent_eio() {
        let e = BloomFsError::from(bloom_fs_store::RecordError::Codec(
            bloom_fs_store::CodecError::SchemaNotExists("addd77ca".into()),
        ));
        for method in [
            "ReadDir",
            "Lookup",
            "Write",
            "Batch",
            "Create",
            "GetAttr",
            "WriteBlocks",
        ] {
            let s = status_of_m(
                BloomFsError::from(bloom_fs_store::RecordError::Codec(
                    bloom_fs_store::CodecError::SchemaNotExists("addd77ca".into()),
                )),
                method,
            );
            assert_eq!(s.code(), tonic::Code::Internal, "{method}");
            assert_eq!(s.metadata().get("x-errno").unwrap(), "5", "{method}");
            assert!(
                s.metadata().get("x-retryable").is_none(),
                "{method}: a permanent data problem is never retryable"
            );
            assert_eq!(s.metadata().get("x-outcome").unwrap(), "not-applied", "{method}");
            assert!(s.message().contains("addd77ca"), "{method}");
        }
        assert_eq!(e.schema_missing().as_deref(), Some("addd77ca"));
    }
    /// The volume quota refusal is permanent (EDQUOT 122), nothing applied, never x-retryable, whatever the method.
    #[test]
    fn dsn_passwords_are_masked() {
        assert_eq!(
            super::redact_dsn("host=db user=bloom password=s3cret dbname=t"),
            "host=db user=bloom password=*** dbname=t"
        );
        assert_eq!(
            super::redact_dsn("postgres://bloom:s3cret@db:5432/t"),
            "postgres://bloom:***@db:5432/t"
        );
        assert_eq!(super::redact_dsn("host=db user=bloom"), "host=db user=bloom");
    }
    #[test]
    fn quota_exceeded_is_permanent_edquot() {
        for method in ["Write", "Batch", "Create", "SetAttr", "WriteBlocks"] {
            let e = BloomFsError::from(bloom_fs_store::RecordError::QuotaExceeded {
                consumed: 2_153_232_468,
                limit: 2_147_483_648,
            });
            let s = status_of_m(e, method);
            assert_eq!(s.code(), tonic::Code::ResourceExhausted, "{method}");
            assert_eq!(
                s.metadata().get("x-errno").and_then(|v| v.to_str().ok()),
                Some("122"),
                "{method}"
            );
            assert!(
                s.metadata().get("x-retryable").is_none(),
                "{method}: a quota refusal must not be retried"
            );
            assert_eq!(
                s.metadata().get("x-outcome").and_then(|v| v.to_str().ok()),
                Some("not-applied"),
                "{method}"
            );
            assert!(s.message().contains("disk quota exceeded"), "{}", s.message());
            assert!(is_quota_status(&s));
        }
        // a plain retryable store error is NOT taken for a quota refusal
        let s = status_of_m(pg("40001"), "Write");
        assert!(!is_quota_status(&s) && s.metadata().get("x-retryable").is_some());
    }

    /// SQLSTATE -> (status, retryable) for every method, typed (never from the error text): serialization failures, deadlocks, lost connections and server shutdowns are
    /// Unavailable + x-retryable; only the class 54 limits (program limit exceeded) are permanent ResourceExhausted (errno 27).
    #[test]
    fn sqlstates_map_to_status_and_retry_flag() {
        for method in [
            "GetAttr",
            "Write",
            "Merge",
            "Diff",
            "CreateBranch",
            "Commit",
            "ListBranches",
            "Provision",
        ] {
            for code in ["40001", "40P01", "08000", "08006", "57P01", "53300", "57014", "58000"] {
                let (c, r, _) = flags(pg(code), method);
                assert_eq!((c, r), (tonic::Code::Unavailable, true), "SQLSTATE {code} on {method}");
            }
            for code in ["54000", "54001", "54011", "54023"] {
                let (c, r, errno) = flags(pg(code), method);
                assert_eq!(
                    (c, r, errno.as_deref()),
                    (tonic::Code::ResourceExhausted, false, Some("27")),
                    "SQLSTATE {code} on {method}"
                );
            }
        }
    }

    fn outcome(e: BloomFsError) -> String {
        status_of_m(e, "Batch")
            .metadata()
            .get("x-outcome")
            .unwrap()
            .to_str()
            .unwrap()
            .to_string()
    }

    #[test]
    fn batch_slow_and_overloaded_statuses_and_outcomes() {
        let s = status_of_m(
            BloomFsError::BatchSlow {
                fit_ops: 120,
                elapsed_ms: 3400,
                ops_done: 512,
                budget_ms: 3000,
                open_ms: 40,
            },
            "Batch",
        );
        assert_eq!(s.code(), tonic::Code::ResourceExhausted);
        let md = s.metadata();
        assert_eq!(md.get("x-batch-slow").unwrap(), "1");
        assert_eq!(md.get("x-batch-fit-ops").unwrap(), "120");
        assert!(
            md.get("x-retryable").is_none(),
            "the client must split, not retry as is"
        );
        assert_eq!(md.get("x-outcome").unwrap(), "not-applied");
        let (c, r, _) = flags(BloomFsError::Overloaded("slow open".into()), "Batch");
        assert_eq!((c, r), (tonic::Code::Unavailable, true));
        assert_eq!(outcome(BloomFsError::Overloaded("slow open".into())), "not-applied");
    }

    #[test]
    fn batch_limit_is_resource_exhausted_27_not_applied() {
        let s = status_of_m(
            BloomFsError::TooLarge("a batch holds at most 50 ops, got 600".into()),
            "Batch",
        );
        assert_eq!(s.code(), tonic::Code::ResourceExhausted);
        assert_eq!(s.metadata().get("x-errno").unwrap(), "27");
        assert_eq!(s.metadata().get("x-outcome").unwrap(), "not-applied");
        assert!(s.metadata().get("x-retryable").is_none());
    }

    #[test]
    fn injected_ns_failure_has_the_wire_format_of_an_exhausted_conflict() {
        let s = status_of_m(pg("40001"), "Create");
        assert_eq!(
            (
                s.code(),
                s.metadata().get("x-errno").unwrap().to_str().unwrap(),
                s.metadata().get("x-retryable").unwrap().to_str().unwrap(),
                s.metadata().get("x-outcome").unwrap().to_str().unwrap()
            ),
            (tonic::Code::Unavailable, "5", "1", "not-applied")
        );
    }

    #[test]
    fn x_outcome_is_on_every_status_built_here() {
        // a statement or serialization failure happens before the COMMIT answers: nothing applied; a COMMIT without an answer may have been applied
        for (c, want) in [
            ("40001", "not-applied"),
            ("40P01", "not-applied"),
            ("23505", "not-applied"),
            ("54000", "not-applied"),
            ("08000", "not-applied"),
        ] {
            assert_eq!(outcome(pg(c)), want, "{c}");
        }
        assert_eq!(
            outcome(BloomFsError::from(bloom_fs_store::RecordError::CommitUnknown(
                "connection closed".into()
            ))),
            "unknown"
        );
        for e in [
            BloomFsError::Errno(17),
            BloomFsError::Invalid("x".into()),
            BloomFsError::Busy("x".into()),
            BloomFsError::TooLarge("x".into()),
            BloomFsError::Stale("x".into()),
            BloomFsError::LeaseLost("x".into()),
        ] {
            assert_eq!(outcome(e), "not-applied");
        }
        assert_eq!(outcome(BloomFsError::Internal("x".into())), "unknown");
    }

    #[test]
    fn domain_errors_map_to_their_status() {
        assert_eq!(flags(BloomFsError::Errno(2), "Lookup").0, tonic::Code::NotFound);
        assert_eq!(
            flags(BloomFsError::Invalid("x".into()), "Write"),
            (tonic::Code::InvalidArgument, false, Some("22".into()))
        );
        assert_eq!(
            flags(BloomFsError::Busy("x".into()), "Write"),
            (tonic::Code::Unavailable, true, Some("11".into()))
        );
        assert_eq!(
            flags(BloomFsError::Internal("x".into()), "Write"),
            (tonic::Code::Internal, false, Some("5".into()))
        );
        assert_eq!(
            flags(BloomFsError::TooLarge("x".into()), "Merge").0,
            tonic::Code::ResourceExhausted
        );
    }
}

#[cfg(test)]
mod volume_tests {
    use super::*;
    fn is_no_such(s: &Status) -> bool {
        s.code() == tonic::Code::NotFound
            && s.message() == "no such volume"
            && s.metadata().get("x-errno").is_some_and(|v| v == "2")
    }

    /// The answer of a read-only RPC on an unknown volume: NotFound "no such volume", x-errno 2 (ENOENT), nothing applied, never retryable.
    #[test]
    fn no_such_volume_is_not_found_enoent_not_applied() {
        let s = no_such_volume();
        assert!(is_no_such(&s));
        assert_eq!(s.metadata().get("x-outcome").unwrap(), "not-applied");
        assert!(s.metadata().get("x-retryable").is_none());
    }
    /// DeleteBranch's two EPERM refusals carry `x-reason`: `protected` for the default branch (by name or as the empty name), `unmerged` otherwise.
    #[test]
    fn delete_branch_refusals_are_told_apart() {
        assert_eq!(
            (
                delete_refusal_reason("main"),
                delete_refusal_reason(""),
                delete_refusal_reason(fsops::DEFAULT_BRANCH)
            ),
            ("protected", "protected", "protected")
        );
        assert_eq!(
            (delete_refusal_reason("feature"), delete_refusal_reason("mainline")),
            ("unmerged", "unmerged")
        );
    }
    /// Only a caller that may write, asking for a writable session on a branch, creates a volume when a mount starts (ChunkStoreInfo, OpenSession WRITABLE).
    #[test]
    fn only_a_writable_caller_on_a_writable_session_creates_at_open() {
        assert!(creates_on_open(true, true, "") && creates_on_open(true, true, "feature"));
        assert!(!creates_on_open(false, true, ""), "a read-only token never creates");
        assert!(!creates_on_open(true, false, ""), "OpenSession READ_ONLY never creates");
        assert!(!creates_on_open(true, true, "c12"), "a commit session is read-only");
    }

    async fn call<F: std::future::Future>(who: &auth::Caller, method: &str, f: F) -> F::Output {
        authlayer::scope(who.clone(), metrics::METHOD.scope(method.to_string(), f)).await
    }
    fn ctx(vol: &str) -> Option<Ctx> {
        Some(Ctx {
            volume: vol.to_string(),
            session_id: String::new(),
            caller: None,
        })
    }
    async fn registered(be: &backend::Backend, vol: &str) -> (bool, bool) {
        let schema = be
            .catalog()
            .client()
            .await
            .unwrap()
            .query_opt(
                "SELECT 1 FROM pg_namespace WHERE nspname = $1",
                &[&bloom_fs_store::schema_of(vol)],
            )
            .await
            .unwrap()
            .is_some();
        (be.catalog().exists(vol).await.unwrap(), schema)
    }

    /// Against a real PostgreSQL (BLOOMD_TEST_PG_URL): every read-only RPC on an unknown volume answers "no such volume" and creates NOTHING (no catalog row, no schema);
    /// a writable OpenSession and ChunkStoreInfo (what starts a mount) create it; a registered volume is opened by a read in a process that never saw it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn read_rpcs_never_create_a_volume_writes_and_mount_start_do() {
        let Some(dsn) = std::env::var("BLOOMD_TEST_PG_URL").ok() else {
            eprintln!("SKIPPED: BLOOMD_TEST_PG_URL is not set (needs a PostgreSQL, see docs/TESTING.md)");
            return;
        };
        let be = backend::Backend::open(&dsn, record_metadata().unwrap(), backend::Limits::from_env())
            .await
            .unwrap();
        let svc = |be: &Arc<backend::Backend>| Svc {
            fleet: Arc::new(Fleet::new(be.clone())),
            writes: Arc::new(tokio::sync::Semaphore::new(16)),
            default_volume: "vol-1".into(),
            ready: Default::default(),
            sum_sem: Arc::new(tokio::sync::Semaphore::new(2)),
        };
        let s = svc(&be);
        let (v, v2) = (
            format!("noread-{}", std::process::id()),
            format!("nomount-{}", std::process::id()),
        );
        for x in [&v, &v2] {
            let _ = be.drop_volume(x).await;
        }
        let op = auth::Caller::static_operator();
        let ro = auth::Caller {
            sub: "reader".into(),
            vols: vec!["*".into()],
            write: false,
            admin: false,
            static_token: false,
        };
        let c = || ctx(&v);
        let mut answers: Vec<(&str, Result<(), Status>)> = vec![
            (
                "ListBranches",
                call(
                    &op,
                    "ListBranches",
                    s.list_branches(Request::new(ListBranchesReq { ctx: c() })),
                )
                .await
                .map(|_| ()),
            ),
            (
                "ListTags",
                call(&op, "ListTags", s.list_tags(Request::new(ListTagsReq { ctx: c() })))
                    .await
                    .map(|_| ()),
            ),
            (
                "ResolveRef",
                call(
                    &op,
                    "ResolveRef",
                    s.resolve_ref(Request::new(ResolveRefReq {
                        ctx: c(),
                        r#ref: "main".into(),
                    })),
                )
                .await
                .map(|_| ()),
            ),
            (
                "GcStatus",
                call(&op, "GcStatus", s.gc_status(Request::new(GcStatusReq { ctx: c() })))
                    .await
                    .map(|_| ()),
            ),
            (
                "Diff",
                call(
                    &op,
                    "Diff",
                    s.diff(Request::new(DiffReq {
                        ctx: c(),
                        ref_a: "main".into(),
                        ref_b: "main".into(),
                        ..Default::default()
                    })),
                )
                .await
                .map(|_| ()),
            ),
            (
                "GetQuota",
                call(
                    &op,
                    "GetQuota",
                    s.get_quota(Request::new(GetQuotaReq { volume: v.clone() })),
                )
                .await
                .map(|_| ()),
            ),
            (
                "Lookup",
                call(
                    &op,
                    "Lookup",
                    s.lookup(Request::new(LookupReq {
                        ctx: c(),
                        parent: 1,
                        name: "x".into(),
                    })),
                )
                .await
                .map(|_| ()),
            ),
            (
                "GetAttr",
                call(
                    &op,
                    "GetAttr",
                    s.get_attr(Request::new(GetAttrReq { ctx: c(), ino: 1 })),
                )
                .await
                .map(|_| ()),
            ),
            (
                "ReadDir",
                call(
                    &op,
                    "ReadDir",
                    s.read_dir(Request::new(ReadDirReq {
                        ctx: c(),
                        ino: 1,
                        limit: 10,
                        ..Default::default()
                    })),
                )
                .await
                .map(|_| ()),
            ),
            (
                "Read",
                call(
                    &op,
                    "Read",
                    s.read(Request::new(ReadReq {
                        ctx: c(),
                        ino: 1,
                        offset: 0,
                        len: 10,
                    })),
                )
                .await
                .map(|_| ()),
            ),
            (
                "OpenSession READ_ONLY",
                call(
                    &op,
                    "OpenSession",
                    s.open_session(Request::new(OpenSessionReq {
                        ctx: c(),
                        r#ref: "main".into(),
                        ..Default::default()
                    })),
                )
                .await
                .map(|_| ()),
            ),
            (
                "OpenSession WRITABLE, read-only token",
                call(
                    &ro,
                    "OpenSession",
                    s.open_session(Request::new(OpenSessionReq {
                        ctx: c(),
                        r#ref: "main".into(),
                        mode: SessionMode::Writable as i32,
                        ..Default::default()
                    })),
                )
                .await
                .map(|_| ()),
            ),
            (
                "ChunkStoreInfo, read-only token",
                call(
                    &ro,
                    "ChunkStoreInfo",
                    s.chunk_store_info(Request::new(ChunkStoreInfoReq { ctx: c() })),
                )
                .await
                .map(|_| ()),
            ),
            (
                "Merge",
                call(
                    &op,
                    "Merge",
                    s.merge(Request::new(MergeReq {
                        ctx: c(),
                        source: "a".into(),
                        target: "b".into(),
                        ..Default::default()
                    })),
                )
                .await
                .map(|_| ()),
            ),
            (
                "GetLock",
                call(
                    &op,
                    "GetLock",
                    s.get_lock(Request::new(GetLockReq {
                        ctx: c(),
                        ino: 1,
                        ..Default::default()
                    })),
                )
                .await
                .map(|_| ()),
            ),
        ];
        for (name, r) in answers.drain(..) {
            assert!(r.as_ref().is_err_and(is_no_such), "{name} on an unknown volume: {r:?}");
        }
        assert_eq!(
            registered(&be, &v).await,
            (false, false),
            "no catalog row, no schema after the reads"
        );
        // a writable OpenSession creates the volume; the reads work from then on
        call(
            &op,
            "OpenSession",
            s.open_session(Request::new(OpenSessionReq {
                ctx: c(),
                r#ref: "main".into(),
                mode: SessionMode::Writable as i32,
                ..Default::default()
            })),
        )
        .await
        .expect("writable OpenSession creates the volume");
        assert_eq!(registered(&be, &v).await, (true, true));
        let bs = call(
            &op,
            "ListBranches",
            s.list_branches(Request::new(ListBranchesReq { ctx: c() })),
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(
            bs.branches.iter().map(|b| b.name.as_str()).collect::<Vec<_>>(),
            ["main"]
        );
        // ChunkStoreInfo (the first call of a mount) creates a volume for a writable caller
        assert_eq!(registered(&be, &v2).await, (false, false));
        call(
            &op,
            "ChunkStoreInfo",
            s.chunk_store_info(Request::new(ChunkStoreInfoReq { ctx: ctx(&v2) })),
        )
        .await
        .expect("ChunkStoreInfo creates the volume of a mount");
        assert_eq!(registered(&be, &v2).await, (true, true));
        // another process (nothing opened yet) serves reads on the registered volume
        let s2 = svc(&be);
        call(
            &op,
            "GetAttr",
            s2.get_attr(Request::new(GetAttrReq { ctx: ctx(&v), ino: 1 })),
        )
        .await
        .expect("a registered volume is opened by a read");
        // deleted: reads answer "no such volume" again and do not bring it back
        be.drop_volume(&v).await.unwrap();
        let r = call(
            &op,
            "ListBranches",
            svc(&be).list_branches(Request::new(ListBranchesReq { ctx: c() })),
        )
        .await;
        assert!(r.as_ref().is_err_and(is_no_such), "{r:?}");
        assert_eq!(registered(&be, &v).await, (false, false));
        be.drop_volume(&v2).await.unwrap();
    }
}
