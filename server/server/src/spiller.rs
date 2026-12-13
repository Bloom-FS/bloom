//! Write-behind SPILLER (BLOOMD_SPILLER=1): writers ack once the data is durable INLINE in PostgreSQL; this background task later moves cold inline chunk runs to the chunk store
//! (one content addressed object per run, `<volume>/<sha256>`) and replaces the inline rows by pointer rows in ONE conditional transaction. The slow PUTs of an object store (2 to 12 s for a few
//! percent of PUTs on the S3-compatible store measured) therefore never sit in a writer's path; they only show as spill lag, which is bounded by the residency marks (backpressure on Write/WriteBlocks).
//! Safety, independent of the election (which only avoids duplicate PUT work): an object is referenced ONLY by the commit transaction, which re-reads every inline row, compares the bytes with what was
//! uploaded and runs the GC guard (`objgc_guard`); any difference (a writer, a merge, a truncate got there first) abandons the run and the object becomes an ordinary orphan for the object GC (30 min rule).
//! Spilled bytes flow THROUGH THE SERVER in the background (read from PostgreSQL, PUT by this process); reads stay direct (ReadPlan unchanged).
//! Environment: BLOOMD_SPILLER=1 (off by default), BLOOMD_SPILL_APPLY=1 (default: dry-run, only logs `would spill`), BLOOMD_SPILL_ONLY (comma separated volume id prefixes; REQUIRED, an empty list spills nothing),
//! BLOOMD_SPILL_MIN_AGE_S (120: an OPEN layer's file must be idle that long; frozen layers are eligible at once), BLOOMD_SPILL_INTERVAL_S (30), BLOOMD_SPILL_LEASE_S (30), BLOOMD_SPILL_MIN_CHUNKS (9),
//! BLOOMD_SPILL_MAX_CHUNKS (140), BLOOMD_SPILL_MAX_EXTENTS (64 per volume per cycle), BLOOMD_SPILL_CONCURRENCY (8), BLOOMD_SPILL_SOFT_BYTES (512 MiB: above it the age rule is dropped), BLOOMD_SPILL_HARD_BYTES (1 GiB: above it
//! writers are delayed, then refused with RESOURCE_EXHAUSTED; 0 = never), BLOOMD_SPILL_STALL_MS (2000), BLOOMD_SPILL_HEDGE_MS (1500).
use crate::poison::MutexExt;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};
use tonic::metadata::MetadataValue;

use crate::backend::{Fleet, LocalState, ParticipantId};
use bloom_fs_core::chunkstore::{ChunkStore, StoreError, crc32c, hex};
use bloom_fs_core::model::{Chunk, DeadLayer, Inode, Layer, ObjRef};
use bloom_fs_store::{RecordReadMode, Store as _};
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::{Histogram, exponential_buckets};
use prometheus_client::registry::Registry;

use crate::scheduler::{PollEvent, ensure_control, poll_once, store_group};

const ELECTION_PREFIX: &str = "chunk-spill";

#[derive(Clone, Debug)]
pub struct SpillConfig {
    pub interval: Duration,
    pub lease: Duration,
    pub apply: bool,
    pub only: Vec<String>,
    pub min_age_ns: i64,
    pub min_chunks: usize,
    pub max_chunks: usize,
    pub max_extents: usize,
    pub conc: usize,
    pub soft: i64,
    pub hard: i64,
    pub hedge: Duration,
    pub put_timeout: Duration,
    pub min_extent_bytes: usize,
    pub ino: Option<i64>,
}

#[must_use]
pub fn config_from_env() -> SpillConfig {
    let u = |k: &str, d: i64| std::env::var(k).ok().and_then(|v| v.parse::<i64>().ok()).unwrap_or(d);
    let ck = i64::try_from(bloom_fs_core::fsops::chunk()).unwrap_or(30_000).max(1);
    // BLOOMD_SPILL_MIN_EXTENT_BYTES (oracles' name, default 256 kB) wins over BLOOMD_SPILL_MIN_CHUNKS; BLOOMD_SPILL_PARALLEL is the alias of BLOOMD_SPILL_CONCURRENCY
    let min_chunks = std::env::var("BLOOMD_SPILL_MIN_EXTENT_BYTES")
        .ok()
        .and_then(|v| v.parse::<i64>().ok())
        .map_or_else(|| u("BLOOMD_SPILL_MIN_CHUNKS", 9), |b| (b + ck - 1) / ck)
        .max(1);
    let cfg = SpillConfig {
        interval: Duration::from_secs(u("BLOOMD_SPILL_INTERVAL_S", 30).max(1) as u64),
        lease: Duration::from_secs(u("BLOOMD_SPILL_LEASE_S", 30).max(5) as u64),
        apply: std::env::var("BLOOMD_SPILL_APPLY").as_deref() == Ok("1"),
        only: std::env::var("BLOOMD_SPILL_ONLY")
            .unwrap_or_default()
            .split(',')
            .map(|x| x.trim().to_string())
            .filter(|x| !x.is_empty())
            .collect(),
        min_age_ns: u("BLOOMD_SPILL_MIN_AGE_S", 120).max(0) * 1_000_000_000,
        min_chunks: min_chunks as usize,
        min_extent_bytes: (min_chunks * ck) as usize,
        put_timeout: Duration::from_secs(u("BLOOMD_SPILL_PUT_TIMEOUT_S", 20).max(1) as u64),
        ino: std::env::var("BLOOMD_SPILL_INO").ok().and_then(|v| v.parse().ok()),
        max_chunks: u("BLOOMD_SPILL_MAX_CHUNKS", 140).clamp(1, 279) as usize,
        max_extents: u("BLOOMD_SPILL_MAX_EXTENTS", 64).max(1) as usize,
        conc: u("BLOOMD_SPILL_PARALLEL", u("BLOOMD_SPILL_CONCURRENCY", 8)).clamp(1, 64) as usize,
        soft: u("BLOOMD_SPILL_SOFT_BYTES", 512 << 20),
        hard: u("BLOOMD_SPILL_HARD_BYTES", 1 << 30),
        hedge: Duration::from_millis(u("BLOOMD_SPILL_HEDGE_MS", 1500).max(50) as u64),
    };
    HARD.store(cfg.hard, Ordering::Relaxed);
    SOFT.store(cfg.soft, Ordering::Relaxed);
    STALL_MS.store(u("BLOOMD_SPILL_STALL_MS", 2000), Ordering::Relaxed);
    cfg
}

// ------------------------------------------------------------------------------------------------ metrics and backpressure state
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ResultL {
    result: String,
}
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct VolL {
    volume: String,
}
struct Sp {
    extents: Family<ResultL, Counter>,
    bytes: Family<ResultL, Counter>,
    eligible: Family<VolL, Gauge>,
    lag_s: Gauge,
    put_seconds: Histogram,
    resident: Family<VolL, Gauge>,
    resident_total: Gauge,
    leader: Gauge,
    backpressure: Family<ResultL, Counter>,
    lag: Gauge,
    inflight: Gauge,
}
static SP: LazyLock<Sp> = LazyLock::new(|| Sp {
    extents: Family::default(),
    bytes: Family::default(),
    eligible: Family::default(),
    lag_s: Gauge::default(),
    put_seconds: Histogram::new(exponential_buckets(0.05, 2.0, 10)),
    resident: Family::default(),
    resident_total: Gauge::default(),
    leader: Gauge::default(),
    backpressure: Family::default(),
    lag: Gauge::default(),
    inflight: Gauge::default(),
});
static RESIDENT: AtomicI64 = AtomicI64::new(0);
static HARD: AtomicI64 = AtomicI64::new(0);
static SOFT: AtomicI64 = AtomicI64::new(0);
static STALL_MS: AtomicI64 = AtomicI64::new(2000);
static LAG_SINCE: LazyLock<Mutex<HashMap<String, Instant>>> = LazyLock::new(Mutex::default);
static PER_VOL: LazyLock<Mutex<HashMap<String, i64>>> = LazyLock::new(Mutex::default);

pub fn register(r: &mut Registry) {
    r.register("bloomfs_spill_extents", "Spill extents by result (ok, conflict: the rows changed before the commit, skipped_gen1: the volume generation is below 2, put_error, abandoned, would_spill: dry-run)", SP.extents.clone());
    r.register("bloomfs_spill_bytes", "Extent bytes handled by the spiller by result (ok: PUT and committed as pointer rows, conflict, skipped_gen1, put_error, abandoned)", SP.bytes.clone());
    r.register(
        "bloomfs_spill_eligible_bytes",
        "Per volume: bytes the policy would spill now (the last scan; capped per cycle only when applying)",
        SP.eligible.clone(),
    );
    r.register(
        "bloomfs_spill_lag_seconds",
        "Seconds since the spiller last found NOTHING left to spill (0 when idle and caught up)",
        SP.lag_s.clone(),
    );
    r.register(
        "bloomfs_spill_put_seconds",
        "Latency of the spiller's PUT of one extent (hedged, retried): the object-store tail as the server sees it",
        SP.put_seconds.clone(),
    );
    r.register("bloomfs_spill_resident_bytes", "Per volume: inline bytes resident in PostgreSQL (volume statistics), refreshed every spill cycle and decremented per committed extent", SP.resident.clone());
    r.register(
        "bloomfs_spill_resident_total_bytes",
        "Sum of the resident inline bytes of the volumes the spiller looks after (the backpressure input)",
        SP.resident_total.clone(),
    );
    r.register(
        "bloomfs_spill_leader",
        "1 when THIS process holds the chunk-spill lease",
        SP.leader.clone(),
    );
    r.register(
        "bloomfs_spill_backpressure",
        "Writer backpressure events (delayed: resumed after a wait, refused: RESOURCE_EXHAUSTED)",
        SP.backpressure.clone(),
    );
    r.register(
        "bloomfs_spill_lag_extents",
        "Eligible extents found in the last cycle that were not spilled yet (per-cycle cap or dry-run)",
        SP.lag.clone(),
    );
    r.register(
        "bloomfs_spill_inflight",
        "Extents being spilled right now",
        SP.inflight.clone(),
    );
}
fn count(result: &str, n: u64) {
    if n > 0 {
        SP.extents.get_or_create(&ResultL { result: result.into() }).inc_by(n);
    }
}

/// Called by Write and WriteBlocks: above the HARD residency mark the writer waits (up to BLOOMD_SPILL_STALL_MS) for the spiller to catch up, then is refused with RESOURCE_EXHAUSTED (clients retry). A no-op when the spiller is off.
pub async fn backpressure() -> Result<(), tonic::Status> {
    let hard = HARD.load(Ordering::Relaxed);
    if hard <= 0 || RESIDENT.load(Ordering::Relaxed) <= hard {
        return Ok(());
    }
    let (t0, stall) = (
        Instant::now(),
        Duration::from_millis(u64::try_from(STALL_MS.load(Ordering::Relaxed)).unwrap_or(2000)),
    );
    while t0.elapsed() < stall {
        tokio::time::sleep(Duration::from_millis(50)).await;
        if RESIDENT.load(Ordering::Relaxed) <= hard / 10 * 9 {
            SP.backpressure
                .get_or_create(&ResultL {
                    result: "delayed".into(),
                })
                .inc();
            return Ok(());
        }
    }
    SP.backpressure
        .get_or_create(&ResultL {
            result: "refused".into(),
        })
        .inc();
    let mut st = tonic::Status::new(
        tonic::Code::ResourceExhausted,
        "inline residency above the hard mark: the spiller is behind (object store slow?), retry",
    );
    // errno 11 (EAGAIN), retryable, nothing applied: the quota error (122) is permanent, this one is not
    st.metadata_mut().insert("x-errno", MetadataValue::from_static("11"));
    st.metadata_mut().insert("x-retryable", MetadataValue::from_static("1"));
    st.metadata_mut()
        .insert("x-outcome", MetadataValue::from_static("not-applied"));
    st.metadata_mut()
        .insert("x-retry-after-ms", MetadataValue::from_static("1000"));
    Err(st)
}
fn set_resident(vol: &str, v: i64) {
    let mut m = PER_VOL.lock_unpoisoned();
    m.insert(vol.to_string(), v.max(0));
    let tot: i64 = m.values().sum();
    RESIDENT.store(tot, Ordering::Relaxed);
    SP.resident_total.set(tot);
    SP.resident.get_or_create(&VolL { volume: vol.into() }).set(v.max(0));
}
fn sub_resident(vol: &str, bytes: i64) {
    let cur = PER_VOL.lock_unpoisoned().get(vol).copied().unwrap_or(0);
    set_resident(vol, cur - bytes);
}

// ------------------------------------------------------------------------------------------------ scan
#[derive(Clone, Debug)]
pub struct Run {
    pub layer: i64,
    pub ino: i64,
    pub first: i64,
    pub rows: Vec<Vec<u8>>,
}
impl Run {
    fn bytes(&self) -> usize {
        self.rows.iter().map(Vec::len).sum()
    }
}

struct Eligibility {
    frozen: BTreeSet<i64>,
    dead: BTreeSet<i64>,
    inodes: BTreeMap<(i64, i64), (i64, i64)>,
    layers_open: BTreeSet<i64>,
    now_ns: i64,
    age_ns: i64,
}
impl Eligibility {
    fn ok(&self, layer: i64, ino: i64) -> bool {
        if self.dead.contains(&layer) {
            return false;
        }
        if self.frozen.contains(&layer) {
            return true;
        }
        // an open layer: the file must exist in THIS layer, be linked and idle
        self.layers_open.contains(&layer)
            && self
                .inodes
                .get(&(layer, ino))
                .is_some_and(|&(mtime, nlink)| nlink > 0 && self.now_ns - mtime >= self.age_ns)
    }
}

async fn load_eligibility(fleet: &Fleet, vol: &str, age_ns: i64) -> Result<Eligibility, String> {
    let raw_db = fleet.db(vol);
    let layers: Vec<Layer> = paged_sized!(raw_db, Layer, 500).into_iter().map(|(l, _)| l).collect();
    let dead: BTreeSet<i64> = paged_sized!(raw_db, DeadLayer, 500)
        .into_iter()
        .map(|(d, _)| d.layer)
        .collect();
    let inodes: Vec<Inode> = paged_sized!(raw_db, Inode, 500).into_iter().map(|(i, _)| i).collect();
    Ok(Eligibility {
        frozen: layers.iter().filter(|l| l.frozen).map(|l| l.layer).collect(),
        layers_open: layers.iter().filter(|l| !l.frozen).map(|l| l.layer).collect(),
        dead,
        inodes: inodes
            .into_iter()
            .map(|i| ((i.layer, i.ino), (i.mtime_ns, i.nlink)))
            .collect(),
        now_ns: bloom_fs_core::fsops::now_ns(),
        age_ns,
    })
}

/// Walks the Chunk rows after `cursor` in key order (layer, ino, idx), grouping contiguous FULL inline rows of one file in one eligible layer into runs of `min..=max` chunks; stops after `max_runs` runs.
/// Returns the runs and the cursor to resume from (`None` = the scan reached the end). Pages are separate snapshots: harmless, the commit re-validates every row.
async fn scan_runs(
    fleet: &Fleet,
    vol: &str,
    el: &Eligibility,
    cursor: Option<Vec<bloom_fs_store::ElementOwned>>,
    cfg: &SpillConfig,
    ck: usize,
    max_runs: usize,
) -> Result<(Vec<Run>, Option<Vec<bloom_fs_store::ElementOwned>>), String> {
    const PAGE: usize = 100;
    let raw_db = fleet.db(vol);
    let mut cursor = cursor;
    let mut runs: Vec<Run> = Vec::new();
    let mut cur: Option<Run> = None;
    let close = |cur: &mut Option<Run>, runs: &mut Vec<Run>| {
        if let Some(r) = cur.take() {
            if r.rows.len() >= cfg.min_chunks {
                runs.push(r);
            }
        }
    };
    loop {
        let start = match &cursor {
            None => bloom_fs_store::RawScanStartKey::Beginning,
            Some(pk) => bloom_fs_store::RawScanStartKey::After(pk.clone()),
        };
        let page: Vec<(Chunk, i64)> = raw_db
            .run(|ldb| {
                let start = start.clone();
                async move {
                    Ok::<_, bloom_fs_core::error::BloomFsError>(
                        ldb.scan_raw_records_sized::<Chunk>(
                            &start,
                            &bloom_fs_store::RawScanEndKey::End,
                            bloom_fs_store::ScanLimit::Count(PAGE),
                            RecordReadMode::Snapshot,
                            bloom_fs_store::ScanProperty::Forward,
                        )
                        .await?,
                    )
                }
            })
            .await
            .map_err(|e| e.to_string())?;
        let n = page.len();
        for (c, _) in &page {
            let full = c.r#ref.is_none() && c.data.len() == ck && cfg.ino.is_none_or(|i| i == c.ino);
            let extends = cur.as_ref().is_some_and(|r| {
                r.layer == c.layer
                    && r.ino == c.ino
                    && r.first + r.rows.len() as i64 == c.idx
                    && r.rows.len() < cfg.max_chunks
            });
            if full
                && extends
                && let Some(r) = cur.as_mut()
            {
                r.rows.push(c.data.clone());
                continue;
            }
            close(&mut cur, &mut runs);
            if full && el.ok(c.layer, c.ino) {
                cur = Some(Run {
                    layer: c.layer,
                    ino: c.ino,
                    first: c.idx,
                    rows: vec![c.data.clone()],
                });
            }
        }
        if let Some((last, _)) = page.last() {
            cursor = Some(bloom_fs_store::PrimaryKey::get_primary_key(last).map_err(|e| e.to_string())?);
        }
        if n < PAGE {
            close(&mut cur, &mut runs);
            return Ok((runs, None));
        }
        if runs.len() >= max_runs {
            close(&mut cur, &mut runs);
            return Ok((runs, cursor));
        }
    }
}

// ------------------------------------------------------------------------------------------------ spill one run
/// TEST HOOKS (never a deployment setting, same discipline as BLOOMD_TEST_MERGE_PAUSE_S).
async fn test_pause(var: &str) {
    if let Some(n) = std::env::var(var)
        .ok()
        .and_then(|v| v.parse::<f64>().ok())
        .filter(|n| *n > 0.0)
    {
        tokio::time::sleep(Duration::from_secs_f64(n)).await;
    }
}
fn test_fail_commit() -> bool {
    std::env::var("BLOOMD_TEST_SPILL_FAIL_COMMIT_PERMILLE")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .is_some_and(|p| {
            let mut b = [0u8; 2];
            let _ = ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut b);
            u64::from(u16::from_le_bytes(b)) % 1000 < p
        })
}
/// Marks override file (BLOOMD_SPILL_MARKS_FILE, "<soft> <hard>" bytes, read every cycle): lets one long-running server use different marks in different test phases without a restart.
fn read_marks_file() {
    if let Some(t) = std::env::var("BLOOMD_SPILL_MARKS_FILE")
        .ok()
        .and_then(|p| std::fs::read_to_string(p).ok())
    {
        let v: Vec<i64> = t.split_whitespace().filter_map(|x| x.parse().ok()).collect();
        if v.len() == 2 {
            SOFT.store(v[0], Ordering::Relaxed);
            HARD.store(v[1], Ordering::Relaxed);
        }
    }
}

/// PUT with hedging and retries: the same content addressed object is sent again after `hedge` (a second connection) and the first success wins; up to three rounds. Same bytes, same key: idempotent.
pub(crate) async fn put_hedged(
    store: &Arc<dyn ChunkStore>,
    vol: &str,
    bytes: &Arc<Vec<u8>>,
    hedge: Duration,
    put_timeout: Duration,
) -> Result<ObjRef, StoreError> {
    let t0 = Instant::now();
    let mut last = StoreError::Transient("no attempt".into());
    for round in 0..3u32 {
        let (s1, s2) = (store.clone(), store.clone());
        let (b1, b2, v1, v2) = (bytes.clone(), bytes.clone(), vol.to_string(), vol.to_string());
        let first = Box::pin(async move {
            tokio::time::timeout(put_timeout, s1.spill(&v1, &b1))
                .await
                .unwrap_or_else(|_| Err(StoreError::Transient("put timed out".into())))
        });
        let second = Box::pin(async move {
            tokio::time::sleep(hedge).await;
            tokio::time::timeout(put_timeout, s2.spill(&v2, &b2))
                .await
                .unwrap_or_else(|_| Err(StoreError::Transient("hedged put timed out".into())))
        });
        match futures::future::select_ok(vec![
            first as std::pin::Pin<Box<dyn std::future::Future<Output = Result<ObjRef, StoreError>> + Send>>,
            second,
        ])
        .await
        {
            Ok((r, _)) => {
                SP.put_seconds.observe(t0.elapsed().as_secs_f64());
                return Ok(r);
            }
            Err(e) => {
                last = e;
                tokio::time::sleep(Duration::from_millis(500 * u64::from(round + 1))).await;
            }
        }
    }
    SP.put_seconds.observe(t0.elapsed().as_secs_f64());
    Err(last)
}

#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    Spilled(usize),
    Conflict,
    GenerationBelow2,
}

/// The commit transaction: re-reads every inline row, compares with the uploaded bytes, guards the object against the collector, replaces the rows by pointer rows. `Conflict` = something changed, nothing written.
pub async fn commit_run(fleet: &Fleet, vol: &str, run: &Run, r: &ObjRef, ck: usize) -> Result<Outcome, String> {
    let raw_db = fleet.db(vol);
    let run = Arc::new(run.clone());
    let sha_hex = hex(&r.sha256);
    let r = r.clone();
    raw_db
        .run(move |mut ldb| {
            let (run, sha_hex, r) = (run.clone(), sha_hex.clone(), r.clone());
            async move {
                if ldb
                    .stored_data_generation()
                    .map_or(true, |g| g.0 < bloom_fs_core::model::CHUNKS_GENERATION)
                {
                    return Ok(Outcome::GenerationBelow2);
                }
                bloom_fs_core::fsops::objgc_guard(&mut ldb, &sha_hex).await?;
                for (k, want) in run.rows.iter().enumerate() {
                    match ldb
                        .load_record::<Chunk>(
                            &Chunk::key(run.layer, run.ino, run.first + k as i64)?,
                            RecordReadMode::Serializable,
                        )
                        .await?
                    {
                        Some(c) if c.r#ref.is_none() && c.data == *want => {}
                        _ => return Ok(Outcome::Conflict),
                    }
                }
                let total = run.rows.len() * ck;
                for (k, row) in run.rows.iter().enumerate() {
                    let p = ObjRef {
                        sha256: r.sha256.clone(),
                        obj_len: i32::try_from(total).unwrap_or(i32::MAX),
                        off: i32::try_from(k * ck).unwrap_or(0),
                        len: i32::try_from(ck).unwrap_or(0),
                        crc32c: crc32c(row) as i32,
                    };
                    ldb.store_record(&Chunk::pointer(run.layer, run.ino, run.first + k as i64, p))
                        .await?;
                }
                Ok::<_, bloom_fs_core::error::BloomFsError>(Outcome::Spilled(run.rows.len()))
            }
        })
        .await
        .map_err(|e| e.to_string())
}

/// Spills one run end to end: concatenate, hash, hedged PUT, commit. Returns the outcome label.
async fn spill_run(
    fleet: &Fleet,
    store: &Arc<dyn ChunkStore>,
    vol: &str,
    run: Run,
    cfg: &SpillConfig,
    ck: usize,
) -> &'static str {
    let mut all = Vec::with_capacity(run.bytes());
    for r in &run.rows {
        all.extend_from_slice(r);
    }
    let all = Arc::new(all);
    SP.inflight.inc();
    test_pause("BLOOMD_TEST_SPILL_PAUSE_AFTER_SNAPSHOT_S").await;
    let res = put_hedged(store, vol, &all, cfg.hedge, cfg.put_timeout).await;
    if res.is_ok() {
        if std::env::var("BLOOMD_TEST_SPILL_ABORT_AFTER_PUT").as_deref() == Ok("1") {
            tracing::error!("BLOOMD_TEST_SPILL_ABORT_AFTER_PUT=1 (TEST HOOK): aborting right after the PUT");
            std::process::abort();
        }
        test_pause("BLOOMD_TEST_SPILL_PAUSE_AFTER_PUT_S").await;
    }
    let out = match res {
        Err(e) => {
            tracing::warn!(volume = %vol, layer = run.layer, ino = run.ino, first = run.first, error = %e, "spill: PUT failed, the run stays inline");
            "put_error"
        }
        Ok(_) if test_fail_commit() => {
            tracing::warn!("spill: BLOOMD_TEST_SPILL_FAIL_COMMIT_PERMILLE (TEST HOOK) failed this commit on purpose");
            "abandoned"
        }
        Ok(r) => match commit_run(fleet, vol, &run, &r, ck).await {
            Ok(Outcome::Spilled(n)) => {
                sub_resident(vol, i64::try_from(all.len()).unwrap_or(0));
                tracing::debug!(volume = %vol, ino = run.ino, chunks = n, "spill: committed");
                "ok"
            }
            Ok(Outcome::Conflict) => "conflict",
            Ok(Outcome::GenerationBelow2) => "skipped_gen1",
            Err(e) => {
                tracing::warn!(volume = %vol, ino = run.ino, error = %e, "spill: commit failed, the object is an orphan for the GC");
                "abandoned"
            }
        },
    };
    SP.inflight.dec();
    count(out, 1);
    SP.bytes
        .get_or_create(&ResultL { result: out.into() })
        .inc_by(all.len() as u64);
    out
}

// ------------------------------------------------------------------------------------------------ cycle and loop
async fn volume_cycle(
    fleet: &Fleet,
    store: &Arc<dyn ChunkStore>,
    vol: &str,
    cfg: &SpillConfig,
    alive: &Arc<dyn Fn() -> bool + Send + Sync>,
) -> Result<(String, usize), String> {
    let raw_db = fleet.db(vol);
    let gen2_storage: Option<i64> = raw_db
        .run(|ldb| async move {
            if ldb
                .stored_data_generation()
                .map_or(true, |g| g.0 < bloom_fs_core::model::CHUNKS_GENERATION)
            {
                return Ok::<_, bloom_fs_core::error::BloomFsError>(None);
            }
            Ok(Some(ldb.record_global_statistics().await?.storage))
        })
        .await
        .map_err(|e| e.to_string())?;
    let Some(storage) = gen2_storage else {
        return Ok(("model generation 1, not spilled (skipped)".into(), 0));
    };
    set_resident(vol, storage);
    if bloom_fs_core::merge::any_running(vol) {
        return Ok(("a merge is running here, skipped".into(), 0));
    }
    let over_soft = RESIDENT.load(Ordering::Relaxed) > SOFT.load(Ordering::Relaxed);
    let el = load_eligibility(fleet, vol, if over_soft { 0 } else { cfg.min_age_ns }).await?;
    let ck = bloom_fs_core::fsops::chunk();
    let (mut cursor, mut spilled, mut found, mut bytes) = (None, 0usize, 0usize, 0usize);
    let mut results: BTreeMap<&'static str, usize> = BTreeMap::new();
    loop {
        if !alive() {
            return Err("leadership lost: stopping the cycle".into());
        }
        let want = if cfg.apply {
            cfg.max_extents.saturating_sub(found).min(cfg.conc * 2).max(1)
        } else {
            cfg.conc * 2
        };
        let (runs, next) = scan_runs(fleet, vol, &el, cursor, cfg, ck, want).await?;
        found += runs.len();
        bytes += runs.iter().map(Run::bytes).sum::<usize>();
        if !cfg.apply {
            count("would_spill", runs.len() as u64);
            for r in &runs {
                tracing::info!(volume = %vol, layer = r.layer, ino = r.ino, first = r.first, chunks = r.rows.len(), "spill (dry-run): would spill this run");
            }
        } else {
            let sem = Arc::new(tokio::sync::Semaphore::new(cfg.conc));
            let mut set = tokio::task::JoinSet::new();
            for run in runs {
                let (permit, f, s, v, c) = (
                    sem.clone().acquire_owned().await.map_err(|e| e.to_string())?,
                    fleet.clone(),
                    store.clone(),
                    vol.to_string(),
                    cfg.clone(),
                );
                set.spawn(async move {
                    let o = spill_run(&f, &s, &v, run, &c, ck).await;
                    drop(permit);
                    o
                });
            }
            while let Some(o) = set.join_next().await {
                if let Ok(o) = o {
                    *results.entry(o).or_default() += 1;
                    if o == "ok" {
                        spilled += 1;
                    }
                }
            }
        }
        cursor = next;
        if cursor.is_none() || (cfg.apply && found >= cfg.max_extents) {
            break;
        }
    }
    let left = if cfg.apply { found - spilled } else { found };
    SP.lag.set(i64::try_from(left).unwrap_or(0));
    SP.eligible
        .get_or_create(&VolL { volume: vol.into() })
        .set(i64::try_from(bytes).unwrap_or(0));
    {
        let mut m = LAG_SINCE.lock_unpoisoned();
        if left == 0 {
            m.remove(vol);
        } else {
            m.entry(vol.to_string()).or_insert_with(Instant::now);
        }
        SP.lag_s.set(
            m.values()
                .map(|t| i64::try_from(t.elapsed().as_secs()).unwrap_or(0))
                .max()
                .unwrap_or(0),
        );
    }
    let failed = results
        .iter()
        .filter(|(k, _)| **k != "ok" && **k != "conflict")
        .map(|(_, v)| *v)
        .sum::<usize>();
    Ok((
        format!(
            "{} eligible extents ({} MB), {} spilled{}{}, resident {} MB",
            found,
            bytes / 1_000_000,
            spilled,
            if cfg.apply { "" } else { " (dry-run)" },
            if results.is_empty() {
                String::new()
            } else {
                format!(" {results:?}")
            },
            RESIDENT.load(Ordering::Relaxed) / 1_000_000
        ),
        failed,
    ))
}

async fn cycle(
    fleet: Arc<Fleet>,
    store: Arc<dyn ChunkStore>,
    cfg: SpillConfig,
    alive: Arc<dyn Fn() -> bool + Send + Sync>,
) {
    let t0 = Instant::now();
    read_marks_file();
    let mut ids: Vec<String> = match fleet.volume_ids().await {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!(error = %e, "spill cycle: cannot list the volumes");
            return;
        }
    };
    ids.retain(|i| i != crate::scheduler::CONTROL_VOLUME && cfg.only.iter().any(|p| i.starts_with(p.as_str())));
    for id in &ids {
        if !alive() {
            tracing::warn!("spill cycle: leadership lost, cycle abandoned");
            return;
        }
        match volume_cycle(&fleet, &store, id, &cfg, &alive).await {
            Ok((line, _)) => {
                if !line.starts_with("0 eligible") {
                    tracing::info!(volume = %id, apply = cfg.apply, "spill cycle: volume: {line}");
                }
            }
            Err(e) => tracing::warn!(volume = %id, error = %e, "spill cycle: volume failed"),
        }
    }
    tracing::info!(
        volumes = ids.len(),
        secs = t0.elapsed().as_secs(),
        apply = cfg.apply,
        "spill cycle finished"
    );
}

/// The spiller loop (never returns): same election machinery as the GC scheduler, its own election `chunk-spill-<store group>`; mem/dir stores are private to the process (no election).
pub async fn run(fleet: Arc<Fleet>, store: Arc<dyn ChunkStore>, cfg: SpillConfig) {
    if cfg.only.is_empty() {
        tracing::warn!(
            "BLOOMD_SPILLER=1 but BLOOMD_SPILL_ONLY is empty: the spiller never touches an unlisted volume, nothing to do"
        );
        return;
    }
    let mut raw = [0u8; 8];
    let _ = ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut raw);
    let participant = match ParticipantId::new(format!("bloom-spill#{}", hex(&raw))) {
        Ok(p) => p,
        Err(e) => {
            tracing::error!(error = %e, "spiller not started: invalid election participant id");
            return;
        }
    };
    let election_name = format!("{ELECTION_PREFIX}-{}", store_group(&store, &raw));
    let uses_election = store.name() == "s3";
    tracing::info!(apply = cfg.apply, only = ?cfg.only, election = %election_name, min_age_s = cfg.min_age_ns / 1_000_000_000, soft = cfg.soft, hard = cfg.hard, "spiller starting");
    while let Err(e) = ensure_control(&fleet, cfg.lease).await {
        tracing::warn!(error = %e, "spiller: cannot prepare the leader election, retrying");
        tokio::time::sleep(Duration::from_secs(10)).await;
    }
    let clock = Instant::now();
    let mut local = LocalState::with_lease(cfg.lease);
    let valid_until_ms = Arc::new(AtomicI64::new(0));
    let running = Arc::new(AtomicBool::new(false));
    let (mut last_start, mut was_leader, mut announced, mut pause) = (None::<Instant>, false, false, cfg.lease / 3);
    loop {
        if !uses_election {
            valid_until_ms.store(i64::MAX / 2, Ordering::SeqCst);
            SP.leader.set(1);
            was_leader = true;
            if !announced {
                announced = true;
                tracing::info!(
                    "spiller: private {} store, this process is the only spiller (no election)",
                    store.name()
                );
            }
        } else {
            match poll_once(&fleet, &election_name, &participant, &mut local, clock).await {
                PollEvent::Committed {
                    leader,
                    lease,
                    valid_until,
                } => {
                    pause = (lease / 3).clamp(Duration::from_secs(1), Duration::from_secs(30));
                    let until = valid_until
                        .filter(|_| leader)
                        .map_or(0, |v| i64::try_from(v.saturating_sub(pause).as_millis()).unwrap_or(0));
                    valid_until_ms.store(until, Ordering::SeqCst);
                    SP.leader.set(i64::from(leader));
                    if leader != was_leader || !announced {
                        announced = true;
                        tracing::info!(
                            leader,
                            "spiller: {}",
                            if leader {
                                "this process is the LEADER"
                            } else {
                                "standing by (another process holds the lease)"
                            }
                        );
                        was_leader = leader;
                    }
                }
                PollEvent::Failed => {}
            }
        }
        let lead_now = was_leader
            && valid_until_ms.load(Ordering::SeqCst) > i64::try_from(clock.elapsed().as_millis()).unwrap_or(i64::MAX);
        if lead_now && !running.load(Ordering::SeqCst) && last_start.is_none_or(|t| t.elapsed() >= cfg.interval) {
            running.store(true, Ordering::SeqCst);
            let (f, s, c, r, v) = (
                fleet.clone(),
                store.clone(),
                cfg.clone(),
                running.clone(),
                valid_until_ms.clone(),
            );
            let alive: Arc<dyn Fn() -> bool + Send + Sync> = Arc::new(move || {
                i64::try_from(clock.elapsed().as_millis()).unwrap_or(i64::MAX) < v.load(Ordering::SeqCst)
            });
            tokio::spawn(async move {
                cycle(f, s, c, alive).await;
                r.store(false, Ordering::SeqCst);
            });
            last_start = Some(Instant::now());
        }
        tokio::time::sleep(if uses_election { pause } else { Duration::from_secs(1) }).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn eligibility_rules() {
        let mut inodes = BTreeMap::new();
        inodes.insert((2, 10), (1_000, 1));
        inodes.insert((2, 11), (1_000, 0));
        inodes.insert((2, 12), (9_900, 1));
        let el = Eligibility {
            frozen: [1].into(),
            dead: [7].into(),
            inodes,
            layers_open: [2, 7].into(),
            now_ns: 10_000,
            age_ns: 5_000,
        };
        assert!(el.ok(1, 99), "a frozen layer is eligible at once");
        assert!(el.ok(2, 10), "idle linked file in an open layer");
        assert!(!el.ok(2, 11), "an orphan (nlink 0) is never spilled");
        assert!(!el.ok(2, 12), "a recently written file stays inline");
        assert!(!el.ok(2, 13), "no inode row in this layer: unknown age, stays inline");
        assert!(!el.ok(7, 10), "a killed layer is never spilled");
    }
    #[tokio::test]
    async fn backpressure_is_off_by_default_and_refuses_when_stalled() {
        HARD.store(0, Ordering::Relaxed);
        assert!(backpressure().await.is_ok());
        HARD.store(100, Ordering::Relaxed);
        STALL_MS.store(120, Ordering::Relaxed);
        RESIDENT.store(1_000, Ordering::Relaxed);
        let e = backpressure().await.unwrap_err();
        assert_eq!(e.code(), tonic::Code::ResourceExhausted);
        RESIDENT.store(10, Ordering::Relaxed);
        assert!(backpressure().await.is_ok());
        HARD.store(0, Ordering::Relaxed);
        RESIDENT.store(0, Ordering::Relaxed);
    }
}

/// One cycle of ONE volume on demand (nothing in this repository calls it): the same code as the scheduler's cycle. Returns the report line and the number of failed extents (PUT or commit errors; conflicts are not failures).
pub async fn run_once(
    fleet: &Fleet,
    store: &Arc<dyn ChunkStore>,
    vol: &str,
    cfg: &SpillConfig,
) -> Result<(String, usize), String> {
    let alive: Arc<dyn Fn() -> bool + Send + Sync> = Arc::new(|| true);
    volume_cycle(fleet, store, vol, cfg, &alive).await
}
