//! Block REPACK (BLOOMD_REPACK=1): the mandatory janitor of the block store. Overwrites, rename-over churn (git rewrites .git/index at every
//! status) and unlinks leave DEAD byte ranges inside immutable blocks; a block is reclaimed only by moving its live ranges into a new block and letting the object GC delete the old one.
//! Per volume and cycle: (1) read every pointer row (all layers: a superset of the reachable set, so a row never loses its object), (2) per block the union of referenced ranges = live bytes,
//! (3) candidates = blocks older than BLOOMD_REPACK_MIN_AGE_S whose dead ratio exceeds BLOOMD_REPACK_DEAD_PCT, plus small blocks (< BLOOMD_REPACK_SMALL_BYTES) to merge, (4) groups of candidates whose live
//! bytes fill one new block (target 4 MiB, at most 8 MiB), (5) per group: ranged GETs of exactly the live ranges (every slice CRC32C-checked against its row), ONE new content addressed block
//! holding them sorted by (inode, chunk) for read locality, hedged PUT, then conditional transactions of <= 1500 rows that repoint a row ONLY if it still equals the pointer that was read
//! (a row changed meanwhile by a write, copy-up or unlink is skipped and keeps the old block alive; `objgc_guard` protects the new object from the collector). The old blocks become unreferenced
//! and the existing mark/verify/delete GC removes them (30 min rule, grace). Safety does not rest on the election; dry-run by default, mandatory allowlist.
//! Environment: BLOOMD_REPACK=1, BLOOMD_REPACK_APPLY=1, BLOOMD_REPACK_ONLY (volume id prefixes, REQUIRED), BLOOMD_REPACK_INTERVAL_S (600), BLOOMD_REPACK_LEASE_S (30), BLOOMD_REPACK_DEAD_PCT (50),
//! BLOOMD_REPACK_MIN_AGE_S (600), BLOOMD_REPACK_SMALL_BYTES (1 MiB, 0 = never merge small blocks), BLOOMD_REPACK_MAX_GROUPS (4 per volume per cycle), BLOOMD_REPACK_HEDGE_MS (1500), BLOOMD_REPACK_PUT_TIMEOUT_S (20).
//! Test hooks (never a deployment setting): BLOOMD_TEST_REPACK_PAUSE_AFTER_PUT_S, BLOOMD_TEST_REPACK_ABORT_AFTER_PUT=1.
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use crate::backend::Fleet;
use bloom_fs_core::chunkstore::{ChunkStore, crc32c, hex};
use bloom_fs_core::model::{Chunk, ObjRef};
use bloom_fs_store::{RecordReadMode, Store as _};
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::registry::Registry;

pub const BLOCK_TARGET: i64 = 4 << 20;
pub const BLOCK_MAX: i64 = 8 << 20;
const TXN_ROWS: usize = 1500;

#[derive(Clone, Debug)]
pub struct RepackConfig {
    pub interval: Duration,
    pub lease: Duration,
    pub apply: bool,
    pub only: Vec<String>,
    pub dead_pct: f64,
    pub min_age_ms: i64,
    pub small_bytes: i64,
    pub max_groups: usize,
    pub hedge: Duration,
    pub put_timeout: Duration,
}

#[must_use]
pub fn config_from_env() -> RepackConfig {
    let u = |k: &str, d: i64| std::env::var(k).ok().and_then(|v| v.parse::<i64>().ok()).unwrap_or(d);
    RepackConfig {
        interval: Duration::from_secs(u("BLOOMD_REPACK_INTERVAL_S", 600).max(1) as u64),
        lease: Duration::from_secs(u("BLOOMD_REPACK_LEASE_S", 30).max(5) as u64),
        apply: std::env::var("BLOOMD_REPACK_APPLY").as_deref() == Ok("1"),
        only: std::env::var("BLOOMD_REPACK_ONLY")
            .unwrap_or_default()
            .split(',')
            .map(|x| x.trim().to_string())
            .filter(|x| !x.is_empty())
            .collect(),
        dead_pct: std::env::var("BLOOMD_REPACK_DEAD_PCT")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(50.0),
        min_age_ms: u("BLOOMD_REPACK_MIN_AGE_S", 600) * 1000,
        small_bytes: u("BLOOMD_REPACK_SMALL_BYTES", 1 << 20),
        max_groups: u("BLOOMD_REPACK_MAX_GROUPS", 4).max(1) as usize,
        hedge: Duration::from_millis(u("BLOOMD_REPACK_HEDGE_MS", 1500).max(50) as u64),
        put_timeout: Duration::from_secs(u("BLOOMD_REPACK_PUT_TIMEOUT_S", 20).max(1) as u64),
    }
}

// ------------------------------------------------------------------------------------------------ metrics
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ResultL {
    result: String,
}
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct VolL {
    volume: String,
}
struct Rp {
    groups: Family<ResultL, Counter>,
    rows: Family<ResultL, Counter>,
    read: Counter,
    written: Counter,
    reclaimable: Family<VolL, Gauge>,
    blocks: Family<VolL, Gauge>,
    dead_blocks: Family<VolL, Gauge>,
}
static RP: LazyLock<Rp> = LazyLock::new(|| Rp {
    groups: Family::default(),
    rows: Family::default(),
    read: Counter::default(),
    written: Counter::default(),
    reclaimable: Family::default(),
    blocks: Family::default(),
    dead_blocks: Family::default(),
});
pub fn register(r: &mut Registry) {
    r.register(
        "bloomfs_repack_groups",
        "Repack groups by result (ok, would_repack: dry-run, put_error, corrupt: a slice failed its CRC32C, abandoned)",
        RP.groups.clone(),
    );
    r.register(
        "bloomfs_repack_rows",
        "Pointer rows handled by repack by result (moved, skipped: the row changed meanwhile)",
        RP.rows.clone(),
    );
    r.register(
        "bloomfs_repack_bytes_read",
        "Bytes GET from old blocks by repack",
        RP.read.clone(),
    );
    r.register(
        "bloomfs_repack_bytes_written",
        "Bytes PUT into new blocks by repack",
        RP.written.clone(),
    );
    r.register("bloomfs_block_reclaimable_bytes", "Per volume: dead bytes inside the blocks above the repack threshold (what a full repack would free), from the last cycle", RP.reclaimable.clone());
    r.register(
        "bloomfs_block_count",
        "Per volume: blocks (objects referenced by pointer rows), from the last repack cycle",
        RP.blocks.clone(),
    );
    r.register(
        "bloomfs_block_dead_blocks",
        "Per volume: blocks above the repack dead-ratio threshold, from the last repack cycle",
        RP.dead_blocks.clone(),
    );
}
fn count(result: &str) {
    RP.groups.get_or_create(&ResultL { result: result.into() }).inc();
}

// ------------------------------------------------------------------------------------------------ planning (pure)
/// One pointer row as read from PostgreSQL.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    pub layer: i64,
    pub ino: i64,
    pub idx: i64,
    pub r: ObjRef,
}

/// A block with its live accounting.
#[derive(Clone, Debug, PartialEq)]
pub struct BlockInfo {
    pub sha: Vec<u8>,
    pub obj_len: i64,
    pub live: i64,
    pub dead_pct: f64,
    pub ranges: BTreeSet<(i32, i32)>,
    pub first_use: (i64, i64),
}

/// Per block: the union of the referenced ranges (live bytes), the distinct (off, len) ranges and the smallest (ino, idx) that uses it.
#[must_use]
pub fn account(rows: &[Row]) -> BTreeMap<Vec<u8>, BlockInfo> {
    let mut m: BTreeMap<Vec<u8>, BlockInfo> = BTreeMap::new();
    for r in rows {
        let e = m.entry(r.r.sha256.clone()).or_insert_with(|| BlockInfo {
            sha: r.r.sha256.clone(),
            obj_len: i64::from(r.r.obj_len),
            live: 0,
            dead_pct: 0.0,
            ranges: BTreeSet::new(),
            first_use: (i64::MAX, i64::MAX),
        });
        e.ranges.insert((r.r.off, r.r.len));
        e.first_use = e.first_use.min((r.ino, r.idx));
    }
    for b in m.values_mut() {
        let (mut live, mut end) = (0i64, i64::MIN);
        for (o, l) in &b.ranges {
            let (a, e2) = (i64::from(*o).max(end), i64::from(*o) + i64::from(*l));
            if e2 > a {
                live += e2 - a;
                end = e2;
            }
        }
        b.live = live;
        b.dead_pct = 100.0 * (b.obj_len - live).max(0) as f64 / b.obj_len.max(1) as f64;
    }
    m
}

/// A group of source blocks whose live ranges fill ONE new block.
#[derive(Clone, Debug, PartialEq)]
pub struct Group {
    pub sources: Vec<Vec<u8>>,
    pub live: i64,
    pub dead_reclaimed: i64,
}

/// Candidates: not younger than `min_age_ms` (`age_ms`: block sha -> milliseconds since last modified, unknown = skipped), dead ratio > `dead_pct`, or SMALL (< `small_bytes`, merged only when at least two of them exist).
/// Packed greedily, most dead first, into groups of at most BLOCK_TARGET live bytes (a block bigger than that goes alone, at most BLOCK_MAX).
#[must_use]
pub fn plan(
    blocks: &BTreeMap<Vec<u8>, BlockInfo>,
    age_ms: &HashMap<Vec<u8>, i64>,
    dead_pct: f64,
    min_age_ms: i64,
    small_bytes: i64,
) -> Vec<Group> {
    let old_enough = |b: &BlockInfo| age_ms.get(&b.sha).is_some_and(|a| *a >= min_age_ms);
    let mut cands: Vec<&BlockInfo> = blocks
        .values()
        .filter(|b| old_enough(b) && b.dead_pct > dead_pct && b.live > 0)
        .collect();
    let small: Vec<&BlockInfo> = blocks
        .values()
        .filter(|b| old_enough(b) && small_bytes > 0 && b.obj_len < small_bytes && b.dead_pct <= dead_pct)
        .collect();
    if small.len() >= 2 {
        cands.extend(small);
    }
    cands.sort_by(|a, b| b.dead_pct.total_cmp(&a.dead_pct).then(a.first_use.cmp(&b.first_use)));
    let mut groups: Vec<Group> = Vec::new();
    let mut cur = Group {
        sources: vec![],
        live: 0,
        dead_reclaimed: 0,
    };
    for b in cands {
        if b.live > BLOCK_MAX {
            continue;
        }
        if !cur.sources.is_empty() && cur.live + b.live > BLOCK_TARGET {
            groups.push(std::mem::replace(
                &mut cur,
                Group {
                    sources: vec![],
                    live: 0,
                    dead_reclaimed: 0,
                },
            ));
        }
        cur.sources.push(b.sha.clone());
        cur.live += b.live;
        cur.dead_reclaimed += b.obj_len - b.live;
    }
    if !cur.sources.is_empty() {
        groups.push(cur);
    }
    // a group of one SMALL block with nothing dead is pointless (a merge needs two blocks)
    groups.retain(|g| g.sources.len() >= 2 || g.dead_reclaimed > 0);
    groups
}

/// The layout of the new block: the distinct (sha, off, len) ranges of the group's blocks sorted by the smallest (ino, idx) that references them. Returns (ordered ranges, new offset per range, total).
#[must_use]
pub fn layout(g: &Group, rows: &[Row]) -> (Vec<(Vec<u8>, i32, i32)>, HashMap<(Vec<u8>, i32, i32), i32>, i64) {
    let src: BTreeSet<&Vec<u8>> = g.sources.iter().collect();
    let mut first: BTreeMap<(Vec<u8>, i32, i32), (i64, i64)> = BTreeMap::new();
    for r in rows.iter().filter(|r| src.contains(&r.r.sha256)) {
        let e = first
            .entry((r.r.sha256.clone(), r.r.off, r.r.len))
            .or_insert((i64::MAX, i64::MAX));
        *e = (*e).min((r.ino, r.idx));
    }
    let mut ordered: Vec<((Vec<u8>, i32, i32), (i64, i64))> = first.into_iter().collect();
    ordered.sort_by(|a, b| a.1.cmp(&b.1).then(a.0.cmp(&b.0)));
    let (mut off, mut map, mut out) = (0i64, HashMap::new(), Vec::with_capacity(ordered.len()));
    for (k, _) in ordered {
        map.insert(k.clone(), off as i32);
        off += i64::from(k.2);
        out.push(k);
    }
    (out, map, off)
}

// ------------------------------------------------------------------------------------------------ execution
async fn read_rows(fleet: &Fleet, vol: &str) -> Result<Vec<Row>, String> {
    const PAGE: usize = 500;
    let raw_db = fleet.db(vol);
    let (mut cursor, mut rows): (Option<Vec<bloom_fs_store::ElementOwned>>, Vec<Row>) = (None, Vec::new());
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
            if let Some(r) = &c.r#ref {
                rows.push(Row {
                    layer: c.layer,
                    ino: c.ino,
                    idx: c.idx,
                    r: r.clone(),
                });
            }
        }
        if let Some((last, _)) = page.last() {
            cursor = Some(bloom_fs_store::PrimaryKey::get_primary_key(last).map_err(|e| e.to_string())?);
        }
        if n < PAGE {
            return Ok(rows);
        }
    }
}

async fn test_pause(var: &str) {
    if let Some(n) = std::env::var(var)
        .ok()
        .and_then(|v| v.parse::<f64>().ok())
        .filter(|n| *n > 0.0)
    {
        tokio::time::sleep(Duration::from_secs_f64(n)).await;
    }
}

/// Moves one group: GET live ranges, build, PUT, repoint rows. Returns (rows moved, rows skipped, bytes read, bytes written, dead bytes reclaimed once the old blocks are collected).
async fn do_group(
    fleet: &Fleet,
    store: &Arc<dyn ChunkStore>,
    vol: &str,
    g: &Group,
    rows: &[Row],
    cfg: &RepackConfig,
) -> Result<(usize, usize, u64, u64, i64), String> {
    let (ordered, newoff, total) = layout(g, rows);
    if ordered.is_empty() || total <= 0 || total > BLOCK_MAX {
        return Err(format!("group layout of {total} bytes is out of bounds"));
    }
    // 1. fetch: per old block ONE ranged GET spanning its live ranges (adjacent ranges are coalesced by the span), CRC32C-checked per row slice
    let mut by_sha: BTreeMap<Vec<u8>, Vec<(i32, i32)>> = BTreeMap::new();
    for (sha, off, len) in &ordered {
        by_sha.entry(sha.clone()).or_default().push((*off, *len));
    }
    let mut fetched: HashMap<Vec<u8>, (i32, Vec<u8>)> = HashMap::new();
    let mut read = 0u64;
    for (sha, rs) in &by_sha {
        let (lo, hi) = (
            rs.iter().map(|r| r.0).min().ok_or("block without live ranges")?,
            rs.iter().map(|r| r.0 + r.1).max().ok_or("block without live ranges")?,
        );
        let key = bloom_fs_core::chunkstore::object_key(vol, sha).ok_or("bad block hash")?;
        let bytes = store
            .get_range(&key, lo as u64, (hi - lo) as u64)
            .await
            .map_err(|e| e.to_string())?;
        if bytes.len() != (hi - lo) as usize {
            return Err(format!(
                "short read {} of {} from block {}",
                bytes.len(),
                hi - lo,
                &hex(sha)[..16]
            ));
        }
        read += bytes.len() as u64;
        fetched.insert(sha.clone(), (lo, bytes));
    }
    let mut data: Vec<u8> = Vec::with_capacity(total as usize);
    for (sha, off, len) in &ordered {
        let (lo, b) = &fetched[sha];
        let a = (*off - *lo) as usize;
        data.extend_from_slice(&b[a..a + *len as usize]);
    }
    for r in rows.iter().filter(|r| g.sources.contains(&r.r.sha256)) {
        let at = newoff[&(r.r.sha256.clone(), r.r.off, r.r.len)] as usize;
        if crc32c(&data[at..at + r.r.len as usize]) != r.r.crc32c as u32 {
            count("corrupt");
            return Err(format!(
                "CRC32C mismatch in block {} slice {}+{}: the old block is corrupt, NOTHING was changed",
                &hex(&r.r.sha256)[..16],
                r.r.off,
                r.r.len
            ));
        }
    }
    RP.read.inc_by(read);
    // 2. PUT the new block (hedged, content addressed: a retry is the same key)
    let data = Arc::new(data);
    let nref = crate::spiller::put_hedged(store, vol, &data, cfg.hedge, cfg.put_timeout)
        .await
        .map_err(|e| {
            count("put_error");
            e.to_string()
        })?;
    RP.written.inc_by(data.len() as u64);
    if std::env::var("BLOOMD_TEST_REPACK_ABORT_AFTER_PUT").as_deref() == Ok("1") {
        tracing::error!("BLOOMD_TEST_REPACK_ABORT_AFTER_PUT=1 (TEST HOOK): aborting right after the PUT");
        std::process::abort();
    }
    test_pause("BLOOMD_TEST_REPACK_PAUSE_AFTER_PUT_S").await;
    // 3. repoint: conditional transactions, a row moves only if it still equals what was read
    let targets: Vec<Row> = rows
        .iter()
        .filter(|r| g.sources.contains(&r.r.sha256))
        .cloned()
        .collect();
    let raw_db = fleet.db(vol);
    let (mut moved, mut skipped) = (0usize, 0usize);
    let newoff = Arc::new(newoff);
    let new_sha_hex = hex(&nref.sha256);
    let total32 = i32::try_from(total).unwrap_or(i32::MAX);
    for batch in targets.chunks(TXN_ROWS) {
        let batch = Arc::new(batch.to_vec());
        let (newoff, nref, hexs) = (newoff.clone(), nref.clone(), new_sha_hex.clone());
        let (d, s) = raw_db
            .run(move |mut ldb| {
                let (batch, newoff, nref, hexs) = (batch.clone(), newoff.clone(), nref.clone(), hexs.clone());
                async move {
                    if ldb
                        .stored_data_generation()
                        .map_or(true, |gn| gn.0 < bloom_fs_core::model::CHUNKS_GENERATION)
                    {
                        return Ok((0usize, batch.len()));
                    }
                    bloom_fs_core::fsops::objgc_guard(&mut ldb, &hexs).await?;
                    let (mut d, mut s) = (0usize, 0usize);
                    for row in batch.iter() {
                        match ldb
                            .load_record::<Chunk>(
                                &Chunk::key(row.layer, row.ino, row.idx)?,
                                RecordReadMode::Serializable,
                            )
                            .await?
                        {
                            Some(cur) if cur.r#ref.as_ref() == Some(&row.r) => {
                                let mut n = cur;
                                n.r#ref = Some(ObjRef {
                                    sha256: nref.sha256.clone(),
                                    obj_len: total32,
                                    off: newoff[&(row.r.sha256.clone(), row.r.off, row.r.len)],
                                    len: row.r.len,
                                    crc32c: row.r.crc32c,
                                });
                                ldb.store_record(&n).await?;
                                d += 1;
                            }
                            _ => s += 1,
                        }
                    }
                    Ok::<_, bloom_fs_core::error::BloomFsError>((d, s))
                }
            })
            .await
            .map_err(|e| e.to_string())?;
        moved += d;
        skipped += s;
    }
    RP.rows
        .get_or_create(&ResultL { result: "moved".into() })
        .inc_by(moved as u64);
    RP.rows
        .get_or_create(&ResultL {
            result: "skipped".into(),
        })
        .inc_by(skipped as u64);
    count("ok");
    Ok((moved, skipped, read, data.len() as u64, g.dead_reclaimed))
}

/// One repack cycle of ONE volume. Returns a report line.
pub async fn volume_cycle(
    fleet: &Fleet,
    store: &Arc<dyn ChunkStore>,
    vol: &str,
    cfg: &RepackConfig,
    alive: &(dyn Fn() -> bool + Sync),
) -> Result<String, String> {
    let rows = read_rows(fleet, vol).await?;
    if rows.is_empty() {
        return Ok("0 blocks".into());
    }
    let blocks = account(&rows);
    // block ages from the store listing (last modified)
    let now = crate::chunkstore::now_ms();
    let listing = store.list(vol).await.map_err(|e| e.to_string())?;
    let age: HashMap<Vec<u8>, i64> = listing
        .into_iter()
        .filter_map(|(k, m)| {
            let h = k.strip_prefix(&format!("{vol}/"))?.to_string();
            let mut sha = Vec::with_capacity(32);
            for i in (0..h.len()).step_by(2) {
                sha.push(u8::from_str_radix(h.get(i..i + 2)?, 16).ok()?);
            }
            Some((
                sha,
                if m.last_modified_ms > 0 {
                    now - m.last_modified_ms
                } else {
                    0
                },
            ))
        })
        .collect();
    let dead_blocks = blocks.values().filter(|b| b.dead_pct > cfg.dead_pct).count();
    let reclaimable: i64 = blocks
        .values()
        .filter(|b| b.dead_pct > cfg.dead_pct)
        .map(|b| b.obj_len - b.live)
        .sum();
    let vl = VolL { volume: vol.into() };
    RP.blocks
        .get_or_create(&vl)
        .set(i64::try_from(blocks.len()).unwrap_or(0));
    RP.dead_blocks
        .get_or_create(&vl)
        .set(i64::try_from(dead_blocks).unwrap_or(0));
    RP.reclaimable.get_or_create(&vl).set(reclaimable);
    let groups = plan(&blocks, &age, cfg.dead_pct, cfg.min_age_ms, cfg.small_bytes);
    let mut line = format!(
        "{} blocks, {} above {}% dead ({} B reclaimable), {} groups planned",
        blocks.len(),
        dead_blocks,
        cfg.dead_pct,
        reclaimable,
        groups.len()
    );
    let (mut moved, mut skipped, mut reclaimed, mut done) = (0usize, 0usize, 0i64, 0usize);
    for g in groups.iter().take(cfg.max_groups) {
        if !alive() {
            return Err("leadership lost: stopping the cycle".into());
        }
        if !cfg.apply {
            count("would_repack");
            tracing::info!(volume = %vol, blocks = g.sources.len(), live = g.live, dead = g.dead_reclaimed, "repack (dry-run): would repack this group");
            continue;
        }
        match do_group(fleet, store, vol, g, &rows, cfg).await {
            Ok((m, s, _, _, dead)) => {
                moved += m;
                skipped += s;
                reclaimed += dead;
                done += 1;
            }
            Err(e) => {
                tracing::warn!(volume = %vol, error = %e, "repack: group failed, nothing referenced changed");
                if !e.contains("CRC32C") {
                    count("abandoned");
                }
            }
        }
    }
    if cfg.apply {
        line += &format!(
            "; repacked {done} groups: {moved} rows moved, {skipped} skipped, {reclaimed} B become unreferenced for the GC"
        );
    } else {
        line += " (dry-run)";
    }
    Ok(line)
}

/// One cycle over the allowlisted volumes (scheduler task).
pub async fn cycle(
    fleet: Arc<Fleet>,
    store: Arc<dyn ChunkStore>,
    cfg: RepackConfig,
    alive: Arc<dyn Fn() -> bool + Send + Sync>,
) {
    let t0 = std::time::Instant::now();
    let mut ids: Vec<String> = match fleet.volume_ids().await {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!(error = %e, "repack cycle: cannot list the volumes");
            return;
        }
    };
    ids.retain(|i| i != crate::scheduler::CONTROL_VOLUME && cfg.only.iter().any(|p| i.starts_with(p.as_str())));
    for id in &ids {
        if !alive() {
            tracing::warn!("repack cycle: leadership lost, cycle abandoned");
            return;
        }
        let a = alive.clone();
        match volume_cycle(&fleet, &store, id, &cfg, &move || a()).await {
            Ok(line) => {
                if line != "0 blocks" {
                    tracing::info!(volume = %id, apply = cfg.apply, "repack cycle: volume: {line}");
                }
            }
            Err(e) => tracing::warn!(volume = %id, error = %e, "repack cycle: volume failed"),
        }
    }
    tracing::info!(
        volumes = ids.len(),
        secs = t0.elapsed().as_secs(),
        apply = cfg.apply,
        "repack cycle finished"
    );
}

/// The repack scheduler loop (never returns): the election `chunk-repack-<store group>`.
pub async fn run(fleet: Arc<Fleet>, store: Arc<dyn ChunkStore>, cfg: RepackConfig) {
    if cfg.only.is_empty() {
        tracing::warn!(
            "BLOOMD_REPACK=1 but BLOOMD_REPACK_ONLY is empty: repack never touches an unlisted volume, nothing to do"
        );
        return;
    }
    tracing::info!(apply = cfg.apply, only = ?cfg.only, dead_pct = cfg.dead_pct, min_age_s = cfg.min_age_ms / 1000, "repack starting");
    let c2 = cfg.clone();
    let cyc: crate::scheduler::CycleFn = Arc::new(move |f, s, a| {
        let c = c2.clone();
        Box::pin(cycle(f, s, c, a))
    });
    crate::scheduler::run_leader_loop(
        fleet,
        store,
        cfg.lease,
        cfg.interval,
        "chunk-repack",
        "bloom-repack",
        cyc,
    )
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    fn row(layer: i64, ino: i64, idx: i64, sha: u8, obj_len: i32, off: i32, len: i32) -> Row {
        Row {
            layer,
            ino,
            idx,
            r: ObjRef {
                sha256: vec![sha; 32],
                obj_len,
                off,
                len,
                crc32c: 7,
            },
        }
    }
    fn ages(shas: &[u8], ms: i64) -> HashMap<Vec<u8>, i64> {
        shas.iter().map(|s| (vec![*s; 32], ms)).collect()
    }
    #[test]
    fn accounting_is_the_union_of_ranges() {
        // block 1 (100 B): ranges 0..30, 20..50 (overlap), 80..100: live = 50 + 20 = 70
        let rows = vec![
            row(1, 5, 0, 1, 100, 0, 30),
            row(2, 5, 0, 1, 100, 0, 30),
            row(1, 6, 0, 1, 100, 20, 30),
            row(1, 7, 0, 1, 100, 80, 20),
        ];
        let b = account(&rows);
        let b1 = &b[&vec![1u8; 32]];
        assert_eq!(
            (b1.live, b1.ranges.len(), b1.first_use),
            (70, 3, (5, 0)),
            "a range referenced by two layers counts once"
        );
        assert!((b1.dead_pct - 30.0).abs() < 1e-9);
    }
    #[test]
    fn plan_picks_dead_blocks_old_enough_and_merges_small_ones() {
        let mut rows = vec![];
        rows.push(row(1, 1, 0, 1, 2_000_000, 0, 200_000)); // block 1: 90 % dead
        rows.push(row(1, 2, 0, 2, 2_000_000, 0, 1_800_000)); // block 2: 10 % dead
        rows.push(row(1, 3, 0, 3, 2_000_000, 0, 200_000)); // block 3: 90 % dead but too young
        rows.push(row(1, 4, 0, 4, 500_000, 0, 500_000)); // block 4: small, fully live
        rows.push(row(1, 5, 0, 5, 600_000, 0, 600_000)); // block 5: small, fully live
        let blocks = account(&rows);
        let mut a = ages(&[1, 2, 4, 5], 700_000);
        a.insert(vec![3u8; 32], 1_000);
        let g = plan(&blocks, &a, 50.0, 600_000, 1 << 20);
        let all: Vec<Vec<u8>> = g.iter().flat_map(|x| x.sources.clone()).collect();
        assert!(all.contains(&vec![1u8; 32]), "the 90 % dead block is repacked");
        assert!(!all.contains(&vec![2u8; 32]), "10 % dead stays");
        assert!(!all.contains(&vec![3u8; 32]), "too young");
        assert!(
            all.contains(&vec![4u8; 32]) && all.contains(&vec![5u8; 32]),
            "two small blocks are merged"
        );
        // a lone small block is not repacked (nothing to merge, nothing dead)
        let only4 = account(&[row(1, 4, 0, 4, 500_000, 0, 500_000)]);
        assert!(plan(&only4, &ages(&[4], 700_000), 50.0, 600_000, 1 << 20).is_empty());
        // groups never exceed the 4 MiB live target
        let big: Vec<Row> = (0..10u8)
            .map(|k| row(1, i64::from(k), 0, k + 10, 4_000_000, 0, 1_500_000))
            .collect();
        let gs = plan(
            &account(&big),
            &ages(&(10..20).collect::<Vec<u8>>(), 700_000),
            50.0,
            600_000,
            0,
        );
        assert!(gs.iter().all(|x| x.live <= BLOCK_TARGET), "{gs:?}");
        assert_eq!(gs.iter().map(|x| x.sources.len()).sum::<usize>(), 10);
    }
    #[test]
    fn layout_sorts_by_inode_and_shares_a_range_between_layers() {
        let rows = vec![
            row(1, 9, 0, 1, 1000, 500, 100),
            row(1, 3, 0, 1, 1000, 0, 100),
            row(2, 3, 0, 1, 1000, 0, 100), /* same range in another layer */
            row(1, 3, 1, 2, 1000, 200, 50),
        ];
        let g = Group {
            sources: vec![vec![1u8; 32], vec![2u8; 32]],
            live: 250,
            dead_reclaimed: 1750,
        };
        let (ordered, map, total) = layout(&g, &rows);
        assert_eq!(total, 250);
        assert_eq!(ordered.len(), 3, "the range used by two layers is stored once");
        assert_eq!(map[&(vec![1u8; 32], 0, 100)], 0, "inode 3 chunk 0 first");
        assert_eq!(map[&(vec![2u8; 32], 200, 50)], 100, "inode 3 chunk 1 next");
        assert_eq!(map[&(vec![1u8; 32], 500, 100)], 150, "inode 9 last");
    }
}
