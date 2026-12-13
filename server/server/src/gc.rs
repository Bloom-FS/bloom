//! The two-phase mark and sweep of the chunk store for ONE volume, run by the GC scheduler (BLOOMD_GC_SCHEDULER=1).
//! PostgreSQL rows (`ObjGc`) drive it, S3 is only what gets cleaned up; every state transition is a conditional transaction, so the SAFETY (never delete a referenced object) does not depend on there being a
//! single collector: the scheduler's leader election only avoids duplicate work. `alive()` is asked between phases and batches: a collector that lost its lease stops at once.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::backend::Fleet;
use bloom_fs_core::chunkstore::ChunkStore;
use bloom_fs_core::error::BloomFsError;
use bloom_fs_core::model::{Chunk, GC_DELETED, GC_DELETING, GC_MARKED, ObjGc};
use bloom_fs_store::{RecordReadMode, Store as _};

#[derive(Clone, Debug)]
pub struct GcParams {
    pub apply: bool,
    pub max: usize,
    pub grace_ms: i64,
    pub delay_ns: i64,
    pub branch_grace_ns: i64,
    pub rows_budget: usize,
}

#[derive(Default, Debug, Clone)]
pub struct GcStats {
    pub objects: usize,
    pub live_bytes: u64,
    pub dead_bytes: u64,
    pub orphan_objects: usize,
    pub orphan_bytes: u64,
}

#[derive(Default, Debug)]
pub struct GcReport {
    pub stats: Option<GcStats>,
    pub lines: Vec<String>,
    pub marked: usize,
    pub marked_bytes: u64,
    pub resurrected: usize,
    pub deleted: usize,
    pub failed: usize,
    pub finished: usize,
    pub skipped: bool,
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}
fn short(sha: &str) -> &str {
    &sha[..16.min(sha.len())]
}

#[derive(Default, Debug)]
pub struct LayerReport {
    pub pending: usize,
    pub dead_branches: usize,
    pub lines: Vec<String>,
    pub killed: usize,
    pub commits: usize,
    pub branches: usize,
    pub swept_rows: usize,
    pub layers_done: usize,
    pub dead_now: usize,
    pub skipped: bool,
}

/// Branch/layer GC of one volume (store side; the object sweep runs AFTER it and finds the killed layers' pointers gone). `prev` = the layers seen dead in the PREVIOUS sweep of this process: only layers dead in both
/// sweeps are killed (a merge's unmarked staging layer looks dead for the duration of the merge, which is far shorter than a sweep interval). Steps: (1) read the graph, (2) kill the intersection in transactions of
/// <= 50 layers (the dead set is recomputed inside each), (3) sweep the DeadLayer rows' content in slices of 500 rows until `rows_budget` is spent or leadership is lost.
pub async fn run_layers(
    fleet: &Fleet,
    vol: &str,
    prev: &mut BTreeSet<i64>,
    p: &GcParams,
    alive: &(dyn Fn() -> bool + Sync),
) -> Result<LayerReport, String> {
    let raw_db = fleet.db(vol);
    let mut rep = LayerReport::default();
    if bloom_fs_core::merge::any_running(vol) {
        rep.skipped = true;
        rep.lines
            .push("layers: a merge is running on this volume in this process, skipped".into());
        return Ok(rep);
    }
    let (now, grace) = (bloom_fs_core::fsops::now_ns(), p.branch_grace_ns);
    let (live, dead_branches) = raw_db
        .run(move |ldb| async move { bloom_fs_core::fsops::branch_graph(&ldb, now, grace, None).await })
        .await
        .map_err(|e| e.to_string())?;
    let dead_now: BTreeSet<i64> = live.dead_layers.iter().copied().collect();
    rep.dead_now = dead_now.len();
    rep.dead_branches = dead_branches.len();
    let pending: Vec<bloom_fs_core::model::DeadLayer> = paged_sized!(raw_db, bloom_fs_core::model::DeadLayer, 500)
        .into_iter()
        .map(|(d, _)| d)
        .collect();
    rep.pending = pending.len();
    let expired = dead_branches.iter().filter(|d| now - d.deleted_at_ns >= grace).count();
    let propose: Vec<i64> = dead_now.intersection(prev).copied().collect();
    rep.lines.push(format!("layers: {} dead now ({} also dead in the previous sweep), {} killed layers still to sweep, {} soft-deleted branches past their grace{}", dead_now.len(), propose.len(), pending.len(), expired, if p.apply { "" } else { " (dry-run)" }));
    *prev = dead_now;
    if !p.apply {
        return Ok(rep);
    }
    for batch in propose.chunks(50) {
        if !alive() {
            return Err("leadership lost: stopping the cycle".into());
        }
        let b = Arc::new(batch.to_vec());
        let (l, c, br) = raw_db
            .run(move |mut ldb| {
                let b = b.clone();
                async move {
                    bloom_fs_core::branchgc::kill_layers(&mut ldb, &b, bloom_fs_core::fsops::now_ns(), grace).await
                }
            })
            .await
            .map_err(|e| e.to_string())?;
        rep.killed += l;
        rep.commits += c;
        rep.branches += br;
    }
    if propose.is_empty() && expired > 0 {
        // nothing to kill but expired soft-deleted branches (their layers are live through merges or tags): drop the rows so the names are free
        let (l, c, br) = raw_db
            .run(move |mut ldb| async move {
                bloom_fs_core::branchgc::kill_layers(&mut ldb, &[], bloom_fs_core::fsops::now_ns(), grace).await
            })
            .await
            .map_err(|e| e.to_string())?;
        rep.killed += l;
        rep.commits += c;
        rep.branches += br;
    }
    // sweep: every DeadLayer row (the ones just written included)
    let work: Vec<i64> = {
        let d: Vec<bloom_fs_core::model::DeadLayer> = paged_sized!(raw_db, bloom_fs_core::model::DeadLayer, 500)
            .into_iter()
            .map(|(d, _)| d)
            .collect();
        d.into_iter().map(|d| d.layer).collect()
    };
    let mut budget = p.rows_budget;
    for layer in work {
        loop {
            if !alive() {
                return Err("leadership lost: stopping the cycle".into());
            }
            if budget == 0 {
                break;
            }
            let (n, done) = raw_db
                .run(move |mut ldb| async move { bloom_fs_core::branchgc::sweep_slice(&mut ldb, layer, 500).await })
                .await
                .map_err(|e| e.to_string())?;
            rep.swept_rows += n;
            budget = budget.saturating_sub(n.max(1));
            if done {
                rep.layers_done += 1;
                break;
            }
        }
    }
    rep.lines.push(format!("layers: killed {} layers, {} commits, {} dead branch rows dropped; swept {} content rows, {} layers fully swept", rep.killed, rep.commits, rep.branches, rep.swept_rows, rep.layers_done));
    Ok(rep)
}

/// Runs `phases` (any of "mark", "verify", "delete", "finish") on `vol`. Err = a data-loss alarm (a referenced object is missing from the bucket), a store failure, or lost leadership.
pub async fn run(
    fleet: &Fleet,
    vol: &str,
    store: &Arc<dyn ChunkStore>,
    phases: &[&str],
    p: &GcParams,
    alive: &(dyn Fn() -> bool + Sync),
) -> Result<GcReport, String> {
    let raw_db = fleet.db(vol);
    let mut rep = GcReport::default();
    macro_rules! check {
        () => {
            if !alive() {
                return Err("leadership lost: stopping the cycle".to_string());
            }
        };
    }
    for &ph in phases {
        check!();
        let gc: Vec<ObjGc> = paged_sized!(raw_db, ObjGc, 500).into_iter().map(|(g, _)| g).collect();
        let by_state = |st: i64| gc.iter().filter(|g| g.state == st).count();
        match ph {
            "mark" | "verify" => {
                let listing = store.list(vol).await.map_err(|e| e.to_string())?;
                if listing.is_empty() && gc.is_empty() {
                    rep.skipped = true;
                    rep.lines
                        .push(format!("{ph}: nothing in the bucket for this volume, skipped"));
                    continue;
                }
                check!();
                let rows: Vec<Chunk> = paged_sized!(raw_db, Chunk, 200).into_iter().map(|(c, _)| c).collect();
                let referenced: BTreeMap<String, u64> =
                    rows.iter()
                        .filter_map(|c| c.r#ref.as_ref())
                        .fold(BTreeMap::new(), |mut m, r| {
                            *m.entry(bloom_fs_core::chunkstore::hex(&r.sha256)).or_default() += 1;
                            m
                        });
                let listed: BTreeMap<String, (u64, i64)> = listing
                    .into_iter()
                    .filter_map(|(k, m)| {
                        k.strip_prefix(&format!("{vol}/"))
                            .map(|h| (h.to_string(), (m.len, m.last_modified_ms)))
                    })
                    .collect();
                if rep.stats.is_none() {
                    // liveness of every referenced object (union of the referenced ranges, ALL layers: a superset of the reachable set) and the orphans of the bucket
                    let mut per: BTreeMap<String, (i64, Vec<(i64, i64)>)> = BTreeMap::new();
                    for r in rows.iter().filter_map(|c| c.r#ref.as_ref()) {
                        let e = per
                            .entry(bloom_fs_core::chunkstore::hex(&r.sha256))
                            .or_insert((i64::from(r.obj_len), vec![]));
                        e.1.push((i64::from(r.off), i64::from(r.off) + i64::from(r.len)));
                    }
                    let (mut live, mut total) = (0i64, 0i64);
                    for (len, ranges) in per.values_mut() {
                        ranges.sort_unstable();
                        let mut end = i64::MIN;
                        for (a, b) in ranges.iter() {
                            let a = (*a).max(end);
                            if *b > a {
                                live += *b - a;
                                end = *b;
                            }
                        }
                        total += *len;
                    }
                    let orphans: Vec<u64> = listed
                        .iter()
                        .filter(|(h, _)| !per.contains_key(*h))
                        .map(|(_, (sz, _))| *sz)
                        .collect();
                    rep.stats = Some(GcStats {
                        objects: per.len(),
                        live_bytes: live.max(0) as u64,
                        dead_bytes: (total - live).max(0) as u64,
                        orphan_objects: orphans.len(),
                        orphan_bytes: orphans.iter().sum(),
                    });
                }
                let missing = referenced.keys().filter(|h| !listed.contains_key(*h)).count();
                if missing > 0 {
                    return Err(format!(
                        "ABORT: {missing} referenced object(s) are missing from the bucket (data-loss alarm), nothing was changed"
                    ));
                }
                if ph == "mark" {
                    let now = now_ms();
                    let have: BTreeSet<&str> = gc.iter().map(|g| g.sha.as_str()).collect();
                    let cands: Vec<(String, u64)> = listed
                        .iter()
                        .filter(|(h, (_, lm))| {
                            !referenced.contains_key(*h)
                                && !have.contains(h.as_str())
                                && *lm > 0
                                && now - *lm > p.grace_ms
                        })
                        .map(|(h, (sz, _))| (h.clone(), *sz))
                        .take(p.max)
                        .collect();
                    let bytes: u64 = cands.iter().map(|c| c.1).sum();
                    rep.lines.push(format!(
                        "mark: {} orphan objects older than {}s ({bytes} B){}",
                        cands.len(),
                        p.grace_ms / 1000,
                        if p.apply { "" } else { " would be marked" }
                    ));
                    if p.apply {
                        for batch in cands.chunks(200) {
                            check!();
                            let b = Arc::new(batch.iter().map(|c| c.0.clone()).collect::<Vec<_>>());
                            raw_db
                                .run(move |mut ldb| {
                                    let b = b.clone();
                                    async move {
                                        for sha in b.iter() {
                                            let k = ObjGc::key(sha.clone())?;
                                            if ldb
                                                .load_record::<ObjGc>(&k, RecordReadMode::Serializable)
                                                .await?
                                                .is_none()
                                            {
                                                ldb.store_record(&ObjGc {
                                                    sha: sha.clone(),
                                                    state: GC_MARKED,
                                                    since_ns: bloom_fs_core::fsops::now_ns(),
                                                })
                                                .await?;
                                            }
                                        }
                                        Ok::<_, BloomFsError>(())
                                    }
                                })
                                .await
                                .map_err(|e| e.to_string())?;
                        }
                        rep.marked += cands.len();
                        rep.marked_bytes += bytes;
                    }
                } else {
                    let resurrect: Vec<String> = gc
                        .iter()
                        .filter(|g| g.state == GC_MARKED && referenced.contains_key(&g.sha))
                        .map(|g| g.sha.clone())
                        .collect();
                    rep.lines.push(format!(
                        "verify: {} MARKED rows, {} referenced after all (resurrect){}",
                        by_state(GC_MARKED),
                        resurrect.len(),
                        if p.apply { "" } else { " (dry-run)" }
                    ));
                    if p.apply && !resurrect.is_empty() {
                        let b = Arc::new(resurrect.clone());
                        raw_db
                            .run(move |mut ldb| {
                                let b = b.clone();
                                async move {
                                    for sha in b.iter() {
                                        if let Some(r) = ldb
                                            .load_record::<ObjGc>(
                                                &ObjGc::key(sha.clone())?,
                                                RecordReadMode::Serializable,
                                            )
                                            .await?
                                        {
                                            ldb.delete_record(&r).await?;
                                        }
                                    }
                                    Ok::<_, BloomFsError>(())
                                }
                            })
                            .await
                            .map_err(|e| e.to_string())?;
                        rep.resurrected += resurrect.len();
                    }
                }
            }
            "delete" => {
                let now = bloom_fs_core::fsops::now_ns();
                let due: Vec<String> = gc
                    .iter()
                    .filter(|g| g.state == GC_MARKED && now - g.since_ns >= p.delay_ns)
                    .map(|g| g.sha.clone())
                    .take(p.max)
                    .collect();
                let redrive: Vec<String> = gc
                    .iter()
                    .filter(|g| g.state == GC_DELETING)
                    .map(|g| g.sha.clone())
                    .collect();
                rep.lines.push(format!(
                    "delete: {} MARKED older than {}s -> DELETING, plus {} DELETING to re-drive{}",
                    due.len(),
                    p.delay_ns / 1_000_000_000,
                    redrive.len(),
                    if p.apply { "" } else { " (dry-run)" }
                ));
                if p.apply {
                    if !due.is_empty() {
                        let b = Arc::new(due.clone());
                        raw_db
                            .run(move |mut ldb| {
                                let b = b.clone();
                                async move {
                                    for sha in b.iter() {
                                        let k = ObjGc::key(sha.clone())?;
                                        if let Some(mut r) =
                                            ldb.load_record::<ObjGc>(&k, RecordReadMode::Serializable).await?
                                        {
                                            if r.state == GC_MARKED {
                                                r.state = GC_DELETING;
                                                ldb.store_record(&r).await?;
                                            }
                                        }
                                    }
                                    Ok::<_, BloomFsError>(())
                                }
                            })
                            .await
                            .map_err(|e| e.to_string())?;
                    }
                    // PARALLEL: up to BLOOMD_GC_DELETE_PAR (default 16) DELETE+HEAD pairs in flight, in chunks of 256; the DELETED rows of a chunk are written as soon as the chunk is through (progress survives a crash or a lease loss).
                    // A real S3 multi-object DeleteObjects (<= 1000 keys per request) would cut the request count further: a ChunkStore trait method, not done here.
                    let par: usize = std::env::var("BLOOMD_GC_DELETE_PAR")
                        .ok()
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(16)
                        .clamp(1, 64);
                    let all: Vec<String> = due.iter().chain(redrive.iter()).cloned().collect();
                    for chunk in all.chunks(256) {
                        check!();
                        use futures::StreamExt;
                        let results: Vec<(String, Result<(), String>)> = futures::stream::iter(chunk.iter().cloned())
                            .map(|sha| {
                                let (store, key) = (store.clone(), format!("{vol}/{sha}"));
                                async move {
                                    let r: Result<(), String> = async {
                                        store.delete(&key).await.map_err(|e| e.to_string())?;
                                        match store.head(&key).await.map_err(|e| e.to_string())? {
                                            None => Ok(()),
                                            Some(_) => Err("still present after DELETE".to_string()),
                                        }
                                    }
                                    .await;
                                    (sha, r)
                                }
                            })
                            .buffer_unordered(par)
                            .collect()
                            .await;
                        let mut done: Vec<String> = Vec::new();
                        for (sha, r) in results {
                            match r {
                                Ok(()) => done.push(sha),
                                Err(e) => {
                                    rep.failed += 1;
                                    rep.lines.push(format!(
                                        "S3 delete of {} failed: {e} (stays DELETING, a later run re-drives it)",
                                        short(&sha)
                                    ));
                                }
                            }
                        }
                        if !done.is_empty() {
                            rep.deleted += done.len();
                            let b = Arc::new(done);
                            raw_db
                                .run(move |mut ldb| {
                                    let b = b.clone();
                                    async move {
                                        for sha in b.iter() {
                                            let k = ObjGc::key(sha.clone())?;
                                            if let Some(mut r) =
                                                ldb.load_record::<ObjGc>(&k, RecordReadMode::Serializable).await?
                                            {
                                                r.state = GC_DELETED;
                                                ldb.store_record(&r).await?;
                                            }
                                        }
                                        Ok::<_, BloomFsError>(())
                                    }
                                })
                                .await
                                .map_err(|e| e.to_string())?;
                        }
                    }
                    rep.lines.push(format!(
                        "delete: {} objects deleted from S3 (HEAD 404 confirmed) and marked DELETED, {} failed",
                        rep.deleted, rep.failed
                    ));
                }
            }
            "finish" => {
                let fin: Vec<String> = gc
                    .iter()
                    .filter(|g| g.state == GC_DELETED)
                    .map(|g| g.sha.clone())
                    .collect();
                rep.lines.push(format!(
                    "finish: {} DELETED rows to remove{}",
                    fin.len(),
                    if p.apply { "" } else { " (dry-run)" }
                ));
                if p.apply && !fin.is_empty() {
                    for batch in fin.chunks(300) {
                        check!();
                        let b = Arc::new(batch.to_vec());
                        raw_db
                            .run(move |mut ldb| {
                                let b = b.clone();
                                async move {
                                    for sha in b.iter() {
                                        if let Some(r) = ldb
                                            .load_record::<ObjGc>(
                                                &ObjGc::key(sha.clone())?,
                                                RecordReadMode::Serializable,
                                            )
                                            .await?
                                        {
                                            if r.state == GC_DELETED {
                                                ldb.delete_record(&r).await?;
                                            }
                                        }
                                    }
                                    Ok::<_, BloomFsError>(())
                                }
                            })
                            .await
                            .map_err(|e| e.to_string())?;
                    }
                    rep.finished += fin.len();
                }
            }
            "status" => rep.lines.push(format!(
                "ObjGc rows: MARKED {} DELETING {} DELETED {}",
                by_state(GC_MARKED),
                by_state(GC_DELETING),
                by_state(GC_DELETED)
            )),
            other => return Err(format!("unknown phase {other}")),
        }
    }
    Ok(rep)
}
