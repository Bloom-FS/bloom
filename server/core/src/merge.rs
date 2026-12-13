//! Branch merge (docs/ARCHITECTURE.md, "Layered copy-on-write"): fast-forward in O(1), otherwise an identity-based three-way merge whose cost is
//! proportional to what changed (candidate keys come from the layers that differ, never from a tree walk), built in a STAGING layer over several
//! transactions and swapped in atomically at the end. The orchestration (one detached task, one transaction per step) lives in the server; this module
//! holds the pure steps: [`begin`], [`Planner::step`] / [`Planner::absorb`], [`apply_step`], [`finish`], [`abort`].
use crate::poison::MutexExt;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashSet};
use std::sync::{LazyLock, Mutex};

use crate::store::Store;
use bloom_fs_store::{ElementOwned, RawScanEndKey, RawScanStartKey, RecordReadMode, ScanLimit};

use crate::error::*;
use crate::fsops::{
    self, View, chunk, eff_rows, errno, freeze, get_branch, get_dirent, is_dir, is_reg, kind_of, new_layer, next,
    put_chunk, put_chunk_row, put_dirent, put_inode, row_nonempty, stack_from, tomb_inode,
};
use crate::model::{Branch, Chunk, Commit, Dirent, Inode, Xattr};

type R<T> = Result<T, BloomFsError>;
type Ent = (i64, i64); // (ino, DT_* kind)

/// Most changed paths (dirent + inode candidates) one merge accepts; above it the request fails with a clear non-retryable error.
pub const MAX_CHANGED_PATHS: usize = 500_000;
pub const MAX_CONFLICTS: usize = 100;
/// Files bigger than this are not compared byte by byte (a same-size, same-mtime rewrite of such a file is invisible to the merge, documented).
const BYTE_COMPARE_MAX: i64 = 16 << 20;
/// Most bytes of line-merged text one merge holds in memory (`Work::Content`); above it the request fails like an oversized merge (split it).
const MAX_CONTENT_BYTES: usize = 64 << 20;

// ---------------------------------------------------------------- registry of merges running in THIS process (a crashed merge leaves "merging:" in the store; it is ignored)
static ACTIVE: LazyLock<Mutex<HashSet<(String, String)>>> = LazyLock::new(Default::default);
#[must_use]
pub fn is_active(vol: &str, branch: &str) -> bool {
    ACTIVE
        .lock_unpoisoned()
        .contains(&(vol.to_string(), branch.to_string()))
}
pub fn activate(vol: &str, branch: &str) -> bool {
    ACTIVE.lock_unpoisoned().insert((vol.to_string(), branch.to_string()))
}
pub fn deactivate(vol: &str, branch: &str) {
    ACTIVE.lock_unpoisoned().remove(&(vol.to_string(), branch.to_string()));
}

/// Merges running in this process (one per target; also keeps a branch from being merged as source and target at once). ACTIVE above is the narrower "writers must wait" mark.
static RUNNING: LazyLock<Mutex<HashSet<(String, String)>>> = LazyLock::new(Default::default);
#[must_use]
pub fn is_running(vol: &str, branch: &str) -> bool {
    RUNNING
        .lock_unpoisoned()
        .contains(&(vol.to_string(), branch.to_string()))
}
#[must_use]
pub fn any_running(vol: &str) -> bool {
    RUNNING.lock_unpoisoned().iter().any(|(v, _)| v == vol)
}
pub fn run_start(vol: &str, branch: &str) -> bool {
    RUNNING.lock_unpoisoned().insert((vol.to_string(), branch.to_string()))
}
pub fn run_end(vol: &str, branch: &str) {
    RUNNING.lock_unpoisoned().remove(&(vol.to_string(), branch.to_string()));
    SOURCES.lock_unpoisoned().remove(&(vol.to_string(), branch.to_string()));
}
/// (volume, target) -> source of the merge running into that target: DeleteBranch must not delete the SOURCE of a running merge.
static SOURCES: LazyLock<Mutex<std::collections::HashMap<(String, String), String>>> = LazyLock::new(Default::default);
pub fn note_source(vol: &str, target: &str, source: &str) {
    SOURCES
        .lock_unpoisoned()
        .insert((vol.to_string(), target.to_string()), source.to_string());
}
#[must_use]
pub fn is_source(vol: &str, branch: &str) -> bool {
    SOURCES
        .lock_unpoisoned()
        .iter()
        .any(|((v, _), s)| v == vol && s == branch)
}

// ---------------------------------------------------------------- commit graph
static COMMITS: LazyLock<Mutex<std::collections::HashMap<(String, i64), (i64, i64, i64)>>> =
    LazyLock::new(Default::default);
/// The volume was deleted: drop its commit graph, path hints and merge markers (a new volume with the same name starts empty).
pub fn forget_volume(vol: &str) {
    COMMITS.lock_unpoisoned().retain(|(v, _), _| v != vol);
    PARENTS.lock_unpoisoned().retain(|(v, _, _), _| v != vol);
    SOURCES.lock_unpoisoned().retain(|(v, _), _| v != vol);
    ACTIVE.lock_unpoisoned().retain(|(v, _)| v != vol);
    RUNNING.lock_unpoisoned().retain(|(v, _)| v != vol);
}
/// (layer, parent1, parent2) of a commit; immutable, so cached per process.
async fn commit_rec(ldb: &impl Store, vol: &str, id: i64) -> R<(i64, i64, i64)> {
    if let Some(c) = COMMITS.lock_unpoisoned().get(&(vol.to_string(), id)) {
        return Ok(*c);
    }
    let c = ldb
        .load_record::<Commit>(&Commit::key(id)?, RecordReadMode::Serializable)
        .await?
        .map_or_else(|| errno(ENOENT), Ok)?;
    let r = (c.layer, c.parent1, c.parent2);
    COMMITS.lock_unpoisoned().insert((vol.to_string(), id), r);
    Ok(r)
}
/// The MAXIMAL common ancestors of two commits in the commit DAG (merge commits have two parents, so a merged branch's next merge uses the commit it merged last).
/// One element = an unambiguous merge base; several = a criss-cross history (each side merged the other), where picking one would be arbitrary: the merge is refused.
async fn common_ancestors(ldb: &impl Store, vol: &str, a: i64, b: i64) -> R<Vec<i64>> {
    async fn ancestors(ldb: &impl Store, vol: &str, from: i64) -> R<BTreeSet<i64>> {
        let mut seen = BTreeSet::new();
        let mut todo = vec![from];
        while let Some(c) = todo.pop() {
            if c == 0 || !seen.insert(c) {
                continue;
            }
            if seen.len() > 200_000 {
                return Err(BloomFsError::TooLarge(
                    "commit history too long to find a merge base".into(),
                ));
            }
            let (_, p1, p2) = commit_rec(ldb, vol, c).await?;
            todo.push(p1);
            todo.push(p2);
        }
        Ok(seen)
    }
    let (aa, ab) = (ancestors(ldb, vol, a).await?, ancestors(ldb, vol, b).await?);
    let common: Vec<i64> = aa.intersection(&ab).copied().collect();
    // keep the ones that are not an ancestor of another common ancestor. LINEAR: one traversal from the parents of every common ancestor marks every proper ancestor of any of them
    // (a pairwise `ancestors(d).contains(c)` check re-walks the whole history per pair: cubic, 22 s in one transaction at 1,000 layers).
    let mut parents: std::collections::HashMap<i64, (i64, i64)> = Default::default();
    for c in &aa {
        let (_, p1, p2) = commit_rec(ldb, vol, *c).await?;
        parents.insert(*c, (p1, p2));
    }
    Ok(maximal_of(&common, &|c| parents.get(&c).copied().unwrap_or((0, 0))))
}
/// The elements of `common` (a set closed under nothing in particular) that are not a proper ancestor of another element, `parents(c)` = the two parents of commit c (0 = none).
fn maximal_of(common: &[i64], parents: &dyn Fn(i64) -> (i64, i64)) -> Vec<i64> {
    let mut covered: BTreeSet<i64> = BTreeSet::new();
    let mut todo: Vec<i64> = vec![];
    for d in common {
        let (p1, p2) = parents(*d);
        todo.push(p1);
        todo.push(p2);
    }
    while let Some(c) = todo.pop() {
        if c == 0 || !covered.insert(c) {
            continue;
        }
        let (p1, p2) = parents(c);
        todo.push(p1);
        todo.push(p2);
    }
    common.iter().copied().filter(|c| !covered.contains(c)).collect()
}

/// True when the layer holds no inode, dirent, chunk or xattr row: orphan rows (a commit moves them into the new head) do not count.
async fn layer_empty_but_orphans(ldb: &impl Store, l: i64) -> R<bool> {
    let start = || RawScanStartKey::From(vec![ElementOwned::Int(l)]);
    let end = || RawScanEndKey::KeyPrefix(vec![ElementOwned::Int(l)]);
    Ok(ldb
        .scan_raw_records::<Inode>(&start(), &end(), ScanLimit::Count(1))
        .await?
        .is_empty()
        && ldb
            .scan_raw_records::<Dirent>(&start(), &end(), ScanLimit::Count(1))
            .await?
            .is_empty()
        && ldb
            .scan_raw_records::<Chunk>(&start(), &end(), ScanLimit::Count(1))
            .await?
            .is_empty()
        && ldb
            .scan_raw_records::<Xattr>(&start(), &end(), ScanLimit::Count(1))
            .await?
            .is_empty())
}
/// Most inode tombstones [`nothing_to_merge`] examines in one layer (more: the layer counts as changed and the merge runs, as before).
const MAX_IDLE_TOMBS: usize = 1000;
/// True when the layer holds nothing a merge carries: no dirent, chunk or xattr row, and no inode row but TOMBSTONES (nlink < 0: what the orphan sweeper writes when it reaps
/// an unlinked inode in a branch head, an inode no name of the branch reaches). Orphan rows are per-branch bookkeeping that a commit moves into the branch's NEW head: after a
/// merge of a branch that deleted files, that head is never empty, yet it has nothing to merge (it made a repeated merge answer fast-forward again and again).
async fn nothing_to_merge(ldb: &impl Store, l: i64) -> R<bool> {
    let start = || RawScanStartKey::From(vec![ElementOwned::Int(l)]);
    let end = || RawScanEndKey::KeyPrefix(vec![ElementOwned::Int(l)]);
    if !(ldb
        .scan_raw_records::<Dirent>(&start(), &end(), ScanLimit::Count(1))
        .await?
        .is_empty()
        && ldb
            .scan_raw_records::<Chunk>(&start(), &end(), ScanLimit::Count(1))
            .await?
            .is_empty()
        && ldb
            .scan_raw_records::<Xattr>(&start(), &end(), ScanLimit::Count(1))
            .await?
            .is_empty())
    {
        return Ok(false);
    }
    let inodes = ldb
        .scan_raw_records::<Inode>(&start(), &end(), ScanLimit::Count(MAX_IDLE_TOMBS + 1))
        .await?;
    Ok(inodes.len() <= MAX_IDLE_TOMBS && inodes.iter().all(|i| i.nlink < 0))
}
/// Most entries counted for the `changed_paths` of a fast-forward (the count is capped: a fast-forward stays cheap).
pub const FF_COUNT_MAX: usize = 100_000;
/// What a fast-forward brings to the target: the distinct names (dirent keys) and inodes (tombstones excluded) of the source-only layers, at most [`FF_COUNT_MAX`].
async fn ff_changed_paths(ldb: &impl Store, layers: &[i64]) -> R<u64> {
    let (mut names, mut inos): (HashSet<(i64, String)>, HashSet<i64>) = Default::default();
    for l in layers {
        let left = FF_COUNT_MAX.saturating_sub(names.len() + inos.len());
        if left == 0 {
            break;
        }
        let (start, end) = (
            || RawScanStartKey::From(vec![ElementOwned::Int(*l)]),
            || RawScanEndKey::KeyPrefix(vec![ElementOwned::Int(*l)]),
        );
        for d in ldb
            .scan_raw_records::<Dirent>(&start(), &end(), ScanLimit::Count(left))
            .await?
        {
            names.insert((d.parent, d.name));
        }
        for i in ldb
            .scan_raw_records::<Inode>(&start(), &end(), ScanLimit::Count(left))
            .await?
        {
            if i.nlink >= 0 {
                inos.insert(i.ino);
            }
        }
    }
    Ok((names.len() + inos.len()).min(FF_COUNT_MAX) as u64)
}
async fn all_nothing_to_merge(ldb: &impl Store, layers: &[i64]) -> R<bool> {
    for l in layers {
        if !nothing_to_merge(ldb, *l).await? {
            return Ok(false);
        }
    }
    Ok(true)
}
/// Is commit `anc` the commit `of` itself or one of its ancestors (parent1 / parent2 links)? Commit ids only grow (a commit's parents always exist before it), so the walk never
/// goes below `anc`: it visits the commits made since `anc`, not the whole history. A history too long to walk answers false (the merge then runs as before).
async fn is_ancestor(ldb: &impl Store, vol: &str, anc: i64, of: i64) -> R<bool> {
    if anc <= 0 || of <= 0 {
        return Ok(false);
    }
    let mut seen = BTreeSet::new();
    let mut todo = vec![of];
    while let Some(c) = todo.pop() {
        if c == anc {
            return Ok(true);
        }
        if c < anc || !seen.insert(c) {
            continue;
        }
        if seen.len() > 200_000 {
            return Ok(false);
        }
        let (_, p1, p2) = commit_rec(ldb, vol, c).await?;
        todo.push(p1);
        todo.push(p2);
    }
    Ok(false)
}

// ---------------------------------------------------------------- begin
#[derive(Clone, Debug)]
pub struct Job {
    pub vol: String,
    pub source: String,
    pub target: String,
    pub s_commit: i64,
    pub t_commit: i64,
    pub base_commit: i64,
    pub z: i64,
    pub ours: View,
    pub theirs: View,
    pub base: View,
    pub zv: View,
    /// optimistic: the target is NOT locked while the merge is built; z sits on the target's open head `h2` and the swap validates that h2 is disjoint from the merge
    pub optimistic: bool,
    pub h2: i64,
    /// Opt-in (`MergeReq.lines`): a file modified on BOTH sides is merged line by line when all three versions are text; false = a plain "both modified" conflict.
    pub lines: bool,
    /// With `lines`, same-point pure insertions of both sides are both kept (ours first, then theirs) instead of conflicting (`MergeReq.lines_mode` 2).
    pub lines_union: bool,
}
pub enum Begin {
    /// Nothing on the source that the target does not have.
    UpToDate,
    /// The target had nothing the source lacks: re-pointed in O(1). (merge commit id, layers abandoned)
    FastForward {
        commit: i64,
        abandoned: u64,
        changed: u64,
    },
    Job(Box<Job>),
    /// More than one maximal common ancestor (criss-cross merges): the base is ambiguous, nothing is merged (both sides were frozen).
    Ambiguous(Vec<i64>),
}

/// One transaction: decides fast-forward / up to date / divergent. A divergent merge freezes both branches, creates the staging layer and locks the target.
pub async fn begin(ldb: &mut impl Store, vol: &str, source: &str, target: &str, optimistic: bool) -> R<Begin> {
    // a tag is not a merge endpoint (fork it first: CreateBranch from_ref=<tag>); never a target, immutable
    if fsops::get_tag(ldb, source).await?.is_some() || fsops::get_tag(ldb, target).await?.is_some() {
        return Err(BloomFsError::Errno(22));
    }
    let (s, t) = (get_branch(ldb, source).await?, get_branch(ldb, target).await?);
    if s.name == t.name {
        return errno(EINVAL);
    }
    let (sv, tv) = (
        stack_from(ldb, vol, s.head_layer).await?,
        stack_from(ldb, vol, t.head_layer).await?,
    );
    let (sset, tset): (BTreeSet<i64>, BTreeSet<i64>) =
        (sv.stack.iter().copied().collect(), tv.stack.iter().copied().collect());
    let s_only: Vec<i64> = sv.stack.iter().copied().filter(|l| !tset.contains(l)).collect();
    let t_only: Vec<i64> = tv.stack.iter().copied().filter(|l| !sset.contains(l)).collect();
    // Up to date: the source has nothing the target lacks. Either (1) no layer only the source has carries anything to merge (orphan rows and orphan tombstones are bookkeeping of
    // the branch, never merged), or (2) the target's history already contains the source's last commit (a merge of it was applied before: a repeated merge after a three-way
    // merge, whose result is a NEW layer of the target, so the layers alone cannot tell) and the source has written nothing since. Neither commits nor changes anything.
    if all_nothing_to_merge(ldb, &s_only).await? {
        return Ok(Begin::UpToDate);
    }
    if s.base_commit > 0
        && nothing_to_merge(ldb, s.head_layer).await?
        && is_ancestor(ldb, vol, s.base_commit, t.base_commit).await?
    {
        return Ok(Begin::UpToDate);
    }
    // fast-forward when the target has no REAL change since the common point: its own layers may hold bookkeeping only (orphan rows a commit moved into its head, e.g. the fork's
    // commit of a target that had deleted files, and the sweeper's tombstones), which counted as changes before and made such merges three-way
    if all_nothing_to_merge(ldb, &t_only).await? {
        let changed = ff_changed_paths(ldb, &s_only).await?;
        // fast-forward: freeze the source (its head becomes a commit), the target's new head sits on that frozen layer
        let cs = fsops::commit(ldb, &s.name, &format!("merge into {}", t.name), 0).await?;
        let (layer, _, _) = commit_rec_fresh(ldb, cs).await?;
        let mut t = get_branch(ldb, target).await?;
        let id = next(ldb, "commit").await?;
        ldb.store_record(&Commit {
            id,
            layer,
            parent1: t.base_commit,
            parent2: cs,
            message: format!("merge {}", s.name),
            time_ns: fsops::now_ns(),
        })
        .await?;
        let old_head = t.head_layer;
        t.head_layer = new_layer(ldb, layer).await?;
        t.base_commit = id;
        // the target's bookkeeping moves with it (as in `finish`): its orphan rows (unlinked-but-open files the sweeper still has to reap) and the tombstones the sweeper wrote in its head
        fsops::move_orphans(ldb, old_head, t.head_layer).await?;
        let (start, end) = (
            RawScanStartKey::From(vec![ElementOwned::Int(old_head)]),
            RawScanEndKey::KeyPrefix(vec![ElementOwned::Int(old_head)]),
        );
        let hv = View {
            stack: vec![t.head_layer],
            vol: vol.to_string(),
            locked: false,
            read_only: false,
        };
        for tomb in ldb
            .scan_raw_records::<Inode>(&start, &end, ScanLimit::Count(MAX_IDLE_TOMBS + 1))
            .await?
        {
            put_inode(ldb, &hv, &tomb).await?;
            ldb.delete_record(&tomb).await?;
        }
        ldb.store_record(&t).await?;
        return Ok(Begin::FastForward {
            commit: id,
            abandoned: t_only.len() as u64,
            changed,
        });
    }
    let cs = fsops::commit(ldb, &s.name, &format!("merge into {}", t.name), 0).await?;
    let ct = fsops::commit(ldb, &t.name, &format!("before merge of {}", s.name), 0).await?;
    let bases = common_ancestors(ldb, vol, cs, ct).await?;
    if bases.len() > 1 {
        return Ok(Begin::Ambiguous(bases));
    }
    let base = bases
        .first()
        .copied()
        .ok_or_else(|| BloomFsError::Invalid("no common ancestor commit".into()))?;
    let ((sl, _, _), (tl, _, _), (bl, _, _)) = (
        commit_rec_fresh(ldb, cs).await?,
        commit_rec_fresh(ldb, ct).await?,
        commit_rec(ldb, vol, base).await?,
    );
    let (theirs, ours, basev) = (
        stack_from(ldb, vol, sl).await?,
        stack_from(ldb, vol, tl).await?,
        stack_from(ldb, vol, bl).await?,
    );
    let mut t = get_branch(ldb, target).await?;
    let h2 = t.head_layer;
    // locked: z sits on the target's frozen commit, the target is marked and its writers wait. optimistic: z sits on the target's open head h2 (writers keep writing into h2),
    // nothing is marked; `finish_optimistic` freezes h2 and z together after checking that h2 is disjoint from everything the merge looked at.
    let z = new_layer(ldb, if optimistic { h2 } else { tl }).await?;
    if !optimistic {
        t.state = format!("merging:{z}");
        ldb.store_record(&t).await?;
    }
    let mut zs = vec![z];
    zs.extend(ours.stack.iter().copied());
    let zv = View {
        stack: zs,
        vol: vol.to_string(),
        locked: false,
        read_only: false,
    };
    Ok(Begin::Job(Box::new(Job {
        vol: vol.into(),
        source: s.name,
        target: t.name,
        s_commit: cs,
        t_commit: ct,
        base_commit: base,
        z,
        ours,
        theirs,
        base: basev,
        zv,
        optimistic,
        h2,
        lines: false,
        lines_union: false,
    })))
}
async fn commit_rec_fresh(ldb: &impl Store, id: i64) -> R<(i64, i64, i64)> {
    let c = ldb
        .load_record::<Commit>(&Commit::key(id)?, RecordReadMode::Serializable)
        .await?
        .map_or_else(|| errno(ENOENT), Ok)?;
    Ok((c.layer, c.parent1, c.parent2))
}

// ---------------------------------------------------------------- the plan
#[derive(Clone, Debug)]
pub enum Work {
    Dirent {
        parent: i64,
        name: String,
        ino: i64,
        kind: i64,
        whiteout: bool,
    },
    Inode(Inode),
    Tomb(i64),
    /// Copy the theirs-effective chunks `first..=last` of `ino` into the staging layer (a hole chunk where only ours has data).
    Chunks {
        ino: i64,
        first: i64,
        last: i64,
    },
    /// The line-merged text of `ino`, written whole into the staging layer (chunks `0..` of `data`, then empty chunks over any lower chunk beyond its end, up to chunk `old_last`).
    Content {
        ino: i64,
        data: std::sync::Arc<Vec<u8>>,
        old_last: i64,
        union: bool,
    },
    /// Block volumes: the same line-merged text as `Content`, but already uploaded to the chunk store by the server (one block per merge): one pointer row per chunk instead of inline data
    /// (PostgreSQL holds metadata only). Built by the server after planning, never by the planner.
    Ptr {
        ino: i64,
        refs: Vec<crate::model::ObjRef>,
        old_last: i64,
    },
    /// One xattr row for the staging layer (a value, or a tombstone `deleted` that hides the name from the layers below).
    Xattr {
        ino: i64,
        name: String,
        value: Vec<u8>,
        deleted: bool,
    },
}
#[derive(Clone, Debug)]
pub struct RawConflict {
    pub parent: i64,
    pub name: String,
    pub ino: i64,
    pub reason: String,
}

#[derive(Clone, Debug)]
enum KeyDec {
    Same,
    Put(Ent),
    Whiteout(Ent),
    Conflict(String),
    /// Rename-over with `lines` (see [`rename_over`]): the name keeps ours' inode `ours`, whose content becomes the line merge of `base` (fork point), `ours` and `theirs` (inode numbers;
    /// one of ours / theirs may be `base` itself, edited in place). The content is merged in the inode phase ([`plan_replaced`]).
    Lines {
        ours: i64,
        base: i64,
        theirs: i64,
    },
}
/// A name decided [`KeyDec::Lines`], by ours' inode at that name.
#[derive(Clone, Debug)]
struct Replaced {
    parent: i64,
    name: String,
    base: i64,
    theirs: i64,
}
#[derive(Clone, Debug)]
struct Decided {
    key: (i64, String),
    dec: KeyDec,
    b: Option<Ent>,
    o: Option<Ent>,
    t: Option<Ent>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Scan,
    XScan,
    Decide,
    Inodes,
    Apply,
    Conflicted,
}

pub struct Planner {
    pub job: Job,
    pub phase: Phase,
    scan_layers: Vec<(i64, bool)>,
    scan_i: usize,
    scan_after: Option<Vec<ElementOwned>>,
    /// The layers whose Xattr rows are scanned for candidate inodes (the delta layers), the position, and the inodes found
    xscan_layers: Vec<i64>,
    xscan_i: usize,
    xscan_after: Option<Vec<ElementOwned>>,
    xattr_cands: BTreeSet<i64>,
    cand_dirents: BTreeSet<(i64, String)>,
    cand_inos: BTreeSet<i64>,
    /// link-count correction per inode: a name both sides changed IDENTICALLY (removed on both, or added on both) is counted once, not twice (overlayfs: both branches clean the same workdir name)
    nlink_adj: BTreeMap<i64, i64>,
    remap: BTreeMap<i64, i64>,
    new_remap: BTreeMap<i64, i64>,
    keys: Vec<(i64, String)>,
    key_i: usize,
    decided: Vec<Decided>,
    /// Keys / inodes planned CONCURRENTLY per sub-batch of a decide / inodes step (adaptive: halved after a slow sub-batch, doubled after a fast one); 0 = the default page
    decide_sub: usize,
    ino_sub: usize,
    ino_list: Vec<i64>,
    ino_i: usize,
    put_inos: BTreeSet<i64>,
    seen_inos: BTreeSet<i64>,
    renamed_o: BTreeSet<i64>,
    renamed_t: BTreeSet<i64>,
    /// Rename-over names merged line by line (by ours' inode), and the other inodes of those names (the replaced base file, theirs' new file): their own per-inode plan is skipped.
    replaced: BTreeMap<i64, Replaced>,
    replaced_skip: BTreeSet<i64>,
    pub work: Vec<Work>,
    pub conflicts: Vec<RawConflict>,
    pub conflicts_total: u64,
    pub auto_resolved: u64,
    /// Files merged line by line, and the bytes of their merged text held in `work` (capped).
    pub lines_merged: u64,
    pub lines_union: u64,
    content_bytes: usize,
    pub xattr_changes: u64,
    /// Files whose line merge found overlapping hunks / was refused as not mergeable text (counted over ALL conflicts, the reported list is capped).
    pub lines_conflicts: u64,
    pub lines_refused: u64,
}
/// The keys a merge depends on (see [`Planner::touch`]).
#[derive(Clone, Debug, Default)]
pub struct Touch {
    pub dirents: HashSet<(i64, String)>,
    pub inos: HashSet<i64>,
    pub deleted_dirs: HashSet<i64>,
    /// directories whose children set the merge rewrites (both ends of a directory unification): a write that adds a child there is an overlap. A directory the merge only LOOKED at
    /// (a candidate created on the target since the fork, whose theirs side is unchanged) is not here: a new child in it cannot be shadowed by anything the merge writes.
    pub rewritten_dirs: HashSet<i64>,
}

pub enum StepOut {
    /// `consumed` = scan entries FULLY read by this step (the planner advances by it); `after` = the continuation page of the entry that overflowed its page (if any).
    Scan {
        dirents: Vec<(i64, String)>,
        inos: Vec<i64>,
        after: Option<Vec<ElementOwned>>,
        consumed: usize,
    },
    XScan {
        inos: Vec<i64>,
        after: Option<Vec<ElementOwned>>,
        consumed: usize,
    },
    Decide {
        decided: Vec<Decided>,
        new_remap: Vec<(i64, i64)>,
        auto: u64,
        next_sub: usize,
    },
    Inodes {
        work: Vec<Work>,
        conflicts: Vec<RawConflict>,
        auto: u64,
        consumed: usize,
        next_sub: usize,
    },
}

/// Wall-clock budget of one merge step (one transaction, kept short): a step stops starting new sub-batches once it has run this long.
const STEP_BUDGET: std::time::Duration = std::time::Duration::from_millis(1500);
/// Adaptive sub-batch size: halved after a sub-batch slower than 1 s (a deep layer stack), doubled after one faster than 250 ms, within 1..=max.
fn adapt_sub(cur: usize, max_sub_ms: u64, max: usize) -> usize {
    if max_sub_ms > 1000 {
        (cur / 2).max(1)
    } else if max_sub_ms < 250 {
        (cur * 2).min(max)
    } else {
        cur
    }
}

impl Planner {
    #[must_use]
    pub fn new(job: Job) -> Self {
        // layers whose records can make two of the three views differ: everything not common to all three stacks
        let (o, t, b): (BTreeSet<i64>, BTreeSet<i64>, BTreeSet<i64>) = (
            job.ours.stack.iter().copied().collect(),
            job.theirs.stack.iter().copied().collect(),
            job.base.stack.iter().copied().collect(),
        );
        let all: BTreeSet<i64> = o.iter().chain(t.iter()).chain(b.iter()).copied().collect();
        let mut scan_layers = vec![];
        for l in all {
            if !(o.contains(&l) && t.contains(&l) && b.contains(&l)) {
                scan_layers.push((l, true));
                scan_layers.push((l, false));
            }
        }
        let xscan_layers: Vec<i64> = scan_layers.iter().filter(|(_, d)| *d).map(|(l, _)| *l).collect();
        Self {
            job,
            phase: Phase::Scan,
            scan_layers,
            scan_i: 0,
            scan_after: None,
            xscan_layers,
            xscan_i: 0,
            xscan_after: None,
            xattr_cands: BTreeSet::new(),
            xattr_changes: 0,
            cand_dirents: BTreeSet::new(),
            cand_inos: BTreeSet::new(),
            nlink_adj: BTreeMap::new(),
            remap: BTreeMap::new(),
            new_remap: BTreeMap::new(),
            keys: vec![],
            key_i: 0,
            decided: vec![],
            decide_sub: 1,
            ino_sub: 1,
            ino_list: vec![],
            ino_i: 0,
            put_inos: BTreeSet::new(),
            seen_inos: BTreeSet::new(),
            renamed_o: BTreeSet::new(),
            renamed_t: BTreeSet::new(),
            replaced: BTreeMap::new(),
            replaced_skip: BTreeSet::new(),
            work: vec![],
            conflicts: vec![],
            conflicts_total: 0,
            auto_resolved: 0,
            lines_merged: 0,
            lines_union: 0,
            content_bytes: 0,
            lines_conflicts: 0,
            lines_refused: 0,
        }
    }
    /// What the optimistic swap must protect, for the optimistic swap: every candidate dirent key (raw and normalized) and decided key, every key/inode/chunk range of the work list (what the merge
    /// WRITES), both ends of the directory unifications, and the directories the merge removes. Inodes that were only read are not in the set (see below).
    #[must_use]
    pub fn touch(&self) -> Touch {
        let mut t = Touch::default();
        t.dirents.extend(self.cand_dirents.iter().cloned());
        t.dirents.extend(self.keys.iter().cloned());
        // Only inodes the merge WRITES or rewrites count (work items below, `put_inos`, both ends of a unification). An inode the merge merely LOOKED at (a candidate created on the target
        // since the fork whose theirs side is unchanged, an inode named by a decided dirent) produces no record in the staging layer, so a later write to it cannot be shadowed or lost: the
        // final view shows the writer's version. Every key the merge decided stays in `dirents` (a writer re-creating a decided name is still an overlap).
        t.inos.extend(self.put_inos.iter().copied());
        for (a, b) in &self.remap {
            t.inos.insert(*a);
            t.inos.insert(*b);
            t.rewritten_dirs.insert(*a);
            t.rewritten_dirs.insert(*b);
        }
        for w in &self.work {
            match w {
                Work::Dirent {
                    parent,
                    name,
                    ino,
                    kind,
                    whiteout,
                } => {
                    t.dirents.insert((*parent, name.clone()));
                    t.inos.insert(*ino);
                    if *whiteout && *kind == 4 {
                        t.deleted_dirs.insert(*ino);
                    }
                }
                Work::Inode(i) => {
                    t.inos.insert(i.ino);
                }
                Work::Tomb(ino)
                | Work::Chunks { ino, .. }
                | Work::Content { ino, .. }
                | Work::Ptr { ino, .. }
                | Work::Xattr { ino, .. } => {
                    t.inos.insert(*ino);
                }
            }
        }
        t
    }
    #[must_use]
    pub fn changed_paths(&self) -> u64 {
        self.work
            .iter()
            .filter(|w| matches!(w, Work::Dirent { .. } | Work::Inode(_) | Work::Tomb(_)))
            .count() as u64
    }

    /// Inodes planned per step (one transaction). Line merging reads up to three 1 MiB versions per file, so the page is smaller then; unchanged (300) when `lines` is off.
    fn ino_page(&self) -> usize {
        if self.job.lines { 32 } else { 300 }
    }
    fn canon(&self, p: i64) -> i64 {
        self.remap.get(&p).copied().unwrap_or(p)
    }
    fn normalized_keys(&self) -> Vec<(i64, String)> {
        self.cand_dirents
            .iter()
            .map(|(p, n)| (self.canon(*p), n.clone()))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    /// One read-only step (call it inside a transaction; the reads are idempotent). The result is folded in with [`Planner::absorb`] AFTER the transaction succeeded.
    /// Name of the current phase (timing logs).
    #[must_use]
    pub fn phase_name(&self) -> &'static str {
        match self.phase {
            Phase::Scan => "scan",
            Phase::XScan => "xscan",
            Phase::Decide => "decide",
            Phase::Inodes => "inodes",
            Phase::Apply => "apply",
            Phase::Conflicted => "conflicted",
        }
    }
    pub async fn step(&self, ldb: &impl Store) -> R<StepOut> {
        match self.phase {
            Phase::Scan => self.step_scan(ldb).await,
            Phase::XScan => self.step_xscan(ldb).await,
            Phase::Decide => self.step_decide(ldb).await,
            Phase::Inodes => self.step_inodes(ldb).await,
            Phase::Apply | Phase::Conflicted => errno(EINVAL),
        }
    }

    /// First pages of up to 64 (layer, kind) entries are read CONCURRENTLY in one transaction (one transaction per entry would cost a merge over a deep layer stack 100+ round trips); an entry whose page is full
    /// ends the batch there (its continuation is paged one transaction at a time).
    async fn step_scan(&self, ldb: &impl Store) -> R<StepOut> {
        if self.scan_after.is_some() {
            let (dirents, inos, after) = scan_page(ldb, &self.scan_layers, self.scan_i, &self.scan_after).await?;
            let consumed = usize::from(after.is_none());
            return Ok(StepOut::Scan {
                dirents,
                inos,
                after,
                consumed,
            });
        }
        let end = (self.scan_i + 64).min(self.scan_layers.len());
        let res =
            futures::future::join_all((self.scan_i..end).map(|i| scan_page(ldb, &self.scan_layers, i, &None))).await;
        let (mut dirents, mut inos, mut consumed, mut cont) = (vec![], vec![], 0usize, None);
        for r in res {
            let (d, i, nx) = r?;
            dirents.extend(d);
            inos.extend(i);
            match nx {
                Some(a) => {
                    cont = Some(a);
                    break;
                }
                None => consumed += 1,
            }
        }
        Ok(StepOut::Scan {
            dirents,
            inos,
            after: cont,
            consumed,
        })
    }

    async fn step_decide(&self, ldb: &impl Store) -> R<StepOut> {
        const PAGE: usize = 1000;
        let inv: BTreeMap<i64, i64> = self.remap.iter().map(|(t, o)| (*o, *t)).collect();
        let m = &self.remap;
        let tmap = |e: Ent| -> Ent {
            if e.1 == 4 {
                (m.get(&e.0).copied().unwrap_or(e.0), 4)
            } else {
                e
            }
        };
        let end = (self.key_i + PAGE).min(self.keys.len());
        let ent = |d: Option<Dirent>| d.map(|d| (d.ino, d.kind));
        // TIME-BOUNDED: the page is read in sub-batches of `decide_sub` keys, concurrently inside a sub-batch, one after the other across sub-batches; the step stops once STEP_BUDGET is spent and
        // returns what it decided (absorb advances by decided.len()), so a deep layer stack never makes one transaction run long
        let mut sub = self.decide_sub.max(1);
        let t_step = std::time::Instant::now();
        let mut reads: Vec<((i64, String), Option<Ent>, Option<Ent>, Option<Ent>, Option<Over>)> = vec![];
        let mut at = self.key_i;
        while at < end {
            let sub_end = (at + sub).min(end);
            let t_sub = std::time::Instant::now();
            let futs = self.keys[at..sub_end].iter().map(|(pn, n)| {
                let pt = inv.get(pn).copied().unwrap_or(*pn);
                let j = &self.job;
                async move {
                    let (b, o, t) = futures::future::join3(
                        get_dirent(ldb, &j.base, *pn, n),
                        get_dirent(ldb, &j.ours, *pn, n),
                        get_dirent(ldb, &j.theirs, pt, n),
                    )
                    .await;
                    let (b, o, t) = (ent(b?), ent(o?), ent(t?).map(&tmap));
                    let over = rename_over(ldb, j, b, o, t).await?;
                    Ok::<_, BloomFsError>(((*pn, n.clone()), b, o, t, over))
                }
            });
            for r in futures::future::join_all(futs).await {
                reads.push(r?);
            }
            sub = adapt_sub(sub, t_sub.elapsed().as_millis() as u64, 1000); // the next sub-batch of THIS step already uses the measured speed
            at = sub_end;
            if t_step.elapsed() >= STEP_BUDGET {
                break;
            }
        }
        let mut decided = vec![];
        let mut new_remap = vec![];
        let mut auto = 0;
        for r in reads {
            let (key, b, o, t, over) = (r.0, r.1, r.2, r.3, r.4);
            let dec = if let Some(over) = over {
                match over {
                    Over::Identical => {
                        auto += 1;
                        KeyDec::Same
                    }
                    Over::Lines => KeyDec::Lines {
                        ours: o.map_or(0, |e| e.0),
                        base: b.map_or(0, |e| e.0),
                        theirs: t.map_or(0, |e| e.0),
                    },
                }
            } else if t == b || o == t {
                KeyDec::Same
            } else if o == b {
                match (t, o) {
                    (Some(e), _) => KeyDec::Put(e),
                    (None, Some(oe)) => KeyDec::Whiteout(oe),
                    (None, None) => KeyDec::Same, /* t == b: taken above */
                }
            } else {
                match (b, o, t) {
                    (_, Some(oe), Some(te)) if oe.1 == 4 && te.1 == 4 => {
                        // both created a directory under the same name: unify them (theirs' children are re-parented onto ours)
                        // `te.0` is already mapped; the raw theirs ino is the one to remap, find it through the unmapped read below
                        let raw = get_dirent(ldb, &self.job.theirs, inv.get(&key.0).copied().unwrap_or(key.0), &key.1)
                            .await?
                            .map(|d| d.ino);
                        if let Some(raw) = raw {
                            if raw != oe.0 && !self.remap.contains_key(&raw) {
                                new_remap.push((raw, oe.0));
                            }
                        }
                        KeyDec::Same
                    }
                    (None, Some(oe), Some(te))
                        if oe.1 != 4 && te.1 != 4 && same_new_file(ldb, &self.job, oe.0, te.0).await? =>
                    {
                        auto += 1;
                        KeyDec::Same
                    }
                    // two overlay sessions that each whiteout the same lower entry made two distinct but indistinguishable 0:0 character devices: nothing to choose between, ours stays
                    (_, Some(oe), Some(te))
                        if oe.1 != 4
                            && te.1 != 4
                            && oe.0 != te.0
                            && same_whiteout(ldb, &self.job, oe.0, te.0).await? =>
                    {
                        auto += 1;
                        KeyDec::Same
                    }
                    (None, Some(_), Some(_)) => KeyDec::Conflict("both created".into()),
                    (Some(_), None, Some(_)) | (Some(_), Some(_), None) => KeyDec::Conflict("delete vs modify".into()),
                    _ => KeyDec::Conflict("both changed".into()),
                }
            };
            decided.push(Decided { key, dec, b, o, t });
        }
        Ok(StepOut::Decide {
            decided,
            new_remap,
            auto,
            next_sub: sub,
        })
    }

    async fn step_xscan(&self, ldb: &impl Store) -> R<StepOut> {
        if self.xscan_after.is_some() {
            let (inos, after) = xattr_scan_page(ldb, self.xscan_layers[self.xscan_i], &self.xscan_after).await?;
            let consumed = usize::from(after.is_none());
            return Ok(StepOut::XScan { inos, after, consumed });
        }
        let end = (self.xscan_i + 64).min(self.xscan_layers.len());
        let res =
            futures::future::join_all((self.xscan_i..end).map(|i| xattr_scan_page(ldb, self.xscan_layers[i], &None)))
                .await;
        let (mut all, mut consumed, mut cont) = (vec![], 0usize, None);
        for r in res {
            let (i, nx) = r?;
            all.extend(i);
            match nx {
                Some(a) => {
                    cont = Some(a);
                    break;
                }
                None => consumed += 1,
            }
        }
        Ok(StepOut::XScan {
            inos: all,
            after: cont,
            consumed,
        })
    }

    async fn step_inodes(&self, ldb: &impl Store) -> R<StepOut> {
        let end = (self.ino_i + self.ino_page()).min(self.ino_list.len());
        // TIME-BOUNDED, like step_decide: sub-batches of `ino_sub` inodes (default: the page), stop after STEP_BUDGET, report how many inodes were planned
        let mut sub = if self.ino_sub == 0 { 1 } else { self.ino_sub }.max(1);
        let t_step = std::time::Instant::now();
        let (mut work, mut conflicts, mut auto) = (vec![], vec![], 0);
        let mut at = self.ino_i;
        while at < end {
            let sub_end = (at + sub).min(end);
            let t_sub = std::time::Instant::now();
            let futs = self.ino_list[at..sub_end].iter().map(|ino| async move {
                // a rename-over name merged line by line: ours' inode carries the result, the replaced base file and theirs' new file need no plan of their own
                if let Some(r) = self.replaced.get(ino) {
                    return plan_replaced(ldb, &self.job, *ino, r).await;
                }
                if self.replaced_skip.contains(ino) {
                    return Ok((vec![], vec![], 0));
                }
                plan_inode(
                    ldb,
                    &self.job,
                    *ino,
                    self.put_inos.contains(ino),
                    (self.renamed_o.contains(ino), self.renamed_t.contains(ino)),
                    self.nlink_adj.get(ino).copied().unwrap_or(0),
                )
                .await
            });
            for r in futures::future::join_all(futs).await {
                let (w, c, a) = r?;
                work.extend(w);
                conflicts.extend(c);
                auto += a;
            }
            // The xattrs of the candidate inodes that have Xattr rows in a delta layer (three-way per name). The result inode of a rename-over line merge keeps ours' xattrs (the staging layer sits on ours).
            let xfuts = self.ino_list[at..sub_end]
                .iter()
                .filter(|i| self.xattr_cands.contains(*i) && !self.replaced.contains_key(*i))
                .map(|ino| plan_xattrs(ldb, &self.job, *ino, self.put_inos.contains(ino)));
            for r in futures::future::join_all(xfuts).await {
                let (w, c, a) = r?;
                work.extend(w);
                conflicts.extend(c);
                auto += a;
            }
            sub = adapt_sub(sub, t_sub.elapsed().as_millis() as u64, self.ino_page());
            at = sub_end;
            if t_step.elapsed() >= STEP_BUDGET {
                break;
            }
        }
        Ok(StepOut::Inodes {
            work,
            conflicts,
            auto,
            consumed: at - self.ino_i,
            next_sub: sub,
        })
    }

    /// Fold a successful step in; returns true while more steps are needed.
    pub fn absorb(&mut self, out: StepOut) -> R<bool> {
        match out {
            StepOut::Scan {
                dirents,
                inos,
                after,
                consumed,
            } => {
                self.cand_dirents.extend(dirents);
                self.cand_inos.extend(inos);
                if self.cand_dirents.len() + self.cand_inos.len() > MAX_CHANGED_PATHS {
                    return Err(BloomFsError::TooLarge(format!(
                        "merge too large: more than {MAX_CHANGED_PATHS} changed paths"
                    )));
                }
                self.scan_i += consumed;
                self.scan_after = after;
                if self.scan_i >= self.scan_layers.len() {
                    if self.xscan_layers.is_empty() {
                        self.keys = self.normalized_keys();
                        self.key_i = 0;
                        self.phase = Phase::Decide;
                    } else {
                        self.phase = Phase::XScan;
                    }
                }
            }
            StepOut::Decide {
                decided,
                new_remap,
                auto,
                next_sub,
            } => {
                self.decide_sub = next_sub;
                self.key_i += decided.len();
                self.auto_resolved += auto;
                self.decided.extend(decided);
                for (a, b) in new_remap {
                    self.new_remap.insert(a, b);
                }
                if self.key_i >= self.keys.len() {
                    if self.new_remap.is_empty() {
                        self.finish_decide();
                    } else {
                        // new unifications change which keys belong together: run the whole decision pass again with them
                        let nr = std::mem::take(&mut self.new_remap);
                        self.remap.extend(nr);
                        self.keys = self.normalized_keys();
                        self.key_i = 0;
                        self.decided.clear();
                        self.auto_resolved = 0;
                    }
                }
            }
            StepOut::XScan { inos, after, consumed } => {
                self.cand_inos.extend(inos.iter().copied());
                self.xattr_cands.extend(inos);
                if self.cand_dirents.len() + self.cand_inos.len() > MAX_CHANGED_PATHS {
                    return Err(BloomFsError::TooLarge(format!(
                        "merge too large: more than {MAX_CHANGED_PATHS} changed paths"
                    )));
                }
                self.xscan_i += consumed;
                self.xscan_after = after;
                if self.xscan_i >= self.xscan_layers.len() {
                    self.keys = self.normalized_keys();
                    self.key_i = 0;
                    self.phase = Phase::Decide;
                }
            }
            StepOut::Inodes {
                work,
                conflicts,
                auto,
                consumed,
                next_sub,
            } => {
                self.ino_sub = next_sub;
                self.ino_i = (self.ino_i + consumed).min(self.ino_list.len());
                for w in &work {
                    match w {
                        Work::Content { data, union, .. } => {
                            self.lines_merged += 1;
                            if *union {
                                self.lines_union += 1;
                            }
                            self.content_bytes += data.len();
                        }
                        Work::Xattr { .. } => {
                            self.xattr_changes += 1;
                        }
                        _ => {}
                    }
                }
                if self.content_bytes > MAX_CONTENT_BYTES {
                    return Err(BloomFsError::TooLarge(format!(
                        "merge too large: line-merged text above {} MiB",
                        MAX_CONTENT_BYTES >> 20
                    )));
                }
                self.work.extend(work);
                self.auto_resolved += auto;
                for c in conflicts {
                    if c.reason.starts_with("both modified lines") {
                        self.lines_conflicts += 1;
                    } else if c.reason.contains("not merged as text") {
                        self.lines_refused += 1;
                    }
                    self.conflicts_total += 1;
                    if self.conflicts.len() < MAX_CONFLICTS {
                        self.conflicts.push(c);
                    }
                }
                if self.work.len() > MAX_CHANGED_PATHS * 2 {
                    return Err(BloomFsError::TooLarge(format!(
                        "merge too large: more than {MAX_CHANGED_PATHS} changed paths"
                    )));
                }
                if self.ino_i >= self.ino_list.len() {
                    self.post_checks();
                }
            }
        }
        Ok(self.phase != Phase::Apply && self.phase != Phase::Conflicted)
    }
    fn finish_decide(&mut self) {
        // dirent works + whole-merge namespace checks that need every decision
        let mut added_o: BTreeMap<i64, BTreeSet<(i64, String)>> = BTreeMap::new();
        let (mut added_t, mut removed_o, mut removed_t): (
            BTreeMap<i64, BTreeSet<(i64, String)>>,
            BTreeMap<i64, BTreeSet<(i64, String)>>,
            BTreeMap<i64, BTreeSet<(i64, String)>>,
        ) = Default::default();
        let (mut deleted_dirs, mut parents_with_adds): (BTreeSet<i64>, BTreeMap<i64, (String, i64)>) =
            Default::default();
        let (mut moved_o, mut moved_t): (BTreeSet<i64>, BTreeSet<i64>) = Default::default();
        let decided = std::mem::take(&mut self.decided);
        for d in &decided {
            for e in [d.b, d.o, d.t].into_iter().flatten() {
                self.seen_inos.insert(e.0);
            }
            if d.o != d.b {
                if let Some(be) = d.b {
                    removed_o.entry(be.0).or_default().insert(d.key.clone());
                }
                if let Some(oe) = d.o {
                    added_o.entry(oe.0).or_default().insert(d.key.clone());
                    parents_with_adds.insert(d.key.0, (d.key.1.clone(), oe.0));
                }
            }
            if d.t != d.b {
                if let Some(be) = d.b {
                    removed_t.entry(be.0).or_default().insert(d.key.clone());
                }
                if let Some(te) = d.t {
                    added_t.entry(te.0).or_default().insert(d.key.clone());
                    parents_with_adds.insert(d.key.0, (d.key.1.clone(), te.0));
                }
            }
            // result is "gone" for a base directory that either side removed
            if let Some(be) = d.b {
                if be.1 == 4 && (d.o.is_none() || d.t.is_none()) && !matches!(d.dec, KeyDec::Conflict(_)) {
                    deleted_dirs.insert(be.0);
                }
            }
        }
        for (ino, _) in &removed_o {
            if added_o.contains_key(ino) {
                moved_o.insert(*ino);
            }
        }
        for (ino, _) in &removed_t {
            if added_t.contains_key(ino) {
                moved_t.insert(*ino);
            }
        }
        self.renamed_o = moved_o
            .iter()
            .copied()
            .filter(|i| removed_o.get(i) != added_o.get(i))
            .collect();
        self.renamed_t = moved_t
            .iter()
            .copied()
            .filter(|i| removed_t.get(i) != added_t.get(i))
            .collect();
        let is_dir_ino = |i: &i64| decided.iter().any(|d| d.b.is_some_and(|b| b.0 == *i && b.1 == 4));
        let dir_moved_o: Vec<i64> = moved_o.iter().copied().filter(|i| is_dir_ino(i)).collect();
        let dir_moved_t: Vec<i64> = moved_t.iter().copied().filter(|i| is_dir_ino(i)).collect();
        let mut raw: Vec<RawConflict> = vec![];
        if !dir_moved_o.is_empty() && !dir_moved_t.is_empty() {
            raw.push(RawConflict {
                parent: 0,
                name: String::new(),
                ino: dir_moved_t[0],
                reason: "concurrent directory renames (both branches moved directories)".into(),
            });
        }
        for (ino, ro) in &removed_o {
            if let (Some(rt), Some(ao), Some(at)) = (removed_t.get(ino), added_o.get(ino), added_t.get(ino)) {
                if ro.intersection(rt).next().is_some()
                    && ao != at
                    && !is_dir_ino(ino)
                    && let Some(k) = at.iter().next()
                {
                    raw.push(RawConflict {
                        parent: k.0,
                        name: k.1.clone(),
                        ino: *ino,
                        reason: "rename vs rename".into(),
                    });
                }
            }
        }
        for (p, (n, ino)) in &parents_with_adds {
            if deleted_dirs.contains(p) {
                raw.push(RawConflict {
                    parent: *p,
                    name: n.clone(),
                    ino: *ino,
                    reason: "add under deleted directory".into(),
                });
            }
        }
        for d in &decided {
            if let KeyDec::Conflict(r) = &d.dec {
                raw.push(RawConflict {
                    parent: d.key.0,
                    name: d.key.1.clone(),
                    ino: d.o.or(d.t).map_or(0, |e| e.0),
                    reason: r.clone(),
                });
            }
        }
        for c in raw {
            self.conflicts_total += 1;
            if self.conflicts.len() < MAX_CONFLICTS {
                self.conflicts.push(c);
            }
        }
        // link-count correction: the 3-way count (ours + theirs - base) counts a name that BOTH sides changed the same way twice. A name both removed (or replaced by the same inode on both) is one
        // removal, a name both added is one addition.
        for d in &decided {
            if !matches!(d.dec, KeyDec::Same) {
                continue;
            }
            let (bi, oi, ti) = (d.b.map(|e| e.0), d.o.map(|e| e.0), d.t.map(|e| e.0));
            if oi != ti || bi == oi {
                continue;
            }
            if let Some(bi) = bi {
                *self.nlink_adj.entry(bi).or_insert(0) += 1;
            }
            if let Some(oi) = oi {
                *self.nlink_adj.entry(oi).or_insert(0) -= 1;
            }
        }
        // works
        for d in &decided {
            match &d.dec {
                KeyDec::Put(e) => {
                    self.work.push(Work::Dirent {
                        parent: d.key.0,
                        name: d.key.1.clone(),
                        ino: e.0,
                        kind: e.1,
                        whiteout: false,
                    });
                    self.put_inos.insert(e.0);
                }
                KeyDec::Whiteout(e) => self.work.push(Work::Dirent {
                    parent: d.key.0,
                    name: d.key.1.clone(),
                    ino: e.0,
                    kind: e.1,
                    whiteout: true,
                }),
                _ => {}
            }
        }
        for d in &decided {
            if let KeyDec::Lines { ours, base, theirs } = d.dec {
                self.replaced.insert(
                    ours,
                    Replaced {
                        parent: d.key.0,
                        name: d.key.1.clone(),
                        base,
                        theirs,
                    },
                );
                for x in [base, theirs] {
                    if x != ours {
                        self.replaced_skip.insert(x);
                    }
                }
            }
        }
        let skip: BTreeSet<i64> = self.remap.keys().copied().collect(); // theirs' unified directories are never copied
        let mut inos: BTreeSet<i64> = self.cand_inos.iter().copied().filter(|i| !skip.contains(i)).collect();
        inos.extend(self.replaced.keys().copied()); // ours' inode of a rename-over line merge is planned even if no delta layer listed it
        self.ino_list = inos.into_iter().collect();
        self.ino_i = 0;
        self.phase = Phase::Inodes;
        if self.ino_list.is_empty() {
            self.post_checks();
        }
    }
    fn post_checks(&mut self) {
        self.phase = if self.conflicts_total > 0 {
            Phase::Conflicted
        } else {
            Phase::Apply
        };
    }
}

// ---------------------------------------------------------------- per-inode three-way
async fn try_inode(ldb: &impl Store, v: &View, ino: i64) -> R<Option<Inode>> {
    // an orphan (nlink 0: unlinked but kept for open file handles) is a deleted file for the merge
    match fsops::get_inode(ldb, v, ino).await {
        Ok(i) => Ok((i.nlink > 0).then_some(i)),
        Err(BloomFsError::Errno(ENOENT)) => Ok(None),
        Err(e) => Err(e),
    }
}
fn fields_eq(a: &Inode, b: &Inode) -> bool {
    a.mode == b.mode && a.uid == b.uid && a.gid == b.gid && a.rdev == b.rdev && a.symlink == b.symlink
}
async fn read_all(ldb: &impl Store, v: &View, ino: i64, size: i64) -> R<Vec<u8>> {
    let mut out = Vec::with_capacity(size.max(0) as usize);
    while (out.len() as i64) < size {
        let (d, _) = fsops::read(ldb, v, ino, out.len() as u64, 1 << 20).await?;
        if d.is_empty() {
            break;
        }
        out.extend(d);
    }
    Ok(out)
}
/// Two files created independently with the same type, attributes and bytes are the same file for the merge.
/// Both inodes are overlayfs-style whiteout nodes: character devices 0:0 with the same mode, owner and rdev (their times may differ).
async fn same_whiteout(ldb: &impl Store, j: &Job, ino_o: i64, ino_t: i64) -> R<bool> {
    let (a, b) = (
        try_inode(ldb, &j.ours, ino_o).await?,
        try_inode(ldb, &j.theirs, ino_t).await?,
    );
    let (Some(a), Some(b)) = (a, b) else { return Ok(false) };
    let wh = |i: &Inode| i.nlink > 0 && (i.mode & 0o170_000) == 0o020_000 && i.rdev == 0;
    Ok(wh(&a) && wh(&b) && a.mode == b.mode && a.uid == b.uid && a.gid == b.gid)
}
async fn same_new_file(ldb: &impl Store, j: &Job, ino_o: i64, ino_t: i64) -> R<bool> {
    let (a, b) = (
        try_inode(ldb, &j.ours, ino_o).await?,
        try_inode(ldb, &j.theirs, ino_t).await?,
    );
    let (Some(a), Some(b)) = (a, b) else { return Ok(false) };
    if !fields_eq(&a, &b) || a.size != b.size {
        return Ok(false);
    }
    if !is_reg(&a) {
        return Ok(true);
    }
    if a.size > BYTE_COMPARE_MAX {
        return Ok(false);
    }
    fsops::content_equal(ldb, &j.ours, ino_o, a.size, &j.theirs, ino_t, b.size).await // chunk rows first: pointer chunks cost no S3 request unless the rows cannot decide
}
/// Did the content of `side` change since `b`? (size, mtime, or for a re-written record with equal size/mtime: the bytes, up to BYTE_COMPARE_MAX)
async fn content_changed(ldb: &impl Store, j: &Job, sv: &View, side: &Inode, b: &Inode) -> R<bool> {
    if !is_reg(b) {
        return Ok(false);
    }
    if side.size != b.size {
        return Ok(true);
    }
    if side.layer == b.layer {
        return Ok(false);
    } // the very same record
    // a different record of the same size: a write, or only a touch (mtime) / chmod / link: the bytes decide. Big files are not read: their mtime decides.
    if side.size > BYTE_COMPARE_MAX {
        return Ok(side.mtime_ns != b.mtime_ns);
    }
    Ok(!fsops::content_equal(ldb, sv, side.ino, side.size, &j.base, b.ino, b.size).await?)
}
/// Chunk copy items are independent and at most 100 chunks (~3 MB) each, so the apply phase can run them in parallel transactions.
fn push_chunks(w: &mut Vec<Work>, ino: i64, first: i64, last: i64) {
    let mut f = first;
    while f <= last {
        let l = (f + 99).min(last);
        w.push(Work::Chunks { ino, first: f, last: l });
        f = l + 1;
    }
}
fn n_chunks(size: i64) -> i64 {
    (size.max(0) as u64).div_ceil(chunk() as u64) as i64
}

#[allow(clippy::too_many_lines)]
enum LineOut {
    Merged {
        bytes: std::sync::Arc<Vec<u8>>,
        identical: usize,
        unions: usize,
    },
    Conflict(String),
}
/// Both sides changed the content of a regular file: read the three versions (base = the fork point) and merge them line by line. Never writes; a refusal keeps the "both modified" conflict
/// (with the reason appended), so the merge stays all-or-nothing.
async fn line_merge(ldb: &impl Store, j: &Job, io: &Inode, it: &Inode, ib: &Inode) -> R<LineOut> {
    use crate::linemerge::{self, Merge3, NotText};
    let cap = linemerge::MAX_TEXT_BYTES as i64;
    if io.size > cap || it.size > cap || ib.size > cap {
        return Ok(LineOut::Conflict(format!(
            "both modified (not merged as text: {})",
            NotText::TooBig.describe()
        )));
    }
    let (b, o, t) = futures::future::try_join3(
        read_all(ldb, &j.base, ib.ino, ib.size),
        read_all(ldb, &j.ours, io.ino, io.size),
        read_all(ldb, &j.theirs, it.ino, it.size),
    )
    .await?;
    Ok(match linemerge::merge3_opts(&b, &o, &t, j.lines_union) {
        Merge3::Clean {
            bytes,
            identical,
            unions,
        } => LineOut::Merged {
            bytes: std::sync::Arc::new(bytes),
            identical,
            unions,
        },
        Merge3::Conflict(h) => LineOut::Conflict(linemerge::describe(&h)),
        Merge3::NotText(r) => LineOut::Conflict(format!("both modified (not merged as text: {})", r.describe())),
    })
}
/// What [`rename_over`] found at a name.
#[derive(Clone, Copy, Debug)]
enum Over {
    Identical,
    Lines,
}
/// RENAME-OVER: a name that held a regular file at the fork point and that ours and/or theirs now point at ANOTHER regular file, created since the fork (written aside, then renamed over the
/// name: `sed -i`, many editors, cargo). The name decision alone would say "both changed" (both sides replaced the file) or "delete vs modify" (one side replaced it, the other edited it in
/// place). Recognized only in the plain shape: one name per file on every side (nlink 1, no hard link), the replaced file gone on each side that replaced it, the new file absent at the fork
/// point, and a side that kept the old file changed its content. Then:
/// - both sides replaced it with the same type, attributes and bytes: `Identical` (resolved, ours stays), with or without `lines`;
/// - otherwise, with `lines` only: `Lines` (the three contents are merged like an in-place "both modified", see [`plan_replaced`]).
///
/// None = not this shape (symlinks, special files, directories, a type change, hard links, a rename from elsewhere): the plain decision stands, exactly as without this function.
async fn rename_over(ldb: &impl Store, j: &Job, b: Option<Ent>, o: Option<Ent>, t: Option<Ent>) -> R<Option<Over>> {
    let (Some(b), Some(o), Some(t)) = (b, o, t) else {
        return Ok(None);
    };
    if b.1 != 8 || o.1 != 8 || t.1 != 8 || o.0 == t.0 {
        return Ok(None);
    }
    let (o_new, t_new) = (o.0 != b.0, t.0 != b.0);
    if !(o_new && t_new) && !j.lines {
        return Ok(None);
    } // one side replaced, the other edited in place: only a line merge can join them
    let (ib, io, it) = futures::future::try_join3(
        try_inode(ldb, &j.base, b.0),
        try_inode(ldb, &j.ours, o.0),
        try_inode(ldb, &j.theirs, t.0),
    )
    .await?;
    let (Some(ib), Some(io), Some(it)) = (ib, io, it) else {
        return Ok(None);
    };
    let single = |i: &Inode| is_reg(i) && i.nlink == 1;
    if !(single(&ib) && single(&io) && single(&it)) {
        return Ok(None);
    }
    // a side that kept the old file must have changed its content (otherwise the other side's replacement simply wins, as before)
    if !o_new && !content_changed(ldb, j, &j.ours, &io, &ib).await? {
        return Ok(None);
    }
    if !t_new && !content_changed(ldb, j, &j.theirs, &it, &ib).await? {
        return Ok(None);
    }
    // each replacing side: the old file is gone there (not kept under another name), the new one did not exist at the fork point (not a file renamed from elsewhere)
    for (new, v, ino) in [(o_new, &j.ours, o.0), (t_new, &j.theirs, t.0)] {
        if new && (try_inode(ldb, v, b.0).await?.is_some() || try_inode(ldb, &j.base, ino).await?.is_some()) {
            return Ok(None);
        }
    }
    if o_new
        && t_new
        && fields_eq(&io, &it)
        && io.size == it.size
        && io.size <= BYTE_COMPARE_MAX
        && fsops::content_equal(ldb, &j.ours, o.0, io.size, &j.theirs, t.0, it.size).await?
    {
        return Ok(Some(Over::Identical));
    }
    Ok(j.lines.then_some(Over::Lines))
}
/// The inode part of a rename-over name decided [`KeyDec::Lines`]: ours' file at that name (`ino`, the target's inode: ours' new file, or the old file ours edited in place) gets the merge of the
/// three contents, with the rules of the in-place "both modified" line merge (same bytes on both sides: resolved; theirs' bytes equal the fork point's: ours' stay; otherwise [`line_merge`],
/// whose refusals keep the same reasons and are reported at the name). Attributes are merged three-way against the fork point's file like an in-place edit (mode, uid, gid: a side that kept the
/// base value takes the other side's); size, mtime (the later of the two), atime and ctime as there; nlink and xattrs stay ours'. Theirs' new inode is never copied.
async fn plan_replaced(ldb: &impl Store, j: &Job, ino: i64, r: &Replaced) -> R<(Vec<Work>, Vec<RawConflict>, u64)> {
    let conflict = |reason: &str| RawConflict {
        parent: r.parent,
        name: r.name.clone(),
        ino,
        reason: reason.into(),
    };
    let (ib, io, it) = futures::future::try_join3(
        try_inode(ldb, &j.base, r.base),
        try_inode(ldb, &j.ours, ino),
        try_inode(ldb, &j.theirs, r.theirs),
    )
    .await?;
    // decided on these same frozen views a moment ago: cannot be missing; if it is, the name keeps its plain conflict
    let (Some(ib), Some(io), Some(it)) = (ib, io, it) else {
        return Ok((vec![], vec![conflict("both changed")], 0));
    };
    let mut m = io.clone();
    let (mut conflicts, mut auto) = (vec![], 0u64);
    macro_rules! field {
        ($f:ident, $name:expr) => {
            if it.$f != ib.$f {
                if io.$f == ib.$f {
                    m.$f = it.$f.clone();
                } else if io.$f != it.$f {
                    conflicts.push(conflict(concat!("both changed ", $name)));
                } else {
                    auto += 1;
                }
            }
        };
    }
    field!(mode, "mode");
    field!(uid, "uid");
    field!(gid, "gid");
    let mut merged: Option<std::sync::Arc<Vec<u8>>> = None;
    let mut union_used = false;
    let same = io.size == it.size
        && io.size <= BYTE_COMPARE_MAX
        && fsops::content_equal(ldb, &j.ours, ino, io.size, &j.theirs, r.theirs, it.size).await?;
    if same {
        auto += 1;
        m.mtime_ns = io.mtime_ns.max(it.mtime_ns);
    } else if it.size == ib.size
        && it.size <= BYTE_COMPARE_MAX
        && fsops::content_equal(ldb, &j.theirs, r.theirs, it.size, &j.base, r.base, ib.size).await?
    { /* theirs kept the fork point's bytes: ours' stay */
    } else {
        match line_merge(ldb, j, &io, &it, &ib).await? {
            LineOut::Merged {
                bytes,
                identical,
                unions,
            } => {
                auto += 1 + identical as u64;
                union_used = unions > 0;
                m.size = bytes.len() as i64;
                m.mtime_ns = io.mtime_ns.max(it.mtime_ns);
                merged = Some(bytes);
            }
            LineOut::Conflict(reason) => conflicts.push(conflict(&reason)),
        }
    }
    m.atime_ns = io.atime_ns.max(it.atime_ns);
    m.ctime_ns = io.ctime_ns.max(it.ctime_ns);
    if !conflicts.is_empty() {
        return Ok((vec![], conflicts, 0));
    }
    let mut w = vec![];
    if m != io || merged.is_some() {
        w.push(Work::Inode(m.clone()));
    }
    // empty chunks over ours' rows beyond the merged end (ours' inode is the fork point's file when ours edited it in place: its rows reach as far as the bigger of the two sizes)
    let old_last = n_chunks(io.size).max(if ino == r.base { n_chunks(ib.size) } else { 0 }) - 1;
    if let Some(data) = merged {
        w.push(Work::Content {
            ino,
            data,
            union: union_used,
            old_last,
        });
    }
    Ok((w, vec![], auto))
}
async fn plan_inode(
    ldb: &impl Store,
    j: &Job,
    ino: i64,
    put: bool,
    renamed: (bool, bool),
    nlink_adj: i64,
) -> R<(Vec<Work>, Vec<RawConflict>, u64)> {
    let (ib, io, it) = (
        try_inode(ldb, &j.base, ino).await?,
        try_inode(ldb, &j.ours, ino).await?,
        try_inode(ldb, &j.theirs, ino).await?,
    );
    let conflict = |reason: &str| RawConflict {
        parent: 0,
        name: String::new(),
        ino,
        reason: reason.into(),
    };
    let Some(ib) = ib else {
        // created on one side: only theirs' new inodes that a merged dirent refers to are copied
        return Ok(match (io, it) {
            (None, Some(it)) if put => {
                let mut w = vec![Work::Inode(it.clone())];
                if is_reg(&it) && it.size > 0 {
                    push_chunks(&mut w, ino, 0, n_chunks(it.size) - 1);
                }
                (w, vec![], 0)
            }
            _ => (vec![], vec![], 0),
        });
    };
    let dir = is_dir(&ib);
    let nl = |x: &Option<Inode>| -> i64 {
        match x {
            None => 0,
            Some(_) if dir => 1,
            Some(i) => i.nlink.max(0),
        }
    };
    let n = nl(&io) + nl(&it) - if dir { 1 } else { ib.nlink.max(0) } + if dir { 0 } else { nlink_adj };
    // what changed on each side (fields; content)
    let (fo, ft, co, ct) = {
        let fo = io.as_ref().map(|i| !fields_eq(i, &ib));
        let ft = it.as_ref().map(|i| !fields_eq(i, &ib));
        let co = match &io {
            Some(i) => content_changed(ldb, j, &j.ours, i, &ib).await?,
            None => false,
        };
        let ct = match &it {
            Some(i) => content_changed(ldb, j, &j.theirs, i, &ib).await?,
            None => false,
        };
        (fo, ft, co, ct)
    };
    // explicit contract: a name change on one side combined with a change of the same file on the other is ambiguous, it is refused
    if (renamed.0 && (ft == Some(true) || ct)) || (renamed.1 && (fo == Some(true) || co)) {
        return Ok((vec![], vec![conflict("rename vs edit")], 0));
    }
    match (io, it) {
        (None, None) => Ok((vec![], vec![], 0)),
        (Some(io), None) => {
            if fo == Some(true) || co {
                return Ok((vec![], vec![conflict("delete vs modify")], 0));
            }
            // ours kept the file under a NEW name while theirs deleted it: the counter below would reach 0 (the removed name is counted twice, once per side) and tombstone an inode ours
            // still names. Ambiguous like every rename-vs-change pair: refused (found by the random differential, seed 1: /del/x renamed to /dirT/mv1_3 on the target, deleted on theirs).
            if renamed.0 {
                return Ok((vec![], vec![conflict("rename vs delete")], 0));
            }
            if n <= 0 {
                tracing::info!(
                    ino,
                    n,
                    base_nlink = ib.nlink,
                    ours_nlink = io.nlink,
                    renamed_o = renamed.0,
                    renamed_t = renamed.1,
                    case = "ours-only",
                    "merge-tomb: inode tombstoned by the link count"
                );
                return Ok((vec![Work::Tomb(ino)], vec![], 0));
            }
            let mut m = io;
            if !dir {
                m.nlink = n;
            }
            Ok((vec![Work::Inode(m)], vec![], 0))
        }
        (None, Some(it)) => {
            if renamed.1 {
                return Ok((vec![], vec![conflict("rename vs delete")], 0));
            } // theirs kept the file under a new name, ours deleted it: its new dirent would dangle
            if ft == Some(true) || ct || nl(&Some(it)) != nl(&Some(ib)) {
                return Ok((vec![], vec![conflict("delete vs modify")], 0));
            }
            Ok((vec![], vec![], 0))
        }
        (Some(io), Some(it)) => {
            let mut m = io.clone();
            let mut conflicts = vec![];
            let mut auto = 0;
            macro_rules! field {
                ($f:ident, $name:expr) => {
                    if it.$f != ib.$f {
                        if io.$f == ib.$f {
                            m.$f = it.$f.clone();
                        } else if io.$f != it.$f {
                            conflicts.push(conflict(concat!("both changed ", $name)));
                        } else {
                            auto += 1;
                        }
                    }
                };
            }
            field!(mode, "mode");
            field!(uid, "uid");
            field!(gid, "gid");
            field!(rdev, "rdev");
            field!(symlink, "symlink target");
            let mut copy_data = false;
            let mut merged: Option<std::sync::Arc<Vec<u8>>> = None;
            let mut union_used = false;
            if ct && !co {
                m.size = it.size;
                m.mtime_ns = it.mtime_ns;
                copy_data = is_reg(&it);
            } else if ct && co {
                let same = it.size == io.size
                    && is_reg(&it)
                    && it.size <= BYTE_COMPARE_MAX
                    && fsops::content_equal(ldb, &j.ours, ino, io.size, &j.theirs, ino, it.size).await?;
                if same {
                    auto += 1;
                    m.mtime_ns = io.mtime_ns.max(it.mtime_ns);
                } else if j.lines && is_reg(&io) && is_reg(&it) && is_reg(&ib) {
                    match line_merge(ldb, j, &io, &it, &ib).await? {
                        LineOut::Merged {
                            bytes,
                            identical,
                            unions,
                        } => {
                            auto += 1 + identical as u64;
                            union_used = unions > 0;
                            m.size = bytes.len() as i64;
                            m.mtime_ns = io.mtime_ns.max(it.mtime_ns);
                            merged = Some(bytes);
                        }
                        LineOut::Conflict(reason) => conflicts.push(conflict(&reason)),
                    }
                } else {
                    conflicts.push(conflict("both modified"));
                }
            }
            m.atime_ns = io.atime_ns.max(it.atime_ns);
            m.ctime_ns = io.ctime_ns.max(it.ctime_ns);
            if !dir {
                m.nlink = n;
            }
            if !conflicts.is_empty() {
                return Ok((vec![], conflicts, 0));
            }
            if !dir && n <= 0 {
                tracing::info!(
                    ino,
                    n,
                    base_nlink = ib.nlink,
                    ours_nlink = io.nlink,
                    theirs_nlink = it.nlink,
                    renamed_o = renamed.0,
                    renamed_t = renamed.1,
                    case = "both",
                    "merge-tomb: inode tombstoned by the link count"
                );
                return Ok((vec![Work::Tomb(ino)], vec![], auto));
            }
            let mut w = vec![];
            // the staging layer must hold the inode record of every file whose chunks it holds (layer summaries guard chunk scans with the inode set), even when the merged record equals ours
            if m != io || copy_data || merged.is_some() {
                w.push(Work::Inode(m.clone()));
            }
            if let Some(data) = merged {
                w.push(Work::Content {
                    ino,
                    data,
                    union: union_used,
                    old_last: n_chunks(io.size).max(n_chunks(it.size)) - 1,
                });
            }
            if copy_data {
                let last = n_chunks(it.size).max(n_chunks(io.size)) - 1;
                if last >= 0 {
                    push_chunks(&mut w, ino, 0, last);
                }
            }
            Ok((w, vec![], auto))
        }
    }
}

// ---------------------------------------------------------------- apply (staging layer writes)
/// Work done per transaction: at most this many records / chunk bytes.
const APPLY_RECORDS: usize = 1500;
const APPLY_CHUNK_BYTES: usize = 3 << 20;

/// Writes the next slice of `work` into the staging layer. `pos` = (work index, next chunk index inside a Chunks item). Returns the new position.
pub async fn apply_step(ldb: &mut impl Store, j: &Job, work: &[Work], pos: (usize, i64)) -> R<(usize, i64)> {
    let (mut i, mut sub) = pos;
    let mut records = 0usize;
    while i < work.len() && records < APPLY_RECORDS {
        match &work[i] {
            Work::Dirent {
                parent,
                name,
                ino,
                kind,
                whiteout,
            } => {
                put_dirent(ldb, &j.zv, *parent, name, *ino, *kind, *whiteout).await?;
                records += 1;
                i += 1;
            }
            Work::Inode(rec) => {
                put_inode(ldb, &j.zv, rec).await?;
                records += 1;
                i += 1;
            }
            Work::Tomb(ino) => {
                tomb_inode(ldb, &j.zv, *ino).await?;
                records += 1;
                i += 1;
            }
            Work::Xattr {
                ino,
                name,
                value,
                deleted,
            } => {
                ldb.store_record(&Xattr {
                    layer: j.zv.top(),
                    ino: *ino,
                    name: name.clone(),
                    value: value.clone(),
                    deleted: *deleted,
                })
                .await?;
                records += 1;
                i += 1;
            }
            Work::Ptr { ino, refs, old_last } => {
                let mut seen = BTreeSet::new();
                for r in refs {
                    if seen.insert(r.sha256.clone()) {
                        fsops::objgc_guard(ldb, &crate::chunkstore::hex(&r.sha256)).await?;
                    }
                }
                for (idx, r) in refs.iter().enumerate() {
                    ldb.store_record(&crate::model::Chunk::pointer(j.zv.top(), *ino, idx as i64, r.clone()))
                        .await?;
                    records += 1;
                }
                let n_new = refs.len() as i64;
                if *old_last >= n_new {
                    let (theirs, ours) = futures::future::join(
                        eff_rows(ldb, &j.theirs, *ino, n_new, *old_last),
                        eff_rows(ldb, &j.ours, *ino, n_new, *old_last),
                    )
                    .await;
                    let (theirs, ours) = (theirs?, ours?);
                    for idx in n_new..=*old_last {
                        if theirs.get(&idx).is_some_and(row_nonempty) || ours.get(&idx).is_some_and(row_nonempty) {
                            put_chunk(ldb, &j.zv, *ino, idx, vec![]).await?;
                            records += 1;
                        }
                    }
                }
                i += 1;
                sub = 0;
            }
            Work::Content {
                ino, data, old_last, ..
            } => {
                // at most 1 MiB (35 chunks): one item per slice. New chunks, then an empty chunk over every lower chunk beyond the new end (so a later growth never shows stale bytes).
                let ck = chunk().max(1);
                for (idx, part) in data.chunks(ck).enumerate() {
                    put_chunk(ldb, &j.zv, *ino, idx as i64, part.to_vec()).await?;
                    records += 1;
                }
                let n_new = data.len().div_ceil(ck) as i64;
                if *old_last >= n_new {
                    let (theirs, ours) = futures::future::join(
                        eff_rows(ldb, &j.theirs, *ino, n_new, *old_last),
                        eff_rows(ldb, &j.ours, *ino, n_new, *old_last),
                    )
                    .await;
                    let (theirs, ours) = (theirs?, ours?);
                    for idx in n_new..=*old_last {
                        if theirs.get(&idx).is_some_and(row_nonempty) || ours.get(&idx).is_some_and(row_nonempty) {
                            put_chunk(ldb, &j.zv, *ino, idx, vec![]).await?;
                            records += 1;
                        }
                    }
                }
                i += 1;
                sub = 0;
            }
            Work::Chunks { ino, first, last } => {
                if sub == 0 && *last - *first < 100 {
                    // small files: read the chunks of up to 32 consecutive items concurrently (one round trip instead of one per file), then write them
                    let mut batch = vec![];
                    let (mut jx, mut bytes) = (i, 0usize);
                    while jx < work.len() && batch.len() < 32 {
                        let Work::Chunks { ino, first, last } = &work[jx] else {
                            break;
                        };
                        let sz = ((*last - *first + 1) as usize) * chunk();
                        if *last - *first >= 100 || (bytes + sz > APPLY_CHUNK_BYTES && !batch.is_empty()) {
                            break;
                        }
                        bytes += sz;
                        batch.push((*ino, *first, *last));
                        jx += 1;
                    }
                    let jj = &*j;
                    let ldb_r = &*ldb;
                    let fetched = futures::future::join_all(batch.iter().map(|(ino, f, l)| async move {
                        let (t, o) = futures::future::join(
                            eff_rows(ldb_r, &jj.theirs, *ino, *f, *l),
                            eff_rows(ldb_r, &jj.ours, *ino, *f, *l),
                        )
                        .await;
                        Ok::<_, BloomFsError>((t?, o?))
                    }))
                    .await;
                    for ((ino, f, l), r) in batch.iter().zip(fetched) {
                        let (theirs, ours) = r?;
                        for idx in *f..=*l {
                            if let Some(d) = theirs.get(&idx) {
                                put_chunk_row(ldb, &j.zv, *ino, idx, d).await?;
                                records += 1;
                            } else if ours.get(&idx).is_some_and(row_nonempty) {
                                put_chunk(ldb, &j.zv, *ino, idx, vec![]).await?;
                                records += 1;
                            }
                        }
                    }
                    i = jx;
                    continue;
                }
                let from = (*first).max(sub);
                let per = (APPLY_CHUNK_BYTES / chunk().max(1)).max(1) as i64;
                let to = (*last).min(from + per - 1);
                let theirs = eff_rows(ldb, &j.theirs, *ino, from, to).await?;
                let ours = eff_rows(ldb, &j.ours, *ino, from, to).await?;
                for idx in from..=to {
                    if let Some(d) = theirs.get(&idx) {
                        put_chunk_row(ldb, &j.zv, *ino, idx, d).await?;
                        records += 1;
                    } else if ours.get(&idx).is_some_and(row_nonempty) {
                        put_chunk(ldb, &j.zv, *ino, idx, vec![]).await?;
                        records += 1;
                    }
                }
                if to >= *last {
                    i += 1;
                    sub = 0;
                } else {
                    sub = to + 1;
                }
                if records > 0 && sub != 0 {
                    break;
                } // one slice of chunks per transaction
            }
        }
    }
    Ok((i, sub))
}

/// The swap: the target's new head goes on top of the staging layer, one small transaction. Errors with `Busy` when the target changed meanwhile.
pub async fn finish(ldb: &mut impl Store, j: &Job) -> R<i64> {
    let mut t = get_branch(ldb, &j.target).await?;
    if t.state != format!("merging:{}", j.z) {
        return Err(BloomFsError::Busy("the merge lock was lost".into()));
    }
    // The target is write-locked, so its head should be empty. The one background writer is the orphan sweeper: it tombstones inodes it reaps in the head holding
    // their orphan row. Those tombstones (and nothing else) are carried over to the new head; any other record means a real concurrent write: refuse (retryable).
    let mut carry: Vec<Inode> = vec![];
    if !layer_empty_but_orphans(ldb, t.head_layer).await? {
        let start = || RawScanStartKey::From(vec![ElementOwned::Int(t.head_layer)]);
        let end = || RawScanEndKey::KeyPrefix(vec![ElementOwned::Int(t.head_layer)]);
        let no_other = ldb
            .scan_raw_records::<Dirent>(&start(), &end(), ScanLimit::Count(1))
            .await?
            .is_empty()
            && ldb
                .scan_raw_records::<Chunk>(&start(), &end(), ScanLimit::Count(1))
                .await?
                .is_empty();
        let inodes = ldb
            .scan_raw_records::<Inode>(&start(), &end(), ScanLimit::Count(1001))
            .await?;
        if !no_other || inodes.len() > 1000 || inodes.iter().any(|i| i.nlink >= 0) {
            return Err(BloomFsError::Busy("the target changed during the merge".into()));
        }
        carry = inodes;
    }
    freeze(ldb, j.z).await?;
    let id = next(ldb, "commit").await?;
    ldb.store_record(&Commit {
        id,
        layer: j.z,
        parent1: j.t_commit,
        parent2: j.s_commit,
        message: format!("merge {}", j.source),
        time_ns: fsops::now_ns(),
    })
    .await?;
    let old_head = t.head_layer;
    t.head_layer = new_layer(ldb, j.z).await?;
    fsops::move_orphans(ldb, old_head, t.head_layer).await?; // unlinked-but-open files kept by the retention move with the branch
    let hv = View {
        stack: vec![t.head_layer],
        vol: j.vol.clone(),
        locked: false,
        read_only: false,
    };
    for tomb in &carry {
        put_inode(ldb, &hv, tomb).await?;
        ldb.delete_record(tomb).await?;
    }
    t.base_commit = id;
    t.state = "open".into();
    ldb.store_record(&t).await?;
    Ok(id)
}
/// Most rows of the target's open head the optimistic swap accepts to examine (more writes during the merge: fall back to the locked merge).
pub const MAX_H2_ROWS: usize = 50_000;
pub const MAX_H2_CHUNK_ROWS: usize = 500;
/// The optimistic swap (one transaction, writers are held back by the caller for its duration): the target's head h2 must be exactly the one the merge was built on and its
/// records DISJOINT from everything the merge touched; then h2 and z are frozen, a new head goes on z and the merge commit is recorded. Ok(Err(reason)) = overlap, the caller redoes the merge locked.
pub async fn finish_optimistic(ldb: &mut impl Store, j: &Job, touch: &Touch) -> R<Result<i64, String>> {
    // the staging layer is unmarked while the merge builds it: a branch GC in ANOTHER process may have killed it (its Layer row is gone). Redo the merge locked instead of failing the swap.
    if ldb
        .load_record::<crate::model::Layer>(&crate::model::Layer::key(j.z)?, RecordReadMode::Serializable)
        .await?
        .is_none()
    {
        return Ok(Err(
            "the staging layer was collected by a branch GC in another process".into()
        ));
    }
    let mut t = get_branch(ldb, &j.target).await?;
    if t.head_layer != j.h2 {
        return Ok(Err("the target's head changed (a commit, fork or merge on it)".into()));
    }
    if t.state.starts_with("merging:") {
        return Ok(Err("another merge is filling the target".into()));
    }
    let start = || RawScanStartKey::From(vec![ElementOwned::Int(j.h2)]);
    let end = || RawScanEndKey::KeyPrefix(vec![ElementOwned::Int(j.h2)]);
    let inodes = ldb
        .scan_raw_records::<Inode>(&start(), &end(), ScanLimit::Count(MAX_H2_ROWS + 1))
        .await?;
    let dirents = ldb
        .scan_raw_records::<Dirent>(&start(), &end(), ScanLimit::Count(MAX_H2_ROWS + 1))
        .await?;
    let chunks = ldb
        .scan_raw_records::<Chunk>(&start(), &end(), ScanLimit::Count(MAX_H2_CHUNK_ROWS + 1))
        .await?;
    let xattrs = ldb
        .scan_raw_records::<Xattr>(&start(), &end(), ScanLimit::Count(MAX_H2_ROWS + 1))
        .await?;
    if inodes.len() > MAX_H2_ROWS || dirents.len() > MAX_H2_ROWS || chunks.len() > MAX_H2_CHUNK_ROWS {
        return Ok(Err("too many writes to the target during the merge".into()));
    }
    for i in &inodes {
        if touch.inos.contains(&i.ino) {
            return Ok(Err(format!("a write touched inode {} that the merge looked at", i.ino)));
        }
    }
    if xattrs.len() > MAX_H2_ROWS {
        return Ok(Err("too many writes to the target during the merge".into()));
    }
    for x in &xattrs {
        if touch.inos.contains(&x.ino) {
            return Ok(Err(format!(
                "a write touched an xattr of inode {} that the merge looked at",
                x.ino
            )));
        }
    }
    for c in &chunks {
        if touch.inos.contains(&c.ino) {
            return Ok(Err(format!(
                "a write touched the data of inode {} that the merge looked at",
                c.ino
            )));
        }
    }
    for d in &dirents {
        if touch.dirents.contains(&(d.parent, d.name.clone())) {
            return Ok(Err(format!(
                "a write touched the name {} in directory {} that the merge decided",
                d.name, d.parent
            )));
        }
        if touch.deleted_dirs.contains(&d.parent) {
            return Ok(Err(format!(
                "a write added {} under directory {} that the merge removes",
                d.name, d.parent
            )));
        }
        // the dirent points at an inode the merge looked at (a link or rename of it), or adds a child to a directory the merge rewrites. A child added to a directory the merge merely looked at
        // is fine: the merge writes nothing that could shadow it, and a directory-inode rewrite by the writer (no lazy dir time) shows up as an Inode row of that ino, checked above.
        // BLOOMD_TEST_STRICT_SWAP=1: the stricter rule, any child added to a directory the merge looked at is an overlap
        let strict = {
            static S: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
            *S.get_or_init(|| matches!(std::env::var("BLOOMD_TEST_STRICT_SWAP").as_deref(), Ok("1")))
        };
        if touch.rewritten_dirs.contains(&d.parent)
            || (strict && touch.inos.contains(&d.parent))
            || touch.inos.contains(&d.ino)
        {
            return Ok(Err(format!(
                "a write touched a name of/in inode {} that the merge looked at",
                d.ino
            )));
        }
    }
    freeze(ldb, j.h2).await?;
    freeze(ldb, j.z).await?;
    let id = next(ldb, "commit").await?;
    ldb.store_record(&Commit {
        id,
        layer: j.z,
        parent1: j.t_commit,
        parent2: j.s_commit,
        message: format!("merge {}", j.source),
        time_ns: fsops::now_ns(),
    })
    .await?;
    t.head_layer = new_layer(ldb, j.z).await?;
    fsops::move_orphans(ldb, j.h2, t.head_layer).await?;
    t.base_commit = id;
    ldb.store_record(&t).await?;
    Ok(Ok(id))
}

/// Unlock the target (conflicts, error, cancelled): the staging layer is abandoned.
pub async fn abort(ldb: &mut impl Store, j: &Job) -> R<()> {
    let mut t: Branch = get_branch(ldb, &j.target).await?;
    if t.state == format!("merging:{}", j.z) {
        t.state = "open".into();
        ldb.store_record(&t).await?;
    }
    Ok(())
}

// ---------------------------------------------------------------- paths for conflict messages
/// Best effort: names-only walk of `v` until every inode of `needed` has a path (or `budget` entries were read). Same wave walk as `PathWalk` (directories listed concurrently).
pub async fn paths_of(ldb: &impl Store, v: &View, needed: &BTreeSet<i64>, budget: usize) -> R<BTreeMap<i64, String>> {
    let (mut found, missing) = paths_from_hints(ldb, v, needed).await?;
    if !missing.is_empty() {
        for (k, p) in PathWalk::new(missing).step_budget(ldb, v, budget).await?.found {
            found.insert(k, p);
        }
    }
    Ok(found)
}

#[must_use]
pub fn kind_for(mode: i64) -> i64 {
    kind_of(mode)
}

// ---------------------------------------------------------------- scan + diff on the delta layers
/// Layers whose records can make the given views differ: every layer that is not in all of them.
#[must_use]
pub fn delta_layers(views: &[&View]) -> Vec<(i64, bool)> {
    let sets: Vec<BTreeSet<i64>> = views.iter().map(|v| v.stack.iter().copied().collect()).collect();
    let all: BTreeSet<i64> = sets.iter().flatten().copied().collect();
    let mut out = vec![];
    for l in all {
        if !sets.iter().all(|s| s.contains(&l)) {
            out.push((l, true));
            out.push((l, false));
        }
    }
    out
}
/// One page (3000 rows) of the candidate scan: dirent keys of a dirent layer, inode numbers of an inode layer. Returns the continuation.
pub async fn scan_page(
    ldb: &impl Store,
    layers: &[(i64, bool)],
    i: usize,
    after: &Option<Vec<ElementOwned>>,
) -> R<(Vec<(i64, String)>, Vec<i64>, Option<Vec<ElementOwned>>)> {
    const PAGE: usize = 3000;
    let (l, is_dirent) = layers[i];
    let start = match after {
        Some(k) => RawScanStartKey::After(k.clone()),
        None => RawScanStartKey::From(vec![ElementOwned::Int(l)]),
    };
    let end = RawScanEndKey::KeyPrefix(vec![ElementOwned::Int(l)]);
    if is_dirent {
        let rows = ldb
            .scan_raw_records::<Dirent>(&start, &end, ScanLimit::Count(PAGE))
            .await?;
        let next = rows.last().filter(|_| rows.len() == PAGE).map(|r| {
            vec![
                ElementOwned::Int(l),
                ElementOwned::Int(r.parent),
                ElementOwned::String(r.name.clone()),
            ]
        });
        Ok((rows.into_iter().map(|d| (d.parent, d.name)).collect(), vec![], next))
    } else {
        let rows = ldb
            .scan_raw_records::<Inode>(&start, &end, ScanLimit::Count(PAGE))
            .await?;
        let next = rows
            .last()
            .filter(|_| rows.len() == PAGE)
            .map(|r| vec![ElementOwned::Int(l), ElementOwned::Int(r.ino)]);
        Ok((vec![], rows.into_iter().map(|i| i.ino).collect(), next))
    }
}
/// What a diff needs per candidate dirent key: the entry in each view.
#[derive(Clone, Debug)]
pub struct DiffKey {
    pub key: (i64, String),
    pub a: Option<Ent>,
    pub b: Option<Ent>,
}
pub async fn diff_keys(ldb: &impl Store, a: &View, b: &View, keys: &[(i64, String)]) -> R<Vec<DiffKey>> {
    let futs = keys.iter().map(|(p, n)| async move {
        let (ea, eb) = futures::future::join(get_dirent(ldb, a, *p, n), get_dirent(ldb, b, *p, n)).await;
        Ok::<_, BloomFsError>(DiffKey {
            key: (*p, n.clone()),
            a: ea?.map(|d| (d.ino, d.kind)),
            b: eb?.map(|d| (d.ino, d.kind)),
        })
    });
    futures::future::join_all(futs).await.into_iter().collect()
}
/// Inodes (candidates from the delta layers) whose attributes or content signature differ between the two views and that no dirent change already explains.
pub async fn diff_inodes(ldb: &impl Store, a: &View, b: &View, inos: &[i64]) -> R<Vec<i64>> {
    let futs = inos.iter().map(|ino| async move {
        let (ia, ib) = futures::future::join(try_inode(ldb, a, *ino), try_inode(ldb, b, *ino)).await;
        let (ia, ib) = (ia?, ib?);
        Ok::<_, BloomFsError>(match (ia, ib) {
            (Some(x), Some(y)) => (!fields_eq(&x, &y)
                || (!is_dir(&x) && (x.size != y.size || x.mtime_ns != y.mtime_ns || x.nlink != y.nlink)))
                .then_some(*ino),
            _ => None,
        })
    });
    Ok(futures::future::join_all(futs)
        .await
        .into_iter()
        .collect::<R<Vec<_>>>()?
        .into_iter()
        .flatten()
        .collect())
}
/// One page (3000 rows) of the Xattr rows of a delta layer: the inodes that have any, and the continuation.
pub async fn xattr_scan_page(
    ldb: &impl Store,
    layer: i64,
    after: &Option<Vec<ElementOwned>>,
) -> R<(Vec<i64>, Option<Vec<ElementOwned>>)> {
    const PAGE: usize = 3000;
    let start = match after {
        Some(k) => RawScanStartKey::After(k.clone()),
        None => RawScanStartKey::From(vec![ElementOwned::Int(layer)]),
    };
    let end = RawScanEndKey::KeyPrefix(vec![ElementOwned::Int(layer)]);
    let rows = ldb
        .scan_raw_records::<Xattr>(&start, &end, ScanLimit::Count(PAGE))
        .await?;
    let next = rows.last().filter(|_| rows.len() == PAGE).map(|r| {
        vec![
            ElementOwned::Int(layer),
            ElementOwned::Int(r.ino),
            ElementOwned::String(r.name.clone()),
        ]
    });
    Ok((rows.into_iter().map(|x| x.ino).collect(), next))
}
/// For the candidate inodes that are live in BOTH views, the names whose effective xattr differs (set, changed or removed), sorted.
pub async fn diff_xattrs(ldb: &impl Store, a: &View, b: &View, inos: &[i64]) -> R<Vec<(i64, Vec<String>)>> {
    let futs = inos.iter().map(|ino| async move {
        let (ia, ib) = futures::future::join(try_inode(ldb, a, *ino), try_inode(ldb, b, *ino)).await;
        let live = |x: &Option<Inode>| x.as_ref().is_some_and(|i| i.nlink > 0);
        // live in b is required; an inode that does not exist in a (an ADDED path) is compared against no xattrs, so its names are all reported (informational)
        let (a_live, b_live) = (live(&ia?), live(&ib?));
        if !b_live {
            return Ok::<_, BloomFsError>(None);
        }
        let xa = if a_live {
            fsops::effective_xattrs(ldb, a, *ino).await?
        } else {
            BTreeMap::new()
        };
        let xb = fsops::effective_xattrs(ldb, b, *ino).await?;
        let names: BTreeSet<&String> = xa.keys().chain(xb.keys()).collect();
        let diff: Vec<String> = names
            .into_iter()
            .filter(|n| xa.get(*n) != xb.get(*n))
            .cloned()
            .collect();
        Ok(if diff.is_empty() { None } else { Some((*ino, diff)) })
    });
    Ok(futures::future::join_all(futs)
        .await
        .into_iter()
        .collect::<R<Vec<_>>>()?
        .into_iter()
        .flatten()
        .collect())
}
/// The xattr part of the plan for one candidate inode that has Xattr rows in a delta layer. Only for an inode live on BOTH sides' result (a deleted file takes its xattrs with it: the inode logic
/// decides that). Per name, three-way on the effective value: unchanged = nothing; one side changed = that side wins (theirs: a row in the staging layer, ours: already visible); the same on both = auto;
/// different = conflict (`both changed xattr NAME`, or `delete vs modify xattr NAME` when one side removed it).
async fn plan_xattrs(ldb: &impl Store, j: &Job, ino: i64, put: bool) -> R<(Vec<Work>, Vec<RawConflict>, u64)> {
    let (io, it) = futures::future::join(try_inode(ldb, &j.ours, ino), try_inode(ldb, &j.theirs, ino)).await;
    let (io, it) = (io?, it?);
    let live = |x: &Option<Inode>| x.as_ref().is_some_and(|i| i.nlink > 0);
    // an inode CREATED on theirs (absent in base and in ours) that a decided dirent brings over: its xattr rows sit in theirs' layers, which the target's stack does not contain, so every effective xattr is copied into the staging layer
    if put && !live(&io) && live(&it) && !live(&try_inode(ldb, &j.base, ino).await?) {
        let t = fsops::effective_xattrs(ldb, &j.theirs, ino).await?;
        let work: Vec<Work> = t
            .into_iter()
            .map(|(name, value)| Work::Xattr {
                ino,
                name,
                value,
                deleted: false,
            })
            .collect();
        return Ok((work, vec![], 0));
    }
    let (lo, lt) = (live(&io), live(&it));
    if lo != lt {
        // one side deleted the file: an xattr change on the OTHER side is the existing delete-vs-modify conflict (the inode logic decides plain deletes; xattrs alone must not be silently dropped)
        let base_live = live(&try_inode(ldb, &j.base, ino).await?);
        if base_live {
            let live_view = if lo { &j.ours } else { &j.theirs };
            let (b, l) = futures::future::join(
                fsops::effective_xattrs(ldb, &j.base, ino),
                fsops::effective_xattrs(ldb, live_view, ino),
            )
            .await;
            if b? != l? {
                return Ok((
                    vec![],
                    vec![RawConflict {
                        parent: 0,
                        name: String::new(),
                        ino,
                        reason: "delete vs modify (xattrs changed on the side that kept the file)".into(),
                    }],
                    0,
                ));
            }
        }
        return Ok((vec![], vec![], 0));
    }
    if !lo {
        return Ok((vec![], vec![], 0));
    }
    let (b, o, t) = futures::future::join3(
        fsops::effective_xattrs(ldb, &j.base, ino),
        fsops::effective_xattrs(ldb, &j.ours, ino),
        fsops::effective_xattrs(ldb, &j.theirs, ino),
    )
    .await;
    let (b, o, t) = (b?, o?, t?);
    let names: BTreeSet<&String> = b.keys().chain(o.keys()).chain(t.keys()).collect();
    let (mut work, mut conflicts, mut auto) = (vec![], vec![], 0u64);
    for name in names {
        let (bv, ov, tv) = (b.get(name), o.get(name), t.get(name));
        if ov == bv && tv == bv {
            continue;
        }
        if ov == tv {
            auto += 1;
            continue;
        }
        if ov == bv {
            match tv {
                Some(v) => work.push(Work::Xattr {
                    ino,
                    name: name.clone(),
                    value: v.clone(),
                    deleted: false,
                }),
                None => work.push(Work::Xattr {
                    ino,
                    name: name.clone(),
                    value: vec![],
                    deleted: true,
                }),
            }
        } else if tv == bv {
            // ours changed it: the staging layer sits on ours, nothing to write
        } else {
            let reason = if ov.is_none() != tv.is_none() {
                format!("delete vs modify xattr {name}")
            } else {
                format!("both changed xattr {name}")
            };
            conflicts.push(RawConflict {
                parent: 0,
                name: String::new(),
                ino,
                reason,
            });
        }
    }
    Ok((work, conflicts, auto))
}
/// Assemble the change list from the decided keys + changed inodes. `paths_a`/`paths_b` map directory (and file) inos to paths in each view.
#[must_use]
pub fn diff_assemble(
    keys: &[DiffKey],
    changed_inos: &[i64],
    paths_a: &BTreeMap<i64, String>,
    paths_b: &BTreeMap<i64, String>,
    xdiff: &BTreeMap<i64, Vec<String>>,
) -> Vec<fsops::Change> {
    let pa = |p: i64| paths_a.get(&p).cloned().unwrap_or_else(|| format!("<dir ino {p}>"));
    let pb = |p: i64| paths_b.get(&p).cloned().unwrap_or_else(|| format!("<dir ino {p}>"));
    let xn = |ino: i64| xdiff.get(&ino).cloned().unwrap_or_default();
    let mut removed: BTreeMap<i64, String> = BTreeMap::new(); // non-directory ino -> path in a, for rename detection
    let added_inos: BTreeSet<i64> = keys
        .iter()
        .filter_map(|k| match (k.a, k.b) {
            (None, Some(e)) if e.1 != 4 => Some(e.0),
            _ => None,
        })
        .collect();
    for k in keys {
        if let (Some(e), None) = (k.a, k.b) {
            if e.1 != 4 && added_inos.contains(&e.0) {
                removed.insert(e.0, format!("{}/{}", pa(k.key.0), k.key.1));
            }
        }
    }
    let mut out = vec![];
    let mut explained: BTreeSet<i64> = BTreeSet::new();
    for k in keys {
        let (ka, kb) = (
            format!("{}/{}", pa(k.key.0), k.key.1),
            format!("{}/{}", pb(k.key.0), k.key.1),
        );
        match (k.a, k.b) {
            (None, Some(e)) => {
                explained.insert(e.0);
                match removed.get(&e.0) {
                    Some(old) if e.1 != 4 => out.push(fsops::Change {
                        path: kb,
                        kind: 3,
                        old_path: old.clone(),
                        xattr_names: xn(e.0),
                    }),
                    _ => out.push(fsops::Change {
                        path: kb,
                        kind: 0,
                        old_path: String::new(),
                        xattr_names: xn(e.0),
                    }),
                }
            }
            (Some(e), None) => {
                if !(e.1 != 4 && removed.contains_key(&e.0)) {
                    out.push(fsops::Change {
                        path: ka,
                        kind: 2,
                        old_path: String::new(),
                        xattr_names: vec![],
                    });
                }
            }
            (Some(x), Some(y)) if x.0 != y.0 => {
                explained.insert(y.0);
                out.push(fsops::Change {
                    path: kb,
                    kind: 1,
                    old_path: String::new(),
                    xattr_names: xn(y.0),
                });
            }
            _ => {}
        }
    }
    for ino in changed_inos {
        if !explained.contains(ino) {
            if let Some(p) = paths_b.get(ino) {
                explained.insert(*ino);
                out.push(fsops::Change {
                    path: p.clone(),
                    kind: 1,
                    old_path: String::new(),
                    xattr_names: xn(*ino),
                });
            }
        }
    }
    // Inodes whose ONLY difference is their xattrs
    for (ino, names) in xdiff {
        if !explained.contains(ino) {
            if let Some(p) = paths_b.get(ino) {
                out.push(fsops::Change {
                    path: p.clone(),
                    kind: 4,
                    old_path: String::new(),
                    xattr_names: names.clone(),
                });
            }
        }
    }
    out.sort_by(|x, y| x.path.cmp(&y.path));
    out
}

/// Directory-parent hints: every directory entry a walk lists is remembered as `(volume, child ino) -> (parent dir ino, name)`. A path is rebuilt by climbing these hints, EACH STEP VERIFIED by one point read
/// of the dirent in the view being asked (so a rename or an unlink since the hint was taken just makes the climb fail and the caller falls back to the walk). Turns "which path is inode N" from a tree walk
/// (0.6-8 s on a measured project tree of 1,900 directories) into `depth` point reads for every diff and conflict message after the first one of a server process. Bounded: cleared above 4 million hints.
static PARENTS: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<(String, i64, i64), (i64, String)>>> =
    std::sync::LazyLock::new(Default::default);
/// Volume-wide fallback hints (last writer wins, key top = 0): a merge's views get a NEW top layer (the staging layer) on every attempt, so per-top hints never hit for conflict naming; a hint from another view is
/// still verified by the point read of every step before it is believed.
/// Keyed by the TOP LAYER of the view too: two branches that renamed the same directory differently keep their own hints (one shared map made the two views of a diff overwrite each other's hints on every call).
fn remember_parents(vol: &str, top: i64, dir: i64, rows: &[(Dirent, Option<Inode>)]) {
    let mut m = PARENTS.lock_unpoisoned();
    if m.len() > 4_000_000 {
        m.clear();
    }
    for (d, _) in rows {
        m.insert((vol.to_string(), top, d.ino), (dir, d.name.clone()));
        m.insert((vol.to_string(), 0, d.ino), (dir, d.name.clone()));
    }
}
/// Paths of `needed` by climbing the hints with a verification read per step; returns (found, missing). All needed inodes are resolved concurrently.
pub async fn paths_from_hints(
    ldb: &impl Store,
    v: &View,
    needed: &BTreeSet<i64>,
) -> R<(BTreeMap<i64, String>, BTreeSet<i64>)> {
    let list: Vec<i64> = needed.iter().copied().collect();
    let futs = list.iter().map(|ino| async move {
        let (mut cur, mut parts) = (*ino, Vec::<String>::new());
        for _ in 0..4096 {
            if cur == fsops::ROOT_INO {
                parts.reverse();
                return Ok::<_, crate::error::BloomFsError>(Some(if parts.is_empty() {
                    String::new()
                } else {
                    format!("/{}", parts.join("/"))
                }));
            }
            let hint = {
                let m = PARENTS.lock_unpoisoned();
                m.get(&(v.vol.clone(), v.top(), cur))
                    .or_else(|| m.get(&(v.vol.clone(), 0, cur)))
                    .cloned()
            };
            let Some((p, name)) = hint else { return Ok(None) };
            match get_dirent(ldb, v, p, &name).await? {
                Some(d) if d.ino == cur && !d.whiteout => {}
                _ => return Ok(None),
            }
            parts.push(name);
            cur = p;
        }
        Ok(None)
    });
    let got = futures::future::join_all(futs).await;
    let (mut found, mut missing) = (BTreeMap::new(), BTreeSet::new());
    for (ino, r) in list.into_iter().zip(got) {
        match r? {
            Some(p) => {
                found.insert(ino, p);
            }
            None => {
                missing.insert(ino);
            }
        }
    }
    Ok((found, missing))
}

/// Resumable names-only walk that finds the paths of the `needed` inodes (one transaction advances it by ~40k directory entries).
#[derive(Clone, Debug)]
pub struct PathWalk {
    pub needed: BTreeSet<i64>,
    pub found: BTreeMap<i64, String>,
    todo: Vec<(String, i64, String)>, /* path, dir ino, cookie */
}
impl PathWalk {
    #[must_use]
    pub fn new(needed: BTreeSet<i64>) -> Self {
        let mut found = BTreeMap::new();
        if needed.contains(&fsops::ROOT_INO) {
            found.insert(fsops::ROOT_INO, String::new());
        }
        Self {
            needed,
            found,
            todo: vec![(String::new(), fsops::ROOT_INO, String::new())],
        }
    }
    #[must_use]
    pub fn done(&self) -> bool {
        self.found.len() >= self.needed.len() || self.todo.is_empty()
    }
    /// One transaction's worth of walking (about 40k directory entries).
    pub async fn step(self, ldb: &impl Store, v: &View) -> R<Self> {
        self.step_budget(ldb, v, 40_000).await
    }
    /// Walks in WAVES: up to WAVE (512) directories (or continuation pages, breadth first) are listed CONCURRENTLY in the same transaction (the directory listings are independent point/range reads), so the walk costs
    /// about (tree depth x breadth / WAVE) round trips instead of one round trip per directory (a measured project tree of 1,900 directories took 8.6 s when listed one directory at a time).
    pub async fn step_budget(mut self, ldb: &impl Store, v: &View, mut budget: usize) -> R<Self> {
        const WAVE: usize = 512;
        let t0 = std::time::Instant::now();
        // time cap: a step ends after about 2 s whatever its entry budget (the walk is RESUMABLE: the caller starts the next transaction from `todo`), so a huge tree degrades by paging across transactions, never into one long transaction
        while budget > 0 && !self.done() && t0.elapsed() < std::time::Duration::from_millis(2000) {
            if self.todo.is_empty() {
                break;
            }
            let n = WAVE.min(self.todo.len());
            let wave: Vec<(String, i64, String)> = self.todo.drain(..n).collect(); // breadth first: a whole tree level per wave
            let got = futures::future::join_all(
                wave.iter()
                    .map(|(_, ino, cookie)| fsops::readdir(ldb, v, *ino, cookie, 1000, false)),
            )
            .await;
            for ((path, ino, _), res) in wave.into_iter().zip(got) {
                let Ok((rows, eof)) = res else { continue };
                remember_parents(&v.vol, v.top(), ino, &rows);
                budget = budget.saturating_sub(rows.len().max(1));
                for (d, _) in &rows {
                    let p = format!("{path}/{}", d.name);
                    if self.needed.contains(&d.ino) {
                        self.found.entry(d.ino).or_insert_with(|| p.clone());
                    }
                    if d.kind == 4 {
                        self.todo.push((p, d.ino, String::new()));
                    }
                }
                if !eof && let Some((last, _)) = rows.last() {
                    self.todo.push((path, ino, last.name.clone()));
                }
            }
        }
        Ok(self)
    }
}

#[cfg(test)]
mod maximal_tests {
    use super::*;
    /// the simple pairwise algorithm (cubic), kept as the reference
    fn reference(common: &[i64], parents: &dyn Fn(i64) -> (i64, i64)) -> Vec<i64> {
        fn anc(from: i64, parents: &dyn Fn(i64) -> (i64, i64)) -> BTreeSet<i64> {
            let (mut seen, mut todo) = (BTreeSet::new(), vec![from]);
            while let Some(c) = todo.pop() {
                if c == 0 || !seen.insert(c) {
                    continue;
                }
                let (a, b) = parents(c);
                todo.push(a);
                todo.push(b);
            }
            seen
        }
        let mut out = vec![];
        for c in common {
            let mut is = false;
            for d in common {
                if d != c && anc(*d, parents).contains(c) {
                    is = true;
                    break;
                }
            }
            if !is {
                out.push(*c);
            }
        }
        out
    }
    #[test]
    fn linear_equals_pairwise_on_random_dags() {
        let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut rnd = move |n: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x % n
        };
        for _ in 0..400 {
            let n = 2 + rnd(40) as i64;
            // commit i (1-based) has parents among 0..i (0 = none): a DAG by construction
            let ps: Vec<(i64, i64)> = (1..=n)
                .map(|i| {
                    let a = rnd(i as u64) as i64;
                    let b = if rnd(3) == 0 { rnd(i as u64) as i64 } else { 0 };
                    (a, b)
                })
                .collect();
            let parents = |c: i64| if c >= 1 && c <= n { ps[(c - 1) as usize] } else { (0, 0) };
            let mut common: Vec<i64> = (1..=n).filter(|_| rnd(2) == 0).collect();
            common.sort_unstable();
            assert_eq!(
                maximal_of(&common, &parents),
                reference(&common, &parents),
                "n={n} common={common:?} ps={ps:?}"
            );
        }
    }
    #[test]
    fn a_linear_history_has_one_maximal() {
        let parents = |c: i64| (c - 1, 0);
        let common: Vec<i64> = (1..=1000).collect();
        assert_eq!(maximal_of(&common, &parents), vec![1000]);
    }
}
