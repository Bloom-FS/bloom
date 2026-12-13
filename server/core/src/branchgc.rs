//! Branch GC reachability (pure, unit-testable): which layers and commits are LIVE, which are dead (collectable). Nothing here touches the store.
//! Roots: every branch head layer, the staging layer of a branch in `merging:<z>`, the head layer of a soft-deleted branch still inside its grace window, the base commit of those branches and
//! the commit of every tag. Closure, to a fixed point: a layer is live when it is a root or an ancestor (parent chain) of a live layer; a commit is live when it is a root, when its layer is live (a
//! `cN` session resolves it), or when it is a parent (parent1/parent2) of a live commit (merge-base walks the commit DAG, so the ancestors of a live commit stay); the layer of a live commit is live.
//! FAIL CLOSED: a reference to a layer or commit that has no row is an error and the caller deletes NOTHING.
use std::collections::{BTreeMap, BTreeSet};

use crate::error::BloomFsError;
use crate::model::{Branch, Chunk, Commit, DeadBranch, DeadLayer, Dirent, Inode, Layer, Orphan, Tag, Xattr};
use crate::store::Store;
use bloom_fs_store::{ElementOwned, RawScanEndKey, RawScanStartKey, RecordReadMode, ScanLimit};

type R<T> = Result<T, BloomFsError>;

/// KILL (one transaction, at most ~50 layers): the dead set is recomputed INSIDE the transaction from the Layer/Branch/Commit/Tag/DeadBranch rows (a concurrent branch, commit or tag creation conflicts and retries),
/// and only layers that are in it AND were proposed (dead in the previous sweep too) die. Dying = the `Layer` row is deleted and a `DeadLayer` work row written, in the same transaction; the dead layers' Commit rows go with
/// them and the DeadBranch rows whose grace ended are dropped (the name is free again). The content rows are swept afterwards in bounded slices, found through the DeadLayer rows.
/// A merge that races this and needs a killed staging layer fails on `freeze` (EIO, nothing committed) instead of committing a half-deleted layer. Returns (layers killed, commits deleted, dead branches dropped).
pub async fn kill_layers(
    ldb: &mut impl Store,
    proposed: &[i64],
    now_ns: i64,
    grace_ns: i64,
) -> R<(usize, usize, usize)> {
    let (live, dead_branches) = crate::fsops::branch_graph(ldb, now_ns, grace_ns, None).await?;
    let dead: BTreeSet<i64> = live.dead_layers.iter().copied().collect();
    let kill: Vec<i64> = proposed.iter().copied().filter(|l| dead.contains(l)).collect();
    let killset: BTreeSet<i64> = kill.iter().copied().collect();
    let (mut layers, mut commits, mut branches) = (0usize, 0usize, 0usize);
    for l in &kill {
        if let Some(row) = ldb
            .load_record::<Layer>(&Layer::key(*l)?, RecordReadMode::Serializable)
            .await?
        {
            ldb.delete_record(&row).await?;
            layers += 1;
        }
        ldb.store_record(&DeadLayer {
            layer: *l,
            since_ns: now_ns,
        })
        .await?;
    }
    for c in &live.dead_commits {
        let Some(row) = ldb
            .load_record::<Commit>(&Commit::key(*c)?, RecordReadMode::Serializable)
            .await?
        else {
            continue;
        };
        if killset.contains(&row.layer) {
            ldb.delete_record(&row).await?;
            commits += 1;
        }
    }
    for d in dead_branches.iter().filter(|d| now_ns - d.deleted_at_ns >= grace_ns) {
        if let Some(row) = ldb
            .load_record::<DeadBranch>(&DeadBranch::key(d.name.clone())?, RecordReadMode::Serializable)
            .await?
        {
            ldb.delete_record(&row).await?;
            branches += 1;
        }
    }
    Ok((layers, commits, branches))
}

/// SWEEP one slice of a killed layer: deletes at most `max_rows` content rows of `layer` (Inode, Dirent, Chunk, Xattr, Orphan) with the store's own delete, so the statistics, the quota usage and the
/// external-bytes index go DOWN consistently (a pointer chunk deleted here is what makes its object an orphan for the object sweep). When nothing is left the DeadLayer row is deleted too. Returns (rows deleted, done).
pub async fn sweep_slice(ldb: &mut impl Store, layer: i64, max_rows: usize) -> R<(usize, bool)> {
    let (start, end) = (
        RawScanStartKey::From(vec![ElementOwned::Int(layer)]),
        RawScanEndKey::KeyPrefix(vec![ElementOwned::Int(layer)]),
    );
    let mut budget = max_rows;
    let mut deleted = 0usize;
    macro_rules! slice {
        ($t:ty) => {{
            if budget > 0 {
                let rows = ldb
                    .scan_raw_records::<$t>(&start, &end, ScanLimit::Count(budget))
                    .await?;
                for r in &rows {
                    ldb.delete_record(r).await?;
                }
                deleted += rows.len();
                budget -= rows.len();
            }
        }};
    }
    slice!(Chunk);
    slice!(Inode);
    slice!(Dirent);
    slice!(Xattr);
    slice!(Orphan);
    if budget > 0 {
        // nothing was left in any type (the budget was not used up): the layer is clean
        if let Some(row) = ldb
            .load_record::<DeadLayer>(&DeadLayer::key(layer)?, RecordReadMode::Serializable)
            .await?
        {
            ldb.delete_record(&row).await?;
        }
        return Ok((deleted, true));
    }
    Ok((deleted, false))
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Live {
    pub layers: BTreeSet<i64>,
    pub commits: BTreeSet<i64>,
    pub dead_layers: Vec<i64>,
    pub dead_commits: Vec<i64>,
}

/// `dead_branches` must already be filtered to those still inside their grace window.
pub fn live_sets(
    layers: &[Layer],
    branches: &[Branch],
    dead_branches: &[DeadBranch],
    commits: &[Commit],
    tags: &[Tag],
) -> Result<Live, String> {
    let parent: BTreeMap<i64, i64> = layers.iter().map(|l| (l.layer, l.parent)).collect();
    let commit: BTreeMap<i64, &Commit> = commits.iter().map(|c| (c.id, c)).collect();
    let mut live_layers: BTreeSet<i64> = BTreeSet::new();
    let mut live_commits: BTreeSet<i64> = BTreeSet::new();
    let mut layer_roots: Vec<i64> = Vec::new();
    let mut commit_roots: Vec<i64> = Vec::new();
    for b in branches {
        layer_roots.push(b.head_layer);
        if b.base_commit > 0 {
            commit_roots.push(b.base_commit);
        }
        if let Some(z) = b.state.strip_prefix("merging:") {
            layer_roots.push(
                z.parse::<i64>()
                    .map_err(|_| format!("branch {} has an unreadable merging state {:?}", b.name, b.state))?,
            );
        }
    }
    for d in dead_branches {
        layer_roots.push(d.head_layer);
        if d.base_commit > 0 {
            commit_roots.push(d.base_commit);
        }
    }
    for t in tags {
        commit_roots.push(t.commit);
    }
    let add_layer = |start: i64, live: &mut BTreeSet<i64>| -> Result<(), String> {
        let mut l = start;
        while l != 0 {
            if !live.insert(l) {
                break;
            }
            l = *parent
                .get(&l)
                .ok_or_else(|| format!("layer {l} is referenced but has no Layer row (fail closed)"))?;
        }
        Ok(())
    };
    for l in layer_roots {
        if l != 0 && !parent.contains_key(&l) {
            return Err(format!("a root layer {l} has no Layer row (fail closed)"));
        }
        add_layer(l, &mut live_layers)?;
    }
    let mut work: Vec<i64> = commit_roots;
    loop {
        while let Some(c) = work.pop() {
            if c == 0 || live_commits.contains(&c) {
                continue;
            }
            let rec = commit
                .get(&c)
                .ok_or_else(|| format!("commit {c} is referenced but has no Commit row (fail closed)"))?;
            live_commits.insert(c);
            add_layer(rec.layer, &mut live_layers)?;
            work.push(rec.parent1);
            work.push(rec.parent2);
        }
        // a commit whose layer is live is live (its cN session must keep resolving); this may add parents, so iterate to the fixed point
        let more: Vec<i64> = commits
            .iter()
            .filter(|c| !live_commits.contains(&c.id) && live_layers.contains(&c.layer))
            .map(|c| c.id)
            .collect();
        if more.is_empty() {
            break;
        }
        work.extend(more);
    }
    let dead_layers = layers
        .iter()
        .map(|l| l.layer)
        .filter(|l| !live_layers.contains(l))
        .collect();
    let dead_commits = commits
        .iter()
        .map(|c| c.id)
        .filter(|c| !live_commits.contains(c))
        .collect();
    Ok(Live {
        layers: live_layers,
        commits: live_commits,
        dead_layers,
        dead_commits,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    fn l(layer: i64, parent: i64) -> Layer {
        Layer {
            layer,
            parent,
            frozen: false,
        }
    }
    fn b(name: &str, head: i64, base: i64, state: &str) -> Branch {
        Branch {
            name: name.into(),
            head_layer: head,
            base_commit: base,
            state: state.into(),
        }
    }
    fn c(id: i64, layer: i64, p1: i64, p2: i64) -> Commit {
        Commit {
            id,
            layer,
            parent1: p1,
            parent2: p2,
            message: String::new(),
            time_ns: 0,
        }
    }
    #[test]
    fn simple_chains_and_dead_leftovers() {
        // main: 1 <- 2 <- 5 (head); branch x forked at commit 1 (layer 2): 2 <- 3 <- 4 (head); layer 9 is a leftover staging layer with parent 5
        let layers = vec![l(1, 0), l(2, 1), l(3, 2), l(4, 3), l(5, 2), l(9, 5)];
        let commits = vec![c(1, 2, 0, 0)];
        let live = live_sets(
            &layers,
            &[b("main", 5, 1, "open"), b("x", 4, 1, "open")],
            &[],
            &commits,
            &[],
        )
        .unwrap();
        assert_eq!(live.dead_layers, vec![9]);
        assert!(live.commits.contains(&1));
        // delete x (no grace row): its exclusive layers 3 and 4 die, 2 stays (main and commit 1)
        let live = live_sets(&layers, &[b("main", 5, 1, "open")], &[], &commits, &[]).unwrap();
        assert_eq!(live.dead_layers, vec![3, 4, 9]);
        // a soft-deleted x inside its grace keeps 3 and 4 alive
        let dead = vec![DeadBranch {
            name: "x".into(),
            head_layer: 4,
            base_commit: 1,
            deleted_at_ns: 0,
        }];
        assert_eq!(
            live_sets(&layers, &[b("main", 5, 1, "open")], &dead, &commits, &[])
                .unwrap()
                .dead_layers,
            vec![9]
        );
    }
    #[test]
    fn tags_commit_layers_and_merge_parents_keep_history_alive() {
        // commit 7 on layer 3 (x's own layer), tagged: 3 and its chain stay although no branch points there
        let layers = vec![l(1, 0), l(2, 1), l(3, 2), l(4, 3), l(5, 2)];
        let commits = vec![c(1, 2, 0, 0), c(7, 3, 1, 0)];
        let tags = vec![Tag {
            name: "t".into(),
            commit: 7,
            message: String::new(),
            time_ns: 0,
        }];
        assert_eq!(
            live_sets(&layers, &[b("main", 5, 1, "open")], &[], &commits, &tags)
                .unwrap()
                .dead_layers,
            vec![4]
        );
        // a merge commit 8 on main whose parent2 is commit 7: the merged branch's history stays alive for merge-base walks even without the tag
        let layers = vec![l(1, 0), l(2, 1), l(3, 2), l(4, 3), l(5, 2), l(6, 5)];
        let commits = vec![c(1, 2, 0, 0), c(7, 3, 1, 0), c(8, 5, 1, 7)];
        let live = live_sets(&layers, &[b("main", 6, 8, "open")], &[], &commits, &[]).unwrap();
        assert!(
            live.layers.contains(&3) && live.commits.contains(&7),
            "parent2 of a live commit is live"
        );
        assert_eq!(live.dead_layers, vec![4]);
    }
    #[test]
    fn merging_staging_layer_is_a_root() {
        let layers = vec![l(1, 0), l(2, 1), l(3, 2)];
        let live = live_sets(&layers, &[b("main", 2, 0, "merging:3")], &[], &[], &[]).unwrap();
        assert!(live.dead_layers.is_empty());
    }
    #[test]
    fn fails_closed_on_missing_rows() {
        let layers = vec![l(1, 0), l(2, 1)];
        assert!(
            live_sets(&layers, &[b("main", 9, 0, "open")], &[], &[], &[]).is_err(),
            "a head with no Layer row"
        );
        assert!(
            live_sets(&[l(2, 7)], &[b("main", 2, 0, "open")], &[], &[], &[]).is_err(),
            "a parent with no Layer row"
        );
        assert!(
            live_sets(&layers, &[b("main", 2, 4, "open")], &[], &[], &[]).is_err(),
            "a base commit with no Commit row"
        );
        assert!(
            live_sets(&layers, &[b("main", 2, 0, "merging:xx")], &[], &[], &[]).is_err(),
            "an unreadable merging state"
        );
    }
    /// Property test on random layer/commit/tag graphs against an independent naive fixed point: dead = exactly the unreachable ones, no live layer has a dead parent, no live commit a dead parent.
    #[test]
    fn random_graphs_match_a_naive_closure() {
        let mut s = 0x9E37_79B9_7F4A_7C15u64;
        let mut rnd = move |n: u64| {
            s ^= s << 13;
            s ^= s >> 7;
            s ^= s << 17;
            s % n.max(1)
        };
        for _ in 0..300 {
            let nl = 2 + rnd(40) as i64;
            let layers: Vec<Layer> = (1..=nl)
                .map(|i| l(i, if i == 1 { 0 } else { rnd(i as u64) as i64 }))
                .collect();
            let nc = rnd(20) as i64;
            let commits: Vec<Commit> = (1..=nc)
                .map(|i| {
                    c(
                        i,
                        1 + rnd(nl as u64) as i64,
                        if i > 1 && rnd(2) == 0 {
                            1 + rnd((i - 1) as u64) as i64
                        } else {
                            0
                        },
                        if i > 1 && rnd(4) == 0 {
                            1 + rnd((i - 1) as u64) as i64
                        } else {
                            0
                        },
                    )
                })
                .collect();
            let branches: Vec<Branch> = (0..1 + rnd(4))
                .map(|k| {
                    b(
                        &format!("b{k}"),
                        1 + rnd(nl as u64) as i64,
                        if nc > 0 && rnd(2) == 0 {
                            1 + rnd(nc as u64) as i64
                        } else {
                            0
                        },
                        "open",
                    )
                })
                .collect();
            let dead: Vec<DeadBranch> = (0..rnd(2))
                .map(|k| DeadBranch {
                    name: format!("d{k}"),
                    head_layer: 1 + rnd(nl as u64) as i64,
                    base_commit: 0,
                    deleted_at_ns: 0,
                })
                .collect();
            let tags: Vec<Tag> = (0..rnd(3))
                .filter(|_| nc > 0)
                .map(|k| Tag {
                    name: format!("t{k}"),
                    commit: 1 + rnd(nc as u64) as i64,
                    message: String::new(),
                    time_ns: 0,
                })
                .collect();
            let got = live_sets(&layers, &branches, &dead, &commits, &tags).unwrap();
            // naive: iterate until nothing changes
            let par: BTreeMap<i64, i64> = layers.iter().map(|x| (x.layer, x.parent)).collect();
            let mut ll: BTreeSet<i64> = branches
                .iter()
                .map(|x| x.head_layer)
                .chain(dead.iter().map(|d| d.head_layer))
                .collect();
            let mut cc: BTreeSet<i64> = branches
                .iter()
                .map(|x| x.base_commit)
                .filter(|x| *x > 0)
                .chain(tags.iter().map(|t| t.commit))
                .collect();
            loop {
                let (a, bn) = (ll.len(), cc.len());
                for x in ll.clone() {
                    let p = par[&x];
                    if p != 0 {
                        ll.insert(p);
                    }
                }
                for x in cc.clone() {
                    let cm = &commits[(x - 1) as usize];
                    ll.insert(cm.layer);
                    if cm.parent1 > 0 {
                        cc.insert(cm.parent1);
                    }
                    if cm.parent2 > 0 {
                        cc.insert(cm.parent2);
                    }
                }
                for cm in &commits {
                    if ll.contains(&cm.layer) {
                        cc.insert(cm.id);
                    }
                }
                if ll.len() == a && cc.len() == bn {
                    break;
                }
            }
            assert_eq!(got.layers, ll, "live layers differ");
            assert_eq!(got.commits, cc, "live commits differ");
            assert_eq!(got.dead_layers.len() + got.layers.len(), layers.len());
            for x in &got.layers {
                let p = par[x];
                assert!(p == 0 || got.layers.contains(&p), "a live layer has a dead parent");
            }
            for x in &got.commits {
                let cm = &commits[(*x - 1) as usize];
                for p in [cm.parent1, cm.parent2] {
                    assert!(p == 0 || got.commits.contains(&p), "a live commit has a dead parent");
                }
            }
        }
    }
}
