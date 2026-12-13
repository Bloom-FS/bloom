//! Layer summaries: which inodes / directory parents / dirent names a FROZEN layer holds.
//!
//! A branch read resolves a key by asking every layer of the stack (head plus all frozen ancestors); at depth 100 that is 100 store reads per
//! inode, per dirent and per directory-time probe, and `readdir`-plus multiplies it by the entries. Almost all of those layers do not hold the key.
//! A frozen layer never changes (a layer is frozen before another layer is stacked on it, and only the head is ever written), so a set of what it
//! contains, built once, is valid for ever: a read skips every frozen layer whose summary says "absent". Summaries are built lazily in the background
//! (the server, after a read resolved a view), per process, never persisted; a layer without a summary (not built yet, or too big) is simply probed for every key.
//! The sets are exact for inodes and directory parents and hash-exact (64-bit) for dirent keys: a hash collision only costs one useless read, there
//! is no false negative. Chunk records and the directory-time index entries of a layer exist only where the layer holds an inode record, respectively a
//! dirent with that parent (copy-up writes the inode record with the chunks; the max-ever index is maintained by dirent writes), so the same sets guard them.
use crate::poison::{MutexExt, RwLockExt};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, LazyLock, Mutex, RwLock};

use crate::fsops::View;

#[derive(Debug, Default)]
pub struct LayerSummary {
    pub inos: HashSet<i64>,
    pub dparents: HashSet<i64>,
    pub dkeys: HashSet<u64>,
    /** inodes that have any Xattr row in the layer */
    pub xinos: HashSet<i64>,
}
impl LayerSummary {
    #[must_use]
    pub fn size(&self) -> usize {
        self.inos.len() + self.dparents.len() + self.dkeys.len() + self.xinos.len()
    }
}

/// A layer with more rows than this is never summarized (it is read every time, like the head).
pub const MAX_ROWS_PER_LAYER: usize = 300_000;
/// Entries held by all summaries together (about 16 bytes each): beyond it no new summary is built.
pub const MAX_TOTAL_ENTRIES: usize = 8_000_000;

static ENABLED: AtomicBool = AtomicBool::new(false);
pub fn set_enabled(on: bool) {
    ENABLED.store(on, Relaxed);
}
#[must_use]
pub fn enabled() -> bool {
    ENABLED.load(Relaxed)
}

static MAP: LazyLock<RwLock<HashMap<String, HashMap<i64, Arc<LayerSummary>>>>> = LazyLock::new(Default::default);
/// What this process knows about building a layer's summary: being built, failed at some time (retried later), or too big (never).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Try {
    Building,
    Failed(u64),
    TooBig,
}
static TRIED: LazyLock<Mutex<HashMap<String, HashMap<i64, Try>>>> = LazyLock::new(Default::default);
/// The volume was deleted: drop its layer summaries (layer numbers start again in a new volume with the same name).
pub fn forget_volume(vol: &str) {
    MAP.write_unpoisoned().remove(vol);
    TRIED.lock_unpoisoned().remove(vol);
}
// failure handling: a build that fails is retried after RETRY_S (not never); 3 consecutive failures open a circuit breaker for BREAKER_S during which no build starts
static RETRY_S: AtomicU64 = AtomicU64::new(300);
static BREAKER_S: AtomicU64 = AtomicU64::new(60);
static BREAKER_UNTIL_MS: AtomicU64 = AtomicU64::new(0);
static CONSECUTIVE_FAILS: AtomicU64 = AtomicU64::new(0);
static N_FAILED: AtomicU64 = AtomicU64::new(0);
static N_RETRIED: AtomicU64 = AtomicU64::new(0);
static N_BREAKER_OPENS: AtomicU64 = AtomicU64::new(0);
pub fn set_failure_policy(retry_s: u64, breaker_s: u64) {
    RETRY_S.store(retry_s, Relaxed);
    BREAKER_S.store(breaker_s, Relaxed);
}
fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}
/// (failed builds, retried builds, breaker openings, breaker open now (0/1))
#[must_use]
pub fn failure_stats() -> (u64, u64, u64, u64) {
    (
        N_FAILED.load(Relaxed),
        N_RETRIED.load(Relaxed),
        N_BREAKER_OPENS.load(Relaxed),
        u64::from(now_ms() < BREAKER_UNTIL_MS.load(Relaxed)),
    )
}
static TOTAL: AtomicU64 = AtomicU64::new(0);

// counters for the metrics: reads issued / skipped per kind
pub const KINDS: [&str; 6] = ["inode", "dirent", "dir_time", "readdir_scan", "chunk_scan", "xattr"];
/// index of the xattr kind in `KINDS`
pub const KIND_XATTR: usize = 5;
static ISSUED: [AtomicU64; 6] = [const { AtomicU64::new(0) }; 6];
static SKIPPED: [AtomicU64; 6] = [const { AtomicU64::new(0) }; 6];
#[must_use]
pub fn counts(kind: usize) -> (u64, u64) {
    (ISSUED[kind].load(Relaxed), SKIPPED[kind].load(Relaxed))
}
#[must_use]
pub fn summaries() -> (u64, u64) {
    (
        MAP.read_unpoisoned().values().map(HashMap::len).sum::<usize>() as u64,
        TOTAL.load(Relaxed),
    )
}

#[must_use]
pub fn dkey(parent: i64, name: &str) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64 ^ (parent as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    for b in name.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x100_0000_01b3);
    }
    h
}

pub enum Probe<'a> {
    Ino(i64),
    Dirent(i64, &'a str),
    Parent(i64),
    Xino(i64),
}

/// The layers of `v` that must be asked about `probe`, top first. The head (index 0) is always asked; a frozen layer is skipped only when its
/// summary exists and does not hold the key. `kind` indexes `KINDS` for the counters.
#[must_use]
pub fn layers_to_read(v: &View, probe: &Probe, kind: usize) -> Vec<i64> {
    if !enabled() || v.stack.len() < 2 {
        ISSUED[kind].fetch_add(v.stack.len() as u64, Relaxed);
        return v.stack.clone();
    }
    let map = MAP.read_unpoisoned();
    let vm = map.get(&v.vol);
    let mut out = Vec::with_capacity(v.stack.len());
    let mut skipped = 0u64;
    for (i, l) in v.stack.iter().enumerate() {
        if i > 0 {
            if let Some(s) = vm.and_then(|m| m.get(l)) {
                let has = match probe {
                    Probe::Ino(x) => s.inos.contains(x),
                    Probe::Dirent(p, n) => s.dkeys.contains(&dkey(*p, n)),
                    Probe::Parent(p) => s.dparents.contains(p),
                    Probe::Xino(x) => s.xinos.contains(x),
                };
                if !has {
                    skipped += 1;
                    continue;
                }
            }
        }
        out.push(*l);
    }
    ISSUED[kind].fetch_add(out.len() as u64, Relaxed);
    SKIPPED[kind].fetch_add(skipped, Relaxed);
    out
}

/// Frozen layers of `v` (all but the head) that have no summary, are not being built, did not fail within the last RETRY_S and are not too big; marks them as being built (the
/// caller builds them). Nothing is claimed while the circuit breaker is open.
#[must_use]
pub fn claim_missing(v: &View, max: usize) -> Vec<i64> {
    if !enabled() || TOTAL.load(Relaxed) as usize > MAX_TOTAL_ENTRIES {
        return vec![];
    }
    let now = now_ms();
    if now < BREAKER_UNTIL_MS.load(Relaxed) {
        return vec![];
    }
    let map = MAP.read_unpoisoned();
    let vm = map.get(&v.vol);
    let mut tried = TRIED.lock_unpoisoned();
    let retry_ms = RETRY_S.load(Relaxed) * 1000;
    let tv = tried.get(&v.vol);
    let mut todo: Vec<(i64, bool)> = vec![];
    for l in v.stack.iter().skip(1) {
        if vm.is_some_and(|m| m.contains_key(l)) {
            continue;
        }
        match tv.and_then(|t| t.get(l)) {
            None => todo.push((*l, false)),
            Some(Try::Failed(at)) if now.saturating_sub(*at) >= retry_ms => todo.push((*l, true)),
            Some(_) => continue,
        }
        if todo.len() >= max {
            break;
        }
    }
    if !todo.is_empty() {
        let e = tried.entry(v.vol.clone()).or_default();
        for (l, retry) in &todo {
            e.insert(*l, Try::Building);
            if *retry {
                N_RETRIED.fetch_add(1, Relaxed);
            }
        }
    }
    todo.into_iter().map(|x| x.0).collect()
}
/// The build of `layer` failed (timeout, error): it is retried after RETRY_S; 3 failures in a row open the breaker.
pub fn build_failed(vol: &str, layer: i64) {
    N_FAILED.fetch_add(1, Relaxed);
    TRIED
        .lock_unpoisoned()
        .entry(vol.to_string())
        .or_default()
        .insert(layer, Try::Failed(now_ms()));
    if CONSECUTIVE_FAILS.fetch_add(1, Relaxed) + 1 >= 3 {
        CONSECUTIVE_FAILS.store(0, Relaxed);
        BREAKER_UNTIL_MS.store(now_ms() + BREAKER_S.load(Relaxed) * 1000, Relaxed);
        N_BREAKER_OPENS.fetch_add(1, Relaxed);
    }
}
/// The layer is too big to summarize: read every time, never retried.
pub fn build_too_big(vol: &str, layer: i64) {
    TRIED
        .lock_unpoisoned()
        .entry(vol.to_string())
        .or_default()
        .insert(layer, Try::TooBig);
}
pub fn install(vol: &str, layer: i64, s: LayerSummary) {
    CONSECUTIVE_FAILS.store(0, Relaxed);
    if let Some(t) = TRIED.lock_unpoisoned().get_mut(vol) {
        t.remove(&layer);
    }
    TOTAL.fetch_add(s.size() as u64, Relaxed);
    MAP.write_unpoisoned()
        .entry(vol.to_string())
        .or_default()
        .insert(layer, Arc::new(s));
}
/// Forget everything (tests, volume reset): summaries are rebuilt on demand.
pub fn clear() {
    MAP.write_unpoisoned().clear();
    TRIED.lock_unpoisoned().clear();
    TOTAL.store(0, Relaxed);
    CONSECUTIVE_FAILS.store(0, Relaxed);
    BREAKER_UNTIL_MS.store(0, Relaxed);
}

#[cfg(test)]
mod tests {
    use super::*;
    // the summaries, the failure state and the enabled flag are process globals: the tests of this module run one at a time
    static LOCK: Mutex<()> = Mutex::new(());
    fn view(stack: &[i64]) -> View {
        View {
            stack: stack.to_vec(),
            vol: "v-test".into(),
            locked: false,
            read_only: false,
        }
    }

    #[test]
    fn frozen_layers_without_the_key_are_skipped_and_the_head_never() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        clear();
        set_enabled(true);
        let mut s2 = LayerSummary::default();
        s2.inos.insert(7);
        s2.dkeys.insert(dkey(1, "a"));
        s2.dparents.insert(1);
        install("v-test", 2, s2);
        install("v-test", 3, LayerSummary::default());
        let v = view(&[9, 3, 2, 1]); // 9 = head, 1 = no summary yet
        assert_eq!(
            layers_to_read(&v, &Probe::Ino(7), 0),
            vec![9, 2, 1],
            "3 is skipped, 2 holds it, 1 is unknown so it is read"
        );
        assert_eq!(layers_to_read(&v, &Probe::Ino(8), 0), vec![9, 1]);
        assert_eq!(layers_to_read(&v, &Probe::Dirent(1, "a"), 1), vec![9, 2, 1]);
        assert_eq!(layers_to_read(&v, &Probe::Dirent(1, "b"), 1), vec![9, 1]);
        assert_eq!(layers_to_read(&v, &Probe::Parent(1), 2), vec![9, 2, 1]);
        assert_eq!(layers_to_read(&v, &Probe::Parent(2), 2), vec![9, 1]);
        set_enabled(false);
        assert_eq!(
            layers_to_read(&v, &Probe::Ino(8), 0),
            v.stack,
            "disabled: every layer is read"
        );
        clear();
    }
    #[test]
    fn missing_layers_are_claimed_once() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        clear();
        set_enabled(true);
        let v = view(&[9, 3, 2]);
        assert_eq!(claim_missing(&v, 10), vec![3, 2]);
        assert!(claim_missing(&v, 10).is_empty(), "already claimed");
        set_enabled(false);
        clear();
    }
    #[test]
    fn failed_builds_are_retried_later_and_three_in_a_row_open_the_breaker() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        clear();
        set_enabled(true);
        set_failure_policy(0, 3600); // retry at once, breaker for an hour
        let v = view(&[9, 5, 4, 3, 2]);
        assert_eq!(claim_missing(&v, 2), vec![5, 4], "at most 2 per call");
        build_failed("v-test", 5);
        build_failed("v-test", 4);
        assert_eq!(
            claim_missing(&v, 2),
            vec![5, 4],
            "failed layers come back (retry_s = 0), the first two before 3 and 2"
        );
        assert_eq!(failure_stats().1, 2, "two retries counted");
        build_failed("v-test", 5); // third failure in a row
        let (failed, _, opens, open_now) = failure_stats();
        assert_eq!((failed, opens, open_now), (3, 1, 1));
        assert!(
            claim_missing(&v, 2).is_empty(),
            "nothing is claimed while the breaker is open"
        );
        set_failure_policy(300, 60);
        clear(); // a success resets the streak
        let v2 = view(&[9, 7]);
        assert_eq!(claim_missing(&v2, 1), vec![7]);
        build_failed("v-test", 7);
        build_failed("v-test", 7);
        install("v-test", 7, LayerSummary::default());
        build_failed("v-test", 8);
        assert_eq!(
            failure_stats().3,
            0,
            "an install between failures resets the consecutive count: no breaker"
        );
        set_enabled(false);
        clear();
    }
}
