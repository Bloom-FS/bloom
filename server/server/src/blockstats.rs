//! Block store metrics and the per-volume policy. PostgreSQL holds metadata only on a BLOCK volume: `BLOOMD_BLOCK_VOLUMES` (comma separated volume id prefixes) marks the volumes whose file data must go
//! through blocks (CommitBlock); on them Write / WriteBlocks / Batch ops that carry file data are REFUSED (ENOTSUP, x-errno 95, nothing applied). Empty list = no block volume (the default).
//! The entry `*` means EVERY volume (alone or among prefixes: `*` wins); empty entries are ignored (an empty prefix does NOT mean "all": write `*`).
use crate::poison::RwLockExt;
use std::sync::LazyLock;
use tonic::metadata::MetadataValue;

use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::registry::Registry;

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ResultL {
    result: String,
}
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct VolL {
    volume: String,
}
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ReasonL {
    reason: String,
}
static ENOENT: LazyLock<Family<ReasonL, Counter>> = LazyLock::new(Family::default);
static EINVAL: LazyLock<Family<ReasonL, Counter>> = LazyLock::new(Family::default);
struct Bs {
    commits: Family<ResultL, Counter>,
    entries: Family<ResultL, Counter>,
    rows: Counter,
    bytes: Family<VolL, Counter>,
    refused: Family<VolL, Counter>,
    plan_files: Family<ResultL, Counter>,
    plan_segments: Counter,
}
static BS: LazyLock<Bs> = LazyLock::new(|| Bs {
    commits: Family::default(),
    entries: Family::default(),
    rows: Counter::default(),
    bytes: Family::default(),
    refused: Family::default(),
    plan_files: Family::default(),
    plan_segments: Counter::default(),
});
static BLOCK_VOLUMES: LazyLock<Vec<String>> =
    LazyLock::new(|| parse_prefixes(&std::env::var("BLOOMD_BLOCK_VOLUMES").unwrap_or_default()));
/// `BLOOMD_BLOCK_VOLUMES` -> its entries (trimmed, empty ones dropped).
fn parse_prefixes(v: &str) -> Vec<String> {
    v.split(',')
        .map(|x| x.trim().to_string())
        .filter(|x| !x.is_empty())
        .collect()
}
/// True when one of `prefixes` covers `vol`: the entry `*` covers every volume, any other entry is a volume id prefix.
fn prefixes_cover(prefixes: &[String], vol: &str) -> bool {
    prefixes.iter().any(|p| p == "*" || vol.starts_with(p.as_str()))
}

pub fn register(r: &mut Registry) {
    r.register("bloomfs_block_entry_einval", "CommitBlock entries answered EINVAL at apply time by reason: not_regular, short_row (the row before the entry is a short non-empty chunk), shrink (a publish smaller than the current size)", EINVAL.clone());
    r.register("bloomfs_block_entry_enoent", "CommitBlock entries answered ENOENT by reason: retired (inode orphaned, nlink 0, within the orphan TTL: the file was unlinked or replaced before the entry arrived) or gone (no live inode row: never existed, or already swept after the TTL; look the inode up with psql in the volume's inode table, docs/OPERATIONS.md)", ENOENT.clone());
    r.register(
        "bloomfs_block_commits",
        "CommitBlock calls by result (applied, missing: the object is not in the store, invalid)",
        BS.commits.clone(),
    );
    r.register("bloomfs_block_entries", "CommitBlock file entries by result (ok, or the errno that refused the entry: its range stays dead in the block)", BS.entries.clone());
    r.register("bloomfs_block_rows", "Pointer rows written by CommitBlock (metadata rows: the only thing a block volume stores in PostgreSQL per 30 kB of data)", BS.rows.clone());
    r.register("bloomfs_block_bytes", "Bytes of blocks committed per volume (block length per applied CommitBlock): file data held in the object store, not in PostgreSQL", BS.bytes.clone());
    r.register(
        "bloomfs_block_refused_writes",
        "Writes carrying file data refused on a block volume (data_in_store = refuse)",
        BS.refused.clone(),
    );
    r.register(
        "bloomfs_read_plan_many_files",
        "ReadPlanMany files by result (ok, or the errno)",
        BS.plan_files.clone(),
    );
    r.register(
        "bloomfs_read_plan_many_segments",
        "Segments returned by ReadPlanMany",
        BS.plan_segments.clone(),
    );
}
/// A CommitBlock entry answered ENOENT: `reason` is "retired" (orphan, nlink 0) or "gone" (no live row: never existed or already swept).
pub fn count_enoent(reason: &str) {
    ENOENT.get_or_create(&ReasonL { reason: reason.into() }).inc();
}
pub fn count_einval(reason: &str) {
    EINVAL.get_or_create(&ReasonL { reason: reason.into() }).inc();
}
pub fn count_commit(result: &str) {
    BS.commits.get_or_create(&ResultL { result: result.into() }).inc();
}
pub fn count_entry(result: &str, n: u64) {
    if n > 0 {
        BS.entries.get_or_create(&ResultL { result: result.into() }).inc_by(n);
    }
}
pub fn count_rows(n: u64) {
    BS.rows.inc_by(n);
}
pub fn count_bytes(vol: &str, n: u64) {
    BS.bytes.get_or_create(&VolL { volume: vol.into() }).inc_by(n);
}
pub fn count_plan_file(result: &str) {
    BS.plan_files.get_or_create(&ResultL { result: result.into() }).inc();
}
pub fn count_plan_segments(n: u64) {
    BS.plan_segments.inc_by(n);
}

/// Volumes whose stored marker (Counter `block-volume`, see `fsops::set_block_marker`) this process has read: a marked volume is a block volume for EVERY server of this build, whatever its env.
static MARKED: std::sync::LazyLock<std::sync::RwLock<std::collections::HashSet<String>>> =
    std::sync::LazyLock::new(|| std::sync::RwLock::new(std::collections::HashSet::new()));
pub fn mark_known(vol: &str) {
    MARKED.write_unpoisoned().insert(vol.to_string());
}
/// The volume was deleted: forget its marker.
pub fn forget(vol: &str) {
    MARKED.write_unpoisoned().remove(vol);
}
/// True when this server's OWN policy (env prefixes) covers `vol`: such a server also WRITES the marker.
#[must_use]
pub fn env_policy_covers(vol: &str) -> bool {
    prefixes_cover(&BLOCK_VOLUMES, vol)
}
/// True when `vol` is a block volume: its id starts with one of the BLOOMD_BLOCK_VOLUMES prefixes (or the list holds `*`), or its stored marker was read.
#[must_use]
pub fn is_block_volume(vol: &str) -> bool {
    env_policy_covers(vol) || MARKED.read_unpoisoned().contains(vol)
}

/// The refusal of file data on a block volume: FailedPrecondition + x-errno 95 (ENOTSUP) + x-outcome not-applied, NOT retryable.
#[must_use]
pub fn refuse_status(vol: &str) -> tonic::Status {
    BS.refused.get_or_create(&VolL { volume: vol.into() }).inc();
    let mut s = tonic::Status::new(
        tonic::Code::FailedPrecondition,
        "block volume: file data is stored in object-store blocks (PrepareUpload block=true, upload, CommitBlock), not in the database: Write is refused here",
    );
    s.metadata_mut().insert("x-errno", MetadataValue::from_static("95"));
    s.metadata_mut()
        .insert("x-outcome", MetadataValue::from_static("not-applied"));
    s
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn refusal_is_enotsup_and_not_retryable() {
        let s = refuse_status("blk-1");
        assert_eq!(s.code(), tonic::Code::FailedPrecondition);
        assert_eq!(s.metadata().get("x-errno").unwrap(), "95");
        assert!(s.metadata().get("x-retryable").is_none());
        assert_eq!(s.metadata().get("x-outcome").unwrap(), "not-applied");
    }
    /// `*` = every volume, alone or among prefixes; prefixes keep their meaning; empty entries are ignored (they never mean "all").
    #[test]
    fn block_volume_prefixes_and_the_star() {
        let covers = |env: &str, vol: &str| prefixes_cover(&parse_prefixes(env), vol);
        for vol in ["blk-1", "vol-1", "a", "Z9-x"] {
            assert!(covers("*", vol), "{vol}");
            assert!(covers(" * ", vol), "{vol}");
            assert!(covers("blk-,*", vol), "{vol}");
            assert!(covers("*,blk-", vol), "{vol}");
        }
        assert!(covers("blk-", "blk-1") && !covers("blk-", "vol-1"));
        assert!(covers("blk-, tmp-", "tmp-x") && covers("blk-,tmp-", "blk-9") && !covers("blk-,tmp-", "vol-1"));
        for env in ["", ",", " , ", ",,"] {
            assert!(!covers(env, "vol-1"), "{env:?}: no block volume");
        }
        assert!(!covers("blk-,", "vol-1"), "an empty entry is not a wildcard");
        assert!(!covers("blk*", "blk-1"), "only a whole `*` entry is a wildcard");
    }
}
