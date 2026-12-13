//! Filesystem operations inside the caller's transaction (one RPC = one transaction), over a LAYER STACK.
//! A branch = open top layer + frozen ancestors. Reads resolve top-down (first hit or whiteout wins);
//! writes copy-up into the top layer. Shortcuts: no permission checks (the kernel or the mount checks the mode bits);
//! open-but-unlinked files are kept as orphans for BLOOMD_ORPHAN_TTL_S (0 here = deleted at once; the server default is 600 s).
//! Merges are built in a staging layer over several transactions (merge.rs).
use crate::poison::{MutexExt, RwLockExt};
use std::collections::{BTreeMap, BTreeSet};

use crate::store::Store;
use bloom_fs_store::{
    ElementOwned, RawScanEndKey, RawScanStartKey, RecordReadMode, ScanLimit, ScanProperty, TupleRange,
};

use crate::error::*;
use crate::model::{
    Branch, Chunk, Commit, Counter, DeadBranch, Dirent, GC_MARKED, Inode, Layer, ObjGc, Orphan, Session, Tag, Xattr,
    dir_mtime_index,
};

pub const ROOT_LAYER: i64 = 1;
pub const ROOT_INO: i64 = 1;
pub const DEFAULT_CHUNK: usize = 30_000;
static CHUNK_SZ: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(DEFAULT_CHUNK);
/// Test and benchmark knob: the chunk size (default 30,000 bytes) is a process-global.
pub fn set_chunk(n: usize) {
    CHUNK_SZ.store(n, std::sync::atomic::Ordering::Relaxed);
}
pub fn chunk() -> usize {
    CHUNK_SZ.load(std::sync::atomic::Ordering::Relaxed)
}
pub const MAX_NAME: usize = 255;
/// Largest file (sparse) the server accepts: a write or truncate beyond it is EFBIG. Keeps `offset + len` and the i64 size away from overflow.
pub const MAX_FILE_SIZE: u64 = 1 << 50;
/// Longest symlink target (PATH_MAX): a longer one is ENAMETOOLONG (the target is stored inside the inode record).
pub const MAX_SYMLINK: usize = 4096;
/// `offset + len`, refused with EFBIG when it overflows or passes MAX_FILE_SIZE.
fn extent_end(offset: u64, len: usize) -> R<u64> {
    offset
        .checked_add(len as u64)
        .filter(|e| *e <= MAX_FILE_SIZE)
        .map_or_else(|| errno(EFBIG), Ok)
}

pub const S_IFMT: i64 = 0o170_000;
pub const S_IFDIR: i64 = 0o040_000;
pub const S_IFREG: i64 = 0o100_000;
pub const S_IFIFO: i64 = 0o010_000;
pub const S_IFCHR: i64 = 0o020_000;
pub const S_IFBLK: i64 = 0o060_000;
pub const S_IFSOCK: i64 = 0o140_000;
pub const S_IFLNK: i64 = 0o120_000;

type R<T> = Result<T, BloomFsError>;

/// Layer stack of one branch or commit, top (writable for a branch) first.
#[derive(Clone, Debug)]
pub struct View {
    pub stack: Vec<i64>,
    pub vol: String,
    /// the branch is being merged into by this process: writes must wait (see `merge`)
    pub locked: bool,
    /// a commit or tag view: every layer is frozen, writes are refused (EROFS)
    pub read_only: bool,
}
impl View {
    pub fn top(&self) -> i64 {
        self.stack[0]
    }
}

pub fn now_ns() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as i64)
}
pub(crate) fn errno<T>(e: i32) -> R<T> {
    Err(BloomFsError::Errno(e))
}
pub(crate) fn is_dir(i: &Inode) -> bool {
    i.mode & S_IFMT == S_IFDIR
}
/// DT_* of a mode: DIR 4, LNK 10, FIFO 1, CHR 2, BLK 6, SOCK 12, everything else REG 8.
pub(crate) fn kind_of(mode: i64) -> i64 {
    match mode & S_IFMT {
        S_IFDIR => 4,
        S_IFLNK => 10,
        S_IFIFO => 1,
        S_IFCHR => 2,
        S_IFBLK => 6,
        S_IFSOCK => 12,
        _ => 8,
    }
}
pub(crate) fn is_reg(i: &Inode) -> bool {
    i.mode & S_IFMT == S_IFREG
}
/// The types Mknod / a Batch create may make besides directories and symlinks.
fn mknod_type(mode: i64) -> bool {
    matches!(mode & S_IFMT, S_IFREG | S_IFIFO | S_IFCHR | S_IFBLK | S_IFSOCK)
}
pub(crate) fn dead(i: &Inode) -> bool {
    i.nlink < 0
}
/// A directory (or file) whose last name is gone while orphan retention keeps it readable by number: nlink 0. Live inodes always
/// have nlink >= 1 (directories 1, or 2 + subdirectories without the dirnlink fix). Such an inode answers GetAttr/ReadDir/Read by
/// number but must accept NO new name: a parent has to pass `live_parent`.
fn orphaned(i: &Inode) -> bool {
    i.nlink == 0
}
/// The check every operation that adds or removes a NAME under `p` runs on the parent it just read serializably: the removal of the
/// directory (rmdir writes its inode record) then conflicts with it, so one of the two retries and sees the other's outcome.
fn live_parent(p: &Inode) -> R<()> {
    if !is_dir(p) {
        return errno(ENOTDIR);
    }
    if orphaned(p) {
        return errno(ENOENT);
    }
    Ok(())
}

// ---------------- contention fixes (runtime switches, A/B) ----------------
// 1. BLOCK_ALLOC: inode ids come from a per-(server, volume) block reserved in its OWN transaction, instead of a
//    serializable read+write of `Counter "ino"` inside every create. Gaps are harmless (ids only need to be unique).
// 2. LAZY_DIR_TIME: a file create/unlink no longer reads+rewrites the parent inode (touch_dir). The directory's
//    mtime/ctime is the max of the inode's own and the `max_ever` index over its dirents (see `overlay_dir_time`).
//    mkdir/rmdir/rename still rewrite the parent (nlink changes). An explicit `utimens` on a directory STANDS until the next entry change
//    (the overlay applies only entry changes newer than the inode's own ctime; non-mtime changes of a directory materialise the displayed mtime first).
static BLOCK_ALLOC: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static LAZY_DIR_TIME: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
pub fn set_fixes(block_alloc: bool, lazy_dir_time: bool) {
    BLOCK_ALLOC.store(block_alloc, std::sync::atomic::Ordering::Relaxed);
    LAZY_DIR_TIME.store(lazy_dir_time, std::sync::atomic::Ordering::Relaxed);
}
// 3. DIR_NLINK1 (overlayfs/btrfs convention): a directory's st_nlink is the constant 1 ("unknown", which find/fts treat
//    as "do not count subdirectories"). mkdir/rmdir/rename then change no nlink, so with LAZY_DIR_TIME they no longer
//    read-modify-write the parent inode(s) at all: parent times come from the dirent index. Regular files keep an exact nlink.

// 4. ORPHANS (deferred reclaim, no client change): with a TTL > 0, removing the LAST name of an inode (unlink, rename-over, rmdir) only
//    drops the name. The inode record is rewritten with nlink 0, an `Orphan` record notes the time, and inode + chunks stay readable and
//    writable by inode number (a client's kernel keeps the inode open and addresses it by number). `sweep_*` deletes orphans older than the TTL.
//    Shortcuts: the sweeper only serves volumes this process has touched since it started (a volume never touched again after a
//    restart keeps its orphans), and the held-bytes cap counts from process start until the first full sweeper scan.
//    Inode numbers are never reused (monotonic counter, blocks never handed out twice), so an orphan cannot collide with a new file.
static ORPHAN_TTL_S: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
// Backpressure: orphan bytes/count held by this process (exact after each full sweeper scan, approximate in between) and the cap.
// Over the cap a new orphan falls back to the immediate delete, so the extra storage is bounded whatever the sweeper does.
static ORPHAN_MAX_BYTES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static ORPHAN_BYTES: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
static ORPHAN_COUNT: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
static ORPHAN_CREATED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static ORPHAN_REAPED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static ORPHAN_FALLBACK: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// 0 = no cap.
pub fn set_orphan_max_bytes(b: u64) {
    ORPHAN_MAX_BYTES.store(b, std::sync::atomic::Ordering::Relaxed);
}
/// `(count, bytes, created, reaped, fallbacks)` of this process.
#[must_use]
pub fn orphan_stats() -> (i64, i64, u64, u64, u64) {
    use std::sync::atomic::Ordering::Relaxed;
    (
        ORPHAN_COUNT.load(Relaxed),
        ORPHAN_BYTES.load(Relaxed),
        ORPHAN_CREATED.load(Relaxed),
        ORPHAN_REAPED.load(Relaxed),
        ORPHAN_FALLBACK.load(Relaxed),
    )
}
/// The sweeper completed a full scan of every volume: replace the running totals by the exact ones.
pub fn orphan_set_totals(count: i64, bytes: i64) {
    use std::sync::atomic::Ordering::Relaxed;
    ORPHAN_COUNT.store(count, Relaxed);
    ORPHAN_BYTES.store(bytes, Relaxed);
}
pub fn orphan_note_reaped(size: i64) {
    use std::sync::atomic::Ordering::Relaxed;
    ORPHAN_COUNT.fetch_sub(1, Relaxed);
    ORPHAN_BYTES.fetch_sub(size, Relaxed);
    ORPHAN_REAPED.fetch_add(1, Relaxed);
}
static TRACE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
pub fn set_orphan_ttl_s(s: u64) {
    ORPHAN_TTL_S.store(s, std::sync::atomic::Ordering::Relaxed);
}
#[must_use]
pub fn orphan_ttl_s() -> u64 {
    ORPHAN_TTL_S.load(std::sync::atomic::Ordering::Relaxed)
}
/// Mirrors the server's BLOOMD_TRACE_BATCH: orphan creation lines (attempt level, a transaction retry may repeat one).
pub fn set_trace(on: bool) {
    TRACE.store(on, std::sync::atomic::Ordering::Relaxed);
}
static DIR_NLINK1: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
pub fn set_dir_nlink1(on: bool) {
    DIR_NLINK1.store(on, std::sync::atomic::Ordering::Relaxed);
}
fn dir_nlink1() -> bool {
    DIR_NLINK1.load(std::sync::atomic::Ordering::Relaxed)
}
/// Parent rewrites are skipped only when BOTH nothing in it changes (no nlink) and its times come from the index.
fn parent_untouched() -> bool {
    dir_nlink1() && lazy_dir_time()
}
fn block_alloc() -> bool {
    BLOCK_ALLOC.load(std::sync::atomic::Ordering::Relaxed)
}
fn lazy_dir_time() -> bool {
    LAZY_DIR_TIME.load(std::sync::atomic::Ordering::Relaxed)
}

pub const INO_BLOCK: i64 = 1024;
pub type BoxFut<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;
/// Reserves `n` inode ids in a COMMITTED transaction of its own (never the caller's: the caller's may retry or abort),
/// returning the first id of `[first, first + n)`. Implemented where a `Database` is available (the server).
pub trait InoBlockSource: Send + Sync {
    fn reserve<'a>(&'a self, vol: &'a str, n: i64) -> BoxFut<'a, R<i64>>;
}
static BLOCK_SOURCE: std::sync::OnceLock<std::sync::Arc<dyn InoBlockSource>> = std::sync::OnceLock::new();
pub fn set_block_source(s: std::sync::Arc<dyn InoBlockSource>) {
    let _ = BLOCK_SOURCE.set(s);
}
type Block = std::sync::Arc<futures::lock::Mutex<(i64, i64)>>; // (next, end), single-flight reservation per volume
static BLOCKS: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<String, Block>>> =
    std::sync::LazyLock::new(Default::default);
/// The volume was deleted: drop what this process remembers about it (its inode reservation block, its layer parents), so a new volume
/// with the same name starts from its own state (layer and inode numbers start again from the beginning).
pub fn forget_volume(vol: &str) {
    BLOCKS.lock_unpoisoned().remove(vol);
    LAYER_PARENTS.write_unpoisoned().retain(|(v, _), _| v != vol);
    // the point reads cached for its frozen layers: a new volume with the same name reuses the layer numbers
    let mut f = FROZEN.lock_unpoisoned();
    f.cur.retain(|k, _| k.0 != vol);
    f.old.retain(|k, _| k.0 != vol);
}

/// One serializable bump of `Counter "ino"` by `n`, to be run by an `InoBlockSource` in its own transaction.
pub async fn reserve_ino_block(ldb: &mut impl Store, n: i64) -> R<i64> {
    let key = Counter::key("ino".to_string())?;
    let mut c = ldb
        .load_record::<Counter>(&key, RecordReadMode::Serializable)
        .await?
        .unwrap_or(Counter {
            name: "ino".into(),
            value: 1,
        });
    let first = c.value + 1;
    c.value += n;
    ldb.store_record(&c).await?;
    Ok(first)
}
async fn alloc_ino(ldb: &mut impl Store, vol: &str) -> R<i64> {
    let Some(src) = BLOCK_SOURCE.get().filter(|_| block_alloc()) else {
        return next(ldb, "ino").await;
    };
    let cell = BLOCKS
        .lock_unpoisoned()
        .entry(vol.to_string())
        .or_insert_with(|| std::sync::Arc::new(futures::lock::Mutex::new((0, 0))))
        .clone();
    let mut b = cell.lock().await;
    if b.0 >= b.1 {
        let first = src.reserve(vol, INO_BLOCK).await?;
        *b = (first, first + INO_BLOCK);
    }
    let id = b.0;
    b.0 += 1;
    Ok(id)
}

/// ReserveInos: `count` consecutive ids from the per-(server, volume) pool, no transaction unless the pool must be refilled.
/// Works whatever `BLOOMD_FIX` says. Not bound to a session: a number is valid for a Batch if it is not above the volume
/// counter and does not exist yet (see `batch`).
pub async fn reserve_inos(vol: &str, count: i64) -> R<i64> {
    let src = BLOCK_SOURCE
        .get()
        .ok_or_else(|| BloomFsError::Invalid("no inode block source configured".into()))?;
    let cell = BLOCKS
        .lock_unpoisoned()
        .entry(vol.to_string())
        .or_insert_with(|| std::sync::Arc::new(futures::lock::Mutex::new((0, 0))))
        .clone();
    let mut b = cell.lock().await;
    if b.1 - b.0 < count {
        let n = count.max(INO_BLOCK);
        let first = src.reserve(vol, n).await?;
        *b = (first, first + n);
    }
    let first = b.0;
    b.0 += count;
    Ok(first)
}
/// True when any layer of the stack already holds an inode record (a tombstone counts) for `ino`. Serializable reads: a
/// concurrent creator of the same number conflicts, so a number is never written twice.
async fn ino_taken(ldb: &impl Store, v: &View, ino: i64) -> R<bool> {
    let gets = crate::layersum::layers_to_read(v, &crate::layersum::Probe::Ino(ino), 0)
        .into_iter()
        .map(|l| async move {
            Ok::<_, BloomFsError>(
                ldb.load_record::<Inode>(&Inode::key(l, ino)?, RecordReadMode::Serializable)
                    .await?
                    .is_some(),
            )
        });
    for r in futures::future::join_all(gets).await {
        if r? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Effective directory times: max(inode's own, newest dirent change in any layer of the stack). Snapshot index reads
/// (no conflict range), one per layer, concurrent. No-op for non-directories or when LAZY_DIR_TIME is off.
async fn dir_index_time(ldb: &impl Store, v: &View, ino: i64) -> R<i64> {
    if !lazy_dir_time() {
        return Ok(0);
    }
    let idx = dir_mtime_index();
    let reads = crate::layersum::layers_to_read(v, &crate::layersum::Probe::Parent(ino), 2)
        .into_iter()
        .map(|l| {
            let idx = &idx;
            async move {
                // A volume whose store does not know the index yet (a fresh volume before its first Dirent write) has no
                // entry changes to report.
                let rows = match ldb
                    .scan_index(
                        idx,
                        &TupleRange::new_with_prefix(vec![ElementOwned::Int(l), ElementOwned::Int(ino)], Some(1)),
                        ScanLimit::Count(1),
                        ScanProperty::Forward,
                        RecordReadMode::Snapshot,
                    )
                    .await
                {
                    Err(bloom_fs_store::RecordError::CannotFindIndex(_)) => Vec::new(),
                    other => other?,
                };
                Ok::<_, BloomFsError>(
                    rows.first()
                        .and_then(|r| <[u8; 8]>::try_from(r.value.as_slice()).ok())
                        .map_or(0, i64::from_le_bytes),
                )
            }
        });
    let mut newest = 0;
    for r in futures::future::join_all(reads).await {
        newest = newest.max(r?);
    }
    Ok(newest)
}
/// Applies the directory view to an inode: constant nlink (when on) and times = max(inode's, `newest` entry change).
fn apply_dir_view(i: &mut Inode, newest: i64) {
    if !is_dir(i) {
        return;
    }
    if dir_nlink1() {
        i.nlink = 1;
    } // also normalizes directories stored by an older build
    // An entry change NEWER than the inode's own last change (its ctime, which every explicit change stamps) moves the directory time; an entry change OLDER than it does not, so an explicit
    // utimensat on a directory (tar sets the times after filling it) stands until the next entry change. Every non-mtime change of a directory inode first writes the displayed mtime into the inode
    // (`materialize_dir_mtime`), otherwise this rule would show a stale own mtime after e.g. a chmod.
    if newest > i.ctime_ns {
        i.mtime_ns = i.mtime_ns.max(newest);
        i.ctime_ns = newest;
    }
}
/// Writes the displayed mtime of a directory into its inode before a change that stamps its ctime without setting its mtime (chmod/chown, rename of the directory ...): after that stamp the overlay
/// no longer applies the (older) entry changes, so the own mtime must already hold them. A no-op for non-directories and when the directory time is not lazy.
async fn materialize_dir_mtime(ldb: &impl Store, v: &View, i: &mut Inode) -> R<()> {
    if !is_dir(i) || !lazy_dir_time() {
        return Ok(());
    }
    let n = dir_index_time(ldb, v, i.ino).await?;
    if n > i.ctime_ns {
        i.mtime_ns = i.mtime_ns.max(n);
    }
    Ok(())
}
/// Inode attributes as a client should see them (directory times overlaid).
///
/// The directory index read is issued CONCURRENTLY with the inode read (we do not know yet whether it is a directory; for a
/// file the index read finds nothing and costs no extra latency), so the overlay adds no serial round trip.
pub async fn getattr(ldb: &impl Store, v: &View, ino: i64) -> R<Inode> {
    getattr_hint(ldb, v, ino, true).await
}
/// `maybe_dir = false` (the caller's dirent says it is not a directory, DT_DIR = 4) skips the index read altogether.
async fn getattr_hint(ldb: &impl Store, v: &View, ino: i64, maybe_dir: bool) -> R<Inode> {
    if !maybe_dir {
        return get_inode(ldb, v, ino).await;
    }
    let (i, t) = futures::future::join(get_inode(ldb, v, ino), dir_index_time(ldb, v, ino)).await;
    let mut i = i?;
    apply_dir_view(&mut i, t?);
    Ok(i)
}

// ---------------- branches / layers ----------------
pub(crate) async fn next(ldb: &mut impl Store, name: &str) -> R<i64> {
    let key = Counter::key(name.to_string())?;
    let mut c = ldb
        .load_record::<Counter>(&key, RecordReadMode::Serializable)
        .await?
        .unwrap_or(Counter {
            name: name.into(),
            value: if name == "ino" || name == "layer" { 1 } else { 0 },
        });
    c.value += 1;
    ldb.store_record(&c).await?;
    Ok(c.value)
}

pub async fn get_branch(ldb: &impl Store, name: &str) -> R<Branch> {
    let name = if name.is_empty() { "main" } else { name };
    ldb.load_record::<Branch>(&Branch::key(name.to_string())?, RecordReadMode::Serializable)
        .await?
        .map_or_else(|| errno(ENOENT), Ok)
}
/// (volume, layer) -> parent layer. A layer's parent is fixed at creation (only `frozen` ever changes), so the
/// chain below a branch head never needs re-reading after the first walk (this saves one dependent read per layer).
static LAYER_PARENTS: std::sync::LazyLock<std::sync::RwLock<std::collections::HashMap<(String, i64), i64>>> =
    std::sync::LazyLock::new(Default::default);
pub(crate) async fn stack_from(ldb: &impl Store, vol: &str, head: i64) -> R<View> {
    let mut stack = vec![];
    let mut cur = head;
    while cur != 0 {
        stack.push(cur);
        let cached = LAYER_PARENTS.read_unpoisoned().get(&(vol.to_string(), cur)).copied();
        cur = match cached {
            Some(p) => p,
            None => {
                let l = ldb
                    .load_record::<Layer>(&Layer::key(cur)?, RecordReadMode::Serializable)
                    .await?
                    .map_or_else(|| errno(EIO), Ok)?;
                LAYER_PARENTS
                    .write_unpoisoned()
                    .insert((vol.to_string(), cur), l.parent);
                l.parent
            }
        };
    }
    Ok(View {
        stack,
        vol: vol.to_string(),
        locked: false,
        read_only: false,
    })
}
pub async fn branch_view(ldb: &impl Store, vol: &str, name: &str) -> R<View> {
    let b = get_branch(ldb, name).await?;
    let mut v = stack_from(ldb, vol, b.head_layer).await?;
    v.locked = b.state.starts_with("merging:") && crate::merge::is_active(vol, &b.name);
    Ok(v)
}
pub async fn commit_view(ldb: &impl Store, vol: &str, id: i64) -> R<View> {
    let c = ldb
        .load_record::<Commit>(&Commit::key(id)?, RecordReadMode::Serializable)
        .await?
        .map_or_else(|| errno(ENOENT), Ok)?;
    let mut v = stack_from(ldb, vol, c.layer).await?;
    v.read_only = true;
    Ok(v)
}
/// A ref is a branch name, a commit id written `c<N>`, or a tag name (resolved to its commit, read-only). Branch and tag names never collide, so the branch is tried first and a
/// tag is looked up only when there is no such branch: the hot path (a branch session) pays nothing.
pub async fn ref_view(ldb: &impl Store, vol: &str, r: &str) -> R<View> {
    if let Some(n) = r.strip_prefix('c').and_then(|n| n.parse::<i64>().ok()) {
        return commit_view(ldb, vol, n).await;
    }
    match branch_view(ldb, vol, r).await {
        Err(BloomFsError::Errno(ENOENT)) => match get_tag(ldb, r).await? {
            Some(t) => commit_view(ldb, vol, t.commit).await,
            None => errno(ENOENT),
        },
        other => other,
    }
}
// ---------------- tags ----------------
/// A tag name: the branch charset and length, not `main`, never `c<digits>` (`valid_branch_name` already refuses those).
#[must_use]
pub fn tag_name_ok(n: &str) -> bool {
    valid_branch_name(n) && n != "main"
}
pub async fn get_tag(ldb: &impl Store, name: &str) -> R<Option<Tag>> {
    if name.is_empty() {
        return Ok(None);
    }
    Ok(ldb
        .load_record::<Tag>(&Tag::key(name.to_string())?, RecordReadMode::Serializable)
        .await?)
}
pub async fn list_tags(ldb: &impl Store) -> R<Vec<Tag>> {
    Ok(ldb
        .scan_raw_records::<Tag>(
            &RawScanStartKey::Beginning,
            &RawScanEndKey::End,
            ScanLimit::Count(10_000),
        )
        .await?)
}
/// The commit of `r` when `r` names a tag and no branch (a tag as `from_ref`); `None` for a branch.
async fn get_tag_if_not_branch(ldb: &impl Store, r: &str) -> R<Option<i64>> {
    if ldb
        .load_record::<Branch>(
            &Branch::key(if r.is_empty() {
                "main".to_string()
            } else {
                r.to_string()
            })?,
            RecordReadMode::Serializable,
        )
        .await?
        .is_some()
    {
        return Ok(None);
    }
    Ok(get_tag(ldb, r).await?.map(|t| t.commit))
}
async fn name_taken(ldb: &impl Store, name: &str) -> R<bool> {
    // a soft-deleted branch keeps its name reserved until the GC removed its DeadBranch row
    Ok(ldb
        .load_record::<Branch>(&Branch::key(name.to_string())?, RecordReadMode::Serializable)
        .await?
        .is_some()
        || get_tag(ldb, name).await?.is_some()
        || ldb
            .load_record::<DeadBranch>(&DeadBranch::key(name.to_string())?, RecordReadMode::Serializable)
            .await?
            .is_some())
}
// ---------------- branch GC: soft delete (BLOOMD_BRANCH_GC=1) ----------------
pub async fn list_dead_branches(ldb: &impl Store) -> R<Vec<DeadBranch>> {
    Ok(ldb
        .scan_raw_records::<DeadBranch>(
            &RawScanStartKey::Beginning,
            &RawScanEndKey::End,
            ScanLimit::Count(10_000),
        )
        .await?)
}
/// The reachability inputs of the whole volume (small record types, read in one go) and the live sets, with the soft-deleted branches whose grace has not ended counted as roots.
pub async fn branch_graph(
    ldb: &impl Store,
    now_ns: i64,
    grace_ns: i64,
    without_branch: Option<&str>,
) -> R<(crate::branchgc::Live, Vec<DeadBranch>)> {
    let layers = ldb
        .scan_raw_records::<Layer>(
            &RawScanStartKey::Beginning,
            &RawScanEndKey::End,
            ScanLimit::Count(200_000),
        )
        .await?;
    let mut branches = list_branches(ldb).await?;
    if let Some(n) = without_branch {
        branches.retain(|b| b.name != n);
    }
    let dead = list_dead_branches(ldb).await?;
    let commits = ldb
        .scan_raw_records::<Commit>(
            &RawScanStartKey::Beginning,
            &RawScanEndKey::End,
            ScanLimit::Count(200_000),
        )
        .await?;
    let tags = list_tags(ldb).await?;
    let in_grace: Vec<DeadBranch> = dead
        .iter()
        .filter(|d| now_ns - d.deleted_at_ns < grace_ns)
        .cloned()
        .collect();
    let live =
        crate::branchgc::live_sets(&layers, &branches, &in_grace, &commits, &tags).map_err(BloomFsError::Internal)?;
    Ok((live, dead))
}
pub async fn count_dead_layers(ldb: &impl Store) -> R<usize> {
    Ok(ldb
        .scan_raw_records::<crate::model::DeadLayer>(
            &RawScanStartKey::Beginning,
            &RawScanEndKey::End,
            ScanLimit::Count(100_000),
        )
        .await?
        .len())
}
/// Does `b` hold work that no other root contains? = a layer of its chain that is dead once `b` is removed from the roots AND holds any row.
async fn has_unmerged_work(ldb: &impl Store, vol: &str, b: &Branch, now_ns: i64, grace_ns: i64) -> R<bool> {
    let (live, _) = branch_graph(ldb, now_ns, grace_ns, Some(&b.name)).await?;
    let stack = stack_from(ldb, vol, b.head_layer).await?;
    for l in stack.stack.iter().filter(|l| !live.layers.contains(l)) {
        let (start, end) = (
            RawScanStartKey::From(vec![ElementOwned::Int(*l)]),
            RawScanEndKey::KeyPrefix(vec![ElementOwned::Int(*l)]),
        );
        if !ldb
            .scan_raw_records::<Inode>(&start, &end, ScanLimit::Count(1))
            .await?
            .is_empty()
        {
            return Ok(true);
        }
        if !ldb
            .scan_raw_records::<Dirent>(&start, &end, ScanLimit::Count(1))
            .await?
            .is_empty()
        {
            return Ok(true);
        }
        if !ldb
            .scan_raw_records::<Chunk>(&start, &end, ScanLimit::Count(1))
            .await?
            .is_empty()
        {
            return Ok(true);
        }
        if !ldb
            .scan_raw_records::<Xattr>(&start, &end, ScanLimit::Count(1))
            .await?
            .is_empty()
        {
            return Ok(true);
        }
    }
    Ok(false)
}
/// The default branch of every volume: `init_volume` creates it and an EMPTY session id / ref means it (it is not stored per volume: there is no other default).
pub const DEFAULT_BRANCH: &str = "main";
/// A branch DeleteBranch always refuses (EPERM, `x-reason: protected`): the default branch, by its name or as the empty name.
#[must_use]
pub fn is_protected_branch(name: &str) -> bool {
    name.is_empty() || name == DEFAULT_BRANCH
}
/// Soft delete: ONE transaction deletes the Branch row and writes the DeadBranch row (the head layer stays a GC root for the grace window). Refusals: main / the default branch (EPERM), a branch that
/// is being merged into (`merging:*`) or is the source of a merge running in this process (EBUSY, retryable), unmerged work without `force` (EPERM).
pub async fn delete_branch(ldb: &mut impl Store, vol: &str, name: &str, force: bool, grace_ns: i64) -> R<DeadBranch> {
    if is_protected_branch(name) {
        return errno(EPERM);
    }
    let b = get_branch(ldb, name).await?;
    if b.state.starts_with("merging:") || crate::merge::is_running(vol, name) || crate::merge::is_source(vol, name) {
        return Err(BloomFsError::Busy(format!("branch {name} is being merged")));
    }
    let now = now_ns();
    if !force && has_unmerged_work(ldb, vol, &b, now, grace_ns).await? {
        return errno(EPERM);
    }
    let d = DeadBranch {
        name: b.name.clone(),
        head_layer: b.head_layer,
        base_commit: b.base_commit,
        deleted_at_ns: now,
    };
    ldb.store_record(&d).await?;
    ldb.delete_record(&b).await?;
    Ok(d)
}
/// Brings a soft-deleted branch back (ENOENT without a DeadBranch row: never deleted or already collected; EEXIST when the name was taken meanwhile, which cannot happen while the row exists).
pub async fn undelete_branch(ldb: &mut impl Store, name: &str) -> R<Branch> {
    let d = ldb
        .load_record::<DeadBranch>(&DeadBranch::key(name.to_string())?, RecordReadMode::Serializable)
        .await?
        .map_or_else(|| errno(ENOENT), Ok)?;
    if ldb
        .load_record::<Branch>(&Branch::key(name.to_string())?, RecordReadMode::Serializable)
        .await?
        .is_some()
    {
        return errno(EEXIST);
    }
    let b = Branch {
        name: d.name.clone(),
        head_layer: d.head_layer,
        base_commit: d.base_commit,
        state: "open".into(),
    };
    ldb.store_record(&b).await?;
    ldb.delete_record(&d).await?;
    Ok(b)
}
/// `ref_` = a branch (its head is committed atomically in this transaction, a new empty head opens on top) or a commit `c<N>` / another tag (no new layer). Immutable:
/// an existing branch or tag name is EEXIST, never an update.
pub async fn create_tag(ldb: &mut impl Store, ref_: &str, name: &str, message: &str) -> R<Tag> {
    if !tag_name_ok(name) {
        return errno(EINVAL);
    }
    if name_taken(ldb, name).await? {
        return errno(EEXIST);
    }
    let commit_id = if let Some(n) = ref_.strip_prefix('c').and_then(|n| n.parse::<i64>().ok()) {
        ldb.load_record::<Commit>(&Commit::key(n)?, RecordReadMode::Serializable)
            .await?
            .map_or_else(|| errno(ENOENT), |_| Ok(n))?
    } else if let Some(t) = get_tag_if_not_branch(ldb, ref_).await? {
        t
    } else {
        let b = get_branch(ldb, ref_).await?;
        if b.state.starts_with("merging:") {
            return Err(BloomFsError::Busy("the branch is being merged".into()));
        }
        commit(ldb, ref_, &format!("tag {name}"), 0).await?
    };
    let t = Tag {
        name: name.into(),
        commit: commit_id,
        message: message.into(),
        time_ns: now_ns(),
    };
    ldb.store_record(&t).await?;
    Ok(t)
}
/// Deleting a tag needs `force`: without it EPERM (permanent). Removes only the Tag record: the commit stays (commits are roots of the branch GC), so nothing is freed.
pub async fn delete_tag(ldb: &mut impl Store, name: &str, force: bool) -> R<()> {
    if !force {
        return errno(EPERM);
    }
    let Some(t) = get_tag(ldb, name).await? else {
        return errno(ENOENT);
    };
    ldb.delete_record(&t).await?;
    Ok(())
}
/// `(kind, commit id, session id, branch head layer)`: a tag or a commit resolves to the canonical read-only session id `c<commit>` (stable); a branch is a moving ref, not frozen.
pub async fn resolve_ref(ldb: &impl Store, r: &str) -> R<(&'static str, i64, String, i64)> {
    if let Some(n) = r.strip_prefix('c').and_then(|n| n.parse::<i64>().ok()) {
        return ldb
            .load_record::<Commit>(&Commit::key(n)?, RecordReadMode::Serializable)
            .await?
            .map_or_else(|| errno(ENOENT), |_| Ok(("commit", n, format!("c{n}"), 0)));
    }
    match get_branch(ldb, r).await {
        Ok(b) => Ok(("branch", b.base_commit, b.name, b.head_layer)),
        Err(BloomFsError::Errno(ENOENT)) => match get_tag(ldb, r).await? {
            Some(t) => Ok(("tag", t.commit, format!("c{}", t.commit), 0)),
            None => errno(ENOENT),
        },
        Err(e) => Err(e),
    }
}
pub(crate) async fn new_layer(ldb: &mut impl Store, parent: i64) -> R<i64> {
    let id = next(ldb, "layer").await?;
    ldb.store_record(&Layer {
        layer: id,
        parent,
        frozen: false,
    })
    .await?;
    Ok(id)
}
pub(crate) async fn freeze(ldb: &mut impl Store, layer: i64) -> R<()> {
    let mut l = ldb
        .load_record::<Layer>(&Layer::key(layer)?, RecordReadMode::Serializable)
        .await?
        .map_or_else(|| errno(EIO), Ok)?;
    l.frozen = true;
    Ok(ldb.store_record(&l).await?)
}
/// Freeze the branch head as a commit and open a new head on top. Returns the commit id.
pub async fn commit(ldb: &mut impl Store, branch: &str, message: &str, parent2: i64) -> R<i64> {
    let mut b = get_branch(ldb, branch).await?;
    freeze(ldb, b.head_layer).await?;
    let id = next(ldb, "commit").await?;
    ldb.store_record(&Commit {
        id,
        layer: b.head_layer,
        parent1: b.base_commit,
        parent2,
        message: message.into(),
        time_ns: now_ns(),
    })
    .await?;
    let frozen_head = b.head_layer;
    b.head_layer = new_layer(ldb, b.head_layer).await?;
    b.base_commit = id;
    move_orphans(ldb, frozen_head, b.head_layer).await?;
    ldb.store_record(&b).await?;
    Ok(id)
}
/// A commit freezes `from`: its orphans (unlinked inodes a client may still hold by number) move to the new head, the only layer
/// where the sweeper can still delete them. The inode records stay in the frozen layer (nlink 0, invisible); the sweeper tombs them in the head.
pub(crate) async fn move_orphans(ldb: &mut impl Store, from: i64, to: i64) -> R<()> {
    let start = RawScanStartKey::From(vec![ElementOwned::Int(from), ElementOwned::Int(0)]);
    let end = RawScanEndKey::KeyPrefix(vec![ElementOwned::Int(from)]);
    for o in ldb
        .scan_raw_records::<Orphan>(&start, &end, ScanLimit::Count(10_000))
        .await?
    {
        ldb.store_record(&Orphan {
            layer: to,
            ino: o.ino,
            since_ns: o.since_ns,
            size: o.size,
        })
        .await?;
        ldb.delete_record(&o).await?;
    }
    Ok(())
}
/// Fork: freeze the source head (a commit), give BOTH sides a new open layer on top. O(1), no data copied.
/// A branch name: 1..=64 of `[A-Za-z0-9._-]`, not starting with `.`, and never a commit ref (`c<digits>`): `ref_view` parses those as commits, so a branch
/// called `c7` would be read-only and show another tree. `#` is excluded because session records are keyed `<branch>#<client_id>`.
#[must_use]
pub fn valid_branch_name(n: &str) -> bool {
    !n.is_empty()
        && n.len() <= 64
        && !n.starts_with('.')
        && n.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
        && !(n.starts_with('c') && n.len() > 1 && n[1..].chars().all(|c| c.is_ascii_digit()))
}
pub async fn create_branch(ldb: &mut impl Store, from_ref: &str, name: &str) -> R<Branch> {
    if !valid_branch_name(name) {
        return errno(EINVAL);
    }
    if name_taken(ldb, name).await? {
        return errno(EEXIST);
    }
    let from_commit = match from_ref.strip_prefix('c').and_then(|n| n.parse::<i64>().ok()) {
        Some(n) => Some(n),
        None => get_tag_if_not_branch(ldb, from_ref).await?,
    };
    let (parent_layer, base) = if let Some(n) = from_commit {
        let c = ldb
            .load_record::<Commit>(&Commit::key(n)?, RecordReadMode::Serializable)
            .await?
            .map_or_else(|| errno(ENOENT), Ok)?;
        (c.layer, n)
    } else {
        let id = commit(ldb, from_ref, &format!("fork {name}"), 0).await?;
        let c = ldb
            .load_record::<Commit>(&Commit::key(id)?, RecordReadMode::Serializable)
            .await?
            .ok_or_else(|| BloomFsError::Internal(format!("commit {id} just written is missing")))?;
        (c.layer, id)
    };
    let head = new_layer(ldb, parent_layer).await?;
    let b = Branch {
        name: name.into(),
        head_layer: head,
        base_commit: base,
        state: "open".into(),
    };
    ldb.store_record(&b).await?;
    Ok(b)
}
pub async fn list_branches(ldb: &impl Store) -> R<Vec<Branch>> {
    Ok(ldb
        .scan_raw_records::<Branch>(&RawScanStartKey::Beginning, &RawScanEndKey::End, ScanLimit::Count(1000))
        .await?)
}

// ---------------- layered reads ----------------
// ---------------- per-process cache of point reads in FROZEN layers ----------------
// A layer below the head of a view is frozen (a commit froze it) and immutable: its Inode and Dirent rows never change while any view can read it (branch GC only removes layers no live view contains; a head
// layer is NEVER cached). Every point read of get_inode / get_dirent asks several layers per view and a merge or a diff asks the same key in three views that share their lower layers: the cache turns the
// repeats into memory reads (a negative answer is cached too). Bounded: two generations of CAP/2 entries, the older one is dropped when the newer fills (approximate LRU). BLOOMD_FROZEN_CACHE=0 turns it off.
#[derive(Clone)]
enum FrozenEnt {
    Ino(Option<Inode>),
    Dir(Option<Dirent>),
    Rows(Vec<Chunk>),
}
type FrozenKey = (String, i64, u8, i64, String);
struct FrozenCache {
    cur: std::collections::HashMap<FrozenKey, FrozenEnt>,
    old: std::collections::HashMap<FrozenKey, FrozenEnt>,
}
static FROZEN: std::sync::LazyLock<std::sync::Mutex<FrozenCache>> = std::sync::LazyLock::new(|| {
    std::sync::Mutex::new(FrozenCache {
        cur: Default::default(),
        old: Default::default(),
    })
});
static FROZEN_ON: std::sync::LazyLock<bool> =
    std::sync::LazyLock::new(|| std::env::var("BLOOMD_FROZEN_CACHE").map_or(true, |v| v != "0"));
static FROZEN_CAP: std::sync::LazyLock<usize> = std::sync::LazyLock::new(|| {
    std::env::var("BLOOMD_FROZEN_CACHE_ENTRIES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(400_000)
});
static FROZEN_HITS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static FROZEN_MISSES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// (hits, misses) of the frozen-layer point-read cache since the process started.
#[must_use]
pub fn frozen_cache_stats() -> (u64, u64) {
    (
        FROZEN_HITS.load(std::sync::atomic::Ordering::Relaxed),
        FROZEN_MISSES.load(std::sync::atomic::Ordering::Relaxed),
    )
}
fn frozen_get(k: &FrozenKey) -> Option<FrozenEnt> {
    let mut c = FROZEN.lock_unpoisoned();
    if let Some(e) = c.cur.get(k) {
        FROZEN_HITS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        return Some(e.clone());
    }
    if let Some(e) = c.old.remove(k) {
        c.cur.insert(k.clone(), e.clone());
        FROZEN_HITS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        return Some(e);
    }
    FROZEN_MISSES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    None
}
fn frozen_put(k: FrozenKey, e: FrozenEnt) {
    let mut c = FROZEN.lock_unpoisoned();
    if c.cur.len() >= *FROZEN_CAP / 2 {
        c.old = std::mem::take(&mut c.cur);
    }
    c.cur.insert(k, e);
}

pub async fn get_inode(ldb: &impl Store, v: &View, ino: i64) -> R<Inode> {
    // the per-layer gets are issued concurrently, not one after the other; the first hit in stack order wins
    let head = v.stack.first().copied();
    let gets = crate::layersum::layers_to_read(v, &crate::layersum::Probe::Ino(ino), 0)
        .into_iter()
        .map(|l| async move {
            if *FROZEN_ON && Some(l) != head {
                let k: FrozenKey = (v.vol.clone(), l, 0, ino, String::new());
                if let Some(FrozenEnt::Ino(x)) = frozen_get(&k) {
                    return Ok::<_, BloomFsError>(x);
                }
                let r = ldb
                    .load_record::<Inode>(&Inode::key(l, ino)?, RecordReadMode::Serializable)
                    .await?;
                frozen_put(k, FrozenEnt::Ino(r.clone()));
                return Ok(r);
            }
            Ok::<_, BloomFsError>(
                ldb.load_record::<Inode>(&Inode::key(l, ino)?, RecordReadMode::Serializable)
                    .await?,
            )
        });
    for r in futures::future::join_all(gets).await {
        if let Some(i) = r? {
            return if dead(&i) { errno(ENOENT) } else { Ok(i) };
        }
    }
    errno(ENOENT)
}
pub(crate) async fn put_inode(ldb: &mut impl Store, v: &View, i: &Inode) -> R<()> {
    let mut i = i.clone();
    i.layer = v.top();
    Ok(ldb.store_record(&i).await?)
}
pub(crate) async fn tomb_inode(ldb: &mut impl Store, v: &View, ino: i64) -> R<()> {
    let t = now_ns();
    put_inode(
        ldb,
        v,
        &Inode {
            layer: v.top(),
            ino,
            mode: 0,
            uid: 0,
            gid: 0,
            size: 0,
            nlink: -1,
            atime_ns: t,
            mtime_ns: t,
            ctime_ns: t,
            crtime_ns: t,
            generation: 0,
            rdev: 0,
            symlink: String::new(),
        },
    )
    .await
}
pub(crate) async fn get_dirent(ldb: &impl Store, v: &View, parent: i64, name: &str) -> R<Option<Dirent>> {
    let head = v.stack.first().copied();
    let gets = crate::layersum::layers_to_read(v, &crate::layersum::Probe::Dirent(parent, name), 1)
        .into_iter()
        .map(|l| async move {
            if *FROZEN_ON && Some(l) != head {
                let k: FrozenKey = (v.vol.clone(), l, 1, parent, name.to_string());
                if let Some(FrozenEnt::Dir(x)) = frozen_get(&k) {
                    return Ok::<_, BloomFsError>(x);
                }
                let r = ldb
                    .load_record::<Dirent>(&Dirent::key(l, parent, name.to_string())?, RecordReadMode::Serializable)
                    .await?;
                frozen_put(k, FrozenEnt::Dir(r.clone()));
                return Ok(r);
            }
            Ok::<_, BloomFsError>(
                ldb.load_record::<Dirent>(&Dirent::key(l, parent, name.to_string())?, RecordReadMode::Serializable)
                    .await?,
            )
        });
    for r in futures::future::join_all(gets).await {
        if let Some(d) = r? {
            return Ok(if d.whiteout { None } else { Some(d) });
        }
    }
    Ok(None)
}
pub(crate) async fn put_dirent(
    ldb: &mut impl Store,
    v: &View,
    parent: i64,
    name: &str,
    ino: i64,
    kind: i64,
    whiteout: bool,
) -> R<()> {
    Ok(ldb
        .store_record(&Dirent {
            layer: v.top(),
            parent,
            name: name.to_string(),
            ino,
            kind,
            whiteout,
            mtime_ns: now_ns(),
        })
        .await?)
}

/// The per-VOLUME block marker (a Counter row named `block-volume`): written when a server whose policy (BLOOMD_BLOCK_VOLUMES) covers the volume provisions it, never removed. Every server of a build that
/// knows it refuses inline file data on a marked volume (x-errno 95), whatever its own env says. Older servers ignore the row (it is an ordinary Counter).
pub async fn block_marker_present(ldb: &impl Store) -> R<bool> {
    Ok(ldb
        .load_record::<Counter>(&Counter::key("block-volume".into())?, RecordReadMode::Serializable)
        .await?
        .is_some())
}
pub async fn set_block_marker(ldb: &mut impl Store) -> R<()> {
    if !block_marker_present(ldb).await? {
        ldb.store_record(&Counter {
            name: "block-volume".into(),
            value: 1,
        })
        .await?;
    }
    Ok(())
}
/// Whether the `ino` counter of the volume exists (a volume born by this code always has one after its first inode allocation or init).
pub async fn ino_counter_present(ldb: &impl Store) -> R<bool> {
    Ok(ldb
        .load_record::<Counter>(&Counter::key("ino".into())?, RecordReadMode::Serializable)
        .await?
        .is_some())
}
/// One PAGE of the counter-repair scan: the Inode rows after `cursor` (layer, ino), at most `limit` of them. Returns the highest inode number of the page and the cursor of the next page (`None` = done).
/// The repair of a big volume runs one page per transaction (a whole-volume scan in one transaction is too slow on a big volume, see `init_volume` below).
pub async fn inode_scan_page(
    ldb: &impl Store,
    cursor: Option<(i64, i64)>,
    limit: usize,
) -> R<(i64, Option<(i64, i64)>)> {
    let start = match cursor {
        None => RawScanStartKey::Beginning,
        Some((l, i)) => RawScanStartKey::After(vec![ElementOwned::Int(l), ElementOwned::Int(i)]),
    };
    let rows = ldb
        .scan_raw_records::<Inode>(&start, &RawScanEndKey::End, ScanLimit::Count(limit))
        .await?;
    let max = rows.iter().map(|r| r.ino).max().unwrap_or(0);
    let next = if rows.len() >= limit {
        rows.last().map(|r| (r.layer, r.ino))
    } else {
        None
    };
    Ok((max, next))
}
/// Raises the `ino` counter to at least `floor` (never lowers it): the last step of the paged repair.
pub async fn raise_ino_counter(ldb: &mut impl Store, floor: i64) -> R<()> {
    let cur = ldb
        .load_record::<Counter>(&Counter::key("ino".into())?, RecordReadMode::Serializable)
        .await?;
    if cur.as_ref().map_or(true, |c| c.value < floor) {
        ldb.store_record(&Counter {
            name: "ino".into(),
            value: floor,
        })
        .await?;
    }
    Ok(())
}
pub async fn init_volume(ldb: &mut impl Store) -> R<()> {
    let t = now_ns();
    let have_branch = ldb
        .load_record::<Branch>(&Branch::key("main".into())?, RecordReadMode::Serializable)
        .await?
        .is_some();
    let root = ldb
        .load_record::<Inode>(&Inode::key(ROOT_LAYER, ROOT_INO)?, RecordReadMode::Serializable)
        .await?;
    if !have_branch {
        // fresh volume, or a volume created before branches existed, whose data already lives in layer 1: never reset counters or the root.
        ldb.store_record(&Layer {
            layer: ROOT_LAYER,
            parent: 0,
            frozen: false,
        })
        .await?;
        ldb.store_record(&Branch {
            name: "main".into(),
            head_layer: ROOT_LAYER,
            base_commit: 0,
            state: "open".into(),
        })
        .await?;
    }
    if root.is_none() {
        ldb.store_record(&Inode {
            layer: ROOT_LAYER,
            ino: ROOT_INO,
            mode: S_IFDIR | 0o755,
            uid: 0,
            gid: 0,
            size: 0,
            nlink: if dir_nlink1() { 1 } else { 2 },
            atime_ns: t,
            mtime_ns: t,
            ctime_ns: t,
            crtime_ns: t,
            generation: 1,
            rdev: 0,
            symlink: String::new(),
        })
        .await?;
    }
    // counter repair: never below the highest inode / layer present (also heals a counter reset by an earlier bug)
    // The full Inode scan is O(inodes) in ONE transaction: on a volume of a few hundred thousand inode rows (one measured volume: 332 layers, 637k records) it was too slow on every
    // server START, `provision` failed and the volume was unusable for the new process. So the scan only runs when the `ino` counter is MISSING (a volume from before the counter existed, or a damaged one) or when
    // the operator asks for it (BLOOMD_REPAIR_COUNTERS=1); a present counter is trusted (every inode allocation writes it; only a counter reset by an earlier bug needed the repair).
    let mut max_ino = ROOT_INO;
    let mut max_layer = ROOT_LAYER;
    let ino_counter = ldb
        .load_record::<Counter>(&Counter::key("ino".into())?, RecordReadMode::Serializable)
        .await?;
    // (BLOOMD_REPAIR_COUNTERS=1 is honoured by the server's PAGED repair in `provision`, which runs before this and leaves the counter in place)
    if ino_counter.is_none() {
        for r in ldb
            .scan_raw_records::<Inode>(
                &RawScanStartKey::Beginning,
                &RawScanEndKey::End,
                ScanLimit::Count(200_000),
            )
            .await?
        {
            max_ino = max_ino.max(r.ino);
        }
    } else if let Some(c) = &ino_counter {
        max_ino = max_ino.max(c.value);
    }
    for r in ldb
        .scan_raw_records::<Layer>(
            &RawScanStartKey::Beginning,
            &RawScanEndKey::End,
            ScanLimit::Count(100_000),
        )
        .await?
    {
        max_layer = max_layer.max(r.layer);
    }
    for (name, floor) in [("ino", max_ino), ("layer", max_layer)] {
        let cur = ldb
            .load_record::<Counter>(&Counter::key(name.into())?, RecordReadMode::Serializable)
            .await?;
        if cur.as_ref().map_or(true, |c| c.value < floor) {
            ldb.store_record(&Counter {
                name: name.into(),
                value: floor,
            })
            .await?;
        }
    }
    Ok(())
}

fn check_name(name: &str) -> R<()> {
    if name.is_empty() || name.contains('/') || name.contains('\0') || name == "." || name == ".." {
        return errno(EINVAL);
    }
    if name.len() > MAX_NAME {
        return errno(ENAMETOOLONG);
    }
    Ok(())
}

pub async fn lookup(ldb: &impl Store, v: &View, parent: i64, name: &str) -> R<Inode> {
    if name.len() > MAX_NAME {
        return errno(ENAMETOOLONG);
    } // no key of that size can exist; spares the store a 'key too large' error
    let (p, d) = futures::future::join(get_inode(ldb, v, parent), get_dirent(ldb, v, parent, name)).await;
    let p = p?;
    if !is_dir(&p) {
        return errno(ENOTDIR);
    }
    match d? {
        Some(d) => getattr_hint(ldb, v, d.ino, d.kind == 4).await,
        None => errno(ENOENT),
    }
}

/// Merge-scan every layer's dirents of `ino` after `cookie`; top layer wins; whiteouts hidden.
pub async fn readdir(
    ldb: &impl Store,
    v: &View,
    ino: i64,
    cookie: &str,
    limit: usize,
    plus: bool,
) -> R<(Vec<(Dirent, Option<Inode>)>, bool)> {
    let d = get_inode(ldb, v, ino).await?;
    if !is_dir(&d) {
        return errno(ENOTDIR);
    }
    let limit = limit.clamp(1, 1000);
    let batch = limit + 1;
    let mut cur = cookie.to_string();
    let mut out: Vec<(Dirent, Option<Inode>)> = vec![];
    'outer: loop {
        let mut merged: BTreeMap<String, Dirent> = BTreeMap::new();
        let mut bound: Option<String> = None;
        // one scan per layer that can hold entries of this directory, ALL concurrently (one after the other would cost depth x round trips); top layer wins
        let layers = crate::layersum::layers_to_read(v, &crate::layersum::Probe::Parent(ino), 3);
        let scans = layers.iter().map(|l| {
            let cur = &cur;
            async move {
                let start = if cur.is_empty() {
                    RawScanStartKey::From(vec![ElementOwned::Int(*l), ElementOwned::Int(ino)])
                } else {
                    RawScanStartKey::After(vec![
                        ElementOwned::Int(*l),
                        ElementOwned::Int(ino),
                        ElementOwned::String(cur.clone()),
                    ])
                };
                let end = RawScanEndKey::KeyPrefix(vec![ElementOwned::Int(*l), ElementOwned::Int(ino)]);
                Ok::<_, BloomFsError>(
                    ldb.scan_raw_records::<Dirent>(&start, &end, ScanLimit::Count(batch))
                        .await?,
                )
            }
        });
        for rows in futures::future::join_all(scans).await {
            let rows = rows?;
            if rows.len() == batch
                && let Some(last) = rows.last()
            {
                let last = last.name.clone();
                bound = Some(bound.map_or(last.clone(), |b: String| b.min(last)));
            }
            for r in rows {
                merged.entry(r.name.clone()).or_insert(r);
            }
        }
        for (name, d) in merged {
            if let Some(b) = &bound {
                if name.as_str() > b.as_str() {
                    break;
                }
            }
            if out.len() == limit {
                let last_dead = fill_plus(ldb, v, plus, &mut out).await?;
                // a page whose entries were ALL dead must not come back empty with `eof` false (the client would ask for the same cookie again): go on past them
                if out.is_empty() {
                    if let Some(n) = last_dead {
                        cur = n;
                        continue 'outer;
                    }
                }
                return Ok((out, false));
            }
            if !d.whiteout {
                out.push((d, None)); // plus inodes are filled concurrently below
            }
        }
        match bound {
            None => {
                fill_plus(ldb, v, plus, &mut out).await?;
                return Ok((out, true));
            }
            Some(b) => cur = b,
        }
    }
}

/// readdir-plus: fetch every entry's attributes concurrently (not one round trip per entry, one after the other). An entry whose inode is dead or missing (a dangling entry left by an
/// earlier server build: a tombstone without its whiteout) is SKIPPED, with a WARN and the `bloomfs_dangling_entries` counter, instead of failing the whole directory with ENOENT; every
/// other error still fails the call. Returns the name of the last skipped entry (so the caller can continue past an all-dead page).
async fn fill_plus(
    ldb: &impl Store,
    v: &View,
    plus: bool,
    out: &mut Vec<(Dirent, Option<Inode>)>,
) -> R<Option<String>> {
    if !plus {
        return Ok(None);
    }
    let got = futures::future::join_all(out.iter().map(|(d, _)| getattr_hint(ldb, v, d.ino, d.kind == 4))).await;
    let (mut keep, mut last_dead) = (Vec::with_capacity(out.len()), None);
    for ((d, _), g) in out.drain(..).zip(got) {
        match g {
            Ok(i) => keep.push((d, Some(i))),
            Err(BloomFsError::Errno(ENOENT)) => {
                DANGLING_ENTRIES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                tracing::warn!(vol = %v.vol, parent_entry = %d.name, ino = d.ino, "dangling directory entry skipped: its inode is dead or missing");
                last_dead = Some(d.name);
            }
            Err(e) => return Err(e),
        }
    }
    *out = keep;
    Ok(last_dead)
}
/// Directory entries skipped by a plus listing because their inode is dead or missing (since the process started).
static DANGLING_ENTRIES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
#[must_use]
pub fn dangling_entries() -> u64 {
    DANGLING_ENTRIES.load(std::sync::atomic::Ordering::Relaxed)
}

/// The EFFECTIVE chunk rows of `first..=last` (top layer wins), pointer rows NOT resolved.
pub(crate) async fn eff_rows(ldb: &impl Store, v: &View, ino: i64, first: i64, last: i64) -> R<BTreeMap<i64, Chunk>> {
    let mut m: BTreeMap<i64, Chunk> = BTreeMap::new();
    // one scan per layer, issued concurrently; merged in stack order, top layer wins
    let head = v.stack.first().copied();
    let scans = crate::layersum::layers_to_read(v, &crate::layersum::Probe::Ino(ino), 4)
        .into_iter()
        .map(|l| async move {
            let cacheable = *FROZEN_ON && Some(l) != head;
            let k: FrozenKey = (v.vol.clone(), l, 2, ino, format!("{first}:{last}"));
            if cacheable {
                if let Some(FrozenEnt::Rows(r)) = frozen_get(&k) {
                    return Ok::<_, BloomFsError>(r);
                }
            }
            let l = &l;
            let start = RawScanStartKey::From(vec![
                ElementOwned::Int(*l),
                ElementOwned::Int(ino),
                ElementOwned::Int(first),
            ]);
            let end = RawScanEndKey::KeyPrefix(vec![ElementOwned::Int(*l), ElementOwned::Int(ino)]);
            let rows = ldb
                .scan_raw_records::<Chunk>(&start, &end, ScanLimit::Count((last - first + 1) as usize))
                .await?;
            // POINTER rows are NOT remembered (found by the oracle tests): a frozen layer is immutable for Inode and Dirent rows, but REPACK repoints the pointer rows of frozen layers to a new block and GC then
            // deletes the old one, so a cached pointer row would keep serving the deleted block (404, EIO). Only rows that no writer can change would be safe to keep: holes (empty rows without a ref) -- remembered below.
            if cacheable && !rows.is_empty() && rows.iter().all(|c| c.data.is_empty() && c.r#ref.is_none()) {
                frozen_put(k, FrozenEnt::Rows(rows.clone()));
            }
            Ok::<_, BloomFsError>(rows)
        });
    for rows in futures::future::join_all(scans).await {
        for c in rows? {
            if c.idx <= last {
                m.entry(c.idx).or_insert(c);
            }
        }
    }
    Ok(m)
}
/// A row that carries bytes (inline data or a pointer); an empty inline row is a hole marker.
pub(crate) fn row_nonempty(c: &Chunk) -> bool {
    c.r#ref.is_some() || !c.data.is_empty()
}
/// Copies one effective row (inline or pointer, NOT resolved) into the top layer of `v`: a merge or a promotion moves pointers, not bytes.
pub(crate) async fn put_chunk_row(ldb: &mut impl Store, v: &View, ino: i64, idx: i64, row: &Chunk) -> R<()> {
    let mut c = row.clone();
    c.layer = v.top();
    c.ino = ino;
    c.idx = idx;
    Ok(ldb.store_record(&c).await?)
}
/// The effective chunk BYTES of `first..=last`: inline rows as stored, pointer rows fetched by the server (runs contiguous inside one object are ONE ranged GET, every slice CRC32C-checked).
pub(crate) async fn eff_chunks(
    ldb: &impl Store,
    v: &View,
    ino: i64,
    first: i64,
    last: i64,
) -> R<BTreeMap<i64, Vec<u8>>> {
    let rows = eff_rows(ldb, v, ino, first, last).await?;
    resolve_rows(&v.vol, rows).await
}
pub(crate) async fn resolve_rows(vol: &str, rows: BTreeMap<i64, Chunk>) -> R<BTreeMap<i64, Vec<u8>>> {
    let mut out: BTreeMap<i64, Vec<u8>> = BTreeMap::new();
    let mut pending: Vec<(i64, crate::model::ObjRef)> = Vec::new();
    for (idx, c) in rows {
        match c.r#ref {
            None => {
                out.insert(idx, c.data);
            }
            Some(r) => pending.push((idx, r)),
        }
    }
    if pending.is_empty() {
        return Ok(out);
    }
    let store = crate::chunkstore::chunk_store().ok_or_else(|| {
        BloomFsError::Busy(
            "this volume keeps file data in an object store, and this server has none configured (BLOOMD_CHUNK_STORE)"
                .into(),
        )
    })?;
    let runs = crate::chunkstore::group_runs(&pending);
    let fetched = futures::future::join_all(runs.iter().map(|(sha, off, len, _)| {
        let (store, vol) = (store.clone(), vol.to_string());
        async move {
            let key = crate::chunkstore::object_key(&vol, sha)
                .ok_or_else(|| BloomFsError::Internal("a pointer chunk carries a malformed object hash".into()))?;
            let bytes = store
                .get_range(&key, u64::try_from(*off).unwrap_or(0), u64::try_from(*len).unwrap_or(0))
                .await
                .map_err(|e| match e {
                    crate::chunkstore::StoreError::Transient(m) => BloomFsError::Busy(format!("chunk store: {m}")),
                    crate::chunkstore::StoreError::Permanent(m) => BloomFsError::Internal(format!("chunk store: {m}")),
                })?;
            if i64::try_from(bytes.len()).unwrap_or(-1) != *len {
                return Err(BloomFsError::Internal(format!(
                    "chunk store: object {} range {}+{} came back with {} bytes",
                    &crate::chunkstore::hex(sha)[..8],
                    off,
                    len,
                    bytes.len()
                )));
            }
            Ok::<_, BloomFsError>(bytes)
        }
    }))
    .await;
    for ((sha, off, _, members), bytes) in runs.iter().zip(fetched) {
        let bytes = bytes?;
        for &m in members {
            let (idx, r) = &pending[m];
            let (a, b) = (
                usize::try_from(i64::from(r.off) - off).unwrap_or(0),
                usize::try_from(i64::from(r.off) - off + i64::from(r.len)).unwrap_or(0),
            );
            let slice = bytes
                .get(a..b)
                .ok_or_else(|| BloomFsError::Internal("chunk store: slice outside the fetched range".into()))?;
            if crate::chunkstore::crc32c(slice) != r.crc32c as u32 {
                return Err(BloomFsError::Internal(format!(
                    "chunk store: object {} slice {}+{} is corrupt (CRC32C mismatch)",
                    &crate::chunkstore::hex(sha)[..8],
                    r.off,
                    r.len
                )));
            }
            out.insert(*idx, slice.to_vec());
        }
    }
    Ok(out)
}
/// ReadPlan input: the file size and the effective chunk rows covering `offset .. offset + len` (not resolved). `(size, first chunk, last chunk, rows)`; an empty window (EOF) has first > last.
pub async fn read_plan_rows(
    ldb: &impl Store,
    v: &View,
    ino: i64,
    offset: u64,
    len: u64,
) -> R<(u64, i64, i64, BTreeMap<i64, Chunk>)> {
    let i = get_inode(ldb, v, ino).await?;
    if is_dir(&i) {
        return errno(EISDIR);
    }
    if !is_reg(&i) {
        return errno(EINVAL);
    }
    let size = i.size.max(0) as u64;
    if offset >= size || len == 0 {
        return Ok((size, 1, 0, BTreeMap::new()));
    }
    let ck = chunk() as u64;
    let end = (offset + len).min(size);
    let (first, last) = ((offset / ck) as i64, ((end - 1) / ck) as i64);
    Ok((size, first, last, eff_rows(ldb, v, ino, first, last).await?))
}

pub async fn read(ldb: &impl Store, v: &View, ino: i64, offset: u64, len: u32) -> R<(Vec<u8>, bool)> {
    let i = get_inode(ldb, v, ino).await?;
    if is_dir(&i) {
        return errno(EISDIR);
    }
    if !is_reg(&i) {
        return errno(EINVAL);
    }
    let size = i.size as u64;
    if offset >= size {
        return Ok((Vec::new(), true));
    }
    let end = (offset + u64::from(len.min(1 << 20))).min(size);
    let n = (end - offset) as usize;
    let ck = chunk() as u64;
    let (first, last) = ((offset / ck) as i64, ((end - 1) / ck) as i64);
    let mut out = vec![0u8; n];
    for (idx, data) in eff_chunks(ldb, v, ino, first, last).await? {
        let cs = idx as u64 * ck;
        let (from, to) = (offset.max(cs), end.min(cs + data.len() as u64));
        if to > from {
            out[(from - offset) as usize..(to - offset) as usize]
                .copy_from_slice(&data[(from - cs) as usize..(to - cs) as usize]);
        }
    }
    Ok((out, end >= size))
}

// ---------------- layered writes ----------------
fn mk_inode(
    v: &View,
    ino: i64,
    mode: i64,
    uid: i64,
    gid: i64,
    symlink: String,
    times: (Option<i64>, Option<i64>),
    rdev: i64,
) -> Inode {
    let t = now_ns();
    let size = symlink.len() as i64;
    Inode {
        layer: v.top(),
        ino,
        mode,
        uid,
        gid,
        size,
        nlink: if mode & S_IFMT == S_IFDIR {
            if dir_nlink1() { 1 } else { 2 }
        } else {
            1
        },
        atime_ns: times.0.unwrap_or(t),
        mtime_ns: times.1.unwrap_or(t),
        ctime_ns: t,
        crtime_ns: t,
        generation: 1,
        rdev,
        symlink,
    }
}
async fn new_inode(
    ldb: &mut impl Store,
    v: &View,
    ino: i64,
    mode: i64,
    uid: i64,
    gid: i64,
    symlink: String,
    times: (Option<i64>, Option<i64>),
    rdev: i64,
) -> R<Inode> {
    let i = mk_inode(v, ino, mode, uid, gid, symlink, times, rdev);
    put_inode(ldb, v, &i).await?;
    Ok(i)
}
async fn touch_dir(ldb: &mut impl Store, v: &View, parent: &mut Inode, nlink_delta: i64) -> R<()> {
    let t = now_ns();
    parent.mtime_ns = t;
    parent.ctime_ns = t;
    parent.nlink += nlink_delta;
    put_inode(ldb, v, parent).await
}
#[allow(clippy::too_many_arguments)]
async fn make_node(
    ldb: &mut impl Store,
    v: &View,
    parent: i64,
    name: &str,
    mode: i64,
    uid: i64,
    gid: i64,
    symlink: String,
    excl: bool,
) -> R<Inode> {
    make_node_at(
        ldb,
        v,
        parent,
        name,
        mode,
        uid,
        gid,
        symlink,
        excl,
        None,
        (None, None),
        0,
    )
    .await
}
/// `fixed` = an inode number chosen by the client (Batch): it must not exist yet. Otherwise the id comes from the allocator,
/// and a (rare) collision with an existing inode draws another id.
#[allow(clippy::too_many_arguments)]
async fn make_node_at(
    ldb: &mut impl Store,
    v: &View,
    parent: i64,
    name: &str,
    mode: i64,
    uid: i64,
    gid: i64,
    symlink: String,
    excl: bool,
    fixed: Option<i64>,
    times: (Option<i64>, Option<i64>),
    rdev: i64,
) -> R<Inode> {
    check_name(name)?;
    if mode & S_IFMT == S_IFLNK && symlink.len() > MAX_SYMLINK {
        return errno(ENAMETOOLONG);
    }
    // the id is drawn first so its existence check rides in the same concurrent read batch (no extra round trip)
    let mut ino = match fixed {
        Some(i) => i,
        None => alloc_ino(ldb, &v.vol).await?,
    };
    let (p, d, taken) = futures::future::join3(
        get_inode(ldb, v, parent),
        get_dirent(ldb, v, parent, name),
        ino_taken(ldb, v, ino),
    )
    .await;
    let mut p = p?;
    live_parent(&p)?;
    if let Some(d) = d? {
        if !excl && mode & S_IFMT == S_IFREG {
            return get_inode(ldb, v, d.ino).await;
        }
        return errno(EEXIST);
    }
    if taken? {
        if fixed.is_some() {
            return errno(EEXIST);
        }
        let mut tries = 0;
        loop {
            ino = alloc_ino(ldb, &v.vol).await?;
            if !ino_taken(ldb, v, ino).await? {
                break;
            }
            tries += 1;
            if tries >= 8 {
                return errno(EIO);
            }
        }
    }
    let i = new_inode(ldb, v, ino, mode, uid, gid, symlink, times, rdev).await?;
    put_dirent(ldb, v, parent, name, i.ino, kind_of(mode), false).await?;
    let counts_link = mode & S_IFMT == S_IFDIR && !dir_nlink1();
    if counts_link || !lazy_dir_time() {
        touch_dir(ldb, v, &mut p, i64::from(counts_link)).await?;
    }
    Ok(i)
}
pub async fn create(
    ldb: &mut impl Store,
    v: &View,
    parent: i64,
    name: &str,
    mode: u32,
    uid: u32,
    gid: u32,
    excl: bool,
) -> R<Inode> {
    make_node(
        ldb,
        v,
        parent,
        name,
        S_IFREG | i64::from(mode & 0o7777),
        uid.into(),
        gid.into(),
        String::new(),
        excl,
    )
    .await
}
pub async fn mkdir(ldb: &mut impl Store, v: &View, parent: i64, name: &str, mode: u32, uid: u32, gid: u32) -> R<Inode> {
    make_node(
        ldb,
        v,
        parent,
        name,
        S_IFDIR | i64::from(mode & 0o7777),
        uid.into(),
        gid.into(),
        String::new(),
        true,
    )
    .await
}
pub async fn symlink(
    ldb: &mut impl Store,
    v: &View,
    parent: i64,
    name: &str,
    target: &str,
    uid: u32,
    gid: u32,
) -> R<Inode> {
    make_node(
        ldb,
        v,
        parent,
        name,
        S_IFLNK | 0o777,
        uid.into(),
        gid.into(),
        target.to_string(),
        true,
    )
    .await
}

/// Delete the TOP layer's chunks of `ino` from `from_idx`; lower layers keep theirs (masked by tombstones/holes).
/// mknod(2): a regular file, FIFO, socket, character or block device named `name` in `parent` (`mode` = S_IFMT bits + permissions, `rdev` for the two
/// device types). Directories use `mkdir`, symlinks `symlink`. The inode only stores the type: the client's kernel serves open/read/write of a FIFO or a
/// socket itself, the server never sees data for them.
#[allow(clippy::too_many_arguments)]
pub async fn mknod(
    ldb: &mut impl Store,
    v: &View,
    parent: i64,
    name: &str,
    mode: u32,
    rdev: u32,
    uid: u32,
    gid: u32,
) -> R<Inode> {
    let m = i64::from(mode);
    if !mknod_type(m) {
        return errno(EINVAL);
    }
    let perm = (m & S_IFMT) | (m & 0o7777);
    let rdev = if matches!(m & S_IFMT, S_IFCHR | S_IFBLK) {
        i64::from(rdev)
    } else {
        0
    };
    make_node_at(
        ldb,
        v,
        parent,
        name,
        perm,
        uid.into(),
        gid.into(),
        String::new(),
        true,
        None,
        (None, None),
        rdev,
    )
    .await
}
/// Most links one inode may have.
pub const LINK_MAX: i64 = 65_000;
/// link(2): a new name `new_name` in `new_parent` for the existing non-directory inode `ino`. The inode record (serializable read) and the parent are read in
/// one concurrent wave; the new dirent and the inode with `nlink + 1` and a new ctime are written. An unlink of the LAST other name rewrites the same inode
/// record, so a link racing it conflicts and retries, then finds the orphan (nlink 0) and answers ENOENT: an inode cannot come back from nlink 0.
pub async fn link(ldb: &mut impl Store, v: &View, ino: i64, new_parent: i64, new_name: &str) -> R<Inode> {
    check_name(new_name)?;
    let (i, p, d) = futures::future::join3(
        get_inode(ldb, v, ino),
        get_inode(ldb, v, new_parent),
        get_dirent(ldb, v, new_parent, new_name),
    )
    .await;
    let mut i = i?;
    if is_dir(&i) {
        return errno(EPERM);
    }
    if orphaned(&i) {
        return errno(ENOENT);
    }
    live_parent(&p?)?;
    if d?.is_some() {
        return errno(EEXIST);
    }
    if i.nlink >= LINK_MAX {
        return errno(EMLINK);
    }
    i.nlink += 1;
    i.ctime_ns = now_ns();
    put_inode(ldb, v, &i).await?;
    put_dirent(ldb, v, new_parent, new_name, i.ino, kind_of(i.mode), false).await?;
    Ok(i)
}
async fn delete_top_chunks_from(ldb: &mut impl Store, v: &View, ino: i64, from_idx: i64) -> R<()> {
    loop {
        let start = RawScanStartKey::From(vec![
            ElementOwned::Int(v.top()),
            ElementOwned::Int(ino),
            ElementOwned::Int(from_idx),
        ]);
        let end = RawScanEndKey::KeyPrefix(vec![ElementOwned::Int(v.top()), ElementOwned::Int(ino)]);
        let rows = ldb
            .scan_raw_records::<Chunk>(&start, &end, ScanLimit::Count(100))
            .await?;
        if rows.is_empty() {
            return Ok(());
        }
        for c in &rows {
            ldb.delete_record(c).await?;
        }
    }
}
/// At most `max_rows` chunks of the top layer of `ino`; true when none are left. Keeps one sweeper transaction bounded.
async fn delete_top_chunks_slice(ldb: &mut impl Store, v: &View, ino: i64, max_rows: usize) -> R<bool> {
    let start = RawScanStartKey::From(vec![
        ElementOwned::Int(v.top()),
        ElementOwned::Int(ino),
        ElementOwned::Int(0),
    ]);
    let end = RawScanEndKey::KeyPrefix(vec![ElementOwned::Int(v.top()), ElementOwned::Int(ino)]);
    let rows = ldb
        .scan_raw_records::<Chunk>(&start, &end, ScanLimit::Count(max_rows + 1))
        .await?;
    for c in rows.iter().take(max_rows) {
        ldb.delete_record(c).await?;
    }
    Ok(rows.len() <= max_rows)
}
/// The last name of `i` is gone. Orphan retention on: keep inode + chunks (nlink 0) and note the time; off: delete now.
async fn retire_inode(ldb: &mut impl Store, v: &View, mut i: Inode) -> R<()> {
    use std::sync::atomic::Ordering::Relaxed;
    let cap = ORPHAN_MAX_BYTES.load(Relaxed);
    let over = cap > 0 && ORPHAN_BYTES.load(Relaxed) + i.size.max(0) > i64::try_from(cap).unwrap_or(i64::MAX);
    // A big file cannot be deleted in one transaction (EIO, found with a 256 MiB file): over the cap it is queued as an
    // already expired orphan (since 0) that the sweeper removes in slices at once, the small ones are deleted inline.
    let big_expired = over && i.size > BIG_FILE_BYTES && !is_dir(&i) && ORPHAN_TTL_S.load(Relaxed) != 0;
    let over = over && !big_expired;
    if over && ORPHAN_TTL_S.load(Relaxed) != 0 {
        ORPHAN_FALLBACK.fetch_add(1, Relaxed);
        if TRACE.load(Relaxed) {
            tracing::info!(target: "bloom_trace", "orphan-fallback vol={} ino={} size={} (cap reached, deleted at once)", v.vol, i.ino, i.size);
        }
    }
    if ORPHAN_TTL_S.load(Relaxed) == 0 || over {
        if !is_dir(&i) {
            delete_top_chunks_from(ldb, v, i.ino, 0).await?;
        }
        return tomb_inode(ldb, v, i.ino).await;
    }
    let t = now_ns();
    i.nlink = 0;
    i.ctime_ns = t;
    i.layer = v.top();
    put_inode(ldb, v, &i).await?;
    if big_expired {
        ORPHAN_FALLBACK.fetch_add(1, Relaxed);
    }
    ldb.store_record(&Orphan {
        layer: v.top(),
        ino: i.ino,
        since_ns: if big_expired { 0 } else { t },
        size: i.size.max(0),
    })
    .await?;
    ORPHAN_COUNT.fetch_add(1, Relaxed);
    ORPHAN_BYTES.fetch_add(i.size.max(0), Relaxed);
    ORPHAN_CREATED.fetch_add(1, Relaxed);
    if TRACE.load(std::sync::atomic::Ordering::Relaxed) {
        tracing::info!(target: "bloom_trace", "orphan-create vol={} layer={} ino={} kind={} size={}", v.vol, v.top(), i.ino, if is_dir(&i) { "dir" } else { "file" }, i.size);
    }
    Ok(())
}
async fn drop_link(ldb: &mut impl Store, v: &View, mut i: Inode) -> R<()> {
    i.nlink -= 1;
    if i.nlink <= 0 || is_dir(&i) {
        retire_inode(ldb, v, i).await
    } else {
        i.ctime_ns = now_ns();
        put_inode(ldb, v, &i).await
    }
}

pub async fn unlink(ldb: &mut impl Store, v: &View, parent: i64, name: &str) -> R<()> {
    check_name(name)?;
    let mut p = get_inode(ldb, v, parent).await?;
    live_parent(&p)?;
    let d = get_dirent(ldb, v, parent, name)
        .await?
        .map_or_else(|| errno(ENOENT), Ok)?;
    let i = get_inode(ldb, v, d.ino).await?;
    if is_dir(&i) {
        return errno(EISDIR);
    }
    put_dirent(ldb, v, parent, name, d.ino, d.kind, true).await?;
    if !lazy_dir_time() {
        touch_dir(ldb, v, &mut p, 0).await?;
    }
    drop_link(ldb, v, i).await
}
/// Emptiness for rmdir / rename-over-a-directory: the directory is empty when its plus listing is (whiteouts are hidden, and an entry whose inode is dead or missing, a dangling entry,
/// is skipped exactly as `readdir` plus skips it), so the answer matches what a client sees by listing. A dangling entry is garbage that stays behind under the retired directory.
async fn dir_is_empty(ldb: &impl Store, v: &View, ino: i64) -> R<bool> {
    Ok(readdir(ldb, v, ino, "", 1, true).await?.0.is_empty())
}

pub async fn rmdir(ldb: &mut impl Store, v: &View, parent: i64, name: &str) -> R<()> {
    check_name(name)?;
    let mut p = get_inode(ldb, v, parent).await?;
    live_parent(&p)?;
    let d = get_dirent(ldb, v, parent, name)
        .await?
        .map_or_else(|| errno(ENOENT), Ok)?;
    let i = get_inode(ldb, v, d.ino).await?;
    if !is_dir(&i) {
        return errno(ENOTDIR);
    }
    if !dir_is_empty(ldb, v, i.ino).await? {
        return errno(ENOTEMPTY);
    }
    put_dirent(ldb, v, parent, name, d.ino, d.kind, true).await?;
    if !parent_untouched() {
        touch_dir(ldb, v, &mut p, if dir_nlink1() { 0 } else { -1 }).await?;
    }
    retire_inode(ldb, v, i).await
}

pub async fn rename(ldb: &mut impl Store, v: &View, op: i64, on: &str, np: i64, nn: &str, noreplace: bool) -> R<()> {
    rename_ex(ldb, v, op, on, np, nn, noreplace, None).await
}
/// `rename` with RENAME_WHITEOUT (`whiteout = Some((uid, gid))`): after the move, in the SAME transaction, a character device 0:0 (mode 0, owned by the caller) is created at the OLD name. This is the
/// overlayfs whiteout: an ordinary visible node (not bloom's own `Dirent.whiteout` tombstone, which only masks a lower layer's name and is still written first, then replaced by the live node).
/// A rename that does nothing (same name, or two names of one inode) leaves no whiteout, like the kernel's early return.
pub async fn rename_ex(
    ldb: &mut impl Store,
    v: &View,
    op: i64,
    on: &str,
    np: i64,
    nn: &str,
    noreplace: bool,
    whiteout: Option<(i64, i64)>,
) -> R<()> {
    check_name(on)?;
    check_name(nn)?;
    let src = get_dirent(ldb, v, op, on).await?.map_or_else(|| errno(ENOENT), Ok)?;
    if op == np && on == nn {
        return Ok(());
    }
    let si = get_inode(ldb, v, src.ino).await?;
    let mut newp = get_inode(ldb, v, np).await?;
    live_parent(&newp)?;
    if is_dir(&si) && np == si.ino {
        return errno(EINVAL);
    } // only direct self-move detected
    if let Some(t) = get_dirent(ldb, v, np, nn).await? {
        if noreplace {
            return errno(EEXIST);
        }
        let ti = get_inode(ldb, v, t.ino).await?;
        if ti.ino == si.ino {
            return Ok(());
        } // two names of the SAME inode (hard links): POSIX says rename does nothing, both names stay
        if is_dir(&si) != is_dir(&ti) {
            return errno(if is_dir(&ti) { EISDIR } else { ENOTDIR });
        }
        if is_dir(&ti) {
            if !dir_is_empty(ldb, v, ti.ino).await? {
                return errno(ENOTEMPTY);
            }
            retire_inode(ldb, v, ti).await?;
            if !dir_nlink1() {
                newp.nlink -= 1;
            }
        } else {
            drop_link(ldb, v, ti).await?;
        }
    }
    put_dirent(ldb, v, op, on, src.ino, src.kind, true).await?;
    put_dirent(ldb, v, np, nn, si.ino, src.kind, false).await?;
    let t = now_ns();
    if parent_untouched() { /* parent times come from the dirent index, nlink is constant */
    } else if op == np {
        newp.mtime_ns = t;
        newp.ctime_ns = t;
        put_inode(ldb, v, &newp).await?;
    } else {
        let mut oldp = get_inode(ldb, v, op).await?;
        oldp.mtime_ns = t;
        oldp.ctime_ns = t;
        newp.mtime_ns = t;
        newp.ctime_ns = t;
        if is_dir(&si) && !dir_nlink1() {
            oldp.nlink -= 1;
            newp.nlink += 1;
        }
        put_inode(ldb, v, &oldp).await?;
        put_inode(ldb, v, &newp).await?;
    }
    let mut si = si;
    materialize_dir_mtime(ldb, v, &mut si).await?;
    si.ctime_ns = t;
    put_inode(ldb, v, &si).await?;
    if let Some((uid, gid)) = whiteout {
        make_node_at(
            ldb,
            v,
            op,
            on,
            S_IFCHR,
            uid,
            gid,
            String::new(),
            true,
            None,
            (None, None),
            0,
        )
        .await?;
    }
    Ok(())
}

/// RENAME_EXCHANGE: atomically swap two EXISTING entries (file or directory, same or different parent) in one transaction. Inode identity is kept (only the two names move), both inodes get a new
/// ctime, the parents their times; a directory that changes parent against a non-directory moves the parents' link counts (when they are not constant). Two names of the same inode, or the same
/// entry twice, change nothing (success, like the kernel). Direct loops (a directory against an entry of its own subtree's root level) are refused; deeper ancestor loops are the kernel VFS's job
/// (the FUSE mount cannot reach this call with one) because directories carry no parent link to walk up.
pub async fn exchange(ldb: &mut impl Store, v: &View, op: i64, on: &str, np: i64, nn: &str) -> R<()> {
    check_name(on)?;
    check_name(nn)?;
    if op == np && on == nn {
        return Ok(());
    }
    let (a, b) = futures::future::join(get_dirent(ldb, v, op, on), get_dirent(ldb, v, np, nn)).await;
    let (a, b) = (
        a?.map_or_else(|| errno(ENOENT), Ok)?,
        b?.map_or_else(|| errno(ENOENT), Ok)?,
    );
    if a.ino == b.ino {
        return Ok(());
    }
    let (ai, bi) = futures::future::join(get_inode(ldb, v, a.ino), get_inode(ldb, v, b.ino)).await;
    let (mut ai, mut bi) = (ai?, bi?);
    let mut oldp = get_inode(ldb, v, op).await?;
    live_parent(&oldp)?;
    let mut newp = if np == op {
        None
    } else {
        Some(get_inode(ldb, v, np).await?)
    };
    if let Some(p) = &newp {
        live_parent(p)?;
    }
    if (is_dir(&ai) && np == ai.ino) || (is_dir(&bi) && op == bi.ino) {
        return errno(EINVAL);
    }
    put_dirent(ldb, v, op, on, b.ino, b.kind, false).await?;
    put_dirent(ldb, v, np, nn, a.ino, a.kind, false).await?;
    let t = now_ns();
    materialize_dir_mtime(ldb, v, &mut ai).await?;
    materialize_dir_mtime(ldb, v, &mut bi).await?;
    ai.ctime_ns = t;
    bi.ctime_ns = t;
    put_inode(ldb, v, &ai).await?;
    put_inode(ldb, v, &bi).await?;
    if !parent_untouched() {
        oldp.mtime_ns = t;
        oldp.ctime_ns = t;
        if let Some(p) = newp.as_mut() {
            p.mtime_ns = t;
            p.ctime_ns = t;
        }
        if !dir_nlink1() && newp.is_some() {
            let (ad, bd) = (is_dir(&ai), is_dir(&bi));
            if ad && !bd {
                oldp.nlink -= 1;
                if let Some(p) = newp.as_mut() {
                    p.nlink += 1;
                }
            } else if !ad && bd {
                oldp.nlink += 1;
                if let Some(p) = newp.as_mut() {
                    p.nlink -= 1;
                }
            }
        }
        put_inode(ldb, v, &oldp).await?;
        if let Some(p) = &newp {
            put_inode(ldb, v, p).await?;
        }
    }
    Ok(())
}

pub(crate) async fn put_chunk(ldb: &mut impl Store, v: &View, ino: i64, idx: i64, data: Vec<u8>) -> R<()> {
    // test knob BLOOMD_CHUNK_SPILL_ALL: on a generation-2 volume the chunk becomes a pointer (one object per chunk)
    if crate::chunkstore::spill_all()
        && !data.is_empty()
        && ldb
            .stored_data_generation()
            .is_some_and(|g| g.0 >= crate::model::CHUNKS_GENERATION)
    {
        if let Some(st) = crate::chunkstore::chunk_store() {
            let r = st.spill(&v.vol, &data).await.map_err(|e| match e {
                crate::chunkstore::StoreError::Transient(m) => BloomFsError::Busy(format!("chunk store: {m}")),
                crate::chunkstore::StoreError::Permanent(m) => BloomFsError::Internal(format!("chunk store: {m}")),
            })?;
            objgc_guard(ldb, &crate::chunkstore::hex(&r.sha256)).await?;
            return Ok(ldb.store_record(&Chunk::pointer(v.top(), ino, idx, r)).await?);
        }
    }
    Ok(ldb.store_record(&Chunk::inline(v.top(), ino, idx, data)).await?)
}

pub async fn write(ldb: &mut impl Store, v: &View, ino: i64, offset: u64, data: &[u8]) -> R<i64> {
    write_inode(ldb, v, ino, offset, data).await.map(|i| i.size)
}
/// `write` with O_APPEND semantics when `append`: `offset` is ignored and the data goes to the end of file as seen by THIS transaction. Returns (new size, offset used).
/// WriteBlocks: store whole chunks `first_chunk..` of a regular file from `data` WITHOUT rewriting the inode record: concurrent calls for disjoint chunk
/// ranges do not conflict (distinct Chunk keys; the statistics are atomic adds). The inode is only READ (a type check): the size/mtime are published by one later
/// `setattr(size)`. Contract (not enforced): `data.len()` is a multiple of the chunk size except for the last block of the file; the chunks are replaced WHOLE (no copy-up).
pub async fn write_blocks(ldb: &mut impl Store, v: &View, ino: i64, first_chunk: i64, data: &[u8]) -> R<usize> {
    if first_chunk < 0 || data.len() > (8 << 20) {
        return errno(EINVAL);
    }
    if data.is_empty() {
        return Ok(0);
    }
    let mut i = get_inode(ldb, v, ino).await?;
    if is_dir(&i) {
        return errno(EISDIR);
    }
    if !is_reg(&i) {
        return errno(EINVAL);
    }
    if orphaned(&i) {
        return errno(ENOENT);
    }
    touch_inode_in_top(ldb, v, &mut i).await?; // chunk rows only live in a layer that also holds the inode record (see there)
    let ck = chunk();
    let mut n = 0usize;
    for (k, part) in data.chunks(ck).enumerate() {
        put_chunk(ldb, v, ino, first_chunk + k as i64, part.to_vec()).await?;
        n += 1;
    }
    Ok(n)
}
/// A chunk row may only exist in a layer that ALSO holds the file's inode record (layersum skips a frozen layer whose summary says "absent" for the inode, and the merge decides "this side
/// changed the file" by comparing the inode records of the sides). WriteBlocks and CommitExtents never rewrite the inode, so the FIRST such write to a file in a layer copies the effective
/// inode into the head layer with fresh mtime/ctime (a data write changes them anyway); later writes in the same layer find the record there and write nothing (parallel commits stay
/// disjoint). Without this (a case the oracle tests found), a chunk-only change on a same-size file was invisible to the merge and its layer's chunks vanished from the branch's own view after the freeze.
pub(crate) async fn touch_inode_in_top(ldb: &mut impl Store, v: &View, i: &mut Inode) -> R<()> {
    if i.layer == v.top() {
        return Ok(());
    }
    let t = now_ns();
    i.mtime_ns = t;
    i.ctime_ns = t;
    put_inode(ldb, v, i).await
}
/// How two effective chunk rows compare without reading any byte: Eq (certainly the same bytes), Ne (certainly different), Maybe (the bytes decide).
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ChunkCmp {
    Eq,
    Ne,
    Maybe,
}
pub(crate) fn chunk_cmp(x: Option<&Chunk>, y: Option<&Chunk>) -> ChunkCmp {
    let hole = |c: Option<&Chunk>| c.is_none_or(|c| !row_nonempty(c));
    match (x, y) {
        _ if hole(x) && hole(y) => ChunkCmp::Eq,
        (Some(a), Some(b)) => match (&a.r#ref, &b.r#ref) {
            (Some(ra), Some(rb)) if ra.sha256 == rb.sha256 && ra.off == rb.off && ra.len == rb.len => ChunkCmp::Eq, // content addressed: the same slice of the same object
            (Some(ra), Some(rb)) if ra.len != rb.len || ra.crc32c != rb.crc32c => ChunkCmp::Ne,
            (None, None) if a.data == b.data => ChunkCmp::Eq,
            (None, None) if a.data.len() == b.data.len() => ChunkCmp::Ne,
            // inline bytes against a pointer: the pointer carries the length and CRC32C of its slice, the inline side is in memory: a different length-matched CRC means different bytes
            (None, Some(r)) | (Some(r), None) if !(a.r#ref.is_none() && b.r#ref.is_none()) => {
                let inline = if a.r#ref.is_none() { a } else { b };
                if inline.data.len() == r.len as usize && crate::chunkstore::crc32c(&inline.data) != r.crc32c as u32 {
                    ChunkCmp::Ne
                } else {
                    ChunkCmp::Maybe
                }
            }
            _ => ChunkCmp::Maybe,
        },
        _ => ChunkCmp::Maybe,
    }
}
/// Do the two files hold the same bytes? Compares the effective chunk ROWS first (inline bytes, pointer identity, length and CRC32C of a pointer), and fetches bytes ONLY for the chunks
/// where that cannot decide (typically none: a merge moves no bytes).
pub(crate) async fn content_equal(
    ldb: &impl Store,
    va: &View,
    ino_a: i64,
    size_a: i64,
    vb: &View,
    ino_b: i64,
    size_b: i64,
) -> R<bool> {
    if size_a != size_b {
        return Ok(false);
    }
    if size_a <= 0 {
        return Ok(true);
    }
    let ck = chunk() as i64;
    let n = (size_a + ck - 1) / ck;
    let (ra, rb) = futures::future::join(eff_rows(ldb, va, ino_a, 0, n - 1), eff_rows(ldb, vb, ino_b, 0, n - 1)).await;
    let (ra, rb) = (ra?, rb?);
    let mut maybe: Vec<i64> = Vec::new();
    for idx in 0..n {
        match chunk_cmp(ra.get(&idx), rb.get(&idx)) {
            ChunkCmp::Eq => {}
            ChunkCmp::Ne => return Ok(false),
            ChunkCmp::Maybe => maybe.push(idx),
        }
    }
    if maybe.is_empty() {
        return Ok(true);
    }
    let pick = |m: &BTreeMap<i64, Chunk>| -> BTreeMap<i64, Chunk> {
        maybe.iter().filter_map(|i| m.get(i).map(|c| (*i, c.clone()))).collect()
    };
    let (ba, bb) = futures::future::join(resolve_rows(&va.vol, pick(&ra)), resolve_rows(&vb.vol, pick(&rb))).await;
    let (ba, bb) = (ba?, bb?);
    for idx in maybe {
        let want = (ck.min(size_a - idx * ck)) as usize;
        let pad = |m: &BTreeMap<i64, Vec<u8>>| {
            let mut v = m.get(&idx).cloned().unwrap_or_default();
            v.resize(want, 0);
            v.truncate(want);
            v
        };
        if pad(&ba) != pad(&bb) {
            return Ok(false);
        }
    }
    Ok(true)
}
/// The collection state of each object (hex sha256), `None` = a normal object (read-only: PrepareUpload looks before it decides to write).
pub async fn objgc_states(ldb: &impl Store, shas: &[String]) -> R<Vec<Option<i64>>> {
    let mut out = Vec::with_capacity(shas.len());
    for s in shas {
        out.push(
            ldb.load_record::<ObjGc>(&ObjGc::key(s.clone())?, RecordReadMode::Serializable)
                .await?
                .map(|r| r.state),
        );
    }
    Ok(out)
}
/// The collection check every path that can REFERENCE an object must run in its own transaction (CommitExtents, the spill knob, the repack rewrite): an object with a MARKED row is resurrected
/// (the row is deleted: nobody references it any more than it did, now somebody will), one that is DELETING or DELETED is refused with a retryable error until the collector removed the row.
pub async fn objgc_guard(ldb: &mut impl Store, sha_hex: &str) -> R<()> {
    let key = ObjGc::key(sha_hex.to_string())?;
    match ldb.load_record::<ObjGc>(&key, RecordReadMode::Serializable).await? {
        None => Ok(()),
        Some(r) if r.state == GC_MARKED => {
            ldb.delete_record(&r).await?;
            Ok(())
        }
        Some(_) => Err(BloomFsError::Busy(format!(
            "object {} is being collected: retry in a few seconds",
            &sha_hex[..16.min(sha_hex.len())]
        ))),
    }
}
/// CommitExtents: replaces WHOLE chunks of a regular file in the head layer with pointer rows (no copy-up), like `write_blocks`: the inode is only READ unless `publish_size`.
/// `extents`: (first chunk, object length, sha256, per-chunk CRC32C). Refused (ENOTSUP) below model generation 2: a writer of the generation-1 schema would drop the pointer. Returns the rows written.
pub async fn commit_extents(
    ldb: &mut impl Store,
    v: &View,
    ino: i64,
    extents: &[(i64, u32, Vec<u8>, Vec<u32>)],
    publish_size: Option<u64>,
) -> R<usize> {
    if ldb
        .stored_data_generation()
        .map_or(true, |g| g.0 < crate::model::CHUNKS_GENERATION)
    {
        return errno(95);
    }
    let mut i = get_inode(ldb, v, ino).await?;
    if is_dir(&i) {
        return errno(EISDIR);
    }
    if !is_reg(&i) {
        return errno(EINVAL);
    }
    if orphaned(&i) {
        return errno(ENOENT);
    }
    touch_inode_in_top(ldb, v, &mut i).await?;
    let ck = chunk() as u64;
    let mut n = 0usize;
    for (_, _, sha, _) in extents {
        objgc_guard(ldb, &crate::chunkstore::hex(sha)).await?;
    }
    for (first, len, sha, crcs) in extents {
        if *first < 0 || u64::from(*len) % ck != 0 || crcs.len() as u64 != u64::from(*len) / ck {
            return errno(EINVAL);
        }
        for (k, crc) in crcs.iter().enumerate() {
            let off = k as u64 * ck;
            let r = crate::model::ObjRef {
                sha256: sha.clone(),
                obj_len: *len as i32,
                off: off as i32,
                len: ck as i32,
                crc32c: *crc as i32,
            };
            ldb.store_record(&Chunk::pointer(v.top(), ino, first + k as i64, r))
                .await?;
            n += 1;
        }
    }
    if let Some(size) = publish_size {
        if size > MAX_FILE_SIZE {
            return errno(EFBIG);
        }
        let t = now_ns();
        i.size = size as i64;
        i.mtime_ns = t;
        i.ctime_ns = t;
        put_inode(ldb, v, &i).await?;
    }
    Ok(n)
}
/// One file's slice of a block (see `BlockEntry` in the proto).
#[derive(Clone, Debug)]
pub struct BlockEntrySpec {
    pub ino: i64,
    pub create: Option<BlockCreate>,
    pub first_chunk: i64,
    pub block_off: u32,
    pub len: u32,
    pub crcs: Vec<u32>,
    pub publish_size: bool,
    pub new_size: u64,
    pub mtime_ns: i64,
    pub expect_ctime_ns: i64,
}
#[derive(Clone, Debug)]
pub struct BlockCreate {
    pub parent: i64,
    pub name: String,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub excl: bool,
}

/// Static validity of an entry (no I/O): the same rules the transaction enforces, so the handler can refuse a malformed request before it reads anything.
pub fn block_entry_check(e: &BlockEntrySpec, block_len: u32, ck: u64) -> Result<(), &'static str> {
    if e.len == 0 {
        return Err("an entry has at least 1 byte");
    }
    if e.first_chunk < 0 {
        return Err("negative first_chunk");
    }
    if u64::from(e.block_off) + u64::from(e.len) > u64::from(block_len) {
        return Err("entry outside the block");
    }
    let n = u64::from(e.len).div_ceil(ck);
    if e.crcs.len() as u64 != n {
        return Err("chunk_crc32c needs one entry per chunk");
    }
    if e.ino == 0 && e.create.is_none() {
        return Err("an entry names an inode or a create");
    }
    if e.ino != 0 && e.create.is_some() {
        return Err("an entry names an inode OR a create, not both");
    }
    if u64::from(e.len) % ck != 0 && !(e.publish_size && e.new_size == e.first_chunk as u64 * ck + u64::from(e.len)) {
        return Err(
            "only the last chunk of the file may be short (publish_size with new_size = first_chunk * chunk_size + len)",
        );
    }
    if e.publish_size && e.new_size < e.first_chunk as u64 * ck + u64::from(e.len) {
        return Err("new_size is smaller than the bytes of the entry");
    }
    if e.publish_size && e.new_size > MAX_FILE_SIZE {
        return Err("new_size too large");
    }
    // rows past the end of the size the entry itself publishes would be invisible garbage (or a hint that the pack builder and the file size disagree): refuse loudly
    if e.publish_size && e.new_size > 0 && (e.first_chunk as u64 + n - 1) > (e.new_size - 1) / ck {
        return Err("entry writes chunks beyond the published size");
    }
    if e.publish_size && e.new_size == 0 {
        return Err("an entry has at least 1 byte: a 0-byte file is a plain Create");
    }
    if e.expect_ctime_ns != 0 && (!e.publish_size || e.create.is_some()) {
        return Err("expect_ctime_ns needs publish_size and an existing inode (no create)");
    }
    Ok(())
}

/// Block store, CommitBlock: ONE transaction commits the pointer rows (and sizes, and optionally the creates) of every file entry of a block. Entries are independent: a failing entry (ENOENT,
/// EEXIST, EISDIR, EINVAL, ...) is reported by errno and its byte range stays dead in the block, the others commit. Rows replace chunks WHOLE (no copy-up) in the session's head layer, like
/// `commit_extents`. An existing file whose size would SHRINK is refused (EINVAL): truncate it first. Refused below model generation 2 (ENOTSUP). Idempotent: identical rows on a retry.
/// Returns (per entry (errno, inode), rows written).
/// Called when a CommitBlock entry is answered ENOENT: (volume, reason "gone" | "retired", ino).
/// Called when a CommitBlock entry is answered EINVAL at apply time: (volume, reason "not_regular" | "short_row" | "shrink", ino, detail text with the numbers).
pub static BLOCK_EINVAL_HOOK: std::sync::OnceLock<Box<dyn Fn(&str, &str, i64, &str) + Send + Sync>> =
    std::sync::OnceLock::new();
pub static BLOCK_ENOENT_HOOK: std::sync::OnceLock<Box<dyn Fn(&str, &str, i64) + Send + Sync>> =
    std::sync::OnceLock::new();
pub async fn commit_block(
    ldb: &mut impl Store,
    v: &View,
    sha: &[u8],
    block_len: u32,
    entries: &[BlockEntrySpec],
) -> R<(Vec<(u32, i64, i64)>, usize)> {
    if ldb
        .stored_data_generation()
        .map_or(true, |g| g.0 < crate::model::CHUNKS_GENERATION)
    {
        return errno(95);
    }
    objgc_guard(ldb, &crate::chunkstore::hex(sha)).await?;
    let ck = chunk() as u64;
    let mut out: Vec<(u32, i64, i64)> = Vec::with_capacity(entries.len());
    let mut rows = 0usize;
    let mut touched: std::collections::BTreeSet<i64> = std::collections::BTreeSet::new(); // inodes already written by an EARLIER entry of this request: their ctime moved, the precondition guards only the first entry
    // PREFETCH: reading the inode and the old rows of each entry one after the other cost about 4 ms per entry (0.8 s for a pack of 200 entries). So the reads of ALL entries are issued first,
    // concurrently (bounded), so the loop below finds them in the transaction's read cache (a repeated read of a key in one transaction is served locally from the store's read cache; the guards are the same ones
    // the loop would have added). Results and per-entry error independence are unchanged: a failed prefetch is simply redone by the entry that needs it.
    let mut prefetched: std::collections::HashMap<i64, R<Inode>> = std::collections::HashMap::new();
    // CREATE entries: draw their ids now so the parents, the target names and the ids' existence checks join the same concurrent read batch (one round trip for all entries,
    // not one per entry); the loop below hands the pre-drawn id to the creation and finds those reads in the transaction's read cache.
    let mut pre_ino: std::collections::HashMap<usize, i64> = std::collections::HashMap::new();
    for (ix, e) in entries.iter().enumerate() {
        if e.create.is_some() && block_entry_check(e, block_len, ck).is_ok() {
            pre_ino.insert(ix, alloc_ino(ldb, &v.vol).await?);
        }
    }
    {
        use futures::stream::{self, StreamExt};
        let l = &*ldb;
        let mut cparents: Vec<i64> = entries
            .iter()
            .filter_map(|e| e.create.as_ref().map(|c| c.parent))
            .collect();
        cparents.sort_unstable();
        cparents.dedup();
        let cnames: Vec<(i64, String)> = entries
            .iter()
            .filter_map(|e| e.create.as_ref().map(|c| (c.parent, c.name.clone())))
            .collect();
        let cinos: Vec<i64> = pre_ino.values().copied().collect();
        let parent_reads = stream::iter(cparents.into_iter().map(|p| async move {
            let _ = get_inode(l, v, p).await;
        }))
        .buffer_unordered(48)
        .collect::<Vec<_>>();
        let name_reads = stream::iter(cnames.into_iter().map(|(p, n)| async move {
            let _ = get_dirent(l, v, p, &n).await;
        }))
        .buffer_unordered(48)
        .collect::<Vec<_>>();
        let taken_reads = stream::iter(cinos.into_iter().map(|i| async move {
            let _ = ino_taken(l, v, i).await;
        }))
        .buffer_unordered(48)
        .collect::<Vec<_>>();
        let mut inos: Vec<i64> = entries.iter().filter(|e| e.create.is_none()).map(|e| e.ino).collect();
        inos.sort_unstable();
        inos.dedup();
        let tops = v.top();
        let ino_reads = stream::iter(
            inos.into_iter()
                .map(|ino| async move { (ino, get_inode(l, v, ino).await) }),
        )
        .buffer_unordered(48)
        .collect::<Vec<_>>();
        let row_keys: Vec<(i64, i64)> = entries
            .iter()
            .filter(|e| e.create.is_none())
            .flat_map(|e| {
                let n = u64::from(e.len).div_ceil(ck) as i64;
                (0..n).map(move |k| (e.ino, e.first_chunk + k))
            })
            .collect();
        let row_reads = stream::iter(row_keys.into_iter().map(|(ino, idx)| async move {
            if let Ok(k) = Chunk::key(tops, ino, idx) {
                let _ = l.load_record::<Chunk>(&k, RecordReadMode::Serializable).await;
            }
        }))
        .buffer_unordered(48)
        .collect::<Vec<_>>();
        let (got, _, _, _, _) =
            futures::future::join5(ino_reads, row_reads, parent_reads, name_reads, taken_reads).await;
        for (ino, r) in got {
            prefetched.insert(ino, r);
        }
    }
    // STAMP ONCE per inode per call: the entries of one file in one CommitBlock all end with the same stamped inode, so only the LAST entry of an ino writes it; the earlier ones update the
    // in-memory copy and return the same ctime. An inode whose last entry failed is flushed after the loop, so rows written by an earlier entry never stay without their stamp.
    let mut last_idx: std::collections::HashMap<i64, usize> = std::collections::HashMap::new();
    for (ix, e) in entries.iter().enumerate() {
        if e.create.is_none() {
            last_idx.insert(e.ino, ix);
        }
    }
    let mut cache: std::collections::HashMap<i64, Inode> = std::collections::HashMap::new();
    let mut pending: std::collections::BTreeSet<i64> = std::collections::BTreeSet::new();
    let call_t = now_ns();
    for (ix, e) in entries.iter().enumerate() {
        let stale_ct = std::sync::atomic::AtomicI64::new(0); // the file's CURRENT ctime when the entry is refused ESTALE: the client tells its own ctime change from a foreign one without a GetAttr
        let res: R<(i64, usize, i64)> = async {
            block_entry_check(e, block_len, ck).map_err(|m| BloomFsError::Invalid(m.into()))?;
            let mut i = match &e.create {
                Some(c) => {
                    // = `create`, with the id drawn up front when it is free (a taken id falls back to drawing another one)
                    let fixed = match pre_ino.get(&ix).copied() { Some(i) if !ino_taken(ldb, v, i).await? => Some(i), _ => None };
                    make_node_at(ldb, v, c.parent, &c.name, S_IFREG | i64::from(c.mode & 0o7777), c.uid.into(), c.gid.into(), String::new(), c.excl, fixed, (None, None), 0).await?
                }
                None => {
                    let got = if let Some(c) = cache.get(&e.ino) { Ok(c.clone()) } else { match prefetched.get(&e.ino) { Some(Ok(i)) => Ok(i.clone()), Some(Err(BloomFsError::Errno(c))) => Err(BloomFsError::Errno(*c)), _ => get_inode(ldb, v, e.ino).await } };
                    match got {
                        Err(BloomFsError::Errno(ENOENT)) => { if let Some(h) = BLOCK_ENOENT_HOOK.get() { h(&v.vol, "gone", e.ino); } return errno(ENOENT); }
                        other => other?,
                    }
                }
            };
            if is_dir(&i) { return errno(EISDIR); }
            if !is_reg(&i) { if let Some(h) = BLOCK_EINVAL_HOOK.get() { h(&v.vol, "not_regular", i.ino, &format!("mode {:o}", i.mode)); } return errno(EINVAL); }
            if orphaned(&i) { if let Some(h) = BLOCK_ENOENT_HOOK.get() { h(&v.vol, "retired", i.ino); } return errno(ENOENT); }
            let n = u64::from(e.len).div_ceil(ck);
            // contract of the pack builder: a SHORT chunk is legal only as the last chunk of the file. An entry that starts after a short, non-empty chunk would leave the bytes between its end and the next chunk boundary
            // as silent zeros (a lost piece of data looks like a hole): refused with EINVAL, nothing of this entry written (the earlier entries of this request are visible here, they apply in order).
            if e.first_chunk > 0 {
                let prev = eff_rows(ldb, v, i.ino, e.first_chunk - 1, e.first_chunk - 1).await?;
                if let Some(c) = prev.get(&(e.first_chunk - 1)) {
                    let plen = c.r#ref.as_ref().map_or(c.data.len() as i64, |r| i64::from(r.len));
                    if plen > 0 && plen < ck as i64 { if let Some(h) = BLOCK_EINVAL_HOOK.get() { h(&v.vol, "short_row", i.ino, &format!("entry first_chunk {} len {} publish {} new_size {}: row {} is short ({} B)", e.first_chunk, e.len, e.publish_size, e.new_size, e.first_chunk - 1, plen)); } return errno(EINVAL); }
                }
            }
            if e.expect_ctime_ns != 0 && i.ctime_ns != e.expect_ctime_ns && !touched.contains(&i.ino) {
                // the file changed since the client looked: ok only when this very entry is already what the rows say (an idempotent retry), otherwise ESTALE and nothing is written
                let mut same = true;
                for k in 0..n {
                    let off = u64::from(e.block_off) + k * ck; let l = ck.min(u64::from(e.len) - k * ck);
                    let want = crate::model::ObjRef { sha256: sha.to_vec(), obj_len: block_len as i32, off: off as i32, len: l as i32, crc32c: e.crcs[k as usize] as i32 };
                    match ldb.load_record::<Chunk>(&Chunk::key(v.top(), i.ino, e.first_chunk + k as i64)?, RecordReadMode::Serializable).await? { Some(c) if c.r#ref.as_ref() == Some(&want) => {} _ => { same = false; break; } }
                }
                if same { return Ok((i.ino, 0, i.ctime_ns)); }
                stale_ct.store(i.ctime_ns, std::sync::atomic::Ordering::Relaxed);
                tracing::warn!(target: "bloom_block_stale", vol = %v.vol, ino = i.ino, expect_ctime_ns = e.expect_ctime_ns, current_ctime_ns = i.ctime_ns, first_chunk = e.first_chunk, "CommitBlock entry refused ESTALE: the file changed since the client looked");
                return errno(116);
            }
            if e.publish_size && e.new_size < i.size.max(0) as u64 && e.create.is_none() { if let Some(h) = BLOCK_EINVAL_HOOK.get() { h(&v.vol, "shrink", i.ino, &format!("entry first_chunk {} len {} new_size {} < current size {} (ctime {})", e.first_chunk, e.len, e.new_size, i.size, i.ctime_ns)); } return errno(EINVAL); }
            for k in 0..n {
                let off = u64::from(e.block_off) + k * ck;
                let l = ck.min(u64::from(e.len) - k * ck);
                let r = crate::model::ObjRef { sha256: sha.to_vec(), obj_len: block_len as i32, off: off as i32, len: l as i32, crc32c: e.crcs[k as usize] as i32 };
                ldb.store_record(&Chunk::pointer(v.top(), i.ino, e.first_chunk + k as i64, r)).await?;
            }
            let ino = i.ino;
            // EVERY applied entry stamps the inode in the head layer (write(2) updates mtime and ctime; cargo, make, rsync, a second mount and diff/merge change detection rely on it), which also
            // copies the inode row up into the head layer, so a layer that holds chunk rows always holds the inode row. Only a publishing entry moves the size. The new ctime is the entry's result.
            // one stamp time per inode per call, strictly after the ctime the inode had when the call started (so a client that compares ctimes always sees a change)
            let t = if pending.contains(&ino) || cache.contains_key(&ino) { i.ctime_ns } else { call_t.max(i.ctime_ns + 1) };
            if e.publish_size { i.size = e.new_size as i64; }
            i.mtime_ns = if e.mtime_ns != 0 { e.mtime_ns } else { t }; i.ctime_ns = t;
            cache.insert(ino, i.clone());
            if e.create.is_none() && last_idx.get(&ino) != Some(&ix) { pending.insert(ino); } else { put_inode(ldb, v, &i).await?; pending.remove(&ino); }
            Ok((ino, n as usize, i.ctime_ns))
        }.await;
        match res {
            Ok((ino, n, ct)) => {
                out.push((0, ino, ct));
                rows += n;
                touched.insert(ino);
            }
            Err(BloomFsError::Errno(c)) => out.push((
                c as u32,
                e.ino,
                if c == 116 {
                    stale_ct.load(std::sync::atomic::Ordering::Relaxed)
                } else {
                    0
                },
            )),
            Err(BloomFsError::Invalid(_)) => out.push((22, e.ino, 0)),
            Err(other) => return Err(other),
        }
    }
    for ino in pending {
        if let Some(i) = cache.get(&ino) {
            put_inode(ldb, v, i).await?;
        }
    }
    Ok((out, rows))
}

pub async fn write_ex(
    ldb: &mut impl Store,
    v: &View,
    ino: i64,
    offset: u64,
    append: bool,
    data: &[u8],
) -> R<(i64, u64)> {
    write_inode_at(ldb, v, ino, offset, append, data)
        .await
        .map(|(i, o)| (i.size, o))
}
/// `write`, returning the updated inode.
pub async fn write_inode(ldb: &mut impl Store, v: &View, ino: i64, offset: u64, data: &[u8]) -> R<Inode> {
    write_inode_at(ldb, v, ino, offset, false, data).await.map(|x| x.0)
}
/// The write: the inode is read serializably, so two appenders (both rewrite the inode record) conflict and the loser retries on the new size. An EMPTY append is a
/// no-op that returns the size (no time change).
async fn write_inode_at(
    ldb: &mut impl Store,
    v: &View,
    ino: i64,
    offset: u64,
    append: bool,
    data: &[u8],
) -> R<(Inode, u64)> {
    let mut i = get_inode(ldb, v, ino).await?;
    if is_dir(&i) {
        return errno(EISDIR);
    }
    if !is_reg(&i) {
        return errno(EINVAL);
    } // symlinks, FIFOs, sockets and devices have no file data here
    if data.len() > (1 << 20) {
        return errno(EFBIG);
    }
    let offset = if append { i.size.max(0) as u64 } else { offset };
    if append && data.is_empty() {
        return Ok((i, offset));
    }
    if !data.is_empty() {
        let ck = chunk() as u64;
        let end = extent_end(offset, data.len())?;
        let (first, last) = ((offset / ck) as i64, ((end - 1) / ck) as i64);
        // Nothing to copy up when the whole range starts at or past EOF (a new file, or an append on a chunk boundary):
        // no stored chunk below `size` can overlap it. (A shrink masks lower layers with holes, see `setattr`.)
        let mut existing = if first as u64 * ck >= i.size as u64 {
            BTreeMap::new()
        } else {
            eff_chunks(ldb, v, ino, first, last).await?
        };
        for idx in first..=last {
            let cs = idx as u64 * ck;
            let (from, to) = (offset.max(cs), end.min(cs + ck));
            let mut buf = existing.remove(&idx).unwrap_or_default(); // copy-up of the effective chunk
            let need = (to - cs) as usize;
            if buf.len() < need {
                buf.resize(need, 0);
            }
            buf[(from - cs) as usize..(to - cs) as usize]
                .copy_from_slice(&data[(from - offset) as usize..(to - offset) as usize]);
            put_chunk(ldb, v, ino, idx, buf).await?;
        }
        if end as i64 > i.size {
            i.size = end as i64;
        }
    }
    let t = now_ns();
    i.mtime_ns = t;
    i.ctime_ns = t;
    put_inode(ldb, v, &i).await?;
    Ok((i, offset))
}

#[derive(Clone)]
pub struct SetAttr {
    pub mask: u32,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub size: u64,
    pub atime_ns: i64,
    pub mtime_ns: i64,
}

pub async fn setattr(ldb: &mut impl Store, v: &View, ino: i64, a: &SetAttr) -> R<Inode> {
    let mut i = get_inode(ldb, v, ino).await?;
    if a.mask & 1 != 0 {
        i.mode = (i.mode & S_IFMT) | i64::from(a.mode & 0o7777);
    }
    if a.mask & 2 != 0 {
        i.uid = a.uid.into();
    }
    if a.mask & 4 != 0 {
        i.gid = a.gid.into();
    }
    if a.mask & 8 != 0 {
        if is_dir(&i) {
            return errno(EISDIR);
        }
        if !is_reg(&i) {
            return errno(EINVAL);
        } // a symlink, FIFO, socket or device has no data to truncate
        if a.size > MAX_FILE_SIZE {
            return errno(EFBIG);
        }
        let new = a.size as i64;
        if new < i.size {
            let ck = chunk() as u64;
            let keep_idx = (new as u64 / ck) as i64;
            let rem = (new as u64 % ck) as usize;
            let last_old = ((i.size as u64 - 1) / ck) as i64;
            let eff = eff_chunks(ldb, v, ino, keep_idx, last_old).await?;
            for (idx, data) in eff {
                if idx > keep_idx || (idx == keep_idx && rem == 0) {
                    put_chunk(ldb, v, ino, idx, Vec::new()).await?; // hole: masks lower layers
                } else if idx == keep_idx && data.len() > rem {
                    put_chunk(ldb, v, ino, idx, data[..rem].to_vec()).await?;
                }
            }
        }
        i.size = new;
        i.mtime_ns = now_ns();
    }
    // 16/32 = explicit times; 64/128 = ATIME_NOW/MTIME_NOW (UTIME_NOW) take the SERVER clock, so a client with a skewed clock never invents a time
    if a.mask & (32 | 128) == 0 {
        materialize_dir_mtime(ldb, v, &mut i).await?;
    } // an explicit mtime replaces it anyway
    if a.mask & 16 != 0 {
        i.atime_ns = a.atime_ns;
    }
    if a.mask & 32 != 0 {
        i.mtime_ns = a.mtime_ns;
    }
    let now = now_ns();
    if a.mask & 64 != 0 {
        i.atime_ns = now;
    }
    if a.mask & 128 != 0 {
        i.mtime_ns = now;
    }
    i.ctime_ns = now;
    put_inode(ldb, v, &i).await?;
    Ok(i)
}

// ---------------- diff / merge (path level, tree walk; fine for demo-sized trees) ----------------
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sig {
    pub ino: i64,
    pub dir: bool,
    pub mode: i64,
    pub size: i64,
    pub mtime_ns: i64,
    pub symlink: String,
}

async fn walk(ldb: &impl Store, v: &View) -> R<BTreeMap<String, Sig>> {
    let mut out = BTreeMap::new();
    let mut todo = vec![(String::new(), ROOT_INO)];
    while let Some((path, ino)) = todo.pop() {
        let mut cookie = String::new();
        loop {
            let (rows, eof) = readdir(ldb, v, ino, &cookie, 500, true).await?;
            for (d, i) in &rows {
                let Some(i) = i.as_ref() else {
                    return Err(BloomFsError::Internal(format!(
                        "readdir with attributes returned {path}/{} without its inode",
                        d.name
                    )));
                };
                let p = format!("{path}/{}", d.name);
                let dir = is_dir(i);
                out.insert(
                    p.clone(),
                    Sig {
                        ino: i.ino,
                        dir,
                        mode: i.mode,
                        size: if dir { 0 } else { i.size },
                        mtime_ns: if dir { 0 } else { i.mtime_ns },
                        symlink: i.symlink.clone(),
                    },
                );
                if dir {
                    todo.push((p, i.ino));
                }
            }
            match rows.last() {
                Some((last, _)) if !eof => cookie = last.name.clone(),
                _ => break,
            }
        }
    }
    Ok(out)
}
fn common_base(a: &View, b: &View) -> View {
    let set: BTreeSet<i64> = b.stack.iter().copied().collect();
    View {
        stack: a.stack.iter().copied().skip_while(|l| !set.contains(l)).collect(),
        vol: a.vol.clone(),
        locked: false,
        read_only: false,
    }
}

#[derive(Clone, Debug)]
pub struct Change {
    pub path: String,
    pub kind: i32,
    pub old_path: String,
    pub xattr_names: Vec<String>,
}
/// kind: 0 added, 1 modified, 2 deleted, 3 renamed, 4 xattr only. Changes going from `a` to `b`.
pub async fn diff(ldb: &impl Store, a: &View, b: &View) -> R<Vec<Change>> {
    let (ta, tb) = (walk(ldb, a).await?, walk(ldb, b).await?);
    let mut out = vec![];
    let a_by_ino: BTreeMap<i64, &String> = ta.iter().map(|(p, s)| (s.ino, p)).collect();
    for (p, s) in &tb {
        match ta.get(p) {
            None => match a_by_ino.get(&s.ino) {
                Some(old) if !s.dir && !tb.contains_key(*old) => out.push(Change {
                    path: p.clone(),
                    kind: 3,
                    old_path: (*old).clone(),
                    xattr_names: vec![],
                }),
                _ => out.push(Change {
                    path: p.clone(),
                    kind: 0,
                    old_path: String::new(),
                    xattr_names: vec![],
                }),
            },
            Some(o) if o != s && !(o.dir && s.dir && o.ino == s.ino) => out.push(Change {
                path: p.clone(),
                kind: 1,
                old_path: String::new(),
                xattr_names: vec![],
            }),
            _ => {}
        }
    }
    let renamed_from: BTreeSet<String> = out.iter().filter(|c| c.kind == 3).map(|c| c.old_path.clone()).collect();
    for p in ta.keys() {
        if !tb.contains_key(p) && !renamed_from.contains(p) {
            out.push(Change {
                path: p.clone(),
                kind: 2,
                old_path: String::new(),
                xattr_names: vec![],
            });
        }
    }
    Ok(out)
}

async fn resolve_path(ldb: &impl Store, v: &View, path: &str) -> R<Option<i64>> {
    let mut cur = ROOT_INO;
    for part in path.split('/').filter(|s| !s.is_empty()) {
        match get_dirent(ldb, v, cur, part).await? {
            Some(d) => cur = d.ino,
            None => return Ok(None),
        }
    }
    Ok(Some(cur))
}

pub struct MergeOutcome {
    pub applied: bool,
    pub conflicts: Vec<(String, String)>,
    pub commit_id: i64,
}

/// Three-way merge of branch `source` into branch `target` at path granularity, strategy `fail`.
pub async fn merge(ldb: &mut impl Store, vol: &str, source: &str, target: &str) -> R<MergeOutcome> {
    if get_tag(ldb, source).await?.is_some() || get_tag(ldb, target).await?.is_some() {
        return errno(EINVAL);
    }
    let (sv, tv) = (
        branch_view(ldb, vol, source).await?,
        branch_view(ldb, vol, target).await?,
    );
    let base_v = common_base(&sv, &tv);
    let base = if base_v.stack.is_empty() {
        BTreeMap::new()
    } else {
        walk(ldb, &base_v).await?
    };
    let (theirs, ours) = (walk(ldb, &sv).await?, walk(ldb, &tv).await?);
    let same = |x: Option<&Sig>, y: Option<&Sig>| match (x, y) {
        (None, None) => true,
        (Some(a), Some(b)) => a == b || (a.dir && b.dir && a.ino == b.ino),
        _ => false,
    };
    let paths: BTreeSet<&String> = base.keys().chain(theirs.keys()).chain(ours.keys()).collect();
    let mut conflicts = vec![];
    let mut apply: Vec<(String, Option<Sig>)> = vec![];
    for p in paths {
        let (b, o, t) = (base.get(p), ours.get(p), theirs.get(p));
        if same(t, b) || same(o, t) {
            continue;
        }
        if same(o, b) {
            apply.push((p.clone(), t.cloned()));
        } else {
            let reason = match (b, o, t) {
                (Some(_), None, Some(_)) | (Some(_), Some(_), None) => "delete vs modify",
                (None, Some(_), Some(_)) => "both created",
                _ => "both modified",
            };
            conflicts.push((p.clone(), reason.to_string()));
        }
    }
    if !conflicts.is_empty() {
        return Ok(MergeOutcome {
            applied: false,
            conflicts,
            commit_id: 0,
        });
    }
    // apply: parents before children for adds/mods, children before parents for deletes
    let theirs_inos: BTreeSet<i64> = theirs.values().map(|s| s.ino).collect();
    apply.sort_by(|a, b| a.0.cmp(&b.0));
    for (p, sig) in apply.iter().filter_map(|(p, s)| s.as_ref().map(|s| (p, s))) {
        let (parent_path, name) = p
            .rsplit_once('/')
            .ok_or_else(|| BloomFsError::Internal(format!("merge: path {p} has no parent")))?;
        let parent = resolve_path(ldb, &tv, parent_path)
            .await?
            .map_or_else(|| errno(ENOENT), Ok)?;
        let ino_rec = get_inode(ldb, &sv, sig.ino).await?;
        put_inode(ldb, &tv, &ino_rec).await?;
        put_dirent(ldb, &tv, parent, name, sig.ino, kind_of(sig.mode), false).await?;
        if !sig.dir {
            let n = ((ino_rec.size as u64).div_ceil(chunk() as u64)) as i64;
            if n > 0 {
                for (idx, row) in eff_rows(ldb, &sv, sig.ino, 0, n - 1).await? {
                    put_chunk_row(ldb, &tv, sig.ino, idx, &row).await?;
                }
            }
        }
    }
    for (p, _) in apply.iter().rev().filter(|(_, s)| s.is_none()) {
        let (parent_path, name) = p
            .rsplit_once('/')
            .ok_or_else(|| BloomFsError::Internal(format!("merge: path {p} has no parent")))?;
        if let (Some(parent), Some(old)) = (resolve_path(ldb, &tv, parent_path).await?, ours.get(p)) {
            put_dirent(ldb, &tv, parent, name, old.ino, kind_of(old.mode), true).await?;
            if !theirs_inos.contains(&old.ino) {
                tomb_inode(ldb, &tv, old.ino).await?;
            }
        }
    }
    let id = commit(ldb, target, &format!("merge {source}"), 0).await?;
    Ok(MergeOutcome {
        applied: true,
        conflicts: vec![],
        commit_id: id,
    })
}

/// Sessions on a commit ref (`c<N>`) are read-only.
#[must_use]
pub fn writable(sid: &str) -> bool {
    !(sid.len() > 1 && sid.starts_with('c') && sid[1..].chars().all(|c| c.is_ascii_digit()))
}

// ---------------- Batch (ReserveInos + Batch RPCs) ----------------
/// One node to create inside a batch. `ino` comes from `reserve_inos`; `mode` carries the S_IFMT bits.
#[derive(Clone, Debug)]
pub struct CreateNode {
    pub parent: i64,
    pub name: String,
    pub ino: i64,
    pub mode: u32,
    pub rdev: u32,
    pub uid: u32,
    pub gid: u32,
    pub atime_ns: Option<i64>,
    pub mtime_ns: Option<i64>,
    pub excl: bool,
    pub data: Vec<u8>,
    pub symlink: String,
}
#[derive(Clone, Debug)]
pub enum BatchOp {
    Create(CreateNode),
    Write {
        ino: i64,
        offset: u64,
        data: Vec<u8>,
        append: bool,
    },
    SetAttr {
        ino: i64,
        attr: SetAttr,
    },
    Unlink {
        parent: i64,
        name: String,
    },
    Rmdir {
        parent: i64,
        name: String,
    },
    Rename {
        old_parent: i64,
        old_name: String,
        new_parent: i64,
        new_name: String,
        flags: u32,
    },
    Link {
        ino: i64,
        new_parent: i64,
        new_name: String,
    },
}
impl std::fmt::Debug for SetAttr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SetAttr(mask={})", self.mask)
    }
}
/// `write_inode` for data larger than one write (1 MiB, the single `Write` limit): consecutive writes in the same transaction.
async fn write_split(ldb: &mut impl Store, v: &View, ino: i64, offset: u64, data: &[u8]) -> R<Inode> {
    write_split_ex(ldb, v, ino, offset, false, data).await
}
/// `write_split`, and for an append every part is appended in turn inside this one transaction: the whole payload stays contiguous.
async fn write_split_ex(ldb: &mut impl Store, v: &View, ino: i64, offset: u64, append: bool, data: &[u8]) -> R<Inode> {
    const MAX_WRITE: usize = 1 << 20;
    if append {
        let mut last = None;
        if data.is_empty() {
            return write_inode_at(ldb, v, ino, 0, true, data).await.map(|x| x.0);
        }
        for part in data.chunks(MAX_WRITE) {
            last = Some(write_inode_at(ldb, v, ino, 0, true, part).await?.0);
        }
        return last.map_or_else(|| errno(EIO), Ok);
    }
    if data.len() <= MAX_WRITE {
        return write_inode(ldb, v, ino, offset, data).await;
    }
    let (mut off, mut last) = (offset, None);
    for part in data.chunks(MAX_WRITE) {
        last = Some(write_inode(ldb, v, ino, off, part).await?);
        off += part.len() as u64;
    }
    last.map_or_else(|| errno(EIO), Ok)
}
/// The client-chosen inode ceiling (the counter only grows: a snapshot read conflicts with nobody), read once per batch.
async fn ino_ceiling(ldb: &impl Store, ceiling: &mut Option<i64>) -> R<i64> {
    if let Some(c) = *ceiling {
        return Ok(c);
    }
    let c = ldb
        .load_record::<Counter>(&Counter::key("ino".to_string())?, RecordReadMode::Snapshot)
        .await?
        .map_or(ROOT_INO, |c| c.value);
    *ceiling = Some(c);
    Ok(c)
}
fn batch_create_checks(c: &CreateNode, ceil: i64) -> R<i64> {
    if c.ino <= ROOT_INO || c.ino > ceil {
        return errno(EINVAL);
    }
    let mode = i64::from(c.mode);
    if !(mknod_type(mode) || matches!(mode & S_IFMT, S_IFDIR | S_IFLNK)) {
        return errno(EINVAL);
    }
    if mode & S_IFMT == S_IFLNK && c.symlink.len() > MAX_SYMLINK {
        return errno(ENAMETOOLONG);
    }
    Ok(mode)
}
/// One batch op replayed exactly as the plain RPC would run it (the reference semantics of `batch`).
async fn batch_op_naive(ldb: &mut impl Store, v: &View, op: &BatchOp, ceiling: &mut Option<i64>) -> R<Option<Inode>> {
    match op {
        BatchOp::Create(c) => {
            let ceil = ino_ceiling(ldb, ceiling).await?;
            let mode = batch_create_checks(c, ceil)?;
            let symlink = if mode & S_IFMT == S_IFLNK {
                c.symlink.clone()
            } else {
                String::new()
            };
            let perm = (mode & S_IFMT) | (mode & 0o7777);
            let node = make_node_at(
                ldb,
                v,
                c.parent,
                &c.name,
                perm,
                c.uid.into(),
                c.gid.into(),
                symlink,
                c.excl,
                Some(c.ino),
                (c.atime_ns, c.mtime_ns),
                i64::from(c.rdev),
            )
            .await?;
            if mode & S_IFMT == S_IFREG && !c.data.is_empty() {
                // the inline write stamps "now"; the client's explicit times (tar, git) win, as for a create without data
                let mut w = write_split(ldb, v, node.ino, 0, &c.data).await?;
                if c.mtime_ns.is_some() || c.atime_ns.is_some() {
                    if let Some(t) = c.mtime_ns {
                        w.mtime_ns = t;
                    }
                    if let Some(t) = c.atime_ns {
                        w.atime_ns = t;
                    }
                    put_inode(ldb, v, &w).await?;
                }
                return Ok(Some(w));
            }
            Ok(Some(node))
        }
        BatchOp::Write {
            ino,
            offset,
            data,
            append,
        } => write_split_ex(ldb, v, *ino, *offset, *append, data).await.map(Some),
        BatchOp::SetAttr { ino, attr } => setattr(ldb, v, *ino, attr).await.map(Some),
        BatchOp::Unlink { parent, name } => {
            // the result carries the attributes the inode has AFTER the unlink (nlink - 1 and the stamped ctime for a remaining hard link, nlink 0 for the last name); none when the inode is gone at once (TTL 0 / over the orphan cap)
            let gone = get_dirent(ldb, v, *parent, name).await?.map(|d| d.ino);
            unlink(ldb, v, *parent, name).await?;
            Ok(match gone {
                Some(ino) => get_inode(ldb, v, ino).await.ok(),
                None => None,
            })
        }
        BatchOp::Rmdir { parent, name } => rmdir(ldb, v, *parent, name).await.map(|()| None),
        BatchOp::Rename {
            old_parent,
            old_name,
            new_parent,
            new_name,
            flags,
        } => {
            if flags & !3 != 0 {
                return errno(EINVAL);
            }
            if flags & 2 != 0 {
                return errno(ENOSYS);
            }
            // the result carries the MOVED inode's attributes (ctime stamped by the rename, size, mtime): the client learns its own new ctime
            let moved = get_dirent(ldb, v, *old_parent, old_name).await?.map(|d| d.ino);
            rename(ldb, v, *old_parent, old_name, *new_parent, new_name, flags & 1 != 0).await?;
            Ok(match moved {
                Some(ino) => get_inode(ldb, v, ino).await.ok(),
                None => None,
            })
        }
        BatchOp::Link {
            ino,
            new_parent,
            new_name,
        } => link(ldb, v, *ino, *new_parent, new_name).await.map(Some),
    }
}

pub struct BatchOutcome {
    pub replayed: bool,
    pub results: Vec<Option<Inode>>,
}
/// Key of the sibling record holding the hash of the operations of the last applied batch of `session` (\u{1} cannot be part of a session id).
fn hash_key(session: &str) -> String {
    format!("{session}\u{1}h")
}
/// 64-bit FNV-1a of the encoded operations (stable across binaries and Rust versions; never 0: 0 means "no hash").
#[must_use]
pub fn ops_hash_of(encoded: &[Vec<u8>]) -> i64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for op in encoded {
        for b in (op.len() as u64).to_le_bytes().iter().chain(op.iter()) {
            h ^= u64::from(*b);
            h = h.wrapping_mul(0x100_0000_01b3);
        }
    }
    let v = i64::from_le_bytes(h.to_le_bytes());
    if v == 0 { 1 } else { v }
}

// ---------------- batch time budget (BLOOMD_BATCH_BUDGET_MS) ----------------
// A batch that is still working when the budget (default 3 s) is spent is abandoned BEFORE the commit is sent: the outcome is KNOWN (nothing applied) and the
// client can split it, instead of a request timeout whose outcome is unknown. Only a timeout inside the commit call stays unknown.
// If opening the transaction alone took longer than the open limit (BLOOMD_BATCH_OPEN_LIMIT_MS) the store is overloaded, not the batch too big: `Overloaded` (retry, do not split).
static BATCH_BUDGET_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static BATCH_OPEN_LIMIT_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1500);
static TEST_BATCH_DELAY_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// The server's async sleep, installed only when a fault-injection delay is configured (core has no runtime dependency of its own).
pub static TEST_SLEEPER: std::sync::OnceLock<fn(u64) -> BoxFut<'static, ()>> = std::sync::OnceLock::new();
static TEST_OPEN_DELAY_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// `budget_ms` 0 = off. `test_batch_delay_ms` / `test_open_delay_ms` are fault-injection knobs for the tests (a sleep after the ops ran / while opening the transaction); never set in a deployment.
pub fn set_batch_budget(budget_ms: u64, open_limit_ms: u64, test_batch_delay_ms: u64, test_open_delay_ms: u64) {
    use std::sync::atomic::Ordering::Relaxed;
    BATCH_BUDGET_MS.store(budget_ms, Relaxed);
    BATCH_OPEN_LIMIT_MS.store(open_limit_ms, Relaxed);
    TEST_BATCH_DELAY_MS.store(test_batch_delay_ms, Relaxed);
    TEST_OPEN_DELAY_MS.store(test_open_delay_ms, Relaxed);
}
#[must_use]
pub fn test_open_delay() -> Option<std::time::Duration> {
    let d = TEST_OPEN_DELAY_MS.load(std::sync::atomic::Ordering::Relaxed);
    (d > 0).then(|| std::time::Duration::from_millis(d))
}
/// The attempt's (start, open time) reaches `batch` through a getter the server installs: a TASK-local read, NOT a thread-local. A thread-local set before the body runs and read at `batch`'s entry is wrong:
/// a Batch body awaits (the quota check) before it calls `batch`, so the task can move to another worker thread and read a mark left there by an attempt long ago. That once reported
/// 'batch too slow: 142,693 ms for 1 ops' on a perfectly fast batch after the process idled: every abandoned or never-read mark made one thread poisonous for the next batch it served.
pub static ATTEMPT_GETTER: std::sync::OnceLock<fn() -> Option<(std::time::Instant, std::time::Duration)>> =
    std::sync::OnceLock::new();
pub fn set_attempt_getter(g: fn() -> Option<(std::time::Instant, std::time::Duration)>) {
    let _ = ATTEMPT_GETTER.set(g);
}
/// Called by the transaction wrapper right after it opened the attempt's transaction, immediately before the operation body runs on the same thread: when the attempt started and how long
/// opening it took. `batch` takes it at its (synchronous) entry.
pub fn mark_attempt(_started: std::time::Instant, _open: std::time::Duration) {} // a no-op with no caller: the server scopes a task-local instead (see ATTEMPT_GETTER)
struct BatchClock {
    t0: std::time::Instant,
    budget_ms: u64,
    total: usize,
    open_ms: u64,
}
impl BatchClock {
    /// Err(BatchSlow) when the budget is spent; `done` ops have run so far.
    fn check(&self, done: usize) -> R<()> {
        if self.budget_ms == 0 {
            return Ok(());
        }
        let el = u64::try_from(self.t0.elapsed().as_millis()).unwrap_or(u64::MAX);
        if el <= self.budget_ms {
            return Ok(());
        }
        let done = done.max(1);
        let fit = ((done as f64) * (self.budget_ms as f64 / el as f64) * 0.8).floor() as usize;
        Err(BloomFsError::BatchSlow {
            fit_ops: fit.clamp(1, self.total.saturating_sub(1).max(1)),
            elapsed_ms: el,
            ops_done: done,
            budget_ms: self.budget_ms,
            open_ms: self.open_ms,
        })
    }
}

/// Runs `ops` in order inside the caller's transaction (one `db.run`): all or nothing. `session` keys the per-session
/// record holding `last_seq`: the last applied seq returns `replayed` without executing, an older one is `Stale`.
/// An op failing with an errno aborts the batch as `BatchOp { index, errno }`; any other error (store, retryable) is passed
/// through untouched so the transaction retry classification keeps working. `fence` is stored, not enforced.
pub async fn batch(
    ldb: &mut impl Store,
    v: &View,
    session: &str,
    seq: u64,
    fence: u64,
    ops: &[BatchOp],
    ops_hash: i64,
) -> R<BatchOutcome> {
    if seq == 0 {
        return Err(BloomFsError::Invalid("batch_seq starts at 1".into()));
    }
    let (t0, open) = ATTEMPT_GETTER
        .get()
        .and_then(|g| g())
        .filter(|(t, _)| t.elapsed() < std::time::Duration::from_secs(30))
        .unwrap_or_else(|| (std::time::Instant::now(), std::time::Duration::ZERO));
    let open_limit = BATCH_OPEN_LIMIT_MS.load(std::sync::atomic::Ordering::Relaxed);
    let clock = BatchClock {
        t0,
        budget_ms: BATCH_BUDGET_MS.load(std::sync::atomic::Ordering::Relaxed),
        total: ops.len(),
        open_ms: u64::try_from(open.as_millis()).unwrap_or(u64::MAX),
    };
    if clock.budget_ms > 0 && open_limit > 0 && open.as_millis() as u64 > open_limit {
        return Err(BloomFsError::Overloaded(format!(
            "opening the transaction took {} ms (limit {open_limit} ms): the store is overloaded, retry later without splitting",
            open.as_millis()
        )));
    }
    let seq = i64::try_from(seq).map_err(|_| BloomFsError::Invalid("batch_seq too large".into()))?;
    let skey = Session::key(session.to_string())?;
    let last = ldb
        .load_record::<Session>(&skey, RecordReadMode::Serializable)
        .await?
        .map_or(0, |s| s.last_seq);
    if seq == last {
        // a resend of the consumed seq must carry the same operations. The hash lives in a sibling Session record of the same type (no schema change): last_seq = hash, fence = the
        // seq it belongs to. No sibling for this seq (a record written before this check existed, or a caller that passes 0): answered replayed without the check.
        if ops_hash != 0 {
            if let Some(h) = ldb
                .load_record::<Session>(&Session::key(hash_key(session))?, RecordReadMode::Serializable)
                .await?
            {
                if h.fence == seq && h.last_seq != ops_hash {
                    return Err(BloomFsError::Stale("batch_seq reuse with different operations".into()));
                }
            }
        }
        return Ok(BatchOutcome {
            replayed: true,
            results: vec![],
        });
    }
    if seq < last {
        return Err(BloomFsError::Stale(format!(
            "batch_seq {seq} is older than the last applied {last}"
        )));
    }
    let tag = |i: usize, e: BloomFsError| match e {
        BloomFsError::Errno(n) => BloomFsError::BatchOp { index: i, errno: n },
        other => other,
    };
    // ceiling for client-chosen inode numbers: the counter only grows, so a snapshot read is enough and conflicts with nobody
    let mut ceiling: Option<i64> = None;
    let results = if batch_merged() && parent_untouched() {
        batch_exec_merged(ldb, v, ops, &mut ceiling, &clock).await?
    } else {
        let mut results = Vec::with_capacity(ops.len());
        for (i, op) in ops.iter().enumerate() {
            results.push(batch_op_naive(ldb, v, op, &mut ceiling).await.map_err(|e| tag(i, e))?);
            clock.check(i + 1)?;
        }
        results
    };
    let delay = TEST_BATCH_DELAY_MS.load(std::sync::atomic::Ordering::Relaxed);
    if delay > 0 {
        if let Some(sleep) = TEST_SLEEPER.get() {
            sleep(delay).await;
        }
    }
    clock.check(ops.len())?; // the last check before the commit is sent
    ldb.store_record(&Session {
        session_id: session.to_string(),
        last_seq: seq,
        fence: i64::try_from(fence).unwrap_or(i64::MAX),
    })
    .await?;
    if ops_hash != 0 {
        ldb.store_record(&Session {
            session_id: hash_key(session),
            last_seq: ops_hash,
            fence: seq,
        })
        .await?;
    }
    Ok(BatchOutcome {
        replayed: false,
        results,
    })
}

// ---------------- merged batch executor (BLOOMD_BATCH_EXEC=merged) ----------------
// The reference semantics of a batch is the naive replay (`batch_op_naive`: every op runs as the plain RPC would). The merged
// executor gives the same results with far fewer sequential round trips, for the ops a tar-like client sends:
//   * a run of Create + Write/SetAttr-on-a-node-created-in-the-run is executed in memory: the new inodes and their chunks are
//     held in an overlay and written once at the end of the run (instead of one read-modify-write per op), and the existence
//     reads (parents, dirents, taken inode numbers) of the whole run are issued in ONE concurrent wave first;
//   * any other op (unlink, rmdir, rename, an op on a pre-existing inode, a create that hits an existing name) is a barrier:
//     the overlay is flushed, then the op runs naively, then a new run starts.
// Only valid while a directory is not rewritten by its children (lazy dir time + constant dir nlink): else the naive replay runs.
static BATCH_MERGED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
pub fn set_batch_merged(on: bool) {
    BATCH_MERGED.store(on, std::sync::atomic::Ordering::Relaxed);
}
#[must_use]
pub fn batch_merged() -> bool {
    BATCH_MERGED.load(std::sync::atomic::Ordering::Relaxed)
}

/// Ops the merged executor ran in its overlay / ran naively as barriers (observability; read by the metrics endpoint).
static MERGED_OPS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static BARRIER_OPS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
#[must_use]
pub fn merged_stats() -> (u64, u64) {
    (
        MERGED_OPS.load(std::sync::atomic::Ordering::Relaxed),
        BARRIER_OPS.load(std::sync::atomic::Ordering::Relaxed),
    )
}
struct MNode {
    ino: Inode,
    chunks: BTreeMap<i64, Vec<u8>>,
}
#[derive(Default)]
struct Seg {
    nodes: std::collections::HashMap<i64, MNode>,
    order: Vec<i64>,
    names: std::collections::HashMap<(i64, String), i64>,
}
/// A dirent the caller writes right away: (parent, name, ino, DT kind, whiteout).
type DirentOp = (i64, String, i64, i64, bool);
struct Pre {
    parents: std::collections::HashMap<i64, Result<Inode, i32>>,
    dirents: std::collections::HashMap<(i64, String), bool>,
    taken: std::collections::HashMap<i64, bool>,
}
enum Step {
    Done(Option<Inode>),
    Barrier,
}

async fn merged_prefetch(ldb: &impl Store, v: &View, ops: &[BatchOp]) -> R<Pre> {
    use std::collections::{BTreeSet, HashSet};
    let (mut created, mut parents, mut dirents, mut taken): (
        HashSet<i64>,
        BTreeSet<i64>,
        BTreeSet<(i64, String)>,
        BTreeSet<i64>,
    ) = Default::default();
    for op in ops {
        if let BatchOp::Create(c) = op {
            if check_name(&c.name).is_ok() && !created.contains(&c.parent) {
                parents.insert(c.parent);
                dirents.insert((c.parent, c.name.clone()));
            }
            taken.insert(c.ino);
            created.insert(c.ino);
        }
        if let BatchOp::Rename {
            new_parent, new_name, ..
        } = op
        {
            if check_name(new_name).is_ok() && !created.contains(new_parent) {
                parents.insert(*new_parent);
                dirents.insert((*new_parent, new_name.clone()));
            }
        }
    }
    let (pr, dr, tr) = futures::future::join3(
        futures::future::join_all(parents.iter().map(|p| async move { (*p, get_inode(ldb, v, *p).await) })),
        futures::future::join_all(
            dirents
                .iter()
                .map(|(p, n)| async move { ((*p, n.clone()), get_dirent(ldb, v, *p, n).await) }),
        ),
        futures::future::join_all(taken.iter().map(|i| async move { (*i, ino_taken(ldb, v, *i).await) })),
    )
    .await;
    let mut pre = Pre {
        parents: Default::default(),
        dirents: Default::default(),
        taken: Default::default(),
    };
    for (p, r) in pr {
        pre.parents.insert(
            p,
            match r {
                Ok(i) => Ok(i),
                Err(BloomFsError::Errno(n)) => Err(n),
                Err(e) => return Err(e),
            },
        );
    }
    for (k, r) in dr {
        pre.dirents.insert(k, r?.is_some());
    }
    for (i, r) in tr {
        pre.taken.insert(i, r?);
    }
    Ok(pre)
}

fn mem_write_inode(n: &mut MNode, offset: u64, append: bool, data: &[u8]) -> R<()> {
    if is_dir(&n.ino) {
        return errno(EISDIR);
    }
    if !is_reg(&n.ino) {
        return errno(EINVAL);
    }
    if data.len() > (1 << 20) {
        return errno(EFBIG);
    }
    let offset = if append { n.ino.size.max(0) as u64 } else { offset };
    if append && data.is_empty() {
        return Ok(());
    } // an empty append is a no-op (no time change), as write_inode_at
    if !data.is_empty() {
        let ck = chunk() as u64;
        let end = extent_end(offset, data.len())?;
        let (first, last) = ((offset / ck) as i64, ((end - 1) / ck) as i64);
        let fresh = first as u64 * ck >= n.ino.size as u64; // same copy-up rule as write_inode
        for idx in first..=last {
            let cs = idx as u64 * ck;
            let (from, to) = (offset.max(cs), end.min(cs + ck));
            let mut buf = if fresh {
                Vec::new()
            } else {
                n.chunks.remove(&idx).unwrap_or_default()
            };
            let need = (to - cs) as usize;
            if buf.len() < need {
                buf.resize(need, 0);
            }
            buf[(from - cs) as usize..(to - cs) as usize]
                .copy_from_slice(&data[(from - offset) as usize..(to - offset) as usize]);
            n.chunks.insert(idx, buf);
        }
        if end as i64 > n.ino.size {
            n.ino.size = end as i64;
        }
    }
    let t = now_ns();
    n.ino.mtime_ns = t;
    n.ino.ctime_ns = t;
    Ok(())
}
fn mem_write_split(n: &mut MNode, offset: u64, append: bool, data: &[u8]) -> R<()> {
    const MAX_WRITE: usize = 1 << 20;
    if append {
        if data.is_empty() {
            return mem_write_inode(n, 0, true, data);
        }
        for part in data.chunks(MAX_WRITE) {
            mem_write_inode(n, 0, true, part)?;
        }
        return Ok(());
    }
    if data.len() <= MAX_WRITE {
        return mem_write_inode(n, offset, false, data);
    }
    let mut off = offset;
    for part in data.chunks(MAX_WRITE) {
        mem_write_inode(n, off, false, part)?;
        off += part.len() as u64;
    }
    Ok(())
}
fn mem_setattr(n: &mut MNode, a: &SetAttr) -> R<()> {
    if a.mask & 1 != 0 {
        n.ino.mode = (n.ino.mode & S_IFMT) | i64::from(a.mode & 0o7777);
    }
    if a.mask & 2 != 0 {
        n.ino.uid = a.uid.into();
    }
    if a.mask & 4 != 0 {
        n.ino.gid = a.gid.into();
    }
    if a.mask & 8 != 0 {
        if is_dir(&n.ino) {
            return errno(EISDIR);
        }
        if !is_reg(&n.ino) {
            return errno(EINVAL);
        }
        if a.size > MAX_FILE_SIZE {
            return errno(EFBIG);
        }
        let new = a.size as i64;
        if new < n.ino.size {
            let ck = chunk() as u64;
            let keep_idx = (new as u64 / ck) as i64;
            let rem = (new as u64 % ck) as usize;
            let last_old = ((n.ino.size as u64 - 1) / ck) as i64;
            let idxs: Vec<i64> = n.chunks.range(keep_idx..=last_old).map(|(k, _)| *k).collect();
            for idx in idxs {
                if idx > keep_idx || (idx == keep_idx && rem == 0) {
                    n.chunks.insert(idx, Vec::new());
                } else if idx == keep_idx
                    && let Some(c) = n.chunks.get_mut(&idx)
                    && c.len() > rem
                {
                    c.truncate(rem);
                }
            }
        }
        n.ino.size = new;
        n.ino.mtime_ns = now_ns();
    }
    if a.mask & 16 != 0 {
        n.ino.atime_ns = a.atime_ns;
    }
    if a.mask & 32 != 0 {
        n.ino.mtime_ns = a.mtime_ns;
    }
    let now = now_ns();
    if a.mask & 64 != 0 {
        n.ino.atime_ns = now;
    }
    if a.mask & 128 != 0 {
        n.ino.mtime_ns = now;
    }
    n.ino.ctime_ns = now;
    Ok(())
}

async fn merged_step(
    ldb: &impl Store,
    v: &View,
    op: &BatchOp,
    seg: &mut Seg,
    pre: &Pre,
    ceiling: &mut Option<i64>,
) -> R<(Step, Vec<DirentOp>)> {
    match op {
        BatchOp::Create(c) => {
            let ceil = ino_ceiling(ldb, ceiling).await?;
            let mode = batch_create_checks(c, ceil)?;
            check_name(&c.name)?;
            if let Some(n) = seg.nodes.get(&c.parent) {
                live_parent(&n.ino)?;
            } else {
                match pre.parents.get(&c.parent) {
                    Some(Ok(p)) => live_parent(p)?,
                    Some(Err(e)) => return errno(*e),
                    None => return errno(EIO),
                }
            }
            let key = (c.parent, c.name.clone());
            let exists = seg.names.contains_key(&key)
                || (!seg.nodes.contains_key(&c.parent) && pre.dirents.get(&key).copied().unwrap_or(false));
            if exists {
                if !c.excl && mode & S_IFMT == S_IFREG {
                    return Ok((Step::Barrier, vec![]));
                }
                return errno(EEXIST);
            }
            if seg.nodes.contains_key(&c.ino) || pre.taken.get(&c.ino).copied().unwrap_or(false) {
                return errno(EEXIST);
            }
            let symlink = if mode & S_IFMT == S_IFLNK {
                c.symlink.clone()
            } else {
                String::new()
            };
            let perm = (mode & S_IFMT) | (mode & 0o7777);
            let mut m = MNode {
                ino: mk_inode(
                    v,
                    c.ino,
                    perm,
                    c.uid.into(),
                    c.gid.into(),
                    symlink,
                    (c.atime_ns, c.mtime_ns),
                    i64::from(c.rdev),
                ),
                chunks: BTreeMap::new(),
            };
            if mode & S_IFMT == S_IFREG && !c.data.is_empty() {
                mem_write_split(&mut m, 0, false, &c.data)?;
                if let Some(t) = c.mtime_ns {
                    m.ino.mtime_ns = t;
                }
                if let Some(t) = c.atime_ns {
                    m.ino.atime_ns = t;
                }
            }
            seg.names.insert(key, c.ino);
            let r = m.ino.clone();
            seg.order.push(c.ino);
            seg.nodes.insert(c.ino, m);
            Ok((
                Step::Done(Some(r)),
                vec![(c.parent, c.name.clone(), c.ino, kind_of(perm), false)],
            ))
        }
        BatchOp::Write {
            ino,
            offset,
            data,
            append,
        } => {
            let n = seg.nodes.get_mut(ino).ok_or(BloomFsError::Errno(EIO))?;
            mem_write_split(n, *offset, *append, data)?;
            Ok((Step::Done(Some(n.ino.clone())), vec![]))
        }
        BatchOp::SetAttr { ino, attr } => {
            let n = seg.nodes.get_mut(ino).ok_or(BloomFsError::Errno(EIO))?;
            mem_setattr(n, attr)?;
            Ok((Step::Done(Some(n.ino.clone())), vec![]))
        }
        // rename of a node created in this run to a FREE name: moved in the overlay (the same two dirent writes as the plain rename, no reads); a replace, an
        // existing target or anything the overlay does not know is a barrier and the naive rename decides
        BatchOp::Rename {
            old_parent,
            old_name,
            new_parent,
            new_name,
            flags,
        } => {
            if flags & !3 != 0 {
                return errno(EINVAL);
            }
            if flags & 2 != 0 {
                return errno(ENOSYS);
            }
            check_name(old_name)?;
            check_name(new_name)?;
            let (okey, nkey) = ((*old_parent, old_name.clone()), (*new_parent, new_name.clone()));
            let Some(&sino) = seg.names.get(&okey) else {
                return Ok((Step::Barrier, vec![]));
            };
            if okey == nkey {
                return Ok((Step::Done(None), vec![]));
            }
            if let Some(n) = seg.nodes.get(new_parent) {
                live_parent(&n.ino)?;
            } else {
                match pre.parents.get(new_parent) {
                    Some(Ok(p)) => live_parent(p)?,
                    Some(Err(e)) => return errno(*e),
                    None => return Ok((Step::Barrier, vec![])),
                }
            }
            let (mode, is_d) = {
                let n = &seg.nodes[&sino].ino;
                (n.mode, is_dir(n))
            };
            if is_d && *new_parent == sino {
                return errno(EINVAL);
            }
            let dst_known = seg.nodes.contains_key(new_parent) || pre.dirents.contains_key(&nkey);
            if !dst_known {
                return Ok((Step::Barrier, vec![]));
            }
            let dst_exists = seg.names.contains_key(&nkey)
                || (!seg.nodes.contains_key(new_parent) && pre.dirents.get(&nkey).copied().unwrap_or(false));
            if dst_exists {
                return Ok((Step::Barrier, vec![]));
            }
            seg.names.remove(&okey);
            seg.names.insert(nkey, sino);
            if let Some(n) = seg.nodes.get_mut(&sino) {
                n.ino.ctime_ns = now_ns();
            }
            let kind = kind_of(mode);
            Ok((
                Step::Done(None),
                vec![
                    (*old_parent, old_name.clone(), sino, kind, true),
                    (*new_parent, new_name.clone(), sino, kind, false),
                ],
            ))
        }
        _ => errno(EIO),
    }
}

async fn merged_flush(ldb: &mut impl Store, v: &View, seg: &mut Seg) -> R<()> {
    for ino in std::mem::take(&mut seg.order) {
        if let Some(n) = seg.nodes.remove(&ino) {
            put_inode(ldb, v, &n.ino).await?;
            for (idx, data) in n.chunks {
                put_chunk(ldb, v, ino, idx, data).await?;
            }
        }
    }
    Ok(())
}

async fn batch_exec_merged(
    ldb: &mut impl Store,
    v: &View,
    ops: &[BatchOp],
    ceiling: &mut Option<i64>,
    clock: &BatchClock,
) -> R<Vec<Option<Inode>>> {
    let tag = |i: usize, e: BloomFsError| match e {
        BloomFsError::Errno(n) => BloomFsError::BatchOp { index: i, errno: n },
        other => other,
    };
    let mut results: Vec<Option<Inode>> = Vec::with_capacity(ops.len());
    let mut i = 0;
    while i < ops.len() {
        clock.check(i)?;
        // the mergeable run starting at i: creates, and writes/setattrs on inodes created earlier in the run
        let mut created = std::collections::HashSet::new();
        let mut named: std::collections::HashSet<(i64, String)> = std::collections::HashSet::new();
        let mut j = i;
        while j < ops.len() {
            let ok = match &ops[j] {
                BatchOp::Create(c) => {
                    created.insert(c.ino);
                    named.insert((c.parent, c.name.clone()));
                    true
                }
                BatchOp::Rename {
                    old_parent,
                    old_name,
                    new_parent,
                    new_name,
                    ..
                } if named.contains(&(*old_parent, old_name.clone())) => {
                    named.remove(&(*old_parent, old_name.clone()));
                    named.insert((*new_parent, new_name.clone()));
                    true
                }
                BatchOp::Write { ino, .. } | BatchOp::SetAttr { ino, .. } => created.contains(ino),
                _ => false,
            };
            if !ok {
                break;
            }
            j += 1;
        }
        if j == i {
            BARRIER_OPS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            results.push(batch_op_naive(ldb, v, &ops[i], ceiling).await.map_err(|e| tag(i, e))?);
            i += 1;
            continue;
        }
        let pre = merged_prefetch(ldb, v, &ops[i..j]).await?;
        let mut seg = Seg::default();
        let (mut k, mut barrier) = (i, false);
        while k < j {
            if (k - i) % 64 == 63 {
                clock.check(k)?;
            }
            let (step, dirent) = merged_step(&*ldb, v, &ops[k], &mut seg, &pre, ceiling)
                .await
                .map_err(|e| tag(k, e))?;
            match step {
                Step::Done(r) => {
                    MERGED_OPS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    for (parent, name, ino, kind, wh) in dirent {
                        put_dirent(ldb, v, parent, &name, ino, kind, wh).await?;
                    }
                    results.push(r);
                    k += 1;
                }
                Step::Barrier => {
                    barrier = true;
                    break;
                }
            }
        }
        merged_flush(ldb, v, &mut seg).await?;
        i = k;
        if barrier {
            BARRIER_OPS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            results.push(batch_op_naive(ldb, v, &ops[k], ceiling).await.map_err(|e| tag(k, e))?);
            i = k + 1;
        }
    }
    Ok(results)
}

// ---------------- orphan sweeper ----------------
/// One orphan found by `orphan_page`.
#[derive(Clone, Debug)]
pub struct OrphanRef {
    pub layer: i64,
    pub ino: i64,
    pub since_ns: i64,
    pub size: i64,
}
/// One page of orphans: the expired candidates, the next cursor, and the `(count, bytes)` of ALL rows scanned (expired or not).
pub struct OrphanPage {
    pub cands: Vec<OrphanRef>,
    pub next: Option<(i64, i64)>,
    pub count: i64,
    pub bytes: i64,
}

/// A page of `Orphan` records after `after` (a `(layer, ino)` cursor, exclusive), at most `limit` rows scanned. Returns those with
/// `since_ns <= cutoff_ns` and the cursor of the next page (`None` at the end). Meant for a read-only transaction: nothing is written,
/// so it never conflicts, and memory is bounded by `limit`.
pub async fn orphan_page(ldb: &impl Store, after: Option<(i64, i64)>, cutoff_ns: i64, limit: usize) -> R<OrphanPage> {
    let start = after.map_or(RawScanStartKey::Beginning, |(l, i)| {
        RawScanStartKey::From(vec![ElementOwned::Int(l), ElementOwned::Int(i + 1)])
    });
    let rows = ldb
        .scan_raw_records::<Orphan>(&start, &RawScanEndKey::End, ScanLimit::Count(limit))
        .await?;
    let next = if rows.len() >= limit {
        rows.last().map(|r| (r.layer, r.ino))
    } else {
        None
    };
    let (count, bytes) = (
        i64::try_from(rows.len()).unwrap_or(0),
        rows.iter().map(|r| r.size).sum(),
    );
    let cands = rows
        .into_iter()
        .filter(|r| r.since_ns <= cutoff_ns)
        .map(|r| OrphanRef {
            layer: r.layer,
            ino: r.ino,
            since_ns: r.since_ns,
            size: r.size,
        })
        .collect();
    Ok(OrphanPage {
        cands,
        next,
        count,
        bytes,
    })
}

/// Delete one expired orphan in its own transaction: re-checks the record (serializable), removes the chunks and tombs the inode in the
/// layer that holds it, then the `Orphan` record. A frozen layer (a commit) is immutable: only the bookkeeping record goes, the
/// invisible inode stays in the commit. `Done(size)` when removed, `Partial` when a slice of its chunks went and more remain (call again), `Gone` when it vanished or is no longer expired.
const REAP_SLICE_CHUNKS: usize = 1000;
const BIG_FILE_BYTES: i64 = 32 << 20;
/// Outcome of one `orphan_reap` transaction.
pub enum Reap {
    Gone,
    Partial,
    Done(i64),
}
pub async fn orphan_reap(ldb: &mut impl Store, vol: &str, o: &OrphanRef, cutoff_ns: i64) -> R<Reap> {
    let Some(rec) = ldb
        .load_record::<Orphan>(&Orphan::key(o.layer, o.ino)?, RecordReadMode::Serializable)
        .await?
    else {
        return Ok(Reap::Gone);
    };
    if rec.since_ns > cutoff_ns {
        return Ok(Reap::Gone);
    }
    let frozen = ldb
        .load_record::<Layer>(&Layer::key(o.layer)?, RecordReadMode::Serializable)
        .await?
        .map_or(true, |l| l.frozen);
    if !frozen {
        let v = View {
            stack: vec![o.layer],
            vol: vol.to_string(),
            locked: false,
            read_only: false,
        };
        // a big file goes over several transactions (one slice each, the record stays until the last one), never one huge transaction
        if !delete_top_chunks_slice(ldb, &v, o.ino, REAP_SLICE_CHUNKS).await? {
            return Ok(Reap::Partial);
        }
        tomb_inode(ldb, &v, o.ino).await?;
    }
    ldb.delete_record(&rec).await?;
    Ok(Reap::Done(rec.size))
}

#[cfg(test)]
mod hash_tests {
    use super::ops_hash_of;

    #[test]
    fn op_list_hash_is_stable_nonzero_and_order_sensitive() {
        let a = vec![b"create p0".to_vec(), b"create p1".to_vec()];
        assert_eq!(ops_hash_of(&a), ops_hash_of(&a.clone()), "same list, same hash");
        assert_ne!(ops_hash_of(&a), 0);
        assert_ne!(
            ops_hash_of(&a),
            ops_hash_of(&[a[1].clone(), a[0].clone()]),
            "order matters"
        );
        assert_ne!(ops_hash_of(&a), ops_hash_of(&a[..1]), "a shorter list differs");
        // lengths are hashed: ["ab","c"] and ["a","bc"] must differ
        assert_ne!(
            ops_hash_of(&[b"ab".to_vec(), b"c".to_vec()]),
            ops_hash_of(&[b"a".to_vec(), b"bc".to_vec()])
        );
        // the value is part of the stored format of the sibling record: pin it (FNV-1a 64 over len(le64) + bytes)
        assert_eq!(
            ops_hash_of(&[]),
            i64::from_le_bytes(0xcbf2_9ce4_8422_2325u64.to_le_bytes())
        );
    }
}

// ---- deletion reserve -------------------------------------------------------------------------------------------------------------------------------------------
// If EVERY write-class operation were refused once the committed usage reached the volume's limit (an unlink included: it stores an Orphan record and the inode), a last
// small write could leave the usage just above the limit and a full volume could not be emptied. So the operator's quota L (the catalog limit) stays the limit, and
// every operation that ADDS bytes (Write, WriteBlocks, Create, Mkdir, Symlink, Mknod, Link, the matching Batch ops) is refused here when it would end the transaction above
// `L - reserve`, with the same EDQUOT status, so the committed usage stays under the nominal quota and unlink / rmdir / rename / truncate-down keep the reserve.
static QUOTA_RESERVE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(8 << 20);
/// `BLOOMD_QUOTA_RESERVE_BYTES` (default 8 MiB, 0 = off): bytes of every volume's limit kept for deletions. Capped at an eighth of the limit.
pub fn set_quota_reserve(bytes: u64) {
    QUOTA_RESERVE.store(bytes, std::sync::atomic::Ordering::Relaxed);
}
/// The deletion reserve in force (see [`set_quota_reserve`]).
pub fn quota_reserve() -> u64 {
    QUOTA_RESERVE.load(std::sync::atomic::Ordering::Relaxed)
}
/// The usage at the start of an adding transaction and the nominal quota (`None`: no limit, or the reserve is off).
pub struct QuotaMark {
    used: i64,
    nominal: Option<u64>,
    limit: Option<u64>,
    vol: String,
}
/// The nominal quota for a volume limit: the limit minus the reserve (the reserve never exceeds an eighth of the limit).
#[must_use]
pub fn nominal_quota(limit: u64, reserve: u64) -> u64 {
    limit - reserve.min(limit / 8)
}
/// External bytes of the volume (sum over its layers of the `chunk_ext_bytes` index): pointer chunks count their object bytes against the quota. 0 for a volume below
/// model generation 2 (no pointer row can exist there, no read is issued).
pub async fn ext_bytes(ldb: &impl Store) -> R<i64> {
    if ldb
        .stored_data_generation()
        .map_or(true, |g| g.0 < crate::model::CHUNKS_GENERATION)
    {
        return Ok(0);
    }
    let rows = match ldb
        .scan_index(
            &crate::model::chunk_ext_index(),
            &TupleRange::new_empty(),
            ScanLimit::Unbounded,
            ScanProperty::Forward,
            RecordReadMode::Snapshot,
        )
        .await
    {
        Err(bloom_fs_store::RecordError::CannotFindIndex(_)) => Vec::new(),
        other => other?,
    };
    Ok(rows
        .iter()
        .filter_map(|r| <[u8; 8]>::try_from(r.value.as_slice()).ok())
        .map(i64::from_le_bytes)
        .sum())
}
/// Receives (volume, usage, limit) at every quota read of an adding transaction: the server publishes the gauges and the 80 % / 95 % warnings from it.
/// Called with the volume when `quota_end` refuses a transaction (EDQUOT).
pub static QUOTA_REFUSED_HOOK: std::sync::OnceLock<Box<dyn Fn(&str) + Send + Sync>> = std::sync::OnceLock::new();
pub static QUOTA_HOOK: std::sync::OnceLock<Box<dyn Fn(&str, u64, u64) + Send + Sync>> = std::sync::OnceLock::new();
/// `quota_begin` that also reports the observation of `vol` to the hook.
pub async fn quota_begin_v(ldb: &impl Store, vol: &str) -> R<QuotaMark> {
    let mut m = quota_begin(ldb).await?;
    m.vol = vol.to_string();
    if let (Some(h), Some(l)) = (QUOTA_HOOK.get(), m.limit) {
        h(vol, u64::try_from(m.used).unwrap_or(0), l);
    }
    Ok(m)
}
pub async fn quota_begin(ldb: &impl Store) -> R<QuotaMark> {
    let reserve = QUOTA_RESERVE.load(std::sync::atomic::Ordering::Relaxed);
    if reserve == 0 {
        return Ok(QuotaMark {
            used: 0,
            nominal: None,
            limit: None,
            vol: String::new(),
        });
    }
    // the limit and the usage are read concurrently (one round trip)
    let (limit, stats, ext) = futures::future::join3(
        ldb.record_storage_quota(),
        ldb.record_global_statistics(),
        ext_bytes(ldb),
    )
    .await;
    let Some(limit) = limit? else {
        return Ok(QuotaMark {
            used: 0,
            nominal: None,
            limit: None,
            vol: String::new(),
        });
    };
    Ok(QuotaMark {
        used: stats?.storage + ext?,
        nominal: Some(nominal_quota(limit, reserve)),
        limit: Some(limit),
        vol: String::new(),
    })
}
/// Refuses (EDQUOT, nothing applied: the transaction aborts) when this transaction grew the usage and ends above the nominal quota. A transaction that does not grow it
/// (an overwrite of the same size, a shrink) always passes. `growth_bound` is an upper bound of the bytes this transaction can add: when the usage at the start plus that bound
/// stays under the nominal quota, the transaction cannot cross it and the second read is skipped (the common case, far from the limit).
/// (usage, nominal quota) of the volume, `None` when there is no limit. PrepareUpload's pre-check; an estimate, nothing is reserved.
pub async fn quota_usage(ldb: &impl Store) -> R<Option<(u64, u64)>> {
    let m = quota_begin(ldb).await?;
    Ok(m.nominal.map(|n| (u64::try_from(m.used).unwrap_or(0), n)))
}
pub async fn quota_end(ldb: &impl Store, m: &QuotaMark, growth_bound: u64) -> R<()> {
    let Some(nominal) = m.nominal else { return Ok(()) };
    if u64::try_from(m.used).unwrap_or(0).saturating_add(growth_bound) <= nominal {
        return Ok(());
    }
    let after = ldb.record_global_statistics().await?.storage + ext_bytes(ldb).await?;
    if after > m.used && u64::try_from(after).unwrap_or(0) > nominal {
        if let Some(h) = QUOTA_REFUSED_HOOK.get() {
            h(&m.vol);
        }
        return Err(BloomFsError::from(bloom_fs_store::RecordError::QuotaExceeded {
            consumed: u64::try_from(after).unwrap_or(0),
            limit: nominal,
        }));
    }
    Ok(())
}
/// Upper bound of the bytes a data write of `len` bytes adds (records, keys and the inode rewrite included).
#[must_use]
pub fn growth_bound(len: usize) -> u64 {
    len as u64 + (len as u64 / 30_000 + 1) * 512 + (64 << 10)
}
/// The same for a batch: its data, names and symlink targets plus a kilobyte per op.
#[must_use]
pub fn batch_growth_bound(ops: &[BatchOp]) -> u64 {
    ops.iter()
        .map(|o| match o {
            BatchOp::Create(c) => (c.data.len() + c.symlink.len() + c.name.len()) as u64 + 1024,
            BatchOp::Write { data, .. } => growth_bound(data.len()),
            _ => 1024,
        })
        .sum::<u64>()
        + (64 << 10)
}
/// A batch needs the guard only when it can add bytes.
#[must_use]
pub fn batch_adds_bytes(ops: &[BatchOp]) -> bool {
    ops.iter()
        .any(|o| matches!(o, BatchOp::Create(_) | BatchOp::Write { .. } | BatchOp::Link { .. }))
}

#[cfg(test)]
mod chunk_cmp_tests {
    use super::{ChunkCmp, chunk_cmp};
    use crate::model::{Chunk, ObjRef};
    fn ptr(sha: u8, off: i32, len: i32, crc: i32) -> Chunk {
        Chunk::pointer(
            1,
            2,
            0,
            ObjRef {
                sha256: vec![sha; 32],
                obj_len: 960_000,
                off,
                len,
                crc32c: crc,
            },
        )
    }
    #[test]
    fn rows_decide_without_bytes_when_they_can() {
        assert_eq!(chunk_cmp(None, None), ChunkCmp::Eq);
        assert_eq!(
            chunk_cmp(Some(&Chunk::inline(1, 2, 0, vec![])), None),
            ChunkCmp::Eq,
            "an empty inline row is a hole"
        );
        assert_eq!(
            chunk_cmp(Some(&ptr(1, 0, 30_000, 5)), Some(&ptr(1, 0, 30_000, 5))),
            ChunkCmp::Eq,
            "same slice of the same object"
        );
        assert_eq!(
            chunk_cmp(Some(&ptr(1, 0, 30_000, 5)), Some(&ptr(2, 90_000, 30_000, 6))),
            ChunkCmp::Ne,
            "different CRC32C: different bytes"
        );
        assert_eq!(
            chunk_cmp(Some(&ptr(1, 0, 30_000, 5)), Some(&ptr(2, 0, 30_000, 5))),
            ChunkCmp::Maybe,
            "another object, same length and CRC: the bytes decide"
        );
        assert_eq!(
            chunk_cmp(Some(&ptr(1, 0, 30_000, 5)), Some(&ptr(2, 0, 29_000, 5))),
            ChunkCmp::Ne
        );
        assert_eq!(
            chunk_cmp(
                Some(&Chunk::inline(1, 2, 0, vec![1, 2])),
                Some(&Chunk::inline(1, 2, 0, vec![1, 2]))
            ),
            ChunkCmp::Eq
        );
        assert_eq!(
            chunk_cmp(
                Some(&Chunk::inline(1, 2, 0, vec![1, 2])),
                Some(&Chunk::inline(1, 2, 0, vec![1, 3]))
            ),
            ChunkCmp::Ne
        );
        assert_eq!(
            chunk_cmp(
                Some(&Chunk::inline(1, 2, 0, vec![1, 2])),
                Some(&Chunk::inline(1, 2, 0, vec![1]))
            ),
            ChunkCmp::Maybe,
            "a short row is padded with zeros: compare padded"
        );
        let data = vec![7u8; 10];
        let good = crate::chunkstore::crc32c(&data) as i32;
        assert_eq!(
            chunk_cmp(
                Some(&Chunk::inline(1, 2, 0, data.clone())),
                Some(&ptr(1, 0, 10, good ^ 1))
            ),
            ChunkCmp::Ne,
            "inline bytes against a pointer with another CRC32C: different, no GET"
        );
        assert_eq!(
            chunk_cmp(
                Some(&ptr(1, 0, 10, good ^ 1)),
                Some(&Chunk::inline(1, 2, 0, data.clone()))
            ),
            ChunkCmp::Ne
        );
        assert_eq!(
            chunk_cmp(Some(&Chunk::inline(1, 2, 0, data.clone())), Some(&ptr(1, 0, 10, good))),
            ChunkCmp::Maybe,
            "same length and CRC: only the bytes can say"
        );
        assert_eq!(
            chunk_cmp(Some(&Chunk::inline(1, 2, 0, data)), Some(&ptr(1, 0, 11, good))),
            ChunkCmp::Maybe,
            "another length: zero padding may make them equal"
        );
        assert_eq!(
            chunk_cmp(Some(&ptr(1, 0, 10, 3)), None),
            ChunkCmp::Maybe,
            "a hole against bytes: zeros are bytes"
        );
    }
}
#[cfg(test)]
mod quota_reserve_tests {
    use super::nominal_quota;
    #[test]
    fn the_reserve_is_capped_at_an_eighth_of_the_limit() {
        assert_eq!(nominal_quota(2 << 30, 8 << 20), (2 << 30) - (8 << 20));
        assert_eq!(
            nominal_quota(4 << 20, 8 << 20),
            (4 << 20) - (512 << 10),
            "a 4 MiB volume keeps 512 KiB"
        );
        assert_eq!(nominal_quota(1000, 0), 1000);
        assert_eq!(nominal_quota(0, 8 << 20), 0);
    }
    #[test]
    fn the_growth_bound_covers_the_data_and_its_record_overhead() {
        assert!(
            super::growth_bound(990_000) > 990_000 + 33 * 400,
            "33 chunks of a 990,000 B block"
        );
        assert!(super::growth_bound(0) >= 64 << 10);
    }
}

#[cfg(test)]
mod tag_tests {
    use super::tag_name_ok;
    #[test]
    fn tag_names_share_the_branch_rules_and_refuse_main_and_commit_refs() {
        for ok in ["v1", "v1.0", "release-2026_11", "A", "x".repeat(64).as_str()] {
            assert!(tag_name_ok(ok), "{ok}");
        }
        for bad in [
            "",
            "main",
            "c7",
            "c123",
            ".hidden",
            "a#b",
            "a/b",
            "a b",
            &"x".repeat(65),
        ] {
            assert!(!tag_name_ok(bad), "{bad:?}");
        }
        assert!(tag_name_ok("c"), "a bare c is not a commit ref");
        assert!(tag_name_ok("c7a"), "c7a is not all digits");
    }
}

// ---------------------------------------------------------------- extended attributes (BLOOMD_XATTR=1)
// Storage: one `Xattr{layer, ino, name, value, deleted}` row per xattr per layer; the first row for (ino, name) down the layer stack wins, `deleted` hides the name from lower layers. Inode copy-up does not
// copy them. Off (default): every call answers ENOTSUP. Names: `user.*` (regular files and directories only) and `trusted.*` (uid 0 only); anything else ENOTSUP.
static XATTR_ON: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
pub fn set_xattr_enabled(on: bool) {
    XATTR_ON.store(on, std::sync::atomic::Ordering::Relaxed);
}
#[must_use]
pub fn xattr_enabled() -> bool {
    XATTR_ON.load(std::sync::atomic::Ordering::Relaxed)
}
pub const XATTR_NAME_MAX: usize = 255;
pub const XATTR_VALUE_MAX: usize = 65_536;
pub const XATTR_COUNT_MAX: usize = 128;
pub const XATTR_TOTAL_MAX: usize = 262_144;
pub const XATTR_CREATE: u32 = 1;
pub const XATTR_REPLACE: u32 = 2;
fn xattr_on() -> R<()> {
    if xattr_enabled() { Ok(()) } else { errno(ENOTSUP) }
}
/// The namespace of `name`: Ok(true) = `trusted.`, Ok(false) = `user.`; empty or too long names and every other namespace are refused.
fn xattr_ns(name: &str) -> R<bool> {
    if name.is_empty() {
        return errno(EINVAL);
    }
    if name.len() > XATTR_NAME_MAX {
        return errno(ERANGE);
    }
    if let Some(r) = name.strip_prefix("user.") {
        if r.is_empty() {
            return errno(EINVAL);
        }
        return Ok(false);
    }
    if let Some(r) = name.strip_prefix("trusted.") {
        if r.is_empty() {
            return errno(EINVAL);
        }
        return Ok(true);
    }
    errno(ENOTSUP)
}
/// Linux's rules: `trusted.*` needs root (reads answer ENODATA, writes EPERM); `user.*` lives on regular files and directories only (other types: reads ENODATA, writes EPERM).
fn xattr_perm(i: &Inode, trusted: bool, uid: i64, write: bool) -> R<()> {
    let denied = if trusted { uid != 0 } else { !(is_reg(i) || is_dir(i)) };
    if denied {
        return if write { errno(EPERM) } else { errno(ENODATA) };
    }
    Ok(())
}
/// The rows of `ino` per layer, top first, over the layers that may hold any (the head is always read; a frozen layer whose summary says "no xattrs of this inode" is skipped).
async fn xattr_layer_rows(ldb: &impl Store, v: &View, ino: i64) -> R<Vec<Vec<Xattr>>> {
    let layers = crate::layersum::layers_to_read(v, &crate::layersum::Probe::Xino(ino), crate::layersum::KIND_XATTR);
    let futs = layers.iter().map(|l| {
        let l = *l;
        async move {
            let (start, end) = (
                RawScanStartKey::From(vec![ElementOwned::Int(l), ElementOwned::Int(ino)]),
                RawScanEndKey::KeyPrefix(vec![ElementOwned::Int(l), ElementOwned::Int(ino)]),
            );
            Ok::<_, BloomFsError>(
                ldb.scan_raw_records::<Xattr>(&start, &end, ScanLimit::Count(XATTR_COUNT_MAX * 4))
                    .await?,
            )
        }
    });
    futures::future::join_all(futs).await.into_iter().collect()
}
/// name -> value of the live xattrs of `ino` in the view (first row down the stack wins, a `deleted` row hides the name).
pub async fn effective_xattrs(ldb: &impl Store, v: &View, ino: i64) -> R<BTreeMap<String, Vec<u8>>> {
    let (mut seen, mut out) = (BTreeSet::new(), BTreeMap::new());
    for rows in xattr_layer_rows(ldb, v, ino).await? {
        for r in rows {
            if seen.insert(r.name.clone()) && !r.deleted {
                out.insert(r.name, r.value);
            }
        }
    }
    Ok(out)
}
pub async fn get_xattr(ldb: &impl Store, v: &View, ino: i64, name: &str, uid: i64) -> R<Vec<u8>> {
    xattr_on()?;
    let trusted = xattr_ns(name)?;
    let i = get_inode(ldb, v, ino).await?;
    xattr_perm(&i, trusted, uid, false)?;
    let layers = crate::layersum::layers_to_read(v, &crate::layersum::Probe::Xino(ino), crate::layersum::KIND_XATTR);
    let gets = layers.iter().map(|l| {
        let l = *l;
        async move {
            Ok::<_, BloomFsError>(
                ldb.load_record::<Xattr>(&Xattr::key(l, ino, name.to_string())?, RecordReadMode::Serializable)
                    .await?,
            )
        }
    });
    for r in futures::future::join_all(gets).await {
        if let Some(x) = r? {
            return if x.deleted { errno(ENODATA) } else { Ok(x.value) };
        }
    }
    errno(ENODATA)
}
pub async fn set_xattr(
    ldb: &mut impl Store,
    v: &View,
    ino: i64,
    name: &str,
    value: &[u8],
    flags: u32,
    uid: i64,
) -> R<()> {
    xattr_on()?;
    if flags & !(XATTR_CREATE | XATTR_REPLACE) != 0 || flags == (XATTR_CREATE | XATTR_REPLACE) {
        return errno(EINVAL);
    }
    let trusted = xattr_ns(name)?;
    if value.len() > XATTR_VALUE_MAX {
        return errno(E2BIG);
    }
    let i = get_inode(ldb, v, ino).await?;
    xattr_perm(&i, trusted, uid, true)?;
    let cur = effective_xattrs(ldb, v, ino).await?;
    let exists = cur.contains_key(name);
    if flags & XATTR_CREATE != 0 && exists {
        return errno(EEXIST);
    }
    if flags & XATTR_REPLACE != 0 && !exists {
        return errno(ENODATA);
    }
    let others: usize = cur
        .iter()
        .filter(|(k, _)| k.as_str() != name)
        .map(|(k, x)| k.len() + x.len())
        .sum();
    if cur.len() + usize::from(!exists) > XATTR_COUNT_MAX || others + name.len() + value.len() > XATTR_TOTAL_MAX {
        return errno(ENOSPC);
    }
    ldb.store_record(&Xattr {
        layer: v.top(),
        ino,
        name: name.to_string(),
        value: value.to_vec(),
        deleted: false,
    })
    .await?;
    Ok(())
}
pub async fn remove_xattr(ldb: &mut impl Store, v: &View, ino: i64, name: &str, uid: i64) -> R<()> {
    xattr_on()?;
    let trusted = xattr_ns(name)?;
    let i = get_inode(ldb, v, ino).await?;
    xattr_perm(&i, trusted, uid, true)?;
    let rows = xattr_layer_rows(ldb, v, ino).await?; // rows[0] = the head layer
    let first = rows.iter().flatten().find(|r| r.name == name);
    if !first.is_some_and(|r| !r.deleted) {
        return errno(ENODATA);
    }
    // a layer BELOW the head still shows the name: a tombstone is needed to hide it; otherwise the head's own row is simply deleted
    let below = rows
        .iter()
        .skip(1)
        .flatten()
        .find(|r| r.name == name)
        .is_some_and(|r| !r.deleted);
    if below {
        ldb.store_record(&Xattr {
            layer: v.top(),
            ino,
            name: name.to_string(),
            value: vec![],
            deleted: true,
        })
        .await?;
    } else if let Some(r) = rows.first().and_then(|rs| rs.iter().find(|r| r.name == name)) {
        ldb.delete_record(r).await?;
    }
    Ok(())
}
/// The names `listxattr(2)` shows to the caller: `trusted.*` only for uid 0, `user.*` only on regular files and directories. Sorted.
pub async fn list_xattr(ldb: &impl Store, v: &View, ino: i64, uid: i64) -> R<Vec<String>> {
    xattr_on()?;
    let i = get_inode(ldb, v, ino).await?;
    let user_ok = is_reg(&i) || is_dir(&i);
    Ok(effective_xattrs(ldb, v, ino)
        .await?
        .into_keys()
        .filter(|n| if n.starts_with("trusted.") { uid == 0 } else { user_ok })
        .collect())
}
/// Inodes that have any `Xattr` row in `layer` (for the layer summary), at most `cap` rows read.
pub async fn xattr_inos_of_layer(ldb: &impl Store, layer: i64, cap: usize) -> R<Vec<i64>> {
    let (start, end) = (
        RawScanStartKey::From(vec![ElementOwned::Int(layer)]),
        RawScanEndKey::KeyPrefix(vec![ElementOwned::Int(layer)]),
    );
    Ok(ldb
        .scan_raw_records::<Xattr>(&start, &end, ScanLimit::Count(cap))
        .await?
        .into_iter()
        .map(|x| x.ino)
        .collect())
}

#[cfg(test)]
mod block_tests {
    use super::*;
    fn e(first: i64, off: u32, len: u32, ncrc: usize, publish: bool, new_size: u64) -> BlockEntrySpec {
        BlockEntrySpec {
            ino: 5,
            create: None,
            first_chunk: first,
            block_off: off,
            len,
            crcs: vec![0; ncrc],
            publish_size: publish,
            new_size,
            mtime_ns: 0,
            expect_ctime_ns: 0,
        }
    }
    #[test]
    fn block_entry_rules() {
        let ck = 30_000u64;
        assert!(
            block_entry_check(&e(0, 0, 100, 1, true, 100), 1_000, ck).is_ok(),
            "a small file: one short chunk, size published"
        );
        assert!(
            block_entry_check(&e(0, 10, 60_000, 2, false, 0), 100_000, ck).is_ok(),
            "whole chunks need no size"
        );
        assert!(
            block_entry_check(&e(2, 0, 70_000, 3, true, 130_000), 100_000, ck).is_ok(),
            "a short LAST chunk of the file"
        );
        assert!(
            block_entry_check(&e(0, 0, 0, 0, true, 0), 1_000, ck).is_err(),
            "empty entry"
        );
        assert!(
            block_entry_check(&e(0, 900, 200, 1, true, 200), 1_000, ck).is_err(),
            "outside the block"
        );
        assert!(
            block_entry_check(&e(0, 0, 100, 2, true, 100), 1_000, ck).is_err(),
            "crc count must equal ceil(len / chunk)"
        );
        assert!(
            block_entry_check(&e(0, 0, 100, 1, false, 0), 1_000, ck).is_err(),
            "a short chunk without publishing the size is refused"
        );
        assert!(
            block_entry_check(&e(1, 0, 100, 1, true, 100), 1_000, ck).is_err(),
            "new_size must equal first_chunk * chunk + len for a short tail"
        );
        assert!(
            block_entry_check(&e(-1, 0, 30_000, 1, false, 0), 100_000, ck).is_err(),
            "negative first chunk"
        );
        let mut both = e(0, 0, 100, 1, true, 100);
        both.create = Some(BlockCreate {
            parent: 1,
            name: "a".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            excl: true,
        });
        assert!(block_entry_check(&both, 1_000, ck).is_err(), "ino XOR create");
        let mut none = e(0, 0, 100, 1, true, 100);
        none.ino = 0;
        assert!(block_entry_check(&none, 1_000, ck).is_err(), "neither ino nor create");
        none.create = Some(BlockCreate {
            parent: 1,
            name: "a".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            excl: true,
        });
        assert!(block_entry_check(&none, 1_000, ck).is_ok());
        let mut ex = e(0, 0, 100, 1, true, 100);
        ex.expect_ctime_ns = 5;
        assert!(
            block_entry_check(&ex, 1_000, ck).is_ok(),
            "a guarded overwrite publishes the size"
        );
        ex.publish_size = false;
        ex.new_size = 0;
        assert!(
            block_entry_check(&ex, 1_000, ck).is_err(),
            "a precondition without publish_size is refused (the ctime would not move)"
        );
        let mut exc = none.clone();
        exc.expect_ctime_ns = 5;
        assert!(
            block_entry_check(&exc, 1_000, ck).is_err(),
            "a precondition on a create is meaningless"
        );
    }
}
