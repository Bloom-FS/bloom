//! Block store, client side (`--opt blocks`; `bloom mount` uses it by default when the server has an object store): the server stores only metadata, every byte of file data lives in object-store BLOCKS
//! (immutable objects of 1 B .. 8 MiB holding the chunks of MANY files back to back).
//! This module is the pure part: the PACK BUILDER (entry layout, crc32c per chunk, block id), the block CACHE with single-flight, and the
//! request builders. No I/O here: `stream.rs` / `lib.rs` hook it into the write and read paths.
use crate::direct::{crc32c, sha256};
use crate::poison::Unpoison;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Condvar, Mutex};

/// the volume's chunk size (the unit of the pointer rows)
pub const CHUNK: usize = 30_000;

/// private status: the server answered ESTALE and the move of the file's ctime is explained by this client's own traffic (retried once); never leaves this file
const ESTALE_OWN: i32 = 10_116;

#[derive(Clone, Copy, Debug)]
pub struct BlockCfg {
    /// flush a pack at this size (4 MiB default, 1..=8 MiB)
    pub pref: usize,
    /// hard cap of a block (the server's block_max_bytes)
    pub max: usize,
    /// RAM cache of fetched blocks
    pub cache_bytes: usize,
}
impl BlockCfg {
    pub fn from_env() -> BlockCfg {
        let mib = |k: &str, d: usize| {
            std::env::var(k)
                .ok()
                .and_then(|v| v.parse::<usize>().ok())
                .filter(|v| *v > 0)
                .unwrap_or(d)
        };
        BlockCfg {
            pref: mib("BLOOM_BLOCK_MIB", 4).clamp(1, 8) << 20,
            max: 8 << 20,
            cache_bytes: mib("BLOOM_BLOCK_CACHE_MB", 128) << 20,
        }
    }
}

/// set on the LAST entry of a file in a commit: the file's size (and mtime) are published in the same transaction
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Publish {
    pub new_size: u64,
    pub mtime_ns: i64,
}

#[derive(Clone, Debug)]
pub struct Entry {
    pub ino: u64,
    pub first_chunk: u64,
    pub block_off: usize,
    pub len: usize,
    pub crcs: Vec<u32>,
    pub publish: Option<Publish>,
}

/// An open pack: entries appended in WRITE ORDER (a directory written together lands in the same block).
pub struct Pack {
    cfg: BlockCfg,
    buf: Vec<u8>,
    entries: Vec<Entry>,
}

pub struct Sealed {
    pub sha256: [u8; 32],
    pub data: Vec<u8>,
    pub entries: Vec<Entry>,
    /** build order of the pack (assigned when it is sealed under the pack lock; 0 = not registered, no ordering) */
    pub seq: u64,
}

impl Pack {
    pub fn new(cfg: BlockCfg) -> Pack {
        Pack {
            cfg,
            buf: Vec::new(),
            entries: Vec::new(),
        }
    }
    pub fn len(&self) -> usize {
        self.buf.len()
    }
    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }
    pub fn full(&self) -> bool {
        self.buf.len() + CHUNK > self.cfg.pref
    }
    pub fn entries(&self) -> &[Entry] {
        &self.entries
    }
    /// does the open pack hold bytes of this inode (a flush of the inode must seal it)
    pub fn holds(&self, ino: u64) -> bool {
        self.entries.iter().any(|e| e.ino == ino)
    }

    /// Append bytes of file `ino` that start at chunk `first_chunk`. `bytes` is a multiple of CHUNK, except the last piece of a file
    /// (`publish` is Some and then `new_size == first_chunk * CHUNK + bytes.len()`). Returns how many bytes were taken: all of them when
    /// they fit, otherwise whole chunks up to the preferred size (0 when the pack has no room for a chunk and is not empty: seal it, then call again).
    pub fn push(&mut self, ino: u64, first_chunk: u64, bytes: &[u8], publish: Option<Publish>) -> usize {
        if bytes.is_empty() {
            return 0;
        }
        let room = self.cfg.pref.saturating_sub(self.buf.len());
        let take = if bytes.len() <= room {
            bytes.len()
        } else {
            room / CHUNK * CHUNK
        };
        let take = if take == 0 && self.buf.is_empty() {
            bytes.len().min(self.cfg.pref.max(CHUNK) / CHUNK * CHUNK)
        } else {
            take
        };
        if take == 0 {
            return 0;
        }
        let last_piece = take == bytes.len();
        assert!(
            !last_piece
                || bytes.len() % CHUNK == 0
                || publish.map_or(false, |p| p.new_size == first_chunk * CHUNK as u64 + bytes.len() as u64),
            "a short last chunk is only allowed as the end of the file, with its size published"
        );
        let piece = &bytes[..take];
        // contiguous with the previous entry of the same file, no publish in between: extend it (fewer entries per commit)
        if let Some(l) = self.entries.last_mut() {
            if l.ino == ino
                && l.publish.is_none()
                && l.len % CHUNK == 0
                && l.first_chunk + (l.len / CHUNK) as u64 == first_chunk
                && l.block_off + l.len == self.buf.len()
            {
                l.len += take;
                l.crcs.extend(piece.chunks(CHUNK).map(crc32c));
                if last_piece {
                    l.publish = publish;
                }
                self.buf.extend_from_slice(piece);
                return take;
            }
        }
        self.entries.push(Entry {
            ino,
            first_chunk,
            block_off: self.buf.len(),
            len: take,
            crcs: piece.chunks(CHUNK).map(crc32c).collect(),
            publish: if last_piece { publish } else { None },
        });
        self.buf.extend_from_slice(piece);
        take
    }
    /// bytes the open pack can still take
    pub fn room(&self) -> usize {
        self.cfg.pref.saturating_sub(self.buf.len())
    }
    /// close the pack: block id = sha256 of the bytes (idempotent PUT, a retried block is "exists")
    pub fn seal(self) -> Sealed {
        let sha256 = sha256(&self.buf);
        Sealed {
            sha256,
            data: self.buf,
            entries: self.entries,
            seq: 0,
        }
    }
}

impl Sealed {
    /// the CommitBlock request body: every entry with its per-chunk crc32c
    pub fn commit_req(&self, ctx: Option<crate::pb::Ctx>) -> crate::pb::CommitBlockReq {
        crate::pb::CommitBlockReq {
            ctx,
            block: Some(crate::pb::BlockRef {
                sha256: self.sha256.to_vec(),
                len: self.data.len() as u32,
            }),
            entries: self
                .entries
                .iter()
                .map(|e| crate::pb::BlockEntry {
                    ino: e.ino,
                    create: None,
                    first_chunk: e.first_chunk,
                    block_off: e.block_off as u32,
                    len: e.len as u32,
                    chunk_crc32c: e.crcs.clone(),
                    publish_size: e.publish.is_some(),
                    new_size: e.publish.map_or(0, |p| p.new_size),
                    mtime_ns: e.publish.map_or(0, |p| p.mtime_ns),
                    expect_ctime_ns: 0,
                })
                .collect(),
        }
    }
    pub fn upload_spec(&self) -> crate::pb::ExtentSpec {
        crate::pb::ExtentSpec {
            sha256: self.sha256.to_vec(),
            len: self.data.len() as u32,
            block: true,
        }
    }
}

/// Append all of one file's bytes, sealing full packs on the way (`out` receives them). `publish` only ever lands on the last piece.
pub fn push_all(
    p: &mut Pack,
    out: &mut Vec<Sealed>,
    ino: u64,
    first_chunk: u64,
    bytes: &[u8],
    publish: Option<Publish>,
) {
    let (mut rest, mut fc) = (bytes, first_chunk);
    while !rest.is_empty() {
        let n = p.push(ino, fc, rest, publish);
        if n == 0 {
            let cfg = p.cfg;
            out.push(std::mem::replace(p, Pack::new(cfg)).seal());
            continue;
        }
        rest = &rest[n..];
        fc += (n / CHUNK) as u64;
        if p.full() {
            let cfg = p.cfg;
            out.push(std::mem::replace(p, Pack::new(cfg)).seal());
        }
    }
}

/// The entry contract in one place: a short chunk (an entry whose length is not a multiple of the chunk size) is only legal at the END of the file, so it must carry the size publish and that size must be exactly its end; a publish can never lie below the entry's own end. Returns what is wrong, if anything.
pub fn entry_violation(first_chunk: u64, bytes: &[u8], publish: Option<Publish>) -> Option<&'static str> {
    let end = first_chunk * CHUNK as u64 + bytes.len() as u64;
    match publish {
        Some(p) if p.new_size < end => Some("publish size below the entry end"),
        Some(p) if bytes.len() % CHUNK != 0 && p.new_size != end => Some("short chunk that is not the end of the file"),
        None if bytes.len() % CHUNK != 0 => Some("short chunk without the size publish"),
        _ => None,
    }
}

/// Cut one file's dirty bytes into pack pieces: `first_off` must be chunk aligned (the caller merges the head chunk with the old bytes first).
/// Returns (first_chunk, bytes, publish) pieces of at most `cfg.pref` bytes; only the last carries the publish and may end in a short chunk.
pub fn split_for_packs(
    cfg: BlockCfg,
    first_off: u64,
    bytes: &[u8],
    publish: Option<Publish>,
) -> Vec<(u64, Vec<u8>, Option<Publish>)> {
    assert!(first_off % CHUNK as u64 == 0);
    let step = (cfg.pref / CHUNK).max(1) * CHUNK;
    let mut out = vec![];
    let mut o = 0usize;
    while o < bytes.len() {
        let e = (o + step).min(bytes.len());
        let last = e == bytes.len();
        out.push((
            (first_off + o as u64) / CHUNK as u64,
            bytes[o..e].to_vec(),
            if last { publish } else { None },
        ));
        o = e;
    }
    out
}

// ------------------------------------------------------------------------------------------------ block cache

type Flight = Arc<(Mutex<Option<Result<Arc<Vec<u8>>, String>>>, Condvar)>;
/// RAM LRU of whole, verified blocks keyed by block id (blocks are immutable: no coherence problem), with single-flight fetches.
pub struct BlockCache {
    cap: usize,
    inner: Mutex<CacheInner>,
    pub hits: std::sync::atomic::AtomicU64,
    pub misses: std::sync::atomic::AtomicU64,
    pub waits: std::sync::atomic::AtomicU64,
    pub evictions: std::sync::atomic::AtomicU64,
}
#[derive(Default)]
struct CacheInner {
    map: HashMap<[u8; 32], Arc<Vec<u8>>>,
    lru: VecDeque<[u8; 32]>,
    bytes: usize,
    flights: HashMap<[u8; 32], Flight>,
}

impl BlockCache {
    pub fn new(cap: usize) -> BlockCache {
        BlockCache {
            cap,
            inner: Mutex::new(CacheInner::default()),
            hits: Default::default(),
            misses: Default::default(),
            waits: Default::default(),
            evictions: Default::default(),
        }
    }
    pub fn cap(&self) -> usize {
        self.cap
    }
    pub fn bytes(&self) -> usize {
        self.inner.lock().unpoison().bytes
    }
    /// put an already verified block in the cache
    pub fn insert_verified(&self, id: [u8; 32], b: Vec<u8>) {
        let mut g = self.inner.lock().unpoison();
        if !g.map.contains_key(&id) {
            let ev = Self::insert(&mut g, self.cap, id, Arc::new(b));
            self.evictions
                .fetch_add(ev as u64, std::sync::atomic::Ordering::Relaxed);
        }
    }
    pub fn peek(&self, id: &[u8; 32]) -> Option<Arc<Vec<u8>>> {
        let mut g = self.inner.lock().unpoison();
        let b = g.map.get(id).cloned()?;
        if let Some(p) = g.lru.iter().position(|x| x == id) {
            if let Some(k) = g.lru.remove(p) {
                g.lru.push_back(k);
            }
        }
        Some(b)
    }
    fn insert(g: &mut CacheInner, cap: usize, id: [u8; 32], b: Arc<Vec<u8>>) -> usize {
        if b.len() > cap {
            return 0;
        }
        g.bytes += b.len();
        g.map.insert(id, b);
        g.lru.push_back(id);
        let mut ev = 0;
        while g.bytes > cap {
            match g.lru.pop_front() {
                Some(k) => {
                    if let Some(o) = g.map.remove(&k) {
                        g.bytes -= o.len();
                        ev += 1;
                    }
                }
                None => break,
            }
        }
        ev
    }
    /// the block `id`: from the cache, or fetched by `fetch` ONCE however many threads ask at the same time (the others wait for that result)
    pub fn get_or_fetch(
        &self,
        id: [u8; 32],
        fetch: impl FnOnce() -> Result<Vec<u8>, String>,
    ) -> Result<Arc<Vec<u8>>, String> {
        if let Some(b) = self.peek(&id) {
            self.hits.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Ok(b);
        }
        let (flight, leader) = {
            let mut g = self.inner.lock().unpoison();
            if let Some(b) = g.map.get(&id).cloned() {
                self.hits.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                return Ok(b);
            }
            match g.flights.get(&id) {
                Some(f) => (f.clone(), false),
                None => {
                    let f: Flight = Arc::new((Mutex::new(None), Condvar::new()));
                    g.flights.insert(id, f.clone());
                    (f, true)
                }
            }
        };
        if leader {
            self.misses.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let r = fetch().map(Arc::new);
            {
                let mut g = self.inner.lock().unpoison();
                g.flights.remove(&id);
                if let Ok(b) = &r {
                    let ev = Self::insert(&mut g, self.cap, id, b.clone());
                    self.evictions
                        .fetch_add(ev as u64, std::sync::atomic::Ordering::Relaxed);
                }
            }
            *flight.0.lock().unpoison() = Some(r.clone());
            flight.1.notify_all();
            r
        } else {
            self.waits.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let mut g = flight.0.lock().unpoison();
            loop {
                if let Some(r) = &*g {
                    break r.clone();
                }
                g = flight.1.wait(g).unpoison();
            }
        }
    }
}

// ------------------------------------------------------------------------------------------------ runtime (the part that talks to the server)
use super::*;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// why a pack was sealed (counted: the write-behind contract seals a pack when it is full, at fsync, at a barrier, after the idle timer, at exit)
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Why {
    Full,
    Fsync,
    Barrier,
    Timer,
    Exit,
}

/// the small files of one listed directory: the first read of any of them plans them all (ReadPlanMany) and prefetches the blocks they share
pub(crate) struct DirSib {
    files: Vec<(u64, u64)>,
    planned: AtomicBool,
}
/// diagnostics of the commit mix (stat line only): index = see `diag_line`
/// diagnostics (stat line): plan cache hits / misses, FUSE read sizes (<=4k,<=16k,<=64k,<=128k,<=512k,>512k)
pub(crate) static PLAN_HIT: AtomicU64 = AtomicU64::new(0);
pub(crate) static PLAN_MISS: AtomicU64 = AtomicU64::new(0);
pub(crate) static RD_HIST: [AtomicU64; 6] = [const { AtomicU64::new(0) }; 6];
pub(crate) fn rd_hist(size: u32) {
    let i = if size <= 4096 {
        0
    } else if size <= 16384 {
        1
    } else if size <= 65536 {
        2
    } else if size <= 131072 {
        3
    } else if size <= 524288 {
        4
    } else {
        5
    };
    RD_HIST[i].fetch_add(1, Ordering::Relaxed);
}
static DIAG: [AtomicU64; 24] = [const { AtomicU64::new(0) }; 24];
pub(crate) fn dg(i: usize, n: u64) {
    DIAG[i].fetch_add(n, Ordering::Relaxed);
}
static BARRIER_OPS: Mutex<std::collections::BTreeMap<&'static str, u64>> =
    Mutex::new(std::collections::BTreeMap::new());
fn diag_line() -> String {
    let bo = {
        let m = BARRIER_OPS.lock().unpoison();
        if m.is_empty() {
            "-".to_string()
        } else {
            m.iter().map(|(k, v)| format!("{k}:{v}")).collect::<Vec<_>>().join(",")
        }
    };
    let d = |i: usize| DIAG[i].load(Ordering::Relaxed);
    format!(
        " dg_entries_pub={} dg_entries_nonpub={} dg_chunks={} dg_files_1e/2e/3pe={}/{}/{} dg_pack_bytes_lt256k/lt1m/lt4m/ge4m={}/{}/{}/{} dg_files_per_pack_sum={} dg_rows_est={} dg_rows_est_nopub_inplace={} dg_floor_patch_age_lt1s/lt60s/ge60s={}/{}/{} dg_barrier_by_op={bo} dg_batch_ops(create/write/setattr/unlink/rmdir/rename/link)={}/{}/{}/{}/{}/{}/{}",
        d(0),
        d(1),
        d(2),
        d(3),
        d(4),
        d(5),
        d(6),
        d(7),
        d(8),
        d(9),
        d(10),
        d(11),
        d(12),
        d(13),
        d(14),
        d(15),
        d(16),
        d(17),
        d(18),
        d(19),
        d(20),
        d(21),
        d(22)
    )
}
struct PackSt {
    pack: Pack,
    since: Option<std::time::Instant>,
    ctx: Context,
}
#[derive(Default)]
struct Pend {
    /// uploads running (limiter)
    inflight: usize,
    /// inodes of the commits in flight: ONE commit of a file at a time (two in flight could apply out of order, or an old retry could overwrite a newer commit)
    committing: std::collections::HashSet<u64>,
    /// per inode: the build sequence numbers of its sealed packs whose commit has not finished, oldest first: the packs of ONE file are committed strictly in build order (a later pack that reaches the server first publishes a size above the older pack's entry: the older one is refused as a shrink, EINVAL)
    order: HashMap<u64, std::collections::VecDeque<u64>>,
    next_seq: u64,
    /// per inode: the local wall-clock stamp (ns, this mount's clock, the one sent as the entry mtime) of the last write staged for it: the file's mtime and ctime move at the write, not only at the commit (POSIX; build tools order by mtime)
    wtime: HashMap<u64, i64>,
    /// per inode: the highest ctime this mount has SHOWN (or stamped for its own change): the ctime never goes backwards across the client and server clocks, and an own change (chmod, chown, times, write) always lands strictly above it
    hwc: HashMap<u64, i64>,
    /// test knob: the pack with this build sequence number sleeps this many ms before its commit starts (a thread that is slow to start: a limiter wait, a busy host)
    test_delay: (u64, u64),
    /// per inode: pushed pieces whose commit has not completed (the node keeps its locally tracked attributes meanwhile)
    staged: HashMap<u64, usize>,
    /// first error of a commit that carried bytes of this inode (reported by the next fsync / close / read of it, and by the exit status)
    err: HashMap<u64, i32>,
}
pub struct Rt {
    pub cfg: Mutex<BlockCfg>,
    pack: Mutex<PackSt>,
    pend: Mutex<Pend>,
    cv: Condvar,
    pub cache: BlockCache,
    ticker: AtomicBool,
    /// bumped by every stage (hold) and every completed commit (release): a plan fetched while it moved may predate a commit and is not trusted
    /// per-file change counters (hashed into a fixed array): bumped by every stage / commit of that file, so a plan fetched while the file moved is dropped and a plan of an untouched file is kept
    epochs: Vec<AtomicU64>,
    /// the owning Core (set at connect): drain paths that only have `&self` still upload full packs in the background instead of in the closing thread
    pub(crate) me: std::sync::OnceLock<std::sync::Weak<Core>>,
    /// plans of small files (ReadPlanMany), valid for the plan TTL; siblings of a listed directory (so the first read of one file plans them all)
    plans: Mutex<HashMap<u64, (std::time::Instant, Arc<crate::pb::FilePlan>)>>,
    /// files bigger than the plan limit (the server answered an INCOMPLETE plan): (when, epoch, size): their reads go straight to the plain Read instead of asking for a plan again on every read
    plan_big: Mutex<HashMap<u64, (std::time::Instant, u64, u64)>>,
    /// the ctime of the file when its plan was stored (from this mount's fresh attributes): a fresh attribute with another ctime drops the plan, so a long plan TTL never widens the staleness beyond the attribute timeout
    plan_ctime: Mutex<HashMap<u64, i64>>,
    mtimes: Mutex<HashMap<u64, i64>>,
    /// whole content of recently written SMALL files (staged or committed by this mount): appends and read-modify-write read their old bytes from here instead of forcing a commit and a GET
    recent: Mutex<(HashMap<u64, (u64, Arc<Vec<u8>>)>, VecDeque<u64>, usize)>,
    /// size written by this mount to files whose bytes are staged but not committed (neither the server nor the Batch overlay knows it yet)
    pub(crate) wsize: Mutex<HashMap<u64, u64>>,
    /// inodes whose bytes this mount ever staged (diagnostics: a getattr answering size 0 for one of them is a bug, reported by the `bloom: ZERO` line)
    pub(crate) touched: Mutex<std::collections::HashSet<u64>>,
    /// misses per block (read path): the second miss of a block fetches it whole
    pub(crate) touch: Mutex<HashMap<[u8; 32], u32>>,
    /// why a read of a block volume did NOT use the block read path (the plain server Read answered): inactive / staged bytes / no usable plan / file over 8 MiB / stale plan
    pub(crate) rdw: [AtomicU64; 5],
    /// the ctime each file had after OUR last commit of it (the next entry's `expect_ctime_ns`); forgotten by any local metadata operation that moves a ctime
    pub(crate) ctimes: Mutex<HashMap<u64, i64>>,
    /// bumped by every local metadata operation that moves a file's ctime (per file, and for all files): a ctime learned from a commit that was already in flight when it happened is NOT stored
    pub(crate) cgens: Mutex<HashMap<u64, u64>>,
    pub(crate) cgen_all: AtomicU64,
    /// entries refused as STALE that were said again with a fresh ctime (single writer per branch: the refusal was this mount's own metadata traffic)
    pub(crate) n_estale_retry: AtomicU64,
    /// the last ctimes (per file) that this client SAW produced by its own operations (commit results, setattr results): a server ctime in this list proves the move was ours
    pub(crate) own_ctimes: Mutex<HashMap<u64, std::collections::VecDeque<i64>>>,
    /// files whose last commit entry was refused for good as a REAL conflict (the ctime moved and nothing of ours explains it): never overwritten; the process exits with status 75
    pub(crate) conflicts: Mutex<std::collections::HashSet<u64>>,
    pub n_estale: AtomicU64,
    siblings: Mutex<HashMap<u64, Arc<DirSib>>>,
    pub n_rd_cache: AtomicU64,
    pub n_rd_ranged: AtomicU64,
    pub n_plan_rpcs: AtomicU64,
    pub n_pf_blocks: AtomicU64,
    pub n_pf_bytes: AtomicU64,
    pub n_rd_fallback: AtomicU64,
    pub n_rd_files: AtomicU64,
    pub n_packs: AtomicU64,
    pub n_entries: AtomicU64,
    pub n_put_bytes: AtomicU64,
    pub n_exists: AtomicU64,
    pub n_commit_ms: AtomicU64,
    pub n_files: AtomicU64,
    pub n_partial: AtomicU64,
    pub n_reput: AtomicU64,
    pub n_fail: AtomicU64,
    pub n_entry_errs: AtomicU64,
    pub n_rdmis: AtomicU64,
    pub n_rename_retry: AtomicU64,
    pub n_rename_retry_max: AtomicU64,
    pub n_commit_before_create: AtomicU64,
    pub n_zero_attr: AtomicU64,
    pub pubsize: Mutex<HashMap<u64, (u64, std::time::Instant, i64)>>,
    pub n_pub_patched: AtomicU64,
    pub n_hole_zero: AtomicU64,
    pub n_ino_mismatch: AtomicU64,
    pub last_commit_ack: Mutex<Option<std::time::Instant>>,
    pub stage_at: Mutex<HashMap<u64, std::time::Instant>>,
    pub refused: Mutex<HashMap<u64, i32>>,
    pub dead: Mutex<std::collections::HashSet<u64>>,
    pub unl: Mutex<std::collections::HashSet<u64>>,
    pub n_refused: Mutex<std::collections::BTreeMap<i32, u64>>,
    pub n_contract: AtomicU64,
    pub n_einval: AtomicU64,
    pub fl_full: AtomicU64,
    pub fl_fsync: AtomicU64,
    pub fl_barrier: AtomicU64,
    pub fl_timer: AtomicU64,
    pub fl_exit: AtomicU64,
}
impl Rt {
    pub fn new(cfg: BlockCfg) -> Rt {
        Rt {
            cfg: Mutex::new(cfg),
            pack: Mutex::new(PackSt {
                pack: Pack::new(cfg),
                since: None,
                ctx: Context { uid: 0, gid: 0, pid: 0 },
            }),
            pend: Mutex::new(Pend::default()),
            cv: Condvar::new(),
            cache: BlockCache::new(cfg.cache_bytes),
            ticker: AtomicBool::new(false),
            epochs: (0..4096).map(|_| AtomicU64::new(0)).collect(),
            me: std::sync::OnceLock::new(),
            plans: Default::default(),
            plan_big: Default::default(),
            plan_ctime: Default::default(),
            wsize: Default::default(),
            touched: Default::default(),
            touch: Default::default(),
            rdw: Default::default(),
            mtimes: Default::default(),
            recent: Default::default(),
            ctimes: Default::default(),
            cgens: Default::default(),
            cgen_all: AtomicU64::new(0),
            n_estale_retry: AtomicU64::new(0),
            own_ctimes: Default::default(),
            conflicts: Default::default(),
            n_estale: Default::default(),
            siblings: Default::default(),
            n_rd_cache: Default::default(),
            n_rd_ranged: Default::default(),
            n_plan_rpcs: Default::default(),
            n_pf_blocks: Default::default(),
            n_pf_bytes: Default::default(),
            n_rd_fallback: Default::default(),
            n_rd_files: Default::default(),
            n_packs: Default::default(),
            n_entries: Default::default(),
            n_put_bytes: Default::default(),
            n_exists: Default::default(),
            n_commit_ms: Default::default(),
            n_files: Default::default(),
            n_partial: Default::default(),
            n_reput: Default::default(),
            n_fail: Default::default(),
            n_entry_errs: Default::default(),
            n_rdmis: Default::default(),
            n_rename_retry: Default::default(),
            n_rename_retry_max: Default::default(),
            n_commit_before_create: Default::default(),
            n_zero_attr: Default::default(),
            pubsize: Default::default(),
            n_pub_patched: Default::default(),
            n_hole_zero: Default::default(),
            n_ino_mismatch: Default::default(),
            last_commit_ack: Default::default(),
            stage_at: Default::default(),
            refused: Default::default(),
            dead: Default::default(),
            unl: Default::default(),
            n_refused: Default::default(),
            n_contract: Default::default(),
            n_einval: Default::default(),
            fl_full: Default::default(),
            fl_fsync: Default::default(),
            fl_barrier: Default::default(),
            fl_timer: Default::default(),
            fl_exit: Default::default(),
        }
    }
    pub fn line(&self) -> String {
        let g = |a: &AtomicU64| a.load(Ordering::Relaxed);
        let (refused_n, refused_s) = {
            let m = self.n_refused.lock().unpoison();
            (
                m.values().sum::<u64>(),
                if m.is_empty() {
                    "-".to_string()
                } else {
                    m.iter().map(|(k, v)| format!("{k}:{v}")).collect::<Vec<_>>().join(",")
                },
            )
        };
        let why = format!(
            " blk_rd_why(inactive/staged/noplan/big/stale)={}/{}/{}/{}/{}",
            g(&self.rdw[0]),
            g(&self.rdw[1]),
            g(&self.rdw[2]),
            g(&self.rdw[3]),
            g(&self.rdw[4])
        );
        format!(
            "{why}{}{}",
            format!(
                " blk_packs={} blk_entries={} blk_files={} blk_put_bytes={} blk_exists={} blk_commit_ms={} blk_partial={} blk_reputs={} blk_fail={} blk_entry_errs={} blk_contract={} blk_einval={} blk_estale_conflict={} blk_estale_retry={} flush(full/fsync/barrier/timer/exit)={}/{}/{}/{}/{} cache(hits/misses/waits/bytes)={}/{}/{}/{} blk_rd(files/cache/ranged/plan_rpcs/prefetch_blocks/prefetch_bytes/fallbacks)={}/{}/{}/{}/{}/{}/{} blk_rdmis={} blk_commit_refused={} blk_refused_errnos={} blk_rename_retry={} blk_rename_retry_max={} blk_ino_mismatch={} blk_commit_before_create={} blk_zero_attr={} blk_pub_patched={}",
                g(&self.n_packs),
                g(&self.n_entries),
                g(&self.n_files),
                g(&self.n_put_bytes),
                g(&self.n_exists),
                g(&self.n_commit_ms),
                g(&self.n_partial),
                g(&self.n_reput),
                g(&self.n_fail),
                g(&self.n_entry_errs),
                g(&self.n_contract),
                g(&self.n_einval),
                g(&self.n_estale),
                g(&self.n_estale_retry),
                g(&self.fl_full),
                g(&self.fl_fsync),
                g(&self.fl_barrier),
                g(&self.fl_timer),
                g(&self.fl_exit),
                g(&self.cache.hits),
                g(&self.cache.misses),
                g(&self.cache.waits),
                self.cache.bytes(),
                g(&self.n_rd_files),
                g(&self.n_rd_cache),
                g(&self.n_rd_ranged),
                g(&self.n_plan_rpcs),
                g(&self.n_pf_blocks),
                g(&self.n_pf_bytes),
                g(&self.n_rd_fallback),
                g(&self.n_rdmis),
                refused_n,
                refused_s,
                self.n_rename_retry.load(Ordering::Relaxed),
                self.n_rename_retry_max.load(Ordering::Relaxed),
                self.n_ino_mismatch.load(Ordering::Relaxed),
                self.n_commit_before_create.load(Ordering::Relaxed),
                self.n_zero_attr.load(Ordering::Relaxed),
                self.n_pub_patched.load(Ordering::Relaxed)
            ),
            diag_line()
        )
    }
    /// bytes staged or in flight for this inode (0 = nothing of it waits for a commit)
    pub fn store_plans(&self, files: Vec<pb::FilePlan>, e0: &[(u64, u64)]) -> Vec<u64> {
        let now = std::time::Instant::now();
        let mut m = self.plans.lock().unpoison();
        if m.len() > 100_000 {
            m.clear();
        }
        let mut stored = vec![];
        let mut big = false;
        for f in files {
            if f.status == 0 && f.eof && e0.iter().any(|x| x.0 == f.ino && self.epoch_of(f.ino) == x.1) {
                stored.push(f.ino);
                if f.segments.len() > 2000 {
                    big = true;
                }
                m.insert(f.ino, (now, Arc::new(f)));
            }
        }
        // the plans of big files are long-lived: keep their total size under 64 MB (oldest out first, never the ones just stored)
        if big {
            use prost::Message as _;
            let mut tot: usize = m.values().map(|(_, p)| p.encoded_len()).sum();
            if tot > (64 << 20) {
                let mut v: Vec<(u64, std::time::Instant)> = m
                    .iter()
                    .filter(|(k, _)| !stored.contains(k))
                    .map(|(k, (t, _))| (*k, *t))
                    .collect();
                v.sort_by_key(|x| x.1);
                for (k, _) in v {
                    if tot <= (64 << 20) {
                        break;
                    }
                    if let Some((_, p)) = m.remove(&k) {
                        tot = tot.saturating_sub(p.encoded_len());
                    }
                }
            }
        }
        stored
    }
    /// this mount unlinked (or replaced by a rename) the inode: a commit entry that the server answers ENOENT for is then expected
    pub fn note_dead(&self, ino: u64) {
        self.pubsize.lock().unpoison().remove(&ino);
        {
            let mut p = self.pend.lock().unpoison();
            p.wtime.remove(&ino);
            p.hwc.remove(&ino);
        }
        let mut d = self.dead.lock().unpoison();
        if d.len() > 200_000 {
            d.clear();
        }
        d.insert(ino);
    }
    /// this mount unlinked / replaced the inode while it was still open (parked under a hidden name, or the create was still in the Batch queue and cancelled with the unlink): bytes its stream still holds are staged later (a namespace op no longer drains streams), a commit entry the server answers ENOENT is expected. Not `dead`: a parked file still exists on the server.
    pub fn note_unlinked(&self, ino: u64) {
        let mut d = self.unl.lock().unpoison();
        if d.len() > 200_000 {
            d.clear();
        }
        d.insert(ino);
    }
    pub fn was_unlinked(&self, ino: u64) -> bool {
        self.unl.lock().unpoison().contains(&ino)
    }
    pub fn is_dead(&self, ino: u64) -> bool {
        self.dead.lock().unpoison().contains(&ino)
    }
    pub fn bump_epoch(&self, ino: u64) {
        self.epochs[(ino as usize) % self.epochs.len()].fetch_add(1, Ordering::SeqCst);
    }
    pub fn epoch_of(&self, ino: u64) -> u64 {
        self.epochs[(ino as usize) % self.epochs.len()].load(Ordering::SeqCst)
    }
    pub fn staged(&self, ino: u64) -> usize {
        self.pend.lock().unpoison().staged.get(&ino).copied().unwrap_or(0)
    }
    pub fn take_err(&self, ino: u64) -> Option<i32> {
        self.pend.lock().unpoison().err.remove(&ino)
    }
}

pub(crate) fn read_verify() -> bool {
    static D: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *D.get_or_init(|| std::env::var_os("BLOOM_READ_VERIFY").is_some())
}
fn put_delay_ms() -> Option<u64> {
    static D: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
    *D.get_or_init(|| {
        std::env::var("BLOOM_BLOCK_PUT_DELAY_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|v| *v > 0)
    })
}
fn dbg() -> bool {
    static D: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *D.get_or_init(|| std::env::var_os("BLOOM_BLK_DEBUG").is_some())
}
fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
thread_local! { static FSYNC: std::cell::Cell<bool> = std::cell::Cell::new(false); }
/// set by the fsync handler around its flush so that the flush reason counters say `fsync`
pub fn set_fsync(on: bool) {
    FSYNC.with(|f| f.set(on));
}
fn flush_idle() -> std::time::Duration {
    std::time::Duration::from_millis(
        std::env::var("BLOOM_BLOCK_FLUSH_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(2000),
    )
}

impl Core {
    pub(crate) fn blk_cfg_on(&self) -> bool {
        self.stream.cfg.lock().unpoison().blocks
    }
    /// the server accepts blocks for this volume AND the mount asked for them: the stream machinery then feeds the pack instead of WriteBlocks / extents
    pub(crate) fn blk_active(&self) -> bool {
        self.blk_cfg_on() && self.cs_ready().map_or(false, |i| i.blocks)
    }
    fn blk_hold(&self, ino: u64, n: usize) {
        {
            let mut m = self.stream.blk.stage_at.lock().unpoison();
            if m.len() > 100_000 {
                m.clear();
            }
            m.insert(ino, std::time::Instant::now());
        }
        self.stream.blk.bump_epoch(ino);
        self.stream.blk.plans.lock().unpoison().remove(&ino);
        let first = {
            let mut p = self.stream.blk.pend.lock().unpoison();
            if p.wtime.len() > 200_000 {
                p.wtime.clear();
            }
            let now = Core::now_ns();
            let w = p.wtime.entry(ino).or_insert(now);
            if now > *w {
                *w = now;
            }
            {
                let h = p.hwc.entry(ino).or_insert(0);
                if now > *h {
                    *h = now;
                }
            }
            let c = p.staged.entry(ino).or_default();
            *c += n;
            *c == n
        };
        if first {
            let mut g = self.nodes.lock().unpoison();
            if let Some(n) = g.get_mut(&ino) {
                n.inflight += 1;
                self.bump(n);
            }
        }
    }
    fn blk_release(&self, ino: u64, k: usize) {
        self.stream.blk.bump_epoch(ino);
        self.stream.blk.plans.lock().unpoison().remove(&ino);
        let last = {
            let mut p = self.stream.blk.pend.lock().unpoison();
            match p.staged.get_mut(&ino) {
                Some(c) => {
                    *c = c.saturating_sub(k);
                    if *c == 0 {
                        p.staged.remove(&ino);
                        true
                    } else {
                        false
                    }
                }
                None => false,
            }
        };
        if last {
            self.stream.blk.wsize.lock().unpoison().remove(&ino);
        }
        if last {
            let mut g = self.nodes.lock().unpoison();
            if let Some(n) = g.get_mut(&ino) {
                n.inflight = n.inflight.saturating_sub(1);
                self.bump(n);
            }
        }
    }

    /// Stage bytes of one file (a multiple of 30,000 B unless `publish` ends the file) into the shared pack. Full packs are sealed and uploaded in the background.
    pub(crate) fn blk_push(
        self: &Arc<Self>,
        ctx: &Context,
        ino: u64,
        first_chunk: u64,
        bytes: &[u8],
        publish: Option<Publish>,
    ) {
        for s in self.blk_stage(ctx, ino, first_chunk, bytes, publish) {
            self.blk_spawn(s, *ctx, Why::Full);
        }
    }
    /// as blk_push for callers that only have `&self` (drain paths): a pack that fills is uploaded in this thread
    pub(crate) fn blk_push_sync(
        &self,
        ctx: &Context,
        ino: u64,
        first_chunk: u64,
        bytes: &[u8],
        publish: Option<Publish>,
    ) {
        for s in self.blk_stage(ctx, ino, first_chunk, bytes, publish) {
            match self.stream.blk.me.get().and_then(|w| w.upgrade()) {
                Some(a) => a.blk_spawn(s, *ctx, Why::Full),
                None => self.blk_run(s, *ctx, Why::Full, false),
            }
        }
    }
    /// called under the pack lock the moment a pack is sealed: its place in the per-file commit order
    fn blk_register(&self, s: &mut Sealed) {
        let mut p = self.stream.blk.pend.lock().unpoison();
        p.next_seq += 1;
        s.seq = p.next_seq;
        let mut seen = std::collections::HashSet::new();
        for e in &s.entries {
            if seen.insert(e.ino) {
                p.order.entry(e.ino).or_default().push_back(s.seq);
            }
        }
    }
    fn blk_stage(
        &self,
        ctx: &Context,
        ino: u64,
        first_chunk: u64,
        bytes: &[u8],
        publish: Option<Publish>,
    ) -> Vec<Sealed> {
        if bytes.is_empty() {
            return vec![];
        }
        if let Some(why) = entry_violation(first_chunk, bytes, publish) {
            // never ship an entry the server must refuse: the writer gets EIO at its next flush/close/fsync, the counter and the line tell why
            self.stream.blk.n_contract.fetch_add(1, Ordering::Relaxed);
            eprintln!(
                "bloom: CONTRACT ino={ino} first_chunk={first_chunk} len={} publish={:?}: {why}",
                bytes.len(),
                publish.map(|p| p.new_size)
            );
            self.stream
                .blk
                .pend
                .lock()
                .unpoison()
                .err
                .entry(ino)
                .or_insert(libc::EIO);
            return vec![];
        }
        // until the commit lands, neither the server nor the Batch overlay knows the size this entry gives the file: remember it here, for EVERY way bytes get staged (getattr and the mmap of a just-written file depend on it)
        {
            let mut t = self.stream.blk.touched.lock().unpoison();
            if t.len() > 200_000 {
                t.clear();
            }
            t.insert(ino);
        }
        {
            let end = first_chunk * CHUNK as u64 + bytes.len() as u64;
            let sz = publish.map_or(end, |p| p.new_size.max(end));
            let mut w = self.stream.blk.wsize.lock().unpoison();
            let e = w.entry(ino).or_insert(0);
            *e = (*e).max(sz);
        }
        self.blk_hold(ino, bytes.len());
        let mut sealed = vec![];
        {
            let mut st = self.stream.blk.pack.lock().unpoison();
            st.ctx = *ctx;
            if st.since.is_none() {
                st.since = Some(std::time::Instant::now());
            }
            let n0 = sealed.len();
            push_all(&mut st.pack, &mut sealed, ino, first_chunk, bytes, publish);
            for sl in sealed.iter_mut() {
                if sl.seq == 0 {
                    self.blk_register(sl);
                }
            }
            let _ = n0;
            if st.pack.is_empty() {
                st.since = None;
            } else if !sealed.is_empty() {
                st.since = Some(std::time::Instant::now());
            }
        }
        sealed
    }
    /// background upload; the limiter makes the writer wait when K packs are in flight
    fn blk_spawn(self: &Arc<Self>, s: Sealed, ctx: Context, why: Why) {
        let k = self.stream.cfg.lock().unpoison().k.max(1);
        {
            let _lw = crate::phasetrace::span("blk_limiter_wait");
            let rt = &self.stream.blk;
            let mut p = rt.pend.lock().unpoison();
            while p.inflight >= k {
                p = rt.cv.wait(p).unpoison();
            }
            p.inflight += 1;
        }
        let me = self.clone();
        let from = crate::op_label(crate::cur_op()); // the op whose write filled the pack: named in the error lines of the upload
        // no thread to be had: this thread uploads the pack itself (its limiter slot is already taken)
        if let Some(run) = crate::spawn_or_return("bloom-block", move || {
            let _bg = crate::bg_op("block-upload", || {
                format!("pack seq={} why={why:?} sealed_by={from}", s.seq)
            });
            me.blk_run(s, ctx, why, true)
        }) {
            run();
        }
    }
    /// upload + commit one sealed pack in THIS thread; bookkeeping for every inode it carries. `slot` = the limiter slot is already taken.
    fn blk_run(&self, s: Sealed, ctx: Context, why: Why, slot: bool) {
        let _p = crate::phasetrace::span("blk_run");
        let _bg = crate::bg_op("block-upload", || format!("pack seq={} why={why:?}", s.seq)); // the idle timer's thread; a FUSE op / the exit flush / a spawned uploader keeps its own name
        let rt = &self.stream.blk;
        if !slot {
            let k = self.stream.cfg.lock().unpoison().k.max(1);
            let mut p = rt.pend.lock().unpoison();
            while p.inflight >= k {
                p = rt.cv.wait(p).unpoison();
            }
            p.inflight += 1;
        }
        let mut per: HashMap<u64, usize> = HashMap::new();
        for e in &s.entries {
            *per.entry(e.ino).or_default() += e.len;
        }
        match why {
            Why::Full => rt.fl_full.fetch_add(1, Ordering::Relaxed),
            Why::Fsync => rt.fl_fsync.fetch_add(1, Ordering::Relaxed),
            Why::Barrier => rt.fl_barrier.fetch_add(1, Ordering::Relaxed),
            Why::Timer => rt.fl_timer.fetch_add(1, Ordering::Relaxed),
            Why::Exit => rt.fl_exit.fetch_add(1, Ordering::Relaxed),
        };
        if s.data.len() < rt.cfg.lock().unpoison().pref {
            rt.n_partial.fetch_add(1, Ordering::Relaxed);
        }
        {
            let (dq, dms) = rt.pend.lock().unpoison().test_delay;
            if dq != 0 && dq == s.seq {
                std::thread::sleep(std::time::Duration::from_millis(dms));
            }
        }
        {
            let mut p = rt.pend.lock().unpoison();
            let blocked = |p: &Pend| {
                per.keys().any(|i| p.committing.contains(i))
                    || (s.seq != 0
                        && per
                            .keys()
                            .any(|i| p.order.get(i).and_then(|q| q.front()) != Some(&s.seq)))
            };
            // ONE commit of a file at a time AND in build order: the limiter slot is given back while waiting (the older pack of the same file may itself be waiting for a slot)
            if blocked(&p) {
                let _w = crate::phasetrace::span("blk_wait_order");
                p.inflight -= 1;
                rt.cv.notify_all();
                while blocked(&p) {
                    p = rt.cv.wait(p).unpoison();
                }
                p.inflight += 1;
            }
            for i in per.keys() {
                p.committing.insert(*i);
            }
        }
        let t0 = std::time::Instant::now();
        let send_epoch_ms = now_ms();
        // the files of this pack that this mount created still sit in the Batch write-behind queue: ONE batch makes them all exist before the commit names them
        let r = if self.opt.batch {
            let _bs = crate::phasetrace::span("blk_bat_sync");
            let x = self.bat_sync();
            drop(_bs);
            x.and_then(|_| self.blk_upload_commit(&ctx, &s))
        } else {
            self.blk_upload_commit(&ctx, &s)
        };
        rt.n_commit_ms
            .fetch_add(t0.elapsed().as_millis() as u64, Ordering::Relaxed);
        let r = r.map(|res| self.blk_retry_stale(&ctx, &s, res));
        match &r {
            Ok(res) => {
                *rt.last_commit_ack.lock().unpoison() = Some(std::time::Instant::now());
                if crate::rpc_trace_on() {
                    for (k, ch) in s.entries.chunks(5).enumerate() {
                        let v: Vec<String> = ch
                            .iter()
                            .enumerate()
                            .map(|(j, e)| {
                                format!(
                                    "{}:{}:{}:{}",
                                    e.ino,
                                    e.publish.map_or(0, |p| p.new_size),
                                    if e.publish.is_some() { "P" } else { "-" },
                                    res.get(k * 5 + j).map_or(-1, |r| r.1)
                                )
                            })
                            .collect();
                        crate::tr_line(&format!(
                            "COMMIT tr={}-{} n={} i={} {}",
                            crate::tr_mount(),
                            crate::tr_last(),
                            s.entries.len(),
                            k * 5,
                            v.join(",")
                        ));
                    }
                }
                rt.n_packs.fetch_add(1, Ordering::Relaxed);
                rt.n_entries.fetch_add(s.entries.len() as u64, Ordering::Relaxed);
                {
                    let mut pe: HashMap<u64, u64> = HashMap::new();
                    let mut chunks = 0u64;
                    for e in &s.entries {
                        if e.publish.is_some() {
                            dg(0, 1);
                        } else {
                            dg(1, 1);
                        }
                        chunks += e.crcs.len() as u64;
                        *pe.entry(e.ino).or_default() += 1;
                    }
                    dg(2, chunks);
                    for (_, n) in &pe {
                        match *n {
                            1 => dg(3, 1),
                            2 => dg(4, 1),
                            _ => dg(5, 1),
                        }
                    }
                    let b = s.data.len();
                    dg(
                        if b < 262144 {
                            6
                        } else if b < 1048576 {
                            7
                        } else if b < 4194304 {
                            8
                        } else {
                            9
                        },
                        1,
                    );
                    dg(10, pe.len() as u64);
                    // estimate of the rows a commit writes on the server: one pointer row per chunk, one inode row copied up per applied entry, one more per publishing entry (size row)
                    dg(
                        11,
                        chunks
                            + s.entries.len() as u64
                            + s.entries.iter().filter(|e| e.publish.is_some()).count() as u64,
                    );
                    dg(12, s.entries.iter().filter(|e| e.publish.is_none()).count() as u64);
                }
                rt.n_files.fetch_add(per.len() as u64, Ordering::Relaxed);
                // the commit published the sizes on the server: tell every local copy of the attributes BEFORE the staged-size record goes away (a getattr in between would answer the size of the file's creation)
                {
                    let mut sizes: HashMap<u64, u64> = HashMap::new();
                    for (e, (_, errno)) in s.entries.iter().zip(res.iter()) {
                        if *errno == 0 {
                            if let Some(pb_) = e.publish {
                                let x = sizes.entry(e.ino).or_insert(0);
                                *x = (*x).max(pb_.new_size);
                            }
                        }
                    }
                    for (ino, sz) in sizes {
                        {
                            let mut m = rt.pubsize.lock().unpoison();
                            if m.len() > 200_000 {
                                m.clear();
                            }
                            let pc = rt.ctimes.lock().unpoison().get(&ino).copied().unwrap_or(0);
                            m.insert(ino, (sz, std::time::Instant::now(), pc));
                        } // the size this mount PUBLISHED: no reply to the kernel may say less (a directory listing or lookup answered by a server that does not show the commit yet)
                        if self.opt.batch {
                            self.bat_note_size(ino, sz);
                        }
                        let mut ng = self.nodes.lock().unpoison();
                        if let Some(n) = ng.get_mut(&ino) {
                            if let Some((a, _)) = n.attr.as_mut() {
                                a.size = a.size.max(sz);
                            }
                        }
                    }
                }
                let mut refuse: Vec<(u64, i32, &str)> = vec![];
                let mut p = rt.pend.lock().unpoison();
                for (i, (ino, errno)) in res.iter().enumerate() {
                    if let Some(e) = s.entries.get(i) {
                        if *ino != 0 && *ino != e.ino {
                            rt.n_ino_mismatch.fetch_add(1, Ordering::Relaxed);
                            eprintln!(
                                "bloom: INOMISMATCH commit entry={i} sent_ino={} result_ino={} (a CommitBlock entry is always sent for an existing inode, create=None)",
                                e.ino, ino
                            );
                        }
                    }
                    if *errno == libc::ESTALE {
                        refuse.push((*ino, libc::EIO, "conflict"));
                    } else if *errno == libc::ENOENT {
                        if !(rt.is_dead(*ino) || rt.was_unlinked(*ino) || self.bat_reaped(*ino) || !self.opt.batch) {
                            eprintln!(
                                "bloom: ENOENTCLASS ino={ino} dead={} unl={} reaped={} batch={}",
                                rt.is_dead(*ino),
                                rt.was_unlinked(*ino),
                                self.bat_reaped(*ino),
                                self.opt.batch
                            );
                            refuse.push((
                                *ino,
                                libc::EIO,
                                "entry not found on the server and not unlinked by this mount",
                            ));
                        }
                    } else if *errno != 0 {
                        refuse.push((*ino, *errno, "entry refused"));
                    }
                    if *errno == libc::ESTALE {
                        rt.n_estale.fetch_add(1, Ordering::Relaxed);
                        eprintln!(
                            "bloom: ESTALE_CONFLICT {}: the file changed under this mount and nothing of ours explains it: its entry was NOT stored (never overwritten), sticky EIO, exit status 75",
                            self.file_desc(*ino)
                        );
                        p.err.entry(*ino).or_insert(libc::EIO);
                        rt.conflicts.lock().unpoison().insert(*ino);
                    } else if *errno != 0 {
                        rt.n_entry_errs.fetch_add(1, Ordering::Relaxed);
                        eprintln!(
                            "bloom: ENTRYERR ino={ino} entry={i} errno={errno} len={} publish={} commit_sent_epoch_ms={send_epoch_ms} acked_epoch_ms={} (client clock) {}",
                            s.entries[i].len,
                            s.entries[i].publish.is_some(),
                            now_ms(),
                            if self.opt.batch {
                                self.bat_ino_history(*ino)
                            } else {
                                String::new()
                            }
                        );
                        if crate::pidlog_on() {
                            for l in crate::pidlog_ino(*ino, 25) {
                                eprintln!("bloom: ENTRYERR_HIST ino={ino} {l}");
                            }
                        }
                        if *errno != libc::ENOENT {
                            p.err.entry(*ino).or_insert(*errno);
                        }
                    }
                    if *errno == libc::EINVAL {
                        rt.n_einval.fetch_add(1, Ordering::Relaxed);
                        eprintln!(
                            "bloom: EINVAL ino={ino} entry={i}: the server refused this entry (short-row rule or a size shrink)"
                        );
                    }
                    let _ = i;
                }
                drop(p);
                for (ino, en, why) in refuse {
                    self.blk_refuse(ino, en, why);
                }
            }
            Err(e) => {
                rt.n_fail.fetch_add(1, Ordering::Relaxed);
                eprintln!(
                    "bloom: block commit failed ({} entries, {} B): {e}",
                    s.entries.len(),
                    s.data.len()
                );
                let en = e.raw_os_error().unwrap_or(libc::EIO);
                {
                    let mut p = rt.pend.lock().unpoison();
                    for i in per.keys() {
                        p.err.entry(*i).or_insert(en);
                    }
                }
                for i in per.keys() {
                    self.blk_refuse(*i, en, "commit failed");
                }
            }
        }
        {
            let mut p = rt.pend.lock().unpoison();
            for i in per.keys() {
                p.committing.remove(i);
                if s.seq != 0 {
                    let empty = if let Some(q) = p.order.get_mut(i) {
                        q.retain(|x| *x != s.seq);
                        q.is_empty()
                    } else {
                        false
                    };
                    if empty {
                        p.order.remove(i);
                    }
                }
            }
        }
        for (ino, k) in per {
            self.blk_release(ino, k);
        }
        {
            let mut p = rt.pend.lock().unpoison();
            p.inflight -= 1;
        }
        rt.cv.notify_all();
    }
    pub(crate) fn note_own_ctime(&self, ino: u64, ctime_ns: i64) {
        let mut m = self.stream.blk.own_ctimes.lock().unpoison();
        if m.len() > 200_000 {
            m.clear();
        }
        let v = m.entry(ino).or_default();
        if v.len() >= 8 {
            v.pop_front();
        }
        v.push_back(ctime_ns);
    }
    /// Entries the server refused as STALE whose ctime move is EXPLAINED by this client's own traffic (a rename, a setattr, an mtime re-apply executed by a batch flush or a commit; the server's current ctime is one this client produced, or a local metadata operation of the file was requested meanwhile): the bytes of a closed, write-behind file cannot be refused to anybody any more, so the file's real ctime is learned and the entries are said again, ONCE. Every other ESTALE is a REAL conflict (another writer touched the file): it is never overwritten (last writer wins would silently defeat the precondition); the file keeps a sticky error and the process exits with status 75. BLOOM_BLOCK_STRICT_CTIME=1: no retry at all.
    fn blk_retry_stale(&self, ctx: &Context, s: &Sealed, mut res: Vec<(u64, i32)>) -> Vec<(u64, i32)> {
        let strict = std::env::var_os("BLOOM_BLOCK_STRICT_CTIME").is_some();
        let idx: Vec<usize> = res
            .iter()
            .enumerate()
            .filter(|(_, (_, e))| *e == ESTALE_OWN)
            .map(|(i, _)| i)
            .collect();
        let fold = |v: &mut Vec<(u64, i32)>| {
            for r in v.iter_mut() {
                if r.1 == ESTALE_OWN {
                    r.1 = libc::ESTALE;
                }
            }
        };
        if idx.is_empty() || res.len() != s.entries.len() || strict {
            fold(&mut res);
            return res;
        }
        self.stream
            .blk
            .n_estale_retry
            .fetch_add(idx.len() as u64, Ordering::Relaxed);
        for &i in &idx {
            let ino = res[i].0;
            let req = pb::GetAttrReq {
                ctx: self.ctx(ctx),
                ino,
            };
            if let Ok(ga) = self.call("get_attr", |mut c| {
                let req = req.clone();
                async move { c.get_attr(req).await }
            }) {
                self.blk_learn_ctime(ino, ga.ctime_ns);
            }
        }
        let sub = Sealed {
            sha256: s.sha256,
            data: s.data.clone(),
            entries: idx.iter().map(|&i| s.entries[i].clone()).collect(),
            seq: s.seq,
        };
        if let Ok(r2) = self.blk_upload_commit(ctx, &sub) {
            if r2.len() == idx.len() {
                for (k, &i) in idx.iter().enumerate() {
                    res[i] = r2[k];
                }
            }
        }
        fold(&mut res);
        res
    }
    /// new data for the file: a modification time the user set earlier no longer describes it (a later utimensat sets it again)
    pub(crate) fn blk_forget_mtime(&self, ino: u64) {
        self.stream.blk.mtimes.lock().unpoison().remove(&ino);
    }
    /// the ctime the server reported for a file we are about to write (GetAttr): the baseline of the next commit's precondition
    pub(crate) fn blk_learn_ctime(&self, ino: u64, ctime_ns: i64) {
        if ctime_ns != 0 && self.blk_cfg_on() {
            self.stream.blk.ctimes.lock().unpoison().insert(ino, ctime_ns);
        }
    }
    /// a local metadata operation moved (or will move) this file's ctime: the remembered one is no longer a valid precondition
    pub(crate) fn blk_forget_ctime(&self, ino: u64) {
        if self.blk_cfg_on() {
            self.stream.blk.ctimes.lock().unpoison().remove(&ino);
            *self.stream.blk.cgens.lock().unpoison().entry(ino).or_insert(0) += 1;
        }
    }
    pub(crate) fn blk_forget_all_ctimes(&self) {
        if self.blk_cfg_on() {
            self.stream.blk.ctimes.lock().unpoison().clear();
            self.stream.blk.cgen_all.fetch_add(1, Ordering::SeqCst);
        }
    }
    /// remember the whole content of a small file this mount just wrote (cap 32 MiB, oldest first)
    pub(crate) fn blk_recent_put(&self, ino: u64, size: u64, content: Vec<u8>) {
        let mut g = self.stream.blk.recent.lock().unpoison();
        if let Some((_, old)) = g.0.remove(&ino) {
            g.2 = g.2.saturating_sub(old.len());
            g.1.retain(|i| *i != ino);
        }
        g.2 += content.len();
        g.0.insert(ino, (size, Arc::new(content)));
        g.1.push_back(ino);
        while g.2 > (32 << 20) {
            match g.1.pop_front() {
                Some(i) => {
                    if let Some((_, c)) = g.0.remove(&i) {
                        g.2 = g.2.saturating_sub(c.len());
                    }
                }
                None => break,
            }
        }
    }
    /// a PERMANENT refusal of a file's data by the server (quota, a refused entry, a failed commit, a conflict): the file is not stored. Sticky for this mount: getattr/read/open answer EIO, write the refusal errno, flush/fsync EIO after the first report, exit status 75. The size this mount wrote is never kept as if it were stored.
    pub(crate) fn blk_refuse(&self, ino: u64, errno: i32, why: &str) {
        let rt = &self.stream.blk;
        rt.refused.lock().unpoison().entry(ino).or_insert(errno);
        *rt.n_refused.lock().unpoison().entry(errno).or_insert(0) += 1;
        eprintln!(
            "bloom: REFUSED {} errno={errno} ({why}): the file is NOT stored; sticky error for getattr/read/open/write/flush/fsync, exit status 75",
            self.file_desc(ino)
        );
        for l in crate::pidlog_ino(ino, 25) {
            eprintln!("bloom: REFUSED_HIST ino={ino} {l}");
        }
        self.blk_forget_recent(ino);
        rt.wsize.lock().unpoison().remove(&ino);
        rt.bump_epoch(ino);
        rt.plans.lock().unpoison().remove(&ino);
        if let Some(n) = self.nodes.lock().unpoison().get_mut(&ino) {
            n.attr = None;
        }
    }
    /// BLOOM_READ_VERIFY: the facts of a read that came back different from the in-memory copy of a just-written file (names and counters, no content)
    pub(crate) fn blk_mismatch_facts(&self, ino: u64) -> String {
        let rt = &self.stream.blk;
        let name = self.bat_name_of(ino);
        let plan = rt
            .plans
            .lock()
            .unpoison()
            .get(&ino)
            .map(|(t, p)| format!("cached(age_ms={} size={})", t.elapsed().as_millis(), p.size))
            .unwrap_or_else(|| "none".to_string());
        format!(
            "name={} epoch={} plan={} staged_bytes={} ms_since_stage={} ms_since_last_commit_ack={} rd_why(inactive/staged/noplan/big/stale)={}/{}/{}/{}/{}",
            name.unwrap_or_else(|| "?".to_string()),
            rt.epoch_of(ino),
            plan,
            rt.staged(ino),
            rt.stage_at
                .lock()
                .unpoison()
                .get(&ino)
                .map_or(-1, |t| t.elapsed().as_millis() as i64),
            rt.last_commit_ack
                .lock()
                .unpoison()
                .map_or(-1, |t| t.elapsed().as_millis() as i64),
            rt.rdw[0].load(Ordering::Relaxed),
            rt.rdw[1].load(Ordering::Relaxed),
            rt.rdw[2].load(Ordering::Relaxed),
            rt.rdw[3].load(Ordering::Relaxed),
            rt.rdw[4].load(Ordering::Relaxed)
        )
    }
    pub(crate) fn blk_refused(&self, ino: u64) -> Option<i32> {
        self.stream.blk.refused.lock().unpoison().get(&ino).copied()
    }
    pub(crate) fn blk_recent_get(&self, ino: u64) -> Option<(u64, Arc<Vec<u8>>)> {
        self.stream.blk.recent.lock().unpoison().0.get(&ino).cloned()
    }
    pub(crate) fn blk_forget_recent(&self, ino: u64) {
        self.stream.blk.pubsize.lock().unpoison().remove(&ino); // a truncate / refusal / forget: the published size is no longer a lower bound
        let mut g = self.stream.blk.recent.lock().unpoison();
        if let Some((_, old)) = g.0.remove(&ino) {
            g.2 = g.2.saturating_sub(old.len());
            g.1.retain(|i| *i != ino);
        }
    }
    /// called by setattr when the caller sets the modification time of a file of a block volume
    pub(crate) fn blk_note_mtime(&self, ino: u64, mtime_ns: i64) {
        if self.blk_cfg_on() {
            if dbg() {
                eprintln!(
                    "BLKDBG note ino={ino} t={mtime_ns} at={} core={:p}",
                    now_ms(),
                    self as *const Core
                );
            }
            self.stream.blk.pend.lock().unpoison().wtime.remove(&ino);
            let mut m = self.stream.blk.mtimes.lock().unpoison();
            if m.len() > 200_000 {
                m.clear();
            }
            m.insert(ino, mtime_ns);
            if dbg() {
                eprintln!("BLKDBG noted ino={ino} map_len={}", m.len());
            }
        }
    }
    /// PrepareUpload(block) -> hedged PUT -> CommitBlock; one renewal of an expired URL, one re-upload after `missing`
    fn blk_upload_commit(&self, ctx: &Context, s: &Sealed) -> io::Result<Vec<(u64, i32)>> {
        use crate::direct as d;
        let rt = &self.stream.blk;
        let tr = self.cs_transport();
        let hdrs = |h: &[pb::Header]| -> Vec<(String, String)> {
            h.iter().map(|x| (x.name.clone(), x.value.clone())).collect()
        };
        let mut uploaded_once = false;
        for attempt in 0..3 {
            let mut put_round = 0;
            loop {
                let req = pb::PrepareUploadReq {
                    ctx: self.ctx(ctx),
                    extents: vec![s.upload_spec()],
                };
                let r = {
                    let _pp = crate::phasetrace::span("blk_prepare_upload");
                    self.call("prepare_upload", |mut c| {
                        let req = req.clone();
                        async move { c.prepare_upload(req).await }
                    })?
                };
                let tg = r
                    .targets
                    .into_iter()
                    .next()
                    .filter(|t| t.sha256[..] == s.sha256[..])
                    .ok_or_else(|| io::Error::from_raw_os_error(libc::EIO))?;
                if tg.exists {
                    rt.n_exists.fetch_add(1, Ordering::Relaxed);
                    break;
                }
                if tg.method != "PUT" || tg.url.is_empty() {
                    return Err(io::Error::from_raw_os_error(libc::EIO));
                }
                let put_res = {
                    let _pt = crate::phasetrace::span("blk_put");
                    if let Some(ms) = put_delay_ms() {
                        std::thread::sleep(std::time::Duration::from_millis(ms));
                    }
                    tr.put_hedged(&tg.url, &hdrs(&tg.headers), &s.data)
                }; // BLOOM_BLOCK_PUT_DELAY_MS: test knob (an artificially slow object store), never set in production
                match put_res {
                    Ok(()) => {
                        rt.n_put_bytes.fetch_add(s.data.len() as u64, Ordering::Relaxed);
                        uploaded_once = true;
                        break;
                    }
                    Err(e) if e.kind == d::Kind::Expired && put_round == 0 => {
                        put_round += 1;
                        continue;
                    }
                    Err(e) => {
                        eprintln!("bloom: block PUT failed: {e}");
                        return Err(io::Error::from_raw_os_error(libc::EIO));
                    }
                }
            }
            let mut req = s.commit_req(self.ctx(ctx));
            // the size publish carries the mtime: the one the user SET wins; snapshot it as late as possible (after the PUT) and fix it afterwards if it changed during the commit
            // EVERY entry of a file carries the time this mount holds for it (a server that stamps mtime on every applied entry stamps this instead of NOW; 0 = the mount has no value, the server's clock is right then)
            let snap: HashMap<u64, i64> = {
                let m = self.stream.blk.mtimes.lock().unpoison();
                req.entries
                    .iter()
                    .filter_map(|e| m.get(&e.ino).map(|t| (e.ino, *t)))
                    .collect()
            };
            for e in req.entries.iter_mut() {
                if let Some(t) = snap.get(&e.ino) {
                    e.mtime_ns = *t;
                }
            }
            {
                let p = rt.pend.lock().unpoison();
                for e in req.entries.iter_mut() {
                    if !snap.contains_key(&e.ino) {
                        if let Some(t) = p.wtime.get(&e.ino) {
                            e.mtime_ns = *t;
                        }
                    }
                }
            } // no time set by the user: the stamp of the write (what the mount already showed), so before and after the commit the mtime is the same
            // the precondition goes on the FIRST entry of a file in this request only: every applied entry bumps the file's ctime, so a second entry of the same file in the same transaction
            // would be answered ESTALE by the file's own first entry and silently dropped
            {
                let c = self.stream.blk.ctimes.lock().unpoison();
                let mut seen = std::collections::HashSet::new();
                for e in req.entries.iter_mut() {
                    if seen.insert(e.ino) && e.publish_size {
                        if let Some(t) = c.get(&e.ino) {
                            e.expect_ctime_ns = *t;
                        }
                    }
                }
            }
            if dbg() {
                for e in req.entries.iter() {
                    eprintln!(
                        "BLKDBG commit publish={} ino={ino} sent={} snap={:?} at={} core={:p} map_len={}",
                        e.publish_size,
                        e.mtime_ns,
                        snap.get(&e.ino),
                        now_ms(),
                        self as *const Core,
                        self.stream.blk.mtimes.lock().unpoison().len(),
                        ino = e.ino
                    );
                }
            }
            let g_all = rt.cgen_all.load(Ordering::SeqCst);
            let g_ino: HashMap<u64, u64> = {
                let g = rt.cgens.lock().unpoison();
                req.entries
                    .iter()
                    .map(|e| (e.ino, g.get(&e.ino).copied().unwrap_or(0)))
                    .collect()
            };
            // every inode named by this commit must exist on the server: wait for an in-flight Batch (bat_sync) and, if a Create of one of them is still queued (a file created after the first bat_sync of blk_run), send the queue first
            if self.opt.batch {
                for _ in 0..4 {
                    self.bat_sync()?;
                    let inos: Vec<u64> = req.entries.iter().map(|e| e.ino).collect();
                    let pending = self.bat_unsent_creates(&inos);
                    if pending.is_empty() {
                        break;
                    }
                    rt.n_commit_before_create.fetch_add(1, Ordering::Relaxed);
                    eprintln!(
                        "bloom: COMMIT_BEFORE_CREATE {} inode(s) of this commit have a Create that was still queued (first {:?}): the batch is sent before the commit",
                        pending.len(),
                        &pending[..pending.len().min(4)]
                    );
                }
            }
            let r = {
                let _pc = crate::phasetrace::span("blk_commit_rpc");
                self.call("commit_block", |mut c| {
                    let req = req.clone();
                    async move { c.commit_block(req).await }
                })?
            };
            if r.applied {
                let mut reapplied: std::collections::HashSet<u64> = std::collections::HashSet::new();
                let now: Vec<(u64, i64)> = {
                    let m = self.stream.blk.mtimes.lock().unpoison();
                    let mut v: HashMap<u64, i64> = HashMap::new();
                    for e in req.entries.iter() {
                        if let Some(t) = m.get(&e.ino).filter(|t| snap.get(&e.ino) != Some(*t)) {
                            v.insert(e.ino, *t);
                        }
                    }
                    v.into_iter().collect()
                };
                for (ino, t) in now {
                    // a utimensat arrived while this commit was in flight and may have been applied BEFORE it: say it again
                    let rq = pb::SetAttrReq {
                        ctx: self.ctx(ctx),
                        ino,
                        mask: 32,
                        mode: 0,
                        uid: 0,
                        gid: 0,
                        size: 0,
                        atime_ns: 0,
                        mtime_ns: t,
                    };
                    match self.call("set_attr", |mut c| {
                        let rq = rq.clone();
                        async move { c.set_attr(rq).await }
                    }) {
                        Ok(a) => {
                            if a.ctime_ns != 0 {
                                self.note_own_ctime(ino, a.ctime_ns);
                            }
                        }
                        Err(e) => swallow("block-commit mtime re-apply", &e),
                    }
                    reapplied.insert(ino); // that SetAttr moved the file's ctime AFTER the commit's result: the result's ctime is stale
                }
                {
                    let gens = rt.cgens.lock().unpoison();
                    let mut c = self.stream.blk.ctimes.lock().unpoison();
                    if c.len() > 200_000 {
                        c.clear();
                    }
                    let moved_all = rt.cgen_all.load(Ordering::SeqCst) != g_all;
                    // an applied entry whose result carries NO ctime (the server reports it for the entries that publish the size) still moved the file's ctime: the baseline is unknown now, never the older one
                    for x in &r.results {
                        if x.ino != 0 && x.ctime_ns == 0 && x.status == 0 {
                            c.remove(&x.ino);
                        }
                    }
                    for x in &r.results {
                        if x.ino != 0 && x.ctime_ns != 0 && (x.status == 0 || x.status == libc::ESTALE as u32) {
                            // learned only if no local metadata operation touched the file since this commit started (the ctime in the result would already be stale)
                            if !moved_all
                                && !reapplied.contains(&x.ino)
                                && gens.get(&x.ino).copied().unwrap_or(0) == g_ino.get(&x.ino).copied().unwrap_or(0)
                            {
                                c.insert(x.ino, x.ctime_ns);
                            } else {
                                c.remove(&x.ino);
                            }
                        }
                    }
                }
                // remember the ctimes this client produced; classify every ESTALE: ours (retry once) or somebody else's (a real conflict)
                for x in &r.results {
                    if x.status == 0 && x.ino != 0 && x.ctime_ns != 0 {
                        self.note_own_ctime(x.ino, x.ctime_ns);
                    }
                }
                let moved_all = rt.cgen_all.load(Ordering::SeqCst) != g_all;
                let out: Vec<(u64, i32)> = r.results.iter().map(|x| {
                    if x.status != libc::ESTALE as u32 { return (x.ino, x.status as i32); }
                    // the server's ESTALE answer does not carry the file's current ctime (ctime_ns = 0): ask for it, then decide whether it is a ctime this mount produced
                    let cur = if x.ctime_ns != 0 { x.ctime_ns } else {
                        let req = pb::GetAttrReq { ctx: self.ctx(ctx), ino: x.ino };
                        self.call("get_attr", |mut c| { let req = req.clone(); async move { c.get_attr(req).await } }).map(|a| a.ctime_ns).unwrap_or(0)
                    };
                    let own = moved_all || reapplied.contains(&x.ino)
                        || rt.cgens.lock().unpoison().get(&x.ino).copied().unwrap_or(0) != g_ino.get(&x.ino).copied().unwrap_or(0)
                        || rt.own_ctimes.lock().unpoison().get(&x.ino).map_or(false, |v| v.contains(&cur))
                        || (self.opt.batch && self.bat_has_ops(x.ino));
                    if !own {
                        let expected = req.entries.iter().find(|e| e.ino == x.ino && e.expect_ctime_ns != 0).map(|e| e.expect_ctime_ns);
                        let ownl = rt.own_ctimes.lock().unpoison().get(&x.ino).cloned().unwrap_or_default();
                        eprintln!("bloom: ESTALE_FOREIGN ino={} expected_ctime_ns={:?} server_ctime_ns={} (from GetAttr when the answer had none) server_minus_expected_ms={:?} own_ctimes_known={} moved_all={moved_all} cgen_moved={} reapplied={} bat_ops={} {}", x.ino, expected, cur,
                            expected.map(|e| (cur - e) / 1_000_000), ownl.len(), rt.cgens.lock().unpoison().get(&x.ino).copied().unwrap_or(0) != g_ino.get(&x.ino).copied().unwrap_or(0), reapplied.contains(&x.ino), self.opt.batch && self.bat_has_ops(x.ino), if self.opt.batch { self.bat_ino_history(x.ino) } else { String::new() });
                    }
                    (x.ino, if own { ESTALE_OWN } else { libc::ESTALE })
                }).collect();
                return Ok(out);
            }
            if !r.missing {
                return Err(io::Error::from_raw_os_error(libc::EIO));
            }
            rt.n_reput.fetch_add(1, Ordering::Relaxed);
            if attempt == 2 {
                break;
            }
        }
        let _ = uploaded_once;
        Err(io::Error::from_raw_os_error(libc::EIO))
    }
    /// seal the open pack (if it holds `ino` when given, or at all when None) and run it in this thread
    pub(crate) fn blk_delay_run_for_test(&self, seq: u64, ms: u64) {
        self.stream.blk.pend.lock().unpoison().test_delay = (seq, ms);
    }
    pub(crate) fn blk_seal_for_test(&self, ino: u64) {
        self.blk_seal_run(Some(ino), Why::Fsync);
    }
    fn blk_seal_run(&self, only: Option<u64>, why: Why) {
        let _p = crate::phasetrace::span("blk_seal_run");
        let rt = &self.stream.blk;
        let taken = {
            let mut st = rt.pack.lock().unpoison();
            if st.pack.is_empty() || only.map_or(false, |i| !st.pack.holds(i)) {
                None
            } else {
                let cfg = *rt.cfg.lock().unpoison();
                let p = std::mem::replace(&mut st.pack, Pack::new(cfg));
                st.since = None;
                let mut sl = p.seal();
                self.blk_register(&mut sl);
                Some((sl, st.ctx))
            }
        };
        if let Some((s, ctx)) = taken {
            if matches!(why, Why::Barrier) {
                *BARRIER_OPS.lock().unpoison().entry(crate::cur_op()).or_insert(0) += 1;
            }
            self.blk_run(s, ctx, why, false);
        }
    }
    /// everything this inode staged is committed (sealing the pack when it holds the inode); returns the sticky error of those commits
    /// bytes of this file are staged in a pack / upload that is not committed yet: only this mount's own attributes know the written size
    pub(crate) fn blk_has_staged(&self, ino: u64) -> bool {
        self.blk_cfg_on() && self.stream.blk.staged(ino) > 0
    }
    pub(crate) fn blk_touched(&self, ino: u64) -> bool {
        self.blk_cfg_on() && self.stream.blk.touched.lock().unpoison().contains(&ino)
    }
    /// the attributes of a regular file that has staged, not yet committed bytes: the size this mount wrote (the server and the Batch overlay still carry the size of its creation). Every reply that gives the kernel attributes (lookup, readdirplus, create, getattr) goes through here: the kernel trusts the size of any of them for the whole entry/attribute timeout, and a mmap of the file uses it.
    /// THE ONE place that makes an attribute fit for the kernel on a block volume: a file this mount is still writing (open stream) or whose bytes are staged in the pack is at least as big as this mount wrote it (the overlay / server attribute still says the size of its creation, and the kernel caches whatever a reply says for the attribute timeout). EVERY handler that returns an attribute or an entry goes through here (getattr, lookup, readdirplus, create, mkdir, mknod, symlink, link, setattr, ...): a new handler must too (tests: blocks_batch_every_handler_...).
    pub(crate) fn out_attr(&self, who: &'static str, a: &mut pb::Attr) {
        let before = a.size;
        self.out_attr_inner(who, a);
        if crate::rpc_trace_on() && a.mode & libc::S_IFMT == libc::S_IFREG && (a.size == 0 || a.size != before) {
            let (op, d) = crate::cur_desc();
            crate::tr_line(&format!(
                "ATTR who={who} ino={} size={} was={before} ctime={} last_tr={}-{} op={op} {d}",
                a.ino,
                a.size,
                a.ctime_ns,
                crate::tr_mount(),
                crate::tr_last()
            ));
        }
    }
    fn out_attr_inner(&self, who: &'static str, a: &mut pb::Attr) {
        if !self.blk_cfg_on() || a.mode & libc::S_IFMT != libc::S_IFREG {
            return;
        }
        if let Some(sz) = self.stream_known_size(a.ino) {
            if sz > a.size {
                a.size = sz;
                a.blocks = (sz + 511) / 512;
            }
        }
        self.blk_fix_attr(a);
        if let Some((ps, at, pc)) = self.stream.blk.pubsize.lock().unpoison().get(&a.ino).copied() {
            if a.size < ps {
                // the floor only corrects a reply that does NOT yet show our commit (its ctime is not newer than the ctime our own commit stamped): a reply with a NEWER ctime describes a later server state (the file was truncated / rewritten after our publish) and is trusted
                if pc != 0 && a.ctime_ns > pc {
                    let n = DIAG[23].fetch_add(1, Ordering::Relaxed);
                    if n < 20 {
                        eprintln!(
                            "bloom: PUBFLOOR_SKIP handler={who} ino={} size_in_reply={} published={ps} floor_ctime_ns={pc} reply_ctime_ns={} ms_since_commit_ack={}: the reply is newer than our publish, trusted",
                            a.ino,
                            a.size,
                            a.ctime_ns,
                            at.elapsed().as_millis()
                        );
                    }
                } else {
                    let n = self.stream.blk.n_pub_patched.fetch_add(1, Ordering::Relaxed);
                    {
                        let ms = at.elapsed().as_millis();
                        dg(
                            if ms < 1000 {
                                13
                            } else if ms < 60_000 {
                                14
                            } else {
                                15
                            },
                            1,
                        );
                    }
                    if n < 60 {
                        eprintln!(
                            "bloom: PUBFLOOR handler={who} ino={} size_in_reply={} published={ps} floor_ctime_ns={pc} ms_since_commit_ack={} staged={} reply_mtime_ns={} reply_ctime_ns={} own_ctime={:?} now_ns={} {}",
                            a.ino,
                            a.size,
                            at.elapsed().as_millis(),
                            self.stream.blk.staged(a.ino) > 0,
                            a.mtime_ns,
                            a.ctime_ns,
                            self.stream.blk.ctimes.lock().unpoison().get(&a.ino).copied(),
                            Core::now_ns(),
                            if self.opt.batch {
                                self.bat_ino_history(a.ino)
                            } else {
                                String::new()
                            }
                        );
                    }
                    a.size = ps;
                    a.blocks = (ps + 511) / 512;
                }
            }
        }
        // diagnostics: an attribute of size 0 handed to the kernel for a file this mount wrote (staged or an in-memory copy exists) is what a later mmap turns into 'memory map must have a non-zero length'
        if a.size == 0
            && (self.blk_recent_get(a.ino).map_or(false, |(sz, _)| sz > 0)
                || self.stream.blk.stage_at.lock().unpoison().contains_key(&a.ino))
        {
            self.stream.blk.n_zero_attr.fetch_add(1, Ordering::Relaxed);
            eprintln!(
                "bloom: ZERO2 handler={who} ino={} size=0 but this mount wrote it: staged={} wsize={:?} recent={:?} {}",
                a.ino,
                self.blk_has_staged(a.ino),
                self.blk_written_size(a.ino),
                self.blk_recent_get(a.ino).map(|(s, _)| s),
                if self.opt.batch {
                    self.bat_ino_history(a.ino)
                } else {
                    String::new()
                }
            );
        }
        {
            let (mut m, mut c) = (a.mtime_ns, a.ctime_ns);
            self.blk_stamp_times(a.ino, &mut m, &mut c);
            a.mtime_ns = m;
            a.ctime_ns = c;
        } // times move at the write / at an own change, never backwards
    }
    pub(crate) fn blk_zero2_diag_for_test(&self, ino: u64) {
        self.stream
            .blk
            .stage_at
            .lock()
            .unpoison()
            .insert(ino, std::time::Instant::now()); // "this mount wrote it"
        let mut a = pb::Attr {
            ino,
            mode: libc::S_IFREG | 0o644,
            size: 0,
            ..Default::default()
        };
        self.out_attr("test", &mut a);
    }
    pub(crate) fn blk_fix_attr(&self, a: &mut pb::Attr) {
        if !self.blk_cfg_on() || a.mode & libc::S_IFMT != libc::S_IFREG || self.stream.blk.staged(a.ino) == 0 {
            return;
        }
        if let Some(ws) = self.stream.blk.wsize.lock().unpoison().get(&a.ino).copied() {
            if ws > a.size {
                a.size = ws;
                a.blocks = (a.size + 511) / 512;
            }
        }
    }
    /// the size this mount published for the file, as a floor for a reply whose ctime is `reply_ctime_ns` (a reply newer than our own publish is trusted: None)
    /// the content of the file changes behind the plan cache (truncate, O_TRUNC): a read plan fetched before it (TTL 2 s) still points at rows the server has dropped, and the bytes of the old blocks would be served again (stale data after shrink-then-grow)
    pub(crate) fn blk_invalidate_plan(&self, ino: u64) {
        if self.blk_cfg_on() {
            let rt = &self.stream.blk;
            rt.bump_epoch(ino);
            rt.plans.lock().unpoison().remove(&ino);
        }
    }
    /// the times of a file this mount changed: the mtime moves at the write (this mount's clock, the one sent as the entry mtime), the ctime at the write or at an own change; neither goes backwards across the client and the server clock
    pub(crate) fn blk_stamp_times(&self, ino: u64, mtime: &mut i64, ctime: &mut i64) {
        if !self.blk_cfg_on() {
            return;
        }
        let mut p = self.stream.blk.pend.lock().unpoison();
        if let Some(t) = p.wtime.get(&ino).copied() {
            if *mtime < t {
                *mtime = t;
            }
            if *ctime < t {
                *ctime = t;
            }
        }
        if let Some(h) = p.hwc.get_mut(&ino) {
            if *ctime < *h {
                *ctime = *h;
            }
            *h = *ctime;
        }
    }
    /// an own change of the attributes (chmod, chown, utimens, truncate): the ctime lands strictly above everything this mount showed so far
    pub(crate) fn blk_note_own_change(&self, ino: u64) {
        if !self.blk_cfg_on() {
            return;
        }
        let mut p = self.stream.blk.pend.lock().unpoison();
        if p.hwc.len() > 200_000 {
            p.hwc.clear();
        }
        let now = Core::now_ns();
        let h = p.hwc.entry(ino).or_insert(0);
        *h = (*h + 1).max(now);
    }
    pub(crate) fn blk_wtime(&self, ino: u64) -> Option<i64> {
        if !self.blk_cfg_on() {
            return None;
        }
        self.stream.blk.pend.lock().unpoison().wtime.get(&ino).copied()
    }
    pub(crate) fn blk_pubsize(&self, ino: u64, reply_ctime_ns: i64) -> Option<u64> {
        if !self.blk_cfg_on() {
            return None;
        }
        self.stream
            .blk
            .pubsize
            .lock()
            .unpoison()
            .get(&ino)
            .filter(|(_, _, pc)| *pc == 0 || reply_ctime_ns <= *pc)
            .map(|(s, _, _)| *s)
    }
    /// diagnostic (bloom: STAT, 'mem ...'): how big the mount's own structures are (a long-lived mount: which one grows?)
    pub(crate) fn mem_state(&self) -> String {
        let rt = &self.stream.blk;
        let (re, rb) = {
            let g = rt.recent.lock().unpoison();
            (g.0.len(), g.2)
        };
        let (be, bk, bn, br, bka) = self.bat_sizes();
        format!(
            "mem nodes={} pubsize={} wsize={} recent={}/{}B stage_at={} plans={} cache={}/{}B hits={} miss={} evict={} plan_hit={} plan_miss={} rd_sizes(4k/16k/64k/128k/512k/more)={}/{}/{}/{}/{}/{} pend_staged={} kp={} bat_ents={} bat_known={} bat_nodes={} bat_reaped={} bat_known_at={} dead={} unl={} xcache={}",
            self.nodes.lock().map(|g| g.len()).unwrap_or(0),
            rt.pubsize.lock().map(|g| g.len()).unwrap_or(0),
            rt.wsize.lock().map(|g| g.len()).unwrap_or(0),
            re,
            rb,
            rt.stage_at.lock().map(|g| g.len()).unwrap_or(0),
            rt.plans.lock().map(|g| g.len()).unwrap_or(0),
            rt.cache.bytes(),
            rt.cache.cap(),
            rt.cache.hits.load(Ordering::Relaxed),
            rt.cache.misses.load(Ordering::Relaxed),
            rt.cache.evictions.load(Ordering::Relaxed),
            PLAN_HIT.load(Ordering::Relaxed),
            PLAN_MISS.load(Ordering::Relaxed),
            RD_HIST[0].load(Ordering::Relaxed),
            RD_HIST[1].load(Ordering::Relaxed),
            RD_HIST[2].load(Ordering::Relaxed),
            RD_HIST[3].load(Ordering::Relaxed),
            RD_HIST[4].load(Ordering::Relaxed),
            RD_HIST[5].load(Ordering::Relaxed),
            rt.pend.lock().map(|g| g.staged.len()).unwrap_or(0),
            self.kp_clean.lock().map(|g| g.len()).unwrap_or(0),
            be,
            bk,
            bn,
            br,
            bka,
            rt.dead.lock().map(|g| g.len()).unwrap_or(0),
            rt.unl.lock().map(|g| g.len()).unwrap_or(0),
            self.xcache.lock().map(|g| g.len()).unwrap_or(0)
        )
    }
    pub(crate) fn blk_written_size(&self, ino: u64) -> Option<u64> {
        if !self.blk_cfg_on() {
            return None;
        }
        self.stream.blk.wsize.lock().unpoison().get(&ino).copied()
    }
    pub(crate) fn blk_wait_ino(&self, ino: u64, why: Why) -> io::Result<()> {
        let _p = crate::phasetrace::span("blk_wait_ino");
        let rt = &self.stream.blk;
        if rt.staged(ino) == 0 && rt.pend.lock().unpoison().err.get(&ino).is_none() {
            return Ok(());
        }
        let why = if FSYNC.with(|f| f.get()) { Why::Fsync } else { why };
        let deadline = self.stream.deadline.load(Ordering::Relaxed);
        loop {
            if rt.staged(ino) == 0 {
                break;
            }
            // GROUP COMMIT: while an upload is in flight the open pack keeps filling (other threads' files join it); the flusher that finds no upload running seals it
            let (holds, busy) = {
                let st = rt.pack.lock().unpoison();
                (st.pack.holds(ino), rt.pend.lock().unpoison().inflight > 0)
            };
            if holds && !busy {
                self.blk_seal_run(Some(ino), why);
                continue;
            }
            let p = rt.pend.lock().unpoison();
            if p.staged.get(&ino).copied().unwrap_or(0) == 0 {
                break;
            }
            let (_g, _) = rt.cv.wait_timeout(p, std::time::Duration::from_millis(25)).unpoison();
            if deadline != 0 && now_ms() > deadline {
                return Err(io::Error::from_raw_os_error(libc::ETIMEDOUT));
            }
        }
        let mut p = rt.pend.lock().unpoison();
        match p.err.remove(&ino) {
            Some(e) => Err(io::Error::from_raw_os_error(e)),
            None => Ok(()),
        }
    }
    /// (bytes, items) the block store still has to deliver: the open pack (its bytes, one item per entry), uploads and commits in flight, inodes
    /// with staged pieces, and files whose data failed or was refused (not stored: a flush fails while they are known)
    pub(crate) fn blk_pending(&self) -> (u64, u64) {
        let rt = &self.stream.blk;
        let (pb, pe) = {
            let st = rt.pack.lock().unpoison();
            (st.pack.len() as u64, st.pack.entries().len() as u64)
        };
        let n = {
            let p = rt.pend.lock().unpoison();
            p.inflight + p.staged.len() + p.err.len()
        } as u64;
        let bad = rt.conflicts.lock().unpoison().len() as u64 + rt.refused.lock().unpoison().len() as u64;
        (pb, pe + n + bad)
    }
    /// the files a failed blk_drain_all is about: errored, in conflict, refused or still staged (sorted, distinct)
    pub(crate) fn blk_undelivered(&self) -> Vec<u64> {
        let rt = &self.stream.blk;
        let mut v: Vec<u64> = {
            let p = rt.pend.lock().unpoison();
            p.err.keys().chain(p.staged.keys()).copied().collect()
        };
        v.extend(rt.conflicts.lock().unpoison().iter().copied());
        v.extend(rt.refused.lock().unpoison().keys().copied());
        v.sort_unstable();
        v.dedup();
        v
    }
    /// exit: seal what is open and wait for every upload; false = something could not be delivered
    pub(crate) fn blk_drain_all(&self) -> bool {
        let rt = &self.stream.blk;
        self.blk_seal_run(None, Why::Exit);
        let deadline = self.stream.deadline.load(Ordering::Relaxed);
        let mut p = rt.pend.lock().unpoison();
        while p.inflight > 0 || !p.staged.is_empty() {
            let (g, _) = rt.cv.wait_timeout(p, std::time::Duration::from_millis(200)).unpoison();
            p = g;
            if deadline != 0 && now_ms() > deadline {
                return false;
            }
        }
        p.err.is_empty() && rt.conflicts.lock().unpoison().is_empty() && rt.refused.lock().unpoison().is_empty()
    }
    /// a timer thread seals a pack that sat unsent for the flush interval (a stalled producer must not leave bytes undelivered)
    pub(crate) fn blk_start_ticker(self: &Arc<Self>) {
        if self.stream.blk.ticker.swap(true, Ordering::SeqCst) {
            return;
        }
        let w = Arc::downgrade(self);
        std::thread::Builder::new()
            .name("bloom-block-timer".into())
            .spawn(move || {
                loop {
                    std::thread::sleep(std::time::Duration::from_millis(250));
                    let Some(c) = w.upgrade() else { break };
                    let due = {
                        let st = c.stream.blk.pack.lock().unpoison();
                        !st.pack.is_empty() && st.since.map_or(false, |t| t.elapsed() >= flush_idle())
                    };
                    if due {
                        c.blk_seal_run(None, Why::Timer);
                    }
                }
            })
            .ok();
    }
    /// the end of a streamed file at drain: gaps filled with the old bytes (or zeros past the size; max 64 MiB), a last chunk that ends inside old data merged with those bytes, the size published on the last piece
    pub(crate) fn blk_stage_tail(
        &self,
        ctx: &Context,
        ino: u64,
        acc_off: u64,
        mut acc: Vec<u8>,
        pending: &std::collections::BTreeMap<u64, Vec<u8>>,
        pub_size: u64,
        floor_size: u64,
    ) -> io::Result<()> {
        // this tail starts in a later chunk than the file's current short last chunk: that chunk must be rewritten whole first (the server refuses an entry right after a short row)
        if pub_size % CHUNK as u64 != 0 && acc_off >= pub_size.div_ceil(CHUNK as u64) * CHUNK as u64 {
            let floor = pub_size / CHUNK as u64 * CHUNK as u64;
            let mut old = self.blk_read_old(ctx, ino, floor, (pub_size - floor) as usize, pub_size)?;
            old.resize(CHUNK, 0);
            self.blk_push_sync(ctx, ino, floor / CHUNK as u64, &old, None);
        }
        let mut end = acc_off + acc.len() as u64;
        for (o, v) in pending {
            if *o > end {
                // the gap between the contiguous end and a later piece holds the file's OLD bytes below its size (an overwrite inside an existing file), zeros beyond it (a real hole)
                let gap = (*o - end) as usize;
                if gap > 64 << 20 {
                    return Err(io::Error::from_raw_os_error(libc::EFBIG));
                }
                let old = self.blk_read_old(ctx, ino, end, gap, pub_size)?;
                acc.extend_from_slice(&old);
                end = *o;
            }
            let skip = end.saturating_sub(*o) as usize;
            if skip < v.len() {
                acc.extend_from_slice(&v[skip..]);
                end = *o + v.len() as u64;
            }
        }
        if acc.is_empty() {
            return Ok(());
        }
        let end = acc_off + acc.len() as u64;
        if std::env::var_os("BLOOM_BLK_DEBUG").is_some() {
            eprintln!(
                "blk_stage_tail ino={ino} acc_off={acc_off} acc={} pub_size={pub_size}",
                acc.len()
            );
        }
        // the file will end at least at `floor_size` (gathered writes far past this tail are applied right after): this tail must then be a FULL chunk, never a short one in the middle of the file
        let target = pub_size.max(floor_size);
        if end % CHUNK as u64 != 0 && end < target {
            let upto = ((end / CHUNK as u64 + 1) * CHUNK as u64).min(target);
            let old = self.blk_read_old(ctx, ino, end, (upto - end) as usize, pub_size)?;
            acc.extend_from_slice(&old);
        }
        let end = acc_off + acc.len() as u64;
        let new_size = target.max(end);
        let mtime = self
            .nodes
            .lock()
            .unpoison()
            .get(&ino)
            .and_then(|n| n.attr.as_ref().map(|(a, _)| a.mtime_ns))
            .unwrap_or(0);
        let publish = if new_size > pub_size || end % CHUNK as u64 != 0 {
            Some(Publish {
                new_size,
                mtime_ns: mtime,
            })
        } else {
            None
        };
        // keep the in-memory copy of a small file current: a whole new file, or an append / overwrite merged into the copy we already hold
        if acc_off == 0 && acc.len() as u64 == new_size && acc.len() <= (1 << 20) {
            self.blk_recent_put(ino, new_size, acc.clone());
        } else if let Some((sz, old)) = self
            .blk_recent_get(ino)
            .filter(|(sz, old)| *sz == pub_size && acc_off as usize <= old.len())
        {
            let _ = sz;
            let mut c = old[..acc_off as usize].to_vec();
            c.extend_from_slice(&acc);
            if (c.len() as u64) < new_size && old.len() as u64 >= new_size {
                let from = c.len();
                c.extend_from_slice(&old[from..new_size as usize]);
            }
            if c.len() as u64 == new_size && c.len() <= (1 << 20) {
                self.blk_recent_put(ino, new_size, c);
            } else {
                self.blk_forget_recent(ino);
            }
        } else {
            self.blk_forget_recent(ino);
        }
        // until the commit lands, neither the server nor the Batch overlay knows this size (getattr and the mmap of a just-written object file depend on it)
        {
            let mut w = self.stream.blk.wsize.lock().unpoison();
            let e = w.entry(ino).or_insert(0);
            *e = (*e).max(new_size);
        }
        let cfg = *self.stream.blk.cfg.lock().unpoison();
        for (fc, b, pb) in split_for_packs(cfg, acc_off, &acc, publish) {
            self.blk_push_sync(ctx, ino, fc, &b, pb);
        }
        Ok(())
    }
    /// a write that is not part of a sequential stream (overwrite, random write): read-modify-write of the chunk range it touches, staged as a new pack entry
    /// The file is about to grow past its current end (ftruncate / fallocate / a write past it): if its last chunk is a SHORT row, rewrite that chunk whole in the same go (zero padded up to the new end or to the chunk end), publishing the new size on that entry: the server refuses an entry that comes right after a short row.
    pub(crate) fn blk_extend_tail(&self, ctx: &Context, ino: u64, new_size: u64) -> io::Result<()> {
        if !self.blk_active() {
            return Ok(());
        }
        if self.opt.batch {
            self.bat_sync()?;
            self.bat_drop_node(ino);
        }
        self.blk_wait_ino(ino, Why::Barrier)?;
        let req = pb::GetAttrReq {
            ctx: self.ctx(ctx),
            ino,
        };
        let ga = self.call("get_attr", |mut c| {
            let req = req.clone();
            async move { c.get_attr(req).await }
        })?;
        let (c, size) = (CHUNK as u64, ga.size);
        if new_size <= size || size % c == 0 {
            return Ok(());
        }
        let floor = size / c * c;
        let end = (floor + c).min(new_size);
        let mut bytes = self.blk_read_old(ctx, ino, floor, (size - floor) as usize, size)?;
        bytes.resize((end - floor) as usize, 0);
        self.blk_forget_recent(ino);
        self.blk_push_sync(
            ctx,
            ino,
            floor / c,
            &bytes,
            Some(Publish {
                new_size,
                mtime_ns: Core::now_ns(),
            }),
        );
        Ok(())
    }
    pub(crate) fn blk_overwrite(self: &Arc<Self>, ctx: &Context, ino: u64, off: u64, buf: &[u8]) -> io::Result<()> {
        self.blk_start_ticker();
        self.blk_overwrite_extents(ctx, ino, &[(off, buf.to_vec())], true)
    }
    /// read-modify-write of several byte ranges of one file (sorted by offset, non overlapping): ONE barrier (everything staged for the file is committed first), ONE GetAttr, one read of the old bytes per touched chunk range, one staged entry per range; the size is published once, on the last entry. `flush_first`: the caller is not already inside a flush of this file.
    pub(crate) fn blk_overwrite_extents(
        &self,
        ctx: &Context,
        ino: u64,
        ext: &[(u64, Vec<u8>)],
        flush_first: bool,
    ) -> io::Result<()> {
        if ext.is_empty() {
            return Ok(());
        }
        if self.opt.batch {
            self.bat_sync()?;
            self.bat_drop_node(ino);
        }
        if flush_first {
            self.flush_ino_core(ino)?;
        }
        self.blk_wait_ino(ino, Why::Barrier)?;
        let req = pb::GetAttrReq {
            ctx: self.ctx(ctx),
            ino,
        };
        let ga = self.call("get_attr", |mut c| {
            let req = req.clone();
            async move { c.get_attr(req).await }
        })?;
        let size = ga.size;
        self.blk_learn_ctime(ino, ga.ctime_ns);
        let c = CHUNK as u64;
        // groups of extents whose chunk ranges touch. When the file grows past its old end and that end is inside a short chunk, that chunk is rewritten as a full one (a short chunk is only legal at the end of the file): it joins the groups as an extent of no bytes
        let total_end0 = ext.iter().map(|(o, v)| *o + v.len() as u64).max().unwrap_or(0);
        let mut items: Vec<(u64, u64, Option<usize>)> = ext
            .iter()
            .enumerate()
            .map(|(k, (o, v))| (*o, *o + v.len() as u64, Some(k)))
            .collect();
        if total_end0 > size && size % c != 0 {
            let fl = size / c * c;
            items.push((fl, size, None));
        }
        items.sort_by_key(|i| (i.0, i.1));
        let mut groups: Vec<(u64, u64, Vec<usize>)> = Vec::new(); // (first chunk offset, end of the data, extent indexes)
        for (o, end, k) in &items {
            let first = *o / c * c;
            match groups.last_mut() {
                Some(g) if first <= g.1.div_ceil(c) * c => {
                    g.1 = g.1.max(*end);
                    if let Some(k) = k {
                        g.2.push(*k);
                    }
                }
                _ => groups.push((first, *end, k.iter().copied().collect())),
            }
        }
        let total_end = ext.iter().map(|(o, v)| *o + v.len() as u64).max().unwrap_or(0);
        let new_size = size.max(total_end);
        self.blk_forget_mtime(ino);
        let cfg = *self.stream.blk.cfg.lock().unpoison();
        let last = groups.len() - 1;
        // a group that is not the last one ends on the chunk grid (the zeros up to it are a real hole below the next group); the last one ends at the file end
        let ends: Vec<u64> = groups
            .iter()
            .enumerate()
            .map(|(gi, (_, gend, _))| {
                if gi < last {
                    gend.div_ceil(c) * c
                } else {
                    (gend.div_ceil(c) * c).min(size.max(*gend))
                }
            })
            .collect();
        // the new size is published by the FIRST entry that reaches past the old end (every later entry then lies inside the published size), and by the last entry when it is a short tail
        let first_beyond = if new_size > size {
            ends.iter().position(|e| *e > size)
        } else {
            None
        };
        // ONE plan of the committed state for the whole flush: taken now, before any group is staged; the old bytes of every group come from it
        let plan0: Option<Arc<pb::FilePlan>> = if groups.len() > 1
            && self.stream.blk.staged(ino) == 0
            && self.blk_recent_get(ino).map_or(true, |(sz, _)| sz != size)
        {
            self.stream
                .blk
                .me
                .get()
                .and_then(|w| w.upgrade())
                .and_then(|me| me.blk_get_plan(ctx, ino).ok().flatten())
                .filter(|p| p.size == size && p.size <= Self::PLAN_MAX)
        } else {
            None
        };
        for (gi, (first, _gend, idx)) in groups.iter().enumerate() {
            let range_end = ends[gi];
            let mut merged = match &plan0 {
                Some(p) => self.old_from_plan(ino, p, *first, (range_end - first) as usize, size)?,
                None => self.blk_read_old(ctx, ino, *first, (range_end - first) as usize, size)?,
            };
            for k in idx {
                let (o, v) = &ext[*k];
                merged[(*o - first) as usize..(*o - first) as usize + v.len()].copy_from_slice(v);
            }
            let publish = if Some(gi) == first_beyond || (gi == last && range_end % c != 0) {
                Some(Publish {
                    new_size,
                    mtime_ns: Core::now_ns(),
                })
            } else {
                None
            };
            for (fc, b, pb) in split_for_packs(cfg, *first, &merged, publish) {
                self.blk_push_sync(ctx, ino, fc, &b, pb);
            }
        }
        self.blk_forget_recent(ino); // the in-memory copy of a small file predates these ranges
        let mut ng = self.nodes.lock().unpoison();
        if let Some(n) = ng.get_mut(&ino) {
            if let Some((a, t)) = n.attr.as_mut() {
                a.size = a.size.max(total_end);
                a.mtime_ns = Core::now_ns();
                a.ctime_ns = a.mtime_ns;
                *t = std::time::Instant::now();
            }
            self.bump(n);
        }
        Ok(())
    }

    // ------------------------------------------------------------------------------------------------ read path
    fn blk_plan_ttl() -> std::time::Duration {
        std::time::Duration::from_millis(
            std::env::var("BLOOM_BLOCK_PLAN_TTL_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(2000),
        )
    }
    /// files up to this size are served by the block read path (bigger ones keep the sequential plan-window prefetch)
    const SMALL: u64 = 8 << 20;
    /// a single file is planned (and read through the block path) up to this size: big archives / libraries are read like small files (whole blocks into the cache), never by plain server Reads
    const PLAN_MAX: u64 = 512 << 20;
    /// a plan of a file bigger than this lives PLAN_LONG_TTL (the size / ctime checks of the read path bound the staleness)
    const PLAN_LONG: u64 = 64 << 20;
    /// remember the small files of a directory that was just listed (readdir plus carries their sizes)
    pub(crate) fn blk_note_dir(&self, all: &[pb::DirEntry]) {
        if !self.blk_active() {
            return;
        }
        let files: Vec<(u64, u64)> = all
            .iter()
            .filter(|e| e.kind == libc::DT_REG as u32)
            .filter_map(|e| {
                e.attr
                    .as_ref()
                    .filter(|a| a.size > 0 && a.size <= Self::SMALL)
                    .map(|a| (e.ino, a.size))
            })
            .collect();
        if files.len() < 2 {
            return;
        }
        let d = Arc::new(DirSib {
            files: files.clone(),
            planned: AtomicBool::new(false),
        });
        let mut m = self.stream.blk.siblings.lock().unpoison();
        if m.len() > 200_000 {
            m.clear();
        }
        for (i, _) in files {
            m.insert(i, d.clone());
        }
    }
    /// stores the plans whose per-file epoch is STILL the one seen before the fetch, checked under the plans lock: a stage/commit of the file (bump, then remove under this same lock) that lands between the fetch and the store can no longer leave an older plan behind. Returns the inos stored.
    fn blk_store_plans(&self, files: Vec<pb::FilePlan>, e0: &[(u64, u64)]) -> Vec<u64> {
        self.stream.blk.store_plans(files, e0)
    }
    fn blk_plan_many(&self, ctx: &Context, inos: Vec<u64>, per_file: u64) -> io::Result<Vec<pb::FilePlan>> {
        self.stream.blk.n_plan_rpcs.fetch_add(1, Ordering::Relaxed);
        let req = pb::ReadPlanManyReq {
            ctx: self.ctx(ctx),
            inos,
            per_file_max_bytes: per_file + 1,
            total_max_bytes: 0,
        };
        Ok(self
            .call("read_plan_many", |mut c| {
                let req = req.clone();
                async move { c.read_plan_many(req).await }
            })?
            .files)
    }
    fn blk_get_plan(self: &Arc<Self>, ctx: &Context, ino: u64) -> io::Result<Option<Arc<pb::FilePlan>>> {
        let rt = &self.stream.blk;
        if let Some((t, p)) = rt.plans.lock().unpoison().get(&ino) {
            let ttl = if p.size > Self::PLAN_LONG {
                std::time::Duration::from_secs(30)
            } else {
                Self::blk_plan_ttl()
            };
            if t.elapsed() < ttl {
                PLAN_HIT.fetch_add(1, Ordering::Relaxed);
                return Ok(Some(p.clone()));
            }
        }
        // a file the server could not plan completely (bigger than the limit) is not asked again for 30 s while its epoch and its fresh size are unchanged
        {
            let v = rt.plan_big.lock().unpoison().get(&ino).copied();
            if let Some((t, e, sz)) = v {
                let fresh = self.nodes.lock().unpoison().get(&ino).and_then(|n| {
                    n.attr
                        .as_ref()
                        .filter(|(_, at)| at.elapsed() < std::time::Duration::from_millis(1000))
                        .map(|(a, _)| a.size)
                });
                if t.elapsed() < std::time::Duration::from_secs(30)
                    && e == rt.epoch_of(ino)
                    && fresh.map_or(true, |s| s == sz)
                {
                    rt.rdw[3].fetch_add(1, Ordering::Relaxed);
                    return Ok(None);
                } else {
                    rt.plan_big.lock().unpoison().remove(&ino);
                }
            }
        }
        // first touch of a listed directory: plan the siblings in one call (the 256 around this file), prefetch the blocks they share in the background
        PLAN_MISS.fetch_add(1, Ordering::Relaxed);
        let sib = rt.siblings.lock().unpoison().get(&ino).cloned();
        let inos: Vec<u64> = match &sib {
            Some(d) if !d.planned.swap(true, Ordering::SeqCst) => {
                let pos = d.files.iter().position(|f| f.0 == ino).unwrap_or(0);
                let s = pos / 256 * 256;
                d.files[s..(s + 256).min(d.files.len())].iter().map(|f| f.0).collect()
            }
            _ => vec![ino],
        };
        let many = inos.len() > 1;
        let e0: Vec<(u64, u64)> = inos.iter().map(|i| (*i, rt.epoch_of(*i))).collect();
        let files = self.blk_plan_many(ctx, inos, if many { Self::SMALL } else { Self::PLAN_MAX })?;
        // a commit (or a stage) of a file moved while its plan was being fetched: that plan may describe the file as it was BEFORE (an empty file for bytes written a moment ago): drop it, the plain Read answers. Plans of the other files of the call (and of the files nobody touched) stay.
        let files: Vec<pb::FilePlan> = files
            .into_iter()
            .filter(|f| {
                e0.iter()
                    .find(|x| x.0 == f.ino)
                    .map_or(false, |x| rt.epoch_of(f.ino) == x.1)
            })
            .collect();
        let mut files = files;
        // the server would not plan a big file in ONE reply (per_file limit): complete the plan with ReadPlan continuations (<= 64 MiB each, the server's own per-call cap) instead of sending every read of the file to the plain Read path
        if !many {
            if let Some(f) = files.iter_mut().find(|f| f.ino == ino) {
                if f.status == 0
                    && !f.eof
                    && f.size > 0
                    && f.size <= Self::PLAN_MAX
                    && rt.epoch_of(ino) == e0.iter().find(|x| x.0 == ino).map_or(0, |x| x.1)
                {
                    let (mut cur, mut segs, mut ok) = (
                        f.segments
                            .iter()
                            .map(|s| s.offset + s.len as u64)
                            .max()
                            .unwrap_or(0)
                            .max(f.next_offset),
                        std::mem::take(&mut f.segments),
                        false,
                    );
                    for _ in 0..64 {
                        let req = pb::ReadPlanReq {
                            ctx: self.ctx(ctx),
                            ino,
                            offset: cur,
                            len: (f.size - cur).min(64 << 20),
                        };
                        rt.n_plan_rpcs.fetch_add(1, Ordering::Relaxed);
                        match self.call("read_plan", |mut c| {
                            let req = req.clone();
                            async move { c.read_plan(req).await }
                        }) {
                            Ok(r) => {
                                let n = r
                                    .next_offset
                                    .max(r.segments.iter().map(|s| s.offset + s.len as u64).max().unwrap_or(0));
                                segs.extend(r.segments);
                                if r.eof || n >= f.size {
                                    ok = true;
                                    break;
                                }
                                if n <= cur {
                                    break;
                                }
                                cur = n;
                            }
                            Err(_) => break,
                        }
                    }
                    if ok {
                        f.eof = true;
                        f.next_offset = f.size;
                    }
                    f.segments = segs;
                }
            }
        }
        let mine = files.iter().find(|f| f.ino == ino).cloned();
        if many {
            self.blk_prefetch_blocks(*ctx, &files);
        }
        if let Some(m) = &mine {
            if m.status == 0 && !m.eof && m.size > 0 {
                let mut g = rt.plan_big.lock().unpoison();
                if g.len() > 10_000 {
                    g.clear();
                }
                g.insert(ino, (std::time::Instant::now(), rt.epoch_of(ino), m.size));
            }
        }
        let stored = self.blk_store_plans(files, &e0);
        if stored.contains(&ino) {
            if let Some(c) = self.nodes.lock().unpoison().get(&ino).and_then(|n| {
                n.attr
                    .as_ref()
                    .filter(|(_, at)| at.elapsed() < std::time::Duration::from_millis(1000))
                    .map(|(a, _)| a.ctime_ns)
            }) {
                let mut g = rt.plan_ctime.lock().unpoison();
                if g.len() > 100_000 {
                    g.clear();
                }
                g.insert(ino, c);
            }
        }
        Ok(mine
            .filter(|f| f.status == 0 && f.eof && stored.contains(&f.ino))
            .map(Arc::new))
    }
    /// blocks referenced by two or more of these files are fetched whole (one GET for all their files) into the cache, in the background, verified by sha256 (= the block id)
    fn blk_prefetch_blocks(self: &Arc<Self>, _ctx: Context, files: &[pb::FilePlan]) {
        use std::collections::HashMap as M;
        let mut refs: M<[u8; 32], (usize, pb::Remote)> = M::new();
        for f in files {
            if f.status != 0 {
                continue;
            }
            for sg in &f.segments {
                if let Some(pb::segment::Kind::Remote(r)) = &sg.kind {
                    if let Ok(id) = <[u8; 32]>::try_from(r.sha256.as_slice()) {
                        let e = refs.entry(id).or_insert((0, r.clone()));
                        e.0 += 1;
                    }
                }
            }
        }
        let cap = self.stream.blk.cfg.lock().unpoison().cache_bytes as u64 / 2;
        let mut budget = cap;
        let mut jobs = vec![];
        let mut ids = vec![];
        for (id, (n, r)) in refs {
            if n >= 2 && (r.obj_len as u64) <= budget && self.stream.blk.cache.peek(&id).is_none() {
                budget -= r.obj_len as u64;
                ids.push(id);
                jobs.push(crate::direct::GetJob {
                    url: r.url.clone(),
                    headers: r.headers.iter().map(|h| (h.name.clone(), h.value.clone())).collect(),
                    off: 0,
                    len: 0,
                    chunk: CHUNK,
                    crcs: vec![],
                    sha: Some(r.sha256.clone()),
                });
            }
        }
        if jobs.is_empty() {
            return;
        }
        let me = self.clone();
        std::thread::Builder::new()
            .name("bloom-block-pf".into())
            .spawn(move || {
                let tr = me.cs_transport();
                let gate = crate::direct::MemGate::new(64 << 20);
                let res = crate::direct::get_all(&tr, jobs, 8, &gate);
                for (id, r) in ids.into_iter().zip(res) {
                    if let Ok(b) = r {
                        me.stream.blk.n_pf_blocks.fetch_add(1, Ordering::Relaxed);
                        me.stream.blk.n_pf_bytes.fetch_add(b.len() as u64, Ordering::Relaxed);
                        me.stream.blk.cache.insert_verified(id, b);
                    }
                }
            })
            .ok();
    }
    /// A read of a small file of a block volume: plan (ReadPlanMany, cached) + bytes from the block cache or a verified ranged GET. None = use the ordinary paths.
    pub(crate) fn blk_read(
        self: &Arc<Self>,
        ctx: &Context,
        ino: u64,
        off: u64,
        size: usize,
    ) -> io::Result<Option<Vec<u8>>> {
        if !read_verify() {
            return self.blk_read_inner(ctx, ino, off, size);
        }
        // BLOOM_READ_VERIFY=1 (diagnostic): what the block path serves must match what this client believes is current: no local stage/commit of the file moved while the read ran, and the in-memory copy of a just-written small file (when one exists) has the same bytes
        let rt = &self.stream.blk;
        let ep0 = rt.epoch_of(ino);
        let out = self.blk_read_inner(ctx, ino, off, size)?;
        if let Some(o) = &out {
            let ep1 = rt.epoch_of(ino);
            if ep1 != ep0 || rt.staged(ino) > 0 {
                rt.n_rdmis.fetch_add(1, Ordering::Relaxed);
                eprintln!(
                    "bloom: RDMISMATCH kind=epoch ino={ino} off={off} len={} epoch={ep0}->{ep1} staged={}",
                    o.len(),
                    rt.staged(ino)
                );
                return Err(io::Error::from_raw_os_error(libc::EIO));
            }
            if let Some((sz, c)) = self.blk_recent_get(ino) {
                if (c.len() as u64) == sz && off <= sz {
                    let e = (off + o.len() as u64).min(sz);
                    let want = &c[off as usize..e as usize];
                    if want != &o[..want.len()] || (o.len() as u64) != e - off {
                        rt.n_rdmis.fetch_add(1, Ordering::Relaxed);
                        eprintln!(
                            "bloom: RDMISMATCH kind=recent ino={ino} off={off} len={} recent_size={sz}",
                            o.len()
                        );
                        return Err(io::Error::from_raw_os_error(libc::EIO));
                    }
                }
            }
        }
        Ok(out)
    }
    fn blk_read_inner(self: &Arc<Self>, ctx: &Context, ino: u64, off: u64, size: usize) -> io::Result<Option<Vec<u8>>> {
        let rt = &self.stream.blk;
        if !self.blk_active() {
            rt.rdw[0].fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        }
        if rt.staged(ino) > 0 {
            rt.rdw[1].fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        }
        let fresh_sz = || {
            self.nodes.lock().unpoison().get(&ino).and_then(|n| {
                n.attr
                    .as_ref()
                    .filter(|(_, t)| t.elapsed() < std::time::Duration::from_millis(1000))
                    .map(|(a, _)| a.size)
            })
        };
        let Some(mut plan) = self.blk_get_plan(ctx, ino)? else {
            rt.rdw[2].fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        };
        // a range that no row of the plan covers is a HOLE (the server has no bytes there, e.g. the file was only extended by an ftruncate): zeros, no plan refetch, no plain Read. Safe whatever the size disagreement: every local write of this mount to the inode drops the cached plan (and a staged byte makes the read take the barrier path above), so a plan without rows is the truth for bytes this mount did not write.
        // a fresh attribute with another ctime than the one the plan was stored under (another mount changed the file): drop the plan, ask again
        {
            let fc = self.nodes.lock().unpoison().get(&ino).and_then(|n| {
                n.attr
                    .as_ref()
                    .filter(|(_, at)| at.elapsed() < std::time::Duration::from_millis(1000))
                    .map(|(a, _)| a.ctime_ns)
            });
            let pc = rt.plan_ctime.lock().unpoison().get(&ino).copied();
            if let (Some(f), Some(p)) = (fc, pc) {
                if f != p {
                    rt.plans.lock().unpoison().remove(&ino);
                    rt.plan_ctime.lock().unpoison().remove(&ino);
                    match self.blk_get_plan(ctx, ino)? {
                        Some(p2) => plan = p2,
                        None => {
                            rt.rdw[2].fetch_add(1, Ordering::Relaxed);
                            return Ok(None);
                        }
                    }
                }
            }
        }
        if let Some(sz) = fresh_sz() {
            if sz != plan.size {
                let want_end = off + size as u64;
                let covered = plan
                    .segments
                    .iter()
                    .any(|sg| sg.kind.is_some() && sg.offset < want_end && sg.offset + sg.len as u64 > off);
                if !covered && sz >= off {
                    rt.n_hole_zero.fetch_add(1, Ordering::Relaxed);
                    return Ok(Some(vec![0u8; (size as u64).min(sz - off) as usize]));
                }
            }
        }
        // a plan older than the file (written a moment ago): drop it and fetch ONE fresh plan before giving up on the block path
        if let Some(sz) = fresh_sz() {
            if sz != plan.size {
                rt.plans.lock().unpoison().remove(&ino);
                match self.blk_get_plan(ctx, ino)? {
                    Some(p2) => plan = p2,
                    None => {
                        rt.rdw[2].fetch_add(1, Ordering::Relaxed);
                        return Ok(None);
                    }
                }
            }
        }
        if plan.size > Self::PLAN_MAX {
            rt.rdw[3].fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        }
        // the size this mount itself tracks for the file (fresh attributes) must agree with the plan; if not, the plan is stale: plain Read
        if let Some(sz) = self.nodes.lock().unpoison().get(&ino).and_then(|n| {
            n.attr
                .as_ref()
                .filter(|(_, t)| t.elapsed() < std::time::Duration::from_millis(1000))
                .map(|(a, _)| a.size)
        }) {
            if sz != plan.size {
                rt.rdw[4].fetch_add(1, Ordering::Relaxed);
                return Ok(None);
            }
        }
        if off >= plan.size {
            return Ok(Some(vec![]));
        }
        Ok(Some(self.plan_range(ino, &plan, off, size)?))
    }
    /// the bytes [off, off+size) of a file as its PLAN describes them (rows from the block cache / ranged GETs, zeros for holes), clipped at the plan's size
    fn plan_range(self: &Arc<Self>, ino: u64, plan: &pb::FilePlan, off: u64, size: usize) -> io::Result<Vec<u8>> {
        let rt = &self.stream.blk;
        if off >= plan.size {
            return Ok(vec![]);
        }
        let end = (off + size as u64).min(plan.size);
        let mut out = vec![0u8; (end - off) as usize];
        for sg in &plan.segments {
            let (so, sl) = (sg.offset, sg.len as u64);
            let (a, z) = (so.max(off), (so + sl).min(end));
            if z <= a {
                continue;
            }
            match &sg.kind {
                Some(pb::segment::Kind::InlineData(d)) => {
                    out[(a - off) as usize..(z - off) as usize]
                        .copy_from_slice(&d[(a - so) as usize..(z - so) as usize]);
                }
                None => {}
                Some(pb::segment::Kind::Remote(rm)) => {
                    let id32 = <[u8; 32]>::try_from(rm.sha256.as_slice()).ok();
                    let mut cached = id32.and_then(|id| rt.cache.peek(&id));
                    // a block that is read a second time is fetched WHOLE once (verified by its sha256, single flight): every later read of any file in it is a memory copy. The first touch stays a small ranged GET (a block read once is not worth 4 MiB).
                    if cached.is_none() && (rm.obj_len as u64) <= Self::SMALL {
                        if let Some(id) = id32 {
                            let n = {
                                let mut t = rt.touch.lock().unpoison();
                                if t.len() > 100_000 {
                                    t.clear();
                                }
                                let c = t.entry(id).or_insert(0);
                                *c += 1;
                                *c
                            };
                            if n >= 2 || (rm.obj_len as u64) <= (1 << 20) {
                                // a block of <= 1 MiB (most flush blocks are 30-60 kB) is fetched whole on the FIRST miss; bigger ones on the second
                                let hdrs: Vec<(String, String)> =
                                    rm.headers.iter().map(|h| (h.name.clone(), h.value.clone())).collect();
                                let url = rm.url.clone();
                                let sha = rm.sha256.clone();
                                cached = rt
                                    .cache
                                    .get_or_fetch(id, || {
                                        self.cs_transport()
                                            .get_verified(&url, &hdrs, 0, 0, CHUNK, &[], Some(&sha))
                                            .map_err(|e| e.to_string())
                                    })
                                    .ok();
                                if cached.is_some() {
                                    rt.n_pf_blocks.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                        }
                    }
                    let cached = cached;
                    if let Some(b) = cached {
                        let o0 = rm.obj_off as usize + (a - so) as usize;
                        let n = (z - a) as usize;
                        if o0 + n <= b.len() {
                            if read_verify() {
                                // the chunks the read touches, from the cached block, against the crc32c of the plan's row
                                let ck = CHUNK as u64;
                                let (ca, cz) = ((a - so) / ck, (z - so + ck - 1) / ck);
                                let base = rm.obj_off as usize;
                                for (j, want) in rm
                                    .chunk_crc32c
                                    .iter()
                                    .enumerate()
                                    .skip(ca as usize)
                                    .take((cz - ca) as usize)
                                {
                                    let (c0, c1) = (base + j * CHUNK, (base + (j + 1) * CHUNK).min(base + sl as usize));
                                    if c1 > b.len() || crate::direct::crc32c(&b[c0..c1]) != *want {
                                        rt.n_rdmis.fetch_add(1, Ordering::Relaxed);
                                        eprintln!(
                                            "bloom: RDMISMATCH kind=crc ino={ino} off={off} len={} chunk={j}",
                                            end - off
                                        );
                                        return Err(io::Error::from_raw_os_error(libc::EIO));
                                    }
                                }
                            }
                            out[(a - off) as usize..(z - off) as usize].copy_from_slice(&b[o0..o0 + n]);
                            rt.n_rd_cache.fetch_add(1, Ordering::Relaxed);
                            continue;
                        }
                    }
                    // not cached: only the chunks of the segment that the read touches, crc32c per chunk
                    let ck = CHUNK as u64;
                    let (ca, cz) = ((a - so) / ck, (z - so + ck - 1) / ck);
                    let (a2, z2) = (so + ca * ck, (so + cz * ck).min(so + sl));
                    let crcs: Vec<u32> = rm
                        .chunk_crc32c
                        .iter()
                        .skip(ca as usize)
                        .take((cz - ca) as usize)
                        .copied()
                        .collect();
                    let hdrs: Vec<(String, String)> =
                        rm.headers.iter().map(|h| (h.name.clone(), h.value.clone())).collect();
                    let b = self
                        .cs_transport()
                        .get_verified(
                            &rm.url,
                            &hdrs,
                            rm.obj_off as u64 + (a2 - so),
                            z2 - a2,
                            CHUNK,
                            &crcs,
                            None,
                        )
                        .map_err(|e| {
                            rt.n_rd_fallback.fetch_add(1, Ordering::Relaxed);
                            io::Error::new(io::ErrorKind::Other, e.to_string())
                        })?;
                    rt.n_rd_ranged.fetch_add(1, Ordering::Relaxed);
                    out[(a - off) as usize..(z - off) as usize]
                        .copy_from_slice(&b[(a - a2) as usize..(z - a2) as usize]);
                }
            }
        }
        rt.n_rd_files.fetch_add(1, Ordering::Relaxed);
        Ok(out)
    }

    /// watchdog dump (printed by the bloom: STAT thread when the client made no progress for a while): who waits for what in the block runtime
    pub(crate) fn blk_hang_dump(&self) -> String {
        let rt = &self.stream.blk;
        let p = rt.pend.lock().unpoison();
        let mut staged: Vec<_> = p.staged.iter().map(|(i, n)| (*i, *n)).collect();
        staged.sort_by_key(|x| std::cmp::Reverse(x.1));
        let st = rt.pack.lock().unpoison();
        let streams = self.stream.phases();
        format!(
            "inflight={} committing={:?} staged_inos={} top_staged={:?} err_inos={} open_pack(entries={} bytes={} inos={:?}) streams[{}]",
            p.inflight,
            p.committing.iter().take(8).collect::<Vec<_>>(),
            p.staged.len(),
            staged.iter().take(6).collect::<Vec<_>>(),
            p.err.len(),
            st.pack.entries().len(),
            st.pack.len(),
            st.pack.entries().iter().map(|e| e.ino).take(8).collect::<Vec<_>>(),
            streams
        )
    }
    /// the old bytes of a range from a plan of the COMMITTED state taken once for a whole flush (nothing of the flush is staged when the plan is taken and its groups are disjoint, so no barrier and no plain Read per group; holes and the part past `size` are zeros without any request)
    fn old_from_plan(&self, ino: u64, plan: &pb::FilePlan, from: u64, len: usize, size: u64) -> io::Result<Vec<u8>> {
        let Some(me) = self.stream.blk.me.get().and_then(|w| w.upgrade()) else {
            return Err(io::Error::from_raw_os_error(libc::EIO));
        };
        let have = (size.saturating_sub(from) as usize).min(len);
        let mut out = if have > 0 && from < plan.size {
            me.plan_range(ino, plan, from, have)?
        } else {
            vec![]
        };
        out.truncate(have);
        out.resize(len, 0);
        Ok(out)
    }
    /// the old bytes [from, from+len) of a file as the server has them (zeros past its size): the head / tail chunk of a write that does not start or end on the chunk grid.
    /// Waits for this inode's own staged bytes first (they are the "old" bytes).
    pub(crate) fn blk_read_old(
        &self,
        ctx: &Context,
        ino: u64,
        from: u64,
        len: usize,
        size: u64,
    ) -> io::Result<Vec<u8>> {
        // 1. a small file this mount wrote a moment ago: its bytes are in memory (no commit wait, no GET)
        if let Some((sz, c)) = self.blk_recent_get(ino) {
            if sz == size {
                let mut out = vec![0u8; len];
                let a = (from as usize).min(c.len());
                let b = ((from as usize).saturating_add(len)).min(c.len());
                if b > a {
                    out[..b - a].copy_from_slice(&c[a..b]);
                }
                return Ok(out);
            }
        }
        // 2. committed data: the client's own read path (plan + block cache / verified ranged GET) instead of the server's Read (which fetches the block from S3)
        if self.stream.blk.staged(ino) == 0 {
            if let Some(me) = self.stream.blk.me.get().and_then(|w| w.upgrade()) {
                // the caller's `size` is the file's current logical size: the plan can predate a size change still queued in the Batch queue (truncate, then a write past a hole: the old rows came back as the gap), so nothing at or past `size` is taken from it
                if let Ok(Some(mut d)) = me.blk_read(ctx, ino, from, len) {
                    d.truncate((size.saturating_sub(from) as usize).min(d.len()));
                    d.resize(len, 0);
                    return Ok(d);
                }
            }
        }
        self.blk_wait_ino(ino, Why::Barrier)?;
        let mut out = Vec::with_capacity(len);
        let have = (size.saturating_sub(from) as usize).min(len);
        while out.len() < have {
            let want = (have - out.len()).min(1 << 20) as u32;
            let req = pb::ReadReq {
                ctx: self.ctx(ctx),
                ino,
                offset: from + out.len() as u64,
                len: want,
            };
            let r = self.call("read", |mut c| {
                let req = req.clone();
                async move { c.read(req).await }
            })?;
            if r.data.is_empty() {
                break;
            }
            out.extend_from_slice(&r.data);
        }
        out.resize(len, 0);
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn cfg(pref: usize) -> BlockCfg {
        BlockCfg {
            pref,
            max: 8 << 20,
            cache_bytes: 1 << 20,
        }
    }
    fn data(n: usize, seed: u8) -> Vec<u8> {
        (0..n).map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed)).collect()
    }

    #[test]
    fn entries_are_back_to_back_with_a_crc_per_chunk_and_the_short_tail_carries_the_publish() {
        let mut p = Pack::new(cfg(4 << 20));
        let a = data(2 * CHUNK + 100, 1);
        let b = data(CHUNK, 2);
        let c = data(10, 3);
        assert_eq!(
            p.push(
                7,
                0,
                &a,
                Some(Publish {
                    new_size: a.len() as u64,
                    mtime_ns: 5
                })
            ),
            a.len()
        );
        assert_eq!(
            p.push(
                8,
                0,
                &b,
                Some(Publish {
                    new_size: b.len() as u64,
                    mtime_ns: 0
                })
            ),
            b.len()
        );
        assert_eq!(
            p.push(
                9,
                0,
                &c,
                Some(Publish {
                    new_size: 10,
                    mtime_ns: 0
                })
            ),
            10
        );
        let s = p.seal();
        assert_eq!(s.entries.len(), 3);
        assert_eq!(
            (s.entries[0].block_off, s.entries[0].len, s.entries[0].crcs.len()),
            (0, a.len(), 3)
        );
        assert_eq!(
            (s.entries[1].block_off, s.entries[1].len, s.entries[1].crcs.len()),
            (a.len(), CHUNK, 1)
        );
        assert_eq!((s.entries[2].block_off, s.entries[2].len), (a.len() + CHUNK, 10));
        assert_eq!(s.data.len(), a.len() + CHUNK + 10);
        assert_eq!(&s.data[..a.len()], &a[..]);
        // the crc of chunk k of an entry is the crc of those 30,000 bytes (the last one of its short length)
        assert_eq!(s.entries[0].crcs[2], crc32c(&a[2 * CHUNK..]));
        assert_eq!(
            s.entries[0].publish,
            Some(Publish {
                new_size: a.len() as u64,
                mtime_ns: 5
            })
        );
        assert_eq!(s.sha256, sha256(&s.data));
        let req = s.commit_req(None);
        assert_eq!(req.block.as_ref().unwrap().len as usize, s.data.len());
        assert!(
            req.entries[0].publish_size && req.entries[0].new_size == a.len() as u64 && req.entries[0].mtime_ns == 5
        );
    }

    #[test]
    #[should_panic(expected = "short last chunk")]
    fn a_short_chunk_without_the_matching_size_publish_is_refused_before_it_reaches_the_server() {
        let mut p = Pack::new(cfg(4 << 20));
        p.push(1, 0, &data(CHUNK + 5, 1), None);
    }

    #[test]
    fn a_file_larger_than_the_pack_is_cut_at_chunk_boundaries_and_only_the_last_piece_publishes() {
        let c = cfg(3 * CHUNK + 10); // room for 3 whole chunks
        let bytes = data(7 * CHUNK + 40, 4);
        let total = bytes.len() as u64;
        let pieces = split_for_packs(
            c,
            0,
            &bytes,
            Some(Publish {
                new_size: total,
                mtime_ns: 0,
            }),
        );
        assert_eq!(
            pieces.iter().map(|p| p.1.len()).collect::<Vec<_>>(),
            vec![3 * CHUNK, 3 * CHUNK, CHUNK + 40]
        );
        assert_eq!(pieces.iter().map(|p| p.0).collect::<Vec<_>>(), vec![0, 3, 6]);
        assert!(pieces[0].2.is_none() && pieces[1].2.is_none() && pieces[2].2.is_some());
        // through packs: push_all seals full packs on the way, nothing is lost or reordered, one publish in total
        let mut sealed = vec![];
        let mut p = Pack::new(c);
        push_all(
            &mut p,
            &mut sealed,
            5,
            0,
            &bytes,
            Some(Publish {
                new_size: total,
                mtime_ns: 0,
            }),
        );
        if !p.is_empty() {
            sealed.push(p.seal());
        }
        assert_eq!(sealed.len(), 3);
        let all: Vec<u8> = sealed.iter().flat_map(|s| s.data.clone()).collect();
        assert_eq!(all, bytes);
        assert_eq!(
            sealed
                .iter()
                .flat_map(|s| s.entries.iter())
                .filter(|e| e.publish.is_some())
                .count(),
            1
        );
        assert!(sealed.last().unwrap().entries.last().unwrap().publish.is_some());
    }

    #[test]
    fn consecutive_pieces_of_one_file_in_one_pack_merge_into_one_entry_and_other_files_do_not_merge() {
        let mut p = Pack::new(cfg(4 << 20));
        p.push(1, 0, &data(CHUNK, 1), None);
        p.push(1, 1, &data(CHUNK, 2), None);
        p.push(2, 0, &data(CHUNK, 3), None);
        p.push(1, 2, &data(CHUNK, 4), None); // file 1 resumes after file 2: a new entry (not adjacent in the block)
        let s = p.seal();
        assert_eq!(
            s.entries
                .iter()
                .map(|e| (e.ino, e.first_chunk, e.len / CHUNK))
                .collect::<Vec<_>>(),
            vec![(1, 0, 2), (2, 0, 1), (1, 2, 1)]
        );
    }

    #[test]
    fn identical_content_gives_the_same_block_id_so_a_retried_block_is_idempotent() {
        let mk = || {
            let mut p = Pack::new(cfg(4 << 20));
            p.push(
                1,
                0,
                &data(CHUNK, 9),
                Some(Publish {
                    new_size: CHUNK as u64,
                    mtime_ns: 0,
                }),
            );
            p.seal()
        };
        assert_eq!(mk().sha256, mk().sha256);
    }

    #[test]
    fn the_cache_evicts_least_recently_used_and_never_keeps_more_than_its_cap() {
        let c = BlockCache::new(250);
        for i in 0..4u8 {
            c.get_or_fetch([i; 32], || Ok(vec![i; 100])).unwrap();
        }
        assert!(c.bytes() <= 250);
        assert!(c.peek(&[0; 32]).is_none() && c.peek(&[3; 32]).is_some());
        c.peek(&[2; 32]);
        c.get_or_fetch([9; 32], || Ok(vec![9; 100])).unwrap(); // 2 was touched: 3 goes, not 2
        assert!(c.peek(&[2; 32]).is_some() && c.peek(&[3; 32]).is_none());
    }

    #[test]
    fn concurrent_readers_of_one_block_cause_one_fetch() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let c = Arc::new(BlockCache::new(1 << 20));
        let n = Arc::new(AtomicUsize::new(0));
        let hs: Vec<_> = (0..8)
            .map(|_| {
                let (c, n) = (c.clone(), n.clone());
                std::thread::spawn(move || {
                    c.get_or_fetch([1; 32], || {
                        n.fetch_add(1, Ordering::SeqCst);
                        std::thread::sleep(std::time::Duration::from_millis(80));
                        Ok(vec![1; 10])
                    })
                    .unwrap()
                    .len()
                })
            })
            .collect();
        for h in hs {
            assert_eq!(h.join().unwrap(), 10);
        }
        assert_eq!(n.load(Ordering::SeqCst), 1);
        assert_eq!(c.misses.load(Ordering::Relaxed), 1);
        assert!(c.waits.load(Ordering::Relaxed) + c.hits.load(Ordering::Relaxed) >= 7);
    }

    #[test]
    fn a_failed_fetch_is_reported_to_every_waiter_and_not_cached() {
        let c = BlockCache::new(1 << 20);
        assert!(c.get_or_fetch([2; 32], || Err("boom".into())).is_err());
        assert!(c.peek(&[2; 32]).is_none());
        assert_eq!(c.get_or_fetch([2; 32], || Ok(vec![5; 3])).unwrap().len(), 3);
    }

    #[test]
    fn the_entry_contract_allows_a_short_chunk_only_at_the_end_of_the_file() {
        let pubn = |n: u64| {
            Some(Publish {
                new_size: n,
                mtime_ns: 0,
            })
        };
        let c = CHUNK as u64;
        let full = vec![0u8; CHUNK];
        let short = vec![0u8; 100];
        assert_eq!(entry_violation(0, &full, None), None, "a full chunk needs no publish");
        assert_eq!(
            entry_violation(3, &full, pubn(10 * c)),
            None,
            "a full chunk may carry a publish of a larger size"
        );
        assert_eq!(
            entry_violation(2, &short, pubn(2 * c + 100)),
            None,
            "a short tail that ends the file"
        );
        assert!(
            entry_violation(0, &short, None).is_some(),
            "a short chunk without the publish"
        );
        assert!(
            entry_violation(0, &short, pubn(5 * c)).is_some(),
            "a short chunk in the middle of a growing file (the 29,900 B shift)"
        );
        assert!(
            entry_violation(4, &full, pubn(4 * c)).is_some(),
            "a publish below the entry's own end"
        );
    }

    #[test]
    fn a_plan_fetched_before_a_stage_of_its_file_is_never_stored_after_it() {
        let rt = Rt::new(cfg(4 << 20));
        let ino = 77u64;
        let plan = || pb::FilePlan {
            ino,
            status: 0,
            eof: true,
            size: 10,
            ..Default::default()
        };
        let e0 = vec![(ino, rt.epoch_of(ino))];
        // the fetch is in flight; the file is rewritten in place (same size) and its commit completes: epoch bump, then the plan cache is cleared of the file
        rt.bump_epoch(ino);
        rt.plans.lock().unwrap().remove(&ino);
        assert!(
            rt.store_plans(vec![plan()], &e0).is_empty(),
            "the older plan must not come back after the invalidation"
        );
        assert!(rt.plans.lock().unwrap().get(&ino).is_none());
        let e1 = vec![(ino, rt.epoch_of(ino))];
        assert_eq!(
            rt.store_plans(vec![plan()], &e1),
            vec![ino],
            "a plan fetched after the last change is kept"
        );
        assert!(rt.plans.lock().unwrap().get(&ino).is_some());
    }
    #[test]
    fn a_stage_of_one_file_does_not_invalidate_the_plan_epoch_of_another() {
        let rt = Rt::new(cfg(4 << 20));
        let (a, b) = (1001u64, 1002u64);
        let (ea, eb) = (rt.epoch_of(a), rt.epoch_of(b));
        rt.bump_epoch(b);
        assert_eq!(rt.epoch_of(a), ea, "the plan of an untouched file stays valid");
        assert_eq!(rt.epoch_of(b), eb + 1, "the plan of the touched file is dropped");
    }
}
