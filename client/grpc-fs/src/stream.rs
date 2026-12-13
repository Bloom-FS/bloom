//! Stream block mode: a sequential writer of a big file is detected per inode, its bytes are re-blocked into
//! 990,000-byte blocks aligned to the server's 30,000-byte chunk grid and sent as up to K concurrent `WriteBlocks` RPCs (which do not
//! rewrite the inode record, so they do not conflict with each other). The file size is published ONCE, by `SetAttr(size)`, after every
//! block is acknowledged (drain). Everything that can observe or change the file drains first (`flush_ino_raw`, `stream_barrier`).
//! Default OFF (`--opt stream` / `BLOOM_STREAM=1`).
//!
//! Crash model: before the drain the server's size is the old one, so data written by blocks is invisible (reads clamp to the size);
//! after the publish the file is complete. A crash in between leaves orphan chunks beyond the size (reclaimed when the inode is unlinked).
//! Not done here: progressive publishing (making the size visible while blocks are still being sent).
use super::*;
use std::collections::BTreeMap;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::{Condvar, MutexGuard};

pub const CHUNK: usize = 30_000;
/// 33 chunks, just under the kernel's 1 MiB write; an earlier storage backend measured p50 2.8 s per 4-8 MiB block at K=8 against its 5 s transaction limit
pub const BLOCK: usize = 33 * CHUNK;

#[derive(Clone, Copy, Debug)]
pub struct StreamCfg {
    pub on: bool,
    /// contiguous bytes after which a file switches to stream mode (0 = at its first write; tests)
    pub after: u64,
    /// blocks in flight per file
    pub k: usize,
    /// soft cap on buffered bytes over all files (a stream with nothing in flight never waits, so the worst case is streams x (BLOCK + reorder))
    pub mem: usize,
    /// how far ahead of the contiguous end a write may arrive (the kernel's worker threads reorder requests)
    pub reorder: u64,
    /// an open hole older than this is not a reordering: leave stream mode
    pub hole_ms: u64,
    /// `--opt chunks` / BLOOM_CHUNKS=1: extents of whole chunks go to the object store through presigned URLs (PrepareUpload, PUT, CommitExtents) instead of WriteBlocks; implies stream mode
    pub chunks: bool,
    /// write-back policy of the direct path (limits write amplification: bytes rewritten before the close are uploaded once): true (default) = extents are held in RAM (up to `hold` bytes per file) and uploaded only at
    /// close/fsync/barrier; false = eager, every extent leaves as soon as it is complete (A/B switch: BLOOM_CHUNKS_SPILL=eager|close)
    pub spill_close: bool,
    /// bytes one file may hold back in at-close mode; a bigger file spills its oldest extents early (counted as `pressure`)
    pub hold: usize,
    /// `--opt blocks`: file data lives only in object-store blocks; this stream machinery feeds the shared pack (no WriteBlocks, no extents, no inline path)
    pub blocks: bool,
    /// `blocks,strict`: close/release waits for the commit (default write-behind: close returns at once)
    pub blocks_strict: bool,
}
fn env_bytes(k: &str, d: u64) -> u64 {
    match std::env::var(k) {
        Ok(v) => {
            let v = v.trim().to_ascii_lowercase();
            let (n, m) = if let Some(x) = v.strip_suffix('k') {
                (x, 1u64 << 10)
            } else if let Some(x) = v.strip_suffix('m') {
                (x, 1 << 20)
            } else {
                (v.as_str(), 1)
            };
            n.parse::<u64>().map(|n| n * m).unwrap_or(d)
        }
        Err(_) => d,
    }
}
impl StreamCfg {
    pub fn from_env(opt_on: bool, chunks_opt: bool) -> StreamCfg {
        let chunks = chunks_opt || std::env::var("BLOOM_CHUNKS").map_or(false, |v| v == "1");
        StreamCfg {
            chunks,
            spill_close: std::env::var("BLOOM_CHUNKS_SPILL").map_or(true, |v| v != "eager"),
            hold: env_bytes("BLOOM_CHUNKS_HOLD", 32 << 20) as usize,
            on: opt_on || chunks || std::env::var("BLOOM_STREAM").map_or(false, |v| v == "1"),
            after: env_bytes("BLOOM_STREAM_AFTER", 8 << 20),
            k: (env_bytes("BLOOM_STREAM_K", 8) as usize).clamp(1, 16),
            mem: env_bytes("BLOOM_STREAM_MEM", 64 << 20) as usize,
            reorder: env_bytes("BLOOM_STREAM_REORDER", 4 << 20),
            hole_ms: env_bytes("BLOOM_STREAM_HOLE_MS", 200),
            blocks: false,
            blocks_strict: false,
        }
    }
    /// block store mode: every file streams from its first byte (after = 0), through the pack
    pub fn with_blocks(mut self, on: bool, strict: bool) -> StreamCfg {
        if on {
            self.blocks = true;
            self.blocks_strict = strict;
            self.on = true;
            self.after = 0;
            self.chunks = false;
        }
        self
    }
}

#[derive(PartialEq, Clone, Copy, Debug)]
enum Phase {
    Counting,
    Busy,
    Streaming,
    Dead,
}
struct Inner {
    phase: Phase,
    ctx: Context,
    // counting (precise contiguity: bytes that arrived early are remembered as ranges)
    started: bool,
    start: u64,
    contig_end: u64,
    seen: BTreeMap<u64, u64>,
    // streaming
    acc_off: u64,
    acc: Vec<u8>,
    pending: BTreeMap<u64, Vec<u8>>,
    pending_bytes: usize,
    hole_since: Option<Instant>,
    inflight: usize,
    err: Option<i32>,
    pub_size: u64,
    /// at-close policy: complete extents waiting for a barrier (file offset, bytes); counted in `Mgr::mem` like `acc`
    held: Vec<(u64, Vec<u8>)>,
    held_bytes: usize,
    /// this file is not a plain sequential create (it overwrites existing bytes, or left stream mode because of its own access pattern): its blocks go inline, never to the object store
    no_direct: bool,
    /// blocks mode: the first block of this stream has been cut into the shared pack (after that, a seek-back below acc_off is a late patch)
    staged_any: bool,
    /// blocks mode: random writes (below the staged end or far past the end) gathered per file as non-overlapping dirty extents, applied together at the next drain (one barrier, one read-modify-write per touched chunk range)
    rand: BTreeMap<u64, Vec<u8>>,
    rand_bytes: usize,
}
struct Stream {
    m: Mutex<Inner>,
    cv: Condvar,
}

pub struct Mgr {
    pub(crate) cfg: Mutex<StreamCfg>,
    on: AtomicBool,
    map: Mutex<HashMap<u64, Arc<Stream>>>,
    pub(crate) mem: AtomicUsize,
    /// the server answered ENOSYS to WriteBlocks: blocks go through plain Write from now on and no new stream starts
    unsupported: AtomicBool,
    /// exit drain deadline (ms since the epoch, 0 = none)
    pub(crate) deadline: AtomicU64,
    pub n_switch: AtomicU64,
    pub n_blocks: AtomicU64,
    pub n_fallback: AtomicU64,
    /// seek-back writes absorbed in place by the accumulator (blocks mode)
    pub n_patched: AtomicU64,
    /// seek-back writes that land in bytes already staged / uploaded (read-modify-write fallback, counted separately)
    pub n_patch_late: AtomicU64,
    /// random writes gathered into the per-file dirty extents (blocks mode) instead of a read-modify-write each
    pub n_gathered: AtomicU64,
    pub n_publish: AtomicU64,
    /// chunk store (direct extents): state, circuit breaker, transport, counters
    cs: Mutex<CsState>,
    cs_pause: Mutex<Option<Instant>>,
    tr: OnceLock<Arc<crate::direct::Transport>>,
    /// ReadPlan path: (latched off, paused until)
    pub(crate) plan_st: Mutex<(bool, Option<Instant>)>,
    pub n_ext: AtomicU64,
    pub n_ext_bytes: AtomicU64,
    pub n_ext_fallback: AtomicU64,
    pub n_ext_reput: AtomicU64,
    pub n_ext_up: AtomicU64,
    pub n_ext_discarded: AtomicU64,
    pub n_ext_exists: AtomicU64,
    pub n_put_bytes: AtomicU64,
    pub n_held: AtomicU64,
    pub n_pressure: AtomicU64,
    pub n_policy_inline: AtomicU64,
    /// block store runtime (pack, uploads, cache, counters)
    pub(crate) blk: crate::blocks::Rt,
}
#[derive(Clone, Copy, Debug)]
pub(crate) struct CsInfo {
    pub(crate) min: usize,
    pub(crate) max: usize,
    pub(crate) pref: usize,
    pub(crate) blocks: bool,
    pub(crate) bpref: usize,
}
#[derive(Clone, Copy, Debug)]
pub(crate) enum CsState {
    Unknown,
    Off,
    On(CsInfo),
}
/// a failure of the direct path: `Soft` = write the block inline instead (and pause the direct path for a while), `Hard` = report it (quota, file gone)
enum Dfail {
    Soft(String),
    Hard(io::Error),
}
impl Mgr {
    pub fn new(cfg: StreamCfg) -> Mgr {
        Mgr {
            blk: crate::blocks::Rt::new(crate::blocks::BlockCfg::from_env()),
            on: AtomicBool::new(cfg.on),
            cfg: Mutex::new(cfg),
            map: Default::default(),
            mem: AtomicUsize::new(0),
            unsupported: AtomicBool::new(false),
            deadline: AtomicU64::new(0),
            n_switch: AtomicU64::new(0),
            n_blocks: AtomicU64::new(0),
            n_fallback: AtomicU64::new(0),
            n_patched: AtomicU64::new(0),
            n_patch_late: AtomicU64::new(0),
            n_gathered: AtomicU64::new(0),
            n_publish: AtomicU64::new(0),
            cs: Mutex::new(CsState::Unknown),
            cs_pause: Mutex::new(None),
            tr: OnceLock::new(),
            plan_st: Mutex::new((false, None)),
            n_ext: AtomicU64::new(0),
            n_ext_bytes: AtomicU64::new(0),
            n_ext_fallback: AtomicU64::new(0),
            n_ext_reput: AtomicU64::new(0),
            n_ext_up: AtomicU64::new(0),
            n_ext_discarded: AtomicU64::new(0),
            n_ext_exists: AtomicU64::new(0),
            n_put_bytes: AtomicU64::new(0),
            n_held: AtomicU64::new(0),
            n_pressure: AtomicU64::new(0),
            n_policy_inline: AtomicU64::new(0),
        }
    }
    /// the write-amplification counters of the direct path: extents uploaded (PUT done) / committed (pointer rows written) / discarded (uploaded, never committed: client-side garbage) / already stored (dedup),
    /// bytes PUT, PUT retries and re-uploads after a `missing` commit, blocks the policy kept inline (rewrites), held back until a barrier, spilled early under memory pressure, extents that fell back to WriteBlocks
    pub fn chunks_line(&self) -> String {
        let g = |a: &AtomicU64| a.load(Ordering::Relaxed);
        format!(
            " spill={} extents_uploaded={} extents_committed={} extents_discarded={} extents_exists={} put_bytes={} put_retries={} reuploads={} ext_fallbacks={} policy_inline={} held={} pressure={}",
            if self.cfg.lock().unpoison().spill_close {
                "close"
            } else {
                "eager"
            },
            g(&self.n_ext_up),
            g(&self.n_ext),
            g(&self.n_ext_discarded),
            g(&self.n_ext_exists),
            g(&self.n_put_bytes),
            self.tr.get().map_or(0, |t| t.st.retries.load(Ordering::Relaxed)),
            g(&self.n_ext_reput),
            g(&self.n_ext_fallback),
            g(&self.n_policy_inline),
            g(&self.n_held),
            g(&self.n_pressure)
        ) + &crate::prefetch::plan_line()
            + &self.tr.get().map_or(String::new(), |t| {
                format!(
                    " crc_failures={} hedges={} hedge_wins={} timeouts={} {}",
                    t.st.corrupt.load(Ordering::Relaxed),
                    t.st.hedges.load(Ordering::Relaxed),
                    t.st.hedge_wins.load(Ordering::Relaxed),
                    t.st.timeouts.load(Ordering::Relaxed),
                    t.st.lat_line()
                )
            })
    }
    /// transport counters of the direct path (client side per-request latency, hedges, timeouts, crc failures)
    pub fn tr_line(&self) -> String {
        self.tr.get().map_or(String::new(), |t| {
            format!(
                " crc_failures={} hedges={} hedge_wins={} timeouts={} {}",
                t.st.corrupt.load(Ordering::Relaxed),
                t.st.hedges.load(Ordering::Relaxed),
                t.st.hedge_wins.load(Ordering::Relaxed),
                t.st.timeouts.load(Ordering::Relaxed),
                t.st.lat_line()
            )
        })
    }
    pub fn on_cfg(&self) -> bool {
        self.on.load(Ordering::Relaxed)
    }
    pub fn summary(&self) -> String {
        format!(
            "switches={} blocks={} fallbacks={} patched={} patch_late={} gathered={} publishes={}{}{}",
            self.n_switch.load(Ordering::Relaxed),
            self.n_blocks.load(Ordering::Relaxed),
            self.n_fallback.load(Ordering::Relaxed),
            self.n_patched.load(Ordering::Relaxed),
            self.n_patch_late.load(Ordering::Relaxed),
            self.n_gathered.load(Ordering::Relaxed),
            self.n_publish.load(Ordering::Relaxed),
            if self.cfg.lock().unpoison().chunks {
                self.chunks_line()
            } else {
                String::new()
            },
            if self.cfg.lock().unpoison().blocks {
                self.blk.line() + &self.tr_line()
            } else {
                String::new()
            }
        )
    }
    pub fn configure(&self, cfg: StreamCfg) {
        *self.cfg.lock().unpoison() = cfg;
        self.on.store(cfg.on, Ordering::Relaxed);
    }
    fn get(&self, ino: u64, ctx: Context) -> Arc<Stream> {
        let mut m = self.map.lock().unpoison();
        if m.len() > 10_000 {
            m.retain(|_, s| {
                s.m.lock()
                    .map_or(false, |g| matches!(g.phase, Phase::Streaming | Phase::Busy))
            });
        }
        m.entry(ino)
            .or_insert_with(|| {
                Arc::new(Stream {
                    m: Mutex::new(Inner {
                        phase: Phase::Counting,
                        ctx,
                        started: false,
                        start: 0,
                        contig_end: 0,
                        seen: BTreeMap::new(),
                        acc_off: 0,
                        acc: Vec::new(),
                        pending: BTreeMap::new(),
                        pending_bytes: 0,
                        hole_since: None,
                        inflight: 0,
                        err: None,
                        pub_size: 0,
                        held: Vec::new(),
                        held_bytes: 0,
                        no_direct: false,
                        staged_any: false,
                        rand: BTreeMap::new(),
                        rand_bytes: 0,
                    }),
                    cv: Condvar::new(),
                })
            })
            .clone()
    }
    /// debug: open streams by phase (counting / busy / streaming), with the bytes accumulated and the in-flight blocks
    pub(crate) fn phases(&self) -> String {
        let m = self.map.lock().unpoison();
        let (mut c, mut b, mut st, mut d, mut acc, mut inf) = (0, 0, 0, 0, 0usize, 0usize);
        for s in m.values() {
            if let Ok(g) = s.m.try_lock() {
                match g.phase {
                    Phase::Counting => c += 1,
                    Phase::Busy => b += 1,
                    Phase::Streaming => st += 1,
                    Phase::Dead => d += 1,
                }
                acc += g.acc.len();
                inf += g.inflight;
            } else {
                b += 1000;
            }
        }
        format!("counting={c} busy={b} streaming={st} dead={d} acc_bytes={acc} inflight={inf}")
    }
    fn lookup(&self, ino: u64) -> Option<Arc<Stream>> {
        self.map.lock().unpoison().get(&ino).cloned()
    }
    fn remove(&self, ino: u64, s: &Arc<Stream>) {
        let mut m = self.map.lock().unpoison();
        if m.get(&ino).map_or(false, |x| Arc::ptr_eq(x, s)) {
            m.remove(&ino);
        }
    }
    fn past_deadline(&self) -> bool {
        let d = self.deadline.load(Ordering::Relaxed);
        d != 0 && now_ms() > d
    }
}
fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
fn eio(e: i32) -> io::Error {
    io::Error::from_raw_os_error(e)
}

/// counting phase: remember what arrived; `contig_end` only advances over bytes that really arrived
fn count(g: &mut Inner, off: u64, len: u64, reorder: u64) {
    if !g.started {
        g.started = true;
        g.start = off;
        g.contig_end = off + len;
        g.seen.clear();
        return;
    }
    if off + len <= g.contig_end {
        return;
    } // a late or repeated request below the contiguous end
    if off == g.contig_end {
        g.contig_end += len;
    } else if off > g.contig_end && off - g.contig_end <= reorder && g.seen.len() < 64 {
        g.seen.insert(off, len);
    } else {
        g.start = off;
        g.contig_end = off + len;
        g.seen.clear();
        return;
    } // overlap, jump or too many holes: start over here
    while let Some((&o, &l)) = g.seen.iter().next() {
        if o <= g.contig_end {
            g.seen.remove(&o);
            g.contig_end = g.contig_end.max(o + l);
        } else {
            break;
        }
    }
}

impl Core {
    pub(crate) fn stream_on(&self) -> bool {
        self.stream.on.load(Ordering::Relaxed) && !self.stream.unsupported.load(Ordering::Relaxed)
    }
    /// true while the inode is in stream mode (its attributes are tracked locally: getattr needs no drain and no RPC)
    /// the size of a file that is being streamed, as far as this mount has accepted bytes: the end of the accumulator, of the pending pieces, of the gathered writes (None when no stream is running for it)
    pub(crate) fn stream_known_size(&self, ino: u64) -> Option<u64> {
        if !self.stream.on.load(Ordering::Relaxed) {
            return None;
        }
        let s = self.stream.lookup(ino)?;
        let g = s.m.lock().unpoison();
        if g.phase != Phase::Streaming {
            return None;
        }
        let mut e = g.pub_size.max(g.acc_off + g.acc.len() as u64);
        for (o, v) in g.pending.iter().chain(g.rand.iter()) {
            e = e.max(*o + v.len() as u64);
        }
        Some(e)
    }
    pub(crate) fn stream_streaming(&self, ino: u64) -> bool {
        if !self.stream.on.load(Ordering::Relaxed) {
            return false;
        }
        self.stream.lookup(ino).map_or(false, |s| {
            matches!(s.m.lock().unpoison().phase, Phase::Streaming | Phase::Busy)
        })
    }
    /// (bytes the streams hold, streams with data not yet delivered: streaming or being drained); a stream locked right now counts as one
    pub(crate) fn stream_pending(&self) -> (u64, u64) {
        if !self.stream.on.load(Ordering::Relaxed) {
            return (0, 0);
        }
        let n = self
            .stream
            .map
            .lock()
            .unpoison()
            .values()
            .filter(|s| {
                s.m.try_lock()
                    .map_or(true, |g| matches!(g.phase, Phase::Streaming | Phase::Busy))
            })
            .count();
        (self.stream.mem.load(Ordering::Relaxed) as u64, n as u64)
    }
    fn stream_inos(&self) -> Vec<u64> {
        if !self.stream.on.load(Ordering::Relaxed) {
            return Vec::new();
        }
        self.stream.map.lock().unpoison().keys().copied().collect()
    }

    /// Called by `write` with the bytes of one request. Ok(true) = the bytes were taken (queued), Ok(false) = use the ordinary path.
    pub(crate) fn stream_write(
        self: &Arc<Self>,
        ctx: &Context,
        ino: u64,
        off: u64,
        buf: &[u8],
        append: bool,
    ) -> io::Result<bool> {
        let blocks = self.blk_active();
        if buf.is_empty() || !self.stream_on() || self.coh.is_managed(ino) || (append && !blocks) {
            return Ok(false);
        }
        // O_APPEND: the offset the kernel gives is the size it knows (single writer per branch); a file this mount wrote a moment ago has its exact size in memory
        // the logical end of the file is the largest of what the kernel says, what the in-memory copy of a small file says and what the open stream holds (gathered random writes and early pieces extend the file before any of them is staged: a stale small-file copy alone put the append INSIDE the file, fsx seed 3755 op#1429)
        let off = if append {
            off.max(self.blk_recent_get(ino).map_or(0, |(sz, _)| sz))
                .max(self.stream_known_size(ino).unwrap_or(0))
        } else {
            off
        };
        if blocks {
            self.blk_start_ticker();
            self.blk_forget_mtime(ino);
        }
        let cfg = *self.stream.cfg.lock().unpoison();
        let len = buf.len() as u64;
        loop {
            let s = self.stream.get(ino, *ctx);
            let mut g = s.m.lock().unpoison();
            match g.phase {
                Phase::Dead => {
                    drop(g);
                    continue;
                }
                Phase::Busy => {
                    let _bw = crate::phasetrace::span("sw_busy_wait");
                    let _g = s.cv.wait(g).unpoison();
                    continue;
                }
                Phase::Counting => {
                    let first_now = !g.started && cfg.after == 0;
                    let at_boundary = g.started
                        && g.contig_end - g.start >= cfg.after
                        && off >= g.contig_end
                        && off - g.contig_end <= cfg.reorder;
                    if !(first_now || at_boundary) {
                        count(&mut g, off, len, cfg.reorder);
                        return Ok(false);
                    }
                    let begin = if first_now { off } else { g.contig_end };
                    g.phase = Phase::Busy;
                    g.ctx = *ctx;
                    drop(g);
                    let setup = self.stream_setup(ctx, ino);
                    let mut g = s.m.lock().unpoison();
                    match setup {
                        Ok(size) => {
                            g.phase = Phase::Streaming;
                            g.staged_any = false;
                            g.rand.clear();
                            g.rand_bytes = 0;
                            g.acc_off = begin;
                            g.acc.clear();
                            g.pub_size = size;
                            g.no_direct = begin < size; /* it overwrites bytes the file already has: never to the object store (limits write amplification) */
                            g.seen.clear();
                            self.stream.n_switch.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(e) => {
                            g.phase = Phase::Dead;
                            drop(g);
                            self.stream.remove(ino, &s);
                            s.cv.notify_all();
                            return Err(e);
                        }
                    }
                    s.cv.notify_all();
                    drop(g);
                    continue;
                }
                Phase::Streaming => {
                    if let Some(e) = g.err {
                        return Err(eio(e));
                    }
                    let ce = g.acc_off + g.acc.len() as u64;
                    let hole_old = g
                        .hole_since
                        .map_or(false, |t| t.elapsed() > Duration::from_millis(cfg.hole_ms));
                    // block store: a hole that stays open (a write far ahead whose gap never fills within the window) is NOT a reason to leave the stream and wait for a commit: the early pieces join the gathered dirty extents (older bytes under any newer gathered ones) and the stream goes on
                    let mut hole_old = hole_old;
                    if hole_old && blocks && g.rand_bytes + g.pending_bytes <= blk_rand_cap() {
                        let moved: Vec<(u64, Vec<u8>)> = std::mem::take(&mut g.pending).into_iter().collect();
                        g.pending_bytes = 0;
                        for (o, v) in moved {
                            self.stream.mem.fetch_sub(v.len(), Ordering::Relaxed);
                            let (n, removed) = rand_insert_under(&mut g.rand, o, &v);
                            g.rand_bytes = g.rand_bytes + n - removed;
                            self.stream.mem.fetch_add(n, Ordering::Relaxed);
                            self.stream.mem.fetch_sub(removed, Ordering::Relaxed);
                        }
                        g.hole_since = None;
                        hole_old = false;
                        self.stream.n_gathered.fetch_add(1, Ordering::Relaxed);
                    }
                    if hole_old {
                        self.stream.n_fallback.fetch_add(1, Ordering::Relaxed);
                        g.no_direct = true;
                        drop(g);
                        self.stream_leave(ino);
                        return if blocks {
                            self.blk_overwrite(ctx, ino, off, buf).map(|_| true)
                        } else {
                            Ok(false)
                        };
                    }
                    if off == ce {
                        if !g.rand.is_empty() {
                            rand_overlay(&mut g.rand, off, buf);
                        }
                        let r = self.stream_absorb(&mut g, ino, buf);
                        if let Err(e) = r {
                            g.err = Some(e.raw_os_error().unwrap_or(libc::EIO));
                            return Err(e);
                        }
                        // bytes that arrived early and now touch the contiguous end
                        loop {
                            let ce = g.acc_off + g.acc.len() as u64;
                            match g.pending.remove(&ce) {
                                Some(v) => {
                                    g.pending_bytes -= v.len();
                                    self.stream.mem.fetch_sub(v.len(), Ordering::Relaxed);
                                    if let Err(e) = self.stream_absorb(&mut g, ino, &v) {
                                        g.err = Some(e.raw_os_error().unwrap_or(libc::EIO));
                                        return Err(e);
                                    }
                                }
                                None => break,
                            }
                        }
                        if g.pending.is_empty() {
                            g.hole_since = None;
                        }
                    } else if off > ce
                        && off - ce <= cfg.reorder
                        && g.pending_bytes + buf.len() <= cfg.reorder as usize + (1 << 20)
                    {
                        if !g.rand.is_empty() {
                            rand_overlay(&mut g.rand, off, buf);
                        }
                        // newest bytes win where two early pieces overlap (the staging merge below assumes non-overlapping pieces)
                        {
                            let _ri = crate::phasetrace::span("sw_pending_insert");
                            let (n, removed) = rand_insert(&mut g.pending, off, buf);
                            g.pending_bytes = g.pending_bytes + n - removed;
                            self.stream.mem.fetch_add(n, Ordering::Relaxed);
                            self.stream.mem.fetch_sub(removed, Ordering::Relaxed);
                        }
                        if g.hole_since.is_none() {
                            g.hole_since = Some(Instant::now());
                        }
                    } else if blocks && off >= g.acc_off && off + len <= ce {
                        // a seek-back that lands inside the bytes not staged yet (rustc / ar patch a header or an offset table after writing the body): patch the accumulator in place; the stream goes on, nothing is committed twice
                        let s0 = (off - g.acc_off) as usize;
                        g.acc[s0..s0 + buf.len()].copy_from_slice(buf);
                        if !g.rand.is_empty() {
                            rand_overlay(&mut g.rand, off, buf);
                        }
                        self.stream.n_patched.fetch_add(1, Ordering::Relaxed);
                    } else if blocks && g.rand_bytes + buf.len() <= blk_rand_cap() {
                        // a random write (below the staged end, or far past the end): gathered with the file's other dirty extents, no stream break, no read-modify-write now
                        let _ri = crate::phasetrace::span("sw_gather_insert");
                        let added = rand_insert(&mut g.rand, off, buf);
                        g.rand_bytes = g.rand_bytes + added.0 - added.1;
                        self.stream.mem.fetch_add(added.0, Ordering::Relaxed);
                        self.stream.mem.fetch_sub(added.1, Ordering::Relaxed);
                        self.stream.n_gathered.fetch_add(1, Ordering::Relaxed);
                    } else {
                        // overwrite, random write, beyond the reorder window: not a stream
                        self.stream.n_fallback.fetch_add(1, Ordering::Relaxed);
                        if blocks && off < g.acc_off {
                            if self.stream.n_patch_late.fetch_add(1, Ordering::Relaxed) < 40 {
                                eprintln!(
                                    "bloom: LATE ino={ino} off={off} len={len} acc_off={} ce={ce} pub_size={} contig_start={}",
                                    g.acc_off, g.pub_size, g.start
                                );
                            }
                        }
                        g.no_direct = true;
                        drop(g);
                        self.stream_leave(ino);
                        return if blocks {
                            self.blk_overwrite(ctx, ino, off, buf).map(|_| true)
                        } else {
                            Ok(false)
                        };
                    }
                    // the bytes are ours now: advance the locally tracked attributes (getattr is answered from them while streaming)
                    {
                        // a file created through the Batch queue has no attributes of its own here yet: seed them from the Batch overlay so the written size is never lost
                        let seed = if blocks
                            && self.opt.batch
                            && !self
                                .nodes
                                .lock()
                                .unpoison()
                                .get(&ino)
                                .map_or(false, |n| n.attr.is_some())
                        {
                            self.bat_getattr(ctx, ino).ok().flatten()
                        } else {
                            None
                        };
                        let mut ng = self.nodes.lock().unpoison();
                        if let (Some(sa), Some(n)) = (seed, ng.get_mut(&ino)) {
                            if n.attr.is_none() {
                                n.attr = Some((sa, Instant::now()));
                            }
                        }
                        if let Some(n) = ng.get_mut(&ino) {
                            if let Some((a, t)) = n.attr.as_mut() {
                                a.size = a.size.max(off + len);
                                a.mtime_ns = Core::now_ns();
                                a.ctime_ns = a.mtime_ns;
                                *t = Instant::now();
                            }
                            self.bump(n);
                        }
                    }
                    let _g = self.stream_dispatch(&s, g, ino, &cfg);
                    return Ok(true);
                }
            }
        }
    }

    /// leaving stream mode because of this inode's own access pattern: drain; an error is remembered for flush/fsync/close (the write itself goes on)
    fn stream_leave(&self, ino: u64) {
        self.stream_leave_x(ino, false)
    }
    fn stream_leave_x(&self, ino: u64, reset: bool) {
        if let Err(e) = self.stream_drain_x(ino, reset) {
            let mut g = self.nodes.lock().unpoison();
            g.entry(ino).or_default().werr = Some(e.raw_os_error().unwrap_or(libc::EIO));
            swallow("stream-leave (reported at close/fsync)", &e);
        }
    }
    /// implicit barrier (setattr/link/read/... paths that do not reach flush_ino_raw, e.g. with the batch option): drain; the error is sticky on the inode
    pub(crate) fn stream_barrier(&self, ino: u64) {
        if self.stream.on.load(Ordering::Relaxed) {
            self.stream_leave_x(ino, true);
        }
    }

    /// switching: everything this mount buffered for the inode goes first (ordering), and we learn the server's size (it decides whether a publish is needed)
    fn stream_setup(&self, ctx: &Context, ino: u64) -> io::Result<u64> {
        let _a = crate::phasetrace::span("stream_setup");
        let _ = self.cs_ready(); // learn once whether extents can go to the object store (sets the block size)
        if self.blk_active() {
            // block store, a file this mount wrote a moment ago (staged or committed, content in memory): its size is known, nothing to wait for or to ask the server
            if let Some((sz, _)) = self.blk_recent_get(ino) {
                let mut ng = self.nodes.lock().unpoison();
                let n = ng.entry(ino).or_default();
                n.inflight += 1;
                self.bump(n);
                return Ok(sz);
            }
            // an existing file without queued operations: the attributes the kernel just gave us are good enough (single writer per branch): no Batch flush, no GetAttr
            if !self.opt.batch || !self.bat_has_ops(ino) {
                let fresh = self.nodes.lock().unpoison().get(&ino).and_then(|n| {
                    n.attr
                        .as_ref()
                        .filter(|(_, t)| t.elapsed() < Duration::from_millis(1000))
                        .map(|(a, _)| (a.size, a.ctime_ns))
                });
                if let (Some((size, ct)), true) = (fresh, self.stream.blk.staged(ino) == 0) {
                    let _ = ct; // NOT learned: the attributes cached here carry a ctime the client set itself while streaming; only a commit result or a real GetAttr answer is a valid precondition
                    let mut ng = self.nodes.lock().unpoison();
                    let n = ng.entry(ino).or_default();
                    n.inflight += 1;
                    self.bump(n);
                    return Ok(size);
                }
            }
        }
        if self.blk_cfg_on() {
            self.blk_wait_ino(ino, crate::blocks::Why::Barrier)?;
        } // bytes this mount staged for the file must be committed before we learn its size
        if self.opt.batch && self.blk_active() && self.bat_has_ops(ino) {
            // block store, a file this mount just created (its Batch create is still queued, so it is empty on the server): no flush, no GetAttr. The queued creates of every file in a pack
            // go out in ONE batch right before the CommitBlock that names them (blk_run).
            let known = self.bat_getattr(ctx, ino).ok().flatten().map(|a| a.size);
            if known == Some(0) {
                let mut ng = self.nodes.lock().unpoison();
                if let Some(n) = ng.get_mut(&ino) {
                    n.inflight += 1;
                    self.bump(n);
                }
                return Ok(0);
            }
        }
        if self.opt.batch {
            self.bat_sync()?;
            self.bat_drop_node(ino);
        }
        self.flush_ino_core(ino)?;
        let req = pb::GetAttrReq {
            ctx: self.ctx(ctx),
            ino,
        };
        let a = self.call("get_attr", |mut c| {
            let req = req.clone();
            async move { c.get_attr(req).await }
        })?;
        self.blk_learn_ctime(ino, a.ctime_ns);
        let mut ng = self.nodes.lock().unpoison();
        let n = ng.entry(ino).or_default();
        n.attr = Some((a.clone(), Instant::now()));
        n.inflight += 1; // the attributes we hold are newer than any server reply until the drain (fresh_attr honours this)
        self.bump(n);
        Ok(a.size)
    }

    /// put bytes at the contiguous end (lock held). The first bytes after an unaligned start go with a plain Write (the server merges them into the partial chunk).
    fn stream_absorb(&self, g: &mut Inner, ino: u64, mut data: &[u8]) -> io::Result<()> {
        let _a = crate::phasetrace::span("stream_absorb");
        if g.acc.is_empty() && g.acc_off % CHUNK as u64 != 0 && !data.is_empty() && self.blk_active() {
            // block store: no plain Write (refused on block volumes): the head chunk's old bytes are merged into the first piece (zeros past the server's size)
            let floor = g.acc_off / CHUNK as u64 * CHUNK as u64;
            let n = (g.acc_off - floor) as usize;
            let old = self.blk_read_old(&g.ctx, ino, floor, n, g.pub_size)?;
            self.stream.mem.fetch_add(old.len(), Ordering::Relaxed);
            g.acc = old;
            g.acc_off = floor;
        } else if g.acc.is_empty() && g.acc_off % CHUNK as u64 != 0 && !data.is_empty() {
            let h = (CHUNK - (g.acc_off % CHUNK as u64) as usize).min(data.len());
            let ns = self.plain_write(&g.ctx, ino, g.acc_off, &data[..h])?;
            g.pub_size = g.pub_size.max(ns);
            g.acc_off += h as u64;
            data = &data[h..];
        }
        g.acc.extend_from_slice(data);
        self.stream.mem.fetch_add(data.len(), Ordering::Relaxed);
        Ok(())
    }

    /// cut full blocks and send them, with at most K in flight; the memory cap makes the writer wait while this file has blocks in flight
    fn stream_dispatch<'a>(
        self: &Arc<Self>,
        s: &'a Arc<Stream>,
        mut g: MutexGuard<'a, Inner>,
        ino: u64,
        cfg: &StreamCfg,
    ) -> MutexGuard<'a, Inner> {
        loop {
            let blk_len = self.stream_blk();
            // block store: keep a file's first bytes in memory while it is still being written (rustc / ar patch headers and offset tables after the body): the first block is cut only after HOLD bytes (default 32 MiB, BLOOM_BLOCK_HOLD_MB; 0 = off), and never while the mount-wide stream memory is above 4 x HOLD
            let thresh = if cfg.blocks && !g.staged_any && self.blk_active() {
                let h = blk_hold();
                if h > blk_len && self.stream.mem.load(Ordering::Relaxed) < 4 * h {
                    h
                } else {
                    blk_len
                }
            } else {
                blk_len
            };
            if g.phase != Phase::Streaming || g.err.is_some() || g.acc.len() < thresh {
                break;
            }
            if g.inflight >= cfg.k {
                let _w = crate::phasetrace::span("stream_wait_window");
                g = s.cv.wait(g).unpoison();
                continue;
            }
            let rest = g.acc.split_off(blk_len);
            let blk = std::mem::replace(&mut g.acc, rest);
            let off = g.acc_off;
            g.acc_off += blk_len as u64;
            g.inflight += 1;
            let ctx = g.ctx;
            if cfg.blocks && blk.len() % CHUNK == 0 && off % CHUNK as u64 == 0 && self.blk_active() {
                // block store: the full block goes into the shared pack (staged, committed in the background / at the next flush); nothing is sent from here
                g.staged_any = true;
                self.blk_push(&ctx, ino, off / CHUNK as u64, &blk, None);
                self.stream.n_blocks.fetch_add(1, Ordering::Relaxed);
                self.stream.mem.fetch_sub(blk.len(), Ordering::Relaxed); // the bytes left the accumulator (they sit in the shared pack now): release them from the mount-wide count, or the hold would switch itself off after ~128 MiB of writes
                g.inflight -= 1;
                continue;
            }
            if cfg.chunks && cfg.spill_close && !g.no_direct && blk.len() % CHUNK == 0 && self.cs_ready().is_some() {
                if g.held_bytes + blk.len() <= cfg.hold {
                    g.held_bytes += blk.len();
                    g.held.push((off, blk));
                    self.stream.n_held.fetch_add(1, Ordering::Relaxed);
                    g.inflight -= 1;
                    continue;
                }
                self.stream.n_pressure.fetch_add(1, Ordering::Relaxed);
            }
            let direct_ok = !g.no_direct;
            let (core, s2) = (self.clone(), s.clone());
            let from = crate::op_label(crate::cur_op()); // the op whose write cut this block: named in the error lines of the send (e.g. a PrepareUpload refused for quota)
            let send = move || {
                let _bg = crate::bg_op("stream-block", || format!("ino={ino} off={off} cut_by={from}"));
                let r = {
                    let _t = crate::phasetrace::span("stream_block");
                    core.send_block_x(&ctx, ino, off, &blk, direct_ok)
                };
                core.stream.mem.fetch_sub(blk.len(), Ordering::Relaxed);
                core.stream.n_blocks.fetch_add(1, Ordering::Relaxed);
                let mut g = s2.m.lock().unpoison();
                g.inflight -= 1;
                match r {
                    Ok(()) => {}
                    Err(e) if e.raw_os_error() == Some(libc::ENOENT) => swallow("stream-block-enoent-ignored", &e),
                    Err(e) => {
                        if g.err.is_none() {
                            g.err = Some(e.raw_os_error().unwrap_or(libc::EIO));
                        }
                    }
                }
                s2.cv.notify_all();
            };
            // no thread to be had: send the block from this thread, without holding the file's stream lock (the sender takes it)
            if let Some(send) = crate::spawn_or_return("bloom-stream", send) {
                drop(g);
                send();
                g = s.m.lock().unpoison();
            }
        }
        while g.phase == Phase::Streaming
            && g.err.is_none()
            && g.inflight > 0
            && self.stream.mem.load(Ordering::Relaxed) > cfg.mem
        {
            let _w = crate::phasetrace::span("stream_wait_mem");
            g = s.cv.wait(g).unpoison();
        }
        g
    }

    /// one block: whole chunks at a chunk-aligned file offset. Idempotent (same keys, same bytes): a resend after an unknown outcome is safe.
    fn send_block(&self, ctx: &Context, ino: u64, off: u64, data: &[u8]) -> io::Result<()> {
        self.send_block_x(ctx, ino, off, data, true)
    }
    /// `direct` = false: the policy keeps this file off the object store (it rewrites bytes it already has)
    fn send_block_x(&self, ctx: &Context, ino: u64, off: u64, data: &[u8], direct: bool) -> io::Result<()> {
        debug_assert!(off % CHUNK as u64 == 0);
        if !direct && self.stream.cfg.lock().unpoison().chunks {
            self.stream.n_policy_inline.fetch_add(1, Ordering::Relaxed);
        }
        if let Some(inf) = if direct { self.cs_ready() } else { None } {
            let n = data.len() / CHUNK;
            if data.len() % CHUNK == 0 && n >= inf.min && n <= inf.max {
                match self.send_extent(ctx, ino, off, data) {
                    Ok(()) => {
                        self.stream.n_ext.fetch_add(1, Ordering::Relaxed);
                        self.stream.n_ext_bytes.fetch_add(data.len() as u64, Ordering::Relaxed);
                        return Ok(());
                    }
                    Err(Dfail::Hard(e)) => return Err(e),
                    Err(Dfail::Soft(why)) => {
                        self.stream.n_ext_fallback.fetch_add(1, Ordering::Relaxed);
                        *self.stream.cs_pause.lock().unpoison() = Some(Instant::now() + Duration::from_secs(30));
                        eprintln!(
                            "bloom: direct extent upload failed ({why}): this block goes through WriteBlocks, the direct path pauses for 30 s"
                        );
                    }
                }
            }
        }
        // inline path: WriteBlocks of at most 33 chunks each (an extent that falls back is cut up: the gRPC message limit is 4 MiB by default)
        let mut done = 0usize;
        while done < data.len() {
            let e = (done + BLOCK).min(data.len());
            self.send_inline(ctx, ino, off + done as u64, &data[done..e])?;
            done = e;
        }
        Ok(())
    }
    fn send_inline(&self, ctx: &Context, ino: u64, off: u64, data: &[u8]) -> io::Result<()> {
        if !self.stream.unsupported.load(Ordering::Relaxed) {
            let req = pb::WriteBlocksReq {
                ctx: self.ctx(ctx),
                ino,
                first_chunk: off / CHUNK as u64,
                data: data.to_vec(),
            };
            wsize_note(data.len());
            match self.call("write_blocks", |mut c| {
                let req = req.clone();
                async move { c.write_blocks(req).await }
            }) {
                Ok(_) => return Ok(()),
                Err(e) if e.raw_os_error() == Some(libc::ENOSYS) => {
                    if !self.stream.unsupported.swap(true, Ordering::Relaxed) {
                        eprintln!("bloom: server has no WriteBlocks RPC: stream block mode falls back to plain Write");
                    }
                }
                Err(e) => return Err(e),
            }
        }
        self.plain_write(ctx, ino, off, data).map(|_| ())
    }
    /// Direct path ready? Some(info) when `--opt chunks` is on, the server has an enabled chunk store of the grid we know, and the path is not paused after a failure.
    /// Asks the server once (Unimplemented / disabled / another grid = latched Off); an error other than that is not latched.
    pub(crate) fn cs_ready(&self) -> Option<CsInfo> {
        {
            let c = self.stream.cfg.lock().unpoison();
            if !(c.chunks || c.blocks) {
                return None;
            }
        }
        if let Some(t) = *self.stream.cs_pause.lock().unpoison() {
            if Instant::now() < t {
                return None;
            }
        }
        let st = *self.stream.cs.lock().unpoison();
        match st {
            CsState::Off => None,
            CsState::On(i) => Some(i),
            CsState::Unknown => {
                let req = pb::ChunkStoreInfoReq {
                    ctx: self.ctx(&self.root_ctx()),
                };
                match self.call("chunk_store_info", |mut c| {
                    let req = req.clone();
                    async move { c.chunk_store_info(req).await }
                }) {
                    Ok(r) => {
                        let ok = r.enabled
                            && r.chunk_size as usize == CHUNK
                            && r.hash_algo == 1
                            && r.extent_min_chunks >= 1
                            && r.extent_max_chunks >= r.extent_min_chunks;
                        let ns = if ok {
                            CsState::On(CsInfo {
                                min: r.extent_min_chunks as usize,
                                max: r.extent_max_chunks as usize,
                                pref: (r.extent_pref_chunks as usize)
                                    .clamp(r.extent_min_chunks as usize, r.extent_max_chunks as usize),
                                blocks: r.blocks_enabled && !r.data_in_store,
                                bpref: (r.block_pref_bytes as usize).clamp(CHUNK, 8 << 20),
                            })
                        } else {
                            CsState::Off
                        };
                        if crate::verbose() || !ok {
                            eprintln!(
                                "bloom: chunk store: {}",
                                if ok {
                                    format!(
                                        "direct extents of {} chunks ({} B) through presigned URLs",
                                        r.extent_pref_chunks,
                                        r.extent_pref_chunks as usize * CHUNK
                                    )
                                } else {
                                    "not usable here (disabled or another chunk grid): inline writes".to_string()
                                }
                            );
                        }
                        *self.stream.cs.lock().unpoison() = ns;
                        if let CsState::On(i) = ns { Some(i) } else { None }
                    }
                    Err(e) if e.raw_os_error() == Some(libc::ENOSYS) => {
                        eprintln!("bloom: server has no chunk store: inline writes");
                        *self.stream.cs.lock().unpoison() = CsState::Off;
                        None
                    }
                    Err(e) => {
                        swallow("chunk_store_info (direct path paused)", &e);
                        *self.stream.cs_pause.lock().unpoison() = Some(Instant::now() + Duration::from_secs(30));
                        None
                    }
                }
            }
        }
    }
    /// bytes per stream block: one preferred extent when the direct path is on, else the 33-chunk WriteBlocks block
    fn stream_blk(&self) -> usize {
        let cfg = *self.stream.cfg.lock().unpoison();
        if cfg.blocks {
            if let CsState::On(i) = *self.stream.cs.lock().unpoison() {
                if i.blocks {
                    return (i.bpref.min(self.stream.blk.cfg.lock().unpoison().pref) / CHUNK).max(1) * CHUNK;
                }
            }
        }
        if !cfg.chunks {
            return BLOCK;
        }
        match *self.stream.cs.lock().unpoison() {
            CsState::On(i) => i.pref * CHUNK,
            _ => BLOCK,
        }
    }
    pub(crate) fn cs_transport(&self) -> Arc<crate::direct::Transport> {
        self.stream
            .tr
            .get_or_init(|| Arc::new(crate::direct::Transport::new(crate::direct::Cfg::for_client())))
            .clone()
    }
    fn cs_latch_off(&self, why: &str) {
        let mut g = self.stream.cs.lock().unpoison();
        if !matches!(*g, CsState::Off) {
            eprintln!("bloom: chunk store unusable ({why}): inline writes from now on");
        }
        *g = CsState::Off;
    }

    /// One extent: PrepareUpload -> (PUT unless exists) -> CommitExtents. The commit is the linearization point (it writes the pointer rows); the size is published later by the
    /// drain's SetAttr like for WriteBlocks. Idempotent end to end (content-addressed object, same pointer rows): a resend after an unknown outcome is safe.
    fn send_extent(&self, ctx: &Context, ino: u64, off: u64, data: &[u8]) -> Result<(), Dfail> {
        let ups = std::cell::Cell::new(0u64);
        let r = self.send_extent_x(ctx, ino, off, data, &ups);
        // objects this call stored that no pointer row refers to (the commit failed or the block went inline): client-side garbage for the server's object GC
        if r.is_err() && ups.get() > 0 {
            self.stream.n_ext_discarded.fetch_add(1, Ordering::Relaxed);
        }
        r
    }
    fn send_extent_x(
        &self,
        ctx: &Context,
        ino: u64,
        off: u64,
        data: &[u8],
        ups: &std::cell::Cell<u64>,
    ) -> Result<(), Dfail> {
        use crate::direct as d;
        let _sp = crate::phasetrace::span("stream_extent");
        let sha = d::sha256(data);
        let crcs: Vec<u32> = data.chunks(CHUNK).map(d::crc32c).collect();
        let tr = self
            .stream
            .tr
            .get_or_init(|| Arc::new(d::Transport::new(d::Cfg::for_client())))
            .clone();
        let hdrs = |h: &[pb::Header]| -> Vec<(String, String)> {
            h.iter().map(|x| (x.name.clone(), x.value.clone())).collect()
        };
        let map_rpc = |what: &str, e: io::Error| -> Dfail {
            match e.raw_os_error() {
                Some(libc::ENOSYS) | Some(libc::ENOTSUP) => {
                    self.cs_latch_off(&format!("{what}: {e}"));
                    Dfail::Soft(format!("{what}: {e}"))
                }
                Some(libc::EDQUOT) | Some(libc::ENOENT) | Some(libc::EISDIR) | Some(libc::EROFS)
                | Some(libc::EACCES) | Some(libc::EPERM) => Dfail::Hard(e),
                _ => Dfail::Soft(format!("{what}: {e}")),
            }
        };
        let upload = |tr: &Arc<d::Transport>| -> Result<(), Dfail> {
            for round in 0..2 {
                let req = pb::PrepareUploadReq {
                    ctx: self.ctx(ctx),
                    extents: vec![pb::ExtentSpec {
                        sha256: sha.to_vec(),
                        len: data.len() as u32,
                        block: false,
                    }],
                };
                let r = self
                    .call("prepare_upload", |mut c| {
                        let req = req.clone();
                        async move { c.prepare_upload(req).await }
                    })
                    .map_err(|e| map_rpc("prepare_upload", e))?;
                let tg = match r.targets.into_iter().next() {
                    Some(t) if t.sha256[..] == sha[..] => t,
                    _ => return Err(Dfail::Soft("prepare_upload answered another extent".into())),
                };
                if tg.exists {
                    self.stream.n_ext_exists.fetch_add(1, Ordering::Relaxed);
                    return Ok(());
                }
                if tg.method != "PUT" || tg.url.is_empty() {
                    return Err(Dfail::Soft(format!("unusable upload target (method '{}')", tg.method)));
                }
                match tr.put_hedged(&tg.url, &hdrs(&tg.headers), data) {
                    Ok(()) => {
                        ups.set(ups.get() + 1);
                        self.stream.n_ext_up.fetch_add(1, Ordering::Relaxed);
                        self.stream.n_put_bytes.fetch_add(data.len() as u64, Ordering::Relaxed);
                        return Ok(());
                    }
                    Err(e) if e.kind == d::Kind::Expired && round == 0 => continue, // the URL expired before we used it: ask for a fresh one
                    Err(e) => return Err(Dfail::Soft(format!("PUT: {e}"))),
                }
            }
            Err(Dfail::Soft("PUT: URL expired twice".into()))
        };
        upload(&tr)?;
        for attempt in 0..2 {
            let req = pb::CommitExtentsReq {
                ctx: self.ctx(ctx),
                ino,
                extents: vec![pb::ExtentRef {
                    sha256: sha.to_vec(),
                    len: data.len() as u32,
                    first_chunk: off / CHUNK as u64,
                    chunk_crc32c: crcs.clone(),
                }],
                publish_size: false,
                new_size: 0,
            };
            let r = self
                .call("commit_extents", |mut c| {
                    let req = req.clone();
                    async move { c.commit_extents(req).await }
                })
                .map_err(|e| map_rpc("commit_extents", e))?;
            if r.applied {
                return Ok(());
            }
            if r.missing.is_empty() || attempt == 1 {
                return Err(Dfail::Soft("commit refused".into()));
            }
            // the object vanished between the PUT and the commit (or never landed): upload exactly it again, once
            self.stream.n_ext_reput.fetch_add(1, Ordering::Relaxed);
            upload(&tr)?;
        }
        Err(Dfail::Soft("commit refused".into()))
    }
    /// ordinary Write RPCs of at most 1 MiB; returns the size the server reports
    fn plain_write(&self, ctx: &Context, ino: u64, off: u64, data: &[u8]) -> io::Result<u64> {
        let mut done = 0usize;
        let mut last = 0u64;
        while done < data.len() {
            let end = (done + (1 << 20)).min(data.len());
            wsize_note(end - done);
            let req = pb::WriteReq {
                ctx: self.ctx(ctx),
                ino,
                offset: off + done as u64,
                data: data[done..end].to_vec(),
                append: false,
            };
            let w = self.call("write", |mut c| {
                let req = req.clone();
                async move { c.write(req).await }
            })?;
            last = w.new_size;
            if w.written == 0 {
                return Err(eio(libc::EIO));
            }
            done += w.written as usize;
        }
        Ok(last)
    }

    /// Drain: wait for every block in flight, send the tail, then publish the size with ONE SetAttr (only if it grows the file). Ends stream mode.
    /// Returns the first error of any block or of the drain itself.
    pub(crate) fn stream_drain(&self, ino: u64) -> io::Result<()> {
        self.stream_drain_x(ino, false)
    }
    /// `reset`: also forget what the detector has counted for an inode that is not streaming (truncate, O_TRUNC, rename/unlink). Implicit barriers (every plain write calls flush_ino first) must NOT reset it.
    fn stream_drain_x(&self, ino: u64, reset: bool) -> io::Result<()> {
        self.stream_drain_y(ino, reset, true)
    }
    /// `wait` = false (block store, write-behind close / namespace barrier): the file's remaining bytes are STAGED in the pack, not committed; true: also commit and wait
    pub(crate) fn stream_drain_y(&self, ino: u64, reset: bool, wait: bool) -> io::Result<()> {
        let r = self.stream_drain_core(ino, reset);
        if wait && self.stream.on.load(Ordering::Relaxed) && self.blk_cfg_on() {
            let w = self.blk_wait_ino(ino, crate::blocks::Why::Barrier);
            return r.and(w);
        }
        r
    }
    fn stream_drain_core(&self, ino: u64, reset: bool) -> io::Result<()> {
        if !self.stream.on.load(Ordering::Relaxed) {
            return Ok(());
        }
        let s = match self.stream.lookup(ino) {
            Some(s) => s,
            None => return Ok(()),
        };
        let mut g = s.m.lock().unpoison();
        loop {
            match g.phase {
                Phase::Dead => return Ok(()),
                Phase::Counting => {
                    if reset {
                        g.phase = Phase::Dead;
                        drop(g);
                        self.stream.remove(ino, &s);
                        s.cv.notify_all();
                    }
                    return Ok(());
                }
                Phase::Busy => {
                    g = s.cv.wait(g).unpoison();
                }
                Phase::Streaming => break,
            }
        }
        g.phase = Phase::Busy;
        let _dr = crate::phasetrace::span("stream_drain");
        let mut timed_out = false;
        {
            let _w = crate::phasetrace::span("drain_wait_blocks");
            while g.inflight > 0 {
                if self.stream.past_deadline() {
                    timed_out = true;
                    break;
                }
                g = s.cv.wait_timeout(g, Duration::from_millis(200)).unpoison().0;
            }
        }
        let acc = std::mem::take(&mut g.acc);
        let held_blocks = std::mem::take(&mut g.held);
        let held_bytes = std::mem::take(&mut g.held_bytes);
        let no_direct = g.no_direct;
        let k = self.stream.cfg.lock().unpoison().k;
        let pending = std::mem::take(&mut g.pending);
        g.pending_bytes = 0;
        let rand: Vec<(u64, Vec<u8>)> = std::mem::take(&mut g.rand).into_iter().collect();
        let rand_held = g.rand_bytes;
        g.rand_bytes = 0;
        let (ctx, acc_off, mut pub_size) = (g.ctx, g.acc_off, g.pub_size);
        let pub0 = pub_size;
        let mut err = g.err.take();
        drop(g);
        let held = acc.len() + held_bytes + rand_held + pending.values().map(|v| v.len()).sum::<usize>();
        let mut final_attr = None;
        let mut result: io::Result<()> = Ok(());
        if timed_out {
            result = Err(eio(libc::ETIMEDOUT));
        } else if err.is_none() {
            let blocks_mode = self.blk_active();
            let mut run = || -> io::Result<()> {
                if blocks_mode {
                    // block store: the tail (and holes, zero filled) is staged with the size publish on its last piece; no WriteBlocks / Write / SetAttr(size)
                    let floor = rand.iter().map(|(o, v)| *o + v.len() as u64).max().unwrap_or(0);
                    self.blk_stage_tail(&ctx, ino, acc_off, acc.clone(), &pending, pub_size, floor)?;
                    let end = acc_off + acc.len() as u64 + pending.values().map(|v| v.len() as u64).sum::<u64>();
                    if end > pub0 {
                        self.stream.n_publish.fetch_add(1, Ordering::Relaxed);
                    }
                    if !rand.is_empty() {
                        self.blk_overwrite_extents(&ctx, ino, &rand, false)?;
                    }
                    return Ok(());
                }
                // at-close policy: the extents held back go out now, K at a time (the barrier waits for every commit, so the file is complete before the size is published)
                if !held_blocks.is_empty() {
                    let res = crate::direct::par_map(held_blocks.iter().collect::<Vec<_>>(), k, |_, (o, b)| {
                        if self.stream.past_deadline() {
                            return Err(eio(libc::ETIMEDOUT));
                        }
                        let r = self.send_block_x(&ctx, ino, *o, b, !no_direct);
                        self.stream.n_blocks.fetch_add(1, Ordering::Relaxed);
                        r
                    });
                    for r in res {
                        if let Err(e) = r {
                            if e.raw_os_error() != Some(libc::ENOENT) {
                                return Err(e);
                            }
                        }
                    }
                }
                let full = acc.len() / CHUNK * CHUNK;
                let mut end = acc_off + acc.len() as u64;
                if full > 0 {
                    self.send_block_x(&ctx, ino, acc_off, &acc[..full], !no_direct)?;
                }
                if self.stream.past_deadline() {
                    return Err(eio(libc::ETIMEDOUT));
                }
                if full < acc.len() {
                    pub_size = pub_size.max(self.plain_write(&ctx, ino, acc_off + full as u64, &acc[full..])?);
                }
                for (o, v) in &pending {
                    // a hole that never filled: the pieces are plain writes, the gap stays sparse
                    if self.stream.past_deadline() {
                        return Err(eio(libc::ETIMEDOUT));
                    }
                    pub_size = pub_size.max(self.plain_write(&ctx, ino, *o, v)?);
                    end = end.max(*o + v.len() as u64);
                }
                if end > pub_size {
                    let req = pb::SetAttrReq {
                        ctx: self.ctx(&ctx),
                        ino,
                        mask: 8 | 32,
                        mode: 0,
                        uid: 0,
                        gid: 0,
                        size: end,
                        atime_ns: 0,
                        mtime_ns: Core::now_ns(),
                    };
                    final_attr = Some(self.call("set_attr", |mut c| {
                        let req = req.clone();
                        async move { c.set_attr(req).await }
                    })?);
                    pub_size = end;
                }
                // "publishes": a drain that made the file's new size visible on the server, whether by the tail's plain Write (it carries the size) or by the SetAttr(size)
                if end > pub0 {
                    self.stream.n_publish.fetch_add(1, Ordering::Relaxed);
                }
                Ok(())
            };
            if let Err(e) = run() {
                if e.raw_os_error() != Some(libc::ENOENT) {
                    err = Some(e.raw_os_error().unwrap_or(libc::EIO));
                }
            }
        }
        if let (Some(e), Ok(())) = (err, &result) {
            result = Err(eio(e));
        }
        self.stream.mem.fetch_sub(held, Ordering::Relaxed);
        {
            let mut ng = self.nodes.lock().unpoison();
            if let Some(n) = ng.get_mut(&ino) {
                n.inflight = n.inflight.saturating_sub(1);
                if let Some(a) = final_attr {
                    n.attr = Some((a, Instant::now()));
                }
                self.bump(n);
                self.own_mark(n);
            }
        }
        let mut g = s.m.lock().unpoison();
        g.phase = Phase::Dead;
        drop(g);
        self.stream.remove(ino, &s);
        s.cv.notify_all();
        result
    }

    /// exit path (`exit`) and the flush of a live mount: drain every stream under the exit deadline
    pub(crate) fn stream_drain_all(&self, deadline_ms: u64, exit: bool) -> bool {
        let mut ok = true;
        if deadline_ms != 0 {
            self.stream.deadline.store(now_ms() + deadline_ms, Ordering::Relaxed);
        }
        for i in self.stream_inos() {
            if let Err(e) = self.stream_drain_y(i, false, false) {
                eprintln!(
                    "bloom: stream drain {} {}: {e}: NOT stored",
                    if exit { "at exit" } else { "(flush request)" },
                    self.file_desc(i)
                );
                ok = false;
            }
        }
        if self.blk_cfg_on() && !self.blk_drain_all() {
            let v = self.blk_undelivered();
            if v.is_empty() {
                eprintln!("bloom: block store: bytes undelivered (uploads still running at the deadline): NOT stored");
            } else {
                eprintln!(
                    "bloom: block store: data of {} file(s) NOT stored: {}{}",
                    v.len(),
                    v.iter()
                        .take(10)
                        .map(|i| self.file_desc(*i))
                        .collect::<Vec<_>>()
                        .join(", "),
                    if v.len() > 10 {
                        format!(", ... ({} more)", v.len() - 10)
                    } else {
                        String::new()
                    }
                );
            }
            ok = false;
        }
        self.stream.deadline.store(0, Ordering::Relaxed);
        ok
    }
    /// barrier before a namespace operation (unlink/rename/rmdir): every stream of this mount
    pub(crate) fn stream_drain_every(&self) {
        let _p = crate::phasetrace::span("stream_drain_every");
        let wait = !self.blk_cfg_on(); // block store: a namespace operation only stages (the pack entry names the inode, a rename or unlink does not need the bytes committed)
        for i in self.stream_inos() {
            if let Err(e) = self.stream_drain_y(i, true, wait) {
                let mut g = self.nodes.lock().unpoison();
                g.entry(i).or_default().werr = Some(e.raw_os_error().unwrap_or(libc::EIO));
                swallow("stream-leave (reported at close/fsync)", &e);
            }
        }
    }
}

/// bytes a streaming file may keep unstaged before its first block is cut (blocks mode): BLOOM_BLOCK_HOLD_MB, default 32
fn blk_hold() -> usize {
    static H: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *H.get_or_init(|| {
        std::env::var("BLOOM_BLOCK_HOLD_MB")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(32)
            << 20
    })
}

/// bytes of random writes one file may gather before the next one breaks the stream (BLOOM_BLOCK_RAND_MB, default 32)
fn blk_rand_cap() -> usize {
    static H: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *H.get_or_init(|| {
        std::env::var("BLOOM_BLOCK_RAND_MB")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(32)
            << 20
    })
}

/// add a write to the gathered dirty extents: overlapping and adjacent extents are merged, the newest bytes win. Returns (bytes now held for this write's extent, bytes of the extents it replaced) so the caller keeps its byte count.
fn rand_insert(m: &mut BTreeMap<u64, Vec<u8>>, off: u64, buf: &[u8]) -> (usize, usize) {
    use std::ops::Bound::{Excluded, Included};
    let end = off + buf.len() as u64;
    // the extent that overlaps or touches the start of this write (the last one starting at or before it): written into IN PLACE, extended at its end (amortized by the write size, not by the extent size)
    let pred = m
        .range(..=off)
        .next_back()
        .filter(|(o, v)| **o + v.len() as u64 >= off)
        .map(|(o, _)| *o);
    let (base, mut data) = match pred.and_then(|po| m.remove_entry(&po)) {
        Some(e) => e,
        None => (off, Vec::new()),
    };
    let mut removed = data.len();
    let rel = (off - base) as usize;
    if data.len() < rel + buf.len() {
        data.resize(rel + buf.len(), 0);
    }
    data[rel..rel + buf.len()].copy_from_slice(buf);
    // later extents that this write reaches or touches are absorbed: only their bytes beyond the current end are added (the newest bytes, already in `data`, win)
    loop {
        let cur_end = base + data.len() as u64;
        let nk = m
            .range((Excluded(base), Included(cur_end.max(end))))
            .next()
            .map(|(o, _)| *o);
        let Some((k, v)) = nk.and_then(|k| m.remove_entry(&k)) else {
            break;
        };
        removed += v.len();
        let ve = k + v.len() as u64;
        if ve > cur_end {
            data.extend_from_slice(&v[(cur_end - k) as usize..]);
        }
    }
    let n = data.len();
    m.insert(base, data);
    (n, removed)
}

/// bytes written in order (or patched in place) over a range the dirty extents also cover: the newer bytes win there too
fn rand_overlay(m: &mut BTreeMap<u64, Vec<u8>>, off: u64, buf: &[u8]) {
    let end = off + buf.len() as u64;
    for (o, v) in m.range_mut(..end) {
        let e = *o + v.len() as u64;
        if e <= off {
            continue;
        }
        let (a, b) = (off.max(*o), end.min(e));
        v[(a - *o) as usize..(b - *o) as usize].copy_from_slice(&buf[(a - off) as usize..(b - off) as usize]);
    }
}

/// like rand_insert, but for OLDER bytes: wherever an existing extent already covers the range, the existing (newer) bytes win
fn rand_insert_under(m: &mut BTreeMap<u64, Vec<u8>>, off: u64, buf: &[u8]) -> (usize, usize) {
    let mut b = buf.to_vec();
    let end = off + buf.len() as u64;
    for (o, v) in m.range(..end) {
        let e = *o + v.len() as u64;
        if e <= off {
            continue;
        }
        let (lo, hi) = (off.max(*o), end.min(e));
        b[(lo - off) as usize..(hi - off) as usize].copy_from_slice(&v[(lo - *o) as usize..(hi - *o) as usize]);
    }
    rand_insert(m, off, &b)
}
