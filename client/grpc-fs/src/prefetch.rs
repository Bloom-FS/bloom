//! Read prefetch: the kernel's default read-ahead is 128 KiB, so a sequential read is one 128 KiB FUSE READ at a time (at most
//! 2 in flight) and runs at ~128 KiB / RTT. A plain user cannot raise it, so a file that is being read sequentially is fetched ahead by the client itself:
//! 1 MiB blocks, up to K of them in flight (one thread, one Read RPC each), and the kernel's small READs are answered from RAM. Opt-in (`--opt readahead`
//! or `BLOOM_READ_PREFETCH=1`), default off.
//!
//! Freshness (never staler than the kernel's own attribute timeout): a block is dropped 1 s after it was fetched; all of a file's blocks are dropped at open and on
//! any write/truncate/fallocate/setattr/namespace operation through this mount; and every READ compares the size+mtime the node attributes had when streaming began
//! with the current ones (a getattr that sees a change made on another mount drops the window).
use super::*;
use std::collections::BTreeMap;
use std::sync::Condvar;
use std::sync::atomic::AtomicUsize;

pub const BLK: u64 = 1 << 20;

#[derive(Clone, Copy, Debug)]
pub struct PfCfg {
    pub on: bool,
    /// blocks in flight / kept ahead per streaming file
    pub k: usize,
    /// soft cap on buffered bytes over all files (scheduling stops above it; the reader never blocks on it)
    pub mem: usize,
    /// sequential READs (>= 32 KiB each) before a file starts to be prefetched
    pub after: u32,
    /// a fetched block is dropped after this long (the attribute TTL we hand the kernel)
    pub ttl_ms: u64,
}
impl PfCfg {
    pub fn from_env(opt_on: bool) -> PfCfg {
        let n = |k: &str, d: u64| {
            std::env::var(k)
                .ok()
                .and_then(|v| {
                    let v = v.trim().to_ascii_lowercase();
                    let (x, m) = if let Some(x) = v.strip_suffix('m') {
                        (x.to_string(), 1u64 << 20)
                    } else if let Some(x) = v.strip_suffix('k') {
                        (x.to_string(), 1 << 10)
                    } else {
                        (v.clone(), 1)
                    };
                    x.parse::<u64>().ok().map(|x| x * m)
                })
                .unwrap_or(d)
        };
        PfCfg {
            on: opt_on || std::env::var("BLOOM_READ_PREFETCH").map_or(false, |v| v == "1"),
            k: (n("BLOOM_READ_PREFETCH_K", 8) as usize).clamp(1, 32),
            mem: n("BLOOM_READ_PREFETCH_MEM", 64 << 20) as usize,
            after: n("BLOOM_READ_PREFETCH_AFTER", 2) as u32,
            ttl_ms: n("BLOOM_READ_PREFETCH_TTL_MS", 1000),
        }
    }
}

static PF_HITS: AtomicU64 = AtomicU64::new(0); // READs answered from the buffer
static PF_FALLBACK: AtomicU64 = AtomicU64::new(0); // READs of a streaming file that had to take the normal path
static PF_BLOCKS: AtomicU64 = AtomicU64::new(0); // blocks fetched
static PF_EXPIRED: AtomicU64 = AtomicU64::new(0); // blocks dropped because they were older than the TTL
static PF_DROPS: AtomicU64 = AtomicU64::new(0); // whole-file drops (write, open, attribute change, jump, ...)
static PF_FETCH_ERR: AtomicU64 = AtomicU64::new(0);
// read path of `--opt chunks`: ReadPlan + presigned GETs
pub static CP_PLANS: AtomicU64 = AtomicU64::new(0); // ReadPlan calls
pub static CP_WINDOWS: AtomicU64 = AtomicU64::new(0); // windows served from a plan
pub static CP_GETS: AtomicU64 = AtomicU64::new(0); // presigned GETs issued
pub static CP_GET_RANGED: AtomicU64 = AtomicU64::new(0); // ... of a part of an object (Range)
pub static CP_GET_WHOLE: AtomicU64 = AtomicU64::new(0); // ... of a whole object (sha256 verified too)
pub static CP_GET_BYTES: AtomicU64 = AtomicU64::new(0); // bytes downloaded from the object store
pub static CP_INLINE_BYTES: AtomicU64 = AtomicU64::new(0); // bytes that came inline in the plan
pub static CP_HOLE_BYTES: AtomicU64 = AtomicU64::new(0);
pub static CP_REPLANS: AtomicU64 = AtomicU64::new(0); // plan asked again (expired URL / failed GET)
pub static CP_FALLBACKS: AtomicU64 = AtomicU64::new(0); // windows that fell back to the plain Read RPC
pub static CP_VERIFY_FAIL: AtomicU64 = AtomicU64::new(0); // windows given up because the bytes did not verify
static GET_GATE: std::sync::OnceLock<crate::direct::MemGate> = std::sync::OnceLock::new();
/// parallel windows (of GROUP blocks) kept ahead per streaming file in plan mode
fn plan_window() -> u64 {
    static W: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *W.get_or_init(|| {
        std::env::var("BLOOM_CHUNKS_WINDOW")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(8u64)
            .clamp(1, 32)
    })
}
/// blocks per plan window (4 x 1 MiB, about one extent)
const GROUP: u64 = 4;
pub fn plan_line() -> String {
    let g = |a: &AtomicU64| a.load(Ordering::Relaxed);
    format!(
        " plans={} plan_windows={} gets={} gets_ranged={} gets_whole={} get_bytes={} plan_inline_bytes={} plan_hole_bytes={} replans={} read_fallbacks={} verify_fail={}",
        g(&CP_PLANS),
        g(&CP_WINDOWS),
        g(&CP_GETS),
        g(&CP_GET_RANGED),
        g(&CP_GET_WHOLE),
        g(&CP_GET_BYTES),
        g(&CP_INLINE_BYTES),
        g(&CP_HOLE_BYTES),
        g(&CP_REPLANS),
        g(&CP_FALLBACKS),
        g(&CP_VERIFY_FAIL)
    )
}
pub fn prefetch_summary() -> String {
    let h = PF_HITS.load(Ordering::Relaxed);
    let b = PF_BLOCKS.load(Ordering::Relaxed);
    if h == 0 && b == 0 && PF_FALLBACK.load(Ordering::Relaxed) == 0 {
        return String::new();
    }
    format!(
        "hits={h} fallbacks={} blocks={b} expired={} drops={} fetch_errors={}",
        PF_FALLBACK.load(Ordering::Relaxed),
        PF_EXPIRED.load(Ordering::Relaxed),
        PF_DROPS.load(Ordering::Relaxed),
        PF_FETCH_ERR.load(Ordering::Relaxed)
    )
}

enum Slot {
    Pending,
    Ready { data: Vec<u8>, eof: bool, at: Instant },
}
struct Inner {
    next: u64,
    seq: u32,
    streaming: bool,
    blocks: BTreeMap<u64, Slot>,
    /// index of the block that holds the end of the file, once known
    eof_blk: Option<u64>,
    stamp: Option<(u64, i64)>,
    /// bumped by every drop: a fetch that finishes after a drop discards its data
    gen: u64,
}
struct Pf {
    m: Mutex<Inner>,
    cv: Condvar,
}
pub struct Mgr {
    cfg: Mutex<PfCfg>,
    on: std::sync::atomic::AtomicBool,
    map: Mutex<HashMap<u64, Arc<Pf>>>,
    mem: AtomicUsize,
}
impl Mgr {
    pub fn new(cfg: PfCfg) -> Mgr {
        Mgr {
            on: std::sync::atomic::AtomicBool::new(cfg.on),
            cfg: Mutex::new(cfg),
            map: Default::default(),
            mem: AtomicUsize::new(0),
        }
    }
    pub fn configure(&self, cfg: PfCfg) {
        *self.cfg.lock().unpoison() = cfg;
        self.on.store(cfg.on, Ordering::Relaxed);
    }
    pub fn on_cfg(&self) -> bool {
        self.on.load(Ordering::Relaxed)
    }
    fn get(&self, ino: u64) -> Arc<Pf> {
        let mut m = self.map.lock().unpoison();
        if m.len() > 4096 {
            m.clear();
        }
        m.entry(ino)
            .or_insert_with(|| {
                Arc::new(Pf {
                    m: Mutex::new(Inner {
                        next: 0,
                        seq: 0,
                        streaming: false,
                        blocks: BTreeMap::new(),
                        eof_blk: None,
                        stamp: None,
                        gen: 0,
                    }),
                    cv: Condvar::new(),
                })
            })
            .clone()
    }
    fn lookup(&self, ino: u64) -> Option<Arc<Pf>> {
        self.map.lock().unpoison().get(&ino).cloned()
    }
}
fn ready_bytes(g: &Inner) -> usize {
    g.blocks
        .values()
        .map(|s| match s {
            Slot::Ready { data, .. } => data.len(),
            _ => 0,
        })
        .sum()
}
fn reset(mgr: &Mgr, g: &mut Inner) {
    mgr.mem
        .fetch_sub(ready_bytes(g).min(mgr.mem.load(Ordering::Relaxed)), Ordering::Relaxed);
    g.blocks.clear();
    g.eof_blk = None;
    g.streaming = false;
    g.seq = 0;
    g.stamp = None;
    g.gen += 1;
}

impl Core {
    pub(crate) fn pf_on(&self) -> bool {
        self.pf.on.load(Ordering::Relaxed)
    }
    /// the file's content may have changed (or is about to be read afresh): forget everything fetched ahead
    pub(crate) fn pf_drop(&self, ino: u64) {
        if !self.pf_on() {
            return;
        }
        if let Some(p) = self.pf.lookup(ino) {
            let mut g = p.m.lock().unpoison();
            if g.streaming || !g.blocks.is_empty() {
                PF_DROPS.fetch_add(1, Ordering::Relaxed);
            }
            reset(&self.pf, &mut g);
            p.cv.notify_all();
        }
    }
    /// namespace operations (unlink, rename, ...): drop every file's state
    pub(crate) fn pf_drop_all(&self) {
        if !self.pf_on() {
            return;
        }
        let all: Vec<Arc<Pf>> = self.pf.map.lock().unpoison().values().cloned().collect();
        for p in all {
            let mut g = p.m.lock().unpoison();
            if g.streaming || !g.blocks.is_empty() {
                PF_DROPS.fetch_add(1, Ordering::Relaxed);
            }
            reset(&self.pf, &mut g);
            p.cv.notify_all();
        }
    }
    fn pf_stamp(&self, ino: u64) -> Option<(u64, i64)> {
        self.nodes
            .lock()
            .unpoison()
            .get(&ino)
            .and_then(|n| n.attr.as_ref().map(|(a, _)| (a.size, a.mtime_ns)))
    }

    /// A READ of `size` bytes at `off`. Some(Ok(bytes)) = answered from the buffer (possibly shorter at EOF), None = use the normal path.
    pub(crate) fn pf_serve(self: &Arc<Self>, ctx: &Context, ino: u64, off: u64, size: usize) -> Option<Vec<u8>> {
        if !self.pf_on() || size < 32 << 10 {
            return None;
        }
        let cfg = *self.pf.cfg.lock().unpoison();
        let p = self.pf.get(ino);
        let mut g = p.m.lock().unpoison();
        // freshness 1: blocks older than the TTL
        let ttl = Duration::from_millis(cfg.ttl_ms);
        let old: Vec<u64> = g
            .blocks
            .iter()
            .filter_map(|(b, s)| match s {
                Slot::Ready { at, .. } if at.elapsed() > ttl => Some(*b),
                _ => None,
            })
            .collect();
        for b in old {
            if let Some(Slot::Ready { data, .. }) = g.blocks.remove(&b) {
                self.pf
                    .mem
                    .fetch_sub(data.len().min(self.pf.mem.load(Ordering::Relaxed)), Ordering::Relaxed);
                PF_EXPIRED.fetch_add(1, Ordering::Relaxed);
                if g.eof_blk == Some(b) {
                    g.eof_blk = None;
                }
            }
        }
        // freshness 2: the attributes this mount sees changed since streaming began (a remote writer, noticed by the kernel's getattr revalidation)
        if g.streaming {
            if let (Some(s0), Some(s1)) = (g.stamp, self.pf_stamp(ino)) {
                if s0 != s1 {
                    PF_DROPS.fetch_add(1, Ordering::Relaxed);
                    reset(&self.pf, &mut g);
                    p.cv.notify_all();
                }
            }
        }
        let idx = off / BLK;
        let seqhit = off == g.next || g.blocks.contains_key(&idx);
        if seqhit {
            g.seq = g.seq.saturating_add(1);
        } else {
            if g.streaming || !g.blocks.is_empty() {
                PF_DROPS.fetch_add(1, Ordering::Relaxed);
            }
            reset(&self.pf, &mut g);
            g.seq = 0;
            p.cv.notify_all();
        }
        g.next = off + size as u64;
        if !g.streaming && g.seq >= cfg.after {
            g.streaming = true;
            g.stamp = self.pf_stamp(ino);
        }
        if !g.streaming {
            return None;
        }
        // beyond the known end of the file: empty answer
        if g.eof_blk.map_or(false, |e| idx > e) {
            PF_HITS.fetch_add(1, Ordering::Relaxed);
            return Some(Vec::new());
        }
        // keep the window full: blocks idx ..= idx + K; what is more than one block behind the reader is freed (the kernel's page cache has what it already read)
        let gen = g.gen;
        let behind: Vec<u64> = g.blocks.keys().copied().filter(|b| *b + 1 < idx).collect(); // keep one block behind: the kernel's worker threads reorder requests a little
        for b in behind {
            if let Some(Slot::Ready { data, .. }) = g.blocks.remove(&b) {
                self.pf
                    .mem
                    .fetch_sub(data.len().min(self.pf.mem.load(Ordering::Relaxed)), Ordering::Relaxed);
            } else {
                g.blocks.remove(&b);
            }
        }
        let plan = self.plan_mode();
        let ahead = if plan { plan_window() * GROUP } else { cfg.k as u64 };
        let mut b = idx;
        while b <= idx + ahead {
            if g.eof_blk.map_or(false, |e| b > e) {
                break;
            }
            if self.pf.mem.load(Ordering::Relaxed)
                > cfg.mem.max(if plan {
                    (ahead as usize + GROUP as usize) << 20
                } else {
                    0
                })
                && b > idx
            {
                break;
            }
            if !g.blocks.contains_key(&b) {
                if plan {
                    // one thread per run of absent blocks inside a GROUP-aligned window
                    let gend = (b / GROUP + 1) * GROUP;
                    let mut e = b;
                    while e < gend && !g.blocks.contains_key(&e) && !g.eof_blk.map_or(false, |x| e > x) {
                        g.blocks.insert(e, Slot::Pending);
                        e += 1;
                    }
                    let n = e - b;
                    let (core, p2, cx) = (self.clone(), p.clone(), *ctx);
                    // no thread to be had: forget these blocks, the reader fetches what it needs itself
                    if crate::spawn_or_return("bloom-prefetch", move || core.pf_fetch_plan(&p2, cx, ino, b, n, gen))
                        .is_some()
                    {
                        for x in b..e {
                            g.blocks.remove(&x);
                        }
                        break;
                    }
                    b = e;
                    continue;
                }
                g.blocks.insert(b, Slot::Pending);
                let (core, p2, cx) = (self.clone(), p.clone(), *ctx);
                if crate::spawn_or_return("bloom-prefetch", move || core.pf_fetch(&p2, cx, ino, b, gen)).is_some() {
                    g.blocks.remove(&b);
                    break;
                }
            }
            b += 1;
        }
        // serve [off, off+size) from the blocks, waiting for pending ones
        let mut out: Vec<u8> = Vec::with_capacity(size);
        let mut pos = off;
        let end = off + size as u64;
        while pos < end {
            let bi = pos / BLK;
            let waited = Instant::now();
            loop {
                match g.blocks.get(&bi) {
                    Some(Slot::Ready { data, eof, .. }) => {
                        let s0 = (pos - bi * BLK) as usize;
                        let want_e = ((end - bi * BLK).min(BLK)) as usize; // where the request ends inside this block
                        let avail = data.len();
                        if s0 >= avail {
                            // nothing at this position in the block: legitimate only at the end of the file
                            if *eof {
                                PF_HITS.fetch_add(1, Ordering::Relaxed);
                                return Some(out);
                            }
                            PF_FALLBACK.fetch_add(1, Ordering::Relaxed);
                            return None;
                        }
                        let e = want_e.min(avail);
                        out.extend_from_slice(&data[s0..e]);
                        if e < want_e {
                            // the block is shorter than asked
                            if *eof {
                                PF_HITS.fetch_add(1, Ordering::Relaxed);
                                return Some(out);
                            }
                            PF_FALLBACK.fetch_add(1, Ordering::Relaxed);
                            return None;
                        }
                        pos = bi * BLK + e as u64;
                        break;
                    }
                    Some(Slot::Pending) => {
                        if waited.elapsed() > Duration::from_secs(60) {
                            PF_FALLBACK.fetch_add(1, Ordering::Relaxed);
                            return None;
                        }
                        let _w = crate::phasetrace::span("pf_wait_block");
                        g = p.cv.wait_timeout(g, Duration::from_millis(500)).unpoison().0;
                        if g.gen != gen {
                            PF_FALLBACK.fetch_add(1, Ordering::Relaxed);
                            return None;
                        } // dropped while waiting
                    }
                    None => {
                        PF_FALLBACK.fetch_add(1, Ordering::Relaxed);
                        return None;
                    } // failed fetch, memory cap, or dropped: the normal path (and its error) takes over
                }
            }
        }
        PF_HITS.fetch_add(1, Ordering::Relaxed);
        Some(out)
    }

    fn pf_fetch(&self, p: &Arc<Pf>, ctx: Context, ino: u64, b: u64, gen: u64) {
        let _t = crate::phasetrace::span("pf_fetch");
        let req = pb::ReadReq {
            ctx: self.ctx(&ctx),
            ino,
            offset: b * BLK,
            len: BLK as u32,
        };
        let r = self.call("read", |mut c| {
            let req = req.clone();
            async move { c.read(req).await }
        });
        PF_BLOCKS.fetch_add(1, Ordering::Relaxed);
        let mut g = p.m.lock().unpoison();
        if g.gen != gen {
            p.cv.notify_all();
            return;
        } // the file was dropped while we fetched: discard
        match r {
            Ok(resp) => {
                self.pf.mem.fetch_add(resp.data.len(), Ordering::Relaxed);
                if resp.eof {
                    g.eof_blk = Some(b);
                }
                g.blocks.insert(
                    b,
                    Slot::Ready {
                        data: resp.data,
                        eof: resp.eof,
                        at: Instant::now(),
                    },
                );
            }
            Err(_) => {
                PF_FETCH_ERR.fetch_add(1, Ordering::Relaxed);
                g.blocks.remove(&b);
            }
        }
        p.cv.notify_all();
    }
    /// `--opt chunks` and a usable chunk store and the plan path not latched off / paused
    fn plan_mode(&self) -> bool {
        if std::env::var_os("BLOOM_CHUNKS_NOPLAN").is_some() {
            return false;
        }
        {
            let st = self.stream.plan_st.lock().unpoison();
            if st.0 || st.1.map_or(false, |t| Instant::now() < t) {
                return false;
            }
        }
        self.cs_ready().is_some()
    }
    fn plan_pause(&self, why: &str, latch: bool) {
        let mut st = self.stream.plan_st.lock().unpoison();
        if latch {
            if !st.0 {
                eprintln!("bloom: ReadPlan unusable ({why}): plain Read from now on");
            }
            st.0 = true;
        } else {
            eprintln!("bloom: ReadPlan path paused 30 s ({why})");
            st.1 = Some(Instant::now() + Duration::from_secs(30));
        }
    }
    /// Blocks `b0 .. b0+n` (BLK each) from ONE ReadPlan window: inline and hole segments are copied, remote segments are fetched by presigned GET (parallel, crc32c per chunk,
    /// sha256 when the whole object came) and cut to the window. An expired URL or a failed GET re-plans ONCE; anything else (or the second failure) answers the window with the
    /// plain Read RPC, block by block.
    fn pf_fetch_plan(&self, p: &Arc<Pf>, ctx: Context, ino: u64, b0: u64, n: u64, gen: u64) {
        let _t = crate::phasetrace::span("pf_fetch_plan");
        let (w0, w1) = (b0 * BLK, (b0 + n) * BLK);
        let mut last: Option<String> = None;
        for attempt in 0..2 {
            if attempt > 0 {
                CP_REPLANS.fetch_add(1, Ordering::Relaxed);
            }
            match self.plan_window_once(&ctx, ino, w0, w1) {
                Ok((buf, end, eof)) => {
                    CP_WINDOWS.fetch_add(1, Ordering::Relaxed);
                    let mut g = p.m.lock().unpoison();
                    if g.gen != gen {
                        p.cv.notify_all();
                        return;
                    }
                    for j in 0..n {
                        let (jb, je) = ((b0 + j) * BLK, (b0 + j + 1) * BLK);
                        let (s, e) = (jb.min(end), je.min(end));
                        let data = buf[(s - w0) as usize..(e - w0) as usize].to_vec();
                        let is_eof = eof && end < je;
                        self.pf.mem.fetch_add(data.len(), Ordering::Relaxed);
                        if is_eof {
                            g.eof_blk = Some(g.eof_blk.map_or(b0 + j, |x| x.min(b0 + j)));
                        }
                        g.blocks.insert(
                            b0 + j,
                            Slot::Ready {
                                data,
                                eof: is_eof,
                                at: Instant::now(),
                            },
                        );
                    }
                    p.cv.notify_all();
                    return;
                }
                Err((retry, msg)) => {
                    last = Some(msg);
                    if !retry {
                        break;
                    }
                }
            }
        }
        if let Some(m) = last {
            eprintln!("bloom: read plan window at {w0} failed ({m}): plain Read");
        }
        CP_FALLBACKS.fetch_add(1, Ordering::Relaxed);
        for j in 0..n {
            self.pf_fetch(p, ctx, ino, b0 + j, gen);
        }
    }
    /// One plan round for [w0, w1): (bytes of the window up to `end`, end offset reached, eof). Err((worth a re-plan, text)).
    fn plan_window_once(
        &self,
        ctx: &Context,
        ino: u64,
        w0: u64,
        w1: u64,
    ) -> Result<(Vec<u8>, u64, bool), (bool, String)> {
        use crate::direct as d;
        let mut buf = vec![0u8; (w1 - w0) as usize];
        let mut off = w0;
        let mut end = w0;
        let mut eof = false;
        let mut jobs: Vec<d::GetJob> = vec![];
        let mut dest: Vec<(u64, u32)> = vec![]; // (segment offset, segment len) per job
        while off < w1 {
            let req = pb::ReadPlanReq {
                ctx: self.ctx(ctx),
                ino,
                offset: off,
                len: w1 - off,
            };
            CP_PLANS.fetch_add(1, Ordering::Relaxed);
            let r = match self.call("read_plan", |mut c| {
                let req = req.clone();
                async move { c.read_plan(req).await }
            }) {
                Ok(r) => r,
                Err(e) => {
                    let un = e.raw_os_error() == Some(libc::ENOSYS);
                    self.plan_pause(&e.to_string(), un);
                    return Err((false, format!("ReadPlan: {e}")));
                }
            };
            for sg in r.segments {
                let (so, sl) = (sg.offset, sg.len as u64);
                // intersect the segment with the window
                let (a, z) = (so.max(w0), (so + sl).min(w1));
                match sg.kind {
                    Some(pb::segment::Kind::InlineData(data)) => {
                        if z > a {
                            buf[(a - w0) as usize..(z - w0) as usize]
                                .copy_from_slice(&data[(a - so) as usize..(z - so) as usize]);
                            CP_INLINE_BYTES.fetch_add(z - a, Ordering::Relaxed);
                        }
                    }
                    None => {
                        CP_HOLE_BYTES.fetch_add(z.saturating_sub(a), Ordering::Relaxed);
                    }
                    Some(pb::segment::Kind::Remote(rm)) => {
                        if z <= a {
                            continue;
                        }
                        let ck = crate::stream::CHUNK as u64;
                        let hdrs: Vec<(String, String)> =
                            rm.headers.iter().map(|h| (h.name.clone(), h.value.clone())).collect();
                        // the whole object when the segment is the whole object AND the window needs all of it (sha256 + crc32c); otherwise only the chunks of the segment that the
                        // window touches (Range, crc32c per chunk): a window never downloads the part of an extent that belongs to its neighbour
                        let whole = rm.obj_off == 0 && sl == rm.obj_len as u64 && a == so && z == so + sl;
                        if whole {
                            jobs.push(d::GetJob {
                                url: rm.url.clone(),
                                headers: hdrs,
                                off: 0,
                                len: 0,
                                chunk: crate::stream::CHUNK,
                                crcs: rm.chunk_crc32c.clone(),
                                sha: Some(rm.sha256.clone()),
                            });
                            dest.push((so, sg.len));
                            CP_GET_WHOLE.fetch_add(1, Ordering::Relaxed);
                        } else {
                            let (ca, cz) = ((a - so) / ck, (z - so + ck - 1) / ck); // chunk indexes inside the segment
                            let (a2, z2) = (so + ca * ck, (so + cz * ck).min(so + sl));
                            let crcs: Vec<u32> = rm
                                .chunk_crc32c
                                .iter()
                                .skip(ca as usize)
                                .take((cz - ca) as usize)
                                .copied()
                                .collect();
                            jobs.push(d::GetJob {
                                url: rm.url.clone(),
                                headers: hdrs,
                                off: rm.obj_off as u64 + (a2 - so),
                                len: z2 - a2,
                                chunk: crate::stream::CHUNK,
                                crcs,
                                sha: None,
                            });
                            dest.push((a2, (z2 - a2) as u32));
                            CP_GET_RANGED.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            }
            if r.next_offset <= off && !r.eof {
                return Err((false, "ReadPlan made no progress".into()));
            }
            end = if r.eof {
                r.next_offset.max(off).min(w1)
            } else {
                r.next_offset.min(w1)
            };
            eof = r.eof;
            if r.eof {
                break;
            }
            off = r.next_offset;
        }
        if !jobs.is_empty() {
            let tr = self.cs_transport();
            let gate = GET_GATE.get_or_init(|| crate::direct::MemGate::new(256 << 20));
            let par = jobs.len().min(4);
            CP_GETS.fetch_add(jobs.len() as u64, Ordering::Relaxed);
            let res = d::get_all(&tr, jobs, par, gate);
            for (k, rr) in res.into_iter().enumerate() {
                match rr {
                    Ok(b) => {
                        CP_GET_BYTES.fetch_add(b.len() as u64, Ordering::Relaxed);
                        let (so, sl) = dest[k];
                        let (a, z) = (so.max(w0), (so + sl as u64).min(w1));
                        if z > a && (z - so) as usize <= b.len() {
                            buf[(a - w0) as usize..(z - w0) as usize]
                                .copy_from_slice(&b[(a - so) as usize..(z - so) as usize]);
                        }
                    }
                    Err(e) => {
                        if e.kind == d::Kind::Corrupt {
                            CP_VERIFY_FAIL.fetch_add(1, Ordering::Relaxed);
                        }
                        // expired / transient / missing: one re-plan; a corrupt answer is not retried beyond the library's own fresh GET
                        return Err((
                            matches!(e.kind, d::Kind::Expired | d::Kind::Transient | d::Kind::NotFound),
                            format!("GET: {e}"),
                        ));
                    }
                }
            }
        }
        if end < w0 {
            end = w0;
        }
        buf.truncate((end - w0) as usize);
        Ok((buf, end, eof))
    }
}
