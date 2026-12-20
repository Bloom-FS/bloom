//! `batch` option (BLOOM_OPT=batch). Client-side half of ReserveInos + Batch
//!.
//!
//! Namespace and attribute mutations are acknowledged to the application immediately, queued in the order they arrive, and
//! sent as ONE Batch at a barrier (fsync, fsyncdir, destroy, read of a dirty file, a non-batchable op, the
//! 300 ms timer, queue limits). Between acknowledgement and flush an in-memory OVERLAY answers lookup / getattr /
//! readdir / readlink for everything the server has not seen yet. Rule everywhere: when in doubt, flush first.
//!
//! Locking: one mutex (`Batcher::st`). A flush takes the queue out, sets `flushing`, sends WITHOUT the lock, then
//! clears the whole overlay (the server now has everything). Mutators wait while `flushing`; readers of server
//! state re-run if a flush overlapped their RPC (`flush_gen`). Order with the old caches: st -> Core::nodes.
use super::*;
use std::collections::VecDeque;
use std::sync::{Condvar, MutexGuard};

pub(crate) type BOp = pb::batch_op::Op;

/// `Inode.generation` the server stores for every node it creates (server/core/src/fsops.rs make_node_at, init_volume: `generation: 1`).
/// The kernel remembers the generation of the Entry we returned at create/mkdir/symlink; when a later LOOKUP of the same
/// nodeid reports another one, fuse_iget() declares the nodeid REUSED, marks the old inode BAD (every later operation on it
/// is EIO, a page fault on a mapping of it is SIGBUS) and drops it. A locally created node must therefore carry the server's value.
pub(crate) const NEW_NODE_GENERATION: u64 = 1;

/// Name an unlinked-but-still-open file gets on the server (the server frees an inode when its last name goes, which a
/// process holding the file open or mapped does not expect: POSIX keeps it readable until the last close; without this a
/// page fault on a mapping of a pruned git object is SIGBUS). Like NFS "silly rename". Never shown to applications.
const HIDDEN: &str = ".bloom-del-";
/// ^\.tmp-[0-9]+-pack-
pub(crate) fn is_tmp_pack(name: &str) -> bool {
    match name.strip_prefix(".tmp-") {
        Some(r) => {
            let d = r.bytes().take_while(|b| b.is_ascii_digit()).count();
            d > 0 && r[d..].starts_with("-pack-")
        }
        None => false,
    }
}
pub(crate) static HIDDEN_SEQ: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
pub(crate) fn hidden_snap() -> (usize, usize) {
    (
        HIDDEN_SEQ.load(Ordering::SeqCst),
        HIDDEN_INFLIGHT.load(Ordering::SeqCst),
    )
}
pub(crate) static HIDDEN_INFLIGHT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
/// remove an orphan record AND count its pending delete (decremented by del_hidden)
fn take_orphan(g: &mut BState, ino: u64) -> Option<(u64, String)> {
    let r = g.orphans.remove(&ino);
    if r.is_some() {
        HIDDEN_SEQ.fetch_add(1, Ordering::SeqCst);
        HIDDEN_INFLIGHT.fetch_add(1, Ordering::SeqCst);
        if g.reaped.len() >= KNOWN_MAX {
            g.reaped.clear();
        }
        g.reaped.insert(ino);
    }
    r
} // the hidden name is deleted: the inode is gone for good (a commit entry of its data answers ENOENT, expected)
fn hidden_name(ino: u64) -> String {
    format!("{HIDDEN}{ino}")
}
/// a removed directory that is still in use is parked as ".bloom-del-d<ino>"
fn hidden_dir_name(ino: u64) -> String {
    format!("{HIDDEN}d{ino}")
}
fn hidden_op(parent: u64, name: String) -> pb::BatchOp {
    let n = pb::NameOp {
        parent,
        name: name.clone(),
    };
    pb::BatchOp {
        op: Some(if name.starts_with(&format!("{HIDDEN}d")) {
            BOp::Rmdir(n)
        } else {
            BOp::Unlink(n)
        }),
    }
}
const KNOWN_MAX: usize = 200_000;

#[derive(Clone, Debug)]
pub struct BatchCfg {
    /// List a directory instead of sending a lookup when this many lookups of names in it went to the server within one TTL, the
    /// earlier ones having found their name (`BLOOM_LIST_AFTER`, 2 by default; 0 = never): see `bat_lookup`
    pub list_after: u32,
    pub reserve: u32,
    pub max_ops: usize,
    pub max_bytes: usize,
    pub timer_ms: u64,
    /// flush/release (close) of a file is a barrier. Default false: close is NOT a barrier (else tar makes one batch per file).
    pub close_barrier: bool,
    /// register the atexit flush (tests switch it off)
    pub exit_hook: bool,
    /// kernel entry/attr timeout we hand out in batch mode (default 1000 ms, the same as without the batch option). Single writer per branch makes longer values safe.
    pub ttl_ms: u64,
    /// timeout of a NEGATIVE lookup reply (kernel caches "does not exist"); 0 = off (default). Our own creates/renames through this mount replace it.
    pub neg_ttl_ms: u64,
    /// keep unlinked-while-open files alive under a hidden name (default on; BLOOM_BATCH_HIDDEN=0 switches it off)
    pub hidden: bool,
    /// ENOENT of a queued unlink/rmdir is a hard failure (EIO at the barrier + history dump) instead of a silent drop
    pub strict: bool,
    /// identifies this mount to the server (batch_seq is counted per branch AND client_id). None = random, chosen once at mount.
    pub client_id: Option<String>,
    /// POSIX DEVIATION (shortcut): readdir/readdirplus do not list names matching ^\.tmp-[0-9]+-pack- (git's in-progress packs). Lookup, open,
    /// create, rename and unlink of those names work normally. Why: a concurrent git process that lists objects/pack takes another
    /// process's not-yet-final .tmp-PID-pack-HASH.idx for a live pack and prunes loose objects against it; the owner may then abort and
    /// delete it (observed data loss). Default off; BLOOM_HIDE_TMP_PACKS=1 switches it on.
    pub hide_tmp_packs: bool,
    /// park an in-use directory under a hidden name instead of rmdir (single-mount protection against ENOENT for holders). OFF by default:
    /// check-then-rename is not atomic, so with several mounts a create racing the rmdir is lost (found by a multi-mount test).
    pub hidden_dirs: bool,
    /// PRIVATE volume only (single writer by construction): after a successful flush keep what the overlay knew (names -> inode, tombstones, patched attrs)
    /// instead of dropping it, so later lookups/getattrs need no round trip. Any failed flush / direct-RPC mutation clears it.
    pub retain: bool,
    /// data safety: on a transient/unknown error (server unreachable, timeout, x-retryable) keep the batch and resend the SAME seq forever (backoff retry_min_ms..retry_max_ms)
    /// instead of dropping its ops after 9 attempts. BLOOM_BATCH_KEEP=0 gives up after those 9 attempts instead. At exit the client gives up after exit_giveup_s (loud log, non-zero exit).
    pub keep_resending: bool,
    /// reactive split: a Batch the server refuses as too large (ResourceExhausted x-errno 27) or aborts for its time budget (x-batch-slow, x-batch-fit-ops) is KNOWN not applied: halve / cut at the hint and resend the pieces in order with consecutive seqs. BLOOM_BATCH_SPLIT=0 disables.
    pub split: bool,
    /// proactive sizing: EWMA of server ms per op from the batch round trips, AIMD on the effective cap so a batch stays <= target_ms of expected server work (default 1.5 s, half of the server's batch time budget BLOOMD_BATCH_BUDGET_MS, 3 s by default). BLOOM_BATCH_AUTOSIZE=1.
    pub autosize: bool,
    /// retry create/mkdir/unlink/rmdir/rename/link/symlink/mknod on `x-retryable` ONLY when the server says `x-outcome: not-applied` (same bounded policy as the idempotent RPCs); unknown/absent -> EIO. BLOOM_NSOP_RETRY=1, default off.
    pub nsop_retry: bool,
    /// version token (BLOOM_VERSION_TOKEN=1, see `VerTok` in lib.rs): learn x-version from successful volume replies, send x-min-version. Default off.
    pub version_token: bool,
    /// channel pool (BLOOM_CHANNELS=K, default 1): K HTTP/2 connections per mount so a Service/proxy can spread one mount over several server pods. Needs the version token (read-your-writes across server replicas); locks, the lease and the Batch stream of the batch option stay on channel 0, plain-batch slot i uses channel i mod K, all other RPCs round-robin.
    pub channels: usize,
    pub target_ms: u64,
    pub retry_min_ms: u64,
    pub retry_max_ms: u64,
    pub exit_giveup_s: u64,
}
impl Default for BatchCfg {
    fn default() -> Self {
        BatchCfg {
            list_after: 2,
            reserve: 256,
            max_ops: 512,
            max_bytes: 3 << 20,
            timer_ms: 300,
            close_barrier: false,
            exit_hook: true,
            ttl_ms: 1000,
            neg_ttl_ms: 0,
            hidden: true,
            strict: false,
            client_id: None,
            hide_tmp_packs: false,
            hidden_dirs: false,
            retain: false,
            keep_resending: true,
            split: true,
            autosize: false,
            nsop_retry: false,
            version_token: false,
            channels: 1,
            target_ms: 1500,
            retry_min_ms: 100,
            retry_max_ms: 5000,
            exit_giveup_s: 60,
        }
    }
}
impl BatchCfg {
    pub fn from_env() -> BatchCfg {
        let mut c = BatchCfg::default();
        let num = |k: &str| std::env::var(k).ok().and_then(|v| v.parse::<u64>().ok());
        if let Some(v) = num("BLOOM_BATCH_RESERVE") {
            c.reserve = v as u32;
        }
        if let Some(v) = num("BLOOM_BATCH_MAX_OPS") {
            c.max_ops = v as usize;
        }
        if let Some(v) = num("BLOOM_BATCH_MAX_BYTES") {
            c.max_bytes = v as usize;
        }
        if let Some(v) = num("BLOOM_BATCH_TIMER_MS") {
            c.timer_ms = v;
        }
        if std::env::var("BLOOM_COHERENT").is_ok_and(|v| v != "0") {
            c.ttl_ms = 0;
            c.neg_ttl_ms = 0;
        }
        c.hidden_dirs = std::env::var("BLOOM_HIDDEN_DIRS").is_ok_and(|v| v == "1");
        c.hide_tmp_packs = std::env::var("BLOOM_HIDE_TMP_PACKS").is_ok_and(|v| v == "1");
        if std::env::var("BLOOM_BATCH_STRICT").is_ok_and(|v| v == "1") {
            c.strict = true;
        }
        if std::env::var("BLOOM_BATCH_HIDDEN").is_ok_and(|v| v == "0") {
            c.hidden = false;
        }
        if let Some(v) = num("BLOOM_LIST_AFTER") {
            c.list_after = u32::try_from(v).unwrap_or(u32::MAX);
        }
        if let Some(v) = num("BLOOM_BATCH_TTL_MS") {
            c.ttl_ms = v;
        }
        if let Some(v) = num("BLOOM_BATCH_NEG_TTL_MS") {
            c.neg_ttl_ms = v;
        }
        if std::env::var("BLOOM_BATCH_RETAIN").is_ok_and(|v| v == "1") {
            c.retain = true;
        }
        if std::env::var("BLOOM_BATCH_CLOSE").is_ok_and(|v| v == "barrier") {
            c.close_barrier = true;
        }
        if std::env::var("BLOOM_BATCH_KEEP").is_ok_and(|v| v == "0") {
            c.keep_resending = false;
        }
        if std::env::var("BLOOM_BATCH_SPLIT").is_ok_and(|v| v == "0") {
            c.split = false;
        }
        if std::env::var("BLOOM_BATCH_AUTOSIZE").is_ok_and(|v| v == "1") {
            c.autosize = true;
        }
        if std::env::var("BLOOM_VERSION_TOKEN").is_ok_and(|v| v == "1") {
            c.version_token = true;
        }
        if let Some(v) = num("BLOOM_CHANNELS") {
            c.channels = (v as usize).clamp(1, 8);
        }
        if std::env::var("BLOOM_NSOP_RETRY").is_ok_and(|v| v == "1") {
            c.nsop_retry = true;
        }
        if let Some(v) = num("BLOOM_BATCH_TARGET_MS") {
            c.target_ms = v;
        }
        if let Some(v) = num("BLOOM_BATCH_RETRY_MIN_MS") {
            c.retry_min_ms = v;
        }
        if let Some(v) = num("BLOOM_BATCH_RETRY_MAX_MS") {
            c.retry_max_ms = v;
        }
        if let Some(v) = num("BLOOM_EXIT_FLUSH_SECS") {
            c.exit_giveup_s = v;
        }
        c
    }
}

impl Core {
    /// proactive sizing: feed one successful, retry-free, unsplit batch (n ops, rtt_ms) into the EWMA and move the effective caps (AIMD).
    pub(crate) fn autosize_update(&self, g: &mut BState, n: usize, rtt_ms: f64) {
        let cfg = &self.bat.cfg;
        if n <= 4 {
            g.base_ms = if g.base_ms == 0.0 {
                rtt_ms
            } else {
                g.base_ms * 0.8 + rtt_ms * 0.2
            };
            return;
        }
        let per = (rtt_ms - g.base_ms).max(0.0) / n as f64;
        g.ewma_ms_op = if g.ewma_ms_op == 0.0 {
            per
        } else {
            g.ewma_ms_op * 0.8 + per * 0.2
        };
        let target = cfg.target_ms as f64;
        if rtt_ms > 2.0 * target {
            // multiplicative decrease, straight to what the EWMA says fits
            let fit = if g.ewma_ms_op > 0.0 {
                (target / g.ewma_ms_op) as usize
            } else {
                g.eff_ops / 2
            };
            g.eff_ops = (g.eff_ops / 2).min(fit.max(1)).max(8);
            g.eff_bytes = (g.eff_bytes / 2).max(64 << 10);
        } else if g.ewma_ms_op * (g.eff_ops as f64 + 16.0) <= target {
            // additive increase while the expectation stays under the target
            g.eff_ops = (g.eff_ops + 16).min(cfg.max_ops);
            g.eff_bytes = (g.eff_bytes + (256 << 10)).min(cfg.max_bytes);
        }
    }
    pub fn batch_sizing(&self) -> (f64, usize) {
        let g = self.bst();
        (g.ewma_ms_op, g.eff_ops)
    }
}

/// pseudo errno: the server aborted the batch for its time budget (x-batch-slow); never reaches the application
const SPLIT_SLOW: i32 = 10001;
/// Where to cut `ops` (>= 2) so that the first piece has about `want` ops: never between the two renames of a rename-over pair (dest -> hidden name, then src -> dest).
pub(crate) fn cut_point(ops: &[pb::BatchOp], want: usize) -> usize {
    let glued = |i: usize| -> bool {
        // op i must stay with op i-1
        match (
            ops.get(i - 1).and_then(|o| o.op.as_ref()),
            ops.get(i).and_then(|o| o.op.as_ref()),
        ) {
            (Some(BOp::Rename(a)), Some(BOp::Rename(b))) => {
                a.new_name.starts_with(HIDDEN) && b.new_parent == a.old_parent && b.new_name == a.old_name
            }
            _ => false,
        }
    };
    let mut c = want.clamp(1, ops.len() - 1);
    while c > 1 && glued(c) {
        c -= 1;
    }
    if glued(c) {
        c = want.clamp(1, ops.len() - 1);
        while c < ops.len() - 1 && glued(c) {
            c += 1;
        }
    }
    if glued(c) { ops.len() } else { c }
}

/// After a transient/unknown failure of Batch `seq` (outcome unknown): wait and tell the caller to resend the SAME seq with the SAME ops. Data safety: with
/// `keep_resending` (default) this only stops when the process is exiting and its deadline passed (then the caller reports the loss loudly); otherwise after
/// 9 attempts. Backoff retry_min_ms doubling to retry_max_ms; a log line every 30 s while the server is unreachable.
pub(crate) struct Resend {
    attempt: u32,
    delay: Duration,
    started: Instant,
    last_log: Instant,
}
impl Resend {
    pub(crate) fn new(cfg: &BatchCfg) -> Resend {
        Resend {
            attempt: 0,
            delay: Duration::from_millis(cfg.retry_min_ms.max(1)),
            started: Instant::now(),
            last_log: Instant::now(),
        }
    }
}
impl Core {
    pub(crate) fn resend_wait(
        &self,
        st: &mut Resend,
        what: &str,
        seq: u64,
        nops: usize,
        why: &dyn std::fmt::Debug,
    ) -> bool {
        let cfg = &self.bat.cfg;
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let giveup = self.bat.giveup_at.load(Ordering::Relaxed);
        if giveup != 0 && now_ms >= giveup {
            eprintln!(
                "bloom: {what} seq={seq} ({nops} ops): GIVING UP at exit after {:.0} s without an answer from the server: these operations are NOT on the server",
                st.started.elapsed().as_secs_f64()
            );
            return false;
        }
        if !cfg.keep_resending && st.attempt >= 8 {
            return false;
        }
        if st.attempt >= 8 && st.last_log.elapsed() >= Duration::from_secs(30) {
            st.last_log = Instant::now();
            eprintln!(
                "bloom: {what} seq={seq}: server unreachable or overloaded for {:.0} s, holding {nops} ops and resending the same seq (attempt {}): {why:?}",
                st.started.elapsed().as_secs_f64(),
                st.attempt + 1
            );
        }
        std::thread::sleep(st.delay);
        st.delay = (st.delay * 2).min(Duration::from_millis(cfg.retry_max_ms.max(1)));
        st.attempt += 1;
        true
    }
}

/// Counters, for logs and tests.
#[derive(Clone, Copy, Default, Debug)]
pub struct BatchStats {
    pub batches: u64,
    pub ops: u64,
    pub replayed: u64,
    pub failed: u64,
    pub reserves: u64,
    pub dropped_ops: u64,
    pub tolerated: u64,
    pub splits: u64,
    /// directories listed because their names were being looked up one by one
    pub lookup_lists: u64,
    /// lookups answered from such a listing (no round trip)
    pub lookup_list_hits: u64,
    /// unlinks of a looked-up or open file whose move to the hidden name was rewritten into the plain unlink before it was sent (`unpark`)
    pub coalesced: u64,
}

#[derive(Clone, Copy, PartialEq, Debug)]
pub(crate) enum Ent {
    Present(u64),
    Tomb,
}

#[derive(Default, Clone, Debug)]
pub(crate) struct Patch {
    mode: Option<u32>,
    uid: Option<u32>,
    gid: Option<u32>,
    size_set: Option<u64>,
    size_max: Option<u64>,
    atime: Option<i64>,
    mtime: Option<i64>,
    ctime: Option<i64>,
    nlink_d: i32,
}
impl Patch {
    fn apply(&self, a: &mut pb::Attr) {
        if let Some(m) = self.mode {
            a.mode = (a.mode & crate::fsapi::mode_bits::S_IFMT) | (m & 0o7777);
        }
        if let Some(v) = self.uid {
            a.uid = v;
        }
        if let Some(v) = self.gid {
            a.gid = v;
        }
        if self.size_set.is_some() || self.size_max.is_some() {
            if let Some(s) = self.size_set {
                a.size = s;
            }
            if let Some(s) = self.size_max {
                a.size = a.size.max(s);
            }
            a.blocks = a.size.div_ceil(512);
        }
        if let Some(v) = self.atime {
            a.atime_ns = v;
        }
        if let Some(v) = self.mtime {
            a.mtime_ns = v;
        }
        if let Some(v) = self.ctime {
            a.ctime_ns = v;
        }
        if self.nlink_d != 0 {
            let floor = if a.mode & crate::fsapi::mode_bits::S_IFMT == crate::fsapi::mode_bits::S_IFDIR {
                2
            } else {
                0
            };
            a.nlink = (a.nlink as i64 + self.nlink_d as i64).max(floor) as u32;
        }
    }
}

/// Which queued op last referenced an inode (for write / setattr merging).
#[derive(Clone, Copy, PartialEq, Debug, Default)]
enum Last {
    #[default]
    None,
    Create(usize),
    Write(usize),
    SetAttr(usize),
}

#[derive(Default, Debug)]
pub(crate) struct OvNode {
    base: Option<pb::Attr>, // created locally, or fetched from the server (state BEFORE the queue)
    patch: Patch,
    local: bool, // created by a queued op of this batch
    is_dir: bool,
    symlink: Option<String>,
    last: Last,
    dirty_data: bool,           // has queued content: a read must flush first
    ops: Vec<usize>, // indexes of queued ops that exist only because of this inode (create, writes, setattrs)
    key: Option<(u64, String)>, // creation key
    prev_ent: Option<Ent>, // ents value the creation replaced
    renamed: bool,
    dead: bool, // created and unlinked in this batch: ops dropped, later writes swallowed
}

pub(crate) struct BState {
    queue: Vec<Option<pb::BatchOp>>,
    live: usize,
    bytes: usize,
    first_at: Option<Instant>,
    ents: HashMap<(u64, String), Ent>,
    nodes: HashMap<u64, OvNode>,
    ranges: VecDeque<(u64, u64)>,
    next_seq: u64,
    flushing: bool,
    /// effective batch caps: cfg.max_* lowered when the server refused a batch as too large / too slow, regrown +16 ops per good batch
    eff_ops: usize,
    eff_bytes: usize,
    /// proactive sizing state: EWMA of server ms per op, and the fixed cost of a batch (RTT of batches with <= 4 ops)
    ewma_ms_op: f64,
    base_ms: f64,
    flush_gen: u64,
    err: Option<i32>,
    audit: Option<HashMap<u64, (u32, u64, &'static str)>>,
    /// open file handles per inode (open/create +1, release -1): a file that is unlinked or replaced while open must stay readable
    opens: HashMap<u64, u32>,
    /// kernel lookup counts (+1 per Entry we return, -n at FORGET): the kernel may still open a cached dentry/inode that was
    /// unlinked a moment ago, so an inode is only freed when neither opens nor refs remain
    refs: HashMap<u64, u64>,
    /// every op queued / sent / failed, oldest first (bounded): dumped when a queued removal finds nothing on the server
    hist: VecDeque<String>,
    hist_seq: u64,
    /// names we removed (unlink / moved to hidden), kept 10 s past the flush: a second process unlinking the same name through a
    /// stale kernel dentry gets ENOENT at once, as on a POSIX filesystem, instead of a doomed op in the next batch
    gone: HashMap<(u64, String), Instant>,
    reaped: std::collections::HashSet<u64>,
    last_ack: Option<Instant>,
    last_ack_seq: u64,
    known_at: HashMap<(u64, String), Instant>,
    ever: HashMap<(u64, String), u64>,
    created_seq: HashMap<(u64, String), u64>,
    hidden_on: bool,
    /// (parent, name) -> inode, from every lookup / create / readdir reply we gave the kernel (survives flushes; bounded)
    known: HashMap<(u64, String), u64>,
    /// unlinked-while-open inodes, renamed to a hidden name on the server until the last release: ino -> (parent, hidden name)
    orphans: HashMap<u64, (u64, String)>,
    /// orphans whose move to the hidden name is still in the queue (see `unpark`); cleared with the queue
    parked: HashMap<u64, Parked>,
    /// inodes that got a second name through link(): their nlink must be tracked exactly
    linked: std::collections::HashSet<u64>,
    pub stats: BatchStats,
}
/// Where `BState::orphan` queued the move of (parent, name) to the hidden name: the queue slot, and the flush generation that
/// slot belongs to (a flush takes the queue, so the slot means nothing in a later generation).
struct Parked {
    idx: usize,
    gen: u64,
    parent: u64,
    name: String,
}
/// Does `o` use the inode `ino`, or the name `hidden` in any directory?
fn op_uses(o: &pb::BatchOp, ino: u64, hidden: &str) -> bool {
    match &o.op {
        Some(BOp::Create(c)) => c.ino == ino || c.name == hidden,
        Some(BOp::Write(w)) => w.ino == ino,
        Some(BOp::Setattr(a)) => a.ino == ino,
        Some(BOp::Unlink(n)) | Some(BOp::Rmdir(n)) => n.name == hidden,
        Some(BOp::Rename(r)) => r.old_name == hidden || r.new_name == hidden,
        Some(BOp::Link(l)) => l.ino == ino || l.new_name == hidden,
        None => false,
    }
}
/// A directory listed because its names were being looked up one by one (see `bat_lookup`): its entries, when, and at which flush
/// generation. `ents` is None for a directory that did not fit in one ReadDir page (see `DirLists::too_big`).
pub(crate) struct DirList {
    at: Instant,
    gen: u64,
    ents: Option<HashMap<String, pb::DirEntry>>,
}
#[derive(Default)]
pub(crate) struct DirLists {
    by_dir: HashMap<u64, DirList>,
    /// lookups of names of a directory the server answered with an entry: (start of the window, count). An absent name never counts:
    /// a listing could not have answered it.
    found: HashMap<u64, (Instant, u32)>,
    /// directories that did not fit in one ReadDir page, and when that was seen: not listed again for `LIST_PAUSE`. Neither a flush,
    /// nor `bat_drop_retained`, nor the expiry of the listing clears this.
    too_big: HashMap<u64, Instant>,
    /// the last listing of each directory: (when it was taken, lookups it answered). Survives the end of the listing (flush, direct
    /// mutation, expiry): a listing that answered fewer than `LIST_MIN_HITS` lookups stops the directory being listed for `LIST_PAUSE`.
    last: HashMap<u64, (Instant, u32)>,
    entries: usize,
}
/// Entries a lookup listing may take: one ReadDir page. A bigger directory is not listed for lookups.
const LIST_PAGE: u32 = 1000;
/// Entries of all the lookup listings held at once (each lives one TTL)
const LISTS_MAX_ENTRIES: usize = 200_000;
/// Directories `DirLists::found`, `too_big` and `last` remember each (cleared whole beyond that)
const LISTS_MAX_DIRS: usize = 100_000;
/// How long a directory too big for one page, or whose names change faster than a listing pays (`LIST_MIN_HITS`), is not listed
const LIST_PAUSE: Duration = Duration::from_secs(30);
/// Lookups a listing must answer before it ends to be worth taking again within `LIST_PAUSE`. Renames or deletes in one directory
/// drop each listing (`bat_drop_retained`) before it answers anything: listing again would cost one ReadDir page per operation.
const LIST_MIN_HITS: u32 = 2;

pub(crate) struct Batcher {
    pub lists: Mutex<DirLists>,
    pub st: Mutex<BState>,
    pub cv: Condvar,
    pub cfg: BatchCfg,
    pub client_id: String,
    pub last_attempts: std::sync::atomic::AtomicU32, /* retries the last successful send needed */
    pub split_hint: std::sync::atomic::AtomicI64,    /* x-batch-fit-ops of the last time-budget abort, -1 = none */
    pub giveup_at: std::sync::atomic::AtomicU64, /* epoch ms after which retries stop (set while exiting); 0 = never */
}
impl Batcher {
    pub fn new(cfg: BatchCfg) -> Batcher {
        Batcher {
            lists: Mutex::new(DirLists::default()),
            st: Mutex::new(BState {
                reaped: Default::default(),
                last_ack: None,
                last_ack_seq: 0,
                known_at: HashMap::new(),
                ever: HashMap::new(),
                created_seq: HashMap::new(),
                queue: vec![],
                live: 0,
                bytes: 0,
                first_at: None,
                ents: HashMap::new(),
                nodes: HashMap::new(),
                ranges: VecDeque::new(),
                next_seq: 1,
                flushing: false,
                eff_ops: cfg.max_ops,
                eff_bytes: cfg.max_bytes,
                ewma_ms_op: 0.0,
                base_ms: 0.0,
                flush_gen: 0,
                err: None,
                opens: HashMap::new(),
                refs: HashMap::new(),
                hist: VecDeque::new(),
                hist_seq: 0,
                gone: HashMap::new(),
                hidden_on: cfg.hidden,
                known: HashMap::new(),
                orphans: HashMap::new(),
                parked: HashMap::new(),
                linked: Default::default(),
                audit: std::env::var_os("BLOOM_AUDIT").map(|_| HashMap::new()),
                stats: BatchStats::default(),
            }),
            cv: Condvar::new(),
            client_id: cfg.client_id.clone().unwrap_or_else(random_client_id),
            giveup_at: std::sync::atomic::AtomicU64::new(0),
            split_hint: std::sync::atomic::AtomicI64::new(-1),
            last_attempts: std::sync::atomic::AtomicU32::new(0),
            cfg,
        }
    }
}

fn op_size(op: &pb::BatchOp) -> usize {
    match &op.op {
        Some(BOp::Create(c)) => 64 + c.name.len() + c.data.len() + c.symlink.len(),
        Some(BOp::Write(w)) => 32 + w.data.len(),
        Some(BOp::Setattr(_)) => 64,
        Some(BOp::Unlink(n)) | Some(BOp::Rmdir(n)) => 16 + n.name.len(),
        Some(BOp::Rename(r)) => 32 + r.old_name.len() + r.new_name.len(),
        Some(BOp::Link(l)) => 32 + l.new_name.len(),
        None => 0,
    }
}
/// 16 hex digits, chosen once per mount and kept across reconnects and retries (changing it would lose replay protection).
fn random_client_id() -> String {
    use std::io::Read;
    let mut b = [0u8; 8];
    if std::fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut b))
        .is_err()
    {
        let t = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(1);
        b = (t ^ ((std::process::id() as u64) << 32) ^ 0x9E37_79B9_7F4A_7C15).to_le_bytes();
    }
    b.iter().map(|x| format!("{x:02x}")).collect()
}
fn op_desc(o: &pb::BatchOp) -> String {
    match &o.op {
        Some(BOp::Create(c)) => format!(
            "create p={} {:?} ino={} mode={:o} data={}",
            c.parent,
            c.name,
            c.ino,
            c.mode,
            c.data.len()
        ),
        Some(BOp::Write(w)) => format!("write ino={} off={} len={}", w.ino, w.offset, w.data.len()),
        Some(BOp::Setattr(a)) => format!(
            "setattr ino={} mask={} size={} mode={:o} mtime_ns={}",
            a.ino, a.mask, a.size, a.mode, a.mtime_ns
        ),
        Some(BOp::Unlink(n)) => format!("unlink p={} {:?}", n.parent, n.name),
        Some(BOp::Rmdir(n)) => format!("rmdir p={} {:?}", n.parent, n.name),
        Some(BOp::Rename(r)) => format!(
            "rename p={} {:?} -> p={} {:?}",
            r.old_parent, r.old_name, r.new_parent, r.new_name
        ),
        Some(BOp::Link(l)) => format!("link ino={} -> p={} {:?}", l.ino, l.new_parent, l.new_name),
        None => "?".into(),
    }
}
fn key_for_gone(parent: u64, name: &str) -> (u64, String) {
    (parent, name.to_string())
}
fn eio(e: i32) -> io::Error {
    super::log_err(e, "batch layer (local decision)");
    io::Error::from_raw_os_error(e)
}
/// the overlay node (or its base attribute) of `ino` is missing where the caller has just found or created it: a bug, failed as EIO for this op
fn lost_node(ino: u64) -> io::Error {
    super::log_err(libc::EIO, &format!("batch layer: overlay node of ino={ino} missing"));
    io::Error::from_raw_os_error(libc::EIO)
}
fn dt_of(mode: u32) -> u32 {
    match mode & crate::fsapi::mode_bits::S_IFMT {
        crate::fsapi::mode_bits::S_IFDIR => libc::DT_DIR as u32,
        crate::fsapi::mode_bits::S_IFLNK => libc::DT_LNK as u32,
        _ => libc::DT_REG as u32,
    }
}

impl BState {
    fn attr_of(&self, ino: u64) -> Option<pb::Attr> {
        let n = self.nodes.get(&ino)?;
        let mut a = n.base?;
        n.patch.apply(&mut a);
        Some(a)
    }
    /// A server attribute (state before the queue) with our unflushed changes on top.
    fn patched(&self, mut a: pb::Attr) -> pb::Attr {
        if let Some(n) = self.nodes.get(&a.ino) {
            if let Some(b) = &n.base {
                a = *b;
            }
            n.patch.apply(&mut a);
        }
        a
    }
    fn hist(&mut self, line: String) {
        self.hist_seq += 1;
        if self.hist.len() >= 100_000 {
            self.hist.pop_front();
        }
        self.hist.push_back(format!("#{} {line}", self.hist_seq));
    }
    fn push(&mut self, op: pb::BatchOp) -> usize {
        let d = op_desc(&op);
        self.hist(format!("queued   {d}"));
        self.bytes += op_size(&op);
        self.live += 1;
        if self.first_at.is_none() {
            self.first_at = Some(Instant::now());
        }
        self.queue.push(Some(op));
        self.queue.len() - 1
    }
    fn kill(&mut self, idx: usize) {
        if let Some(op) = self.queue[idx].take() {
            self.bytes = self.bytes.saturating_sub(op_size(&op));
            self.live -= 1;
            self.stats.dropped_ops += 1;
        }
    }
    /// A directory entry changed under `dir`: its mtime/ctime (and nlink for subdirectories) move.
    fn touch_dir(&mut self, dir: u64, now: i64, nlink_d: i32) {
        let n = self.nodes.entry(dir).or_default();
        n.patch.mtime = Some(now);
        n.patch.ctime = Some(now);
        n.patch.nlink_d += nlink_d;
    }
    fn clear_overlay(&mut self) {
        self.ents.clear();
        self.nodes.clear();
        self.queue.clear();
        self.parked.clear();
        self.live = 0;
        self.bytes = 0;
        self.first_at = None;
    }
    /// After a SUCCESSFUL flush of a private volume: the server now has exactly what the overlay described, so keep it as a read cache
    /// (bounded; cleared on any failure, reset or direct-RPC mutation).
    fn retain_from(&mut self, ents: HashMap<(u64, String), Ent>, nodes: HashMap<u64, OvNode>) {
        if ents.len() + self.ents.len() > KNOWN_MAX || nodes.len() + self.nodes.len() > KNOWN_MAX {
            return;
        }
        for (ino, n) in nodes {
            if n.dead {
                continue;
            }
            let Some(mut base) = n.base else { continue };
            n.patch.apply(&mut base);
            let kept = OvNode {
                base: Some(base),
                is_dir: n.is_dir,
                symlink: n.symlink.clone(),
                ..Default::default()
            };
            self.nodes.insert(ino, kept);
        }
        for (k, e) in ents {
            match e {
                Ent::Present(i) => {
                    if self.nodes.get(&i).is_some_and(|n| n.base.is_some()) {
                        self.ents.insert(k, e);
                    }
                }
                Ent::Tomb => {
                    self.ents.insert(k, e);
                }
            }
        }
    }
    fn remaining_inos(&self) -> u64 {
        self.ranges.iter().map(|(a, b)| b - a).sum()
    }
    fn pop_ino(&mut self) -> Option<u64> {
        while let Some((a, b)) = self.ranges.front_mut() {
            if *a < *b {
                let i = *a;
                *a += 1;
                return Some(i);
            }
            self.ranges.pop_front();
        }
        None
    }
    /// Debug (BLOOM_AUDIT=1): every attribute we hand to the kernel; report a changed file type or a shrinking size.
    fn audit(&mut self, a: &pb::Attr, src: &'static str) {
        if let Some(m) = self.audit.as_mut() {
            let t = a.mode & crate::fsapi::mode_bits::S_IFMT;
            if ![
                crate::fsapi::mode_bits::S_IFREG,
                crate::fsapi::mode_bits::S_IFDIR,
                crate::fsapi::mode_bits::S_IFLNK,
            ]
            .contains(&t)
            {
                eprintln!("AUDIT invalid-type ino={} mode={:o} via {src}", a.ino, a.mode);
            }
            if let Some((ot, os, osrc)) = m.insert(a.ino, (t, a.size, src)) {
                if ot != t {
                    eprintln!("AUDIT type-change ino={} {:o} ({osrc}) -> {:o} ({src})", a.ino, ot, t);
                } else if a.size < os && t == crate::fsapi::mode_bits::S_IFREG {
                    eprintln!("AUDIT size-shrink ino={} {os} ({osrc}) -> {} ({src})", a.ino, a.size);
                }
            }
        }
    }
    fn know(&mut self, parent: u64, name: &str, ino: u64) {
        super::pidlog(&format!("NAME parent={parent} {name:?} -> ino={ino}"));
        if name.starts_with(HIDDEN) {
            return;
        }
        if self.known.len() >= KNOWN_MAX {
            self.known.clear();
        }
        if self.known_at.len() >= KNOWN_MAX {
            self.known_at.clear();
        }
        self.known_at.insert((parent, name.to_string()), Instant::now());
        if self.ever.len() >= KNOWN_MAX {
            self.ever.clear();
        }
        self.ever.insert((parent, name.to_string()), ino); // never dropped by a forget / a plain rename: only a diagnostic and ENOENT-excuse hint (rename -> unlink by name of the same inode)
        self.known.insert((parent, name.to_string()), ino);
    }
    fn is_open(&self, ino: u64) -> bool {
        self.hidden_on
            && (self.opens.get(&ino).copied().unwrap_or(0) > 0 || self.refs.get(&ino).copied().unwrap_or(0) > 0)
    }
    fn ref_inc(&mut self, ino: u64) {
        if self.hidden_on && ino != 0 {
            *self.refs.entry(ino).or_insert(0) += 1;
        }
    }
    /// true when nothing holds `ino` any more
    fn unused(&self, ino: u64) -> bool {
        !self.opens.contains_key(&ino) && !self.refs.contains_key(&ino)
    }
    /// Queue "rename (parent,name) -> (parent,hidden)" for the open inode `ino` and remember it as an orphan.
    fn orphan(&mut self, parent: u64, name: &str, ino: u64) {
        let hidden = hidden_name(ino);
        let idx = self.push(pb::BatchOp {
            op: Some(BOp::Rename(pb::RenameOp {
                old_parent: parent,
                old_name: name.to_string(),
                new_parent: parent,
                new_name: hidden.clone(),
                flags: 0,
            })),
        });
        self.parked.insert(
            ino,
            Parked {
                idx,
                gen: self.flush_gen,
                parent,
                name: name.to_string(),
            },
        );
        self.orphans.insert(ino, (parent, hidden));
        self.known.remove(&(parent, name.to_string()));
    }
    /// The last reference to the orphan `ino`, parked as `hidden` under `parent`, is gone (last release, or FORGET of the kernel's
    /// lookups). When its move to the hidden name is still in the queue and nothing queued after it uses the inode or the hidden name,
    /// that op becomes the plain unlink of the original name, in the same place: the server never sees the hidden name, and one op is
    /// sent instead of two (a `rm` of files the kernel had just looked up otherwise costs a rename AND an unlink each). Nothing could
    /// reach the inode between the two ops, so the end state is the same. false: the move was sent already, or cannot be rewritten;
    /// the caller deletes the hidden name as before.
    fn unpark(&mut self, ino: u64, parent: u64, hidden: &str) -> bool {
        let Some(p) = self.parked.remove(&ino) else {
            return false;
        };
        if p.gen != self.flush_gen || p.parent != parent {
            return false;
        }
        let queued = matches!(
            self.queue.get(p.idx).and_then(|o| o.as_ref()).and_then(|o| o.op.as_ref()),
            Some(BOp::Rename(r)) if r.old_parent == p.parent && r.old_name == p.name && r.new_parent == parent && r.new_name == hidden && r.flags == 0
        );
        if !queued
            || self.queue[p.idx + 1..]
                .iter()
                .flatten()
                .any(|o| op_uses(o, ino, hidden))
        {
            return false;
        }
        let op = pb::BatchOp {
            op: Some(BOp::Unlink(pb::NameOp {
                parent: p.parent,
                name: p.name,
            })),
        };
        let size = op_size(&op);
        self.hist(format!("coalesced {} (was the move to {hidden})", op_desc(&op)));
        if let Some(old) = self.queue[p.idx].replace(op) {
            self.bytes = self.bytes.saturating_sub(op_size(&old)) + size;
        }
        self.stats.coalesced += 1;
        true
    }
    /// A directory is about to be removed: the unlinked-while-open files parked under a hidden name INSIDE it would make the server answer ENOTEMPTY. Move them to the root first (their hidden name is unique per inode, and `orphans` keeps pointing at the new place so the last release deletes it there).
    fn relocate_orphans(&mut self, dir: u64) {
        let inside: Vec<(u64, String)> = self
            .orphans
            .iter()
            .filter(|(_, (p, _))| *p == dir)
            .map(|(i, (_, h))| (*i, h.clone()))
            .collect();
        for (ino, hidden) in inside {
            self.push(pb::BatchOp {
                op: Some(BOp::Rename(pb::RenameOp {
                    old_parent: dir,
                    old_name: hidden.clone(),
                    new_parent: 1,
                    new_name: hidden.clone(),
                    flags: 0,
                })),
            });
            self.orphans.insert(ino, (1, hidden));
        }
    }
    fn audit_forget(&mut self, ino: u64) {
        if let Some(m) = self.audit.as_mut() {
            m.remove(&ino);
        }
    }
    fn is_local_dir(&self, ino: u64) -> bool {
        self.nodes.get(&ino).is_some_and(|n| n.local && n.is_dir && !n.dead)
    }
    fn over_limit(&self, cfg: &BatchCfg) -> bool {
        self.live >= cfg.max_ops.min(self.eff_ops) || self.bytes >= cfg.max_bytes.min(self.eff_bytes)
    }
}

pub(crate) enum WriteRes {
    Done,
    Large,
}

impl Core {
    // ---------------------------------------------------------------- plumbing
    fn bst(&self) -> MutexGuard<'_, BState> {
        self.bat.st.lock().unpoison()
    }
    fn bat_idle<'a>(&'a self, g: MutexGuard<'a, BState>) -> MutexGuard<'a, BState> {
        self.bat.cv.wait_while(g, |s| s.flushing).unpoison()
    }
    /// (bytes, items) of the Batch layer a flush would still send: queued ops, a batch being sent, a failure not reported yet
    pub(crate) fn bat_pending(&self) -> (u64, u64) {
        let g = self.bst();
        // not g.orphans (hidden names of files unlinked while open): they hold no undelivered data and a flush does not remove them (their last close or the exit does)
        (
            g.bytes as u64,
            (g.live + usize::from(g.flushing) + usize::from(g.err.is_some())) as u64,
        )
    }
    /// the file a queued op is about, by path when this mount saw it (for the lines that say what was not stored)
    fn op_target(&self, o: &pb::BatchOp) -> Option<String> {
        match &o.op {
            Some(BOp::Create(c)) => Some(self.name_desc(c.parent, &c.name)),
            Some(BOp::Write(w)) => Some(self.file_desc(w.ino)),
            Some(BOp::Setattr(a)) => Some(self.file_desc(a.ino)),
            Some(BOp::Unlink(n)) | Some(BOp::Rmdir(n)) => Some(self.name_desc(n.parent, &n.name)),
            Some(BOp::Rename(r)) => Some(self.name_desc(r.old_parent, &r.old_name)),
            Some(BOp::Link(l)) => Some(self.file_desc(l.ino)),
            None => None,
        }
    }
    /// the distinct files of `ops` (at most 10 named)
    pub(crate) fn ops_files(&self, ops: &[pb::BatchOp]) -> String {
        let mut v: Vec<String> = Vec::new();
        for o in ops {
            if let Some(t) = self.op_target(o) {
                if !v.contains(&t) {
                    v.push(t);
                }
            }
        }
        let more = v.len().saturating_sub(10);
        v.truncate(10);
        format!(
            "{}{}",
            v.join(", "),
            if more > 0 {
                format!(", ... ({more} more)")
            } else {
                String::new()
            }
        )
    }

    /// Start of every acknowledged mutation: wait for an in-flight flush, refuse if a previous batch failed and was
    /// not reported yet, make sure an inode number is available if `need_ino`.
    fn bat_begin(&self, need_ino: bool) -> io::Result<(MutexGuard<'_, BState>, u64)> {
        let half = (self.bat.cfg.reserve / 2).max(1) as u64;
        let mut tries = 0;
        loop {
            let mut g = self.bat_idle(self.bst());
            if let Some(e) = g.err {
                return Err(eio(e));
            }
            if !need_ino {
                return Ok((g, 0));
            }
            let rem = g.remaining_inos();
            if rem >= half || (rem >= 1 && tries >= 2) {
                let ino = g.pop_ino().ok_or_else(|| eio(libc::ENOSPC))?;
                return Ok((g, ino));
            }
            if tries >= 3 {
                return Err(eio(libc::ENOSPC));
            }
            drop(g);
            tries += 1;
            self.bat_reserve()?;
        }
    }
    fn bat_reserve(&self) -> io::Result<()> {
        let req = pb::ReserveInosReq {
            ctx: self.ctx(&self.root_ctx()),
            count: self.bat.cfg.reserve,
        };
        let r = self.call("reserve_inos", |mut c| {
            let req = req.clone();
            async move { c.reserve_inos(req).await }
        })?;
        trace(format_args!("reserve_inos -> first={} count={}", r.first, r.count));
        let mut g = self.bst();
        g.stats.reserves += 1;
        if r.count > 0 {
            g.ranges.push_back((r.first, r.first + r.count as u64));
        }
        Ok(())
    }
    fn inval_old(&self, ino: u64) {
        if let Some(n) = self.nodes.lock().unpoison().get_mut(&ino) {
            n.attr = None;
        }
    }
    fn after_enqueue(&self, g: MutexGuard<'_, BState>) {
        let over = g.over_limit(&self.bat.cfg);
        drop(g);
        if over {
            let _ = self.bat_flush(false);
        }
    }
    /// Make sure the overlay node for `ino` has a base attribute (state of the server before our queue). Returns the
    /// guard (not flushing). With `create` the node is created if missing; otherwise `Ok(None)` when it is not in the overlay.
    fn bat_with_base(
        &self,
        ctx: &Context,
        ino: u64,
        create: bool,
        mutating: bool,
    ) -> io::Result<Option<MutexGuard<'_, BState>>> {
        loop {
            let g = self.bat_idle(self.bst());
            if mutating {
                if let Some(e) = g.err {
                    return Err(eio(e));
                }
            }
            match g.nodes.get(&ino) {
                Some(n) if n.base.is_some() => return Ok(Some(g)),
                None if !create => return Ok(None),
                _ => {}
            }
            let gen = g.flush_gen;
            drop(g);
            let req = pb::GetAttrReq {
                ctx: self.ctx(ctx),
                ino,
            };
            let a = self.call("get_attr", |mut c| {
                let req = req.clone();
                async move { c.get_attr(req).await }
            })?;
            let mut g = self.bst();
            if g.flushing || g.flush_gen != gen {
                continue;
            }
            let n = g.nodes.entry(ino).or_default();
            if n.base.is_none() {
                n.base = Some(a);
            }
            return Ok(Some(g));
        }
    }

    // ---------------------------------------------------------------- flush
    /// Send the queue as one Batch. `barrier`: the caller is a durability barrier: it also reports (and clears) an error
    /// left by an earlier unreported failure. A non-barrier flush (timer, limit) records its failure instead.
    #[track_caller]
    pub(crate) fn bat_flush(&self, barrier: bool) -> io::Result<()> {
        let _p = crate::phasetrace::span("bat_flush");
        let loc = std::panic::Location::caller();
        let mut g = self.bat_idle(self.bst());
        if g.live == 0 {
            if barrier {
                if let Some(e) = g.err.take() {
                    return Err(eio(e));
                }
            }
            // nothing queued: the overlay can only hold read-side bases, drop them so they cannot go stale
            if !self.bat.cfg.retain && (!g.ents.is_empty() || !g.nodes.is_empty()) {
                g.clear_overlay();
            }
            return Ok(());
        }
        g.flushing = true;
        let ops: Vec<pb::BatchOp> = std::mem::take(&mut g.queue).into_iter().flatten().collect();
        flush_note(loc, barrier, ops.len());
        g.live = 0;
        g.bytes = 0;
        g.first_at = None;
        let seq0 = g.next_seq;
        drop(g);
        {
            let mut g = self.bst();
            for o in &ops {
                match &o.op {
                    Some(BOp::Create(_)) => super::blocks::dg(16, 1),
                    Some(BOp::Write(_)) => super::blocks::dg(17, 1),
                    Some(BOp::Setattr(_)) => super::blocks::dg(18, 1),
                    Some(BOp::Unlink(_)) => super::blocks::dg(19, 1),
                    Some(BOp::Rmdir(_)) => super::blocks::dg(20, 1),
                    Some(BOp::Rename(_)) => super::blocks::dg(21, 1),
                    Some(BOp::Link(_)) => super::blocks::dg(22, 1),
                    None => {}
                }
                let d = op_desc(o);
                g.hist(format!("sending  seq={seq0} {d}"));
                if std::env::var_os("BLOOM_TRACE").is_some() {
                    eprintln!("TRACE   B {d}");
                }
            }
        }
        // An unlink/rmdir the server reports ENOENT for has reached its goal (the name is gone): drop just that op and send the rest
        // again (the failed batch applied nothing; a new seq is used). Why it happens: two processes removing the same name
        // (git gc + repack -d + prune-packed), the second one racing our flush. Without this the whole batch, with unrelated
        // creates and data, would be lost and the session poisoned.
        let mut ops = ops;
        let mut tolerated = 0u64;
        let sp0 = self.bst().stats.splits;
        let t_send = Instant::now();
        let (mut res, mut seq) = self.bat_send_split(seq0, &ops);
        let rtt_ms = t_send.elapsed().as_secs_f64() * 1000.0;
        while let Err((libc::ENOENT, Some(i), _)) = &res {
            let i = *i;
            if !matches!(
                ops.get(i).and_then(|o| o.op.as_ref()),
                Some(BOp::Unlink(_)) | Some(BOp::Rmdir(_))
            ) {
                break;
            }
            self.dump_history(seq, &ops[i]);
            if self.bat.cfg.strict {
                res = Err((
                    libc::EIO,
                    Some(i),
                    "STRICT: queued removal found nothing on the server".into(),
                ));
                break;
            }
            let gone = ops.remove(i);
            tolerated += 1;
            eprintln!(
                "bloom: batch seq={seq}: op[{i}] {:?} found nothing to remove (ENOENT): dropped, resending {} ops (new seq {})",
                gone.op,
                ops.len(),
                seq + 1
            );
            if ops.is_empty() {
                res = Ok(false);
                break;
            }
            (res, seq) = self.bat_send_split(seq + 1, &ops);
        }
        let n = ops.len();
        let mut g = self.bst();
        g.flushing = false;
        g.flush_gen += 1;
        g.last_ack = Some(Instant::now());
        g.last_ack_seq = seq;
        g.next_seq = seq + 1; // a seq is never reused, even after a failure (a lost reply may have applied it)
        let keep = if self.bat.cfg.retain && res.is_ok() {
            Some((std::mem::take(&mut g.ents), std::mem::take(&mut g.nodes)))
        } else {
            None
        };
        g.clear_overlay();
        if let Some((ents, nodes)) = keep {
            g.retain_from(ents, nodes);
        }
        g.stats.tolerated += tolerated;
        g.hist(format!(
            "RESULT   first_seq={seq0} last_seq={seq} ops={n} tolerated={tolerated} ok={}",
            res.is_ok()
        ));
        let mut out = Ok(());
        match res {
            Ok(replayed) => {
                g.stats.batches += 1;
                g.stats.ops += n as u64;
                if self.bat.cfg.autosize {
                    if g.stats.splits == sp0
                        && tolerated == 0
                        && self.bat.last_attempts.load(Ordering::Relaxed) == 0
                        && !replayed
                    {
                        self.autosize_update(&mut g, n, rtt_ms);
                    }
                } else {
                    if g.eff_ops < self.bat.cfg.max_ops {
                        g.eff_ops = (g.eff_ops + 16).min(self.bat.cfg.max_ops);
                    }
                    if g.eff_bytes < self.bat.cfg.max_bytes {
                        g.eff_bytes = (g.eff_bytes + (256 << 10)).min(self.bat.cfg.max_bytes);
                    }
                }
                if replayed {
                    g.stats.replayed += 1;
                }
                trace(format_args!("BATCH seq={seq} ops={n} replayed={replayed}"));
            }
            Err((errno, failed_op, msg)) => {
                g.stats.failed += 1;
                eprintln!(
                    "bloom: batch seq={seq} FAILED errno={errno} x-failed-op={failed_op:?}{} ({n} ops): {msg}",
                    failed_op
                        .and_then(|i| ops.get(i))
                        .and_then(|o| self.op_target(o))
                        .map_or(String::new(), |t| format!(" ({t})"))
                );
                eprintln!("bloom: batch seq={seq}: NOT stored: {}", self.ops_files(&ops));
                g.err = Some(errno);
            }
        }
        if barrier {
            if let Some(e) = g.err.take() {
                out = Err(eio(e));
            }
        }
        drop(g);
        self.bat.cv.notify_all();
        out
    }
    /// `bat_send_seq`, plus the reactive split: the server refused the batch as TOO LARGE (errno 27) or aborted it for its time budget (x-batch-slow): in both
    /// cases it is KNOWN not applied and its seq is not consumed, so cut the ops (at the server's x-batch-fit-ops hint, else in half, never inside a rename-over
    /// pair) and send the pieces in order: piece 1 with the same seq, the rest with consecutive new seqs. A prefix of the queue is a consistent state, so a failure
    /// of a later piece leaves a prefix on the server. An unknown outcome (timeout, Unavailable/x-retryable) never reaches here: bat_send resends the same seq.
    fn bat_send_split(&self, seq0: u64, ops: &[pb::BatchOp]) -> (Result<bool, (i32, Option<usize>, String)>, u64) {
        let (res, seq) = self.bat_send_seq(seq0, ops);
        let errno = match &res {
            Err((e, _, _)) => *e,
            _ => return (res, seq),
        };
        if !self.bat.cfg.split || (errno != libc::EFBIG && errno != SPLIT_SLOW) {
            return (res, seq);
        }
        let hint = self.bat.split_hint.swap(-1, Ordering::SeqCst);
        if ops.len() > 1 {
            let want = if hint >= 1 && (hint as usize) < ops.len() {
                hint as usize
            } else {
                ops.len() / 2
            };
            let cut = cut_point(ops, want);
            if cut >= 1 && cut < ops.len() {
                eprintln!(
                    "bloom: batch seq={seq} ({} ops, {} bytes) refused ({}): known not applied, splitting at op {cut} (consecutive seqs for the pieces)",
                    ops.len(),
                    ops.iter().map(op_size).sum::<usize>(),
                    if errno == SPLIT_SLOW {
                        "server time budget"
                    } else {
                        "too large"
                    }
                );
                {
                    let mut g = self.bst();
                    g.stats.splits += 1;
                    g.eff_ops = cut.max(8).min(g.eff_ops);
                    let part: usize = ops[..cut].iter().map(op_size).sum();
                    g.eff_bytes = part.max(64 << 10).min(g.eff_bytes);
                }
                let (r1, s1) = self.bat_send_split(seq, &ops[..cut]);
                if r1.is_err() {
                    return (r1, s1);
                }
                return self.bat_send_split(s1 + 1, &ops[cut..]);
            }
        }
        // one op, or a group that cannot be cut
        if let [one] = ops {
            if let Some(BOp::Write(w)) = &one.op {
                if !w.append && w.data.len() > (64 << 10) {
                    let step = (w.data.len() / 2).max(64 << 10);
                    let pieces: Vec<pb::BatchOp> = w
                        .data
                        .chunks(step)
                        .enumerate()
                        .map(|(i, c)| pb::BatchOp {
                            op: Some(BOp::Write(pb::WriteOp {
                                ino: w.ino,
                                offset: w.offset + (i * step) as u64,
                                data: c.to_vec(),
                                append: false,
                            })),
                        })
                        .collect();
                    return self.bat_send_split(seq, &pieces);
                }
            }
            if errno == SPLIT_SLOW {
                // one op that is slow on its own: not too large, just a loaded server. Known NOT applied, so resending the same seq is safe: keep it (never drop), backoff like any transient error
                let mut rs = Resend::new(&self.bat.cfg);
                loop {
                    if !self.resend_wait(
                        &mut rs,
                        "batch (a single op over the server time budget)",
                        seq,
                        1,
                        &"x-batch-slow",
                    ) {
                        return (
                            Err((libc::EIO, None, "server time budget exceeded for a single op".into())),
                            seq,
                        );
                    }
                    let (r, s) = self.bat_send_seq(seq, ops);
                    if !matches!(&r, Err((SPLIT_SLOW, _, _))) {
                        return (r, s);
                    }
                }
            }
        }
        if errno == SPLIT_SLOW {
            // a group that cannot be cut (a rename-over pair) under a time-budget refusal: the batch is KNOWN not applied and the server is just loaded, not the batch too large: resend the same seq with backoff, never drop it
            let mut rs = Resend::new(&self.bat.cfg);
            loop {
                if !self.resend_wait(
                    &mut rs,
                    "batch (an uncuttable group over the server time budget)",
                    seq,
                    ops.len(),
                    &"x-batch-slow",
                ) {
                    return (
                        Err((
                            libc::EIO,
                            None,
                            "server time budget exceeded for an uncuttable group".into(),
                        )),
                        seq,
                    );
                }
                let (r, s) = self.bat_send_seq(seq, ops);
                if !matches!(&r, Err((SPLIT_SLOW, _, _))) {
                    return (r, s);
                }
            }
        }
        (
            Err((
                libc::EFBIG,
                None,
                "batch refused as too large and it cannot be split further".into(),
            )),
            seq,
        )
    }
    /// One Batch RPC with retries on transport failure (SAME seq, SAME ops: the server answers replayed=true if it
    /// already applied it). Ok(replayed) or Err((errno, failed_op, description)).
    /// `bat_send`, plus: a seq older than the server's last applied one (a new client process on a volume that already has a
    /// session record, e.g. after a remount) is answered FAILED_PRECONDITION "...older than the last applied N" and NOTHING is
    /// executed: adopt N+1 and send the same ops again. Returns the seq finally used.
    fn bat_send_seq(&self, seq0: u64, ops: &[pb::BatchOp]) -> (Result<bool, (i32, Option<usize>, String)>, u64) {
        let mut seq = seq0;
        for _ in 0..4 {
            match self.bat_send(seq, ops) {
                Err((_, _, msg)) if msg.contains("older than the last applied") => {
                    let last = msg
                        .split("last applied ")
                        .nth(1)
                        .and_then(|r| r.split(|c: char| !c.is_ascii_digit()).next())
                        .and_then(|d| d.parse::<u64>().ok());
                    match last {
                        Some(l) if l >= seq => {
                            eprintln!(
                                "bloom: batch seq {seq} is stale (server last_seq={l}): continuing at {}",
                                l + 1
                            );
                            seq = l + 1;
                        }
                        _ => return (Err((libc::EIO, None, msg)), seq),
                    }
                }
                r => return (r, seq),
            }
        }
        (Err((libc::EIO, None, "stale batch_seq not resolved".into())), seq)
    }
    fn bat_send(&self, seq: u64, ops: &[pb::BatchOp]) -> Result<bool, (i32, Option<usize>, String)> {
        let req = pb::BatchReq {
            ctx: self.ctx(&self.root_ctx()),
            batch_seq: seq,
            fence: 0,
            ops: ops.to_vec(),
            client_id: self.bat.client_id.clone(),
        };
        self.rpcs.fetch_add(1, Ordering::Relaxed);
        let t0 = Instant::now();
        let mut rs = Resend::new(&self.bat.cfg);
        loop {
            let mut cli = self.cli0(); // the Batch stream of the batch option is one ordered sequence: always channel 0
            match self.handle.block_on(cli.batch(req.clone())) {
                Ok(r) => {
                    self.vt.learn(r.metadata());
                    self.rec_stat("batch", t0);
                    self.bat.last_attempts.store(rs.attempt, Ordering::Relaxed);
                    let resp = r.into_inner();
                    if crate::rpc_trace_on() {
                        let id = format!("{}-{}", crate::tr_mount(), crate::tr_last());
                        for (k, ch) in ops.chunks(3).enumerate() {
                            let v: Vec<String> = ch
                                .iter()
                                .map(|o| {
                                    let mut d = op_desc(o);
                                    d.truncate(40);
                                    d
                                })
                                .collect();
                            crate::tr_line(&format!("BATCHOPS tr={id} i={} {}", k * 3, v.join(" | ")));
                        }
                    }
                    // the ctimes the SERVER stamped on the inodes of our own ops (create, setattr, write results): ours, whatever a later commit's ctime precondition says
                    for res in resp.results.iter() {
                        if let Some(a) = res.attr.as_ref() {
                            if a.ino != 0 && a.ctime_ns != 0 {
                                self.note_own_ctime(a.ino, a.ctime_ns);
                            }
                        }
                    }
                    // a rename / link / unlink moves the ctime of the inode it touches (POSIX) and its Batch result carries no attribute: every baseline learned before this ack is stale now (a commit that took its expect_ctime from an older result would be refused as FOREIGN)
                    if ops
                        .iter()
                        .any(|o| matches!(o.op, Some(BOp::Rename(_)) | Some(BOp::Link(_)) | Some(BOp::Unlink(_))))
                    {
                        self.blk_forget_all_ctimes();
                    }
                    // diagnostics: every batch Create is sent with excl=true, so a name that already exists should fail the batch (EEXIST). If the server ever answered the EXISTING inode instead (an excl flag ignored in a Batch), the reserved one would be unknown to it (later writes / commit entries of it answer ENOENT): counted and logged here
                    for (i, op) in ops.iter().enumerate() {
                        if let Some(BOp::Create(c)) = &op.op {
                            {
                                let mut g = self.bst();
                                if g.created_seq.len() >= KNOWN_MAX {
                                    g.created_seq.clear();
                                }
                                g.created_seq.insert((c.parent, c.name.clone()), seq);
                            }
                            if let Some(a) = resp.results.get(i).and_then(|x| x.attr.as_ref()) {
                                if a.ino != 0 && a.ino != c.ino {
                                    self.stream.blk.n_ino_mismatch.fetch_add(1, Ordering::Relaxed);
                                    let (known, gone_ms, known_age) = {
                                        let g = self.bst();
                                        let k = (c.parent, c.name.clone());
                                        (
                                            g.known.get(&k).copied(),
                                            g.gone.get(&k).map(|t| t.elapsed().as_millis() as i64),
                                            g.known_at.get(&k).map(|t| t.elapsed().as_millis() as i64),
                                        )
                                    };
                                    eprintln!(
                                        "bloom: INOMISMATCH seq={seq} op={i} name={:?} parent={} reserved={} returned={} mode={:o} (known_map={:?} unlinked_here_ms_ago={:?} learned_ms_ago={:?}): the server answered the EXISTING inode, the reserved one is unknown to it",
                                        c.name, c.parent, c.ino, a.ino, c.mode, known, gone_ms, known_age
                                    );
                                }
                            }
                        }
                    }
                    return Ok(resp.replayed);
                }
                Err(s) => {
                    // the server's time budget aborted the batch BEFORE its commit: known not applied (even if it also says x-retryable): the caller splits at x-batch-fit-ops
                    if s.metadata().get("x-batch-slow").is_some_and(|v| v.as_bytes() == b"1") {
                        let fit = s
                            .metadata()
                            .get("x-batch-fit-ops")
                            .and_then(|v| v.to_str().ok())
                            .and_then(|v| v.parse::<i64>().ok())
                            .unwrap_or(0);
                        self.bat.split_hint.store(fit, Ordering::SeqCst);
                        self.rec_stat("batch", t0);
                        return Err((
                            SPLIT_SLOW,
                            None,
                            format!("{} {} (x-batch-slow, fit {fit})", s.code(), s.message()),
                        ));
                    }
                    let retry = (matches!(s.code(), tonic::Code::Unavailable | tonic::Code::Unknown)
                        && s.metadata().get("x-errno").is_none())
                        || s.metadata().get("x-retryable").is_some_and(|v| v.as_bytes() == b"1");
                    if retry && self.resend_wait(&mut rs, "batch", seq, ops.len(), &s.code()) {
                        trace(format_args!("BATCH seq={seq} retry {}: {s:?}", rs.attempt));
                        continue;
                    }
                    self.rec_stat("batch", t0);
                    let failed_op = s
                        .metadata()
                        .get("x-failed-op")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| v.parse::<usize>().ok());
                    let desc = failed_op
                        .and_then(|i| ops.get(i))
                        .map(|o| format!("{:?}", o.op))
                        .unwrap_or_default();
                    let desc = if desc.len() > 200 {
                        desc[..200].to_string()
                    } else {
                        desc
                    };
                    let errno = if s.code() == tonic::Code::Unimplemented {
                        libc::ENOSYS
                    } else if s.metadata().get("x-errno").is_some() {
                        errno_of(&s)
                    } else {
                        libc::EIO
                    };
                    return Err((errno, failed_op, format!("{} {} {}", s.code(), s.message(), desc)));
                }
            }
        }
    }
    pub(crate) fn rec_stat(&self, name: &'static str, t0: Instant) {
        let mut st = self.stats.lock().unpoison();
        let e = st.entry(name).or_default();
        e.0 += 1;
        e.1 += t0.elapsed().as_secs_f64() * 1000.0;
    }
    /// Barrier for every non-batchable server operation: flush and report any pending error.
    #[track_caller]
    pub(crate) fn bat_sync(&self) -> io::Result<()> {
        self.bat_flush(true)
    }

    /// Report (and clear) a failure of an earlier unreported batch.
    /// A queued unlink/rmdir found nothing on the server although we (or the kernel's lookup) believed the name existed.
    fn dump_history(&self, seq: u64, op: &pb::BatchOp) {
        let (parent, name) = match &op.op {
            Some(BOp::Unlink(n)) | Some(BOp::Rmdir(n)) => (n.parent, n.name.clone()),
            _ => return,
        };
        let g = self.bst();
        let key = format!("p={parent} {:?}", name);
        let mut inos: Vec<String> = vec![];
        for l in g.hist.iter().filter(|l| l.contains(&key)) {
            if let Some(i) = l
                .split("ino=")
                .nth(1)
                .and_then(|r| r.split(|c: char| !c.is_ascii_digit()).next())
            {
                if !i.is_empty() && !inos.contains(&i.to_string()) {
                    inos.push(i.to_string());
                }
            }
        }
        eprintln!("bloom: HISTORY of {key} (batch seq={seq}); inodes seen: {inos:?}");
        let mut shown = 0;
        for l in g.hist.iter() {
            let hit = l.contains(&key)
                || inos.iter().any(|i| {
                    l.contains(&format!("ino={i} "))
                        || l.ends_with(&format!("ino={i}"))
                        || l.contains(&format!(".bloom-del-{i}"))
                });
            if hit && shown < 80 {
                eprintln!("bloom:   {l}");
                shown += 1;
            }
        }
        let batches: Vec<&String> = g.hist.iter().filter(|l| l.contains("RESULT")).rev().take(6).collect();
        for l in batches.iter().rev() {
            eprintln!("bloom:   {l}");
        }
    }
    pub(crate) fn bat_report(&self) -> io::Result<()> {
        match self.bst().err.take() {
            Some(e) => Err(eio(e)),
            None => Ok(()),
        }
    }

    pub(crate) fn bat_timer_tick(&self) {
        let due = {
            let g = self.bst();
            !g.flushing
                && g.live > 0
                && g.first_at
                    .is_some_and(|t| t.elapsed() >= Duration::from_millis(self.bat.cfg.timer_ms))
        };
        if due {
            let _ = self.bat_flush(false);
        }
    }

    // ---------------------------------------------------------------- creation
    /// create / mkdir / symlink / mknod(reg). `mode` includes S_IFMT.
    pub(crate) fn bat_create(
        &self,
        ctx: &Context,
        parent: u64,
        name: &str,
        mode: u32,
        symlink: Option<String>,
    ) -> io::Result<pb::Attr> {
        if name.len() > 255 {
            return Err(eio(libc::ENAMETOOLONG));
        }
        if name == "." || name == ".." || name.is_empty() {
            return Err(eio(libc::EEXIST));
        }
        let (mut g, ino) = self.bat_begin(true)?;
        let key = (parent, name.to_string());
        if let Some(Ent::Present(_)) = g.ents.get(&key) {
            return Err(eio(libc::EEXIST));
        }
        if g.nodes.get(&parent).is_some_and(|n| n.dead) {
            return Err(eio(libc::ENOENT));
        }
        let now = Core::now_ns();
        let is_dir = mode & crate::fsapi::mode_bits::S_IFMT == crate::fsapi::mode_bits::S_IFDIR;
        let is_reg = mode & crate::fsapi::mode_bits::S_IFMT == crate::fsapi::mode_bits::S_IFREG;
        let attr = pb::Attr {
            ino,
            mode,
            nlink: if is_dir { 2 } else { 1 },
            uid: ctx.uid,
            gid: ctx.gid,
            size: symlink.as_ref().map_or(0, |s| s.len() as u64),
            blocks: 0,
            atime_ns: now,
            mtime_ns: now,
            ctime_ns: now,
            crtime_ns: now,
            generation: NEW_NODE_GENERATION,
            rdev: 0,
        };
        let op = pb::CreateNode {
            parent,
            name: name.to_string(),
            ino,
            mode,
            uid: ctx.uid,
            gid: ctx.gid,
            atime_ns: Some(now),
            mtime_ns: Some(now),
            excl: true,
            data: vec![],
            symlink: symlink.clone().unwrap_or_default(),
            rdev: 0,
        };
        g.audit(&attr, "create");
        g.know(parent, name, ino);
        g.gone.remove(&key_for_gone(parent, name));
        g.ref_inc(ino);
        let idx = g.push(pb::BatchOp {
            op: Some(BOp::Create(op)),
        });
        let prev = g.ents.insert(key.clone(), Ent::Present(ino));
        g.nodes.insert(
            ino,
            OvNode {
                base: Some(attr),
                local: true,
                is_dir,
                symlink,
                last: Last::Create(idx),
                dirty_data: is_reg,
                ops: vec![idx],
                key: Some(key),
                prev_ent: prev,
                ..Default::default()
            },
        );
        g.touch_dir(parent, now, if is_dir { 1 } else { 0 });
        self.inval_old(parent);
        self.after_enqueue(g);
        Ok(attr)
    }

    // ---------------------------------------------------------------- data and attributes
    pub(crate) fn bat_write(
        &self,
        ctx: &Context,
        ino: u64,
        offset: u64,
        buf: &[u8],
        append: bool,
    ) -> io::Result<WriteRes> {
        if buf.len() >= (256 << 10) {
            return Ok(WriteRes::Large);
        }
        let mut offset = offset;
        loop {
            let (mut g, _) = self.bat_begin(false)?;
            if append {
                // O_APPEND on a private volume: the end of file is OUR size (overlay base + patch); decided under the lock so two appenders never share an offset
                match g.attr_of(ino) {
                    Some(a) => offset = a.size,
                    None => {
                        drop(g);
                        self.bat_with_base(ctx, ino, true, false)?;
                        continue;
                    }
                }
            }
            if g.live > 0 && g.bytes + buf.len() > self.bat.cfg.max_bytes.min(g.eff_bytes) {
                drop(g);
                self.bat_flush(false)?;
                continue;
            }
            let now = Core::now_ns();
            let n = g.nodes.entry(ino).or_default();
            if n.dead {
                return Ok(WriteRes::Done);
            }
            n.dirty_data = true;
            n.patch.size_max = Some(n.patch.size_max.unwrap_or(0).max(offset + buf.len() as u64));
            n.patch.mtime = Some(now);
            n.patch.ctime = Some(now);
            let last = n.last;
            // merge a contiguous write into the create that carries the data, or into the previous write of this inode
            let mut merged = false;
            match last {
                Last::Create(i) => {
                    if let Some(Some(pb::BatchOp {
                        op: Some(BOp::Create(c)),
                    })) = g.queue.get_mut(i)
                    {
                        if c.data.len() as u64 == offset && c.data.len() + buf.len() <= (1 << 20) {
                            c.data.extend_from_slice(buf);
                            merged = true;
                        }
                    }
                }
                Last::Write(i) => {
                    if let Some(Some(pb::BatchOp {
                        op: Some(BOp::Write(w)),
                    })) = g.queue.get_mut(i)
                    {
                        if w.offset + w.data.len() as u64 == offset && w.data.len() + buf.len() <= (1 << 20) {
                            w.data.extend_from_slice(buf);
                            merged = true;
                        }
                    }
                }
                _ => {}
            }
            if merged {
                g.bytes += buf.len();
            } else {
                let idx = g.push(pb::BatchOp {
                    op: Some(BOp::Write(pb::WriteOp {
                        ino,
                        offset,
                        data: buf.to_vec(),
                        append: false,
                    })),
                });
                let n = g.nodes.get_mut(&ino).ok_or_else(|| lost_node(ino))?;
                n.last = Last::Write(idx);
                n.ops.push(idx);
            }
            self.inval_old(ino);
            self.after_enqueue(g);
            return Ok(WriteRes::Done);
        }
    }

    pub(crate) fn bat_setattr(
        &self,
        ctx: &Context,
        ino: u64,
        mask: u32,
        mode: u32,
        uid: u32,
        gid: u32,
        size: u64,
        atime_ns: i64,
        mtime_ns: i64,
    ) -> io::Result<pb::Attr> {
        let mut g = self
            .bat_with_base(ctx, ino, true, true)?
            .ok_or_else(|| lost_node(ino))?;
        let now = Core::now_ns();
        let has_size = mask & 8 != 0;
        let n = g.nodes.get_mut(&ino).ok_or_else(|| lost_node(ino))?;
        if n.dead {
            return n
                .base
                .map(|mut a| {
                    n.patch.apply(&mut a);
                    a
                })
                .ok_or_else(|| lost_node(ino));
        }
        let p = &mut n.patch;
        if mask & 1 != 0 {
            p.mode = Some(mode & 0o7777);
        }
        if mask & 2 != 0 {
            p.uid = Some(uid);
        }
        if mask & 4 != 0 {
            p.gid = Some(gid);
        }
        if has_size {
            p.size_set = Some(size);
            p.size_max = None;
            p.mtime = Some(now);
        }
        if mask & 16 != 0 {
            p.atime = Some(atime_ns);
        }
        if mask & 32 != 0 {
            p.mtime = Some(mtime_ns);
        }
        p.ctime = Some(now);
        let last = n.last;
        let mut merged = false;
        if !has_size {
            if let Last::SetAttr(i) = last {
                if let Some(Some(pb::BatchOp {
                    op: Some(BOp::Setattr(s)),
                })) = g.queue.get_mut(i)
                {
                    if s.mask & 8 == 0 {
                        if mask & 1 != 0 {
                            s.mode = mode & 0o7777;
                        }
                        if mask & 2 != 0 {
                            s.uid = uid;
                        }
                        if mask & 4 != 0 {
                            s.gid = gid;
                        }
                        if mask & 16 != 0 {
                            s.atime_ns = atime_ns;
                        }
                        if mask & 32 != 0 {
                            s.mtime_ns = mtime_ns;
                        }
                        s.mask |= mask;
                        merged = true;
                    }
                }
            }
        }
        if !merged {
            let idx = g.push(pb::BatchOp {
                op: Some(BOp::Setattr(pb::SetAttrOp {
                    ino,
                    mask,
                    mode: mode & 0o7777,
                    uid,
                    gid,
                    size,
                    atime_ns,
                    mtime_ns,
                })),
            });
            let n = g.nodes.get_mut(&ino).ok_or_else(|| lost_node(ino))?;
            n.last = if has_size { Last::None } else { Last::SetAttr(idx) };
            n.ops.push(idx);
        }
        if has_size {
            let n = g.nodes.get_mut(&ino).ok_or_else(|| lost_node(ino))?;
            n.dirty_data = true;
            if let Last::Create(_) = n.last {
                n.last = Last::None;
            }
        }
        let a = g.attr_of(ino).ok_or_else(|| lost_node(ino))?;
        if has_size {
            g.audit_forget(ino);
        }
        g.audit(&a, "setattr");
        self.inval_old(ino);
        self.after_enqueue(g);
        Ok(a)
    }

    // ---------------------------------------------------------------- removal and rename
    /// unlink or rmdir. Ok(true): queued. Ok(false): not batchable here, caller must `bat_sync` and use the RPC.
    pub(crate) fn bat_remove(&self, ctx: &Context, parent: u64, name: &str, dir: bool) -> io::Result<bool> {
        let _p = crate::phasetrace::span("bat_remove");
        // private volume: make sure the inode's attributes are in the overlay (fetch once if a retained drop lost them) so the unlink patches nlink/ctime
        if self.bat.cfg.retain && !dir {
            let want = {
                let g = self.bst();
                if g.ents.contains_key(&(parent, name.to_string())) {
                    None
                } else {
                    g.known
                        .get(&(parent, name.to_string()))
                        .copied()
                        .filter(|i| g.linked.contains(i) && !g.nodes.contains_key(i))
                }
            };
            if let Some(i) = want {
                let _ = self.bat_with_base(ctx, i, true, false);
            }
        }
        let (mut g, _) = self.bat_begin(false)?;
        let key = (parent, name.to_string());
        let now = Core::now_ns();
        match g.ents.get(&key).copied() {
            Some(Ent::Tomb) => return Err(eio(libc::ENOENT)),
            None => {
                if g.is_local_dir(parent) {
                    return Err(eio(libc::ENOENT));
                }
                if !dir && g.gone.get(&key).is_some_and(|t| t.elapsed() < Duration::from_secs(10)) {
                    return Err(eio(libc::ENOENT));
                }
                // a server entry we know nothing about: unlink may be queued (the kernel looked it up first); rmdir
                // can fail with ENOTEMPTY, which must be seen by the caller NOW (git relies on it): not batchable
                if dir {
                    if let Some(i) = g.known.get(&key).copied() {
                        g.relocate_orphans(i);
                    }
                    return Ok(false);
                }
                trace(format_args!(
                    "UNLINK-DECISION p={parent} {name} known={:?} open={:?}",
                    g.known.get(&key),
                    g.known.get(&key).map(|i| g.opens.get(i))
                ));
                let ino_k = g.known.get(&key).copied();
                // the name map lost the name (a plain rename moved a file this mount made to it, the kernel forgot it): the unlink is still the unlink of the inode last seen under that name; only the ENOENT explanation is recorded (no state change of the inode)
                if ino_k.is_none() {
                    if let Some(c) = g.ever.get(&key).copied() {
                        self.stream.blk.note_unlinked(c);
                    }
                }
                let nl = ino_k.and_then(|i| g.attr_of(i)).map_or(1, |a| a.nlink);
                match ino_k {
                    Some(ino)
                        if g.is_open(ino)
                            && nl <= 1
                            && g.attr_of(ino).is_none_or(|a| {
                                a.mode & crate::fsapi::mode_bits::S_IFMT == crate::fsapi::mode_bits::S_IFREG
                            }) =>
                    {
                        self.stream.blk.note_unlinked(ino);
                        g.orphan(parent, name, ino)
                    } // still open or mapped (and no other name keeps it): keep the inode alive
                    _ => {
                        let op = pb::NameOp {
                            parent,
                            name: name.to_string(),
                        };
                        g.push(pb::BatchOp {
                            op: Some(BOp::Unlink(op)),
                        });
                        g.known.remove(&key);
                        if let Some(i) = ino_k {
                            if nl <= 1 {
                                self.stream.blk.note_dead(i);
                            }
                        }
                    }
                }
                if let Some(i) = ino_k {
                    if let Some(n) = g.nodes.get_mut(&i) {
                        n.patch.nlink_d -= 1;
                        n.patch.ctime = Some(now);
                    }
                }
                g.ents.insert(key, Ent::Tomb);
                g.touch_dir(parent, now, 0);
            }
            Some(Ent::Present(ino)) => {
                let (is_dir, droppable, local) = {
                    let n = &g.nodes[&ino];
                    (
                        n.is_dir,
                        n.local && !n.renamed && !n.is_dir && n.key.as_ref() == Some(&key) && !g.is_open(ino),
                        n.local,
                    )
                };
                if dir && !is_dir {
                    return Err(eio(libc::ENOTDIR));
                }
                if !dir && is_dir {
                    return Err(eio(libc::EISDIR));
                }
                if dir {
                    if !local {
                        g.relocate_orphans(ino);
                        return Ok(false);
                    }
                    if g.ents.iter().any(|(k, v)| k.0 == ino && matches!(v, Ent::Present(_))) {
                        return Err(eio(libc::ENOTEMPTY));
                    }
                }
                if droppable {
                    // created and removed inside one batch: the server never needs to see it
                    let ops = std::mem::take(&mut g.nodes.get_mut(&ino).ok_or_else(|| lost_node(ino))?.ops);
                    for i in ops {
                        g.kill(i);
                    }
                    let prev = g.nodes.get_mut(&ino).ok_or_else(|| lost_node(ino))?.prev_ent.take();
                    match prev {
                        Some(p) => {
                            g.ents.insert(key, p);
                        }
                        None => {
                            g.ents.remove(&key);
                        }
                    }
                    let n = g.nodes.get_mut(&ino).ok_or_else(|| lost_node(ino))?;
                    n.dead = true;
                    self.stream.blk.note_dead(ino);
                    n.last = Last::None;
                    n.patch.nlink_d -= 1;
                    g.touch_dir(parent, now, 0);
                } else {
                    if !dir
                        && g.is_open(ino)
                        && g.attr_of(ino).map_or(1, |a| a.nlink) <= 1
                        && g.attr_of(ino).is_none_or(|a| {
                            a.mode & crate::fsapi::mode_bits::S_IFMT == crate::fsapi::mode_bits::S_IFREG
                        })
                    {
                        g.orphan(parent, name, ino);
                        self.stream.blk.note_unlinked(ino);
                    } else {
                        if dir {
                            g.relocate_orphans(ino);
                        }
                        let op = pb::NameOp {
                            parent,
                            name: name.to_string(),
                        };
                        g.push(pb::BatchOp {
                            op: Some(if dir { BOp::Rmdir(op) } else { BOp::Unlink(op) }),
                        });
                        g.known.remove(&key);
                        if !dir && g.attr_of(ino).map_or(1, |a| a.nlink) <= 1 {
                            self.stream.blk.note_dead(ino);
                        }
                    }
                    g.ents.insert(key, Ent::Tomb);
                    let n = g.nodes.get_mut(&ino).ok_or_else(|| lost_node(ino))?;
                    n.patch.nlink_d -= 1;
                    n.patch.ctime = Some(now);
                    g.touch_dir(parent, now, if dir { -1 } else { 0 });
                }
            }
        }
        if !dir {
            if g.gone.len() > 50_000 {
                g.gone.clear();
            }
            g.gone.insert((parent, name.to_string()), Instant::now());
        }
        self.inval_old(parent);
        self.after_enqueue(g);
        Ok(true)
    }

    /// link(2) of a regular file that was created in the current overlay window, into a directory created in the same window (git:
    /// link(tmp_obj, objects/ab/cdef...)): queued as a Link op, no flush and no RPC. Ok(None) = not batchable, caller uses the RPC path.
    pub(crate) fn bat_link(&self, ino: u64, np: u64, nn: &str) -> io::Result<Option<Entry>> {
        if nn.len() > 255 || nn.starts_with(HIDDEN) {
            return Ok(None);
        }
        let ttl = self.bat_ttl();
        let (mut g, _) = self.bat_begin(false)?;
        let ok_src =
            g.nodes.get(&ino).is_some_and(|n| n.local && !n.dead && !n.is_dir) && !g.orphans.contains_key(&ino);
        let a0 = match g.attr_of(ino) {
            Some(a) if ok_src && a.mode & crate::fsapi::mode_bits::S_IFMT == crate::fsapi::mode_bits::S_IFREG => a,
            _ => return Ok(None),
        };
        let key = (np, nn.to_string());
        match g.ents.get(&key).copied() {
            Some(Ent::Present(_)) => return Err(eio(libc::EEXIST)),
            Some(Ent::Tomb) => {}
            None => {
                if !g.is_local_dir(np) {
                    return Ok(None);
                }
            }
        }
        let _ = a0;
        let now = Core::now_ns();
        g.push(pb::BatchOp {
            op: Some(BOp::Link(pb::LinkOp {
                ino,
                new_parent: np,
                new_name: nn.to_string(),
            })),
        });
        g.ents.insert(key.clone(), Ent::Present(ino));
        g.gone.remove(&key_for_gone(np, nn));
        g.know(np, nn, ino);
        g.ref_inc(ino);
        g.linked.insert(ino);
        if let Some(n) = g.nodes.get_mut(&ino) {
            n.patch.nlink_d += 1;
            n.patch.ctime = Some(now);
            n.renamed = true; /* has a second name: never "created and removed in one batch" */
        }
        g.touch_dir(np, now, 0);
        let mut a = g.attr_of(ino).ok_or_else(|| lost_node(ino))?;
        self.inval_old(np);
        self.after_enqueue(g);
        self.out_attr("link", &mut a);
        Ok(Some(Entry {
            inode: a.ino,
            generation: a.generation,
            attr: GrpcFs::stat(&a),
            attr_flags: 0,
            attr_timeout: GrpcFs::nl_ttl(a.nlink, a.mode, ttl),
            entry_timeout: ttl,
        }))
    }

    /// rename. Queued only when the source is an unflushed entry of ours and the destination is known absent (or a
    /// replaceable local file). Anything else: Ok(false) = caller flushes and sends the RPC (exact errors, exact semantics).
    pub(crate) fn bat_rename(
        &self,
        ctx: &Context,
        od: u64,
        on: &str,
        nd: u64,
        nn: &str,
        flags: u32,
    ) -> io::Result<bool> {
        let _p = crate::phasetrace::span("bat_rename");
        if flags != 0 || nn.len() > 255 {
            return Ok(false);
        }
        let mut checked: Option<u64> = None; // flush_gen at which the server said ENOENT for the destination
        loop {
            let (mut g, _) = self.bat_begin(false)?;
            let src = match g.ents.get(&(od, on.to_string())).copied() {
                Some(Ent::Present(i)) => i,
                Some(Ent::Tomb) => return Err(eio(libc::ENOENT)),
                None => return Ok(false),
            };
            let src_dir = g.nodes.get(&src).is_some_and(|n| n.is_dir);
            let dst = g.ents.get(&(nd, nn.to_string())).copied();
            let absent = match dst {
                Some(Ent::Tomb) => true,
                Some(Ent::Present(d)) => {
                    // replacing a local regular file by a regular file or symlink is plain
                    if src_dir || g.nodes.get(&d).is_none_or(|x| x.is_dir) {
                        return Ok(false);
                    }
                    true
                }
                None => g.is_local_dir(nd) || checked == Some(g.flush_gen),
            };
            if !absent {
                let gen = g.flush_gen;
                drop(g);
                let req = pb::LookupReq {
                    ctx: self.ctx(ctx),
                    parent: nd,
                    name: nn.to_string(),
                };
                match self.call("lookup", |mut c| {
                    let req = req.clone();
                    async move { c.lookup(req).await }
                }) {
                    Err(e) if e.raw_os_error() == Some(libc::ENOENT) => {
                        checked = Some(gen);
                        continue;
                    }
                    Err(e) => return Err(e),
                    Ok(e) => {
                        self.bst().know(nd, nn, e.ino);
                        return Ok(false);
                    }
                }
            }
            let now = Core::now_ns();
            // the replaced name is the LAST link of its inode only when the link count says so (a file with another name lives on: no hidden name, not dead; its link count and ctime move, as in unlink)
            if let Some(Ent::Present(d)) = dst {
                let nl = g.attr_of(d).map_or(1, |a| a.nlink);
                if nl <= 1 {
                    if g.is_open(d) {
                        g.orphan(nd, nn, d);
                        self.stream.blk.note_unlinked(d);
                    } else {
                        self.stream.blk.note_dead(d);
                    }
                }
            }
            g.known.remove(&(od, on.to_string()));
            g.know(nd, nn, src);
            g.gone.remove(&key_for_gone(nd, nn));
            g.push(pb::BatchOp {
                op: Some(BOp::Rename(pb::RenameOp {
                    old_parent: od,
                    old_name: on.to_string(),
                    new_parent: nd,
                    new_name: nn.to_string(),
                    flags,
                })),
            });
            g.ents.insert((od, on.to_string()), Ent::Tomb);
            g.ents.insert((nd, nn.to_string()), Ent::Present(src));
            if let Some(Ent::Present(d)) = dst {
                if let Some(x) = g.nodes.get_mut(&d) {
                    x.patch.nlink_d -= 1;
                    x.patch.ctime = Some(now);
                }
            }
            {
                let n = g.nodes.get_mut(&src).ok_or_else(|| lost_node(src))?;
                n.renamed = true;
                n.patch.ctime = Some(now);
            }
            let moved = if src_dir && od != nd { 1 } else { 0 };
            g.touch_dir(od, now, -moved);
            g.touch_dir(nd, now, moved);
            self.inval_old(od);
            self.inval_old(nd);
            self.after_enqueue(g);
            return Ok(true);
        }
    }

    // ---------------------------------------------------------------- reads
    /// Lookup with the Batch overlay. A directory whose names are looked up one by one (`list_after` lookups sent to the server within one
    /// TTL, the earlier ones having found their name, as `tar`, a build or `cat` of many files do) is listed instead, with one ReadDir
    /// page, unless it was too big for one page or its last listing answered fewer than `LIST_MIN_HITS` lookups, both within
    /// `LIST_PAUSE` (renames or deletes in one directory: see `bat_list_wanted`): for the rest of the TTL, a name the
    /// listing holds is answered from it, with the kernel timeouts cut to what is left of the TTL, so another mount's change is not seen
    /// later than with a server lookup. A name the listing lacks still asks the server (an absent name is never assumed), this mount's
    /// queued changes come first (the overlay), any flush or direct mutation drops the listings, and a file this mount wrote through the
    /// block store is never answered from one. The listing also lets the first read of a small file plan its siblings (ReadPlanMany).
    pub(crate) fn bat_lookup(&self, ctx: &Context, parent: u64, name: &str) -> io::Result<Entry> {
        let ttl = self.bat_ttl();
        let mk_for = |a: &pb::Attr, ttl: Duration| {
            let mut a = *a;
            self.out_attr("bat_lookup", &mut a);
            Entry {
                inode: a.ino,
                generation: a.generation,
                attr: GrpcFs::stat(&a),
                attr_flags: 0,
                attr_timeout: GrpcFs::nl_ttl(a.nlink, a.mode, ttl),
                entry_timeout: ttl,
            }
        };
        let mk = |a: &pb::Attr| mk_for(a, ttl);
        if name.starts_with(HIDDEN) {
            return Err(eio(libc::ENOENT));
        }
        loop {
            let mut g = self.bat_idle(self.bst());
            match g.ents.get(&(parent, name.to_string())).copied() {
                Some(Ent::Tomb) => return Err(eio(libc::ENOENT)),
                Some(Ent::Present(i)) => {
                    if let Some(a) = g.attr_of(i) {
                        g.audit(&a, "lookup-ov");
                        g.know(parent, name, i);
                        g.ref_inc(i);
                        drop(g);
                        return Ok(mk(&a));
                    }
                    if g.queue.is_empty() {
                        g.ents.remove(&(parent, name.to_string()));
                    } /* a retained name whose attrs were dropped */
                }
                None => {
                    if g.is_local_dir(parent) {
                        return Err(eio(libc::ENOENT));
                    }
                }
            }
            let gen = g.flush_gen;
            let had = g.ents.get(&(parent, name.to_string())).copied();
            let listing = had.is_none() && self.bat.cfg.list_after > 0 && !ttl.is_zero();
            if listing {
                if let Some((e, left)) = self.bat_list_hit(parent, name, gen, ttl) {
                    if let Some(a) = e.attr {
                        let a = g.patched(a);
                        g.know(parent, name, e.ino);
                        g.ref_inc(e.ino);
                        g.stats.lookup_list_hits += 1;
                        drop(g);
                        return Ok(mk_for(&a, left));
                    }
                }
            }
            drop(g);
            if listing && self.bat_list_wanted(parent, gen, ttl) {
                if let Ok(page) = self.bat_readdir_upto(ctx, parent, 1) {
                    if let Some(all) = &page {
                        self.blk_note_dir(all);
                    }
                    self.bat_list_store(parent, gen, ttl, page);
                    continue; // answered from the listing, or a name it lacks asks the server
                }
            }
            let req = pb::LookupReq {
                ctx: self.ctx(ctx),
                parent,
                name: name.to_string(),
            };
            let r = self.call("lookup", |mut c| {
                let req = req.clone();
                async move { c.lookup(req).await }
            });
            let mut g = self.bst();
            if g.flushing || g.flush_gen != gen || g.ents.get(&(parent, name.to_string())).copied() != had {
                continue;
            }
            let mut e = match r {
                Err(er) if er.raw_os_error() == Some(libc::ENOENT) && self.bat.cfg.neg_ttl_ms > 0 => {
                    // negative dentry: the kernel remembers "does not exist" for neg_ttl_ms (inode 0 = negative entry)
                    let mut z = Entry::without_attributes();
                    z.entry_timeout = Duration::from_millis(self.bat.cfg.neg_ttl_ms);
                    return Ok(z);
                }
                other => other?,
            };
            if listing {
                self.bat_list_found(parent, ttl);
            }
            g.know(parent, name, e.ino);
            g.ref_inc(e.ino);
            e.attr_ttl_ms = self.bat.cfg.ttl_ms as u32;
            e.entry_ttl_ms = self.bat.cfg.ttl_ms as u32;
            if e.attr.is_none() {
                eprintln!(
                    "bloom: AUDIT lookup reply without attr parent={parent} name={name} ino={}",
                    e.ino
                );
            }
            if let Some(a) = e.attr.take() {
                let a = g.patched(a);
                g.audit(&a, "lookup-srv");
                // private volume: remember the server's attributes of what we looked up, so that a later unlink/write of it patches the right base
                // (nlink of a multiply-linked file, size) without another round trip and getattr never returns pre-flush server state
                if self.bat.cfg.retain && !g.nodes.contains_key(&a.ino) && g.queue.is_empty() {
                    g.nodes.insert(
                        a.ino,
                        OvNode {
                            base: Some(a),
                            is_dir: a.mode & crate::fsapi::mode_bits::S_IFMT == crate::fsapi::mode_bits::S_IFDIR,
                            ..Default::default()
                        },
                    );
                }
                e.attr = Some(a);
            }
            return Ok(self.entry_of(e));
        }
    }
    /// a mutation went to the server directly (not through the queue): whatever we retained may be stale
    /// `name` from a lookup listing of `parent` taken at flush generation `gen` less than `ttl` ago, with what is left of the TTL. Not for
    /// a file this mount wrote through the block store: the listing may predate the size it published.
    fn bat_list_hit(&self, parent: u64, name: &str, gen: u64, ttl: Duration) -> Option<(pb::DirEntry, Duration)> {
        let mut l = self.bat.lists.lock().unpoison();
        let d = l.by_dir.get(&parent)?;
        let age = d.at.elapsed();
        if d.gen != gen || age >= ttl {
            return None;
        }
        let e = d.ents.as_ref()?.get(name)?;
        if self.blk_touched(e.ino) {
            return None;
        }
        let e = e.clone();
        if let Some(last) = l.last.get_mut(&parent) {
            last.1 = last.1.saturating_add(1);
        }
        Some((e, ttl - age))
    }
    /// The server found a name of `parent` (a lookup `bat_list_hit` could not answer): one more toward `list_after`, within one TTL.
    /// Counted once the answer is known: a lookup of an absent name (the new name of a rename, a create's check) is no sign that a
    /// listing would answer the next ones.
    fn bat_list_found(&self, parent: u64, ttl: Duration) {
        let mut l = self.bat.lists.lock().unpoison();
        if l.found.len() > LISTS_MAX_DIRS {
            l.found.clear();
        }
        let now = Instant::now();
        let m = l.found.entry(parent).or_insert((now, 0));
        if m.0.elapsed() >= ttl {
            *m = (now, 0);
        }
        m.1 = m.1.saturating_add(1);
    }
    /// One more lookup of a name of `parent` is about to go to the server: true when the directory should be listed instead. That is
    /// the `list_after`-th lookup within one TTL whose `list_after - 1` predecessors found their name (`bat_list_found`): whether this
    /// one would find its name is not known before it is sent, so it takes the place of the `list_after`-th found name, and with the
    /// default 2 the second name of a directory is still answered from a listing. Never while a listing of it at this flush generation
    /// is fresh, while it is marked too big for one page, or while its last listing, taken less than `LIST_PAUSE` ago, answered fewer
    /// than `LIST_MIN_HITS` lookups (its names change faster than a listing pays, as renames or deletes one by one do).
    fn bat_list_wanted(&self, parent: u64, gen: u64, ttl: Duration) -> bool {
        let l = self.bat.lists.lock().unpoison();
        if l.by_dir
            .get(&parent)
            .is_some_and(|d| d.gen == gen && d.at.elapsed() < ttl)
        {
            return false;
        }
        if l.too_big.get(&parent).is_some_and(|t| t.elapsed() < LIST_PAUSE) {
            return false;
        }
        if l.last
            .get(&parent)
            .is_some_and(|&(at, hits)| hits < LIST_MIN_HITS && at.elapsed() < LIST_PAUSE)
        {
            return false;
        }
        let found = l.found.get(&parent).filter(|m| m.0.elapsed() < ttl).map_or(0, |m| m.1);
        found.saturating_add(1) >= self.bat.cfg.list_after
    }
    /// Keeps the lookup listing of `parent` (None: it did not fit in one page, and is marked too big). Listings older than one TTL are
    /// dropped first.
    fn bat_list_store(&self, parent: u64, gen: u64, ttl: Duration, page: Option<Vec<pb::DirEntry>>) {
        {
            let mut l = self.bat.lists.lock().unpoison();
            let now = Instant::now();
            if l.too_big.len() > LISTS_MAX_DIRS {
                l.too_big.clear();
            }
            if l.last.len() > LISTS_MAX_DIRS {
                l.last.clear();
            }
            if page.is_none() {
                l.too_big.insert(parent, now);
            }
            l.last.insert(parent, (now, 0));
            l.by_dir.retain(|_, d| d.at.elapsed() < ttl);
            let n = page.as_ref().map_or(0, Vec::len);
            l.entries = l
                .by_dir
                .values()
                .map(|d| d.ents.as_ref().map_or(0, HashMap::len))
                .sum::<usize>()
                + n;
            if l.entries > LISTS_MAX_ENTRIES {
                l.by_dir.clear();
                l.entries = n;
            }
            let ents = page.map(|v| v.into_iter().map(|e| (e.name.clone(), e)).collect());
            l.by_dir.insert(parent, DirList { at: now, gen, ents });
            l.found.remove(&parent);
        }
        self.bst().stats.lookup_lists += 1;
    }
    pub(crate) fn bat_drop_retained(&self) {
        self.bat.lists.lock().unpoison().by_dir.clear(); // not `too_big` nor `last`: see bat_list_wanted
        let mut g = self.bst();
        if g.queue.is_empty() && !g.flushing {
            g.ents.clear();
            g.nodes.clear();
        }
    }
    /// one inode was changed by a direct RPC (a write too large for the queue): its retained attributes are stale
    /// a block-store commit published this size on the server behind the overlay's back (the bytes never went through a queued write): the overlay's own copy of the attributes would keep answering the size the file had when it was created
    pub(crate) fn bat_note_size(&self, ino: u64, size: u64) {
        let mut g = self.bst();
        if let Some(n) = g.nodes.get_mut(&ino) {
            if let Some(b) = n.base.as_mut() {
                b.size = b.size.max(size);
            }
            // an explicit size of the overlay (a create with O_TRUNC / ftruncate to 0 before the writes) overrides the base: raise it too
            if let Some(v) = n.patch.size_set.as_mut() {
                *v = (*v).max(size);
            }
            if let Some(v) = n.patch.size_max.as_mut() {
                *v = (*v).max(size);
            }
        }
    }
    pub(crate) fn bat_drop_node(&self, ino: u64) {
        let mut g = self.bst();
        if g.queue.is_empty() && !g.flushing {
            g.nodes.remove(&ino);
            g.ents.retain(|_, e| *e != Ent::Present(ino));
        }
    }
    /// a node was created by a direct RPC (mknod/link): register the name and drop what we retained (it may be stale now)
    pub(crate) fn bat_note_direct(&self, parent: u64, name: &str, ino: u64, attr: Option<&pb::Attr>) {
        let mut g = self.bst();
        g.know(parent, name, ino);
        g.ref_inc(ino);
        if attr.is_some_and(|a| a.nlink > 1) {
            g.linked.insert(ino);
        }
        if g.queue.is_empty() && !g.flushing {
            g.ents.clear();
            g.nodes.clear();
            // keep the new link's attributes (nlink!) so that a later unlink of either name patches them
            if let Some(a) = attr {
                g.nodes.insert(
                    ino,
                    OvNode {
                        base: Some(*a),
                        is_dir: a.mode & crate::fsapi::mode_bits::S_IFMT == crate::fsapi::mode_bits::S_IFDIR,
                        ..Default::default()
                    },
                );
                g.ents.insert((parent, name.to_string()), Ent::Present(ino));
            }
        }
    }
    /// diagnostics of a rename whose source the server did not find: when the last Batch was acked, whether one is in flight, how old the name is
    pub(crate) fn bat_diag(&self, parent: u64, name: &str) -> String {
        let g = self.bst();
        format!(
            "in_flight={} queued_ops={} last_ack_ago_ms={} last_ack_seq={} next_seq={} flush_gen={} name_age_ms={}",
            g.flushing,
            g.live,
            g.last_ack.map_or(-1, |t| t.elapsed().as_millis() as i64),
            g.last_ack_seq,
            g.next_seq,
            g.flush_gen,
            g.known_at
                .get(&(parent, name.to_string()))
                .map_or(-1, |t| t.elapsed().as_millis() as i64)
        )
    }
    pub(crate) fn bat_create_info(&self, parent: u64, name: &str) -> String {
        let g = self.bst();
        let k = (parent, name.to_string());
        match (g.created_seq.get(&k), g.ents.get(&k)) {
            (Some(s), _) => format!("its create was carried by batch seq={s}"),
            (None, Some(_)) => "still in the overlay, never sent in a batch".to_string(),
            _ => "never in a batch of this mount (learned by lookup, or the create was dropped)".to_string(),
        }
    }
    pub(crate) fn bat_name_of(&self, ino: u64) -> Option<String> {
        self.bst()
            .known
            .iter()
            .find(|(_, v)| **v == ino)
            .map(|(k, _)| format!("{}/{}", k.0, k.1))
    }
    /// inodes of `inos` whose Create op is still QUEUED (not sent): a commit naming them would reach the server before they exist
    pub(crate) fn bat_hold_lock_for_test(&self, ms: u64) {
        let _g = self.bst();
        std::thread::sleep(std::time::Duration::from_millis(ms));
    }
    pub(crate) fn bat_unsent_creates(&self, inos: &[u64]) -> Vec<u64> {
        let set: std::collections::HashSet<u64> = inos.iter().copied().collect();
        let g = self.bst();
        g.queue
            .iter()
            .flatten()
            .filter_map(|o| match &o.op {
                Some(BOp::Create(c)) if set.contains(&c.ino) => Some(c.ino),
                _ => None,
            })
            .collect()
    }
    /// what this mount knows of an inode's name and of the Batch that carried its Create (diagnostics of an ENOENT commit entry)
    pub(crate) fn bat_ino_history(&self, ino: u64) -> String {
        let g = match self.bat.st.try_lock() {
            Ok(g) => g,
            Err(_) => return "history unavailable (batch state busy)".to_string(),
        };
        match g.known.iter().find(|(_, v)| **v == ino).map(|(k, _)| k.clone()) {
            Some(k) => format!(
                "name={}/{} {} unlinked_here_ms_ago={:?} reaped={}",
                k.0,
                k.1,
                g.created_seq
                    .get(&k)
                    .map_or("create_never_sent_in_a_batch_of_this_mount".to_string(), |s| format!(
                        "create_batch_seq={s}"
                    )),
                g.gone.get(&k).map(|t| t.elapsed().as_millis() as i64),
                g.reaped.contains(&ino)
            ),
            None => format!("name_unknown(forgotten) reaped={}", g.reaped.contains(&ino)),
        }
    }
    pub(crate) fn bat_reaped(&self, ino: u64) -> bool {
        self.bst().reaped.contains(&ino)
    }
    pub(crate) fn bat_ever_ino(&self, parent: u64, name: &str) -> Option<u64> {
        self.bst().ever.get(&(parent, name.to_string())).copied()
    }
    pub(crate) fn bat_know_name(&self, parent: u64, name: &str, ino: u64) {
        self.bst().know(parent, name, ino);
    }
    pub(crate) fn bat_known_ino(&self, parent: u64, name: &str) -> Option<u64> {
        self.bst().known.get(&(parent, name.to_string())).copied()
    }
    pub(crate) fn bat_name_known(&self, parent: u64, name: &str) -> bool {
        let g = self.bst();
        g.known.contains_key(&(parent, name.to_string()))
            || g.known_at
                .get(&(parent, name.to_string()))
                .is_some_and(|t| t.elapsed() < Duration::from_secs(60))
    } // learned (created, looked up, renamed to) by this mount in the last 60 s, even if the batch layer forgot it since
    pub(crate) fn bat_is_orphan(&self, ino: u64) -> bool {
        self.bst().orphans.contains_key(&ino)
    }
    /// names changed behind the overlay's back (direct RPC rename): forget what we knew about them
    pub(crate) fn bat_forget_names(&self, a: (u64, &str), b: (u64, &str)) {
        let mut g = self.bst();
        g.known.remove(&(a.0, a.1.to_string()));
        g.known.remove(&(b.0, b.1.to_string()));
        g.gone.remove(&(b.0, b.1.to_string()));
    }
    pub(crate) fn bat_opened(&self, ino: u64) {
        let mut g = self.bst();
        let c = g.opens.entry(ino).or_insert(0);
        *c += 1;
        trace(format_args!("OPEN ino={ino} count={c}"));
    }
    /// Last close of an unlinked-while-open file: now the hidden name can go.
    pub(crate) fn bat_released(&self, ino: u64) {
        let mut g = self.bat_idle(self.bst());
        trace(format_args!(
            "CLOSE ino={ino} count={:?} orphan={}",
            g.opens.get(&ino),
            g.orphans.contains_key(&ino)
        ));
        let last = match g.opens.get_mut(&ino) {
            Some(c) if *c > 1 => {
                *c -= 1;
                false
            }
            Some(_) => {
                g.opens.remove(&ino);
                true
            }
            None => false,
        };
        if last && g.unused(ino) {
            if let Some((parent, hidden)) = g.orphans.remove(&ino) {
                if g.unpark(ino, parent, &hidden) {
                    trace(format_args!(
                        "CLOSE ino={ino} -> queued move to hidden became the unlink"
                    ));
                    return;
                }
                g.push(hidden_op(parent, hidden));
                self.after_enqueue(g);
            }
        }
    }
    /// FORGET: the kernel dropped `n` references of `ino`.
    pub(crate) fn bat_forgot(&self, ino: u64, n: u64) {
        let mut g = self.bat_idle(self.bst());
        let gone = match g.refs.get_mut(&ino) {
            Some(c) if *c > n => {
                *c -= n;
                false
            }
            Some(_) => {
                g.refs.remove(&ino);
                true
            }
            None => false,
        };
        if gone && g.unused(ino) {
            if let Some((parent, hidden)) = g.orphans.remove(&ino) {
                if g.reaped.len() >= KNOWN_MAX {
                    g.reaped.clear();
                }
                g.reaped.insert(ino);
                if g.unpark(ino, parent, &hidden) {
                    trace(format_args!(
                        "FORGET ino={ino} -> queued move to hidden became the unlink"
                    ));
                    return;
                }
                trace(format_args!("FORGET ino={ino} -> delete hidden"));
                g.push(hidden_op(parent, hidden));
                self.after_enqueue(g);
            }
        }
    }
    /// Shutdown: whatever is still hidden goes (the file system is unmounted, nothing can have it open).
    pub(crate) fn bat_reap_orphans(&self) {
        let mut g = self.bat_idle(self.bst());
        let all: Vec<(u64, String)> = g.orphans.drain().map(|(_, v)| v).collect();
        for (parent, hidden) in all {
            g.push(hidden_op(parent, hidden));
        }
    }
    /// The direct (non-queued) rename path: (od,on) -> (nd,nn) with the exact errno returned to the caller. If the file being
    /// replaced is open, moving it to its hidden name and the rename itself are ONE Batch (atomic: no instant in which (nd,nn)
    /// does not exist, which a concurrent reader of a git ref or index would see as "missing").
    /// Ok(false): the destination is not an open file, the caller sends the plain Rename RPC.
    pub(crate) fn bat_rename_over_open(&self, od: u64, on: &str, nd: u64, nn: &str, flags: u32) -> io::Result<bool> {
        if flags != 0 {
            return Ok(false);
        }
        let (g, _) = self.bat_begin(false)?;
        let dino = match g.known.get(&(nd, nn.to_string())).copied() {
            Some(i) if g.is_open(i) => i,
            _ => return Ok(false),
        };
        if g.ents.contains_key(&(nd, nn.to_string())) || g.ents.contains_key(&(od, on.to_string())) {
            return Ok(false);
        }
        // The hidden-name trick is for replacing an in-use REGULAR file/symlink by a non-directory. Anything involving a directory is a plain
        // rename the server must judge (dir over non-empty dir = ENOTEMPTY, dir over file = ENOTDIR, file over dir = EISDIR): "open" is also
        // true for every inode the kernel merely holds a lookup reference on.
        let src_known = g.known.get(&(od, on.to_string())).copied();
        let dst_dir = g
            .nodes
            .get(&dino)
            .and_then(|n| n.base.as_ref())
            .map(|a| a.mode & crate::fsapi::mode_bits::S_IFMT == crate::fsapi::mode_bits::S_IFDIR);
        let src_dir = src_known
            .and_then(|i| g.nodes.get(&i))
            .and_then(|n| n.base.as_ref())
            .map(|a| a.mode & crate::fsapi::mode_bits::S_IFMT == crate::fsapi::mode_bits::S_IFDIR);
        drop(g);
        // (is_dir, nlink > 1) of a name: from what we know, else one lookup
        let probe = |known: Option<bool>, parent: u64, name: &str| -> io::Result<(bool, bool)> {
            let req = pb::LookupReq {
                ctx: self.ctx(&self.root_ctx()),
                parent,
                name: name.to_string(),
            };
            match self.call("lookup", |mut c| {
                let req = req.clone();
                async move { c.lookup(req).await }
            }) {
                Ok(e) => {
                    let a = e.attr.unwrap_or_default();
                    Ok((
                        known.unwrap_or(a.mode & crate::fsapi::mode_bits::S_IFMT == crate::fsapi::mode_bits::S_IFDIR),
                        a.nlink > 1,
                    ))
                }
                Err(e) if e.raw_os_error() == Some(libc::ENOENT) => Ok((false, false)),
                Err(e) => Err(e),
            }
        };
        let (d_dir, d_multi) = probe(dst_dir, nd, nn)?;
        if d_dir || d_multi {
            return Ok(false);
        } // a directory is judged by the server; a multiply linked file just loses one name (no hidden copy needed)
        let (s_dir, _) = probe(src_dir, od, on)?;
        let _ = src_known;
        if s_dir {
            return Ok(false);
        }
        let (mut g, _) = self.bat_begin(false)?;
        if g.ents.contains_key(&(nd, nn.to_string())) || g.ents.contains_key(&(od, on.to_string())) {
            return Ok(false);
        }
        let hidden = hidden_name(dino);
        g.push(pb::BatchOp {
            op: Some(BOp::Rename(pb::RenameOp {
                old_parent: nd,
                old_name: nn.to_string(),
                new_parent: nd,
                new_name: hidden.clone(),
                flags: 0,
            })),
        });
        g.push(pb::BatchOp {
            op: Some(BOp::Rename(pb::RenameOp {
                old_parent: od,
                old_name: on.to_string(),
                new_parent: nd,
                new_name: nn.to_string(),
                flags: 0,
            })),
        });
        drop(g);
        let r = self.bat_flush(true); // nothing else is queued (the caller synced first); the errno is exact and nothing was applied on error
        let mut g = self.bst();
        match r {
            Ok(()) => {
                g.orphans.insert(dino, (nd, hidden));
                g.known.remove(&(od, on.to_string()));
                g.known.remove(&(nd, nn.to_string())); // the name now refers to the mover; looked up again when needed
                Ok(true)
            }
            Err(e) => Err(e),
        }
    }
    // ---------------------------------------------------------------- plain path (batch off): same unlink-while-open handling
    pub(crate) fn plain_know(&self, parent: u64, name: &str, ino: u64) {
        if self.bat.cfg.hidden {
            self.bst().know(parent, name, ino);
        }
    }
    pub(crate) fn plain_filter_dir(&self, dir: u64, list: &mut Vec<pb::DirEntry>) {
        if self.bat.cfg.hide_tmp_packs {
            list.retain(|e| !is_tmp_pack(&e.name));
        }
        if !self.bat.cfg.hidden {
            return;
        }
        list.retain(|e| !e.name.starts_with(HIDDEN));
        let mut g = self.bst();
        for e in list.iter() {
            g.know(dir, &e.name, e.ino);
        }
    }
    /// unlink of a file that is open (or mapped): move it to its hidden name instead, delete it at the last close. Ok(true) = done.
    pub(crate) fn plain_unlink(&self, ctx: &Context, parent: u64, name: &str) -> io::Result<bool> {
        if !self.bat.cfg.hidden {
            return Ok(false);
        }
        // SQLite rollback journals are never mapped or reopened after the unlink: one plain unlink, not rename + delete at forget
        if self.coh.mode() == 3 && (name.ends_with("-journal") || name.contains("-mj")) {
            return Ok(false);
        }
        {
            let g = self.bst();
            trace(format_args!(
                "PLAIN-UNLINK p={parent} {name} known={:?} open={:?}",
                g.known.get(&(parent, name.to_string())),
                g.known.get(&(parent, name.to_string())).map(|i| g.opens.get(i))
            ));
        }
        let ino = {
            let mut g = self.bst();
            let k = (parent, name.to_string());
            match g.known.get(&k).copied() {
                Some(i) if g.is_open(i) => i,
                _ => {
                    g.known.remove(&k);
                    return Ok(false);
                }
            }
        };
        // another name keeps the inode alive: a plain unlink (the hidden copy would count as a link)
        // another name keeps the inode alive, or it is not a regular file (fifo/socket/device/symlink hold no data to keep): a plain unlink
        if self
            .nodes
            .lock()
            .unpoison()
            .get(&ino)
            .and_then(|n| n.attr.as_ref().map(|(a, _)| (a.nlink, a.mode)))
            .is_some_and(|(nl, m)| nl > 1 || m & crate::fsapi::mode_bits::S_IFMT != crate::fsapi::mode_bits::S_IFREG)
        {
            return Ok(false);
        }
        let hidden = hidden_name(ino);
        let req = pb::RenameReq {
            ctx: self.ctx(ctx),
            old_parent: parent,
            old_name: name.to_string(),
            new_parent: parent,
            new_name: hidden.clone(),
            flags: 0,
        };
        self.call("rename", |mut c| {
            let req = req.clone();
            async move { c.rename(req).await }
        })?;
        let mut g = self.bst();
        super::pidlog(&format!("HIDDEN-MOVE parent={parent} {name:?} -> {hidden} ino={ino}"));
        g.orphans.insert(ino, (parent, hidden));
        g.known.remove(&(parent, name.to_string()));
        Ok(true)
    }
    /// plain path, about to rename over (nd, nn): if that file is in use (open / referenced by the kernel) move it to its hidden name
    /// first. Two RPCs (a server without Batch): the name is absent for one round trip, which is why this only happens for
    /// files that are actually in use.
    /// Plain-path rename over a destination that is in use. NEVER two transactions (the name would be absent in between for every
    /// other process: a concurrent gc reading refs/heads/main would see the branch missing). One Batch of two renames when the
    /// server has Batch (atomic); on a server without it the plain single rename is sent, which frees the old inode at once
    /// (a mapped old file may then SIGBUS, but no process ever sees a missing name). Ok(true) = done.
    pub(crate) fn plain_rename_over(&self, od: u64, on: &str, nd: u64, nn: &str, flags: u32) -> io::Result<bool> {
        if !self.bat.cfg.hidden || self.batch_unsupported.load(Ordering::Relaxed) {
            return Ok(false);
        }
        match self.bat_rename_over_open(od, on, nd, nn, flags) {
            Err(e) if e.raw_os_error() == Some(libc::ENOSYS) => {
                eprintln!(
                    "bloom: server has no Batch RPC: rename over an in-use file stays a single plain rename (no hidden-name protection)"
                );
                self.batch_unsupported.store(true, Ordering::Relaxed);
                Ok(false)
            }
            r => r,
        }
    }
    #[allow(dead_code)]
    pub(crate) fn plain_protect_dst(&self, ctx: &Context, nd: u64, nn: &str) -> io::Result<()> {
        if !self.bat.cfg.hidden {
            return Ok(());
        }
        let ino = {
            let g = self.bst();
            match g.known.get(&(nd, nn.to_string())).copied() {
                Some(i) if g.is_open(i) => i,
                _ => return Ok(()),
            }
        };
        let hidden = hidden_name(ino);
        let req = pb::RenameReq {
            ctx: self.ctx(ctx),
            old_parent: nd,
            old_name: nn.to_string(),
            new_parent: nd,
            new_name: hidden.clone(),
            flags: 0,
        };
        match self.call("rename", |mut c| {
            let req = req.clone();
            async move { c.rename(req).await }
        }) {
            Ok(_) => {
                let mut g = self.bst();
                g.orphans.insert(ino, (nd, hidden));
                g.known.remove(&(nd, nn.to_string()));
                Ok(())
            }
            Err(e) if e.raw_os_error() == Some(libc::ENOENT) => Ok(()),
            Err(e) => Err(e),
        }
    }
    pub(crate) fn plain_renamed(&self, a: (u64, &str), b: (u64, &str)) {
        if !self.bat.cfg.hidden {
            return;
        }
        let mut g = self.bst();
        let ino = g.known.remove(&(a.0, a.1.to_string()));
        g.known.remove(&(b.0, b.1.to_string()));
        if let Some(i) = ino {
            g.know(b.0, b.1, i);
        }
    }
    pub(crate) fn plain_released(&self, ctx: &Context, ino: u64) {
        let orphan = {
            let mut g = self.bst();
            let last = match g.opens.get_mut(&ino) {
                Some(c) if *c > 1 => {
                    *c -= 1;
                    false
                }
                Some(_) => {
                    g.opens.remove(&ino);
                    true
                }
                None => false,
            };
            if last && g.unused(ino) {
                take_orphan(&mut g, ino)
            } else {
                None
            }
        };
        if let Some((parent, hidden)) = orphan {
            let req = pb::NameReq {
                ctx: self.ctx(ctx),
                parent,
                name: hidden.clone(),
            };
            if let Err(e) = self.del_hidden(req, &hidden) {
                if e.raw_os_error() != Some(libc::ENOENT) {
                    super::swallow("hidden-unlink", &e);
                }
            }
        }
    }
    fn del_hidden(&self, req: pb::NameReq, hidden: &str) -> io::Result<()> {
        // the caller counted this delete when it took the orphan (under the lock), so a concurrent rmdir never sees a gap
        let r = self.del_hidden_inner(req, hidden);
        HIDDEN_INFLIGHT.fetch_sub(1, Ordering::SeqCst);
        r
    }
    fn del_hidden_inner(&self, req: pb::NameReq, hidden: &str) -> io::Result<()> {
        super::pidlog(&format!("HIDDEN-DELETE parent={} {hidden}", req.parent));
        if hidden.starts_with(&format!("{HIDDEN}d")) {
            self.call("rmdir", |mut c| {
                let req = req.clone();
                async move { c.rmdir(req).await }
            })
            .map(|_| ())
        } else {
            self.call("unlink", |mut c| {
                let req = req.clone();
                async move { c.unlink(req).await }
            })
            .map(|_| ())
        }
    }
    /// rmdir of a directory that is in use (the kernel holds it: cwd of a process, cached dentry, open dir): the server frees the
    /// inode at once and every later getattr/readdir/lookup in it is ENOENT for the holder. Check emptiness (hidden names do not
    /// count), park the directory under a hidden name, remove it at forget. Ok(true) = done.
    pub(crate) fn protect_rmdir(&self, ctx: &Context, parent: u64, name: &str) -> io::Result<bool> {
        if !self.bat.cfg.hidden || !self.bat.cfg.hidden_dirs {
            return Ok(false);
        }
        let ino = {
            let g = self.bst();
            match g.known.get(&(parent, name.to_string())).copied() {
                Some(i) if g.is_open(i) => i,
                _ => return Ok(false),
            }
        };
        let mut cookie = String::new();
        loop {
            let req = pb::ReadDirReq {
                ctx: self.ctx(ctx),
                ino,
                cookie: cookie.clone(),
                limit: 1000,
                plus: false,
            };
            let r = match self.call("read_dir", |mut c| {
                let req = req.clone();
                async move { c.read_dir(req).await }
            }) {
                Ok(r) => r,
                Err(e) if e.raw_os_error() == Some(libc::ENOENT) || e.raw_os_error() == Some(libc::ENOTDIR) => {
                    return Ok(false);
                }
                Err(e) => return Err(e),
            };
            if r.entries.iter().any(|e| !e.name.starts_with(HIDDEN)) {
                return Err(eio(libc::ENOTEMPTY));
            }
            if let Some(l) = r.entries.last() {
                cookie = l.name.clone();
            }
            if r.eof || r.entries.is_empty() {
                break;
            }
        }
        let hidden = hidden_dir_name(ino);
        let req = pb::RenameReq {
            ctx: self.ctx(ctx),
            old_parent: parent,
            old_name: name.to_string(),
            new_parent: parent,
            new_name: hidden.clone(),
            flags: 0,
        };
        match self.call("rename", |mut c| {
            let req = req.clone();
            async move { c.rename(req).await }
        }) {
            Ok(_) => {
                let mut g = self.bst();
                g.orphans.insert(ino, (parent, hidden));
                g.known.remove(&(parent, name.to_string()));
                Ok(true)
            }
            Err(e) if e.raw_os_error() == Some(libc::ENOENT) => Ok(false),
            Err(e) => Err(e),
        }
    }
    /// rmdir came back ENOTEMPTY: hidden names parked in this directory (files unlinked while the kernel still referenced them,
    /// not open) are ours, not the user's. Delete those now and tell the caller to retry. Ok(false) = nothing to clean.
    pub(crate) fn plain_rmdir_clean(
        &self,
        ctx: &Context,
        parent: u64,
        name: &str,
        snap: (usize, usize),
    ) -> io::Result<bool> {
        if !self.bat.cfg.hidden {
            return Ok(false);
        }
        // the directory may never have been looked up (created by mkdir): ask the server for its inode
        let known = {
            let g = self.bst();
            g.known.get(&(parent, name.to_string())).copied()
        };
        let dir = match known {
            Some(d) => d,
            None => {
                let req = pb::LookupReq {
                    ctx: self.ctx(ctx),
                    parent,
                    name: name.to_string(),
                };
                match self.call("lookup", |mut c| {
                    let req = req.clone();
                    async move { c.lookup(req).await }
                }) {
                    Ok(e) => e.ino,
                    Err(_) => return Ok(false),
                }
            }
        };
        let victims: Vec<(u64, String)> = {
            let mut g = self.bst();
            let inos: Vec<u64> = g
                .orphans
                .iter()
                .filter(|(i, (p, h))| *p == dir && !h.starts_with(&format!("{HIDDEN}d")) && !g.opens.contains_key(i))
                .map(|(i, _)| *i)
                .collect();
            inos.into_iter()
                .filter_map(|i| take_orphan(&mut g, i).map(|(_, h)| (dir, h)))
                .collect()
        };
        {
            let g = self.bst();
            trace(format_args!(
                "RMDIR-CLEAN {name} dir={dir} victims={} orphans_in_dir={:?} inflight={}",
                victims.len(),
                g.orphans
                    .iter()
                    .filter(|(_, (p, _))| *p == dir)
                    .map(|(i, (_, h))| (*i, h.clone(), g.opens.get(i).copied()))
                    .collect::<Vec<_>>(),
                HIDDEN_INFLIGHT.load(Ordering::SeqCst)
            ));
        }
        if victims.is_empty() {
            // a FORGET on another worker may be deleting the last hidden name right now: wait for it (bounded), then let the caller retry
            let t = std::time::Instant::now();
            if snap.1 == 0 && HIDDEN_SEQ.load(Ordering::SeqCst) == snap.0 && HIDDEN_INFLIGHT.load(Ordering::SeqCst) == 0
            {
                return Ok(false);
            } // no hidden delete started or running since before the rmdir
            while HIDDEN_INFLIGHT.load(Ordering::SeqCst) > 0 && t.elapsed() < std::time::Duration::from_secs(3) {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            return Ok(true);
        }
        for (dir, hidden) in victims {
            let req = pb::NameReq {
                ctx: self.ctx(ctx),
                parent: dir,
                name: hidden.clone(),
            };
            if let Err(e) = self.del_hidden(req, &hidden) {
                if e.raw_os_error() != Some(libc::ENOENT) {
                    super::swallow("hidden-unlink-rmdir", &e);
                }
            }
        }
        Ok(true)
    }
    pub(crate) fn plain_ref(&self, ino: u64) {
        if self.bat.cfg.hidden {
            self.bst().ref_inc(ino);
        }
    }
    pub(crate) fn plain_forgot(&self, ctx: &Context, ino: u64, n: u64) {
        let orphan = {
            let mut g = self.bst();
            let gone = match g.refs.get_mut(&ino) {
                Some(c) if *c > n => {
                    *c -= n;
                    false
                }
                Some(_) => {
                    g.refs.remove(&ino);
                    true
                }
                None => false,
            };
            if gone && g.unused(ino) {
                take_orphan(&mut g, ino)
            } else {
                None
            }
        };
        if let Some((parent, hidden)) = orphan {
            trace(format_args!("FORGET ino={ino} -> delete hidden"));
            let req = pb::NameReq {
                ctx: self.ctx(ctx),
                parent,
                name: hidden.clone(),
            };
            if let Err(e) = self.del_hidden(req, &hidden) {
                if e.raw_os_error() != Some(libc::ENOENT) {
                    super::swallow("hidden-unlink", &e);
                }
            }
        }
    }
    pub(crate) fn forgot(&self, ino: u64, n: u64) {
        if !self.bat.cfg.hidden {
            return;
        }
        if self.opt.batch {
            self.bat_forgot(ino, n)
        } else {
            self.plain_forgot(&self.root_ctx(), ino, n)
        }
    }
    /// readdirplus handed the kernel an entry
    pub(crate) fn dir_ref(&self, ino: u64) {
        if self.bat.cfg.hidden {
            self.bst().ref_inc(ino);
        }
    }
    pub(crate) fn plain_reap(&self) {
        let all: Vec<(u64, String)> = {
            let mut g = self.bst();
            let v: Vec<(u64, String)> = g.orphans.drain().map(|(_, v)| v).collect();
            HIDDEN_SEQ.fetch_add(v.len(), Ordering::SeqCst);
            HIDDEN_INFLIGHT.fetch_add(v.len(), Ordering::SeqCst);
            v
        };
        for (parent, hidden) in all {
            let req = pb::NameReq {
                ctx: self.ctx(&self.root_ctx()),
                parent,
                name: hidden.clone(),
            };
            if let Err(e) = self.del_hidden(req, &hidden) {
                if e.raw_os_error() != Some(libc::ENOENT) {
                    super::swallow("hidden-unlink", &e);
                }
            }
        }
    }
    pub(crate) fn bat_ttl(&self) -> Duration {
        Duration::from_millis(self.bat.cfg.ttl_ms)
    }
    pub(crate) fn bat_getattr(&self, ctx: &Context, ino: u64) -> io::Result<Option<pb::Attr>> {
        match self.bat_with_base(ctx, ino, false, false)? {
            Some(mut g) => {
                let a = g.attr_of(ino);
                if let Some(a) = &a {
                    g.audit(a, "getattr-ov");
                }
                Ok(a)
            }
            None => Ok(None),
        }
    }
    pub(crate) fn bat_readlink(&self, ino: u64) -> Option<String> {
        let g = self.bat_idle(self.bst());
        g.nodes.get(&ino).and_then(|n| n.symlink.clone())
    }
    /// Does a read of `ino` need the queue flushed first?
    pub(crate) fn bat_dirty(&self, ino: u64) -> bool {
        let g = self.bst();
        g.nodes.get(&ino).is_some_and(|n| n.dirty_data) || g.flushing
    }
    /// diagnostic: sizes of the overlay structures (ents, known names, nodes, reaped, known_at)
    pub(crate) fn bat_sizes(&self) -> (usize, usize, usize, usize, usize) {
        match self.bat.st.try_lock() {
            Ok(g) => (
                g.ents.len(),
                g.known.len(),
                g.nodes.len(),
                g.reaped.len(),
                g.known_at.len(),
            ),
            Err(_) => (usize::MAX, 0, 0, 0, 0),
        }
    }
    pub(crate) fn bat_has_ops(&self, ino: u64) -> bool {
        let g = self.bst();
        g.nodes.get(&ino).is_some_and(|n| !n.ops.is_empty() || n.dirty_data)
    }
    /// Directory listing = server listing (state before the queue) + unflushed entries - tombstones, attrs patched.
    pub(crate) fn bat_readdir(&self, ctx: &Context, ino: u64) -> io::Result<Vec<pb::DirEntry>> {
        Ok(self.bat_readdir_upto(ctx, ino, usize::MAX)?.unwrap_or_default())
    }
    /// The listing of `ino` (the server's entries with the overlay applied), or None when the server's part does not fit in `pages`
    /// ReadDir pages.
    fn bat_readdir_upto(&self, ctx: &Context, ino: u64, pages: usize) -> io::Result<Option<Vec<pb::DirEntry>>> {
        loop {
            let g = self.bat_idle(self.bst());
            let gen = g.flush_gen;
            let local = g.is_local_dir(ino);
            drop(g);
            let mut all = vec![];
            if !local {
                let mut cookie = String::new();
                let mut fetched = 0;
                loop {
                    if fetched == pages {
                        return Ok(None);
                    }
                    fetched += 1;
                    let req = pb::ReadDirReq {
                        ctx: self.ctx(ctx),
                        ino,
                        cookie: cookie.clone(),
                        limit: LIST_PAGE,
                        plus: true,
                    };
                    let r = self.call("read_dir", |mut c| {
                        let req = req.clone();
                        async move { c.read_dir(req).await }
                    })?;
                    if let Some(l) = r.entries.last() {
                        cookie = l.name.clone();
                    }
                    let empty = r.entries.is_empty();
                    all.extend(r.entries);
                    if r.eof || empty {
                        break;
                    }
                }
            }
            let mut g = self.bst();
            if g.flushing || g.flush_gen != gen {
                continue;
            }
            let mut idx: HashMap<String, usize> = HashMap::new();
            let mut out: Vec<Option<pb::DirEntry>> = vec![];
            for mut e in all {
                if e.name.starts_with(HIDDEN) {
                    continue;
                }
                g.know(ino, &e.name, e.ino);
                if let Some(Ent::Tomb) = g.ents.get(&(ino, e.name.clone())) {
                    continue;
                }
                if let Some(a) = e.attr.take() {
                    e.attr = Some(g.patched(a));
                }
                idx.insert(e.name.clone(), out.len());
                out.push(Some(e));
            }
            let mut local_ents: Vec<(&String, u64)> = g
                .ents
                .iter()
                .filter_map(|(k, v)| match v {
                    Ent::Present(i) if k.0 == ino => Some((&k.1, *i)),
                    _ => None,
                })
                .collect();
            local_ents.sort();
            for (name, i) in local_ents {
                let a = match g.attr_of(i) {
                    Some(a) => a,
                    None => continue,
                };
                let de = pb::DirEntry {
                    name: name.clone(),
                    ino: i,
                    kind: dt_of(a.mode),
                    attr: Some(a),
                };
                match idx.get(name) {
                    Some(&k) => out[k] = Some(de),
                    None => {
                        idx.insert(name.clone(), out.len());
                        out.push(Some(de));
                    }
                }
            }
            let hide = self.bat.cfg.hide_tmp_packs;
            return Ok(Some(
                out.into_iter()
                    .flatten()
                    .filter(|e| !(hide && is_tmp_pack(&e.name)))
                    .collect(),
            ));
        }
    }
}

impl GrpcFs {
    /// Counters of the batch layer (tests, logs).
    pub fn batch_stats(&self) -> BatchStats {
        self.core.bat.st.lock().unpoison().stats
    }
    pub fn batch_sizing(&self) -> (f64, usize) {
        self.core.batch_sizing()
    }
}

pub(crate) fn spawn_timer(core: &Arc<Core>) {
    let w = Arc::downgrade(core);
    let tick = Duration::from_millis((core.bat.cfg.timer_ms / 3).clamp(10, 100));
    std::thread::spawn(move || {
        loop {
            std::thread::sleep(tick);
            match w.upgrade() {
                Some(c) => c.bat_timer_tick(),
                None => break,
            }
        }
    });
}

// ---------------------------------------------------------------- plain path (batch option off): Batch slots (create/write coalescing)
/// K independent Batch streams (client_id + sequence) for the PLAIN path (batch option off), so that flushes of different inodes run in parallel and never trip the
/// server's "older than the last applied" check (it keeps one sequence per branch AND client_id). A slot's sequence is advanced after EVERY attempt, also
/// a failed one: after an ambiguous transport failure the batch may have been applied, and reusing its seq for other ops would be answered replayed=true.
pub(crate) struct PlainBatch {
    slots: Vec<Mutex<(String, u64)>>,
    rr: std::sync::atomic::AtomicUsize,
}
impl Default for PlainBatch {
    fn default() -> Self {
        PlainBatch {
            slots: (0..8)
                .map(|i| Mutex::new((format!("{}-p{i}", random_client_id()), 0)))
                .collect(),
            rr: Default::default(),
        }
    }
}
impl Core {
    /// Send `ops` as ONE atomic Batch (one server transaction). Ok(results, one per op; EMPTY if the server answered replayed).
    pub(crate) fn plain_batch(&self, ops: &[pb::BatchOp]) -> io::Result<Vec<pb::OpResult>> {
        let n = self.pbatch.slots.len();
        let start = self.pbatch.rr.fetch_add(1, Ordering::Relaxed);
        let mut slot = None;
        let mut slot_idx = start % n;
        for i in 0..n {
            if let Ok(g) = self.pbatch.slots[(start + i) % n].try_lock() {
                slot = Some(g);
                slot_idx = (start + i) % n;
                break;
            }
        }
        let mut g = match slot {
            Some(g) => g,
            None => self.pbatch.slots[start % n].lock().unpoison(),
        };
        let cid = g.0.clone();
        let mut seq = g.1 + 1;
        let mut out: Result<Vec<pb::OpResult>, (i32, Option<usize>, String)> =
            Err((libc::EIO, None, "not sent".into()));
        for _ in 0..4 {
            out = self.plain_batch_send(&cid, seq, ops, slot_idx);
            match &out {
                Err((_, _, msg)) if msg.contains("older than the last applied") => {
                    let last = msg
                        .split("last applied ")
                        .nth(1)
                        .and_then(|r| r.split(|c: char| !c.is_ascii_digit()).next())
                        .and_then(|d| d.parse::<u64>().ok());
                    match last {
                        Some(l) if l >= seq => {
                            seq = l + 1;
                            continue;
                        }
                        _ => break,
                    }
                }
                _ => break,
            }
        }
        g.1 = seq;
        match out {
            Ok(r) => Ok(r),
            Err((errno, failed_op, msg)) => {
                if errno != libc::ENOENT {
                    eprintln!(
                        "bloom: plain batch seq={seq} FAILED errno={errno} x-failed-op={failed_op:?} ({} ops: {}): {msg}",
                        ops.len(),
                        self.ops_files(ops)
                    );
                }
                Err(eio(errno))
            }
        }
    }
    fn plain_batch_send(
        &self,
        cid: &str,
        seq: u64,
        ops: &[pb::BatchOp],
        slot_idx: usize,
    ) -> Result<Vec<pb::OpResult>, (i32, Option<usize>, String)> {
        let req = pb::BatchReq {
            ctx: self.ctx(&self.root_ctx()),
            batch_seq: seq,
            fence: 0,
            ops: ops.to_vec(),
            client_id: cid.to_string(),
        };
        self.rpcs.fetch_add(1, Ordering::Relaxed);
        let t0 = Instant::now();
        let mut rs = Resend::new(&self.bat.cfg);
        loop {
            let mut cli = self.cli_slot(slot_idx);
            match self.handle.block_on(cli.batch(req.clone())) {
                Ok(r) => {
                    self.vt.learn(r.metadata());
                    self.rec_stat("batch", t0);
                    return Ok(r.into_inner().results);
                }
                Err(s) => {
                    let retry = (matches!(s.code(), tonic::Code::Unavailable | tonic::Code::Unknown)
                        && s.metadata().get("x-errno").is_none())
                        || s.metadata().get("x-retryable").is_some_and(|v| v.as_bytes() == b"1");
                    if retry && self.resend_wait(&mut rs, "plain batch", seq, ops.len(), &s.code()) {
                        trace(format_args!("PLAIN-BATCH seq={seq} retry {}: {s:?}", rs.attempt));
                        continue;
                    }
                    self.rec_stat("batch", t0);
                    let failed_op = s
                        .metadata()
                        .get("x-failed-op")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| v.parse::<usize>().ok());
                    let errno = if s.code() == tonic::Code::Unimplemented {
                        libc::ENOSYS
                    } else if s.metadata().get("x-errno").is_some() {
                        errno_of(&s)
                    } else {
                        libc::EIO
                    };
                    return Err((errno, failed_op, format!("{} {}", s.code(), s.message())));
                }
            }
        }
    }
}

/// who forces Batch flushes: (caller file:line, barrier?) -> (flushes that sent something, ops in them); printed in the bloom: STAT line
static FLUSH_WHY: Mutex<Vec<(String, bool, u64, u64)>> = Mutex::new(Vec::new());
fn flush_note(loc: &std::panic::Location<'static>, barrier: bool, ops: usize) {
    let key = format!("{}:{}", loc.file().rsplit('/').next().unwrap_or("?"), loc.line());
    let mut g = FLUSH_WHY.lock().unpoison();
    match g.iter_mut().find(|x| x.0 == key && x.1 == barrier) {
        Some(x) => {
            x.2 += 1;
            x.3 += ops as u64;
        }
        None => g.push((key, barrier, 1, ops as u64)),
    }
}
pub fn flush_why_summary() -> String {
    let g = FLUSH_WHY.lock().unpoison();
    let mut v: Vec<_> = g.iter().collect();
    v.sort_by_key(|x| std::cmp::Reverse(x.2));
    v.iter()
        .take(8)
        .map(|(k, b, n, o)| format!("{k}{}={n}/{o}ops", if *b { "!" } else { "" }))
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod split_tests {
    use super::*;
    fn ren(op: u64, on: &str, np: u64, nn: &str) -> pb::BatchOp {
        pb::BatchOp {
            op: Some(BOp::Rename(pb::RenameOp {
                old_parent: op,
                old_name: on.into(),
                new_parent: np,
                new_name: nn.into(),
                flags: 0,
            })),
        }
    }
    fn unl(n: &str) -> pb::BatchOp {
        pb::BatchOp {
            op: Some(BOp::Unlink(pb::NameOp {
                parent: 1,
                name: n.into(),
            })),
        }
    }
    #[test]
    fn a_rename_over_pair_is_never_cut() {
        let hid = format!("{HIDDEN}9");
        // 0 u 1 u 2 [3: dest -> hidden, 4: src -> dest] 5 u 6 u
        let ops = vec![
            unl("a"),
            unl("b"),
            unl("c"),
            ren(1, "x", 1, &hid),
            ren(1, "y", 1, "x"),
            unl("d"),
            unl("e"),
        ];
        for want in 1..ops.len() {
            let c = cut_point(&ops, want);
            assert!(c >= 1 && c <= ops.len());
            assert_ne!(c, 4, "want {want}: cut between the two renames");
        }
        assert_eq!(cut_point(&ops, 4), 3, "moves to the start of the pair");
        // a batch that is only the pair cannot be cut
        assert_eq!(cut_point(&ops[3..5], 1), 2);
    }
}
