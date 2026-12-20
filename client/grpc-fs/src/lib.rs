//! FileSystem backed by the bloom-fs gRPC service (tonic client, sync facade over a tokio runtime).
//! Names are bytes in the kernel and UTF-8 on the wire (`enc_bytes`); readdir fetches a whole directory at opendir.
//! The options (`Opt`, `--opt`) choose the write path: plain RPCs, write-behind, the Batch queue (batch.rs),
//! stream mode (stream.rs) or the block store (blocks.rs); xattrs and locks are opt-in.
pub mod pb {
    tonic::include_proto!("bloomfs.v1");
}
#[cfg(feature = "fuse")]
pub mod adapter_fuse;
pub mod fsapi;
#[cfg(feature = "fuse")]
pub use adapter_fuse::FuseFs;
pub mod batch;
pub mod blocks;
pub mod direct;
#[cfg(all(feature = "fuse", target_os = "macos", fuse_t))]
pub mod fuset;
#[cfg(all(feature = "fuse", target_os = "macos", not(fuse_t)))]
pub mod macfuse;
#[cfg(feature = "fuse")]
pub mod mount;
pub mod phasetrace;
pub mod prefetch;
pub mod stream;
pub use prefetch::prefetch_summary;
pub mod analyze;
mod locks;
mod poison;
use crate::fsapi::LockRange;
use crate::fsapi::*;
use crate::fsapi::{FsOptions, OpenOptions, SetattrValid};
use crate::poison::Unpoison;
pub use batch::{BatchCfg, BatchStats};
use pb::bloom_fs_client::BloomFsClient;
use std::collections::HashMap;
use std::ffi::CStr;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tonic::metadata::MetadataValue;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};
use tonic::{Request, Status};

#[derive(Clone)]
pub struct Config {
    pub endpoint: String, // https://host:443
    pub ca_file: Option<String>,
    pub token_file: String,
    pub tls_domain: Option<String>,
    pub volume: String,
    pub session_id: String,
}

/// Version token (BLOOM_VERSION_TOKEN=1, client side only: the server in this repository sends no `x-version`): read-your-writes across several
/// server replicas. ONE per mount per volume = per GrpcFs. `v` = max x-version of every successful volume reply; sent as `x-min-version` on every request
/// once known (a server that supports it never waits or refuses: if its state is older than V it starts a transaction with a fresh read version). ReserveInos DOES teach it (its x-version = the inode-counter bump that covers the numbers it hands out; a Batch on another replica checks its inode numbers against that counter); locks / leases neither teach nor need it.
pub(crate) struct VerTok {
    pub on: bool,
    pub v: std::sync::atomic::AtomicU64,
    pub learned: std::sync::atomic::AtomicU64,
    pub sent: std::sync::atomic::AtomicU64,
    pub bare: std::sync::atomic::AtomicU64,
    pub warned: std::sync::atomic::AtomicBool,
}
/// successful volume replies without ANY x-version before the client warns (once per mount) that the server does not support the token
const VT_WARN_AFTER: u64 = 50;
impl VerTok {
    fn new(on: bool) -> VerTok {
        VerTok {
            on,
            v: Default::default(),
            learned: Default::default(),
            sent: Default::default(),
            bare: Default::default(),
            warned: Default::default(),
        }
    }
    /// a SUCCESSFUL volume reply: raise the token to its x-version (failed replies never come here)
    pub(crate) fn learn(&self, md: &tonic::metadata::MetadataMap) {
        if !self.on {
            return;
        }
        if let Some(v) = md
            .get("x-version")
            .and_then(|x| x.to_str().ok())
            .and_then(|x| x.trim().parse::<u64>().ok())
        {
            self.v.fetch_max(v, Ordering::SeqCst);
            self.learned.fetch_add(1, Ordering::Relaxed);
        } else if self.learned.load(Ordering::Relaxed) == 0
            && self.bare.fetch_add(1, Ordering::Relaxed) + 1 >= VT_WARN_AFTER
            && !self.warned.swap(true, Ordering::Relaxed)
        {
            eprintln!(
                "bloom: BLOOM_VERSION_TOKEN=1 but the server sends no x-version: no read-your-writes protection across server replicas (the server does not support the version token)"
            );
        }
    }
}
#[derive(Clone)]
struct Auth(MetadataValue<tonic::metadata::Ascii>, Arc<VerTok>);
impl tonic::service::Interceptor for Auth {
    fn call(&mut self, mut r: Request<()>) -> Result<Request<()>, Status> {
        r.metadata_mut().insert("authorization", self.0.clone());
        if rpc_trace_on() {
            // diagnostic only (BLOOM_RPC_TRACE=1): one id per RPC attempt, <mount>-<seq>, sent as x-bloom-trace and logged with the FUSE op in progress on this thread
            let seq = TR_SEQ.fetch_add(1, Ordering::Relaxed) + 1;
            TR_LAST.with(|c| c.set(seq));
            let id = format!("{}-{}", tr_mount(), seq);
            if let Ok(m) = id.parse() {
                r.metadata_mut().insert("x-bloom-trace", m);
            }
            let m = r
                .extensions()
                .get::<tonic::GrpcMethod>()
                .map(|g| g.method())
                .unwrap_or("?");
            let (op, d) = cur_desc();
            tr_line(&format!(
                "RPC tr={id} rpc={m} op={op} th={} {d}",
                std::thread::current().name().unwrap_or("t")
            ));
        }
        if self.1.on {
            let v = self.1.v.load(Ordering::SeqCst);
            if v > 0 {
                if let Ok(m) = v.to_string().parse() {
                    r.metadata_mut().insert("x-min-version", m);
                    self.1.sent.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        Ok(r)
    }
}
type Client = BloomFsClient<InterceptedService<Channel, Auth>>;

/// xattr cache of one inode: values (also NEGATIVE: the name is known to be absent) and the full name list, each with the time it was learned.
#[derive(Default)]
struct XCache {
    vals: HashMap<String, (Instant, Option<Vec<u8>>)>,
    list: Option<(Instant, Vec<String>)>,
}
enum XHit {
    Value(Vec<u8>),
    Absent,
    Unknown,
}
/// `BLOOM_VERBOSE=1`: the routine diagnostics of a mount (options, object-store mode, end-of-mount summaries) go to stderr. Off by default, so a background mount
/// keeps the terminal it was started from quiet; refusals, errors and undelivered data are always printed.
pub fn verbose() -> bool {
    static V: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *V.get_or_init(|| std::env::var("BLOOM_VERBOSE").is_ok_and(|v| v == "1"))
}
/// Client-side RPC reduction options (BLOOM_OPT=attr,setattr,write,neg or "all"). All assume ONE writer per branch.
#[derive(Clone, Copy, Default, Debug)]
pub struct Opt {
    pub attr: bool,
    pub setattr: bool,
    pub write: bool,
    pub neg: bool,
    pub batch: bool,
    pub locks: bool,
    pub own_attr: bool,
    pub stream: bool,
    pub readahead: bool,
    pub xattr: bool,
    pub blocks: bool,
    pub blocks_strict: bool,
    pub chunks: bool,
}
impl Opt {
    pub fn from_env() -> Opt {
        Opt::parse(&std::env::var("BLOOM_OPT").unwrap_or_default())
    }
    /// "attr,setattr,write,neg,batch,locks" or "all"; own_attr / write-behind come from their env switches
    pub fn parse(v: &str) -> Opt {
        let has = |k: &str| v == "all" || v.split(',').any(|x| x == k);
        Opt {
            attr: has("attr"),
            setattr: has("setattr") || has("write") || std::env::var("BLOOM_WRITE_BEHIND").is_ok_and(|v| v == "1"),
            write: has("write") || std::env::var("BLOOM_WRITE_BEHIND").is_ok_and(|v| v == "1"),
            neg: has("neg"),
            batch: has("batch"),
            locks: v.split(',').any(|x| x == "locks"),
            own_attr: std::env::var("BLOOM_OWN_ATTR").is_ok_and(|v| v == "1"),
            stream: v.split(',').any(|x| x == "stream"),
            readahead: v.split(',').any(|x| x == "readahead"),
            xattr: v.split(',').any(|x| x == "xattr"),
            chunks: v.split(',').any(|x| x == "chunks"),
            blocks: v.split(',').any(|x| x == "blocks"),
            blocks_strict: v.split(',').any(|x| x == "strict"),
        }
    }
}
#[derive(Clone)]
struct Pend {
    mask: u32,
    mode: u32,
    uid: u32,
    gid: u32,
    atime_ns: i64,
    mtime_ns: i64,
    since: Instant,
}
struct WBuf {
    off: u64,
    data: Vec<u8>,
    since: Instant,
}
#[derive(Default)]
struct Node {
    werr: Option<i32>,
    /* werr was named by an exit flush (each file is named once per process) */ werr_said: bool,
    own_until: Option<Instant>,
    local_epoch: u64,
    inflight: u32,
    flush_lock: Arc<Mutex<()>>,
    attr: Option<(pb::Attr, Instant)>,
    pend: Option<Pend>,
    wbuf: Option<WBuf>,
    names: Option<HashMap<String, u64>>,
}

fn ctime_trace() -> bool {
    static D: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *D.get_or_init(|| std::env::var_os("BLOOM_CTIME_TRACE").is_some())
}
/// endpoint and token of this mount, kept for the rename probe (a fresh connection that carries no version token)
static PROBE_EP: std::sync::OnceLock<(Endpoint, String)> = std::sync::OnceLock::new();
/// the first plain Rename the server answers ENOENT for (the source is a name this mount believes exists): look the source and the destination up and list the source directory at +0/+100/+500/+2000/+5000 ms, over the normal connection and over a fresh one, to tell LAG (the name appears after k ms) from LOSS (it never does). Names and counts only.
fn spawn_rename_probe(
    core: Arc<Core>,
    ctx: Context,
    od: u64,
    o: String,
    nd: u64,
    nw: String,
    diag: String,
    info: String,
) {
    static N: AtomicU64 = AtomicU64::new(0);
    if N.fetch_add(1, Ordering::SeqCst) >= 3 {
        return;
    }
    let _ = std::thread::Builder::new()
        .name("bloom-rename-probe".into())
        .spawn(move || {
            let t0 = Instant::now();
            let fresh: Option<Client> = PROBE_EP.get().and_then(|(ep, tok)| {
                let ch = core.handle.block_on(ep.connect()).ok()?;
                Some(
                    BloomFsClient::with_interceptor(
                        ch,
                        Auth(format!("Bearer {tok}").parse().ok()?, Arc::new(VerTok::new(false))),
                    )
                    .max_decoding_message_size(8 << 20),
                )
            });
            eprintln!(
                "bloom: PROBE start src={od}/{o} dst={nd}/{nw} ({diag}; {info}) fresh_connection={}",
                fresh.is_some()
            );
            let look = |cli: &mut Client, parent: u64, name: &str| -> String {
                let req = pb::LookupReq {
                    ctx: core.ctx(&ctx),
                    parent,
                    name: name.to_string(),
                };
                match core.handle.block_on(cli.lookup(req)) {
                    Ok(r) => {
                        let e = r.into_inner();
                        format!("found(ino={} size={})", e.ino, e.attr.as_ref().map_or(0, |a| a.size))
                    }
                    Err(s) => format!("not-found({:?})", s.code()),
                }
            };
            let list = |cli: &mut Client, dir: u64, name: &str| -> String {
                let req = pb::ReadDirReq {
                    ctx: core.ctx(&ctx),
                    ino: dir,
                    cookie: String::new(),
                    limit: 8192,
                    plus: false,
                };
                match core.handle.block_on(cli.read_dir(req)) {
                    Ok(r) => {
                        let r = r.into_inner();
                        format!(
                            "{} entries, eof={}, has_name={}",
                            r.entries.len(),
                            r.eof,
                            r.entries.iter().any(|e| e.name == name)
                        )
                    }
                    Err(s) => format!("error({:?})", s.code()),
                }
            };
            for ms in [0u64, 100, 500, 2000, 5000] {
                let el = t0.elapsed().as_millis() as u64;
                if ms > el {
                    std::thread::sleep(Duration::from_millis(ms - el));
                }
                let mut a = core.cli_slot(0);
                eprintln!(
                    "bloom: PROBE +{ms}ms normal_conn: src {} | dst {} | src_dir {}",
                    look(&mut a, od, &o),
                    look(&mut a, nd, &nw),
                    list(&mut a, od, &o)
                );
                if let Some(mut b) = fresh.clone() {
                    eprintln!(
                        "bloom: PROBE +{ms}ms fresh_conn:  src {} | dst {} | src_dir {}",
                        look(&mut b, od, &o),
                        look(&mut b, nd, &nw),
                        list(&mut b, od, &o)
                    );
                }
            }
        });
}

/// the core of every file system served by this process (a process may serve several): all are flushed when the process exits
static EXIT_CORES: Mutex<Vec<Arc<Core>>> = Mutex::new(Vec::new());
static EXIT_HOOK: std::sync::Once = std::sync::Once::new();
/// the EXIT flush of every file system of this process (what the atexit hook, destroy, a signal and the end of `bloom mount` do): deliver everything
/// buffered, then remove the hidden names of files unlinked while still open (nothing can have them open any more). Public for tests.
pub fn flush_all_devices() -> bool {
    let cores: Vec<Arc<Core>> = EXIT_CORES.lock().map(|g| g.clone()).unwrap_or_default();
    let mut ok = true;
    for c in cores {
        ok &= c.flush_all();
    }
    ok
}
/// the flush of a LIVE mount (`bloom flush DIR`, `bloom tag --flush DIR`, `bloom umount` before it detaches: the control socket's `flush`): deliver what
/// every file system of this process buffers (stream blocks and packs, write buffers, the Batch queue, deferred attributes) and nothing else. A file
/// unlinked while still open keeps its hidden name: its last close (or the exit flush) removes it. false = something is not stored (the lines name the files).
pub fn deliver_all_devices() -> bool {
    let cores: Vec<Arc<Core>> = EXIT_CORES.lock().map(|g| g.clone()).unwrap_or_default();
    let mut ok = true;
    for c in cores {
        ok &= c.deliver_all();
    }
    ok
}
/// set by `final_flush_all_devices`: the process has done (and reported) its last flush, the atexit hook does not flush (nor report) again
static FINAL_FLUSH_DONE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
/// the LAST flush of the process (the end of `bloom mount`, after its sessions ended): the caller reports the result once; the atexit hook then skips its own flush
pub fn final_flush_all_devices() -> bool {
    let ok = flush_all_devices();
    FINAL_FLUSH_DONE.store(true, Ordering::SeqCst);
    ok
}
/// what every file system of this process still buffers: (bytes, items). Cheap (no RPC, no flush): stream and pack bytes, uploads and commits
/// in flight, the write buffer and deferred attributes of each inode, the Batch queue (and a batch being sent), and files the server refused
/// or whose write-behind flush failed (not stored: a flush answers failed). (0, 0) = a flush would send nothing and succeed. The hidden names of
/// files unlinked while open are not counted: they hold no undelivered data and only their last close (or the exit) removes them.
pub fn pending_all_devices() -> (u64, u64) {
    let cores: Vec<Arc<Core>> = EXIT_CORES.lock().map(|g| g.clone()).unwrap_or_default();
    cores
        .iter()
        .map(|c| c.pending())
        .fold((0, 0), |a, b| (a.0 + b.0, a.1 + b.1))
}
/// stream block mode counters of every registered file system (printed by `bloom mount` at the end; empty when the mode is off)
pub fn stream_summary_devices() -> String {
    let cores: Vec<Arc<Core>> = EXIT_CORES.lock().map(|g| g.clone()).unwrap_or_default();
    cores
        .iter()
        .filter(|c| c.stream.on_cfg())
        .map(|c| c.stream.summary())
        .collect::<Vec<_>>()
        .join(" | ")
}
extern "C" fn flush_all_at_exit() {
    // `bloom mount` did its final flush and reported it (its exit status is 75 if it failed): nothing more to send, nothing to print twice
    if FINAL_FLUSH_DONE.load(Ordering::SeqCst) {
        pidlog_dump();
        wrtrace_dump();
        return;
    }
    let cores: Vec<Arc<Core>> = EXIT_CORES.lock().map(|g| g.clone()).unwrap_or_default();
    let mut ok = true;
    for c in cores {
        ok &= c.flush_all();
    }
    pidlog_dump();
    wrtrace_dump();
    if !ok {
        eprintln!("bloom: {UNDELIVERED_EXIT}");
        unsafe { libc::_exit(75) }
    }
}
/// the ONE line a process prints when it ends with data it could not store (exit status 75)
pub(crate) const UNDELIVERED_EXIT: &str = "EXIT WITH UNDELIVERED DATA: buffered operations could not be sent to the server (the lines above name the files); exiting with status 75";
fn wrtrace_dump() {
    if wrtrace_on() {
        for (a, b, t, i, o, l, _) in WRTRACE.lock().unpoison().drain(..) {
            eprintln!(
                "WRTRACE start={a} end={b} dur={} thread={t} ino={i} off={o} len={l}",
                b - a
            );
        }
    }
}

/// per-inode sequential read-ahead buffer (client side, independent of the kernel's window): one RPC serves several 128 KiB kernel requests
struct RaBuf {
    next: u64,
    start: u64,
    data: Vec<u8>,
    eof: bool,
    since: Instant,
}
struct Core {
    kp_clean: Mutex<HashMap<u64, Instant>>, // inodes seen WITHOUT setuid/setgid at that instant: a kill_priv write of a non-root writer costs no GetAttr for 1 s
    xcache: Mutex<HashMap<u64, XCache>>,    // per-inode xattr cache with negative entries (opt `xattr`)
    xgen: AtomicU64, // bumped by every own xattr change under the cache lock: an answer that was requested BEFORE the change must not be stored after it (4 FUSE workers)
    xns_off: Mutex<HashMap<String, Instant>>, // xattr namespaces the server answered ENOTSUP for (security., system., ...): answered locally for 60 s
    ra: Mutex<HashMap<u64, RaBuf>>,
    ra_kb: usize,
    coh: Coh,
    handle: tokio::runtime::Handle,
    clis: Vec<Client>, // the channel pool (BLOOM_CHANNELS): [0] carries locks, the lease and the Batch stream of the batch option (batch.rs)
    rr: std::sync::atomic::AtomicUsize,
    cfg: Config,
    opt: Opt,
    rpcs: AtomicU64,
    stats: Arc<Mutex<HashMap<&'static str, (u64, f64)>>>,
    nodes: Mutex<HashMap<u64, Node>>,
    epoch: AtomicU64,
    batch_unsupported: std::sync::atomic::AtomicBool,
    pbatch: batch::PlainBatch,
    vt: Arc<VerTok>,
    locks: Option<locks::LockState>,
    bat: batch::Batcher,
    stream: stream::Mgr,
    pf: prefetch::Mgr,
    /// the last known path of the inodes this mount handed to the kernel: names the file in the lines that say it was not stored
    paths: Mutex<PathMap>,
}

/// ino -> (parent, name) of the names seen by lookup / create / mkdir / symlink / mknod / link / readdirplus, moved by rename: the path of a
/// file is rebuilt from its parents (a renamed directory moves its whole subtree). (parent, hash of name) -> ino finds the inode a rename moves.
/// Bounded: both maps are dropped past PATHS_MAX entries (the next lookups fill them again); a path that is not known prints as `ino=N`.
#[derive(Default)]
pub(crate) struct PathMap {
    by_ino: HashMap<u64, (u64, Box<str>)>,
    by_name: HashMap<(u64, u64), u64>,
}
const PATHS_MAX: usize = 200_000;
fn name_hash(s: &str) -> u64 {
    let mut h = 0xcbf29ce484222325u64;
    for b in s.bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}
impl PathMap {
    pub(crate) fn note(&mut self, parent: u64, name: &str, ino: u64) {
        if ino <= 1 || name.is_empty() || name == "." || name == ".." {
            return;
        }
        if self.by_ino.get(&ino).is_some_and(|(p, n)| *p == parent && &**n == name) {
            return;
        } // the common case: a name seen again
        if self.by_ino.len() >= PATHS_MAX {
            self.by_ino.clear();
            self.by_name.clear();
        }
        self.by_ino.insert(ino, (parent, name.into()));
        self.by_name.insert((parent, name_hash(name)), ino);
    }
    /// rename (od, o) -> (nd, nw); EXCHANGE (flag 2) swaps the two names
    pub(crate) fn renamed(&mut self, od: u64, o: &str, nd: u64, nw: &str, flags: u32) {
        let find = |m: &PathMap, p: u64, n: &str| {
            m.by_name
                .get(&(p, name_hash(n)))
                .copied()
                .filter(|i| m.by_ino.get(i).is_some_and(|(pp, nn)| *pp == p && &**nn == n))
        };
        let (src, dst) = (find(self, od, o), find(self, nd, nw));
        self.by_name.remove(&(od, name_hash(o)));
        if let Some(i) = src {
            self.note(nd, nw, i);
        }
        if flags & 2 != 0 {
            if let Some(i) = dst {
                self.note(od, o, i);
            }
        }
    }
    /// "/dir/file" from the root (inode 1); a chain that breaks (a parent not seen since the map was dropped) starts with `<dir ino=N>`
    pub(crate) fn path(&self, ino: u64) -> Option<String> {
        let mut parts: Vec<&str> = Vec::new();
        let mut cur = ino;
        while cur != 1 {
            match self.by_ino.get(&cur) {
                Some((p, n)) if parts.len() < 4096 => {
                    parts.push(n);
                    cur = *p;
                }
                _ => {
                    if parts.is_empty() {
                        return None;
                    }
                    parts.reverse();
                    return Some(format!("<dir ino={cur}>/{}", parts.join("/")));
                }
            }
        }
        parts.reverse();
        Some(format!("/{}", parts.join("/")))
    }
}

pub struct GrpcFs {
    /// keeps the runtime of the mount's RPCs alive
    _rt: tokio::runtime::Runtime,
    core: Arc<Core>,
    dirs: Mutex<HashMap<u64, Arc<Vec<pb::DirEntry>>>>,
    next_dh: AtomicU64,
}

/// Errors that are NOT propagated to the application (kernel ignores the reply, background path, deliberate ENOENT ignore). Counted and
/// printed at destroy so a silent loss cannot hide.
static SWALLOWED: Mutex<Vec<(&'static str, u64)>> = Mutex::new(Vec::new());
pub(crate) fn swallow(what: &'static str, e: &dyn std::fmt::Display) {
    let mut g = SWALLOWED.lock().unpoison();
    match g.iter_mut().find(|x| x.0 == what) {
        Some(x) => x.1 += 1,
        None => g.push((what, 1)),
    }
    if g.iter().find(|x| x.0 == what).map_or(0, |x| x.1) <= 20 {
        eprintln!("bloom: SWALLOWED {what}: {e}");
    }
}
pub fn swallowed_summary() -> String {
    SWALLOWED
        .lock()
        .unpoison()
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join(" ")
}
/// BLOOM_COHERENT (coherence between several mounts of one volume; default 0 = normal kernel caching):
///   1 = entry/attr timeouts 0 (every lookup/getattr revalidates on the server), AUTO_INVAL_DATA (the kernel drops cached pages when a
///       revalidated mtime/size changed), no KEEP_CACHE (pages are dropped at every open)
///   2 = as 1, plus FOPEN_DIRECT_IO on regular files (no page cache at all: a long-lived open file sees other mounts' writes; shared
///       writable mmap of such files fails - sqlite's default (no mmap) is fine, git packs are only mapped private/read-only)
///   3 = scoped (the default with `--opt locks`): timeout 0 + direct I/O only for lock-managed / read-write-opened files and SQLite journal names (-journal, -mj), normal TTLs elsewhere
/// Per-file-system coherence state (one process may serve several file systems with different options, e.g. one with Batch and one plain with locks).
#[derive(Default)]
pub(crate) struct Coh {
    mode: std::sync::atomic::AtomicU8,
    ttl_override_ms: std::sync::atomic::AtomicI64, // -1 = none
    managed: Mutex<std::collections::HashSet<u64>>,
}
impl Coh {
    /// BLOOM_ATTR_TTL_MS=N (private single-writer branch): entry and attribute timeout of the kernel caches in ms instead of 1000. Own namespace operations
    /// update the kernel's caches themselves; another writer on the same branch would be seen up to N ms late. Overridden by BLOOM_COHERENT 1/2 (0).
    pub(crate) fn new() -> Coh {
        Coh {
            ttl_override_ms: std::sync::atomic::AtomicI64::new(
                std::env::var("BLOOM_ATTR_TTL_MS")
                    .ok()
                    .and_then(|v| v.parse::<i64>().ok())
                    .filter(|v| *v >= 0)
                    .unwrap_or(-1),
            ),
            ..Default::default()
        }
    }
    pub(crate) fn mode(&self) -> u8 {
        self.mode.load(Ordering::Relaxed)
    }
    pub(crate) fn set(&self, c: u8) {
        self.mode.store(c, Ordering::Relaxed);
        if c < 3 {
            self.ttl_override_ms.store(0, Ordering::Relaxed);
        }
    }
    fn ttl_override(&self) -> i64 {
        self.ttl_override_ms.load(Ordering::Relaxed)
    }
    pub(crate) fn mark_managed(&self, ino: u64) {
        if self.mode() == 3 {
            self.managed.lock().unpoison().insert(ino);
        }
    }
    fn is_managed(&self, ino: u64) -> bool {
        self.mode() == 3 && self.managed.lock().unpoison().contains(&ino)
    }
    fn open_opts_for(&self, ino: u64, flags: u32) -> OpenOptions {
        match self.mode() {
            3 => {
                let rw = (flags as i32 & libc::O_ACCMODE) != libc::O_RDONLY;
                if rw {
                    self.mark_managed(ino);
                }
                if rw || self.is_managed(ino) {
                    OpenOptions::DIRECT_IO
                } else {
                    OpenOptions::KEEP_CACHE
                }
            }
            _ => self.open_opts(),
        }
    }
    fn open_opts(&self) -> OpenOptions {
        match self.mode() {
            0 => OpenOptions::KEEP_CACHE,
            1 => OpenOptions::empty(),
            _ => OpenOptions::DIRECT_IO,
        }
    }
}
fn journal_name(n: &str) -> bool {
    n.ends_with("-journal") || n.contains("-mj")
} // (-wal/-shm: WAL is unsupported across mounts, no freshness needed)
static TRACE_ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
fn tracing_on() -> bool {
    *TRACE_ON.get_or_init(|| std::env::var_os("BLOOM_TRACE").is_some())
}
fn trace(msg: std::fmt::Arguments) {
    if tracing_on() {
        eprintln!("TRACE {msg}");
    }
}
fn errno_of(s: &Status) -> i32 {
    if let Some(v) = s.metadata().get("x-errno") {
        if let Some(n) = v.to_str().ok().and_then(|x| x.parse::<i32>().ok()) {
            return n;
        }
    }
    use tonic::Code::*;
    match s.code() {
        NotFound => libc::ENOENT,
        AlreadyExists => libc::EEXIST,
        PermissionDenied | Unauthenticated => libc::EACCES,
        InvalidArgument => libc::EINVAL,
        Unimplemented => libc::ENOSYS,
        ResourceExhausted => libc::ENOSPC,
        FailedPrecondition => libc::ENOTEMPTY,
        _ => libc::EIO,
    }
}
/// The server's answer to a call on a volume it does not know: NotFound "no such volume" (x-errno 2). Read-only calls, and the calls that never create a volume
/// (merge, administration, a read-only mount), answer it for an unknown name; nothing was created. The bloom CLI reports it the same way for every command (exit 5).
pub fn is_no_such_volume(s: &Status) -> bool {
    s.code() == tonic::Code::NotFound && s.message().contains("no such volume")
}
/// the words every bloom command prints for that answer (after `bloom: ` / `bloom mount: `)
pub fn no_such_volume_msg(volume: &str) -> String {
    format!("no such volume '{volume}'")
}
/// Per-RPC latency: anything over 1 s is logged (with few FUSE worker threads, a slow RPC or a retry backoff stalls the file
/// system operations of every process using the mount), the maximum per RPC type is printed at destroy.
static ART_TRACE: AtomicU64 = AtomicU64::new(0);
static ART_SEEN: Mutex<Option<std::collections::HashSet<String>>> = Mutex::new(None);
fn art_like(nm: &str) -> bool {
    nm.ends_with(".rmeta")
        || nm.ends_with(".rlib")
        || nm.ends_with(".d")
        || nm.contains(".rcgu.o")
        || nm.ends_with(".so")
}
fn art_note(nm: &str) {
    if art_like(nm) {
        let mut g = ART_SEEN.lock().unpoison();
        let h = g.get_or_insert_with(Default::default);
        if h.len() > 50_000 {
            h.clear();
        }
        h.insert(nm.to_string());
    }
}
fn art_seen(nm: &str) -> bool {
    ART_SEEN.lock().unpoison().as_ref().is_some_and(|h| h.contains(nm))
}
static MAXLAT: Mutex<Vec<(&'static str, u128, u32)>> = Mutex::new(Vec::new());
fn note_latency(name: &'static str, d: Duration, attempt: u32) {
    let ms = d.as_millis();
    if tracing_on() {
        eprintln!("TRACE rpc {name} {:.1}ms", d.as_secs_f64() * 1000.0);
    }
    let mut g = MAXLAT.lock().unpoison();
    match g.iter_mut().find(|x| x.0 == name) {
        Some(x) => {
            if ms > x.1 {
                x.1 = ms;
                x.2 = attempt;
            }
        }
        None => g.push((name, ms, attempt)),
    }
    drop(g);
    if ms >= 1000 {
        CUR.with(|c| {
            let c = c.borrow();
            eprintln!(
                "bloom: SLOW rpc={name} {ms} ms (attempt {attempt}) during op={} {}",
                op_label(c.0),
                c.1
            );
        });
    }
}
pub fn latency_summary() -> String {
    MAXLAT
        .lock()
        .unpoison()
        .iter()
        .map(|(k, v, a)| {
            format!(
                "{k}={v}ms{}",
                if *a > 0 {
                    format!("(attempt {a})")
                } else {
                    String::new()
                }
            )
        })
        .collect::<Vec<_>>()
        .join(" ")
}
/// BLOOM_OWN_ATTR=1: after OUR OWN successful mutation (write / create / mkdir / symlink / setattr / entry change in a directory) the next
/// GETATTR(s) of that inode are answered from the attributes we hold (the reply's attrs, size/mtime/nlink advanced locally), for at most 1 s
/// (the kernel attr TTL) and dropped by any server attribute we receive. Plain path only; off with batch/attr/write options and COHERENT=1/2.
pub static OWN_HITS: AtomicU64 = AtomicU64::new(0);
const OWN_WINDOW: Duration = Duration::from_secs(1);

/// x-retryable conflicts seen and retried (printed at destroy)
pub static RETRYABLE_RETRIES: AtomicU64 = AtomicU64::new(0);
/// RPCs between send and reply in `Core::call` right now, and the maximum seen (instrumentation: how many RPCs a mount really has in flight)
pub static INFLIGHT: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
pub static INFLIGHT_MAX: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
/// read-path counters (to explain why reads can cost more than writes): FUSE READ requests and bytes asked, Read RPCs and their total time, and the most RPCs of any kind in flight at once
static READ_REQS: AtomicU64 = AtomicU64::new(0);
static READ_BYTES: AtomicU64 = AtomicU64::new(0);
static READ_RPCS: AtomicU64 = AtomicU64::new(0);
static READ_RPC_US: AtomicU64 = AtomicU64::new(0);
pub fn read_summary() -> String {
    let (r, b, n, us) = (
        READ_REQS.load(Ordering::Relaxed),
        READ_BYTES.load(Ordering::Relaxed),
        READ_RPCS.load(Ordering::Relaxed),
        READ_RPC_US.load(Ordering::Relaxed),
    );
    if r == 0 {
        return String::new();
    }
    format!(
        "fuse_reads={r} avg_request={}KiB read_rpcs={n} avg_rpc={:.1}ms max_rpcs_in_flight={}",
        b / r / 1024,
        if n > 0 { us as f64 / n as f64 / 1000.0 } else { 0.0 },
        INFLIGHT_MAX.load(Ordering::Relaxed)
    )
}
/// Write RPC size histogram (log2 buckets: <=4K, 8K, ... 1M, >1M) and byte total, printed at destroy
static WSZ: [AtomicU64; 10] = [const { AtomicU64::new(0) }; 10];
static WSZ_BYTES: AtomicU64 = AtomicU64::new(0);
fn wsize_note(n: usize) {
    let b = (usize::BITS - (n.max(4096) - 1).leading_zeros())
        .saturating_sub(12)
        .min(9) as usize;
    WSZ[b].fetch_add(1, Ordering::Relaxed);
    WSZ_BYTES.fetch_add(n as u64, Ordering::Relaxed);
}
fn wsize_summary() -> String {
    let names = ["<=4K", "8K", "16K", "32K", "64K", "128K", "256K", "512K", "1M", ">1M"];
    format!(
        "WRITE-RPC-SIZES bytes={} {}",
        WSZ_BYTES.load(Ordering::Relaxed),
        names
            .iter()
            .zip(WSZ.iter())
            .map(|(n, c)| format!("{n}={}", c.load(Ordering::Relaxed)))
            .collect::<Vec<_>>()
            .join(" ")
    )
}
/// RPCs that are safe to repeat after a failed (not committed) attempt: absolute writes/setattrs and reads
/// namespace RPCs: not idempotent, retried on x-retryable only when the server proves `x-outcome: not-applied` (BLOOM_NSOP_RETRY=1)
fn namespace_rpc(name: &str) -> bool {
    matches!(
        name,
        "create" | "mkdir" | "unlink" | "rmdir" | "rename" | "link" | "symlink" | "mknod"
    )
}
fn idempotent_rpc(name: &str) -> bool {
    matches!(
        name,
        "xattr_get"
            | "xattr_list"
            | "xattr_set"
            | "xattr_remove"
            | "write"
            | "write_blocks"
            | "set_attr"
            | "get_attr"
            | "lookup"
            | "read"
            | "read_dir"
            | "readlink"
            | "stat_fs"
            | "resolve_ref"
            | "list_tags"
            | "chunk_store_info"
            | "read_plan"
            | "prepare_upload"
            | "commit_extents"
    )
}
fn ioe_n(rpc: &str, s: Status) -> io::Error {
    let e = errno_of(&s);
    log_err(
        e,
        &format!(
            "rpc={rpc} server: {} {} [x-errno={} x-retryable={} x-outcome={}]",
            s.code(),
            s.message(),
            s.metadata().get("x-errno").and_then(|v| v.to_str().ok()).unwrap_or("-"),
            s.metadata()
                .get("x-retryable")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("-"),
            s.metadata()
                .get("x-outcome")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("-")
        ),
    );
    io::Error::from_raw_os_error(e)
}
/// BLOOM_RPC_TRACE=1 (diagnostic only): every outgoing RPC attempt carries `x-bloom-trace: <mount>-<seq>`; lines `bloom: TR ...` (<= 150 B) go to BLOOM_RPC_TRACE_FILE (a FIFO or a file outside the mount; never a file on the mount itself): RPC (id, method, FUSE op + pid in progress), COMMIT (entries of a CommitBlock), BATCHOPS (ops of a Batch), ATTR (size 0 / patched attribute replies handed to the kernel, with the id of the last RPC of the thread)
static TR_SEQ: AtomicU64 = AtomicU64::new(0);
thread_local! { static TR_LAST: std::cell::Cell<u64> = const { std::cell::Cell::new(0) }; }
pub(crate) fn rpc_trace_on() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("BLOOM_RPC_TRACE").is_some())
}
pub(crate) fn tr_last() -> u64 {
    TR_LAST.with(|c| c.get())
}
pub(crate) fn tr_mount() -> &'static str {
    static M: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    M.get_or_init(|| {
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        format!(
            "{:08x}",
            (n ^ (std::process::id() as u64).wrapping_mul(0x9E3779B97F4A7C15)) as u32
        )
    })
}
static TR_OUT: Mutex<Option<std::fs::File>> = Mutex::new(None);
pub(crate) fn tr_line(s: &str) {
    let Ok(path) = std::env::var("BLOOM_RPC_TRACE_FILE") else {
        return;
    };
    let mut g = TR_OUT.lock().unpoison();
    if g.is_none() {
        *g = std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .ok()
            .or_else(|| std::fs::OpenOptions::new().create(true).append(true).open(&path).ok());
    }
    if let Some(f) = g.as_mut() {
        use std::io::Write;
        let ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0);
        let mut line = format!("bloom: TR t={ms} {s}");
        if line.len() > 150 {
            line.truncate(150);
        }
        line.push('\n');
        let _ = f.write_all(line.as_bytes());
    }
}
pub(crate) fn cur_desc() -> (&'static str, String) {
    CUR.with(|c| {
        let b = c.borrow();
        let mut d = b.1.clone();
        d.truncate(72);
        (b.0, d)
    })
}
thread_local! { static CUR: std::cell::RefCell<(&'static str, String)> = const { std::cell::RefCell::new(("", String::new())) }; }
pub(crate) struct OpGuard(
    &'static str,
    Instant,
    #[allow(dead_code)] // held for its Drop: closes the op's phase-trace span
    Option<phasetrace::Guard>,
);
/// root span of a FUSE op in the phase trace (BLOOM_PHASE_TRACE=1): the thread time of the op by phase below it
fn op_span_name(op: &'static str) -> &'static str {
    match op {
        "unlink" => "op_unlink",
        "rename" => "op_rename",
        "rmdir" => "op_rmdir",
        "lookup" => "op_lookup",
        "read" => "op_read",
        "write" => "op_write",
        "getattr" => "op_getattr",
        "setattr" => "op_setattr",
        "create" => "op_create",
        "mkdir" => "op_mkdir",
        "open" => "op_open",
        "release" => "op_release",
        "flush" => "op_flush",
        "readdirplus" => "op_readdirplus",
        "link" => "op_link",
        _ => "op_other",
    }
}
/// per FUSE op type: (count, total service time ns) - service time = from request entry to reply, i.e. everything the client does for it
static OPTIME: Mutex<Vec<(&'static str, u64, u64)>> = Mutex::new(Vec::new());
pub fn optime_summary() -> String {
    let g = OPTIME.lock().unpoison();
    let tot: u64 = g.iter().map(|x| x.2).sum();
    let mut v: Vec<_> = g.iter().collect();
    v.sort_by_key(|x| std::cmp::Reverse(x.2));
    format!(
        "total={}ms {}",
        tot / 1_000_000,
        v.iter()
            .take(12)
            .map(|(k, n, t)| format!("{k}={n}x{:.1}ms", *t as f64 / *n as f64 / 1e6))
            .collect::<Vec<_>>()
            .join(" ")
    )
}
pub(crate) fn opctx(op: &'static str, ctx: &Context, desc: String) -> OpGuard {
    pidlog(&format!("pid={} uid={} op={op} {desc}", ctx.pid, ctx.uid));
    CUR.with(|c| *c.borrow_mut() = (op, format!("pid={} {desc}", ctx.pid)));
    OpGuard(op, Instant::now(), phasetrace::span(op_span_name(op)))
}
pub(crate) fn cur_op() -> &'static str {
    CUR.with(|c| c.borrow().0)
}
pub(crate) fn opctx_np(op: &'static str, desc: String) -> OpGuard {
    CUR.with(|c| *c.borrow_mut() = (op, desc));
    OpGuard(op, Instant::now(), phasetrace::span(op_span_name(op)))
}
/// BLOOM_PIDLOG=1: every filesystem request attributed to the process that issued it (pid/uid from the FUSE header), kept in
/// a bounded in-memory ring (no I/O on the hot path), dumped at destroy / process exit to BLOOM_PIDLOG_FILE (a path outside the mount) or stderr.
static PIDLOG_ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
static PIDLOG: Mutex<std::collections::VecDeque<String>> = Mutex::new(std::collections::VecDeque::new());
/// BLOOM_WRTRACE=1: (start_ms, end_ms, thread, ino, off, len, phase_ms[rpc]) of every write(), dumped at destroy: shows whether writes to different inodes overlap
pub(crate) static WRTRACE: Mutex<Vec<(u64, u64, String, u64, u64, u32, u64)>> = Mutex::new(Vec::new());
fn wrtrace_on() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("BLOOM_WRTRACE").is_some())
}
static T0: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
pub(crate) fn pidlog_on() -> bool {
    *PIDLOG_ON.get_or_init(|| std::env::var_os("BLOOM_PIDLOG").is_some())
}
pub(crate) fn pidlog(s: &str) {
    if !pidlog_on() {
        return;
    }
    let wall = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let _ = T0.get_or_init(Instant::now);
    let mut g = PIDLOG.lock().unpoison();
    if g.len() >= 400_000 {
        g.pop_front();
    }
    g.push_back(format!("t={wall} {s}"));
}
pub(crate) fn pidlog_dump() {
    if !pidlog_on() {
        return;
    }
    let g = PIDLOG.lock().unpoison();
    match std::env::var("BLOOM_PIDLOG_FILE") {
        Ok(path) => {
            use std::io::Write;
            if let Ok(mut f) = std::fs::File::create(&path) {
                for l in g.iter() {
                    let _ = writeln!(f, "{l}");
                }
                eprintln!("bloom: PIDLOG {} events written to {path}", g.len());
            }
        }
        Err(_) => {
            for l in g.iter() {
                eprintln!("bloom: PIDLOG {l}");
            }
        }
    }
}
/// the last `max` ring events that mention `ino=N` (BLOOM_PIDLOG=1): printed next to a refused / failed commit entry so that the rare event is traceable from the mount log alone
pub(crate) fn pidlog_ino(ino: u64, max: usize) -> Vec<String> {
    if !pidlog_on() {
        return Vec::new();
    }
    let pat = format!(" ino={ino} ");
    let pat2 = format!(" ino={ino}\n");
    let g = PIDLOG.lock().unpoison();
    let mut v: Vec<String> = g
        .iter()
        .rev()
        .filter(|l| l.contains(&pat) || l.ends_with(&format!(" ino={ino}")) || l.contains(&pat2))
        .take(max)
        .cloned()
        .collect();
    v.reverse();
    v
}
impl Drop for OpGuard {
    fn drop(&mut self) {
        let ns = self.1.elapsed().as_nanos() as u64;
        {
            let mut g = OPTIME.lock().unpoison();
            match g.iter_mut().find(|x| x.0 == self.0) {
                Some(x) => {
                    x.1 += 1;
                    x.2 += ns;
                }
                None => g.push((self.0, 1, ns)),
            }
        }
        CUR.with(|c| *c.borrow_mut() = ("", String::new()));
    }
}
thread_local! { static QUIET: std::cell::Cell<bool> = const { std::cell::Cell::new(false) }; }
/// run `f` with this thread's routine lines off: no `bloom: ERR` line per failed RPC (the caller reports the error itself) and no connect-time
/// notes (`bloom: options`, `BLOOM_COHERENT`). For the short-lived connections of `bloom mount` before the real one (object-store probe, ref resolution).
pub(crate) fn quietly<T>(f: impl FnOnce() -> T) -> T {
    let old = QUIET.with(|q| q.replace(true));
    let r = f();
    QUIET.with(|q| q.set(old));
    r
}
fn is_quiet() -> bool {
    QUIET.with(|q| q.get())
}
/// ONE line per error returned to the kernel (always on, rate limited to 100 lines per second). Negative lookups are too common to log.
pub(crate) fn log_err(errno: i32, reason: &str) {
    static WIN: AtomicU64 = AtomicU64::new(0);
    static CNT: AtomicU64 = AtomicU64::new(0);
    if is_quiet() {
        return;
    }
    CUR.with(|c| {
        let c = c.borrow();
        if c.0 == "lookup" && errno == libc::ENOENT {
            pidlog(&format!("ERR errno={errno} op=lookup {}", c.1));
            return;
        }
        // an absent xattr (ENODATA) or an unsupported namespace (ENOTSUP) is a normal answer, overlayfs asks for 4-5 absent names per entry: not an error line
        if matches!(c.0, "getxattr" | "listxattr" | "removexattr" | "setxattr")
            && (errno == libc::ENODATA || errno == libc::EOPNOTSUPP)
        {
            pidlog(&format!("ERR errno={errno} op={} {}", c.0, c.1));
            return;
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        if WIN.swap(now, Ordering::Relaxed) != now {
            CNT.store(0, Ordering::Relaxed);
        }
        if CNT.fetch_add(1, Ordering::Relaxed) >= 100 {
            return;
        }
        let (op, d) = (
            op_label(c.0),
            if c.1.is_empty() {
                String::new()
            } else {
                format!(" {}", c.1)
            },
        );
        pidlog(&format!("ERR errno={errno} op={op}{d}"));
        eprintln!(
            "bloom: ERR op={op}{d} errno={} ({}) reason={}",
            errno,
            io::Error::from_raw_os_error(errno),
            reason
        );
    });
}
/// The operation an error line names (never empty): the FUSE op this thread serves, or the background path a `bg_op` named; a thread with
/// neither (an RPC of a prefetch or another helper thread) by its thread name (`bloom-prefetch`, ...), `background` when it has none.
pub(crate) fn op_label(op: &'static str) -> std::borrow::Cow<'static, str> {
    if !op.is_empty() {
        return op.into();
    }
    match std::thread::current().name() {
        Some(n) if !n.is_empty() => n.to_string().into(),
        _ => "background".into(),
    }
}
/// Names a background path (a pack upload, a stream block sender, the exit flush, a `bloom flush` request) in the `bloom: ERR op=...` lines, the
/// SLOW lines and the RPC trace while the guard lives, when the thread serves no FUSE op: an RPC that fails there (e.g. a PrepareUpload refused
/// for quota) is named instead of printing `op=` empty. A thread inside a FUSE op (an fsync that commits a pack itself) keeps that op's name.
/// Costs no OPTIME / phase-trace entry (unlike `opctx_np`): `desc` is built only when the name is taken.
#[must_use]
pub(crate) struct BgOp(Option<(&'static str, String)>);
/// Start `f` on a new thread named `name`. When the system refuses a new thread (thread or memory limit), `f` comes back
/// unrun so the caller can run it itself or give up cleanly: never a panic of the mount.
pub(crate) fn spawn_or_return<F: FnOnce() + Send + 'static>(name: &str, f: F) -> Option<F> {
    let cell = Arc::new(Mutex::new(Some(f)));
    let c2 = Arc::clone(&cell);
    match std::thread::Builder::new().name(name.into()).spawn(move || {
        let f = c2.lock().unpoison().take();
        if let Some(f) = f {
            f()
        }
    }) {
        Ok(_) => None,
        Err(e) => {
            static WARNED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
            if !WARNED.swap(true, std::sync::atomic::Ordering::Relaxed) {
                eprintln!("bloom: cannot start a {name} thread ({e}): doing that work in the calling thread (slower)");
            }
            cell.lock().unpoison().take()
        }
    }
}
pub(crate) fn bg_op(op: &'static str, desc: impl FnOnce() -> String) -> BgOp {
    CUR.with(|c| {
        let mut c = c.borrow_mut();
        if c.0.is_empty() {
            BgOp(Some(std::mem::replace(&mut *c, (op, desc()))))
        } else {
            BgOp(None)
        }
    })
}
impl Drop for BgOp {
    fn drop(&mut self) {
        if let Some(old) = self.0.take() {
            CUR.with(|c| *c.borrow_mut() = old);
        }
    }
}
/// Names are bytes in the kernel, strings (UTF-8) on the wire. Every byte that is not part of a valid UTF-8 sequence travels as the private-use
/// code point U+F700+byte (0x80..0xFF -> U+F780..U+F7FF) and comes back as that byte; a name that really contains such a code point is
/// refused (EILSEQ) so the mapping stays injective.
pub fn enc_bytes(mut b: &[u8]) -> io::Result<String> {
    let mut out = String::with_capacity(b.len());
    loop {
        match std::str::from_utf8(b) {
            Ok(v) => {
                if v.chars().any(|c| ('\u{F780}'..='\u{F7FF}').contains(&c)) {
                    return Err(io::Error::from_raw_os_error(libc::EILSEQ));
                }
                out.push_str(v);
                return Ok(out);
            }
            Err(e) => {
                let ok = e.valid_up_to();
                let v = std::str::from_utf8(&b[..ok]).map_err(|_| io::Error::from_raw_os_error(libc::EILSEQ))?;
                if v.chars().any(|c| ('\u{F780}'..='\u{F7FF}').contains(&c)) {
                    return Err(io::Error::from_raw_os_error(libc::EILSEQ));
                }
                out.push_str(v);
                let bad = e.error_len().unwrap_or(b.len() - ok);
                for &x in &b[ok..ok + bad] {
                    out.push(
                        char::from_u32(0xF700 + x as u32).ok_or_else(|| io::Error::from_raw_os_error(libc::EILSEQ))?,
                    );
                }
                b = &b[ok + bad..];
            }
        }
    }
}
pub fn dec_name(s: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(s.len());
    for c in s.chars() {
        let u = c as u32;
        if (0xF780..=0xF7FF).contains(&u) {
            out.push((u - 0xF700) as u8);
        } else {
            let mut b = [0u8; 4];
            out.extend_from_slice(c.encode_utf8(&mut b).as_bytes());
        }
    }
    out
}
fn name(c: &CStr) -> io::Result<String> {
    let s = enc_bytes(c.to_bytes())?;
    if c.to_bytes().len() > 255 {
        return Err(io::Error::from_raw_os_error(libc::ENAMETOOLONG));
    } // NAME_MAX in BYTES: the FUSE kernel client does not check it
    Ok(s)
}
/// symlink target (limit PATH_MAX, not NAME_MAX)
fn target(c: &CStr) -> io::Result<String> {
    if c.to_bytes().len() >= 4096 {
        return Err(io::Error::from_raw_os_error(libc::ENAMETOOLONG));
    }
    enc_bytes(c.to_bytes())
}

/// HTTP/2 flow-control windows of the client Endpoint (default: the library's 64 KiB - unchanged unless set):
/// BLOOM_H2_STREAM_WINDOW / BLOOM_H2_CONN_WINDOW in bytes (k/K, m/M suffix ok), BLOOM_H2_ADAPTIVE=1 for hyper's BDP-adaptive window
pub fn h2_env(mut ep: Endpoint) -> Endpoint {
    fn sz(n: &str) -> Option<u32> {
        let v = std::env::var(n).ok()?;
        let v = v.trim();
        let (num, mul) = match v.chars().last()? {
            'k' | 'K' => (&v[..v.len() - 1], 1 << 10),
            'm' | 'M' => (&v[..v.len() - 1], 1 << 20),
            _ => (v, 1),
        };
        num.parse::<u32>().ok().map(|x| x.saturating_mul(mul))
    }
    if let Some(w) = sz("BLOOM_H2_STREAM_WINDOW") {
        ep = ep.initial_stream_window_size(w);
    }
    if let Some(w) = sz("BLOOM_H2_CONN_WINDOW") {
        ep = ep.initial_connection_window_size(w);
    }
    if std::env::var("BLOOM_H2_ADAPTIVE").is_ok_and(|v| v == "1") {
        ep = ep.http2_adaptive_window(true);
    }
    ep
}
impl GrpcFs {
    /// the folded stacks of the phase trace (BLOOM_PHASE_TRACE=1)
    pub fn phase_summary(&self) -> Vec<String> {
        phasetrace::folded()
    }
    /// what `name` is for the server: a tag, a commit or a branch; for a tag or a commit `session_id` is the canonical read-only `c<commit>` (resolved once, never drifts). ENOSYS = an older server without tags.
    pub fn resolve_ref(&self, name: &str) -> io::Result<pb::ResolveRefResp> {
        let req = pb::ResolveRefReq {
            ctx: self.core.ctx(&self.core.root_ctx()),
            r#ref: name.to_string(),
        };
        self.core.call("resolve_ref", |mut c| {
            let req = req.clone();
            async move { c.resolve_ref(req).await }
        })
    }
    /// what the server's object store offers for this volume (enabled = false: no object store, file data goes inline)
    pub fn chunk_store_info(&self) -> io::Result<pb::ChunkStoreInfoResp> {
        let req = pb::ChunkStoreInfoReq {
            ctx: self.core.ctx(&self.core.root_ctx()),
        };
        self.core.call("chunk_store_info", |mut c| {
            let req = req.clone();
            async move { c.chunk_store_info(req).await }
        })
    }
    /// read prefetch settings (tests; the mount reads BLOOM_READ_PREFETCH* at start)
    pub fn pf_configure(&self, cfg: prefetch::PfCfg) {
        self.core.pf.configure(cfg);
    }
    /// stream block mode settings (tests; the mount reads BLOOM_STREAM* at start)
    pub fn stream_configure(&self, cfg: stream::StreamCfg) {
        self.core.stream.configure(cfg);
    }
    /// the write-amplification counters of `--opt chunks` as `key=value` pairs (also printed with the stream summary)
    pub fn chunks_line(&self) -> String {
        self.core.stream.chunks_line()
    }
    /// test hook: the exit path (flush everything, drain streams and packs)
    pub fn flush_all_for_test(&self) -> bool {
        self.core.flush_all()
    }
    /// test hook: the flush of a live mount (`bloom flush DIR`, the control socket): deliver buffered data only, never remove hidden names
    pub fn deliver_all_for_test(&self) -> bool {
        self.core.deliver_all()
    }
    /// test: what this file system still buffers, (bytes, items) (what the `pending` control request answers for a mount)
    pub fn pending_for_test(&self) -> (u64, u64) {
        self.core.pending()
    }
    /// test: how the lines about undelivered data name this inode (`/dir/file (ino=N)`, or `ino=N` when its path is unknown)
    pub fn file_desc_for_test(&self, ino: u64) -> String {
        self.core.file_desc(ino)
    }
    pub fn bat_drop_retained_for_test(&self) {
        self.core.bat_drop_retained();
    }
    pub fn bat_forget_name_for_test(&self, parent: u64, name: &str) {
        self.core.bat_forget_names((parent, name), (parent, name));
    }
    /// test: the node's cached attributes are gone (what a real mount often has right after a setattr), so no 'fresh size' guard can save a stale read plan
    pub fn forget_node_attr_for_test(&self, ino: u64) {
        if let Some(n) = self.core.nodes.lock().unpoison().get_mut(&ino) {
            n.attr = None;
        }
    }
    /// test: stage bytes of one file into the open pack exactly as the write path does (publish = (new_size, mtime_ns)), sealing and committing the packs that fill up
    pub fn blk_stage_for_test(
        &self,
        ctx: Context,
        ino: u64,
        first_chunk: u64,
        bytes: &[u8],
        publish: Option<(u64, i64)>,
    ) {
        self.core.blk_push_sync(
            &ctx,
            ino,
            first_chunk,
            bytes,
            publish.map(|(n, m)| blocks::Publish {
                new_size: n,
                mtime_ns: m,
            }),
        );
    }
    /// test: seal the open pack if it holds this file and commit it in this thread (what an fsync / a barrier does)
    pub fn blk_seal_for_test(&self, ino: u64) {
        self.core.blk_seal_for_test(ino);
    }
    /// test: the pack with this build sequence number (1 = the first sealed) sleeps `ms` before its commit starts
    pub fn blk_delay_run_for_test(&self, seq: u64, ms: u64) {
        self.core.blk_delay_run_for_test(seq, ms);
    }
    /// test: hold the Batch-state lock for `ms` milliseconds (what bat_lookup / a flush does while it works)
    pub fn hold_batch_lock_for_test(&self, ms: u64) {
        self.core.bat_hold_lock_for_test(ms);
    }
    /// test: the `bloom: ZERO2` diagnostic path (an attribute of size 0 for a file this mount wrote) as a handler runs it; returns how long it took
    pub fn zero2_diag_for_test(&self, ino: u64) -> Duration {
        let t = Instant::now();
        self.core.blk_zero2_diag_for_test(ino);
        t.elapsed()
    }
    /// test hook: forget the remembered ctime of a file
    pub fn forget_ctime_for_test(&self, ino: u64) {
        self.core.blk_forget_ctime(ino);
    }
    pub fn own_ctime_for_test(&self, ino: u64, ctime_ns: i64) {
        self.core.note_own_ctime(ino, ctime_ns);
    }
    /// test hook: forget the in-memory copy of a recently written small file
    pub fn forget_recent_for_test(&self, ino: u64) {
        self.core.blk_forget_recent(ino);
    }
    pub fn note_dead_for_test(&self, ino: u64) {
        self.core.stream.blk.note_dead(ino);
    }
    pub fn is_dead_for_test(&self, ino: u64) -> bool {
        self.core.stream.blk.is_dead(ino) || self.core.bat_reaped(ino)
    }
    pub fn was_unlinked_for_test(&self, ino: u64) -> bool {
        self.core.stream.blk.was_unlinked(ino)
    }
    pub fn recent_put_for_test(&self, ino: u64, size: u64, content: Vec<u8>) {
        self.core.blk_recent_put(ino, size, content);
    }
    /// block store counters (`--opt blocks`): packs, entries, bytes PUT, flush reasons, cache
    pub fn blocks_line(&self) -> String {
        self.core.stream.blk.line()
    }
    /// bytes the streams of this mount hold in memory right now (tests: must return to ~0 after the writers are drained)
    pub fn stream_mem_bytes(&self) -> usize {
        self.core.stream.mem.load(Ordering::Relaxed)
    }
    /// (switches to stream mode, blocks sent, fallbacks, size publishes)
    pub fn stream_stats(&self) -> (u64, u64, u64, u64) {
        let m = &self.core.stream;
        (
            m.n_switch.load(Ordering::Relaxed),
            m.n_blocks.load(Ordering::Relaxed),
            m.n_fallback.load(Ordering::Relaxed),
            m.n_publish.load(Ordering::Relaxed),
        )
    }
    pub fn connect(cfg: Config) -> Result<Self, Box<dyn std::error::Error>> {
        Self::connect_with(cfg, Opt::from_env(), BatchCfg::from_env())
    }
    pub fn connect_with(cfg: Config, opt: Opt, bcfg: BatchCfg) -> Result<Self, Box<dyn std::error::Error>> {
        // `--opt locks` makes the mount treat lock-managed files with the plain/Batch write path (inline data, direct I/O): a block volume refuses that data (errno 95) and the writes would be lost with an EIO later: refuse the combination up front, loudly
        if opt.blocks && opt.locks {
            return Err("--opt locks and --opt blocks cannot be combined (files of a locking program would be written inline, which a block volume refuses): mount without locks, or use a non-block volume".into());
        }
        phasetrace::init();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;
        let token = std::fs::read_to_string(&cfg.token_file)?.trim().to_string();
        let vt = Arc::new(VerTok::new(bcfg.version_token));
        if vt.on {
            eprintln!("bloom: version token on (x-min-version sent once known, x-version learned from volume replies)");
        }
        let auth = Auth(format!("Bearer {token}").parse()?, vt.clone());
        let mut ep = h2_env(Endpoint::from_shared(cfg.endpoint.clone())?)
            .http2_keep_alive_interval(Duration::from_secs(20))
            .keep_alive_while_idle(true)
            .tcp_nodelay(true)
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(60));
        if cfg.endpoint.starts_with("https") {
            let mut tls = ClientTlsConfig::new();
            if let Some(ca) = &cfg.ca_file {
                tls = tls.ca_certificate(Certificate::from_pem(std::fs::read(ca)?));
            }
            if let Some(d) = &cfg.tls_domain {
                tls = tls.domain_name(d.clone());
            }
            ep = ep.tls_config(tls)?;
        }
        let _ = PROBE_EP.set((ep.clone(), token.clone())); // a fresh connection for the rename probe (no version token)
        let mut want = bcfg.channels.clamp(1, 8);
        if want > 1 && !vt.on && std::env::var("BLOOM_CHANNELS_UNSAFE").map_or(true, |v| v != "1") {
            eprintln!(
                "bloom: BLOOM_CHANNELS={want} needs BLOOM_VERSION_TOKEN=1 (read-your-writes across server replicas): using 1 channel"
            );
            want = 1;
        }
        let mut clis: Vec<Client> = Vec::new();
        for _ in 0..want {
            // every connect() is a NEW TCP/HTTP2 connection (a Service or proxy may put each on another pod)
            let ch = rt.block_on(ep.connect())?;
            clis.push(
                BloomFsClient::with_interceptor(ch, auth.clone())
                    .max_decoding_message_size(8 << 20)
                    .max_encoding_message_size(8 << 20),
            );
        }
        if want > 1 && !vt.on {
            eprintln!(
                "bloom: WARNING: BLOOM_CHANNELS_UNSAFE=1: pool without the version token (control experiments only: stale reads across replicas are expected)"
            );
        }
        if want > 1 {
            eprintln!(
                "bloom: channel pool: {want} connections (locks/lease/Batch queue on channel 0, plain-batch slot i on channel i mod {want}, other RPCs round-robin)"
            );
        }
        let coh_mode = std::env::var("BLOOM_COHERENT")
            .ok()
            .and_then(|v| v.parse::<u8>().ok())
            .or(if opt.locks { Some(3) } else { None })
            .filter(|c| *c > 0);
        if let Some(c) = coh_mode.filter(|_| !is_quiet()) {
            eprintln!(
                "bloom: BLOOM_COHERENT={c}: {}",
                match c {
                    1 => "entry/attr timeout 0, AUTO_INVAL_DATA, no KEEP_CACHE",
                    2 => "entry/attr timeout 0, AUTO_INVAL_DATA, FOPEN_DIRECT_IO",
                    _ =>
                        "scoped: timeout 0 + direct I/O only for lock-managed / rw-opened files and -journal/-wal/-shm names, normal TTLs elsewhere",
                }
            );
        }
        if verbose() && !is_quiet() {
            eprintln!("bloom: options {opt:?}");
        } // once per mount: the probe / ref connections of `bloom mount` are quiet
        if !opt.batch && opt.own_attr {
            eprintln!("bloom: OWN_ATTR on (getattr after our own mutation answered locally for <= 1 s)");
        }
        let core = Arc::new(Core {
            clis,
            rr: Default::default(),
            vt: vt.clone(),
            pbatch: Default::default(),
            ra: Default::default(),
            ra_kb: std::env::var("BLOOM_READAHEAD_KB")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(0),
            coh: Coh::new(),
            xcache: Default::default(),
            kp_clean: Default::default(),
            xgen: AtomicU64::new(0),
            xns_off: Default::default(),
            handle: rt.handle().clone(),
            cfg,
            opt,
            rpcs: AtomicU64::new(0),
            stats: Default::default(),
            nodes: Default::default(),
            epoch: AtomicU64::new(1),
            batch_unsupported: Default::default(),
            locks: if opt.locks { Some(locks::LockState::new()) } else { None },
            bat: batch::Batcher::new(bcfg.clone()),
            stream: stream::Mgr::new(
                stream::StreamCfg::from_env(opt.stream, opt.chunks).with_blocks(opt.blocks, opt.blocks_strict),
            ),
            pf: prefetch::Mgr::new(prefetch::PfCfg::from_env(opt.readahead || opt.chunks || opt.blocks)),
            paths: Default::default(),
        });
        if let Some(c) = coh_mode {
            core.coh.set(c.min(3));
        }
        if opt.write || opt.setattr {
            // bound the staleness of buffered writes / deferred setattr when a file stays open
            let c = core.clone();
            std::thread::spawn(move || {
                loop {
                    std::thread::sleep(Duration::from_millis(100));
                    let due: Vec<u64> = c
                        .nodes
                        .lock()
                        .unpoison()
                        .iter()
                        .filter(|(_, n)| {
                            n.wbuf
                                .as_ref()
                                .is_some_and(|w| w.since.elapsed() > Duration::from_millis(300))
                                || n.pend
                                    .as_ref()
                                    .is_some_and(|p| p.since.elapsed() > Duration::from_millis(300))
                        })
                        .map(|(i, _)| *i)
                        .collect();
                    for i in due {
                        let _og = opctx_np("timer-flush", format!("ino={i}"));
                        let _ = c.flush_ino(i);
                    }
                }
            });
        }
        if opt.batch {
            batch::spawn_timer(&core);
        }
        let _ = core.stream.blk.me.set(Arc::downgrade(&core));
        // BLOOM_STAT_EVERY_S=N: one `bloom: STAT` line every N seconds (epoch, RPC counts by type, stream / block / transport counters): the client side of a load test over time
        if let Some(n) = std::env::var("BLOOM_STAT_EVERY_S")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|n| *n > 0)
        {
            let w = Arc::downgrade(&core);
            std::thread::Builder::new().name("bloom-stat".into()).spawn(move || { let mut last_rpcs = 0u64; let mut still = 0u64; loop {
                std::thread::sleep(Duration::from_secs(n));
                let Some(c) = w.upgrade() else { break };
                { let r = c.rpcs.load(Ordering::Relaxed); if r == last_rpcs { still += n; } else { still = 0; last_rpcs = r; }
                  if still >= 60 && still % 60 < n && c.blk_cfg_on() { eprintln!("bloom: HANG no RPC for {still} s: {}", c.blk_hang_dump()); } }
                let t = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs_f64()).unwrap_or(0.0);
                let rpcs = { let st = c.stats.lock().unpoison(); let mut v: Vec<_> = st.iter().map(|(k, (n, ms))| format!("{k}={n}/{:.1}ms", ms / (*n).max(1) as f64)).collect(); v.sort(); v.join(" ") };
                let bs = c.bat.st.lock().unpoison().stats;
                eprintln!("bloom: STAT t={t:.1} rpc_total={} {rpcs} | {} | batch(batches/ops/split)={}/{}/{} lookup_lists(lists/hits)={}/{} unlink_coalesced={} flush_why[caller!=barrier]={} | optime {} | {}", c.rpcs.load(Ordering::Relaxed), if rpc_trace_on() { c.mem_state() } else { String::new() }, bs.batches, bs.ops, bs.splits, bs.lookup_lists, bs.lookup_list_hits, bs.coalesced, batch::flush_why_summary(), optime_summary(), c.stream.summary());
            } }).ok();
        }
        if (opt.write || opt.setattr || opt.batch || opt.stream || opt.chunks || core.stream.on_cfg() || pidlog_on())
            && bcfg.exit_hook
        {
            // the process can exit without a FUSE destroy (the kernel does not always send one): flush on process exit too
            EXIT_CORES.lock().unpoison().push(core.clone());
            EXIT_HOOK.call_once(|| unsafe {
                libc::atexit(flush_all_at_exit);
            });
        }
        if opt.locks {
            Core::lock_start(&core);
        }
        Ok(GrpcFs {
            _rt: rt,
            core,
            dirs: Default::default(),
            next_dh: AtomicU64::new(1),
        })
    }
    /// true once the 'server sends no x-version' warning was printed (tests)
    pub fn version_token_warned(&self) -> bool {
        self.core.vt.warned.load(Ordering::Relaxed)
    }
    /// the stable id of this mount (Batch + lock RPCs)
    pub fn client_id(&self) -> String {
        self.core.bat.client_id.clone()
    }
    fn rpc_time_summary(&self) -> String {
        let st = self.core.stats.lock().unpoison();
        let tot: f64 = st.values().map(|v| v.1).sum();
        let mut v: Vec<_> = st.iter().collect();
        v.sort_by(|a, b| b.1.1.total_cmp(&a.1.1));
        format!(
            "total={:.0}ms {}",
            tot,
            v.iter()
                .map(|(k, (n, ms))| format!("{k}={n}x{:.1}ms", ms / *n as f64))
                .collect::<Vec<_>>()
                .join(" ")
        )
    }
    pub fn rpc_count(&self) -> u64 {
        self.core.rpcs.load(Ordering::Relaxed)
    }
    /// dump per-RPC-type counts and mean ms to stderr every 5 s while something happens.
    pub fn spawn_stats_reporter(&self) {
        let stats = self.core.stats.clone();
        std::thread::spawn(move || {
            let mut last = 0u64;
            loop {
                std::thread::sleep(Duration::from_secs(5));
                let st = stats.lock().unpoison();
                let tot: u64 = st.values().map(|v| v.0).sum();
                if tot == last {
                    continue;
                }
                last = tot;
                let mut v: Vec<_> = st.iter().collect();
                v.sort_by(|a, b| a.0.cmp(b.0));
                let line: Vec<String> = v
                    .iter()
                    .map(|(k, (n, ms))| format!("{k}={n}x{:.1}ms", ms / *n as f64))
                    .collect();
                eprintln!("RPCSTATS total={tot} {}", line.join(" "));
            }
        });
    }
}

impl Core {
    /// MARK line: cumulative RPC counts/ms per type at this instant (lets a script attribute RPCs to its steps)
    fn mark(&self, label: &str) {
        let st = self.stats.lock().unpoison();
        let mut v: Vec<_> = st.iter().collect();
        v.sort_by(|a, b| a.0.cmp(b.0));
        let tot: u64 = v.iter().map(|x| x.1.0).sum();
        let wall = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0);
        if let Some(l) = analyze::line(label) {
            eprintln!("bloom: {l}");
        }
        eprintln!(
            "bloom: MARK {label} vol={} t={wall} total={tot} | {}",
            self.cfg.volume,
            v.iter()
                .map(|(k, (n, ms))| format!("{k}={n}/{:.0}", ms))
                .collect::<Vec<_>>()
                .join(" ")
        );
    }
    fn ctx(&self, c: &Context) -> Option<pb::Ctx> {
        Some(pb::Ctx {
            volume: self.cfg.volume.clone(),
            session_id: self.cfg.session_id.clone(),
            caller: Some(pb::Caller {
                uid: c.uid,
                gid: c.gid,
                groups: vec![],
            }),
        })
    }
    pub(crate) fn cli0(&self) -> Client {
        self.clis[0].clone()
    }
    pub(crate) fn cli_rr(&self) -> Client {
        if self.clis.len() == 1 {
            self.clis[0].clone()
        } else {
            self.clis[self.rr.fetch_add(1, Ordering::Relaxed) % self.clis.len()].clone()
        }
    }
    pub(crate) fn cli_slot(&self, i: usize) -> Client {
        self.clis[i % self.clis.len()].clone()
    }
    fn call<T, Fut>(&self, name: &'static str, f: impl Fn(Client) -> Fut) -> io::Result<T>
    where
        Fut: std::future::Future<Output = Result<tonic::Response<T>, Status>>,
    {
        self.rpcs.fetch_add(1, Ordering::Relaxed);
        let _pc = phasetrace::span(name);
        // retry transport failures with backoff (~30 s total). Non-idempotent ops may double-apply.
        let t0 = Instant::now();
        let mut delay = Duration::from_millis(100);
        let mut conflict_tries = 0u32;
        let mut attempt = 0u32;
        loop {
            let cli = self.cli_rr();
            let inf = INFLIGHT.fetch_add(1, Ordering::Relaxed) + 1;
            INFLIGHT_MAX.fetch_max(inf, Ordering::Relaxed);
            let res = {
                let _rt = phasetrace::span("rpc_roundtrip");
                self.handle.block_on(f(cli))
            };
            INFLIGHT.fetch_sub(1, Ordering::Relaxed);
            note_latency(name, t0.elapsed(), attempt);
            match res {
                Ok(r) => {
                    if name == "read" {
                        READ_RPCS.fetch_add(1, Ordering::Relaxed);
                        READ_RPC_US.fetch_add(t0.elapsed().as_micros() as u64, Ordering::Relaxed);
                    }
                    self.vt.learn(r.metadata());
                    let mut st = self.stats.lock().unpoison();
                    let e = st.entry(name).or_default();
                    e.0 += 1;
                    e.1 += t0.elapsed().as_secs_f64() * 1000.0;
                    if analyze::enabled() {
                        analyze::rpc(name, t0.elapsed().as_secs_f64() * 1000.0);
                    }
                    return Ok(r.into_inner());
                }
                // a transaction conflict the server marks x-retryable (not committed): idempotent ops are simply tried again, short bounded backoff
                Err(s)
                    if s.metadata().get("x-retryable").is_some_and(|v| v.as_bytes() == b"1")
                        && idempotent_rpc(name)
                        && conflict_tries < 40 =>
                {
                    conflict_tries += 1;
                    RETRYABLE_RETRIES.fetch_add(1, Ordering::Relaxed);
                    {
                        let _rs = phasetrace::span("retry_sleep");
                        std::thread::sleep(Duration::from_millis(
                            (3u64 << conflict_tries.min(5)).min(100) + (t0.elapsed().subsec_nanos() as u64 % 7),
                        ));
                    }
                }
                // namespace op: a conflict the server marks x-retryable AND proves not applied (x-outcome: not-applied): safe to try again (bounded like the idempotent ones)
                Err(s)
                    if self.bat.cfg.nsop_retry
                        && namespace_rpc(name)
                        && s.metadata().get("x-retryable").is_some_and(|v| v.as_bytes() == b"1")
                        && s.metadata()
                            .get("x-outcome")
                            .is_some_and(|v| v.as_bytes() == b"not-applied")
                        && conflict_tries < 40 =>
                {
                    conflict_tries += 1;
                    RETRYABLE_RETRIES.fetch_add(1, Ordering::Relaxed);
                    {
                        let _rs = phasetrace::span("retry_sleep");
                        std::thread::sleep(Duration::from_millis(
                            (3u64 << conflict_tries.min(5)).min(100) + (t0.elapsed().subsec_nanos() as u64 % 7),
                        ));
                    }
                }
                // Cancelled ("operation was canceled") is what tonic reports when the server's connection is cut under an RPC (e.g. the server pod is deleted): transient too, but only for RPCs that are safe to repeat
                Err(s)
                    if (matches!(s.code(), tonic::Code::Unavailable | tonic::Code::Unknown)
                        || (s.code() == tonic::Code::Cancelled && idempotent_rpc(name)))
                        && (s.metadata().get("x-errno").is_none()
                            || (name == "commit_block"
                                && s.code() == tonic::Code::Unavailable
                                && (s.message().contains("transient")
                                    || (s.metadata().get("x-retryable").is_some_and(|v| v.as_bytes() == b"1")
                                        && s.metadata()
                                            .get("x-outcome")
                                            .is_some_and(|v| v.as_bytes() == b"not-applied")))))
                        && attempt < 8 =>
                {
                    // commit_block answered Unavailable with x-retryable=1 + x-outcome=not-applied (or 'chunk store transient failure'): the server's own object-store check failed (e.g. an object-store 503) before anything was applied, the same request is repeated with backoff (bounded: 8 tries, about 16 s)
                    {
                        let _rs = phasetrace::span("retry_sleep");
                        std::thread::sleep(delay);
                    }
                    delay = (delay * 2).min(Duration::from_secs(5));
                    attempt += 1;
                }
                Err(s) => {
                    let mut st = self.stats.lock().unpoison();
                    let e = st.entry(name).or_default();
                    e.0 += 1;
                    e.1 += t0.elapsed().as_secs_f64() * 1000.0;
                    return Err(ioe_n(name, s));
                }
            }
        }
    }
    pub(crate) fn entry_of(&self, e: pb::Entry) -> Entry {
        let coh = &self.coh;
        let mut attr = e.attr.unwrap_or_default();
        self.out_attr("entry_of", &mut attr);
        Entry {
            inode: e.ino,
            generation: e.generation,
            attr: GrpcFs::stat(&attr),
            attr_flags: 0,
            attr_timeout: GrpcFs::nl_ttl(
                attr.nlink,
                attr.mode,
                match coh.ttl_override() {
                    x if x >= 0 => Duration::from_millis(x as u64),
                    _ if attr.mode & crate::fsapi::mode_bits::S_IFMT == crate::fsapi::mode_bits::S_IFREG
                        && coh.is_managed(e.ino) =>
                    {
                        Duration::ZERO
                    }
                    _ => Duration::from_millis(e.attr_ttl_ms as u64),
                },
            ),
            entry_timeout: match coh.ttl_override() {
                x if x >= 0 => Duration::from_millis(x as u64),
                _ if attr.mode & crate::fsapi::mode_bits::S_IFMT == crate::fsapi::mode_bits::S_IFREG
                    && coh.is_managed(e.ino) =>
                {
                    Duration::ZERO
                }
                _ => Duration::from_millis(e.entry_ttl_ms as u64),
            },
        }
    }
    /// How long an xattr answer may be reused: the coherence rule of attributes (1 s by default, 0 = never with BLOOM_COHERENT=1/2: exact).
    fn xttl(&self) -> Duration {
        static OFF: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        if *OFF.get_or_init(|| std::env::var("BLOOM_XATTR_CACHE").is_ok_and(|v| v == "0")) {
            return Duration::ZERO;
        } // BLOOM_XATTR_CACHE=0 turns the cache off (to measure what it saves)
        match self.coh.ttl_override() {
            x if x >= 0 => Duration::from_millis(x as u64),
            _ => Duration::from_millis(1000),
        }
    }
    fn xdrop(&self, ino: u64) {
        {
            let mut g = self.xcache.lock().unpoison();
            self.xgen.fetch_add(1, Ordering::SeqCst);
            g.remove(&ino);
        }
        if let Some(n) = self.nodes.lock().unpoison().get_mut(&ino) {
            n.attr = None;
        }
    } // our own change: forget what we knew (ctime moved too)
    fn xlookup(&self, ino: u64, nm: &str) -> XHit {
        let ttl = self.xttl();
        if ttl.is_zero() {
            return XHit::Unknown;
        }
        let g = self.xcache.lock().unpoison();
        let Some(c) = g.get(&ino) else { return XHit::Unknown };
        if let Some((t, v)) = c.vals.get(nm) {
            if t.elapsed() < ttl {
                return match v {
                    Some(v) => XHit::Value(v.clone()),
                    None => XHit::Absent,
                };
            }
        }
        if let Some((t, l)) = &c.list {
            if t.elapsed() < ttl && !l.iter().any(|x| x == nm) {
                return XHit::Absent;
            }
        } // the fresh name list proves absence
        XHit::Unknown
    }
    fn xlist_hit(&self, ino: u64) -> Option<Vec<String>> {
        let ttl = self.xttl();
        if ttl.is_zero() {
            return None;
        }
        let g = self.xcache.lock().unpoison();
        g.get(&ino)
            .and_then(|c| c.list.as_ref())
            .filter(|(t, _)| t.elapsed() < ttl)
            .map(|(_, l)| l.clone())
    }
    fn xput(&self, g0: u64, ino: u64, nm: &str, v: Option<Vec<u8>>) {
        if self.xttl().is_zero() {
            return;
        }
        let mut g = self.xcache.lock().unpoison();
        if self.xgen.load(Ordering::SeqCst) != g0 {
            return;
        }
        if g.len() > 100_000 {
            g.clear();
        }
        let c = g.entry(ino).or_default();
        if c.vals.len() >= 256 {
            c.vals.clear();
        }
        c.vals.insert(nm.to_string(), (Instant::now(), v));
    }
    fn xput_list(&self, g0: u64, ino: u64, names: Vec<String>) {
        if self.xttl().is_zero() {
            return;
        }
        let mut g = self.xcache.lock().unpoison();
        if self.xgen.load(Ordering::SeqCst) != g0 {
            return;
        }
        if g.len() > 100_000 {
            g.clear();
        }
        g.entry(ino).or_default().list = Some((Instant::now(), names));
    }
    fn xns_off(&self, nm: &str) -> bool {
        let ns = nm.split('.').next().unwrap_or("");
        let mut g = self.xns_off.lock().unpoison();
        match g.get(ns) {
            Some(t) if t.elapsed() < Duration::from_secs(60) => true,
            Some(_) => {
                g.remove(ns);
                false
            }
            None => false,
        }
    }
    fn xns_mark(&self, nm: &str, e: &io::Error) {
        if e.raw_os_error() == Some(libc::EOPNOTSUPP) {
            self.xns_off
                .lock()
                .unpoison()
                .insert(nm.split('.').next().unwrap_or("").to_string(), Instant::now());
        }
    }
    /// The inode's full xattr name list from the server (cached): one request tells whether ANY of the 4-5 names overlayfs probes per entry exists.
    fn xlist_fetch(&self, ctx: &Context, ino: u64) -> io::Result<Vec<String>> {
        if let Some(l) = self.xlist_hit(ino) {
            return Ok(l);
        }
        let g0 = self.xgen.load(Ordering::SeqCst);
        let req = pb::GetAttrReq {
            ctx: self.ctx(ctx),
            ino,
        };
        let r = self.call("xattr_list", |mut c| {
            let req = req.clone();
            async move { c.list_xattr(req).await }
        })?;
        self.xput_list(g0, ino, r.names.clone());
        Ok(r.names)
    }
    fn xattr_enter(&self) -> io::Result<()> {
        if !self.opt.xattr {
            return Err(io::Error::from_raw_os_error(libc::ENOSYS));
        } // off: ENOSYS (no xattr support); the kernel latches it and answers EOPNOTSUPP without asking again
        if self.opt.batch {
            self.bat_sync()?;
        } // an inode created in a batch is not on the server yet: xattr calls are a barrier
        Ok(())
    }
    /// a mount on a read-only commit ref (session id c<N>): refuse every mutation at once (the server would answer EROFS only at the flush for Batch / buffered paths)
    fn ro(&self) -> io::Result<()> {
        let id = &self.cfg.session_id;
        if id.len() > 1 && id.starts_with('c') && id[1..].bytes().all(|b| b.is_ascii_digit()) {
            Err(io::Error::from_raw_os_error(libc::EROFS))
        } else {
            Ok(())
        }
    }
    /// sequential read-ahead: bytes [off, off+want) from the buffer, if it holds them (Some(empty) = EOF known)
    fn ra_take(&self, ino: u64, off: u64, want: usize) -> Option<Vec<u8>> {
        if self.ra_kb == 0 {
            return None;
        }
        let g = self.ra.lock().unpoison();
        let b = g.get(&ino)?;
        if b.since.elapsed() > Duration::from_secs(1) {
            return None;
        } // the attr TTL contract
        let end = b.start + b.data.len() as u64;
        if off >= b.start && off < end {
            let s = (off - b.start) as usize;
            let e = (s + want).min(b.data.len());
            return Some(b.data[s..e].to_vec());
        }
        if off == end && b.eof {
            return Some(Vec::new());
        }
        None
    }
    fn ra_touch(&self, ino: u64, next: u64) {
        if self.ra_kb > 0 {
            if let Some(b) = self.ra.lock().unpoison().get_mut(&ino) {
                b.next = next;
            }
        }
    }
    fn ra_is_seq(&self, ino: u64, off: u64) -> bool {
        self.ra_kb > 0
            && self
                .ra
                .lock()
                .unpoison()
                .get(&ino)
                .is_some_and(|b| b.next == off && b.since.elapsed() < Duration::from_secs(2))
    }
    fn ra_note(&self, ino: u64, next: u64, extra: Option<(u64, Vec<u8>, bool)>) {
        if self.ra_kb == 0 {
            return;
        }
        let mut g = self.ra.lock().unpoison();
        if g.len() > 256 {
            g.clear();
        }
        match extra {
            Some((start, data, eof)) => {
                g.insert(
                    ino,
                    RaBuf {
                        next,
                        start,
                        data,
                        eof,
                        since: Instant::now(),
                    },
                );
            }
            None => {
                let e = g.entry(ino).or_insert(RaBuf {
                    next,
                    start: next,
                    data: Vec::new(),
                    eof: false,
                    since: Instant::now(),
                });
                e.next = next;
                if e.data.is_empty() || next < e.start {
                    e.data.clear();
                    e.start = next;
                    e.eof = false;
                    e.since = Instant::now();
                }
            }
        }
    }
    /// any change of the inode's content through this mount drops what was read ahead
    fn ra_drop(&self, ino: u64) {
        if self.ra_kb > 0 {
            self.ra.lock().unpoison().remove(&ino);
        }
        self.pf_drop(ino);
    }
    fn own_on(&self) -> bool {
        self.opt.own_attr && !self.opt.batch && !matches!(self.coh.mode(), 1 | 2)
    }
    fn own_mark(&self, n: &mut Node) {
        if self.own_on() && n.attr.is_some() {
            n.own_until = Some(Instant::now() + OWN_WINDOW);
        }
    }
    /// HANDLE_KILLPRIV_V2: the kernel no longer clears setuid/setgid itself; after a write / truncate / chown by someone else the server must.
    /// KILL_SUIDGID of a write (every write of a process without CAP_FSETID): the answer 'no setuid/setgid bit' is remembered per inode for KP_TTL (1 s), so a linker's millions of small writes cost one GetAttr per second per file instead of one each (a real Rust build: 565k GetAttr for 600k writes). Only the NEGATIVE is cached: a mode with a setuid/setgid bit is always cleared on the write that sees it. A setuid bit set by ANOTHER mount within that second is cleared one write late (single-writer branch contract).
    fn kill_suidgid(&self, ctx: &Context, ino: u64) -> io::Result<()> {
        let fresh = self
            .kp_clean
            .lock()
            .unpoison()
            .get(&ino)
            .is_some_and(|t| t.elapsed() < Duration::from_millis(1000));
        if fresh {
            // an attribute reply that showed a setuid/setgid bit since then wins over the memory
            let bits = self
                .nodes
                .lock()
                .unpoison()
                .get(&ino)
                .and_then(|n| {
                    n.attr
                        .as_ref()
                        .map(|(a, _)| a.mode & (crate::fsapi::mode_bits::S_ISUID | crate::fsapi::mode_bits::S_ISGID))
                })
                .unwrap_or(0);
            if bits == 0 {
                return Ok(());
            }
        }
        self.kill_suidgid_force(ctx, ino)
    }
    pub(crate) fn kp_forget(&self, ino: u64) {
        self.kp_clean.lock().unpoison().remove(&ino);
    }
    fn kp_mark(&self, ino: u64) {
        let mut m = self.kp_clean.lock().unpoison();
        if m.len() > 100_000 {
            m.clear();
        }
        m.insert(ino, Instant::now());
    }
    fn kill_suidgid_force(&self, ctx: &Context, ino: u64) -> io::Result<()> {
        let cur = if self.opt.batch {
            match self.bat_getattr(ctx, ino)? {
                Some(a) => a.mode,
                None => {
                    let req = pb::GetAttrReq {
                        ctx: self.ctx(ctx),
                        ino,
                    };
                    self.call("get_attr", |mut c| {
                        let req = req.clone();
                        async move { c.get_attr(req).await }
                    })?
                    .mode
                }
            }
        } else {
            let cached = self
                .nodes
                .lock()
                .unpoison()
                .get(&ino)
                .and_then(|n| n.attr.as_ref().map(|(a, _)| a.mode));
            match cached {
                Some(m) => m,
                None => {
                    let req = pb::GetAttrReq {
                        ctx: self.ctx(ctx),
                        ino,
                    };
                    self.call("get_attr", |mut c| {
                        let req = req.clone();
                        async move { c.get_attr(req).await }
                    })?
                    .mode
                }
            }
        };
        if cur & crate::fsapi::mode_bits::S_IFMT != crate::fsapi::mode_bits::S_IFREG {
            return Ok(());
        }
        let mut new = cur & 0o7777;
        if new & crate::fsapi::mode_bits::S_ISUID != 0 {
            new &= !crate::fsapi::mode_bits::S_ISUID;
        }
        if new & crate::fsapi::mode_bits::S_ISGID != 0 && new & 0o010 != 0 {
            new &= !crate::fsapi::mode_bits::S_ISGID;
        }
        if new == cur & 0o7777 {
            self.kp_mark(ino);
            return Ok(());
        }
        if self.opt.batch {
            self.bat_setattr(ctx, ino, 1, new, 0, 0, 0, 0, 0)?;
            self.kp_mark(ino);
            return Ok(());
        }
        self.flush_ino(ino)?;
        let req = pb::SetAttrReq {
            ctx: self.ctx(ctx),
            ino,
            mask: 1,
            mode: new,
            uid: 0,
            gid: 0,
            size: 0,
            atime_ns: 0,
            mtime_ns: 0,
        };
        let a = self.call("set_attr", |mut c| {
            let req = req.clone();
            async move { c.set_attr(req).await }
        })?;
        self.remember(&a);
        self.kp_mark(ino);
        Ok(())
    }
    /// current size of an inode as the server sees it plus our unflushed state (fallocate / lseek)
    fn cur_size(&self, ctx: &Context, ino: u64) -> io::Result<u64> {
        self.stream_barrier(ino);
        if self.opt.batch {
            if let Some(a) = self.bat_getattr(ctx, ino)? {
                return Ok(a.size);
            }
        } else {
            self.flush_ino(ino)?;
        }
        let req = pb::GetAttrReq {
            ctx: self.ctx(ctx),
            ino,
        };
        Ok(self
            .call("get_attr", |mut c| {
                let req = req.clone();
                async move { c.get_attr(req).await }
            })?
            .size)
    }
    /// Flush everything (exit path: destroy, the atexit hook, a signal, the end of `bloom mount`): deliver, then remove the hidden names of files
    /// unlinked while open. Returns false if something could not be delivered (loud log): the caller turns that into a non-zero exit.
    fn flush_all(&self) -> bool {
        self.flush_all_x(true)
    }
    /// The flush of a live mount (control socket `flush`): deliver everything buffered, remove nothing (a file unlinked while open is still in use).
    fn deliver_all(&self) -> bool {
        self.flush_all_x(false)
    }
    fn flush_all_x(&self, exit: bool) -> bool {
        let _bg = bg_op(if exit { "exit-flush" } else { "flush-request" }, String::new);
        let mut ok = true;
        let t0 = Instant::now();
        let mut ph: Vec<(&str, u128)> = vec![];
        // the flush must not hang forever on an unreachable server: retries stop after exit_giveup_s (data lost -> loud log, non-zero exit)
        let ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        if self.bat.cfg.keep_resending {
            self.bat
                .giveup_at
                .store(ms + self.bat.cfg.exit_giveup_s * 1000, Ordering::Relaxed);
        }
        // hidden names (files unlinked while open) go only at exit: on a live mount a process may still read or map such a file
        if exit && !self.opt.batch {
            self.plain_reap();
        }
        if self.opt.batch {
            if exit {
                let t = Instant::now();
                self.bat_reap_orphans();
                ph.push(("reap_orphans", t.elapsed().as_millis()));
            }
            let t = Instant::now();
            if let Err(e) = self.bat_flush(true) {
                if exit {
                    eprintln!("bloom: batch flush at exit: {e}");
                } else {
                    eprintln!("bloom: batch flush (flush request): {e}: NOT stored");
                }
                ok = false;
            }
            ph.push(("batch_flush", t.elapsed().as_millis()));
        }
        let all: Vec<u64> = self
            .nodes
            .lock()
            .unpoison()
            .iter()
            .filter(|(_, n)| n.wbuf.is_some() || n.pend.is_some())
            .map(|(i, _)| *i)
            .collect();
        let t = Instant::now();
        if !self.stream_drain_all(self.bat.cfg.exit_giveup_s * 1000, exit) {
            ok = false;
        }
        ph.push(("stream_blocks_drain", t.elapsed().as_millis()));
        // write buffer + deferred attributes. NOT flush_ino: with write-behind it swallows the error (kept for the file's next close); here a failure
        // is undelivered data. It stays sticky on the inode (the application's next flush/fsync/close still gets it) and is named just below.
        let t = Instant::now();
        let n_all = all.len();
        for i in all {
            if let Err(e) = self.flush_ino_raw(i) {
                let mut g = self.nodes.lock().unpoison();
                let n = g.entry(i).or_default();
                n.werr = Some(e.raw_os_error().unwrap_or(libc::EIO));
                n.werr_said = false;
            }
        }
        ph.push(("flush_ino_loop", t.elapsed().as_millis()));
        // every write-behind / stream failure still kept on an inode (this flush's, or an earlier one's nobody was told about): the data is not on the server
        if !self.werr_undelivered(exit) {
            ok = false;
        }
        self.bat.giveup_at.store(0, Ordering::Relaxed);
        if (self.blk_cfg_on() && verbose()) || std::env::var_os("BLOOM_EXIT_TRACE").is_some() {
            eprintln!(
                "bloom: {} total_ms={} phases(ms)={} nodes_flushed={}",
                if exit { "EXIT" } else { "FLUSH" },
                t0.elapsed().as_millis(),
                ph.iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join(" "),
                n_all
            );
        }
        ok
    }
    /// The files whose buffered data a flush could not deliver: a write-behind or stream failure kept on the inode (`werr`, reported to the application
    /// by the file's next flush/fsync/close, which clears it). One line per file, by path (`ino=N` when the path is unknown). A live flush names it every
    /// time it is asked; the exit flushes (destroy, then the final flush of `bloom mount`) name it once per process but count it every time, so the
    /// process exits 75 whichever of them saw the failure first. true = none.
    fn werr_undelivered(&self, exit: bool) -> bool {
        let (mut none, mut say) = (true, Vec::new());
        {
            let mut g = self.nodes.lock().unpoison();
            for (i, n) in g.iter_mut() {
                if let Some(e) = n.werr {
                    none = false;
                    if !(exit && n.werr_said) {
                        say.push((*i, e));
                    }
                    if exit {
                        n.werr_said = true;
                    }
                }
            }
        }
        say.sort_unstable();
        for (i, e) in say {
            eprintln!(
                "bloom: {} {}: {}: NOT stored (a write-behind flush of this file failed)",
                if exit { "flush at exit" } else { "flush request" },
                self.file_desc(i),
                io::Error::from_raw_os_error(e)
            );
        }
        none
    }
    /// what flush_all would still have to deliver: (bytes, items), without sending anything (see `pending_all_devices`)
    fn pending(&self) -> (u64, u64) {
        let (mut b, mut n) = (0u64, 0u64);
        {
            // write buffer, deferred setattr, a flush of the inode in flight, a failed write-behind flush nobody was told about yet (a flush answers failed)
            let g = self.nodes.lock().unpoison();
            for nd in g.values() {
                if let Some(w) = &nd.wbuf {
                    b += w.data.len() as u64;
                    n += 1;
                }
                if nd.pend.is_some() {
                    n += 1;
                }
                if nd.inflight > 0 {
                    n += 1;
                }
                if nd.werr.is_some() {
                    n += 1;
                }
            }
        }
        let (sb, sn) = self.stream_pending();
        b += sb;
        n += sn;
        let (bb, bn) = self.blk_pending();
        b += bb;
        n += bn;
        let (qb, qn) = self.bat_pending();
        b += qb;
        n += qn;
        (b, n)
    }
    /// how a line names a file that was not stored: its path in the volume when this mount saw it (`/dir/file (ino=N)`), else `ino=N`
    pub(crate) fn file_desc(&self, ino: u64) -> String {
        match self.paths.lock().unpoison().path(ino) {
            Some(p) => format!("{p} (ino={ino})"),
            None => format!("ino={ino}"),
        }
    }
    /// the path of `name` in directory `parent` (a name that is not an inode yet: a queued create, an unlink)
    pub(crate) fn name_desc(&self, parent: u64, name: &str) -> String {
        if parent == 1 {
            return format!("/{name}");
        }
        match self.paths.lock().unpoison().path(parent) {
            Some(p) => format!("{p}/{name}"),
            None => format!("<dir ino={parent}>/{name}"),
        }
    }
    pub(crate) fn path_note(&self, parent: u64, name: &CStr, ino: u64) {
        self.paths.lock().unpoison().note(parent, &name.to_string_lossy(), ino);
    }
    fn root_ctx(&self) -> Context {
        Context { uid: 0, gid: 0, pid: 0 }
    }
    fn bump(&self, n: &mut Node) {
        n.local_epoch = self.epoch.fetch_add(1, Ordering::SeqCst) + 1;
    }
    fn now_epoch(&self) -> u64 {
        self.epoch.load(Ordering::SeqCst)
    }
    /// Cache a server-provided attribute and return the attribute to hand to the kernel. If we changed this inode
    /// locally (unflushed write / deferred setattr / flush in flight / any local change since the request started
    /// at epoch `started`), OUR view is newer than the server's reply and wins; returning the server's would
    /// e.g. shrink the kernel's cached file to a stale size.
    fn fresh_attr(&self, a: pb::Attr, started: u64) -> pb::Attr {
        let mut g = self.nodes.lock().unpoison();
        let n = g.entry(a.ino).or_default();
        if n.pend.is_some() || n.wbuf.is_some() || n.inflight > 0 || n.local_epoch > started {
            if let Some((cached, _)) = &n.attr {
                return *cached;
            }
        }
        n.attr = Some((a, Instant::now()));
        n.own_until = None;
        a
    }
    fn remember(&self, a: &pb::Attr) {
        let _ = self.fresh_attr(*a, self.now_epoch());
    }
    /// Send buffered writes then the merged setattr of one inode. ENOENT is ignored (file was unlinked while open).
    /// Flush for an implicit trigger (read/getattr/setattr/timer/forget/...). With write-behind a failure is remembered on the inode and
    /// reported by the next flush/fsync/close (POSIX), the triggering operation itself carries on.
    fn flush_ino(&self, ino: u64) -> io::Result<()> {
        match self.flush_ino_raw(ino) {
            Err(e) if self.opt.write => {
                let mut g = self.nodes.lock().unpoison();
                g.entry(ino).or_default().werr = Some(e.raw_os_error().unwrap_or(libc::EIO));
                swallow("write-behind-flush (reported at close/fsync)", &e);
                Ok(())
            }
            r => r,
        }
    }
    /// flush(2)/close/fsync: flush and report this inode's pending write error (EIO if the server refused data we had already acknowledged)
    fn flush_final(&self, ino: u64) -> io::Result<()> {
        self.flush_final_y(ino, true)
    }
    /// block store write-behind: close/release only STAGE (wait = false) unless `blocks,strict`; fsync and every implicit trigger wait for the commit
    fn blk_close_waits(&self) -> bool {
        let c = *self.stream.cfg.lock().unpoison();
        !c.blocks || c.blocks_strict
    }
    fn flush_final_y(&self, ino: u64, wait: bool) -> io::Result<()> {
        let r = self.flush_ino_raw_y(ino, wait);
        let sticky = self.nodes.lock().unpoison().get_mut(&ino).and_then(|n| n.werr.take());
        match (r, sticky) {
            (Err(e), _) => Err(e),
            (Ok(()), Some(en)) => Err(io::Error::from_raw_os_error(en)),
            (Ok(()), None) => Ok(()),
        }
    }
    /// before a namespace operation that could move or remove files with buffered data
    fn flush_dirty_all(&self) {
        let _p = phasetrace::span("flush_dirty_all");
        // block store: a namespace op names inodes, it does not need any open stream drained (staging a stream can seal a pack and upload+commit it on THIS thread, or wait for another thread's drain: in an earlier run of a parallel Rust build that was 47 % of the time of a rename and 95 % of an unlink): the streams are drained by their own close / fsync / exit
        if !self.blk_active() {
            self.stream_drain_every();
        }
        self.pf_drop_all();
        if !(self.opt.write || self.opt.setattr) {
            return;
        }
        // buffered data AND deferred attributes: rsync closes the temp file, then sets mode/mtime (deferred), then renames it into place: the rename must not overtake the attributes
        let all: Vec<u64> = self
            .nodes
            .lock()
            .unpoison()
            .iter()
            .filter(|(_, n)| n.wbuf.is_some() || n.pend.is_some())
            .map(|(i, _)| *i)
            .collect();
        for i in all {
            let _ = self.flush_ino(i);
        }
    }
    /// stream mode first (its blocks and the size publish come before anything else of this inode), then the buffered state. A stream error is sticky on
    /// the inode (reported by flush/fsync/close), like a write-behind failure.
    fn flush_ino_raw(&self, ino: u64) -> io::Result<()> {
        self.flush_ino_raw_y(ino, true)
    }
    fn flush_ino_raw_y(&self, ino: u64, wait: bool) -> io::Result<()> {
        if let Err(e) = self.stream_drain_y(ino, false, wait) {
            let mut g = self.nodes.lock().unpoison();
            g.entry(ino).or_default().werr = Some(e.raw_os_error().unwrap_or(libc::EIO));
            swallow("stream-drain (reported at close/fsync)", &e);
        }
        self.flush_ino_core(ino)
    }
    fn flush_ino_core(&self, ino: u64) -> io::Result<()> {
        // one flush at a time per inode, and later callers wait for an in-flight one (else a read could overtake the write)
        let lock = match self.nodes.lock().unpoison().get(&ino) {
            Some(n) => n.flush_lock.clone(),
            None => return Ok(()),
        };
        let _guard = lock.lock().unpoison();
        let (wb, pend) = {
            let mut g = self.nodes.lock().unpoison();
            match g.get_mut(&ino) {
                Some(n) => {
                    let t = (n.wbuf.take(), n.pend.take());
                    if t.0.is_some() || t.1.is_some() {
                        n.inflight += 1;
                    }
                    t
                }
                None => return Ok(()),
            }
        };
        let had_work = wb.is_some() || pend.is_some();
        let ctx = self.root_ctx();
        let mut res = Ok(());
        // create/write coalescing: buffered data + merged attributes of one inode go out as ONE atomic Batch (one server transaction instead of two)
        let (mut wb, mut pend) = (wb, pend);
        if self.opt.write && !self.batch_unsupported.load(Ordering::Relaxed) {
            if let (Some(w), Some(p)) = (&wb, &pend) {
                let ops = vec![
                    pb::BatchOp {
                        op: Some(batch::BOp::Write(pb::WriteOp {
                            ino,
                            offset: w.off,
                            data: w.data.clone(),
                            append: false,
                        })),
                    },
                    pb::BatchOp {
                        op: Some(batch::BOp::Setattr(pb::SetAttrOp {
                            ino,
                            mask: p.mask,
                            mode: p.mode,
                            uid: p.uid,
                            gid: p.gid,
                            size: 0,
                            atime_ns: p.atime_ns,
                            mtime_ns: p.mtime_ns,
                        })),
                    },
                ];
                trace(format_args!(
                    "FLUSH-BATCH ino={ino} off={} len={} mask={}",
                    w.off,
                    w.data.len(),
                    p.mask
                ));
                match self.plain_batch(&ops) {
                    Ok(results) => {
                        if let Some(a) = results.last().and_then(|r| r.attr) {
                            let mut g = self.nodes.lock().unpoison();
                            let n = g.entry(ino).or_default();
                            if n.pend.is_none() && n.wbuf.is_none() && n.inflight <= 1 {
                                n.attr = Some((a, Instant::now()));
                            }
                        }
                        wb = None;
                        pend = None;
                    }
                    Err(e) if e.raw_os_error() == Some(libc::ENOSYS) => {
                        eprintln!("bloom: server has no Batch RPC: write-behind falls back to Write + SetAttr");
                        self.batch_unsupported.store(true, Ordering::Relaxed);
                    }
                    Err(e) if e.raw_os_error() == Some(libc::ENOENT) => {
                        swallow("write-batch-enoent-ignored", &e);
                        wb = None;
                        pend = None;
                    }
                    Err(e) => {
                        res = Err(e);
                        wb = None;
                        pend = None;
                    }
                }
            }
        }
        if let Some(w) = &wb {
            trace(format_args!("FLUSH-WRITE ino={ino} off={} len={}", w.off, w.data.len()));
        }
        if let Some(w) = wb {
            wsize_note(w.data.len());
            let req = pb::WriteReq {
                ctx: self.ctx(&ctx),
                ino,
                offset: w.off,
                data: w.data,
                append: false,
            };
            match self.call("write", |mut c| {
                let req = req.clone();
                async move { c.write(req).await }
            }) {
                Ok(_) => {}
                Err(e) if e.raw_os_error() == Some(libc::ENOENT) => swallow("write-enoent-ignored", &e),
                Err(e) => res = Err(e),
            }
        }
        if let Some(p) = pend {
            let req = pb::SetAttrReq {
                ctx: self.ctx(&ctx),
                ino,
                mask: p.mask,
                mode: p.mode,
                uid: p.uid,
                gid: p.gid,
                size: 0,
                atime_ns: p.atime_ns,
                mtime_ns: p.mtime_ns,
            };
            match self.call("set_attr", |mut c| {
                let req = req.clone();
                async move { c.set_attr(req).await }
            }) {
                Ok(a) => {
                    let mut g = self.nodes.lock().unpoison();
                    let n = g.entry(ino).or_default();
                    if n.pend.is_none() && n.wbuf.is_none() && n.inflight <= 1 {
                        n.attr = Some((a, Instant::now()));
                    }
                }
                Err(e) if e.raw_os_error() == Some(libc::ENOENT) => swallow("setattr-enoent-ignored", &e),
                Err(e) => {
                    if res.is_ok() {
                        res = Err(e)
                    }
                }
            }
        }
        if had_work {
            let mut g = self.nodes.lock().unpoison();
            if let Some(n) = g.get_mut(&ino) {
                n.inflight -= 1;
                self.bump(n);
            }
        }
        res
    }
    /// nanoseconds since the epoch; a clock set before 1970 gives a negative time instead of a panic
    fn now_ns() -> i64 {
        match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
            Ok(d) => d.as_nanos() as i64,
            Err(e) => -(e.duration().as_nanos() as i64),
        }
    }
    /// A directory entry was added/removed under `parent`: update its cached mtime/ctime (and the nlink for dirs).
    fn touch_dir(&self, parent: u64, name: &str, add: Option<(u64, bool)>, removed_dir: bool) {
        let mut g = self.nodes.lock().unpoison();
        let n = g.entry(parent).or_default();
        n.local_epoch = self.epoch.fetch_add(1, Ordering::SeqCst) + 1;
        if let Some((a, _)) = n.attr.as_mut() {
            let t = Self::now_ns();
            a.mtime_ns = t;
            a.ctime_ns = t;
            if let Some((_, true)) = add {
                a.nlink += 1;
            }
            if removed_dir && a.nlink > 2 {
                a.nlink -= 1;
            }
        }
        self.own_mark(n);
        if let Some(names) = n.names.as_mut() {
            match add {
                Some((ino, _)) => {
                    names.insert(name.to_string(), ino);
                }
                None => {
                    names.remove(name);
                }
            }
        }
    }
}

impl GrpcFs {
    fn stat(a: &pb::Attr) -> crate::fsapi::stat64 {
        let mut st: crate::fsapi::stat64 = unsafe { std::mem::zeroed() };
        st.st_ino = a.ino;
        st.st_mode = a.mode as _;
        st.st_nlink = a.nlink as _;
        st.st_uid = a.uid;
        st.st_gid = a.gid;
        st.st_size = a.size as i64;
        st.st_blocks = a.blocks as i64;
        st.st_blksize = 4096;
        st.st_rdev = a.rdev as _;
        let t = |ns: i64| (ns.div_euclid(1_000_000_000), ns.rem_euclid(1_000_000_000));
        (st.st_atime, st.st_atime_nsec) = {
            let (s, n) = t(a.atime_ns);
            (s, n)
        };
        (st.st_mtime, st.st_mtime_nsec) = {
            let (s, n) = t(a.mtime_ns);
            (s, n)
        };
        (st.st_ctime, st.st_ctime_nsec) = {
            let (s, n) = t(a.ctime_ns);
            (s, n)
        };
        st
    }
    fn entry(&self, e: pb::Entry) -> Entry {
        self.core.entry_of(e)
    }
    fn batch_entry(&self, a: &pb::Attr, ttl: Duration) -> Entry {
        let mut a = *a;
        self.core.out_attr("batch_entry", &mut a);
        Entry {
            inode: a.ino,
            generation: a.generation,
            attr: Self::stat(&a),
            attr_flags: 0,
            attr_timeout: Self::nl_ttl(a.nlink, a.mode, ttl),
            entry_timeout: ttl,
        }
    }
    /// a multiply-linked file (not a directory): its attributes change when ANOTHER name is renamed over / unlinked / linked (a Batch result carries only the moved inode's attributes): the kernel must ask again every time (attr timeout 0)
    pub(crate) fn nl_ttl(nlink: u32, mode: u32, ttl: Duration) -> Duration {
        if nlink > 1 && mode & crate::fsapi::mode_bits::S_IFMT != crate::fsapi::mode_bits::S_IFDIR {
            Duration::ZERO
        } else {
            ttl
        }
    }
    fn attr_ttl_for(&self, ino: u64, mode: u32) -> Duration {
        if mode & crate::fsapi::mode_bits::S_IFMT == crate::fsapi::mode_bits::S_IFREG && self.core.coh.is_managed(ino) {
            Duration::ZERO
        } else {
            self.attr_ttl()
        }
    }
    pub(crate) fn read_impl<W: io::Write>(
        &self,
        ctx: Context,
        inode: u64,
        _h: u64,
        mut w: W,
        size: u32,
        offset: u64,
        _lo: Option<u64>,
        _f: u32,
    ) -> io::Result<usize> {
        crate::blocks::rd_hist(size);
        READ_REQS.fetch_add(1, Ordering::Relaxed);
        READ_BYTES.fetch_add(size as u64, Ordering::Relaxed);
        let _ps = phasetrace::span("fuse_read");
        let _og = opctx("read", &ctx, format!("ino={inode} fh={_h} off={offset} size={size}"));
        trace(format_args!("read ino={inode} off={offset} size={size}"));
        if self.core.opt.batch && self.core.bat_dirty(inode) {
            self.core.bat_sync().map_err(|e| {
                trace(format_args!("read ino={inode} sync ERR {e}"));
                e
            })?;
        }
        analyze::set_area(inode);
        {
            let _p = phasetrace::span("flush_ino");
            self.core.flush_ino(inode)?;
        }
        let c = &self.core;
        // block store: a small file is served from its plan + the block cache (siblings of a listed directory share one plan call and the blocks they share)
        if c.blk_cfg_on() {
            match c.blk_read(&ctx, inode, offset, size as usize) {
                Ok(Some(d)) => {
                    w.write_all(&d)?;
                    return Ok(d.len());
                }
                Ok(None) => {}
                Err(e) if e.raw_os_error() == Some(libc::EIO) => {
                    return Err(e);
                } // BLOOM_READ_VERIFY mismatch: loud, never replaced by the plain Read
                Err(e) => {
                    swallow("block read (the plain Read follows)", &e);
                }
            }
        }
        // read prefetch: a file that is being read sequentially is answered from blocks fetched ahead (opt-in)
        if let Some(d) = {
            let _p = phasetrace::span("pf_serve");
            c.pf_serve(&ctx, inode, offset, size as usize)
        } {
            let _p = phasetrace::span("reply_copy");
            w.write_all(&d)?;
            return Ok(d.len());
        }
        let _dl = phasetrace::span("direct_read");
        let mut done = 0usize;
        while done < size as usize {
            let want = (size as usize - done).min(1 << 20);
            let off = offset + done as u64;
            if let Some(d) = c.ra_take(inode, off, want) {
                w.write_all(&d)?;
                done += d.len();
                c.ra_touch(inode, offset + done as u64);
                if d.is_empty() {
                    break;
                } // buffered EOF; a partial hit simply continues with the next chunk (a short read would look like EOF to the kernel)
                continue;
            }
            let seq = want >= 4096 && c.ra_is_seq(inode, off);
            let len = if seq {
                want.max(c.ra_kb * 1024).min(1 << 20)
            } else {
                want
            } as u32;
            let req = pb::ReadReq {
                ctx: c.ctx(&ctx),
                ino: inode,
                offset: off,
                len,
            };
            let r = c
                .call("read", |mut cl| {
                    let req = req.clone();
                    async move { cl.read(req).await }
                })
                .map_err(|e| {
                    trace(format_args!("read ino={inode} off={offset} ERR {e}"));
                    e
                })?;
            let served = r.data.len().min(want);
            w.write_all(&r.data[..served])?;
            done += served;
            if r.data.len() > want {
                c.ra_note(
                    inode,
                    off + served as u64,
                    Some((off + served as u64, r.data[served..].to_vec(), r.eof)),
                );
            } else if seq && r.eof && r.data.len() <= want {
                c.ra_note(
                    inode,
                    off + served as u64,
                    Some((off + served as u64, Vec::new(), true)),
                );
            } else {
                c.ra_note(inode, off + served as u64, None);
            }
            if (r.eof && r.data.len() <= want) || r.data.is_empty() || (r.data.len() as u32) < len {
                break;
            }
        }
        Ok(done)
    }
    pub(crate) fn lookup_impl(&self, ctx: Context, parent: u64, n: &CStr) -> io::Result<Entry> {
        let _og = opctx("lookup", &ctx, format!("parent={parent} {:?}", n));
        trace(format_args!("lookup parent={parent} {:?}", n));
        let nm = name(n)?;
        let c = &self.core;
        if nm.starts_with(".bloom-mark-") {
            c.mark(&nm);
            return Err(io::Error::from_raw_os_error(libc::ENOENT));
        } // `ls <mountpoint>/.bloom-mark-<label>` = a timeline marker for measurement scripts (prints a MARK line)
        analyze::set_area_for_name(parent, &nm);
        let r = (|| -> io::Result<Entry> {
            if c.opt.batch {
                return c.bat_lookup(&ctx, parent, &nm);
            }
            if c.opt.neg {
                // directory whose full content we know (created by us): an absent name is ENOENT without a round trip
                let g = c.nodes.lock().unpoison();
                if let Some(names) = g.get(&parent).and_then(|n| n.names.as_ref()) {
                    if !names.contains_key(&nm) {
                        return Err(io::Error::from_raw_os_error(libc::ENOENT));
                    }
                }
            }
            let started = c.now_epoch();
            let req = pb::LookupReq {
                ctx: c.ctx(&ctx),
                parent,
                name: nm.clone(),
            };
            if nm.starts_with(".bloom-del-") {
                return Err(io::Error::from_raw_os_error(libc::ENOENT));
            }
            let mut e = c.call("lookup", |mut cl| {
                let req = req.clone();
                async move { cl.lookup(req).await }
            })?;
            c.plain_know(parent, &nm, e.ino);
            c.plain_ref(e.ino);
            if journal_name(&nm) {
                c.coh.mark_managed(e.ino);
            }
            if let Some(a) = e.attr.take() {
                e.attr = Some(c.fresh_attr(a, started));
            }
            Ok(self.entry(e))
        })();
        analyze::lookup(parent, &nm, r.as_ref().ok().map(|e| e.inode));
        r
    }
    fn getattr_impl(&self, ctx: Context, inode: u64, h: Option<u64>) -> io::Result<(crate::fsapi::stat64, Duration)> {
        let _og = opctx("getattr", &ctx, format!("ino={inode} fh={h:?}"));
        trace(format_args!("getattr ino={inode} fh={}", h.is_some()));
        let c = &self.core;
        analyze::getattr(inode);
        // stream mode: the attributes we track already include the queued bytes; no drain, no RPC
        if c.stream_streaming(inode) {
            let g = c.nodes.lock().unpoison();
            if let Some((a, _)) = g.get(&inode).and_then(|n| n.attr.as_ref()) {
                return Ok((Self::stat(a), self.attr_ttl_for(inode, a.mode)));
            }
        }
        // block store write-behind: a closed file whose bytes are staged but not committed has its written size only in this mount: the server and the Batch overlay (batch.rs: the in-memory view of queued, unsent operations) still say 0 (mmap of the object file would get a zero length)
        if let Some(ws) = c.blk_written_size(inode).filter(|_| c.blk_has_staged(inode)) {
            let base = {
                let g = c.nodes.lock().unpoison();
                g.get(&inode).and_then(|n| n.attr.as_ref().map(|(a, _)| *a))
            };
            let base = match base {
                Some(a) => Some(a),
                None if c.opt.batch => c.bat_getattr(&ctx, inode)?,
                None => None,
            };
            if let Some(mut a) = base {
                a.size = a.size.max(ws);
                return Ok((Self::stat(&a), self.attr_ttl_for(inode, a.mode)));
            }
        }
        if c.opt.batch {
            if let Some(a) = c.bat_getattr(&ctx, inode)? {
                return Ok((Self::stat(&a), c.bat_ttl()));
            }
        }
        if c.opt.attr || c.opt.write {
            let g = c.nodes.lock().unpoison();
            if let Some(n) = g.get(&inode) {
                if let Some((a, t)) = &n.attr {
                    // a file with pending data/attributes of THIS mount (write-behind): its tracked attributes already include them, no flush and no RPC
                    if n.pend.is_some() || n.wbuf.is_some() || (c.opt.attr && t.elapsed() < self.attr_ttl()) {
                        return Ok((Self::stat(a), self.attr_ttl_for(inode, a.mode)));
                    }
                }
            }
        }
        if c.own_on() && !c.opt.attr && !c.coh.is_managed(inode) {
            // (a file with pending data/attributes was answered above)
            let g = c.nodes.lock().unpoison();
            if let Some(n) = g.get(&inode) {
                if let (Some(u), Some((a, _))) = (n.own_until, &n.attr) {
                    let now = Instant::now();
                    if u > now {
                        OWN_HITS.fetch_add(1, Ordering::Relaxed);
                        return Ok((Self::stat(a), (u - now).min(self.attr_ttl())));
                    }
                }
            }
        }
        // block store: a file this mount is still writing (open stream) or that has staged, uncommitted bytes is NOT drained and committed just to answer a stat: the size this mount wrote is known locally (stream / staged-size map), the rest of the attributes come from the server
        if c.blk_cfg_on() && (c.stream_streaming(inode) || c.blk_has_staged(inode)) {
            let started = c.now_epoch();
            let req = pb::GetAttrReq {
                ctx: c.ctx(&ctx),
                ino: inode,
            };
            let a = c.call("get_attr", |mut cl| {
                let req = req.clone();
                async move { cl.get_attr(req).await }
            })?;
            let mut a = c.fresh_attr(a, started);
            c.out_attr("getattr_open_or_staged", &mut a);
            return Ok((Self::stat(&a), self.attr_ttl_for(inode, a.mode)));
        }
        c.flush_ino(inode)?;
        let started = c.now_epoch();
        let req = pb::GetAttrReq {
            ctx: c.ctx(&ctx),
            ino: inode,
        };
        let a = c.call("get_attr", |mut cl| {
            let req = req.clone();
            async move { cl.get_attr(req).await }
        })?;
        let a = c.fresh_attr(a, started);
        Ok((Self::stat(&a), self.attr_ttl_for(inode, a.mode)))
    }
    fn attr_ttl(&self) -> Duration {
        match self.core.coh.ttl_override() {
            x if x >= 0 => Duration::from_millis(x as u64),
            _ => Duration::from_secs(1),
        }
    }
}

/// The FUSE options this file system asks the kernel for. `coherent`: a `--coherent` mode is on (cached pages are dropped when a file changed).
///
/// Every directory page is read with READDIRPLUS (names *and* attributes), never with READDIRPLUS_AUTO. With AUTO the kernel asks for
/// attributes only on the first page of a directory (about 25 entries) and on pages read after a lookup in it; a program that lists a
/// whole directory before looking at its entries (`find`, `ls -l`, `du`) then needs one LOOKUP round trip per entry past the first
/// page. AUTO spares a file system the cost of fetching attributes; here they cost nothing more: the listing the mount gets when the
/// directory is opened (ReadDir) already carries every entry's attributes.
fn fuse_init_options(coherent: bool) -> FsOptions {
    let mut o = FsOptions::ASYNC_READ
        | FsOptions::BIG_WRITES
        | FsOptions::PARALLEL_DIROPS
        | FsOptions::DO_READDIRPLUS
        | FsOptions::MAX_PAGES;
    if coherent {
        o |= FsOptions::AUTO_INVAL_DATA;
    }
    o
}

impl FileSystem for GrpcFs {
    fn init(&self, _c: FsOptions) -> io::Result<FsOptions> {
        Ok(fuse_init_options(self.core.coh.mode() > 0))
    }
    fn supports_locks(&self) -> bool {
        self.core.locks.is_some()
    }
    fn getlk(
        &self,
        ctx: Context,
        inode: u64,
        _h: u64,
        owner: u64,
        lock: LockRange,
        _flags: u32,
    ) -> io::Result<LockRange> {
        let _og = opctx("getlk", &ctx, format!("ino={inode} owner={owner:#x} {lock:?}"));
        self.core.fs_getlk(&ctx, inode, owner, lock)
    }
    fn setlk(&self, ctx: Context, inode: u64, _h: u64, owner: u64, lock: LockRange, flags: u32) -> io::Result<()> {
        let _og = opctx(
            "setlk",
            &ctx,
            format!("ino={inode} owner={owner:#x} {lock:?} flags={flags:#x}"),
        );
        self.core.fs_setlk(&ctx, inode, owner, lock, flags, false)
    }
    fn setlkw(&self, ctx: Context, inode: u64, _h: u64, owner: u64, lock: LockRange, flags: u32) -> io::Result<()> {
        let _og = opctx(
            "setlkw",
            &ctx,
            format!("ino={inode} owner={owner:#x} {lock:?} flags={flags:#x}"),
        );
        self.core.fs_setlk(&ctx, inode, owner, lock, flags, true)
    }
    fn lookup(&self, ctx: Context, parent: u64, n: &CStr) -> io::Result<Entry> {
        let r = self.lookup_impl(ctx, parent, n);
        if let Ok(e) = &r {
            self.core.path_note(parent, n, e.inode);
        }
        if let Ok(e) = &r {
            if self.core.blk_cfg_on() {
                let nm = n.to_string_lossy();
                if (art_like(&nm) || nm == "full.rmeta") && ART_TRACE.fetch_add(1, Ordering::Relaxed) < 600 {
                    eprintln!(
                        "bloom: LOOKUP parent={parent} name={nm} ino={} size={}",
                        e.inode, e.attr.st_size
                    );
                }
            }
        }
        // diagnostics (block store): a failed look-up of a build artifact (a dependent compile opens its inputs by name)
        // a look-up that fails for a build artifact THIS mount already created or renamed into place: a dependent compile opens its inputs by name
        if let Err(e) = &r {
            if self.core.blk_cfg_on() {
                let nm = n.to_string_lossy();
                if art_like(&nm) && art_seen(&nm) && ART_TRACE.fetch_add(1, Ordering::Relaxed) < 300 {
                    eprintln!(
                        "bloom: LOOKUPERR parent={parent} name={nm} err={e} (the name was created/renamed here before)"
                    );
                }
            }
        }
        r
    }
    fn getattr(&self, ctx: Context, inode: u64, h: Option<u64>) -> io::Result<(crate::fsapi::stat64, Duration)> {
        if self.core.blk_refused(inode).is_some() {
            return Err(io::Error::from_raw_os_error(libc::EIO));
        } // the server refused this file's data: no attribute of a file that is not stored
        let (mut st, ttl) = self.getattr_impl(ctx, inode, h)?;
        // block store: whatever path answered (node attributes, Batch overlay, server), a regular file with staged, uncommitted bytes is at least as big as this mount wrote it (the kernel maps the file with the size of this reply)
        if (crate::fsapi::mode_bits::of(st.st_mode)) & crate::fsapi::mode_bits::S_IFMT
            == crate::fsapi::mode_bits::S_IFREG
        {
            if let Some(ps) = self
                .core
                .blk_pubsize(inode, st.st_ctime * 1_000_000_000 + st.st_ctime_nsec)
            {
                if (st.st_size as u64) < ps {
                    st.st_size = ps as i64;
                    st.st_blocks = ps.div_ceil(512) as i64;
                }
            }
        }
        if (crate::fsapi::mode_bits::of(st.st_mode)) & crate::fsapi::mode_bits::S_IFMT
            == crate::fsapi::mode_bits::S_IFREG
        {
            if let Some(ws) = self
                .core
                .blk_written_size(inode)
                .filter(|_| self.core.blk_has_staged(inode))
            {
                if (st.st_size as u64) < ws {
                    st.st_size = ws as i64;
                    st.st_blocks = ws.div_ceil(512) as i64;
                }
            }
        }
        if (crate::fsapi::mode_bits::of(st.st_mode)) & crate::fsapi::mode_bits::S_IFMT
            == crate::fsapi::mode_bits::S_IFREG
        {
            // times: at the write / at an own change, never backwards
            let (mut m, mut c) = (
                st.st_mtime * 1_000_000_000 + st.st_mtime_nsec,
                st.st_ctime * 1_000_000_000 + st.st_ctime_nsec,
            );
            self.core.blk_stamp_times(inode, &mut m, &mut c);
            st.st_mtime = m.div_euclid(1_000_000_000);
            st.st_mtime_nsec = m.rem_euclid(1_000_000_000);
            st.st_ctime = c.div_euclid(1_000_000_000);
            st.st_ctime_nsec = c.rem_euclid(1_000_000_000);
        }
        if st.st_size == 0
            && (crate::fsapi::mode_bits::of(st.st_mode)) & crate::fsapi::mode_bits::S_IFMT
                == crate::fsapi::mode_bits::S_IFREG
            && self.core.blk_touched(inode)
        {
            let c = &self.core;
            let na = c
                .nodes
                .lock()
                .unpoison()
                .get(&inode)
                .and_then(|n| n.attr.as_ref().map(|(a, t)| (a.size, t.elapsed().as_millis())));
            eprintln!(
                "bloom: ZERO ino={inode} fh={} staged={} wsize={:?} node_attr(size,age_ms)={na:?} streaming={} recent={:?}",
                h.is_some(),
                c.blk_has_staged(inode),
                c.blk_written_size(inode),
                c.stream_streaming(inode),
                c.blk_recent_get(inode).map(|r| r.0)
            );
        }
        // unlinked while open and kept under a hidden name: POSIX says nlink 0
        if self.core.bat.cfg.hidden && self.core.bat_is_orphan(inode) {
            st.st_nlink = 0;
        }
        let ttl = Self::nl_ttl(st.st_nlink as u32, crate::fsapi::mode_bits::of(st.st_mode), ttl);
        Ok((st, ttl))
    }
    fn setattr(
        &self,
        ctx: Context,
        inode: u64,
        attr: crate::fsapi::stat64,
        h: Option<u64>,
        valid: SetattrValid,
    ) -> io::Result<(crate::fsapi::stat64, Duration)> {
        let _og = opctx("setattr", &ctx, format!("ino={inode}"));
        self.core.ro()?;
        self.core.ra_drop(inode);
        trace(format_args!("setattr ino={inode} fh={} valid={:?}", h.is_some(), valid));
        let c = &self.core;
        if valid.contains(SetattrValid::SIZE) {
            c.stream_barrier(inode);
            c.blk_forget_recent(inode);
            c.blk_invalidate_plan(inode);
        }
        if valid.contains(SetattrValid::SIZE) {
            c.blk_extend_tail(&ctx, inode, attr.st_size as u64)?;
        }
        c.blk_forget_ctime(inode);
        c.blk_note_own_change(inode);
        if valid.contains(SetattrValid::MTIME) {
            c.blk_note_mtime(inode, attr.st_mtime * 1_000_000_000 + attr.st_mtime_nsec);
        }
        // KILLPRIV_V2: chown / truncate by another user clears setuid/setgid; the kernel leaves that to us
        c.kp_forget(inode); // an own chmod / chown / truncate / times change: the mode may have changed
        if valid.contains(SetattrValid::KILL_SUIDGID) && !valid.contains(SetattrValid::MODE) {
            c.kill_suidgid_force(&ctx, inode)?;
        }
        // chown to the owner it already has (SQLite fchown()s its journal after create): nothing to tell the server
        if !c.opt.batch
            && (valid - (SetattrValid::UID | SetattrValid::GID | SetattrValid::KILL_SUIDGID)).is_empty()
            && !valid.is_empty()
        {
            if let Some((a, _)) = c.nodes.lock().unpoison().get(&inode).and_then(|n| n.attr) {
                let uid_ok = !valid.contains(SetattrValid::UID) || attr.st_uid == a.uid;
                let gid_ok = !valid.contains(SetattrValid::GID) || attr.st_gid == a.gid;
                if uid_ok && gid_ok && a.mode & 0o6000 == 0 {
                    return Ok((Self::stat(&a), self.attr_ttl_for(inode, a.mode)));
                }
            }
        }
        let now = Core::now_ns();
        let mut mask = 0;
        if valid.contains(SetattrValid::MODE) {
            mask |= 1;
        }
        if valid.contains(SetattrValid::UID) {
            mask |= 2;
        }
        if valid.contains(SetattrValid::GID) {
            mask |= 4;
        }
        if valid.contains(SetattrValid::SIZE) {
            mask |= 8;
        }
        let mut atime_ns = attr.st_atime * 1_000_000_000 + attr.st_atime_nsec;
        let mut mtime_ns = attr.st_mtime * 1_000_000_000 + attr.st_mtime_nsec;
        if valid.contains(SetattrValid::ATIME) {
            mask |= 16;
        }
        // UTIME_NOW: the server clock (mask bit 64 / 128) when BLOOM_UTIME_SERVER_NOW=1 (the server in this repository implements those bits); else our clock with the explicit bits
        let srv_now = !c.opt.batch && std::env::var("BLOOM_UTIME_SERVER_NOW").map_or(true, |v| v != "0");
        if valid.contains(SetattrValid::ATIME_NOW) {
            if srv_now {
                mask |= 64;
            } else {
                mask |= 16;
                atime_ns = now;
            }
        }
        if valid.contains(SetattrValid::MTIME) {
            mask |= 32;
        }
        if valid.contains(SetattrValid::MTIME_NOW) {
            if srv_now {
                mask |= 128;
            } else {
                mask |= 32;
                mtime_ns = now;
            }
        }
        if c.opt.batch {
            let mut a = c.bat_setattr(
                &ctx,
                inode,
                mask,
                crate::fsapi::mode_bits::of(attr.st_mode),
                attr.st_uid,
                attr.st_gid,
                attr.st_size as u64,
                atime_ns,
                mtime_ns,
            )?;
            // block store: the reply is cached by the kernel for the attribute timeout. A file written a moment ago (cp -a sets the mtime right after the close) has its bytes in the stream or staged in the pack, and the Batch overlay's attribute still says size 0: the reply must carry the size this mount wrote, like getattr / lookup / readdirplus do
            if ctime_trace() {
                eprintln!(
                    "bloom: CTIME op=setattr ino={inode} valid={:?} ctime_ns={} mtime_ns={} size={}",
                    valid, a.ctime_ns, a.mtime_ns, a.size
                );
            }
            if !valid.contains(SetattrValid::SIZE) {
                c.out_attr("setattr", &mut a);
            }
            return Ok((Self::stat(&a), c.bat_ttl()));
        }
        if c.opt.setattr && mask & 8 == 0 && !c.coh.is_managed(inode) {
            // defer + merge mode/owner/times; sent at flush/release/fsync (or after 300 ms) as ONE setattr
            let mut g = c.nodes.lock().unpoison();
            if let Some(n) = g.get_mut(&inode) {
                if let Some((a, t)) = n.attr.as_mut() {
                    let p = n.pend.get_or_insert(Pend {
                        mask: 0,
                        mode: 0,
                        uid: 0,
                        gid: 0,
                        atime_ns: 0,
                        mtime_ns: 0,
                        since: Instant::now(),
                    });
                    if mask & 1 != 0 {
                        p.mode = (crate::fsapi::mode_bits::of(attr.st_mode)) & 0o7777;
                        a.mode = (a.mode & crate::fsapi::mode_bits::S_IFMT) | p.mode;
                    }
                    if mask & 2 != 0 {
                        p.uid = attr.st_uid;
                        a.uid = attr.st_uid;
                    }
                    if mask & 4 != 0 {
                        p.gid = attr.st_gid;
                        a.gid = attr.st_gid;
                    }
                    if mask & 16 != 0 {
                        p.atime_ns = atime_ns;
                        a.atime_ns = atime_ns;
                    }
                    if mask & 32 != 0 {
                        p.mtime_ns = mtime_ns;
                        a.mtime_ns = mtime_ns;
                    }
                    p.mask |= mask;
                    a.ctime_ns = now;
                    *t = Instant::now();
                    let st = Self::stat(a);
                    c.bump(n);
                    return Ok((st, self.attr_ttl()));
                }
            }
        }
        c.flush_ino(inode)?;
        let req = pb::SetAttrReq {
            ctx: c.ctx(&ctx),
            ino: inode,
            mask,
            mode: (crate::fsapi::mode_bits::of(attr.st_mode)) & 0o7777,
            uid: attr.st_uid,
            gid: attr.st_gid,
            size: attr.st_size as u64,
            atime_ns,
            mtime_ns,
        };
        analyze::set_area(inode);
        let a = c.call("set_attr", |mut cl| {
            let req = req.clone();
            async move { cl.set_attr(req).await }
        })?;
        c.remember(&a);
        analyze::mutate_ino(inode);
        if let Some(n) = c.nodes.lock().unpoison().get_mut(&inode) {
            c.own_mark(n);
        }
        Ok((Self::stat(&a), self.attr_ttl()))
    }
    fn readlink(&self, ctx: Context, inode: u64) -> io::Result<Vec<u8>> {
        let _og = opctx("readlink", &ctx, format!("ino={inode}"));
        if self.core.opt.batch {
            if let Some(t) = self.core.bat_readlink(inode) {
                return Ok(dec_name(&t));
            }
        }
        let req = pb::GetAttrReq {
            ctx: self.core.ctx(&ctx),
            ino: inode,
        };
        self.core
            .call("read_link", |mut c| {
                let req = req.clone();
                async move { c.read_link(req).await }
            })
            .map(|r| dec_name(&r.target))
    }
    fn symlink(&self, ctx: Context, linkname: &CStr, parent: u64, n: &CStr, _e: Extensions) -> io::Result<Entry> {
        let r = (|| -> io::Result<Entry> {
            let _og = opctx("symlink", &ctx, format!("parent={parent} {:?}", n));
            self.core.ro()?;
            let nm = name(n)?;
            if self.core.opt.batch {
                let a = self.core.bat_create(
                    &ctx,
                    parent,
                    &nm,
                    crate::fsapi::mode_bits::S_IFLNK | 0o777,
                    Some(target(linkname)?),
                )?;
                return Ok(self.batch_entry(&a, self.core.bat_ttl()));
            }
            let req = pb::SymlinkReq {
                ctx: self.core.ctx(&ctx),
                parent,
                name: nm.clone(),
                target: target(linkname)?,
            };
            analyze::set_area(parent);
            let e = self.core.call("symlink", |mut c| {
                let req = req.clone();
                async move { c.symlink(req).await }
            })?;
            if let Some(a) = &e.attr {
                self.core.remember(a);
                if let Some(n) = self.core.nodes.lock().unpoison().get_mut(&e.ino) {
                    self.core.own_mark(n);
                }
            }
            self.core.plain_ref(e.ino);
            self.core.touch_dir(parent, &nm, Some((e.ino, false)), false);
            Ok(self.entry(e))
        })();
        if let Ok(e) = &r {
            self.core.path_note(parent, n, e.inode);
        }
        r
    }
    fn mkdir(&self, ctx: Context, parent: u64, n: &CStr, mode: u32, umask: u32, _e: Extensions) -> io::Result<Entry> {
        let r = (|| -> io::Result<Entry> {
            let _og = opctx("mkdir", &ctx, format!("parent={parent} {:?}", n));
            self.core.ro()?;
            let nm = name(n)?;
            trace(format_args!("mkdir parent={parent} {nm}"));
            if self.core.opt.batch {
                let a = self.core.bat_create(
                    &ctx,
                    parent,
                    &nm,
                    crate::fsapi::mode_bits::S_IFDIR | (mode & !umask & 0o7777),
                    None,
                )?;
                return Ok(self.batch_entry(&a, self.core.bat_ttl()));
            }
            let req = pb::MkdirReq {
                ctx: self.core.ctx(&ctx),
                parent,
                name: nm.clone(),
                mode: mode & !umask & 0o7777,
            };
            analyze::set_area(parent);
            let e = self.core.call("mkdir", |mut c| {
                let req = req.clone();
                async move { c.mkdir(req).await }
            })?;
            if let Some(a) = &e.attr {
                self.core.remember(a);
                if let Some(n) = self.core.nodes.lock().unpoison().get_mut(&e.ino) {
                    self.core.own_mark(n);
                }
            }
            // a directory we just created is empty and known to us: remember its (complete) name set
            self.core.nodes.lock().unpoison().entry(e.ino).or_default().names = Some(HashMap::new());
            self.core.plain_ref(e.ino);
            self.core.touch_dir(parent, &nm, Some((e.ino, true)), false);
            analyze::mutate_name(parent, &nm, Some(e.ino));
            Ok(self.entry(e))
        })();
        if let Ok(e) = &r {
            self.core.path_note(parent, n, e.inode);
        }
        r
    }
    fn mknod(
        &self,
        ctx: Context,
        parent: u64,
        n: &CStr,
        mode: u32,
        rdev: u32,
        umask: u32,
        _e: Extensions,
    ) -> io::Result<Entry> {
        let r = (|| -> io::Result<Entry> {
            let _og = opctx(
                "mknod",
                &ctx,
                format!("parent={parent} {:?} mode={mode:o} rdev={rdev:#x}", n),
            );
            self.core.ro()?;
            let nm = name(n)?;
            let c = &self.core;
            let ty = mode & crate::fsapi::mode_bits::S_IFMT;
            if ty == crate::fsapi::mode_bits::S_IFREG || ty == 0 {
                if c.opt.batch {
                    let a = c.bat_create(
                        &ctx,
                        parent,
                        &nm,
                        crate::fsapi::mode_bits::S_IFREG | (mode & !umask & 0o7777),
                        None,
                    )?;
                    return Ok(self.batch_entry(&a, c.bat_ttl()));
                }
                let req = pb::CreateReq {
                    ctx: c.ctx(&ctx),
                    parent,
                    name: nm.clone(),
                    mode: mode & !umask & 0o7777,
                    flags: 0,
                    excl: true,
                };
                let e = c.call("create", |mut cl| {
                    let req = req.clone();
                    async move { cl.create(req).await }
                })?;
                if let Some(a) = &e.attr {
                    c.remember(a);
                    if let Some(n) = c.nodes.lock().unpoison().get_mut(&e.ino) {
                        c.own_mark(n);
                    }
                }
                c.plain_ref(e.ino);
                c.touch_dir(parent, &nm, Some((e.ino, false)), false);
                return Ok(self.entry(e));
            }
            if !matches!(
                ty,
                crate::fsapi::mode_bits::S_IFIFO
                    | crate::fsapi::mode_bits::S_IFSOCK
                    | crate::fsapi::mode_bits::S_IFCHR
                    | crate::fsapi::mode_bits::S_IFBLK
            ) {
                return Err(io::Error::from_raw_os_error(libc::EINVAL));
            }
            // fifo / socket / device nodes: a direct Mknod RPC (the Batch queue is flushed first to keep the order)
            if c.opt.batch {
                c.bat_sync()?;
            }
            let req = pb::MknodReq {
                ctx: c.ctx(&ctx),
                parent,
                name: nm.clone(),
                mode: ty | (mode & !umask & 0o7777),
                rdev,
            };
            let e = c.call("mknod", |mut cl| {
                let req = req.clone();
                async move { cl.mknod(req).await }
            })?;
            if let Some(a) = &e.attr {
                c.remember(a);
            }
            if c.opt.batch {
                c.bat_note_direct(parent, &nm, e.ino, e.attr.as_ref());
            } else {
                c.plain_ref(e.ino);
            }
            c.touch_dir(parent, &nm, Some((e.ino, false)), false);
            analyze::mutate_name(parent, &nm, Some(e.ino));
            Ok(self.entry(e))
        })();
        if let Ok(e) = &r {
            self.core.path_note(parent, n, e.inode);
        }
        r
    }
    fn link(&self, ctx: Context, inode: u64, newparent: u64, newname: &CStr) -> io::Result<Entry> {
        let r = (|| -> io::Result<Entry> {
            self.core.blk_forget_ctime(inode);
            let _og = opctx("link", &ctx, format!("ino={inode} -> {newparent}/{:?}", newname));
            self.core.ro()?;
            let nm = name(newname)?;
            let c = &self.core;
            c.stream_barrier(inode);
            if c.opt.batch {
                if let Some(e) = c.bat_link(inode, newparent, &nm)? {
                    if ctime_trace() {
                        eprintln!(
                            "bloom: CTIME op=link ino={inode} -> {newparent}/{nm} ctime_ns={}",
                            e.attr.st_ctime * 1_000_000_000 + e.attr.st_ctime_nsec
                        );
                    }
                    return Ok(e);
                }
                c.bat_sync()?;
            } else {
                c.flush_ino(inode)?;
            }
            let req = pb::LinkReq {
                ctx: c.ctx(&ctx),
                ino: inode,
                new_parent: newparent,
                new_name: nm.clone(),
            };
            let e = c.call("link", |mut cl| {
                let req = req.clone();
                async move { cl.link(req).await }
            })?;
            c.blk_forget_ctime(inode); // after the RPC: nlink and ctime of the linked inode moved
            if let Some(a) = &e.attr {
                c.remember(a);
            }
            if c.opt.batch {
                c.bat_note_direct(newparent, &nm, e.ino, e.attr.as_ref());
            } else {
                c.plain_ref(e.ino);
                c.plain_know(newparent, &nm, e.ino);
            }
            c.touch_dir(newparent, &nm, Some((e.ino, false)), false);
            analyze::mutate_name(newparent, &nm, None);
            Ok(self.entry(e))
        })();
        if let Ok(e) = &r {
            self.core.path_note(newparent, newname, e.inode);
        }
        r
    }
    fn unlink(&self, ctx: Context, parent: u64, n: &CStr) -> io::Result<()> {
        self.core.blk_forget_all_ctimes(); // the unlinked file's nlink / ctime moved
        let _og = opctx("unlink", &ctx, format!("parent={parent} {:?}", n));
        self.core.ro()?;
        let nm = name(n)?;
        trace(format_args!("unlink parent={parent} {nm}"));
        if ctime_trace() {
            eprintln!(
                "bloom: CTIME op=unlink parent={parent} name={nm} at_ns={}",
                Core::now_ns()
            );
        }
        self.core.flush_dirty_all();
        if self.core.opt.batch {
            if self.core.bat_remove(&ctx, parent, &nm, false)? {
                // SQLite's COMMIT point in rollback-journal mode is the deletion of the journal: make it durable before unlink() returns
                if journal_name(&nm) {
                    self.core.bat_flush(true)?;
                }
                return Ok(());
            }
            self.core.bat_sync()?;
            self.core.bat_drop_retained();
        }
        if !self.core.opt.batch && self.core.plain_unlink(&ctx, parent, &nm)? {
            self.core.touch_dir(parent, &nm, None, false);
            return Ok(());
        }
        let req = pb::NameReq {
            ctx: self.core.ctx(&ctx),
            parent,
            name: nm.clone(),
        };
        analyze::set_area(parent);
        self.core
            .call("unlink", |mut c| {
                let req = req.clone();
                async move { c.unlink(req).await }
            })
            .map(|_| ())?;
        self.core.touch_dir(parent, &nm, None, false);
        self.core.blk_forget_all_ctimes(); // the unlinked name's inode: nlink / ctime moved by the RPC just executed
        analyze::mutate_name(parent, &nm, None);
        Ok(())
    }
    fn rmdir(&self, ctx: Context, parent: u64, n: &CStr) -> io::Result<()> {
        let _og = opctx("rmdir", &ctx, format!("parent={parent} {:?}", n));
        self.core.ro()?;
        let nm = name(n)?;
        trace(format_args!("rmdir parent={parent} {nm}"));
        self.core.flush_dirty_all();
        if self.core.opt.batch {
            if self.core.bat_remove(&ctx, parent, &nm, true)? {
                return Ok(());
            }
            self.core.bat_sync()?;
            self.core.bat_drop_retained();
        }
        if self.core.protect_rmdir(&ctx, parent, &nm)? {
            self.core.touch_dir(parent, &nm, None, true);
            return Ok(());
        }
        let req = pb::NameReq {
            ctx: self.core.ctx(&ctx),
            parent,
            name: nm.clone(),
        };
        analyze::set_area(parent);
        let snap = batch::hidden_snap();
        let mut r = self
            .core
            .call("rmdir", |mut c| {
                let req = req.clone();
                async move { c.rmdir(req).await }
            })
            .map(|_| ());
        if matches!(&r, Err(e) if e.raw_os_error() == Some(libc::ENOTEMPTY))
            && self.core.plain_rmdir_clean(&ctx, parent, &nm, snap)?
        {
            r = self
                .core
                .call("rmdir", |mut c| {
                    let req = req.clone();
                    async move { c.rmdir(req).await }
                })
                .map(|_| ());
        }
        r?;
        self.core.touch_dir(parent, &nm, None, true);
        analyze::mutate_name(parent, &nm, None);
        Ok(())
    }
    fn rename(&self, ctx: Context, od: u64, on: &CStr, nd: u64, nn: &CStr, flags: u32) -> io::Result<()> {
        let r = (|| -> io::Result<()> {
            if self.core.blk_cfg_on() {
                let nm = nn.to_string_lossy();
                art_note(&nm);
                if art_like(&nm) && ART_TRACE.fetch_add(1, Ordering::Relaxed) < 300 {
                    eprintln!("bloom: RENAME {od}/{} -> {nd}/{nm} flags={flags}", on.to_string_lossy());
                }
            }
            self.core.blk_forget_all_ctimes(); // the moved (and a replaced) file's ctime moved
            let _og = opctx("rename", &ctx, format!("{od}/{:?} -> {nd}/{:?} flags={flags}", on, nn));
            self.core.ro()?;
            // renameat2 flags (kernel ABI): NOREPLACE 1, EXCHANGE 2, WHITEOUT 4. NOREPLACE and WHITEOUT may be combined (overlayfs does), EXCHANGE excludes both (the kernel refuses it
            // too); any other bit is EINVAL. Never ENOSYS: the kernel latches fc->no_rename2 on ENOSYS and then refuses EVERY later renameat2 flag on the whole mount.
            const RN_NOREPLACE: u32 = 1;
            const RN_EXCHANGE: u32 = 2;
            const RN_WHITEOUT: u32 = 4;
            if flags & !(RN_NOREPLACE | RN_EXCHANGE | RN_WHITEOUT) != 0
                || (flags & RN_EXCHANGE != 0 && flags & (RN_NOREPLACE | RN_WHITEOUT) != 0)
            {
                return Err(io::Error::from_raw_os_error(libc::EINVAL));
            }
            let special = flags & (RN_EXCHANGE | RN_WHITEOUT) != 0; // one atomic server operation; no local fast path, the name caches of both directories are forgotten afterwards
            let (o, nw) = (name(on)?, name(nn)?);
            trace(format_args!("rename {od}/{o} -> {nd}/{nw}"));
            let pre_known = if self.core.opt.batch {
                self.core
                    .bat_known_ino(od, &o)
                    .or_else(|| self.core.bat_ever_ino(od, &o))
            } else {
                None
            }; // BEFORE bat_rename_over_open takes the source name out of the known map
            self.core.flush_dirty_all();
            if self.core.opt.batch {
                if self.core.bat_rename(&ctx, od, &o, nd, &nw, flags)? {
                    return Ok(());
                }
                self.core.bat_sync()?;
                self.core.bat_drop_retained();
                if self.core.bat_rename_over_open(od, &o, nd, &nw, flags)? {
                    return Ok(());
                }
            }
            let moved = self
                .core
                .nodes
                .lock()
                .unpoison()
                .get(&od)
                .and_then(|n| n.names.as_ref())
                .and_then(|m| m.get(&o).copied());
            if !self.core.opt.batch && flags == 0 && self.core.plain_rename_over(od, &o, nd, &nw, flags)? {
                self.core.plain_renamed((od, &o), (nd, &nw));
                self.core.touch_dir(od, &o, None, false);
                return Ok(());
            }
            let req = pb::RenameReq {
                ctx: self.core.ctx(&ctx),
                old_parent: od,
                old_name: o.clone(),
                new_parent: nd,
                new_name: nw.clone(),
                flags,
            };
            analyze::set_area(od);
            let replaced = if self.core.opt.batch {
                self.core.bat_known_ino(nd, &nw)
            } else {
                None
            }; // the inode a plain rename-over retires on the server, if this mount knows it
            let moved_ino = if self.core.opt.batch {
                self.core.bat_known_ino(od, &o)
            } else {
                None
            };
            let diag_entry = if self.core.opt.batch {
                self.core.bat_diag(od, &o)
            } else {
                String::new()
            }; // state at the moment the plain RPC is about to go out (after the barrier above)
            let t_send = Instant::now();
            let do_rename = || {
                self.core
                    .call("rename", |mut c| {
                        let req = req.clone();
                        async move { c.rename(req).await }
                    })
                    .map(|_| ())
            };
            let mut rr = do_rename();
            // batch mode: the source was created by this mount (the name is known) and flushed a moment ago; a server that reads from a slightly older snapshot than the batch that created it may not find the SOURCE yet: the rename is sent again for up to ~800 ms, only for a name this mount knows exists
            if self.core.opt.batch && matches!(&rr, Err(e) if e.raw_os_error() == Some(libc::ENOENT)) {
                spawn_rename_probe(
                    self.core.clone(),
                    ctx,
                    od,
                    o.clone(),
                    nd,
                    nw.clone(),
                    diag_entry.clone(),
                    self.core.bat_create_info(od, &o),
                );
            }
            if self.core.opt.batch
                && matches!(&rr, Err(e) if e.raw_os_error() == Some(libc::ENOENT))
                && !(flags == 0 && self.core.bat_name_known(od, &o))
            {
                eprintln!(
                    "bloom: RENAME_ENOENT {od}/{o} -> {nd}/{nw} flags={flags}: the server did not find the source, not retried (name not learned by this mount in the last 60 s or special flags) ({diag_entry}; RPC took {} ms)",
                    t_send.elapsed().as_millis()
                );
            }
            if self.core.opt.batch
                && flags == 0
                && matches!(&rr, Err(e) if e.raw_os_error() == Some(libc::ENOENT))
                && self.core.bat_name_known(od, &o)
            {
                let mut tries = 0;
                while tries < 8 && matches!(&rr, Err(e) if e.raw_os_error() == Some(libc::ENOENT)) {
                    std::thread::sleep(Duration::from_millis(100));
                    tries += 1;
                    rr = do_rename();
                }
                self.core.stream.blk.n_rename_retry.fetch_add(tries, Ordering::Relaxed);
                self.core
                    .stream
                    .blk
                    .n_rename_retry_max
                    .fetch_max(tries, Ordering::Relaxed);
                eprintln!(
                    "bloom: RENAME_RETRY {od}/{o} -> {nd}/{nw}: the known source was not found by the server ({diag_entry}; first RPC took {} ms), said again {tries}x, result {}",
                    t_send.elapsed().as_millis(),
                    if rr.is_ok() {
                        "ok".to_string()
                    } else {
                        format!("{:?}", rr.as_ref().err().and_then(|e| e.raw_os_error()))
                    }
                );
            }
            // a server that does not know EXCHANGE / WHITEOUT answers Unimplemented (ENOSYS) or EINVAL: both must reach the kernel as EINVAL, see above
            if let Err(e) = rr {
                return Err(if special && e.raw_os_error() == Some(libc::ENOSYS) {
                    io::Error::from_raw_os_error(libc::EINVAL)
                } else {
                    e
                });
            }
            self.core.blk_forget_all_ctimes(); // AFTER the plain rename executed: a commit that finished between the forget above and the RPC took its baseline before the ctime moved
            if let Some(d) = replaced {
                if Some(d) != moved_ino && flags == 0 {
                    self.core.stream.blk.note_dead(d);
                }
            }
            analyze::renamed(od, &o, nd, &nw);
            if special {
                // EXCHANGE: both names now point at the other inode; WHITEOUT: the old name is a new character device 0:0 we have not seen: forget what we know about both directories
                if self.core.opt.batch {
                    self.core.bat_forget_names((od, &o), (nd, &nw));
                } else {
                    self.core.plain_renamed((od, &o), (nd, &nw));
                }
                self.core.touch_dir(od, &o, None, false);
                self.core.touch_dir(nd, &nw, None, false);
                {
                    let mut g = self.core.nodes.lock().unpoison();
                    for d in [od, nd] {
                        if let Some(n) = g.get_mut(&d) {
                            n.names = None;
                        }
                    }
                }
                return Ok(());
            }
            if self.core.opt.batch {
                self.core.bat_forget_names((od, &o), (nd, &nw));
            } else {
                self.core.plain_renamed((od, &o), (nd, &nw));
            }
            // the plain rename executed: the destination name now belongs to the moved inode. A later unlink of that name (rustix: write a probe file, rename it, delete it) must find the inode, else the commit entry of a file this mount unlinked comes back ENOENT and is refused as lost
            if self.core.opt.batch && flags == 0 {
                if let Some(i) = pre_known.or(moved_ino).or(moved) {
                    self.core.bat_know_name(nd, &nw, i);
                }
            }
            self.core.touch_dir(od, &o, None, false);
            // the destination entry now points at the moved inode; if we do not know it, forget our name set for nd (unknown content)
            match moved {
                Some(ino) => self.core.touch_dir(nd, &nw, Some((ino, false)), false),
                None => {
                    if let Some(n) = self.core.nodes.lock().unpoison().get_mut(&nd) {
                        n.names = None;
                    }
                }
            }
            Ok(())
        })();
        if r.is_ok() {
            self.core
                .paths
                .lock()
                .unpoison()
                .renamed(od, &on.to_string_lossy(), nd, &nn.to_string_lossy(), flags);
        }
        r
    }
    fn setxattr(&self, ctx: Context, inode: u64, name_: &CStr, value: &[u8], flags: u32) -> io::Result<()> {
        self.core.blk_forget_ctime(inode);
        let _og = opctx(
            "setxattr",
            &ctx,
            format!("ino={inode} {:?} len={} flags={flags}", name_, value.len()),
        );
        self.core.xattr_enter()?;
        self.core.ro()?;
        if flags & !3 != 0 {
            return Err(io::Error::from_raw_os_error(libc::EINVAL));
        }
        let nm = name(name_)?;
        let req = pb::XattrReq {
            ctx: self.core.ctx(&ctx),
            ino: inode,
            name: nm,
            value: value.to_vec(),
            flags,
            size: 0,
        };
        // CREATE / REPLACE are conditional on the current state: a retry after an unknown outcome could answer EEXIST for our own success, so they are not retried blindly
        let r = if flags == 0 {
            self.core.call("xattr_set", |mut c| {
                let req = req.clone();
                async move { c.set_xattr(req).await }
            })
        } else {
            self.core.call("xattr_set_cond", |mut c| {
                let req = req.clone();
                async move { c.set_xattr(req).await }
            })
        };
        self.core.xdrop(inode);
        r.map(|_| ())
    }
    fn getxattr(&self, ctx: Context, inode: u64, name_: &CStr, size: u32) -> io::Result<XattrBuf> {
        let _og = opctx("getxattr", &ctx, format!("ino={inode} {:?} size={size}", name_));
        self.core.xattr_enter()?;
        let nm = name(name_)?;
        let reply = |v: Vec<u8>| -> io::Result<XattrBuf> {
            if size == 0 {
                Ok(XattrBuf::Count(v.len() as u32))
            } else if v.len() > size as usize {
                Err(io::Error::from_raw_os_error(libc::ERANGE))
            } else {
                Ok(XattrBuf::Data(v))
            }
        };
        if self.core.xns_off(&nm) {
            return Err(io::Error::from_raw_os_error(libc::EOPNOTSUPP));
        }
        match self.core.xlookup(inode, &nm) {
            XHit::Value(v) => return reply(v),
            XHit::Absent => return Err(io::Error::from_raw_os_error(libc::ENODATA)),
            XHit::Unknown => {}
        }
        // LIST FIRST (only when caching is on): overlayfs probes 4-5 names per entry (origin, protattr, metacopy, whiteout, security.capability) and almost every entry has none of them: ONE list request answers
        // all of them from the cache; only a name that is in the list costs a second request for its value
        if !self.core.xttl().is_zero() {
            match self.core.xlist_fetch(&ctx, inode) {
                Ok(names) => {
                    if !names.iter().any(|x| x == &nm) {
                        return Err(io::Error::from_raw_os_error(libc::ENODATA));
                    }
                }
                Err(e) if e.raw_os_error() == Some(libc::EOPNOTSUPP) => {
                    self.core.xns_mark(&nm, &e);
                    return Err(e);
                }
                Err(_) => {} // the list is an optimisation: fall through to the direct request
            }
        }
        // always ask for the whole value (the limit is 65,536 bytes): one answer serves the kernel's size probe AND the following read of the value from the cache
        let g0 = self.core.xgen.load(Ordering::SeqCst);
        let req = pb::XattrReq {
            ctx: self.core.ctx(&ctx),
            ino: inode,
            name: nm.clone(),
            value: vec![],
            flags: 0,
            size: 70_000,
        };
        match self.core.call("xattr_get", |mut c| {
            let req = req.clone();
            async move { c.get_xattr(req).await }
        }) {
            Ok(r) => {
                self.core.xput(g0, inode, &nm, Some(r.value.clone()));
                reply(r.value)
            }
            Err(e) => {
                if e.raw_os_error() == Some(libc::ENODATA) {
                    self.core.xput(g0, inode, &nm, None);
                }
                self.core.xns_mark(&nm, &e);
                Err(e)
            }
        }
    }
    fn listxattr(&self, ctx: Context, inode: u64, size: u32) -> io::Result<XattrBuf> {
        let _og = opctx("listxattr", &ctx, format!("ino={inode} size={size}"));
        self.core.xattr_enter()?;
        let names = match self.core.xlist_hit(inode) {
            Some(l) => l,
            None => {
                let g0 = self.core.xgen.load(Ordering::SeqCst);
                let r = self.core.call("xattr_list", |mut c| {
                    let req = pb::GetAttrReq {
                        ctx: self.core.ctx(&ctx),
                        ino: inode,
                    };
                    async move { c.list_xattr(req).await }
                })?;
                self.core.xput_list(g0, inode, r.names.clone());
                r.names
            }
        };
        let mut buf = Vec::new();
        for n in &names {
            buf.extend_from_slice(n.as_bytes());
            buf.push(0);
        }
        if size == 0 {
            Ok(XattrBuf::Count(buf.len() as u32))
        } else if buf.len() > size as usize {
            Err(io::Error::from_raw_os_error(libc::ERANGE))
        } else {
            Ok(XattrBuf::Data(buf))
        }
    }
    fn removexattr(&self, ctx: Context, inode: u64, name_: &CStr) -> io::Result<()> {
        self.core.blk_forget_ctime(inode);
        let _og = opctx("removexattr", &ctx, format!("ino={inode} {:?}", name_));
        self.core.xattr_enter()?;
        self.core.ro()?;
        let nm = name(name_)?;
        let req = pb::XattrReq {
            ctx: self.core.ctx(&ctx),
            ino: inode,
            name: nm,
            value: vec![],
            flags: 0,
            size: 0,
        };
        let r = self.core.call("xattr_remove", |mut c| {
            let req = req.clone();
            async move { c.remove_xattr(req).await }
        });
        self.core.xdrop(inode);
        r.map(|_| ())
    }
    fn open(&self, _ctx: Context, _inode: u64, _kill: bool, _flags: u32) -> io::Result<(Option<u64>, OpenOptions)> {
        let _og = opctx("open", &_ctx, format!("ino={_inode} flags={_flags:#x}"));
        if self.core.blk_refused(_inode).is_some() {
            return Err(io::Error::from_raw_os_error(libc::EIO));
        }
        self.core.pf_drop(_inode); // close-to-open: a new open starts from what the server has now
        if _flags as i32 & (libc::O_ACCMODE | libc::O_TRUNC | libc::O_APPEND) != libc::O_RDONLY {
            self.core.ro()?;
        }
        // FUSE_ATOMIC_O_TRUNC is negotiated by the server: open(O_TRUNC) arrives HERE and no SETATTR follows, so the truncate is ours to do
        // (`echo short > existing` / `: > file`). Without this the old tail stays.
        if _flags as i32 & libc::O_TRUNC != 0 && _flags as i32 & libc::O_ACCMODE != libc::O_RDONLY {
            let c = &self.core;
            c.ra_drop(_inode);
            c.stream_barrier(_inode);
            c.blk_invalidate_plan(_inode);
            c.kp_forget(_inode);
            c.blk_forget_recent(_inode); // O_TRUNC of a file this mount published: the published size is no longer a lower bound (cargo rewrites small dep/fingerprint files in place)
            let now = Core::now_ns();
            if _kill {
                c.kill_suidgid(&_ctx, _inode)?;
            }
            if c.opt.batch {
                c.bat_setattr(&_ctx, _inode, 8 | 32, 0, 0, 0, 0, 0, now)?;
            } else {
                c.flush_ino(_inode)?;
                analyze::set_area(_inode);
                let req = pb::SetAttrReq {
                    ctx: c.ctx(&_ctx),
                    ino: _inode,
                    mask: 8 | 32,
                    mode: 0,
                    uid: 0,
                    gid: 0,
                    size: 0,
                    atime_ns: 0,
                    mtime_ns: now,
                };
                let a = c.call("set_attr", |mut cl| {
                    let req = req.clone();
                    async move { cl.set_attr(req).await }
                })?;
                c.remember(&a);
                analyze::mutate_ino(_inode);
                if let Some(n) = c.nodes.lock().unpoison().get_mut(&_inode) {
                    c.own_mark(n);
                }
            }
        }
        // no server-side open in the proto: zero round trips
        if self.core.bat.cfg.hidden {
            self.core.bat_opened(_inode);
        }
        Ok((Some(0), self.core.coh.open_opts_for(_inode, _flags)))
    }
    fn create(
        &self,
        ctx: Context,
        parent: u64,
        n: &CStr,
        mode: u32,
        _kill: bool,
        flags: u32,
        umask: u32,
        _e: Extensions,
    ) -> io::Result<(Entry, Option<u64>, OpenOptions)> {
        let r = (|| -> io::Result<(Entry, Option<u64>, OpenOptions)> {
            if self.core.blk_cfg_on() {
                art_note(&n.to_string_lossy());
            }
            let _cr_name = n.to_string_lossy().to_string();
            let _og = opctx("create", &ctx, format!("parent={parent} {:?} flags={flags:#x}", n));
            self.core.ro()?;
            trace(format_args!("create parent={parent} {:?}", n));
            let nm = name(n)?;
            let c = &self.core;
            if c.opt.batch {
                let a = c.bat_create(
                    &ctx,
                    parent,
                    &nm,
                    crate::fsapi::mode_bits::S_IFREG | (mode & !umask & 0o7777),
                    None,
                )?;
                c.bat_opened(a.ino);
                return Ok((self.batch_entry(&a, c.bat_ttl()), Some(0), c.coh.open_opts()));
            }
            let req = pb::CreateReq {
                ctx: c.ctx(&ctx),
                parent,
                name: nm.clone(),
                mode: mode & !umask & 0o7777,
                flags,
                excl: flags as i32 & libc::O_EXCL != 0,
            };
            analyze::set_area(parent);
            let e = c.call("create", |mut cl| {
                let req = req.clone();
                async move { cl.create(req).await }
            })?;
            if let Some(a) = &e.attr {
                c.remember(a);
                if let Some(n) = c.nodes.lock().unpoison().get_mut(&e.ino) {
                    c.own_mark(n);
                }
            }
            c.touch_dir(parent, &nm, Some((e.ino, false)), false);
            trace(format_args!("  created {nm} ino={}", e.ino));
            analyze::mutate_name(parent, &nm, Some(e.ino));
            c.plain_know(parent, &nm, e.ino);
            c.plain_ref(e.ino);
            if c.bat.cfg.hidden {
                c.bat_opened(e.ino);
            }
            c.coh.mark_managed(e.ino);
            let oo = c.coh.open_opts_for(e.ino, libc::O_RDWR as u32);
            Ok((self.entry(e), Some(0), oo))
        })();
        if let Ok((e, _, _)) = &r {
            self.core.path_note(parent, n, e.inode);
        }
        r
    }
    fn read<W: io::Write>(
        &self,
        ctx: Context,
        inode: u64,
        h: u64,
        w: W,
        size: u32,
        offset: u64,
        lo: Option<u64>,
        f: u32,
    ) -> io::Result<usize> {
        if self.core.blk_refused(inode).is_some() {
            return Err(io::Error::from_raw_os_error(libc::EIO));
        }
        // diagnostics (block store): a read that fails, or that stops short of the size this mount itself reports for the file, is what a mmap turns into SIGBUS
        struct CountW<X>(X, usize, Option<Vec<u8>>);
        impl<X: io::Write> io::Write for CountW<X> {
            fn write(&mut self, b: &[u8]) -> io::Result<usize> {
                let n = self.0.write(b)?;
                self.1 += n;
                if let Some(v) = &mut self.2 {
                    v.extend_from_slice(&b[..n]);
                }
                Ok(n)
            }
            fn flush(&mut self) -> io::Result<()> {
                self.0.flush()
            }
        }
        if !self.core.blk_cfg_on() {
            return self.read_impl(ctx, inode, h, w, size, offset, lo, f);
        }
        // BLOOM_READ_VERIFY: for a file this mount wrote a moment ago (an in-memory copy exists), whatever path answered must equal that copy
        let rv = crate::blocks::read_verify() && self.core.blk_recent_get(inode).is_some();
        let blk_files0 = self.core.stream.blk.n_rd_files.load(Ordering::Relaxed);
        let mut cw = CountW(w, 0, if rv { Some(Vec::new()) } else { None });
        let r = self.read_impl(ctx, inode, h, &mut cw, size, offset, lo, f);
        if let (true, Ok(_), Some(got)) = (rv, &r, cw.2.take()) {
            if let Some((sz, c)) = self.core.blk_recent_get(inode) {
                if c.len() as u64 == sz {
                    let want_end = (offset + size as u64).min(sz);
                    let want: &[u8] = if offset <= sz {
                        &c[offset as usize..want_end as usize]
                    } else {
                        &[]
                    };
                    if got.as_slice() != want {
                        let path = if self.core.stream.blk.n_rd_files.load(Ordering::Relaxed) > blk_files0 {
                            "block"
                        } else {
                            "plain"
                        };
                        self.core.stream.blk.n_rdmis.fetch_add(1, Ordering::Relaxed);
                        eprintln!(
                            "bloom: RDMISMATCH kind=plain-or-block-vs-recent ino={inode} off={offset} req={size} got_len={} want_len={} first16_zero={} read_path={path} {}",
                            got.len(),
                            want.len(),
                            got.iter().take(16).all(|b| *b == 0),
                            self.core.blk_mismatch_facts(inode)
                        );
                        return Err(io::Error::from_raw_os_error(libc::EIO));
                    }
                }
            }
        }
        let known = {
            let c = &self.core;
            let na = c
                .nodes
                .lock()
                .unpoison()
                .get(&inode)
                .and_then(|n| n.attr.as_ref().map(|(a, _)| a.size))
                .unwrap_or(0);
            na.max(c.blk_written_size(inode).unwrap_or(0))
        };
        match &r {
            Err(e) => eprintln!(
                "bloom: READERR ino={inode} off={offset} size={size} known_size={known} err={e} bat_ops={} bat_dirty={} orphan={} touched={} staged={} wsize={:?} node_attr={}",
                self.core.bat_has_ops(inode),
                self.core.bat_dirty(inode),
                self.core.bat_is_orphan(inode),
                self.core.blk_touched(inode),
                self.core.blk_has_staged(inode),
                self.core.blk_written_size(inode),
                self.core
                    .nodes
                    .lock()
                    .unpoison()
                    .get(&inode)
                    .map_or("none".to_string(), |n| n.attr.as_ref().map_or(
                        "noattr".to_string(),
                        |(a, t)| format!("size {} age {}ms", a.size, t.elapsed().as_millis())
                    ))
            ),
            Ok(n) if *n < size as usize && offset + (*n as u64) < known => eprintln!(
                "bloom: SHORTREAD ino={inode} off={offset} size={size} got={n} known_size={known} staged={}",
                self.core.blk_has_staged(inode)
            ),
            _ => {}
        }
        r
    }
    fn write<R: io::Read>(
        &self,
        ctx: Context,
        inode: u64,
        _h: u64,
        mut r: R,
        size: u32,
        offset: u64,
        _lo: Option<u64>,
        _dw: bool,
        _kp: bool,
        wflags: u32,
    ) -> io::Result<usize> {
        if let Some(e) = self.core.blk_refused(inode) {
            return Err(io::Error::from_raw_os_error(e));
        } // the refusal errno (EDQUOT ...), never a silent success
        let _ps = phasetrace::span("fuse_write");
        let append = wflags as i32 & libc::O_APPEND != 0; // the kernel computes the offset from its cached size; the server decides for O_APPEND
        let _og = opctx("write", &ctx, format!("ino={inode} fh={_h} off={offset} size={size}"));
        self.core.ro()?;
        self.core.ra_drop(inode);
        trace(format_args!("write ino={inode} off={offset} size={size}"));
        self.core.lock_write_guard(inode)?;
        if _kp {
            self.core.kill_suidgid(&ctx, inode)?;
        }
        let _t_in = Instant::now();
        let t_in_ms = T0.get_or_init(Instant::now).elapsed().as_millis() as u64;
        let mut buf = vec![0u8; size as usize];
        r.read_exact(&mut buf)?;
        let c = &self.core;
        let res = {
            let _p = phasetrace::span("stream_write");
            c.stream_write(&ctx, inode, offset, &buf, append)?
        };
        if res {
            return Ok(size as usize);
        }
        if c.opt.batch {
            match c.bat_write(&ctx, inode, offset, &buf, append)? {
                batch::WriteRes::Done => return Ok(size as usize),
                batch::WriteRes::Large => {
                    c.bat_sync()?;
                    c.bat_drop_node(inode);
                }
            }
        }
        if c.opt.write && !append && buf.len() < (256 << 10) && !c.coh.is_managed(inode) {
            // buffer contiguous small writes of a file whose attributes we track; flushed at flush/release/fsync/read/size change
            let mut flush_first = false;
            {
                let mut g = c.nodes.lock().unpoison();
                if let Some(n) = g.get_mut(&inode) {
                    if let Some((a, t)) = n.attr.as_mut() {
                        let cont = n.wbuf.as_ref().is_none_or(|w| {
                            w.off + w.data.len() as u64 == offset && w.data.len() + buf.len() <= (1 << 20)
                        });
                        if cont {
                            match n.wbuf.as_mut() {
                                Some(w) => w.data.extend_from_slice(&buf),
                                None => {
                                    n.wbuf = Some(WBuf {
                                        off: offset,
                                        data: buf.clone(),
                                        since: Instant::now(),
                                    })
                                }
                            }
                            a.size = a.size.max(offset + buf.len() as u64);
                            a.mtime_ns = Core::now_ns();
                            a.ctime_ns = a.mtime_ns;
                            *t = Instant::now();
                            c.bump(n);
                            return Ok(size as usize);
                        }
                        flush_first = true;
                    }
                }
            }
            if flush_first {
                c.flush_ino(inode)?;
            }
        } else {
            let _p = phasetrace::span("flush_ino");
            c.flush_ino(inode)?;
        }
        let _pw = phasetrace::span("plain_write");
        let mut done = 0usize;
        let mut last_size = 0u64;
        while done < buf.len() {
            let end = (done + (1 << 20)).min(buf.len());
            wsize_note(end - done);
            let req = pb::WriteReq {
                ctx: c.ctx(&ctx),
                ino: inode,
                offset: offset + done as u64,
                data: buf[done..end].to_vec(),
                append,
            };
            analyze::set_area(inode);
            let w = c.call("write", |mut cl| {
                let req = req.clone();
                async move { cl.write(req).await }
            })?;
            done += w.written as usize;
            last_size = w.new_size;
            if w.written == 0 {
                break;
            }
        }
        if wrtrace_on() {
            let e = T0.get_or_init(Instant::now).elapsed().as_millis() as u64;
            eprintln!(
                "WRTRACE start={t_in_ms} end={e} dur={} thread={:?} ino={inode} off={offset} len={size}",
                e - t_in_ms,
                std::thread::current().id()
            );
        }
        if c.opt.batch {
            c.bat_drop_node(inode);
        }
        analyze::mutate_ino(inode);
        // our own write changed size/mtime: drop the cached attr so the next getattr refetches (cheap: it is not on the write path)
        if let Some(n) = c.nodes.lock().unpoison().get_mut(&inode) {
            if let Some((a, _)) = n.attr.as_mut() {
                a.size = if append {
                    last_size
                } else {
                    a.size.max(offset + done as u64)
                };
                a.mtime_ns = Core::now_ns();
                a.ctime_ns = a.mtime_ns;
            }
            c.bump(n);
            c.own_mark(n);
        }
        Ok(done)
    }
    fn fallocate(&self, ctx: Context, inode: u64, _h: u64, mode: u32, offset: u64, length: u64) -> io::Result<()> {
        let _og = opctx(
            "fallocate",
            &ctx,
            format!("ino={inode} mode={mode:#x} off={offset} len={length}"),
        );
        self.core.ro()?;
        self.core.ra_drop(inode);
        self.core.blk_invalidate_plan(inode); // the file grows / changes behind a read plan fetched earlier
        const KEEP_SIZE: u32 = 1;
        if length == 0 {
            return Err(io::Error::from_raw_os_error(libc::EINVAL));
        }
        // thin volume: nothing is reserved. mode 0 only has to extend the size; KEEP_SIZE is a no-op; hole punching & co are not supported
        if mode & !KEEP_SIZE != 0 {
            return Err(io::Error::from_raw_os_error(libc::EOPNOTSUPP));
        }
        if mode == KEEP_SIZE {
            return Ok(());
        }
        let end = offset
            .checked_add(length)
            .ok_or_else(|| io::Error::from_raw_os_error(libc::EFBIG))?;
        let c = &self.core;
        if c.cur_size(&ctx, inode)? >= end {
            return Ok(());
        }
        c.stream_barrier(inode);
        c.blk_extend_tail(&ctx, inode, end)?;
        if c.opt.batch {
            c.bat_setattr(&ctx, inode, 8, 0, 0, 0, end, 0, 0)?;
            return Ok(());
        }
        let req = pb::SetAttrReq {
            ctx: c.ctx(&ctx),
            ino: inode,
            mask: 8,
            mode: 0,
            uid: 0,
            gid: 0,
            size: end,
            atime_ns: 0,
            mtime_ns: 0,
        };
        let a = c.call("set_attr", |mut cl| {
            let req = req.clone();
            async move { cl.set_attr(req).await }
        })?;
        c.remember(&a);
        Ok(())
    }
    fn lseek(&self, ctx: Context, inode: u64, _h: u64, offset: u64, whence: u32) -> io::Result<u64> {
        let _og = opctx("lseek", &ctx, format!("ino={inode} off={offset} whence={whence}"));
        // SEEK_SET/CUR/END are the kernel's. The file is all data: SEEK_DATA = offset, SEEK_HOLE = size (the virtual hole at EOF)
        let size = self.core.cur_size(&ctx, inode)?;
        match whence as i32 {
            libc::SEEK_DATA => {
                if offset < size {
                    Ok(offset)
                } else {
                    Err(io::Error::from_raw_os_error(libc::ENXIO))
                }
            }
            libc::SEEK_HOLE => {
                if offset <= size {
                    Ok(size)
                } else {
                    Err(io::Error::from_raw_os_error(libc::ENXIO))
                }
            }
            _ => Err(io::Error::from_raw_os_error(libc::EINVAL)),
        }
    }
    fn flush(&self, _c: Context, i: u64, _h: u64, _lo: u64) -> io::Result<()> {
        let _og = opctx("flush", &_c, format!("ino={i} fh={_h}"));
        trace(format_args!("flush ino={i}"));
        self.core.lock_flush(&_c, i, _lo, 0); // POSIX locks of this owner on this inode (only if this mount holds some)
        if self.core.opt.batch {
            // close(2): NOT a barrier by default (else one batch per file); with BLOOM_BATCH_CLOSE=barrier it is, for files with queued ops.
            // Either way a failure of an earlier batch that nobody has seen yet is reported here.
            if self.core.bat.cfg.close_barrier && self.core.bat_has_ops(i) {
                self.core.bat_flush(true)?;
            } else {
                self.core.bat_report()?;
            }
        }
        let r = self.core.flush_final_y(i, self.core.blk_close_waits());
        if r.is_ok() && self.core.blk_refused(i).is_some() {
            return Err(io::Error::from_raw_os_error(libc::EIO));
        }
        r
    }
    fn fsync(&self, _c: Context, i: u64, _d: bool, _h: u64) -> io::Result<()> {
        let _og = opctx("fsync", &_c, format!("ino={i}"));
        if self.core.opt.batch {
            self.core.bat_flush(true)?;
        }
        crate::blocks::set_fsync(true);
        let r = self.core.flush_final(i);
        crate::blocks::set_fsync(false);
        if r.is_ok() && self.core.blk_refused(i).is_some() {
            return Err(io::Error::from_raw_os_error(libc::EIO));
        }
        r // durable on reply (proto)
    }
    fn fsyncdir(&self, _c: Context, _i: u64, _d: bool, _h: u64) -> io::Result<()> {
        let _og = opctx("fsyncdir", &_c, format!("ino={_i}"));
        if self.core.opt.batch {
            self.core.bat_flush(true)?;
        }
        Ok(())
    }
    fn release(&self, _c: Context, i: u64, _f: u32, _h: u64, _fl: bool, _fr: bool, _lo: Option<u64>) -> io::Result<()> {
        let _og = opctx("release", &_c, format!("ino={i} fh={_h}"));
        trace(format_args!("release ino={i}"));
        if let Some(o) = _lo {
            if _fr {
                self.core.lock_flush(&_c, i, o, 1);
            }
            if _fl {
                self.core.lock_flush(&_c, i, o, 0);
            }
        }
        if self.core.opt.batch {
            self.core.bat_released(i);
        } else if self.core.bat.cfg.hidden {
            self.core.plain_released(&self.core.root_ctx(), i);
        }
        if self.core.opt.batch && self.core.bat.cfg.close_barrier && self.core.bat_has_ops(i) {
            if let Err(e) = self.core.bat_flush(false) {
                swallow("release-batch-flush", &e);
            }
        }
        let r = self.core.flush_final_y(i, self.core.blk_close_waits());
        if let Err(e) = &r {
            swallow("release-flush (kernel ignores it)", e);
        }
        r
    }
    fn access(&self, _c: Context, _i: u64, _m: u32) -> io::Result<()> {
        Ok(())
    }
    fn forget(&self, _c: Context, i: u64, n: u64) {
        let _og = opctx("forget", &_c, format!("ino={i} n={n}"));
        self.core.kp_forget(i);
        self.core.forgot(i, n);
        self.core.xcache.lock().unpoison().remove(&i);
        if let Err(e) = self.core.flush_ino(i) {
            swallow("forget-flush", &e);
        }
    }
    fn destroy(&self) {
        self.core.flush_all();
        self.core.lock_stop();
        pidlog_dump();
        eprintln!(
            "bloom: destroy: SWALLOWED [{}] batch {:?} max-latency [{}]",
            swallowed_summary(),
            self.batch_stats(),
            latency_summary()
        );
        wrtrace_dump();
        eprintln!("bloom: {}", wsize_summary());
        if self.core.stream.on_cfg() {
            eprintln!("bloom: STREAM {}", self.core.stream.summary());
        }
        eprintln!(
            "bloom: RETRYABLE-RETRIES {} OWN-ATTR-HITS {}",
            RETRYABLE_RETRIES.load(Ordering::Relaxed),
            OWN_HITS.load(Ordering::Relaxed)
        );
        if self.core.vt.on {
            eprintln!(
                "bloom: VERSION-TOKEN token={} learned={} sent={} (the server does not report held-back requests)",
                self.core.vt.v.load(Ordering::SeqCst),
                self.core.vt.learned.load(Ordering::Relaxed),
                self.core.vt.sent.load(Ordering::Relaxed)
            );
        }
        eprintln!("bloom: OPTIME {}", optime_summary());
        eprintln!("bloom: RPCTIME {}", self.rpc_time_summary());
    }
    fn statfs(&self, ctx: Context, _inode: u64) -> io::Result<crate::fsapi::statvfs64> {
        let _og = opctx("statfs", &ctx, String::new());
        let req = pb::StatFsReq {
            ctx: self.core.ctx(&ctx),
        };
        let r = self.core.call("stat_fs", |mut c| {
            let req = req.clone();
            async move { c.stat_fs(req).await }
        })?;
        let mut st: crate::fsapi::statvfs64 = unsafe { std::mem::zeroed() };
        st.f_bsize = r.bsize as _;
        st.f_frsize = r.bsize as _;
        st.f_blocks = r.blocks as _;
        st.f_bfree = r.bfree as _;
        st.f_bavail = r.bavail as _;
        st.f_files = r.files as _;
        st.f_ffree = r.ffree as _;
        st.f_namemax = r.namelen as _;
        Ok(st)
    }
    fn opendir(&self, ctx: Context, inode: u64, _f: u32) -> io::Result<(Option<u64>, OpenOptions)> {
        let _og = opctx("opendir", &ctx, format!("ino={inode}"));
        if self.core.opt.batch {
            let all = self.core.bat_readdir(&ctx, inode)?;
            self.core.blk_note_dir(&all);
            let h = self.next_dh.fetch_add(1, Ordering::Relaxed);
            self.dirs.lock().unpoison().insert(h, Arc::new(all));
            return Ok((Some(h), OpenOptions::empty()));
        }
        let mut all = vec![];
        let mut cookie = String::new();
        analyze::set_area(inode);
        loop {
            let req = pb::ReadDirReq {
                ctx: self.core.ctx(&ctx),
                ino: inode,
                cookie: cookie.clone(),
                limit: 1000,
                plus: true,
            };
            let r = self.core.call("read_dir", |mut c| {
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
        self.core.plain_filter_dir(inode, &mut all);
        self.core.blk_note_dir(&all);
        let h = self.next_dh.fetch_add(1, Ordering::Relaxed);
        self.dirs.lock().unpoison().insert(h, Arc::new(all));
        Ok((Some(h), OpenOptions::empty()))
    }
    fn releasedir(&self, _c: Context, _i: u64, _f: u32, h: u64) -> io::Result<()> {
        self.dirs.lock().unpoison().remove(&h);
        Ok(())
    }
    fn readdir<F>(&self, _c: Context, inode: u64, h: u64, _s: u32, offset: u64, mut add: F) -> io::Result<()>
    where
        F: FnMut(DirEntry) -> io::Result<usize>,
    {
        let list = self
            .dirs
            .lock()
            .unpoison()
            .get(&h)
            .cloned()
            .ok_or_else(|| io::Error::from_raw_os_error(libc::EBADF))?;
        // synthetic . and .. then the fetched entries
        let dots: [(&[u8], u64); 2] = [(b".", inode), (b"..", inode)];
        for (i, (n, ino)) in dots.iter().enumerate().skip(offset as usize) {
            if add(DirEntry {
                ino: *ino,
                offset: i as u64 + 1,
                type_: libc::DT_DIR as u32,
                name: n,
            })? == 0
            {
                return Ok(());
            }
        }
        for (i, e) in list.iter().enumerate().skip((offset as usize).saturating_sub(2)) {
            if add(DirEntry {
                ino: e.ino,
                offset: i as u64 + 3,
                type_: e.kind,
                name: &dec_name(&e.name),
            })? == 0
            {
                break;
            }
        }
        Ok(())
    }
    fn readdirplus<F>(&self, _c: Context, inode: u64, h: u64, _s: u32, offset: u64, mut add: F) -> io::Result<()>
    where
        F: FnMut(DirEntry, Entry) -> io::Result<usize>,
    {
        let list = self
            .dirs
            .lock()
            .unpoison()
            .get(&h)
            .cloned()
            .ok_or_else(|| io::Error::from_raw_os_error(libc::EBADF))?;
        let dots: [(&[u8], u64); 2] = [(b".", inode), (b"..", inode)];
        for (i, (n, ino)) in dots.iter().enumerate().skip(offset as usize) {
            if add(
                DirEntry {
                    ino: *ino,
                    offset: i as u64 + 1,
                    type_: libc::DT_DIR as u32,
                    name: n,
                },
                Entry::without_attributes(),
            )? == 0
            {
                return Ok(());
            }
        }
        let mut seen: Vec<&pb::DirEntry> = Vec::new(); // the names handed to the kernel (it may open them without a lookup): their paths, under ONE lock below
        let r = (|| -> io::Result<()> {
            for (i, e) in list.iter().enumerate().skip((offset as usize).saturating_sub(2)) {
                let mut attr = self.core.fresh_attr(e.attr.unwrap_or_default(), 0);
                self.core.out_attr("readdirplus", &mut attr);
                let ent = Entry {
                    inode: e.ino,
                    generation: attr.generation,
                    attr: Self::stat(&attr),
                    attr_flags: 0,
                    attr_timeout: Self::nl_ttl(attr.nlink, attr.mode, self.attr_ttl()),
                    entry_timeout: self.attr_ttl(),
                };
                if add(
                    DirEntry {
                        ino: e.ino,
                        offset: i as u64 + 3,
                        type_: e.kind,
                        name: &dec_name(&e.name),
                    },
                    ent,
                )? == 0
                {
                    break;
                }
                self.core.dir_ref(e.ino);
                seen.push(e);
            }
            Ok(())
        })();
        if !seen.is_empty() {
            let mut p = self.core.paths.lock().unpoison();
            for e in seen {
                p.note(inode, &e.name, e.ino);
            }
        }
        r
    }
}

#[cfg(test)]
mod init_options_tests {
    use super::*;
    /// Every directory page carries attributes: READDIRPLUS on, READDIRPLUS_AUTO off (with AUTO a walk paid one LOOKUP per entry past
    /// the first page of each directory: 40,578 lookups for the 92,504 entries of a Linux tree, 33 s instead of 10 s).
    #[test]
    fn every_directory_page_carries_attributes() {
        for coherent in [false, true] {
            let o = fuse_init_options(coherent);
            assert!(o.contains(FsOptions::DO_READDIRPLUS));
            assert!(!o.contains(FsOptions::READDIRPLUS_AUTO));
            assert_eq!(o.contains(FsOptions::AUTO_INVAL_DATA), coherent);
        }
    }
}

#[cfg(test)]
#[allow(clippy::unreachable)] // test code: the closure below must never run (clippy.toml covers unwrap/expect/panic, not unreachable!)
mod err_op_tests {
    use super::*;
    #[test]
    fn an_error_line_never_has_an_empty_op() {
        // a background thread (the block uploader, a stream block sender): the path is named, and the name goes away with the guard
        std::thread::Builder::new()
            .name("bloom-block".into())
            .spawn(|| {
                assert_eq!(op_label(cur_op()), "bloom-block", "no op: the thread's name");
                {
                    let _bg = bg_op("block-upload", || "pack seq=3 why=Full".into());
                    assert_eq!(cur_op(), "block-upload");
                    assert_eq!(cur_desc().1, "pack seq=3 why=Full");
                }
                assert_eq!(cur_op(), "");
            })
            .unwrap()
            .join()
            .unwrap();
        std::thread::spawn(|| assert_eq!(op_label(cur_op()), "background", "an unnamed thread"))
            .join()
            .unwrap();
        // inside a FUSE op (an fsync that commits the pack itself) the op keeps its name, and the desc closure is not even run
        std::thread::spawn(|| {
            let _og = opctx_np("fsync", "ino=7".into());
            let _bg = bg_op("block-upload", || unreachable!());
            assert_eq!(
                (cur_op(), op_label(cur_op()).into_owned()),
                ("fsync", "fsync".to_string())
            );
        })
        .join()
        .unwrap();
    }
}
