//! `bloom mount` (feature `fuse`, Linux): serve a volume as a real directory through the kernel's FUSE.
//!
//! One mount process serves one volume and branch. Its options come from `--opt` / BLOOM_OPT (without them: the block store when the server
//! has an object store); `--work` instead selects the Batch client (batch.rs) with long kernel caches and `retain` (it keeps what its overlay
//! of queued operations learned after a flush): meant for a private volume used from one machine.
//! Shutdown rules: an external unmount (`fusermount -u`, `bloom umount`) ends the request loops, a signal
//! (SIGTERM / SIGINT) wakes them and unmounts; both end in an explicit final flush (`final_flush_all_devices()`); undelivered data = ONE loud line and exit status 75.
//! A background mount also writes its messages to a log file next to its control socket (`ctl_log_path`): `bloom flush` / `bloom umount` quote its refusal lines.
#[cfg(not(target_os = "macos"))]
use crate::adapter_fuse::FuseFs;
#[cfg(all(target_os = "macos", fuse_t))]
use crate::fuset as macfuse;
#[cfg(all(target_os = "macos", not(fuse_t)))]
use crate::macfuse;
use crate::{BatchCfg, Config, GrpcFs, Opt};
#[cfg(not(target_os = "macos"))]
use fuse_backend_rs::api::server::Server;
#[cfg(not(target_os = "macos"))]
use fuse_backend_rs::transport::{FuseSession, Writer};
use std::io::{BufRead, BufReader, Read, Seek, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct MountOpts {
    pub endpoint: String,
    pub ca: String,
    pub token_file: String,
    pub volume: String,
    pub mountpoint: PathBuf,
    pub branch: Option<String>,
    pub work: bool,
    pub opt: Option<String>,
    pub coherent: Option<String>,
    pub workers: usize,
    pub allow_other: bool,
    pub foreground: bool,
    pub test_owner: Option<(u32, u32)>,
}

/// `a` = the whole argv; a[1..=4] = server ca token volume, a[5] = "mount", a[6] = mountpoint, a[7..] = flags
/// The validated configuration of a mount on a server with an object store (used when neither --opt nor BLOOM_OPT is given).
pub const DEFAULT_BLOCK_OPT: &str = "attr,setattr,write,neg,batch,blocks";
pub fn parse(a: &[String]) -> Result<MountOpts, String> {
    if a.len() < 7 {
        return Err("mount needs a mountpoint".into());
    }
    let mut o = MountOpts {
        endpoint: a[1].clone(),
        ca: a[2].clone(),
        token_file: a[3].clone(),
        volume: a[4].clone(),
        mountpoint: PathBuf::from(&a[6]),
        branch: None,
        work: false,
        opt: None,
        coherent: None,
        workers: 4,
        allow_other: false,
        foreground: false,
        test_owner: None,
    };
    let mut i = 7;
    while i < a.len() {
        let need = |i: usize| a.get(i + 1).cloned().ok_or_else(|| format!("{} needs a value", a[i]));
        match a[i].as_str() {
            "--branch" | "--session" => {
                o.branch = Some(need(i)?);
                i += 1;
            } // a branch, a commit c<N> or a TAG name (resolved once at start; a tag or a commit mounts read-only)
            "--opt" => {
                o.opt = Some(need(i)?);
                i += 1;
            }
            "--coherent" => {
                o.coherent = Some(need(i)?);
                i += 1;
            }
            "--workers" => {
                o.workers = need(i)?
                    .parse::<usize>()
                    .map_err(|_| "--workers needs a number".to_string())?
                    .clamp(1, 64);
                i += 1;
            }
            "--work" => o.work = true,
            "--allow-other" => o.allow_other = true,
            "--foreground" | "-f" => o.foreground = true,
            "--test-owner" => {
                let v = need(i)?;
                let (u, g) = v.split_once(':').ok_or("--test-owner needs UID:GID")?;
                o.test_owner = Some((u.parse().map_err(|_| "bad uid")?, g.parse().map_err(|_| "bad gid")?));
                i += 1;
            }
            x => return Err(format!("unknown mount option '{x}'")),
        }
        i += 1;
    }
    Ok(o)
}

static SIG: AtomicBool = AtomicBool::new(false);
extern "C" fn on_signal(_: libc::c_int) {
    SIG.store(true, Ordering::SeqCst);
}
// phase trace window (only used with BLOOM_PHASE_TRACE=1): SIGUSR1 = reset, SIGUSR2 = print the window
static USR1: AtomicBool = AtomicBool::new(false);
static USR2: AtomicBool = AtomicBool::new(false);
extern "C" fn on_usr1(_: libc::c_int) {
    USR1.store(true, Ordering::SeqCst);
}
extern "C" fn on_usr2(_: libc::c_int) {
    USR2.store(true, Ordering::SeqCst);
}

/// is `mp` still a mount point in this mount namespace? (the end of the session after `umount` shows up as a channel error: normal, not worth a log line)
#[cfg(not(target_os = "macos"))]
fn still_mounted(mp: &std::path::Path) -> bool {
    let m = mp.to_string_lossy();
    std::fs::read_to_string("/proc/self/mountinfo")
        .map_or(true, |t| t.lines().any(|l| l.split(' ').nth(4) == Some(m.as_ref())))
}
/// the control socket of the mount on `mp` (a canonical path): `$XDG_RUNTIME_DIR` or /tmp, one per mount point and user
pub fn ctl_socket_path(mp: &Path) -> PathBuf {
    let mut h = 0xcbf29ce484222325u64;
    for b in mp.to_string_lossy().bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    let dir = std::env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .filter(|p| p.is_dir())
        .unwrap_or_else(|| PathBuf::from("/tmp"));
    dir.join(format!("bloom-{}-{:016x}.sock", unsafe { libc::getuid() }, h))
}
/// the log file of the background mount on `mp` (a canonical path): next to its control socket, same name, `.log` (mode 0600). A new mount on
/// the same directory keeps the previous log as `.log.1`. A `--foreground` mount keeps no log (its messages stay on its stderr).
pub fn ctl_log_path(mp: &Path) -> PathBuf {
    ctl_socket_path(mp).with_extension("log")
}
/// serve control requests on `path` (mode 0600, only the owner): "flush" runs `f` and answers "ok" or "failed", "ping" answers "pong";
/// any other request (also "pending": see `ctl_serve_with`) answers "error unknown request"
pub fn ctl_serve<F: Fn() -> bool + Send + Sync + 'static>(path: &Path, f: F) -> std::io::Result<()> {
    serve(path, f, None::<fn() -> (u64, u64)>)
}
/// `ctl_serve`, plus "pending": answers "pending <bytes> <items>" from `pending` (what the mount still buffers; "pending 0 0" = everything is delivered)
pub fn ctl_serve_with<F, P>(path: &Path, flush: F, pending: P) -> std::io::Result<()>
where
    F: Fn() -> bool + Send + Sync + 'static,
    P: Fn() -> (u64, u64) + Send + Sync + 'static,
{
    serve(path, flush, Some(pending))
}
fn serve<F, P>(path: &Path, f: F, pending: Option<P>) -> std::io::Result<()>
where
    F: Fn() -> bool + Send + Sync + 'static,
    P: Fn() -> (u64, u64) + Send + Sync + 'static,
{
    let _ = std::fs::remove_file(path);
    let old = unsafe { libc::umask(0o177) };
    let l = UnixListener::bind(path);
    unsafe {
        libc::umask(old);
    }
    let l = l?;
    let f = Arc::new(f);
    let pending = Arc::new(pending);
    std::thread::Builder::new().name("bloom-sock".into()).spawn(move || {
        for s in l.incoming().flatten() {
            let (f, pending) = (f.clone(), pending.clone());
            std::thread::spawn(move || {
                let mut s = s;
                let mut line = String::new();
                let _ = BufReader::new(&s).read_line(&mut line);
                match (line.trim(), pending.as_ref()) {
                    ("flush", _) => {
                        let ok = f();
                        let _ = s.write_all(if ok { b"ok\n" } else { b"failed\n" });
                    }
                    ("ping", _) => {
                        let _ = s.write_all(b"pong\n");
                    }
                    ("pending", Some(p)) => {
                        let (b, n) = p();
                        let _ = s.write_all(format!("pending {b} {n}\n").as_bytes());
                    }
                    _ => {
                        let _ = s.write_all(b"error unknown request\n");
                    }
                }
            });
        }
    })?;
    Ok(())
}
/// client side of the "pending" request: Some((bytes, items)) the mount on that socket still buffers ((0, 0) = everything is delivered);
/// None when no mount answers, the mount does not know the request (an older mount), or the answer is anything else (5 s timeout)
pub fn ctl_pending_at(path: &Path) -> Option<(u64, u64)> {
    let mut s = UnixStream::connect(path).ok()?;
    let _ = s.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = s.set_write_timeout(Some(Duration::from_secs(5)));
    s.write_all(b"pending\n").ok()?;
    let mut r = String::new();
    BufReader::new(&s).read_line(&mut r).ok()?;
    let mut it = r.split_whitespace();
    if it.next()? != "pending" {
        return None;
    }
    let (b, n) = (it.next()?.parse::<u64>().ok()?, it.next()?.parse::<u64>().ok()?);
    if it.next().is_some() {
        return None;
    }
    Some((b, n))
}
/// what the mount on directory `dir` still buffers (see `ctl_pending_at`); None = no answer (no mount, an older mount, not a directory)
pub fn mount_pending(dir: &str) -> Option<(u64, u64)> {
    ctl_pending_at(&ctl_socket_path(&std::fs::canonicalize(dir).ok()?))
}
/// client side of the flush request: 0 everything delivered, 75 not everything was, 1 no mount answers / error
pub fn ctl_flush_at(path: &Path) -> i32 {
    ctl_flush_as(path, "bloom flush")
}
fn ctl_flush_as(path: &Path, who: &str) -> i32 {
    let mut s = match UnixStream::connect(path) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("{who}: no bloom mount answers on {} ({e})", path.display());
            return 1;
        }
    };
    let _ = s.set_read_timeout(Some(Duration::from_secs(150)));
    if let Err(e) = s.write_all(b"flush\n") {
        eprintln!("{who}: {e}");
        return 1;
    }
    let mut r = String::new();
    let _ = BufReader::new(&s).read_line(&mut r);
    match r.trim() {
        "ok" => 0,
        "failed" => {
            eprintln!("{who}: NOT everything could be delivered to the server; exit status 75");
            print_refusals(who, &path.with_extension("log"), peer_pid(&s));
            75
        }
        o => {
            eprintln!("{who}: unexpected answer '{o}' (the mount may have ended)");
            1
        }
    }
}
/// the process at the other end of a connected Unix socket (the mount that listens on its control socket)
#[cfg(target_os = "linux")]
fn peer_pid(s: &UnixStream) -> Option<i32> {
    use std::os::unix::io::AsRawFd;
    let mut c: libc::ucred = unsafe { std::mem::zeroed() };
    let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
    let r = unsafe {
        libc::getsockopt(
            s.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            &mut c as *mut _ as *mut libc::c_void,
            &mut len,
        )
    };
    (r == 0 && c.pid > 0).then_some(c.pid)
}
/// macOS: SO_PEERCRED does not exist; LOCAL_PEERPID gives the pid of the peer.
#[cfg(target_os = "macos")]
fn peer_pid(s: &UnixStream) -> Option<i32> {
    use std::os::unix::io::AsRawFd;
    let mut pid: libc::pid_t = 0;
    let mut len = std::mem::size_of::<libc::pid_t>() as libc::socklen_t;
    let r = unsafe {
        libc::getsockopt(
            s.as_raw_fd(),
            libc::SOL_LOCAL,
            libc::LOCAL_PEERPID,
            &mut pid as *mut _ as *mut libc::c_void,
            &mut len,
        )
    };
    (r == 0 && pid > 0).then_some(pid)
}
/// pipe2(O_CLOEXEC). macOS has no pipe2: pipe, then FD_CLOEXEC on both ends (same result, two more syscalls).
#[cfg(target_os = "linux")]
fn pipe_cloexec(fds: &mut [i32; 2]) -> i32 {
    unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) }
}
#[cfg(not(target_os = "linux"))]
fn pipe_cloexec(fds: &mut [i32; 2]) -> i32 {
    if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
        return -1;
    }
    for &fd in fds.iter() {
        if unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) } != 0 {
            return -1;
        }
    }
    0
}
/// a line of the mount's log that says something was not stored (a refusal, a failed batch, undelivered data at a flush or at exit)
fn undelivered_line(l: &str) -> bool {
    l.starts_with("bloom: ")
        && !l.starts_with("bloom: REFUSED_HIST")
        && [
            "REFUSED ",
            "ESTALE_CONFLICT",
            " FAILED errno=",
            "GIVING UP",
            "NOT stored",
            "NOT on the server",
            "UNDELIVERED",
            "block commit failed",
            "batch flush at exit",
        ]
        .iter()
        .any(|k| l.contains(k))
}
/// the first line of every log starts with this: it names the mount process, so a client quotes only the log of the mount that answered it
fn log_prefix(pid: u32) -> String {
    format!("bloom mount: log of pid {pid}:")
}
/// after a failed flush: quote the last 20 lines of the mount's log that say what was not stored, and name the log
fn print_refusals(who: &str, log: &Path, pid: Option<i32>) {
    // the tail of the log is enough (a long-lived verbose mount writes a lot)
    let text = std::fs::File::open(log).ok().and_then(|mut f| {
        let len = f.metadata().ok()?.len();
        let keep = 8u64 << 20;
        let mut head = String::new();
        BufReader::new(&f).read_line(&mut head).ok()?;
        if len > keep {
            f.seek(std::io::SeekFrom::Start(len - keep)).ok()?;
        } else {
            f.rewind().ok()?;
        }
        let mut b = Vec::new();
        f.read_to_end(&mut b).ok()?;
        Some((head, String::from_utf8_lossy(&b).into_owned()))
    });
    let mine = |head: &str| pid.is_none_or(|p| head.starts_with(&log_prefix(p as u32)));
    match text {
        Some((head, t)) if mine(&head) => {
            let v: Vec<&str> = t.lines().filter(|l| undelivered_line(l)).collect();
            if v.is_empty() {
                eprintln!(
                    "{who}: the mount's log {} names no file yet; look at it for the details",
                    log.display()
                );
                return;
            }
            let k = v.len().min(20);
            eprintln!(
                "{who}: what the mount reported (the last {k} of {} such lines of its log {}):",
                v.len(),
                log.display()
            );
            for l in &v[v.len() - k..] {
                eprintln!("  {l}");
            }
        }
        _ => eprintln!(
            "{who}: this mount keeps no log file (it runs with --foreground): its messages, which name the files, are on the mount's own terminal"
        ),
    }
}
/// `bloom flush <mountpoint>`: deliver everything the mount on that directory still buffers (stream blocks and packs, write buffer, Batch queue, deferred attributes)
pub fn flush_mount(dir: &str) -> i32 {
    let mp = match std::fs::canonicalize(dir) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("bloom flush: {dir}: {e}");
            return 1;
        }
    };
    let c = ctl_flush_at(&ctl_socket_path(&mp));
    if c == 0 {
        eprintln!("bloom flush: {} flushed", mp.display());
    }
    c
}
/// the bloom mounts listed in /proc/mounts text: (mount point, volume, session) from the source `bloom:<volume>:<session>` of type fuse.bloom
pub fn local_mounts(proc_mounts: &str) -> Vec<(String, String, String)> {
    let unesc = |s: &str| s.replace("\\040", " ").replace("\\011", "\t");
    proc_mounts
        .lines()
        .filter_map(|l| {
            let f: Vec<&str> = l.split(' ').collect();
            if f.len() < 3 || f[2] != "fuse.bloom" {
                return None;
            }
            let src = f[0].strip_prefix("bloom:")?;
            let (vol, ses) = src.rsplit_once(':')?;
            Some((unesc(f[1]), vol.to_string(), ses.to_string()))
        })
        .collect()
}
/// what `--branch NAME` / `--session NAME` mounts: a tag or a commit becomes its canonical read-only `c<commit>` (resolved ONCE), a branch stays as it is; an older server without tags (ENOSYS) keeps the old meaning (branch or c<N>).
/// Err((exit code, message)): 5 = the server knows no branch, commit or tag of that name, or no such volume (except for main: its writable mount creates the volume); 1 = no server, any other error. The temporary connection is quiet (the caller prints the message once).
pub fn resolve_session(cfg: &Config, name: &str) -> Result<String, (i32, String)> {
    if is_commit(name) {
        return Ok(name.to_string());
    }
    crate::quietly(|| {
        let tmp = GrpcFs::connect_with(cfg.clone(), Opt::default(), BatchCfg::default())
            .map_err(|e| (1, format!("cannot connect to the server: {e}")))?;
        match tmp.resolve_ref(name) {
            Ok(r) if (r.kind == "tag" || r.kind == "commit") && !r.session_id.is_empty() => {
                eprintln!("bloom mount: {} '{}' -> {} (read-only)", r.kind, name, r.session_id);
                Ok(r.session_id)
            }
            Ok(_) => Ok(name.to_string()),
            Err(e) if e.raw_os_error() == Some(libc::ENOSYS) => Ok(name.to_string()),
            // ENOENT: an unknown name, or NotFound "no such volume" (ResolveRef only reads: it never creates a volume). `main` exists in every volume, so ENOENT for main
            // (or for `main` asked next) = the volume does not exist yet: a writable mount of main creates it (`provision`), any other name cannot exist in it
            Err(e) if e.raw_os_error() == Some(libc::ENOENT) => {
                let no_volume = name == "main"
                    || tmp
                        .resolve_ref("main")
                        .err()
                        .is_some_and(|e| e.raw_os_error() == Some(libc::ENOENT));
                if no_volume && name == "main" {
                    return Ok(name.to_string());
                }
                if no_volume {
                    return Err((
                        5,
                        format!(
                            "{} (a tag, a commit or a branch other than main needs an existing volume)",
                            crate::no_such_volume_msg(&cfg.volume)
                        ),
                    ));
                }
                Err((
                    5,
                    format!(
                        "unknown branch, commit or tag '{name}' (bloom {v} list shows the branches, bloom {v} tags the tags)",
                        v = cfg.volume
                    ),
                ))
            }
            Err(e) => Err((1, format!("cannot resolve '{name}': {e}"))),
        }
    })
}
fn is_commit(b: &str) -> bool {
    b.len() > 1 && b.starts_with('c') && b[1..].chars().all(|c| c.is_ascii_digit())
}
/// the connection settings of this mount on `session` (empty = main)
fn config(o: &MountOpts, session: &str) -> Config {
    Config {
        endpoint: o.endpoint.clone(),
        ca_file: if o.endpoint.starts_with("https://") {
            Some(o.ca.clone())
        } else {
            None
        },
        token_file: o.token_file.clone(),
        tls_domain: Some("bloom-server".into()),
        volume: o.volume.clone(),
        session_id: session.to_string(),
    }
}
/// The mount's first call, ChunkStoreInfo, on `session`. On a branch (a writable session) the server CREATES a volume that does not exist yet, when the token may
/// write: every writable mount (plain, --work, --opt) of a new name works at once (without it the root would answer ENOENT until the first write). On a commit c<N>
/// (a tag or a commit: read-only) it only opens an existing volume. Ok(true) = the server has an object store for the volume; Ok(false) = none, or an older server
/// without the call (Unimplemented: go on as before). Err((5, ..)) = no such volume (a read-only mount, or a token that may not create volumes); Err((1, ..)) = no server, any other error.
pub fn provision(o: &MountOpts, session: &str) -> Result<bool, (i32, String)> {
    crate::quietly(|| {
        let f = GrpcFs::connect_with(config(o, session), Opt::default(), BatchCfg::default())
            .map_err(|e| (1, format!("cannot connect to the server: {e}")))?;
        match f.chunk_store_info() {
            Ok(i) => Ok(i.enabled),
            Err(e) if e.raw_os_error() == Some(libc::ENOSYS) => Ok(false),
            Err(e) if e.raw_os_error() == Some(libc::ENOENT) => Err((5, crate::no_such_volume_msg(&o.volume))),
            Err(e) => Err((1, format!("cannot connect to the server: {e}"))),
        }
    })
}
/// Everything the mount asks the server before mounting: `--branch REF` resolved once (`resolve_session`: a tag or a commit becomes its read-only c<N>), then
/// `provision` on that session (it creates a new volume for every writable mount). Ok((session, the server has an object store)); Err((exit code, message)).
pub fn prepare(o: &MountOpts) -> Result<(String, bool), (i32, String)> {
    let mut session = o.branch.clone().unwrap_or_default();
    if !session.is_empty() {
        session = resolve_session(&config(o, &session), &session)?;
    }
    let store = provision(o, &session)?;
    Ok((session, store))
}

/// fork into the background; returns the pipe the child reports on (the parent never returns: it prints the child's error, if any, and exits with the child's code)
fn daemonize() -> Result<i32, String> {
    let mut fds = [0i32; 2];
    if pipe_cloexec(&mut fds) != 0 {
        return Err("pipe failed".into());
    }
    match unsafe { libc::fork() } {
        -1 => Err("fork failed".into()),
        0 => {
            unsafe {
                libc::close(fds[0]);
                libc::setsid();
            }
            Ok(fds[1])
        }
        _ => {
            unsafe {
                libc::close(fds[1]);
            }
            // ONE read: the child writes its report in one write (< PIPE_BUF, atomic); EOF without a report = the child died
            let mut buf = [0u8; 4096];
            let n = loop {
                let n = unsafe { libc::read(fds[0], buf.as_mut_ptr() as *mut _, buf.len()) };
                if n < 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
                    continue;
                }
                break n;
            };
            let (code, msg) = parse_child_report(&String::from_utf8_lossy(&buf[..n.max(0) as usize]));
            if code != 0 {
                eprintln!("bloom mount: {msg}");
            }
            std::process::exit(code);
        }
    }
}
/// the background child's report on the pipe: "O" = mounted (0); "E<code>:<message>" (or "E<code><message>") = failed with that exit code;
/// "E<message>" (no digits) = failed, exit 1; nothing = the child died before the mount was up (1)
pub fn parse_child_report(msg: &str) -> (i32, String) {
    if msg.starts_with('O') {
        return (0, String::new());
    }
    let Some(rest) = msg.strip_prefix('E') else {
        return (1, "the background process died before the mount was up".into());
    };
    let digits = rest.chars().take_while(|c| c.is_ascii_digit()).count();
    let code = rest[..digits]
        .parse::<i32>()
        .ok()
        .filter(|c| (1..=255).contains(c))
        .unwrap_or(1);
    let text = if digits > 0 {
        let t = &rest[digits..];
        t.strip_prefix(':').unwrap_or(t)
    } else {
        rest
    };
    (
        code,
        if text.is_empty() {
            "the background process failed".into()
        } else {
            text.to_string()
        },
    )
}
fn report(fd: i32, msg: &str) {
    if fd >= 0 {
        unsafe {
            libc::write(fd, msg.as_ptr() as *const _, msg.len().min(4000));
            libc::close(fd);
        }
    }
}

/// The background mount's stderr, teed: fd 2 is a pipe; a thread copies every chunk to the original stderr (as long as it takes bytes: the
/// terminal may be gone) and to the log file. `tee_stop` puts the original stderr back and waits for the thread, so no last line is lost.
struct Tee {
    saved: i32,
    th: std::thread::JoinHandle<()>,
}
/// the read end of the tee's pipe (-1 = no tee) and "a chunk is being copied": `tee_sync` waits until both say the log has every line written so far
static TEE_RFD: AtomicI32 = AtomicI32::new(-1);
static TEE_BUSY: AtomicBool = AtomicBool::new(false);
fn tee_start(log: &Path, header: &str) -> Result<Tee, String> {
    use std::os::unix::fs::OpenOptionsExt;
    let _ = std::fs::rename(log, log.with_extension("log.1")); // the previous mount's log stays one more mount
    let mut f = std::fs::OpenOptions::new()
        .append(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(log)
        .map_err(|e| format!("{}: {e}", log.display()))?;
    f.write_all(header.as_bytes())
        .map_err(|e| format!("{}: {e}", log.display()))?;
    let mut fds = [0i32; 2];
    if pipe_cloexec(&mut fds) != 0 {
        return Err(format!("pipe: {}", std::io::Error::last_os_error()));
    }
    let saved = unsafe { libc::fcntl(2, libc::F_DUPFD_CLOEXEC, 3) };
    if saved < 0 || unsafe { libc::dup2(fds[1], 2) } < 0 {
        let e = std::io::Error::last_os_error();
        unsafe {
            libc::close(fds[0]);
            libc::close(fds[1]);
            if saved >= 0 {
                libc::close(saved);
            }
        }
        return Err(format!("stderr: {e}"));
    }
    unsafe {
        libc::close(fds[1]);
    }
    let rfd = fds[0];
    TEE_RFD.store(rfd, Ordering::SeqCst);
    let th = std::thread::Builder::new()
        .name("bloom-log".into())
        .spawn(move || {
            let mut buf = vec![0u8; 16384];
            let mut term_ok = true;
            loop {
                let mut pfd = libc::pollfd {
                    fd: rfd,
                    events: libc::POLLIN,
                    revents: 0,
                };
                if unsafe { libc::poll(&mut pfd, 1, -1) } < 0 {
                    if std::io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
                        continue;
                    }
                    break;
                }
                TEE_BUSY.store(true, Ordering::SeqCst); // before the read: until the chunk is in the log, tee_sync sees it either in the pipe or busy
                let n = unsafe { libc::read(rfd, buf.as_mut_ptr() as *mut _, buf.len()) };
                if n <= 0 {
                    TEE_BUSY.store(false, Ordering::SeqCst);
                    if n < 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
                        continue;
                    }
                    break;
                }
                let chunk = &buf[..n as usize];
                // the terminal: errors (EIO once it is closed, EPIPE) end the copy to it, never the mount
                let mut off = 0;
                while term_ok && off < chunk.len() {
                    let w = unsafe { libc::write(saved, chunk[off..].as_ptr() as *const _, chunk.len() - off) };
                    if w > 0 {
                        off += w as usize;
                    } else if !(w < 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::EINTR)) {
                        term_ok = false;
                    }
                }
                let _ = f.write_all(chunk);
                TEE_BUSY.store(false, Ordering::SeqCst);
            }
            unsafe {
                libc::close(rfd);
            }
        })
        .map_err(|e| format!("thread: {e}"))?;
    Ok(Tee { saved, th })
}
/// wait (at most 2 s) until every line written to stderr so far is in the log (a client reads it right after a failed flush)
fn tee_sync() {
    let rfd = TEE_RFD.load(Ordering::SeqCst);
    if rfd < 0 {
        return;
    }
    let t0 = std::time::Instant::now();
    while t0.elapsed() < Duration::from_secs(2) {
        let mut n: libc::c_int = 0;
        if unsafe { libc::ioctl(rfd, libc::FIONREAD, &mut n) } != 0 {
            return;
        }
        if n == 0 && !TEE_BUSY.load(Ordering::SeqCst) {
            return;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
}
fn tee_stop(t: Tee) {
    TEE_RFD.store(-1, Ordering::SeqCst);
    unsafe {
        libc::dup2(t.saved, 2);
        libc::close(t.saved);
    } // the pipe's last write end is gone: the thread reads to EOF and ends
    let t0 = std::time::Instant::now();
    while !t.th.is_finished() && t0.elapsed() < Duration::from_secs(3) {
        std::thread::sleep(Duration::from_millis(5));
    }
    if t.th.is_finished() {
        let _ = t.th.join();
    }
}

/// Run the mount; returns the process exit code (0 ok, 1 error, 5 unknown --branch or no such volume, 75 undelivered data at exit).
pub fn run(o: MountOpts) -> i32 {
    let mp = match std::fs::canonicalize(&o.mountpoint) {
        Ok(p) if p.is_dir() => p,
        _ => {
            eprintln!("bloom mount: {:?} is not a directory", o.mountpoint);
            return 1;
        }
    };
    let ready_fd = if o.foreground {
        -1
    } else {
        match daemonize() {
            Ok(fd) => fd,
            Err(e) => {
                eprintln!("bloom mount: {e}");
                return 1;
            }
        }
    };
    // a start-up failure is printed ONCE: by the waiting parent (background; the exit code travels with the message), else here
    let fail = |code: i32, m: String| -> i32 {
        if ready_fd >= 0 {
            report(ready_fd, &format!("E{code}:{m}"));
        } else {
            eprintln!("bloom mount: {m}");
        }
        code
    };
    // no --opt, no --work, no BLOOM_OPT: the validated block mode when the server has an object store for this volume, else the plain defaults
    let default_opt = o.opt.is_none() && !o.work && std::env::var_os("BLOOM_OPT").is_none();
    if let Some(v) = &o.opt {
        std::env::set_var("BLOOM_OPT", v);
    }
    if let Some(v) = &o.coherent {
        std::env::set_var("BLOOM_COHERENT", v);
    }
    // a tag (or any ref the server knows) is resolved ONCE here: a tag or a commit becomes its canonical read-only c<commit>; then the first call, which creates
    // a new volume for every writable mount (--work and --opt included)
    let branch = match prepare(&o) {
        Ok((sid, store)) => {
            if store && default_opt {
                std::env::set_var("BLOOM_OPT", DEFAULT_BLOCK_OPT);
            }
            sid
        }
        Err((code, e)) => return fail(code, e),
    };
    let cfg = config(&o, &branch);
    let (opt, bcfg) = if o.work {
        // `--work`: Batch client, long kernel caches (1 h, BLOOM_WORK_TTL_MS; safe on a private volume with one writer), retain what the overlay learned (BLOOM_WORK_RETAIN=0 turns it off)
        let mut bc = BatchCfg::from_env();
        let ttl = std::env::var("BLOOM_WORK_TTL_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(3_600_000);
        bc.ttl_ms = ttl;
        bc.neg_ttl_ms = ttl;
        bc.retain = std::env::var("BLOOM_WORK_RETAIN").map_or(true, |v| v != "0");
        (
            Opt::parse(&std::env::var("BLOOM_OPT").unwrap_or_else(|_| "batch".into())),
            bc,
        )
    } else {
        (Opt::from_env(), BatchCfg::from_env())
    };
    let fs = match GrpcFs::connect_with(cfg, opt, bcfg) {
        Ok(f) => Arc::new(f),
        Err(e) => return fail(1, format!("cannot connect to the server: {e}")),
    };
    #[cfg(not(target_os = "macos"))]
    let server = Arc::new(Server::new(FuseFs::new(fs.clone())));
    let readonly = is_commit(&branch);
    let fsname = format!(
        "bloom:{}:{}",
        o.volume,
        if branch.is_empty() { "main" } else { &branch }
    );
    // macOS: libfuse serves the mount (FSKit has no /dev/fuse channel), see macfuse.rs
    #[cfg(target_os = "macos")]
    let session = match macfuse::Session::mount(&mp, &fsname, "bloom", readonly, o.allow_other, fs.clone()) {
        Ok(s) => Arc::new(s),
        Err(e) => return fail(1, format!("fuse session: {e}")),
    };
    #[cfg(not(target_os = "macos"))]
    let mut session = match FuseSession::new(&mp, &fsname, "bloom", readonly) {
        Ok(s) => s,
        Err(e) => return fail(1, format!("fuse session: {e}")),
    };
    #[cfg(not(target_os = "macos"))]
    {
        session.set_allow_other(o.allow_other);
        // a personal mount (no allow_other): the kernel already limits the mount to the mounting user, so the user may do what the server allows (the server trusts the Caller);
        // default_permissions would make the kernel refuse a non-root user every write in the root-owned volume root. With allow_other the kernel enforces the mode bits.
        session.set_default_permissions(o.allow_other);
        if let Some((u, g)) = o.test_owner {
            session.set_owner_ids(u, g);
        }
        if let Err(e) = session.mount() {
            return fail(
                1,
                format!("mount failed ({e}); is /dev/fuse available and fusermount3 installed (or run as root)?"),
            );
        }
    }
    let mut workers = vec![];
    #[cfg(target_os = "macos")]
    {
        // one thread runs libfuse's loop until the mount ends (umount, or the signal path below)
        let s = session.clone();
        workers.push(std::thread::spawn(move || {
            if let Err(e) = s.run(o.workers as u32) {
                eprintln!("bloom mount: {e}");
            }
        }));
    }
    #[cfg(not(target_os = "macos"))]
    {
        for _ in 0..o.workers {
            let mut ch = match session.new_channel() {
                Ok(c) => c,
                Err(e) => {
                    let _ = session.umount();
                    return fail(1, format!("channel: {e}"));
                }
            };
            let srv = server.clone();
            let wmp = mp.clone();
            workers.push(std::thread::spawn(move || {
                loop {
                    match ch.get_request() {
                        Ok(Some((r, w))) => {
                            if let Err(e) = srv.handle_message(r, Writer::FuseDev(w), None, None) {
                                eprintln!("bloom mount: request error: {e:?}");
                            }
                        }
                        Ok(None) => break,
                        // an 'epoll error' / ENODEV after the mount was removed (`umount`, `fusermount -u`, a signal) is the normal end of the session; anything else is reported
                        Err(e) => {
                            if !(SIG.load(Ordering::SeqCst) || !still_mounted(&wmp)) {
                                eprintln!("bloom mount: channel closed: {e}");
                            }
                            break;
                        }
                    }
                }
            }));
        }
    }
    unsafe {
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = on_signal as *const () as usize;
        libc::sigemptyset(&mut sa.sa_mask);
        libc::sigaction(libc::SIGTERM, &sa, std::ptr::null_mut());
        libc::sigaction(libc::SIGINT, &sa, std::ptr::null_mut());
        if crate::phasetrace::on() {
            let mut s1: libc::sigaction = std::mem::zeroed();
            s1.sa_sigaction = on_usr1 as *const () as usize;
            libc::sigemptyset(&mut s1.sa_mask);
            libc::sigaction(libc::SIGUSR1, &s1, std::ptr::null_mut());
            let mut s2: libc::sigaction = std::mem::zeroed();
            s2.sa_sigaction = on_usr2 as *const () as usize;
            libc::sigemptyset(&mut s2.sa_mask);
            libc::sigaction(libc::SIGUSR2, &s2, std::ptr::null_mut());
        }
    }
    let sock = ctl_socket_path(&mp);
    let bname = if branch.is_empty() { "main" } else { &branch };
    // a background mount outlives the terminal it was started from: its messages also go to a log file next to the control socket
    let log = ctl_log_path(&mp);
    let tee = if o.foreground {
        None
    } else {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        match tee_start(
            &log,
            &format!(
                "{} {} (branch '{bname}') on {}, started at unix time {now}\n",
                log_prefix(std::process::id()),
                o.volume,
                mp.display()
            ),
        ) {
            Ok(t) => Some(t),
            Err(e) => {
                eprintln!("bloom mount: no log file ({e}): the messages of this mount go to this terminal only");
                None
            }
        }
    };
    eprintln!(
        "bloom mount: {} (branch '{bname}'{}{}) mounted on {}{}",
        o.volume,
        if readonly { ", read-only" } else { "" },
        if o.work { ", --work" } else { "" },
        mp.display(),
        if crate::verbose() {
            format!(
                ", {} workers{}",
                o.workers,
                if tee.is_some() {
                    format!(", log {}", log.display())
                } else {
                    String::new()
                }
            )
        } else {
            String::new()
        }
    );
    // the control socket: `bloom flush <mountpoint>` (and `tag --flush`) ask this mount to deliver everything it still buffers; `pending` asks how much that is
    // (after a failed flush the log has every line the flush printed before the client reads it)
    if let Err(e) = ctl_serve_with(
        &sock,
        || {
            let ok = crate::deliver_all_devices();
            tee_sync();
            ok
        },
        crate::pending_all_devices,
    ) {
        eprintln!(
            "bloom mount: control socket {}: {e} (bloom flush will not work for this mount)",
            sock.display()
        );
    }
    report(ready_fd, "O");
    // serve until an external unmount ends all loops, or a signal asks us to stop
    let tick = Duration::from_millis(if crate::phasetrace::on() { 10 } else { 100 });
    while !SIG.load(Ordering::SeqCst) && !workers.iter().all(|w| w.is_finished()) {
        if USR1.swap(false, Ordering::SeqCst) {
            crate::phasetrace::reset();
        }
        if USR2.swap(false, Ordering::SeqCst) {
            crate::phasetrace::dump_window_stderr();
        }
        std::thread::sleep(tick);
    }
    let by_signal = SIG.load(Ordering::SeqCst);
    if by_signal {
        eprintln!("bloom mount: signal received: flushing, then unmounting");
        // data first: everything buffered goes to the server while the mount still answers; then the mount goes away
        let _ = crate::flush_all_devices();
        // macOS: the session's wake and umount return ()
        #[allow(clippy::let_unit_value)]
        let _ = session.wake();
        #[allow(clippy::let_unit_value)]
        let _ = session.umount();
    }
    for w in workers {
        let _ = w.join();
    }
    let _ = std::fs::remove_file(&sock);
    // the explicit flush the exit path must never skip: the kernel may not have delivered destroy. It is the last one: the atexit hook does not flush (nor report) again
    let ok = crate::final_flush_all_devices();
    if crate::verbose() {
        {
            let st = crate::read_summary();
            if !st.is_empty() {
                eprintln!("bloom mount: READS {st}");
            }
        }
        {
            let st = crate::prefetch_summary();
            if !st.is_empty() {
                eprintln!("bloom mount: PREFETCH {st}");
            }
        }
    }
    crate::phasetrace::dump_stderr();
    if crate::verbose() {
        let st = crate::stream_summary_devices();
        if !st.is_empty() {
            eprintln!("bloom mount: STREAM {st}");
        }
    }
    let code = if ok {
        0
    } else {
        eprintln!("bloom: {}", crate::UNDELIVERED_EXIT);
        75
    };
    if let Some(t) = tee {
        tee_stop(t);
    } // every line, the last one included, is in the log
    code
}

/// `bloom umount <mountpoint> [--lazy]`: fusermount3 / fusermount, then umount as root
pub fn umount(mountpoint: &str, lazy: bool) -> i32 {
    // deliver what the mount still buffers BEFORE detaching it: when `bloom umount` returns, the data is on the server, so a commit or a merge
    // right after sees it (detaching alone lets the background process deliver later, after such a commit)
    let sock = std::fs::canonicalize(mountpoint)
        .ok()
        .map(|mp| ctl_socket_path(&mp))
        .filter(|p| p.exists());
    let flushed = match &sock {
        Some(p) => ctl_flush_as(p, "bloom umount"),
        None => 0,
    };
    let detached = detach(mountpoint, lazy);
    if detached != 0 {
        return detached;
    }
    // then wait (up to BLOOM_UMOUNT_WAIT_S, default 60) for the mount process to end its session: it removes its control socket when it does
    if let Some(p) = sock {
        let wait = std::env::var("BLOOM_UMOUNT_WAIT_S")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(60);
        let t0 = std::time::Instant::now();
        while p.exists() && t0.elapsed().as_secs() < wait {
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
    }
    if flushed == 75 {
        eprintln!(
            "bloom umount: unmounted, but NOT everything was stored on the server (the lines above name the files)"
        );
    }
    if flushed == 75 { 75 } else { 0 }
}
fn detach(mountpoint: &str, lazy: bool) -> i32 {
    let flag = if lazy { "-uz" } else { "-u" };
    for bin in ["fusermount3", "fusermount"] {
        match std::process::Command::new(bin).arg(flag).arg(mountpoint).status() {
            Ok(s) if s.success() => return 0,
            Ok(_) => {
                eprintln!("bloom umount: {bin} {flag} {mountpoint} failed");
                return 1;
            }
            Err(_) => continue,
        }
    }
    match std::process::Command::new("umount")
        .args(if lazy { vec!["-l", mountpoint] } else { vec![mountpoint] })
        .status()
    {
        Ok(s) if s.success() => 0,
        _ => {
            eprintln!("bloom umount: no fusermount and umount failed (are you root?)");
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn the_background_childs_report_carries_its_exit_code() {
        assert_eq!(parse_child_report("O"), (0, String::new()));
        assert_eq!(parse_child_report("E5msg"), (5, "msg".to_string()));
        assert_eq!(
            parse_child_report("E5:unknown branch, commit or tag 'nope'"),
            (5, "unknown branch, commit or tag 'nope'".to_string())
        );
        assert_eq!(
            parse_child_report("E1:15 workers"),
            (1, "15 workers".to_string()),
            "the separator keeps a message that starts with digits"
        );
        assert_eq!(
            parse_child_report("Emsg"),
            (1, "msg".to_string()),
            "the old form: exit 1"
        );
        assert_eq!(
            parse_child_report("E0:x"),
            (1, "x".to_string()),
            "a failure never exits 0"
        );
        assert_eq!(parse_child_report("").0, 1);
        assert!(parse_child_report("").1.contains("died"));
    }
    #[test]
    fn the_lines_quoted_after_a_failed_flush() {
        for l in [
            "bloom: REFUSED /d/f.bin (ino=12) errno=122 (commit failed): the file is NOT stored; sticky error",
            "bloom: ESTALE_CONFLICT /a (ino=3): x",
            "bloom: batch seq=4 FAILED errno=5 x-failed-op=None (2 ops): m",
            "bloom: batch seq=4: NOT stored: /a",
            "bloom: block store: data of 1 file(s) NOT stored: /a (ino=3)",
            "bloom: EXIT WITH UNDELIVERED DATA: x",
            "bloom: flush at exit /a (ino=3): EIO: NOT stored",
            "bloom: batch seq=9 (3 ops): GIVING UP at exit after 60 s without an answer from the server: these operations are NOT on the server",
        ] {
            assert!(undelivered_line(l), "{l}");
        }
        for l in [
            "bloom: REFUSED_HIST ino=12 t=1 pid=3 op=write",
            "bloom mount: v (branch 'main') mounted on /x",
            "bloom: options Opt",
            "  bloom: REFUSED /x",
        ] {
            assert!(!undelivered_line(l), "{l}");
        }
    }
}
