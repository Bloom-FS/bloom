//! Cross-mount POSIX / flock locks (BLOOM_OPT=locks): the kernel forwards fcntl and flock to the filesystem
//! (FUSE POSIX_LOCKS / FLOCK_LOCKS, negotiated when `supports_locks` is true), we map them to the lock RPCs of the server.
//!  - client_id = the Batch client_id of this mount; RenewLease at mount and every ttl/3; every lock call carries the lease epoch.
//!  - conflict = granted:false -> EAGAIN. SETLKW = polling with 10..50 ms backoff + jitter (the server keeps no waiters).
//!  - ReleaseOwner only for (ino, owner, class) this mount was granted a lock on (flush -> POSIX, release with flock_release -> flock).
//!  - fail-stop: heartbeats failing for > 2/3 TTL, or lease lost, kill every lock: new locks EIO, writes through inodes that held a
//!    lock EIO until the inode is closed.
//!  - lock-managed files use FOPEN_DIRECT_IO + timeouts 0 (BLOOM_COHERENT=3 is the default when locks are on) and the plain path.
use super::*;
use crate::fsapi::{LockKind, LockRange};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::AtomicBool;

const POSIX: i32 = 0;
const FLOCK: i32 = 1;
/// the kernel's OFFSET_MAX (what FUSE passes for "to EOF") <-> the server's u64::MAX
const OFFSET_MAX: u64 = u64::MAX >> 1;

pub(crate) struct LockState {
    pub epoch: AtomicU64,
    pub ttl_s: AtomicU64,
    pub dead: AtomicBool,
    pub last_ok: Mutex<Instant>,
    pub held: Mutex<HashSet<(u64, u64, i32)>>, // (ino, owner, class) we were granted a lock on
    pub poisoned: Mutex<HashSet<(u64, u64, i32)>>, // (ino, owner, class) of the locks that were lost: writes through the inode fail until THAT owner closes
    /// exact mirror of OUR ranges per (ino, owner, class): (start, end, 1=R 2=W). Lets us skip no-op unlocks and re-locks without an RPC.
    pub mirror: Mutex<HashMap<(u64, u64, i32), Vec<(u64, u64, i32)>>>, // inodes whose locks were lost: writes are EIO until they are closed
    pub wait_cap: Duration,
}
impl LockState {
    pub fn new() -> LockState {
        let cap = std::env::var("BLOOM_LOCK_WAIT_S")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(30);
        LockState {
            epoch: AtomicU64::new(0),
            ttl_s: AtomicU64::new(20),
            dead: AtomicBool::new(false),
            last_ok: Mutex::new(Instant::now()),
            held: Mutex::new(HashSet::new()),
            poisoned: Mutex::new(HashSet::new()),
            mirror: Mutex::new(HashMap::new()),
            wait_cap: Duration::from_secs(cap),
        }
    }
}

/// do the ranges `own` (start, end, type) cover [s, e] with EXACTLY type `ty`? (a W -> R request is a real downgrade, never skipped)
fn covered(own: &[(u64, u64, i32)], s: u64, e: u64, ty: i32) -> bool {
    let mut r: Vec<(u64, u64)> = own.iter().filter(|x| x.2 == ty).map(|x| (x.0, x.1)).collect();
    r.sort();
    let mut at = s;
    for (a, b) in r {
        if a > at {
            break;
        }
        if b >= at {
            if b >= e {
                return true;
            }
            at = b + 1;
        }
    }
    false
}
fn eio(e: i32) -> io::Error {
    io::Error::from_raw_os_error(e)
}
fn kind_to(k: LockKind) -> i32 {
    match k {
        LockKind::Read => 1,
        LockKind::Write => 2,
        LockKind::Unlock => 0,
    }
}
fn end_to_server(e: u64) -> u64 {
    if e >= OFFSET_MAX { u64::MAX } else { e }
}
fn end_from_server(e: u64) -> u64 {
    if e == u64::MAX { OFFSET_MAX } else { e }
}

impl Core {
    fn ls(&self) -> Option<&LockState> {
        self.locks.as_ref()
    }
    /// the lock state for a lock op (the kernel sends those only to a mount with locks on): ENOLCK on a mount without
    fn ls_io(&self) -> io::Result<&LockState> {
        self.ls().ok_or_else(|| eio(libc::ENOLCK))
    }
    /// one lock RPC, transport errors retried a few times; the Status is returned (we need x-errno / "lease lost")
    fn lock_call<T, Fut>(&self, name: &'static str, f: impl Fn(Client) -> Fut) -> Result<T, Status>
    where
        Fut: std::future::Future<Output = Result<tonic::Response<T>, Status>>,
    {
        // a server restart takes ~10 s (pod kill: 8-9 s measured) while the lease (20 s) survives in PostgreSQL: keep trying for up to 11 s (< 2/3 of the TTL, the
        // fail-stop threshold) instead of giving the application an EIO after 1.5 s
        let budget = Duration::from_millis(
            std::env::var("BLOOM_LOCK_RETRY_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(11_000),
        );
        self.rpcs.fetch_add(1, Ordering::Relaxed);
        self.lock_wall_check();
        let t_all = Instant::now();
        let mut delay = Duration::from_millis(50);
        let mut attempt = 0u32;
        loop {
            let t0 = Instant::now();
            let res = self.handle.block_on(f(self.cli0()));
            note_latency(name, t0.elapsed(), attempt);
            self.rec_stat(name, t0);
            match res {
                Ok(r) => return Ok(r.into_inner()),
                Err(s)
                    if matches!(s.code(), tonic::Code::Unavailable | tonic::Code::Unknown)
                        && (s.metadata().get("x-errno").is_none() || retryable(&s))
                        && t_all.elapsed() < budget =>
                {
                    std::thread::sleep(delay);
                    delay = (delay * 2).min(Duration::from_secs(1));
                    attempt += 1;
                }
                Err(s) => return Err(s),
            }
        }
    }
    fn lock_call_n<T, Fut>(&self, name: &'static str, attempts: u32, f: impl Fn(Client) -> Fut) -> Result<T, Status>
    where
        Fut: std::future::Future<Output = Result<tonic::Response<T>, Status>>,
    {
        self.rpcs.fetch_add(1, Ordering::Relaxed);
        let mut delay = Duration::from_millis(50);
        // the heartbeat has a hard deadline well under the TTL: a connection that accepts and never answers (black hole, stopped tunnel) must not block the renew loop for the channel's 60 s
        let dl = if name == "renew_lease" {
            let t = self.ls().map_or(20_000, |l| l.ttl_s.load(Ordering::Relaxed) * 1000);
            Some(Duration::from_millis((t * 2 / 5).clamp(300, 4500)))
        } else {
            None
        };
        for attempt in 0..attempts {
            let t0 = Instant::now();
            let res = match dl {
                Some(d) => match self
                    .handle
                    .block_on(async { tokio::time::timeout(d, f(self.cli0())).await })
                {
                    Ok(r) => r,
                    Err(_) => Err(Status::unavailable(format!("{name}: no answer within {d:?}"))),
                },
                None => self.handle.block_on(f(self.cli0())),
            };
            note_latency(name, t0.elapsed(), attempt);
            self.rec_stat(name, t0);
            match res {
                Ok(r) => return Ok(r.into_inner()),
                Err(s)
                    if matches!(s.code(), tonic::Code::Unavailable | tonic::Code::Unknown)
                        && s.metadata().get("x-errno").is_none()
                        && attempt + 1 < attempts =>
                {
                    std::thread::sleep(delay);
                    delay = (delay * 2).min(Duration::from_secs(1));
                }
                Err(s) => return Err(s),
            }
        }
        Err(Status::unavailable(format!("{name}: no attempt allowed (0 attempts)")))
    }
    /// map a failed lock RPC; a lost lease is fail-stop
    fn lock_err(&self, s: Status) -> io::Error {
        let lost = s.metadata().get("x-errno").map_or(false, |v| v.as_bytes() == b"5") && s.message().contains("lease");
        if lost {
            self.lock_die("lease lost (server answer)");
        }
        log_err(libc::EIO, &format!("lock rpc: {} {}", s.code(), s.message()));
        eio(if s.metadata().get("x-errno").is_some() {
            errno_of(&s)
        } else {
            libc::EIO
        })
    }
    /// fail-stop: every lock is gone
    pub(crate) fn lock_die(&self, why: &str) {
        let Some(l) = self.ls() else { return };
        if l.dead.swap(true, Ordering::SeqCst) {
            return;
        }
        l.mirror.lock().unpoison().clear();
        let held: Vec<(u64, u64, i32)> = l.held.lock().unpoison().drain().collect();
        l.poisoned.lock().unpoison().extend(held.iter().copied());
        eprintln!(
            "bloom: LOCKS LOST ({why}): {} inode(s) with locks are fail-stopped (writes EIO until closed), new locks EIO until the lease is renewed",
            held.len()
        );
    }
    pub(crate) fn lock_renew(&self) -> Result<(), Status> {
        let l = self
            .ls()
            .ok_or_else(|| Status::failed_precondition("RenewLease on a mount without locks"))?;
        let req = pb::RenewLeaseReq {
            ctx: self.ctx(&self.root_ctx()),
            client_id: self.bat.client_id.clone(),
        };
        let r = self.lock_call_n(
            "renew_lease",
            if l.epoch.load(Ordering::Relaxed) == 0 { 4 } else { 1 },
            |mut c| {
                let req = req.clone();
                async move { c.renew_lease(req).await }
            },
        )?; // heartbeats: one attempt, the next beat is the retry
        l.ttl_s.store((r.ttl_s as u64).max(1), Ordering::Relaxed);
        *l.last_ok.lock().unpoison() = Instant::now();
        if r.lost {
            self.lock_die("RenewLease says lost=true");
        }
        if r.lease_epoch != l.epoch.swap(r.lease_epoch, Ordering::SeqCst) && r.lost == false { /* new epoch adopted */ }
        if l.dead.load(Ordering::SeqCst) && !r.lost {
            // we fail-stopped locally (silent connection) but the server still has our lease: our old locks are still granted there; drop them now, then locks work again
            let keys: Vec<(u64, u64, i32)> = l.poisoned.lock().unpoison().iter().copied().collect();
            for (ino, owner, cls) in keys {
                let req = pb::ReleaseOwnerReq {
                    ctx: self.ctx(&self.root_ctx()),
                    client_id: self.bat.client_id.clone(),
                    owner,
                    ino,
                    cls,
                    all_classes: false,
                };
                let _ = self.lock_call("release_owner", |mut c| {
                    let req = req.clone();
                    async move { c.release_owner(req).await }
                });
            }
            l.dead.store(false, Ordering::SeqCst);
        }
        if l.dead.load(Ordering::SeqCst) && r.lost {
            // the old locks are gone and we hold a fresh lease: new locks are possible again; poisoned inodes stay EIO until closed
            l.dead.store(false, Ordering::SeqCst);
        }
        Ok(())
    }
    pub(crate) fn lock_start(core: &Arc<Core>) {
        if core.locks.is_none() {
            return;
        }
        if let Err(s) = core.lock_renew() {
            eprintln!("bloom: locks: RenewLease at mount failed: {} {}", s.code(), s.message());
        }
        let w = Arc::downgrade(core);
        std::thread::spawn(move || {
            loop {
                let ttl = match w.upgrade() {
                    Some(c) => c.ls().map_or(20, |l| l.ttl_s.load(Ordering::Relaxed)),
                    None => return,
                };
                std::thread::sleep(Duration::from_millis((ttl * 1000 / 3).max(100)));
                let Some(c) = w.upgrade() else { return };
                let Some(l) = c.ls() else { return };
                if c.lock_renew().is_err() {
                    let ttl_ms = l.ttl_s.load(Ordering::Relaxed) * 1000;
                    if l.last_ok.lock().unpoison().elapsed() > Duration::from_millis(ttl_ms * 2 / 3) {
                        c.lock_die("heartbeat failing for more than 2/3 of the TTL");
                    }
                }
            }
        });
    }
    pub(crate) fn lock_stop(&self) {
        if self.ls().is_none() {
            return;
        }
        let req = pb::ReleaseClientReq {
            ctx: self.ctx(&self.root_ctx()),
            client_id: self.bat.client_id.clone(),
        };
        if let Err(s) = self.lock_call("release_client", |mut c| {
            let req = req.clone();
            async move { c.release_client(req).await }
        }) {
            eprintln!("bloom: ReleaseClient failed: {} {}", s.code(), s.message());
        }
    }
    fn lock_req_common(&self) -> Result<(String, u64), io::Error> {
        let l = self.ls_io()?;
        if l.dead.load(Ordering::SeqCst) {
            return Err(eio(libc::EIO));
        }
        Ok((self.bat.client_id.clone(), l.epoch.load(Ordering::SeqCst)))
    }
    pub(crate) fn fs_getlk(&self, ctx: &Context, ino: u64, owner: u64, lock: LockRange) -> io::Result<LockRange> {
        let (client_id, lease_epoch) = self.lock_req_common()?;
        if self.opt.batch {
            self.bat_flush(true)?;
        }
        let req = pb::GetLockReq {
            ctx: self.ctx(ctx),
            ino,
            client_id,
            lease_epoch,
            owner,
            cls: POSIX,
            r#type: kind_to(lock.kind),
            start: lock.start,
            end: end_to_server(lock.end),
            pid: lock.pid,
        };
        let r = self
            .lock_call("get_lock", |mut c| {
                let req = req.clone();
                async move { c.get_lock(req).await }
            })
            .map_err(|s| self.lock_err(s))?;
        match r.lock {
            Some(li) if li.r#type != 0 => Ok(LockRange {
                start: li.start,
                end: end_from_server(li.end),
                kind: if li.r#type == 1 {
                    LockKind::Read
                } else {
                    LockKind::Write
                },
                pid: li.pid,
            }),
            _ => Ok(LockRange {
                kind: LockKind::Unlock,
                ..lock
            }),
        }
    }
    /// one non-blocking attempt; Ok(true) granted, Ok(false) conflict
    fn set_once(&self, ctx: &Context, ino: u64, owner: u64, lock: LockRange, cls: i32) -> io::Result<bool> {
        let (client_id, lease_epoch) = self.lock_req_common()?;
        let (s0, e0) = if cls == FLOCK {
            (0, u64::MAX)
        } else {
            (lock.start, end_to_server(lock.end))
        };
        let ty = kind_to(lock.kind);
        {
            // no RPC for what cannot change anything: unlocking a range we do not hold, locking what we already hold at least as strongly
            let m = self.ls_io()?.mirror.lock().unpoison();
            let own = m.get(&(ino, owner, cls)).map(|v| v.as_slice()).unwrap_or(&[]);
            if ty == 0 {
                if !own.iter().any(|r| r.0 <= e0 && s0 <= r.1) {
                    return Ok(true);
                }
            } else if covered(own, s0, e0, ty) {
                return Ok(true);
            }
        }
        let req = pb::SetLockReq {
            ctx: self.ctx(ctx),
            ino,
            client_id,
            lease_epoch,
            owner,
            cls,
            r#type: kind_to(lock.kind),
            start: if cls == FLOCK { 0 } else { lock.start },
            end: if cls == FLOCK {
                u64::MAX
            } else {
                end_to_server(lock.end)
            },
            pid: lock.pid,
        };
        let r = self
            .lock_call("set_lock", |mut c| {
                let req = req.clone();
                async move { c.set_lock(req).await }
            })
            .map_err(|s| self.lock_err(s))?;
        if r.granted {
            let l = self.ls_io()?;
            let mut m = l.mirror.lock().unpoison();
            let v = m.entry((ino, owner, cls)).or_default();
            let old = std::mem::take(v);
            for (a, b, t) in old {
                if b < s0 || a > e0 {
                    v.push((a, b, t));
                    continue;
                }
                if a < s0 {
                    v.push((a, s0 - 1, t));
                }
                if b > e0 {
                    v.push((e0 + 1, b, t));
                }
            }
            if ty != 0 {
                v.push((s0, e0, ty));
            }
            if v.is_empty() {
                m.remove(&(ino, owner, cls));
            }
            if ty != 0 {
                l.held.lock().unpoison().insert((ino, owner, cls));
                self.coh.mark_managed(ino);
            }
        }
        Ok(r.granted)
    }
    pub(crate) fn fs_setlk(
        &self,
        ctx: &Context,
        ino: u64,
        owner: u64,
        lock: LockRange,
        flags: u32,
        wait: bool,
    ) -> io::Result<()> {
        let cls = if flags & fuse::LK_FLOCK != 0 { FLOCK } else { POSIX };
        // a batch queue must be on the server before a lock is granted or dropped (the data the lock protects)
        if self.opt.batch {
            self.bat_flush(true)?;
        }
        self.flush_ino(ino)?; // buffered writes (BLOOM_OPT=...,write) must be on the server before a lock changes hands
        let t0 = Instant::now();
        let mut delay = Duration::from_millis(10);
        loop {
            if self.set_once(ctx, ino, owner, lock, cls)? {
                return Ok(());
            }
            if !wait {
                return Err(eio(libc::EAGAIN));
            }
            if t0.elapsed() > self.ls_io()?.wait_cap {
                eprintln!("bloom: SETLKW on ino={ino} gave up after {:?}", t0.elapsed());
                return Err(eio(libc::EAGAIN));
            }
            // 10..50 ms with jitter
            let jitter = (std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.subsec_nanos())
                .unwrap_or(0)
                % 10) as u64;
            std::thread::sleep(delay + Duration::from_millis(jitter));
            delay = (delay * 2).min(Duration::from_millis(40));
        }
    }
    /// close(2) of any fd: drop the POSIX locks of that owner on the inode (only if we hold some); flock locks go with release+flock_release
    pub(crate) fn lock_flush(&self, ctx: &Context, ino: u64, owner: u64, cls: i32) {
        let Some(l) = self.ls() else { return };
        l.mirror.lock().unpoison().remove(&(ino, owner, cls));
        l.poisoned.lock().unpoison().remove(&(ino, owner, cls)); // only the owner that held the lost lock clears the fail-stop, not any other close of the inode
        if !l.held.lock().unpoison().remove(&(ino, owner, cls)) {
            return;
        }
        let req = pb::ReleaseOwnerReq {
            ctx: self.ctx(ctx),
            client_id: self.bat.client_id.clone(),
            owner,
            ino,
            cls,
            all_classes: false,
        };
        if let Err(s) = self.lock_call("release_owner", |mut c| {
            let req = req.clone();
            async move { c.release_owner(req).await }
        }) {
            let e = self.lock_err(s);
            swallow("release-owner", &e);
        }
    }
    /// fail-stop for writes through an inode that held a lock when the lease was lost
    /// wall-clock fail-stop: if we hold locks and the last successful lease renewal is older than 2/3 of the TTL, every lock is gone (a heartbeat blocked in a hung RPC never reaches the check in the heartbeat thread)
    pub(crate) fn lock_wall_check(&self) {
        let Some(l) = self.ls() else { return };
        if l.dead.load(Ordering::SeqCst) || l.held.lock().unpoison().is_empty() {
            return;
        }
        let ttl_ms = l.ttl_s.load(Ordering::Relaxed) * 1000;
        if l.last_ok.lock().unpoison().elapsed() > Duration::from_millis(ttl_ms * 2 / 3) {
            self.lock_die("no successful lease renewal for more than 2/3 of the TTL");
        }
    }
    pub(crate) fn lock_write_guard(&self, ino: u64) -> io::Result<()> {
        let Some(l) = self.ls() else { return Ok(()) };
        self.lock_wall_check();
        if l.poisoned.lock().unpoison().iter().any(|k| k.0 == ino) {
            Err(eio(libc::EIO))
        } else {
            Ok(())
        }
    }
}

/// The server marks a transient failure (transaction retries exhausted on 40001 / 40P01, store busy) with `x-retryable: 1`: safe to retry for a lock RPC
fn retryable(s: &Status) -> bool {
    s.metadata().get("x-retryable").and_then(|v| v.to_str().ok()) == Some("1")
}
