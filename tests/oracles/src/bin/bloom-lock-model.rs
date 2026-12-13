//! Test: the cross-mount lock service (SetLock / GetLock / ReleaseOwner / ReleaseClient / RenewLease) through the real tonic server.
//! T1 random lock/unlock/probe sequences from several clients and owners on several inodes against a per-byte reference (small universe);
//! T2 lease expiry with a short TTL (killed client, lost lease, clean release, epochs); T3 replay of the same call; T4 mutual exclusion
//! (a counter in a file protected by W locks from many tasks, POSIX and flock); T5 the byte-range lock sequences of SQLite's rollback journal (SHARED,
//! RESERVED, PENDING, EXCLUSIVE) for 2 and 4 clients interleaved randomly with invariants; T6 branches are independent.
//! usage: bloom-lock-model <http://127.0.0.1:PORT> <token-file>   env: VOL, SEED, OPS (T1 ops, 3000), TTL (server BLOOMD_LOCK_LEASE_S, 3)
pub mod pb {
    tonic::include_proto!("bloomfs.v1");
}
use pb::bloom_fs_client::BloomFsClient;
use pb::*;
use std::collections::BTreeMap;
use std::time::Duration;
use tonic::transport::Channel;
use tonic::{Request, Status};

#[derive(Clone)]
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: u64) -> u64 {
        if n == 0 { 0 } else { self.next() % n }
    }
    fn pct(&mut self, p: u64) -> bool {
        self.below(100) < p
    }
}
fn errno(e: &Status) -> i64 {
    e.metadata()
        .get("x-errno")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok())
        .unwrap_or(-1)
}

const MAXU: u64 = u64::MAX;
#[derive(Clone)]
struct Cx {
    c: BloomFsClient<Channel>,
    token: String,
    vol: String,
    branch: String,
    client: String,
    epoch: u64,
}
impl Cx {
    fn ctx(&self) -> Option<Ctx> {
        Some(Ctx {
            volume: self.vol.clone(),
            session_id: self.branch.clone(),
            caller: Some(Caller {
                uid: 0,
                gid: 0,
                groups: vec![],
            }),
        })
    }
    fn rq<T>(&self, m: T) -> Request<T> {
        let mut r = Request::new(m);
        r.metadata_mut()
            .insert("authorization", format!("Bearer {}", self.token).parse().unwrap());
        r
    }
    async fn renew(&mut self) -> RenewLeaseResp {
        let r = self
            .c
            .renew_lease(self.rq(RenewLeaseReq {
                ctx: self.ctx(),
                client_id: self.client.clone(),
            }))
            .await
            .expect("renew")
            .into_inner();
        self.epoch = r.lease_epoch;
        r
    }
    async fn set(
        &mut self,
        ino: u64,
        owner: u64,
        cls: LockClass,
        t: LockType,
        s: u64,
        e: u64,
    ) -> Result<SetLockResp, Status> {
        // a retryable error (x-retryable: transaction retries exhausted under contention) is retried by the client, like any other RPC
        let mut tries = 0;
        loop {
            let r = self.set_once(ino, owner, cls, t, s, e).await;
            match &r {
                Err(e) if e.metadata().get("x-retryable").is_some() && tries < 8 => {
                    tries += 1;
                    tokio::time::sleep(Duration::from_millis(5 * tries)).await;
                }
                _ => return r,
            }
        }
    }
    async fn set_once(
        &mut self,
        ino: u64,
        owner: u64,
        cls: LockClass,
        t: LockType,
        s: u64,
        e: u64,
    ) -> Result<SetLockResp, Status> {
        self.c
            .set_lock(self.rq(SetLockReq {
                ctx: self.ctx(),
                ino,
                client_id: self.client.clone(),
                lease_epoch: self.epoch,
                owner,
                cls: cls as i32,
                r#type: t as i32,
                start: s,
                end: e,
                pid: 100 + owner as u32,
            }))
            .await
            .map(|r| r.into_inner())
    }
    async fn get(
        &mut self,
        ino: u64,
        owner: u64,
        cls: LockClass,
        t: LockType,
        s: u64,
        e: u64,
    ) -> Result<Option<LockInfo>, Status> {
        self.c
            .get_lock(self.rq(GetLockReq {
                ctx: self.ctx(),
                ino,
                client_id: self.client.clone(),
                lease_epoch: self.epoch,
                owner,
                cls: cls as i32,
                r#type: t as i32,
                start: s,
                end: e,
                pid: 1,
            }))
            .await
            .map(|r| r.into_inner().lock.filter(|l| l.r#type != 0))
    }
    async fn rel_owner(&mut self, ino: u64, owner: u64) {
        self.c
            .release_owner(self.rq(ReleaseOwnerReq {
                ctx: self.ctx(),
                client_id: self.client.clone(),
                owner,
                ino,
                cls: 0,
                all_classes: true,
            }))
            .await
            .expect("release_owner");
    }
    async fn rel_client(&mut self) {
        self.c
            .release_client(self.rq(ReleaseClientReq {
                ctx: self.ctx(),
                client_id: self.client.clone(),
            }))
            .await
            .expect("release_client");
    }
    async fn poll_lock(&mut self, ino: u64, owner: u64, cls: LockClass, t: LockType, s: u64, e: u64, rng: &mut Rng) {
        // the client-side SETLKW
        let mut wait = 10;
        loop {
            if self.set(ino, owner, cls, t, s, e).await.expect("set").granted {
                return;
            }
            tokio::time::sleep(Duration::from_millis(wait + rng.below(10))).await;
            wait = (wait * 2).min(50);
        }
    }
}

// ---------------------------------------------------------------- per-byte reference (T1): universe of CELLS bytes + one cell for "[CELLS, EOF]"
const CELLS: usize = 12; // bytes 0..11, cell 12 = [12, u64::MAX]
fn cell_of(x: u64) -> usize {
    if x >= CELLS as u64 { CELLS } else { x as usize }
}
fn span(s: u64, e: u64) -> std::ops::RangeInclusive<usize> {
    cell_of(s)..=cell_of(e)
}
// owner key (client index, owner) -> per-cell type 0/1/2
type Table = BTreeMap<(u64, usize, u64, bool), [u8; CELLS + 1]>; // (ino, client, owner, flock?) -> cells
fn ref_conflict(
    tab: &Table,
    ino: u64,
    flock: bool,
    me: (usize, u64),
    t: u8,
    s: u64,
    e: u64,
    live: &[bool],
) -> Vec<(usize, u64, u8, u64, u64)> {
    // all maximal runs of other live owners overlapping [s,e] and conflicting: (client, owner, type, start, end)
    let mut out = vec![];
    for ((i, c, o, f), cells) in tab {
        if *i != ino || *f != flock || (*c, *o) == me || !live[*c] {
            continue;
        }
        let mut k = 0;
        while k <= CELLS {
            if cells[k] == 0 {
                k += 1;
                continue;
            }
            let ty = cells[k];
            let mut j = k;
            while j < CELLS && cells[j + 1] == ty {
                j += 1;
            }
            let (rs, re) = (k as u64, if j == CELLS { MAXU } else { j as u64 });
            if rs <= e && s <= re && (t == 2 || ty == 2) {
                out.push((*c, *o, ty, rs, re));
            }
            k = j + 1;
        }
    }
    out
}

fn lt(t: u8) -> LockType {
    match t {
        0 => LockType::LtUnlock,
        1 => LockType::LtRead,
        _ => LockType::LtWrite,
    }
}

struct Out {
    findings: Vec<String>,
}
impl Out {
    fn bad(&mut self, s: String) {
        if self.findings.len() < 30 {
            println!("    FINDING {s}");
        }
        self.findings.push(s);
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let a: Vec<String> = std::env::args().collect();
    let token = std::fs::read_to_string(&a[2])?.trim().to_string();
    let env = |k: &str, d: u64| std::env::var(k).ok().and_then(|s| s.parse().ok()).unwrap_or(d);
    let (seed, nops, ttl) = (env("SEED", 1), env("OPS", 3000) as usize, env("TTL", 6));
    let tag = std::process::id();
    let mut base = Cx {
        c: BloomFsClient::connect(a[1].clone()).await?,
        token,
        vol: std::env::var("VOL").unwrap_or_default(),
        branch: String::new(),
        client: String::new(),
        epoch: 0,
    };
    let mut out = Out { findings: vec![] };
    // inodes: plain files created for the test
    let mut inos = vec![];
    for k in 0..6 {
        let r = base
            .c
            .create(base.rq(CreateReq {
                ctx: base.ctx(),
                parent: 1,
                name: format!("lk{tag}-{k}"),
                mode: 0o644,
                flags: 0,
                excl: true,
            }))
            .await?
            .into_inner();
        inos.push(r.ino);
    }

    // ---------------------------------------------------------------- T1
    println!(
        "T1: {nops} random ops, 4 clients x 3 owners, 3 inodes, posix ranges in a {CELLS}-byte universe + EOF, flock whole-file, vs a per-byte reference (seed {seed})"
    );
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let nc = 4usize;
    let mut cl: Vec<Cx> = (0..nc)
        .map(|i| {
            let mut c = base.clone();
            c.client = format!("t1-{tag}-c{i}");
            c
        })
        .collect();
    for c in cl.iter_mut() {
        c.renew().await;
    }
    let mut obs = base.clone();
    obs.client = format!("t1-{tag}-obs");
    obs.renew().await;
    let mut tab: Table = BTreeMap::new();
    let live = vec![true; nc];
    // like a real mount: a heartbeat task per client (every TTL/3), so slow steps never expire a lease
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    for c in cl.iter().chain(std::iter::once(&obs)) {
        let (mut hb, stop) = (c.clone(), stop.clone());
        tokio::spawn(async move {
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(ttl * 1000 / 3)).await;
                hb.renew().await;
            }
        });
    }
    let mut stats: BTreeMap<&str, u64> = BTreeMap::new();
    let tino = &inos[..3];
    for step in 0..nops {
        let ci = rng.below(nc as u64) as usize;
        let owner = 1 + rng.below(3);
        let ino = tino[rng.below(3) as usize];
        let flock = rng.pct(15);
        let roll = rng.below(100);
        if roll < 62 {
            // set
            let t = [0u8, 1, 2][rng.below(3) as usize];
            let (s, e) = if flock {
                (0, MAXU)
            } else {
                let s = rng.below(CELLS as u64);
                let e = if rng.pct(15) {
                    MAXU
                } else {
                    (s + rng.below(5)).min(CELLS as u64 - 1)
                };
                (s, e)
            };
            let (s, e) = if !flock && s > e { (e, s) } else { (s, e) };
            let want = t == 0 || ref_conflict(&tab, ino, flock, (ci, owner), t, s, e, &live).is_empty();
            let got = cl[ci]
                .set(
                    ino,
                    owner,
                    if flock { LockClass::LcFlock } else { LockClass::LcPosix },
                    lt(t),
                    s,
                    e,
                )
                .await;
            match got {
                Ok(r) => {
                    if r.granted != want {
                        out.bad(format!("step {step}: client {ci} owner {owner} ino {ino} {} type {t} [{s},{e}]: server granted={} reference granted={want}", if flock { "flock" } else { "posix" }, r.granted));
                    }
                    *stats
                        .entry(if r.granted { "set-granted" } else { "set-refused" })
                        .or_default() += 1;
                    if r.granted && want {
                        let cells = tab.entry((ino, ci, owner, flock)).or_insert([0; CELLS + 1]);
                        for k in span(s, e) {
                            cells[k] = t;
                        }
                        if cells.iter().all(|x| *x == 0) {
                            tab.remove(&(ino, ci, owner, flock));
                        }
                    } else if !r.granted {
                        // the conflict info must name a live other owner's maximal run
                        let runs = ref_conflict(&tab, ino, flock, (ci, owner), t, s, e, &live);
                        let c = r.conflict.unwrap_or_default();
                        if !runs.iter().any(|(rc, _, ty, rs, re)| {
                            c.client_id == format!("t1-{tag}-c{rc}")
                                && c.r#type as u8 == *ty
                                && c.start == *rs
                                && c.end == *re
                        }) {
                            out.bad(format!(
                                "step {step}: conflict info {c:?} is none of the reference runs {runs:?}"
                            ));
                        }
                    }
                }
                Err(e) => out.bad(format!("step {step}: set failed: {e}")),
            }
        } else if roll < 74 {
            // get
            let t = [1u8, 2][rng.below(2) as usize];
            let (s, e) = if flock {
                (0, MAXU)
            } else {
                let s = rng.below(CELLS as u64);
                (
                    s,
                    if rng.pct(15) {
                        MAXU
                    } else {
                        (s + rng.below(4)).min(CELLS as u64 - 1)
                    },
                )
            };
            let runs = ref_conflict(&tab, ino, flock, (ci, owner), t, s, e, &live);
            match cl[ci]
                .get(
                    ino,
                    owner,
                    if flock { LockClass::LcFlock } else { LockClass::LcPosix },
                    lt(t),
                    s,
                    e,
                )
                .await
            {
                Ok(None) => {
                    if !runs.is_empty() {
                        out.bad(format!(
                            "step {step}: GetLock says free, reference has conflicts {runs:?}"
                        ));
                    }
                }
                Ok(Some(l)) => {
                    let first = runs.iter().map(|r| r.3).min();
                    if !runs.iter().any(|(rc, _, ty, rs, re)| {
                        l.client_id == format!("t1-{tag}-c{rc}")
                            && l.r#type as u8 == *ty
                            && l.start == *rs
                            && l.end == *re
                    }) {
                        out.bad(format!("step {step}: GetLock {l:?} is none of {runs:?}"));
                    } else if Some(l.start) != first {
                        out.bad(format!(
                            "step {step}: GetLock {l:?} is not the smallest start ({first:?})"
                        ));
                    }
                }
                Err(e) => out.bad(format!("step {step}: get failed: {e}")),
            }
            *stats.entry("get").or_default() += 1;
        } else if roll < 86 {
            // release owner on one inode (or every inode)
            let all = rng.pct(30);
            cl[ci].rel_owner(if all { 0 } else { ino }, owner).await;
            tab.retain(|(i, c, o, _), _| !((*c, *o) == (ci, owner) && (all || *i == ino)));
            *stats.entry("release-owner").or_default() += 1;
        } else if roll < 89 {
            // clean unmount + remount of one client
            cl[ci].rel_client().await;
            tab.retain(|(_, c, _, _), _| *c != ci);
            let r = cl[ci].renew().await;
            if r.lost {
                out.bad(format!("step {step}: renew after a CLEAN ReleaseClient says lost"));
            }
            *stats.entry("release-client+renew").or_default() += 1;
        } else {
            // full probe: observer reads the whole table through GetLock, cell by cell, both classes, all inodes
            for &i in tino {
                for flock in [false, true] {
                    let cells: Vec<u64> = if flock { vec![0] } else { (0..=CELLS as u64).collect() };
                    for cell in cells {
                        let (s, e) = if flock {
                            (0, MAXU)
                        } else if cell as usize == CELLS {
                            (CELLS as u64, MAXU)
                        } else {
                            (cell, cell)
                        };
                        for t in [1u8, 2] {
                            let runs = ref_conflict(&tab, i, flock, (usize::MAX, 0), t, s, e, &live);
                            let got = obs
                                .get(
                                    i,
                                    99,
                                    if flock { LockClass::LcFlock } else { LockClass::LcPosix },
                                    lt(t),
                                    s,
                                    e,
                                )
                                .await;
                            match got {
                                Ok(g) => {
                                    if g.is_some() != !runs.is_empty() {
                                        out.bad(format!("step {step}: probe ino {i} {} cell {cell} type {t}: server {:?} reference {runs:?}", if flock { "flock" } else { "posix" }, g));
                                    }
                                }
                                Err(e) => out.bad(format!("probe failed: {e}")),
                            }
                        }
                    }
                }
            }
            *stats.entry("full-probe").or_default() += 1;
        }
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    println!("    counts {stats:?}; findings so far {}", out.findings.len());
    for c in cl.iter_mut() {
        c.rel_client().await;
    }

    // ---------------------------------------------------------------- T2 lease expiry
    println!("T2: lease expiry (server TTL {ttl}s): killed client, partition, lost lease, clean release");
    let ino = inos[3];
    let mut x = base.clone();
    x.client = format!("t2-{tag}-x");
    let r0 = x.renew().await;
    let mut y = base.clone();
    y.client = format!("t2-{tag}-y");
    y.renew().await;
    let g = x
        .set(ino, 1, LockClass::LcPosix, LockType::LtWrite, 0, 99)
        .await
        .unwrap()
        .granted;
    let c = y
        .set(ino, 1, LockClass::LcPosix, LockType::LtRead, 50, 50)
        .await
        .unwrap()
        .granted;
    println!("    X took W[0,99]: {g}; Y R[50] while X alive: granted={c} (want false)");
    if !g || c {
        out.bad("T2: basic conflict".into());
    }
    // heartbeat X for 2 TTLs: Y still blocked
    for _ in 0..(2 * ttl + 1) {
        tokio::time::sleep(Duration::from_secs(1)).await;
        x.renew().await;
        y.renew().await;
    }
    if y.set(ino, 1, LockClass::LcPosix, LockType::LtRead, 50, 50)
        .await
        .unwrap()
        .granted
    {
        out.bad("T2: Y was granted while X kept renewing its lease".into());
    }
    println!("    X heartbeats for {}s: Y still refused", 2 * ttl + 1);
    // X is killed (no more calls)
    tokio::time::sleep(Duration::from_secs(ttl + 2)).await;
    y.renew().await;
    let gy = y
        .set(ino, 1, LockClass::LcPosix, LockType::LtRead, 50, 50)
        .await
        .unwrap()
        .granted;
    println!("    X killed, TTL passed: Y R[50] granted={gy} (want true: a dead lock never blocks)");
    if !gy {
        out.bad("T2: Y still refused after X's lease expired".into());
    }
    // sweeper removed the dead rows (give it a moment), X comes back
    match x.set(ino, 1, LockClass::LcPosix, LockType::LtWrite, 0, 0).await {
        Err(e) => println!("    X's old epoch: {} errno {} ({})", e.code(), errno(&e), e.message()),
        Ok(r) => out.bad(format!("T2: stale-epoch SetLock was served: {r:?}")),
    }
    if x.set(ino, 1, LockClass::LcPosix, LockType::LtWrite, 0, 0)
        .await
        .map_err(|e| (e.code(), errno(&e)))
        .err()
        != Some((tonic::Code::FailedPrecondition, 5))
    {
        out.bad("T2: lease-lost must be FAILED_PRECONDITION x-errno 5".into());
    }
    let r1 = x.renew().await;
    println!(
        "    X renews: lost={} epoch {} -> {} (want lost=true, epoch up)",
        r1.lost, r0.lease_epoch, r1.lease_epoch
    );
    if !r1.lost || r1.lease_epoch <= r0.lease_epoch {
        out.bad("T2: renew after expiry must report lost=true and a higher epoch".into());
    }
    let gx = x
        .set(ino, 2, LockClass::LcPosix, LockType::LtWrite, 50, 50)
        .await
        .unwrap()
        .granted;
    if gx {
        out.bad("T2: X got W[50] although Y holds R[50]".into());
    }
    y.rel_client().await;
    let gx = x
        .set(ino, 2, LockClass::LcPosix, LockType::LtWrite, 50, 50)
        .await
        .unwrap()
        .granted;
    println!("    Y unmounts cleanly: X W[50] granted={gx} (want true)");
    if !gx {
        out.bad("T2: ReleaseClient did not free Y's locks".into());
    }
    // X's old W[0,99] from the previous epoch must be gone: Y remounts and takes W[0,10]
    let r = y.renew().await;
    if r.lost {
        out.bad("T2: renew after clean release reported lost".into());
    }
    if !y
        .set(ino, 3, LockClass::LcPosix, LockType::LtWrite, 0, 10)
        .await
        .unwrap()
        .granted
    {
        out.bad("T2: X's pre-expiry lock was revived by its new lease".into());
    }
    // partitioned-but-alive client: a call without a lease at all
    let mut z = base.clone();
    z.client = format!("t2-{tag}-z");
    z.epoch = 7;
    match z.set(ino, 1, LockClass::LcPosix, LockType::LtRead, 0, 0).await {
        Err(e) if e.code() == tonic::Code::FailedPrecondition => {
            println!("    no lease at all: refused ({})", e.message())
        }
        other => out.bad(format!("T2: SetLock without a lease: {other:?}")),
    }
    x.rel_client().await;
    y.rel_client().await;

    // ---------------------------------------------------------------- T3 replay
    println!("T3: the same call twice (lost reply) changes nothing");
    let ino = inos[4];
    let mut p = base.clone();
    p.client = format!("t3-{tag}-p");
    p.renew().await;
    let mut q = base.clone();
    q.client = format!("t3-{tag}-q");
    q.renew().await;
    for _ in 0..2 {
        if !p
            .set(ino, 5, LockClass::LcPosix, LockType::LtWrite, 10, 20)
            .await
            .unwrap()
            .granted
        {
            out.bad("T3: replay of a grant answered refused".into());
        }
    }
    for _ in 0..2 {
        if q.set(ino, 5, LockClass::LcPosix, LockType::LtRead, 15, 15)
            .await
            .unwrap()
            .granted
        {
            out.bad("T3: replay of a refusal answered granted".into());
        }
    }
    for _ in 0..2 {
        if !p
            .set(ino, 5, LockClass::LcPosix, LockType::LtUnlock, 10, 20)
            .await
            .unwrap()
            .granted
        {
            out.bad("T3: replay of an unlock refused".into());
        }
    }
    p.rel_owner(ino, 5).await;
    p.rel_owner(ino, 5).await; // second one: nothing to do
    if !q
        .set(ino, 5, LockClass::LcPosix, LockType::LtWrite, 0, MAXU)
        .await
        .unwrap()
        .granted
    {
        out.bad("T3: lock not free after unlock + double release".into());
    }
    p.rel_client().await;
    q.rel_client().await;
    println!("    ok");

    // ---------------------------------------------------------------- T4 mutual exclusion
    println!("T4: 8 tasks on 4 clients increment a counter in a file under a W lock (posix byte range, then flock)");
    for (k, flock) in [(5usize, false), (5usize, true)] {
        let ino = inos[k];
        base.c
            .write(base.rq(WriteReq {
                ctx: base.ctx(),
                ino,
                offset: 0,
                data: 0u64.to_le_bytes().to_vec(),
                append: false,
            }))
            .await?;
        let per = 12u64;
        let mut set = tokio::task::JoinSet::new();
        let clients: Vec<Cx> = (0..4)
            .map(|i| {
                let mut c = base.clone();
                c.client = format!("t4-{tag}-{}-{i}", flock as u8);
                c
            })
            .collect();
        let mut renewed = vec![];
        for mut c in clients {
            c.renew().await;
            renewed.push(c);
        }
        for w in 0..8usize {
            let mut c = renewed[w % 4].clone();
            let mut r = Rng(seed + w as u64 * 31 + 5);
            set.spawn(async move {
                let owner = 1000 + w as u64;
                let cls = if flock { LockClass::LcFlock } else { LockClass::LcPosix };
                for _ in 0..per {
                    c.poll_lock(ino, owner, cls, LockType::LtWrite, 100, 100, &mut r).await;
                    let cur =
                        c.c.read(c.rq(ReadReq {
                            ctx: c.ctx(),
                            ino,
                            offset: 0,
                            len: 8,
                        }))
                        .await
                        .unwrap()
                        .into_inner()
                        .data;
                    let v = u64::from_le_bytes(cur[..8].try_into().unwrap());
                    tokio::time::sleep(Duration::from_millis(r.below(4))).await;
                    c.c.write(c.rq(WriteReq {
                        ctx: c.ctx(),
                        ino,
                        offset: 0,
                        data: (v + 1).to_le_bytes().to_vec(),
                        append: false,
                    }))
                    .await
                    .unwrap();
                    c.set(ino, owner, cls, LockType::LtUnlock, 100, 100).await.unwrap();
                }
            });
        }
        while let Some(r) = set.join_next().await {
            r?;
        }
        let fin = base
            .c
            .read(base.rq(ReadReq {
                ctx: base.ctx(),
                ino,
                offset: 0,
                len: 8,
            }))
            .await?
            .into_inner()
            .data;
        let v = u64::from_le_bytes(fin[..8].try_into().unwrap());
        println!(
            "    {}: counter {v} (want {})",
            if flock { "flock" } else { "posix" },
            8 * per
        );
        if v != 8 * per {
            out.bad(format!(
                "T4 {}: lost updates, counter {v} != {}",
                if flock { "flock" } else { "posix" },
                8 * per
            ));
        }
        for c in renewed.iter_mut() {
            c.rel_client().await;
        }
    }

    // ---------------------------------------------------------------- T5 SQLite sequences
    for nclients in [2usize, 4] {
        println!(
            "T5: SQLite rollback-journal lock sequences, {nclients} clients interleaved randomly (invariants: one RESERVED+, EXCLUSIVE alone, PENDING blocks new SHARED)"
        );
        let ino = inos[0];
        let (pend, resv, sh0, shn) = (0x4000_0000u64, 0x4000_0001u64, 0x4000_0002u64, 0x4000_0002u64 + 509);
        #[derive(Clone, Copy, PartialEq, Debug)]
        enum St {
            None,
            Shared,
            Reserved,
            Pending,
            Excl,
        }
        let mut cs: Vec<Cx> = (0..nclients)
            .map(|i| {
                let mut c = base.clone();
                c.client = format!("t5-{tag}-{nclients}-{i}");
                c
            })
            .collect();
        for c in cs.iter_mut() {
            c.renew().await;
        }
        let mut st = vec![St::None; nclients];
        let mut rng = Rng(seed * 77 + nclients as u64);
        let mut cnt: BTreeMap<&str, u64> = BTreeMap::new();
        let mut excl_blocked_checks = 0;
        macro_rules! lockb {
            ($c:expr, $t:expr, $s:expr, $e:expr) => {
                $c.set(ino, 1, LockClass::LcPosix, $t, $s, $e)
                    .await
                    .expect("set")
                    .granted
            };
        }
        for step in 0..(nops / 2) {
            if step % 4 == 0 {
                for c in cs.iter_mut() {
                    c.renew().await;
                }
            }
            let i = rng.below(nclients as u64) as usize;
            let others = |st: &Vec<St>, f: &dyn Fn(St) -> bool| st.iter().enumerate().any(|(j, s)| j != i && f(*s));
            let action = rng.below(7);
            match (action, st[i]) {
                (0 | 1, St::None) => {
                    // SHARED
                    let want = !others(&st, &|s| matches!(s, St::Pending | St::Excl));
                    let ok = if !lockb!(cs[i], LockType::LtRead, pend, pend) {
                        false
                    } else if !lockb!(cs[i], LockType::LtRead, sh0, shn) {
                        lockb!(cs[i], LockType::LtUnlock, pend, pend);
                        false
                    } else {
                        lockb!(cs[i], LockType::LtUnlock, pend, pend);
                        true
                    };
                    if ok != want {
                        out.bad(format!(
                            "T5 step {step}: client {i} SHARED: server {ok}, expected {want}; states {st:?}"
                        ));
                    }
                    if ok {
                        st[i] = St::Shared;
                    }
                    *cnt.entry(if ok { "shared-ok" } else { "shared-busy" }).or_default() += 1;
                    if !want && others(&st, &|s| s == St::Excl) {
                        excl_blocked_checks += 1;
                    }
                }
                (2, St::Shared) => {
                    // RESERVED
                    let want = !others(&st, &|s| matches!(s, St::Reserved | St::Pending | St::Excl));
                    let ok = lockb!(cs[i], LockType::LtWrite, resv, resv);
                    if ok != want {
                        out.bad(format!(
                            "T5 step {step}: client {i} RESERVED: server {ok}, expected {want}; states {st:?}"
                        ));
                    }
                    if ok {
                        st[i] = St::Reserved;
                    }
                    *cnt.entry(if ok { "reserved-ok" } else { "reserved-busy" }).or_default() += 1;
                }
                (3 | 4, St::Reserved | St::Pending) => {
                    // EXCLUSIVE (via PENDING)
                    let mut cur = st[i];
                    let want_p = cur == St::Pending || !others(&st, &|s| matches!(s, St::Pending | St::Excl));
                    let ok_p = cur == St::Pending || lockb!(cs[i], LockType::LtWrite, pend, pend);
                    if ok_p != want_p {
                        out.bad(format!(
                            "T5 step {step}: client {i} PENDING: server {ok_p}, expected {want_p}; states {st:?}"
                        ));
                    }
                    if ok_p {
                        if cur != St::Pending {
                            cur = St::Pending;
                            st[i] = St::Pending;
                        }
                        let want_x = !others(&st, &|s| s != St::None);
                        let ok_x = lockb!(cs[i], LockType::LtWrite, sh0, shn);
                        if ok_x != want_x {
                            out.bad(format!(
                                "T5 step {step}: client {i} EXCLUSIVE: server {ok_x}, expected {want_x}; states {st:?}"
                            ));
                        }
                        if ok_x {
                            st[i] = St::Excl;
                            *cnt.entry("excl-ok").or_default() += 1;
                        } else {
                            *cnt.entry("excl-stays-pending").or_default() += 1;
                        }
                    } else {
                        *cnt.entry("pending-busy").or_default() += 1;
                    }
                }
                (5, St::Excl | St::Pending | St::Reserved) => {
                    // downgrade to SHARED
                    if st[i] == St::Excl {
                        assert!(
                            lockb!(cs[i], LockType::LtRead, sh0, shn),
                            "own W->R downgrade must always be granted"
                        );
                    }
                    lockb!(cs[i], LockType::LtUnlock, pend, pend);
                    lockb!(cs[i], LockType::LtUnlock, resv, resv);
                    st[i] = St::Shared;
                    *cnt.entry("downgrade").or_default() += 1;
                }
                (6, s) if s != St::None => {
                    lockb!(cs[i], LockType::LtUnlock, 0, MAXU);
                    st[i] = St::None;
                    *cnt.entry("unlock").or_default() += 1;
                }
                (6, St::None) => {
                    // unixCheckReservedLock: someone else RESERVED+ ?
                    let held = cs[i]
                        .get(ino, 1, LockClass::LcPosix, LockType::LtWrite, resv, resv)
                        .await
                        .expect("get")
                        .is_some();
                    let want = others(&st, &|s| matches!(s, St::Reserved | St::Pending | St::Excl));
                    if held != want {
                        out.bad(format!(
                            "T5 step {step}: CheckReservedLock by {i}: server {held}, expected {want}; states {st:?}"
                        ));
                    }
                    *cnt.entry("check-reserved").or_default() += 1;
                }
                _ => {}
            }
            // invariants on the harness' view of what was granted
            let nres = st
                .iter()
                .filter(|s| matches!(s, St::Reserved | St::Pending | St::Excl))
                .count();
            if nres > 1 {
                out.bad(format!("T5 step {step}: two clients at RESERVED or above: {st:?}"));
            }
            if st.iter().any(|s| *s == St::Excl) && st.iter().filter(|s| **s != St::None).count() > 1 {
                out.bad(format!(
                    "T5 step {step}: EXCLUSIVE with another client holding a lock: {st:?}"
                ));
            }
            // directed: while someone is EXCLUSIVE, a SHARED attempt by every other client must be refused
            if let Some(x) = st.iter().position(|s| *s == St::Excl) {
                for j in (0..nclients).filter(|j| *j != x && st[*j] == St::None) {
                    let first = lockb!(cs[j], LockType::LtRead, pend, pend);
                    if first {
                        let second = lockb!(cs[j], LockType::LtRead, sh0, shn);
                        lockb!(cs[j], LockType::LtUnlock, pend, pend);
                        lockb!(cs[j], LockType::LtUnlock, sh0, shn);
                        if second {
                            out.bad(format!("T5 step {step}: client {j} got SHARED while {x} is EXCLUSIVE"));
                        }
                    }
                }
            }
        }
        println!("    {cnt:?}; directed SHARED-vs-EXCLUSIVE checks {excl_blocked_checks}");
        for c in cs.iter_mut() {
            c.rel_client().await;
        }
    }
    // killed EXCLUSIVE holder: others get BUSY until the lease runs out, then the lock is free (hot journal recovery can start)
    println!("T5b: client A holds EXCLUSIVE and is killed; B must see BUSY, then SHARED after the lease expired");
    {
        let ino = inos[0];
        let (pend, sh0, shn) = (0x4000_0000u64, 0x4000_0002u64, 0x4000_0002u64 + 509);
        let mut a = base.clone();
        a.client = format!("t5b-{tag}-a");
        a.renew().await;
        let mut b = base.clone();
        b.client = format!("t5b-{tag}-b");
        b.renew().await;
        a.set(ino, 1, LockClass::LcPosix, LockType::LtWrite, pend, pend)
            .await
            .unwrap();
        a.set(ino, 1, LockClass::LcPosix, LockType::LtWrite, sh0, shn)
            .await
            .unwrap();
        let busy = !b
            .set(ino, 1, LockClass::LcPosix, LockType::LtRead, pend, pend)
            .await
            .unwrap()
            .granted;
        let t = std::time::Instant::now();
        let mut ok = false;
        while t.elapsed().as_secs() < ttl + 4 {
            b.renew().await;
            if b.set(ino, 1, LockClass::LcPosix, LockType::LtRead, pend, pend)
                .await
                .unwrap()
                .granted
            {
                ok = b
                    .set(ino, 1, LockClass::LcPosix, LockType::LtRead, sh0, shn)
                    .await
                    .unwrap()
                    .granted;
                b.set(ino, 1, LockClass::LcPosix, LockType::LtUnlock, pend, pend)
                    .await
                    .unwrap();
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        println!(
            "    B busy at first: {busy}; B got SHARED after {:.1}s (lease {ttl}s): {ok}",
            t.elapsed().as_secs_f64()
        );
        if !busy || !ok {
            out.bad("T5b: killed EXCLUSIVE holder".into());
        }
        b.rel_client().await;
    }

    // ---------------------------------------------------------------- T6 branches
    println!("T6: the same inode number on two branches does not conflict");
    {
        let b1 = format!("lkb1-{tag}");
        let ino = inos[1];
        base.c
            .create_branch(base.rq(CreateBranchReq {
                ctx: base.ctx(),
                from_ref: "main".into(),
                name: b1.clone(),
            }))
            .await?;
        let mut m = base.clone();
        m.client = format!("t6-{tag}-m");
        m.renew().await;
        let mut f = base.clone();
        f.client = format!("t6-{tag}-f");
        f.branch = b1;
        f.renew().await;
        let g1 = m
            .set(ino, 1, LockClass::LcPosix, LockType::LtWrite, 0, 9)
            .await
            .unwrap()
            .granted;
        let g2 = f
            .set(ino, 1, LockClass::LcPosix, LockType::LtWrite, 0, 9)
            .await
            .unwrap()
            .granted;
        println!("    main W[0,9]: {g1}, branch W[0,9]: {g2} (want both true)");
        if !g1 || !g2 {
            out.bad("T6: locks leaked across branches".into());
        }
        m.rel_client().await;
        f.rel_client().await;
    }

    println!("\n================ {} finding(s)", out.findings.len());
    let mut seen = std::collections::HashSet::new();
    for f in &out.findings {
        if seen.insert(f.clone()) {
            println!("  - {f}");
        }
    }
    std::process::exit(i32::from(!out.findings.is_empty()));
}
