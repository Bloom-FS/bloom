//! Test: a client that CANCELS its write RPC at a random point (before it is sent, in flight, right after the commit) must never leave the server's
//! shared read sessions stale. A writer task sends Batch [Write register v, Create marker] (atomic) under a random cancel timeout; an observer proves the
//! commit WITHOUT depending on the ack by `create(marker, excl)` until it answers EEXIST (a write transaction: conflict-checked, so never fooled by a stale
//! snapshot). From that instant (+ a one-RTT allowance) every read of the register, polled hard through another connection, must return a value >= v.
//! usage: bloom-cancel-model <http://127.0.0.1:PORT> <token-file>   env: VOL, SEED, ITERS (per task, 25000), TASKS (2), ALLOW_MS (12), CANCEL_MAX_US (30000)
pub mod pb {
    tonic::include_proto!("bloomfs.v1");
}
use pb::bloom_fs_client::BloomFsClient;
use pb::*;
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tonic::transport::Channel;
use tonic::{Request, Status};

type R<T> = Result<T, i32>;
fn en(e: &Status) -> i32 {
    e.metadata()
        .get("x-errno")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok())
        .unwrap_or(-1)
}

#[derive(Clone)]
struct G {
    c: BloomFsClient<Channel>,
    token: String,
    vol: String,
    sess: String,
}
// Each oracle binary carries its own copy of the shared client helpers, so this one does not use all of them.
#[allow(dead_code)]
impl G {
    fn ctx(&self) -> Option<Ctx> {
        Some(Ctx {
            volume: self.vol.clone(),
            session_id: self.sess.clone(),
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
    async fn lookup(&mut self, p: u64, n: &str) -> R<(u64, Attr)> {
        self.c
            .lookup(self.rq(LookupReq {
                ctx: self.ctx(),
                parent: p,
                name: n.into(),
            }))
            .await
            .map(|e| {
                let e = e.into_inner();
                (e.ino, e.attr.unwrap())
            })
            .map_err(|e| en(&e))
    }
    async fn getattr(&mut self, i: u64) -> R<Attr> {
        self.c
            .get_attr(self.rq(GetAttrReq {
                ctx: self.ctx(),
                ino: i,
            }))
            .await
            .map(|a| a.into_inner())
            .map_err(|e| en(&e))
    }
    async fn create(&mut self, p: u64, n: &str, excl: bool) -> R<u64> {
        self.c
            .create(self.rq(CreateReq {
                ctx: self.ctx(),
                parent: p,
                name: n.into(),
                mode: 0o644,
                flags: 0,
                excl,
            }))
            .await
            .map(|e| e.into_inner().ino)
            .map_err(|e| en(&e))
    }
    async fn mkdir(&mut self, p: u64, n: &str) -> R<u64> {
        self.c
            .mkdir(self.rq(MkdirReq {
                ctx: self.ctx(),
                parent: p,
                name: n.into(),
                mode: 0o755,
            }))
            .await
            .map(|e| e.into_inner().ino)
            .map_err(|e| en(&e))
    }
    async fn write(&mut self, i: u64, off: u64, d: &[u8]) -> R<()> {
        self.c
            .write(self.rq(WriteReq {
                ctx: self.ctx(),
                ino: i,
                offset: off,
                data: d.to_vec(),
                append: false,
            }))
            .await
            .map(|_| ())
            .map_err(|e| en(&e))
    }
    async fn write_all(&mut self, i: u64, d: &[u8]) -> R<()> {
        let mut off = 0;
        for part in d.chunks(256 << 10) {
            self.write(i, off, part).await?;
            off += part.len() as u64;
        }
        Ok(())
    }
    async fn chmod(&mut self, i: u64, mode: u32) -> R<()> {
        self.c
            .set_attr(self.rq(SetAttrReq {
                ctx: self.ctx(),
                ino: i,
                mask: 1,
                mode,
                uid: 0,
                gid: 0,
                size: 0,
                atime_ns: 0,
                mtime_ns: 0,
            }))
            .await
            .map(|_| ())
            .map_err(|e| en(&e))
    }
    async fn unlink(&mut self, p: u64, n: &str) -> R<()> {
        self.c
            .unlink(self.rq(NameReq {
                ctx: self.ctx(),
                parent: p,
                name: n.into(),
            }))
            .await
            .map(|_| ())
            .map_err(|e| en(&e))
    }
    async fn rmdir(&mut self, p: u64, n: &str) -> R<()> {
        self.c
            .rmdir(self.rq(NameReq {
                ctx: self.ctx(),
                parent: p,
                name: n.into(),
            }))
            .await
            .map(|_| ())
            .map_err(|e| en(&e))
    }
    async fn rename(&mut self, p: u64, n: &str, np: u64, nn: &str, flags: u32) -> R<()> {
        self.c
            .rename(self.rq(RenameReq {
                ctx: self.ctx(),
                old_parent: p,
                old_name: n.into(),
                new_parent: np,
                new_name: nn.into(),
                flags,
            }))
            .await
            .map(|_| ())
            .map_err(|e| en(&e))
    }
    async fn read_all(&mut self, i: u64) -> R<Vec<u8>> {
        let mut out = vec![];
        let mut off = 0u64;
        loop {
            let r = self
                .c
                .read(self.rq(ReadReq {
                    ctx: self.ctx(),
                    ino: i,
                    offset: off,
                    len: 1 << 20,
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            off += r.data.len() as u64;
            out.extend_from_slice(&r.data);
            if r.eof || r.data.is_empty() {
                return Ok(out);
            }
        }
    }
    async fn list(&mut self, d: u64) -> R<BTreeSet<String>> {
        let (mut cookie, mut s) = (String::new(), BTreeSet::new());
        loop {
            let r = self
                .c
                .read_dir(self.rq(ReadDirReq {
                    ctx: self.ctx(),
                    ino: d,
                    cookie: cookie.clone(),
                    limit: 100,
                    plus: false,
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            for e in &r.entries {
                cookie = e.name.clone();
                s.insert(e.name.clone());
            }
            if r.eof || r.entries.is_empty() {
                return Ok(s);
            }
        }
    }
    async fn ensure_dir(&mut self, p: u64, n: &str) -> R<u64> {
        for _ in 0..4 {
            match self.lookup(p, n).await {
                Ok((i, _)) => return Ok(i),
                Err(2) => match self.mkdir(p, n).await {
                    Ok(i) => return Ok(i),
                    Err(17) => {}
                    Err(e) => return Err(e),
                },
                Err(e) => return Err(e),
            }
        }
        Err(-2)
    }
}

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
}
impl G {
    async fn reserve(&mut self, n: u32) -> Vec<u64> {
        let r = self
            .c
            .reserve_inos(self.rq(ReserveInosReq {
                ctx: self.ctx(),
                count: n,
            }))
            .await
            .unwrap()
            .into_inner();
        (r.first..r.first + u64::from(r.count)).collect()
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let a: Vec<String> = std::env::args().collect();
    let token = std::fs::read_to_string(&a[2])?.trim().to_string();
    let env = |k: &str, d: u64| std::env::var(k).ok().and_then(|s| s.parse().ok()).unwrap_or(d);
    let (seed, iters, tasks, allow_ms, cancel_max) = (
        env("SEED", 1),
        env("ITERS", 25_000) as usize,
        env("TASKS", 2) as usize,
        env("ALLOW_MS", 12),
        env("CANCEL_MAX_US", 30_000),
    );
    let vol = std::env::var("VOL").unwrap_or_default();
    let mk = |url: String, token: String, vol: String| async move {
        G {
            c: BloomFsClient::connect(url).await.unwrap(),
            token,
            vol,
            sess: String::new(),
        }
    };
    let mut g = mk(a[1].clone(), token.clone(), vol.clone()).await;
    let root = g
        .mkdir(1, &format!("cancel{}", std::process::id()))
        .await
        .map_err(|e| format!("mkdir {e}"))?;
    let t0 = Instant::now();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    // per task: its own register file; the reader polls it hard through its own connection
    let mut regs = vec![];
    for t in 0..tasks {
        let r = g.create(root, &format!("reg{t}"), true).await.unwrap();
        g.write(r, 0, &0u64.to_le_bytes()).await.unwrap();
        regs.push(r);
    }
    // reads: (task, start_us, value)
    let reads: Arc<Mutex<Vec<(usize, u64, u64)>>> = Arc::new(Mutex::new(vec![]));
    let mut readers = vec![];
    for (t, &reg_t) in regs.iter().enumerate().take(tasks) {
        for _ in 0..2 {
            let (mut rg, stop, reads, reg) = (
                mk(a[1].clone(), token.clone(), vol.clone()).await,
                stop.clone(),
                reads.clone(),
                reg_t,
            );
            readers.push(tokio::spawn(async move {
                let mut local = vec![];
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    let s = t0.elapsed().as_micros() as u64;
                    if let Ok(d) = rg.read_all(reg).await
                        && d.len() >= 8
                    {
                        local.push((t, s, u64::from_le_bytes(d[..8].try_into().unwrap())));
                    }
                }
                reads.lock().unwrap().extend(local);
            }));
        }
    }
    // writers
    println!(
        "CANCEL: {tasks} writers x {iters} iterations, Batch [Write reg, Create marker] cancelled after 0..{cancel_max} us at random, observer = create-excl of the marker, 4 hard-polling readers, seed {seed}"
    );
    let obs: Arc<Mutex<Vec<(usize, u64, u64)>>> = Arc::new(Mutex::new(vec![])); // (task, observed commit at us, value)
    let counts = Arc::new(Mutex::new([0u64; 3])); // acked, cancelled but committed, not committed
    let mut ws = vec![];
    for (t, &reg_t) in regs.iter().enumerate().take(tasks) {
        let (mut w, mut o, obs, counts, reg, url, token, vol) = (
            mk(a[1].clone(), token.clone(), vol.clone()).await,
            mk(a[1].clone(), token.clone(), vol.clone()).await,
            obs.clone(),
            counts.clone(),
            reg_t,
            a[1].clone(),
            token.clone(),
            vol.clone(),
        );
        ws.push(tokio::spawn(async move {
            let _ = (url, token, vol);
            let mut rng = Rng(seed
                .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                .wrapping_add(t as u64 * 7919 + 1)
                | 1);
            let mut inos: Vec<u64> = vec![];
            for i in 0..iters {
                if inos.is_empty() {
                    inos = w.reserve(500).await;
                }
                let ino = inos.pop().unwrap();
                let v = i as u64 + 1; // strictly increasing per task
                let name = format!("m{t}-{i}");
                let q = BatchReq {
                    ctx: w.ctx(),
                    batch_seq: 1,
                    fence: 1,
                    client_id: format!("c{t}-{i}"),
                    ops: vec![
                        BatchOp {
                            op: Some(batch_op::Op::Write(WriteOp {
                                ino: reg,
                                offset: 0,
                                data: v.to_le_bytes().to_vec(),
                                append: false,
                            })),
                        },
                        BatchOp {
                            op: Some(batch_op::Op::Create(CreateNode {
                                rdev: 0,
                                parent: root,
                                name: name.clone(),
                                ino,
                                mode: 0o100_644,
                                uid: 0,
                                gid: 0,
                                atime_ns: None,
                                mtime_ns: None,
                                excl: true,
                                data: vec![],
                                symlink: String::new(),
                            })),
                        },
                    ],
                };
                let cancel_us = rng.below(cancel_max + 1);
                let rq = w.rq(q);
                let fut = w.c.batch(rq);
                let acked = match tokio::time::timeout(Duration::from_micros(cancel_us), fut).await {
                    Ok(Ok(_)) => true,
                    Ok(Err(_)) => false,
                    Err(_) => false,
                };
                // observer: has the batch committed? create-excl of the marker: EEXIST = yes (decided by a conflict-checked write), Ok = no (and now it never will)
                let mut committed = acked;
                let mut t_obs = t0.elapsed().as_micros() as u64;
                if !acked {
                    let mut tries = 0;
                    loop {
                        match o.create(root, &name, true).await {
                            Err(17) => {
                                committed = true;
                                t_obs = t0.elapsed().as_micros() as u64;
                                break;
                            }
                            Ok(_) => break,
                            Err(5) | Err(-1) if tries < 50 => {
                                tries += 1;
                                tokio::time::sleep(Duration::from_millis(5)).await
                            }
                            Err(_) => break,
                        }
                    }
                }
                {
                    let mut c = counts.lock().unwrap();
                    if acked {
                        c[0] += 1
                    } else if committed {
                        c[1] += 1
                    } else {
                        c[2] += 1
                    }
                }
                if committed {
                    obs.lock()
                        .unwrap()
                        .push((t, if acked { t0.elapsed().as_micros() as u64 } else { t_obs }, v));
                }
            }
        }));
    }
    for w in ws {
        w.await?;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    for r in readers {
        r.await?;
    }
    let (mut obs, mut reads) = (obs.lock().unwrap().clone(), reads.lock().unwrap().clone());
    let c = *counts.lock().unwrap();
    println!(
        "  {} iterations in {:.0}s: acked {}, cancelled but committed {}, cancelled and not committed {}; {} reads polled",
        tasks * iters,
        t0.elapsed().as_secs_f64(),
        c[0],
        c[1],
        c[2],
        reads.len()
    );
    // check: a read of reg_t that STARTS >= obs_time + allow must return >= the largest confirmed value of that task
    let allow = allow_ms * 1000;
    let mut bad: Vec<String> = vec![];
    let mut checked = 0u64;
    let mut worst_lag_us = 0u64;
    for t in 0..tasks {
        let mut o: Vec<(u64, u64)> = obs.iter().filter(|x| x.0 == t).map(|x| (x.1, x.2)).collect();
        o.sort();
        let mut r: Vec<(u64, u64)> = reads.iter().filter(|x| x.0 == t).map(|x| (x.1, x.2)).collect();
        r.sort();
        let (mut k, mut need, mut need_at) = (0usize, 0u64, 0u64);
        for (start, val) in r {
            while k < o.len() && o[k].0 + allow <= start {
                if o[k].1 > need {
                    need = o[k].1;
                    need_at = o[k].0;
                }
                k += 1;
            }
            checked += 1;
            if val < need {
                let lag = start.saturating_sub(need_at);
                worst_lag_us = worst_lag_us.max(lag);
                if bad.len() < 20 {
                    bad.push(format!(
                        "task {t}: a read started {} us after value {need} was proven committed returned {val}",
                        lag
                    ));
                }
            }
        }
    }
    obs.clear();
    reads.clear();
    println!(
        "  checked {checked} reads against the commit proofs (allowance {allow_ms} ms); worst staleness seen {:.1} ms",
        worst_lag_us as f64 / 1000.0
    );
    println!("================ {} finding(s)", bad.len());
    for b in &bad {
        println!("  - {b}");
    }
    let _ = BTreeSet::<u8>::new();
    std::process::exit(i32::from(!bad.is_empty()));
}
