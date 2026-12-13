//! Test: git-like sequences over PLAIN RPCs only (no Batch), several concurrent sessions in ONE shared repo layout
//! on one branch, with a per-session record of what it wrote/deleted that is verified after every step (lookup, full read,
//! readdir listing). Then probes for open-unlink-read, rename-over and rmdir at RPC level.
//! usage: bloom-git-model <http://127.0.0.1:PORT> <token-file>    env: VOL, SEED (1), ROUNDS (40), SESSIONS (4), RACE_TRIALS (600),
//!        ORPHAN_TTL_S (0 = skip the orphan checks; else the server's BLOOMD_ORPHAN_TTL_S)
pub mod pb {
    tonic::include_proto!("bloomfs.v1");
}
use pb::bloom_fs_client::BloomFsClient;
use pb::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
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
    fn bytes(&mut self, n: usize) -> Vec<u8> {
        (0..n).map(|_| (self.next() >> 24) as u8).collect()
    }
}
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

// ---------------------------------------------------------------- rmdir vs create races (regression for orphaned directories)
fn bnode(parent: u64, name: &str, ino: u64, mode: u32) -> BatchOp {
    BatchOp {
        op: Some(batch_op::Op::Create(CreateNode {
            rdev: 0,
            parent,
            name: name.into(),
            ino,
            mode,
            uid: 0,
            gid: 0,
            atime_ns: None,
            mtime_ns: None,
            excl: true,
            data: vec![],
            symlink: String::new(),
        })),
    }
}
impl G {
    async fn batch1(&mut self, client: &str, ops: Vec<BatchOp>) -> R<()> {
        let q = BatchReq {
            ctx: self.ctx(),
            batch_seq: 1,
            fence: 1,
            ops,
            client_id: client.into(),
        };
        self.c.batch(self.rq(q)).await.map(|_| ()).map_err(|e| en(&e))
    }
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
/// `trials` rounds of: one task removes directory D while three create a file / mkdir / rename a file INTO it, all released at once.
/// mode 0 = plain RPCs, 1 = Batch creators + plain rmdir, 2 = Batch for everything. Invariant: rmdir ok => every creator got ENOENT
/// (nothing acked inside a removed directory, nothing reachable only through it); rmdir ENOTEMPTY => the creators that were
/// acked are listed in D; any other outcome is a finding.
async fn race(g: &G, trials: usize, errs: &mut Vec<String>) {
    let mut r = g.clone();
    let root = r.mkdir(1, &format!("race{}", std::process::id())).await.unwrap();
    let (mut rm_ok, mut rm_busy, mut acked_in_busy) = (0u64, 0u64, 0u64);
    let mut by_mode = [(0u64, 0u64); 3];
    for t in 0..trials {
        let mode = t % 3;
        let d = r.mkdir(root, &format!("d{t}")).await.unwrap();
        let src = r.create(root, &format!("s{t}"), true).await.unwrap();
        let inos = if mode > 0 { r.reserve(4).await } else { vec![] };
        let bar = Arc::new(tokio::sync::Barrier::new(4));
        let mut set = tokio::task::JoinSet::new();
        for k in 0..4usize {
            let (mut c, bar, inos) = (g.clone(), bar.clone(), inos.clone());
            let cid = format!("race{}-{t}-{k}", std::process::id());
            set.spawn(async move {
                bar.wait().await;
                tokio::time::sleep(std::time::Duration::from_micros(((t * 7 + k * 13) % 5) as u64 * 400)).await;
                let res: R<()> = match (k, mode) {
                    (0, 2) => {
                        c.batch1(
                            &cid,
                            vec![BatchOp {
                                op: Some(batch_op::Op::Rmdir(NameOp {
                                    parent: root,
                                    name: format!("d{t}"),
                                })),
                            }],
                        )
                        .await
                    }
                    (0, _) => c.rmdir(root, &format!("d{t}")).await,
                    (1, 0) => c.create(d, "f", true).await.map(|_| ()),
                    (2, 0) => c.mkdir(d, "m").await.map(|_| ()),
                    (3, 0) => c.rename(root, &format!("s{t}"), d, "r", 0).await,
                    (1, _) => c.batch1(&cid, vec![bnode(d, "f", inos[0], 0o100_644)]).await,
                    (2, _) => c.batch1(&cid, vec![bnode(d, "m", inos[1], 0o040_755)]).await,
                    _ => {
                        c.batch1(
                            &cid,
                            vec![BatchOp {
                                op: Some(batch_op::Op::Rename(RenameOp {
                                    old_parent: root,
                                    old_name: format!("s{t}"),
                                    new_parent: d,
                                    new_name: "r".into(),
                                    flags: 0,
                                })),
                            }],
                        )
                        .await
                    }
                };
                (k, res)
            });
        }
        let mut res: Vec<Option<R<()>>> = vec![None, None, None, None];
        while let Some(j) = set.join_next().await {
            let (k, x) = j.unwrap();
            res[k] = Some(x);
        }
        let res: Vec<R<()>> = res.into_iter().map(|x| x.unwrap()).collect();
        let names = ["file", "mkdir", "rename-into"];
        match res[0] {
            Ok(()) => {
                rm_ok += 1;
                by_mode[mode].0 += 1;
                for k in 1..4 {
                    if res[k] != Err(2) {
                        errs.push(format!("race trial {t} (mode {mode}): rmdir OK but {} returned {:?} (a name was acked inside a removed directory)", names[k - 1], res[k]));
                    }
                }
                if r.lookup(root, &format!("d{t}")).await.err() != Some(2) {
                    errs.push(format!("race trial {t}: rmdir ok but the name d{t} still resolves"));
                }
                if r.lookup(root, &format!("s{t}")).await.is_err() {
                    errs.push(format!(
                        "race trial {t}: rename-into failed with ENOENT but the source s{t} is gone"
                    ));
                }
                // the orphaned directory keeps answering by number (retention) but holds nothing and takes no name
                if let Ok(l) = r.list(d).await {
                    if !l.is_empty() {
                        errs.push(format!("race trial {t}: removed directory (ino {d}) lists {l:?}"));
                    }
                }
                if let Ok(i) = r.create(d, "late", true).await {
                    errs.push(format!(
                        "race trial {t}: create under the removed directory {d} succeeded (ino {i})"
                    ));
                }
                if r.mkdir(d, "late-d").await.is_ok() {
                    errs.push(format!(
                        "race trial {t}: mkdir under the removed directory {d} succeeded"
                    ));
                }
                if r.rename(root, &format!("s{t}"), d, "late-r", 0).await != Err(2) {
                    errs.push(format!(
                        "race trial {t}: rename INTO the removed directory {d} did not fail with ENOENT"
                    ));
                }
                if r.rmdir(root, &format!("d{t}")).await != Err(2) {
                    errs.push(format!("race trial {t}: second rmdir of the same name is not ENOENT"));
                }
                // the same name again makes a NEW directory
                match r.mkdir(root, &format!("d{t}")).await {
                    Ok(n) if n != d => {}
                    other => errs.push(format!(
                        "race trial {t}: mkdir of the removed name gave {other:?}, old ino {d}"
                    )),
                }
            }
            Err(39) => {
                rm_busy += 1;
                by_mode[mode].1 += 1;
                let listed = r.list(d).await.unwrap_or_default();
                let want: Vec<&str> = [(1, "f"), (2, "m"), (3, "r")]
                    .iter()
                    .filter(|(k, _)| res[*k].is_ok())
                    .map(|(_, n)| *n)
                    .collect();
                if want.is_empty() {
                    errs.push(format!(
                        "race trial {t} (mode {mode}): rmdir said ENOTEMPTY but no creator succeeded: {:?}",
                        &res[1..]
                    ));
                }
                for n in &want {
                    if !listed.contains(*n) {
                        errs.push(format!("race trial {t} (mode {mode}): {n} was acked but is not listed in the directory ({listed:?})"));
                    }
                }
                acked_in_busy += want.len() as u64;
                for k in 1..4 {
                    if let Err(e) = res[k] {
                        errs.push(format!(
                            "race trial {t} (mode {mode}): {} failed with errno {e} although the directory survived",
                            names[k - 1]
                        ));
                    }
                }
            }
            Err(e) => errs.push(format!("race trial {t} (mode {mode}): rmdir failed with errno {e}")),
        }
    }
    // directed: inside one batch, a parent created, removed, then used
    let inos = r.reserve(4).await;
    let x = r
        .batch1(
            &format!("race{}-in-batch", std::process::id()),
            vec![
                bnode(root, "inb", inos[0], 0o040_755),
                BatchOp {
                    op: Some(batch_op::Op::Rmdir(NameOp {
                        parent: root,
                        name: "inb".into(),
                    })),
                },
                bnode(inos[0], "child", inos[1], 0o100_644),
            ],
        )
        .await;
    if x != Err(2) {
        errs.push(format!(
            "race: Batch [mkdir X, rmdir X, create X/child] answered {x:?}, want ENOENT"
        ));
    }
    println!(
        "RACE: {trials} trials x 4 concurrent clients (plain / batch creators / all batch): rmdir won {rm_ok}, creators won {rm_busy} (acked names kept {acked_in_busy}); by mode (rmdir won, creators won): {by_mode:?}"
    );
}

#[derive(Default)]
struct Own {
    live: BTreeMap<(u64, String), (u64, Vec<u8>, u32)>,
    gone: Vec<(u64, String, u64)>,
    errs: Vec<String>,
    stat: BTreeMap<&'static str, u64>,
    dirs: BTreeSet<u64>,
}

async fn verify(g: &mut G, o: &mut Own, who: &str, ctx: &str, sample: bool, rng: &mut Rng) {
    let keys: Vec<_> = o.live.keys().cloned().collect();
    let pick: Vec<_> = if sample && keys.len() > 14 {
        (0..14)
            .map(|_| keys[rng.below(keys.len() as u64) as usize].clone())
            .collect()
    } else {
        keys
    };
    let mut bad = vec![];
    for k in pick {
        let (ino, data, perm) = o.live[&k].clone();
        match g.lookup(k.0, &k.1).await {
            Ok((i, a)) => {
                if i != ino {
                    bad.push(format!("{}/{}: ino {i} want {ino}", k.0, k.1));
                    continue;
                }
                if a.mode & 0o7777 != perm || a.size != data.len() as u64 {
                    bad.push(format!(
                        "{}/{}: attr perm {:o} size {} want {perm:o} {}",
                        k.0,
                        k.1,
                        a.mode & 0o7777,
                        a.size,
                        data.len()
                    ));
                }
                match g.read_all(ino).await {
                    Ok(d) if d == data => {}
                    Ok(d) => bad.push(format!(
                        "{}/{}: content {} bytes want {}",
                        k.0,
                        k.1,
                        d.len(),
                        data.len()
                    )),
                    Err(e) => bad.push(format!("{}/{}: read errno {e}", k.0, k.1)),
                }
            }
            Err(e) => bad.push(format!("{}/{}: LOST (lookup errno {e}), ino {ino}", k.0, k.1)),
        }
    }
    let gsel: Vec<_> = if sample && o.gone.len() > 8 {
        (0..8)
            .map(|_| o.gone[rng.below(o.gone.len() as u64) as usize].clone())
            .collect()
    } else {
        o.gone.clone()
    };
    for (p, n, _) in gsel {
        if let Ok((i, _)) = g.lookup(p, &n).await {
            bad.push(format!("{p}/{n}: deleted but lookup finds ino {i}"));
        }
    }
    // listing of every directory this session touched
    for d in o.dirs.clone() {
        match g.list(d).await {
            Ok(names) => {
                for (k, _) in o.live.iter().filter(|(k, _)| k.0 == d) {
                    if !names.contains(&k.1) {
                        bad.push(format!("dir {d}: readdir misses {}", k.1));
                    }
                }
                for (p, n, _) in o.gone.iter().filter(|(p, _, _)| *p == d) {
                    if names.contains(n) {
                        bad.push(format!("dir {d}: readdir still lists deleted {n} (parent {p})"));
                    }
                }
            }
            Err(2) => {}
            Err(e) => bad.push(format!("dir {d}: readdir errno {e}")),
        }
    }
    for b in bad.into_iter().take(10) {
        o.errs.push(format!("[{who}] after {ctx}: {b}"));
    }
}

struct Shared {
    winners: Mutex<Vec<Vec<u8>>>,
    root: (u64, u64, u64, u64),
} // objects, pack, refs/heads, refs

async fn session(mut g: G, s: usize, seed: u64, rounds: usize, sh: Arc<Shared>) -> Own {
    let mut rng = Rng(seed
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(s as u64 * 7919 + 1));
    let mut o = Own::default();
    let who = format!("s{s}");
    let (objects, pack, heads, refs) = sh.root;
    o.dirs.insert(pack);
    o.dirs.insert(heads);
    let (mut k, mut last_ok_lock) = (0u64, 0u64);
    for _ in 0..rounds {
        k += 1;
        let step = rng.below(100);
        let name: &'static str;
        macro_rules! fail { ($($a:tt)*) => {{ o.errs.push(format!("[{who}] {}", format!($($a)*))); return o; }} }
        if step < 45 {
            // loose object: tmp_obj -> chmod -> rename into objects/xx/rest (noreplace sometimes); mkdir xx on ENOENT, retry
            name = "loose";
            let xx = format!("{:02x}", rng.below(6));
            let rest = format!("{s}-{k}-{:016x}", rng.next());
            let tmp = format!("tmp_obj_{s}_{k}");
            let sz = 30 + rng.below(4000) as usize;
            let data = rng.bytes(sz);
            let ino = match g.create(objects, &tmp, true).await {
                Ok(i) => i,
                Err(e) => fail!("create {tmp}: errno {e}"),
            };
            if let Err(e) = g.write_all(ino, &data).await {
                fail!("write {tmp}: errno {e}")
            }
            if let Err(e) = g.chmod(ino, 0o444).await {
                fail!("chmod {tmp}: errno {e}")
            }
            let flags = u32::from(rng.below(2) == 0);
            let mut done = false;
            let mut xd = 0;
            for attempt in 0..6 {
                xd = match g.ensure_dir(objects, &xx).await {
                    Ok(i) => i,
                    Err(e) => fail!("ensure objects/{xx}: errno {e}"),
                };
                match g.rename(objects, &tmp, xd, &rest, flags).await {
                    Ok(()) => {
                        done = true;
                        break;
                    }
                    Err(2) => {
                        *o.stat.entry("rename-into-vanished-dir-retry").or_default() += 1;
                        let _ = attempt;
                    }
                    Err(e) => fail!("rename {tmp} -> {xx}/{rest}: errno {e}"),
                }
            }
            if !done {
                fail!("rename {tmp} -> {xx}/{rest} kept failing with ENOENT")
            }
            o.dirs.insert(xd);
            o.live.insert((xd, rest), (ino, data, 0o444));
        } else if step < 60 {
            // a pack (+idx) written under tmp names then renamed
            name = "pack";
            for ext in ["pack", "idx"] {
                let tmp = format!("tmp_pack_{s}_{k}_{ext}");
                let fin = format!("pack-{s}-{k}.{ext}");
                let sz = 5_000 + rng.below(700_000) as usize;
                let data = rng.bytes(sz);
                let ino = match g.create(pack, &tmp, true).await {
                    Ok(i) => i,
                    Err(e) => fail!("create {tmp}: errno {e}"),
                };
                if let Err(e) = g.write_all(ino, &data).await {
                    fail!("write {tmp}: errno {e}")
                }
                if let Err(e) = g.chmod(ino, 0o444).await {
                    fail!("chmod {tmp}: errno {e}")
                }
                if let Err(e) = g.rename(pack, &tmp, pack, &fin, 0).await {
                    fail!("rename {tmp} -> {fin}: errno {e}")
                }
                o.live.insert((pack, fin), (ino, data, 0o444));
            }
        } else if step < 75 {
            // prune: unlink own loose objects after a pack was written, rmdir emptied xx dirs
            name = "prune";
            let loose: Vec<_> = o
                .live
                .keys()
                .filter(|(p, _)| *p != pack && *p != heads)
                .cloned()
                .collect();
            let mut touched = BTreeSet::new();
            for key in loose.into_iter().take(1 + rng.below(25) as usize) {
                if let Err(e) = g.unlink(key.0, &key.1).await {
                    fail!("unlink {}/{}: errno {e}", key.0, key.1)
                }
                let (ino, _, _) = o.live.remove(&key).unwrap();
                o.gone.push((key.0, key.1.clone(), ino));
                touched.insert(key.0);
            }
            for d in touched {
                let n = format!("{d:02x}");
                let _ = n; /* rmdir by name needs the name: look it up via objects listing */
                if let Ok(names) = g.list(objects).await {
                    for xn in names.into_iter().filter(|n| n.len() == 2) {
                        if let Ok((i, _)) = g.lookup(objects, &xn).await {
                            if i == d {
                                match g.rmdir(objects, &xn).await {
                                    Ok(()) => {
                                        *o.stat.entry("rmdir-xx-ok").or_default() += 1;
                                    }
                                    Err(39) => {}
                                    Err(2) => {}
                                    Err(e) => fail!("rmdir objects/{xn}: errno {e}"),
                                }
                            }
                        }
                    }
                }
            }
        } else if step < 85 {
            // gc: new pack + multi-pack-index (shared name, replaced by rename), then delete old own packs
            name = "gc";
            let mut fresh = vec![];
            for ext in ["pack", "idx"] {
                let tmp = format!("tmp_gc_{s}_{k}_{ext}");
                let fin = format!("pack-{s}-{k}-gc.{ext}");
                let sz = 5_000 + rng.below(300_000) as usize;
                let data = rng.bytes(sz);
                let ino = match g.create(pack, &tmp, true).await {
                    Ok(i) => i,
                    Err(e) => fail!("gc create {tmp}: errno {e}"),
                };
                if let Err(e) = g.write_all(ino, &data).await {
                    fail!("gc write: errno {e}")
                }
                if let Err(e) = g.rename(pack, &tmp, pack, &fin, 0).await {
                    fail!("gc rename {tmp}: errno {e}")
                }
                fresh.push(((pack, fin), (ino, data, 0o644)));
            }
            for (key, v) in fresh {
                o.live.insert(key, v);
            }
            let tmp = format!("multi-pack-index-{s}-{k}.tmp");
            let ml = 200 + rng.below(2000) as usize;
            let mdata = rng.bytes(ml);
            let mi = match g.create(pack, &tmp, true).await {
                Ok(i) => i,
                Err(e) => fail!("create {tmp}: errno {e}"),
            };
            if let Err(e) = g.write_all(mi, &mdata).await {
                fail!("mpi write: errno {e}")
            }
            if let Err(e) = g.rename(pack, &tmp, pack, "multi-pack-index", 0).await {
                fail!("rename mpi over multi-pack-index: errno {e}")
            }
            match g.lookup(pack, "multi-pack-index").await {
                Ok(_) => {}
                Err(e) => fail!("multi-pack-index missing after rename-over: errno {e}"),
            }
            let olds: Vec<_> = o
                .live
                .keys()
                .filter(|(p, n)| {
                    *p == pack
                        && !n.contains("-gc.")
                        && !n.ends_with(&format!("-{k}.pack"))
                        && !n.ends_with(&format!("-{k}.idx"))
                })
                .cloned()
                .collect();
            for key in olds {
                if let Err(e) = g.unlink(key.0, &key.1).await {
                    fail!("gc unlink {}: errno {e}", key.1)
                }
                let (ino, _, _) = o.live.remove(&key).unwrap();
                o.gone.push((key.0, key.1, ino));
            }
        } else if step < 95 {
            // own ref: lock file, write, rename over the ref (replaces and deletes the old inode)
            name = "ref";
            let refname = format!("b{s}");
            let lock = format!("{refname}.lock");
            let data = format!("{:040x}\n", rng.next()).into_bytes();
            let ino = match g.create(heads, &lock, true).await {
                Ok(i) => i,
                Err(e) => fail!("create {lock}: errno {e}"),
            };
            if let Err(e) = g.write_all(ino, &data).await {
                fail!("ref write: errno {e}")
            }
            if let Err(e) = g.rename(heads, &lock, heads, &refname, 0).await {
                fail!("rename lock over {refname}: errno {e}")
            }
            if let Some((old, _, _)) = o.live.remove(&(heads, refname.clone())) {
                o.gone.push((u64::MAX, "old-ref-inode".into(), old));
            }
            o.live.insert((heads, refname), (ino, data, 0o644));
            if let Ok((_, _)) = g.lookup(heads, &lock).await {
                fail!("lock file {lock} still exists after the rename")
            }
        } else {
            // shared packed-refs with a lock file: exclusive create must elect exactly one holder
            name = "packed-refs";
            match g.create(refs, "packed-refs.lock", true).await {
                Ok(ino) => {
                    let data = format!("s{s}-{k}-{:x}\n", rng.next()).into_bytes();
                    if let Err(e) = g.write_all(ino, &data).await {
                        fail!("packed-refs write: errno {e}")
                    }
                    sh.winners.lock().unwrap().push(data.clone());
                    if let Err(e) = g.rename(refs, "packed-refs.lock", refs, "packed-refs", 0).await {
                        fail!("rename packed-refs.lock: errno {e}")
                    }
                    last_ok_lock += 1;
                    *o.stat.entry("packed-refs-lock-won").or_default() += 1;
                }
                Err(17) => {
                    *o.stat.entry("packed-refs-lock-lost(EEXIST ok)").or_default() += 1;
                }
                Err(e) => fail!("packed-refs.lock create: errno {e}"),
            }
        }
        *o.stat.entry(name).or_default() += 1;
        verify(&mut g, &mut o, &who, &format!("step {k} ({name})"), true, &mut rng).await;
        if !o.errs.is_empty() {
            return o;
        }
    }
    let _ = last_ok_lock;
    verify(&mut g, &mut o, &who, "final", false, &mut rng).await;
    o
}

fn show<T: std::fmt::Debug>(what: &str, r: R<T>) {
    println!(
        "    {what:<58} {}",
        match r {
            Ok(v) => format!("ok {v:?}"),
            Err(e) => format!("errno {e}"),
        }
    );
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let a: Vec<String> = std::env::args().collect();
    let token = std::fs::read_to_string(&a[2])?.trim().to_string();
    let env = |k: &str, d: u64| std::env::var(k).ok().and_then(|s| s.parse().ok()).unwrap_or(d);
    let (seed, rounds, nsess) = (env("SEED", 1), env("ROUNDS", 40) as usize, env("SESSIONS", 4) as usize);
    let mut g = G {
        c: BloomFsClient::connect(a[1].clone()).await?,
        token,
        vol: std::env::var("VOL").unwrap_or_default(),
        sess: String::new(),
    };
    let tag = std::process::id();
    let repo = g
        .mkdir(1, &format!("repo{tag}"))
        .await
        .map_err(|e| format!("mkdir repo: {e}"))?;
    let objects = g.mkdir(repo, "objects").await.unwrap();
    let pack = g.mkdir(objects, "pack").await.unwrap();
    let refs = g.mkdir(repo, "refs").await.unwrap();
    let heads = g.mkdir(refs, "heads").await.unwrap();
    let sh = Arc::new(Shared {
        winners: Mutex::new(vec![]),
        root: (objects, pack, heads, refs),
    });
    println!(
        "GIT SEQUENCES: {nsess} sessions, ONE branch, ONE shared repo layout, plain RPCs only, {rounds} steps each, seed {seed}"
    );
    let mut t = tokio::task::JoinSet::new();
    for s in 0..nsess {
        t.spawn(session(g.clone(), s, seed, rounds, sh.clone()));
    }
    let mut errs = vec![];
    let mut stat: BTreeMap<&'static str, u64> = BTreeMap::new();
    let mut tot_live = 0;
    while let Some(r) = t.join_next().await {
        let o = r?;
        for (k, v) in &o.stat {
            *stat.entry(k).or_default() += v;
        }
        tot_live += o.live.len();
        errs.extend(o.errs);
    }
    println!("  step counts: {stat:?}; live objects verified: {tot_live}");
    // packed-refs: exactly one of the winners' payloads, no lock left
    let w = sh.winners.lock().unwrap().clone();
    match g.lookup(refs, "packed-refs").await {
        Ok((i, _)) => {
            let d = g.read_all(i).await.unwrap_or_default();
            if !w.contains(&d) {
                errs.push(format!(
                    "packed-refs content is none of the {} winners' payloads",
                    w.len()
                ));
            }
        }
        Err(e) => {
            if !w.is_empty() {
                errs.push(format!("packed-refs missing after {} winners: errno {e}", w.len()))
            }
        }
    }
    if g.lookup(refs, "packed-refs.lock").await.is_ok() {
        errs.push("packed-refs.lock left behind".into());
    }

    {
        let n = std::env::var("RACE_TRIALS")
            .ok()
            .and_then(|x| x.parse().ok())
            .unwrap_or(600usize);
        if n > 0 {
            race(&g, n, &mut errs).await;
        }
    }

    println!("PROBES (what a kernel holding the inode open would see)");
    let pd = g.mkdir(repo, "probe").await.unwrap();
    let f = g.create(pd, "open-file", true).await.unwrap();
    g.write_all(f, b"0123456789").await.unwrap();
    show(
        "Hold(open-file) (no-op rpc)",
        g.c.hold(g.rq(GetAttrReq { ctx: g.ctx(), ino: f }))
            .await
            .map(|_| ())
            .map_err(|e| en(&e)),
    );
    show("unlink(open-file)", g.unlink(pd, "open-file").await);
    show("Read(ino) after unlink", g.read_all(f).await.map(|d| d.len()));
    show(
        "GetAttr(ino) after unlink",
        g.getattr(f).await.map(|a| (a.size, a.nlink)),
    );
    show("Write(ino) after unlink", g.write(f, 0, b"x").await);
    show("SetAttr(ino, chmod) after unlink", g.chmod(f, 0o600).await);
    show(
        "Lookup(name) after unlink",
        g.lookup(pd, "open-file").await.map(|x| x.0),
    );
    let a_ = g.create(pd, "ref", true).await.unwrap();
    g.write_all(a_, b"old-commit").await.unwrap();
    let t_ = g.create(pd, "ref.lock", true).await.unwrap();
    g.write_all(t_, b"new-commit").await.unwrap();
    show(
        "rename(ref.lock -> ref) over existing",
        g.rename(pd, "ref.lock", pd, "ref", 0).await,
    );
    show(
        "Read(OLD ino of ref) after rename-over (reader had it open)",
        g.read_all(a_).await.map(|d| String::from_utf8_lossy(&d).to_string()),
    );
    show(
        "Read(ino of renamed lock) / Lookup(ref) ino matches",
        g.read_all(t_).await.map(|d| String::from_utf8_lossy(&d).to_string()),
    );
    show(
        "GetAttr(renamed ino) still valid (unlink via rename keeps ino)",
        g.getattr(t_).await.map(|a| a.size),
    );
    let c1 = g.create(pd, "excl-no", true).await.unwrap();
    g.write_all(c1, b"keep-me").await.unwrap();
    show(
        "Create(existing name, excl=false): same ino? data kept?",
        async {
            let i = g.create(pd, "excl-no", false).await?;
            let d = g.read_all(i).await?;
            Ok::<_, i32>((i == c1, String::from_utf8_lossy(&d).to_string()))
        }
        .await,
    );
    show("Create(existing name, excl=true)", g.create(pd, "excl-no", true).await);
    println!("    hard link: not probed here (the Link RPC is covered by bloom-link-model)");
    let d2 = g.mkdir(pd, "dir-open").await.unwrap();
    let fi = g.create(d2, "in", true).await.unwrap();
    let _ = fi;
    show("rmdir(non-empty)", g.rmdir(pd, "dir-open").await);
    show(
        "unlink(in) then rmdir(dir-open)",
        async {
            g.unlink(d2, "in").await?;
            g.rmdir(pd, "dir-open").await
        }
        .await,
    );
    show("GetAttr(removed dir ino)", g.getattr(d2).await.map(|a| a.mode));

    // ---------------- orphans (server run with BLOOMD_ORPHAN_TTL_S = ORPHAN_TTL_S)
    let ttl = env("ORPHAN_TTL_S", 0);
    if ttl > 0 {
        println!(
            "ORPHANS (server TTL {ttl}s): a reader holding the inode by number while another session removes the last name"
        );
        let mut chk = |ok: bool, what: String| {
            println!("    [{}] {what}", if ok { "ok" } else { "FAIL" });
            if !ok {
                errs.push(format!("orphans: {what}"));
            }
        };
        let mut o5: Option<u64> = None;
        let od = g.mkdir(repo, "orph").await.unwrap();
        // O1 unlink
        let data: Vec<u8> = (0..300_000u32).map(|i| (i % 251) as u8).collect();
        let f1 = g.create(od, "f1", true).await.unwrap();
        g.write_all(f1, &data).await.unwrap();
        g.unlink(od, "f1").await.unwrap();
        chk(
            g.read_all(f1).await.ok().as_ref() == Some(&data),
            "O1 unlink: Read(ino) returns the full 300000 bytes".into(),
        );
        chk(
            g.getattr(f1).await.map(|a| (a.nlink, a.size)) == Ok((0, 300_000)),
            format!(
                "O1 GetAttr(ino) after unlink: {:?} (want nlink 0, size 300000)",
                g.getattr(f1).await.map(|a| (a.nlink, a.size))
            ),
        );
        chk(
            g.lookup(od, "f1").await.err() == Some(2),
            "O1 Lookup(name) is ENOENT".into(),
        );
        chk(
            !g.list(od).await.unwrap().contains("f1"),
            "O1 readdir does not list the orphan".into(),
        );
        chk(
            g.write(f1, 0, b"PATCH").await.is_ok()
                && g.read_all(f1).await.map(|d| d[..5].to_vec()).ok() == Some(b"PATCH".to_vec()),
            "O1 Write(ino) + Read(ino) work on the orphan".into(),
        );
        chk(
            g.chmod(f1, 0o600).await.is_ok(),
            "O1 SetAttr(ino) works on the orphan".into(),
        );
        // O2 rename over
        let old = g.create(od, "ref", true).await.unwrap();
        g.write_all(old, b"old-commit-sha").await.unwrap();
        let lk = g.create(od, "ref.lock", true).await.unwrap();
        g.write_all(lk, b"new-commit-sha").await.unwrap();
        g.rename(od, "ref.lock", od, "ref", 0).await.unwrap();
        chk(
            g.read_all(old).await.ok() == Some(b"old-commit-sha".to_vec()),
            "O2 rename-over: the reader holding the OLD ref inode still reads the old content".into(),
        );
        chk(
            g.lookup(od, "ref").await.map(|x| x.0) == Ok(lk)
                && g.read_all(lk).await.ok() == Some(b"new-commit-sha".to_vec()),
            "O2 the name now resolves to the new inode".into(),
        );
        // O3 rmdir
        let dd = g.mkdir(od, "dir").await.unwrap();
        g.rmdir(od, "dir").await.unwrap();
        chk(
            g.getattr(dd).await.is_ok(),
            format!(
                "O3 GetAttr(ino of removed dir) still answers: {:?}",
                g.getattr(dd).await.map(|a| (a.nlink, a.mode))
            ),
        );
        // O4 a file that lives in a FROZEN layer (committed), unlinked in the head
        let fx = g.create(od, "committed", true).await.unwrap();
        g.write_all(fx, b"in-the-commit").await.unwrap();
        let cm =
            g.c.commit(g.rq(CommitReq {
                ctx: g.ctx(),
                branch: "main".into(),
                message: "t".into(),
            }))
            .await
            .unwrap()
            .into_inner()
            .commit_id;
        g.unlink(od, "committed").await.unwrap();
        chk(
            g.read_all(fx).await.ok() == Some(b"in-the-commit".to_vec()),
            "O4 unlink in the head of a committed file: the orphan reads fine".into(),
        );
        let mut gc = g.clone();
        gc.sess = cm.clone();
        // no orphan stays visible in the commit; the committed name keeps working
        let in_commit = match gc.lookup(od, "committed").await {
            Ok((i, _)) => gc.read_all(i).await.ok() == Some(b"in-the-commit".to_vec()),
            Err(_) => false,
        };
        chk(in_commit, format!("O4 commit {cm} still lists and reads the file"));
        // new files never reuse an orphan ino
        let nf = g.create(od, "after", true).await.unwrap();
        chk(
            ![f1, old, dd, fx].contains(&nf) && nf > f1.max(old).max(dd).max(fx),
            format!("inode numbers never reused: new file got {nf}, orphans {f1} {old} {dd} {fx}"),
        );
        // O5 two mounts on one branch: mount B (own connection) holds a pack open and reads it (full + mapped-style page reads) while
        // mount A deletes it (gc) and writes a new pack under the same name; B keeps reading for > 5 s, A and B see their own files.
        {
            let mut gb = G {
                c: BloomFsClient::connect(std::env::args().nth(1).unwrap()).await.unwrap(),
                token: g.token.clone(),
                vol: g.vol.clone(),
                sess: g.sess.clone(),
            };
            let pk: Vec<u8> = (0..1_000_000u32).map(|i| (i.wrapping_mul(7) % 253) as u8).collect();
            let pi = g.create(od, "pack-1.pack", true).await.unwrap();
            g.write_all(pi, &pk).await.unwrap();
            let bino = gb.lookup(od, "pack-1.pack").await.unwrap().0; // B opens it
            g.unlink(od, "pack-1.pack").await.unwrap(); // A: gc removes the old pack
            let np = g.create(od, "pack-1.pack", true).await.unwrap();
            g.write_all(np, b"replacement").await.unwrap();
            let t = std::time::Instant::now();
            let (mut rounds, mut bad) = (0, 0);
            while t.elapsed().as_secs() < 6 {
                let off = (rounds * 97_003) % 900_000u64;
                let part =
                    gb.c.read(gb.rq(ReadReq {
                        ctx: gb.ctx(),
                        ino: bino,
                        offset: off,
                        len: 4096,
                    }))
                    .await
                    .map(|r| r.into_inner().data);
                if part.as_ref().ok().map(|d| &d[..]) != Some(&pk[off as usize..off as usize + 4096]) {
                    bad += 1;
                }
                rounds += 1;
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            }
            chk(
                bad == 0 && rounds >= 20,
                format!(
                    "O5 two mounts: B read the deleted pack {rounds} times over {}s, {bad} bad",
                    t.elapsed().as_secs()
                ),
            );
            chk(
                gb.read_all(bino).await.ok().as_ref() == Some(&pk),
                "O5 B still reads the whole old pack".into(),
            );
            chk(
                gb.lookup(od, "pack-1.pack").await.map(|x| x.0) == Ok(np),
                "O5 B's lookup of the name resolves to A's replacement".into(),
            );
            o5 = Some(bino);
        }
        let wait = ttl + (ttl / 5).clamp(1, 30) + 3;
        println!("    waiting {wait}s for the sweeper...");
        tokio::time::sleep(std::time::Duration::from_secs(wait)).await;
        chk(
            g.read_all(f1).await.err() == Some(2) && g.getattr(f1).await.err() == Some(2),
            "after the TTL: Read/GetAttr(ino f1) = ENOENT".into(),
        );
        chk(
            g.read_all(old).await.err() == Some(2),
            "after the TTL: Read(ino of replaced ref) = ENOENT".into(),
        );
        chk(
            g.getattr(dd).await.err() == Some(2),
            "after the TTL: removed dir ino = ENOENT".into(),
        );
        if let Some(b) = o5 {
            chk(
                g.read_all(b).await.err() == Some(2),
                "after the TTL: B's read of the deleted pack = ENOENT (a mapped page would SIGBUS)".into(),
            );
        }
        chk(
            g.read_all(fx).await.err() == Some(2),
            "after the TTL: committed-then-unlinked orphan in the head = ENOENT".into(),
        );
        let in_commit = match gc.lookup(od, "committed").await {
            Ok((i, _)) => gc.read_all(i).await.ok() == Some(b"in-the-commit".to_vec()),
            Err(_) => false,
        };
        chk(
            in_commit,
            "after the sweep the commit still reads the committed file (lower layer untouched)".into(),
        );
        chk(
            g.read_all(lk).await.ok() == Some(b"new-commit-sha".to_vec()) && g.read_all(nf).await.is_ok(),
            "live files are untouched by the sweep".into(),
        );
    }

    println!("\n================ {} finding(s)", errs.len());
    for e in &errs {
        println!("  - {e}");
    }
    std::process::exit(i32::from(!errs.is_empty()));
}
