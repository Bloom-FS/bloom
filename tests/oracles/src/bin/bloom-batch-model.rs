//! Model-based test of Batch through the REAL tonic service (server started with BLOOMD_PLAINTEXT=1).
//! usage: bloom-batch-model <http://127.0.0.1:PORT> <token-file>
//! env: VOL (volume, default: server default), SEED (default 1), ROUNDS (default 60), SESSIONS (default 4)
//!
//! E1: SESSIONS concurrent sessions (one branch each, so independent seq spaces) on ONE volume. Each owns an in-memory model and runs
//!     random batches of create/mkdir/symlink/write/setattr/unlink/rmdir/rename with git-like patterns (tmp_obj -> objects/xx/yyyy,
//!     pack write then loose-object prune), injected failing ops, lost-reply replays, resend-with-shorter-list, stale seqs, seq gaps,
//!     concurrent duplicate delivery and plain-path mutations. After EVERY round the whole tree (readdir-plus, read, readlink) is compared
//!     with the model.
//! E2: several clients on the SAME branch (same server-side batch_seq key), each with its own counter.
//! E3: deterministic probes of the replay rules.
pub mod pb {
    tonic::include_proto!("bloomfs.v1");
}
use pb::bloom_fs_client::BloomFsClient;
use pb::*;
use std::collections::{BTreeMap, HashMap, VecDeque};
use tonic::transport::Channel;
use tonic::{Code, Request, Status};

// ---------------------------------------------------------------- rng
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
    fn pick<T: Clone>(&mut self, v: &[T]) -> T {
        v[self.below(v.len() as u64) as usize].clone()
    }
    fn bytes(&mut self, n: usize) -> Vec<u8> {
        (0..n).map(|_| (self.next() >> 24) as u8).collect()
    }
    fn blob(&mut self, min: usize, span: u64) -> Vec<u8> {
        let n = min + self.below(span) as usize;
        self.bytes(n)
    }
    fn size(&mut self) -> usize {
        match self.below(100) {
            0..=69 => self.below(64) as usize,
            70..=94 => self.below(5000) as usize,
            95..=98 => self.below(70_000) as usize,
            _ => 200_000 + self.below(150_000) as usize,
        }
    }
}

// ---------------------------------------------------------------- model
const ENOENT: i32 = 2;
const EEXIST: i32 = 17;
const ENOTDIR: i32 = 20;
const EISDIR: i32 = 21;
const EINVAL: i32 = 22;
const ENOTEMPTY: i32 = 39;
const MAX_INO: u64 = 1 << 60;
#[derive(Clone, Copy, PartialEq, Debug)]
enum K {
    File,
    Dir,
    Link,
}
#[derive(Clone, Debug)]
struct N {
    k: K,
    data: Vec<u8>,
    target: String,
    perm: u32,
    uid: u32,
    mtime: Option<i64>,
    kids: BTreeMap<String, u64>,
}
#[derive(Clone, Debug)]
enum MOp {
    Create {
        parent: u64,
        name: String,
        ino: u64,
        k: K,
        data: Vec<u8>,
        target: String,
        perm: u32,
        uid: u32,
        mtime: i64,
        excl: bool,
    },
    Write {
        ino: u64,
        off: u64,
        data: Vec<u8>,
    },
    Set {
        ino: u64,
        size: Option<u64>,
        perm: Option<u32>,
        uid: Option<u32>,
        mtime: Option<i64>,
    },
    Unlink {
        p: u64,
        n: String,
    },
    Rmdir {
        p: u64,
        n: String,
    },
    Rename {
        op: u64,
        on: String,
        np: u64,
        nn: String,
        flags: u32,
    },
}
#[derive(Clone)]
struct Model {
    n: HashMap<u64, N>,
}
impl Model {
    fn new() -> Self {
        let mut n = HashMap::new();
        n.insert(
            1,
            N {
                k: K::Dir,
                data: vec![],
                target: String::new(),
                perm: 0o755,
                uid: 0,
                mtime: None,
                kids: BTreeMap::new(),
            },
        );
        Model { n }
    }
    fn dir(&self, i: u64) -> Result<&N, i32> {
        match self.n.get(&i) {
            None => Err(ENOENT),
            Some(x) if x.k != K::Dir => Err(ENOTDIR),
            Some(x) => Ok(x),
        }
    }
    fn is_desc(&self, root: u64, target: u64) -> bool {
        // is `target` inside the subtree of `root` (or root itself)
        if root == target {
            return true;
        }
        self.n
            .get(&root)
            .map_or(false, |r| r.kids.values().any(|&c| self.is_desc(c, target)))
    }
    /// Applies one op; on Err nothing was changed.
    fn apply(&mut self, op: &MOp) -> Result<(), i32> {
        match op {
            MOp::Create {
                parent,
                name,
                ino,
                k,
                data,
                target,
                perm,
                uid,
                mtime,
                excl,
            } => {
                if *ino <= 1 || *ino > MAX_INO {
                    return Err(EINVAL);
                }
                if let Some(&e) = self.dir(*parent)?.kids.get(name) {
                    // create(excl=false) of a regular file on an existing name returns the existing node; inline data is written at 0
                    if !*excl && *k == K::File && self.n[&e].k == K::File {
                        if !data.is_empty() {
                            let x = self.n.get_mut(&e).unwrap();
                            if x.data.len() < data.len() {
                                x.data.resize(data.len(), 0);
                            }
                            x.data[..data.len()].copy_from_slice(data);
                            x.mtime = Some(*mtime);
                        }
                        return Ok(());
                    }
                    return Err(EEXIST);
                }
                if self.n.contains_key(ino) {
                    return Err(EEXIST);
                }
                self.n.insert(
                    *ino,
                    N {
                        k: *k,
                        data: data.clone(),
                        target: target.clone(),
                        perm: *perm,
                        uid: *uid,
                        mtime: Some(*mtime),
                        kids: BTreeMap::new(),
                    },
                );
                self.n.get_mut(parent).unwrap().kids.insert(name.clone(), *ino);
            }
            MOp::Write { ino, off, data } => {
                let x = self.n.get_mut(ino).ok_or(ENOENT)?;
                if x.k == K::Dir {
                    return Err(EISDIR);
                }
                if x.k != K::File {
                    return Err(EINVAL);
                }
                x.mtime = None;
                if data.is_empty() {
                    return Ok(());
                } // POSIX: a zero-length write never extends
                let end = *off as usize + data.len();
                if x.data.len() < end {
                    x.data.resize(end, 0);
                }
                x.data[*off as usize..end].copy_from_slice(data);
            }
            MOp::Set {
                ino,
                size,
                perm,
                uid,
                mtime,
            } => {
                let x = self.n.get_mut(ino).ok_or(ENOENT)?;
                if let Some(s) = size {
                    if x.k == K::Dir {
                        return Err(EISDIR);
                    }
                    x.data.resize(*s as usize, 0);
                    x.mtime = None;
                }
                if let Some(p) = perm {
                    x.perm = *p;
                }
                if let Some(u) = uid {
                    x.uid = *u;
                }
                if let Some(m) = mtime {
                    x.mtime = Some(*m);
                }
            }
            MOp::Unlink { p, n } => {
                let c = *self.dir(*p)?.kids.get(n).ok_or(ENOENT)?;
                if self.n[&c].k == K::Dir {
                    return Err(EISDIR);
                }
                self.n.get_mut(p).unwrap().kids.remove(n);
                self.n.remove(&c);
            }
            MOp::Rmdir { p, n } => {
                let c = *self.dir(*p)?.kids.get(n).ok_or(ENOENT)?;
                if self.n[&c].k != K::Dir {
                    return Err(ENOTDIR);
                }
                if !self.n[&c].kids.is_empty() {
                    return Err(ENOTEMPTY);
                }
                self.n.get_mut(p).unwrap().kids.remove(n);
                self.n.remove(&c);
            }
            MOp::Rename { op, on, np, nn, flags } => {
                let src = *self.dir(*op)?.kids.get(on).ok_or(ENOENT)?;
                let _ = self.dir(*np)?;
                if op == np && on == nn {
                    return Ok(());
                }
                let dst = self.n[np].kids.get(nn).copied();
                if self.n[&src].k == K::Dir && self.is_desc(src, *np) {
                    return Err(EINVAL);
                }
                if let Some(d) = dst {
                    if flags & 1 != 0 {
                        return Err(EEXIST);
                    }
                    match (self.n[&src].k == K::Dir, self.n[&d].k == K::Dir) {
                        (false, true) => return Err(EISDIR),
                        (true, false) => return Err(ENOTDIR),
                        (true, true) if !self.n[&d].kids.is_empty() => return Err(ENOTEMPTY),
                        _ => {}
                    }
                    self.n.remove(&d);
                }
                self.n.get_mut(op).unwrap().kids.remove(on);
                self.n.get_mut(np).unwrap().kids.insert(nn.clone(), src);
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------- wire
fn node(parent: u64, name: &str, ino: u64, mode: u32, data: &[u8], symlink: &str, mtime: i64, excl: bool) -> BatchOp {
    BatchOp {
        op: Some(batch_op::Op::Create(CreateNode {
            rdev: 0,
            parent,
            name: name.into(),
            ino,
            mode,
            uid: 0,
            gid: 0,
            atime_ns: Some(mtime),
            mtime_ns: Some(mtime),
            excl,
            data: data.to_vec(),
            symlink: symlink.into(),
        })),
    }
}
fn to_wire(o: &MOp) -> BatchOp {
    match o {
        MOp::Create {
            parent,
            name,
            ino,
            k,
            data,
            target,
            perm,
            uid,
            mtime,
            excl,
        } => {
            let ty = match k {
                K::File => 0o100_000,
                K::Dir => 0o040_000,
                K::Link => 0o120_000,
            };
            let mut b = node(*parent, name, *ino, ty | perm, data, target, *mtime, *excl);
            if let Some(batch_op::Op::Create(c)) = &mut b.op {
                c.uid = *uid;
            }
            b
        }
        MOp::Write { ino, off, data } => BatchOp {
            op: Some(batch_op::Op::Write(WriteOp {
                ino: *ino,
                offset: *off,
                data: data.clone(),
                append: false,
            })),
        },
        MOp::Set {
            ino,
            size,
            perm,
            uid,
            mtime,
        } => {
            let mask = size.map_or(0, |_| 8) | perm.map_or(0, |_| 1) | uid.map_or(0, |_| 2) | mtime.map_or(0, |_| 32);
            BatchOp {
                op: Some(batch_op::Op::Setattr(SetAttrOp {
                    ino: *ino,
                    mask,
                    mode: perm.unwrap_or(0),
                    uid: uid.unwrap_or(0),
                    gid: 0,
                    size: size.unwrap_or(0),
                    atime_ns: 0,
                    mtime_ns: mtime.unwrap_or(0),
                })),
            }
        }
        MOp::Unlink { p, n } => BatchOp {
            op: Some(batch_op::Op::Unlink(NameOp {
                parent: *p,
                name: n.clone(),
            })),
        },
        MOp::Rmdir { p, n } => BatchOp {
            op: Some(batch_op::Op::Rmdir(NameOp {
                parent: *p,
                name: n.clone(),
            })),
        },
        MOp::Rename { op, on, np, nn, flags } => BatchOp {
            op: Some(batch_op::Op::Rename(RenameOp {
                old_parent: *op,
                old_name: on.clone(),
                new_parent: *np,
                new_name: nn.clone(),
                flags: *flags,
            })),
        },
    }
}
fn trailer(s: &Status, k: &str) -> Option<i64> {
    s.metadata()
        .get(k)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok())
}

#[derive(Clone)]
struct Cx {
    c: BloomFsClient<Channel>,
    token: String,
    vol: String,
    sess: String,
    client_id: String,
    alt: Option<Alt>,
}
/// Differential mode (env ALT=<url of a second server>): every batch goes to BOTH servers, answers and trees must agree.
#[derive(Clone)]
struct Alt {
    c: BloomFsClient<Channel>,
    token: String,
    vol: String,
}
static DIFFS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
fn attr_key(a: &Option<Attr>) -> String {
    a.as_ref().map_or("none".into(), |a| {
        format!(
            "ino={} mode={:o} nlink={} uid={} gid={} size={}",
            a.ino, a.mode, a.nlink, a.uid, a.gid, a.size
        )
    })
}
fn diff_note(s: String) {
    let mut d = DIFFS.lock().unwrap();
    if d.len() < 40 {
        d.push(s);
    }
}
impl Cx {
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
    async fn batch(&mut self, seq: u64, ops: &[MOp]) -> Result<BatchResp, Status> {
        let q = BatchReq {
            ctx: self.ctx(),
            batch_seq: seq,
            fence: 1,
            ops: ops.iter().map(to_wire).collect(),
            client_id: self.client_id.clone(),
        };
        let primary = self.c.batch(self.rq(q.clone())).await.map(|r| r.into_inner());
        if let Some(a) = self.alt.clone() {
            let mut q = q;
            if let Some(c) = q.ctx.as_mut() {
                c.volume = a.vol.clone();
            }
            let mut r2 = Request::new(q);
            r2.metadata_mut()
                .insert("authorization", format!("Bearer {}", a.token).parse().unwrap());
            let other = a.c.clone().batch(r2).await.map(|r| r.into_inner());
            let at = || {
                format!(
                    "[{} seq {seq}] {}",
                    self.sess,
                    ops.iter().map(short).collect::<Vec<_>>().join(" ; ")
                )
            };
            match (&primary, &other) {
                (Err(x), Err(y)) => {
                    if (x.code(), trailer(x, "x-errno"), trailer(x, "x-failed-op"))
                        != (y.code(), trailer(y, "x-errno"), trailer(y, "x-failed-op"))
                    {
                        diff_note(format!(
                            "error differs: A {:?}/{:?}/{:?} B {:?}/{:?}/{:?} for {}",
                            x.code(),
                            trailer(x, "x-errno"),
                            trailer(x, "x-failed-op"),
                            y.code(),
                            trailer(y, "x-errno"),
                            trailer(y, "x-failed-op"),
                            at()
                        ));
                    }
                }
                (Ok(x), Ok(y)) => {
                    if x.replayed != y.replayed || x.results.len() != y.results.len() {
                        diff_note(format!(
                            "replayed/len differ: A {}/{} B {}/{} for {}",
                            x.replayed,
                            x.results.len(),
                            y.replayed,
                            y.results.len(),
                            at()
                        ));
                    } else {
                        for (i, (ra, rb)) in x.results.iter().zip(&y.results).enumerate() {
                            if attr_key(&ra.attr) != attr_key(&rb.attr) {
                                diff_note(format!(
                                    "result {i} differs: A {} B {} for {}",
                                    attr_key(&ra.attr),
                                    attr_key(&rb.attr),
                                    at()
                                ));
                            }
                        }
                    }
                }
                (x, y) => diff_note(format!(
                    "outcome differs: A {:?} B {:?} for {}",
                    x.as_ref().map(|r| r.replayed).map_err(|e| e.code()),
                    y.as_ref().map(|r| r.replayed).map_err(|e| e.code()),
                    at()
                )),
            }
        }
        primary
    }
    fn alt_cx(&self) -> Option<Cx> {
        self.alt.as_ref().map(|a| Cx {
            c: a.c.clone(),
            token: a.token.clone(),
            vol: a.vol.clone(),
            sess: self.sess.clone(),
            client_id: self.client_id.clone(),
            alt: None,
        })
    }
    async fn reserve(&mut self, n: u32) -> Vec<u64> {
        let r = self
            .c
            .reserve_inos(self.rq(ReserveInosReq {
                ctx: self.ctx(),
                count: n,
            }))
            .await
            .expect("reserve")
            .into_inner();
        let v: Vec<u64> = (r.first..r.first + u64::from(r.count)).collect();
        if let Some(a) = self.alt.clone() {
            // keep the second server's inode ceiling above every number handed out here
            let need = *v.last().unwrap();
            loop {
                let mut cx2 = self.ctx();
                if let Some(c) = cx2.as_mut() {
                    c.volume = a.vol.clone();
                }
                let mut q = Request::new(ReserveInosReq { ctx: cx2, count: 4096 });
                q.metadata_mut()
                    .insert("authorization", format!("Bearer {}", a.token).parse().unwrap());
                let b = a.c.clone().reserve_inos(q).await.expect("alt reserve").into_inner();
                if b.first + u64::from(b.count) > need {
                    break;
                }
            }
        }
        v
    }
}

// ---------------------------------------------------------------- compare
async fn compare(cx: &Cx, m: &Model) -> Vec<String> {
    let mut bad = vec![];
    let mut c = cx.clone();
    let mut stack = vec![(1u64, String::new())];
    let mut seen = 0usize;
    while let Some((d, path)) = stack.pop() {
        let mut cookie = String::new();
        let mut got: BTreeMap<String, DirEntry> = BTreeMap::new();
        loop {
            let r = match c
                .c
                .read_dir(cx.rq(ReadDirReq {
                    ctx: cx.ctx(),
                    ino: d,
                    cookie: cookie.clone(),
                    limit: 50,
                    plus: true,
                }))
                .await
            {
                Ok(r) => r.into_inner(),
                Err(e) => {
                    bad.push(format!("readdir {path}/ ino {d}: {e}"));
                    return bad;
                }
            };
            for e in &r.entries {
                if got.insert(e.name.clone(), e.clone()).is_some() {
                    bad.push(format!("readdir {path}/: duplicate entry {}", e.name));
                }
                cookie = e.name.clone();
            }
            if r.eof || r.entries.is_empty() {
                break;
            }
        }
        let mdir = &m.n[&d];
        let want: Vec<&String> = mdir.kids.keys().collect();
        let have: Vec<&String> = got.keys().collect();
        if want != have {
            bad.push(format!(
                "dir {path}/ (ino {d}): model has {want:?}, server has {have:?}"
            ));
        }
        for (name, &ci) in &mdir.kids {
            let Some(e) = got.get(name) else { continue };
            let p = format!("{path}/{name}");
            let x = &m.n[&ci];
            seen += 1;
            if e.ino != ci {
                bad.push(format!("{p}: ino model {ci} server {}", e.ino));
                continue;
            }
            let Some(a) = e.attr.as_ref() else {
                bad.push(format!("{p}: readdir-plus has no attr"));
                continue;
            };
            let ty = match x.k {
                K::File => 0o100_000,
                K::Dir => 0o040_000,
                K::Link => 0o120_000,
            };
            if a.mode & 0o170_000 != ty {
                bad.push(format!("{p}: type bits model {ty:o} server {:o}", a.mode & 0o170_000));
            }
            if x.k != K::Link && a.mode & 0o7777 != x.perm {
                bad.push(format!("{p}: perm model {:o} server {:o}", x.perm, a.mode & 0o7777));
            }
            if x.k != K::Link && a.uid != x.uid {
                bad.push(format!("{p}: uid model {} server {}", x.uid, a.uid));
            }
            match x.k {
                K::Dir => {
                    if a.nlink != 1 && std::env::var("DIR_NLINK_ANY").is_err() {
                        bad.push(format!("{p}: dir nlink {} (the dirnlink fix keeps it at 1)", a.nlink));
                    }
                    stack.push((ci, p))
                }
                K::File => {
                    if a.size != x.data.len() as u64 {
                        bad.push(format!("{p}: size model {} server {}", x.data.len(), a.size));
                    }
                    if a.nlink != 1 {
                        bad.push(format!("{p}: nlink {} (want 1)", a.nlink));
                    }
                    if let Some(t) = x.mtime {
                        if a.mtime_ns != t {
                            bad.push(format!(
                                "{p}: mtime model {t} server {} (explicit time not kept)",
                                a.mtime_ns
                            ));
                        }
                    }
                    let mut got_data = Vec::with_capacity(x.data.len());
                    let mut off = 0u64;
                    loop {
                        let r = match c
                            .c
                            .read(cx.rq(ReadReq {
                                ctx: cx.ctx(),
                                ino: ci,
                                offset: off,
                                len: 1 << 20,
                            }))
                            .await
                        {
                            Ok(r) => r.into_inner(),
                            Err(e) => {
                                bad.push(format!("{p}: read: {e}"));
                                break;
                            }
                        };
                        off += r.data.len() as u64;
                        got_data.extend_from_slice(&r.data);
                        if r.eof || r.data.is_empty() || got_data.len() >= x.data.len() {
                            break;
                        }
                    }
                    if got_data != x.data {
                        let at = got_data.iter().zip(&x.data).position(|(a, b)| a != b);
                        bad.push(format!(
                            "{p}: content differs (model {} bytes, server {} bytes, first diff at {at:?})",
                            x.data.len(),
                            got_data.len()
                        ));
                    }
                }
                K::Link => match c.c.read_link(cx.rq(GetAttrReq { ctx: cx.ctx(), ino: ci })).await {
                    Ok(r) => {
                        if r.into_inner().target != x.target {
                            bad.push(format!("{p}: symlink target differs"));
                        }
                    }
                    Err(e) => bad.push(format!("{p}: readlink {e}")),
                },
            }
        }
    }
    if seen + 1 != m.n.len() {
        bad.push(format!(
            "model has {} nodes but only {} reachable from the root",
            m.n.len(),
            seen + 1
        ));
    }
    bad
}

// ---------------------------------------------------------------- generator
struct Sess {
    cx: Cx,
    rng: Rng,
    seq: u64,
    pool: VecDeque<u64>,
    m: Model,
    hist: VecDeque<String>,
    stats: BTreeMap<&'static str, u64>,
    findings: Vec<String>,
    objects: u64,
    packs: u64,
    tmp: u64,
    name: String,
    dead: bool,
}
const NAMES: [&str; 10] = ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"];

impl Sess {
    async fn ino(&mut self) -> u64 {
        if self.pool.is_empty() {
            let v = self.cx.reserve(256).await;
            self.pool.extend(v);
        }
        self.pool.pop_front().unwrap()
    }
    fn dirs(m: &Model) -> Vec<u64> {
        let mut v: Vec<u64> = m.n.iter().filter(|(_, x)| x.k == K::Dir).map(|(i, _)| *i).collect();
        v.sort();
        v
    }
    fn entries(m: &Model, want: Option<K>) -> Vec<(u64, String, u64)> {
        let mut v = vec![];
        for d in Self::dirs(m) {
            for (n, &c) in &m.n[&d].kids {
                if want.map_or(true, |k| m.n[&c].k == k) {
                    v.push((d, n.clone(), c));
                }
            }
        }
        v
    }
    fn count(m: &Model) -> usize {
        m.n.len()
    }
    fn tick(&mut self, k: &'static str) {
        *self.stats.entry(k).or_default() += 1;
    }
    fn find(&mut self, s: String) {
        self.findings.push(s);
    }

    fn free_name(&mut self, m: &Model, parent: u64) -> String {
        for _ in 0..30 {
            let n = format!("{}{}", self.rng.pick(&NAMES), self.rng.below(4));
            if !m.n[&parent].kids.contains_key(&n) {
                return n;
            }
        }
        format!("z{}", self.rng.next())
    }
    /// One valid random op on the working model (applied to it).
    async fn valid_op(&mut self, w: &mut Model) -> Option<MOp> {
        let dirs = Self::dirs(w);
        let files = Self::entries(w, Some(K::File));
        let all = Self::entries(w, None);
        let big = Self::count(w) > 70;
        let r = self.rng.below(100);
        let op = match r {
            0..=29 if !big => {
                let p = self.rng.pick(&dirs);
                let n = self.free_name(w, p);
                let ino = self.ino().await;
                let data = {
                    let s = self.rng.size();
                    self.rng.bytes(s)
                };
                let uid = self.rng.pick(&[0u32, 1000]);
                MOp::Create {
                    parent: p,
                    name: n,
                    ino,
                    k: K::File,
                    data,
                    target: String::new(),
                    perm: self.rng.pick(&[0o644, 0o600, 0o755]),
                    uid,
                    mtime: 1_000_000 + self.rng.below(1_000_000) as i64,
                    excl: true,
                }
            }
            30..=37 if !big => {
                let p = self.rng.pick(&dirs);
                let n = self.free_name(w, p);
                let ino = self.ino().await;
                MOp::Create {
                    parent: p,
                    name: n,
                    ino,
                    k: K::Dir,
                    data: vec![],
                    target: String::new(),
                    perm: 0o755,
                    uid: 0,
                    mtime: 7,
                    excl: true,
                }
            }
            38..=40 if !big => {
                let p = self.rng.pick(&dirs);
                let n = self.free_name(w, p);
                let ino = self.ino().await;
                let t = format!("target-{}", self.rng.below(1000));
                MOp::Create {
                    parent: p,
                    name: n,
                    ino,
                    k: K::Link,
                    data: vec![],
                    target: t,
                    perm: 0o777,
                    uid: 0,
                    mtime: 9,
                    excl: true,
                }
            }
            41..=55 if !files.is_empty() => {
                let (_, _, i) = self.rng.pick(&files);
                let cur = w.n[&i].data.len() as u64;
                let off = match self.rng.below(4) {
                    0 => 0,
                    1 => cur,
                    2 => self.rng.below(cur + 1),
                    _ => cur + self.rng.below(100_000),
                };
                let len = if off > 600_000 { 10 } else { self.rng.size().min(80_000) };
                MOp::Write {
                    ino: i,
                    off,
                    data: self.rng.bytes(len),
                }
            }
            56..=63 if !all.is_empty() => {
                let (_, _, i) = self.rng.pick(&all);
                let isf = w.n[&i].k == K::File;
                match self.rng.below(4) {
                    0 if isf => MOp::Set {
                        ino: i,
                        size: Some(self.rng.below(w.n[&i].data.len() as u64 + 50_000).min(600_000)),
                        perm: None,
                        uid: None,
                        mtime: None,
                    },
                    1 => MOp::Set {
                        ino: i,
                        size: None,
                        perm: Some(self.rng.pick(&[0o600, 0o644, 0o444, 0o755])),
                        uid: None,
                        mtime: None,
                    },
                    2 => MOp::Set {
                        ino: i,
                        size: None,
                        perm: None,
                        uid: Some(self.rng.pick(&[0, 1000, 33])),
                        mtime: None,
                    },
                    _ if isf => MOp::Set {
                        ino: i,
                        size: None,
                        perm: None,
                        uid: None,
                        mtime: Some(5_000_000 + self.rng.below(1000) as i64),
                    },
                    _ => MOp::Set {
                        ino: i,
                        size: None,
                        perm: Some(0o700),
                        uid: None,
                        mtime: None,
                    },
                }
            }
            64..=75 => {
                let v: Vec<_> = Self::entries(w, None)
                    .into_iter()
                    .filter(|(_, _, c)| w.n[c].k != K::Dir)
                    .collect();
                if v.is_empty() {
                    return None;
                }
                let (p, n, _) = self.rng.pick(&v);
                MOp::Unlink { p, n }
            }
            76..=79 => {
                let v: Vec<_> = Self::entries(w, Some(K::Dir))
                    .into_iter()
                    .filter(|(_, _, c)| w.n[c].kids.is_empty())
                    .collect();
                if v.is_empty() {
                    return None;
                }
                let (p, n, _) = self.rng.pick(&v);
                MOp::Rmdir { p, n }
            }
            _ => {
                if all.is_empty() {
                    return None;
                }
                let (op, on, src) = self.rng.pick(&all);
                let np = self.rng.pick(&dirs);
                let target_existing = if self.rng.pct(35) {
                    let ex = Self::entries(w, None)
                        .into_iter()
                        .filter(|(p, _, _)| *p == np)
                        .collect::<Vec<_>>();
                    if ex.is_empty() {
                        None
                    } else {
                        Some(self.rng.pick(&ex).1)
                    }
                } else {
                    None
                };
                let nn = target_existing.unwrap_or_else(|| self.free_name(w, np));
                let flags = u32::from(self.rng.pct(20));
                let _ = src;
                MOp::Rename { op, on, np, nn, flags }
            }
        };
        // a valid op must apply; rename may legitimately be rejected by the model (type mismatch...), then skip it
        if w.apply(&op).is_ok() { Some(op) } else { None }
    }
    /// An op that must fail; returns it with the expected errno (verified against the working model).
    async fn bad_op(&mut self, w: &Model) -> Option<(MOp, i32)> {
        let dirs = Self::dirs(w);
        let all = Self::entries(w, None);
        let op = match self.rng.below(9) {
            0 if !all.is_empty() => {
                let (p, n, _) = self.rng.pick(&all);
                let ino = self.ino().await;
                MOp::Create {
                    parent: p,
                    name: n,
                    ino,
                    k: K::File,
                    data: vec![],
                    target: String::new(),
                    perm: 0o644,
                    uid: 0,
                    mtime: 1,
                    excl: true,
                }
            }
            1 => MOp::Unlink {
                p: self.rng.pick(&dirs),
                n: "does-not-exist".into(),
            },
            2 => {
                let v: Vec<_> = Self::entries(w, Some(K::Dir))
                    .into_iter()
                    .filter(|(_, _, c)| !w.n[c].kids.is_empty())
                    .collect();
                if v.is_empty() {
                    return None;
                }
                let (p, n, _) = self.rng.pick(&v);
                MOp::Rmdir { p, n }
            }
            3 => {
                let v = Self::entries(w, Some(K::Dir));
                if v.is_empty() {
                    return None;
                }
                let (p, n, c) = self.rng.pick(&v);
                let _ = p;
                MOp::Rename {
                    op: p,
                    on: n,
                    np: c,
                    nn: "inside".into(),
                    flags: 0,
                }
            }
            4 => MOp::Write {
                ino: MAX_INO - 5,
                off: 0,
                data: vec![1, 2, 3],
            },
            5 => {
                let ino = self.ino().await;
                MOp::Create {
                    parent: MAX_INO - 7,
                    name: "x".into(),
                    ino,
                    k: K::File,
                    data: vec![],
                    target: String::new(),
                    perm: 0o644,
                    uid: 0,
                    mtime: 1,
                    excl: true,
                }
            }
            6 => {
                let v = Self::entries(w, Some(K::Dir));
                if v.is_empty() {
                    return None;
                }
                let (p, n, _) = self.rng.pick(&v);
                MOp::Unlink { p, n }
            }
            7 => MOp::Create {
                parent: 1,
                name: "badino".into(),
                ino: u64::MAX / 4,
                k: K::File,
                data: vec![],
                target: String::new(),
                perm: 0o644,
                uid: 0,
                mtime: 1,
                excl: true,
            },
            _ => {
                let v = Self::entries(w, Some(K::File));
                if v.len() < 2 {
                    return None;
                }
                let (p, n, _) = self.rng.pick(&v);
                let (np, nn, _) = self.rng.pick(&v);
                if (p, &n) == (np, &nn) {
                    return None;
                }
                MOp::Rename {
                    op: p,
                    on: n,
                    np,
                    nn,
                    flags: 1,
                }
            }
        };
        let mut t = w.clone();
        match t.apply(&op) {
            Err(e) => Some((op, e)),
            Ok(()) => None,
        }
    }
    /// git-like macro: a loose object via tmp_obj -> objects/xx/yyyy
    async fn git_loose(&mut self, w: &mut Model) -> Vec<MOp> {
        let objs = w.n[&1].kids.get("objects").copied();
        let Some(od) = objs else { return vec![] };
        let hex: String = (0..40)
            .map(|_| char::from(b"0123456789abcdef"[self.rng.below(16) as usize]))
            .collect();
        let (xx, rest) = hex.split_at(2);
        let mut ops = vec![];
        let mut xd = w.n[&od].kids.get(xx).copied();
        if w.n[&od].k != K::Dir || xd.is_some_and(|d| w.n[&d].k != K::Dir) {
            return vec![];
        }
        if xd.is_none() {
            let ino = self.ino().await;
            let o = MOp::Create {
                parent: od,
                name: xx.into(),
                ino,
                k: K::Dir,
                data: vec![],
                target: String::new(),
                perm: 0o755,
                uid: 0,
                mtime: 7,
                excl: true,
            };
            w.apply(&o).unwrap();
            ops.push(o);
            xd = Some(ino);
        }
        self.tmp += 1;
        let tn = format!("tmp_obj_{}", self.tmp);
        let ino = self.ino().await;
        let sz = 20 + self.rng.below(3000) as usize;
        let data = self.rng.bytes(sz);
        let o = MOp::Create {
            parent: od,
            name: tn.clone(),
            ino,
            k: K::File,
            data,
            target: String::new(),
            perm: 0o644,
            uid: 0,
            mtime: 3_000_000,
            excl: true,
        };
        w.apply(&o).unwrap();
        ops.push(o);
        let o = MOp::Set {
            ino,
            size: None,
            perm: Some(0o444),
            uid: None,
            mtime: None,
        };
        w.apply(&o).unwrap();
        ops.push(o);
        let o = MOp::Rename {
            op: od,
            on: tn,
            np: xd.unwrap(),
            nn: rest.into(),
            flags: 1,
        };
        w.apply(&o).unwrap();
        ops.push(o);
        self.objects += 1;
        ops
    }
    /// tar-like: a directory tree, files with data and the usual follow-up setattrs (perm, uid, mtime) and sometimes an append
    async fn tar_like(&mut self, w: &mut Model) -> Vec<MOp> {
        let dirs = Self::dirs(w);
        let mut ops = vec![];
        let mut tdirs = vec![];
        let root = self.rng.pick(&dirs);
        let n = 3 + self.rng.below(30) as usize;
        let d0 = {
            let nm = self.free_name(w, root);
            let ino = self.ino().await;
            let o = MOp::Create {
                parent: root,
                name: nm,
                ino,
                k: K::Dir,
                data: vec![],
                target: String::new(),
                perm: 0o755,
                uid: 0,
                mtime: 7,
                excl: true,
            };
            w.apply(&o).unwrap();
            ops.push(o);
            ino
        };
        tdirs.push(d0);
        for _ in 0..n {
            if self.rng.pct(15) {
                let p = self.rng.pick(&tdirs);
                let nm = self.free_name(w, p);
                let ino = self.ino().await;
                let o = MOp::Create {
                    parent: p,
                    name: nm,
                    ino,
                    k: K::Dir,
                    data: vec![],
                    target: String::new(),
                    perm: 0o750,
                    uid: 0,
                    mtime: 8,
                    excl: true,
                };
                w.apply(&o).unwrap();
                ops.push(o);
                tdirs.push(ino);
                continue;
            }
            let p = self.rng.pick(&tdirs);
            let nm = self.free_name(w, p);
            let ino = self.ino().await;
            let sz = if self.rng.pct(10) {
                0
            } else {
                self.rng.below(9000) as usize
            };
            let data = self.rng.bytes(sz);
            let o = MOp::Create {
                parent: p,
                name: nm,
                ino,
                k: K::File,
                data,
                target: String::new(),
                perm: 0o644,
                uid: 0,
                mtime: 2_000_000 + self.rng.below(1000) as i64,
                excl: true,
            };
            w.apply(&o).unwrap();
            ops.push(o);
            for _ in 0..self.rng.below(4) {
                let o = match self.rng.below(5) {
                    0 => MOp::Set {
                        ino,
                        size: None,
                        perm: Some(self.rng.pick(&[0o600, 0o640, 0o755])),
                        uid: None,
                        mtime: None,
                    },
                    1 => MOp::Set {
                        ino,
                        size: None,
                        perm: None,
                        uid: Some(self.rng.pick(&[0, 1000])),
                        mtime: None,
                    },
                    2 => MOp::Set {
                        ino,
                        size: None,
                        perm: None,
                        uid: None,
                        mtime: Some(6_000_000 + self.rng.below(1000) as i64),
                    },
                    3 => {
                        let cur = w.n[&ino].data.len() as u64;
                        MOp::Write {
                            ino,
                            off: cur,
                            data: self.rng.blob(1, 5000),
                        }
                    }
                    _ => MOp::Set {
                        ino,
                        size: None,
                        perm: Some(0o444),
                        uid: Some(1000),
                        mtime: Some(7_000_000),
                    },
                };
                w.apply(&o).unwrap();
                ops.push(o);
            }
        }
        ops
    }
    /// many ops on ONE inode inside a batch (what the merged Batch executor, BLOOMD_BATCH_EXEC=merged, which holds a run of ops in memory, can get wrong), then sometimes unlink / rename / re-create it
    async fn chain(&mut self, w: &mut Model) -> Vec<MOp> {
        let dirs = Self::dirs(w);
        let mut ops = vec![];
        let p = self.rng.pick(&dirs);
        let nm = self.free_name(w, p);
        let ino = self.ino().await;
        let sz = self.rng.below(7000) as usize;
        let o = MOp::Create {
            parent: p,
            name: nm.clone(),
            ino,
            k: K::File,
            data: self.rng.bytes(sz),
            target: String::new(),
            perm: 0o644,
            uid: 0,
            mtime: 2_500_000,
            excl: true,
        };
        w.apply(&o).unwrap();
        ops.push(o);
        for _ in 0..(2 + self.rng.below(9)) {
            let cur = w.n[&ino].data.len() as u64;
            let o = match self.rng.below(7) {
                0 => MOp::Write {
                    ino,
                    off: cur,
                    data: self.rng.blob(1, 3000),
                },
                1 => MOp::Write {
                    ino,
                    off: self.rng.below(cur + 1),
                    data: self.rng.blob(0, 4000),
                },
                2 => MOp::Write {
                    ino,
                    off: cur + self.rng.below(70_000),
                    data: self.rng.blob(1, 100),
                },
                3 => MOp::Set {
                    ino,
                    size: Some(self.rng.below(cur + 2000)),
                    perm: None,
                    uid: None,
                    mtime: None,
                },
                4 => MOp::Set {
                    ino,
                    size: Some(0),
                    perm: None,
                    uid: None,
                    mtime: None,
                },
                5 => MOp::Set {
                    ino,
                    size: None,
                    perm: Some(self.rng.pick(&[0o600, 0o444])),
                    uid: Some(33),
                    mtime: Some(9_000_000),
                },
                _ => MOp::Write {
                    ino,
                    off: 0,
                    data: self.rng.blob(1, 200),
                },
            };
            w.apply(&o).unwrap();
            ops.push(o);
        }
        match self.rng.below(6) {
            0 => {
                let o = MOp::Unlink { p, n: nm };
                w.apply(&o).unwrap();
                ops.push(o);
            }
            1 => {
                let np = self.rng.pick(&dirs);
                let nn = self.free_name(w, np);
                let o = MOp::Rename {
                    op: p,
                    on: nm,
                    np,
                    nn,
                    flags: 0,
                };
                if w.apply(&o).is_ok() {
                    ops.push(o);
                }
            }
            2 => {
                // re-create the same name with excl=false and new data (returns the existing node, writes the data at 0)
                let ino2 = self.ino().await;
                let sz = 1 + self.rng.below(500) as usize;
                let o = MOp::Create {
                    parent: p,
                    name: nm,
                    ino: ino2,
                    k: K::File,
                    data: self.rng.bytes(sz),
                    target: String::new(),
                    perm: 0o644,
                    uid: 0,
                    mtime: 2_600_000,
                    excl: false,
                };
                w.apply(&o).unwrap();
                ops.push(o);
            }
            3 => {
                // a directory created and filled in the same batch, then renamed over a fresh name
                let dn = self.free_name(w, p);
                let dino = self.ino().await;
                let o = MOp::Create {
                    parent: p,
                    name: dn.clone(),
                    ino: dino,
                    k: K::Dir,
                    data: vec![],
                    target: String::new(),
                    perm: 0o755,
                    uid: 0,
                    mtime: 7,
                    excl: true,
                };
                w.apply(&o).unwrap();
                ops.push(o);
                for _ in 0..3 {
                    let fnm = self.free_name(w, dino);
                    let fi = self.ino().await;
                    let sz = self.rng.below(300) as usize;
                    let o = MOp::Create {
                        parent: dino,
                        name: fnm,
                        ino: fi,
                        k: K::File,
                        data: self.rng.bytes(sz),
                        target: String::new(),
                        perm: 0o644,
                        uid: 0,
                        mtime: 2_700_000,
                        excl: true,
                    };
                    w.apply(&o).unwrap();
                    ops.push(o);
                }
                let nn = self.free_name(w, p);
                let o = MOp::Rename {
                    op: p,
                    on: dn,
                    np: p,
                    nn,
                    flags: 0,
                };
                if w.apply(&o).is_ok() {
                    ops.push(o);
                }
            }
            _ => {}
        }
        ops
    }
    async fn git_pack(&mut self, w: &mut Model) -> Vec<MOp> {
        let Some(&od) = w.n[&1].kids.get("objects") else {
            return vec![];
        };
        let Some(&pd) = w.n[&od].kids.get("pack") else {
            return vec![];
        };
        if w.n[&pd].k != K::Dir || w.n[&od].k != K::Dir {
            return vec![];
        }
        self.packs += 1;
        let mut ops = vec![];
        for ext in ["pack", "idx"] {
            let ino = self.ino().await;
            let sz = 2000 + self.rng.below(60_000) as usize;
            let data = self.rng.bytes(sz);
            let o = MOp::Create {
                parent: pd,
                name: format!("pack-{}.{ext}", self.packs),
                ino,
                k: K::File,
                data,
                target: String::new(),
                perm: 0o444,
                uid: 0,
                mtime: 4_000_000,
                excl: true,
            };
            w.apply(&o).unwrap();
            ops.push(o);
        }
        ops
    }
    async fn git_prune(&mut self, w: &mut Model) -> Vec<MOp> {
        let Some(&od) = w.n[&1].kids.get("objects") else {
            return vec![];
        };
        let mut ops = vec![];
        let xxs: Vec<(String, u64)> = w.n[&od]
            .kids
            .iter()
            .filter(|(n, c)| n.len() == 2 && w.n[c].k == K::Dir)
            .map(|(n, &i)| (n.clone(), i))
            .collect();
        for (xx, xi) in xxs {
            let names: Vec<String> = w.n[&xi]
                .kids
                .iter()
                .filter(|(_, c)| w.n[c].k != K::Dir)
                .map(|(n, _)| n.clone())
                .collect();
            for n in names {
                if ops.len() >= 150 {
                    break;
                }
                let o = MOp::Unlink { p: xi, n };
                w.apply(&o).unwrap();
                ops.push(o);
            }
            if w.n[&xi].kids.is_empty() {
                let o = MOp::Rmdir { p: od, n: xx };
                w.apply(&o).unwrap();
                ops.push(o);
            }
        }
        ops
    }

    async fn compare_now(&mut self, ctx: &str) {
        let mut bad = compare(&self.cx, &self.m).await;
        if let Some(a) = self.cx.alt_cx() {
            for b in compare(&a, &self.m).await {
                bad.push(format!("(server B) {b}"));
            }
        }
        if !bad.is_empty() {
            self.dead = true;
            for b in bad.iter().take(8) {
                self.find(format!("[{}] DIVERGENCE after {ctx}: {b}", self.name));
            }
            if bad.len() > 8 {
                self.find(format!("[{}] ... and {} more differences", self.name, bad.len() - 8));
            }
            for h in self.hist.iter() {
                self.findings.push(format!("[{}]   history: {h}", self.name));
            }
        }
    }
    fn note(&mut self, s: String) {
        self.hist.push_back(s);
        if self.hist.len() > 4 {
            self.hist.pop_front();
        }
    }

    /// One round: generate, deliver under one scenario, compare.
    async fn round(&mut self, plain_ok: bool) {
        // plain-path mutations mixed in (their effect on the model comes from the server's answer)
        if plain_ok && self.rng.pct(12) {
            self.plain_round().await;
            if self.dead {
                return;
            }
        }
        let mut w = self.m.clone();
        let mut ops: Vec<MOp> = vec![];
        let mut bad_at: Option<(usize, i32)> = None;
        let kind = self.rng.below(100);
        if kind < 14 {
            ops = self.git_loose(&mut w).await;
            if self.rng.pct(50) {
                let more = self.git_loose(&mut w).await;
                ops.extend(more);
            }
            self.tick("git-loose");
        } else if kind < 18 {
            ops = self.git_pack(&mut w).await;
            self.tick("git-pack");
        } else if kind < 24 {
            ops = self.git_prune(&mut w).await;
            self.tick("git-prune");
        } else if kind < 34 && std::env::var("NO_MERGE_CASES").is_err() {
            ops = self.chain(&mut w).await;
            self.tick("chain");
        } else if kind < 44 && std::env::var("NO_MERGE_CASES").is_err() {
            ops = self.tar_like(&mut w).await;
            self.tick("tar-like");
        }
        if ops.is_empty() {
            let n = 1 + self.rng.below(12) as usize;
            let inject = self.rng.pct(18);
            let at = self.rng.below(n as u64 + 1) as usize;
            for i in 0..n {
                if inject && i == at && bad_at.is_none() {
                    if let Some((o, e)) = self.bad_op(&w).await {
                        bad_at = Some((ops.len(), e));
                        ops.push(o);
                        continue;
                    }
                }
                if let Some(o) = self.valid_op(&mut w).await {
                    ops.push(o);
                }
            }
            if ops.is_empty() {
                return;
            }
        }
        let seq = if self.rng.pct(4) {
            self.tick("seq-gap");
            self.seq + 3
        } else {
            self.seq + 1
        };
        let desc = format!(
            "seq {seq} ops {}: {}",
            ops.len(),
            ops.iter().map(|o| short(o)).collect::<Vec<_>>().join(" ; ")
        );
        self.note(desc.clone());
        let scen = self.rng.below(100);
        let res = self.cx.batch(seq, &ops).await;
        match (&res, bad_at) {
            (Ok(r), None) => {
                if r.replayed {
                    self.find(format!(
                        "[{}] first delivery of seq {seq} answered replayed=true",
                        self.name
                    ));
                }
                if r.results.len() != ops.len() {
                    self.find(format!(
                        "[{}] seq {seq}: {} results for {} ops",
                        self.name,
                        r.results.len(),
                        ops.len()
                    ));
                }
                self.seq = seq;
                self.m = w.clone();
                self.tick("batch-ok");
                if scen < 15 {
                    // lost reply: resend identical request
                    self.tick("lost-reply-resend");
                    match self.cx.batch(seq, &ops).await {
                        Ok(r) if r.replayed => {}
                        Ok(_) => self.find(format!(
                            "[{}] DUPLICATE EXECUTION: resend of seq {seq} (same list) was executed again",
                            self.name
                        )),
                        Err(e) => self.find(format!(
                            "[{}] resend of seq {seq} (same list) failed: {} errno={:?}",
                            self.name,
                            e.code(),
                            trailer(&e, "x-errno")
                        )),
                    }
                } else if scen < 27 && ops.len() > 1 {
                    // resend with a SHORTER list after success: REFUSED (FAILED_PRECONDITION, x-outcome not-applied), never dropped silently
                    self.tick("shorter-resend-after-success");
                    let shorter = &ops[..ops.len() - 1];
                    match self.cx.batch(seq, shorter).await {
                        Err(e) if e.code() == Code::FailedPrecondition && e.metadata().get("x-outcome").is_some_and(|v| v == "not-applied") => { self.tick("shorter-resend-refused"); }
                        Ok(r) if r.replayed => self.find(format!("[{}] shorter resend of seq {seq} was acknowledged as replayed (silently dropped): the op-list guard is missing", self.name)),
                        Ok(_) => self.find(format!("[{}] shorter resend of seq {seq} was EXECUTED", self.name)),
                        Err(e) => self.find(format!("[{}] shorter resend of seq {seq} failed: {}", self.name, e.message())),
                    }
                } else if scen < 33 && seq > 1 {
                    // stale
                    self.tick("stale");
                    let probe = [MOp::Unlink {
                        p: 1,
                        n: "stale-probe".into(),
                    }];
                    match self.cx.batch(seq - 1, &probe).await {
                        Err(e) if e.code() == Code::FailedPrecondition => {}
                        other => self.find(format!(
                            "[{}] stale seq {} answered {:?}",
                            self.name,
                            seq - 1,
                            other.map(|r| r.replayed).map_err(|e| e.code())
                        )),
                    }
                } else if scen < 45 {
                    // concurrent duplicate delivery of the NEXT request
                    self.tick("concurrent-duplicate");
                    let (mut a, mut b) = (self.cx.clone(), self.cx.clone());
                    a.alt = None;
                    b.alt = None; // which duplicate wins is a race: the second server just gets one delivery
                    let nseq = self.seq + 1;
                    let mut w2 = self.m.clone();
                    let mut o2 = vec![];
                    for _ in 0..3 {
                        if let Some(o) = self.valid_op(&mut w2).await {
                            o2.push(o);
                        }
                    }
                    if !o2.is_empty() {
                        let (oa, ob) = (o2.clone(), o2.clone());
                        let (ra, rb) = tokio::join!(async move { a.batch(nseq, &oa).await }, async move {
                            b.batch(nseq, &ob).await
                        });
                        let executed = [&ra, &rb].iter().filter(|r| matches!(r, Ok(x) if !x.replayed)).count();
                        let replayed = [&ra, &rb].iter().filter(|r| matches!(r, Ok(x) if x.replayed)).count();
                        if executed != 1 || replayed != 1 {
                            self.find(format!("[{}] concurrent duplicate seq {nseq}: executed={executed} replayed={replayed} a={:?} b={:?}", self.name, ra.as_ref().map(|r| r.replayed).map_err(|e| (e.code(), trailer(e, "x-errno"))), rb.as_ref().map(|r| r.replayed).map_err(|e| (e.code(), trailer(e, "x-errno")))));
                        }
                        if let Some(mut ac) = self.cx.alt_cx() {
                            let _ = ac.batch(nseq, &o2).await;
                        }
                        if executed >= 1 {
                            self.seq = nseq;
                            self.m = w2;
                        }
                    }
                }
            }
            (Err(e), Some((k, errno))) => {
                self.tick("batch-expected-fail");
                let (ge, gi) = (trailer(e, "x-errno"), trailer(e, "x-failed-op"));
                if ge != Some(i64::from(errno)) || gi != Some(k as i64) {
                    self.find(format!("[{}] seq {seq}: expected errno {errno} at op {k}, got code {:?} errno {ge:?} failed-op {gi:?} (op {})", self.name, e.code(), short(&ops[k])));
                }
                // nothing applied
                self.compare_now(&format!("failed batch seq {seq}")).await;
                if self.dead {
                    return;
                }
                // client pattern: drop the failed op, resend with the SAME seq and the SHORTER list
                let mut shorter = ops.clone();
                shorter.remove(k);
                if !shorter.is_empty() && self.rng.pct(80) {
                    self.tick("resend-same-seq-shorter-after-failure");
                    self.note(format!("resend seq {seq} without op {k}"));
                    match self.cx.batch(seq, &shorter).await {
                        Ok(r) if !r.replayed => { self.seq = seq; self.m = w.clone(); }
                        Ok(_) => self.find(format!("[{}] resend of seq {seq} after a FAILED batch (shorter list) came back replayed=true: failed batch consumed the seq", self.name)),
                        Err(e) => self.find(format!("[{}] resend of seq {seq} after failure, shorter list: {} errno={:?} failed-op={:?}", self.name, e.code(), trailer(&e, "x-errno"), trailer(&e, "x-failed-op"))),
                    }
                }
            }
            (Ok(_), Some((k, errno))) => {
                self.find(format!(
                    "[{}] seq {seq}: op {k} ({}) should fail with errno {errno} but the batch succeeded",
                    self.name,
                    short(&ops[k])
                ));
                self.m = w.clone();
                self.dead = true;
            }
            (Err(e), None) => {
                let (ge, gi) = (trailer(e, "x-errno"), trailer(e, "x-failed-op"));
                self.find(format!(
                    "[{}] seq {seq}: valid batch failed: code {:?} errno {ge:?} failed-op {gi:?} msg {} (op {:?})",
                    self.name,
                    e.code(),
                    e.message(),
                    gi.and_then(|i| ops.get(i as usize)).map(short)
                ));
                self.dead = true;
            }
        }
        if !self.dead {
            self.compare_now(&format!("round (seq {})", self.seq)).await;
        }
    }

    /// plain RPCs against the model: the server's answer (ino, errno) is checked against the model's prediction
    async fn plain_round(&mut self) {
        self.tick("plain-round");
        for _ in 0..(1 + self.rng.below(4)) {
            let dirs = Self::dirs(&self.m);
            let all = Self::entries(&self.m, None);
            match self.rng.below(5) {
                0 => {
                    let p = self.rng.pick(&dirs);
                    let n = self.free_name(&self.m.clone(), p);
                    let data = {
                        let s = self.rng.size().min(3000);
                        self.rng.bytes(s)
                    };
                    let r = self
                        .cx
                        .c
                        .create(self.cx.rq(CreateReq {
                            ctx: self.cx.ctx(),
                            parent: p,
                            name: n.clone(),
                            mode: 0o644,
                            flags: 0,
                            excl: true,
                        }))
                        .await;
                    match r {
                        Ok(e) => {
                            let ino = e.into_inner().ino;
                            self.m
                                .apply(&MOp::Create {
                                    parent: p,
                                    name: n.clone(),
                                    ino,
                                    k: K::File,
                                    data: vec![],
                                    target: String::new(),
                                    perm: 0o644,
                                    uid: 0,
                                    mtime: 0,
                                    excl: true,
                                })
                                .unwrap();
                            self.m.n.get_mut(&ino).unwrap().mtime = None;
                            if !data.is_empty() {
                                match self
                                    .cx
                                    .c
                                    .write(self.cx.rq(WriteReq {
                                        ctx: self.cx.ctx(),
                                        ino,
                                        offset: 0,
                                        data: data.clone(),
                                        append: false,
                                    }))
                                    .await
                                {
                                    Ok(_) => {
                                        self.m.n.get_mut(&ino).unwrap().data = data;
                                    }
                                    Err(e) => self.find(format!("[{}] plain write: {e}", self.name)),
                                }
                            }
                        }
                        Err(e) => self.find(format!("[{}] plain create {n}: {}", self.name, e.message())),
                    }
                }
                1 => {
                    let p = self.rng.pick(&dirs);
                    let n = self.free_name(&self.m.clone(), p);
                    match self
                        .cx
                        .c
                        .mkdir(self.cx.rq(MkdirReq {
                            ctx: self.cx.ctx(),
                            parent: p,
                            name: n.clone(),
                            mode: 0o755,
                        }))
                        .await
                    {
                        Ok(e) => {
                            let ino = e.into_inner().ino;
                            self.m
                                .apply(&MOp::Create {
                                    parent: p,
                                    name: n,
                                    ino,
                                    k: K::Dir,
                                    data: vec![],
                                    target: String::new(),
                                    perm: 0o755,
                                    uid: 0,
                                    mtime: 0,
                                    excl: true,
                                })
                                .unwrap();
                            self.m.n.get_mut(&ino).unwrap().mtime = None;
                        }
                        Err(e) => self.find(format!("[{}] plain mkdir {n}: {}", self.name, e.message())),
                    }
                }
                2 => {
                    let v: Vec<_> = all
                        .iter()
                        .filter(|(_, _, c)| self.m.n[c].k != K::Dir)
                        .cloned()
                        .collect();
                    if v.is_empty() {
                        continue;
                    }
                    let (p, n, _) = self.rng.pick(&v);
                    match self
                        .cx
                        .c
                        .unlink(self.cx.rq(NameReq {
                            ctx: self.cx.ctx(),
                            parent: p,
                            name: n.clone(),
                        }))
                        .await
                    {
                        Ok(_) => {
                            self.m.apply(&MOp::Unlink { p, n }).unwrap();
                        }
                        Err(e) => self.find(format!("[{}] plain unlink {n}: {}", self.name, e.message())),
                    }
                }
                3 => {
                    let v: Vec<_> = Self::entries(&self.m, Some(K::Dir))
                        .into_iter()
                        .filter(|(_, _, c)| self.m.n[c].kids.is_empty())
                        .collect();
                    if v.is_empty() {
                        continue;
                    }
                    let (p, n, _) = self.rng.pick(&v);
                    match self
                        .cx
                        .c
                        .rmdir(self.cx.rq(NameReq {
                            ctx: self.cx.ctx(),
                            parent: p,
                            name: n.clone(),
                        }))
                        .await
                    {
                        Ok(_) => {
                            self.m.apply(&MOp::Rmdir { p, n }).unwrap();
                        }
                        Err(e) => self.find(format!("[{}] plain rmdir {n}: {}", self.name, e.message())),
                    }
                }
                _ => {
                    if all.is_empty() {
                        continue;
                    }
                    let (op, on, _) = self.rng.pick(&all);
                    let np = self.rng.pick(&dirs);
                    let nn = self.free_name(&self.m.clone(), np);
                    let o = MOp::Rename {
                        op,
                        on: on.clone(),
                        np,
                        nn: nn.clone(),
                        flags: 0,
                    };
                    let mut t = self.m.clone();
                    let want = t.apply(&o);
                    if want == Err(EINVAL) {
                        continue;
                    } // dir into its own subtree: the kernel VFS never sends it (server only detects direct self-move)
                    let r = self
                        .cx
                        .c
                        .rename(self.cx.rq(RenameReq {
                            ctx: self.cx.ctx(),
                            old_parent: op,
                            old_name: on,
                            new_parent: np,
                            new_name: nn,
                            flags: 0,
                        }))
                        .await;
                    match (want, r) {
                        (Ok(()), Ok(_)) => self.m = t,
                        (Err(a), Err(e)) if trailer(&e, "x-errno") == Some(i64::from(a)) => {}
                        (a, b) => {
                            self.find(format!(
                                "[{}] plain rename: model {:?} server {:?}",
                                self.name,
                                a,
                                b.map(|_| ()).map_err(|e| (e.code(), trailer(&e, "x-errno")))
                            ));
                            self.dead = true;
                            return;
                        }
                    }
                }
            }
        }
    }
}
fn short(o: &MOp) -> String {
    match o {
        MOp::Create {
            parent,
            name,
            ino,
            k,
            data,
            ..
        } => format!("create({k:?} {parent}/{name} ino={ino} {}B)", data.len()),
        MOp::Write { ino, off, data } => format!("write(ino={ino} @{off} {}B)", data.len()),
        MOp::Set {
            ino,
            size,
            perm,
            uid,
            mtime,
        } => format!("setattr(ino={ino} size={size:?} perm={perm:?} uid={uid:?} mtime={mtime:?})"),
        MOp::Unlink { p, n } => format!("unlink({p}/{n})"),
        MOp::Rmdir { p, n } => format!("rmdir({p}/{n})"),
        MOp::Rename { op, on, np, nn, flags } => format!("rename({op}/{on} -> {np}/{nn} f={flags})"),
    }
}

// ---------------------------------------------------------------- main
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let a: Vec<String> = std::env::args().collect();
    let token = std::fs::read_to_string(&a[2])?.trim().to_string();
    let vol = std::env::var("VOL").unwrap_or_default();
    let seed: u64 = std::env::var("SEED").ok().and_then(|s| s.parse().ok()).unwrap_or(1);
    let rounds: usize = std::env::var("ROUNDS").ok().and_then(|s| s.parse().ok()).unwrap_or(60);
    let nsess: usize = std::env::var("SESSIONS").ok().and_then(|s| s.parse().ok()).unwrap_or(4);
    let chan = BloomFsClient::connect(a[1].clone()).await?;
    let alt = match std::env::var("ALT") {
        Ok(u) => Some(Alt {
            c: BloomFsClient::connect(u).await?,
            token: std::fs::read_to_string(std::env::var("ALT_TOKEN").unwrap_or(a[2].clone()))?
                .trim()
                .to_string(),
            vol: std::env::var("ALT_VOL").unwrap_or_default(),
        }),
        Err(_) => None,
    };
    let base = Cx {
        c: chan,
        token,
        vol,
        sess: String::new(),
        client_id: String::new(),
        alt,
    };
    let mut findings: Vec<String> = vec![];

    // ---------------- E1
    println!("E1: {nsess} concurrent sessions (one branch each) on one volume, {rounds} rounds each, seed {seed}");
    let tag = std::process::id();
    let mut tasks = tokio::task::JoinSet::new();
    for s in 0..nsess {
        let mut bc = base.clone();
        let name = format!("s{s}-{tag}");
        let r =
            bc.c.create_branch(bc.rq(CreateBranchReq {
                ctx: bc.ctx(),
                from_ref: "main".into(),
                name: name.clone(),
            }))
            .await;
        if let Err(e) = r {
            println!("create_branch {name}: {e}");
            return Ok(());
        }
        if let Some(a) = bc.alt_cx() {
            let r =
                a.c.clone()
                    .create_branch(a.rq(CreateBranchReq {
                        ctx: a.ctx(),
                        from_ref: "main".into(),
                        name: name.clone(),
                    }))
                    .await;
            if let Err(e) = r {
                println!("create_branch (B) {name}: {e}");
                return Ok(());
            }
        }
        bc.sess = name.clone();
        tasks.spawn(async move {
            let mut s = Sess {
                cx: bc,
                rng: Rng(seed
                    .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                    .wrapping_add(s as u64 * 7919 + 1)),
                seq: 0,
                pool: VecDeque::new(),
                m: Model::new(),
                hist: VecDeque::new(),
                stats: BTreeMap::new(),
                findings: vec![],
                objects: 0,
                packs: 0,
                tmp: 0,
                name,
                dead: false,
            };
            // skeleton: objects, objects/pack, a work dir
            let mut w = s.m.clone();
            let mut ops = vec![];
            for (p, n) in [(1u64, "objects"), (1, "work")] {
                let ino = s.ino().await;
                let o = MOp::Create {
                    parent: p,
                    name: n.into(),
                    ino,
                    k: K::Dir,
                    data: vec![],
                    target: String::new(),
                    perm: 0o755,
                    uid: 0,
                    mtime: 7,
                    excl: true,
                };
                w.apply(&o).unwrap();
                ops.push(o);
            }
            let od = w.n[&1].kids["objects"];
            let ino = s.ino().await;
            let o = MOp::Create {
                parent: od,
                name: "pack".into(),
                ino,
                k: K::Dir,
                data: vec![],
                target: String::new(),
                perm: 0o755,
                uid: 0,
                mtime: 7,
                excl: true,
            };
            w.apply(&o).unwrap();
            ops.push(o);
            match s.cx.batch(1, &ops).await {
                Ok(_) => {
                    s.seq = 1;
                    s.m = w;
                }
                Err(e) => {
                    s.find(format!("[{}] skeleton batch failed: {}", s.name, e.message()));
                    return s;
                }
            }
            for _ in 0..rounds {
                if s.dead {
                    break;
                }
                s.round(s.cx.alt.is_none()).await;
            }
            if !s.dead {
                s.compare_now("final").await;
            }
            s
        });
    }
    let mut all_inos: HashMap<u64, String> = HashMap::new();
    let mut total: BTreeMap<&'static str, u64> = BTreeMap::new();
    while let Some(r) = tasks.join_next().await {
        let s = r?;
        for (k, v) in &s.stats {
            *total.entry(k).or_default() += v;
        }
        println!(
            "  session {}: {} nodes, seq {}, objects {}, packs {}, {}",
            s.name,
            s.m.n.len(),
            s.seq,
            s.objects,
            s.packs,
            if s.dead { "DIVERGED" } else { "consistent" }
        );
        for i in s.m.n.keys() {
            if *i > 1 {
                if let Some(o) = all_inos.insert(*i, s.name.clone()) {
                    findings.push(format!("inode {i} exists in two sessions ({o} and {})", s.name));
                }
            }
        }
        findings.extend(s.findings.clone());
    }
    println!("  scenario counts: {total:?}");
    for f in &findings {
        println!("  E1 finding: {f}");
    }

    if base.alt.is_some() {
        let d = DIFFS.lock().unwrap().clone();
        println!("DIFFERENTIAL (server A vs server B): {} difference(s)", d.len());
        for x in &d {
            println!("  DIFF: {x}");
            findings.push(format!("differential: {x}"));
        }
        println!("\n================ {} finding(s)", findings.len());
        let mut seen = std::collections::HashSet::new();
        for f in &findings {
            if seen.insert(f.clone()) {
                println!("  - {f}");
            }
        }
        std::process::exit(i32::from(!findings.is_empty()));
    }
    // ---------------- E2
    println!("E2: 4 clients on the SAME branch, each with its own batch_seq counter, 15 batches each");
    let mut setup = base.clone();
    let ino = setup.reserve(4).await[0];
    let o = MOp::Create {
        parent: 1,
        name: "e2".into(),
        ino,
        k: K::Dir,
        data: vec![],
        target: String::new(),
        perm: 0o755,
        uid: 0,
        mtime: 7,
        excl: true,
    };
    let r = setup.batch(1, &[o]).await;
    println!(
        "  setup e2 dir (seq 1 on the shared branch): {:?}",
        r.as_ref().map(|r| r.replayed).map_err(|e| e.code())
    );
    let mut t2 = tokio::task::JoinSet::new();
    for c in 0..4u32 {
        let mut cx = base.clone();
        let e2 = ino;
        t2.spawn(async move {
            let (mut ok, mut replayed, mut stale, mut other) = (vec![], vec![], 0, 0);
            let pool = cx.reserve(64).await;
            for k in 0..15u64 {
                let name = format!("c{c}-{k}");
                let o = MOp::Create {
                    parent: e2,
                    name: name.clone(),
                    ino: pool[k as usize],
                    k: K::File,
                    data: b"x".to_vec(),
                    target: String::new(),
                    perm: 0o644,
                    uid: 0,
                    mtime: 1,
                    excl: true,
                };
                match cx.batch(2 + k, &[o]).await {
                    Ok(r) if r.replayed => replayed.push(name),
                    Ok(_) => ok.push(name),
                    Err(e) if e.code() == Code::FailedPrecondition => stale += 1,
                    Err(_) => other += 1,
                }
            }
            (c, ok, replayed, stale, other)
        });
    }
    let mut applied_claimed = 0;
    let mut replayed_names = vec![];
    let mut stale_n = 0;
    let mut other_n = 0;
    let mut ok_names = vec![];
    while let Some(r) = t2.join_next().await {
        let (_, ok, rp, st, ot) = r?;
        applied_claimed += ok.len();
        ok_names.extend(ok);
        replayed_names.extend(rp);
        stale_n += st;
        other_n += ot;
    }
    let mut c = setup.clone();
    let mut present = 0;
    let mut cookie = String::new();
    let mut present_names = std::collections::HashSet::new();
    loop {
        let r =
            c.c.read_dir(c.rq(ReadDirReq {
                ctx: c.ctx(),
                ino,
                cookie: cookie.clone(),
                limit: 100,
                plus: false,
            }))
            .await?
            .into_inner();
        for e in &r.entries {
            present += 1;
            cookie = e.name.clone();
            present_names.insert(e.name.clone());
        }
        if r.eof || r.entries.is_empty() {
            break;
        }
    }
    let lost = replayed_names.iter().filter(|n| !present_names.contains(*n)).count();
    println!(
        "  60 batches sent: executed {applied_claimed}, answered replayed=true {} ({} of them NOT present in the directory), stale errors {stale_n}, other errors {other_n}; files present {present}",
        replayed_names.len(),
        lost
    );
    println!(
        "  (expected: an empty client_id keeps one shared counter per branch, so clients sharing it lose batches silently: {lost} here; see BatchReq.client_id in proto/bloom_fs.proto)"
    );

    // ---------------- E2b
    println!("E2b: same, but each client sends its own client_id (expect 0 silent losses)");
    let ino2 = setup.reserve(4).await[0];
    let mut sb = setup.clone();
    sb.client_id = "setup".into();
    let o = MOp::Create {
        parent: 1,
        name: "e2b".into(),
        ino: ino2,
        k: K::Dir,
        data: vec![],
        target: String::new(),
        perm: 0o755,
        uid: 0,
        mtime: 7,
        excl: true,
    };
    let r = sb.batch(1, &[o]).await;
    println!(
        "  setup e2b dir: {:?}",
        r.as_ref().map(|r| r.replayed).map_err(|e| e.code())
    );
    let mut t3 = tokio::task::JoinSet::new();
    for c in 0..4u32 {
        let mut cx = base.clone();
        cx.client_id = format!("mount-{c}");
        t3.spawn(async move {
            let (mut ok, mut rp, mut err) = (vec![], vec![], vec![]);
            let pool = cx.reserve(64).await;
            for k in 0..15u64 {
                let name = format!("c{c}-{k}");
                let o = MOp::Create {
                    parent: ino2,
                    name: name.clone(),
                    ino: pool[k as usize],
                    k: K::File,
                    data: b"x".to_vec(),
                    target: String::new(),
                    perm: 0o644,
                    uid: 0,
                    mtime: 1,
                    excl: true,
                };
                match cx.batch(1 + k, &[o]).await {
                    Ok(r) if r.replayed => rp.push(name),
                    Ok(_) => ok.push(name),
                    Err(e) => err.push(format!("{name}: {:?}", e.code())),
                }
            }
            (ok, rp, err)
        });
    }
    let (mut n_ok, mut n_rp, mut errs) = (0, 0, vec![]);
    while let Some(r) = t3.join_next().await {
        let (ok, rp, er) = r?;
        n_ok += ok.len();
        n_rp += rp.len();
        errs.extend(er);
    }
    let mut present2 = 0;
    let mut cookie = String::new();
    loop {
        let r = setup
            .c
            .read_dir(setup.rq(ReadDirReq {
                ctx: setup.ctx(),
                ino: ino2,
                cookie: cookie.clone(),
                limit: 100,
                plus: false,
            }))
            .await?
            .into_inner();
        for e in &r.entries {
            present2 += 1;
            cookie = e.name.clone();
        }
        if r.eof || r.entries.is_empty() {
            break;
        }
    }
    println!(
        "  60 batches: executed {n_ok}, replayed {n_rp}, errors {}; files present {present2}",
        errs.len()
    );
    if n_ok != 60 || n_rp != 0 || !errs.is_empty() || present2 != 60 {
        findings.push(format!(
            "E2b: client_id isolation failed: executed {n_ok}, replayed {n_rp}, errors {errs:?}, present {present2}"
        ));
    }

    // ---------------- E3
    println!("E3: replay probes on a fresh branch");
    let mut p = base.clone();
    let pname = format!("probe-{tag}");
    p.c.create_branch(p.rq(CreateBranchReq {
        ctx: p.ctx(),
        from_ref: "main".into(),
        name: pname.clone(),
    }))
    .await?;
    p.sess = pname;
    let inos = p.reserve(16).await;
    let mk = |i: usize, n: &str| MOp::Create {
        parent: 1,
        name: n.into(),
        ino: inos[i],
        k: K::File,
        data: vec![i as u8],
        target: String::new(),
        perm: 0o644,
        uid: 0,
        mtime: 1,
        excl: true,
    };
    let lookup = |mut p: Cx, n: &'static str| async move {
        p.c.lookup(p.rq(LookupReq {
            ctx: p.ctx(),
            parent: 1,
            name: n.into(),
        }))
        .await
        .is_ok()
    };
    let r = p.batch(1, &[mk(0, "p0"), mk(1, "p1"), mk(2, "p2")]).await;
    println!(
        "  seq 1 [p0,p1,p2]: {:?}",
        r.as_ref().map(|r| (r.replayed, r.results.len())).map_err(|e| e.code())
    );
    // replay guard: a resend of a consumed seq must carry the SAME list (then replayed=true); a different list is refused, never silently dropped
    let r = p.batch(1, &[mk(0, "p0"), mk(1, "p1"), mk(2, "p2")]).await;
    println!(
        "  resend seq 1 with the SAME list: replayed={:?}",
        r.as_ref().map(|r| r.replayed).map_err(|e| e.code())
    );
    if !matches!(&r, Ok(x) if x.replayed) {
        findings.push(format!(
            "E3: resend of a consumed seq with the same list must be replayed=true, got {:?}",
            r.as_ref().map(|r| r.replayed).map_err(|e| e.code())
        ));
    }
    let r = p.batch(1, &[mk(0, "p0"), mk(2, "p2")]).await;
    let guard = |r: &Result<BatchResp, Status>| matches!(r, Err(e) if e.code() == tonic::Code::FailedPrecondition && e.metadata().get("x-outcome").is_some_and(|v| v == "not-applied"));
    if !guard(&r) {
        findings.push(format!(
            "E3: resend of a consumed seq with a SHORTER list must be FAILED_PRECONDITION not-applied, got {:?}",
            r.as_ref().map(|r| r.replayed).map_err(|e| e.code())
        ));
    }
    println!(
        "  resend seq 1 with SHORTER list [p0,p2] after success: replayed={:?} (p1 still exists: {})",
        r.as_ref().map(|r| r.replayed).map_err(|e| e.code()),
        lookup(p.clone(), "p1").await
    );
    let r = p.batch(1, &[mk(3, "p3")]).await;
    println!(
        "  resend seq 1 with a DIFFERENT list [p3]: {:?}; p3 exists: {}  (expected: FAILED_PRECONDITION not-applied, p3 absent)",
        r.as_ref().map(|r| r.replayed).map_err(|e| e.code()),
        lookup(p.clone(), "p3").await
    );
    if !guard(&r) || lookup(p.clone(), "p3").await {
        findings.push("E3: a DIFFERENT list under a consumed seq must be refused (FAILED_PRECONDITION, x-outcome not-applied), never acknowledged".into());
    }
    let r = p.batch(2, &[mk(4, "p4"), mk(5, "p0"), mk(6, "p6")]).await;
    println!(
        "  seq 2 [p4, p0(duplicate), p6]: {:?}",
        r.as_ref()
            .map(|r| r.replayed)
            .map_err(|e| (e.code(), trailer(e, "x-errno"), trailer(e, "x-failed-op")))
    );
    let r = p.batch(2, &[mk(4, "p4"), mk(6, "p6")]).await;
    println!(
        "  resend seq 2 WITHOUT the failed op: {:?}; p4 exists: {}, p6 exists: {}",
        r.as_ref()
            .map(|r| r.replayed)
            .map_err(|e| (e.code(), trailer(e, "x-errno"))),
        lookup(p.clone(), "p4").await,
        lookup(p.clone(), "p6").await
    );
    if !matches!(&r, Ok(x) if !x.replayed) {
        findings.push(format!(
            "E3: reuse of a seq after a not-applied refusal (EEXIST) with another list must apply, got {:?}",
            r.as_ref().map(|r| r.replayed).map_err(|e| e.code())
        ));
    }
    let r2 = p.batch(2, &[mk(4, "p4"), mk(6, "p6")]).await;
    println!(
        "  resend seq 2 with the SAME applied list again: {:?}",
        r2.as_ref().map(|r| r.replayed).map_err(|e| e.code())
    );
    if !matches!(&r2, Ok(x) if x.replayed) {
        findings.push(format!(
            "E3: resend of the applied list (unknown-outcome case) must be replayed=true, got {:?}",
            r2.as_ref().map(|r| r.replayed).map_err(|e| e.code())
        ));
    }
    let r = p.batch(7, &[mk(7, "p7")]).await;
    println!(
        "  seq 7 after 2 (gap of 4): {:?}",
        r.as_ref().map(|r| r.replayed).map_err(|e| e.code())
    );
    let r = p.batch(3, &[mk(8, "p8")]).await;
    println!(
        "  seq 3 after 7: {:?}; p8 exists: {}",
        r.as_ref().map(|r| r.replayed).map_err(|e| e.code()),
        lookup(p.clone(), "p8").await
    );

    println!("\n================ {} finding(s)", findings.len());
    let mut seen = std::collections::HashSet::new();
    for f in &findings {
        if seen.insert(f.clone()) {
            println!("  - {f}");
        }
    }
    if findings.is_empty() {
        println!("  none");
    }
    std::process::exit(i32::from(!findings.is_empty()));
}
