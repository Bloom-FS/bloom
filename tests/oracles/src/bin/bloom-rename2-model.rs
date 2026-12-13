//! ORACLE for renameat2 flags on the server (RENAME_WHITEOUT = 4, RENAME_EXCHANGE = 2, NOREPLACE = 1), against a server you own (plaintext). One fresh volume per scenario.
//! Directed: whiteout node (char device 0:0, mode 0, nlink 1, d_type CHR) at the old name in the same transaction, with replace, with NOREPLACE (EEXIST leaves NO whiteout), directory across
//! parents, no-op renames leave no whiteout, flag combinations (EXCHANGE excludes NOREPLACE/WHITEOUT, unknown bits: EINVAL); exchange of files, file against directory across parents (identity kept,
//! contents follow the inodes), missing name ENOENT, same inode / same entry no-ops, direct directory loop EINVAL, exchange against a whiteout node; the whiteout and exchange as ordinary paths in
//! diff and merge. Plus a RANDOM reference model: random create/mkdir/rename(flags 0,1,2,4,5)/unlink/rmdir on an in-memory tree, the server tree compared after every step.
//! usage: bloom-rename2-model <url> <token-file>      env: VOL (prefix, default r2), SEED, STEPS (random steps per run, 300), RUNS (random runs, 4)
pub mod pb {
    tonic::include_proto!("bloomfs.v1");
}
use pb::bloom_fs_client::BloomFsClient;
use pb::*;
use std::collections::BTreeMap;
use tonic::transport::Channel;
use tonic::{Request, Status};

type R<T> = Result<T, i32>;
fn en(e: &Status) -> i32 {
    e.metadata()
        .get("x-errno")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| {
            eprintln!("status without x-errno: {:?} {}", e.code(), e.message());
            -1
        })
}
fn fnv(d: &[u8]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for b in d {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x100_0000_01b3);
    }
    h
}
fn pat(n: usize, b: u8) -> Vec<u8> {
    (0..n).map(|i| b.wrapping_add((i % 251) as u8)).collect()
}

/// Path-based handle on one session (branch) of one volume.
#[derive(Clone)]
struct B {
    c: BloomFsClient<Channel>,
    token: String,
    vol: String,
    sess: String,
}
impl B {
    fn with(&self, sess: &str) -> B {
        let mut b = self.clone();
        b.sess = sess.to_string();
        b
    }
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
    async fn lookup(&mut self, p: u64, n: &str) -> R<Entry> {
        self.c
            .lookup(self.rq(LookupReq {
                ctx: self.ctx(),
                parent: p,
                name: n.into(),
            }))
            .await
            .map(tonic::Response::into_inner)
            .map_err(|e| en(&e))
    }
    async fn resolve(&mut self, path: &str) -> R<u64> {
        let mut cur = 1;
        for part in path.split('/').filter(|s| !s.is_empty()) {
            cur = self.lookup(cur, part).await?.ino;
        }
        Ok(cur)
    }
    async fn split(&mut self, path: &str) -> R<(u64, String)> {
        let (d, n) = path.rsplit_once('/').unwrap();
        Ok((self.resolve(d).await?, n.to_string()))
    }
    async fn mkdirp(&mut self, path: &str) -> R<u64> {
        let mut cur = 1;
        for part in path.split('/').filter(|s| !s.is_empty()) {
            cur = match self.lookup(cur, part).await {
                Ok(e) => e.ino,
                Err(2) => {
                    self.c
                        .mkdir(self.rq(MkdirReq {
                            ctx: self.ctx(),
                            parent: cur,
                            name: part.into(),
                            mode: 0o755,
                        }))
                        .await
                        .map_err(|e| en(&e))?
                        .into_inner()
                        .ino
                }
                Err(e) => return Err(e),
            };
        }
        Ok(cur)
    }
    async fn put(&mut self, path: &str, data: &[u8]) -> R<u64> {
        let (d, n) = path.rsplit_once('/').unwrap();
        let dir = self.mkdirp(d).await?;
        let ino = self
            .c
            .create(self.rq(CreateReq {
                ctx: self.ctx(),
                parent: dir,
                name: n.into(),
                mode: 0o644,
                flags: 0,
                excl: false,
            }))
            .await
            .map_err(|e| en(&e))?
            .into_inner()
            .ino;
        self.setattr(ino, 8, 0, 0, 0, 0, 0).await?;
        let mut off = 0u64;
        for part in data.chunks(256 << 10) {
            self.c
                .write(self.rq(WriteReq {
                    ctx: self.ctx(),
                    ino,
                    offset: off,
                    data: part.to_vec(),
                    append: false,
                }))
                .await
                .map_err(|e| en(&e))?;
            off += part.len() as u64;
        }
        Ok(ino)
    }
    async fn write_at(&mut self, path: &str, off: u64, data: &[u8], append: bool) -> R<()> {
        let ino = self.resolve(path).await?;
        self.c
            .write(self.rq(WriteReq {
                ctx: self.ctx(),
                ino,
                offset: off,
                data: data.to_vec(),
                append,
            }))
            .await
            .map(|_| ())
            .map_err(|e| en(&e))
    }
    async fn setattr(&mut self, ino: u64, mask: u32, mode: u32, uid: u32, gid: u32, size: u64, mtime: i64) -> R<()> {
        self.c
            .set_attr(self.rq(SetAttrReq {
                ctx: self.ctx(),
                ino,
                mask,
                mode,
                uid,
                gid,
                size,
                atime_ns: 0,
                mtime_ns: mtime,
            }))
            .await
            .map(|_| ())
            .map_err(|e| en(&e))
    }
    async fn rm(&mut self, path: &str) -> R<()> {
        let (d, n) = self.split(path).await?;
        self.c
            .unlink(self.rq(NameReq {
                ctx: self.ctx(),
                parent: d,
                name: n,
            }))
            .await
            .map(|_| ())
            .map_err(|e| en(&e))
    }
    async fn rmdir(&mut self, path: &str) -> R<()> {
        let (d, n) = self.split(path).await?;
        self.c
            .rmdir(self.rq(NameReq {
                ctx: self.ctx(),
                parent: d,
                name: n,
            }))
            .await
            .map(|_| ())
            .map_err(|e| en(&e))
    }
    async fn mv(&mut self, a: &str, b: &str) -> R<()> {
        let (d1, n1) = self.split(a).await?;
        let (d2, n2) = self.split(b).await?;
        self.c
            .rename(self.rq(RenameReq {
                ctx: self.ctx(),
                old_parent: d1,
                old_name: n1,
                new_parent: d2,
                new_name: n2,
                flags: 0,
            }))
            .await
            .map(|_| ())
            .map_err(|e| en(&e))
    }
    async fn ln(&mut self, existing: &str, new: &str) -> R<()> {
        let ino = self.resolve(existing).await?;
        let (d, n) = self.split(new).await?;
        self.c
            .link(self.rq(LinkReq {
                ctx: self.ctx(),
                ino,
                new_parent: d,
                new_name: n,
            }))
            .await
            .map(|_| ())
            .map_err(|e| en(&e))
    }
    async fn symlink(&mut self, path: &str, target: &str) -> R<()> {
        let (d, n) = self.split(path).await?;
        self.c
            .symlink(self.rq(SymlinkReq {
                ctx: self.ctx(),
                parent: d,
                name: n,
                target: target.into(),
            }))
            .await
            .map(|_| ())
            .map_err(|e| en(&e))
    }
    async fn trunc(&mut self, path: &str, size: u64) -> R<()> {
        let i = self.resolve(path).await?;
        self.setattr(i, 8, 0, 0, 0, size, 0).await
    }
    async fn chown(&mut self, path: &str, uid: u32, gid: u32) -> R<()> {
        let i = self.resolve(path).await?;
        self.setattr(i, 2 | 4, 0, uid, gid, 0, 0).await
    }
    async fn chmod(&mut self, path: &str, mode: u32) -> R<()> {
        let i = self.resolve(path).await?;
        self.setattr(i, 1, mode, 0, 0, 0, 0).await
    }
    async fn getattr(&mut self, path: &str) -> R<Attr> {
        let i = self.resolve(path).await?;
        self.c
            .get_attr(self.rq(GetAttrReq {
                ctx: self.ctx(),
                ino: i,
            }))
            .await
            .map(tonic::Response::into_inner)
            .map_err(|e| en(&e))
    }
    async fn read_all(&mut self, ino: u64) -> R<Vec<u8>> {
        let (mut out, mut off) = (vec![], 0u64);
        loop {
            let r = self
                .c
                .read(self.rq(ReadReq {
                    ctx: self.ctx(),
                    ino,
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
    async fn cat(&mut self, path: &str) -> R<Vec<u8>> {
        let i = self.resolve(path).await?;
        self.read_all(i).await
    }
    /// Everything observable except times: path -> "d mode uid gid" / "f mode uid gid nlink size hash" / "l target" / "o type mode rdev".
    async fn tree(&mut self) -> BTreeMap<String, String> {
        let mut out = BTreeMap::new();
        let mut todo = vec![(String::new(), 1u64)];
        while let Some((path, ino)) = todo.pop() {
            let mut cookie = String::new();
            loop {
                let r = self
                    .c
                    .read_dir(self.rq(ReadDirReq {
                        ctx: self.ctx(),
                        ino,
                        cookie: cookie.clone(),
                        limit: 500,
                        plus: true,
                    }))
                    .await;
                let r = match r {
                    Ok(r) => r.into_inner(),
                    Err(e) => {
                        let ga = self
                            .c
                            .get_attr(self.rq(GetAttrReq { ctx: self.ctx(), ino }))
                            .await
                            .map(|a| {
                                let a = a.into_inner();
                                format!("mode {:o} nlink {} size {} uid {}", a.mode, a.nlink, a.size, a.uid)
                            })
                            .map_err(|e| e.message().to_string());
                        panic!(
                            "readdir of {path:?} (ino {ino}) in volume {} session {:?}: {}; getattr of that ino: {:?}",
                            self.vol,
                            self.sess,
                            e.message(),
                            ga
                        )
                    }
                };
                for e in &r.entries {
                    let a = e.attr.clone().unwrap();
                    let p = format!("{path}/{}", e.name);
                    cookie = e.name.clone();
                    let kind = a.mode & 0o170_000;
                    let d = match kind {
                        0o040_000 => {
                            todo.push((p.clone(), e.ino));
                            format!("d {:o} {} {}", a.mode & 0o7777, a.uid, a.gid)
                        }
                        0o120_000 => format!(
                            "l {}",
                            self.c
                                .read_link(self.rq(GetAttrReq {
                                    ctx: self.ctx(),
                                    ino: e.ino
                                }))
                                .await
                                .map(|x| x.into_inner().target)
                                .unwrap_or_default()
                        ),
                        0o100_000 => {
                            let data = self.read_all(e.ino).await.unwrap_or_default();
                            format!(
                                "f {:o} {} {} nlink={} size={} h={:x}",
                                a.mode & 0o7777,
                                a.uid,
                                a.gid,
                                a.nlink,
                                a.size,
                                fnv(&data)
                            )
                        }
                        _ => format!("o {:o} {:o} rdev={}", kind, a.mode & 0o7777, a.rdev),
                    };
                    out.insert(p, d);
                }
                if r.eof || r.entries.is_empty() {
                    break;
                }
            }
        }
        out
    }
    async fn fork(&mut self, from: &str, name: &str) -> R<()> {
        self.c
            .create_branch(self.rq(CreateBranchReq {
                ctx: self.ctx(),
                from_ref: from.into(),
                name: name.into(),
            }))
            .await
            .map(|_| ())
            .map_err(|e| en(&e))
    }
    async fn commit(&mut self, branch: &str) -> R<String> {
        self.c
            .commit(self.rq(CommitReq {
                ctx: self.ctx(),
                branch: branch.into(),
                message: "t".into(),
            }))
            .await
            .map(|r| r.into_inner().commit_id)
            .map_err(|e| en(&e))
    }

    async fn mv2(&mut self, a: &str, b: &str, flags: u32) -> R<()> {
        let (d1, n1) = self.split(a).await?;
        let (d2, n2) = self.split(b).await?;
        self.c
            .rename(self.rq(RenameReq {
                ctx: self.ctx(),
                old_parent: d1,
                old_name: n1,
                new_parent: d2,
                new_name: n2,
                flags,
            }))
            .await
            .map(|_| ())
            .map_err(|e| en(&e))
    }
    /// (kind of the dirent as the server lists it: DT_*, mode, rdev, nlink, ino) of a path
    async fn stat(&mut self, path: &str) -> R<(u32, u32, u64, u32, u64)> {
        let (d, n) = self.split(path).await?;
        let e = self.lookup(d, &n).await?;
        let a = self
            .c
            .get_attr(self.rq(GetAttrReq {
                ctx: self.ctx(),
                ino: e.ino,
            }))
            .await
            .map(tonic::Response::into_inner)
            .map_err(|e| en(&e))?;
        let kind = match a.mode & 0o170_000 {
            0o040_000 => 4,
            0o100_000 => 8,
            0o020_000 => 2,
            0o120_000 => 10,
            _ => 0,
        };
        Ok((kind, a.mode, u64::from(a.rdev), a.nlink, e.ino))
    }
    async fn list(&mut self, dir: &str) -> R<Vec<(String, u32)>> {
        let ino = self.resolve(dir).await?;
        let mut out = vec![];
        let mut cookie = String::new();
        loop {
            let r = self
                .c
                .read_dir(self.rq(ReadDirReq {
                    ctx: self.ctx(),
                    ino,
                    cookie: cookie.clone(),
                    limit: 500,
                    plus: false,
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            for e in &r.entries {
                out.push((e.name.clone(), e.kind));
                cookie = e.name.clone();
            }
            if r.eof || r.entries.is_empty() {
                return Ok(out);
            }
        }
    }
    async fn diff_paths(&mut self, a: &str, b: &str) -> Vec<String> {
        let Ok(r) = self
            .c
            .diff(self.rq(DiffReq {
                ctx: self.ctx(),
                ref_a: a.into(),
                ref_b: b.into(),
                limit: 0,
                cursor: String::new(),
            }))
            .await
        else {
            return vec!["<diff failed>".into()];
        };
        r.into_inner().changes.iter().map(|c| c.path.clone()).collect()
    }
    async fn merge_p(&mut self, src: &str, dst: &str) -> Result<MergeResp, Status> {
        self.c
            .merge(self.rq(MergeReq {
                ctx: self.ctx(),
                source: src.into(),
                target: dst.into(),
                strategy: String::new(),
                lines: false,
                lines_mode: 0,
            }))
            .await
            .map(tonic::Response::into_inner)
    }
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

const NOREPLACE: u32 = 1;
const EXCHANGE: u32 = 2;
const WHITEOUT: u32 = 4;
const EINVAL: i32 = 22;
const ENOENT: i32 = 2;
const EEXIST: i32 = 17;
const ENOTEMPTY: i32 = 39;
const DT_DIR: u32 = 4;
const DT_REG: u32 = 8;
const DT_CHR: u32 = 2;

struct Report {
    name: String,
    fails: Vec<String>,
}
impl Report {
    fn ok(&mut self, cond: bool, what: impl FnOnce() -> String) {
        if !cond {
            self.fails.push(what());
        }
    }
}
async fn fresh(c: &B, vol: &str) -> B {
    B {
        c: c.c.clone(),
        token: c.token.clone(),
        vol: vol.to_string(),
        sess: String::new(),
    }
}
fn is_wh_any(s: &(u32, u32, u64, u32, u64)) -> bool {
    s.0 == DT_CHR && (s.1 & 0o170_000) == 0o020_000 && (s.1 & 0o7777) == 0 && s.2 == 0 && s.3 >= 1
}
fn is_whiteout(s: &(u32, u32, u64, u32, u64)) -> bool {
    s.0 == DT_CHR && (s.1 & 0o170_000) == 0o020_000 && (s.1 & 0o7777) == 0 && s.2 == 0 && s.3 == 1
}

// ---- reference model for the random run ----
#[derive(Clone, Debug, PartialEq)]
enum Node {
    File(Vec<u8>),
    Dir,
    Chr,
}
type Tree = std::collections::BTreeMap<String, Node>;
fn parent_of(p: &str) -> String {
    match p.rsplit_once('/') {
        Some(("", _)) | None => "/".into(),
        Some((d, _)) => d.to_string(),
    }
}
fn has_children(t: &Tree, d: &str) -> bool {
    let pre = format!("{d}/");
    t.keys().any(|k| k.starts_with(&pre))
}
fn is_under(p: &str, d: &str) -> bool {
    p == d || p.starts_with(&format!("{d}/"))
}
fn ref_move(t: &mut Tree, from: &str, to: &str) {
    let pre = format!("{from}/");
    let sub: Vec<(String, Node)> = t
        .iter()
        .filter(|(k, _)| *k == from || k.starts_with(&pre))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    for (k, _) in &sub {
        t.remove(k);
    }
    for (k, v) in sub {
        t.insert(format!("{to}{}", &k[from.len()..]), v);
    }
}
/// The reference result of rename2(from, to, flags) or the errno the server must answer.
fn ref_rename(t: &mut Tree, from: &str, to: &str, flags: u32) -> Result<(), i32> {
    if flags & !7 != 0 || (flags & EXCHANGE != 0 && flags & (NOREPLACE | WHITEOUT) != 0) {
        return Err(EINVAL);
    }
    let Some(src) = t.get(from).cloned() else {
        return Err(ENOENT);
    };
    if !t.contains_key(&parent_of(to)) && parent_of(to) != "/" {
        return Err(ENOENT);
    }
    if matches!(t.get(&parent_of(to)), Some(Node::File(_) | Node::Chr)) {
        return Err(20);
    }
    if from == to {
        return Ok(());
    }
    let dst = t.get(to).cloned();
    if flags & EXCHANGE != 0 {
        let Some(dst) = dst else { return Err(ENOENT) };
        if matches!(src, Node::Dir) && is_under(to, from) || matches!(dst, Node::Dir) && is_under(from, to) {
            return Err(EINVAL);
        }
        let (fs, ts) = (t.clone(), t.clone());
        let pre_f = format!("{from}/");
        let pre_t = format!("{to}/");
        let sub_f: Vec<(String, Node)> = fs
            .iter()
            .filter(|(k, _)| *k == from || k.starts_with(&pre_f))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let sub_t: Vec<(String, Node)> = ts
            .iter()
            .filter(|(k, _)| *k == to || k.starts_with(&pre_t))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        for (k, _) in sub_f.iter().chain(sub_t.iter()) {
            t.remove(k);
        }
        for (k, v) in sub_f {
            t.insert(format!("{to}{}", &k[from.len()..]), v);
        }
        for (k, v) in sub_t {
            t.insert(format!("{from}{}", &k[to.len()..]), v);
        }
        return Ok(());
    }
    if matches!(src, Node::Dir) && is_under(to, from) {
        return Err(EINVAL);
    }
    if let Some(d) = &dst {
        if flags & NOREPLACE != 0 {
            return Err(EEXIST);
        }
        match (&src, d) {
            (Node::Dir, Node::Dir) => {
                if has_children(t, to) {
                    return Err(ENOTEMPTY);
                }
            }
            (Node::Dir, _) => return Err(20),
            (_, Node::Dir) => return Err(21),
            _ => {}
        }
        let pre = format!("{to}/");
        let kill: Vec<String> = t.keys().filter(|k| *k == to || k.starts_with(&pre)).cloned().collect();
        for k in kill {
            t.remove(&k);
        }
    }
    ref_move(t, from, to);
    if flags & WHITEOUT != 0 {
        t.insert(from.to_string(), Node::Chr);
    }
    Ok(())
}
async fn server_tree(b: &mut B) -> Tree {
    let mut out = Tree::new();
    let mut todo = vec![("".to_string(), 1u64)];
    while let Some((path, ino)) = todo.pop() {
        let mut cookie = String::new();
        loop {
            let r =
                b.c.read_dir(b.rq(ReadDirReq {
                    ctx: b.ctx(),
                    ino,
                    cookie: cookie.clone(),
                    limit: 500,
                    plus: true,
                }))
                .await
                .unwrap()
                .into_inner();
            for e in &r.entries {
                let a = e.attr.clone().unwrap();
                let p = format!("{path}/{}", e.name);
                cookie = e.name.clone();
                let n = match a.mode & 0o170_000 {
                    0o040_000 => {
                        todo.push((p.clone(), e.ino));
                        Node::Dir
                    }
                    0o020_000 => Node::Chr,
                    _ => Node::File(b.read_all(e.ino).await.unwrap_or_default()),
                };
                out.insert(p, n);
            }
            if r.eof || r.entries.is_empty() {
                break;
            }
        }
    }
    out
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let a: Vec<String> = std::env::args().collect();
    if a.len() < 3 {
        eprintln!("usage: bloom-rename2-model <url> <token-file>");
        std::process::exit(2);
    }
    let token = std::fs::read_to_string(&a[2])?.trim().to_string();
    let prefix = std::env::var("VOL").unwrap_or_else(|_| "r2".into());
    let seed: u64 = std::env::var("SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0x2E27_A9D1_55AA_0F13);
    let steps: usize = std::env::var("STEPS").ok().and_then(|s| s.parse().ok()).unwrap_or(300);
    let runs: usize = std::env::var("RUNS").ok().and_then(|s| s.parse().ok()).unwrap_or(4);
    let c = B {
        c: BloomFsClient::connect(a[1].clone()).await?,
        token,
        vol: String::new(),
        sess: String::new(),
    };
    if let Ok(pv) = std::env::var("PEEK") {
        // READ-ONLY look at a volume: tree of every session named in PEEK_SESS (default main,B), the stat of PEEK_PATH, diffs between them
        let sessions: Vec<String> = std::env::var("PEEK_SESS")
            .unwrap_or_else(|_| "main,B".into())
            .split(',')
            .map(String::from)
            .collect();
        let path = std::env::var("PEEK_PATH").unwrap_or_else(|_| "/up/shared/docs".into());
        for sn in &sessions {
            let mut x = B {
                c: c.c.clone(),
                token: c.token.clone(),
                vol: pv.clone(),
                sess: if sn == "main" { String::new() } else { sn.clone() },
            };
            let st = x.stat(&path).await;
            let t = server_tree(&mut x).await;
            let parent = path.rsplit_once('/').map_or("/".to_string(), |(d, _)| d.to_string());
            let ls = x.list(&parent).await;
            println!("== {sn}: list {parent} (name, DT kind) = {ls:?}");
            println!(
                "== {sn}: stat {path} = {st:?}\n   tree {} paths: {:?}",
                t.len(),
                t.keys().take(60).collect::<Vec<_>>()
            );
        }
        let mut x = B {
            c: c.c.clone(),
            token: c.token.clone(),
            vol: pv.clone(),
            sess: String::new(),
        };
        for (i, a) in sessions.iter().enumerate() {
            for b in sessions.iter().skip(i + 1) {
                println!("== diff {a}..{b}: {:?}", x.diff_paths(a, b).await);
            }
        }
        for cm in ["c1", "c2", "c3", "c4", "c5", "c6", "c7", "c8", "c9"] {
            println!("== diff {cm}..main: {:?}", x.diff_paths(cm, "main").await);
            println!("== diff {cm}..B: {:?}", x.diff_paths(cm, "B").await);
        }
        if let Ok(m) = std::env::var("PEEK_MERGE") {
            // WRITES (a merge) into the volume named in PEEK: only for throwaway volumes. SRC:DST
            let (src, dst) = m.split_once(':').unwrap_or(("B", ""));
            let r = x.merge_p(src, dst).await;
            println!(
                "== merge {src}->{dst}: {:?}",
                r.map(|r| (r.applied, r.fast_forwarded, r.conflicts.len(), r.xattr_changes))
            );
            for sn in &sessions {
                let mut y = B {
                    c: c.c.clone(),
                    token: c.token.clone(),
                    vol: pv.clone(),
                    sess: if sn == "main" { String::new() } else { sn.clone() },
                };
                let t = server_tree(&mut y).await;
                println!("== after merge {sn}: {:?}", t.keys().take(40).collect::<Vec<_>>());
            }
        }
        return Ok(());
    }
    let run_id = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let mut reports: Vec<Report> = vec![];
    macro_rules! scen { ($name:expr, $rep:ident, $b:ident, $body:block) => {{
        let vol = format!("{prefix}-{run_id}-{}", $name.to_string().replace('_', "-")); // volume ids: letters, digits and - only
        let mut $rep = Report { name: $name.to_string(), fails: vec![] };
        let mut $b = fresh(&c, &vol).await;
        $body
        reports.push($rep);
    }} }

    scen!("whiteout_basic", rep, b, {
        b.put("/f", b"data-of-f").await.unwrap();
        b.mkdirp("/d").await.unwrap();
        let ino_f = b.stat("/f").await.unwrap().4;
        rep.ok(b.mv2("/f", "/g", WHITEOUT).await.is_ok(), || {
            "WHITEOUT rename failed".into()
        });
        let g = b.stat("/g").await;
        let f = b.stat("/f").await;
        rep.ok(g.as_ref().is_ok_and(|g| g.4 == ino_f && g.0 == DT_REG), || {
            format!("the moved file lost its identity: {g:?} (was ino {ino_f})")
        });
        rep.ok(f.as_ref().is_ok_and(is_whiteout), || {
            format!("/f must be a char device 0:0 mode 0 nlink 1 (DT_CHR): {f:?}")
        });
        rep.ok(b.cat("/g").await.as_deref() == Ok(&b"data-of-f"[..]), || {
            "content of /g".into()
        });
        let l = b.list("/").await.unwrap();
        rep.ok(
            l.iter().any(|(n, k)| n == "f" && *k == DT_CHR) && l.iter().any(|(n, k)| n == "g" && *k == DT_REG),
            || format!("readdir: {l:?}"),
        );
        // the whiteout is an ordinary node: it can be unlinked, and the name is free afterwards
        rep.ok(
            b.rm("/f").await.is_ok() && b.stat("/f").await.err() == Some(ENOENT),
            || "unlinking the whiteout node failed".into(),
        );
    });
    scen!("whiteout_replace_noreplace", rep, b, {
        b.put("/a", b"A").await.unwrap();
        b.put("/b", b"B").await.unwrap();
        b.put("/c", b"C").await.unwrap();
        rep.ok(b.mv2("/a", "/b", WHITEOUT).await.is_ok(), || {
            "WHITEOUT over an existing file failed".into()
        });
        rep.ok(
            b.cat("/b").await.as_deref() == Ok(&b"A"[..]) && b.stat("/a").await.as_ref().is_ok_and(is_whiteout),
            || "replace + whiteout result".into(),
        );
        let before = server_tree(&mut b).await;
        let r = b.mv2("/c", "/b", WHITEOUT | NOREPLACE).await;
        rep.ok(r == Err(EEXIST), || {
            format!("WHITEOUT|NOREPLACE onto an existing name must be EEXIST, got {r:?}")
        });
        rep.ok(server_tree(&mut b).await == before, || {
            "a refused WHITEOUT|NOREPLACE changed the tree (a whiteout must not appear)".into()
        });
        rep.ok(
            b.mv2("/c", "/n", WHITEOUT | NOREPLACE).await.is_ok()
                && b.stat("/c").await.as_ref().is_ok_and(is_whiteout)
                && b.cat("/n").await.as_deref() == Ok(&b"C"[..]),
            || "WHITEOUT|NOREPLACE to a free name".into(),
        );
    });
    scen!("whiteout_directory", rep, b, {
        b.mkdirp("/p1/sub").await.unwrap();
        b.mkdirp("/p2").await.unwrap();
        b.put("/p1/sub/x", b"x").await.unwrap();
        let ino_sub = b.stat("/p1/sub").await.unwrap().4;
        rep.ok(b.mv2("/p1/sub", "/p2/moved", WHITEOUT).await.is_ok(), || {
            "directory WHITEOUT across parents failed".into()
        });
        let m = b.stat("/p2/moved").await;
        let w = b.stat("/p1/sub").await;
        rep.ok(
            m.as_ref().is_ok_and(|m| m.4 == ino_sub && m.0 == DT_DIR) && w.as_ref().is_ok_and(is_whiteout),
            || format!("dir moved {m:?}, whiteout {w:?}"),
        );
        rep.ok(b.cat("/p2/moved/x").await.as_deref() == Ok(&b"x"[..]), || {
            "the moved directory lost its content".into()
        });
    });
    scen!("whiteout_noops_and_flags", rep, b, {
        b.put("/f", b"1").await.unwrap();
        b.ln("/f", "/h").await.unwrap();
        let before = server_tree(&mut b).await;
        rep.ok(
            b.mv2("/f", "/f", WHITEOUT).await.is_ok() && server_tree(&mut b).await == before,
            || "rename onto itself with WHITEOUT must change nothing".into(),
        );
        rep.ok(
            b.mv2("/f", "/h", WHITEOUT).await.is_ok() && server_tree(&mut b).await == before,
            || "rename between two names of one inode with WHITEOUT must change nothing (no whiteout)".into(),
        );
        for (fl, want) in [
            (EXCHANGE | WHITEOUT, EINVAL),
            (EXCHANGE | NOREPLACE, EINVAL),
            (8, EINVAL),
            (16 | WHITEOUT, EINVAL),
            (EXCHANGE | NOREPLACE | WHITEOUT, EINVAL),
        ] {
            let r = b.mv2("/f", "/zz", fl).await;
            rep.ok(r == Err(want), || format!("flags {fl}: want {want}, got {r:?}"));
        }
        rep.ok(server_tree(&mut b).await == before, || {
            "refused flag combinations changed the tree".into()
        });
        let r = b.mv2("/missing", "/q", WHITEOUT).await;
        rep.ok(r == Err(ENOENT), || format!("whiteout of a missing name: {r:?}"));
    });
    scen!("exchange_files_and_dirs", rep, b, {
        b.put("/a", b"AAAA").await.unwrap();
        b.put("/b", b"bb").await.unwrap();
        b.mkdirp("/d1/in").await.unwrap();
        b.mkdirp("/d2").await.unwrap();
        b.put("/d1/in/x", b"X").await.unwrap();
        b.put("/d2/y", b"Y").await.unwrap();
        let (ia, ib) = (b.stat("/a").await.unwrap().4, b.stat("/b").await.unwrap().4);
        rep.ok(b.mv2("/a", "/b", EXCHANGE).await.is_ok(), || {
            "EXCHANGE of two files failed".into()
        });
        rep.ok(
            b.stat("/a").await.unwrap().4 == ib
                && b.stat("/b").await.unwrap().4 == ia
                && b.cat("/a").await.as_deref() == Ok(&b"bb"[..])
                && b.cat("/b").await.as_deref() == Ok(&b"AAAA"[..]),
            || "file exchange: identity or content did not follow the inodes".into(),
        );
        // file against directory, different parents
        let (ifile, idir) = (b.stat("/b").await.unwrap().4, b.stat("/d1/in").await.unwrap().4);
        rep.ok(b.mv2("/b", "/d1/in", EXCHANGE).await.is_ok(), || {
            "EXCHANGE file against directory failed".into()
        });
        let (s1, s2) = (b.stat("/b").await, b.stat("/d1/in").await);
        rep.ok(
            s1.as_ref().is_ok_and(|s| s.4 == idir && s.0 == DT_DIR)
                && s2.as_ref().is_ok_and(|s| s.4 == ifile && s.0 == DT_REG),
            || format!("file/dir exchange: {s1:?} {s2:?}"),
        );
        rep.ok(
            b.cat("/b/x").await.as_deref() == Ok(&b"X"[..]) && b.cat("/d1/in").await.as_deref() == Ok(&b"AAAA"[..]),
            || "contents after the file/dir exchange".into(),
        );
        // dir against dir, different parents
        let (i1, i2) = (b.stat("/d1").await.unwrap().4, b.stat("/d2").await.unwrap().4);
        rep.ok(
            b.mv2("/d1", "/d2", EXCHANGE).await.is_ok()
                && b.stat("/d1").await.unwrap().4 == i2
                && b.stat("/d2").await.unwrap().4 == i1
                && b.cat("/d2/in").await.as_deref() == Ok(&b"AAAA"[..])
                && b.cat("/d1/y").await.as_deref() == Ok(&b"Y"[..]),
            || "dir/dir exchange".into(),
        );
    });
    scen!("exchange_refusals_and_noops", rep, b, {
        b.put("/a", b"A").await.unwrap();
        b.ln("/a", "/a2").await.unwrap();
        b.mkdirp("/d/x").await.unwrap();
        let before = server_tree(&mut b).await;
        let r = b.mv2("/a", "/missing", EXCHANGE).await;
        rep.ok(r == Err(ENOENT), || format!("exchange with a missing target: {r:?}"));
        let r = b.mv2("/missing", "/a", EXCHANGE).await;
        rep.ok(r == Err(ENOENT), || format!("exchange with a missing source: {r:?}"));
        rep.ok(b.mv2("/a", "/a2", EXCHANGE).await.is_ok(), || {
            "exchange of two names of one inode must succeed".into()
        });
        rep.ok(b.mv2("/a", "/a", EXCHANGE).await.is_ok(), || {
            "exchange of an entry with itself must succeed".into()
        });
        rep.ok(server_tree(&mut b).await == before, || {
            "no-op exchanges changed the tree".into()
        });
        let r = b.mv2("/d", "/d/x", EXCHANGE).await;
        rep.ok(r == Err(EINVAL), || {
            format!("a directory against its own child must be EINVAL: {r:?}")
        });
        rep.ok(server_tree(&mut b).await == before, || {
            "refused loop exchange changed the tree".into()
        });
    });
    scen!("exchange_with_whiteout", rep, b, {
        b.put("/f", b"F").await.unwrap();
        b.put("/g", b"G").await.unwrap();
        rep.ok(b.mv2("/f", "/h", WHITEOUT).await.is_ok(), || "setup whiteout".into());
        rep.ok(b.mv2("/f", "/g", EXCHANGE).await.is_ok(), || {
            "exchange whiteout node against a file".into()
        });
        rep.ok(
            b.stat("/g").await.as_ref().is_ok_and(is_whiteout) && b.cat("/f").await.as_deref() == Ok(&b"G"[..]),
            || "whiteout node and file did not swap".into(),
        );
    });
    scen!("branches_diff_merge", rep, b, {
        b.put("/keep", b"K").await.unwrap();
        b.put("/a", b"AAA").await.unwrap();
        b.put("/b", b"BBB").await.unwrap();
        b.mkdirp("/dd").await.unwrap();
        b.put("/dd/z", b"Z").await.unwrap();
        b.commit("main").await.unwrap();
        b.fork("main", "w").await.unwrap();
        let mut w = b.with("w");
        w.mv2("/a", "/moved", WHITEOUT).await.unwrap();
        w.mv2("/b", "/dd/z", EXCHANGE).await.unwrap();
        let paths = b.diff_paths("main", "w").await;
        rep.ok(
            paths.iter().any(|p| p == "/a") && paths.iter().any(|p| p == "/moved"),
            || format!("diff main..w must list the whiteout path /a and /moved: {paths:?}"),
        );
        let tw = server_tree(&mut w).await;
        let r = b.merge_p("w", "").await;
        match r {
            Ok(r) => rep.ok(r.applied, || {
                format!("merge of a whiteout/exchange branch refused: {:?}", r.conflicts)
            }),
            Err(e) => rep.ok(false, || format!("merge error {e}")),
        }
        let tm = server_tree(&mut b).await;
        rep.ok(tm == tw, || {
            format!("main after the merge differs from the branch tree\nmain {tm:?}\nbranch {tw:?}")
        });
        rep.ok(b.stat("/a").await.as_ref().is_ok_and(is_whiteout), || {
            "the merged tree must carry the whiteout node at /a".into()
        });
        // a second fork/merge where both sides move the same entry differently is a conflict, not corruption
        b.fork("main", "x").await.unwrap();
        b.fork("main", "y").await.unwrap();
        let (mut x, mut y) = (b.with("x"), b.with("y"));
        x.mv2("/moved", "/mx", 0).await.unwrap();
        y.mv2("/moved", "/my", 0).await.unwrap();
        b.merge_p("x", "").await.ok();
        let r2 = b.merge_p("y", "").await;
        rep.ok(r2.as_ref().is_ok_and(|r| !r.applied), || {
            format!("rename vs rename onto different names must not merge: {r2:?}")
        });
    });
    // the overlayfs workdir pattern: a whiteout is made in the workdir, then renamed (or exchanged, when the target is a directory) into the upper; the displaced directory is removed from the workdir
    // variant 0: the target is untouched on main (fast-forward); 1: main made an unrelated change (3-way merge); 2: main did the identical overlay operation (both sides equal); 3: target is a file, plain rename-over
    for var in 0..4u32 {
        scen!(format!("overlay_workdir_{var}"), rep, b, {
            b.mkdirp("/up/shared").await.unwrap();
            b.mkdirp("/wk/work").await.unwrap();
            if var == 3 {
                b.put("/up/shared/docs", b"file").await.unwrap();
            } else {
                b.mkdirp("/up/shared/docs").await.unwrap();
                b.put("/up/shared/docs/in", b"x").await.unwrap();
            }
            b.put("/up/keep", b"K").await.unwrap();
            b.put("/wk/work/seed", b"s").await.unwrap();
            b.commit("main").await.unwrap();
            b.fork("main", "B").await.unwrap();
            let mut w = b.with("B");
            let overlay_op = |x: B| async move {
                let mut x = x;
                x.put("/wk/work/t", b"tmp").await.unwrap();
                x.mv2("/wk/work/t", "/wk/work/#5", WHITEOUT).await.unwrap(); // leaves a whiteout node at t; #5 is the plain moved file
                x.mv2("/wk/work/t", "/wk/work/w5", 0).await.unwrap(); // the whiteout node under its workdir name
                let r = if var == 3 {
                    x.mv2("/wk/work/w5", "/up/shared/docs", 0).await
                } else {
                    x.mv2("/wk/work/w5", "/up/shared/docs", EXCHANGE).await
                };
                if r.is_err() {
                    return r;
                }
                if var != 3 {
                    x.rm("/wk/work/w5/in").await.ok();
                    let r = x.rmdir("/wk/work/w5").await;
                    if r.is_err() {
                        return r;
                    }
                }
                x.rm("/wk/work/#5").await.ok();
                Ok(())
            };
            let rw = overlay_op(w.clone()).await;
            rep.ok(rw.is_ok(), || format!("overlay workdir sequence on B failed: {rw:?}"));
            if var == 1 {
                b.put("/other", b"o").await.unwrap();
            }
            if var == 2 {
                let rm = overlay_op(b.clone()).await;
                rep.ok(rm.is_ok(), || {
                    format!("overlay workdir sequence on main failed: {rm:?}")
                });
            }
            let st_b = w.stat("/up/shared/docs").await;
            rep.ok(st_b.as_ref().is_ok_and(is_whiteout), || {
                format!("B must hold the whiteout at /up/shared/docs: {st_b:?}")
            });
            let tw = server_tree(&mut w).await;
            let r = b.merge_p("B", "").await;
            match &r {
                Ok(r) => rep.ok(r.applied, || format!("merge B->main refused: {:?}", r.conflicts)),
                Err(e) => rep.ok(false, || format!("merge error {e}")),
            }
            let st_m = b.stat("/up/shared/docs").await;
            rep.ok(st_m.as_ref().is_ok_and(is_whiteout), || {
                format!("main lost the whiteout at /up/shared/docs after the merge: {st_m:?}")
            });
            let tm = server_tree(&mut b).await;
            if var != 1 {
                rep.ok(tm == tw, || {
                    format!("main after the merge differs from B\nmain {tm:?}\nB {tw:?}")
                });
            }
            // and back: main -> B changes nothing, a second round trip keeps it
            b.fork("main", "C").await.unwrap();
            let mut c = b.with("C");
            c.put("/c-only", b"c").await.unwrap();
            let r2 = b.merge_p("C", "").await;
            rep.ok(r2.as_ref().is_ok_and(|r| r.applied), || {
                format!("second merge failed {r2:?}")
            });
            let st_m2 = b.stat("/up/shared/docs").await;
            rep.ok(st_m2.as_ref().is_ok_and(is_whiteout), || {
                format!("whiteout lost after the second round trip: {st_m2:?}")
            });
        });
    }
    // same pattern, but the whiteout node (and the directory it displaces) ALREADY exist in the base commit, and main and B apply the SAME exchange (same inodes on both sides); then B-only with main changed
    for var in 0..3u32 {
        scen!(format!("overlay_shared_base_{var}"), rep, b, {
            b.mkdirp("/up/shared/docs").await.unwrap();
            b.put("/up/shared/docs/in", b"x").await.unwrap();
            b.mkdirp("/wk/work").await.unwrap();
            b.put("/wk/work/seed", b"s").await.unwrap();
            b.put("/up/keep", b"K").await.unwrap();
            b.put("/wk/work/t", b"tmp").await.unwrap();
            b.mv2("/wk/work/t", "/wk/work/x", WHITEOUT).await.unwrap();
            b.mv2("/wk/work/t", "/wk/work/#5", 0).await.unwrap(); // the whiteout node left at t moves to /wk/work/#5 (x stays a plain file)
            b.commit("main").await.unwrap();
            b.fork("main", "B").await.unwrap();
            let mut w = b.with("B");
            let op = |x: B| async move {
                let mut x = x;
                let r = x.mv2("/wk/work/#5", "/up/shared/docs", EXCHANGE).await;
                if r.is_err() {
                    return r;
                }
                x.rm("/wk/work/#5/in").await.ok();
                x.rmdir("/wk/work/#5").await
            };
            let rw = op(w.clone()).await;
            rep.ok(rw.is_ok(), || format!("exchange on B failed: {rw:?}"));
            if var == 0 {
                let rm = op(b.clone()).await;
                rep.ok(rm.is_ok(), || format!("exchange on main failed: {rm:?}"));
            }
            if var == 2 {
                b.put("/other", b"o").await.unwrap();
            }
            let tw = server_tree(&mut w).await;
            let r = b.merge_p("B", "").await;
            match &r {
                Ok(r) => rep.ok(r.applied, || format!("merge B->main refused: {:?}", r.conflicts)),
                Err(e) => rep.ok(false, || format!("merge error {e}")),
            }
            let st_m = b.stat("/up/shared/docs").await;
            rep.ok(st_m.as_ref().is_ok_and(is_whiteout), || {
                format!("main lost the whiteout at /up/shared/docs after the merge: {st_m:?}")
            });
            let tm = server_tree(&mut b).await;
            if var != 2 {
                rep.ok(tm == tw, || {
                    format!("main after the merge differs from B\nmain {tm:?}\nB {tw:?}")
                });
            }
        });
    }
    // overlayfs keeps ONE cached whiteout node in the workdir and HARDLINKS it for every whiteout it needs (link #1 -> #N, rename #N into the upper, exchange when the target is a directory)
    for var in 0..4u32 {
        scen!(format!("overlay_hardlink_{var}"), rep, b, {
            b.mkdirp("/up/shared/docs").await.unwrap();
            b.put("/up/shared/docs/in", b"x").await.unwrap();
            b.mkdirp("/up/other").await.unwrap();
            b.put("/up/other/f", b"f").await.unwrap();
            b.mkdirp("/wk/work").await.unwrap();
            b.put("/up/keep", b"K").await.unwrap();
            b.put("/wk/work/t", b"tmp").await.unwrap();
            b.mv2("/wk/work/t", "/wk/work/x", WHITEOUT).await.unwrap();
            b.rm("/wk/work/x").await.unwrap();
            b.mv2("/wk/work/t", "/wk/work/#1", 0).await.unwrap(); // the cached whiteout node #1
            b.commit("main").await.unwrap();
            b.fork("main", "B").await.unwrap();
            let mut w = b.with("B");
            let op = |x: B, tgt: &'static str, tmpn: &'static str| async move {
                let mut x = x;
                if let Err(e) = x.ln("/wk/work/#1", tmpn).await {
                    return Err(e);
                }
                let r = x.mv2(tmpn, tgt, EXCHANGE).await;
                if r.is_err() {
                    return r;
                }
                x.rm(&format!("{tmpn}/in")).await.ok();
                x.rm(&format!("{tmpn}/f")).await.ok();
                x.rmdir(tmpn).await
            };
            let rw = op(w.clone(), "/up/shared/docs", "/wk/work/#5").await;
            rep.ok(rw.is_ok(), || format!("link+exchange on B failed: {rw:?}"));
            if var == 0 || var == 3 {
                let rm = op(b.clone(), "/up/shared/docs", "/wk/work/#5").await;
                rep.ok(rm.is_ok(), || format!("link+exchange on main failed: {rm:?}"));
            }
            if var == 2 {
                let rm = op(b.clone(), "/up/other", "/wk/work/#6").await;
                rep.ok(rm.is_ok(), || format!("main whiteouts another dir failed: {rm:?}"));
            }
            if var == 3 {
                let rm = op(w.clone(), "/up/other", "/wk/work/#6").await;
                rep.ok(rm.is_ok(), || format!("B whiteouts another dir failed: {rm:?}"));
            }
            let tw = server_tree(&mut w).await;
            let r = b.merge_p("B", "").await;
            match &r {
                Ok(r) => rep.ok(r.applied, || format!("merge B->main refused: {:?}", r.conflicts)),
                Err(e) => rep.ok(false, || format!("merge error {e}")),
            }
            let st_m = b.stat("/up/shared/docs").await;
            rep.ok(st_m.as_ref().is_ok_and(is_wh_any), || {
                format!("main lost the whiteout at /up/shared/docs after the merge: {st_m:?}")
            });
            let st_c = b.stat("/wk/work/#1").await;
            rep.ok(st_c.is_ok(), || format!("the cached whiteout #1 vanished: {st_c:?}"));
            let tm = server_tree(&mut b).await;
            if var != 2 && var != 3 {
                rep.ok(tm == tw, || {
                    format!("main after the merge differs from B\nmain {tm:?}\nB {tw:?}")
                });
            }
        });
    }
    // regression test for a merge bug: the whiteout is ALREADY hardlinked (workdir #1 + the upper name) in the base commit; the next mount cleans the workdir on main AND on B (the same name
    // removed on both sides: the 3-way link count 2 - 1 - 1 reached 0 and the merge deleted an inode the upper still names). var 1: only B cleans; var 2: B cleans, main changed another file
    for var in 0..3u32 {
        scen!(format!("overlay_cleaned_both_{var}"), rep, b, {
            b.mkdirp("/up/shared/docs").await.unwrap();
            b.put("/up/shared/docs/in", b"x").await.unwrap();
            b.mkdirp("/wk/work").await.unwrap();
            b.put("/up/keep", b"K").await.unwrap();
            b.put("/wk/work/t", b"tmp").await.unwrap();
            b.mv2("/wk/work/t", "/wk/work/x", WHITEOUT).await.unwrap();
            b.rm("/wk/work/x").await.unwrap();
            b.mv2("/wk/work/t", "/wk/work/#1", 0).await.unwrap();
            b.ln("/wk/work/#1", "/wk/work/#5").await.unwrap();
            b.mv2("/wk/work/#5", "/up/shared/docs", EXCHANGE).await.unwrap();
            b.rm("/wk/work/#5/in").await.unwrap();
            b.rmdir("/wk/work/#5").await.unwrap();
            let st0 = b.stat("/up/shared/docs").await;
            rep.ok(st0.as_ref().is_ok_and(|s| is_wh_any(s) && s.3 == 2), || {
                format!("base whiteout must have nlink 2: {st0:?}")
            });
            b.commit("main").await.unwrap();
            b.fork("main", "B").await.unwrap();
            let mut w = b.with("B");
            w.rm("/wk/work/#1").await.unwrap();
            if var == 0 {
                b.rm("/wk/work/#1").await.unwrap();
            }
            if var == 2 {
                b.put("/other-main", b"m").await.unwrap();
            }
            let r = b.merge_p("B", "").await;
            match &r {
                Ok(r) => rep.ok(r.applied, || format!("merge B->main refused: {:?}", r.conflicts)),
                Err(e) => rep.ok(false, || format!("merge error {e}")),
            }
            let st = b.stat("/up/shared/docs").await;
            rep.ok(
                st.as_ref().is_ok_and(|s| is_wh_any(s) && (var == 2 || s.3 == 1)),
                || format!("main lost (or miscounted) the whiteout at /up/shared/docs after the merge: {st:?}"),
            );
            let gone = b.stat("/wk/work/#1").await;
            rep.ok(gone == Err(ENOENT), || {
                format!("the cleaned workdir name must be gone on main: {gone:?}")
            });
            let tb = server_tree(&mut w).await;
            let tm = server_tree(&mut b).await;
            if var != 2 {
                rep.ok(tm == tb, || {
                    format!("main after the merge differs from B\nmain {tm:?}\nB {tb:?}")
                });
            }
        });
    }
    for run in 0..runs {
        scen!(format!("random-{run}"), rep, b, {
            let mut rng = Rng(seed.wrapping_add(run as u64 * 0x9E37_79B9));
            let mut tree = Tree::new();
            let mut cnt = 0u32;
            for step in 0..steps {
                let keys: Vec<String> = tree.keys().cloned().collect();
                let pick = |rng: &mut Rng| -> String {
                    if keys.is_empty() || rng.below(6) == 0 {
                        format!("/n{}", rng.below(12))
                    } else {
                        keys[rng.below(keys.len())].clone()
                    }
                };
                let dirs: Vec<String> = std::iter::once("".to_string())
                    .chain(tree.iter().filter(|(_, v)| **v == Node::Dir).map(|(k, _)| k.clone()))
                    .collect();
                let op = rng.below(10);
                let what: String;
                if op < 2 {
                    // create a file
                    let d = dirs[rng.below(dirs.len())].clone();
                    cnt += 1;
                    let p = format!("{d}/f{cnt}");
                    let data = format!("data-{cnt}").into_bytes();
                    if b.put(&p, &data).await.is_ok() {
                        tree.insert(p.clone(), Node::File(data));
                    }
                    what = format!("create {p}");
                } else if op < 3 {
                    // mkdir
                    let d = dirs[rng.below(dirs.len())].clone();
                    cnt += 1;
                    let p = format!("{d}/d{cnt}");
                    if b.mkdirp(&p).await.is_ok() {
                        tree.insert(p.clone(), Node::Dir);
                    }
                    what = format!("mkdir {p}");
                } else if op < 4 {
                    // unlink a file / whiteout node
                    let p = pick(&mut rng);
                    let isf = matches!(tree.get(&p), Some(Node::File(_) | Node::Chr));
                    let r = b.rm(&p).await;
                    if isf {
                        if r.is_ok() {
                            tree.remove(&p);
                        } else {
                            rep.ok(false, || format!("step {step}: unlink {p} failed {r:?}"));
                        }
                    }
                    what = format!("unlink {p}");
                } else {
                    // rename with random flags
                    let from = pick(&mut rng);
                    let to = if rng.below(3) == 0 {
                        pick(&mut rng)
                    } else {
                        let d = dirs[rng.below(dirs.len())].clone();
                        cnt += 1;
                        format!("{d}/r{cnt}")
                    };
                    let flags = [0u32, 0, 1, 2, 2, 4, 4, 5][rng.below(8)] | if rng.below(40) == 0 { 8 } else { 0 };
                    // deeper ancestor loops are the kernel VFS's job (documented at `exchange` in server/core/src/fsops.rs); only the direct ones are the server's, so do not generate the others
                    let (sd, dd) = (
                        matches!(tree.get(&from), Some(Node::Dir)),
                        matches!(tree.get(&to), Some(Node::Dir)),
                    );
                    let deep = (sd && is_under(&parent_of(&to), &from) && parent_of(&to) != from)
                        || (flags & EXCHANGE != 0 && dd && is_under(&parent_of(&from), &to) && parent_of(&from) != to);
                    if deep {
                        continue;
                    }
                    let want = ref_rename(&mut tree.clone(), &from, &to, flags);
                    let got = b.mv2(&from, &to, flags).await;
                    // a refusal for a reason the reference does not model (name or parent state) must not be an unexpected success
                    match (&want, &got) {
                        (Ok(()), Ok(())) => {
                            let _ = ref_rename(&mut tree, &from, &to, flags);
                        }
                        (Err(w), Err(g)) if w == g => {}
                        (Err(_), Err(_)) => {} // another errno for the same refusal (ENOTDIR vs ENOENT order): accepted
                        _ => rep.ok(false, || {
                            format!(
                                "step {step}: rename {from} -> {to} flags {flags}: reference {want:?}, server {got:?}"
                            )
                        }),
                    }
                    what = format!("rename {from} -> {to} flags {flags}");
                }
                let st = server_tree(&mut b).await;
                if st != tree {
                    rep.ok(false, || format!("step {step} after {what}: server tree differs from the reference\nserver {:?}\nref    {:?}", st.keys().collect::<Vec<_>>(), tree.keys().collect::<Vec<_>>()));
                    break;
                }
            }
        });
    }
    let mut failed = 0;
    for r in &reports {
        if r.fails.is_empty() {
            println!("PASS {}", r.name);
        } else {
            failed += 1;
            println!("FAIL {}", r.name);
            for f in r.fails.iter().take(6) {
                println!("    {f}");
            }
        }
    }
    println!("{} scenarios, {} failed", reports.len(), failed);
    if failed > 0 {
        std::process::exit(1);
    }
    Ok(())
}
