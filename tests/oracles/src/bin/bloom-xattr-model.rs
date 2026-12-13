//! ORACLE for extended attributes (what an overlayfs upper directory needs), directed scenarios against a server you own (plaintext, BLOOMD_XATTR=1; OFF=1 for the gate check against a server without it).
//! Scenarios: limits_errnos (namespaces, errnos, name/value/count/total limits, whiteout/device/symlink nodes), flags_probe_list (CREATE/REPLACE, size probe/ERANGE, sorted list), identity_links_rename
//! (links, unlink, rename-over, exchange, whiteout), copyup_fork_commit_diff (show-through, tombstone, diff kind XATTR), diff_kinds, merge_rules (per-key three-way, conflict texts; with a 3rd arg every case also runs
//! on the OPTIMISTIC server, one started with BLOOMD_MERGE_OPTIMISTIC=1, and the outcomes must be identical), merge_xattr_touch_set (a writer on an xattr key during the merge).
//! usage: bloom-xattr-model <urlA locked> <token-file> [urlB optimistic]     env: VOL (prefix, xo), ONLY=limits,flags,identity,fork,diff,merge,race, OFF=1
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

/// Path-based handle on one session (branch) of one volume.
#[derive(Clone)]
struct B {
    c: BloomFsClient<Channel>,
    token: String,
    vol: String,
    sess: String,
    uid: u32,
}
// Each oracle binary carries its own copy of the shared client helpers, so this one does not use all of them.
#[allow(dead_code)]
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
                uid: self.uid,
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
                    let a = e.attr.unwrap();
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
        let r = self
            .c
            .diff(self.rq(DiffReq {
                ctx: self.ctx(),
                ref_a: a.into(),
                ref_b: b.into(),
                limit: 0,
                cursor: String::new(),
            }))
            .await
            .unwrap()
            .into_inner();
        r.changes.iter().map(|c| c.path.clone()).collect()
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

    // ---- xattr helpers (ino based; failures come back as the errno)
    async fn setx(&mut self, ino: u64, name: &str, val: &[u8], flags: u32) -> R<()> {
        self.c
            .set_xattr(self.rq(XattrReq {
                ctx: self.ctx(),
                ino,
                name: name.into(),
                value: val.to_vec(),
                flags,
                size: 0,
            }))
            .await
            .map(|_| ())
            .map_err(|e| en(&e))
    }
    /// (value, value_len)
    async fn getx(&mut self, ino: u64, name: &str, size: u32) -> R<(Vec<u8>, u32)> {
        self.c
            .get_xattr(self.rq(XattrReq {
                ctx: self.ctx(),
                ino,
                name: name.into(),
                value: vec![],
                flags: 0,
                size,
            }))
            .await
            .map(|r| {
                let r = r.into_inner();
                (r.value, r.value_len)
            })
            .map_err(|e| en(&e))
    }
    /// (names, total_bytes)
    async fn listx(&mut self, ino: u64) -> R<(Vec<String>, u32)> {
        self.c
            .list_xattr(self.rq(GetAttrReq { ctx: self.ctx(), ino }))
            .await
            .map(|r| {
                let r = r.into_inner();
                (r.names, r.total_bytes)
            })
            .map_err(|e| en(&e))
    }
    async fn rmx(&mut self, ino: u64, name: &str) -> R<()> {
        self.c
            .remove_xattr(self.rq(XattrReq {
                ctx: self.ctx(),
                ino,
                name: name.into(),
                value: vec![],
                flags: 0,
                size: 0,
            }))
            .await
            .map(|_| ())
            .map_err(|e| en(&e))
    }
    /// The effective xattr map of an inode, read through List + Get (also checks List is sorted and total_bytes is the sum of len+1).
    async fn xmap(&mut self, ino: u64) -> R<BTreeMap<String, Vec<u8>>> {
        let (names, total) = self.listx(ino).await?;
        let mut sorted = names.clone();
        sorted.sort();
        assert_eq!(names, sorted, "ListXattr must be sorted");
        assert_eq!(
            total as usize,
            names.iter().map(|n| n.len() + 1).sum::<usize>(),
            "ListXattr.total_bytes"
        );
        let mut out = BTreeMap::new();
        for n in names {
            let (v, l) = self.getx(ino, &n, 1 << 20).await?;
            assert_eq!(v.len(), l as usize, "GetXattr.value_len");
            out.insert(n, v);
        }
        Ok(out)
    }
    async fn xpath(&mut self, path: &str) -> R<BTreeMap<String, Vec<u8>>> {
        let i = self.resolve(path).await?;
        self.xmap(i).await
    }
    /// tree() plus the xattrs of every file and directory: path -> "<tree line> x=[name=hash,..]".
    async fn dump(&mut self) -> BTreeMap<String, String> {
        let mut t = self.tree().await;
        let paths: Vec<String> = t
            .iter()
            .filter(|(_, v)| v.starts_with("d ") || v.starts_with("f "))
            .map(|(p, _)| p.clone())
            .collect();
        for p in paths {
            let m = match self.xpath(&p).await {
                Ok(m) => m,
                Err(95) => BTreeMap::new(),
                Err(e) => panic!("xmap of {p}: errno {e}"),
            };
            if !m.is_empty() {
                let s = m
                    .iter()
                    .map(|(k, v)| format!("{k}={:x}", fnv(v)))
                    .collect::<Vec<_>>()
                    .join(",");
                t.get_mut(&p).unwrap().push_str(&format!(" x=[{s}]"));
            }
        }
        t
    }
    async fn diff_full(&mut self, a: &str, b: &str) -> Vec<Change> {
        self.c
            .diff(self.rq(DiffReq {
                ctx: self.ctx(),
                ref_a: a.into(),
                ref_b: b.into(),
                limit: 0,
                cursor: String::new(),
            }))
            .await
            .unwrap()
            .into_inner()
            .changes
    }
    async fn mknod_chr(&mut self, path: &str) -> R<u64> {
        let (d, n) = self.split(path).await?;
        self.c
            .mknod(self.rq(MknodReq {
                ctx: self.ctx(),
                parent: d,
                name: n,
                mode: 0o020_000 | 0o600,
                rdev: 5,
            }))
            .await
            .map(|r| r.into_inner().ino)
            .map_err(|e| en(&e))
    }
}

const ENOENT: i32 = 2;
const EPERM: i32 = 1;
const EINVAL: i32 = 22;
const EEXIST: i32 = 17;
const ERANGE: i32 = 34;
const E2BIG: i32 = 7;
const ENOSPC: i32 = 28;
const ENODATA: i32 = 61;
const ENOTSUP: i32 = 95;
const CREATE: u32 = 1;
const REPLACE: u32 = 2;
const KIND_MODIFIED: i32 = 1;
const KIND_DELETED: i32 = 2;
const KIND_XATTR: i32 = 4;
const KIND_ADDED: i32 = 0;

struct Report {
    name: String,
    fails: Vec<String>,
}
impl Report {
    fn new(n: &str) -> Report {
        Report {
            name: n.to_string(),
            fails: vec![],
        }
    }
    fn ok(&mut self, cond: bool, what: impl FnOnce() -> String) {
        if !cond {
            self.fails.push(what());
        }
    }
}
macro_rules! eq {
    ($r:ident, $got:expr, $want:expr, $what:expr) => {{
        let g = $got;
        let w = $want;
        $r.ok(g == w, || format!("{}: got {:?}, want {:?}", $what, g, w));
    }};
}
fn fresh(c: &B, vol: &str) -> B {
    B {
        vol: vol.to_string(),
        sess: String::new(),
        uid: 0,
        ..c.clone()
    }
}
fn v(s: &[u8]) -> Vec<u8> {
    s.to_vec()
}

// ---------------------------------------------------------------- directed: namespaces, errnos, limits
async fn s_limits(c: &B, vol: &str) -> Report {
    let mut r = Report::new("limits_errnos");
    let mut b = fresh(c, vol);
    let f = b.put("/f", b"x").await.unwrap();
    let d = b.mkdirp("/d").await.unwrap();
    b.symlink("/l", "f").await.unwrap();
    let l = b.resolve("/l").await.unwrap();
    let dev = b.mknod_chr("/dev").await.unwrap();
    b.put("/w", b"w").await.unwrap();
    b.mv2("/w", "/w2", 4).await.unwrap();
    let wo = b.resolve("/w").await.unwrap(); // /w is now a whiteout node
    // namespaces
    eq!(r, b.setx(f, "user.a", b"1", 0).await, Ok(()), "user.* on a file");
    eq!(r, b.setx(d, "user.a", b"1", 0).await, Ok(()), "user.* on a directory");
    eq!(r, b.setx(l, "user.a", b"1", 0).await, Err(EPERM), "user.* on a symlink");
    eq!(
        r,
        b.setx(dev, "user.a", b"1", 0).await,
        Err(EPERM),
        "user.* on a device"
    );
    eq!(
        r,
        b.setx(wo, "user.a", b"1", 0).await,
        Err(EPERM),
        "user.* on a whiteout node"
    );
    eq!(
        r,
        b.setx(wo, "trusted.overlay.opaque", b"y", 0).await,
        Ok(()),
        "trusted.* on a whiteout node"
    );
    eq!(
        r,
        b.setx(d, "trusted.overlay.opaque", b"y", 0).await,
        Ok(()),
        "trusted.* as uid 0"
    );
    b.uid = 1000;
    eq!(
        r,
        b.setx(f, "trusted.t", b"1", 0).await,
        Err(EPERM),
        "trusted.* as uid 1000"
    );
    eq!(
        r,
        b.getx(d, "trusted.overlay.opaque", 0).await.map(|x| x.1),
        Err(ENODATA),
        "get trusted.* as uid 1000 (ENODATA, like Linux)"
    );
    eq!(
        r,
        b.listx(d).await.map(|x| x.0.iter().any(|n| n.starts_with("trusted."))),
        Ok(false),
        "list hides trusted.* from uid 1000"
    );
    eq!(
        r,
        b.rmx(d, "trusted.overlay.opaque").await,
        Err(EPERM),
        "remove trusted.* as uid 1000"
    );
    b.uid = 0;
    for n in ["security.selinux", "system.posix_acl_access", "foo", "os2.x"] {
        eq!(
            r,
            b.setx(f, n, b"1", 0).await,
            Err(ENOTSUP),
            format!("namespace of {n}")
        );
    }
    eq!(r, b.setx(f, "", b"1", 0).await, Err(EINVAL), "empty name");
    eq!(
        r,
        b.setx(f, &format!("user.{}", "a".repeat(250)), b"1", 0).await,
        Ok(()),
        "name of 255 bytes"
    );
    eq!(
        r,
        b.setx(f, &format!("user.{}", "a".repeat(251)), b"1", 0).await,
        Err(ERANGE),
        "name of 256 bytes"
    );
    eq!(
        r,
        b.setx(999_999_999, "user.a", b"1", 0).await,
        Err(ENOENT),
        "missing inode (set)"
    );
    eq!(
        r,
        b.getx(999_999_999, "user.a", 0).await.map(|x| x.1),
        Err(ENOENT),
        "missing inode (get)"
    );
    eq!(
        r,
        b.listx(999_999_999).await.map(|x| x.1),
        Err(ENOENT),
        "missing inode (list)"
    );
    eq!(
        r,
        b.getx(f, "user.absent", 0).await.map(|x| x.1),
        Err(ENODATA),
        "get absent"
    );
    eq!(r, b.rmx(f, "user.absent").await, Err(ENODATA), "remove absent");
    // value size
    let g = b.put("/g", b"g").await.unwrap();
    eq!(
        r,
        b.setx(g, "user.big", &vec![7u8; 65536], 0).await,
        Ok(()),
        "value of 65536 bytes"
    );
    eq!(
        r,
        b.setx(g, "user.big", &vec![7u8; 65537], 0).await,
        Err(E2BIG),
        "value of 65537 bytes"
    );
    eq!(
        r,
        b.getx(g, "user.big", 65536).await.map(|x| x.0.len()),
        Ok(65536),
        "read back 65536 bytes"
    );
    eq!(r, b.setx(g, "user.empty", b"", 0).await, Ok(()), "empty value is legal");
    eq!(
        r,
        b.getx(g, "user.empty", 0).await,
        Ok((vec![], 0)),
        "empty value probe"
    );
    // count: 128 per inode
    let h = b.put("/h", b"h").await.unwrap();
    for i in 0..128 {
        let e = b.setx(h, &format!("user.n{i:03}"), b"", 0).await;
        if e != Ok(()) {
            r.ok(false, || format!("xattr #{i} refused: {e:?}"));
            break;
        }
    }
    eq!(r, b.setx(h, "user.n128", b"", 0).await, Err(ENOSPC), "the 129th xattr");
    eq!(
        r,
        b.setx(h, "user.n000", b"new", REPLACE).await,
        Ok(()),
        "replacing one at the count limit"
    );
    eq!(r, b.rmx(h, "user.n005").await, Ok(()), "remove at the count limit");
    eq!(
        r,
        b.setx(h, "user.n128", b"", 0).await,
        Ok(()),
        "a name fits again after a remove"
    );
    // total: 256 KiB of names + values per inode
    let t = b.put("/t", b"t").await.unwrap();
    for n in ["user.a", "user.b", "user.c"] {
        eq!(
            r,
            b.setx(t, n, &vec![1u8; 65536], 0).await,
            Ok(()),
            format!("{n} 64 KiB")
        );
    }
    eq!(
        r,
        b.setx(t, "user.d", &vec![1u8; 65536], 0).await,
        Err(ENOSPC),
        "4th 64 KiB value overflows the 256 KiB total"
    );
    eq!(
        r,
        b.setx(t, "user.d", &vec![1u8; 60_000], 0).await,
        Ok(()),
        "60000 bytes still fit"
    );
    eq!(
        r,
        b.setx(t, "user.d", &vec![1u8; 65536], REPLACE).await,
        Err(ENOSPC),
        "growing user.d back to 64 KiB overflows (replace counts the delta)"
    );
    eq!(
        r,
        b.setx(t, "user.a", b"s", REPLACE).await,
        Ok(()),
        "shrinking one frees room"
    );
    eq!(
        r,
        b.setx(t, "user.d", &vec![1u8; 65536], REPLACE).await,
        Ok(()),
        "and now the 64 KiB fits"
    );
    // the refused writes left nothing behind
    eq!(
        r,
        b.xmap(t).await.map(|m| (m.len(), m["user.d"].len(), m["user.a"].len())),
        Ok((4, 65536, 1)),
        "state after the refusals"
    );
    r
}

// ---------------------------------------------------------------- directed: flags, size probe, list
async fn s_flags(c: &B, vol: &str) -> Report {
    let mut r = Report::new("flags_probe_list");
    let mut b = fresh(c, vol);
    let f = b.put("/f", b"x").await.unwrap();
    let d = b.mkdirp("/d").await.unwrap();
    eq!(r, b.setx(f, "user.a", b"one", CREATE).await, Ok(()), "CREATE on absent");
    eq!(
        r,
        b.setx(f, "user.a", b"two", CREATE).await,
        Err(EEXIST),
        "CREATE on present"
    );
    eq!(
        r,
        b.getx(f, "user.a", 16).await.map(|x| x.0),
        Ok(v(b"one")),
        "refused CREATE left the value"
    );
    eq!(
        r,
        b.setx(f, "user.a", b"two", REPLACE).await,
        Ok(()),
        "REPLACE on present"
    );
    eq!(
        r,
        b.setx(f, "user.b", b"x", REPLACE).await,
        Err(ENODATA),
        "REPLACE on absent"
    );
    eq!(
        r,
        b.getx(f, "user.b", 16).await.map(|x| x.1),
        Err(ENODATA),
        "refused REPLACE created nothing"
    );
    eq!(r, b.setx(f, "user.b", b"bee", 0).await, Ok(()), "flags 0 creates");
    eq!(r, b.setx(f, "user.b", b"BEE", 0).await, Ok(()), "flags 0 replaces");
    for fl in [3u32, 4, 8, 0x8000_0000] {
        eq!(
            r,
            b.setx(f, "user.z", b"1", fl).await,
            Err(EINVAL),
            format!("flags {fl:#x}")
        );
    }
    eq!(
        r,
        b.getx(f, "user.z", 16).await.map(|x| x.1),
        Err(ENODATA),
        "EINVAL flags created nothing"
    );
    // size probe
    eq!(
        r,
        b.getx(f, "user.a", 0).await,
        Ok((vec![], 3)),
        "size 0 probes the length without data"
    );
    eq!(
        r,
        b.getx(f, "user.a", 2).await.map(|x| x.1),
        Err(ERANGE),
        "buffer one byte too small"
    );
    eq!(
        r,
        b.getx(f, "user.a", 3).await,
        Ok((v(b"two"), 3)),
        "buffer of exactly the length"
    );
    eq!(r, b.getx(f, "user.a", 4096).await, Ok((v(b"two"), 3)), "bigger buffer");
    // binary-safe values
    let bin: Vec<u8> = (0..=255u8).collect();
    eq!(r, b.setx(f, "user.bin", &bin, 0).await, Ok(()), "binary value");
    eq!(
        r,
        b.getx(f, "user.bin", 256).await.map(|x| x.0),
        Ok(bin),
        "binary value round trip (NUL included)"
    );
    // list: sorted, effective names only
    eq!(r, b.setx(f, "trusted.z", b"t", 0).await, Ok(()), "trusted.z");
    eq!(
        r,
        b.listx(f).await,
        Ok((
            vec!["trusted.z".into(), "user.a".into(), "user.b".into(), "user.bin".into()],
            10 + 7 + 7 + 9
        )),
        "list: sorted, total_bytes = sum(len+1)"
    );
    eq!(r, b.rmx(f, "user.b").await, Ok(()), "remove");
    eq!(r, b.rmx(f, "user.b").await, Err(ENODATA), "remove twice");
    eq!(
        r,
        b.listx(f).await.map(|x| x.0.len()),
        Ok(3),
        "removed name leaves the list"
    );
    eq!(
        r,
        b.setx(f, "user.b", b"again", CREATE).await,
        Ok(()),
        "CREATE after a remove"
    );
    eq!(
        r,
        b.listx(d).await,
        Ok((vec![], 0)),
        "a directory with none lists empty"
    );
    eq!(r, b.setx(d, "user.d", b"dd", 0).await, Ok(()), "dir xattr");
    eq!(
        r,
        b.xpath("/d").await,
        Ok([("user.d".to_string(), v(b"dd"))].into_iter().collect()),
        "dir map"
    );
    // an xattr write changes neither size nor mode nor content
    let a0 = b.getattr("/f").await.unwrap();
    b.setx(f, "user.q", b"q", 0).await.unwrap();
    let a1 = b.getattr("/f").await.unwrap();
    eq!(
        r,
        (a0.size, a0.mode, a0.uid, a0.nlink),
        (a1.size, a1.mode, a1.uid, a1.nlink),
        "attr after SetXattr"
    );
    eq!(r, b.cat("/f").await, Ok(v(b"x")), "content after SetXattr");
    r
}

// ---------------------------------------------------------------- directed: identity (links, unlink, rename-over, copy-up inside one branch)
async fn s_identity(c: &B, vol: &str) -> Report {
    let mut r = Report::new("identity_links_rename");
    let mut b = fresh(c, vol);
    let f = b.put("/f", b"data").await.unwrap();
    b.setx(f, "user.a", b"1", 0).await.unwrap();
    b.ln("/f", "/f2").await.unwrap();
    eq!(
        r,
        b.xpath("/f2").await.map(|m| m.len()),
        Ok(1),
        "a hard link shares the xattrs"
    );
    let f2 = b.resolve("/f2").await.unwrap();
    b.setx(f2, "user.b", b"2", 0).await.unwrap();
    eq!(
        r,
        b.xpath("/f").await.map(|m| m.len()),
        Ok(2),
        "set through one link is seen through the other"
    );
    b.rm("/f").await.unwrap();
    eq!(
        r,
        b.xpath("/f2").await.map(|m| m.len()),
        Ok(2),
        "unlinking one name keeps the xattrs"
    );
    // rewrite / chmod / truncate / chown keep them
    b.write_at("/f2", 0, b"NEWDATA-longer", false).await.unwrap();
    b.chmod("/f2", 0o600).await.unwrap();
    b.trunc("/f2", 3).await.unwrap();
    b.chown("/f2", 5, 6).await.unwrap();
    eq!(
        r,
        b.xpath("/f2").await.map(|m| m.len()),
        Ok(2),
        "write/chmod/truncate/chown keep the xattrs"
    );
    // last unlink: the inode and its xattrs are gone; a new file with the same name starts clean
    b.rm("/f2").await.unwrap();
    b.put("/f2", b"fresh").await.unwrap();
    eq!(
        r,
        b.xpath("/f2").await,
        Ok(BTreeMap::new()),
        "re-created name is a new inode without xattrs"
    );
    // rename: xattrs follow the inode; the replaced inode's go with it
    let a = b.put("/a", b"A").await.unwrap();
    b.setx(a, "user.who", b"a", 0).await.unwrap();
    let bb = b.put("/b", b"B").await.unwrap();
    b.setx(bb, "user.who", b"b", 0).await.unwrap();
    b.setx(bb, "user.only_b", b"1", 0).await.unwrap();
    b.mv("/a", "/b").await.unwrap();
    eq!(
        r,
        b.xpath("/b").await.map(|m| m.keys().cloned().collect::<Vec<_>>()),
        Ok(vec!["user.who".to_string()]),
        "rename-over: the moved inode's xattrs, none of the replaced one"
    );
    let bi = b.resolve("/b").await.unwrap();
    eq!(
        r,
        b.getx(bi, "user.who", 8).await.map(|x| x.0),
        Ok(v(b"a")),
        "value is the moved inode's"
    );
    let c1 = b.put("/c", b"C").await.unwrap();
    let _ = c1;
    b.mv("/c", "/b").await.unwrap();
    eq!(
        r,
        b.xpath("/b").await,
        Ok(BTreeMap::new()),
        "rename-over by an inode without xattrs: nothing carried over"
    );
    // exchange swaps identities
    let x = b.put("/x", b"X").await.unwrap();
    b.setx(x, "user.k", b"x", 0).await.unwrap();
    b.put("/y", b"Y").await.unwrap();
    b.mv2("/x", "/y", 2).await.unwrap();
    eq!(
        r,
        (
            b.xpath("/x").await.map(|m| m.len()),
            b.xpath("/y").await.map(|m| m.len())
        ),
        (Ok(0), Ok(1)),
        "RENAME_EXCHANGE: xattrs follow the inode"
    );
    // whiteout rename: the moved file keeps its xattrs, the whiteout node starts clean
    let w = b.put("/w", b"W").await.unwrap();
    b.setx(w, "user.k", b"w", 0).await.unwrap();
    b.mv2("/w", "/w2", 4).await.unwrap();
    eq!(
        r,
        (
            b.xpath("/w2").await.map(|m| m.len()),
            b.xpath("/w").await.map(|m| m.len())
        ),
        (Ok(1), Ok(0)),
        "RENAME_WHITEOUT: moved inode keeps xattrs, whiteout node has none"
    );
    r
}

// ---------------------------------------------------------------- directed: copy-up / fork / commit / diff
async fn s_fork(c: &B, vol: &str) -> Report {
    let mut r = Report::new("copyup_fork_commit_diff");
    let mut b = fresh(c, vol);
    let f = b.put("/f", b"content").await.unwrap();
    b.setx(f, "user.a", b"1", 0).await.unwrap();
    b.setx(f, "trusted.t", b"2", 0).await.unwrap();
    let g = b.put("/g", b"gg").await.unwrap();
    let _ = g;
    let d = b.mkdirp("/d").await.unwrap();
    b.setx(d, "user.d", b"3", 0).await.unwrap();
    let want_f: BTreeMap<String, Vec<u8>> = [("trusted.t".to_string(), v(b"2")), ("user.a".to_string(), v(b"1"))]
        .into_iter()
        .collect();
    let c1 = b.commit("main").await.unwrap();
    b.fork("main", "B").await.unwrap();
    let mut x = b.with("B");
    eq!(
        r,
        x.xpath("/f").await,
        Ok(want_f.clone()),
        "xattrs show through into a fork"
    );
    // copy-up of the inode (write, chmod, truncate, chown) in the fork keeps them
    x.write_at("/f", 0, b"CHANGED-DATA", false).await.unwrap();
    eq!(r, x.xpath("/f").await, Ok(want_f.clone()), "after write in the fork");
    x.chmod("/f", 0o600).await.unwrap();
    x.trunc("/f", 4).await.unwrap();
    x.chown("/f", 7, 7).await.unwrap();
    eq!(
        r,
        x.xpath("/f").await,
        Ok(want_f.clone()),
        "after chmod/truncate/chown in the fork"
    );
    // set in the fork: parent branch unaffected
    let fi = x.resolve("/f").await.unwrap();
    x.setx(fi, "user.a", b"fork", 0).await.unwrap();
    x.setx(fi, "user.new", b"n", 0).await.unwrap();
    eq!(
        r,
        b.getx(f, "user.a", 8).await.map(|x| x.0),
        Ok(v(b"1")),
        "parent keeps its value"
    );
    eq!(
        r,
        b.getx(f, "user.new", 8).await.map(|x| x.1),
        Err(ENODATA),
        "parent does not see the fork's new name"
    );
    // remove in the fork: a tombstone hides the lower value; parent still has it
    x.rmx(fi, "trusted.t").await.unwrap();
    eq!(
        r,
        x.getx(fi, "trusted.t", 8).await.map(|x| x.1),
        Err(ENODATA),
        "fork: removed name is gone"
    );
    eq!(
        r,
        x.listx(fi).await.map(|l| l.0),
        Ok(vec!["user.a".to_string(), "user.new".to_string()]),
        "fork: list without the removed name"
    );
    eq!(r, x.rmx(fi, "trusted.t").await, Err(ENODATA), "fork: second remove");
    eq!(
        r,
        b.getx(f, "trusted.t", 8).await.map(|x| x.0),
        Ok(v(b"2")),
        "parent still has the removed name"
    );
    // set over a tombstone (CREATE must succeed: the name is absent)
    eq!(
        r,
        x.setx(fi, "trusted.t", b"back", CREATE).await,
        Ok(()),
        "CREATE over a tombstone"
    );
    x.rmx(fi, "trusted.t").await.unwrap();
    // xattr-only change on /g in the fork, xattr-only change on the directory
    let gi = x.resolve("/g").await.unwrap();
    x.setx(gi, "user.only", b"o", 0).await.unwrap();
    let di = x.resolve("/d").await.unwrap();
    x.rmx(di, "user.d").await.unwrap();
    // the frozen commit and main are unchanged
    eq!(
        r,
        b.with(&c1).xpath("/f").await,
        Ok(want_f.clone()),
        "commit c1 unchanged"
    );
    eq!(r, b.xpath("/d").await.map(|m| m.len()), Ok(1), "main /d unchanged");
    let c2 = b.commit("B").await.unwrap();
    eq!(
        r,
        b.with(&c2)
            .xpath("/f")
            .await
            .map(|m| m.keys().cloned().collect::<Vec<_>>()),
        Ok(vec!["user.a".to_string(), "user.new".to_string()]),
        "commit c2 has the fork's view"
    );
    // diff c1..c2
    let ch = b.diff_full(&c1, &c2).await;
    let find = |p: &str| ch.iter().find(|c| c.path == p).cloned();
    match find("/f") {
        Some(c) => {
            eq!(r, c.kind, KIND_MODIFIED, "/f is MODIFIED (content and xattrs)");
            let mut n = c.xattr_names.clone();
            n.sort();
            eq!(
                r,
                n,
                vec!["trusted.t".to_string(), "user.a".to_string(), "user.new".to_string()],
                "/f xattr_names"
            );
        }
        None => r.ok(false, || "diff: /f missing".into()),
    }
    match find("/g") {
        Some(c) => {
            eq!(r, c.kind, KIND_XATTR, "/g is XATTR");
            eq!(
                r,
                c.xattr_names.clone(),
                vec!["user.only".to_string()],
                "/g xattr_names"
            );
        }
        None => r.ok(false, || "diff: /g missing".into()),
    }
    match find("/d") {
        Some(c) => {
            eq!(r, c.kind, KIND_XATTR, "/d is XATTR (directory)");
            eq!(r, c.xattr_names.clone(), vec!["user.d".to_string()], "/d xattr_names");
        }
        None => r.ok(false, || "diff: /d missing".into()),
    }
    eq!(r, ch.len(), 3, "no other change");
    let back = b.diff_full(&c2, &c1).await; // and the other direction
    eq!(
        r,
        back.iter()
            .find(|c| c.path == "/g")
            .map(|c| (c.kind, c.xattr_names.clone())),
        Some((KIND_XATTR, vec!["user.only".to_string()])),
        "reverse diff of /g"
    );
    // a branch forked from the fork inherits the fork's view; a commit is a stable xattr snapshot
    b.fork("B", "B2").await.unwrap();
    eq!(
        r,
        b.with("B2").xpath("/g").await.map(|m| m.len()),
        Ok(1),
        "fork of a fork inherits"
    );
    r
}

// ---------------------------------------------------------------- directed: diff kinds on one branch history
async fn s_diff(c: &B, vol: &str) -> Report {
    let mut r = Report::new("diff_kinds");
    let mut b = fresh(c, vol);
    for p in ["/m", "/o", "/p", "/q"] {
        b.put(p, b"base").await.unwrap();
    }
    let q = b.resolve("/q").await.unwrap();
    b.setx(q, "user.gone", b"1", 0).await.unwrap();
    let c1 = b.commit("main").await.unwrap();
    let m = b.resolve("/m").await.unwrap();
    b.setx(m, "user.q", b"1", 0).await.unwrap();
    let o = b.resolve("/o").await.unwrap();
    b.write_at("/o", 0, b"changed", false).await.unwrap();
    b.setx(o, "user.q", b"1", 0).await.unwrap();
    let n = b.put("/n", b"new").await.unwrap();
    b.setx(n, "user.n", b"1", 0).await.unwrap();
    b.rm("/q").await.unwrap();
    let c2 = b.commit("main").await.unwrap();
    let ch = b.diff_full(&c1, &c2).await;
    let get = |p: &str| {
        ch.iter().find(|c| c.path == p).map(|c| {
            (c.kind, {
                let mut n = c.xattr_names.clone();
                n.sort();
                n
            })
        })
    };
    eq!(
        r,
        get("/m"),
        Some((KIND_XATTR, vec!["user.q".to_string()])),
        "/m: only xattrs differ"
    );
    eq!(
        r,
        get("/o"),
        Some((KIND_MODIFIED, vec!["user.q".to_string()])),
        "/o: content and xattrs"
    );
    eq!(r, get("/n").map(|x| x.0), Some(KIND_ADDED), "/n added");
    eq!(
        r,
        get("/n").map(|x| x.1),
        Some(vec!["user.n".to_string()]),
        "/n added: xattr_names informational"
    );
    eq!(r, get("/q").map(|x| x.0), Some(KIND_DELETED), "/q deleted");
    eq!(r, get("/p"), None, "/p untouched");
    // set then remove inside one commit window is no change
    let p = b.resolve("/p").await.unwrap();
    b.setx(p, "user.tmp", b"1", 0).await.unwrap();
    b.rmx(p, "user.tmp").await.unwrap();
    let c3 = b.commit("main").await.unwrap();
    eq!(
        r,
        b.diff_full(&c2, &c3).await.iter().any(|c| c.path == "/p"),
        false,
        "set+remove in one window: no diff entry"
    );
    // same value rewritten: no change either
    b.setx(m, "user.q", b"1", 0).await.unwrap();
    let c4 = b.commit("main").await.unwrap();
    eq!(
        r,
        b.diff_full(&c3, &c4).await.iter().any(|c| c.path == "/m"),
        false,
        "rewriting the same value: no diff entry"
    );
    r
}

// ---------------------------------------------------------------- directed: merge rules (locked server A, optionally optimistic server B: outcomes must be identical)
#[derive(Clone, Copy)]
enum Op {
    Put(&'static str, &'static [u8]),
    Set(&'static str, &'static str, &'static [u8]),
    Rm(&'static str, &'static str),
    Unlink(&'static str),
    Write(&'static str, &'static [u8]),
    Mv(&'static str, &'static str),
    Chmod(&'static str, u32),
}
async fn apply(h: &mut B, op: Op) {
    match op {
        Op::Put(p, d) => {
            h.put(p, d).await.unwrap();
        }
        Op::Set(p, n, val) => {
            let i = h.resolve(p).await.unwrap();
            h.setx(i, n, val, 0).await.unwrap();
        }
        Op::Rm(p, n) => {
            let i = h.resolve(p).await.unwrap();
            h.rmx(i, n).await.unwrap();
        }
        Op::Unlink(p) => h.rm(p).await.unwrap(),
        Op::Write(p, d) => h.write_at(p, 0, d, false).await.unwrap(),
        Op::Mv(a, b) => h.mv(a, b).await.unwrap(),
        Op::Chmod(p, m) => h.chmod(p, m).await.unwrap(),
    }
}
#[derive(Debug, PartialEq)]
struct Out {
    applied: bool,
    reasons: Vec<String>,
    xc: u64,
    before: BTreeMap<String, String>,
    after: BTreeMap<String, String>,
    err: Option<String>,
}
async fn mcase(c: &B, vol: &str, base: &[Op], ours: &[Op], theirs: &[Op]) -> (Out, B) {
    let mut b = fresh(c, vol);
    for o in base {
        apply(&mut b, *o).await;
    }
    b.commit("main").await.unwrap();
    b.fork("main", "T").await.unwrap();
    let mut t = b.with("T");
    for o in ours {
        apply(&mut b, *o).await;
    }
    for o in theirs {
        apply(&mut t, *o).await;
    }
    let before = b.dump().await;
    let (mut applied, mut reasons, mut xc, mut err) = (false, vec![], 0, None);
    match b.merge_p("T", "main").await {
        Ok(m) => {
            applied = m.applied;
            xc = m.xattr_changes;
            reasons = m
                .conflicts
                .iter()
                .map(|x| format!("{}: {}", x.path, x.reason))
                .collect();
            reasons.sort();
        }
        Err(e) => err = Some(format!("{} {}", e.code() as i32, e.message())),
    }
    let after = b.dump().await;
    (
        Out {
            applied,
            reasons,
            xc,
            before,
            after,
            err,
        },
        b,
    )
}
enum Expect {
    /// merged, with these (path, xattr names=values) on the target afterwards
    Clean(&'static [(&'static str, &'static [(&'static str, &'static [u8])])]),
    /// refused, a conflict whose text contains this, target unchanged
    Conflict(&'static str),
}
struct MCase {
    name: &'static str,
    base: &'static [Op],
    ours: &'static [Op],
    theirs: &'static [Op],
    want: Expect,
}
fn merge_cases() -> Vec<MCase> {
    use Expect::*;
    use Op::*;
    const BASE: &[Op] = &[
        Put("/f", b"base"),
        Set("/f", "user.a", b"1"),
        Set("/f", "user.keep", b"k"),
        Put("/g", b"g"),
    ];
    vec![
        MCase {
            name: "theirs_only_new_key",
            base: BASE,
            ours: &[Put("/o", b"o")],
            theirs: &[Set("/f", "user.b", b"2")],
            want: Clean(&[("/f", &[("user.a", b"1"), ("user.b", b"2"), ("user.keep", b"k")])]),
        },
        MCase {
            name: "ours_only_changed",
            base: BASE,
            ours: &[Set("/f", "user.a", b"5")],
            theirs: &[Put("/o", b"o")],
            want: Clean(&[("/f", &[("user.a", b"5"), ("user.keep", b"k")])]),
        },
        MCase {
            name: "theirs_only_changed",
            base: BASE,
            ours: &[Put("/o", b"o")],
            theirs: &[Set("/f", "user.a", b"6")],
            want: Clean(&[("/f", &[("user.a", b"6"), ("user.keep", b"k")])]),
        },
        MCase {
            name: "theirs_only_removed",
            base: BASE,
            ours: &[Put("/o", b"o")],
            theirs: &[Rm("/f", "user.a")],
            want: Clean(&[("/f", &[("user.keep", b"k")])]),
        },
        MCase {
            name: "ours_only_removed",
            base: BASE,
            ours: &[Rm("/f", "user.a")],
            theirs: &[Put("/o", b"o")],
            want: Clean(&[("/f", &[("user.keep", b"k")])]),
        },
        MCase {
            name: "same_value_both",
            base: BASE,
            ours: &[Set("/f", "user.a", b"7")],
            theirs: &[Set("/f", "user.a", b"7")],
            want: Clean(&[("/f", &[("user.a", b"7"), ("user.keep", b"k")])]),
        },
        MCase {
            name: "both_removed",
            base: BASE,
            ours: &[Rm("/f", "user.a")],
            theirs: &[Rm("/f", "user.a")],
            want: Clean(&[("/f", &[("user.keep", b"k")])]),
        },
        MCase {
            name: "both_added_same",
            base: BASE,
            ours: &[Set("/f", "user.n", b"x")],
            theirs: &[Set("/f", "user.n", b"x")],
            want: Clean(&[("/f", &[("user.a", b"1"), ("user.keep", b"k"), ("user.n", b"x")])]),
        },
        MCase {
            name: "disjoint_keys",
            base: BASE,
            ours: &[Set("/f", "user.a", b"2")],
            theirs: &[Set("/f", "user.b", b"3")],
            want: Clean(&[("/f", &[("user.a", b"2"), ("user.b", b"3"), ("user.keep", b"k")])]),
        },
        MCase {
            name: "xattr_theirs_data_ours",
            base: BASE,
            ours: &[Write("/f", b"OURS-DATA")],
            theirs: &[Set("/f", "user.b", b"3")],
            want: Clean(&[("/f", &[("user.a", b"1"), ("user.b", b"3"), ("user.keep", b"k")])]),
        },
        MCase {
            name: "xattr_ours_data_theirs",
            base: BASE,
            ours: &[Set("/f", "user.b", b"3")],
            theirs: &[Write("/f", b"THEIRS-DATA"), Chmod("/f", 0o600)],
            want: Clean(&[("/f", &[("user.a", b"1"), ("user.b", b"3"), ("user.keep", b"k")])]),
        },
        MCase {
            name: "two_files_independent",
            base: BASE,
            ours: &[Set("/f", "user.a", b"o")],
            theirs: &[Set("/g", "user.a", b"t")],
            want: Clean(&[
                ("/f", &[("user.a", b"o"), ("user.keep", b"k")]),
                ("/g", &[("user.a", b"t")]),
            ]),
        },
        MCase {
            name: "dir_xattr_theirs",
            base: &[Put("/d/x", b"x")],
            ours: &[Put("/o", b"o")],
            theirs: &[Set("/d", "user.dd", b"1")],
            want: Clean(&[("/d", &[("user.dd", b"1")])]),
        },
        MCase {
            name: "rename_over_new_inode",
            base: BASE,
            ours: &[Put("/o", b"o")],
            theirs: &[Mv("/g", "/f")],
            want: Clean(&[("/f", &[])]),
        }, // /f is now g's inode: the old /f xattrs went with the replaced inode
        MCase {
            name: "conflict_both_changed",
            base: BASE,
            ours: &[Set("/f", "user.a", b"7")],
            theirs: &[Set("/f", "user.a", b"8")],
            want: Conflict("both changed xattr user.a"),
        },
        MCase {
            name: "conflict_both_added_diff",
            base: BASE,
            ours: &[Set("/f", "user.n", b"x")],
            theirs: &[Set("/f", "user.n", b"y")],
            want: Conflict("both changed xattr user.n"),
        },
        MCase {
            name: "conflict_rm_vs_set",
            base: BASE,
            ours: &[Rm("/f", "user.a")],
            theirs: &[Set("/f", "user.a", b"8")],
            want: Conflict("delete vs modify xattr user.a"),
        },
        MCase {
            name: "conflict_set_vs_rm",
            base: BASE,
            ours: &[Set("/f", "user.a", b"8")],
            theirs: &[Rm("/f", "user.a")],
            want: Conflict("delete vs modify xattr user.a"),
        },
        MCase {
            name: "conflict_xattr_vs_inode_delete",
            base: BASE,
            ours: &[Unlink("/f")],
            theirs: &[Set("/f", "user.b", b"2")],
            want: Conflict("delete"),
        },
        MCase {
            name: "conflict_inode_delete_vs_xattr",
            base: BASE,
            ours: &[Set("/f", "user.b", b"2")],
            theirs: &[Unlink("/f")],
            want: Conflict("delete"),
        },
        MCase {
            name: "conflict_xattr_vs_rename_over",
            base: BASE,
            ours: &[Set("/f", "user.b", b"2")],
            theirs: &[Mv("/g", "/f")],
            want: Conflict(""),
        },
        MCase {
            name: "conflict_one_key_blocks_all",
            base: BASE,
            ours: &[Set("/f", "user.a", b"7"), Set("/f", "user.b", b"ok")],
            theirs: &[Set("/f", "user.a", b"8"), Set("/g", "user.z", b"z")],
            want: Conflict("both changed xattr user.a"),
        },
    ]
}
fn expect_check(r: &mut Report, name: &str, o: &Out, want: &Expect, b_dump_after: &BTreeMap<String, String>) {
    if let Some(e) = &o.err {
        r.fails.push(format!("{name}: merge RPC error {e}"));
        return;
    }
    match want {
        Expect::Clean(files) => {
            r.ok(o.applied, || format!("{name}: merge refused: {:?}", o.reasons));
            if o.applied {
                for (p, kv) in *files {
                    let want: String = if kv.is_empty() {
                        String::new()
                    } else {
                        format!(
                            " x=[{}]",
                            kv.iter()
                                .map(|(k, val)| format!("{k}={:x}", fnv(val)))
                                .collect::<Vec<_>>()
                                .join(",")
                        )
                    };
                    let got = b_dump_after.get(*p).cloned().unwrap_or_else(|| "<missing>".into());
                    r.ok(
                        got.ends_with(&want) && (!want.is_empty() || !got.contains(" x=[")),
                        || format!("{name}: {p}: server line {got:?}, want suffix {want:?}"),
                    );
                }
            }
        }
        Expect::Conflict(text) => {
            r.ok(!o.applied, || format!("{name}: merge APPLIED, a conflict was expected"));
            r.ok(o.reasons.iter().any(|x| x.contains(text)), || {
                format!("{name}: no conflict containing {text:?}: {:?}", o.reasons)
            });
            r.ok(o.before == o.after, || {
                format!("{name}: a refused merge changed the target")
            });
        }
    }
}
async fn s_merge(c: &B, cb: Option<&B>, vol: &str) -> Report {
    let mut r = Report::new(if cb.is_some() {
        "merge_rules_locked_vs_optimistic"
    } else {
        "merge_rules"
    });
    for (ix, mc) in merge_cases().into_iter().enumerate() {
        let (oa, _) = mcase(c, &format!("{vol}{ix}"), mc.base, mc.ours, mc.theirs).await;
        expect_check(&mut r, mc.name, &oa, &mc.want, &oa.after);
        // rule: xattr_changes counts only the keys the merge WRITES into the target (taken from theirs: set, changed, removed)
        if let (Expect::Clean(_), true) = (&mc.want, oa.applied) {
            match mc.name {
                "ours_only_changed"
                | "ours_only_removed"
                | "same_value_both"
                | "both_removed"
                | "both_added_same"
                | "xattr_ours_data_theirs" => r.ok(oa.xc == 0, || {
                    format!(
                        "{}: nothing is written, MergeResp.xattr_changes must be 0, is {}",
                        mc.name, oa.xc
                    )
                }),
                "theirs_only_new_key"
                | "theirs_only_changed"
                | "theirs_only_removed"
                | "disjoint_keys"
                | "xattr_theirs_data_ours"
                | "two_files_independent"
                | "dir_xattr_theirs" => r.ok(oa.xc > 0, || {
                    format!(
                        "{}: keys taken from theirs, MergeResp.xattr_changes must be > 0, is 0",
                        mc.name
                    )
                }),
                _ => {}
            }
        }
        if let Expect::Conflict(_) = mc.want {
            r.ok(!oa.applied, String::new);
        }
        if let Some(cb) = cb {
            let (ob, _) = mcase(cb, &format!("{vol}b{ix}"), mc.base, mc.ours, mc.theirs).await;
            r.ok(oa == ob, || {
                format!(
                    "{}: locked and optimistic differ: A {:?} / B {:?}",
                    mc.name,
                    (oa.applied, &oa.reasons, oa.xc),
                    (ob.applied, &ob.reasons, ob.xc)
                )
            });
        }
    }
    r
}
/// Writers on the target during an optimistic merge that touch an xattr key of the merge: result must still equal the locked reference (the touch set covers xattr keys).
async fn s_merge_race(c: &B, vol: &str) -> Report {
    let mut r = Report::new("merge_xattr_touch_set");
    let mut b = fresh(c, vol);
    for i in 0..200 {
        b.put(&format!("/d/f{i}"), b"x").await.unwrap();
    }
    let f = b.resolve("/d/f0").await.unwrap();
    b.setx(f, "user.k", b"base", 0).await.unwrap();
    b.commit("main").await.unwrap();
    b.fork("main", "T").await.unwrap();
    let mut t = b.with("T");
    for i in 0..200 {
        let ino = t.resolve(&format!("/d/f{i}")).await.unwrap();
        t.setx(ino, "user.k", b"theirs", 0).await.unwrap();
    }
    let mut w = b.clone();
    let writer = tokio::spawn(async move {
        let i = w.resolve("/d/f199").await.unwrap();
        let _ = w.setx(i, "user.k", b"theirs", 0).await;
        w.setx(i, "user.k", b"ours-late", 0).await
    });
    let m = b.merge_p("T", "main").await;
    let wres = writer.await.unwrap();
    let after = b.xpath("/d/f199").await.unwrap();
    // whichever order the server serialised them in, the result is one of the two legal histories, never a mix or a loss
    let ok = match (&m, &wres) {
        (Ok(mr), Ok(())) => {
            if mr.applied {
                after.get("user.k") == Some(&v(b"ours-late")) || (!mr.conflicts.is_empty())
            } else {
                !mr.conflicts.is_empty() && after.get("user.k") == Some(&v(b"ours-late"))
            }
        }
        _ => true,
    };
    r.ok(ok, || {
        format!(
            "race on an xattr key during merge: merge {:?} writer {:?} final {:?}",
            m.as_ref()
                .map(|x| (x.applied, x.conflicts.len(), x.optimistic, x.locked_fallback)),
            wres,
            after.get("user.k").map(|x| String::from_utf8_lossy(x).to_string())
        )
    });
    r
}

// ---------------------------------------------------------------- gate: BLOOMD_XATTR off (run with OFF=1 against a server started without it)
async fn s_off(c: &B, vol: &str) -> Report {
    let mut r = Report::new("gate_off");
    let mut b = fresh(c, vol);
    let f = b.put("/f", b"x").await.unwrap();
    let d = b.mkdirp("/d").await.unwrap();
    for (what, got) in [
        ("set", b.setx(f, "user.a", b"1", 0).await.map(|_| 0u32)),
        ("set dir", b.setx(d, "user.a", b"1", 0).await.map(|_| 0)),
        ("set trusted", b.setx(f, "trusted.a", b"1", 0).await.map(|_| 0)),
        ("get", b.getx(f, "user.a", 0).await.map(|x| x.1)),
        ("list", b.listx(f).await.map(|x| x.1)),
        ("remove", b.rmx(f, "user.a").await.map(|_| 0)),
        (
            "set on a missing inode",
            b.setx(999_999_999, "user.a", b"1", 0).await.map(|_| 0),
        ),
    ] {
        // the gate answers before looking at the inode, so the errno is ENOTSUP everywhere (a missing inode may legitimately say ENOENT first: accepted)
        r.ok(
            got == Err(ENOTSUP) || (what.contains("missing") && got == Err(ENOENT)),
            || format!("{what} with BLOOMD_XATTR off: {got:?}, want Err(95)"),
        );
    }
    // nothing written, everything else works, diff and merge are xattr-free
    eq!(r, b.cat("/f").await, Ok(v(b"x")), "data path unaffected");
    b.commit("main").await.unwrap();
    b.fork("main", "T").await.unwrap();
    let mut t = b.with("T");
    t.put("/t", b"t").await.unwrap();
    b.put("/m", b"m").await.unwrap();
    let c2 = b.commit("main").await.unwrap();
    let c1 = b.diff_full("main", "T").await;
    let _ = (c2, c1);
    let ch = b.diff_full("T", "main").await;
    r.ok(
        ch.iter().all(|c| c.xattr_names.is_empty() && c.kind != KIND_XATTR),
        || "diff: xattr entries with the gate off".into(),
    );
    match b.merge_p("T", "main").await {
        Ok(m) => {
            r.ok(m.applied && m.xattr_changes == 0, || {
                format!(
                    "merge with the gate off: applied {} xattr_changes {}",
                    m.applied, m.xattr_changes
                )
            });
        }
        Err(e) => r.ok(false, || format!("merge error {e}")),
    }
    r
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let a: Vec<String> = std::env::args().collect();
    if a.len() < 3 {
        eprintln!("usage: bloom-xattr-model <urlA (locked)> <token-file> [urlB (optimistic)]");
        std::process::exit(2);
    }
    let token = std::fs::read_to_string(&a[2])?.trim().to_string();
    let prefix = std::env::var("VOL").unwrap_or_else(|_| "xo".into());
    let only: Vec<String> = std::env::var("ONLY")
        .unwrap_or_default()
        .split(',')
        .filter(|s| !s.is_empty())
        .map(String::from)
        .collect();
    let want = |n: &str| only.is_empty() || only.iter().any(|x| x == n);
    let c = B {
        c: BloomFsClient::connect(a[1].clone()).await?,
        token: token.clone(),
        vol: String::new(),
        sess: String::new(),
        uid: 0,
    };
    let cb = match a.get(3) {
        Some(u) => Some(B {
            c: BloomFsClient::connect(u.clone()).await?,
            token,
            vol: String::new(),
            sess: String::new(),
            uid: 0,
        }),
        None => None,
    };
    let run_id = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs();
    let vol = |n: &str| {
        let v = format!("{prefix}-{run_id}-{n}");
        eprintln!("volume {v}");
        v
    };
    let mut reports: Vec<Report> = vec![];
    if std::env::var("OFF").is_ok() {
        reports.push(s_off(&c, &vol("off")).await);
    } else {
        if want("limits") {
            reports.push(s_limits(&c, &vol("limits")).await);
        }
        if want("flags") {
            reports.push(s_flags(&c, &vol("flags")).await);
        }
        if want("identity") {
            reports.push(s_identity(&c, &vol("ident")).await);
        }
        if want("fork") {
            reports.push(s_fork(&c, &vol("fork")).await);
        }
        if want("diff") {
            reports.push(s_diff(&c, &vol("diff")).await);
        }
        if want("merge") {
            reports.push(s_merge(&c, cb.as_ref(), &vol("mg")).await);
        }
        if want("race") {
            reports.push(s_merge_race(&c, &vol("race")).await);
        }
    }
    let mut failed = 0;
    for r in &reports {
        if r.fails.is_empty() {
            println!("PASS {}", r.name);
        } else {
            failed += 1;
            println!("FAIL {}", r.name);
            for f in r.fails.iter().take(80) {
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
