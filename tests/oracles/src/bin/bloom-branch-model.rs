//! Test: BRANCHING. Part 1 = directed regression cases d1..d7 (renamed directory, second merge, identical creations, hard links, truncate,
//! rename vs rename, invisible changes), conflict handling, fast-forward, merge twice, and a writer on the target during a merge (it must wait, not fail).
//! Part 2 (`RANDOM=1`) = a reference model: random operations on N branches against an in-memory tree per branch, commit / fork / merge at random points,
//! full-tree comparison after every step, merge result checked against the reference three-way merge.
//! With XATTR=1 (server started with BLOOMD_XATTR=1) the random model also sets/removes/probes xattrs (flags CREATE/REPLACE, size probe, ERANGE) and the reference merge applies the per-key rules
//! (one side changed -> taken; same -> auto; different -> conflict; set vs remove -> delete vs modify); every tree compare includes the xattrs.
//! usage: bloom-branch-model <http://127.0.0.1:PORT> <token-file>    env: VOL (prefix), ONLY=ff,d1,.. (default all directed), RANDOM=1, SEED, STEPS, BRANCHES, WFILES (writer-wait test)
//!   optional: TAGS=1 (server with BLOOMD_TAGS=1), XATTR=1, OVERLAY=1 (the random model also makes overlayfs whiteout nodes), COMMIT_HEAVY=1,
//!   KILLMERGE=prep|verify (crash test), SCALE=n,.. (merge scale), ONLY=stall (writer stall, STALL_*), ONLY=iso (signed tokens, ISO_*: see t_iso)
#[path = "../../../../server/server/src/auth.rs"]
#[allow(dead_code)]
mod auth;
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
        .unwrap_or(-1)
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
                    .await
                    .expect("readdir")
                    .into_inner();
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
                    let d = if xon() && (kind == 0o040_000 || kind == 0o100_000 || kind == 0o020_000) {
                        let x = self.xsuffix(e.ino).await;
                        format!("{d}{x}")
                    } else {
                        d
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
    /// overlay whiteout node: char device 0:0, mode 0
    async fn mknod_wo(&mut self, path: &str) -> R<()> {
        let (d, n) = self.split(path).await?;
        self.c
            .mknod(self.rq(MknodReq {
                ctx: self.ctx(),
                parent: d,
                name: n,
                mode: 0o020_000,
                rdev: 0,
            }))
            .await
            .map(|_| ())
            .map_err(|e| en(&e))
    }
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
    /// ` x=[name=hash,..]` of an inode (empty when it has none), via List + Get; List must be sorted and total_bytes the sum of len+1.
    async fn xsuffix(&mut self, ino: u64) -> String {
        let l = self
            .c
            .list_xattr(self.rq(GetAttrReq { ctx: self.ctx(), ino }))
            .await
            .expect("listxattr")
            .into_inner();
        let mut sorted = l.names.clone();
        sorted.sort();
        assert_eq!(l.names, sorted, "ListXattr sorted");
        assert_eq!(
            l.total_bytes as usize,
            l.names.iter().map(|n| n.len() + 1).sum::<usize>(),
            "ListXattr.total_bytes"
        );
        if l.names.is_empty() {
            return String::new();
        }
        let mut parts = vec![];
        for n in &l.names {
            let (val, len) = self.getx(ino, n, 1 << 20).await.expect("getxattr");
            assert_eq!(val.len(), len as usize);
            parts.push(format!("{n}={:x}", fnv(&val)));
        }
        format!(" x=[{}]", parts.join(","))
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
    async fn merge(&mut self, src: &str, dst: &str) -> Result<MergeResp, Status> {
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

struct T {
    name: &'static str,
    fails: Vec<String>,
    notes: Vec<String>,
}
impl T {
    fn new(name: &'static str) -> Self {
        println!("--- {name}");
        Self {
            name,
            fails: vec![],
            notes: vec![],
        }
    }
    fn ok(&mut self, cond: bool, what: impl Into<String>) {
        let w = what.into();
        if cond {
            println!("    [ok] {w}");
        } else {
            println!("    [FAIL] {w}");
            self.fails.push(w);
        }
    }
    fn note(&mut self, s: impl Into<String>) {
        let s = s.into();
        println!("    [..] {s}");
        self.notes.push(s);
    }
}
fn pat(n: usize, b: u8) -> Vec<u8> {
    (0..n).map(|i| b.wrapping_add((i % 251) as u8)).collect()
}
async fn merged(t: &mut T, c: &mut B, src: &str, dst: &str) -> MergeResp {
    let r = c.merge(src, dst).await;
    match r {
        Ok(m) => {
            println!(
                "      merge {src}->{dst}: applied={} ff={} up_to_date={} conflicts={:?} total={} auto={} changed={} {}ms {}",
                m.applied,
                m.fast_forwarded,
                m.up_to_date,
                m.conflicts
                    .iter()
                    .map(|c| format!("{}:{}", c.path, c.reason))
                    .collect::<Vec<_>>(),
                m.conflicts_total,
                m.auto_resolved,
                m.changed_paths,
                m.elapsed_ms,
                m.phases
            );
            m
        }
        Err(e) => {
            t.ok(false, format!("merge {src}->{dst} failed: {e}"));
            MergeResp::default()
        }
    }
}

async fn t_ff(base: &B, vol: &str) -> T {
    let mut t = T::new("ff: fast-forward, up to date, then divergent, then again (merge twice)");
    let mut c = base.clone();
    c.vol = vol.into();
    let mut m = c.with("");
    let mut a = c.with("A");
    m.put("/f", b"one").await.unwrap();
    c.fork("main", "A").await.unwrap();
    a.put("/g", b"two").await.unwrap();
    a.put("/d/e/h", &pat(70_000, 3)).await.unwrap();
    let r = merged(&mut t, &mut c, "A", "main").await;
    t.ok(
        r.applied && r.fast_forwarded,
        "target untouched since the fork -> fast-forwarded",
    );
    t.ok(
        m.tree().await == a.tree().await,
        "main tree == A tree after the fast-forward",
    );
    let r = merged(&mut t, &mut c, "A", "main").await;
    t.ok(r.applied && r.up_to_date, "second merge: up to date");
    m.put("/m", b"x").await.unwrap();
    a.put("/a2", b"y").await.unwrap();
    let r = merged(&mut t, &mut c, "A", "main").await;
    t.ok(
        r.applied && !r.fast_forwarded && r.conflicts.is_empty(),
        "both sides changed -> a real merge, no conflict",
    );
    let tm = m.tree().await;
    t.ok(
        ["/f", "/g", "/d/e/h", "/m", "/a2"].iter().all(|p| tm.contains_key(*p)),
        "main has f g d/e/h m a2",
    );
    a.put("/a3", b"z").await.unwrap();
    m.put("/m2", b"x2").await.unwrap();
    let r = merged(&mut t, &mut c, "A", "main").await;
    t.ok(
        r.applied && r.conflicts.is_empty(),
        "merge #3 of the same branch: no spurious conflict",
    );
    t.ok(m.cat("/a3").await.ok().as_deref() == Some(b"z"), "a3 arrived");
    // main keeps working after the merges, and so does A
    m.put("/after", b"1").await.unwrap();
    a.put("/after-a", b"2").await.unwrap();
    t.ok(
        m.cat("/after").await.is_ok()
            && a.cat("/after-a").await.is_ok()
            && m.cat("/after-a").await.is_err()
            && a.cat("/after").await.is_err(),
        "both branches keep working, isolated",
    );
    t
}

/// A merge repeated after it was applied answers up_to_date (nothing committed): after a fast-forward whose source DELETED a file (the commit moves the orphan row into the source's
/// new head: it is never empty, yet holds nothing to merge) and after a three-way merge (the target's history holds the source's commit). A new write on the source still merges.
async fn t_redo(base: &B, vol: &str) -> T {
    let mut t = T::new(
        "redo: a merge repeated after it was applied is up to date (after a fast-forward of a deletion, after a three-way merge)",
    );
    let mut c = base.clone();
    c.vol = vol.into();
    let mut m = c.with("");
    let mut a = c.with("A");
    m.put("/f", b"one").await.unwrap();
    m.put("/k", b"keep").await.unwrap();
    c.fork("main", "A").await.unwrap();
    let fi = a.resolve("/f").await.unwrap();
    a.rm("/f").await.unwrap();
    a.put("/g", b"two").await.unwrap();
    t.ok(
        a.read_all(fi).await.as_deref() == Ok(&b"one"[..]),
        "the unlinked file stays readable by inode (an open file: orphan record kept)",
    );
    let r = merged(&mut t, &mut c, "A", "main").await;
    t.ok(
        r.applied && r.fast_forwarded && r.changed_paths > 0,
        format!("first merge: fast-forward, changed_paths filled ({})", r.changed_paths),
    );
    for i in 0..2 {
        let r = merged(&mut t, &mut c, "A", "main").await;
        t.ok(
            r.applied && r.up_to_date && !r.fast_forwarded,
            format!("repeat #{i} after a fast-forward that deleted a file: up_to_date, not another fast-forward"),
        );
    }
    m.put("/m", b"x").await.unwrap();
    a.put("/a2", b"y").await.unwrap();
    let r = merged(&mut t, &mut c, "A", "main").await;
    t.ok(
        r.applied && !r.fast_forwarded && !r.up_to_date && r.conflicts.is_empty(),
        "both sides changed: a three-way merge",
    );
    let before = m.tree().await;
    for i in 0..2 {
        let r = merged(&mut t, &mut c, "A", "main").await;
        t.ok(
            r.applied && r.up_to_date && r.commit_id.is_empty(),
            format!("repeat #{i} after a three-way merge: up_to_date, no new merge commit"),
        );
    }
    t.ok(m.tree().await == before, "main unchanged by the repeats");
    a.put("/a3", b"z").await.unwrap();
    let r = merged(&mut t, &mut c, "A", "main").await;
    t.ok(
        r.applied && !r.up_to_date && m.cat("/a3").await.ok().as_deref() == Some(b"z"),
        "a new write on the source is merged",
    );
    // a target untouched since the fork whose head holds only an orphan row (it deleted a file before the fork, the fork's commit moved the orphan row into its new head): fast-forward
    m.put("/gone", b"x").await.unwrap();
    m.rm("/gone").await.unwrap();
    c.fork("main", "B").await.unwrap();
    let mut b = c.with("B");
    b.put("/b1", b"1").await.unwrap();
    let r = merged(&mut t, &mut c, "B", "main").await;
    t.ok(
        r.applied && r.fast_forwarded && r.changed_paths > 0,
        "target with only bookkeeping since the fork: fast-forward, not a three-way merge",
    );
    let r = merged(&mut t, &mut c, "B", "main").await;
    t.ok(r.applied && r.up_to_date, "and its repeat is up to date");
    t
}

/// DeleteBranch: the two EPERM refusals carry `x-reason`: `protected` (the default branch main) and `unmerged` (work merged nowhere, without force). Needs BLOOMD_BRANCH_GC=1 (else skipped).
async fn t_del(base: &B, vol: &str) -> T {
    let mut t = T::new("del: DeleteBranch refusals carry x-reason (protected / unmerged)");
    let mut c = base.clone();
    c.vol = vol.into();
    let mut m = c.with("");
    m.put("/x", b"1").await.unwrap();
    c.fork("main", "W").await.unwrap();
    let mut w = c.with("W");
    w.put("/w", b"2").await.unwrap();
    let mut cl = c.c.clone();
    let reason = |r: &Result<tonic::Response<SessionResp>, Status>| {
        r.as_ref().err().map(|e| {
            (
                en(e),
                e.metadata()
                    .get("x-reason")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("-")
                    .to_string(),
            )
        })
    };
    for name in ["main", ""] {
        let r = cl
            .delete_branch(c.rq(DeleteBranchReq {
                ctx: c.ctx(),
                branch: name.into(),
                force: true,
            }))
            .await;
        if matches!(&r, Err(e) if e.code() == tonic::Code::Unimplemented) {
            t.note("DeleteBranch is off on this server (BLOOMD_BRANCH_GC=1 enables it): skipped");
            return t;
        }
        t.ok(
            reason(&r) == Some((1, "protected".into())),
            format!(
                "delete {name:?} (the default branch), even with force: EPERM + x-reason protected: {:?}",
                reason(&r)
            ),
        );
    }
    let r = cl
        .delete_branch(c.rq(DeleteBranchReq {
            ctx: c.ctx(),
            branch: "W".into(),
            force: false,
        }))
        .await;
    t.ok(
        reason(&r) == Some((1, "unmerged".into())),
        format!(
            "delete W with unmerged work: EPERM + x-reason unmerged: {:?}",
            reason(&r)
        ),
    );
    t.ok(
        cl.delete_branch(c.rq(DeleteBranchReq {
            ctx: c.ctx(),
            branch: "W".into(),
            force: true,
        }))
        .await
        .is_ok(),
        "with force: deleted",
    );
    t
}

/// Read-only RPCs never create a volume: on an unknown name they answer NotFound "no such volume" with x-errno 2 and leave nothing behind (ListVolumes does not list it); the first WRITE creates it.
async fn t_vol(base: &B, vol: &str) -> T {
    let mut t = T::new(
        "vol: read-only RPCs on an unknown volume answer 'no such volume' (x-errno 2) and create nothing; the first write creates it",
    );
    let mut c = base.clone();
    c.vol = vol.into();
    let ns = |r: Result<(), Status>| match r {
        Err(e) => e.code() == tonic::Code::NotFound && en(&e) == 2 && e.message() == "no such volume",
        Ok(()) => false,
    };
    let ctx = c.ctx();
    let mut cl = c.c.clone();
    t.ok(
        ns(cl
            .list_branches(c.rq(ListBranchesReq { ctx: ctx.clone() }))
            .await
            .map(|_| ())),
        "ListBranches",
    );
    t.ok(
        ns(cl.list_tags(c.rq(ListTagsReq { ctx: ctx.clone() })).await.map(|_| ())),
        "ListTags",
    );
    t.ok(
        ns(cl
            .resolve_ref(c.rq(ResolveRefReq {
                ctx: ctx.clone(),
                r#ref: "main".into(),
            }))
            .await
            .map(|_| ())),
        "ResolveRef main",
    );
    t.ok(
        ns(cl
            .diff(c.rq(DiffReq {
                ctx: ctx.clone(),
                ref_a: "main".into(),
                ref_b: "main".into(),
                ..Default::default()
            }))
            .await
            .map(|_| ())),
        "Diff",
    );
    t.ok(
        ns(cl.gc_status(c.rq(GcStatusReq { ctx: ctx.clone() })).await.map(|_| ())),
        "GcStatus",
    );
    t.ok(
        ns(cl
            .get_attr(c.rq(GetAttrReq {
                ctx: ctx.clone(),
                ino: 1,
            }))
            .await
            .map(|_| ())),
        "GetAttr of the root",
    );
    t.ok(
        ns(cl
            .read_dir(c.rq(ReadDirReq {
                ctx: ctx.clone(),
                ino: 1,
                limit: 10,
                ..Default::default()
            }))
            .await
            .map(|_| ())),
        "ReadDir of the root",
    );
    t.ok(
        ns(cl
            .lookup(c.rq(LookupReq {
                ctx: ctx.clone(),
                parent: 1,
                name: "x".into(),
            }))
            .await
            .map(|_| ())),
        "Lookup",
    );
    t.ok(
        ns(cl
            .open_session(c.rq(OpenSessionReq {
                ctx: ctx.clone(),
                r#ref: "main".into(),
                ..Default::default()
            }))
            .await
            .map(|_| ())),
        "OpenSession READ_ONLY",
    );
    t.ok(
        ns(c.merge("a", "b").await.map(|_| ())),
        "Merge (never creates a volume)",
    );
    let listed = |l: &ListVolumesResp| l.volumes.iter().any(|x| x.volume == vol);
    let lv = cl
        .list_volumes(c.rq(ListVolumesReq::default()))
        .await
        .map(tonic::Response::into_inner);
    t.ok(
        lv.as_ref().is_ok_and(|l| !listed(l)),
        "nothing created: ListVolumes does not list it",
    );
    t.ok(c.put("/x", b"1").await.is_ok(), "the first write creates the volume");
    t.ok(
        cl.list_branches(c.rq(ListBranchesReq { ctx: ctx.clone() }))
            .await
            .is_ok_and(|r| r.into_inner().branches.iter().any(|b| b.name == "main")),
        "then ListBranches answers main",
    );
    t.ok(
        cl.list_volumes(c.rq(ListVolumesReq::default()))
            .await
            .is_ok_and(|r| listed(&r.into_inner())),
        "and ListVolumes lists it",
    );
    t
}

async fn t_d1(base: &B, vol: &str) -> T {
    let mut t = T::new("d1: renamed directory keeps its children");
    let mut c = base.clone();
    c.vol = vol.into();
    let mut m = c.with("");
    let mut a = c.with("A");
    m.put("/d/x", b"X").await.unwrap();
    m.put("/d/y", b"Y").await.unwrap();
    c.fork("main", "A").await.unwrap();
    m.put("/z", b"Z").await.unwrap();
    a.mv("/d", "/e").await.unwrap();
    let r = merged(&mut t, &mut c, "A", "main").await;
    t.ok(r.applied, "applied");
    let tr = m.tree().await;
    t.ok(
        tr.contains_key("/e/x") && tr.contains_key("/e/y") && !tr.contains_key("/d") && tr.contains_key("/z"),
        format!(
            "main: /e/x /e/y /z present, /d gone: {:?}",
            tr.keys().collect::<Vec<_>>()
        ),
    );
    t.ok(m.cat("/e/x").await.ok().as_deref() == Some(b"X"), "content of /e/x");
    t
}

// ---- tags (needs a server with BLOOMD_TAGS=1, run with TAGS=1) ----
async fn tag_create(c: &mut B, r: &str, n: &str) -> Result<pb::Tag, i32> {
    c.c.create_tag(c.rq(CreateTagReq {
        ctx: c.ctx(),
        r#ref: r.into(),
        name: n.into(),
        message: "t".into(),
    }))
    .await
    .map(tonic::Response::into_inner)
    .map_err(|e| en(&e))
}
async fn tag_delete(c: &mut B, n: &str, force: bool) -> Result<(), (tonic::Code, i32)> {
    c.c.delete_tag(c.rq(DeleteTagReq {
        ctx: c.ctx(),
        name: n.into(),
        force,
    }))
    .await
    .map(|_| ())
    .map_err(|e| (e.code(), en(&e)))
}
async fn tag_names(c: &mut B) -> Vec<String> {
    c.c.list_tags(c.rq(ListTagsReq { ctx: c.ctx() }))
        .await
        .map(|r| r.into_inner().tags.into_iter().map(|t| t.name).collect())
        .unwrap_or_default()
}
async fn resolve(c: &mut B, r: &str) -> Result<ResolveRefResp, i32> {
    c.c.resolve_ref(c.rq(ResolveRefReq {
        ctx: c.ctx(),
        r#ref: r.into(),
    }))
    .await
    .map(tonic::Response::into_inner)
    .map_err(|e| en(&e))
}
async fn t_tags(base: &B, vol: &str) -> T {
    let mut t = T::new(
        "tags: immutable names for commits (name collisions, merge target, delete needs force, reproducible view)",
    );
    let mut c = base.clone();
    c.vol = vol.into();
    let mut m = c.with("");
    let mut v1 = c.with("v1");
    m.put("/a", b"A1").await.unwrap();
    m.put("/d/x", b"X").await.unwrap();
    let tg = tag_create(&mut c, "main", "v1").await;
    t.ok(
        tg.is_ok(),
        format!("CreateTag v1 on main: {:?}", tg.as_ref().map(|x| x.commit_id.clone())),
    );
    let v1c = tg.map(|x| x.commit_id).unwrap_or_default();
    t.ok(tag_names(&mut c).await == vec!["v1".to_string()], "ListTags: v1");
    // the tag view stays byte-identical while main moves on (the tag froze the head, writers continue in the new head)
    m.put("/b", b"B").await.unwrap();
    m.write_at("/a", 0, b"A2", false).await.unwrap();
    t.ok(
        v1.cat("/a").await.ok().as_deref() == Some(b"A1"),
        "reading by tag name: /a is still the tagged content",
    );
    t.ok(
        !v1.tree().await.contains_key("/b") && v1.tree().await.contains_key("/d/x"),
        "the tag view has no /b (written after the tag) and keeps /d/x",
    );
    t.ok(m.cat("/a").await.ok().as_deref() == Some(b"A2"), "main moved on");
    t.ok(
        v1.put("/z", b"Z").await == Err(30),
        "a write through the tag name is refused (EROFS)",
    );
    // the canonical session and ResolveRef
    let os =
        c.c.open_session(c.rq(OpenSessionReq {
            ctx: c.ctx(),
            r#ref: "v1".into(),
            ..Default::default()
        }))
        .await
        .map(tonic::Response::into_inner);
    t.ok(
        os.as_ref().is_ok_and(|o| o.session_id == v1c),
        format!(
            "OpenSession(ref=v1) returns the canonical session id {v1c} ({:?})",
            os.as_ref().map(|o| o.session_id.clone())
        ),
    );
    let rt = resolve(&mut c, "v1").await;
    let rc = resolve(&mut c, &v1c).await;
    let rb = resolve(&mut c, "main").await;
    t.ok(
        rt.as_ref()
            .is_ok_and(|r| r.kind == "tag" && r.commit_id == v1c && r.session_id == v1c),
        "ResolveRef(tag): kind tag, the commit, the canonical sid",
    );
    t.ok(
        rc.as_ref().is_ok_and(|r| r.kind == "commit" && r.session_id == v1c),
        "ResolveRef(c<N>): kind commit",
    );
    t.ok(
        rb.as_ref()
            .is_ok_and(|r| r.kind == "branch" && r.session_id == "main" && !r.branch_head_layer.is_empty()),
        "ResolveRef(branch): kind branch, a moving ref",
    );
    t.ok(resolve(&mut c, "nope").await == Err(2), "ResolveRef(unknown): ENOENT");
    // name collisions, both ways, and bad names
    c.fork("main", "A").await.unwrap();
    t.ok(
        c.fork("main", "v1").await == Err(17),
        "a branch named like a tag is refused (EEXIST)",
    );
    t.ok(
        tag_create(&mut c, "main", "A").await.err() == Some(17),
        "a tag named like a branch is refused (EEXIST)",
    );
    t.ok(
        tag_create(&mut c, "main", "v1").await.err() == Some(17),
        "a second tag with an existing name is refused: tags never move (EEXIST)",
    );
    t.ok(
        tag_create(&mut c, "main", "main").await.err() == Some(22)
            && tag_create(&mut c, "main", "c7").await.err() == Some(22)
            && tag_create(&mut c, "main", ".x").await.err() == Some(22)
            && tag_create(&mut c, "main", "a#b").await.err() == Some(22),
        "bad tag names (main, c<digits>, leading dot, #) are EINVAL",
    );
    // a tag is never a merge endpoint
    let mt = c.merge("A", "v1").await;
    let ms = c.merge("v1", "main").await;
    t.ok(
        mt.as_ref().err().is_some_and(|e| e.code() != tonic::Code::Ok)
            && ms.as_ref().err().is_some_and(|e| e.code() != tonic::Code::Ok),
        format!(
            "merge INTO a tag and FROM a tag are refused ({:?}, {:?})",
            mt.as_ref().err().map(tonic::Status::code),
            ms.as_ref().err().map(tonic::Status::code)
        ),
    );
    // fork from a tag, diff tag vs main
    let fk = c.fork("v1", "B").await;
    let mut bb = c.with("B");
    t.ok(
        fk.is_ok() && bb.cat("/a").await.ok().as_deref() == Some(b"A1") && !bb.tree().await.contains_key("/b"),
        "CreateBranch(from_ref=v1): B starts from the tagged state",
    );
    let df =
        c.c.diff(c.rq(DiffReq {
            ctx: c.ctx(),
            ref_a: "v1".into(),
            ref_b: "main".into(),
            limit: 0,
            cursor: String::new(),
        }))
        .await
        .map(tonic::Response::into_inner);
    t.ok(
        df.as_ref().is_ok_and(|d| d.changes.iter().any(|x| x.path == "/b")),
        "Diff(v1, main) lists /b",
    );
    // a tag on a commit (no new layer) and a second name for the same commit
    let t2 = tag_create(&mut c, &v1c, "v1-alias").await;
    t.ok(
        t2.as_ref().is_ok_and(|x| x.commit_id == v1c),
        "a second tag on the same commit c<N> (no new layer)",
    );
    // delete needs force; with force then recreate
    let d0 = tag_delete(&mut c, "v1-alias", false).await;
    t.ok(
        d0 == Err((tonic::Code::PermissionDenied, 1)),
        format!("DeleteTag without force: PermissionDenied, x-errno 1 ({d0:?})"),
    );
    t.ok(
        tag_names(&mut c).await.contains(&"v1-alias".to_string()),
        "the tag is still there after the refused delete",
    );
    t.ok(
        tag_delete(&mut c, "v1-alias", true).await.is_ok(),
        "DeleteTag with force works",
    );
    t.ok(
        tag_delete(&mut c, "v1-alias", true).await == Err((tonic::Code::NotFound, 2)),
        "deleting a missing tag: ENOENT",
    );
    m.put("/c", b"C").await.unwrap();
    let t3 = tag_create(&mut c, "main", "v1-alias").await;
    t.ok(
        t3.as_ref().is_ok_and(|x| x.commit_id != v1c),
        "recreating a deleted name on another commit works (the old commit is untouched)",
    );
    t.ok(
        v1.cat("/a").await.ok().as_deref() == Some(b"A1"),
        "the first tag is unchanged by all of it",
    );
    t
}

async fn t_d2(base: &B, vol: &str) -> T {
    let mut t = T::new("d2: second merge of the same branch");
    let mut c = base.clone();
    c.vol = vol.into();
    let mut m = c.with("");
    let mut a = c.with("A");
    m.put("/f", b"v1").await.unwrap();
    c.fork("main", "A").await.unwrap();
    m.put("/other", b"o").await.unwrap();
    a.put("/f", b"v2").await.unwrap();
    let r = merged(&mut t, &mut c, "A", "main").await;
    t.ok(
        r.applied && m.cat("/f").await.ok().as_deref() == Some(b"v2"),
        "merge #1: f = v2",
    );
    a.put("/f", b"v3").await.unwrap();
    m.put("/other2", b"o").await.unwrap();
    let r = merged(&mut t, &mut c, "A", "main").await;
    t.ok(
        r.applied && m.cat("/f").await.ok().as_deref() == Some(b"v3"),
        "merge #2: f = v3, no conflict",
    );
    a.rm("/f").await.unwrap();
    m.put("/other3", b"o").await.unwrap();
    let r = merged(&mut t, &mut c, "A", "main").await;
    t.ok(
        r.applied && m.cat("/f").await.is_err(),
        "merge #3: delete of a file that was merged before",
    );
    t
}

async fn t_d3(base: &B, vol: &str) -> T {
    let mut t = T::new("d3: identical creations merge, different ones conflict");
    let mut c = base.clone();
    c.vol = vol.into();
    let mut m = c.with("");
    let mut a = c.with("A");
    m.put("/seed", b"s").await.unwrap();
    c.fork("main", "A").await.unwrap();
    m.put("/build/out", b"same").await.unwrap();
    a.put("/build/out", b"same").await.unwrap();
    a.put("/build/aonly", b"1").await.unwrap();
    m.put("/build/monly", b"2").await.unwrap();
    m.mkdirp("/emptydir").await.unwrap();
    a.mkdirp("/emptydir").await.unwrap();
    let r = merged(&mut t, &mut c, "A", "main").await;
    t.ok(
        r.applied,
        "applied despite the same directory and the same file on both sides",
    );
    let tr = m.tree().await;
    t.ok(
        ["/build/out", "/build/aonly", "/build/monly", "/emptydir"]
            .iter()
            .all(|p| tr.contains_key(*p)),
        format!("merged namespace: {:?}", tr.keys().collect::<Vec<_>>()),
    );
    m.put("/c", b"1").await.unwrap();
    a.put("/c", b"2").await.unwrap();
    let before = m.tree().await;
    let r = merged(&mut t, &mut c, "A", "main").await;
    t.ok(
        !r.applied
            && r.conflicts
                .iter()
                .any(|x| x.path == "/c" && x.reason.contains("both created")),
        "different content under the same name: conflict /c (both created)",
    );
    t.ok(m.tree().await == before, "main untouched by the failed merge");
    t
}

async fn t_d4(base: &B, vol: &str) -> T {
    let mut t = T::new("d4: hard links");
    let mut c = base.clone();
    c.vol = vol.into();
    let mut m = c.with("");
    let mut a = c.with("A");
    // a: one side removes one name of two
    m.put("/P1", b"data").await.unwrap();
    m.ln("/P1", "/P2").await.unwrap();
    // b: one side adds a name while the other edits the content
    m.put("/Q1", b"q").await.unwrap();
    // c: each side removes a different name
    m.put("/R1", b"r").await.unwrap();
    m.ln("/R1", "/R2").await.unwrap();
    c.fork("main", "A").await.unwrap();
    m.put("/unrelated", b"u").await.unwrap();
    a.rm("/P1").await.unwrap();
    a.ln("/Q1", "/Q3").await.unwrap();
    a.rm("/R1").await.unwrap();
    m.put("/Q1", b"q-edited-in-main").await.unwrap();
    m.rm("/R2").await.unwrap();
    let r = merged(&mut t, &mut c, "A", "main").await;
    t.ok(r.applied, "applied");
    let tr = m.tree().await;
    t.ok(
        tr.get("/P2").is_some_and(|s| s.contains("nlink=1")) && !tr.contains_key("/P1"),
        format!("(a) P2 has nlink 1 after P1 was removed: {:?}", tr.get("/P2")),
    );
    t.ok(
        tr.get("/Q1").is_some_and(|s| s.contains("nlink=2"))
            && tr.get("/Q3") == tr.get("/Q1")
            && m.cat("/Q3").await.ok().as_deref() == Some(b"q-edited-in-main"),
        format!(
            "(b) Q3 added, edit kept, nlink 2: {:?} / {:?}",
            tr.get("/Q1"),
            tr.get("/Q3")
        ),
    );
    t.ok(
        !tr.contains_key("/R1") && !tr.contains_key("/R2"),
        "(c) both names removed by different sides: gone",
    );
    m.rm("/P2").await.unwrap();
    t.ok(
        m.cat("/P2").await.is_err(),
        "P2 can be removed afterwards (inode retired)",
    );
    t
}

async fn t_d5(base: &B, vol: &str) -> T {
    let mut t = T::new("d5: truncate state is merged, no stale bytes come back");
    let mut c = base.clone();
    c.vol = vol.into();
    let mut m = c.with("");
    let mut a = c.with("A");
    m.put("/big", &pat(100_000, 7)).await.unwrap();
    c.fork("main", "A").await.unwrap();
    m.put("/u", b"u").await.unwrap();
    a.trunc("/big", 10_000).await.unwrap();
    let r = merged(&mut t, &mut c, "A", "main").await;
    t.ok(r.applied, "applied");
    t.ok(
        m.cat("/big").await.ok().map(|d| d.len()) == Some(10_000),
        "size 10000 after the merge",
    );
    m.trunc("/big", 100_000).await.unwrap();
    let d = m.cat("/big").await.unwrap();
    t.ok(
        d.len() == 100_000 && d[10_000..].iter().all(|b| *b == 0),
        "extended again: bytes 10000.. are zero (no stale data)",
    );
    t.ok(d[..10_000] == pat(100_000, 7)[..10_000], "head kept");
    t
}

async fn t_d6(base: &B, vol: &str) -> T {
    let mut t = T::new("d6: rename vs rename of the same file conflicts");
    let mut c = base.clone();
    c.vol = vol.into();
    let mut m = c.with("");
    let mut a = c.with("A");
    m.put("/X", b"x").await.unwrap();
    c.fork("main", "A").await.unwrap();
    m.mv("/X", "/X1").await.unwrap();
    a.mv("/X", "/X2").await.unwrap();
    let before = m.tree().await;
    let r = merged(&mut t, &mut c, "A", "main").await;
    t.ok(
        !r.applied && r.conflicts.iter().any(|x| x.reason.contains("rename")),
        "conflict: rename vs rename",
    );
    t.ok(m.tree().await == before, "target untouched");
    t
}

async fn t_rve(base: &B, vol: &str) -> T {
    let mut t = T::new("rve: rename on one side + edit of the same file on the other is refused");
    let mut c = base.clone();
    c.vol = vol.into();
    let mut m = c.with("");
    let mut a = c.with("A");
    m.put("/f", b"v1").await.unwrap();
    m.put("/g", b"g1").await.unwrap();
    c.fork("main", "A").await.unwrap();
    m.put("/other", b"o").await.unwrap();
    a.mv("/f", "/f-renamed").await.unwrap();
    m.put("/f", b"v2-edited").await.unwrap();
    a.put("/g", b"g2").await.unwrap();
    m.mv("/g", "/g-renamed").await.unwrap();
    let before = m.tree().await;
    let r = merged(&mut t, &mut c, "A", "main").await;
    t.ok(
        !r.applied && r.conflicts.iter().all(|x| x.reason == "rename vs edit") && r.conflicts_total >= 2,
        format!(
            "both pairs refused: {:?}",
            r.conflicts.iter().map(|x| (&x.path, &x.reason)).collect::<Vec<_>>()
        ),
    );
    t.ok(m.tree().await == before, "target untouched");
    t
}

async fn t_rvd(base: &B, vol: &str) -> T {
    let mut t = T::new(
        "rvd: rename on one side + DELETE of the same file on the other is refused (applying both would delete the inode under the renamed name and break readdir of its directory)",
    );
    let mut c = base.clone();
    c.vol = vol.into();
    let mut m = c.with("");
    let mut a = c.with("A");
    m.mkdirp("/d").await.unwrap();
    m.put("/f", b"v1").await.unwrap();
    m.put("/g", b"g1").await.unwrap();
    m.put("/h", b"h1").await.unwrap();
    m.put("/k", b"k1").await.unwrap();
    c.fork("main", "A").await.unwrap();
    m.put("/other", b"o").await.unwrap();
    // ours renames, theirs deletes (a case the random model found: mv /del/x /dirT/mv1_3 on the target, rm /del/x on the source)
    m.mv("/f", "/d/f-renamed").await.unwrap();
    a.rm("/f").await.unwrap();
    // theirs renames, ours deletes
    a.mv("/g", "/d/g-renamed").await.unwrap();
    m.rm("/g").await.unwrap();
    // both delete the same file: fine
    a.rm("/h").await.unwrap();
    m.rm("/h").await.unwrap();
    // only theirs deletes, ours untouched: fine in isolation (checked after the refusal is resolved)
    a.rm("/k").await.unwrap();
    let before = m.tree().await;
    let r = merged(&mut t, &mut c, "A", "main").await;
    t.ok(
        !r.applied && r.conflicts_total >= 2 && r.conflicts.iter().all(|x| x.reason == "rename vs delete"),
        format!(
            "both rename-vs-delete pairs refused: {:?}",
            r.conflicts.iter().map(|x| (&x.path, &x.reason)).collect::<Vec<_>>()
        ),
    );
    t.ok(
        m.tree().await == before,
        "target untouched (and its tree is readable: no dangling name)",
    );
    t
}

async fn t_names(base: &B, vol: &str) -> T {
    let mut t = T::new("names: branch name validation");
    let mut c = base.clone();
    c.vol = vol.into();
    let mut m = c.with("");
    m.put("/f", b"1").await.unwrap();
    for ok in [
        "feat-1",
        "A.b_c",
        "x",
        "release-2026.11",
        "C7",
        "c",
        "c7x",
        &"n".repeat(64),
    ] {
        t.ok(c.fork("main", ok).await.is_ok(), format!("valid name {ok:?} accepted"));
    }
    for bad in [
        "",
        "c7",
        "c0123",
        "a#b",
        "a/b",
        ".hidden",
        "..",
        "has space",
        "naïve",
        &"n".repeat(65),
    ] {
        let r = c.fork("main", bad).await;
        t.ok(
            r == Err(22),
            format!("invalid name {bad:?} rejected with EINVAL (got {r:?})"),
        );
    }
    t.ok(
        c.c.list_branches(c.rq(ListBranchesReq { ctx: c.ctx() }))
            .await
            .unwrap()
            .into_inner()
            .branches
            .iter()
            .all(|b| b.name != "c7"),
        "no branch called c7 exists",
    );
    t
}

async fn t_diff(base: &B, vol: &str) -> T {
    let mut t = T::new("diff: delta-layer diff, kinds, paging");
    let mut c = base.clone();
    c.vol = vol.into();
    let mut m = c.with("");
    let mut a = c.with("A");
    for p in ["/a", "/b", "/c", "/own", "/d/x", "/d/y"] {
        m.put(p, p.as_bytes()).await.unwrap();
    }
    c.fork("main", "A").await.unwrap();
    a.put("/n", b"new").await.unwrap();
    a.put("/a", b"modified").await.unwrap();
    a.rm("/b").await.unwrap();
    a.mv("/c", "/c2").await.unwrap();
    a.mv("/d", "/e").await.unwrap();
    a.chown("/own", 7, 8).await.unwrap();
    let mut all = vec![];
    let mut cursor = String::new();
    let mut pages = 0;
    loop {
        let r =
            c.c.diff(c.rq(DiffReq {
                ctx: c.ctx(),
                ref_a: "main".into(),
                ref_b: "A".into(),
                limit: 2,
                cursor: cursor.clone(),
            }))
            .await
            .unwrap()
            .into_inner();
        pages += 1;
        all.extend(r.changes.iter().map(|x| (x.path.clone(), x.kind, x.old_path.clone())));
        if r.next_cursor.is_empty() {
            break;
        }
        cursor = r.next_cursor;
    }
    println!("      diff: {pages} pages: {all:?}");
    let has = |p: &str, k: i32, old: &str| all.iter().any(|x| x.0 == p && x.1 == k && x.2 == old);
    t.ok(
        has("/n", 0, "")
            && has("/a", 1, "")
            && has("/b", 2, "")
            && has("/c2", 3, "/c")
            && has("/e", 0, "")
            && has("/d", 2, "")
            && has("/own", 1, ""),
        "ADDED /n /e, MODIFIED /a /own (chown), DELETED /b /d, RENAMED /c2 from /c",
    );
    t.ok(
        all.len() == 7 && pages >= 4,
        "exactly those 7 changes (no noise for the children of the renamed directory), paged by 2",
    );
    t
}

/// Security regressions: authentication before the body is decoded, size/extent/name limits.
async fn t_sec(base: &B, vol: &str) -> T {
    let mut t = T::new("sec: auth and input limits (security review fixes)");
    let mut c = base.clone();
    c.vol = vol.into();
    let mut m = c.with("");
    let ino = m.put("/f", b"x").await.unwrap();
    // 1. no / wrong token -> Unauthenticated (the interceptor answers before decoding the body)
    let mut bad = c.clone();
    bad.token = "wrong".into();
    let r = bad.c.get_attr(bad.rq(GetAttrReq { ctx: bad.ctx(), ino })).await;
    t.ok(
        r.as_ref()
            .err()
            .is_some_and(|e| e.code() == tonic::Code::Unauthenticated),
        format!(
            "wrong token -> Unauthenticated ({:?})",
            r.as_ref().err().map(|e| e.code())
        ),
    );
    let r = c.c.get_attr(Request::new(GetAttrReq { ctx: c.ctx(), ino })).await;
    t.ok(
        r.as_ref()
            .err()
            .is_some_and(|e| e.code() == tonic::Code::Unauthenticated),
        "no Authorization header -> Unauthenticated",
    );
    let mut e = Request::new(GetAttrReq { ctx: c.ctx(), ino });
    e.metadata_mut().insert("authorization", "Bearer ".parse().unwrap());
    let r = c.c.get_attr(e).await;
    t.ok(
        r.as_ref()
            .err()
            .is_some_and(|e| e.code() == tonic::Code::Unauthenticated),
        "empty bearer value -> Unauthenticated",
    );
    t.ok(m.getattr("/f").await.is_ok(), "the right token still works");
    // 2. extents and sizes
    t.ok(
        m.setattr(ino, 8, 0, 0, 0, 1 << 63, 0).await == Err(27),
        "truncate to 2^63 -> EFBIG (never stored as a negative size)",
    );
    t.ok(
        m.setattr(ino, 8, 0, 0, 0, (1 << 50) + 1, 0).await == Err(27),
        "truncate past 2^50 -> EFBIG",
    );
    t.ok(
        m.write_at("/f", u64::MAX - 5, &[1u8; 10], false).await == Err(27),
        "write at u64::MAX-5 -> EFBIG (not silently dropped)",
    );
    t.ok(
        m.write_at("/f", 1 << 50, &[1u8; 1], false).await == Err(27),
        "write ending past 2^50 -> EFBIG",
    );
    t.ok(
        m.getattr("/f").await.is_ok_and(|a| a.size == 1),
        "the file is intact (size 1)",
    );
    t.ok(
        m.setattr(ino, 8, 0, 0, 0, 1 << 40, 0).await.is_ok() && m.getattr("/f").await.is_ok_and(|a| a.size == 1 << 40),
        "a sparse file of 1 TiB is still fine",
    );
    // 3. names
    t.ok(
        m.symlink("/long", &"a".repeat(5000)).await == Err(36),
        "symlink target of 5000 bytes -> ENAMETOOLONG",
    );
    t.ok(
        m.symlink("/ok", &"a".repeat(4096)).await.is_ok(),
        "symlink target of 4096 bytes is fine",
    );
    let r =
        m.c.lookup(m.rq(LookupReq {
            ctx: m.ctx(),
            parent: 1,
            name: "n".repeat(300),
        }))
        .await;
    t.ok(
        r.as_ref().err().map(en) == Some(36),
        "lookup of a 300 byte name -> ENAMETOOLONG",
    );
    // 4. batch bounds
    let r =
        m.c.batch(m.rq(BatchReq {
            ctx: m.ctx(),
            client_id: "c".repeat(65),
            batch_seq: 1,
            fence: 1,
            ops: vec![],
        }))
        .await;
    t.ok(r.is_err(), "empty batch / client_id over 64 bytes refused");
    t
}

async fn t_d7(base: &B, vol: &str) -> T {
    let mut t = T::new("d7: chown, directory chmod, same-size rewrite are merged");
    let mut c = base.clone();
    c.vol = vol.into();
    let mut m = c.with("");
    let mut a = c.with("A");
    m.put("/c1", b"a").await.unwrap();
    m.mkdirp("/dir").await.unwrap();
    m.put("/same", b"AAAA").await.unwrap();
    let mt = m.getattr("/same").await.unwrap().mtime_ns as i64;
    c.fork("main", "A").await.unwrap();
    m.put("/u", b"u").await.unwrap();
    a.chown("/c1", 1234, 5678).await.unwrap();
    a.chmod("/dir", 0o700).await.unwrap();
    a.put("/same", b"BBBB").await.unwrap();
    {
        let i = a.resolve("/same").await.unwrap();
        a.setattr(i, 32, 0, 0, 0, 0, mt).await.unwrap();
    }
    let r = merged(&mut t, &mut c, "A", "main").await;
    t.ok(r.applied, "applied");
    let tr = m.tree().await;
    t.ok(
        tr.get("/c1").is_some_and(|s| s.contains(" 1234 5678 ")),
        format!("chown merged: {:?}", tr.get("/c1")),
    );
    t.ok(
        tr.get("/dir").is_some_and(|s| s.starts_with("d 700 ")),
        format!("directory chmod merged: {:?}", tr.get("/dir")),
    );
    t.ok(
        m.cat("/same").await.ok().as_deref() == Some(b"BBBB"),
        "same-size rewrite with the mtime restored is merged",
    );
    t
}

async fn t_conf(base: &B, vol: &str) -> T {
    let mut t = T::new("conf: conflicts leave the target untouched and unlocked");
    let mut c = base.clone();
    c.vol = vol.into();
    let mut m = c.with("");
    let mut a = c.with("A");
    m.put("/e", b"0").await.unwrap();
    m.put("/del", b"0").await.unwrap();
    m.put("/ok", b"0").await.unwrap();
    m.put("/ft", b"0").await.unwrap();
    c.fork("main", "A").await.unwrap();
    m.put("/e", b"main").await.unwrap();
    a.put("/e", b"branch").await.unwrap();
    a.rm("/del").await.unwrap();
    m.put("/del", b"edited-in-main").await.unwrap();
    a.put("/ok", b"A-only").await.unwrap();
    m.rm("/ft").await.unwrap();
    m.mkdirp("/ft").await.unwrap();
    a.put("/ft", b"file").await.unwrap();
    let before = m.tree().await;
    let r = merged(&mut t, &mut c, "A", "main").await;
    let has = |p: &str| r.conflicts.iter().any(|x| x.path == p);
    t.ok(
        !r.applied && has("/e") && has("/del"),
        format!(
            "conflicts: {:?}",
            r.conflicts.iter().map(|x| (&x.path, &x.reason)).collect::<Vec<_>>()
        ),
    );
    t.ok(
        r.conflicts_total as usize >= r.conflicts.len() && r.conflicts_total >= 2,
        "conflicts_total",
    );
    t.ok(m.tree().await == before, "main byte-identical after the refused merge");
    t.ok(
        m.put("/still-writable", b"1").await.is_ok(),
        "main is writable (not left locked)",
    );
    // resolve by hand on A (take main's versions) and merge again
    a.put("/e", b"main").await.unwrap();
    m.rm("/del").await.unwrap();
    a.rm("/ft").await.unwrap();
    a.mkdirp("/ft").await.unwrap();
    let r = merged(&mut t, &mut c, "A", "main").await;
    t.ok(r.applied, "after the manual resolution the merge applies");
    t.ok(
        m.cat("/ok").await.ok().as_deref() == Some(b"A-only"),
        "A's non-conflicting change arrived",
    );
    t
}

/// A writer on the target during a long merge waits and lands on the merged result.
async fn t_wait(base: &B, vol: &str, files: usize) -> T {
    let mut t = T::new("wait: a writer on the target during a merge sees latency, not errors");
    let mut c = base.clone();
    c.vol = vol.into();
    let mut m = c.with("");
    let mut a = c.with("A");
    m.put("/seed", b"s").await.unwrap();
    c.fork("main", "A").await.unwrap();
    for k in 0..files {
        a.put(&format!("/dir{}/f{k}", k % 50), &pat(2_000, (k % 200) as u8))
            .await
            .unwrap();
    }
    m.put("/main-side", b"m").await.unwrap(); // diverge: not a fast-forward
    let mut c2 = c.clone();
    let merge = tokio::spawn(async move { c2.merge("A", "main").await });
    let mut w = m.clone();
    let (mut lat, mut errs, mut n) = (vec![], 0u32, 0u32);
    let t0 = std::time::Instant::now();
    while !merge.is_finished() || n < 5 {
        let s = std::time::Instant::now();
        match w.put(&format!("/w/{n}"), b"during").await {
            Ok(_) => lat.push(s.elapsed().as_millis() as u64),
            Err(e) => {
                errs += 1;
                println!("      writer error {e}");
            }
        }
        n += 1;
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        if t0.elapsed().as_secs() > 600 {
            break;
        }
    }
    let r = merge.await.unwrap();
    let r = match r {
        Ok(r) => r,
        Err(e) => {
            t.ok(false, format!("merge failed: {e}"));
            return t;
        }
    };
    println!(
        "      merge {}ms phases {} changed {}",
        r.elapsed_ms, r.phases, r.changed_paths
    );
    lat.sort_unstable();
    t.ok(r.applied && !r.fast_forwarded, "divergent merge applied");
    t.ok(
        errs == 0,
        format!(
            "writer saw {errs} errors in {n} writes (max latency {} ms, p50 {} ms)",
            lat.last().copied().unwrap_or(0),
            lat.get(lat.len() / 2).copied().unwrap_or(0)
        ),
    );
    let tr = m.tree().await;
    t.ok(
        (0..n).all(|i| tr.contains_key(&format!("/w/{i}"))),
        "every write of the writer is in the final tree",
    );
    t.ok(
        tr.contains_key("/dir0/f0") && tr.contains_key("/main-side"),
        "merged files and main's own file present",
    );
    t
}

async fn bulk_put(c: &B, sess: &str, n: usize, size: usize, tag: &str) {
    let mut set = tokio::task::JoinSet::new();
    let per = n.div_ceil(16);
    for w in 0..16 {
        let (mut x, tag) = (c.with(sess), tag.to_string());
        set.spawn(async move {
            for k in (w * per)..((w + 1) * per).min(n) {
                x.put(&format!("/d{}/{tag}{k}", k % 100), &pat(size, (k % 200) as u8))
                    .await
                    .unwrap();
            }
        });
    }
    while let Some(r) = set.join_next().await {
        r.unwrap();
    }
}
/// Merge scale: fast-forward vs divergent, branch create / commit time, at N changed files.
async fn t_scale(base: &B, vol: &str, n: usize) -> T {
    let mut t = T::new("scale");
    let mut c = base.clone();
    c.vol = vol.into();
    let mut m = c.with("");
    for d in 0..100 {
        m.mkdirp(&format!("/d{d}")).await.unwrap();
    }
    m.put("/seed", b"s").await.unwrap();
    let s = std::time::Instant::now();
    c.fork("main", "X").await.unwrap();
    let fork_ms = s.elapsed().as_millis();
    let s = std::time::Instant::now();
    bulk_put(&c, "X", n, 1000, "x").await;
    let fill_s = s.elapsed().as_secs();
    let s = std::time::Instant::now();
    c.commit("X").await.unwrap();
    let commit_ms = s.elapsed().as_millis();
    let r = merged(&mut t, &mut c, "X", "main").await;
    t.ok(r.applied && r.fast_forwarded, "ff");
    let ff_ms = r.elapsed_ms;
    c.fork("main", "Y").await.unwrap();
    bulk_put(&c, "Y", n, 1000, "y").await;
    m.put("/main-side", b"m").await.unwrap();
    let s = std::time::Instant::now();
    let d =
        c.c.diff(c.rq(DiffReq {
            ctx: c.ctx(),
            ref_a: "main".into(),
            ref_b: "Y".into(),
            limit: 100_000,
            cursor: String::new(),
        }))
        .await;
    let diff_ms = s.elapsed().as_millis();
    let r = merged(&mut t, &mut c, "Y", "main").await;
    println!(
        "SCALE n={n} fill={fill_s}s fork={fork_ms}ms commit={commit_ms}ms | ff={ff_ms}ms | diff={} {diff_ms}ms | divergent: applied={} conflicts={} ({}) changed={} {}ms [{}]",
        match &d {
            Ok(x) => format!("{} changes", x.get_ref().changes.len()),
            Err(e) => format!("ERR {}", e.code()),
        },
        r.applied,
        r.conflicts_total,
        r.conflicts.first().map(|x| x.reason.clone()).unwrap_or_default(),
        r.changed_paths,
        r.elapsed_ms,
        r.phases
    );
    t.ok(r.applied || r.conflicts_total > 0, "merge answered");
    t
}

// ======================================================================== Part 2: random model
#[derive(Clone)]
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        if n == 0 { 0 } else { (self.next() % n as u64) as usize }
    }
    fn bytes(&mut self, n: usize) -> Vec<u8> {
        (0..n).map(|_| (self.next() >> 24) as u8).collect()
    }
}
#[derive(Clone, PartialEq, Debug)]
enum Kind {
    File,
    Dir,
    Link,
    Chr,
}
/// A node of the reference tree. `data` is the file content or the symlink target.
#[derive(Clone, PartialEq, Debug)]
struct Node {
    kind: Kind,
    mode: u32,
    uid: u32,
    gid: u32,
    data: Vec<u8>,
    x: BTreeMap<String, Vec<u8>>,
}
static OVERLAY: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
fn ovl() -> bool {
    OVERLAY.load(std::sync::atomic::Ordering::Relaxed)
}
static XATTR: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
fn xon() -> bool {
    XATTR.load(std::sync::atomic::Ordering::Relaxed)
}
fn xtag(n: &Node, s: String) -> String {
    if n.x.is_empty() {
        s
    } else {
        format!(
            "{s} x=[{}]",
            n.x.iter()
                .map(|(k, v)| format!("{k}={:x}", fnv(v)))
                .collect::<Vec<_>>()
                .join(",")
        )
    }
}
type Tree = BTreeMap<String, Node>;
fn render(t: &Tree) -> BTreeMap<String, String> {
    t.iter()
        .map(|(p, n)| {
            (
                p.clone(),
                xtag(
                    n,
                    match n.kind {
                        Kind::Dir => format!("d {:o} {} {}", n.mode, n.uid, n.gid),
                        Kind::Link => format!("l {}", String::from_utf8_lossy(&n.data)),
                        Kind::Chr => "o 20000 0 rdev=0".to_string(),
                        Kind::File => format!(
                            "f {:o} {} {} nlink=1 size={} h={:x}",
                            n.mode,
                            n.uid,
                            n.gid,
                            n.data.len(),
                            fnv(&n.data)
                        ),
                    },
                ),
            )
        })
        .collect()
}
fn parent(p: &str) -> &str {
    p.rsplit_once('/').map_or("", |x| x.0)
}
fn has_dir(t: &Tree, p: &str) -> bool {
    p.is_empty() || t.get(p).is_some_and(|n| n.kind == Kind::Dir)
}

/// Reference three-way merge (path level; the random workload never renames, links or re-creates a name, so path identity == file identity).
/// Err = the merge must be refused.
fn oracle(base: &Tree, ours: &Tree, theirs: &Tree) -> Result<Tree, String> {
    let paths: std::collections::BTreeSet<&String> = base.keys().chain(ours.keys()).chain(theirs.keys()).collect();
    let mut out = Tree::new();
    for p in paths {
        let (b, o, t) = (base.get(p), ours.get(p), theirs.get(p));
        let pick: Option<Node> = if t == b {
            o.cloned()
        } else if o == b || o == t {
            t.cloned()
        } else {
            match (b, o, t) {
                (None, Some(x), Some(y)) if x.kind == y.kind => {
                    if x.kind == Kind::Dir {
                        Some(x.clone())
                    } else if x == y {
                        Some(x.clone())
                    } else {
                        return Err(format!("{p}: both created"));
                    }
                }
                (Some(bb), Some(x), Some(y)) if x.kind == y.kind && x.kind == bb.kind => {
                    let mut m = x.clone();
                    macro_rules! fld {
                        ($f:ident) => {
                            if y.$f != bb.$f {
                                if x.$f == bb.$f {
                                    m.$f = y.$f.clone();
                                } else if x.$f != y.$f {
                                    return Err(format!("{p}: both changed {}", stringify!($f)));
                                }
                            }
                        };
                    }
                    fld!(mode);
                    fld!(uid);
                    fld!(gid);
                    if y.data != bb.data {
                        if x.data == bb.data {
                            m.data = y.data.clone();
                        } else if x.data != y.data {
                            return Err(format!("{p}: both modified"));
                        }
                    }
                    // xattrs merge per key on the effective value (ours kept when theirs did not change it)
                    let keys: std::collections::BTreeSet<&String> =
                        bb.x.keys().chain(x.x.keys()).chain(y.x.keys()).collect();
                    for k in keys {
                        let (bv, xv, yv) = (bb.x.get(k), x.x.get(k), y.x.get(k));
                        if yv == bv {
                            continue;
                        }
                        if xv == bv {
                            match yv {
                                Some(val) => {
                                    m.x.insert(k.clone(), val.clone());
                                }
                                None => {
                                    m.x.remove(k);
                                }
                            }
                        } else if xv != yv {
                            return Err(format!(
                                "{p}: {} xattr {k}",
                                if xv.is_none() || yv.is_none() {
                                    "delete vs modify"
                                } else {
                                    "both changed"
                                }
                            ));
                        }
                    }
                    Some(m)
                }
                _ => return Err(format!("{p}: delete vs modify / type change")),
            }
        };
        if let Some(n) = pick {
            out.insert(p.clone(), n);
        }
    }
    for p in out.keys() {
        if !has_dir(&out, parent(p)) {
            return Err(format!("{p}: add under deleted directory"));
        }
    }
    Ok(out)
}

#[derive(Clone)]
struct CommitNode {
    tree: Tree,
    p1: Option<usize>,
    p2: Option<usize>,
}
/// Maximal common ancestors of two commits (several = criss-cross: the server refuses the merge).
fn lcas(nodes: &[CommitNode], a: usize, b: usize) -> Vec<usize> {
    let anc = |from: usize| {
        let mut seen = std::collections::BTreeSet::new();
        let mut todo = vec![from];
        while let Some(c) = todo.pop() {
            if seen.insert(c) {
                todo.extend(nodes[c].p1);
                todo.extend(nodes[c].p2);
            }
        }
        seen
    };
    let (aa, ab) = (anc(a), anc(b));
    let common: Vec<usize> = aa.intersection(&ab).copied().collect();
    common
        .iter()
        .copied()
        .filter(|c| !common.iter().any(|d| d != c && anc(*d).contains(c)))
        .collect()
}
struct Br {
    tree: Tree,
    last: usize,
    next_name: u32,
}

async fn random_model(base: &B, vol: &str, seed: u64, steps: usize, nbranch: usize) -> T {
    let mut t = T::new("random: branch model against the reference tree");
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut c = base.clone();
    c.vol = vol.into();
    let mut nodes = vec![CommitNode {
        tree: Tree::new(),
        p1: None,
        p2: None,
    }];
    let mut brs: BTreeMap<String, Br> = BTreeMap::new();
    brs.insert(
        "main".into(),
        Br {
            tree: Tree::new(),
            last: 0,
            next_name: 0,
        },
    );
    let mut snaps: Vec<(String, Tree)> = vec![]; // server commit ref -> tree at that commit (immutability check)
    let mut stats: BTreeMap<&str, u32> = BTreeMap::new();
    let trace = std::env::var("TRACE").is_ok();
    // COMMIT_HEAVY=1: many commits (layers) per branch, to read through deep layer stacks (layer summaries)
    let (t_file, t_commit) = if std::env::var("COMMIT_HEAVY").is_ok() {
        (55, 88)
    } else {
        (72, 80)
    };
    let mut last_op = "";
    macro_rules! bump {
        ($k:expr) => {
            last_op = $k;
            *stats.entry($k).or_insert(0) += 1
        };
    }
    for step in 0..steps {
        let names: Vec<String> = brs.keys().cloned().collect();
        let pick = names[rng.below(names.len())].clone();
        let r = rng.below(100);
        if r < t_file {
            // ---- a file operation on one branch (never a rename, link or re-creation of a removed name)
            let mut h = c.with(if pick == "main" { "" } else { &pick });
            let br = brs.get_mut(&pick).unwrap();
            let all_files: Vec<String> = br
                .tree
                .iter()
                .filter(|(_, n)| n.kind == Kind::File)
                .map(|(p, _)| p.clone())
                .collect();
            let own_pfx = pick.to_lowercase();
            let own: Vec<String> = all_files
                .iter()
                .filter(|p| p.rsplit('/').next().is_some_and(|f| f.starts_with(&own_pfx)))
                .cloned()
                .collect();
            let files: Vec<String> = if !own.is_empty() && rng.below(10) < 8 {
                own
            } else {
                all_files
            };
            let dirs: Vec<String> = br
                .tree
                .iter()
                .filter(|(_, n)| n.kind == Kind::Dir)
                .map(|(p, _)| p.clone())
                .collect();
            let any: Vec<String> = br.tree.keys().cloned().collect();
            let op = match (xon(), ovl()) {
                (true, true) => rng.below(20),
                (true, false) => rng.below(14),
                (false, true) => {
                    let o = rng.below(16);
                    if o >= 10 { o + 4 } else { o }
                }
                (false, false) => rng.below(10),
            };
            let fresh = |br: &mut Br, rng: &mut Rng| -> String {
                let d = if !dirs.is_empty() && rng.below(3) > 0 {
                    dirs[rng.below(dirs.len())].clone()
                } else {
                    String::new()
                };
                br.next_name += 1;
                let pfx = if rng.below(10) == 0 {
                    "s".to_string()
                } else {
                    pick.to_lowercase()
                };
                format!("{d}/{pfx}{}", br.next_name)
            };
            let blen = |rng: &mut Rng| [0usize, 1, 7, 100, 1000, 29_999, 30_000, 30_001, 65_000][rng.below(9)];
            match op {
                0 | 1 => {
                    let p = fresh(br, &mut rng);
                    let len = blen(&mut rng);
                    let data = if rng.below(3) == 0 {
                        vec![7u8; len.min(200)]
                    } else {
                        rng.bytes(len)
                    };
                    // collisions between sibling branches: same name + (sometimes) the same bytes
                    h.put(&p, &data).await.unwrap();
                    br.tree.insert(
                        p,
                        Node {
                            x: BTreeMap::new(),
                            kind: Kind::File,
                            mode: 0o644,
                            uid: 0,
                            gid: 0,
                            data,
                        },
                    );
                    bump!("create");
                }
                2 if !files.is_empty() => {
                    let p = &files[rng.below(files.len())];
                    let n = br.tree.get_mut(p).unwrap();
                    let off = rng.below(n.data.len() + 50);
                    let dl = rng.below(300) + 1;
                    let d = rng.bytes(dl);
                    h.write_at(p, off as u64, &d, false).await.unwrap();
                    if n.data.len() < off + d.len() {
                        n.data.resize(off + d.len(), 0);
                    }
                    n.data[off..off + d.len()].copy_from_slice(&d);
                    bump!("write");
                }
                3 if !files.is_empty() => {
                    let p = &files[rng.below(files.len())];
                    let n = br.tree.get_mut(p).unwrap();
                    let dl = rng.below(200) + 1;
                    let d = rng.bytes(dl);
                    h.write_at(p, 0, &d, true).await.unwrap();
                    n.data.extend_from_slice(&d);
                    bump!("append");
                }
                4 if !files.is_empty() => {
                    let p = &files[rng.below(files.len())];
                    let n = br.tree.get_mut(p).unwrap();
                    let sz = [0usize, 5, 10_000, 40_000][rng.below(4)];
                    h.trunc(p, sz as u64).await.unwrap();
                    n.data.resize(sz, 0);
                    bump!("truncate");
                }
                5 if !any.is_empty() => {
                    let p = &any[rng.below(any.len())];
                    let (u, g) = (rng.below(5) as u32, rng.below(5) as u32);
                    if !matches!(br.tree[p].kind, Kind::Link | Kind::Chr) {
                        h.chown(p, u, g).await.unwrap();
                        let n = br.tree.get_mut(p).unwrap();
                        n.uid = u;
                        n.gid = g;
                        bump!("chown");
                    }
                }
                6 if !any.is_empty() => {
                    let p = &any[rng.below(any.len())];
                    let m = [0o600u32, 0o640, 0o755, 0o700][rng.below(4)];
                    if !matches!(br.tree[p].kind, Kind::Link | Kind::Chr) {
                        h.chmod(p, m).await.unwrap();
                        br.tree.get_mut(p).unwrap().mode = m;
                        bump!("chmod");
                    }
                }
                7 => {
                    let p = fresh(br, &mut rng);
                    let d = h.mkdirp(&p).await;
                    d.unwrap();
                    br.tree.insert(
                        p,
                        Node {
                            x: BTreeMap::new(),
                            kind: Kind::Dir,
                            mode: 0o755,
                            uid: 0,
                            gid: 0,
                            data: vec![],
                        },
                    );
                    bump!("mkdir");
                }
                8 if !files.is_empty() => {
                    let p = files[rng.below(files.len())].clone();
                    h.rm(&p).await.unwrap();
                    br.tree.remove(&p);
                    bump!("unlink");
                }
                9 => {
                    let p = fresh(br, &mut rng);
                    let target = format!("t{}", rng.below(4));
                    h.symlink(&p, &target).await.unwrap();
                    br.tree.insert(
                        p,
                        Node {
                            x: BTreeMap::new(),
                            kind: Kind::Link,
                            mode: 0o777,
                            uid: 0,
                            gid: 0,
                            data: target.into_bytes(),
                        },
                    );
                    bump!("symlink");
                }
                10 | 11 | 12 | 13 => {
                    // xattr ops on files and directories created by this branch's own naming (never the shared `s*` names: two independent creations of one name are two inodes)
                    let xs: Vec<&String> = any
                        .iter()
                        .filter(|p| br.tree[*p].kind != Kind::Link && !p.rsplit('/').next().unwrap().starts_with('s'))
                        .collect();
                    if !xs.is_empty() {
                        let p = xs[rng.below(xs.len())].clone();
                        if br.tree[&p].kind == Kind::Chr && h.getattr(&p).await.unwrap().nlink > 1 {
                            continue;
                        }
                        let nm = if br.tree[&p].kind == Kind::Chr {
                            "trusted.overlay.origin"
                        } else {
                            [
                                "user.a",
                                "user.b",
                                "user.c",
                                "user.d",
                                "trusted.t",
                                "trusted.overlay.opaque",
                                "trusted.overlay.impure",
                            ][rng.below(7)]
                        };
                        let present = br.tree[&p].x.get(nm).cloned();
                        let ino = h.resolve(&p).await.unwrap();
                        if op < 12 {
                            let len = [0usize, 1, 5, 200][rng.below(4)];
                            let val = rng.bytes(len);
                            let flags = [0u32, 0, 1, 2][rng.below(4)];
                            let want: R<()> = if flags == 1 && present.is_some() {
                                Err(17)
                            } else if flags == 2 && present.is_none() {
                                Err(61)
                            } else {
                                Ok(())
                            };
                            let got = h.setx(ino, nm, &val, flags).await;
                            if got != want {
                                t.ok(
                                    false,
                                    format!(
                                        "step {step}: setxattr {p} {nm} flags {flags}: server {got:?}, model {want:?}"
                                    ),
                                );
                                return t;
                            }
                            if want.is_ok() {
                                br.tree.get_mut(&p).unwrap().x.insert(nm.to_string(), val);
                            }
                            bump!("setxattr");
                        } else if op == 12 {
                            let want: R<()> = if present.is_some() { Ok(()) } else { Err(61) };
                            let got = h.rmx(ino, nm).await;
                            if got != want {
                                t.ok(
                                    false,
                                    format!("step {step}: removexattr {p} {nm}: server {got:?}, model {want:?}"),
                                );
                                return t;
                            }
                            br.tree.get_mut(&p).unwrap().x.remove(nm);
                            bump!("removexattr");
                        } else {
                            // read side: size probe, exact buffer, one byte short (ERANGE), absent name
                            match &present {
                                Some(val) => {
                                    let a = h.getx(ino, nm, 0).await;
                                    if a != Ok((vec![], val.len() as u32)) {
                                        t.ok(
                                            false,
                                            format!(
                                                "step {step}: getxattr probe {p} {nm}: {a:?}, model len {}",
                                                val.len()
                                            ),
                                        );
                                        return t;
                                    }
                                    let b2 = h.getx(ino, nm, (val.len() as u32).max(1)).await;
                                    if b2 != Ok((val.clone(), val.len() as u32)) {
                                        t.ok(false, format!("step {step}: getxattr exact {p} {nm}: {b2:?}"));
                                        return t;
                                    }
                                    if !val.is_empty() {
                                        let e = h.getx(ino, nm, val.len() as u32 - 1).await;
                                        if e.map(|x| x.1) != Err(34) {
                                            t.ok(
                                                false,
                                                format!("step {step}: getxattr short buffer {p} {nm} must be ERANGE"),
                                            );
                                            return t;
                                        }
                                    }
                                }
                                None => {
                                    let a = h.getx(ino, nm, 0).await.map(|x| x.1);
                                    if a != Err(61) {
                                        t.ok(
                                            false,
                                            format!("step {step}: getxattr absent {p} {nm}: {a:?}, want ENODATA"),
                                        );
                                        return t;
                                    }
                                }
                            }
                            bump!("getxattr");
                        }
                    }
                }
                14 => {
                    // overlay: a whiteout node (mknod c 0:0) at a fresh name
                    let p = fresh(br, &mut rng);
                    h.mknod_wo(&p).await.unwrap();
                    br.tree.insert(
                        p,
                        Node {
                            x: BTreeMap::new(),
                            kind: Kind::Chr,
                            mode: 0,
                            uid: 0,
                            gid: 0,
                            data: vec![],
                        },
                    );
                    bump!("whiteout");
                }
                15 => {
                    // overlay workdir pattern: a fresh whiteout created at the root (the workdir), renamed over an existing file or whiteout of the upper
                    let reps: Vec<String> = any
                        .iter()
                        .filter(|p| matches!(br.tree[*p].kind, Kind::File | Kind::Chr))
                        .cloned()
                        .collect();
                    if !reps.is_empty() {
                        let p = reps[rng.below(reps.len())].clone();
                        br.next_name += 1;
                        let w = format!("/ow{}_{}", pick.to_lowercase(), br.next_name);
                        h.mknod_wo(&w).await.unwrap();
                        h.mv(&w, &p).await.unwrap();
                        br.tree.insert(
                            p,
                            Node {
                                x: BTreeMap::new(),
                                kind: Kind::Chr,
                                mode: 0,
                                uid: 0,
                                gid: 0,
                                data: vec![],
                            },
                        );
                        bump!("whiteout-over");
                    }
                }
                16 => {
                    // overlay: remove a whiteout
                    let ws: Vec<String> = any.iter().filter(|p| br.tree[*p].kind == Kind::Chr).cloned().collect();
                    if !ws.is_empty() {
                        let p = ws[rng.below(ws.len())].clone();
                        h.rm(&p).await.unwrap();
                        br.tree.remove(&p);
                        bump!("whiteout-rm");
                    }
                }
                17 => {
                    // overlay: hardlink a whiteout (a cached node) under a workdir name; both branches may later clean the workdir name
                    let ws: Vec<String> = any.iter().filter(|p| br.tree[*p].kind == Kind::Chr).cloned().collect();
                    if !ws.is_empty() {
                        let p = ws[rng.below(ws.len())].clone();
                        br.next_name += 1;
                        let w = format!("/ow{}_{}", pick.to_lowercase(), br.next_name);
                        h.ln(&p, &w).await.unwrap();
                        let shared = br.tree[&p].x.clone();
                        br.tree.insert(
                            w,
                            Node {
                                x: shared,
                                kind: Kind::Chr,
                                mode: 0,
                                uid: 0,
                                gid: 0,
                                data: vec![],
                            },
                        );
                        bump!("whiteout-link");
                    }
                }
                18 => {
                    // overlay: RENAME_EXCHANGE of two whiteouts (identical nodes: the tree must not change)
                    let ws: Vec<String> = any.iter().filter(|p| br.tree[*p].kind == Kind::Chr).cloned().collect();
                    if ws.len() >= 2 {
                        let a = ws[rng.below(ws.len())].clone();
                        let b = ws[rng.below(ws.len())].clone();
                        if a != b {
                            h.mv2(&a, &b, 2).await.unwrap();
                            let (na, nb) = (br.tree.remove(&a).unwrap(), br.tree.remove(&b).unwrap());
                            br.tree.insert(a, nb);
                            br.tree.insert(b, na);
                            bump!("whiteout-exchange");
                        }
                    }
                }
                19 => {
                    // overlay: RENAME_WHITEOUT of a whiteout onto a fresh or existing whiteout name (old name keeps a whiteout)
                    let ws: Vec<String> = any.iter().filter(|p| br.tree[*p].kind == Kind::Chr).cloned().collect();
                    if !ws.is_empty() {
                        let a = ws[rng.below(ws.len())].clone();
                        let b = fresh(br, &mut rng);
                        if br.tree.get(&b).is_none_or(|n| n.kind == Kind::Chr) {
                            let moved = br.tree[&a].x.clone();
                            h.mv2(&a, &b, 4).await.unwrap();
                            br.tree.insert(
                                b,
                                Node {
                                    x: moved,
                                    kind: Kind::Chr,
                                    mode: 0,
                                    uid: 0,
                                    gid: 0,
                                    data: vec![],
                                },
                            );
                            br.tree.insert(
                                a,
                                Node {
                                    x: BTreeMap::new(),
                                    kind: Kind::Chr,
                                    mode: 0,
                                    uid: 0,
                                    gid: 0,
                                    data: vec![],
                                },
                            );
                            bump!("whiteout-rename-wo");
                        }
                    }
                }
                _ => {
                    // rmdir an empty directory
                    if let Some(d) = dirs.iter().find(|d| !br.tree.keys().any(|p| parent(p) == d.as_str())) {
                        h.rmdir(d).await.unwrap();
                        br.tree.remove(d);
                        bump!("rmdir");
                    }
                }
            }
            let got = h.tree().await;
            let want = render(&br.tree);
            if got != want {
                t.ok(
                    false,
                    format!(
                        "step {step}: tree of {pick} differs from the model: {}",
                        first_diff(&got, &want)
                    ),
                );
                return t;
            }
        } else if r < t_commit {
            let mut cl = c.clone();
            let id = cl.commit(&pick).await.unwrap();
            let br = brs.get_mut(&pick).unwrap();
            nodes.push(CommitNode {
                tree: br.tree.clone(),
                p1: Some(br.last),
                p2: None,
            });
            br.last = nodes.len() - 1;
            snaps.push((id, br.tree.clone()));
            bump!("commit");
        } else if r < t_commit + 7 && brs.len() < nbranch {
            let name = format!("B{}", brs.len());
            let mut cl = c.clone();
            cl.fork(&pick, &name).await.unwrap();
            let src = brs.get_mut(&pick).unwrap();
            nodes.push(CommitNode {
                tree: src.tree.clone(),
                p1: Some(src.last),
                p2: None,
            });
            src.last = nodes.len() - 1;
            let nb = Br {
                tree: src.tree.clone(),
                last: src.last,
                next_name: src.next_name,
            };
            brs.insert(name, nb);
            bump!("fork");
        } else if brs.len() > 1 {
            let others: Vec<String> = names.iter().filter(|n| **n != pick).cloned().collect();
            let dst = others[rng.below(others.len())].clone();
            let src = pick.clone();
            let mut cl = c.clone();
            let before_dst = c.with(if dst == "main" { "" } else { &dst }).tree().await;
            // diagnostics: inode numbers of every whiteout path on both sides before the merge
            let mut pre: BTreeMap<String, (Option<u64>, Option<u64>)> = BTreeMap::new();
            if ovl() {
                for (side, nm) in [(0, &src), (1, &dst)] {
                    let mut hh = c.with(if nm == "main" { "" } else { nm });
                    let paths: Vec<String> = brs[nm]
                        .tree
                        .iter()
                        .filter(|(_, n)| n.kind == Kind::Chr)
                        .map(|(p, _)| p.clone())
                        .collect();
                    for p in paths {
                        if let Ok(i) = hh.resolve(&p).await {
                            let e = pre.entry(p).or_default();
                            if side == 0 {
                                e.0 = Some(i);
                            } else {
                                e.1 = Some(i);
                            }
                        }
                    }
                }
            }
            let resp = match cl.merge(&src, &dst).await {
                Ok(r) => r,
                Err(e) => {
                    t.ok(false, format!("step {step}: merge {src}->{dst} error {e}"));
                    return t;
                }
            };
            let (s_last, d_last) = (brs[&src].last, brs[&dst].last);
            let cs = {
                nodes.push(CommitNode {
                    tree: brs[&src].tree.clone(),
                    p1: Some(s_last),
                    p2: None,
                });
                nodes.len() - 1
            };
            let bases = lcas(&nodes, cs, d_last);
            let base_ix = bases.first().copied().unwrap_or(0);
            let expect = if bases.len() > 1 && (resp.up_to_date || resp.fast_forwarded) {
                Ok(if resp.up_to_date {
                    brs[&dst].tree.clone()
                } else {
                    brs[&src].tree.clone()
                })
            } else if bases.len() > 1 {
                Err(format!("ambiguous merge base ({} common ancestors)", bases.len()))
            } else {
                oracle(&nodes[base_ix].tree, &brs[&dst].tree, &brs[&src].tree)
            };
            let mut dh = c.with(if dst == "main" { "" } else { &dst });
            let after = dh.tree().await;
            match (&expect, resp.applied) {
                (Ok(want), true) => {
                    if resp.up_to_date {
                        bump!("merge-uptodate");
                        nodes.pop();
                    } else {
                        brs.get_mut(&src).unwrap().last = cs;
                        if resp.fast_forwarded {
                            bump!("merge-ff");
                        } else {
                            bump!("merge");
                            nodes.push(CommitNode {
                                tree: brs[&dst].tree.clone(),
                                p1: Some(d_last),
                                p2: None,
                            });
                        }
                        let ct = if resp.fast_forwarded { d_last } else { nodes.len() - 1 };
                        nodes.push(CommitNode {
                            tree: want.clone(),
                            p1: Some(ct),
                            p2: Some(cs),
                        });
                        let sn = brs[&src].next_name;
                        let b = brs.get_mut(&dst).unwrap();
                        b.tree = want.clone();
                        b.last = nodes.len() - 1;
                        b.next_name = b.next_name.max(sn);
                    }
                    let want_r = render(&brs[&dst].tree);
                    if after != want_r {
                        let fd = first_diff(&after, &want_r);
                        let pth = fd.split(|c| c == ':' || c == ' ').next().unwrap_or("").to_string();
                        let mut ino_diag = String::new();
                        if ovl() {
                            let mut hh = c.with(if dst == "main" { "" } else { &dst });
                            if let Ok(i) = hh.resolve(&pth).await {
                                let xs = hh.xsuffix(i).await;
                                let (si, di) = pre.get(&pth).copied().unwrap_or_default();
                                let which: Vec<String> = pre
                                    .iter()
                                    .filter(|(_, v)| v.1 == Some(i) || v.0 == Some(i))
                                    .map(|(p, v)| format!("{p}(theirs-ino {:?}, ours-ino {:?})", v.0, v.1))
                                    .collect();
                                ino_diag = format!(
                                    " | INO result {i} xattrs{xs}; theirs-before ino {si:?}, ours-before ino {di:?}; whiteout paths that had this ino before the merge: {which:?}"
                                );
                            }
                        }
                        t.ok(false, format!("step {step}: merge {src}->{dst} result differs from the reference: {fd}{ino_diag} (ff={}) | path {pth}: base[{}] ours-before[{}] theirs[{}] model-result[{}]", resp.fast_forwarded, dig(&nodes[base_ix].tree, &pth), before_dst.get(&pth).cloned().unwrap_or_default(), dig(&brs[&src].tree, &pth), dig(&brs[&dst].tree, &pth)));
                        return t;
                    }
                }
                (Err(why), false) => {
                    bump!("merge-refused");
                    if after != before_dst {
                        t.ok(
                            false,
                            format!("step {step}: refused merge {src}->{dst} changed the target"),
                        );
                        return t;
                    }
                    // the server froze both sides: keep the DAG in step
                    brs.get_mut(&src).unwrap().last = cs;
                    nodes.push(CommitNode {
                        tree: brs[&dst].tree.clone(),
                        p1: Some(d_last),
                        p2: None,
                    });
                    brs.get_mut(&dst).unwrap().last = nodes.len() - 1;
                    if step % 20 == 0 {
                        println!("      refused as expected: {why}");
                    }
                }
                (Ok(_), false)
                    if !resp.conflicts.is_empty()
                        && resp.conflicts.iter().all(|x| {
                            (x.reason.starts_with("rename vs rename") || x.reason.starts_with("delete vs modify"))
                                && (brs[&src].tree.get(&x.path).is_some_and(|n| n.kind == Kind::Chr)
                                    || brs[&dst].tree.get(&x.path).is_some_and(|n| n.kind == Kind::Chr))
                        }) =>
                {
                    // intended: whiteout inodes are identity tracked; a whiteout moved on both sides, or a hardlink name added next to a deleted last link, is refused
                    bump!("merge-refused-whiteout-identity");
                    if after != before_dst {
                        t.ok(
                            false,
                            format!("step {step}: refused merge {src}->{dst} changed the target"),
                        );
                        return t;
                    }
                    brs.get_mut(&src).unwrap().last = cs;
                    nodes.push(CommitNode {
                        tree: brs[&dst].tree.clone(),
                        p1: Some(d_last),
                        p2: None,
                    });
                    brs.get_mut(&dst).unwrap().last = nodes.len() - 1;
                }
                (Ok(want), false) => {
                    let dig = |tr: &Tree, p: &str| {
                        tr.get(p).map_or("-".to_string(), |n| {
                            format!(
                                "{:?} {:o} {}/{} len={} h={:x}",
                                n.kind,
                                n.mode,
                                n.uid,
                                n.gid,
                                n.data.len(),
                                fnv(&n.data)
                            )
                        })
                    };
                    let detail: Vec<String> = resp
                        .conflicts
                        .iter()
                        .map(|x| {
                            format!(
                                "{}:{} base[{}] ours[{}] theirs[{}]",
                                x.path,
                                x.reason,
                                dig(&nodes[base_ix].tree, &x.path),
                                dig(&brs[&dst].tree, &x.path),
                                dig(&brs[&src].tree, &x.path)
                            )
                        })
                        .collect();
                    t.ok(false, format!("step {step}: merge {src}->{dst} REFUSED but the reference merges cleanly (changed {} paths): {detail:?}", want.len()));
                    return t;
                }
                (Err(why), true) => {
                    let dig = |tr: &Tree, p: &str| {
                        tr.get(p).map_or("-".to_string(), |n| {
                            format!(
                                "{:?} {:o} {}/{} len={} h={:x} x={:?}",
                                n.kind,
                                n.mode,
                                n.uid,
                                n.gid,
                                n.data.len(),
                                fnv(&n.data),
                                n.x.iter().map(|(k, v)| format!("{k}={:x}", fnv(v))).collect::<Vec<_>>()
                            )
                        })
                    };
                    let p = why.split(':').next().unwrap_or("");
                    t.ok(false, format!("step {step}: merge {src}->{dst} APPLIED but the reference refuses: {why} | base[{}] ours[{}] theirs[{}]", dig(&nodes[base_ix].tree, p), dig(&brs[&dst].tree, p), dig(&brs[&src].tree, p)));
                    return t;
                }
            }
        }
        if trace {
            println!("      step {step} {pick} {last_op}");
        }
        // isolation: every other branch and every snapshot is untouched
        if step % 7 == 0 || step + 1 == steps {
            for (n, b) in &brs {
                let got = c.with(if n == "main" { "" } else { n }).tree().await;
                if got != render(&b.tree) {
                    t.ok(
                        false,
                        format!(
                            "step {step}: branch {n} differs from the model: {}",
                            first_diff(&got, &render(&b.tree))
                        ),
                    );
                    return t;
                }
            }
            for (id, tr) in &snaps {
                let got = c.with(id).tree().await;
                if got != render(tr) {
                    t.ok(
                        false,
                        format!("step {step}: snapshot {id} changed: {}", first_diff(&got, &render(tr))),
                    );
                    return t;
                }
            }
        }
    }
    println!("      operations: {stats:?}");
    t.ok(
        true,
        format!("{steps} steps on up to {nbranch} branches agree with the reference (seed {seed})"),
    );
    t
}
fn dig(tr: &Tree, p: &str) -> String {
    tr.get(p).map_or("-".to_string(), |n| {
        format!(
            "{:?} {:o} {}/{} len={} h={:x} x={:?}",
            n.kind,
            n.mode,
            n.uid,
            n.gid,
            n.data.len(),
            fnv(&n.data),
            n.x.iter().map(|(k, v)| format!("{k}={:x}", fnv(v))).collect::<Vec<_>>()
        )
    })
}
fn first_diff(a: &BTreeMap<String, String>, b: &BTreeMap<String, String>) -> String {
    for (k, v) in a {
        match b.get(k) {
            None => return format!("{k} only on the server ({v})"),
            Some(w) if w != v => return format!("{k}: server {v} / model {w}"),
            _ => {}
        }
    }
    for k in b.keys() {
        if !a.contains_key(k) {
            return format!("{k} only in the model");
        }
    }
    "?".into()
}

/// Crash test, two processes: `KILLMERGE=prep` builds a divergent merge and starts it (the caller kills the server meanwhile), `KILLMERGE=verify` checks the volume afterwards.
async fn killmerge(base: &B, vol: &str, mode: &str, files: usize) -> T {
    let mut t = T::new("killmerge: server killed in the middle of a merge");
    let mut c = base.clone();
    c.vol = vol.into();
    let mut m = c.with("");
    let state = std::env::var("KILLSTATE").unwrap_or("/tmp/killmerge.state".into());
    let digest = |tr: &BTreeMap<String, String>| fnv(format!("{tr:?}").as_bytes());
    if mode == "prep" {
        m.put("/seed", b"s").await.unwrap();
        c.fork("main", "A").await.unwrap();
        bulk_put(&c, "A", files, 1000, "a").await;
        m.put("/main-side", b"m").await.unwrap();
        let before = m.tree().await;
        std::fs::write(&state, format!("{} {}\n", digest(&before), before.len())).unwrap();
        println!("READY");
        let r = c.merge("A", "main").await;
        println!(
            "      merge returned: {:?}",
            r.map(|x| (x.applied, x.elapsed_ms)).map_err(|e| e.code())
        );
    } else {
        let st = std::fs::read_to_string(&state).unwrap();
        let mut it = st.split_whitespace();
        let (d0, n0): (u64, usize) = (it.next().unwrap().parse().unwrap(), it.next().unwrap().parse().unwrap());
        let tr = m.tree().await;
        let untouched = digest(&tr) == d0;
        let merged = tr.len() == n0 + files + usize::from(!tr.contains_key("/d0"));
        t.note(format!(
            "main has {} entries (before {n0}): untouched={untouched} fully-merged-ish={merged}",
            tr.len()
        ));
        t.ok(
            untouched || tr.keys().filter(|k| k.contains("/a")).count() >= files,
            "main is either exactly as before or fully merged (never partial)",
        );
        let w = tokio::time::timeout(std::time::Duration::from_secs(60), m.put("/after-crash", b"1")).await;
        t.ok(
            matches!(w, Ok(Ok(_))),
            "main is writable after the crash (the stale lock is ignored)",
        );
        let r = c.merge("A", "main").await;
        t.ok(
            r.as_ref().is_ok_and(|x| x.applied),
            format!(
                "merging again works: {:?}",
                r.map(|x| (x.applied, x.up_to_date, x.fast_forwarded))
                    .map_err(|e| e.to_string())
            ),
        );
        let tr2 = m.tree().await;
        t.ok(
            tr2.keys().filter(|k| k.contains("/a")).count() >= files && tr2.contains_key("/after-crash"),
            "after the second merge every file of A is on main, plus the write after the crash",
        );
    }
    t
}

/// Tenant isolation: signed tokens (run with ONLY=iso). Needs a server started with BLOOMD_TOKEN_PUBKEYS_FILE=$ISO_PUBFILE holding only the public line of key k1
/// (make keys k1 and k2 with `bloom-mint keygen`). env: ISO_KEY1/ISO_KEY2 (pkcs8 private key files), ISO_PUBFILE (the server's public key file: the test rewrites it),
/// ISO_PUB2 (file with the public line of key 2), ISO_PID (server pid, for the SIGHUP reloads), ISO_STATIC (static token), ISO_MODE (on|off: the server's
/// BLOOMD_STATIC_TOKEN), METRICS (host:port of the metrics listener).
async fn t_iso(base: &B, prefix: &str) -> T {
    use auth::{Claims, mint};
    let mut t = T::new("iso: signed per-volume tokens (isolation, expiry, tampering, rotation, client_id binding)");
    let (va, vb, vc) = (
        format!("{prefix}-isoa"),
        format!("{prefix}-isob"),
        format!("{prefix}-isoc"),
    );
    let env = |k: &str| std::env::var(k).unwrap_or_default();
    let mode_on = env("ISO_MODE") != "off";
    let key1 = std::fs::read(env("ISO_KEY1")).expect("ISO_KEY1");
    let key2 = std::fs::read(env("ISO_KEY2")).expect("ISO_KEY2");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let tok = |key: &[u8], kid: &str, sub: &str, vols: &[&str], mode: &str, iat: i64, exp: i64| {
        mint(
            key,
            &Claims {
                v: 2,
                kid: kid.into(),
                sub: sub.into(),
                vols: vols.iter().map(|s| (*s).into()).collect(),
                mode: mode.into(),
                iat,
                exp,
                admin: false,
            },
        )
        .unwrap()
    };
    let with = |token: &str, vol: &str, sess: &str| {
        let mut b = base.clone();
        b.token = token.to_string();
        b.vol = vol.to_string();
        b.sess = sess.to_string();
        b
    };
    let code = |r: Result<(), i32>| r;
    let _ = code;
    let ta = tok(&key1, "k1", "tenant-a", &[&va], "rw", now - 10, now + 86400);
    let tb = tok(&key1, "k1", "tenant-b", &[&vb], "rw", now - 10, now + 86400);
    let ta_ro = tok(&key1, "k1", "tenant-a", &[&va], "ro", now - 10, now + 86400);
    let t_expired = tok(&key1, "k1", "tenant-a", &[&va], "rw", now - 7200, now - 3600);
    let t_future = tok(&key1, "k1", "tenant-a", &[&va], "rw", now + 3600, now + 7200);
    let st = |r: &Result<tonic::Response<Attr>, Status>| r.as_ref().err().map(tonic::Status::code);
    // --- own volume works end to end (provisioning on first use: the token names the volume)
    let mut a = with(&ta, &va, "");
    t.ok(
        a.put("/hello", b"a").await.is_ok(),
        "tenant A writes in its own volume (first use provisions it)",
    );
    t.ok(a.cat("/hello").await.ok().as_deref() == Some(b"a"), "and reads it back");
    // --- another tenant's volume
    let ino = a.resolve("/hello").await.unwrap();
    let mut a_on_b = with(&ta, &vb, "");
    let r = a_on_b
        .c
        .get_attr(a_on_b.rq(GetAttrReq { ctx: a_on_b.ctx(), ino }))
        .await;
    t.ok(
        st(&r) == Some(tonic::Code::NotFound),
        format!("A's token on B's volume -> NotFound ({:?})", st(&r)),
    );
    t.ok(
        a_on_b.put("/x", b"x").await.is_err() && a_on_b.fork("main", "evil").await.is_err(),
        "A cannot write, fork or provision in B's volume",
    );
    let mut b = with(&tb, &vb, "");
    t.ok(
        b.put("/mine", b"b").await.is_ok() && b.cat("/hello").await.is_err(),
        "tenant B works in its own volume and does not see A's file",
    );
    let mut b_on_a = with(&tb, &va, "");
    let r = b_on_a.merge("main", "main").await;
    t.ok(
        r.as_ref().err().map(tonic::Status::code) == Some(tonic::Code::NotFound),
        "B cannot merge / diff / list on A's volume (NotFound)",
    );
    let r = b_on_a
        .c
        .list_branches(b_on_a.rq(ListBranchesReq { ctx: b_on_a.ctx() }))
        .await;
    t.ok(
        r.as_ref().err().map(tonic::Status::code) == Some(tonic::Code::NotFound),
        "ListBranches of another tenant's volume -> NotFound",
    );
    // --- the tenant owns its branches: fork, write, commit, merge, diff inside its own volume
    a.fork("main", "feature").await.unwrap();
    let mut af = with(&ta, &va, "feature");
    af.put("/feature-file", b"f").await.unwrap();
    af.commit("feature").await.unwrap();
    let m = a.merge("feature", "main").await;
    t.ok(
        m.as_ref().is_ok_and(|m| m.applied),
        format!(
            "A forks, writes, commits and merges into its own main: {:?}",
            m.as_ref().map(|m| (m.applied, m.fast_forwarded)).map_err(|e| e.code())
        ),
    );
    t.ok(
        a.cat("/feature-file").await.ok().as_deref() == Some(b"f"),
        "the merged file is on main",
    );
    let d =
        a.c.diff(a.rq(DiffReq {
            ctx: a.ctx(),
            ref_a: "main".into(),
            ref_b: "feature".into(),
            limit: 0,
            cursor: String::new(),
        }))
        .await;
    t.ok(d.is_ok(), "A can diff its branches");
    // --- read-only token
    let mut ro = with(&ta_ro, &va, "");
    t.ok(
        ro.cat("/hello").await.is_ok() && ro.tree().await.contains_key("/hello"),
        "ro token: reads work",
    );
    let denied = |r: Result<(), i32>| r.is_err();
    t.ok(
        denied(ro.put("/ro-write", b"x").await.map(|_| ()))
            && denied(ro.mkdirp("/rodir").await.map(|_| ()))
            && denied(ro.rm("/hello").await)
            && denied(ro.mv("/hello", "/h2").await)
            && denied(ro.write_at("/hello", 0, b"z", false).await)
            && denied(ro.trunc("/hello", 0).await),
        "ro token: create, mkdir, unlink, rename, write, truncate all refused",
    );
    t.ok(
        ro.fork("main", "ro-branch").await.is_err()
            && ro.commit("main").await.is_err()
            && ro.merge("feature", "main").await.is_err(),
        "ro token: fork, commit, merge refused",
    );
    let r =
        ro.c.reserve_inos(ro.rq(ReserveInosReq {
            ctx: ro.ctx(),
            count: 8,
        }))
        .await;
    t.ok(
        r.as_ref().err().map(tonic::Status::code) == Some(tonic::Code::PermissionDenied),
        "ro token: ReserveInos -> PermissionDenied",
    );
    let r =
        ro.c.batch(ro.rq(BatchReq {
            ctx: ro.ctx(),
            batch_seq: 1,
            fence: 1,
            ops: vec![BatchOp {
                op: Some(batch_op::Op::Unlink(NameOp {
                    parent: 1,
                    name: "hello".into(),
                })),
            }],
            client_id: "m".into(),
        }))
        .await;
    t.ok(
        r.as_ref().err().map(tonic::Status::code) == Some(tonic::Code::PermissionDenied),
        "ro token: Batch -> PermissionDenied",
    );
    t.ok(
        a.cat("/hello").await.ok().as_deref() == Some(b"a"),
        "the file is intact after the refused ro writes",
    );
    // --- time window and tampering
    let mut e = with(&t_expired, &va, "");
    let r = e.c.get_attr(e.rq(GetAttrReq { ctx: e.ctx(), ino })).await;
    t.ok(
        st(&r) == Some(tonic::Code::Unauthenticated),
        "expired token -> Unauthenticated",
    );
    let mut f = with(&t_future, &va, "");
    let r = f.c.get_attr(f.rq(GetAttrReq { ctx: f.ctx(), ino })).await;
    t.ok(
        st(&r) == Some(tonic::Code::Unauthenticated),
        "not-yet-valid token -> Unauthenticated",
    );
    // tampered: ro token edited to rw + all volumes, signature kept
    let forged_claims = Claims {
        v: 2,
        kid: "k1".into(),
        sub: "tenant-a".into(),
        vols: vec!["*".into()],
        mode: "rw".into(),
        iat: now - 10,
        exp: now + 86400,
        admin: false,
    };
    let payload = {
        use base64::Engine as _;
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(serde_json::to_vec(&forged_claims).unwrap())
    };
    let forged = format!("bloom2.{payload}.{}", ta_ro.rsplit('.').next().unwrap());
    let mut g = with(&forged, &vb, "");
    let r = g.c.get_attr(g.rq(GetAttrReq { ctx: g.ctx(), ino })).await;
    t.ok(
        st(&r) == Some(tonic::Code::Unauthenticated),
        "tampered claims (ro->rw, A->*) with the old signature -> Unauthenticated",
    );
    let mut sigflip = ta.clone().into_bytes();
    let n = sigflip.len() - 3;
    sigflip[n] = if sigflip[n] == b'A' { b'B' } else { b'A' };
    let mut g = with(&String::from_utf8(sigflip).unwrap(), &va, "");
    let r = g.c.get_attr(g.rq(GetAttrReq { ctx: g.ctx(), ino })).await;
    t.ok(
        st(&r) == Some(tonic::Code::Unauthenticated),
        "tampered signature -> Unauthenticated",
    );
    // --- client_id binding: two tenants sharing a volume use the SAME client_id; neither can touch the other's locks
    let t1 = tok(&key1, "k1", "tenant-a", &[&vc], "rw", now - 10, now + 86400);
    let t2 = tok(&key1, "k1", "tenant-b", &[&vc], "rw", now - 10, now + 86400);
    let (mut c1, mut c2) = (with(&t1, &vc, ""), with(&t2, &vc, ""));
    let fino = c1.put("/locked", b"x").await.unwrap();
    let e1 =
        c1.c.renew_lease(c1.rq(RenewLeaseReq {
            ctx: c1.ctx(),
            client_id: "m1".into(),
        }))
        .await
        .unwrap()
        .into_inner()
        .lease_epoch;
    let e2 =
        c2.c.renew_lease(c2.rq(RenewLeaseReq {
            ctx: c2.ctx(),
            client_id: "m1".into(),
        }))
        .await
        .unwrap()
        .into_inner()
        .lease_epoch;
    let lock = |c: &B, epoch: u64, owner: u64| SetLockReq {
        ctx: c.ctx(),
        ino: fino,
        client_id: "m1".into(),
        lease_epoch: epoch,
        owner,
        cls: LockClass::LcPosix as i32,
        r#type: LockType::LtWrite as i32,
        start: 0,
        end: 10,
        pid: 1,
    };
    let g1 = c1.c.set_lock(c1.rq(lock(&c1, e1, 7))).await.unwrap().into_inner();
    t.ok(g1.granted, "tenant A (client m1) takes a write lock");
    let g2 = c2.c.set_lock(c2.rq(lock(&c2, e2, 8))).await.unwrap().into_inner();
    t.ok(
        !g2.granted && g2.conflict.as_ref().is_some_and(|h| h.client_id.contains("tenant-a")),
        format!(
            "tenant B (also client m1, other owner) conflicts with A's lock instead of sharing its identity: {:?}",
            g2.conflict.as_ref().map(|h| h.client_id.clone())
        ),
    );
    let _ =
        c2.c.release_client(c2.rq(ReleaseClientReq {
            ctx: c2.ctx(),
            client_id: "m1".into(),
        }))
        .await;
    // B's other client m2 (own lease) still collides with A's lock: B's release_client("m1") removed B's rows only
    let e3 =
        c2.c.renew_lease(c2.rq(RenewLeaseReq {
            ctx: c2.ctx(),
            client_id: "m2".into(),
        }))
        .await
        .unwrap()
        .into_inner()
        .lease_epoch;
    let g3 =
        c2.c.set_lock(c2.rq(SetLockReq {
            ctx: c2.ctx(),
            ino: fino,
            client_id: "m2".into(),
            lease_epoch: e3,
            owner: 9,
            cls: LockClass::LcPosix as i32,
            r#type: LockType::LtWrite as i32,
            start: 0,
            end: 10,
            pid: 1,
        }))
        .await
        .unwrap()
        .into_inner();
    t.ok(
        !g3.granted,
        "after tenant B released ITS client m1, tenant A's lock still blocks (B's release only touched B's namespace)",
    );
    let rel =
        c1.c.release_client(c1.rq(ReleaseClientReq {
            ctx: c1.ctx(),
            client_id: "m1".into(),
        }))
        .await;
    let g4 =
        c2.c.set_lock(c2.rq(SetLockReq {
            ctx: c2.ctx(),
            ino: fino,
            client_id: "m2".into(),
            lease_epoch: e3,
            owner: 9,
            cls: LockClass::LcPosix as i32,
            r#type: LockType::LtWrite as i32,
            start: 0,
            end: 10,
            pid: 1,
        }))
        .await
        .unwrap()
        .into_inner();
    t.ok(
        rel.is_ok() && g4.granted,
        "A releasing its own client m1 frees the range for B's m2",
    );
    // --- static token
    let mut s = with(&env("ISO_STATIC"), &va, "");
    let r = s.getattr("/hello").await;
    if mode_on {
        t.ok(
            r.is_ok(),
            "BLOOMD_STATIC_TOKEN=on: the static token still works (operator, every volume)",
        );
    } else {
        t.ok(r.is_err(), "BLOOMD_STATIC_TOKEN=off: the static token is refused");
    }
    // --- metrics port carries no volume id
    let m = scrape_text(&env("METRICS")).await;
    let leak: Vec<&str> = m
        .lines()
        .filter(|l| l.contains(&va) || l.contains(&vb))
        .take(3)
        .collect();
    t.ok(
        !m.is_empty() && leak.is_empty(),
        format!(
            "metrics text ({} bytes) contains no volume id (leaks: {:?})",
            m.len(),
            leak
        ),
    );
    // --- key rotation (last: it kills the k1 tokens)
    let t_k2 = tok(&key2, "k2", "tenant-a", &[&va], "rw", now - 10, now + 86400);
    let mut k = with(&t_k2, &va, "");
    let r = k.c.get_attr(k.rq(GetAttrReq { ctx: k.ctx(), ino })).await;
    t.ok(
        st(&r) == Some(tonic::Code::Unauthenticated),
        "token of a key the server does not know yet (k2) -> Unauthenticated",
    );
    let pubfile = env("ISO_PUBFILE");
    let line2 = std::fs::read_to_string(env("ISO_PUB2")).unwrap();
    let orig = std::fs::read_to_string(&pubfile).unwrap();
    std::fs::write(&pubfile, format!("{orig}{line2}")).unwrap();
    let _ = std::process::Command::new("kill")
        .args(["-HUP", &env("ISO_PID")])
        .status();
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
    let r = k.c.get_attr(k.rq(GetAttrReq { ctx: k.ctx(), ino })).await;
    t.ok(r.is_ok(), "rotation: after SIGHUP with both keys the k2 token works");
    let r = a.c.get_attr(a.rq(GetAttrReq { ctx: a.ctx(), ino })).await;
    t.ok(r.is_ok(), "...and the k1 token still works");
    std::fs::write(&pubfile, &line2).unwrap();
    let _ = std::process::Command::new("kill")
        .args(["-HUP", &env("ISO_PID")])
        .status();
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
    let r = a.c.get_attr(a.rq(GetAttrReq { ctx: a.ctx(), ino })).await;
    t.ok(
        st(&r) == Some(tonic::Code::Unauthenticated),
        "key k1 retired: its tokens are refused",
    );
    let r = k.c.get_attr(k.rq(GetAttrReq { ctx: k.ctx(), ino })).await;
    t.ok(r.is_ok(), "...k2 tokens keep working");
    std::fs::write(&pubfile, "this is not a key file\n").unwrap();
    let _ = std::process::Command::new("kill")
        .args(["-HUP", &env("ISO_PID")])
        .status();
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
    let r = k.c.get_attr(k.rq(GetAttrReq { ctx: k.ctx(), ino })).await;
    t.ok(r.is_ok(), "a bad key file on reload keeps the previous key set");
    t
}
async fn scrape_text(addr: &str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let Ok(mut s) = tokio::net::TcpStream::connect(addr).await else {
        return String::new();
    };
    let _ = s.write_all(b"GET /metrics HTTP/1.0\r\n\r\n").await;
    let mut b = String::new();
    let _ = s.read_to_string(&mut b).await;
    b
}

/// Writer stall during a merge: per size N, a writer on the TARGET (main) and a control writer on another branch keep writing small files (one per ~20 ms) while A (N files) is merged into main.
/// Reports the merge time and, per writer, the writes, the longest stall and the number of writes slower than 100 ms. env: STALL_SIZES (50,1000,10000).
async fn t_stall(base: &B, prefix: &str) -> T {
    let mut t = T::new("stall: writer latency on the merge target vs another branch while a merge runs");
    // STALL_WRITER=edit: the writer on the TARGET keeps EDITING one file that was created on the target since the fork (the merge sees it as a candidate
    // it merely looks at) instead of creating new files
    let edit_shape = std::env::var("STALL_WRITER").is_ok_and(|v| v == "edit");
    let writers_on = std::env::var("STALL_WRITERS").map_or(true, |v| v != "0"); // 0 = idle target (the fixed cost of a merge without any contention)
    let sizes: Vec<usize> = std::env::var("STALL_SIZES")
        .unwrap_or("50,1000".into())
        .split(',')
        .filter_map(|s| s.parse().ok())
        .collect();
    println!(
        "      {:>7} {:>10} | {:>8} {:>9} {:>9} {:>8} | {:>8} {:>9} {:>9} {:>8}",
        "files", "merge ms", "main wr", "max ms", "p50 ms", ">100ms", "ctrl wr", "max ms", "p50 ms", ">100ms"
    );
    for n in sizes {
        let vol = format!("{prefix}-stall{n}");
        let mut c = base.clone();
        c.vol = vol.clone();
        let mut m = c.with("");
        for d in 0..100 {
            m.mkdirp(&format!("/d{d}")).await.unwrap();
        }
        m.put("/seed", b"s").await.unwrap();
        c.fork("main", "A").await.unwrap();
        c.fork("main", "CTRL").await.unwrap();
        bulk_put(&c, "A", n, 1000, "a").await;
        m.put("/main-side", b"m").await.unwrap(); // diverge: a real merge, not a fast-forward
        if edit_shape {
            m.put("/wedit", b"e0").await.unwrap();
        } // created on the target since the fork
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mk = |sess: &'static str, tag: &'static str| {
            let (mut w, stop) = (c.with(sess), stop.clone());
            tokio::spawn(async move {
                let mut lat = vec![];
                let mut k = 0u32;
                while writers_on && !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    let s = std::time::Instant::now();
                    let r = if edit_shape && tag == "m" {
                        w.put("/wedit", format!("edit-{k}").as_bytes()).await
                    } else {
                        w.put(&format!("/w{tag}/{k}"), b"x").await
                    };
                    lat.push((s.elapsed().as_secs_f64() * 1e3, r.is_err()));
                    k += 1;
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
                lat
            })
        };
        let (wm, wc) = (mk("", "m"), mk("CTRL", "c"));
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let mut cm = c.clone();
        let t0 = std::time::Instant::now();
        let r = cm.merge("A", "main").await;
        let ms = t0.elapsed().as_millis();
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        let (lm, lc) = (wm.await.unwrap(), wc.await.unwrap());
        let stat = |l: &Vec<(f64, bool)>| {
            let mut v: Vec<f64> = l.iter().map(|x| x.0).collect();
            v.sort_by(|a, b| a.partial_cmp(b).unwrap());
            (
                l.len(),
                v.last().copied().unwrap_or(0.0),
                v.get(v.len() / 2).copied().unwrap_or(0.0),
                v.iter().filter(|x| **x > 100.0).count(),
                l.iter().filter(|x| x.1).count(),
            )
        };
        let (a, b) = (stat(&lm), stat(&lc));
        println!(
            "      {:>7} {:>10} | {:>8} {:>9.0} {:>9.1} {:>8} | {:>8} {:>9.0} {:>9.1} {:>8}   merge applied={:?} writer errors main={} ctrl={}",
            n,
            ms,
            a.0,
            a.1,
            a.2,
            a.3,
            b.0,
            b.1,
            b.2,
            b.3,
            r.as_ref().map(|x| (x.applied, x.fast_forwarded)).map_err(|e| e.code()),
            a.4,
            b.4
        );
        if let Ok(x) = &r {
            println!(
                "          phases: {} | server elapsed {} ms, optimistic={}, locked_fallback={}",
                x.phases, x.elapsed_ms, x.optimistic, x.locked_fallback
            );
        }
        t.ok(
            r.as_ref().is_ok_and(|x| x.applied),
            format!("merge of {n} files applied"),
        );
        t.ok(
            a.4 == 0 && b.4 == 0,
            "no writer error on the target or the control branch",
        );
    }
    t
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let a: Vec<String> = std::env::args().collect();
    let token = std::fs::read_to_string(&a[2])?.trim().to_string();
    if std::env::var("OVERLAY").is_ok() {
        OVERLAY.store(true, std::sync::atomic::Ordering::Relaxed);
    }
    if std::env::var("XATTR").is_ok() {
        XATTR.store(true, std::sync::atomic::Ordering::Relaxed);
    }
    let prefix = std::env::var("VOL").unwrap_or_else(|_| format!("brm-{}", std::process::id()));
    let only: Vec<String> = std::env::var("ONLY")
        .unwrap_or_default()
        .split(',')
        .filter(|s| !s.is_empty())
        .map(String::from)
        .collect();
    let want = |n: &str| only.is_empty() || only.iter().any(|x| x == n);
    let base = B {
        c: BloomFsClient::connect(a[1].clone()).await?,
        token,
        vol: String::new(),
        sess: String::new(),
    };
    let mut results: Vec<T> = vec![];
    macro_rules! run {
        ($n:expr, $f:expr) => {
            if want($n) {
                results.push($f(&base, &format!("{prefix}-{}", $n)).await);
            }
        };
    }
    if std::env::var("TAGS").is_ok() && want("tags") {
        results.push(t_tags(&base, &format!("{prefix}-tags")).await);
    }
    run!("ff", t_ff);
    run!("d1", t_d1);
    run!("d2", t_d2);
    run!("d3", t_d3);
    run!("d4", t_d4);
    run!("d5", t_d5);
    run!("d6", t_d6);
    run!("rve", t_rve);
    run!("rvd", t_rvd);
    run!("names", t_names);
    run!("sec", t_sec);
    run!("diff", t_diff);
    run!("d7", t_d7);
    run!("conf", t_conf);
    run!("redo", t_redo);
    run!("del", t_del);
    run!("vol", t_vol);
    if want("wait") && !only.is_empty() {
        let n: usize = std::env::var("WFILES")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(1500);
        results.push(t_wait(&base, &format!("{prefix}-wait"), n).await);
    }
    if std::env::var("RANDOM").is_ok() {
        let seed: u64 = std::env::var("SEED").ok().and_then(|s| s.parse().ok()).unwrap_or(1);
        let steps: usize = std::env::var("STEPS").ok().and_then(|s| s.parse().ok()).unwrap_or(300);
        let nb: usize = std::env::var("BRANCHES").ok().and_then(|s| s.parse().ok()).unwrap_or(3);
        results.push(random_model(&base, &format!("{prefix}-rnd{seed}"), seed, steps, nb).await);
    }
    if let Ok(mode) = std::env::var("KILLMERGE") {
        let n: usize = std::env::var("WFILES")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(3000);
        results.push(killmerge(&base, &prefix, &mode, n).await);
    }
    if only.iter().any(|x| x == "stall") {
        results.push(t_stall(&base, &prefix).await);
    }
    if only.iter().any(|x| x == "iso") {
        results.push(t_iso(&base, &prefix).await);
    }
    for n in std::env::var("SCALE")
        .unwrap_or_default()
        .split(',')
        .filter_map(|s| s.parse::<usize>().ok())
    {
        results.push(t_scale(&base, &format!("{prefix}-scale{n}"), n).await);
    }
    let fails: usize = results.iter().map(|t| t.fails.len()).sum();
    println!(
        "\n================ {fails} failure(s) in {} case(s): {}",
        results.len(),
        results
            .iter()
            .map(|t| format!(
                "{}{}",
                t.name.split(':').next().unwrap(),
                if t.fails.is_empty() { "" } else { "!" }
            ))
            .collect::<Vec<_>>()
            .join(" ")
    );
    if fails > 0 {
        std::process::exit(1);
    }
    Ok(())
}
