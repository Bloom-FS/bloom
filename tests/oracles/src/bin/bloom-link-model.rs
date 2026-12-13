//! Test: Mknod and Link (hard links). Directed cases (every file type with rdev and DT kinds, Link errors, nlink accounting, unlink of one of several
//! names, rename of a name / over another name of the same inode / over a multiply linked file, rmdir interplay, Batch Link, frozen layers, LINK_MAX, rename
//! flags), races (link vs unlink of the last other name, link into a directory being removed, concurrent links), and a random hard-link file model with a
//! byte-array reference (writes/truncates/reads through any of several names, link/unlink/rename of names).
//! usage: bloom-link-model <http://127.0.0.1:PORT> <token-file>   env: VOL, SEED, OPS (hard-link fsx ops, 20000), TRIALS (race trials, 200)
pub mod pb {
    tonic::include_proto!("bloomfs.v1");
}
use pb::bloom_fs_client::BloomFsClient;
use pb::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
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

const S_IFMT: u32 = 0o170000;
const S_IFDIR: u32 = 0o040000;
const S_IFREG: u32 = 0o100000;
const S_IFLNK: u32 = 0o120000;
const S_IFIFO: u32 = 0o010000;
const S_IFCHR: u32 = 0o020000;
const S_IFBLK: u32 = 0o060000;
const S_IFSOCK: u32 = 0o140000;
struct Rep {
    fails: Vec<String>,
}
impl Rep {
    fn ok(&mut self, c: bool, what: String) {
        println!("    [{}] {what}", if c { "ok" } else { "FAIL" });
        if !c {
            self.fails.push(what);
        }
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
    async fn symlink(&mut self, p: u64, n: &str, t: &str) -> R<u64> {
        self.c
            .symlink(self.rq(SymlinkReq {
                ctx: self.ctx(),
                parent: p,
                name: n.into(),
                target: t.into(),
            }))
            .await
            .map(|e| e.into_inner().ino)
            .map_err(|e| en(&e))
    }
    async fn mknod(&mut self, p: u64, n: &str, mode: u32, rdev: u32) -> R<Entry> {
        self.c
            .mknod(self.rq(MknodReq {
                ctx: self.ctx(),
                parent: p,
                name: n.into(),
                mode,
                rdev,
            }))
            .await
            .map(|e| e.into_inner())
            .map_err(|e| en(&e))
    }
    async fn link(&mut self, ino: u64, np: u64, nn: &str) -> R<Attr> {
        self.c
            .link(self.rq(LinkReq {
                ctx: self.ctx(),
                ino,
                new_parent: np,
                new_name: nn.into(),
            }))
            .await
            .map(|e| e.into_inner().attr.unwrap())
            .map_err(|e| en(&e))
    }
    async fn linkr(&mut self, ino: u64, np: u64, nn: &str) -> R<Attr> {
        let mut t = 0;
        loop {
            let r = self.link(ino, np, nn).await;
            match r {
                Err(5) if t < 60 => {
                    t += 1;
                    tokio::time::sleep(std::time::Duration::from_millis(3 * t)).await
                }
                r => return r,
            }
        }
    }
    async fn reserve(&mut self, n: u32) -> Vec<u64> {
        let mut out: Vec<u64> = vec![];
        while out.len() < n as usize {
            let want = (n as usize - out.len()).min(4000) as u32;
            let r = self
                .c
                .reserve_inos(self.rq(ReserveInosReq {
                    ctx: self.ctx(),
                    count: want,
                }))
                .await
                .unwrap()
                .into_inner();
            out.extend(r.first..r.first + u64::from(r.count));
        }
        out
    }
    async fn commit(&mut self) -> String {
        self.c
            .commit(self.rq(CommitReq {
                ctx: self.ctx(),
                branch: "main".into(),
                message: "lk".into(),
            }))
            .await
            .unwrap()
            .into_inner()
            .commit_id
    }
    async fn setsize(&mut self, i: u64, size: u64) -> R<Attr> {
        self.c
            .set_attr(self.rq(SetAttrReq {
                ctx: self.ctx(),
                ino: i,
                mask: 8,
                mode: 0,
                uid: 0,
                gid: 0,
                size,
                atime_ns: 0,
                mtime_ns: 0,
            }))
            .await
            .map(|a| a.into_inner())
            .map_err(|e| en(&e))
    }
    async fn chmod2(&mut self, i: u64, mode: u32) -> R<Attr> {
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
            .map(|a| a.into_inner())
            .map_err(|e| en(&e))
    }
    async fn pread(&mut self, i: u64, off: u64, len: u32) -> R<Vec<u8>> {
        self.c
            .read(self.rq(ReadReq {
                ctx: self.ctx(),
                ino: i,
                offset: off,
                len,
            }))
            .await
            .map(|r| r.into_inner().data)
            .map_err(|e| en(&e))
    }
    async fn page(&mut self, d: u64, plus: bool) -> Vec<DirEntry> {
        self.c
            .read_dir(self.rq(ReadDirReq {
                ctx: self.ctx(),
                ino: d,
                cookie: String::new(),
                limit: 1000,
                plus,
            }))
            .await
            .unwrap()
            .into_inner()
            .entries
    }
    async fn batch(&mut self, cid: &str, ops: Vec<BatchOp>) -> Result<Vec<Option<Attr>>, (i32, i64)> {
        let q = BatchReq {
            ctx: self.ctx(),
            batch_seq: 1,
            fence: 1,
            ops,
            client_id: cid.into(),
        };
        self.c
            .batch(self.rq(q))
            .await
            .map(|r| r.into_inner().results.into_iter().map(|x| x.attr).collect())
            .map_err(|e| {
                (
                    en(&e),
                    e.metadata()
                        .get("x-failed-op")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(-1),
                )
            })
    }
}
fn bnode(parent: u64, name: &str, ino: u64, mode: u32, rdev: u32) -> BatchOp {
    BatchOp {
        op: Some(batch_op::Op::Create(CreateNode {
            rdev,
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
fn blink(ino: u64, np: u64, nn: &str) -> BatchOp {
    BatchOp {
        op: Some(batch_op::Op::Link(LinkOp {
            ino,
            new_parent: np,
            new_name: nn.into(),
        })),
    }
}
fn bren(op: u64, on: &str, np: u64, nn: &str, flags: u32) -> BatchOp {
    BatchOp {
        op: Some(batch_op::Op::Rename(RenameOp {
            old_parent: op,
            old_name: on.into(),
            new_parent: np,
            new_name: nn.into(),
            flags,
        })),
    }
}
async fn nap() {
    tokio::time::sleep(std::time::Duration::from_millis(15)).await
}
async fn whole(g: &mut G, ino: u64) -> R<Vec<u8>> {
    let a = g.getattr(ino).await?;
    let mut out = vec![];
    let mut off = 0u64;
    while off < a.size {
        let d = g.pread(ino, off, 1 << 20).await?;
        if d.is_empty() {
            break;
        }
        off += d.len() as u64;
        out.extend(d);
    }
    Ok(out)
}
fn kind(es: &[DirEntry], n: &str) -> Option<u32> {
    es.iter().find(|e| e.name == n).map(|e| e.kind)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let argv: Vec<String> = std::env::args().collect();
    let token = std::fs::read_to_string(&argv[2])?.trim().to_string();
    let env = |k: &str, d: u64| std::env::var(k).ok().and_then(|s| s.parse().ok()).unwrap_or(d);
    let (seed, ops, trials) = (env("SEED", 1), env("OPS", 20_000) as usize, env("TRIALS", 200) as usize);
    let vol = std::env::var("VOL").unwrap_or_default();
    let mk = || {
        let (url, token, vol) = (argv[1].clone(), token.clone(), vol.clone());
        async move {
            G {
                c: BloomFsClient::connect(url).await.unwrap(),
                token,
                vol,
                sess: String::new(),
            }
        }
    };
    let mut g = mk().await;
    let mut g2 = mk().await;
    let root = g
        .mkdir(1, &format!("lk{}", std::process::id()))
        .await
        .map_err(|e| format!("mkdir {e}"))?;
    let mut r = Rep { fails: vec![] };

    // ------------------------------------------------------------ Mknod
    println!("MKNOD");
    let md = g.mkdir(root, "mknod").await.unwrap();
    for (nm, ty, rdev, dt) in [
        ("fifo", S_IFIFO, 0u32, 1u32),
        ("sock", S_IFSOCK, 0, 12),
        ("chr", S_IFCHR, 0x0103, 2),
        ("blk", S_IFBLK, 0x0801, 6),
        ("reg", S_IFREG, 0, 8),
    ] {
        let e = g.mknod(md, nm, ty | 0o640, rdev).await;
        let want_rdev = if ty == S_IFCHR || ty == S_IFBLK { rdev } else { 0 };
        match e {
            Ok(e) => {
                let a = e.attr.unwrap();
                let la = g.lookup(md, nm).await.map(|x| x.1);
                let ga = g.getattr(e.ino).await;
                r.ok(
                    a.mode == ty | 0o640 && a.rdev == want_rdev && a.nlink == 1 && a.size == 0,
                    format!(
                        "Mknod {nm}: mode {:o} rdev {:#x} nlink {} size {}",
                        a.mode, a.rdev, a.nlink, a.size
                    ),
                );
                r.ok(
                    la.as_ref().map(|x| (x.mode, x.rdev)) == Ok((a.mode, a.rdev))
                        && ga.as_ref().map(|x| (x.mode, x.rdev)) == Ok((a.mode, a.rdev)),
                    format!("{nm}: lookup and getattr return the same type bits and rdev"),
                );
                let (p, pl) = (g.page(md, false).await, g.page(md, true).await);
                r.ok(
                    kind(&p, nm) == Some(dt)
                        && kind(&pl, nm) == Some(dt)
                        && pl
                            .iter()
                            .find(|x| x.name == nm)
                            .and_then(|x| x.attr.as_ref())
                            .map(|a| a.mode & S_IFMT)
                            == Some(ty),
                    format!("{nm}: readdir and readdirplus kind DT {dt}"),
                );
                if ty != S_IFREG {
                    r.ok(g.write(e.ino, 0, b"x").await == Err(22) && g.pread(e.ino, 0, 10).await == Err(22) && g.setsize(e.ino, 0).await.err() == Some(22), format!("{nm}: read, write, truncate by inode are EINVAL (the kernel serves FIFO/socket/device I/O itself)"));
                }
                r.ok(
                    g.chmod2(e.ino, 0o600).await.map(|a| a.mode) == Ok(ty | 0o600),
                    format!("{nm}: chmod keeps the type"),
                );
            }
            Err(e) => r.ok(false, format!("Mknod {nm}: errno {e}")),
        }
    }
    r.ok(
        g.mknod(md, "dirx", S_IFDIR | 0o755, 0).await.err() == Some(22)
            && g.mknod(md, "lnkx", S_IFLNK | 0o777, 0).await.err() == Some(22)
            && g.mknod(md, "zero", 0o644, 0).await.err() == Some(22),
        "Mknod of a directory, a symlink or a typeless mode: EINVAL".into(),
    );
    r.ok(
        g.mknod(md, "fifo", S_IFIFO | 0o644, 0).await.err() == Some(17),
        "Mknod over an existing name: EEXIST".into(),
    );
    let fl = g.create(md, "plainfile", true).await.unwrap();
    r.ok(
        g.mknod(fl, "x", S_IFIFO | 0o644, 0).await.err() == Some(20)
            && g.mknod(md, "a/b", S_IFIFO | 0o644, 0).await.err() == Some(22)
            && g.mknod(md, &"n".repeat(256), S_IFIFO | 0o644, 0).await.err() == Some(36),
        "Mknod: parent a file ENOTDIR, bad name EINVAL, 256 bytes ENAMETOOLONG".into(),
    );
    let rd = g.mkdir(md, "gone").await.unwrap();
    g.rmdir(md, "gone").await.unwrap();
    r.ok(
        g.mknod(rd, "x", S_IFIFO | 0o644, 0).await.err() == Some(2),
        "Mknod into a removed directory: ENOENT".into(),
    );
    let mut ids = g.reserve(8).await;
    let res = g
        .batch(
            "mk-batch",
            vec![
                bnode(md, "bfifo", ids.pop().unwrap(), S_IFIFO | 0o644, 0),
                bnode(md, "bchr", ids.pop().unwrap(), S_IFCHR | 0o600, 0x0105),
            ],
        )
        .await;
    r.ok(
        res.as_ref().map(|v| {
            v.iter()
                .map(|a| a.as_ref().map(|a| (a.mode & S_IFMT, a.rdev)))
                .collect::<Vec<_>>()
        }) == Ok(vec![Some((S_IFIFO, 0)), Some((S_IFCHR, 0x0105))]),
        format!("Batch create of a FIFO and a char device carries type and rdev: {res:?}"),
    );
    // special files and the name machinery
    let e = g.lookup(md, "fifo").await.unwrap();
    r.ok(
        g.rename(md, "fifo", md, "fifo2", 0).await == Ok(()) && g.lookup(md, "fifo2").await.map(|x| x.0) == Ok(e.0),
        "rename of a FIFO keeps the inode".into(),
    );
    r.ok(
        g.unlink(md, "fifo2").await == Ok(()) && g.lookup(md, "fifo2").await.err() == Some(2),
        "unlink of a FIFO".into(),
    );

    // ------------------------------------------------------------ Link, directed
    println!("LINK");
    let ld = g.mkdir(root, "link").await.unwrap();
    let ld2 = g.mkdir(root, "link2").await.unwrap();
    let f = g.create(ld, "a", true).await.unwrap();
    g.write_all(f, b"hello hard links").await.unwrap();
    let a0 = g.getattr(f).await.unwrap();
    let p0 = g.getattr(ld2).await.unwrap();
    nap().await;
    let a = g.link(f, ld2, "b").await;
    r.ok(
        a.as_ref().map(|a| (a.ino, a.nlink)) == Ok((f, 2)),
        format!(
            "Link a -> link2/b: the reply carries nlink 2: {:?}",
            a.as_ref().map(|a| (a.ino, a.nlink))
        ),
    );
    let (la, lb) = (g.lookup(ld, "a").await.unwrap(), g.lookup(ld2, "b").await.unwrap());
    r.ok(
        la.0 == f
            && lb.0 == f
            && la.1.nlink == 2
            && lb.1.nlink == 2
            && g.read_all(lb.0).await == Ok(b"hello hard links".to_vec()),
        "both names resolve to the same inode, nlink 2 through either, same data".into(),
    );
    let a1 = g.getattr(f).await.unwrap();
    let p1 = g.getattr(ld2).await.unwrap();
    r.ok(
        a1.ctime_ns > a0.ctime_ns && a1.mtime_ns == a0.mtime_ns && p1.mtime_ns > p0.mtime_ns,
        "link: ctime of the inode and mtime of the new parent advance, inode mtime does not".into(),
    );
    let (pl, pl2) = (g.page(ld2, true).await, g.page(ld2, false).await);
    r.ok(
        kind(&pl, "b") == Some(8)
            && kind(&pl2, "b") == Some(8)
            && pl
                .iter()
                .find(|x| x.name == "b")
                .and_then(|x| x.attr.as_ref())
                .map(|a| a.nlink)
                == Some(2),
        "readdirplus shows the new name with nlink 2".into(),
    );
    // errors
    let dd = g.mkdir(ld, "adir").await.unwrap();
    r.ok(
        g.link(dd, ld, "dirlink").await.err() == Some(1),
        "Link of a DIRECTORY: EPERM".into(),
    );
    r.ok(
        g.link(f, ld2, "b").await.err() == Some(17),
        "Link onto an existing name: EEXIST".into(),
    );
    r.ok(
        g.link(999_999_999, ld, "x").await.err() == Some(2),
        "Link of a missing inode: ENOENT".into(),
    );
    r.ok(
        g.link(f, 999_999_999, "x").await.err() == Some(2),
        "Link into a missing parent: ENOENT".into(),
    );
    r.ok(
        g.link(f, f, "x").await.err() == Some(20),
        "Link into a parent that is a file: ENOTDIR".into(),
    );
    r.ok(
        g.link(f, ld, "a/b").await.err() == Some(22)
            && g.link(f, ld, "").await.err() == Some(22)
            && g.link(f, ld, ".").await.err() == Some(22)
            && g.link(f, ld, &"n".repeat(256)).await.err() == Some(36),
        "Link with bad names: EINVAL / ENAMETOOLONG".into(),
    );
    let sl = g.symlink(ld, "sl", "somewhere").await.unwrap();
    let a = g.link(sl, ld2, "sl2").await;
    r.ok(
        a.as_ref().map(|a| (a.mode & S_IFMT, a.nlink)) == Ok((S_IFLNK, 2)),
        "Link of a SYMLINK inode makes a second name for the link itself".into(),
    );
    let fifo = g.mknod(ld, "fifo", S_IFIFO | 0o644, 0).await.unwrap().ino;
    let a = g.link(fifo, ld2, "fifo-b").await;
    r.ok(
        a.as_ref().map(|a| (a.mode & S_IFMT, a.nlink)) == Ok((S_IFIFO, 2)),
        "Link of a FIFO: ok, nlink 2".into(),
    );
    // unlink one name, then the last
    g.unlink(ld, "a").await.unwrap();
    let a = g.getattr(f).await.unwrap();
    r.ok(
        a.nlink == 1
            && g.read_all(f).await == Ok(b"hello hard links".to_vec())
            && g.lookup(ld2, "b").await.map(|x| x.0) == Ok(f)
            && g.lookup(ld, "a").await.err() == Some(2),
        "unlink of ONE name: the file lives, nlink 1, data intact under the other name".into(),
    );
    g.unlink(ld2, "b").await.unwrap();
    let a = g.getattr(f).await;
    r.ok(
        a.as_ref().map(|a| a.nlink).unwrap_or(0) == 0 && g.read_all(f).await.map(|d| d.len()).unwrap_or(16) == 16,
        format!(
            "unlink of the LAST name: orphan (nlink 0) still readable by inode, or gone with TTL 0: {:?}",
            a.map(|a| a.nlink)
        ),
    );
    r.ok(
        g.link(f, ld, "back").await.err() == Some(2),
        "Link of an ORPHAN (nlink 0): ENOENT, an inode never comes back".into(),
    );
    // rename interplay
    let h = g.create(ld, "h1", true).await.unwrap();
    g.link(h, ld, "h2").await.unwrap();
    g.link(h, ld2, "h3").await.unwrap();
    r.ok(
        g.rename(ld, "h1", ld2, "h4", 0).await == Ok(())
            && g.getattr(h).await.map(|a| a.nlink) == Ok(3)
            && g.lookup(ld2, "h4").await.map(|x| x.0) == Ok(h)
            && g.lookup(ld, "h1").await.err() == Some(2),
        "rename of ONE of three names to a new name: same inode, nlink still 3".into(),
    );
    r.ok(
        g.rename(ld, "h2", ld2, "h3", 0).await == Ok(())
            && g.lookup(ld, "h2").await.map(|x| x.0) == Ok(h)
            && g.lookup(ld2, "h3").await.map(|x| x.0) == Ok(h)
            && g.getattr(h).await.map(|a| a.nlink) == Ok(3),
        "rename of a name over ANOTHER name of the same inode: success and BOTH names stay (POSIX no-op), nlink 3"
            .into(),
    );
    let o = g.create(ld, "other", true).await.unwrap();
    g.link(o, ld2, "other2").await.unwrap();
    r.ok(
        g.rename(ld, "h2", ld, "other", 0).await == Ok(())
            && g.getattr(o).await.map(|a| a.nlink) == Ok(1)
            && g.lookup(ld2, "other2").await.map(|x| x.0) == Ok(o)
            && g.lookup(ld, "other").await.map(|x| x.0) == Ok(h),
        "rename over a file that has TWO names: its nlink drops to 1, the other name still works".into(),
    );
    r.ok(
        g.rename(ld2, "h3", ld2, "other2", 1).await.err() == Some(17),
        "RENAME_NOREPLACE onto a hard-linked name: EEXIST".into(),
    );
    // rmdir interplay
    let rdd = g.mkdir(root, "rm").await.unwrap();
    let x = g.create(rdd, "x", true).await.unwrap();
    g.write_all(x, b"keep").await.unwrap();
    g.link(x, ld2, "x-elsewhere").await.unwrap();
    g.unlink(rdd, "x").await.unwrap();
    r.ok(
        g.rmdir(root, "rm").await == Ok(())
            && g.read_all(x).await == Ok(b"keep".to_vec())
            && g.getattr(x).await.map(|a| a.nlink) == Ok(1),
        "rmdir of a directory whose file also has a name elsewhere: the file survives with nlink 1".into(),
    );
    let gone = g.mkdir(root, "gone2").await.unwrap();
    g.rmdir(root, "gone2").await.unwrap();
    r.ok(
        g.link(x, gone, "late").await.err() == Some(2),
        "Link into a REMOVED directory: ENOENT".into(),
    );
    // rename flags
    // WHITEOUT (4) and EXCHANGE (2) are implemented: unknown bits and EXCHANGE combined with another bit are EINVAL; EXCHANGE with an absent target is ENOENT
    r.ok(
        g.rename(ld, "other", ld, "o3", 8).await == Err(22)
            && g.rename(ld, "other", ld, "o3", 16).await == Err(22)
            && g.rename(ld, "other", ld, "o3", 6).await == Err(22)
            && g.rename(ld, "other", ld, "o3", 2).await == Err(2),
        "rename flags: unknown bits and EXCHANGE+other bit EINVAL, EXCHANGE of an absent name ENOENT".into(),
    );
    let res = g.batch("flags", vec![bren(ld, "other", ld, "o3", 4)]).await;
    let res2 = g.batch("flags2", vec![bren(ld, "other", ld, "o3", 2)]).await;
    r.ok(
        res == Err((22, 0)) && res2 == Err((38, 0)),
        format!("same in Batch: {res:?} {res2:?}"),
    );
    // Batch Link
    let bf = g.create(ld, "bf", true).await.unwrap();
    let mut ids = g.reserve(4).await;
    let res = g
        .batch(
            "blink",
            vec![
                blink(bf, ld2, "bf2"),
                blink(bf, ld2, "bf3"),
                bnode(ld, "newf", ids.pop().unwrap(), S_IFREG | 0o644, 0),
                blink(999_999_999, ld, "nolink"),
            ],
        )
        .await;
    r.ok(
        res == Err((2, 3))
            && g.lookup(ld2, "bf2").await.err() == Some(2)
            && g.getattr(bf).await.map(|a| a.nlink) == Ok(1),
        format!("Batch [Link, Link, Create, Link of a missing inode]: ENOENT at op 3 and NOTHING applied: {res:?}"),
    );
    let res = g
        .batch("blink2", vec![blink(bf, ld2, "bf2"), blink(bf, ld2, "bf3")])
        .await;
    r.ok(
        res.as_ref()
            .map(|v| v.iter().map(|a| a.as_ref().map(|a| a.nlink)).collect::<Vec<_>>())
            == Ok(vec![Some(2), Some(3)])
            && g.getattr(bf).await.map(|a| a.nlink) == Ok(3),
        format!("Batch [Link, Link]: results carry nlink 2 then 3: {res:?}"),
    );
    // frozen layer
    let fz = g.create(ld, "frozen", true).await.unwrap();
    g.write_all(fz, b"in the commit").await.unwrap();
    let cm = g.commit().await;
    let mut gc = g.clone();
    gc.sess = cm.clone();
    g.link(fz, ld2, "frozen-b").await.unwrap();
    g.write(fz, 0, b"IN").await.unwrap();
    r.ok(g.getattr(fz).await.map(|a| a.nlink) == Ok(2) && g.read_all(fz).await == Ok(b"IN the commit".to_vec()), "Link of a file that lives in a FROZEN layer: nlink 2 in the head, a write through one name shows through the other".into());
    r.ok(
        gc.getattr(fz).await.map(|a| a.nlink) == Ok(1)
            && gc.read_all(fz).await == Ok(b"in the commit".to_vec())
            && gc.lookup(ld2, "frozen-b").await.err() == Some(2),
        format!("the commit {cm} still shows nlink 1, the old data and no new name"),
    );
    g.unlink(ld, "frozen").await.unwrap();
    r.ok(
        g.getattr(fz).await.map(|a| a.nlink) == Ok(1) && g.read_all(fz).await == Ok(b"IN the commit".to_vec()),
        "unlink of the old name in the head: the file lives under the new one".into(),
    );
    // data through different names, truncate through one
    let t1 = g.create(ld, "t1", true).await.unwrap();
    g.link(t1, ld2, "t2").await.unwrap();
    g.write_all(t1, &vec![7u8; 70_000]).await.unwrap();
    let i2 = g2.lookup(ld2, "t2").await.unwrap().0;
    g2.setsize(i2, 100).await.unwrap();
    r.ok(
        whole(&mut g, t1).await.map(|d| d.len()) == Ok(100) && g2.getattr(i2).await.map(|a| a.size) == Ok(100),
        "truncate through one name is visible through the other (and from another connection)".into(),
    );
    // LINK_MAX
    let big = g.mkdir(root, "many").await.unwrap();
    let bigf = g.create(big, "f0", true).await.unwrap();
    let t0 = std::time::Instant::now();
    let (mut n, mut last) = (1u64, Ok(0u32));
    'outer: loop {
        let ops: Vec<BatchOp> = (0..250).map(|k| blink(bigf, big, &format!("l{}", n + k))).collect();
        match g.batch(&format!("max{n}"), ops).await {
            Ok(_) => n += 250,
            Err((e, at)) => {
                last = Err((e, at));
                break 'outer;
            }
        }
        if n > 66_000 {
            break;
        }
    }
    let nl = g.getattr(bigf).await.map(|a| a.nlink).unwrap_or(0);
    r.ok(
        matches!(last, Err((31, _))),
        format!(
            "LINK_MAX: a batch ran into EMLINK after {n} links, nlink now {nl} (limit 65000) in {:.0}s: {last:?}",
            t0.elapsed().as_secs_f64()
        ),
    );
    r.ok(
        nl <= 65_000 && nl > 60_000,
        format!("nlink never exceeds the limit and the failed batch changed nothing: {nl}"),
    );

    // ------------------------------------------------------------ races
    println!("RACES ({trials} trials each)");
    let rd = g.mkdir(root, "races").await.unwrap();
    let mut conns = vec![g.clone(), mk().await, mk().await, mk().await];
    let (mut r1_both, mut r1_gone, mut r1_other) = (0, 0, 0);
    let mut bad = vec![];
    for t in 0..trials {
        // R1 link vs unlink of the last other name
        let f = g.create(rd, &format!("a{t}"), true).await.unwrap();
        g.write_all(f, b"payload").await.unwrap();
        let (mut c1, mut c2) = (conns[0].clone(), conns[1].clone());
        let bn = format!("b{t}");
        let an = format!("a{t}");
        let (dl, du) = (
            ((t * 37) % 9) as u64 * if t % 2 == 0 { 1000 } else { 0 },
            ((t * 53) % 9) as u64 * if t % 2 == 1 { 1000 } else { 0 },
        );
        let (l, u) = tokio::join!(
            async {
                tokio::time::sleep(std::time::Duration::from_micros(dl)).await;
                c1.linkr(f, rd, &bn).await
            },
            async {
                tokio::time::sleep(std::time::Duration::from_micros(du)).await;
                c2.unlink(rd, &an).await
            }
        );
        let names = [u.is_err() as u32, l.is_ok() as u32].iter().sum::<u32>(); // a stays if unlink failed, b exists if link ok
        let nl = g.getattr(f).await.map(|a| a.nlink);
        match (&l, &u) {
            (Ok(_), Ok(())) => r1_both += 1,
            (Err(2), Ok(())) => r1_gone += 1,
            _ => r1_other += 1,
        }
        let consistent = match (&l, &u) {
            (Ok(_), Ok(())) => {
                nl == Ok(1)
                    && g.lookup(rd, &bn).await.map(|x| x.0) == Ok(f)
                    && g.lookup(rd, &an).await.err() == Some(2)
                    && g.read_all(f).await == Ok(b"payload".to_vec())
            }
            (Err(2), Ok(())) => {
                g.lookup(rd, &bn).await.err() == Some(2) && nl.as_ref().map(|n| *n == 0).unwrap_or(true)
            }
            _ => false,
        };
        if !consistent {
            bad.push(format!(
                "R1 trial {t}: link {l:?}, unlink {u:?}, nlink {nl:?}, names {names}"
            ));
        }
    }
    r.ok(bad.is_empty(), format!("R1 link vs unlink of the last other name: {r1_both} trials link won (file lives as nlink 1 under the new name), {r1_gone} unlink won (link ENOENT, orphan nlink 0), {r1_other} unexpected; inconsistencies {}: {:?}", bad.len(), bad.iter().take(3).collect::<Vec<_>>()));
    let (mut rm_won, mut link_won) = (0, 0);
    let mut bad = vec![];
    for t in 0..trials {
        let d = g.mkdir(rd, &format!("d{t}")).await.unwrap();
        let f = g.create(rd, &format!("f{t}"), true).await.unwrap();
        let (mut c1, mut c2) = (conns[0].clone(), conns[1].clone());
        let (dl, du) = (
            ((t * 37) % 9) as u64 * if t % 2 == 0 { 1000 } else { 0 },
            ((t * 53) % 9) as u64 * if t % 2 == 1 { 1000 } else { 0 },
        );
        let (l, rr) = tokio::join!(
            async {
                tokio::time::sleep(std::time::Duration::from_micros(dl)).await;
                c1.linkr(f, d, "x").await
            },
            async {
                tokio::time::sleep(std::time::Duration::from_micros(du)).await;
                c2.rmdir(rd, &format!("d{t}")).await
            }
        );
        match (&l, &rr) {
            (Err(2), Ok(())) => {
                rm_won += 1;
                if g.getattr(f).await.map(|a| a.nlink) != Ok(1) {
                    bad.push(format!("R2 trial {t}: link failed but nlink changed"));
                }
            }
            (Ok(_), Err(39)) => {
                link_won += 1;
                if g.lookup(d, "x").await.map(|x| x.0) != Ok(f) || g.getattr(f).await.map(|a| a.nlink) != Ok(2) {
                    bad.push(format!("R2 trial {t}: link won but the name or nlink is wrong"));
                }
            }
            _ => bad.push(format!(
                "R2 trial {t}: link {l:?}, rmdir {rr:?} (a name inside a removed directory?)"
            )),
        }
    }
    r.ok(bad.is_empty(), format!("R2 link into a directory being removed: rmdir won {rm_won} (link ENOENT), link won {link_won} (rmdir ENOTEMPTY), violations {}: {:?}", bad.len(), bad.iter().take(3).collect::<Vec<_>>()));
    let mut bad = vec![];
    for t in 0..trials.min(100) {
        let f = g.create(rd, &format!("n{t}"), true).await.unwrap();
        let mut set = tokio::task::JoinSet::new();
        for k in 0..8usize {
            let mut c = conns[k % 4].clone();
            let nm = format!("n{t}-l{k}");
            set.spawn(async move { (nm.clone(), c.linkr(f, rd, &nm).await) });
        }
        let mut okn = vec![];
        while let Some(x) = set.join_next().await {
            let (nm, res) = x.unwrap();
            match res {
                Ok(_) => okn.push(nm),
                Err(e) => bad.push(format!("R3 trial {t}: link {nm} errno {e}")),
            }
        }
        let nl = g.getattr(f).await.map(|a| a.nlink);
        if nl != Ok(1 + okn.len() as u32) {
            bad.push(format!(
                "R3 trial {t}: {} links succeeded but nlink is {nl:?}",
                okn.len()
            ));
        }
        for nm in &okn {
            if g.lookup(rd, nm).await.map(|x| x.0) != Ok(f) {
                bad.push(format!("R3 trial {t}: {nm} does not resolve"));
            }
        }
    }
    r.ok(bad.is_empty(), format!("R3 8 concurrent links of one inode from 4 connections (client retries a retryable conflict): nlink == 1 + links made, every name resolves; violations {}: {:?}", bad.len(), bad.iter().take(3).collect::<Vec<_>>()));
    let mut bad = vec![];
    for t in 0..trials.min(100) {
        let f = g.create(rd, &format!("s{t}"), true).await.unwrap();
        let mut set = tokio::task::JoinSet::new();
        for conn in conns.iter().take(4) {
            let mut c = conn.clone();
            let nm = format!("s{t}-same");
            set.spawn(async move { c.linkr(f, rd, &nm).await });
        }
        let (mut ok, mut ex) = (0, 0);
        while let Some(x) = set.join_next().await {
            match x.unwrap() {
                Ok(_) => ok += 1,
                Err(17) => ex += 1,
                Err(e) => bad.push(format!("R4 trial {t}: errno {e}")),
            }
        }
        if ok != 1 || g.getattr(f).await.map(|a| a.nlink) != Ok(2) {
            bad.push(format!(
                "R4 trial {t}: {ok} winners {ex} EEXIST, nlink {:?}",
                g.getattr(f).await.map(|a| a.nlink)
            ));
        }
    }
    r.ok(
        bad.is_empty(),
        format!(
            "R4 four links to the SAME new name: exactly one wins, nlink 2; violations {}: {:?}",
            bad.len(),
            bad.iter().take(3).collect::<Vec<_>>()
        ),
    );
    let mut bad = vec![];
    for t in 0..trials.min(100) {
        let f = g.create(rd, &format!("m{t}"), true).await.unwrap();
        let (mut c1, mut c2) = (conns[0].clone(), conns[1].clone());
        let (l, rr) = tokio::join!(async { c1.linkr(f, rd, &format!("m{t}-link")).await }, async {
            c2.rename(rd, &format!("m{t}"), rd, &format!("m{t}-moved"), 0).await
        });
        if l.is_err()
            || rr.is_err()
            || g.getattr(f).await.map(|a| a.nlink) != Ok(2)
            || g.lookup(rd, &format!("m{t}-moved")).await.map(|x| x.0) != Ok(f)
            || g.lookup(rd, &format!("m{t}-link")).await.map(|x| x.0) != Ok(f)
        {
            bad.push(format!("R5 trial {t}: link {l:?} rename {rr:?}"));
        }
    }
    r.ok(
        bad.is_empty(),
        format!(
            "R5 link vs rename of the source name: both succeed, two names, nlink 2; violations {}: {:?}",
            bad.len(),
            bad.iter().take(3).collect::<Vec<_>>()
        ),
    );
    let _ = &mut conns;

    // ------------------------------------------------------------ random hard-link file model
    println!("HARD-LINK FSX: {ops} random ops on one file with several names in 3 directories (seed {seed})");
    let dirs = [
        g.mkdir(root, "fx0").await.unwrap(),
        g.mkdir(root, "fx1").await.unwrap(),
        g.mkdir(root, "fx2").await.unwrap(),
    ];
    let f0 = g.create(dirs[0], "n0", true).await.unwrap();
    let dummy_dir = g.mkdir(root, "dummies").await.unwrap();
    let mut names: BTreeMap<(usize, String), ()> = BTreeMap::new();
    names.insert((0, "n0".into()), ());
    let mut data: Vec<u8> = vec![];
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut bad: Vec<String> = vec![];
    let mut counter = 1u64;
    let mut dead = false;
    let mut cnt: BTreeMap<&str, u64> = BTreeMap::new();
    let dsn = |k: usize| if k == 99 { dummy_dir } else { dirs[k] };
    let (t_fsx, mut last_progress, mut lookups) = (std::time::Instant::now(), std::time::Instant::now(), 0u64);
    for i in 0..ops {
        if dead {
            break;
        }
        if last_progress.elapsed().as_secs() >= 60 {
            last_progress = std::time::Instant::now();
            println!(
                "    progress: op {i}/{ops}, {} names, {lookups} verify lookups so far, {:.0}s elapsed",
                names.len(),
                t_fsx.elapsed().as_secs_f64()
            );
        }
        let keys: Vec<(usize, String)> = names.keys().cloned().collect();
        let pick = keys[rng.below(keys.len() as u64) as usize].clone();
        match rng.below(100) {
            0..=24 => {
                let ino = g.lookup(dsn(pick.0), &pick.1).await.map(|x| x.0);
                if ino != Ok(f0) {
                    bad.push(format!("op {i}: name {pick:?} resolves to {ino:?}, want {f0}"));
                    break;
                }
                let off = rng.below(70_000);
                let len = rng.below(40_000) as usize;
                let d: Vec<u8> = (0..len).map(|x| (x as u8) | 1).collect();
                if g.write(f0, off, &d).await.is_ok() && !d.is_empty() {
                    let end = off as usize + d.len();
                    if data.len() < end {
                        data.resize(end, 0);
                    }
                    data[off as usize..end].copy_from_slice(&d);
                }
                *cnt.entry("write").or_default() += 1;
            }
            25..=34 => {
                let n = rng.below(80_000);
                if g.setsize(f0, n).await.is_ok() {
                    data.resize(n as usize, 0);
                }
                *cnt.entry("truncate").or_default() += 1;
            }
            35..=54 => {
                // link a new name
                let (nd, nn) = (rng.below(3) as usize, format!("L{counter}"));
                counter += 1;
                match g2.linkr(f0, dirs[nd], &nn).await {
                    Ok(a) => {
                        names.insert((nd, nn), ());
                        if a.nlink as usize != names.len() {
                            bad.push(format!(
                                "op {i}: link reply nlink {} but {} names",
                                a.nlink,
                                names.len()
                            ));
                        }
                    }
                    Err(e) => bad.push(format!("op {i}: link errno {e}")),
                }
                *cnt.entry("link").or_default() += 1;
            }
            55..=69 => {
                // unlink a name (never the last one except rarely at the end)
                if names.len() > 1 || (i > ops - 50 && rng.below(10) == 0) {
                    match g2.unlink(dsn(pick.0), &pick.1).await {
                        Ok(()) => {
                            names.remove(&pick);
                            if names.is_empty() {
                                dead = true;
                            }
                        }
                        Err(e) => bad.push(format!("op {i}: unlink errno {e}")),
                    }
                    *cnt.entry("unlink").or_default() += 1;
                }
            }
            70..=84 => {
                // rename a name: to a new name, over another of the SAME inode, or over a dummy file
                let kind = rng.below(3);
                if kind == 0 {
                    let (nd, nn) = (rng.below(3) as usize, format!("R{counter}"));
                    counter += 1;
                    match g.rename(dsn(pick.0), &pick.1, dirs[nd], &nn, 0).await {
                        Ok(()) => {
                            names.remove(&pick);
                            names.insert((nd, nn), ());
                        }
                        Err(e) => bad.push(format!("op {i}: rename errno {e}")),
                    }
                    *cnt.entry("rename-new").or_default() += 1;
                } else if kind == 1 && names.len() > 1 {
                    let other = keys[rng.below(keys.len() as u64) as usize].clone();
                    match g.rename(dsn(pick.0), &pick.1, dsn(other.0), &other.1, 0).await {
                        Ok(()) => {
                            if pick != other { /* same inode: both names stay */ }
                        }
                        Err(e) => bad.push(format!("op {i}: rename over a name of the same inode: errno {e}")),
                    }
                    *cnt.entry("rename-over-self-name").or_default() += 1;
                } else {
                    let dn = format!("dummy{counter}");
                    counter += 1;
                    let _ = g2.create(dummy_dir, &dn, true).await; // a different file: replaced, our names unchanged except the source moves
                    match g.rename(dsn(pick.0), &pick.1, dummy_dir, &dn, 0).await {
                        Ok(()) => {
                            names.remove(&pick);
                            names.insert((99, dn), ());
                        }
                        Err(e) => bad.push(format!("op {i}: rename over a dummy: errno {e}")),
                    }
                    *cnt.entry("rename-over-other").or_default() += 1;
                }
            }
            _ => {}
        }
        // verify: every name resolves to the inode, nlink == names, size == reference, content through another name
        if dead {
            break;
        }
        if i % 10 == 0 {
            let ds = |k: &(usize, String)| if k.0 == 99 { dummy_dir } else { dirs[k.0] };
            for k in names.keys() {
                lookups += 1;
                let l = g2.lookup(ds(k), &k.1).await.map(|x| x.0);
                if l != Ok(f0) {
                    bad.push(format!("op {i}: name {k:?} resolves to {l:?}"));
                }
            }
            let a = g2.getattr(f0).await;
            if a.as_ref().map(|a| (a.nlink as usize, a.size)) != Ok((names.len(), data.len() as u64)) {
                bad.push(format!(
                    "op {i}: attrs {:?}, reference nlink {} size {}",
                    a.map(|a| (a.nlink, a.size)),
                    names.len(),
                    data.len()
                ));
            }
        }
        if i % 40 == 0 {
            let w = whole(&mut g2, f0).await;
            if w.as_ref() != Ok(&data) {
                bad.push(format!(
                    "op {i}: content differs: server {:?} bytes, reference {}",
                    w.map(|d| d.len()),
                    data.len()
                ));
            }
        }
        if bad.len() > 10 {
            break;
        }
    }
    println!(
        "    ops done: {cnt:?}, names left {}, {lookups} verify lookups, fsx phase {:.0}s",
        names.len(),
        t_fsx.elapsed().as_secs_f64()
    );
    r.ok(
        bad.is_empty(),
        format!(
            "hard-link model: {} violations: {:?}",
            bad.len(),
            bad.iter().take(4).collect::<Vec<_>>()
        ),
    );
    if dead {
        let a = g.getattr(f0).await;
        r.ok(
            a.as_ref().map(|a| a.nlink).unwrap_or(0) == 0,
            format!(
                "after the last name was removed: nlink {:?} (orphan)",
                a.map(|a| a.nlink)
            ),
        );
    }

    println!("\n================ {} finding(s)", r.fails.len());
    for f in &r.fails {
        println!("  - {f}");
    }
    let _ = (BTreeSet::<u8>::new(), Mutex::new(0), Arc::new(0));
    std::process::exit(i32::from(!r.fails.is_empty()));
}
