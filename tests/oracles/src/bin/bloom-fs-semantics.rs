//! Test: the file-system semantics the FUSE client relies on that live in the SERVER: rename (flags, type mismatches, cycles, times), readdir
//! pagination under concurrent changes (5000 entries, 255-byte names), mknod types, setattr combinations, times of inodes and parent directories,
//! name limits (255/256 bytes, ".", "..", NUL, odd UTF-8, invalid UTF-8 on the raw wire), statfs. Every line is [ok] (as POSIX), [DEVIATION]
//! (the server differs from POSIX on purpose or by shortcut, listed at the end of the output; see docs/LIMITS.md) or [FAIL] (a defect, makes the run fail).
//! usage: bloom-fs-semantics <http://127.0.0.1:PORT> <token-file>   env: VOL, ENTRIES (5000)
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
struct Rep {
    fails: Vec<String>,
    devs: Vec<String>,
}
impl Rep {
    fn ok(&mut self, c: bool, what: String) {
        println!("    [{}] {what}", if c { "ok" } else { "FAIL" });
        if !c {
            self.fails.push(what);
        }
    }
    fn dev(&mut self, c: bool, what: String, why: &str) {
        if c {
            println!("    [ok] {what}");
        } else {
            println!("    [DEVIATION] {what}  <- {why}");
            self.devs.push(format!("{what}: {why}"));
        }
    }
    fn note(&mut self, what: String) {
        println!("    [note] {what}");
    }
}
impl G {
    async fn setattr(
        &mut self,
        i: u64,
        mask: u32,
        mode: u32,
        uid: u32,
        gid: u32,
        size: u64,
        atime: i64,
        mtime: i64,
    ) -> R<Attr> {
        self.c
            .set_attr(self.rq(SetAttrReq {
                ctx: self.ctx(),
                ino: i,
                mask,
                mode,
                uid,
                gid,
                size,
                atime_ns: atime,
                mtime_ns: mtime,
            }))
            .await
            .map(|a| a.into_inner())
            .map_err(|e| en(&e))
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
                message: "sem".into(),
            }))
            .await
            .unwrap()
            .into_inner()
            .commit_id
    }
    async fn page(&mut self, d: u64, cookie: &str, limit: u32, plus: bool) -> R<(Vec<DirEntry>, bool)> {
        self.c
            .read_dir(self.rq(ReadDirReq {
                ctx: self.ctx(),
                ino: d,
                cookie: cookie.into(),
                limit,
                plus,
            }))
            .await
            .map(|r| {
                let r = r.into_inner();
                (r.entries, r.eof)
            })
            .map_err(|e| en(&e))
    }
    async fn create_mode(&mut self, p: u64, n: &str, mode: u32) -> R<Entry> {
        self.c
            .create(self.rq(CreateReq {
                ctx: self.ctx(),
                parent: p,
                name: n.into(),
                mode,
                flags: 0,
                excl: true,
            }))
            .await
            .map(|e| e.into_inner())
            .map_err(|e| en(&e))
    }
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
    async fn batch(&mut self, cid: &str, ops: Vec<BatchOp>) -> R<()> {
        let q = BatchReq {
            ctx: self.ctx(),
            batch_seq: 1,
            fence: 1,
            ops,
            client_id: cid.into(),
        };
        self.c.batch(self.rq(q)).await.map(|_| ()).map_err(|e| en(&e))
    }
}
fn bcreate(parent: u64, name: &str, ino: u64, mode: u32) -> BatchOp {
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
async fn nap() {
    tokio::time::sleep(std::time::Duration::from_millis(15)).await
}

// raw wire messages with BYTES names, to send what git/tar can create (invalid UTF-8)
#[derive(Clone, PartialEq, prost::Message)]
struct RawCreate {
    #[prost(message, optional, tag = "1")]
    ctx: Option<Ctx>,
    #[prost(uint64, tag = "2")]
    parent: u64,
    #[prost(bytes = "vec", tag = "3")]
    name: Vec<u8>,
    #[prost(uint32, tag = "4")]
    mode: u32,
    #[prost(uint32, tag = "5")]
    flags: u32,
    #[prost(bool, tag = "6")]
    excl: bool,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let argv: Vec<String> = std::env::args().collect();
    let token = std::fs::read_to_string(&argv[2])?.trim().to_string();
    let entries: usize = std::env::var("ENTRIES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(5000);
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
        .mkdir(1, &format!("sem{}", std::process::id()))
        .await
        .map_err(|e| format!("mkdir {e}"))?;
    let mut r = Rep {
        fails: vec![],
        devs: vec![],
    };

    // ------------------------------------------------------------------ (1) rename
    println!("R: rename");
    let d = g.mkdir(root, "ren").await.unwrap();
    let f1 = g.create(d, "f1", true).await.unwrap();
    let f2 = g.create(d, "f2", true).await.unwrap();
    r.ok(
        g.rename(d, "f1", d, "f2", 1).await == Err(17),
        "RENAME_NOREPLACE onto an existing name: EEXIST".into(),
    );
    r.ok(
        g.rename(d, "f1", d, "f3", 1).await == Ok(()) && g.lookup(d, "f3").await.map(|x| x.0) == Ok(f1),
        "RENAME_NOREPLACE onto a free name: ok, same inode".into(),
    );
    r.dev(g.rename(d, "f3", d, "f4", 2).await != Err(38), format!("RENAME_EXCHANGE answer: {:?} (ENOSYS = 38)", g.rename(d, "f3", d, "f4", 2).await), "EXCHANGE is not implemented: ENOSYS (kernel falls back to nothing; programs using renameat2 EXCHANGE, e.g. some package managers, fail)");
    r.note(format!(
        "unknown flag bit 4 (WHITEOUT): {:?}",
        g.rename(d, "f3", d, "f5", 4).await
    ));
    let _ = g.rename(d, "f5", d, "f3", 0).await;
    let (da, _db) = (g.mkdir(d, "da").await.unwrap(), g.mkdir(d, "db").await.unwrap());
    let dne = g.mkdir(d, "dne").await.unwrap();
    g.create(dne, "inside", true).await.unwrap();
    r.ok(
        g.rename(d, "da", d, "db", 0).await == Ok(())
            && g.lookup(d, "db").await.map(|x| x.0) == Ok(da)
            && g.lookup(d, "da").await.err() == Some(2),
        "directory over an EMPTY directory: ok, the target name now is the moved directory".into(),
    );
    let dsrc = g.mkdir(d, "dsrc").await.unwrap();
    let _ = dsrc;
    r.ok(
        g.rename(d, "dsrc", d, "dne", 0).await == Err(39),
        "directory over a NON-empty directory: ENOTEMPTY".into(),
    );
    r.ok(
        g.rename(d, "f2", d, "db", 0).await == Err(21),
        "file over a directory: EISDIR".into(),
    );
    r.ok(
        g.rename(d, "db", d, "f2", 0).await == Err(20),
        "directory over a file: ENOTDIR".into(),
    );
    r.ok(
        g.rename(d, "nope", d, "x", 0).await == Err(2),
        "rename of a missing source: ENOENT".into(),
    );
    r.ok(
        g.rename(d, "f2", 999_999_999, "x", 0).await == Err(2),
        "rename into a missing parent: ENOENT".into(),
    );
    r.ok(
        g.rename(d, "dsrc", f2, "x", 0).await == Err(20),
        "rename into a parent that is a file: ENOTDIR".into(),
    );
    r.ok(
        g.rename(d, "dsrc", dsrc, "x", 0).await == Err(22),
        "directory into ITSELF: EINVAL".into(),
    );
    // into a deeper descendant of itself
    let top = g.mkdir(d, "cyc").await.unwrap();
    let mid = g.mkdir(top, "mid").await.unwrap();
    let low = g.mkdir(mid, "low").await.unwrap();
    let res = g.rename(d, "cyc", low, "loop", 0).await;
    r.dev(res == Err(22), format!("directory into its own GRANDCHILD: {res:?} (POSIX EINVAL)"), "only the direct case is checked; the kernel VFS refuses a rename into the own subtree with EINVAL BEFORE it reaches the FUSE daemon, so it is unreachable from a mount; a Batch/RPC client could create an unreachable cycle. A full check needs parent pointers (inode records have none)");
    if res == Ok(()) {
        let _ = g.rename(low, "loop", d, "cyc", 0).await;
    }
    // rename to itself: no-op success, times unchanged
    let f = g.create(d, "same", true).await.unwrap();
    g.write(f, 0, b"x").await.unwrap();
    let a0 = g.getattr(f).await.unwrap();
    let p0 = g.getattr(d).await.unwrap();
    nap().await;
    let rr = g.rename(d, "same", d, "same", 0).await;
    let a1 = g.getattr(f).await.unwrap();
    let p1 = g.getattr(d).await.unwrap();
    r.ok(
        rr == Ok(()) && a1.ctime_ns == a0.ctime_ns && a1.mtime_ns == a0.mtime_ns && p1.mtime_ns == p0.mtime_ns,
        "rename to itself: success, no time changes (inode or parent)".into(),
    );
    // rename moves: same ino, data, ctime updated, mtime unchanged, both parents' mtime updated
    let (pa, pb_) = (g.mkdir(d, "pa").await.unwrap(), g.mkdir(d, "pb").await.unwrap());
    let f = g.create(pa, "mv", true).await.unwrap();
    g.write(f, 0, b"hello").await.unwrap();
    let a0 = g.getattr(f).await.unwrap();
    let (qa0, qb0) = (g.getattr(pa).await.unwrap(), g.getattr(pb_).await.unwrap());
    nap().await;
    g.rename(pa, "mv", pb_, "moved", 0).await.unwrap();
    let a1 = g.getattr(f).await.unwrap();
    let (qa1, qb1) = (g.getattr(pa).await.unwrap(), g.getattr(pb_).await.unwrap());
    r.ok(
        g.lookup(pb_, "moved").await.map(|x| x.0) == Ok(f) && g.read_all(f).await == Ok(b"hello".to_vec()),
        "rename across directories keeps inode number and data".into(),
    );
    r.ok(
        a1.ctime_ns > a0.ctime_ns && a1.mtime_ns == a0.mtime_ns,
        "rename: ctime of the moved inode updated, mtime not".into(),
    );
    r.ok(
        qa1.mtime_ns > qa0.mtime_ns
            && qb1.mtime_ns > qb0.mtime_ns
            && qa1.ctime_ns > qa0.ctime_ns
            && qb1.ctime_ns > qb0.ctime_ns,
        "rename: mtime and ctime of BOTH parent directories updated".into(),
    );
    // file over file: replaced inode is gone (nlink 0), name resolves to the mover
    let (s, t) = (
        g.create(d, "src", true).await.unwrap(),
        g.create(d, "dst", true).await.unwrap(),
    );
    g.rename(d, "src", d, "dst", 0).await.unwrap();
    r.ok(
        g.lookup(d, "dst").await.map(|x| x.0) == Ok(s) && g.lookup(d, "src").await.err() == Some(2),
        "file over file: the name resolves to the moved inode".into(),
    );
    r.ok(
        g.getattr(t).await.map(|a| a.nlink) != Ok(1),
        "the replaced inode is not linked any more (orphan nlink 0, or ENOENT with TTL 0)".into(),
    );

    // ------------------------------------------------------------------ (2) pagination
    println!("P: readdir / readdirplus pagination ({entries} entries, names up to 255 bytes)");
    let pd = g.mkdir(root, "pages").await.unwrap();
    let name_of = |i: usize| -> String {
        let base = format!("e{i:06}-");
        let pad = 16 + (i * 37) % (255 - 16 - base.len());
        format!("{base}{}", "x".repeat(pad.min(255 - base.len())))
    };
    let t0 = std::time::Instant::now();
    let mut ids = g.reserve(entries as u32 + 10).await;
    ids.reverse();
    for chunk in (0..entries).collect::<Vec<_>>().chunks(100) {
        let ops: Vec<BatchOp> = chunk
            .iter()
            .map(|i| bcreate(pd, &name_of(*i), ids.pop().unwrap(), 0o100_644))
            .collect();
        g.batch(&format!("pg{}", chunk[0]), ops).await.unwrap();
    }
    println!("    built {entries} entries in {:.1}s", t0.elapsed().as_secs_f64());
    let want: BTreeSet<String> = (0..entries).map(name_of).collect();
    r.ok(
        want.iter().all(|n| n.len() <= 255) && want.len() == entries,
        format!(
            "{} distinct names, longest {} bytes",
            want.len(),
            want.iter().map(|n| n.len()).max().unwrap_or(0)
        ),
    );
    for (limit, plus) in [
        (1u32, false),
        (2, true),
        (7, false),
        (100, true),
        (999, false),
        (1000, true),
        (5000, false),
    ] {
        let (mut cookie, mut seen, mut dup, mut order_bad, mut pages, mut attr_bad) =
            (String::new(), vec![], 0, 0, 0, 0);
        loop {
            let (es, eof) = g.page(pd, &cookie, limit, plus).await.unwrap();
            pages += 1;
            for e in &es {
                if let Some(l) = seen.last()
                    && &e.name <= l
                {
                    if &e.name == l { dup += 1 } else { order_bad += 1 }
                }
                if plus && (e.attr.is_none() || e.attr.as_ref().map(|a| a.ino) != Some(e.ino)) {
                    attr_bad += 1;
                }
                seen.push(e.name.clone());
            }
            if let Some(l) = es.last() {
                cookie = l.name.clone();
            }
            if eof || es.is_empty() {
                break;
            }
            if pages > entries + 10 {
                break;
            }
        }
        let set: BTreeSet<String> = seen.iter().cloned().collect();
        r.ok(set == want && dup == 0 && order_bad == 0 && attr_bad == 0 && seen.len() == entries, format!("scan limit {limit} plus={plus}: {} entries in {pages} pages, complete={}, duplicates {dup}, out of order {order_bad}, bad attrs {attr_bad}", seen.len(), set == want));
    }
    // concurrent mutation while a scanner pages through: stable entries exactly once, no phantom
    let churn_dir = g.mkdir(root, "pages2").await.unwrap();
    let stable: BTreeSet<String> = (0..2000)
        .map(|i| format!("s{i:05}-{}", "y".repeat(40 + i % 200)))
        .collect();
    let mut ids = g.reserve(8000).await;
    ids.reverse();
    for (ci, chunk) in stable.iter().cloned().collect::<Vec<_>>().chunks(100).enumerate() {
        let ops: Vec<BatchOp> = chunk
            .iter()
            .map(|n| bcreate(churn_dir, n, ids.pop().unwrap(), 0o100_644))
            .collect();
        g.batch(&format!("st{ci}"), ops).await.unwrap();
    }
    let churn_names: Vec<String> = (0..1500)
        .map(|i| format!("c{i:05}-{}", "z".repeat(30 + i % 100)))
        .collect();
    for (ci, chunk) in churn_names.chunks(100).enumerate() {
        let ops: Vec<BatchOp> = chunk
            .iter()
            .map(|n| bcreate(churn_dir, n, ids.pop().unwrap(), 0o100_644))
            .collect();
        g.batch(&format!("ch{ci}"), ops).await.unwrap();
    }
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut muts = vec![];
    for m in 0..2usize {
        let (mut mg, stop, names) = (mk().await, stop.clone(), churn_names.clone());
        muts.push(tokio::spawn(async move {
            let mut i = m;
            let mut n = 0u64;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let nm = &names[i % names.len()];
                if (i / names.len()) % 2 == 0 {
                    let _ = mg.unlink(churn_dir, nm).await;
                } else {
                    let _ = mg.create(churn_dir, nm, false).await;
                }
                let _ = mg
                    .create(churn_dir, &format!("n{m}-{i}-{}", "w".repeat(i % 120)), false)
                    .await;
                i += 2;
                n += 1;
            }
            n
        }));
    }
    let (mut bad_scans, mut scans) = (0, 0);
    for k in 0..6 {
        let limit = [3u32, 50, 100, 250, 1000, 7][k];
        let plus = k % 2 == 0;
        let (mut cookie, mut seen) = (String::new(), vec![]);
        loop {
            let (es, eof) = g.page(churn_dir, &cookie, limit, plus).await.unwrap();
            for e in &es {
                seen.push(e.name.clone());
            }
            if let Some(l) = es.last() {
                cookie = l.name.clone();
            }
            if eof || es.is_empty() {
                break;
            }
        }
        let mut cnt: BTreeMap<&str, u32> = BTreeMap::new();
        for n in &seen {
            *cnt.entry(n.as_str()).or_default() += 1;
        }
        let missed: Vec<&String> = stable.iter().filter(|n| !cnt.contains_key(n.as_str())).collect();
        let dups = cnt.values().filter(|c| **c > 1).count();
        let sorted = seen.windows(2).all(|w| w[0] < w[1]);
        scans += 1;
        if !missed.is_empty() || dups > 0 || !sorted {
            bad_scans += 1;
            r.ok(
                false,
                format!(
                    "concurrent scan {k} (limit {limit}): missed {} stable entries, {dups} duplicates, sorted={sorted}",
                    missed.len()
                ),
            );
        }
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let mut nmut = 0;
    for m in muts {
        nmut += m.await.unwrap();
    }
    r.ok(bad_scans == 0, format!("{scans} full scans (limits 3..1000, plus and not) while 2 connections created/unlinked entries ({nmut} mutations): every stable entry exactly once, sorted, no duplicate"));
    // cookie stability: delete the entry the cookie names (and others behind it), continue
    let (es, _) = g2.page(pd, "", 50, false).await.unwrap();
    let cookie = es.last().unwrap().name.clone();
    for e in es.iter().take(10).chain(es.last()) {
        let _ = g2.unlink(pd, &e.name).await;
    }
    let mut cur = cookie.clone();
    let mut rest = vec![];
    loop {
        let (e2, eof) = g.page(pd, &cur, 100, false).await.unwrap();
        for e in &e2 {
            rest.push(e.name.clone());
        }
        if let Some(l) = e2.last() {
            cur = l.name.clone();
        }
        if eof || e2.is_empty() {
            break;
        }
    }
    let expect: Vec<String> = want.iter().filter(|n| n.as_str() > cookie.as_str()).cloned().collect();
    r.ok(
        rest == expect,
        format!(
            "cookie of a DELETED entry still resumes exactly after it: {} entries, expected {}",
            rest.len(),
            expect.len()
        ),
    );
    // layered directory: frozen layer + whiteouts + additions
    let ld = g.mkdir(root, "layered").await.unwrap();
    let mut ids = g.reserve(300).await;
    ids.reverse();
    g.batch(
        "ly1",
        (0..200)
            .map(|i| bcreate(ld, &format!("l{i:04}"), ids.pop().unwrap(), 0o100_644))
            .collect(),
    )
    .await
    .unwrap();
    let _cm = g.commit().await;
    for i in (0..200).step_by(3) {
        g.unlink(ld, &format!("l{i:04}")).await.unwrap();
    }
    for i in 0..30 {
        g.create(ld, &format!("m{i:04}"), true).await.unwrap();
    }
    let mut want_l: BTreeSet<String> = (0..200).filter(|i| i % 3 != 0).map(|i| format!("l{i:04}")).collect();
    want_l.extend((0..30).map(|i| format!("m{i:04}")));
    let (mut cur, mut got) = (String::new(), vec![]);
    loop {
        let (e2, eof) = g.page(ld, &cur, 17, true).await.unwrap();
        for e in &e2 {
            got.push(e.name.clone());
        }
        if let Some(l) = e2.last() {
            cur = l.name.clone();
        }
        if eof || e2.is_empty() {
            break;
        }
    }
    r.ok(
        got.iter().cloned().collect::<BTreeSet<_>>() == want_l && got.len() == want_l.len(),
        format!(
            "directory over a frozen layer with whiteouts and additions, pages of 17: {} entries, exact",
            got.len()
        ),
    );

    // ------------------------------------------------------------------ (3) mknod types
    println!(
        "M: special files through the plain Create RPC and through a Batch create (Mknod itself is covered by bloom-link-model)"
    );
    let md = g.mkdir(root, "mknod").await.unwrap();
    for (nm, ty, label) in [
        ("fifo", 0o010000u32, "FIFO"),
        ("sock", 0o140000, "SOCKET"),
        ("chr", 0o020000, "CHAR device"),
        ("blk", 0o060000, "BLOCK device"),
    ] {
        match g.create_mode(md, nm, ty | 0o644).await {
            Ok(e) => {
                let a = e.attr.unwrap();
                r.dev(a.mode & S_IFMT == ty, format!("Create with {label} mode bits: stored type {:o}, rdev {}", a.mode & S_IFMT, a.rdev), "the plain Create RPC always makes a REGULAR file (type bits dropped); special files go through the Mknod RPC (or a Batch create)");
            }
            Err(e) => r.dev(
                false,
                format!("Create with {label} mode: errno {e}"),
                "special files unsupported",
            ),
        }
        let mut ids = g.reserve(1).await;
        let res = g
            .batch(
                &format!("mk-{nm}"),
                vec![bcreate(md, &format!("b-{nm}"), ids.pop().unwrap(), ty | 0o644)],
            )
            .await;
        let la = g.lookup(md, &format!("b-{nm}")).await.map(|x| x.1.mode & S_IFMT);
        r.ok(res == Ok(()) && la == Ok(ty), format!("Batch create with {label} mode: {res:?}, stored type {la:?} (a Batch create makes the special file, rdev from CreateNode.rdev; only the plain Create RPC stays regular-only: use Mknod)"));
    }
    // ------------------------------------------------------------------ (4) setattr combinations
    println!("S: setattr combinations");
    let sd = g.mkdir(root, "setattr").await.unwrap();
    let f = g.create(sd, "f", true).await.unwrap();
    g.write(f, 0, b"0123456789").await.unwrap();
    let a0 = g.getattr(f).await.unwrap();
    nap().await;
    let a = g
        .setattr(f, 1 | 2 | 4 | 8 | 16 | 32, 0o4755, 1234, 5678, 4, 111, 222)
        .await
        .unwrap();
    r.ok(
        a.mode & 0o7777 == 0o4755
            && a.mode & S_IFMT == S_IFREG
            && a.uid == 1234
            && a.gid == 5678
            && a.size == 4
            && a.atime_ns == 111
            && a.mtime_ns == 222
            && a.ctime_ns > a0.ctime_ns,
        format!(
            "all six masks at once: mode {:o} uid {} gid {} size {} atime {} mtime {} ctime updated {}",
            a.mode,
            a.uid,
            a.gid,
            a.size,
            a.atime_ns,
            a.mtime_ns,
            a.ctime_ns > a0.ctime_ns
        ),
    );
    let a = g.setattr(f, 1, 0o100_644, 0, 0, 0, 0, 0).await.unwrap();
    r.ok(
        a.mode == 0o100_644,
        format!(
            "mode with S_IFMT bits given: type unchanged, perms {:o} (mode {:o})",
            a.mode & 0o7777,
            a.mode
        ),
    );
    let a = g.setattr(sd, 1, 0o100_755, 0, 0, 0, 0, 0).await.unwrap();
    r.ok(
        a.mode & S_IFMT == S_IFDIR && a.mode & 0o7777 == 0o755,
        format!(
            "mode with a REGULAR type on a DIRECTORY: type stays directory ({:o})",
            a.mode
        ),
    );
    for (bits, nm) in [
        (0o1777u32, "sticky"),
        (0o2755, "setgid"),
        (0o4755, "setuid"),
        (0o7777, "all special"),
    ] {
        let a = g.setattr(f, 1, bits, 0, 0, 0, 0, 0).await.unwrap();
        r.ok(
            a.mode & 0o7777 == bits,
            format!("{nm} bits kept in the mode ({:o})", a.mode & 0o7777),
        );
    }
    let _ = g.setattr(f, 1, 0o6755, 0, 0, 0, 0, 0).await;
    let a = g.setattr(f, 2, 0, 4321, 0, 0, 0, 0).await.unwrap();
    r.dev(a.mode & 0o6000 == 0, format!("chown clears setuid/setgid: mode after chown {:o}", a.mode & 0o7777), "the server never clears S_ISUID/S_ISGID on chown/chgrp/write (no kill-priv); the client must do it (when the kernel sets FATTR_KILL_SUIDGID, send the mode without the bits in the same SetAttr)");
    let before = g.getattr(f).await.unwrap();
    nap().await;
    let a = g.setattr(f, 0, 0, 0, 0, 0, 0, 0).await.unwrap();
    r.note(format!(
        "SetAttr with mask 0: ctime {} (updated={}), nothing else changes (mode {:o})",
        a.ctime_ns,
        a.ctime_ns > before.ctime_ns,
        a.mode & 0o7777
    ));
    let a = g.setattr(f, 16, 0, 0, 0, 0, 999, 0).await.unwrap();
    r.ok(
        a.atime_ns == 999 && a.mtime_ns == before.mtime_ns && a.ctime_ns >= before.ctime_ns,
        "atime alone: only atime changes (ctime updated)".into(),
    );
    let a = g.setattr(f, 32, 0, 0, 0, 0, 0, 0).await.unwrap();
    r.ok(
        a.mtime_ns == 0,
        "mtime = 0 is a legal explicit time (epoch), it is not 'omit'".into(),
    );
    // NOW bits
    let t_before = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64;
    let a = g.setattr(f, 64 | 128, 0, 0, 0, 0, 0, 0).await;
    match a {
        Ok(a) => r.ok(
            a.atime_ns >= t_before && a.mtime_ns >= t_before,
            format!(
                "mask bits 64/128 = ATIME_NOW/MTIME_NOW use the SERVER clock (atime {} >= {t_before})",
                a.atime_ns
            ),
        ),
        Err(e) => r.ok(false, format!("ATIME_NOW/MTIME_NOW bits answered errno {e}")),
    }
    // ------------------------------------------------------------------ (5) times and nlink
    println!("T: times of inodes and parent directories, nlink");
    let td = g.mkdir(root, "times").await.unwrap();
    let p0 = g.getattr(td).await.unwrap();
    nap().await;
    let f = g.create(td, "a", true).await.unwrap();
    let p1 = g.getattr(td).await.unwrap();
    r.ok(
        p1.mtime_ns > p0.mtime_ns && p1.ctime_ns > p0.ctime_ns,
        "create: parent mtime and ctime advance".into(),
    );
    nap().await;
    let _ = g.mkdir(td, "sub").await.unwrap();
    let p2 = g.getattr(td).await.unwrap();
    r.ok(p2.mtime_ns > p1.mtime_ns, "mkdir: parent mtime advances".into());
    nap().await;
    let _ = g.symlink(td, "ln", "target").await.unwrap();
    let p3 = g.getattr(td).await.unwrap();
    r.ok(p3.mtime_ns > p2.mtime_ns, "symlink: parent mtime advances".into());
    nap().await;
    g.unlink(td, "ln").await.unwrap();
    let p4 = g.getattr(td).await.unwrap();
    r.ok(
        p4.mtime_ns > p3.mtime_ns && p4.ctime_ns > p3.ctime_ns,
        "unlink: parent mtime and ctime advance".into(),
    );
    nap().await;
    g.rmdir(td, "sub").await.unwrap();
    let p5 = g.getattr(td).await.unwrap();
    r.ok(p5.mtime_ns > p4.mtime_ns, "rmdir: parent mtime advances".into());
    nap().await;
    let _ = g.create(td, "a", true).await;
    let p6 = g.getattr(td).await.unwrap();
    r.ok(
        p6.mtime_ns == p5.mtime_ns,
        "a FAILED create (EEXIST): parent times unchanged".into(),
    );
    let a0 = g.getattr(f).await.unwrap();
    nap().await;
    g.write(f, 0, b"data").await.unwrap();
    let a1 = g.getattr(f).await.unwrap();
    r.ok(
        a1.mtime_ns > a0.mtime_ns && a1.ctime_ns > a0.ctime_ns,
        "write: mtime and ctime advance".into(),
    );
    nap().await;
    let _ = g.read_all(f).await;
    let a2 = g.getattr(f).await.unwrap();
    r.dev(
        a2.atime_ns > a1.atime_ns,
        "read updates atime".into(),
        "no atime updates on read (like noatime): atime only changes by SetAttr",
    );
    r.dev(g.getattr(td).await.map(|a| a.nlink) == Ok(3), format!("directory nlink with 1 subdirectory: {:?} (POSIX: 3)", g.getattr(td).await.map(|a| a.nlink)), "BLOOMD_FIX=dirnlink (the default): directories always report nlink 1 (like btrfs; GNU find/du treat 1 as 'link count unreliable' and still descend); the real count costs a parent write on every mkdir/rmdir");
    r.ok(
        g.getattr(f).await.map(|a| a.nlink) == Ok(1),
        "file nlink 1 (no hard links exist)".into(),
    );
    // ------------------------------------------------------------------ (6) names
    println!("N: names");
    let nd = g.mkdir(root, "names").await.unwrap();
    r.ok(
        g.create(nd, &"a".repeat(255), true).await.is_ok(),
        "255-byte name: ok".into(),
    );
    r.ok(
        g.create(nd, &"a".repeat(256), true).await.err() == Some(36),
        "256-byte name: ENAMETOOLONG".into(),
    );
    r.ok(
        g.create(nd, &"\u{20ac}".repeat(85), true).await.is_ok()
            && g.create(nd, &format!("{}x", "\u{20ac}".repeat(85)), true).await.err() == Some(36),
        "255 bytes made of 85 three-byte characters ok, 256 bytes ENAMETOOLONG (the limit is BYTES)".into(),
    );
    for n in [".", "..", "", "a/b"] {
        r.ok(
            g.create(nd, n, true).await.err() == Some(22) && g.mkdir(nd, n).await.err() == Some(22),
            format!("create/mkdir of {n:?}: EINVAL"),
        );
    }
    let res = g.create(nd, "a\0b", true).await;
    r.ok(
        res.err() == Some(22),
        format!("name with an embedded NUL: {res:?} (EINVAL)"),
    );
    r.ok(
        g.lookup(nd, "..").await.is_err() && g.lookup(nd, ".").await.is_err(),
        "lookup of '.' and '..' is never served by the server (the kernel resolves them)".into(),
    );
    let odd = [
        "line\nfeed",
        "tab\there",
        " leading",
        "trailing ",
        "-rf",
        ".hidden",
        "trail.",
        "back\\slash",
        "\u{1}ctl",
        "del\u{7f}",
        "caf\u{e9}",
        "cafe\u{301}",
        "\u{1F600}",
        "\u{202e}rtl",
        "a b  c",
    ];
    let mut okn = 0;
    for n in odd {
        if let Ok(i) = g.create(nd, n, true).await
            && g.lookup(nd, n).await.map(|x| x.0) == Ok(i)
        {
            okn += 1;
        }
    }
    let listed = {
        let (es, _) = g.page(nd, "", 1000, false).await.unwrap();
        es.into_iter().map(|e| e.name).collect::<BTreeSet<_>>()
    };
    r.ok(okn == odd.len() && odd.iter().all(|n| listed.contains(*n)), format!("{} odd-but-valid names (newline, tab, spaces, leading dash, control chars, NFC vs NFD, emoji, RTL override) round-trip through create/lookup/readdir as DISTINCT entries", okn));
    // invalid UTF-8 on the raw wire
    let chan = tonic::transport::Channel::from_shared(argv[1].clone())?
        .connect()
        .await?;
    let mut grpc = tonic::client::Grpc::new(chan);
    grpc.ready().await?;
    let mut req = Request::new(RawCreate {
        ctx: g.ctx(),
        parent: nd,
        name: vec![b'b', b'a', b'd', 0xff, 0xfe, b'x'],
        mode: 0o644,
        flags: 0,
        excl: true,
    });
    req.metadata_mut()
        .insert("authorization", format!("Bearer {}", g.token).parse().unwrap());
    let res: Result<tonic::Response<Entry>, Status> = grpc
        .unary(
            req,
            http::uri::PathAndQuery::from_static("/bloomfs.v1.BloomFs/Create"),
            tonic::codec::ProstCodec::default(),
        )
        .await;
    let listed2 = {
        let (es, _) = g.page(nd, "", 1000, false).await.unwrap();
        es.len()
    };
    r.dev(res.is_ok(), format!("create of a name with INVALID UTF-8 (0xff 0xfe) sent as bytes: {} (code {:?}); entries in the dir unchanged: {}", if res.is_ok() { "accepted" } else { "rejected" }, res.as_ref().err().map(|e| e.code()), listed2 == (listed.len() + 2) || listed2 == listed.len()), "the proto field is `string name`: protobuf requires UTF-8, the server's decoder refuses the request and the record keys are strings too. git/tar names with invalid UTF-8 cannot be stored as they are: the CLIENT must map them (a reversible escape) or fail with EILSEQ");
    // ------------------------------------------------------------------ (7) statfs
    println!("F: statfs");
    let s =
        g.c.stat_fs(g.rq(StatFsReq { ctx: g.ctx() }))
            .await
            .unwrap()
            .into_inner();
    r.ok(
        s.blocks > 0
            && s.bfree <= s.blocks
            && s.bavail <= s.bfree
            && s.files > 0
            && s.ffree <= s.files
            && s.bsize == 4096
            && s.namelen == 255,
        format!(
            "statfs: {} blocks of {} B ({} MiB), free {}, avail {}, files {}, ffree {}, namelen {}: sane",
            s.blocks,
            s.bsize,
            (s.blocks * u64::from(s.bsize)) >> 20,
            s.bfree,
            s.bavail,
            s.files,
            s.ffree,
            s.namelen
        ),
    );
    let s2 =
        g.c.stat_fs(g.rq(StatFsReq { ctx: g.ctx() }))
            .await
            .unwrap()
            .into_inner();
    r.dev(s2.bfree < s.bfree, format!("statfs reflects usage: bfree {} before and after all the data written by this test: {}", s.bfree, s2.bfree), "statfs returns constants (1 TiB, always 100% free; the quota is enforced on write, not reported here): `df` shows 0% used and no program ever sees ENOSPC from the server");

    println!(
        "\n================ {} FAIL, {} documented deviation(s)",
        r.fails.len(),
        r.devs.len()
    );
    for f in &r.fails {
        println!("  FAIL: {f}");
    }
    for d in &r.devs {
        println!("  deviation: {d}");
    }
    let _ = Mutex::new(0);
    std::process::exit(i32::from(!r.fails.is_empty()));
}
