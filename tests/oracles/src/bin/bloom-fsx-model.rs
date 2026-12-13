//! Test: file DATA semantics at RPC level, fsx style. D1 directed truncate/size cases (zeroed tails, copy-up from older layers, frozen
//! commits untouched, truncate + write in one Batch, times, directory / symlink / orphan targets). D2 a random model: TASKS files, each with an
//! in-memory byte-array reference, random Write / SetAttr(size) / Read / Batch / full-compare ops through 3 connections with chunk-boundary-biased
//! offsets, lengths and sizes (holes, sizes around chunk multiples), layers frozen by commits along the way. Any mismatch is a finding.
//! usage: bloom-fsx-model <http://127.0.0.1:PORT> <token-file>   env: VOL, SEED, OPS (total, 200000), TASKS (3), CHUNK (30000), COMMIT_EVERY (6000)
pub mod pb {
    tonic::include_proto!("bloomfs.v1");
}
use pb::bloom_fs_client::BloomFsClient;
use pb::*;
use std::collections::BTreeSet;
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

impl G {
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
    async fn setattr(&mut self, i: u64, mask: u32, mode: u32, size: u64, mtime: i64) -> R<Attr> {
        self.c
            .set_attr(self.rq(SetAttrReq {
                ctx: self.ctx(),
                ino: i,
                mask,
                mode,
                uid: 0,
                gid: 0,
                size,
                atime_ns: 0,
                mtime_ns: mtime,
            }))
            .await
            .map(|a| a.into_inner())
            .map_err(|e| en(&e))
    }
    async fn append(&mut self, i: u64, d: &[u8]) -> R<(u64, u64)> {
        self.c
            .write(self.rq(WriteReq {
                ctx: self.ctx(),
                ino: i,
                offset: 7_777_777,
                data: d.to_vec(),
                append: true,
            }))
            .await
            .map(|r| {
                let r = r.into_inner();
                (r.new_size, r.offset)
            })
            .map_err(|e| en(&e))
    }
    async fn pread(&mut self, i: u64, off: u64, len: u32) -> R<(Vec<u8>, bool)> {
        self.c
            .read(self.rq(ReadReq {
                ctx: self.ctx(),
                ino: i,
                offset: off,
                len,
            }))
            .await
            .map(|r| {
                let r = r.into_inner();
                (r.data, r.eof)
            })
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
    async fn commit(&mut self) -> String {
        self.c
            .commit(self.rq(CommitReq {
                ctx: self.ctx(),
                branch: "main".into(),
                message: "fsx".into(),
            }))
            .await
            .unwrap()
            .into_inner()
            .commit_id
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
}
fn bwa(ino: u64, data: Vec<u8>) -> BatchOp {
    BatchOp {
        op: Some(batch_op::Op::Write(WriteOp {
            ino,
            offset: 12345,
            data,
            append: true,
        })),
    }
}
fn bw(ino: u64, off: u64, data: Vec<u8>) -> BatchOp {
    BatchOp {
        op: Some(batch_op::Op::Write(WriteOp {
            ino,
            offset: off,
            data,
            append: false,
        })),
    }
}
fn bs(ino: u64, size: u64) -> BatchOp {
    BatchOp {
        op: Some(batch_op::Op::Setattr(SetAttrOp {
            ino,
            mask: 8,
            mode: 0,
            uid: 0,
            gid: 0,
            size,
            atime_ns: 0,
            mtime_ns: 0,
        })),
    }
}

/// The reference: a plain byte vector, exactly POSIX.
#[derive(Clone, Default)]
struct Refile {
    d: Vec<u8>,
}
impl Refile {
    fn write(&mut self, off: u64, data: &[u8]) {
        if data.is_empty() {
            return;
        }
        let end = off as usize + data.len();
        if self.d.len() < end {
            self.d.resize(end, 0);
        }
        self.d[off as usize..end].copy_from_slice(data);
    }
    fn append(&mut self, data: &[u8]) {
        self.d.extend_from_slice(data);
    }
    fn trunc(&mut self, n: u64) {
        self.d.resize(n as usize, 0);
    }
    fn read(&self, off: u64, len: u32) -> (Vec<u8>, bool) {
        let size = self.d.len() as u64;
        if off >= size {
            return (vec![], true);
        }
        let end = (off + u64::from(len.min(1 << 20))).min(size);
        (self.d[off as usize..end as usize].to_vec(), end >= size)
    }
}
fn pat(seed: u64, n: usize) -> Vec<u8> {
    let mut r = Rng(seed | 1);
    (0..n).map(|_| (r.next() >> 24) as u8 | 1).collect()
} // never zero, so a stale tail is visible

async fn whole(g: &mut G, ino: u64) -> R<Vec<u8>> {
    let a = g.getattr(ino).await?;
    let mut out = vec![];
    let mut off = 0u64;
    while off < a.size {
        let (d, _) = g.pread(ino, off, 1 << 20).await?;
        if d.is_empty() {
            break;
        }
        off += d.len() as u64;
        out.extend(d);
    }
    Ok(out)
}

async fn directed(g: &mut G, g2: &mut G, root: u64, ck: u64, out: &Arc<Mutex<Vec<String>>>) {
    let chk = |ok: bool, what: String| {
        println!("    [{}] {what}", if ok { "ok" } else { "FAIL" });
        if !ok {
            out.lock().unwrap().push(format!("directed: {what}"));
        }
    };
    let d = g.mkdir(root, "directed").await.unwrap();
    let z = |v: &[u8]| v.iter().all(|b| *b == 0);
    // D1.1 truncate to 0, regrow: no old data
    let f = g.create(d, "t1", true).await.unwrap();
    g.write_all(f, &pat(1, (3 * ck) as usize)).await.unwrap();
    let a = g.setsize(f, 0).await;
    chk(
        a.as_ref().map(|a| a.size) == Ok(0),
        format!("SetAttr size 0: reply size {:?}", a.map(|a| a.size)),
    );
    chk(
        whole(g2, f).await == Ok(vec![]),
        "after size 0 another connection reads an empty file".into(),
    );
    g.setsize(f, 3 * ck).await.unwrap();
    chk(
        whole(g2, f).await.map(|v| z(&v) && v.len() as u64 == 3 * ck) == Ok(true),
        "grow back to 3 chunks reads ZEROS (no old data)".into(),
    );
    // D1.2 shrink to the middle of a chunk, grow: tail of that chunk zeroed, head kept
    let f = g.create(d, "t2", true).await.unwrap();
    let data = pat(2, (3 * ck) as usize);
    g.write_all(f, &data).await.unwrap();
    let mid = ck + ck / 2;
    g.setsize(f, mid).await.unwrap();
    g.setsize(f, 3 * ck).await.unwrap();
    let got = whole(g2, f).await.unwrap_or_default();
    chk(got.len() as u64 == 3 * ck && got[..mid as usize] == data[..mid as usize] && z(&got[mid as usize..]), "shrink into the middle of chunk 1 then grow to 3 chunks: head kept, partial-chunk tail and later chunks all zero".into());
    // D1.3 exactly on a chunk boundary and one byte either side
    for (name, cut) in [("t3a", ck - 1), ("t3b", ck), ("t3c", ck + 1), ("t3d", 2 * ck)] {
        let f = g.create(d, name, true).await.unwrap();
        let data = pat(3 + cut, (3 * ck) as usize);
        g.write_all(f, &data).await.unwrap();
        g.setsize(f, cut).await.unwrap();
        g.setsize(f, 3 * ck).await.unwrap();
        let got = whole(g2, f).await.unwrap_or_default();
        chk(
            got.len() as u64 == 3 * ck && got[..cut as usize] == data[..cut as usize] && z(&got[cut as usize..]),
            format!("shrink to {cut} (chunk {ck}) then grow: exact"),
        );
    }
    // D1.4 older layer (copy-up) and the frozen commit stays untouched
    let f = g.create(d, "t4", true).await.unwrap();
    let data = pat(4, (3 * ck) as usize);
    g.write_all(f, &data).await.unwrap();
    let cm = g.commit().await;
    let mut gc = g.clone();
    gc.sess = cm.clone();
    g.setsize(f, ck + 7).await.unwrap();
    g.write(f, 3, b"XYZ").await.unwrap();
    g.setsize(f, 2 * ck).await.unwrap();
    let got = whole(g2, f).await.unwrap_or_default();
    let mut want = data[..(ck + 7) as usize].to_vec();
    want[3..6].copy_from_slice(b"XYZ");
    want.resize((2 * ck) as usize, 0);
    chk(
        got == want,
        "file in a FROZEN layer: shrink + write + grow in the head copies up, zeros beyond the cut".into(),
    );
    chk(
        whole(&mut gc, f).await == Ok(data.clone()),
        format!("commit {cm} still reads the ORIGINAL 3 chunks (copy-up never touched the frozen layer)"),
    );
    // D1.5 truncate + write in ONE Batch
    let f = g.create(d, "t5", true).await.unwrap();
    let data = pat(5, (2 * ck) as usize);
    g.write_all(f, &data).await.unwrap();
    let r = g
        .batch("fsx-t5", vec![bs(f, ck / 2), bw(f, ck + 10, b"tail".to_vec())])
        .await;
    let mut want = data[..(ck / 2) as usize].to_vec();
    want.resize((ck + 10) as usize, 0);
    want.extend_from_slice(b"tail");
    chk(
        r.is_ok() && whole(g2, f).await == Ok(want),
        "Batch [truncate to half a chunk, write past the new EOF]: hole of zeros between".into(),
    );
    // D1.6 times
    let f = g.create(d, "t6", true).await.unwrap();
    g.write(f, 0, &pat(6, 100)).await.unwrap();
    let a0 = g.getattr(f).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let a1 = g.setsize(f, 10).await.unwrap();
    chk(
        a1.mtime_ns > a0.mtime_ns && a1.ctime_ns > a0.ctime_ns,
        "truncate to a smaller size updates mtime and ctime".into(),
    );
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let a2 = g.setsize(f, 10).await.unwrap();
    chk(
        a2.mtime_ns > a1.mtime_ns && a2.ctime_ns > a1.ctime_ns,
        format!(
            "truncate to the SAME size also updates mtime/ctime (Linux ftruncate does): mtime {} -> {}",
            a1.mtime_ns, a2.mtime_ns
        ),
    );
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let a3 = g.setattr(f, 1, 0o600, 0, 0).await.unwrap();
    chk(
        a3.mtime_ns == a2.mtime_ns && a3.ctime_ns > a2.ctime_ns,
        "chmod updates ctime but not mtime".into(),
    );
    let a4 = g.setattr(f, 8 | 32, 0, 5, 777).await.unwrap();
    chk(
        a4.size == 5 && a4.mtime_ns == 777,
        "SetAttr size + explicit mtime in one call: the explicit mtime wins".into(),
    );
    let a5 = g.setsize(f, 50).await.unwrap();
    chk(a5.size == 50, "grow by SetAttr reports the new size".into());
    // D1.7 directory and symlink
    let dd = g.mkdir(d, "dir").await.unwrap();
    let r = g.setsize(dd, 0).await;
    chk(
        r.as_ref().err() == Some(&21),
        format!("truncate a directory: {:?} (want EISDIR 21)", r.map(|a| a.size)),
    );
    let sl = g.symlink(d, "sl", "target-of-the-link").await.unwrap();
    let r = g.setsize(sl, 0).await;
    chk(
        r.as_ref().err() == Some(&22),
        format!(
            "truncate a symlink inode: {:?} (want EINVAL 22; the kernel never sends it, the server must still refuse)",
            r.map(|a| a.size)
        ),
    );
    chk(
        g.c.read_link(g.rq(GetAttrReq { ctx: g.ctx(), ino: sl }))
            .await
            .map(|r| r.into_inner().target)
            .ok()
            .as_deref()
            == Some("target-of-the-link"),
        "the symlink target survived the refused truncate".into(),
    );
    let r = g.pread(dd, 0, 10).await;
    chk(
        r.as_ref().err() == Some(&21),
        format!("read of a directory: {:?} (want EISDIR)", r.map(|x| x.0.len())),
    );
    let r = g.write(dd, 0, b"x").await;
    chk(
        r.as_ref().err() == Some(&21),
        format!("write to a directory: {:?} (want EISDIR)", r),
    );
    // D1.8 a truncate by inode number of an unlinked-but-held file (orphan) still works; size accounting is by creation time
    let f = g.create(d, "t8", true).await.unwrap();
    g.write_all(f, &pat(8, (2 * ck) as usize)).await.unwrap();
    g.unlink(d, "t8").await.unwrap();
    let r = g.setsize(f, 10).await;
    let still = g.pread(f, 0, 100).await.map(|x| x.0.len());
    chk(
        r.is_err() || still == Ok(10),
        format!(
            "orphan (unlinked, held): truncate by ino -> {:?}, read -> {:?} (TTL 0 = ENOENT is also correct)",
            r.map(|a| a.size),
            still
        ),
    );
    // D1.9 truncate by one connection while another holds the same file: the next read through the other one sees it
    let f = g.create(d, "t9", true).await.unwrap();
    g.write_all(f, &pat(9, (2 * ck) as usize)).await.unwrap();
    let _held = g2.getattr(f).await;
    g.setsize(f, 100).await.unwrap();
    chk(
        g2.pread(f, 0, (2 * ck) as u32).await.map(|x| (x.0.len(), x.1)) == Ok((100, true)),
        "another connection that had the file open reads the truncated 100 bytes".into(),
    );
}

async fn fsx_task(
    t: usize,
    url: String,
    token: String,
    vol: String,
    seed: u64,
    ops: usize,
    ck: u64,
    commit_every: usize,
    root: u64,
    bad: Arc<Mutex<Vec<String>>>,
    counts: Arc<Mutex<std::collections::BTreeMap<&'static str, u64>>>,
) {
    let mk = |url: &str| {
        let (url, token, vol) = (url.to_string(), token.clone(), vol.clone());
        async move {
            G {
                c: BloomFsClient::connect(url).await.unwrap(),
                token,
                vol,
                sess: String::new(),
            }
        }
    };
    let mut gs = [mk(&url).await, mk(&url).await, mk(&url).await];
    let mut rng = Rng(seed
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(t as u64 * 7919 + 1)
        | 1);
    let ino = gs[0].create(root, &format!("fsx{t}"), true).await.unwrap();
    let mut rf = Refile::default();
    let cap = 6 * ck + 5000;
    let note = |s: String| {
        let mut b = bad.lock().unwrap();
        if b.len() < 40 {
            b.push(s);
        }
    };
    let tick = |k: &'static str| {
        *counts.lock().unwrap().entry(k).or_default() += 1;
    };
    let biased = |rng: &mut Rng, cap: u64| -> u64 {
        match rng.below(10) {
            0..=5 => {
                let k = rng.below(7);
                let d = rng.below(5) as i64 - 2;
                ((k * ck) as i64 + d).clamp(0, cap as i64) as u64
            }
            6 => 0,
            7 => rng.below(cap + 1),
            8 => rng.below(4 * ck),
            _ => {
                let k = rng.below(6) + 1;
                (k * ck).min(cap)
            }
        }
    };
    let blen = |rng: &mut Rng| -> usize {
        match rng.below(10) {
            0 => 0,
            1 => 1,
            2 => (ck - 1) as usize,
            3 => ck as usize,
            4 => (ck + 1) as usize,
            5 => (2 * ck) as usize,
            6 => rng.below(64) as usize,
            7 => rng.below(ck) as usize,
            8 => (ck / 2 + rng.below(ck)) as usize,
            _ => rng.below(3 * ck) as usize,
        }
    };
    for i in 0..ops {
        let c = rng.below(3) as usize;
        match rng.below(100) {
            27..=34 => {
                // append (O_APPEND): the offset sent is garbage on purpose, the server must write at the end
                let len = blen(&mut rng).min((cap + 4 * ck).saturating_sub(rf.d.len() as u64) as usize);
                let data = pat(rng.next(), len);
                let before = rf.d.len() as u64;
                match gs[c].append(ino, &data).await {
                    Ok((sz, off)) => {
                        rf.append(&data);
                        if len > 0 && (off != before || sz != rf.d.len() as u64) {
                            note(format!(
                                "task {t} op {i}: append len {len}: offset {off} size {sz}, reference offset {before} size {}",
                                rf.d.len()
                            ));
                        }
                        if len == 0 && sz != before {
                            note(format!(
                                "task {t} op {i}: empty append changed the size {before} -> {sz}"
                            ));
                        }
                    }
                    Err(e) => {
                        note(format!("task {t} op {i}: append len {len}: errno {e}"));
                        continue;
                    }
                }
                tick("append");
            }
            0..=26 => {
                // write
                let off = biased(&mut rng, cap);
                let len = blen(&mut rng).min((cap.saturating_sub(off)) as usize + 1);
                let data = pat(rng.next(), len);
                match gs[c].write(ino, off, &data).await {
                    Ok(()) => rf.write(off, &data),
                    Err(e) => {
                        note(format!("task {t} op {i}: write @{off} len {len}: errno {e}"));
                        continue;
                    }
                }
                tick("write");
            }
            35..=54 => {
                // set size
                let n = biased(&mut rng, cap);
                match gs[c].setsize(ino, n).await {
                    Ok(a) => {
                        rf.trunc(n);
                        if a.size != n {
                            note(format!("task {t} op {i}: setsize {n}: reply size {}", a.size));
                        }
                    }
                    Err(e) => {
                        note(format!("task {t} op {i}: setsize {n}: errno {e}"));
                        continue;
                    }
                }
                tick("setsize");
            }
            55..=74 => {
                // read
                let off = biased(&mut rng, cap + 2 * ck);
                let len = (blen(&mut rng).max(1)) as u32;
                let want = rf.read(off, len);
                match gs[c].pread(ino, off, len).await {
                    Ok(got) => {
                        if got != want {
                            let at = got.0.iter().zip(&want.0).position(|(a, b)| a != b);
                            note(format!(
                                "task {t} op {i}: read @{off} len {len}: server {} bytes eof {}, reference {} bytes eof {}, first diff at {at:?} (file size {})",
                                got.0.len(),
                                got.1,
                                want.0.len(),
                                want.1,
                                rf.d.len()
                            ));
                        }
                    }
                    Err(e) => note(format!("task {t} op {i}: read @{off}: errno {e}")),
                }
                tick("read");
            }
            75..=89 => {
                // batch of 1..5 writes / truncates on the one file
                let mut ops_b = vec![];
                let mut model = rf.clone();
                for _ in 0..(1 + rng.below(5)) {
                    if rng.pct(25) {
                        let len = blen(&mut rng).min((cap + 4 * ck).saturating_sub(model.d.len() as u64) as usize);
                        let data = pat(rng.next(), len);
                        model.append(&data);
                        ops_b.push(bwa(ino, data));
                    } else if rng.pct(55) {
                        let off = biased(&mut rng, cap);
                        let len = blen(&mut rng).min((cap.saturating_sub(off)) as usize + 1);
                        let data = pat(rng.next(), len);
                        model.write(off, &data);
                        ops_b.push(bw(ino, off, data));
                    } else {
                        let n = biased(&mut rng, cap);
                        model.trunc(n);
                        ops_b.push(bs(ino, n));
                    }
                }
                match gs[c].batch(&format!("fsx{t}-{i}"), ops_b).await {
                    Ok(()) => rf = model,
                    Err(e) => {
                        note(format!("task {t} op {i}: batch: errno {e}"));
                        continue;
                    }
                }
                tick("batch");
            }
            90..=96 => {
                let a = gs[c].getattr(ino).await;
                if a.as_ref().map(|a| a.size) != Ok(rf.d.len() as u64) {
                    note(format!(
                        "task {t} op {i}: getattr size {:?}, reference {}",
                        a.map(|a| a.size),
                        rf.d.len()
                    ));
                }
                tick("getattr");
            }
            _ => {
                // full compare through another connection
                let got = whole(&mut gs[(c + 1) % 3], ino).await;
                if got.as_ref() != Ok(&rf.d) {
                    let g = got.unwrap_or_default();
                    let at = g.iter().zip(&rf.d).position(|(a, b)| a != b);
                    note(format!(
                        "task {t} op {i}: FULL COMPARE: server {} bytes, reference {} bytes, first diff {at:?}",
                        g.len(),
                        rf.d.len()
                    ));
                }
                tick("full-compare");
            }
        }
        if t == 0 && commit_every > 0 && i > 0 && i % commit_every == 0 {
            let _ = gs[0].commit().await;
            tick("commit");
        }
        // every write/setsize: the size must match
        if i % 50 == 0 {
            let a = gs[(c + 2) % 3].getattr(ino).await;
            if a.as_ref().map(|a| a.size) != Ok(rf.d.len() as u64) {
                note(format!(
                    "task {t} op {i}: size {:?}, reference {}",
                    a.map(|a| a.size),
                    rf.d.len()
                ));
            }
        }
    }
    let got = whole(&mut gs[1], ino).await.unwrap_or_default();
    if got != rf.d {
        let at = got.iter().zip(&rf.d).position(|(a, b)| a != b);
        note(format!(
            "task {t}: FINAL COMPARE: server {} bytes, reference {} bytes, first diff {at:?}",
            got.len(),
            rf.d.len()
        ));
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let a: Vec<String> = std::env::args().collect();
    let token = std::fs::read_to_string(&a[2])?.trim().to_string();
    let env = |k: &str, d: u64| std::env::var(k).ok().and_then(|s| s.parse().ok()).unwrap_or(d);
    let (seed, ops, tasks, ck, ce) = (
        env("SEED", 1),
        env("OPS", 200_000) as usize,
        env("TASKS", 3) as usize,
        env("CHUNK", 30_000),
        env("COMMIT_EVERY", 6000) as usize,
    );
    let vol = std::env::var("VOL").unwrap_or_default();
    let mut g = G {
        c: BloomFsClient::connect(a[1].clone()).await?,
        token: token.clone(),
        vol: vol.clone(),
        sess: String::new(),
    };
    let mut g2 = G {
        c: BloomFsClient::connect(a[1].clone()).await?,
        token: token.clone(),
        vol: vol.clone(),
        sess: String::new(),
    };
    let root = g
        .mkdir(1, &format!("fsx{}", std::process::id()))
        .await
        .map_err(|e| format!("mkdir {e}"))?;
    let bad = Arc::new(Mutex::new(vec![]));
    let counts = Arc::new(Mutex::new(std::collections::BTreeMap::new()));
    println!("D1: directed truncate / size semantics (chunk size {ck})");
    directed(&mut g, &mut g2, root, ck, &bad).await;
    println!(
        "D2: fsx-style random model, {tasks} files x {} ops, 3 connections, chunk-biased offsets/lengths/sizes, commits every {ce} ops (seed {seed})",
        ops / tasks
    );
    let t0 = std::time::Instant::now();
    let mut set = tokio::task::JoinSet::new();
    for t in 0..tasks {
        set.spawn(fsx_task(
            t,
            a[1].clone(),
            token.clone(),
            vol.clone(),
            seed,
            ops / tasks,
            ck,
            ce,
            root,
            bad.clone(),
            counts.clone(),
        ));
    }
    while let Some(r) = set.join_next().await {
        r?;
    }
    println!(
        "  {} ops in {:.0}s: {:?}",
        ops,
        t0.elapsed().as_secs_f64(),
        counts.lock().unwrap()
    );
    let b = bad.lock().unwrap().clone();
    println!("================ {} finding(s)", b.len());
    for x in &b {
        println!("  - {x}");
    }
    let _ = BTreeSet::<u8>::new();
    std::process::exit(i32::from(!b.is_empty()));
}
