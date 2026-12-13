//! Test: server-side append (O_APPEND). 4 connections x 500 appends of tagged 40-byte records to ONE file (plain Write append=true and Batch WriteOp
//! append=true): every record present once, none torn, per-connection order kept, size = sum, retries per append bounded. Directed: the offset sent is ignored,
//! empty append, append after truncate, through a hard link, on a file in a frozen layer, on an orphan, payloads larger than a chunk or than 1 MiB (contiguous).
//! usage: bloom-append-model <http://127.0.0.1:PORT> <token-file>   env: VOL, RECORDS (500), METRICS (127.0.0.1:19090)
pub mod pb {
    tonic::include_proto!("bloomfs.v1");
}
use pb::bloom_fs_client::BloomFsClient;
use pb::*;
use std::collections::BTreeSet;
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
impl G {
    async fn app(&mut self, i: u64, d: &[u8], bogus_offset: u64) -> R<(u64, u64)> {
        self.c
            .write(self.rq(WriteReq {
                ctx: self.ctx(),
                ino: i,
                offset: bogus_offset,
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
    async fn appr(&mut self, i: u64, d: &[u8]) -> (R<(u64, u64)>, u32) {
        let mut t = 0;
        loop {
            let r = self.app(i, d, 123_456_789).await;
            match r {
                Err(5) if t < 200 => {
                    t += 1;
                    tokio::time::sleep(std::time::Duration::from_millis(1 + (t as u64 % 7))).await
                }
                r => return (r, t),
            }
        }
    }
    async fn batch_app(&mut self, cid: &str, i: u64, d: &[u8]) -> R<u64> {
        let q = BatchReq {
            ctx: self.ctx(),
            batch_seq: 1,
            fence: 1,
            client_id: cid.into(),
            ops: vec![BatchOp {
                op: Some(batch_op::Op::Write(WriteOp {
                    ino: i,
                    offset: 999,
                    data: d.to_vec(),
                    append: true,
                })),
            }],
        };
        self.c
            .batch(self.rq(q))
            .await
            .map(|r| r.into_inner().results[0].attr.as_ref().map_or(0, |a| a.size))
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
    async fn link(&mut self, ino: u64, np: u64, nn: &str) -> R<()> {
        self.c
            .link(self.rq(LinkReq {
                ctx: self.ctx(),
                ino,
                new_parent: np,
                new_name: nn.into(),
            }))
            .await
            .map(|_| ())
            .map_err(|e| en(&e))
    }
    async fn commit(&mut self) -> String {
        self.c
            .commit(self.rq(CommitReq {
                ctx: self.ctx(),
                branch: "main".into(),
                message: "ap".into(),
            }))
            .await
            .unwrap()
            .into_inner()
            .commit_id
    }
}
async fn whole(g: &mut G, ino: u64) -> R<Vec<u8>> {
    let a = g.getattr(ino).await?;
    let mut out = vec![];
    let mut off = 0u64;
    while off < a.size {
        let d =
            g.c.read(g.rq(ReadReq {
                ctx: g.ctx(),
                ino,
                offset: off,
                len: 1 << 20,
            }))
            .await
            .map_err(|e| en(&e))?
            .into_inner()
            .data;
        if d.is_empty() {
            break;
        }
        off += d.len() as u64;
        out.extend(d);
    }
    Ok(out)
}
async fn retries(addr: &str) -> f64 {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let Ok(mut s) = tokio::net::TcpStream::connect(addr).await else {
        return 0.0;
    };
    let _ = s.write_all(b"GET /metrics HTTP/1.0\r\n\r\n").await;
    let mut b = String::new();
    let _ = s.read_to_string(&mut b).await;
    b.lines()
        .filter(|l| l.starts_with("bloomfs_tx_retries_total"))
        .filter_map(|l| l.split_whitespace().last()?.parse::<f64>().ok())
        .sum()
}
fn record(c: usize, seq: usize) -> Vec<u8> {
    let mut s = format!("C{c}#{seq:05}#");
    while s.len() < 39 {
        s.push((b'a' + ((c * 7 + seq) % 26) as u8) as char);
    }
    s.push('\n');
    s.into_bytes()
}
fn parse(rec: &[u8]) -> Option<(usize, usize)> {
    if rec.len() != 40 || rec[0] != b'C' || rec[2] != b'#' || rec[8] != b'#' || rec[39] != b'\n' {
        return None;
    }
    let c = (rec[1] as char).to_digit(10)? as usize;
    let seq: usize = std::str::from_utf8(&rec[3..8]).ok()?.parse().ok()?;
    let pad = b'a' + ((c * 7 + seq) % 26) as u8;
    if rec[9..39].iter().any(|b| *b != pad) {
        return None;
    }
    Some((c, seq))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let argv: Vec<String> = std::env::args().collect();
    let token = std::fs::read_to_string(&argv[2])?.trim().to_string();
    let n: usize = std::env::var("RECORDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(500);
    let maddr = std::env::var("METRICS").unwrap_or("127.0.0.1:19090".into());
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
    let mut r = Rep { fails: vec![] };
    let root = g
        .mkdir(1, &format!("ap{}", std::process::id()))
        .await
        .map_err(|e| format!("mkdir {e}"))?;
    // ---------------- 1. the race: plain RPC appends, then Batch appends
    for batch_mode in [false, true] {
        println!(
            "RACE ({}): 4 connections x {n} appends of 40-byte tagged records to ONE file",
            if batch_mode {
                "Batch WriteOp append"
            } else {
                "plain Write append"
            }
        );
        let f = g
            .create(root, if batch_mode { "log-batch" } else { "log-plain" }, true)
            .await
            .unwrap();
        let r0 = retries(&maddr).await;
        let t0 = std::time::Instant::now();
        let mut set = tokio::task::JoinSet::new();
        for c in 0..4usize {
            let mut cx = mk().await;
            set.spawn(async move {
                let (mut tries_total, mut maxt, mut offs) = (0u32, 0u32, vec![]);
                for seq in 0..n {
                    if batch_mode {
                        let mut t = 0;
                        loop {
                            match cx.batch_app(&format!("a{c}-{seq}"), f, &record(c, seq)).await {
                                Ok(_) => break,
                                Err(5) if t < 200 => {
                                    t += 1;
                                    tokio::time::sleep(std::time::Duration::from_millis(1 + (t as u64 % 7))).await
                                }
                                Err(e) => panic!("batch append errno {e}"),
                            }
                        }
                        tries_total += t;
                        maxt = maxt.max(t);
                    } else {
                        let (res, t) = cx.appr(f, &record(c, seq)).await;
                        tries_total += t;
                        maxt = maxt.max(t);
                        match res {
                            Ok((_, off)) => offs.push(off),
                            Err(e) => panic!("append errno {e}"),
                        }
                    }
                }
                (c, tries_total, maxt, offs)
            });
        }
        let (mut client_retries, mut worst) = (0u32, 0u32);
        let mut all_offs: Vec<u64> = vec![];
        while let Some(x) = set.join_next().await {
            let (_, t, m, o) = x.unwrap();
            client_retries += t;
            worst = worst.max(m);
            all_offs.extend(o);
        }
        let el = t0.elapsed();
        let r1 = retries(&maddr).await;
        let data = whole(&mut g, f).await.unwrap();
        let mut seen = vec![vec![]; 4];
        let mut torn = 0;
        for (k, rec) in data.chunks(40).enumerate() {
            let _ = k;
            match parse(rec) {
                Some((c, s)) if c < 4 => seen[c].push(s),
                _ => torn += 1,
            }
        }
        let complete = (0..4).all(|c| seen[c] == (0..n).collect::<Vec<_>>());
        r.ok(data.len() == 4 * n * 40 && torn == 0 && complete, format!("file size {} (want {}), torn records {torn}, every record present exactly once and in per-connection order: {complete}", data.len(), 4 * n * 40));
        if !batch_mode {
            all_offs.sort();
            let distinct = all_offs.windows(2).all(|w| w[1] >= w[0] + 40) && all_offs.iter().all(|o| o % 40 == 0);
            r.ok(
                distinct && all_offs.len() == 4 * n,
                format!(
                    "the {} offsets returned by the replies are distinct, 40-aligned and non-overlapping",
                    all_offs.len()
                ),
            );
        }
        println!(
            "    {} appends in {:.1}s ({:.0}/s); client retries after a retryable error: {client_retries} total ({:.2} per append, worst single append {worst}); server transaction retries during the run: {:.0} ({:.2} per append)",
            4 * n,
            el.as_secs_f64(),
            (4 * n) as f64 / el.as_secs_f64(),
            f64::from(client_retries) / (4 * n) as f64,
            r1 - r0,
            (r1 - r0) / (4 * n) as f64
        );
    }
    // ---------------- 2. big payloads from 4 connections stay contiguous (chunk = 30000)
    println!("CONTIGUITY: 4 connections append 70000-byte blocks (2+ chunks each) and one 1.5 MiB Batch block");
    let f = g.create(root, "big", true).await.unwrap();
    let mut set = tokio::task::JoinSet::new();
    for c in 0..4usize {
        let mut cx = mk().await;
        set.spawn(async move {
            for k in 0..12usize {
                let mut blk = format!("<{c}:{k:02}>").into_bytes();
                blk.extend(vec![b'A' + c as u8; 70_000 + k]);
                let (res, _) = cx.appr(f, &blk).await;
                res.unwrap();
            }
        });
    }
    while let Some(x) = set.join_next().await {
        x.unwrap();
    }
    let data = whole(&mut g, f).await.unwrap();
    let expect: usize = 4 * (0..12).map(|k| 6 + 70_000 + k).sum::<usize>();
    // parse block by block: a header, then exactly 70000+k payload bytes of one letter; anything interleaved or torn breaks the parse
    let (mut i, mut ok, mut blocks, mut seen) = (0usize, true, 0usize, std::collections::BTreeSet::new());
    while i < data.len() {
        if i + 6 > data.len() || data[i] != b'<' || data[i + 2] != b':' || data[i + 5] != b'>' {
            ok = false;
            break;
        }
        let (c, k) = (
            (data[i + 1] - b'0') as usize,
            std::str::from_utf8(&data[i + 3..i + 5])
                .ok()
                .and_then(|x| x.parse::<usize>().ok())
                .unwrap_or(99),
        );
        let len = 70_000 + k;
        if k > 11 || c > 3 || i + 6 + len > data.len() || data[i + 6..i + 6 + len].iter().any(|b| *b != b'A' + c as u8)
        {
            ok = false;
            break;
        }
        seen.insert((c, k));
        blocks += 1;
        i += 6 + len;
    }
    r.ok(data.len() == expect && ok && blocks == 48 && seen.len() == 48, format!("size {} (want {expect}), {blocks} blocks parsed one after the other, each header followed by exactly its payload, 48 distinct (writer, block) pairs: {ok}", data.len()));
    let big = vec![b'Z'; (1 << 20) + (1 << 19)];
    let before = g.getattr(f).await.unwrap().size;
    r.ok(
        g.app(f, &vec![1u8; (1 << 20) + 1], 0).await.err() == Some(27),
        "plain append of more than 1 MiB: EFBIG (the write RPC limit)".into(),
    );
    let sz = g.batch_app("bigbatch", f, &big).await;
    let data = whole(&mut g, f).await.unwrap();
    r.ok(
        sz == Ok(before + big.len() as u64)
            && data[before as usize..].iter().all(|b| *b == b'Z')
            && data.len() as u64 == before + big.len() as u64,
        format!("Batch append of 1.5 MiB (two parts inside one transaction): size {sz:?}, contiguous"),
    );
    // ---------------- 3. directed
    println!("DIRECTED");
    let f = g.create(root, "d1", true).await.unwrap();
    g.write_all(f, b"0123456789").await.unwrap();
    let a = g.app(f, b"ab", 3).await;
    r.ok(
        a == Ok((12, 10)) && whole(&mut g, f).await == Ok(b"0123456789ab".to_vec()),
        format!("the offset sent (3) is ignored: data at the end, reply (new size, offset) = {a:?}"),
    );
    let t0 = g.getattr(f).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let e = g.app(f, b"", 0).await;
    let t1 = g.getattr(f).await.unwrap();
    r.ok(
        e == Ok((12, 12)) && t1.size == 12 && t1.mtime_ns == t0.mtime_ns,
        format!("empty append: no-op that returns the size ({e:?}), times unchanged"),
    );
    g.setsize(f, 4).await.unwrap();
    let a = g.app(f, b"XY", 0).await;
    r.ok(
        a == Ok((6, 4)) && whole(&mut g, f).await == Ok(b"0123XY".to_vec()),
        "append after a truncate to 4: at offset 4".into(),
    );
    g.setsize(f, 100).await.unwrap();
    let a = g.app(f, b"Q", 0).await;
    let w = whole(&mut g, f).await.unwrap();
    r.ok(
        a == Ok((101, 100)) && w.len() == 101 && w[6..100].iter().all(|b| *b == 0) && w[100] == b'Q',
        "append after growing by truncate: after the zero hole".into(),
    );
    let d2 = g.mkdir(root, "linkdir").await.unwrap();
    g.link(f, d2, "second-name").await.unwrap();
    let i2 = g.lookup(d2, "second-name").await.unwrap().0;
    let a = g.app(i2, b"via-second", 0).await;
    r.ok(
        a == Ok((111, 101))
            && whole(&mut g, f)
                .await
                .map(|w| w.ends_with(b"via-second") && w.len() == 111)
                == Ok(true),
        "append through a hard link's other name is visible through the first".into(),
    );
    let fz = g.create(root, "frozen", true).await.unwrap();
    g.write_all(fz, &vec![b'o'; 45_000]).await.unwrap();
    let cm = g.commit().await;
    let mut gc = g.clone();
    gc.sess = cm.clone();
    let a = g.app(fz, b"NEW", 0).await;
    let w = whole(&mut g, fz).await.unwrap();
    let wc = whole(&mut gc, fz).await.unwrap();
    r.ok(a == Ok((45_003, 45_000)) && w.len() == 45_003 && &w[45_000..] == b"NEW" && w[..45_000].iter().all(|b| *b == b'o') && wc.len() == 45_000, format!("append to a file in a FROZEN layer (copy-up of the last chunk): {a:?}; the commit {cm} still has the 45000 original bytes"));
    let o = g.create(root, "orph", true).await.unwrap();
    g.write_all(o, b"before").await.unwrap();
    g.unlink(root, "orph").await.unwrap();
    let a = g.app(o, b"-after", 0).await;
    r.ok(
        a == Ok((12, 6)) && whole(&mut g, o).await == Ok(b"before-after".to_vec()) || a.is_err(),
        format!("append to an ORPHAN (unlinked, held by inode): {a:?} (TTL 0 = ENOENT is also correct)"),
    );
    let dd = g.mkdir(root, "adir").await.unwrap();
    let sl = g.symlink(root, "asym", "x").await.unwrap();
    r.ok(
        g.app(dd, b"x", 0).await.err() == Some(21)
            && g.app(sl, b"x", 0).await.err() == Some(22)
            && g.app(999_999_999, b"x", 0).await.err() == Some(2),
        "append to a directory EISDIR, to a symlink EINVAL, to a missing inode ENOENT".into(),
    );
    let _ = BTreeSet::<u8>::new();
    println!("\n================ {} finding(s)", r.fails.len());
    for f in &r.fails {
        println!("  - {f}");
    }
    std::process::exit(i32::from(!r.fails.is_empty()));
}
