//! Oracles of the WriteBlocks RPC (one transaction replaces whole 30,000-byte chunks of a file). usage: VOL=<volume> PHASE=<phase> bloom-blocks-model <url> <token-file>
//! Phases (each uses its own files, a reference model in memory, FAILS LOUDLY with exit 1):
//!   contract : whole-chunk replace, short last chunk, overwrite of existing chunks, sparse gaps, a short chunk in the middle (zero-filled), chunks beyond the published
//!              size are invisible, two writers on one inode (disjoint ranges, then the SAME chunk), error table (EINVAL / EISDIR / ENOENT).
//!   branch   : a stream across commit / fork / merge, a block resent after the commit (shadowed duplicate), merge result equals the model.
//!              UNLINK=<seconds>: pause before the final unlink (prints STATS-NOW) so the caller can compare the statistics counters with the rows by SQL.
//!   quota    : (server with a small BLOOMD_VOLUME_QUOTA_BYTES) blocks until EDQUOT: permanent status, overshoot below one block, still refused, reclaim after the unlink.
//!              QUOTA_RESERVE=1 (old name OPT20=1, still accepted) also checks the deletion reserve (the part of the quota kept for operations that delete); TAGS=1 (server with BLOOMD_TAGS=1) adds a tag at the limit.
//!   stream   : kill -9 series, part 1: stream deterministic blocks forever, publish every 4 blocks, print `PUB <size>`; ends on the first error (the server was killed).
//!   verify   : kill -9 series, part 2 (LAST_PUB=<size>): size >= LAST_PUB and on a block boundary, every byte below it equals the deterministic stream, nothing is visible
//!              beyond it, a resumed stream continues, then the file is unlinked (orphan GC reclaims the invisible chunks beyond the size).
pub mod pb {
    tonic::include_proto!("bloomfs.v1");
}
use pb::bloom_fs_client::BloomFsClient;
use pb::*;
use tonic::{Request, Status, transport::Channel};

const CK: usize = 30_000;
const BLOCK_CHUNKS: u64 = 33; // 990,000 B
const BLOCK: usize = CK * BLOCK_CHUNKS as usize;

#[derive(Clone)]
struct B {
    c: BloomFsClient<Channel>,
    token: String,
    vol: String,
    sess: String,
}
impl B {
    fn with(&self, s: &str) -> B {
        let mut b = self.clone();
        b.sess = s.into();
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
    async fn create(&mut self, name: &str) -> u64 {
        self.c
            .create(self.rq(CreateReq {
                ctx: self.ctx(),
                parent: 1,
                name: name.into(),
                mode: 0o644,
                flags: 0,
                excl: false,
            }))
            .await
            .expect("create")
            .into_inner()
            .ino
    }
    async fn wb(&mut self, ino: u64, first: u64, data: Vec<u8>) -> Result<WriteBlocksResp, Status> {
        self.c
            .write_blocks(self.rq(WriteBlocksReq {
                ctx: self.ctx(),
                ino,
                first_chunk: first,
                data,
            }))
            .await
            .map(tonic::Response::into_inner)
    }
    async fn publish(&mut self, ino: u64, size: u64) -> Result<(), Status> {
        self.c
            .set_attr(self.rq(SetAttrReq {
                ctx: self.ctx(),
                ino,
                mask: 8,
                size,
                ..Default::default()
            }))
            .await
            .map(|_| ())
    }
    async fn size(&mut self, ino: u64) -> u64 {
        self.c
            .get_attr(self.rq(GetAttrReq { ctx: self.ctx(), ino }))
            .await
            .expect("getattr")
            .into_inner()
            .size
    }
    async fn read_all(&mut self, ino: u64) -> Vec<u8> {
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
                .expect("read")
                .into_inner();
            off += r.data.len() as u64;
            out.extend_from_slice(&r.data);
            if r.eof || r.data.is_empty() {
                return out;
            }
        }
    }
    async fn read_at(&mut self, ino: u64, off: u64, len: u32) -> Vec<u8> {
        self.c
            .read(self.rq(ReadReq {
                ctx: self.ctx(),
                ino,
                offset: off,
                len,
            }))
            .await
            .expect("read")
            .into_inner()
            .data
    }
    async fn unlink(&mut self, name: &str) {
        self.c
            .unlink(self.rq(NameReq {
                ctx: self.ctx(),
                parent: 1,
                name: name.into(),
            }))
            .await
            .expect("unlink");
    }
    async fn lookup(&mut self, name: &str) -> Option<u64> {
        self.c
            .lookup(self.rq(LookupReq {
                ctx: self.ctx(),
                parent: 1,
                name: name.into(),
            }))
            .await
            .ok()
            .map(|e| e.into_inner().ino)
    }
    async fn fork(&mut self, from: &str, name: &str) {
        self.c
            .create_branch(self.rq(CreateBranchReq {
                ctx: self.ctx(),
                from_ref: from.into(),
                name: name.into(),
            }))
            .await
            .expect("fork");
    }
    async fn commit(&mut self, branch: &str) {
        self.c
            .commit(self.rq(CommitReq {
                ctx: self.ctx(),
                branch: branch.into(),
                message: "t".into(),
            }))
            .await
            .expect("commit");
    }
    async fn merge(&mut self, src: &str, dst: &str) -> MergeResp {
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
            .expect("merge")
            .into_inner()
    }
}

fn md(s: &Status, k: &str) -> Option<String> {
    s.metadata().get(k).and_then(|v| v.to_str().ok()).map(String::from)
}
/// Deterministic content of chunk `c` (CK bytes), independent of everything else.
fn chunk_bytes(c: u64, salt: u64) -> Vec<u8> {
    let mut x =
        c.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ salt.wrapping_mul(0xD1B5_4A32_D192_ED03) ^ 0x1234_5678_9ABC_DEF1;
    (0..CK)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}
fn block(first: u64, n: u64, salt: u64) -> Vec<u8> {
    (first..first + n).flat_map(|c| chunk_bytes(c, salt)).collect()
}
/// Reference model: whole chunks are replaced; a short slice is zero-filled to the chunk boundary.
fn m_block(m: &mut Vec<u8>, first: u64, d: &[u8]) {
    for (k, part) in d.chunks(CK).enumerate() {
        let (s, e) = ((first as usize + k) * CK, (first as usize + k + 1) * CK);
        if m.len() < e {
            m.resize(e, 0);
        }
        m[s..e].fill(0);
        m[s..s + part.len()].copy_from_slice(part);
    }
}
fn view(m: &[u8], size: u64) -> Vec<u8> {
    let mut v = m[..m.len().min(size as usize)].to_vec();
    v.resize(size as usize, 0);
    v
}

struct R {
    bad: u32,
}
impl R {
    fn ok(&mut self, c: bool, m: impl std::fmt::Display) {
        println!("  [{}] {m}", if c { "ok" } else { "FAIL" });
        if !c {
            self.bad += 1;
        }
    }
}

async fn contract(b: &B, r: &mut R) {
    let mut b = b.clone();
    let ino = b.create("f").await;
    let mut m: Vec<u8> = vec![];
    let d = block(0, 3, 1);
    m_block(&mut m, 0, &d);
    let resp = b.wb(ino, 0, d).await.expect("wb");
    r.ok(
        resp.chunks == 3 && resp.bytes == 90_000,
        format!("3 chunks stored ({} chunks, {} bytes)", resp.chunks, resp.bytes),
    );
    r.ok(
        b.size(ino).await == 0 && b.read_all(ino).await.is_empty(),
        "chunks beyond the published size (0) are invisible",
    );
    b.publish(ino, 90_000).await.unwrap();
    r.ok(
        b.read_all(ino).await == view(&m, 90_000),
        "published 90,000: content equals the model",
    );
    // short LAST chunk
    let d = chunk_bytes(3, 2)[..12_345].to_vec();
    m_block(&mut m, 3, &d);
    b.wb(ino, 3, d).await.unwrap();
    b.publish(ino, 102_345).await.unwrap();
    r.ok(
        b.read_all(ino).await == view(&m, 102_345),
        "short last chunk (12,345 B): content and size equal the model",
    );
    // overwrite of an existing chunk (replaced whole)
    let d = chunk_bytes(1, 3);
    m_block(&mut m, 1, &d);
    b.wb(ino, 1, d).await.unwrap();
    r.ok(
        b.read_all(ino).await == view(&m, 102_345),
        "overwrite of chunk 1: replaced whole, size unchanged",
    );
    // overwrite of the short chunk by a full one, then by a shorter one (zero-fill of the tail)
    let d = chunk_bytes(3, 4);
    m_block(&mut m, 3, &d);
    b.wb(ino, 3, d).await.unwrap();
    b.publish(ino, 120_000).await.unwrap();
    r.ok(
        b.read_all(ino).await == view(&m, 120_000),
        "short chunk overwritten by a full one",
    );
    let d = chunk_bytes(3, 5)[..1_000].to_vec();
    m_block(&mut m, 3, &d);
    b.wb(ino, 3, d).await.unwrap();
    r.ok(
        b.read_all(ino).await == view(&m, 120_000),
        "full chunk replaced by a 1,000 B slice: tail reads as zeros",
    );
    // sparse gap: chunks 4 and 5 never written
    let d = chunk_bytes(6, 6);
    m_block(&mut m, 6, &d);
    b.wb(ino, 6, d).await.unwrap();
    b.publish(ino, 7 * CK as u64).await.unwrap();
    r.ok(
        b.read_all(ino).await == view(&m, 7 * CK as u64),
        "sparse gap (chunks 4, 5): reads as zeros",
    );
    // invisible chunk beyond the published size, then revealed by the publish
    let d = chunk_bytes(9, 7);
    m_block(&mut m, 9, &d);
    b.wb(ino, 9, d).await.unwrap();
    r.ok(
        b.size(ino).await == 7 * CK as u64 && b.read_all(ino).await == view(&m, 7 * CK as u64),
        "chunk 9 written, size not published: invisible",
    );
    b.publish(ino, 10 * CK as u64).await.unwrap();
    r.ok(
        b.read_all(ino).await == view(&m, 10 * CK as u64),
        "after the publish chunk 9 is visible, chunks 7, 8 are zeros",
    );
    // a short chunk in the MIDDLE (zero-filled), chunk 11 whole
    let (d1, d2) = (chunk_bytes(10, 8)[..100].to_vec(), chunk_bytes(11, 8));
    m_block(&mut m, 10, &d1);
    m_block(&mut m, 11, &d2);
    b.wb(ino, 10, d1).await.unwrap();
    b.wb(ino, 11, d2).await.unwrap();
    b.publish(ino, 12 * CK as u64).await.unwrap();
    r.ok(
        b.read_all(ino).await == view(&m, 12 * CK as u64),
        "short chunk in the middle: zero-filled to the boundary",
    );
    // two writers on the SAME inode, disjoint ranges
    let (mut w1, mut w2) = (b.clone(), b.clone());
    let (da, db) = (block(20, 10, 9), block(30, 10, 10));
    m_block(&mut m, 20, &da);
    m_block(&mut m, 30, &db);
    let (ra, rb) = tokio::join!(w1.wb(ino, 20, da), w2.wb(ino, 30, db));
    r.ok(
        ra.is_ok() && rb.is_ok(),
        format!(
            "two writers, disjoint ranges: both accepted ({:?}, {:?})",
            ra.as_ref().err().map(Status::code),
            rb.as_ref().err().map(Status::code)
        ),
    );
    b.publish(ino, 40 * CK as u64).await.unwrap();
    r.ok(
        b.read_all(ino).await == view(&m, 40 * CK as u64),
        "two writers, disjoint: content equals the model",
    );
    // two writers, the SAME chunk range: the result is exactly one of the two (whole-chunk atomic)
    let (x, y) = (block(50, 4, 11), block(50, 4, 12));
    let (ra, rb) = tokio::join!(w1.wb(ino, 50, x.clone()), w2.wb(ino, 50, y.clone()));
    b.publish(ino, 54 * CK as u64).await.unwrap();
    let got = b.read_all(ino).await;
    let tail = &got[50 * CK..54 * CK];
    r.ok(
        ra.is_ok() && rb.is_ok() && (tail == &x[..] || tail == &y[..]),
        "two writers, the same chunks: the result is exactly one writer's data",
    );
    // errors
    let full = b.wb(ino, 200, vec![7u8; 8 << 20]).await;
    r.ok(
        full.as_ref().is_ok_and(|x| x.bytes == 8 << 20 && x.chunks == 280),
        format!(
            "exactly 8 MiB is accepted (280 chunks, the last one short): {:?}",
            full.as_ref()
                .map(|x| x.chunks)
                .map_err(|s| (s.code(), s.message().to_string()))
        ),
    );
    let e = b.wb(ino, 0, vec![0u8; (8 << 20) + 1]).await.err();
    r.ok(
        e.as_ref()
            .is_some_and(|s| md(s, "x-errno").as_deref() == Some("22") && md(s, "x-retryable").is_none()),
        format!(
            "data over 8 MiB: EINVAL permanent ({:?})",
            e.as_ref().map(|s| (s.code(), md(s, "x-errno")))
        ),
    );
    let e = b.wb(1, 0, vec![0u8; CK]).await.err();
    r.ok(
        e.as_ref().is_some_and(|s| md(s, "x-errno").as_deref() == Some("21")),
        format!("a directory: EISDIR ({:?})", e.as_ref().map(|s| md(s, "x-errno"))),
    );
    let ino2 = b.create("g").await;
    b.unlink("g").await;
    let e = b.wb(ino2, 0, vec![0u8; CK]).await.err();
    r.ok(
        e.as_ref().is_some_and(|s| md(s, "x-errno").as_deref() == Some("2")),
        format!("an unlinked file: ENOENT ({:?})", e.as_ref().map(|s| md(s, "x-errno"))),
    );
    let ok = b.wb(ino, 100, vec![]).await;
    r.ok(ok.as_ref().is_ok_and(|x| x.chunks == 0), "an empty block is a no-op");
}

async fn branch(b: &B, r: &mut R) {
    let mut m = b.with("");
    let mut a = b.with("A");
    let mut model: Vec<u8> = vec![];
    let ino = m.create("f").await;
    let d = block(0, 5, 21);
    m_block(&mut model, 0, &d);
    m.wb(ino, 0, d).await.unwrap();
    m.publish(ino, 5 * CK as u64).await.unwrap();
    m.fork("main", "A").await;
    // stream on A: chunks 0..3 (shadow the base), commit A (freezes its head), then resend 2..5 (a shadowed duplicate) and extend
    let d = block(0, 4, 22);
    m_block(&mut model, 0, &d);
    a.wb(ino, 0, d).await.unwrap();
    a.publish(ino, 5 * CK as u64).await.unwrap();
    a.commit("A").await;
    let d = block(2, 4, 23);
    m_block(&mut model, 2, &d);
    a.wb(ino, 2, d).await.unwrap();
    r.ok(
        a.size(ino).await == 5 * CK as u64,
        "after the commit the published size is unchanged by the resent block",
    );
    let d = block(6, 3, 24);
    m_block(&mut model, 6, &d);
    a.wb(ino, 6, d).await.unwrap();
    a.publish(ino, 9 * CK as u64).await.unwrap();
    r.ok(
        a.read_all(ino).await == view(&model, 9 * CK as u64),
        "branch A: content equals the model (shadowed duplicate of chunks 2, 3)",
    );
    r.ok(
        m.read_all(ino).await == view(&block(0, 5, 21), 5 * CK as u64),
        "main is untouched by the stream on A",
    );
    // a second commit while streaming, then merge
    a.commit("A").await;
    let d = block(8, 2, 25);
    m_block(&mut model, 8, &d);
    a.wb(ino, 8, d).await.unwrap();
    a.publish(ino, 10 * CK as u64).await.unwrap();
    let mr = m.merge("A", "main").await;
    r.ok(
        mr.applied,
        format!("merge A -> main applied (conflicts {})", mr.conflicts_total),
    );
    r.ok(
        m.read_all(ino).await == view(&model, 10 * CK as u64),
        "main after the merge equals the model",
    );
    // a stream on main after the merge, then unlink: the statistics check (counters equal the rows) is left to the caller
    let d = block(10, 3, 26);
    m_block(&mut model, 10, &d);
    m.wb(ino, 10, d).await.unwrap();
    m.publish(ino, 13 * CK as u64).await.unwrap();
    r.ok(
        m.read_all(ino).await == view(&model, 13 * CK as u64),
        "main keeps streaming after the merge",
    );
    // the caller compares the counters with a full scan of the rows now (shadowed duplicates alive), then after the unlink and the orphan GC
    if std::env::var("UNLINK").is_ok() {
        if let Ok(pause) = std::env::var("UNLINK").unwrap_or_default().parse::<u64>() {
            println!("STATS-NOW (before the unlink)");
            tokio::time::sleep(std::time::Duration::from_secs(pause)).await;
        }
        m.unlink("f").await;
        r.ok(
            m.lookup("f").await.is_none(),
            "unlinked on main (the caller compares the counters with the rows after the orphan GC)",
        );
    }
}

async fn quota(b: &B, r: &mut R) {
    let mut b = b.clone();
    let ino = b.create("q").await;
    let (mut accepted, mut refusal) = (0u64, None);
    for i in 0..64u64 {
        match b
            .wb(ino, i * BLOCK_CHUNKS, block(i * BLOCK_CHUNKS, BLOCK_CHUNKS, 31))
            .await
        {
            Ok(_) => accepted += 1,
            Err(s) => {
                refusal = Some(s);
                break;
            }
        }
    }
    let s = refusal.expect("a refusal");
    println!("   {accepted} blocks of {BLOCK} B accepted; refusal: {}", s.message());
    r.ok(accepted >= 1, "at least one block accepted");
    r.ok(
        s.code() == tonic::Code::ResourceExhausted
            && md(&s, "x-errno").as_deref() == Some("122")
            && md(&s, "x-retryable").is_none()
            && md(&s, "x-outcome").as_deref() == Some("not-applied"),
        "EDQUOT: ResourceExhausted, x-errno 122, no x-retryable, not-applied",
    );
    let nums: Vec<u64> = s
        .message()
        .split(|c: char| !c.is_ascii_digit())
        .filter_map(|t| t.parse().ok())
        .collect();
    if nums.len() >= 2 {
        let (consumed, limit) = (nums[nums.len() - 2], nums[nums.len() - 1]);
        r.ok(
            consumed >= limit,
            format!("refused only once consumed ({consumed}) >= limit ({limit})"),
        );
        r.ok(
            consumed < limit + 2 * BLOCK as u64,
            format!(
                "overshoot ({}) below two blocks of stored bytes",
                consumed.saturating_sub(limit)
            ),
        );
    }
    r.ok(b.size(ino).await == 0, "a refused stream wrote no size");
    // reclaim-on-demand: unlink (the committed usage is still below the limit: the refused block was not applied), wait past the grace, a block is accepted again
    b.unlink("q").await;
    let g: u64 = std::env::var("GRACE_S").ok().and_then(|s| s.parse().ok()).unwrap_or(12);
    tokio::time::sleep(std::time::Duration::from_secs(g)).await;
    let ino2 = b.create("q2").await;
    let ok = b.wb(ino2, 0, block(0, BLOCK_CHUNKS, 33)).await;
    r.ok(
        ok.is_ok(),
        format!(
            "after the unlink and the grace the orphan is reclaimed on demand: block accepted ({:?})",
            ok.as_ref().err().map(Status::message)
        ),
    );
    // The gate runs PER CHUNK inside the block's transaction: a block that would cross the limit is refused whole (nothing applied), and the figure in the message is the committed
    // usage plus the chunks of the refused block stored so far in that same transaction. Small blocks keep fitting until the real usage reaches the limit; then they are refused too.
    let big = b.wb(ino2, 40 * BLOCK_CHUNKS, block(0, BLOCK_CHUNKS * 4, 34)).await;
    r.ok(
        big.as_ref()
            .err()
            .is_some_and(|s| md(s, "x-errno").as_deref() == Some("122")),
        "a block that would cross the limit is refused whole",
    );
    let (mut fills, mut small_refusal) = (0u64, None);
    for k in 0..400u64 {
        match b.wb(ino2, (60 + k) * BLOCK_CHUNKS, block(0, 1, 32 + k)).await {
            Ok(_) => fills += 1,
            Err(s) => {
                small_refusal = Some(s);
                break;
            }
        }
    }
    println!("   {fills} one-chunk blocks fitted below the limit after the refusal of the big block");
    r.ok(
        fills <= 150,
        format!("the 1-chunk blocks stop fitting within the room left under the limit ({fills} accepted)"),
    );
    let s2 = small_refusal.expect("a 1-chunk block is refused once the usage reaches the limit");
    r.ok(
        s2.code() == tonic::Code::ResourceExhausted
            && md(&s2, "x-errno").as_deref() == Some("122")
            && md(&s2, "x-retryable").is_none(),
        "the small block is refused the same way: EDQUOT 122, no x-retryable",
    );
    let nums2: Vec<u64> = s2
        .message()
        .split(|c: char| !c.is_ascii_digit())
        .filter_map(|t| t.parse().ok())
        .collect();
    if nums2.len() >= 2 {
        let (c2, l2) = (nums2[nums2.len() - 2], nums2[nums2.len() - 1]);
        r.ok(
            c2 >= l2 && c2 < l2 + 2 * CK as u64,
            format!("exact to one chunk: refused at consumed {c2} for limit {l2}"),
        );
    }
    // the deletion reserve (checked with QUOTA_RESERVE=1): at the nominal limit every ADDING operation is refused, but deleting works; with the reserve off
    // (BLOOMD_QUOTA_RESERVE_BYTES=0) an unlink at the limit is refused too (a full volume cannot be emptied). Without QUOTA_RESERVE the outcome is only printed as a FINDING line.
    let quota_reserve = std::env::var_os("QUOTA_RESERVE").is_some() || std::env::var_os("OPT20").is_some();
    // a create adds only ~250 B, so it may still fit in the last bytes under the nominal limit: create until the first refusal (bounded)
    let mut cr =
        b.c.create(b.rq(CreateReq {
            ctx: b.ctx(),
            parent: 1,
            name: "q3".into(),
            mode: 0o644,
            flags: 0,
            excl: true,
        }))
        .await;
    for k in 0..400u32 {
        if cr.is_err() {
            break;
        }
        cr =
            b.c.create(b.rq(CreateReq {
                ctx: b.ctx(),
                parent: 1,
                name: format!("q3-{k}"),
                mode: 0o644,
                flags: 0,
                excl: true,
            }))
            .await;
    }
    let mk =
        b.c.mkdir(b.rq(MkdirReq {
            ctx: b.ctx(),
            parent: 1,
            name: "d3".into(),
            mode: 0o755,
        }))
        .await;
    let w4k =
        b.c.write(b.rq(WriteReq {
            ctx: b.ctx(),
            ino: ino2,
            offset: 0,
            data: vec![9u8; 4096],
            append: false,
        }))
        .await;
    let un =
        b.c.unlink(b.rq(NameReq {
            ctx: b.ctx(),
            parent: 1,
            name: "q2".into(),
        }))
        .await;
    if quota_reserve {
        r.ok(
            cr.as_ref()
                .err()
                .is_some_and(|s| md(s, "x-errno").as_deref() == Some("122")),
            format!(
                "creates end in EDQUOT at the nominal limit ({:?})",
                cr.as_ref().map(|_| "accepted").map_err(|s| md(s, "x-errno"))
            ),
        );
        r.ok(
            mk.as_ref()
                .err()
                .is_some_and(|s| md(s, "x-errno").as_deref() == Some("122")),
            "mkdir at the nominal limit is refused with EDQUOT",
        );
        r.ok(
            un.is_ok(),
            format!(
                "UNLINK AT THE LIMIT WORKS (the deletion reserve): {:?}",
                un.as_ref().map(|_| "ok").map_err(|s| (s.code(), md(s, "x-errno")))
            ),
        );
        let _ = w4k;
        // TAGS=1 (server with BLOOMD_TAGS=1): a tag adds only a few hundred bytes (Tag + Commit + Layer) and must work inside the deletion reserve
        if std::env::var("TAGS").is_ok() {
            let tg =
                b.c.create_tag(b.rq(CreateTagReq {
                    ctx: b.ctx(),
                    r#ref: "main".into(),
                    name: "tq-at-limit".into(),
                    message: "t".into(),
                }))
                .await;
            r.ok(
                tg.is_ok(),
                format!(
                    "CreateTag at the nominal limit works inside the deletion reserve ({:?})",
                    tg.as_ref()
                        .map(|t| t.get_ref().commit_id.clone())
                        .map_err(|s| (s.code(), md(s, "x-errno")))
                ),
            );
        }
    } else {
        match &un {
            Ok(_) => println!("   FINDING: unlink at the limit was accepted"),
            Err(s) => println!(
                "   FINDING: unlink at the limit is refused: {:?} errno {:?} (the volume must be raised by the operator to be emptied)",
                s.code(),
                md(s, "x-errno")
            ),
        }
    }
}

/// Stream deterministic 990,000 B blocks forever; publish every 4 blocks. Ends on the first error.
async fn stream(b: &B, _r: &mut R) {
    let mut b = b.clone();
    let ino = b.create("s").await;
    println!("INO {ino}");
    let mut i = 0u64;
    loop {
        if b.wb(ino, i * BLOCK_CHUNKS, block(i * BLOCK_CHUNKS, BLOCK_CHUNKS, 41))
            .await
            .is_err()
        {
            println!("STREAM-END after {i} blocks");
            return;
        }
        i += 1;
        if i.is_multiple_of(4) {
            if b.publish(ino, i * BLOCK as u64).await.is_err() {
                println!("STREAM-END (publish)");
                return;
            }
            println!("PUB {}", i * BLOCK as u64);
        }
    }
}

async fn verify(b: &B, r: &mut R) {
    let mut b = b.clone();
    let last: u64 = std::env::var("LAST_PUB")
        .ok()
        .and_then(|s| s.parse().ok())
        .expect("LAST_PUB");
    let ino = b.lookup("s").await.expect("file s survives the crash");
    let size = b.size(ino).await;
    r.ok(
        size >= last && size % BLOCK as u64 == 0,
        format!("size {size} >= last acknowledged publish {last} and on a block boundary"),
    );
    let got = b.read_all(ino).await;
    let want = block(0, size / CK as u64, 41);
    r.ok(
        got.len() as u64 == size && got == want,
        format!(
            "every byte below the size equals the deterministic stream ({} B)",
            got.len()
        ),
    );
    r.ok(
        b.read_at(ino, size, 1 << 20).await.is_empty(),
        "nothing is visible beyond the published size (invisible chunks stay invisible)",
    );
    // resume: continue the stream from the published size and publish
    let first = size / CK as u64;
    let d = block(first, BLOCK_CHUNKS, 41);
    b.wb(ino, first, d).await.unwrap();
    b.publish(ino, size + BLOCK as u64).await.unwrap();
    r.ok(
        b.read_all(ino).await == block(0, first + BLOCK_CHUNKS, 41),
        "a resumed stream continues from the published size",
    );
    b.unlink("s").await;
    r.ok(
        b.lookup("s").await.is_none(),
        "unlinked (the invisible chunks beyond the size are reclaimed by the orphan GC)",
    );
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let a: Vec<String> = std::env::args().collect();
    let token = std::fs::read_to_string(&a[2])?.trim().to_string();
    let vol = std::env::var("VOL")?;
    let phase = std::env::var("PHASE")?;
    let b = B {
        c: BloomFsClient::connect(a[1].clone()).await?,
        token,
        vol,
        sess: String::new(),
    };
    let mut r = R { bad: 0 };
    println!("== {phase} on {}", b.vol);
    match phase.as_str() {
        "contract" => contract(&b, &mut r).await,
        "branch" => branch(&b, &mut r).await,
        "quota" => quota(&b, &mut r).await,
        "stream" => stream(&b, &mut r).await,
        "verify" => verify(&b, &mut r).await,
        p => panic!("unknown phase {p}"),
    }
    if phase != "stream" {
        println!(
            "BLOCKS MODEL {phase}: {}",
            if r.bad == 0 {
                "all checks ok".to_string()
            } else {
                format!("{} FAILURE(S)", r.bad)
            }
        );
    }
    if r.bad != 0 {
        std::process::exit(1);
    }
    Ok(())
}
