//! Tool (measurement only, writes tiny data on a THROWAWAY volume): data-amplification scenarios driven through the public RPCs. Pair every step with the
//! volume's stored bytes taken before and after (`bloom volumes`, or the volume's `stats` table by SQL: docs/OPERATIONS.md).
//! usage: VOL=<volume> [SESS=<branch or empty>] bloom-amp <http://host:port> <token-file> <cmd> [args]
//!   seq-write MIB            one file, 1 MiB Write RPCs (file `seq`)
//!   seq-blocks MIB           one file, WriteBlocks of 33 chunks (990000 B) then SetAttr(size) (file `seqb`)
//!   small N SIZE             N files of SIZE bytes in directory `d` (one Create + one Write each)
//!   ovr-prep MIB             file `big` of MIB MiB (Write RPCs)
//!   ovr N SIZE SEED          N random SIZE-byte overwrites in `big`; prints the number of distinct 30000 B chunks touched
//!   branch NAME              CreateBranch from main      commit   Commit main      commit-branch NAME
//!   append N SIZE            N appends of SIZE bytes to file `app`
//!   churn N SIZE             N x (create `f.tmp.i`, write SIZE bytes, rename over `f`)
//!   more commands (chunk-*, block-*, ryw-*, dir-*, pack-*, ...): see the comment above each match arm in main
pub mod pb {
    tonic::include_proto!("bloomfs.v1");
}
use pb::bloom_fs_client::BloomFsClient;
use pb::*;
use tonic::transport::Channel;
use tonic::{Request, Status};

fn en(e: &Status) -> String {
    format!("{} (x-errno {:?})", e.message(), e.metadata().get("x-errno"))
}

/// Client-side byte counters of the amplification scenarios.
#[derive(Default)]
struct Bytes {
    put: u64,
    puts: u64,
    prepared: u64,
    exists: u64,
    commits: u64,
}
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
    async fn lookup(&mut self, p: u64, n: &str) -> Result<u64, String> {
        self.c
            .lookup(self.rq(LookupReq {
                ctx: self.ctx(),
                parent: p,
                name: n.into(),
            }))
            .await
            .map(|e| e.into_inner().ino)
            .map_err(|e| en(&e))
    }
    async fn create(&mut self, p: u64, n: &str) -> Result<u64, String> {
        self.c
            .create(self.rq(CreateReq {
                ctx: self.ctx(),
                parent: p,
                name: n.into(),
                mode: 0o644,
                flags: 0,
                excl: false,
            }))
            .await
            .map(|e| e.into_inner().ino)
            .map_err(|e| en(&e))
    }
    async fn mkdir(&mut self, p: u64, n: &str) -> Result<u64, String> {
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
    async fn write(&mut self, i: u64, off: u64, d: Vec<u8>, append: bool) -> Result<(), String> {
        self.c
            .write(self.rq(WriteReq {
                ctx: self.ctx(),
                ino: i,
                offset: off,
                data: d,
                append,
            }))
            .await
            .map(|_| ())
            .map_err(|e| en(&e))
    }
    async fn blocks(&mut self, i: u64, first: u64, d: Vec<u8>) -> Result<(), String> {
        self.c
            .write_blocks(self.rq(WriteBlocksReq {
                ctx: self.ctx(),
                ino: i,
                first_chunk: first,
                data: d,
            }))
            .await
            .map(|_| ())
            .map_err(|e| en(&e))
    }
    async fn setsize(&mut self, i: u64, size: u64) -> Result<(), String> {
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
            .map(|_| ())
            .map_err(|e| en(&e))
    }
    async fn rename(&mut self, n: &str, nn: &str) -> Result<(), String> {
        self.c
            .rename(self.rq(RenameReq {
                ctx: self.ctx(),
                old_parent: 1,
                old_name: n.into(),
                new_parent: 1,
                new_name: nn.into(),
                flags: 0,
            }))
            .await
            .map(|_| ())
            .map_err(|e| en(&e))
    }
    async fn file(&mut self, p: u64, n: &str) -> Result<u64, String> {
        match self.lookup(p, n).await {
            Ok(i) => Ok(i),
            Err(_) => self.create(p, n).await,
        }
    }
}

/// Uploads `body` (whole chunks) as ONE extent if the store does not have it and commits it as chunks `first..` of `ino`. Counts the PUT bytes.
async fn put_extent(
    g: &mut G,
    ino: u64,
    first: u64,
    body: &[u8],
    ck: usize,
    by: &mut Bytes,
) -> Result<(), Box<dyn std::error::Error>> {
    let sha = ring::digest::digest(&ring::digest::SHA256, body).as_ref().to_vec();
    let mut c = g.c.clone();
    let prep = c
        .prepare_upload(g.rq(PrepareUploadReq {
            ctx: g.ctx(),
            extents: vec![ExtentSpec {
                sha256: sha.clone(),
                len: body.len() as u32,
                block: false,
            }],
        }))
        .await
        .map_err(|e| en(&e))?
        .into_inner();
    by.prepared += 1;
    let t = &prep.targets[0];
    if t.exists {
        by.exists += 1;
    } else {
        let mut r = reqwest::Client::new().put(&t.url).body(body.to_vec());
        for h in &t.headers {
            if !h.name.eq_ignore_ascii_case("content-length") {
                r = r.header(h.name.clone(), h.value.clone());
            }
        }
        let st = r.send().await.map_err(|e| e.to_string())?.status();
        if !st.is_success() {
            return Err(format!("PUT {st}").into());
        }
        by.put += body.len() as u64;
        by.puts += 1;
    }
    let crcs: Vec<u32> = body.chunks(ck).map(crc32c).collect();
    let cr = c
        .commit_extents(g.rq(CommitExtentsReq {
            ctx: g.ctx(),
            ino,
            extents: vec![ExtentRef {
                sha256: sha,
                len: body.len() as u32,
                first_chunk: first,
                chunk_crc32c: crcs,
            }],
            publish_size: false,
            new_size: 0,
        }))
        .await
        .map_err(|e| en(&e))?
        .into_inner();
    if !cr.applied {
        return Err("commit refused (missing object)".into());
    }
    by.commits += 1;
    Ok(())
}

/// Uploads one block (PrepareUpload block=true + PUT when needed) and returns its sha256.
async fn up_block(g: &mut G, block: &[u8]) -> Result<Vec<u8>, String> {
    let sha = ring::digest::digest(&ring::digest::SHA256, block).as_ref().to_vec();
    let mut c = g.c.clone();
    let prep = c
        .prepare_upload(g.rq(PrepareUploadReq {
            ctx: g.ctx(),
            extents: vec![ExtentSpec {
                sha256: sha.clone(),
                len: block.len() as u32,
                block: true,
            }],
        }))
        .await
        .map_err(|e| en(&e))?
        .into_inner();
    let t = &prep.targets[0];
    if !t.exists {
        let mut r = reqwest::Client::new().put(&t.url).body(block.to_vec());
        for h in &t.headers {
            if !h.name.eq_ignore_ascii_case("content-length") {
                r = r.header(h.name.clone(), h.value.clone());
            }
        }
        let st = r.send().await.map_err(|e| e.to_string())?.status();
        if !st.is_success() {
            return Err(format!("PUT {st}"));
        }
    }
    Ok(sha)
}
/// One CommitBlock with ONE entry covering the whole block (file bytes = block bytes, `len` <= 30000 * k) on `ino` (0 + create for a new file); returns the entry result.
async fn commit_one(
    g: &mut G,
    sha: &[u8],
    block: &[u8],
    ino: u64,
    create: Option<BlockEntryCreate>,
    expect: i64,
) -> Result<BlockEntryResult, String> {
    let ck = 30_000usize;
    let e = BlockEntry {
        ino,
        create,
        first_chunk: 0,
        block_off: 0,
        len: block.len() as u32,
        chunk_crc32c: block.chunks(ck).map(crc32c).collect(),
        publish_size: true,
        new_size: block.len() as u64,
        mtime_ns: 0,
        expect_ctime_ns: expect,
    };
    let mut c = g.c.clone();
    let r = c
        .commit_block(g.rq(CommitBlockReq {
            ctx: g.ctx(),
            block: Some(BlockRef {
                sha256: sha.to_vec(),
                len: block.len() as u32,
            }),
            entries: vec![e],
        }))
        .await
        .map_err(|e| en(&e))?
        .into_inner();
    r.results.into_iter().next().ok_or_else(|| "no result".to_string())
}
async fn read_whole(g: &mut G, ino: u64, len: usize) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    while out.len() < len {
        let r =
            g.c.read(g.rq(ReadReq {
                ctx: g.ctx(),
                ino,
                offset: out.len() as u64,
                len: 1 << 20,
            }))
            .await
            .map_err(|e| en(&e))?
            .into_inner();
        if r.data.is_empty() {
            break;
        }
        out.extend_from_slice(&r.data);
    }
    Ok(out)
}
fn crc32c(d: &[u8]) -> u32 {
    // CRC-32C (Castagnoli), bitwise: a probe tool, speed does not matter
    let mut c = !0u32;
    for &b in d {
        c ^= u32::from(b);
        for _ in 0..8 {
            c = if c & 1 == 1 { (c >> 1) ^ 0x82F6_3B78 } else { c >> 1 };
        }
    }
    !c
}
fn payload(len: usize, seed: u64) -> Vec<u8> {
    // incompressible-looking, deterministic
    let mut s = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..len)
        .map(|_| {
            s ^= s << 13;
            s ^= s >> 7;
            s ^= s << 17;
            (s >> 24) as u8
        })
        .collect()
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let a: Vec<String> = std::env::args().collect();
    if a.len() < 4 {
        eprintln!("usage: VOL=.. bloom-amp <url> <token-file> <cmd> [args]");
        std::process::exit(64);
    }
    let token = std::fs::read_to_string(&a[2])?.trim().to_string();
    rustls::crypto::ring::default_provider().install_default().ok();
    let mut ep = Channel::from_shared(a[1].clone())?;
    if let Ok(ca) = std::env::var("CA_PEM") {
        // TLS server: CA_PEM=<ca.pem path>, TLS_DOMAIN (default bloom-server)
        let tls = tonic::transport::ClientTlsConfig::new()
            .ca_certificate(tonic::transport::Certificate::from_pem(std::fs::read(ca)?))
            .domain_name(std::env::var("TLS_DOMAIN").unwrap_or_else(|_| "bloom-server".into()));
        ep = ep.tls_config(tls)?;
    }
    let ep2 = ep.clone();
    let c = BloomFsClient::new(ep.connect().await?)
        .max_decoding_message_size(16 << 20)
        .max_encoding_message_size(16 << 20);
    let c_b = BloomFsClient::new(ep2.connect().await?); // a SECOND connection (ryw-rename)
    let mut g = G {
        c,
        token,
        vol: std::env::var("VOL")?,
        sess: std::env::var("SESS").unwrap_or_default(),
    };
    let n = |i: usize| -> u64 { a.get(i).and_then(|x| x.parse().ok()).unwrap_or(0) };
    match a[3].as_str() {
        "seq-write" => {
            let ino = g.file(1, "seq").await?;
            let mib = n(4);
            for k in 0..mib {
                g.write(ino, k << 20, payload(1 << 20, k), false).await?;
            }
            println!("seq-write {mib} MiB payload {} B ino {ino}", mib << 20);
        }
        "seq-blocks" => {
            let ino = g.file(1, "seqb").await?;
            let total = n(4) << 20;
            let blk = 990_000usize;
            let (mut off, mut first) = (0usize, 0u64);
            while (off as u64) < total {
                let l = blk.min((total as usize) - off);
                g.blocks(ino, first, payload(l, first)).await?;
                off += l;
                first += 33;
            }
            g.setsize(ino, total).await?;
            println!("seq-blocks payload {total} B ino {ino}");
        }
        "small" => {
            let d = match g.lookup(1, "d").await {
                Ok(i) => i,
                Err(_) => g.mkdir(1, "d").await?,
            };
            let (cnt, sz) = (n(4), n(5) as usize);
            for k in 0..cnt {
                let i = g.create(d, &format!("file-{k:05}")).await?;
                g.write(i, 0, payload(sz, k), false).await?;
            }
            println!("small {cnt} files x {sz} B payload {} B", cnt * sz as u64);
        }
        "ovr-prep" => {
            let ino = g.file(1, "big").await?;
            let mib = n(4);
            for k in 0..mib {
                g.write(ino, k << 20, payload(1 << 20, k + 7), false).await?;
            }
            println!("ovr-prep {mib} MiB ino {ino}");
        }
        "ovr" => {
            let ino = g.lookup(1, "big").await?;
            let (cnt, sz, seed) = (n(4), n(5) as usize, n(6));
            let size = 3u64 << 20;
            let mut s = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            let mut chunks = std::collections::BTreeSet::new();
            for k in 0..cnt {
                s ^= s << 13;
                s ^= s >> 7;
                s ^= s << 17;
                let off = s % (size - sz as u64);
                chunks.insert(off / 30_000);
                chunks.insert((off + sz as u64 - 1) / 30_000);
                g.write(ino, off, payload(sz, k + seed), false).await?;
            }
            println!("ovr {cnt} x {sz} B, distinct chunks touched {}", chunks.len());
        }
        "branch" => {
            let r =
                g.c.create_branch(g.rq(CreateBranchReq {
                    ctx: g.ctx(),
                    from_ref: "main".into(),
                    name: a[4].clone(),
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            println!("branch {:?}", r.branch);
        }
        "commit" => {
            let r =
                g.c.commit(g.rq(CommitReq {
                    ctx: g.ctx(),
                    branch: "main".into(),
                    message: "amp".into(),
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            println!("commit {}", r.commit_id);
        }
        "commit-branch" => {
            let r =
                g.c.commit(g.rq(CommitReq {
                    ctx: g.ctx(),
                    branch: a[4].clone(),
                    message: "amp".into(),
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            println!("commit {}", r.commit_id);
        }
        "append" => {
            let ino = g.file(1, "app").await?;
            let (cnt, sz) = (n(4), n(5) as usize);
            for k in 0..cnt {
                g.write(ino, 0, payload(sz, k), true).await?;
            }
            println!("append {cnt} x {sz} B payload {} B", cnt * sz as u64);
        }
        "churn" => {
            let (cnt, sz) = (n(4), n(5) as usize);
            for k in 0..cnt {
                let t = format!("f.tmp.{k}");
                let i = g.create(1, &t).await?;
                g.write(i, 0, payload(sz, k), false).await?;
                g.rename(&t, "f").await?;
            }
            println!("churn {cnt} x {sz} B (live payload {sz} B)");
        }
        // chunk-probe (needs a server with a chunk store, BLOOMD_CHUNK_STORE): ChunkStoreInfo, PrepareUpload of one random extent, PUT it to the presigned URL (and a tampered one), PrepareUpload again (exists), tiny quota/validation checks
        "chunk-probe" => {
            let chunks = if n(4) == 0 { 32 } else { n(4) as usize };
            let info =
                g.c.chunk_store_info(g.rq(ChunkStoreInfoReq { ctx: g.ctx() }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
            println!(
                "info: enabled={} chunk={} min={} max={} pref={} ttl={}s scheme={} max_extents={}",
                info.enabled,
                info.chunk_size,
                info.extent_min_chunks,
                info.extent_max_chunks,
                info.extent_pref_chunks,
                info.url_ttl_s,
                info.scheme,
                info.max_extents_per_call
            );
            let seed = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos() as u64;
            let body = payload(chunks * info.chunk_size as usize, seed);
            let sha = ring::digest::digest(&ring::digest::SHA256, &body).as_ref().to_vec();
            let spec = ExtentSpec {
                sha256: sha.clone(),
                len: body.len() as u32,
                block: false,
            };
            let prep = |g: &mut G, specs: Vec<ExtentSpec>| {
                let rq = g.rq(PrepareUploadReq {
                    ctx: g.ctx(),
                    extents: specs,
                });
                let mut c = g.c.clone();
                async move { c.prepare_upload(rq).await.map(|r| r.into_inner()) }
            };
            let r1 = prep(&mut g, vec![spec.clone()]).await.map_err(|e| en(&e))?;
            let t = &r1.targets[0];
            println!(
                "prepare #1: exists={} method={} headers={:?} expires_unix_ms={} url_host_path={}",
                t.exists,
                t.method,
                t.headers.iter().map(|h| h.name.clone()).collect::<Vec<_>>(),
                t.expires_unix_ms,
                t.url.split('?').next().unwrap_or("")
            );
            let http = reqwest::Client::new();
            let put = |url: String, hs: &Vec<Header>, b: Vec<u8>| {
                let http = http.clone();
                let hs = hs.clone();
                async move {
                    let mut r = http.put(url).body(b);
                    for h in &hs {
                        r = r.header(h.name.clone(), h.value.clone());
                    }
                    r.send().await.map(|x| x.status().as_u16())
                }
            };
            let mut bad = t.url.clone();
            bad.push('0'); // corrupt the signature
            println!(
                "PUT tampered signature -> {:?} (expect 403)",
                put(bad, &t.headers, body.clone()).await.map_err(|e| e.to_string())
            );
            let t0 = std::time::Instant::now();
            println!(
                "PUT presigned -> {:?} ({} bytes in {} ms)",
                put(t.url.clone(), &t.headers, body.clone())
                    .await
                    .map_err(|e| e.to_string()),
                body.len(),
                t0.elapsed().as_millis()
            );
            // is the signed Content-Length enforced? a second extent, body one byte SHORT: 403 when the store enforces it (V4 with BLOOMD_CHUNK_SIGN_LENGTH=1), 200 otherwise (then the server's HEAD at commit catches the size)
            {
                let b2 = payload(chunks * info.chunk_size as usize, seed ^ 0x55);
                let sha2 = ring::digest::digest(&ring::digest::SHA256, &b2).as_ref().to_vec();
                let rr = prep(
                    &mut g,
                    vec![ExtentSpec {
                        sha256: sha2,
                        len: b2.len() as u32,
                        block: false,
                    }],
                )
                .await
                .map_err(|e| en(&e))?;
                let t2 = &rr.targets[0];
                println!(
                    "short body (declared {} sent {}): headers={:?} -> {:?}",
                    b2.len(),
                    b2.len() - 1,
                    t2.headers.iter().map(|h| h.name.clone()).collect::<Vec<_>>(),
                    put(
                        t2.url.clone(),
                        &t2.headers
                            .iter()
                            .filter(|h| !h.name.eq_ignore_ascii_case("content-length"))
                            .cloned()
                            .collect(),
                        b2[..b2.len() - 1].to_vec()
                    )
                    .await
                    .map_err(|e| e.to_string())
                );
            }
            let r2 = prep(&mut g, vec![spec.clone()]).await.map_err(|e| en(&e))?;
            println!("prepare #2 after upload: exists={} (expect true)", r2.targets[0].exists);
            let wrong = prep(
                &mut g,
                vec![ExtentSpec {
                    sha256: sha.clone(),
                    len: spec.len + 30_000,
                    block: false,
                }],
            )
            .await
            .map_err(|e| en(&e))?;
            println!(
                "prepare with another length: exists={} (expect false)",
                wrong.targets[0].exists
            );
            for (what, specs) in [
                (
                    "too small",
                    vec![ExtentSpec {
                        sha256: sha.clone(),
                        len: 30_000,
                        block: false,
                    }],
                ),
                (
                    "bad hash",
                    vec![ExtentSpec {
                        sha256: vec![1; 5],
                        len: spec.len,
                        block: false,
                    }],
                ),
                ("empty", vec![]),
                (
                    "not a multiple",
                    vec![ExtentSpec {
                        sha256: sha.clone(),
                        len: spec.len + 1,
                        block: false,
                    }],
                ),
            ] {
                println!(
                    "prepare {what}: {}",
                    match prep(&mut g, specs).await {
                        Ok(_) => "ACCEPTED (unexpected)".to_string(),
                        Err(e) => format!("{} (expect InvalidArgument)", en(&e)),
                    }
                );
            }
            println!(
                "commit_extents: {}",
                match g
                    .c
                    .commit_extents(g.rq(CommitExtentsReq {
                        ctx: g.ctx(),
                        ino: 2,
                        extents: vec![],
                        publish_size: false,
                        new_size: 0
                    }))
                    .await
                {
                    Ok(_) => "OK (unexpected: an empty extent list must be refused)".to_string(),
                    Err(e) => format!("{:?}", e.code()),
                }
            );
        }
        // chunk-e2e (needs a chunk store): the whole write/read cycle of file data in the object store (pointer rows) on a volume at model generation 2 (the default for new volumes):
        // Create file, PrepareUpload + PUT one extent, CommitExtents, SetAttr(size), Read it back through the server (pointer resolution), a 100 B overwrite (copy-up), Read again, a second commit with a missing object
        // block-e2e N [SIZE]: N small files (SIZE bytes each, default 3000; every 7th file is 70,000 B = 3 chunks with a short tail) packed in ONE block, created by CommitBlock in one transaction, read back by Read and ReadPlanMany, idempotent retry, a missing object, and the data_in_store refusal
        "block-e2e" => {
            let nfiles = if n(4) == 0 { 40 } else { n(4) as usize };
            let small = if n(5) == 0 { 3000usize } else { n(5) as usize };
            let info =
                g.c.chunk_store_info(g.rq(ChunkStoreInfoReq { ctx: g.ctx() }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
            println!(
                "info: blocks_enabled={} block_max={} pref={} max_entries={} data_in_store={}",
                info.blocks_enabled,
                info.block_max_bytes,
                info.block_pref_bytes,
                info.max_entries_per_commit,
                info.data_in_store
            );
            let ck = info.chunk_size as usize;
            let tag = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_secs();
            let dir = g.mkdir(1, &format!("bx-{tag}")).await?;
            let (mut block, mut entries, mut want) = (
                Vec::<u8>::new(),
                Vec::<BlockEntry>::new(),
                Vec::<(String, Vec<u8>)>::new(),
            );
            for k in 0..nfiles {
                let len = if k % 7 == 6 { 70_000 } else { small + k };
                let body = payload(len, 1000 + k as u64);
                let off = block.len() as u32;
                block.extend_from_slice(&body);
                let crcs: Vec<u32> = body.chunks(ck).map(crc32c).collect();
                let name = format!("f{k:04}");
                entries.push(BlockEntry {
                    ino: 0,
                    create: Some(BlockEntryCreate {
                        parent: dir,
                        name: name.clone(),
                        mode: 0o644,
                        uid: 0,
                        gid: 0,
                        excl: true,
                    }),
                    first_chunk: 0,
                    block_off: off,
                    len: len as u32,
                    chunk_crc32c: crcs,
                    publish_size: true,
                    new_size: len as u64,
                    mtime_ns: 1_700_000_000_000_000_000,
                    expect_ctime_ns: 0,
                });
                want.push((name, body));
            }
            let sha = ring::digest::digest(&ring::digest::SHA256, &block).as_ref().to_vec();
            let mut c = g.c.clone();
            // 0. before the upload: the object is missing: nothing applied
            let r0 = c
                .commit_block(g.rq(CommitBlockReq {
                    ctx: g.ctx(),
                    block: Some(BlockRef {
                        sha256: sha.clone(),
                        len: block.len() as u32,
                    }),
                    entries: entries.clone(),
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            println!("commit before upload: applied={} missing={}", r0.applied, r0.missing);
            let prep = c
                .prepare_upload(g.rq(PrepareUploadReq {
                    ctx: g.ctx(),
                    extents: vec![ExtentSpec {
                        sha256: sha.clone(),
                        len: block.len() as u32,
                        block: true,
                    }],
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            let t = &prep.targets[0];
            if !t.exists {
                let mut r = reqwest::Client::new().put(&t.url).body(block.clone());
                for h in &t.headers {
                    if !h.name.eq_ignore_ascii_case("content-length") {
                        r = r.header(h.name.clone(), h.value.clone());
                    }
                }
                println!(
                    "PUT block {} bytes ({} files) -> {}",
                    block.len(),
                    nfiles,
                    r.send().await.map_err(|e| e.to_string())?.status()
                );
            }
            let t0 = std::time::Instant::now();
            let r1 = c
                .commit_block(g.rq(CommitBlockReq {
                    ctx: g.ctx(),
                    block: Some(BlockRef {
                        sha256: sha.clone(),
                        len: block.len() as u32,
                    }),
                    entries: entries.clone(),
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            println!(
                "commit: applied={} missing={} rows={} ok={}/{} in {} ms",
                r1.applied,
                r1.missing,
                r1.rows,
                r1.results.iter().filter(|x| x.status == 0).count(),
                r1.results.len(),
                t0.elapsed().as_millis()
            );
            // retry (excl creates now fail EEXIST per entry: the idempotent form names the inodes)
            let r2 = c
                .commit_block(g.rq(CommitBlockReq {
                    ctx: g.ctx(),
                    block: Some(BlockRef {
                        sha256: sha.clone(),
                        len: block.len() as u32,
                    }),
                    entries: entries.clone(),
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            println!(
                "retry with excl creates: applied={} statuses={:?}",
                r2.applied,
                r2.results
                    .iter()
                    .map(|x| x.status)
                    .collect::<std::collections::BTreeSet<_>>()
            );
            let mut entries2 = entries.clone();
            for (e, res) in entries2.iter_mut().zip(&r1.results) {
                e.create = None;
                e.ino = res.ino;
            }
            let r3 = c
                .commit_block(g.rq(CommitBlockReq {
                    ctx: g.ctx(),
                    block: Some(BlockRef {
                        sha256: sha.clone(),
                        len: block.len() as u32,
                    }),
                    entries: entries2,
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            println!(
                "idempotent retry by inode: applied={} ok={}/{}",
                r3.applied,
                r3.results.iter().filter(|x| x.status == 0).count(),
                r3.results.len()
            );
            // read back: plain Read and ReadPlanMany
            let mut bad = 0usize;
            for ((name, body), res) in want.iter().zip(&r1.results) {
                let mut out = Vec::new();
                while out.len() < body.len() {
                    let r =
                        g.c.read(g.rq(ReadReq {
                            ctx: g.ctx(),
                            ino: res.ino,
                            offset: out.len() as u64,
                            len: 1 << 20,
                        }))
                        .await
                        .map_err(|e| en(&e))?
                        .into_inner();
                    if r.data.is_empty() {
                        break;
                    }
                    out.extend_from_slice(&r.data);
                }
                if out != *body {
                    bad += 1;
                    println!("MISMATCH (Read) {name}");
                }
            }
            println!("Read back: {} files, mismatches {}", want.len(), bad);
            let http = reqwest::Client::new();
            let plans = c
                .read_plan_many(g.rq(ReadPlanManyReq {
                    ctx: g.ctx(),
                    inos: r1.results.iter().map(|x| x.ino).collect(),
                    per_file_max_bytes: 0,
                    total_max_bytes: 0,
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            let (mut bad2, mut segs, mut gets) = (0usize, 0usize, 0usize);
            let mut cache: std::collections::HashMap<Vec<u8>, Vec<u8>> = Default::default();
            for (fp, (name, body)) in plans.files.iter().zip(&want) {
                let mut out = vec![0u8; fp.size as usize];
                for sg in &fp.segments {
                    segs += 1;
                    match &sg.kind {
                        Some(segment::Kind::InlineData(d)) => {
                            out[sg.offset as usize..sg.offset as usize + d.len()].copy_from_slice(d)
                        }
                        Some(segment::Kind::Remote(rm)) => {
                            if !cache.contains_key(&rm.sha256) {
                                // whole block once: one GET serves every file of the block
                                let mut rq = http.get(&rm.url);
                                for h in &rm.headers {
                                    rq = rq.header(h.name.clone(), h.value.clone());
                                }
                                let b = rq
                                    .send()
                                    .await
                                    .map_err(|e| e.to_string())?
                                    .bytes()
                                    .await
                                    .map_err(|e| e.to_string())?
                                    .to_vec();
                                gets += 1;
                                cache.insert(rm.sha256.clone(), b);
                            }
                            let blk = &cache[&rm.sha256];
                            let part = &blk[rm.obj_off as usize..rm.obj_off as usize + sg.len as usize];
                            for (k, ch) in part.chunks(ck).enumerate() {
                                if crc32c(ch) != rm.chunk_crc32c[k] {
                                    bad2 += 1;
                                    println!("CRC MISMATCH {name} chunk {k}");
                                }
                            }
                            out[sg.offset as usize..sg.offset as usize + part.len()].copy_from_slice(part);
                        }
                        None => {}
                    }
                }
                if out != *body {
                    bad2 += 1;
                    println!("MISMATCH (ReadPlanMany) {name}");
                }
            }
            println!(
                "ReadPlanMany: {} files, {} segments, {} block GETs for {} files, mismatches {}",
                plans.files.len(),
                segs,
                gets,
                plans.files.len(),
                bad2
            );
            // the policy: file data through Write is refused on a block volume
            let probe = g.create(dir, "wprobe").await?;
            match g
                .c
                .write(g.rq(WriteReq {
                    ctx: g.ctx(),
                    ino: probe,
                    offset: 0,
                    data: vec![1, 2, 3],
                    append: false,
                }))
                .await
            {
                Ok(_) => println!("Write of 3 bytes: ACCEPTED (not a block volume)"),
                Err(e) => println!(
                    "Write of 3 bytes: refused {:?} x-errno {:?}",
                    e.code(),
                    e.metadata().get("x-errno").and_then(|v| v.to_str().ok())
                ),
            }
            println!("dir bx-{tag} ino {dir}");
        }
        // block-churn N REWRITE [SIZE]: dir bc-<tag> with N small files (seed 1000+k) in block A, then the first REWRITE files rewritten (seed 5000+k, same size) in block B by CommitBlock on their inodes: block A keeps only N-REWRITE live files.
        // Prints the directory name for `block-check`. The two blocks are what the server's repack job (BLOOMD_REPACK=1) looks for (A mostly dead, A and B small).
        "block-churn" => {
            let nfiles = if n(4) == 0 { 60 } else { n(4) as usize };
            let rewrite = n(5) as usize;
            let small = if n(6) == 0 { 2000usize } else { n(6) as usize };
            let info =
                g.c.chunk_store_info(g.rq(ChunkStoreInfoReq { ctx: g.ctx() }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
            let ck = info.chunk_size as usize;
            let tag = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_secs();
            let dirname = format!("bc-{tag}");
            let dir = g.mkdir(1, &dirname).await?;
            let mut c = g.c.clone();
            let http = reqwest::Client::new();
            let mut inos: Vec<u64> = vec![];
            for (round, seed0, count) in [(0usize, 1000u64, nfiles), (1usize, 5000u64, rewrite)] {
                if count == 0 {
                    continue;
                }
                let (mut block, mut entries) = (Vec::<u8>::new(), Vec::<BlockEntry>::new());
                for k in 0..count {
                    let len = small + k * 7;
                    let body = payload(len, seed0 + k as u64);
                    let off = block.len() as u32;
                    block.extend_from_slice(&body);
                    let crcs: Vec<u32> = body.chunks(ck).map(crc32c).collect();
                    let (ino, create) = if round == 0 {
                        (
                            0,
                            Some(BlockEntryCreate {
                                parent: dir,
                                name: format!("f{k:04}"),
                                mode: 0o644,
                                uid: 0,
                                gid: 0,
                                excl: true,
                            }),
                        )
                    } else {
                        (inos[k], None)
                    };
                    entries.push(BlockEntry {
                        ino,
                        create,
                        first_chunk: 0,
                        block_off: off,
                        len: len as u32,
                        chunk_crc32c: crcs,
                        publish_size: true,
                        new_size: len as u64,
                        mtime_ns: 0,
                        expect_ctime_ns: 0,
                    });
                }
                let sha = ring::digest::digest(&ring::digest::SHA256, &block).as_ref().to_vec();
                let prep = c
                    .prepare_upload(g.rq(PrepareUploadReq {
                        ctx: g.ctx(),
                        extents: vec![ExtentSpec {
                            sha256: sha.clone(),
                            len: block.len() as u32,
                            block: true,
                        }],
                    }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
                let t = &prep.targets[0];
                if !t.exists {
                    let mut r = http.put(&t.url).body(block.clone());
                    for h in &t.headers {
                        if !h.name.eq_ignore_ascii_case("content-length") {
                            r = r.header(h.name.clone(), h.value.clone());
                        }
                    }
                    let st = r.send().await.map_err(|e| e.to_string())?.status();
                    println!("PUT block {} ({} bytes, {} files) -> {}", round, block.len(), count, st);
                }
                let r = c
                    .commit_block(g.rq(CommitBlockReq {
                        ctx: g.ctx(),
                        block: Some(BlockRef {
                            sha256: sha,
                            len: block.len() as u32,
                        }),
                        entries,
                    }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
                println!(
                    "commit block {}: applied={} ok={}/{} rows={}",
                    round,
                    r.applied,
                    r.results.iter().filter(|x| x.status == 0).count(),
                    r.results.len(),
                    r.rows
                );
                if round == 0 {
                    inos = r.results.iter().map(|x| x.ino).collect();
                }
            }
            println!("dir {dirname} files {nfiles} rewritten {rewrite} size {small}");
        }
        // block-check DIR N REWRITE [SIZE]: every file of DIR read back (Read) and compared with the bytes block-churn wrote (seed 5000+k for k < REWRITE, else 1000+k). Exit 3 on any mismatch.
        "block-check" => {
            let dirname = a[4].clone();
            let nfiles = n(5) as usize;
            let rewrite = n(6) as usize;
            let small = if n(7) == 0 { 2000usize } else { n(7) as usize };
            let dir = g.lookup(1, &dirname).await?;
            let (mut bad, mut ok) = (0usize, 0usize);
            for k in 0..nfiles {
                let len = small + k * 7;
                let want = payload(len, if k < rewrite { 5000 + k as u64 } else { 1000 + k as u64 });
                let ino = match g.lookup(dir, &format!("f{k:04}")).await {
                    Ok(i) => i,
                    Err(e) => {
                        println!("MISSING f{k:04}: {e}");
                        bad += 1;
                        continue;
                    }
                };
                let mut out = Vec::new();
                while out.len() < len {
                    let r =
                        g.c.read(g.rq(ReadReq {
                            ctx: g.ctx(),
                            ino,
                            offset: out.len() as u64,
                            len: 1 << 20,
                        }))
                        .await
                        .map_err(|e| en(&e))?
                        .into_inner();
                    if r.data.is_empty() {
                        break;
                    }
                    out.extend_from_slice(&r.data);
                }
                if out == want {
                    ok += 1;
                } else {
                    bad += 1;
                    println!("MISMATCH f{k:04} (len {} want {})", out.len(), len);
                }
            }
            println!("block-check {dirname}: {ok} ok, {bad} bad");
            if bad > 0 {
                std::process::exit(3);
            }
        }
        // block-soak NFILES ITERS [INDEX_BYTES] [PAUSE_MS]: git-like churn on a block volume. Setup: dir bs-<tag> with NFILES small files plus an `index` file (default 1,200,000 B). Each iteration rewrites ONE group of files (20 random small files + the whole index, new content) in ONE block
        // (PrepareUpload + hedge-less PUT + ONE CommitBlock on the existing inodes) and every 10 iterations (and at the end) reads EVERY file back and compares it with the model. Prints per iteration the block bytes; exit 3 on any mismatch.
        "block-soak" => {
            let nfiles = if n(4) == 0 { 100 } else { n(4) as usize };
            let iters = if n(5) == 0 { 30 } else { n(5) as usize };
            let idx_len = if n(6) == 0 { 1_200_000usize } else { n(6) as usize };
            let pause = n(7);
            let info =
                g.c.chunk_store_info(g.rq(ChunkStoreInfoReq { ctx: g.ctx() }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
            let ck = info.chunk_size as usize;
            let tag = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_secs();
            let dirname = format!("bs-{tag}");
            let dir = g.mkdir(1, &dirname).await?;
            let mut c = g.c.clone();
            let http = reqwest::Client::new();
            // model: (name, len, seed); inode numbers after the first commit
            let mut model: Vec<(String, usize, u64)> = (0..nfiles)
                .map(|k| (format!("f{k:04}"), 1500 + (k * 37) % 9000, 100 + k as u64))
                .collect();
            model.push(("index".into(), idx_len, 77));
            let mut inos: Vec<u64> = vec![0; model.len()];
            let mut rng = 0x1234_5678_9ABC_DEF1u64 ^ tag;
            let mut next = move || {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                rng
            };
            let mut bad_total = 0usize;
            let mut bytes_total = 0u64;
            for it in 0..=iters {
                let touch: Vec<usize> = if it == 0 {
                    (0..model.len()).collect()
                } else {
                    let mut v: Vec<usize> = (0..20.min(nfiles)).map(|_| (next() as usize) % nfiles).collect();
                    v.sort_unstable();
                    v.dedup();
                    v.push(nfiles);
                    v
                };
                let (mut block, mut entries) = (Vec::<u8>::new(), Vec::<BlockEntry>::new());
                for &k in &touch {
                    if it > 0 {
                        model[k].2 = 100_000 * it as u64 + k as u64;
                    }
                    let (name, len, seed) = model[k].clone();
                    let body = payload(len, seed);
                    let off = block.len() as u32;
                    block.extend_from_slice(&body);
                    let crcs: Vec<u32> = body.chunks(ck).map(crc32c).collect();
                    let (ino, create) = if it == 0 {
                        (
                            0,
                            Some(BlockEntryCreate {
                                parent: dir,
                                name,
                                mode: 0o644,
                                uid: 0,
                                gid: 0,
                                excl: true,
                            }),
                        )
                    } else {
                        (inos[k], None)
                    };
                    entries.push(BlockEntry {
                        ino,
                        create,
                        first_chunk: 0,
                        block_off: off,
                        len: len as u32,
                        chunk_crc32c: crcs,
                        publish_size: true,
                        new_size: len as u64,
                        mtime_ns: 0,
                        expect_ctime_ns: 0,
                    });
                }
                let sha = ring::digest::digest(&ring::digest::SHA256, &block).as_ref().to_vec();
                let prep = c
                    .prepare_upload(g.rq(PrepareUploadReq {
                        ctx: g.ctx(),
                        extents: vec![ExtentSpec {
                            sha256: sha.clone(),
                            len: block.len() as u32,
                            block: true,
                        }],
                    }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
                let t = &prep.targets[0];
                if !t.exists {
                    let mut r = http.put(&t.url).body(block.clone());
                    for h in &t.headers {
                        if !h.name.eq_ignore_ascii_case("content-length") {
                            r = r.header(h.name.clone(), h.value.clone());
                        }
                    }
                    let st = r.send().await.map_err(|e| e.to_string())?.status();
                    if !st.is_success() {
                        return Err(format!("PUT {st}").into());
                    }
                }
                let r = c
                    .commit_block(g.rq(CommitBlockReq {
                        ctx: g.ctx(),
                        block: Some(BlockRef {
                            sha256: sha,
                            len: block.len() as u32,
                        }),
                        entries,
                    }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
                let okn = r.results.iter().filter(|x| x.status == 0).count();
                if it == 0 {
                    for (res, &k) in r.results.iter().zip(&touch) {
                        inos[k] = res.ino;
                    }
                }
                bytes_total += block.len() as u64;
                println!(
                    "iter {it}: block {} B, {} files, committed {}/{} (applied={} missing={})",
                    block.len(),
                    touch.len(),
                    okn,
                    r.results.len(),
                    r.applied,
                    r.missing
                );
                if okn != r.results.len() || !r.applied {
                    bad_total += 1;
                }
                if it % 10 == 0 || it == iters {
                    let mut bad = 0usize;
                    for (k, (name, len, seed)) in model.iter().enumerate() {
                        let want = payload(*len, *seed);
                        let mut out = Vec::new();
                        while out.len() < *len {
                            let rr =
                                g.c.read(g.rq(ReadReq {
                                    ctx: g.ctx(),
                                    ino: inos[k],
                                    offset: out.len() as u64,
                                    len: 1 << 20,
                                }))
                                .await
                                .map_err(|e| en(&e))?
                                .into_inner();
                            if rr.data.is_empty() {
                                break;
                            }
                            out.extend_from_slice(&rr.data);
                        }
                        if out != want {
                            bad += 1;
                            println!("MISMATCH {name} (len {} want {len})", out.len());
                        }
                    }
                    println!("verify at iter {it}: {} files, mismatches {bad}", model.len());
                    bad_total += bad;
                }
                if pause > 0 {
                    tokio::time::sleep(std::time::Duration::from_millis(pause)).await;
                }
            }
            println!("soak {dirname}: {iters} iterations, {bytes_total} B of blocks uploaded, problems {bad_total}");
            if bad_total > 0 {
                std::process::exit(3);
            }
        }
        // block-stale: stale retries of CommitBlock (a retry that arrives after a newer write of the same file) on a block volume. Prints PASS/FAIL per check, exit 3 on a failure.
        "block-stale" => {
            let tag = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_secs();
            let dir = g.mkdir(1, &format!("bst-{tag}")).await?;
            let (p1, p2, p3, p4) = (
                payload(25_000, 1),
                payload(25_000, 2),
                payload(25_000, 3),
                payload(25_000, 4),
            );
            let (s1, s2, s3, s4) = (
                up_block(&mut g, &p1).await?,
                up_block(&mut g, &p2).await?,
                up_block(&mut g, &p3).await?,
                up_block(&mut g, &p4).await?,
            );
            let mut bad = 0usize;
            let mut check = |name: &str, ok: bool| {
                println!("{} {name}", if ok { "PASS" } else { "FAIL" });
                if !ok {
                    bad += 1;
                }
            };
            // C1: create + publish via P1
            let c1 = commit_one(
                &mut g,
                &s1,
                &p1,
                0,
                Some(BlockEntryCreate {
                    parent: dir,
                    name: "x".into(),
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                    excl: true,
                }),
                0,
            )
            .await?;
            let (ino, ct1) = (c1.ino, c1.ctime_ns);
            check(
                "C1 create+publish ok, file reads P1",
                c1.status == 0 && read_whole(&mut g, ino, 25_000).await? == p1,
            );
            // C2: overwrite via P2 with the precondition from C1's result
            let c2 = commit_one(&mut g, &s2, &p2, ino, None, ct1).await?;
            check(
                "C2 (expect = ctime of C1) ok, file reads P2",
                c2.status == 0 && c2.ctime_ns != ct1 && read_whole(&mut g, ino, 25_000).await? == p2,
            );
            // C1': the STALE retry of C1 (same rows as C1, same expectation as before C2): must be ESTALE and must NOT undo C2
            let c1r = commit_one(&mut g, &s1, &p1, ino, None, ct1).await?;
            check(
                "stale retry of the OLD commit (expect = old ctime): ESTALE 116, newer write survives",
                c1r.status == 116 && read_whole(&mut g, ino, 25_000).await? == p2,
            );
            // the ESTALE answer carries the file's CURRENT ctime (the client tells its own change from a foreign one without a GetAttr); C2 returned it as its own ctime_ns
            let real =
                g.c.get_attr(g.rq(GetAttrReq { ctx: g.ctx(), ino }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner()
                    .ctime_ns;
            check(
                "ESTALE entry carries the CURRENT ctime: result.ctime_ns == the file's real ctime == C2's ctime",
                c1r.ctime_ns != 0 && c1r.ctime_ns == real && c1r.ctime_ns == c2.ctime_ns,
            );
            // ack-lost retry of C2 itself: expect = ctime before C2 (ct1): rows already equal -> idempotent ok, nothing rewritten (ctime unchanged)
            let c2r = commit_one(&mut g, &s2, &p2, ino, None, ct1).await?;
            check(
                "ack-lost retry of the SAME commit stays idempotent (ok, ctime unchanged, still P2)",
                c2r.status == 0 && c2r.ctime_ns == c2.ctime_ns && read_whole(&mut g, ino, 25_000).await? == p2,
            );
            // a size publish that would SHRINK an existing file is refused (EINVAL) with or without the precondition, data unchanged
            let small = payload(1_000, 9);
            let ss = up_block(&mut g, &small).await?;
            let shr = commit_one(&mut g, &ss, &small, ino, None, c2.ctime_ns).await?;
            check(
                "a size publish that shrinks an existing file: EINVAL 22, file unchanged",
                shr.status == 22 && read_whole(&mut g, ino, 25_000).await? == p2,
            );
            // two concurrent commits from two blocks with the SAME expectation: exactly one wins, the other is ESTALE, the file is the winner's
            let cur = c2.ctime_ns;
            let (mut ga, mut gb) = (
                G {
                    c: g.c.clone(),
                    token: g.token.clone(),
                    vol: g.vol.clone(),
                    sess: g.sess.clone(),
                },
                G {
                    c: g.c.clone(),
                    token: g.token.clone(),
                    vol: g.vol.clone(),
                    sess: g.sess.clone(),
                },
            );
            let (ra, rb) = tokio::join!(
                commit_one(&mut ga, &s3, &p3, ino, None, cur),
                commit_one(&mut gb, &s4, &p4, ino, None, cur)
            );
            let (ra, rb) = (ra?, rb?);
            let got = read_whole(&mut g, ino, 25_000).await?;
            let wins = [ra.status == 0, rb.status == 0];
            check(
                "two concurrent commits, same expectation: exactly one ok and one ESTALE",
                wins.iter().filter(|w| **w).count() == 1 && [ra.status, rb.status].contains(&116),
            );
            check(
                "... and the file holds the winner's bytes",
                (wins[0] && got == p3) || (wins[1] && got == p4),
            );
            // WITHOUT the precondition the same stale retry is a blind overwrite (by design, see expect_ctime_ns in proto/bloom_fs.proto): it succeeds and replaces newer data
            let blind = commit_one(&mut g, &s1, &p1, ino, None, 0).await?;
            check(
                "without a precondition a replayed commit is a blind overwrite (status 0, file reads P1): the client MUST send expect_ctime_ns",
                blind.status == 0 && read_whole(&mut g, ino, 25_000).await? == p1,
            );
            // every APPLIED entry returns the file's ctime after the entry (also one that does not publish the size), so the next entry's precondition is not a false ESTALE:
            // create a 60000 B file (2 chunks, published); overwrite chunk 0 IN PLACE without publishing the size; then append chunk 2 expecting the ctime the overwrite returned.
            {
                let ck = 30_000usize;
                let mut c = g.c.clone();
                let base = payload(2 * ck, 21);
                let sbase = up_block(&mut g, &base).await?;
                let r0 = commit_one(
                    &mut g,
                    &sbase,
                    &base,
                    0,
                    Some(BlockEntryCreate {
                        parent: dir,
                        name: "inplace".into(),
                        mode: 0o644,
                        uid: 0,
                        gid: 0,
                        excl: true,
                    }),
                    0,
                )
                .await?;
                check(
                    "ctime/in-place: base file created, result carries ino and ctime",
                    r0.status == 0 && r0.ino != 0 && r0.ctime_ns != 0,
                );
                let (ino2, ct0) = (r0.ino, r0.ctime_ns);
                g.c.commit(g.rq(CommitReq {
                    ctx: g.ctx(),
                    branch: "main".into(),
                    message: "amp".into(),
                }))
                .await
                .map_err(|e| en(&e))?; // freeze: the inode now lives in a LOWER layer than the head
                let a0 =
                    g.c.get_attr(g.rq(GetAttrReq {
                        ctx: g.ctx(),
                        ino: ino2,
                    }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
                let bname = format!("bsd-{tag}");
                g.c.create_branch(g.rq(CreateBranchReq {
                    ctx: g.ctx(),
                    from_ref: "main".into(),
                    name: bname.clone(),
                }))
                .await
                .map_err(|e| en(&e))?;
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                let ow = payload(ck, 22);
                let sow = up_block(&mut g, &ow).await?;
                let e1 = BlockEntry {
                    ino: ino2,
                    create: None,
                    first_chunk: 0,
                    block_off: 0,
                    len: ck as u32,
                    chunk_crc32c: vec![crc32c(&ow)],
                    publish_size: false,
                    new_size: 0,
                    mtime_ns: 0,
                    expect_ctime_ns: 0,
                }; // a precondition needs publish_size (contract), so the unpublished overwrite carries none
                let r1 = c
                    .commit_block(g.rq(CommitBlockReq {
                        ctx: g.ctx(),
                        block: Some(BlockRef {
                            sha256: sow.clone(),
                            len: ow.len() as u32,
                        }),
                        entries: vec![e1],
                    }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
                let x1 = r1.results.first().cloned().unwrap_or_default();
                let real1 =
                    g.c.get_attr(g.rq(GetAttrReq {
                        ctx: g.ctx(),
                        ino: ino2,
                    }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner()
                    .ctime_ns;
                check(
                    "ctime/in-place: overwrite without size change applied (status 0), the result carries a NEW ctime equal to the file's real ctime",
                    x1.status == 0 && x1.ctime_ns > ct0 && x1.ctime_ns == real1,
                );
                let mut cb2 = c_b.clone();
                let a1 = cb2
                    .get_attr(g.rq(GetAttrReq {
                        ctx: g.ctx(),
                        ino: ino2,
                    }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
                check(
                    "ctime/in-place: a SECOND connection sees the new ctime and a newer mtime, same size",
                    a1.ctime_ns == x1.ctime_ns && a1.mtime_ns > a0.mtime_ns && a1.size == a0.size,
                );
                let df =
                    g.c.diff(g.rq(DiffReq {
                        ctx: g.ctx(),
                        ref_a: bname.clone(),
                        ref_b: "main".into(),
                        limit: 0,
                        cursor: String::new(),
                    }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
                check(
                    &format!(
                        "ctime/in-place: diff {bname} -> main lists the file as MODIFIED ({} changes)",
                        df.changes.len()
                    ),
                    df.changes
                        .iter()
                        .any(|c| c.path.ends_with("/inplace") && c.kind == ChangeKind::Modified as i32),
                );
                g.c.commit(g.rq(CommitReq {
                    ctx: g.ctx(),
                    branch: "main".into(),
                    message: "amp".into(),
                }))
                .await
                .map_err(|e| en(&e))?; // freeze the layer holding the unpublished overwrite rows
                let ap = payload(ck, 23);
                let sap = up_block(&mut g, &ap).await?;
                let e2 = BlockEntry {
                    ino: ino2,
                    create: None,
                    first_chunk: 2,
                    block_off: 0,
                    len: ck as u32,
                    chunk_crc32c: vec![crc32c(&ap)],
                    publish_size: true,
                    new_size: (3 * ck) as u64,
                    mtime_ns: 0,
                    expect_ctime_ns: x1.ctime_ns,
                };
                let r2 = c
                    .commit_block(g.rq(CommitBlockReq {
                        ctx: g.ctx(),
                        block: Some(BlockRef {
                            sha256: sap.clone(),
                            len: ap.len() as u32,
                        }),
                        entries: vec![e2],
                    }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
                let x2 = r2.results.first().cloned().unwrap_or_default();
                check(
                    "ctime/in-place: the append that expects the overwrite's ctime is NOT a false ESTALE (status 0) and returns a newer ctime",
                    x2.status == 0 && x2.ctime_ns >= x1.ctime_ns && x2.ctime_ns != 0,
                );
                tokio::time::sleep(std::time::Duration::from_millis(1500)).await; // layer summaries of the frozen layers are built in the background
                let got = read_whole(&mut g, ino2, 3 * ck).await?;
                check(
                    "ctime/in-place: the file reads overwrite + old chunk 1 + append",
                    got == [ow.clone(), base[ck..].to_vec(), ap.clone()].concat(),
                );
            }
            // mtime rule (POSIX write stamps NOW): an applied entry sets mtime = entry.mtime_ns when non-zero, else now; ctime = now. A client that preserves a user-set time must send it on EVERY entry.
            {
                let ck = 30_000usize;
                let mut c = g.c.clone();
                let tset: i64 = 1_600_000_000_000_000_000; // 2020-09-13
                let base = payload(2 * ck, 31);
                let sb = up_block(&mut g, &base).await?;
                let r0 = commit_one(
                    &mut g,
                    &sb,
                    &base,
                    0,
                    Some(BlockEntryCreate {
                        parent: dir,
                        name: "mtime".into(),
                        mode: 0o644,
                        uid: 0,
                        gid: 0,
                        excl: true,
                    }),
                    0,
                )
                .await?;
                let ino3 = r0.ino;
                g.c.set_attr(g.rq(SetAttrReq {
                    ctx: g.ctx(),
                    ino: ino3,
                    mask: 32,
                    mode: 0,
                    uid: 0,
                    gid: 0,
                    size: 0,
                    atime_ns: 0,
                    mtime_ns: tset,
                }))
                .await
                .map_err(|e| en(&e))?;
                let a0 =
                    g.c.get_attr(g.rq(GetAttrReq {
                        ctx: g.ctx(),
                        ino: ino3,
                    }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
                check(
                    "mtime: the user-set time T is stored (setattr mtime)",
                    a0.mtime_ns == tset,
                );
                let ow = payload(ck, 32);
                let sow = up_block(&mut g, &ow).await?;
                let ent = |mt: i64| BlockEntry {
                    ino: ino3,
                    create: None,
                    first_chunk: 0,
                    block_off: 0,
                    len: ck as u32,
                    chunk_crc32c: vec![crc32c(&ow)],
                    publish_size: false,
                    new_size: 0,
                    mtime_ns: mt,
                    expect_ctime_ns: 0,
                };
                let r1 = c
                    .commit_block(g.rq(CommitBlockReq {
                        ctx: g.ctx(),
                        block: Some(BlockRef {
                            sha256: sow.clone(),
                            len: ow.len() as u32,
                        }),
                        entries: vec![ent(tset)],
                    }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
                let a1 =
                    g.c.get_attr(g.rq(GetAttrReq {
                        ctx: g.ctx(),
                        ino: ino3,
                    }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
                check(
                    "mtime: a NON-publishing entry carrying mtime_ns = T keeps mtime == T and moves ctime",
                    r1.results.first().map(|x| x.status) == Some(0) && a1.mtime_ns == tset && a1.ctime_ns > a0.ctime_ns,
                );
                let r2 = c
                    .commit_block(g.rq(CommitBlockReq {
                        ctx: g.ctx(),
                        block: Some(BlockRef {
                            sha256: sow.clone(),
                            len: ow.len() as u32,
                        }),
                        entries: vec![ent(0)],
                    }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
                let a2 =
                    g.c.get_attr(g.rq(GetAttrReq {
                        ctx: g.ctx(),
                        ino: ino3,
                    }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
                check(
                    "mtime: an entry with mtime_ns = 0 stamps mtime = now (not T) and ctime = now",
                    r2.results.first().map(|x| x.status) == Some(0)
                        && a2.mtime_ns > tset
                        && a2.mtime_ns == a2.ctime_ns
                        && a2.ctime_ns > a1.ctime_ns,
                );
            }
            // stamp ONCE per inode per CommitBlock (the last entry of an ino writes, the earlier ones return the same ctime) and the stamp survives when the LAST entry of the ino fails
            {
                let ck = 30_000usize;
                let mut c = g.c.clone();
                let base = payload(ck, 41);
                let sb = up_block(&mut g, &base).await?;
                let r0 = commit_one(
                    &mut g,
                    &sb,
                    &base,
                    0,
                    Some(BlockEntryCreate {
                        parent: dir,
                        name: "once".into(),
                        mode: 0o644,
                        uid: 0,
                        gid: 0,
                        excl: true,
                    }),
                    0,
                )
                .await?;
                let (ino4, ct0) = (r0.ino, r0.ctime_ns);
                let parts: Vec<Vec<u8>> = (0..3).map(|k| payload(ck, 50 + k)).collect();
                let block = parts.concat();
                let sblk = up_block(&mut g, &block).await?;
                let ent = |k: usize, publish: bool| BlockEntry {
                    ino: ino4,
                    create: None,
                    first_chunk: 1 + k as u64,
                    block_off: (k * ck) as u32,
                    len: ck as u32,
                    chunk_crc32c: vec![crc32c(&parts[k])],
                    publish_size: publish,
                    new_size: (4 * ck) as u64,
                    mtime_ns: 0,
                    expect_ctime_ns: 0,
                };
                let r = c
                    .commit_block(g.rq(CommitBlockReq {
                        ctx: g.ctx(),
                        block: Some(BlockRef {
                            sha256: sblk.clone(),
                            len: block.len() as u32,
                        }),
                        entries: vec![ent(0, false), ent(1, false), ent(2, true)],
                    }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
                let st: Vec<u32> = r.results.iter().map(|x| x.status).collect();
                let cts: Vec<i64> = r.results.iter().map(|x| x.ctime_ns).collect();
                let real =
                    g.c.get_attr(g.rq(GetAttrReq {
                        ctx: g.ctx(),
                        ino: ino4,
                    }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
                check(
                    &format!(
                        "stamp once: 3 entries of one file in one call all applied {st:?} and return ONE ctime {cts:?}"
                    ),
                    st == vec![0, 0, 0] && cts[0] == cts[1] && cts[1] == cts[2] && cts[0] > ct0,
                );
                check(
                    "stamp once: the file's real ctime == that ctime, size published by the last entry (4 chunks)",
                    real.ctime_ns == cts[2] && real.size == (4 * ck) as u64,
                );
                check(
                    "stamp once: read-back of all 4 chunks is correct",
                    read_whole(&mut g, ino4, 4 * ck).await? == [base.clone(), block.clone()].concat(),
                );
                // last entry of the ino FAILS at apply time (a publish that would SHRINK the file: EINVAL per entry, the request itself is valid): the earlier applied entry still stamps the inode
                let d1 = payload(ck, 60);
                let sd = up_block(&mut g, &d1).await?;
                let e_ok = BlockEntry {
                    ino: ino4,
                    create: None,
                    first_chunk: 4,
                    block_off: 0,
                    len: ck as u32,
                    chunk_crc32c: vec![crc32c(&d1)],
                    publish_size: false,
                    new_size: 0,
                    mtime_ns: 0,
                    expect_ctime_ns: 0,
                };
                let e_bad = BlockEntry {
                    ino: ino4,
                    create: None,
                    first_chunk: 0,
                    block_off: 0,
                    len: ck as u32,
                    chunk_crc32c: vec![crc32c(&d1)],
                    publish_size: true,
                    new_size: ck as u64,
                    mtime_ns: 0,
                    expect_ctime_ns: 0,
                };
                let r2 = c
                    .commit_block(g.rq(CommitBlockReq {
                        ctx: g.ctx(),
                        block: Some(BlockRef {
                            sha256: sd.clone(),
                            len: d1.len() as u32,
                        }),
                        entries: vec![e_ok, e_bad],
                    }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
                let st2: Vec<u32> = r2.results.iter().map(|x| x.status).collect();
                let real2 =
                    g.c.get_attr(g.rq(GetAttrReq {
                        ctx: g.ctx(),
                        ino: ino4,
                    }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
                check(
                    &format!(
                        "stamp once: [applied, failed(last)] = {st2:?}: the applied entry's stamp is flushed (real ctime == its ctime, newer than before)"
                    ),
                    st2 == vec![0, 22] && real2.ctime_ns == r2.results[0].ctime_ns && real2.ctime_ns > real.ctime_ns,
                );
            }
            println!("block-stale: {} problems", bad);
            if bad > 0 {
                std::process::exit(3);
            }
        }
        // block-edit DIR N SEED [SIZE] [START]: rewrites files f0000..f<N-1> of DIR (as written by block-churn: size = SIZE + 7k, default SIZE 2000) with new content (seed SEED + k) in ONE block, one CommitBlock on the existing inodes WITH the ctime precondition (GetAttr), in the session's view (SESS = a branch name).
        // Prints the commit time. Used for the branch cost model: N changed files on a branch.
        "block-edit" => {
            let dirname = a[4].clone();
            let nf = n(5) as usize;
            let seed0 = n(6);
            let small = if n(7) == 0 { 2000usize } else { n(7) as usize };
            let k0 = n(8) as usize;
            let dir = g.lookup(1, &dirname).await?;
            let ck = 30_000usize;
            let (mut block, mut entries) = (Vec::<u8>::new(), Vec::<BlockEntry>::new());
            let t_l = std::time::Instant::now();
            for k in k0..k0 + nf {
                let ino = g.lookup(dir, &format!("f{k:04}")).await?;
                let at =
                    g.c.get_attr(g.rq(GetAttrReq { ctx: g.ctx(), ino }))
                        .await
                        .map_err(|e| en(&e))?
                        .into_inner();
                let len = small + k * 7;
                let body = payload(len, seed0 + k as u64);
                let off = block.len() as u32;
                block.extend_from_slice(&body);
                entries.push(BlockEntry {
                    ino,
                    create: None,
                    first_chunk: 0,
                    block_off: off,
                    len: len as u32,
                    chunk_crc32c: body.chunks(ck).map(crc32c).collect(),
                    publish_size: true,
                    new_size: len as u64,
                    mtime_ns: 0,
                    expect_ctime_ns: at.ctime_ns,
                });
            }
            println!(
                "lookups+getattr of {nf} files: {} ms (client side)",
                t_l.elapsed().as_millis()
            );
            let sha = up_block(&mut g, &block).await?;
            let t0 = std::time::Instant::now();
            let mut c = g.c.clone();
            let r = c
                .commit_block(g.rq(CommitBlockReq {
                    ctx: g.ctx(),
                    block: Some(BlockRef {
                        sha256: sha,
                        len: block.len() as u32,
                    }),
                    entries,
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            println!(
                "block-edit {dirname}: {nf} files in one block of {} B committed in {} ms: applied={} ok={}/{} rows={}",
                block.len(),
                t0.elapsed().as_millis(),
                r.applied,
                r.results.iter().filter(|x| x.status == 0).count(),
                r.results.len(),
                r.rows
            );
        }
        // block-text setup|edit|check DIR N [MARK R]: text files t0000.txt.. (50 lines each: "base <file> <line>") on a BLOCK volume for the line-merge tests. setup: creates N files in one block. edit MARK R: rewrites every file with the lines k % 5 == R
        // replaced by "<MARK> <file> <line>" (one CommitBlock with the ctime precondition, in the session's view: SESS = branch). check MARK1 R1 MARK2 R2: every file must show MARK1 on lines k%5==R1, MARK2 on k%5==R2, base elsewhere.
        "block-text" => {
            let (sub, dirname, nf) = (a[4].clone(), a[5].clone(), n(6) as usize);
            let ck = 30_000usize;
            let line = |f: usize, k: usize, mark: &str| format!("{mark} {f} {k}\n");
            let build = |f: usize, marks: &[(&str, usize)]| -> Vec<u8> {
                let mut t = String::new();
                for k in 0..50 {
                    let m = marks.iter().find(|(_, r)| k % 5 == *r).map_or("base", |(m, _)| *m);
                    t.push_str(&line(f, k, m));
                }
                t.into_bytes()
            };
            match sub.as_str() {
                "setup" => {
                    let dir = g.mkdir(1, &dirname).await?;
                    let (mut block, mut entries) = (Vec::<u8>::new(), Vec::<BlockEntry>::new());
                    for f in 0..nf {
                        let body = build(f, &[]);
                        let off = block.len() as u32;
                        block.extend_from_slice(&body);
                        entries.push(BlockEntry {
                            ino: 0,
                            create: Some(BlockEntryCreate {
                                parent: dir,
                                name: format!("t{f:04}.txt"),
                                mode: 0o644,
                                uid: 0,
                                gid: 0,
                                excl: true,
                            }),
                            first_chunk: 0,
                            block_off: off,
                            len: body.len() as u32,
                            chunk_crc32c: body.chunks(ck).map(crc32c).collect(),
                            publish_size: true,
                            new_size: body.len() as u64,
                            mtime_ns: 0,
                            expect_ctime_ns: 0,
                        });
                    }
                    let sha = up_block(&mut g, &block).await?;
                    let mut c = g.c.clone();
                    let r = c
                        .commit_block(g.rq(CommitBlockReq {
                            ctx: g.ctx(),
                            block: Some(BlockRef {
                                sha256: sha,
                                len: block.len() as u32,
                            }),
                            entries,
                        }))
                        .await
                        .map_err(|e| en(&e))?
                        .into_inner();
                    println!(
                        "block-text setup {dirname}: {nf} files, ok {}/{}",
                        r.results.iter().filter(|x| x.status == 0).count(),
                        r.results.len()
                    );
                }
                "edit" => {
                    let (mark, r) = (a[7].clone(), n(8) as usize);
                    let dir = g.lookup(1, &dirname).await?;
                    let (mut block, mut entries) = (Vec::<u8>::new(), Vec::<BlockEntry>::new());
                    for f in 0..nf {
                        let ino = g.lookup(dir, &format!("t{f:04}.txt")).await?;
                        let at =
                            g.c.get_attr(g.rq(GetAttrReq { ctx: g.ctx(), ino }))
                                .await
                                .map_err(|e| en(&e))?
                                .into_inner();
                        let body = build(f, &[(mark.as_str(), r)]);
                        let off = block.len() as u32;
                        block.extend_from_slice(&body);
                        entries.push(BlockEntry {
                            ino,
                            create: None,
                            first_chunk: 0,
                            block_off: off,
                            len: body.len() as u32,
                            chunk_crc32c: body.chunks(ck).map(crc32c).collect(),
                            publish_size: true,
                            new_size: body.len() as u64,
                            mtime_ns: 0,
                            expect_ctime_ns: at.ctime_ns,
                        });
                    }
                    let sha = up_block(&mut g, &block).await?;
                    let mut c = g.c.clone();
                    let rr = c
                        .commit_block(g.rq(CommitBlockReq {
                            ctx: g.ctx(),
                            block: Some(BlockRef {
                                sha256: sha,
                                len: block.len() as u32,
                            }),
                            entries,
                        }))
                        .await
                        .map_err(|e| en(&e))?
                        .into_inner();
                    println!(
                        "block-text edit {dirname} {mark} k%5=={r}: ok {}/{}",
                        rr.results.iter().filter(|x| x.status == 0).count(),
                        rr.results.len()
                    );
                }
                _ => {
                    // check
                    let (m1, r1, m2, r2) = (a[7].clone(), n(8) as usize, a[9].clone(), n(10) as usize);
                    let dir = g.lookup(1, &dirname).await?;
                    let mut bad = 0usize;
                    for f in 0..nf {
                        let ino = g.lookup(dir, &format!("t{f:04}.txt")).await?;
                        let want = build(f, &[(m1.as_str(), r1), (m2.as_str(), r2)]);
                        let got = read_whole(&mut g, ino, want.len()).await?;
                        if got != want {
                            bad += 1;
                            println!("MISMATCH t{f:04}.txt (len {} want {})", got.len(), want.len());
                        }
                    }
                    println!("block-text check {dirname}: {} files, {} bad", nf, bad);
                    if bad > 0 {
                        std::process::exit(3);
                    }
                }
            }
        }
        // mkdirs A B C: a tree of A top dirs "aNN", each with B dirs "bNNN", each with C dirs "cN" (A + A*B + A*B*C directories) created by Batch ops (ReserveInos + CreateNode, <= 400 ops per batch); prints the directory count and the time.
        "mkdirs" => {
            let (na, nb, nc) = (n(4) as usize, n(5) as usize, n(6) as usize);
            let t0 = std::time::Instant::now();
            let mut c = g.c.clone();
            let mut seq = 0u64;
            let mut pool: std::collections::VecDeque<u64> = Default::default();
            let mut total = 0usize;
            let mut level: Vec<(u64, usize)> = vec![(1, 0)]; // (parent ino, depth)
            for depth in 0..3usize {
                let fan = [na, nb, nc][depth];
                let mut next: Vec<(u64, usize)> = Vec::new();
                let mut ops: Vec<BatchOp> = Vec::new();
                let mut flush = |ops: &mut Vec<BatchOp>, seq: &mut u64, g: &mut G, c: &mut BloomFsClient<Channel>| {
                    let o = std::mem::take(ops);
                    *seq += 1;
                    let rq = g.rq(BatchReq {
                        ctx: g.ctx(),
                        batch_seq: *seq,
                        fence: 0,
                        ops: o,
                        client_id: "mkdirs".into(),
                        ..Default::default()
                    });
                    let c = c.clone();
                    async move {
                        let mut c = c;
                        c.batch(rq).await.map(|_| ()).map_err(|e| en(&e))
                    }
                };
                for (parent, _) in &level {
                    for k in 0..fan {
                        if pool.is_empty() {
                            let r = c
                                .reserve_inos(g.rq(ReserveInosReq {
                                    ctx: g.ctx(),
                                    count: 4096,
                                }))
                                .await
                                .map_err(|e| en(&e))?
                                .into_inner();
                            for i in 0..r.count as u64 {
                                pool.push_back(r.first + i);
                            }
                        }
                        let ino = pool.pop_front().unwrap();
                        let name = match depth {
                            0 => format!("a{k:02}"),
                            1 => format!("b{k:03}"),
                            _ => format!("c{k}"),
                        };
                        ops.push(BatchOp {
                            op: Some(batch_op::Op::Create(CreateNode {
                                parent: *parent,
                                name,
                                ino,
                                mode: 0o040755,
                                uid: 0,
                                gid: 0,
                                atime_ns: None,
                                mtime_ns: None,
                                excl: true,
                                data: vec![],
                                symlink: String::new(),
                                rdev: 0,
                            })),
                        });
                        next.push((ino, depth + 1));
                        total += 1;
                        if ops.len() >= 120 {
                            flush(&mut ops, &mut seq, &mut g, &mut c).await?;
                        }
                    }
                }
                if !ops.is_empty() {
                    flush(&mut ops, &mut seq, &mut g, &mut c).await?;
                }
                level = next;
            }
            println!(
                "mkdirs {na}x{nb}x{nc}: {total} directories in {} ms ({seq} batches)",
                t0.elapsed().as_millis()
            );
        }
        // block-files PATH N [SEED]: N small files f0000.. created in the directory PATH (a/b/c, looked up from the root) by ONE CommitBlock with creates, in the session's view (SESS = a branch). The branch cost probe for a deep tree.
        "block-files" => {
            let (path, nf, seed) = (a[4].clone(), n(5) as usize, n(6));
            let ck = 30_000usize;
            let mut dir = 1u64;
            for part in path.split('/').filter(|p| !p.is_empty()) {
                dir = g.lookup(dir, part).await?;
            }
            let (mut block, mut entries) = (Vec::<u8>::new(), Vec::<BlockEntry>::new());
            for k in 0..nf {
                let body = payload(600 + k, seed + k as u64);
                let off = block.len() as u32;
                block.extend_from_slice(&body);
                entries.push(BlockEntry {
                    ino: 0,
                    create: Some(BlockEntryCreate {
                        parent: dir,
                        name: format!("f{k:04}"),
                        mode: 0o644,
                        uid: 0,
                        gid: 0,
                        excl: false,
                    }),
                    first_chunk: 0,
                    block_off: off,
                    len: body.len() as u32,
                    chunk_crc32c: body.chunks(ck).map(crc32c).collect(),
                    publish_size: true,
                    new_size: body.len() as u64,
                    mtime_ns: 0,
                    expect_ctime_ns: 0,
                });
            }
            let sha = up_block(&mut g, &block).await?;
            let mut c = g.c.clone();
            let r = c
                .commit_block(g.rq(CommitBlockReq {
                    ctx: g.ctx(),
                    block: Some(BlockRef {
                        sha256: sha,
                        len: block.len() as u32,
                    }),
                    entries,
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            println!(
                "block-files {path}: {nf} files ok {}/{}",
                r.results.iter().filter(|x| x.status == 0).count(),
                r.results.len()
            );
        }
        // block-short: the server-side contract checks of CommitBlock on a block volume: a chunk row after a short chunk (EINVAL), rows beyond the published size (InvalidArgument), the right way (rewrite the short chunk whole). PASS/FAIL, exit 3.
        "block-short" => {
            let tag = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_secs();
            let dir = g.mkdir(1, &format!("bsh-{tag}")).await?;
            let ck = 30_000usize;
            let mut bad = 0usize;
            let mut check = |name: &str, ok: bool| {
                println!("{} {name}", if ok { "PASS" } else { "FAIL" });
                if !ok {
                    bad += 1;
                }
            };
            let a1 = payload(100, 1);
            let sa = up_block(&mut g, &a1).await?;
            let r1 = commit_one(
                &mut g,
                &sa,
                &a1,
                0,
                Some(BlockEntryCreate {
                    parent: dir,
                    name: "x".into(),
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                    excl: true,
                }),
                0,
            )
            .await?;
            check(
                "a 100 B file (short LAST chunk, size published) is accepted",
                r1.status == 0,
            );
            let ino = r1.ino;
            // an entry starting at chunk 1 while chunk 0 is short: refused
            let b = payload(ck, 2);
            let sb = up_block(&mut g, &b).await?;
            let mut c = g.c.clone();
            let eb = BlockEntry {
                ino,
                create: None,
                first_chunk: 1,
                block_off: 0,
                len: ck as u32,
                chunk_crc32c: vec![crc32c(&b)],
                publish_size: true,
                new_size: (2 * ck) as u64,
                mtime_ns: 0,
                expect_ctime_ns: 0,
            };
            let rb = c
                .commit_block(g.rq(CommitBlockReq {
                    ctx: g.ctx(),
                    block: Some(BlockRef {
                        sha256: sb.clone(),
                        len: b.len() as u32,
                    }),
                    entries: vec![eb],
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            check(
                "an entry after a SHORT chunk (chunk 1 while chunk 0 holds 100 B): EINVAL 22 for that entry",
                rb.results.first().map(|x| x.status) == Some(22),
            );
            // rows beyond the published size: whole request invalid
            let ec = BlockEntry {
                ino,
                create: None,
                first_chunk: 0,
                block_off: 0,
                len: (2 * ck) as u32,
                chunk_crc32c: vec![crc32c(&b), crc32c(&b)],
                publish_size: true,
                new_size: 100,
                mtime_ns: 0,
                expect_ctime_ns: 0,
            };
            let two = [b.clone(), b.clone()].concat();
            let s2 = up_block(&mut g, &two).await?;
            let rc = c
                .commit_block(g.rq(CommitBlockReq {
                    ctx: g.ctx(),
                    block: Some(BlockRef {
                        sha256: s2,
                        len: two.len() as u32,
                    }),
                    entries: vec![ec],
                }))
                .await;
            check(
                "rows beyond the published size: InvalidArgument for the whole request",
                rc.is_err() && rc.as_ref().err().map(|e| e.code()) == Some(tonic::Code::InvalidArgument),
            );
            // the right way: rewrite chunk 0 whole and add chunk 1 in ONE entry
            let both = [payload(ck, 3), payload(ck, 4)].concat();
            let sb2 = up_block(&mut g, &both).await?;
            let rd = commit_one(&mut g, &sb2, &both, ino, None, 0).await?;
            check(
                "rewriting the short chunk whole together with the next one is accepted",
                rd.status == 0 && read_whole(&mut g, ino, 2 * ck).await? == both,
            );
            // SPARSE files: absent chunk rows are holes and stay legal. (1) a data entry at chunk 350 (10.5 MB) of an EMPTY file; (2) a full chunk 0 then an entry at chunk 100 (holes in between)
            let sp = commit_one(
                &mut g,
                &sa,
                &a1,
                0,
                Some(BlockEntryCreate {
                    parent: dir,
                    name: "sparse1".into(),
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                    excl: true,
                }),
                0,
            )
            .await;
            let _ = sp; // (unused: creates an extra small file; the cases below build their own)
            let mut c2 = g.c.clone();
            let mk = |g: &mut G, name: &str| {
                let n = name.to_string();
                let d = dir;
                let ctx = g.ctx();
                let tok = g.token.clone();
                let c = g.c.clone();
                async move {
                    let mut c = c;
                    let mut rq = tonic::Request::new(CreateReq {
                        ctx,
                        parent: d,
                        name: n,
                        mode: 0o644,
                        flags: 0,
                        excl: true,
                    });
                    rq.metadata_mut()
                        .insert("authorization", format!("Bearer {tok}").parse().unwrap());
                    c.create(rq).await.map(|r| r.into_inner().ino).map_err(|e| en(&e))
                }
            };
            let ino2 = mk(&mut g, "sparse2").await?;
            let far = payload(ck, 7);
            let sfar = up_block(&mut g, &far).await?;
            let ef = BlockEntry {
                ino: ino2,
                create: None,
                first_chunk: 350,
                block_off: 0,
                len: ck as u32,
                chunk_crc32c: vec![crc32c(&far)],
                publish_size: true,
                new_size: (351 * ck) as u64,
                mtime_ns: 0,
                expect_ctime_ns: 0,
            };
            let rf = c2
                .commit_block(g.rq(CommitBlockReq {
                    ctx: g.ctx(),
                    block: Some(BlockRef {
                        sha256: sfar.clone(),
                        len: far.len() as u32,
                    }),
                    entries: vec![ef],
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            check(
                "sparse: data at chunk 350 of an EMPTY file (10.5 MB hole before it) is accepted",
                rf.results.first().map(|x| x.status) == Some(0),
            );
            let head = read_whole(&mut g, ino2, 1 << 20).await?;
            check(
                "sparse: the hole reads back as zeros (first MiB all zero)",
                head.len() == (1 << 20) && head.iter().all(|b| *b == 0),
            );
            let mut tail = Vec::new();
            while tail.len() < ck {
                let r =
                    g.c.read(g.rq(ReadReq {
                        ctx: g.ctx(),
                        ino: ino2,
                        offset: (350 * ck + tail.len()) as u64,
                        len: (ck - tail.len()) as u32,
                    }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
                if r.data.is_empty() {
                    break;
                }
                tail.extend_from_slice(&r.data);
            }
            check("sparse: the data at chunk 350 reads back equal", tail == far);
            let full = payload(ck, 8);
            let sfull = up_block(&mut g, &full).await?;
            let ino3 = mk(&mut g, "sparse3").await?;
            let e0 = BlockEntry {
                ino: ino3,
                create: None,
                first_chunk: 0,
                block_off: 0,
                len: ck as u32,
                chunk_crc32c: vec![crc32c(&full)],
                publish_size: false,
                new_size: 0,
                mtime_ns: 0,
                expect_ctime_ns: 0,
            };
            let e100 = BlockEntry {
                ino: ino3,
                create: None,
                first_chunk: 100,
                block_off: 0,
                len: ck as u32,
                chunk_crc32c: vec![crc32c(&full)],
                publish_size: true,
                new_size: (101 * ck) as u64,
                mtime_ns: 0,
                expect_ctime_ns: 0,
            };
            let r3 = c2
                .commit_block(g.rq(CommitBlockReq {
                    ctx: g.ctx(),
                    block: Some(BlockRef {
                        sha256: sfull.clone(),
                        len: full.len() as u32,
                    }),
                    entries: vec![e0, e100],
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            check(
                "sparse: full chunk 0 then an entry at chunk 100 (holes 1..99): both accepted",
                r3.results.iter().all(|x| x.status == 0),
            );
            let mid = {
                let mut v = Vec::new();
                while v.len() < 1000 {
                    let r =
                        g.c.read(g.rq(ReadReq {
                            ctx: g.ctx(),
                            ino: ino3,
                            offset: (50 * ck + v.len()) as u64,
                            len: (1000 - v.len()) as u32,
                        }))
                        .await
                        .map_err(|e| en(&e))?
                        .into_inner();
                    if r.data.is_empty() {
                        break;
                    }
                    v.extend_from_slice(&r.data);
                }
                v
            };
            check(
                "sparse: a read inside the holes returns zeros",
                mid.len() == 1000 && mid.iter().all(|b| *b == 0),
            );
            println!("block-short: {bad} problems");
            if bad > 0 {
                std::process::exit(3);
            }
        }
        "chunk-e2e" => {
            let chunks = if n(4) == 0 { 32 } else { n(4) as usize };
            let info =
                g.c.chunk_store_info(g.rq(ChunkStoreInfoReq { ctx: g.ctx() }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
            let ck = info.chunk_size as usize;
            let body = payload(chunks * ck, 99);
            let sha = ring::digest::digest(&ring::digest::SHA256, &body).as_ref().to_vec();
            let name = format!(
                "cx-{}",
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)?
                    .as_secs()
            );
            let ino = g.create(1, &name).await?;
            let mut c = g.c.clone();
            let prep = c
                .prepare_upload(g.rq(PrepareUploadReq {
                    ctx: g.ctx(),
                    extents: vec![ExtentSpec {
                        sha256: sha.clone(),
                        len: body.len() as u32,
                        block: false,
                    }],
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            let t = &prep.targets[0];
            let http = reqwest::Client::new();
            if !t.exists {
                let mut r = http.put(&t.url).body(body.clone());
                for h in &t.headers {
                    if !h.name.eq_ignore_ascii_case("content-length") {
                        r = r.header(h.name.clone(), h.value.clone());
                    }
                }
                println!(
                    "PUT extent {} bytes -> {}",
                    body.len(),
                    r.send().await.map_err(|e| e.to_string())?.status()
                );
            }
            let crcs: Vec<u32> = body.chunks(ck).map(crc32c).collect();
            let eref = ExtentRef {
                sha256: sha.clone(),
                len: body.len() as u32,
                first_chunk: 0,
                chunk_crc32c: crcs,
            };
            let cr = c
                .commit_extents(g.rq(CommitExtentsReq {
                    ctx: g.ctx(),
                    ino,
                    extents: vec![eref.clone()],
                    publish_size: false,
                    new_size: 0,
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            println!(
                "commit: applied={} chunks={} missing={}",
                cr.applied,
                cr.chunks,
                cr.missing.len()
            );
            g.setsize(ino, body.len() as u64).await?;
            let read_all = |g: &mut G, ino: u64, size: usize| {
                let mut c = g.c.clone();
                let ctx = g.ctx();
                let tok = g.token.clone();
                async move {
                    let mut out = Vec::new();
                    while out.len() < size {
                        let mut rq = Request::new(ReadReq {
                            ctx: ctx.clone(),
                            ino,
                            offset: out.len() as u64,
                            len: 1 << 20,
                        });
                        rq.metadata_mut()
                            .insert("authorization", format!("Bearer {tok}").parse().unwrap());
                        let r = c.read(rq).await.map_err(|e| en(&e))?.into_inner();
                        if r.data.is_empty() {
                            break;
                        }
                        out.extend_from_slice(&r.data);
                    }
                    Ok::<_, String>(out)
                }
            };
            let got = read_all(&mut g, ino, body.len()).await?;
            println!("read back via pointers: {} bytes, equal={}", got.len(), got == body);
            let mut expect = body.clone();
            let patch = payload(100, 7);
            expect[1000..1100].copy_from_slice(&patch);
            g.write(ino, 1000, patch, false).await?;
            let got2 = read_all(&mut g, ino, body.len()).await?;
            println!(
                "after a 100 B overwrite at 1000 (copy-up of chunk 0): equal={}",
                got2 == expect
            );
            // a commit naming an object that was never uploaded: applied=false, missing lists it, nothing written
            let ghost = vec![0xEEu8; 32];
            let gr = c
                .commit_extents(g.rq(CommitExtentsReq {
                    ctx: g.ctx(),
                    ino,
                    extents: vec![ExtentRef {
                        sha256: ghost,
                        len: body.len() as u32,
                        first_chunk: 64,
                        chunk_crc32c: vec![0; chunks],
                    }],
                    publish_size: false,
                    new_size: 0,
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            println!(
                "commit of a never uploaded object: applied={} missing={}",
                gr.applied,
                gr.missing.len()
            );
            println!("file {name} ino {ino}");
        }
        // trunc NAME SIZE: SetAttr(size) on a root file (shrink or sparse grow)
        "rename" => {
            g.rename(&a[4], &a[5]).await?;
            println!("rename {} -> {}", a[4], a[5]);
        }
        "trunc" => {
            let ino = g.lookup(1, &a[4]).await?;
            g.setsize(ino, n(5)).await?;
            println!("trunc {} to {}", a[4], n(5));
        }
        // branches: ListBranches names; delete-branch NAME [force]; undelete-branch NAME; gc-status
        "branches" => {
            let r =
                g.c.list_branches(g.rq(ListBranchesReq { ctx: g.ctx() }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
            println!(
                "branches: {}",
                r.branches
                    .iter()
                    .map(|b| format!("{}({})", b.name, b.head_layer))
                    .collect::<Vec<_>>()
                    .join(" ")
            );
        }
        "delete-branch" => {
            match g
                .c
                .delete_branch(g.rq(DeleteBranchReq {
                    ctx: g.ctx(),
                    branch: a[4].clone(),
                    force: a.get(5).is_some_and(|x| x == "force"),
                }))
                .await
            {
                Ok(_) => println!("delete-branch {}: OK", a[4]),
                Err(e) => println!("delete-branch {}: {:?} {}", a[4], e.code(), en(&e)),
            }
        }
        "undelete-branch" => {
            match g
                .c
                .undelete_branch(g.rq(UndeleteBranchReq {
                    ctx: g.ctx(),
                    branch: a[4].clone(),
                }))
                .await
            {
                Ok(_) => println!("undelete-branch {}: OK", a[4]),
                Err(e) => println!("undelete-branch {}: {:?} {}", a[4], e.code(), en(&e)),
            }
        }
        "create-branch" => {
            match g
                .c
                .create_branch(g.rq(CreateBranchReq {
                    ctx: g.ctx(),
                    from_ref: a.get(5).cloned().unwrap_or_else(|| "main".into()),
                    name: a[4].clone(),
                }))
                .await
            {
                Ok(r) => println!(
                    "create-branch {}: OK {:?}",
                    a[4],
                    r.into_inner().branch.map(|b| b.head_layer)
                ),
                Err(e) => println!("create-branch {}: {:?} {}", a[4], e.code(), en(&e)),
            }
        }
        "gc-status" => {
            let r =
                g.c.gc_status(g.rq(GcStatusReq { ctx: g.ctx() }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
            println!(
                "gc-status: enabled={} layers total/live/dead {}/{}/{} commits total/live {}/{} dead_layers_pending {}",
                r.branch_gc_enabled,
                r.layers_total,
                r.layers_live,
                r.layers_dead,
                r.commits_total,
                r.commits_live,
                r.dead_layers_pending
            );
            for d in r.dead_branches {
                println!(
                    "  dead branch {} head {} base {} grace_remaining_s {}",
                    d.name, d.head_layer, d.base_commit, d.grace_remaining_s
                );
            }
        }
        // cat NAME: reads a root file through Read and prints its length and SHA-256
        "cat" => {
            let ino = g.lookup(1, &a[4]).await?;
            let mut out: Vec<u8> = Vec::new();
            loop {
                let r =
                    g.c.read(g.rq(ReadReq {
                        ctx: g.ctx(),
                        ino,
                        offset: out.len() as u64,
                        len: 1 << 20,
                    }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
                if r.data.is_empty() {
                    break;
                }
                out.extend_from_slice(&r.data);
                if r.eof {
                    break;
                }
            }
            let h: String = ring::digest::digest(&ring::digest::SHA256, &out)
                .as_ref()
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect();
            println!("{} bytes sha256 {}", out.len(), &h[..16]);
        }
        // ext-file NAME CHUNKS [TAIL BYTES]: a file whose first CHUNKS chunks are ONE extent (offloaded) and whose tail (TAIL bytes) is written inline; prints the client-side PUT bytes
        "ext-file" => {
            let (chunks, tail) = (n(5) as usize, n(6) as usize);
            let ck = 30_000usize;
            let ino = g.file(1, &a[4]).await?;
            let mut by = Bytes::default();
            put_extent(&mut g, ino, 0, &payload(chunks * ck, 11), ck, &mut by).await?;
            if tail > 0 {
                g.write(ino, (chunks * ck) as u64, payload(tail, 12), false).await?;
            }
            g.setsize(ino, (chunks * ck + tail) as u64).await?;
            println!(
                "ext-file {} chunks {} tail {}: payload {} B, S3 PUT {} B in {} PUTs",
                a[4],
                chunks,
                tail,
                chunks * ck + tail,
                by.put,
                by.puts
            );
        }
        // ext-seed NAME CHUNKS SEED: one offloaded file whose extent content is payload(SEED): the same bytes as cycle SEED-1000 of ext-churn (re-referencing an object the collector may have marked)
        "ext-seed" => {
            let (chunks, seed) = (n(5) as usize, n(6));
            let ck = 30_000usize;
            let ino = g.file(1, &a[4]).await?;
            let mut by = Bytes::default();
            put_extent(&mut g, ino, 0, &payload(chunks * ck, seed), ck, &mut by).await?;
            g.setsize(ino, (chunks * ck) as u64).await?;
            println!(
                "ext-seed {}: S3 PUT {} B in {} PUTs (exists {})",
                a[4], by.put, by.puts, by.exists
            );
        }
        // ext-churn N CHUNKS: N x (create a temp file, upload+commit one extent of CHUNKS chunks with NEW content, rename it over `f`): the rename-over churn with offloaded files
        "ext-churn" => {
            let (cnt, chunks) = (n(4), n(5) as usize);
            let ck = 30_000usize;
            let mut by = Bytes::default();
            for k in 0..cnt {
                let t = format!("f.tmp.{k}");
                let ino = g.create(1, &t).await?;
                put_extent(&mut g, ino, 0, &payload(chunks * ck, 1000 + k), ck, &mut by).await?;
                g.setsize(ino, (chunks * ck) as u64).await?;
                g.rename(&t, "f").await?;
            }
            println!(
                "ext-churn {cnt} x {chunks} chunks: live payload {} B, S3 PUT {} B in {} PUTs, prepares {} (exists {}), commits {}",
                chunks * ck,
                by.put,
                by.puts,
                by.prepared,
                by.exists,
                by.commits
            );
        }
        // plan NAME: reads a root file ONLY through ReadPlan (inline bytes, holes, presigned GET with Range + per-chunk CRC32C check) and prints length and SHA-256 (compare with `cat`)
        "plan" => {
            let ino = g.lookup(1, &a[4]).await?;
            let size =
                g.c.get_attr(g.rq(GetAttrReq { ctx: g.ctx(), ino }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner()
                    .size;
            let info =
                g.c.chunk_store_info(g.rq(ChunkStoreInfoReq { ctx: g.ctx() }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
            let ck = info.chunk_size as usize;
            let http = reqwest::Client::new();
            let (mut out, mut off, mut plans, mut gets, mut inl, mut holes) = (Vec::<u8>::new(), 0u64, 0, 0, 0, 0);
            while off < size {
                let p =
                    g.c.read_plan(g.rq(ReadPlanReq {
                        ctx: g.ctx(),
                        ino,
                        offset: off,
                        len: (size - off).min(64 << 20),
                    }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
                plans += 1;
                for sg in &p.segments {
                    assert_eq!(sg.offset, out.len() as u64, "segments must be contiguous");
                    match &sg.kind {
                        Some(segment::Kind::InlineData(b)) => {
                            inl += 1;
                            out.extend_from_slice(b);
                        }
                        None => {
                            holes += 1;
                            out.extend(std::iter::repeat(0u8).take(sg.len as usize));
                        }
                        Some(segment::Kind::Remote(r)) => {
                            gets += 1;
                            let mut rq = http
                                .get(&r.url)
                                .header("Range", format!("bytes={}-{}", r.obj_off, r.obj_off + sg.len - 1));
                            for h in &r.headers {
                                rq = rq.header(h.name.clone(), h.value.clone());
                            }
                            let resp = rq.send().await.map_err(|e| e.to_string())?;
                            let st = resp.status();
                            let b = resp.bytes().await.map_err(|e| e.to_string())?;
                            if !st.is_success() || b.len() != sg.len as usize {
                                return Err(format!(
                                    "remote segment at {}: status {st}, {} bytes for {}",
                                    sg.offset,
                                    b.len(),
                                    sg.len
                                )
                                .into());
                            }
                            for (i, sl) in b.chunks(ck).enumerate() {
                                if crc32c(sl) != r.chunk_crc32c[i] {
                                    return Err(format!(
                                        "CRC32C mismatch in chunk slice {i} of the segment at {}",
                                        sg.offset
                                    )
                                    .into());
                                }
                            }
                            out.extend_from_slice(&b);
                        }
                    }
                }
                if p.next_offset <= off {
                    return Err("ReadPlan made no progress".into());
                }
                off = p.next_offset;
            }
            out.truncate(size as usize);
            let h: String = ring::digest::digest(&ring::digest::SHA256, &out)
                .as_ref()
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect();
            println!(
                "{} bytes sha256 {} (plans {plans}, remote GETs {gets}, inline segs {inl}, holes {holes})",
                out.len(),
                &h[..16]
            );
        }
        // ls: GetAttr(root) and a plus listing of the root (directory times come from the dirent max-ever index)
        // dir-cycle N [WAIT_S]: rmdir emptiness after create+unlink. Per round: (A) ONE batch mkdir D, create F in D, unlink F, rmdir D; (B) batch1 mkdir+create, batch2 unlink+rmdir;
        // (C) batch1 mkdir+create+unlink, then a plain Rmdir RPC; (D) as C but the Rmdir waits WAIT_S seconds (orphan sweeper). Prints every non-OK result.
        "dir-cycle" => {
            let rounds = n(4) as usize;
            let wait = a.get(5).and_then(|x| x.parse::<u64>().ok()).unwrap_or(12);
            let mut c = g.c.clone();
            let mut bad = 0usize;
            let mut seq = 0u64;
            let r = c
                .reserve_inos(g.rq(ReserveInosReq {
                    ctx: g.ctx(),
                    count: 4096,
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            let mut next = r.first;
            let top = format!(
                "dc{}",
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_secs()
            );
            let tino = next;
            next += 1;
            let mk = |p: u64, name: &str, ino: u64, mode: u32| BatchOp {
                op: Some(batch_op::Op::Create(CreateNode {
                    parent: p,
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
                    rdev: 0,
                })),
            };
            let ul = |p: u64, name: &str| BatchOp {
                op: Some(batch_op::Op::Unlink(NameOp {
                    parent: p,
                    name: name.into(),
                })),
            };
            let rd = |p: u64, name: &str| BatchOp {
                op: Some(batch_op::Op::Rmdir(NameOp {
                    parent: p,
                    name: name.into(),
                })),
            };
            seq += 1;
            c.batch(g.rq(BatchReq {
                ctx: g.ctx(),
                batch_seq: seq,
                fence: 0,
                ops: vec![mk(1, &top, tino, 0o040755)],
                client_id: "dircycle".into(),
                ..Default::default()
            }))
            .await
            .map_err(|e| en(&e))?;
            for k in 0..rounds {
                for case in ["A", "B", "C", "D"] {
                    let (d, f) = (next, next + 1);
                    next += 2;
                    let dn = format!("{case}{k}d");
                    let fnm = format!("{case}{k}f");
                    let mut ops_of = |ops: Vec<BatchOp>| {
                        seq += 1;
                        BatchReq {
                            ctx: g.ctx(),
                            batch_seq: seq,
                            fence: 0,
                            ops,
                            client_id: "dircycle".into(),
                            ..Default::default()
                        }
                    };
                    let rqs: Vec<BatchReq> = match case {
                        "A" => vec![ops_of(vec![
                            mk(tino, &dn, d, 0o040755),
                            mk(d, &fnm, f, 0o100644),
                            ul(d, &fnm),
                            rd(tino, &dn),
                        ])],
                        "B" => vec![
                            ops_of(vec![mk(tino, &dn, d, 0o040755), mk(d, &fnm, f, 0o100644)]),
                            ops_of(vec![ul(d, &fnm), rd(tino, &dn)]),
                        ],
                        _ => vec![ops_of(vec![
                            mk(tino, &dn, d, 0o040755),
                            mk(d, &fnm, f, 0o100644),
                            ul(d, &fnm),
                        ])],
                    };
                    let mut res: Result<(), String> = Ok(());
                    for b in rqs {
                        if let Err(e) = c.batch(g.rq(b)).await {
                            res = Err(en(&e));
                            break;
                        }
                    }
                    if res.is_ok() && (case == "C" || case == "D") {
                        if case == "D" {
                            tokio::time::sleep(std::time::Duration::from_secs(wait)).await;
                        }
                        res = c
                            .rmdir(g.rq(NameReq {
                                ctx: g.ctx(),
                                parent: tino,
                                name: dn.clone(),
                            }))
                            .await
                            .map(|_| ())
                            .map_err(|e| en(&e));
                    }
                    if let Err(e) = res {
                        bad += 1;
                        println!("FAIL case {case} round {k}: {e}");
                    }
                }
            }
            let ls = c
                .read_dir(g.rq(ReadDirReq {
                    ctx: g.ctx(),
                    ino: tino,
                    cookie: String::new(),
                    limit: 100,
                    plus: false,
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            println!(
                "dir-cycle {top}: {rounds} rounds x4 cases, {bad} failures, leftover entries in {top}: {}",
                ls.entries.len()
            );
            if bad > 0 {
                std::process::exit(3);
            }
        }
        // ryw-rename N DELAY_MS [SEED]: read-your-writes of a name created by a Batch. Per iteration: Batch(create tmp/fI) acked on connection A, wait 0..DELAY_MS (seeded), then one of
        // 0 Lookup on A, 1 Lookup on B (second connection), 2 Rename tmp/fI -> deps/gI on A, 3 the same Rename on B, 4 PIPELINED: the Batch and the Rename are sent without waiting for the
        // ack (a client that does not order them: ENOENT is then legitimate). Prints not-found counts per mode.
        "ryw-rename" => {
            let (iters, dmax) = (n(4) as usize, n(5).max(1));
            let mut rng = if n(6) == 0 { 0x9E37_79B9_7F4A_7C15u64 } else { n(6) };
            let mut next_rand = move || {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                rng
            };
            let mut ca = g.c.clone();
            let cb = c_b.clone();
            let mut seq = 0u64;
            let r = ca
                .reserve_inos(g.rq(ReserveInosReq {
                    ctx: g.ctx(),
                    count: 4096,
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            let mut ino_next = r.first;
            let top = format!(
                "ryw{}",
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_secs()
            );
            let (tino, tmp, deps) = (ino_next, ino_next + 1, ino_next + 2);
            ino_next += 3;
            let mk = |p: u64, name: &str, ino: u64, mode: u32| BatchOp {
                op: Some(batch_op::Op::Create(CreateNode {
                    parent: p,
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
                    rdev: 0,
                })),
            };
            seq += 1;
            ca.batch(g.rq(BatchReq {
                ctx: g.ctx(),
                batch_seq: seq,
                fence: 0,
                ops: vec![
                    mk(1, &top, tino, 0o040755),
                    mk(tino, "tmp", tmp, 0o040755),
                    mk(tino, "deps", deps, 0o040755),
                ],
                client_id: "ryw".into(),
                ..Default::default()
            }))
            .await
            .map_err(|e| en(&e))?;
            tokio::time::sleep(std::time::Duration::from_millis(700)).await;
            let mut nf = [0usize; 5];
            let mut tot = [0usize; 5];
            let mut other = 0usize;
            for i in 0..iters {
                let mode = i % 5;
                let (ino, name, dst) = (ino_next, format!("f{i}"), format!("g{i}"));
                ino_next += 1;
                let batch = BatchReq {
                    ctx: g.ctx(),
                    batch_seq: {
                        seq += 1;
                        seq
                    },
                    fence: 0,
                    ops: vec![mk(tmp, &name, ino, 0o100644)],
                    client_id: "ryw".into(),
                    ..Default::default()
                };
                let rn = |c: BloomFsClient<Channel>, g: &G, name: String, dst: String| {
                    let rq = g.rq(RenameReq {
                        ctx: g.ctx(),
                        old_parent: tmp,
                        old_name: name,
                        new_parent: deps,
                        new_name: dst,
                        flags: 0,
                    });
                    async move {
                        let mut c = c;
                        c.rename(rq).await.map(|_| ())
                    }
                };
                let res: Result<(), Status> = if mode == 4 {
                    let mut cx = ca.clone();
                    let rq = g.rq(batch);
                    let bt = tokio::spawn(async move { cx.batch(rq).await.map(|_| ()) });
                    let r = rn(cb.clone(), &g, name.clone(), dst.clone()).await;
                    let _ = bt.await;
                    r
                } else {
                    ca.batch(g.rq(batch)).await.map_err(|e| {
                        println!("batch error {}", en(&e));
                        e
                    })?;
                    let d = next_rand() % (dmax + 1);
                    if d > 0 {
                        tokio::time::sleep(std::time::Duration::from_millis(d)).await;
                    }
                    match mode {
                        0 => ca
                            .lookup(g.rq(LookupReq {
                                ctx: g.ctx(),
                                parent: tmp,
                                name: name.clone(),
                            }))
                            .await
                            .map(|_| ()),
                        1 => {
                            let mut c = cb.clone();
                            c.lookup(g.rq(LookupReq {
                                ctx: g.ctx(),
                                parent: tmp,
                                name: name.clone(),
                            }))
                            .await
                            .map(|_| ())
                        }
                        2 => rn(ca.clone(), &g, name.clone(), dst.clone()).await,
                        _ => rn(cb.clone(), &g, name.clone(), dst.clone()).await,
                    }
                };
                tot[mode] += 1;
                if let Err(e) = res {
                    if e.code() == tonic::Code::NotFound {
                        nf[mode] += 1;
                    } else {
                        other += 1;
                        println!("mode {mode} i {i}: {}", en(&e));
                    }
                }
            }
            let names = ["lookup A", "lookup B", "rename A", "rename B", "PIPELINED rename"];
            for m in 0..5 {
                println!(
                    "ryw-rename {top} delay<= {dmax} ms: {:<17} {} calls, {} not-found",
                    names[m], tot[m], nf[m]
                );
            }
            println!(
                "ryw-rename: other errors {other}; NOT-FOUND with the ack awaited (modes 0-3): {}",
                nf[0] + nf[1] + nf[2] + nf[3]
            );
            if nf[0] + nf[1] + nf[2] + nf[3] > 0 || other > 0 {
                std::process::exit(3);
            }
        }
        // batch-excl: Batch Create(excl=true) semantics. (1) Create X twice for the same name: the first returns attr.ino == the reserved ino, the second fails the WHOLE batch with EEXIST (x-failed-op, nothing applied: an
        // extra file created in the same batch before the failing op must not exist). (2) one batch Create a, Rename a->b, Create a again (excl): succeeds, both names exist with the two inodes. (3) Create c, Unlink c,
        // Create c again: succeeds. (4) the reply carries one result with attr.ino per create.
        "batch-excl" => {
            let mut c = g.c.clone();
            let mut seq = 0u64;
            let mut bad = 0usize;
            let r = c
                .reserve_inos(g.rq(ReserveInosReq {
                    ctx: g.ctx(),
                    count: 64,
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            let mut nx = r.first;
            let mut ino = || {
                nx += 1;
                nx - 1
            };
            let top = format!(
                "bx{}",
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_secs()
            );
            let mk = |p: u64, name: &str, ino: u64, excl: bool| BatchOp {
                op: Some(batch_op::Op::Create(CreateNode {
                    parent: p,
                    name: name.into(),
                    ino,
                    mode: 0o100644,
                    uid: 0,
                    gid: 0,
                    atime_ns: None,
                    mtime_ns: None,
                    excl,
                    data: vec![],
                    symlink: String::new(),
                    rdev: 0,
                })),
            };
            let dir = |p: u64, name: &str, ino: u64| BatchOp {
                op: Some(batch_op::Op::Create(CreateNode {
                    parent: p,
                    name: name.into(),
                    ino,
                    mode: 0o040755,
                    uid: 0,
                    gid: 0,
                    atime_ns: None,
                    mtime_ns: None,
                    excl: true,
                    data: vec![],
                    symlink: String::new(),
                    rdev: 0,
                })),
            };
            let mut send = |g: &G, ops: Vec<BatchOp>| {
                seq += 1;
                g.rq(BatchReq {
                    ctx: g.ctx(),
                    batch_seq: seq,
                    fence: 0,
                    ops,
                    client_id: "batchexcl".into(),
                    ..Default::default()
                })
            };
            let d = ino();
            let r0 = c
                .batch(send(&g, vec![dir(1, &top, d)]))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            let _ = r0;
            macro_rules! check { ($ok:expr, $($m:tt)*) => {{ let ok = $ok; println!("{} {}", if ok { "PASS" } else { "FAIL" }, format!($($m)*)); if !ok { bad += 1; } }}; }
            let x = ino();
            let r1 = c.batch(send(&g, vec![mk(d, "n", x, true)])).await;
            let got = r1
                .as_ref()
                .ok()
                .and_then(|r| r.get_ref().results.first().and_then(|o| o.attr.as_ref().map(|a| a.ino)));
            check!(
                r1.is_ok() && got == Some(x),
                "batch 1: Create(n, ino {x}, excl) ok and results[0].attr.ino == {x} (got {got:?})"
            );
            let (y, z) = (ino(), ino());
            let r2 = c
                .batch(send(&g, vec![mk(d, "extra", z, true), mk(d, "n", y, true)]))
                .await;
            let code = r2.as_ref().err().map(|e| {
                (
                    e.code(),
                    e.metadata()
                        .get("x-errno")
                        .map(|v| v.to_str().unwrap_or("").to_string()),
                    e.metadata()
                        .get("x-failed-op")
                        .map(|v| v.to_str().unwrap_or("").to_string()),
                )
            });
            check!(
                matches!(&code, Some((_, Some(n), _)) if n == "17"),
                "batch 2: Create(extra) then Create(n, excl) of the EXISTING name fails the whole batch with EEXIST (x-errno 17): {code:?}"
            );
            check!(
                matches!(&code, Some((_, _, Some(f))) if f == "1"),
                "batch 2: x-failed-op is 1: {code:?}"
            );
            check!(
                g.lookup(d, "extra").await.is_err(),
                "batch 2: nothing applied: 'extra' (created before the failing op) does not exist"
            );
            check!(
                g.lookup(d, "n").await.ok() == Some(x),
                "batch 2: 'n' still points at inode {x}"
            );
            let (a1, a2) = (ino(), ino());
            let r3 = c
                .batch(send(
                    &g,
                    vec![
                        mk(d, "a", a1, true),
                        BatchOp {
                            op: Some(batch_op::Op::Rename(RenameOp {
                                old_parent: d,
                                old_name: "a".into(),
                                new_parent: d,
                                new_name: "b".into(),
                                flags: 0,
                            })),
                        },
                        mk(d, "a", a2, true),
                    ],
                ))
                .await;
            check!(
                r3.is_ok(),
                "batch 3: Create a, Rename a->b, Create a again (excl) in ONE batch succeeds: {:?}",
                r3.as_ref().err().map(en)
            );
            check!(
                g.lookup(d, "b").await.ok() == Some(a1) && g.lookup(d, "a").await.ok() == Some(a2),
                "batch 3: b -> {a1}, a -> {a2}"
            );
            let (c1, c2) = (ino(), ino());
            let r4 = c
                .batch(send(
                    &g,
                    vec![
                        mk(d, "c", c1, true),
                        BatchOp {
                            op: Some(batch_op::Op::Unlink(NameOp {
                                parent: d,
                                name: "c".into(),
                            })),
                        },
                        mk(d, "c", c2, true),
                    ],
                ))
                .await;
            check!(
                r4.is_ok(),
                "batch 4: Create c, Unlink c, Create c again (excl) in ONE batch succeeds: {:?}",
                r4.as_ref().err().map(en)
            );
            check!(g.lookup(d, "c").await.ok() == Some(c2), "batch 4: c -> {c2}");
            let n3 = r3.as_ref().ok().map_or(0, |r| r.get_ref().results.len());
            check!(n3 == 3, "batch 3 reply has 3 results (one per op), got {n3}");
            println!("batch-excl: {bad} problems");
            if bad > 0 {
                std::process::exit(3);
            }
        }
        // block-enoent: a CommitBlock whose entries are [unknown ino (never existed), a live file, a file unlinked just before (orphan, nlink 0)]: the two bad entries answer ENOENT (2) each, the live one is
        // applied and reads back; the block counts one ok and two enoent entries (bloomfs_block_entry_enoent{reason=gone|retired}, readable from METRICS=host:port if set).
        "block-enoent" => {
            let tag = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_secs();
            let dir = g.mkdir(1, &format!("ben-{tag}")).await?;
            let ck = 30_000usize;
            let mut bad = 0usize;
            let mut check = |name: &str, ok: bool| {
                println!("{} {name}", if ok { "PASS" } else { "FAIL" });
                if !ok {
                    bad += 1;
                }
            };
            let live = g.create(dir, "live").await?;
            let dead = g.create(dir, "dead").await?;
            g.c.unlink(g.rq(NameReq {
                ctx: g.ctx(),
                parent: dir,
                name: "dead".into(),
            }))
            .await
            .map_err(|e| en(&e))?;
            let (p0, p1, p2) = (payload(ck, 11), payload(ck, 12), payload(ck, 13));
            let block = [p0.clone(), p1.clone(), p2.clone()].concat();
            let sha = up_block(&mut g, &block).await?;
            let ent = |ino: u64, off: usize, p: &Vec<u8>| BlockEntry {
                ino,
                create: None,
                first_chunk: 0,
                block_off: off as u32,
                len: ck as u32,
                chunk_crc32c: vec![crc32c(p)],
                publish_size: true,
                new_size: ck as u64,
                mtime_ns: 0,
                expect_ctime_ns: 0,
            };
            let unknown = live + 900_000;
            let mut c = g.c.clone();
            let r = c
                .commit_block(g.rq(CommitBlockReq {
                    ctx: g.ctx(),
                    block: Some(BlockRef {
                        sha256: sha.clone(),
                        len: block.len() as u32,
                    }),
                    entries: vec![ent(unknown, 0, &p0), ent(live, ck, &p1), ent(dead, 2 * ck, &p2)],
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            let st: Vec<u32> = r.results.iter().map(|x| x.status).collect();
            check(
                &format!("statuses [unknown, live, unlinked] = [2, 0, 2] (got {st:?})"),
                st == vec![2, 0, 2],
            );
            check(
                "the live entry of the same block IS applied and reads back",
                read_whole(&mut g, live, ck).await? == p1,
            );
            check(
                "the unlinked file was not resurrected (lookup is ENOENT)",
                g.lookup(dir, "dead").await.is_err(),
            );
            println!("block-enoent: {bad} problems");
            if bad > 0 {
                std::process::exit(3);
            }
        }
        // ryw-commit N DELAY_MS [ENTRIES] [SEED]: read-your-writes of a PUBLISHED SIZE. Per iteration: Batch(create ENTRIES empty files in dir D) acked, then ONE CommitBlock (publish_size, one entry per file, sizes 1000..6000)
        // ACKED, wait 0..DELAY_MS, then check size == published on: mode 0 ReadDir(plus) of D on connection A, 1 the same on a SECOND connection B, 2 GetAttr of every file on A, 3 GetAttr on B, 4 Lookup on B,
        // 5 PIPELINED control: CommitBlock on A and ReadDir(plus) on B sent together (a smaller size is legitimate there). Prints mismatches per mode (size != published).
        "ryw-commit" => {
            let (iters, dmax, nent) = (n(4) as usize, n(5).max(1), (n(6) as usize).clamp(1, 16).max(1));
            let mut rng = if n(7) == 0 { 0x9E37_79B9_7F4A_7C15u64 } else { n(7) };
            let mut next_rand = move || {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                rng
            };
            let mut ca = g.c.clone();
            let cb = c_b.clone();
            let mut seq = 0u64;
            let r = ca
                .reserve_inos(g.rq(ReserveInosReq {
                    ctx: g.ctx(),
                    count: 4096,
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            let mut ino_next = r.first;
            let mut ino_end = r.first + u64::from(r.count);
            let top = format!(
                "rywc{}",
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_secs()
            );
            let (tino, dino) = (ino_next, ino_next + 1);
            ino_next += 2;
            let mk = |p: u64, name: &str, ino: u64, mode: u32| BatchOp {
                op: Some(batch_op::Op::Create(CreateNode {
                    parent: p,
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
                    rdev: 0,
                })),
            };
            seq += 1;
            ca.batch(g.rq(BatchReq {
                ctx: g.ctx(),
                batch_seq: seq,
                fence: 0,
                ops: vec![mk(1, &top, tino, 0o040755), mk(tino, "d", dino, 0o040755)],
                client_id: "rywc".into(),
                ..Default::default()
            }))
            .await
            .map_err(|e| en(&e))?;
            tokio::time::sleep(std::time::Duration::from_millis(700)).await;
            let names = [
                "readdir+ A",
                "readdir+ B",
                "getattr A",
                "getattr B",
                "lookup B",
                "PIPELINED readdir+ B",
            ];
            let mut bad = [0usize; 6];
            let mut tot = [0usize; 6];
            let mut errs = 0usize;
            for i in 0..iters {
                if ino_next + nent as u64 + 2 >= ino_end {
                    let r = ca
                        .reserve_inos(g.rq(ReserveInosReq {
                            ctx: g.ctx(),
                            count: 4096,
                        }))
                        .await
                        .map_err(|e| en(&e))?
                        .into_inner();
                    ino_next = r.first;
                    ino_end = r.first + u64::from(r.count);
                }
                let mode = i % 6;
                let files: Vec<(u64, String, usize)> = (0..nent)
                    .map(|k| {
                        let sz = 1000 + (next_rand() % 5001) as usize;
                        (ino_next + k as u64, format!("f{i}_{k}"), sz)
                    })
                    .collect();
                ino_next += nent as u64;
                seq += 1;
                ca.batch(g.rq(BatchReq {
                    ctx: g.ctx(),
                    batch_seq: seq,
                    fence: 0,
                    ops: files.iter().map(|(ino, nm, _)| mk(dino, nm, *ino, 0o100644)).collect(),
                    client_id: "rywc".into(),
                    ..Default::default()
                }))
                .await
                .map_err(|e| {
                    println!("batch: {}", en(&e));
                    en(&e)
                })?;
                let mut block: Vec<u8> = Vec::new();
                let mut entries = vec![];
                for (ino, _, sz) in &files {
                    let pl = payload(*sz, *ino);
                    entries.push(BlockEntry {
                        ino: *ino,
                        create: None,
                        first_chunk: 0,
                        block_off: block.len() as u32,
                        len: *sz as u32,
                        chunk_crc32c: vec![crc32c(&pl)],
                        publish_size: true,
                        new_size: *sz as u64,
                        mtime_ns: 0,
                        expect_ctime_ns: 0,
                    });
                    block.extend_from_slice(&pl);
                }
                let sha = up_block(&mut g, &block).await?;
                let creq = CommitBlockReq {
                    ctx: g.ctx(),
                    block: Some(BlockRef {
                        sha256: sha,
                        len: block.len() as u32,
                    }),
                    entries,
                };
                // all pages (the directory grows past one page of 1000 entries): the entries of every page, in one ReadDirResp
                let rd = |c: BloomFsClient<Channel>, g: &G| {
                    let (ctx, tok) = (g.ctx(), g.token.clone());
                    async move {
                        let mut c = c;
                        let mut all = ReadDirResp::default();
                        let mut cookie = String::new();
                        loop {
                            let mut rq = Request::new(ReadDirReq {
                                ctx: ctx.clone(),
                                ino: dino,
                                cookie: cookie.clone(),
                                limit: 1000,
                                plus: true,
                            });
                            rq.metadata_mut()
                                .insert("authorization", format!("Bearer {tok}").parse().unwrap());
                            let r = c.read_dir(rq).await?.into_inner();
                            let eof = r.eof;
                            if let Some(l) = r.entries.last() {
                                cookie = l.name.clone();
                            }
                            all.entries.extend(r.entries);
                            if eof {
                                break;
                            }
                        }
                        Ok::<_, Status>(all)
                    }
                };
                let want: std::collections::HashMap<String, u64> =
                    files.iter().map(|(_, nm, sz)| (nm.clone(), *sz as u64)).collect();
                let mut mism = 0usize;
                if mode == 5 {
                    let mut cx = ca.clone();
                    let rq = g.rq(creq);
                    let t = tokio::spawn(async move { cx.commit_block(rq).await.map(|_| ()) });
                    let d = rd(cb.clone(), &g).await;
                    let _ = t.await;
                    if let Ok(d) = d {
                        for e in d.entries {
                            if let Some(w) = want.get(&e.name) {
                                if e.attr.as_ref().map_or(0, |a| a.size) != *w {
                                    mism += 1;
                                }
                            }
                        }
                    }
                } else {
                    let rsp = ca.commit_block(g.rq(creq)).await.map_err(|e| en(&e))?.into_inner();
                    if rsp.results.iter().any(|x| x.status != 0) {
                        errs += 1;
                        println!(
                            "commit entry status {:?}",
                            rsp.results.iter().map(|x| x.status).collect::<Vec<_>>()
                        );
                    }
                    let d = next_rand() % (dmax + 1);
                    if d > 0 {
                        tokio::time::sleep(std::time::Duration::from_millis(d)).await;
                    }
                    match mode {
                        0 | 1 => {
                            let c = if mode == 0 { ca.clone() } else { cb.clone() };
                            let d = rd(c, &g).await.map_err(|e| en(&e))?;
                            let mut seen = 0;
                            for e in d.entries {
                                if let Some(w) = want.get(&e.name) {
                                    seen += 1;
                                    if e.attr.as_ref().map_or(0, |a| a.size) != *w {
                                        mism += 1;
                                    }
                                }
                            }
                            if seen != want.len() {
                                mism += want.len() - seen;
                            }
                        }
                        2 | 3 => {
                            let mut c = if mode == 2 { ca.clone() } else { cb.clone() };
                            for (ino, _, sz) in &files {
                                let a = c
                                    .get_attr(g.rq(GetAttrReq {
                                        ctx: g.ctx(),
                                        ino: *ino,
                                    }))
                                    .await
                                    .map_err(|e| en(&e))?
                                    .into_inner();
                                if a.size != *sz as u64 {
                                    mism += 1;
                                }
                            }
                        }
                        _ => {
                            let mut c = cb.clone();
                            for (_, nm, sz) in &files {
                                let e = c
                                    .lookup(g.rq(LookupReq {
                                        ctx: g.ctx(),
                                        parent: dino,
                                        name: nm.clone(),
                                    }))
                                    .await
                                    .map_err(|e| en(&e))?
                                    .into_inner();
                                if e.attr.as_ref().map_or(0, |a| a.size) != *sz as u64 {
                                    mism += 1;
                                }
                            }
                        }
                    }
                }
                tot[mode] += 1;
                if mism > 0 {
                    bad[mode] += 1;
                }
            }
            for m in 0..6 {
                println!(
                    "ryw-commit {top} delay<= {dmax} ms entries {nent}: {:<22} {} rounds, {} with a wrong/missing size",
                    names[m], tot[m], bad[m]
                );
            }
            println!(
                "ryw-commit: commit errors {errs}; WRONG SIZE with the ack awaited (modes 0-4): {}",
                bad[0] + bad[1] + bad[2] + bad[3] + bad[4]
            );
            if bad[0] + bad[1] + bad[2] + bad[3] + bad[4] > 0 || errs > 0 {
                std::process::exit(3);
            }
        }
        // Write-amplification probes (one phase per call, so the caller can measure storage between calls; state in PACK_STATE, default /tmp/pack-state.txt):
        //   pack-create N PACKS        : directory pk-<tag>, N*PACKS empty files created by Batches of N (excl creates, reserved inos, like the client); prints the directory
        //   pack-commit SIZE ENT [EXPECT] : ONE CommitBlock per pack of N files: ENT entries per file (SIZE = ENT * 30000 when ENT > 1, one chunk per entry, only the LAST entry publishes the size); data = one block of N*SIZE bytes
        //   (EXPECT=1: send expect_ctime_ns from the previous result, only possible on publishing entries); run it twice for the in-place re-stamp / overwrite cost
        "pack-create" => {
            let (npf, packs) = (n(4) as usize, n(5) as usize);
            let st = std::env::var("PACK_STATE").unwrap_or_else(|_| "/tmp/pack-state.txt".into());
            let tag = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_secs();
            let dir = g.mkdir(1, &format!("pk-{tag}")).await?;
            let mut c = g.c.clone();
            let mut seq = 0u64;
            let mut all: Vec<u64> = vec![];
            let mut pool: Vec<u64> = vec![];
            for pk in 0..packs {
                for _ in 0..npf {
                    if pool.is_empty() {
                        let r = c
                            .reserve_inos(g.rq(ReserveInosReq {
                                ctx: g.ctx(),
                                count: 4096,
                            }))
                            .await
                            .map_err(|e| en(&e))?
                            .into_inner();
                        pool = (r.first..r.first + u64::from(r.count)).rev().collect();
                    }
                    all.push(pool.pop().unwrap());
                }
                let ops: Vec<BatchOp> = all[pk * npf..]
                    .iter()
                    .enumerate()
                    .map(|(k, ino)| BatchOp {
                        op: Some(batch_op::Op::Create(CreateNode {
                            parent: dir,
                            name: format!("p{pk}f{k}"),
                            ino: *ino,
                            mode: 0o100644,
                            uid: 0,
                            gid: 0,
                            atime_ns: None,
                            mtime_ns: None,
                            excl: true,
                            data: vec![],
                            symlink: String::new(),
                            rdev: 0,
                        })),
                    })
                    .collect();
                seq += 1;
                c.batch(g.rq(BatchReq {
                    ctx: g.ctx(),
                    batch_seq: seq,
                    fence: 0,
                    ops,
                    client_id: format!("pack{tag}"),
                    ..Default::default()
                }))
                .await
                .map_err(|e| en(&e))?;
            }
            std::fs::write(
                &st,
                format!(
                    "{npf}\n{}\n",
                    all.iter().map(|i| i.to_string()).collect::<Vec<_>>().join(" ")
                ),
            )?;
            println!(
                "pack-create: dir pk-{tag} (ino {dir}), {} files in {packs} Batches of {npf}",
                all.len()
            );
        }
        "pack-commit" => {
            let (size, ent) = (n(4) as usize, (n(5) as usize).max(1));
            let st = std::env::var("PACK_STATE").unwrap_or_else(|_| "/tmp/pack-state.txt".into());
            let txt = std::fs::read_to_string(&st)?;
            let mut ln = txt.lines();
            let npf: usize = ln.next().unwrap().parse()?;
            let inos: Vec<u64> = ln.next().unwrap().split(' ').filter_map(|x| x.parse().ok()).collect();
            let ck = 30_000usize;
            let mut c = g.c.clone();
            let (mut ok, mut other) = (0usize, 0usize);
            let mut rows = 0usize;
            let mut lat: Vec<f64> = vec![];
            for (pk, files) in inos.chunks(npf).enumerate() {
                let mut block: Vec<u8> = Vec::new();
                let mut entries = vec![];
                for (k, ino) in files.iter().enumerate() {
                    let pl = payload(size, *ino ^ (pk as u64) << 20 ^ k as u64);
                    for e in 0..ent {
                        let (lo, hi) = (e * ck, ((e + 1) * ck).min(size));
                        if lo >= size {
                            break;
                        }
                        let part = &pl[lo..hi];
                        entries.push(BlockEntry {
                            ino: *ino,
                            create: None,
                            first_chunk: e as u64,
                            block_off: (block.len() + lo) as u32,
                            len: part.len() as u32,
                            chunk_crc32c: vec![crc32c(part)],
                            publish_size: e + 1 == ent || hi == size,
                            new_size: size as u64,
                            mtime_ns: 0,
                            expect_ctime_ns: 0,
                        });
                        rows += 1;
                    }
                    block.extend_from_slice(&pl);
                }
                let sha = up_block(&mut g, &block).await?;
                let t_c = std::time::Instant::now();
                let r = c
                    .commit_block(g.rq(CommitBlockReq {
                        ctx: g.ctx(),
                        block: Some(BlockRef {
                            sha256: sha,
                            len: block.len() as u32,
                        }),
                        entries,
                    }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
                lat.push(t_c.elapsed().as_secs_f64() * 1000.0);
                for x in r.results {
                    if x.status == 0 {
                        ok += 1;
                    } else {
                        other += 1;
                    }
                }
            }
            lat.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let q = |p: f64| {
                lat.get(((lat.len() as f64 - 1.0) * p).round() as usize)
                    .copied()
                    .unwrap_or(0.0)
            };
            println!(
                "pack-commit: {} packs of {npf} files, {ent} entries/file, {size} B/file: entries ok {ok}, refused {other}, pointer rows {rows}; CommitBlock call ms: mean {:.0} p50 {:.0} p95 {:.0} max {:.0}",
                inos.len().div_ceil(npf),
                lat.iter().sum::<f64>() / lat.len().max(1) as f64,
                q(0.5),
                q(0.95),
                q(1.0)
            );
        }
        // dir-mtime: POSIX directory times with lazy dir time (BLOOMD_FIX dirtime). PASS/FAIL per check, exit 3 on a failure.
        "dir-mtime" => {
            let tag = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_secs();
            let mut bad = 0usize;
            let mut check = |name: &str, ok: bool| {
                println!("{} {name}", if ok { "PASS" } else { "FAIL" });
                if !ok {
                    bad += 1;
                }
            };
            let tset: i64 = 1_500_000_000_000_000_000;
            let top = g.mkdir(1, &format!("dm-{tag}")).await?;
            let d = g.mkdir(top, "d").await?;
            let mt = |g: &mut G, ino: u64| {
                let rq = g.rq(GetAttrReq { ctx: g.ctx(), ino });
                let mut c = g.c.clone();
                async move { c.get_attr(rq).await.map(|r| r.into_inner()).map_err(|e| en(&e)) }
            };
            for k in 0..3 {
                g.create(d, &format!("f{k}")).await?;
            }
            let a0 = mt(&mut g, d).await?;
            check(
                "a freshly filled dir shows the load time (> T)",
                a0.mtime_ns > tset && a0.ctime_ns >= a0.mtime_ns,
            );
            let set_m = |g: &mut G, ino: u64, t: i64| {
                let rq = g.rq(SetAttrReq {
                    ctx: g.ctx(),
                    ino,
                    mask: 32,
                    mode: 0,
                    uid: 0,
                    gid: 0,
                    size: 0,
                    atime_ns: 0,
                    mtime_ns: t,
                });
                let mut c = g.c.clone();
                async move { c.set_attr(rq).await.map(|_| ()).map_err(|e| en(&e)) }
            };
            set_m(&mut g, d, tset).await?;
            let a1 = mt(&mut g, d).await?;
            check(
                "tar-like: SetAttr(mtime = T, older than the entries) STANDS (mtime == T)",
                a1.mtime_ns == tset,
            );
            check(
                "... and ctime moved to the set time (>= the entry changes)",
                a1.ctime_ns >= a0.mtime_ns,
            );
            let mut b = G {
                c: c_b.clone(),
                token: g.token.clone(),
                vol: g.vol.clone(),
                sess: g.sess.clone(),
            }; // a SECOND connection
            let a1b = {
                let rq = b.rq(GetAttrReq { ctx: b.ctx(), ino: d });
                b.c.get_attr(rq).await.map(|r| r.into_inner()).map_err(|e| en(&e))?
            };
            check("a second connection sees mtime == T", a1b.mtime_ns == tset);
            let rl =
                g.c.read_dir(g.rq(ReadDirReq {
                    ctx: g.ctx(),
                    ino: top,
                    cookie: String::new(),
                    limit: 100,
                    plus: true,
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            check(
                "ReadDirPlus of the parent shows the dir with mtime == T",
                rl.entries
                    .iter()
                    .find(|e| e.name == "d")
                    .and_then(|e| e.attr.as_ref())
                    .map(|a| a.mtime_ns)
                    == Some(tset),
            );
            // chmod keeps it
            g.c.set_attr(g.rq(SetAttrReq {
                ctx: g.ctx(),
                ino: d,
                mask: 1,
                mode: 0o700,
                uid: 0,
                gid: 0,
                size: 0,
                atime_ns: 0,
                mtime_ns: 0,
            }))
            .await
            .map_err(|e| en(&e))?;
            let a2 = mt(&mut g, d).await?;
            check(
                "chmod keeps mtime == T (materialised) and moves ctime",
                a2.mtime_ns == tset && a2.ctime_ns > a1.ctime_ns,
            );
            // an entry added AFTER the set moves it
            g.create(d, "later").await?;
            let a3 = mt(&mut g, d).await?;
            check(
                "an entry added after the set moves mtime and ctime to now",
                a3.mtime_ns > tset && a3.mtime_ns == a3.ctime_ns && a3.ctime_ns > a2.ctime_ns,
            );
            // set again, rename of the dir keeps it
            set_m(&mut g, d, tset).await?;
            g.c.rename(g.rq(RenameReq {
                ctx: g.ctx(),
                old_parent: top,
                old_name: "d".into(),
                new_parent: top,
                new_name: "d2".into(),
                flags: 0,
            }))
            .await
            .map_err(|e| en(&e))?;
            let a4 = mt(&mut g, d).await?;
            check("rename of the directory keeps mtime == T", a4.mtime_ns == tset);
            // hard link inside: entry change moves it
            let f0 = g.lookup(d, "f0").await?;
            g.c.link(g.rq(LinkReq {
                ctx: g.ctx(),
                ino: f0,
                new_parent: d,
                new_name: "f0link".into(),
            }))
            .await
            .map_err(|e| en(&e))?;
            let a5 = mt(&mut g, d).await?;
            check(
                "a hard link created inside moves mtime (entry change after the set)",
                a5.mtime_ns > tset,
            );
            // fork / diff: a branch forked after the set shows T, and the dir is not a diff entry
            set_m(&mut g, d, tset).await?;
            let bname = format!("dmb-{tag}");
            g.c.create_branch(g.rq(CreateBranchReq {
                ctx: g.ctx(),
                from_ref: "main".into(),
                name: bname.clone(),
            }))
            .await
            .map_err(|e| en(&e))?;
            let old_sess = std::mem::replace(&mut g.sess, bname.clone());
            let a6 = mt(&mut g, d).await?;
            check("a branch forked after the set shows mtime == T", a6.mtime_ns == tset);
            g.sess = old_sess.clone();
            let drq = g.rq(DiffReq {
                ctx: g.ctx(),
                ref_a: "main".into(),
                ref_b: bname.clone(),
                limit: 0,
                cursor: String::new(),
            });
            let df = g.c.diff(drq).await.map_err(|e| en(&e))?.into_inner();
            check(
                &format!(
                    "diff main vs the fresh branch lists nothing (a directory time derived from its entries is not a change): {} changes",
                    df.changes.len()
                ),
                df.changes.is_empty(),
            );
            println!("dir-mtime: {bad} problems");
            if bad > 0 {
                std::process::exit(3);
            }
        }
        // walk PATH: lookup the components from the root and print ino, mode, size, mtime, ctime (read-only)
        "walk" => {
            let mut cur = 1u64;
            let path = a[4].clone();
            let list_children = path.ends_with('/');
            for comp in path.split('/').filter(|c| !c.is_empty()) {
                let e =
                    g.c.lookup(g.rq(LookupReq {
                        ctx: g.ctx(),
                        parent: cur,
                        name: comp.into(),
                    }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
                cur = e.ino;
                let at = e.attr.unwrap_or_default();
                println!(
                    "{comp:<28} ino {:>7} mode {:o} size {:>9} mtime_ns {} ctime_ns {}",
                    e.ino, at.mode, at.size, at.mtime_ns, at.ctime_ns
                );
            }
            if list_children {
                let mut cookie = String::new();
                loop {
                    let r =
                        g.c.read_dir(g.rq(ReadDirReq {
                            ctx: g.ctx(),
                            ino: cur,
                            cookie: cookie.clone(),
                            limit: 1000,
                            plus: true,
                        }))
                        .await
                        .map_err(|e| en(&e))?
                        .into_inner();
                    for e in &r.entries {
                        let at = e.attr.clone().unwrap_or_default();
                        println!(
                            "  {:<40} ino {:>7} mode {:o} size {:>9} mtime_ns {} ctime_ns {}",
                            e.name, e.ino, at.mode, at.size, at.mtime_ns, at.ctime_ns
                        );
                    }
                    if let Some(l) = r.entries.last() {
                        cookie = l.name.clone();
                    }
                    if r.eof || r.entries.is_empty() {
                        break;
                    }
                }
            }
        }
        // dir-mtime-batch: the REAL tar flow: (1) ONE Batch [Create dir D, Create children, SetAttr(D, mtime=T)] in the SAME request; (2) Batch [Create children] then a LATER Batch [SetAttr(D2, mtime=T)];
        // (3) children added in a later Batch AFTER the set move the time. Reads on a SECOND connection and through the parent's ReadDirPlus.
        "dir-mtime-batch" => {
            let tag = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_secs();
            let mut bad = 0usize;
            let mut check = |name: &str, ok: bool| {
                println!("{} {name}", if ok { "PASS" } else { "FAIL" });
                if !ok {
                    bad += 1;
                }
            };
            let tset: i64 = 1_500_000_000_000_000_000;
            let mut c = g.c.clone();
            let mut b = G {
                c: c_b.clone(),
                token: g.token.clone(),
                vol: g.vol.clone(),
                sess: g.sess.clone(),
            };
            let r = c
                .reserve_inos(g.rq(ReserveInosReq {
                    ctx: g.ctx(),
                    count: 512,
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            let mut nx = r.first;
            let mut ino = || {
                nx += 1;
                nx - 1
            };
            let mk = |p: u64, name: &str, i: u64, mode: u32| BatchOp {
                op: Some(batch_op::Op::Create(CreateNode {
                    parent: p,
                    name: name.into(),
                    ino: i,
                    mode,
                    uid: 0,
                    gid: 0,
                    atime_ns: None,
                    mtime_ns: None,
                    excl: true,
                    data: vec![],
                    symlink: String::new(),
                    rdev: 0,
                })),
            };
            let sa = |i: u64, t: i64| BatchOp {
                op: Some(batch_op::Op::Setattr(SetAttrOp {
                    ino: i,
                    mask: 16 | 32,
                    mode: 0,
                    uid: 0,
                    gid: 0,
                    size: 0,
                    atime_ns: t,
                    mtime_ns: t,
                })),
            };
            let mut seq = 0u64;
            let mut send = |g: &G, ops: Vec<BatchOp>| {
                seq += 1;
                g.rq(BatchReq {
                    ctx: g.ctx(),
                    batch_seq: seq,
                    fence: 0,
                    ops,
                    client_id: format!("dmb{tag}"),
                    ..Default::default()
                })
            };
            let top = ino();
            c.batch(send(&g, vec![mk(1, &format!("dmb-{tag}"), top, 0o040755)]))
                .await
                .map_err(|e| en(&e))?;
            // (1) all in one request
            let (d1, f) = (ino(), (0..5).map(|_| ino()).collect::<Vec<_>>());
            let mut ops = vec![mk(top, "d1", d1, 0o040755)];
            for (k, fi) in f.iter().enumerate() {
                ops.push(mk(d1, &format!("f{k}"), *fi, 0o100644));
            }
            ops.push(sa(d1, tset));
            c.batch(send(&g, ops)).await.map_err(|e| en(&e))?;
            let a =
                b.c.get_attr(b.rq(GetAttrReq { ctx: b.ctx(), ino: d1 }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
            check(
                &format!(
                    "(1) Batch[create dir, children, SetAttr(dir, T)] in ONE request: mtime stands (== T) [mtime {} ctime {}]",
                    a.mtime_ns, a.ctime_ns
                ),
                a.mtime_ns == tset,
            );
            // (2) children, then a later batch with the set
            let (d2, f2) = (ino(), (0..5).map(|_| ino()).collect::<Vec<_>>());
            let mut ops = vec![mk(top, "d2", d2, 0o040755)];
            for (k, fi) in f2.iter().enumerate() {
                ops.push(mk(d2, &format!("f{k}"), *fi, 0o100644));
            }
            c.batch(send(&g, ops)).await.map_err(|e| en(&e))?;
            c.batch(send(&g, vec![sa(d2, tset)])).await.map_err(|e| en(&e))?;
            let a2 =
                b.c.get_attr(b.rq(GetAttrReq { ctx: b.ctx(), ino: d2 }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
            check(
                &format!(
                    "(2) children in a Batch, SetAttr(dir, T) in a LATER Batch: mtime stands (== T) [mtime {} ctime {}]",
                    a2.mtime_ns, a2.ctime_ns
                ),
                a2.mtime_ns == tset,
            );
            // (3) parent ReadDirPlus on the second connection shows both
            let rl =
                b.c.read_dir(b.rq(ReadDirReq {
                    ctx: b.ctx(),
                    ino: top,
                    cookie: String::new(),
                    limit: 100,
                    plus: true,
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            let mt = |n: &str| {
                rl.entries
                    .iter()
                    .find(|e| e.name == n)
                    .and_then(|e| e.attr.as_ref())
                    .map(|a| a.mtime_ns)
            };
            check(
                "(3) ReadDirPlus of the parent (second connection) shows d1 and d2 with mtime == T",
                mt("d1") == Some(tset) && mt("d2") == Some(tset),
            );
            // (4) a child added after the set moves it
            let f3 = ino();
            c.batch(send(&g, vec![mk(d2, "late", f3, 0o100644)]))
                .await
                .map_err(|e| en(&e))?;
            let a3 =
                b.c.get_attr(b.rq(GetAttrReq { ctx: b.ctx(), ino: d2 }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
            check(
                "(4) a child created in a Batch after the set moves mtime past T",
                a3.mtime_ns > tset,
            );
            // (5) set again in the SAME request as a late child (child first, then the set)
            c.batch(send(&g, vec![mk(d2, "late2", ino(), 0o100644), sa(d2, tset)]))
                .await
                .map_err(|e| en(&e))?;
            let a4 =
                b.c.get_attr(b.rq(GetAttrReq { ctx: b.ctx(), ino: d2 }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
            check(
                "(5) Batch[create child, SetAttr(dir, T)] again: mtime == T",
                a4.mtime_ns == tset,
            );
            // (6) SetAttr FIRST then the child in the same request: the child is an entry change after the set
            c.batch(send(&g, vec![sa(d2, tset), mk(d2, "late3", ino(), 0o100644)]))
                .await
                .map_err(|e| en(&e))?;
            let a5 =
                b.c.get_attr(b.rq(GetAttrReq { ctx: b.ctx(), ino: d2 }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
            check(
                &format!(
                    "(6) Batch[SetAttr(dir, T), create child]: the child (after the set) moves mtime past T [{}]",
                    a5.mtime_ns
                ),
                a5.mtime_ns > tset,
            );
            println!("dir-mtime-batch: {bad} problems");
            if bad > 0 {
                std::process::exit(3);
            }
        }
        // write-probe: one inline data write (Create + Write RPC) on VOL; prints the outcome (x-errno): 95 = refused because VOL is a block volume (BLOOMD_BLOCK_VOLUMES or its stored block-volume marker), ok = accepted INLINE (volume NOT protected)
        "write-probe" => {
            let tag = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_secs();
            let ino = g.create(1, &format!("wp-{tag}")).await?;
            match g.write(ino, 0, b"probe".to_vec(), false).await {
                Ok(()) => println!(
                    "write-probe: ACCEPTED inline (volume {} is not protected on this server)",
                    g.vol
                ),
                Err(e) => println!("write-probe: refused: {e}"),
            }
        }
        // race-publish N: lost-update probe for the inode stamp. Per round: a file with chunk 0 published (size ck); then TWO CommitBlock calls IN PARALLEL on the same ino: P publishes size 2*ck (entry chunk 1),
        // Q is a NON-publishing entry rewriting chunk 0. Whatever the commit order the file must end with size 2*ck and readable bytes (a lost update of the size would leave ck). Also a 3-entry call racing a publish.
        "race-publish" => {
            let rounds = n(4) as usize;
            let ck = 30_000usize;
            let mut bad = 0usize;
            let tag = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_secs();
            let dir = g.mkdir(1, &format!("rp-{tag}")).await?;
            for r in 0..rounds {
                let base = payload(ck, 100 + r as u64);
                let sb = up_block(&mut g, &base).await?;
                let r0 = commit_one(
                    &mut g,
                    &sb,
                    &base,
                    0,
                    Some(BlockEntryCreate {
                        parent: dir,
                        name: format!("f{r}"),
                        mode: 0o644,
                        uid: 0,
                        gid: 0,
                        excl: true,
                    }),
                    0,
                )
                .await?;
                let ino = r0.ino;
                let p_data = payload(ck, 5000 + r as u64);
                let q_data = payload(ck, 9000 + r as u64);
                let sp = up_block(&mut g, &p_data).await?;
                let sq = up_block(&mut g, &q_data).await?;
                let ep = BlockEntry {
                    ino,
                    create: None,
                    first_chunk: 1,
                    block_off: 0,
                    len: ck as u32,
                    chunk_crc32c: vec![crc32c(&p_data)],
                    publish_size: true,
                    new_size: (2 * ck) as u64,
                    mtime_ns: 0,
                    expect_ctime_ns: 0,
                };
                let eq = BlockEntry {
                    ino,
                    create: None,
                    first_chunk: 0,
                    block_off: 0,
                    len: ck as u32,
                    chunk_crc32c: vec![crc32c(&q_data)],
                    publish_size: false,
                    new_size: 0,
                    mtime_ns: 0,
                    expect_ctime_ns: 0,
                };
                let (mut c1, mut c2) = (g.c.clone(), g.c.clone());
                let rp = g.rq(CommitBlockReq {
                    ctx: g.ctx(),
                    block: Some(BlockRef {
                        sha256: sp.clone(),
                        len: p_data.len() as u32,
                    }),
                    entries: vec![ep],
                });
                let rq = g.rq(CommitBlockReq {
                    ctx: g.ctx(),
                    block: Some(BlockRef {
                        sha256: sq.clone(),
                        len: q_data.len() as u32,
                    }),
                    entries: vec![eq],
                });
                let (a, b) = tokio::join!(async move { c1.commit_block(rp).await }, async move {
                    c2.commit_block(rq).await
                });
                let (sa, sb2) = (
                    a.map(|x| x.into_inner().results.first().map(|y| y.status)),
                    b.map(|x| x.into_inner().results.first().map(|y| y.status)),
                );
                let at =
                    g.c.get_attr(g.rq(GetAttrReq { ctx: g.ctx(), ino }))
                        .await
                        .map_err(|e| en(&e))?
                        .into_inner();
                let ok = at.size == (2 * ck) as u64 && matches!(sa, Ok(Some(0))) && matches!(sb2, Ok(Some(0)));
                if !ok {
                    bad += 1;
                    println!(
                        "round {r}: FAIL size {} (want {}) P {:?} Q {:?}",
                        at.size,
                        2 * ck,
                        sa.map_err(|e| e.code()),
                        sb2.map_err(|e| e.code())
                    );
                }
            }
            println!("race-publish: {rounds} rounds, {bad} problems");
            if bad > 0 {
                std::process::exit(3);
            }
        }
        // op-replay KIND N [PER]: N namespace ops of ONE kind in Batches of PER (default 100) on a scratch dir, for the per-op-kind cost (the caller measures the volume's storage before/after):
        //   create | mkdir | rename | unlink | setattr | write-small (inline 200 B Write ops: a NON-block volume only) | link | symlink
        "op-replay" => {
            let kind = a[4].clone();
            let total = n(5) as usize;
            let per = (n(6) as usize).max(1).min(400);
            let tag = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_secs();
            let mut c = g.c.clone();
            let r0 = c
                .reserve_inos(g.rq(ReserveInosReq {
                    ctx: g.ctx(),
                    count: 4096,
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            let mut pool: Vec<u64> = (r0.first..r0.first + u64::from(r0.count)).rev().collect();
            let mut next_ino = |c: &mut BloomFsClient<Channel>, g: &G| {
                let _ = (&c, &g);
                pool.pop()
            };
            let mut seq = 0u64;
            let dir = g.mkdir(1, &format!("opr-{tag}")).await?;
            let mk = |p: u64, name: String, i: u64, mode: u32| BatchOp {
                op: Some(batch_op::Op::Create(CreateNode {
                    parent: p,
                    name,
                    ino: i,
                    mode,
                    uid: 0,
                    gid: 0,
                    atime_ns: None,
                    mtime_ns: None,
                    excl: true,
                    data: vec![],
                    symlink: String::new(),
                    rdev: 0,
                })),
            };
            // setup phases (not measured): the files the kind needs
            let need_files = matches!(kind.as_str(), "rename" | "unlink" | "setattr" | "write-small" | "link");
            let mut files: Vec<(u64, String)> = vec![];
            if need_files {
                for chunk_start in (0..total).step_by(per) {
                    let mut ops = vec![];
                    for k in chunk_start..(chunk_start + per).min(total) {
                        let i = next_ino(&mut c, &g).ok_or("pool")?;
                        let nm = format!("f{k}");
                        ops.push(mk(dir, nm.clone(), i, 0o100644));
                        files.push((i, nm));
                    }
                    seq += 1;
                    c.batch(g.rq(BatchReq {
                        ctx: g.ctx(),
                        batch_seq: seq,
                        fence: 0,
                        ops,
                        client_id: format!("opr{tag}"),
                        ..Default::default()
                    }))
                    .await
                    .map_err(|e| en(&e))?;
                }
            }
            println!("READY setup done: kind {kind} total {total} per {per}");
            tokio::time::sleep(std::time::Duration::from_secs(n(7).max(30))).await; // the caller takes its 'before' measurement here
            let t0 = std::time::Instant::now();
            let mut batches = 0usize;
            for chunk_start in (0..total).step_by(per) {
                let mut ops = vec![];
                for k in chunk_start..(chunk_start + per).min(total) {
                    let op = match kind.as_str() {
                        "create" => mk(dir, format!("c{k}"), next_ino(&mut c, &g).ok_or("pool")?, 0o100644),
                        "mkdir" => mk(dir, format!("d{k}"), next_ino(&mut c, &g).ok_or("pool")?, 0o040755),
                        "symlink" => BatchOp {
                            op: Some(batch_op::Op::Create(CreateNode {
                                parent: dir,
                                name: format!("s{k}"),
                                ino: next_ino(&mut c, &g).ok_or("pool")?,
                                mode: 0o120777,
                                uid: 0,
                                gid: 0,
                                atime_ns: None,
                                mtime_ns: None,
                                excl: true,
                                data: vec![],
                                symlink: "target".into(),
                                rdev: 0,
                            })),
                        },
                        "rename" => BatchOp {
                            op: Some(batch_op::Op::Rename(RenameOp {
                                old_parent: dir,
                                old_name: files[k].1.clone(),
                                new_parent: dir,
                                new_name: format!("r{k}"),
                                flags: 0,
                            })),
                        },
                        "unlink" => BatchOp {
                            op: Some(batch_op::Op::Unlink(NameOp {
                                parent: dir,
                                name: files[k].1.clone(),
                            })),
                        },
                        "setattr" => BatchOp {
                            op: Some(batch_op::Op::Setattr(SetAttrOp {
                                ino: files[k].0,
                                mask: 16 | 32,
                                mode: 0,
                                uid: 0,
                                gid: 0,
                                size: 0,
                                atime_ns: 1_600_000_000_000_000_000,
                                mtime_ns: 1_600_000_000_000_000_000,
                            })),
                        },
                        "write-small" => BatchOp {
                            op: Some(batch_op::Op::Write(WriteOp {
                                ino: files[k].0,
                                offset: 0,
                                data: vec![b'x'; 200],
                                append: false,
                            })),
                        },
                        "link" => BatchOp {
                            op: Some(batch_op::Op::Link(LinkOp {
                                ino: files[k].0,
                                new_parent: dir,
                                new_name: format!("l{k}"),
                            })),
                        },
                        other => {
                            eprintln!("unknown kind {other}");
                            std::process::exit(64);
                        }
                    };
                    ops.push(op);
                }
                seq += 1;
                c.batch(g.rq(BatchReq {
                    ctx: g.ctx(),
                    batch_seq: seq,
                    fence: 0,
                    ops,
                    client_id: format!("opr{tag}"),
                    ..Default::default()
                }))
                .await
                .map_err(|e| en(&e))?;
                batches += 1;
            }
            println!(
                "DONE {total} {kind} ops in {batches} Batches in {:.1} s",
                t0.elapsed().as_secs_f64()
            );
            tokio::time::sleep(std::time::Duration::from_secs(25)).await; // the caller takes its 'after' measurement here
        }
        // batch-attrs: the Batch result of Rename / Link / Unlink carries the affected inode's attr: ino, ctime == GetAttr ctime, nlink, size
        "batch-attrs" => {
            let tag = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_secs();
            let mut bad = 0usize;
            let mut c = g.c.clone();
            let mut check = |name: &str, ok: bool| {
                println!("{} {name}", if ok { "PASS" } else { "FAIL" });
                if !ok {
                    bad += 1;
                }
            };
            let r = c
                .reserve_inos(g.rq(ReserveInosReq {
                    ctx: g.ctx(),
                    count: 16,
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            let (d, f) = (r.first, r.first + 1);
            let mk = |p: u64, name: &str, i: u64, mode: u32| BatchOp {
                op: Some(batch_op::Op::Create(CreateNode {
                    parent: p,
                    name: name.into(),
                    ino: i,
                    mode,
                    uid: 0,
                    gid: 0,
                    atime_ns: None,
                    mtime_ns: None,
                    excl: true,
                    data: vec![],
                    symlink: String::new(),
                    rdev: 0,
                })),
            };
            let mut seq = 0u64;
            let mut send = |g: &G, ops: Vec<BatchOp>| {
                seq += 1;
                g.rq(BatchReq {
                    ctx: g.ctx(),
                    batch_seq: seq,
                    fence: 0,
                    ops,
                    client_id: format!("ba{tag}"),
                    ..Default::default()
                })
            };
            c.batch(send(
                &g,
                vec![mk(1, &format!("ba-{tag}"), d, 0o040755), mk(d, "tmp.a", f, 0o100644)],
            ))
            .await
            .map_err(|e| en(&e))?;
            let ga = |g: &G, ino: u64| {
                let rq = g.rq(GetAttrReq { ctx: g.ctx(), ino });
                let mut c2 = g.c.clone();
                async move { c2.get_attr(rq).await.map(|x| x.into_inner()) }
            };
            let a0 = ga(&g, f).await.map_err(|e| en(&e))?;
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            let rn = BatchOp {
                op: Some(batch_op::Op::Rename(RenameOp {
                    old_parent: d,
                    old_name: "tmp.a".into(),
                    new_parent: d,
                    new_name: "final.rlib".into(),
                    flags: 0,
                })),
            };
            let r1 = c.batch(send(&g, vec![rn])).await.map_err(|e| en(&e))?.into_inner();
            let at = r1.results.first().and_then(|o| o.attr.clone());
            let real = ga(&g, f).await.map_err(|e| en(&e))?;
            check(
                &format!(
                    "Rename result carries the moved inode attr: ino {:?} ctime == GetAttr ctime ({} vs {}) and newer than before ({})",
                    at.as_ref().map(|a| a.ino),
                    at.as_ref().map_or(0, |a| a.ctime_ns),
                    real.ctime_ns,
                    a0.ctime_ns
                ),
                at.as_ref()
                    .is_some_and(|a| a.ino == f && a.ctime_ns == real.ctime_ns && a.ctime_ns > a0.ctime_ns),
            );
            let lk = BatchOp {
                op: Some(batch_op::Op::Link(LinkOp {
                    ino: f,
                    new_parent: d,
                    new_name: "link2".into(),
                })),
            };
            let r2 = c.batch(send(&g, vec![lk])).await.map_err(|e| en(&e))?.into_inner();
            let real2 = ga(&g, f).await.map_err(|e| en(&e))?;
            let at2 = r2.results.first().and_then(|o| o.attr.clone());
            check(
                "Link result carries nlink 2 and the stamped ctime",
                at2.as_ref()
                    .is_some_and(|a| a.nlink == 2 && a.ctime_ns == real2.ctime_ns),
            );
            let ul = BatchOp {
                op: Some(batch_op::Op::Unlink(NameOp {
                    parent: d,
                    name: "link2".into(),
                })),
            };
            let r3 = c.batch(send(&g, vec![ul])).await.map_err(|e| en(&e))?.into_inner();
            let real3 = ga(&g, f).await.map_err(|e| en(&e))?;
            let at3 = r3.results.first().and_then(|o| o.attr.clone());
            check(
                "Unlink of one of two names: result carries nlink 1 and the stamped ctime == GetAttr",
                at3.as_ref()
                    .is_some_and(|a| a.ino == f && a.nlink == 1 && a.ctime_ns == real3.ctime_ns),
            );
            let ul2 = BatchOp {
                op: Some(batch_op::Op::Unlink(NameOp {
                    parent: d,
                    name: "final.rlib".into(),
                })),
            };
            let r4 = c.batch(send(&g, vec![ul2])).await.map_err(|e| en(&e))?.into_inner();
            let at4 = r4.results.first().and_then(|o| o.attr.clone());
            check(
                &format!(
                    "Unlink of the last name: result carries the retired inode (nlink 0) or nothing if gone at once: {:?}",
                    at4.as_ref().map(|a| (a.ino, a.nlink))
                ),
                at4.as_ref().map_or(true, |a| a.ino == f && a.nlink == 0),
            );
            println!("batch-attrs: {bad} problems");
            if bad > 0 {
                std::process::exit(3);
            }
        }
        "ls" => {
            let a1 =
                g.c.get_attr(g.rq(GetAttrReq { ctx: g.ctx(), ino: 1 }))
                    .await
                    .map_err(|e| en(&e))?
                    .into_inner();
            println!("root: mode {:o} nlink {} mtime_ns {}", a1.mode, a1.nlink, a1.mtime_ns);
            let d =
                g.c.read_dir(g.rq(ReadDirReq {
                    ctx: g.ctx(),
                    ino: 1,
                    cookie: String::new(),
                    limit: 100,
                    plus: true,
                }))
                .await
                .map_err(|e| en(&e))?
                .into_inner();
            for e in d.entries {
                println!(
                    "  {:<24} ino {:>4} size {}",
                    e.name,
                    e.ino,
                    e.attr.map_or(0, |x| x.size)
                );
            }
        }
        x => {
            eprintln!("unknown cmd {x}");
            std::process::exit(64);
        }
    }
    Ok(())
}
