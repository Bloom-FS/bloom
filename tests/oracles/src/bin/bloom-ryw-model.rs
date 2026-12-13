//! Test: read-your-writes through DIFFERENT connections, under load, across server restarts. Every iteration writes through
//! connection W, waits for the ack, and reads through connection R (a second channel): the read must show the write. Four tasks work in
//! their own directories while reader tasks keep the server's shared read transactions hot (a stale session would show up here).
//! Writes are retried on transport errors (a restart in the middle), so every operation is idempotent by construction.
//! usage: bloom-ryw-model <http://127.0.0.1:PORT> <token-file>   env: VOL, SEED, ITERS (iterations per task, 12500), TASKS (4)
pub mod pb {
    tonic::include_proto!("bloomfs.v1");
}
use pb::bloom_fs_client::BloomFsClient;
use pb::*;
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;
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

impl G {
    async fn reserve(&mut self, n: u32) -> Vec<u64> {
        let r = self
            .c
            .reserve_inos(self.rq(ReserveInosReq {
                ctx: self.ctx(),
                count: n,
            }))
            .await
            .unwrap()
            .into_inner();
        (r.first..r.first + u64::from(r.count)).collect()
    }
}
async fn reconnect(g: &mut G, url: &str) {
    loop {
        match BloomFsClient::connect(url.to_string()).await {
            Ok(c) => {
                g.c = c;
                return;
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(500)).await,
        }
    }
}
/// Retry on a transport error or a server answering EIO/unavailable while it restarts.
macro_rules! rt {
    ($g:ident, $url:expr, $call:expr) => {{
        let mut tries = 0;
        loop {
            let r = $call.await;
            match r {
                Err(-1) | Err(5) if tries < 600 => {
                    tries += 1;
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    reconnect(&mut $g, $url).await;
                }
                r => break r,
            }
        }
    }};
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

async fn task(
    t: usize,
    url: String,
    token: String,
    vol: String,
    seed: u64,
    iters: usize,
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
    let (mut w, mut r) = (mk(&url).await, mk(&url).await);
    let mut rng = Rng(seed
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(t as u64 * 7919 + 1)
        | 1);
    let dir = rt!(w, &url, w.ensure_dir(root, &format!("t{t}"))).unwrap();
    let reg = match rt!(w, &url, w.create(dir, "reg", false)) {
        Ok(i) => i,
        Err(e) => {
            bad.lock().unwrap().push(format!("task {t}: create reg: {e}"));
            return;
        }
    };
    let mut live: Vec<(String, u64, Vec<u8>)> = vec![];
    let mut dirs: Vec<String> = vec![];
    let note = |bad: &Arc<Mutex<Vec<String>>>, s: String| {
        let mut b = bad.lock().unwrap();
        if b.len() < 40 {
            b.push(s);
        }
    };
    let tick = |k: &'static str| {
        *counts.lock().unwrap().entry(k).or_default() += 1;
    };
    for i in 0..iters {
        match rng.below(7) {
            0 | 1 => {
                // register
                let v = ((t as u64) << 40) | i as u64;
                if let Err(e) = rt!(w, &url, w.write(reg, 0, &v.to_le_bytes())) {
                    note(&bad, format!("task {t} it {i}: write reg: {e}"));
                    continue;
                }
                match rt!(r, &url, r.read_all(reg)) {
                    Ok(d) if d == v.to_le_bytes() => {}
                    other => note(
                        &bad,
                        format!("task {t} it {i}: STALE register: wrote {v}, other connection read {other:?}"),
                    ),
                }
                tick("register");
            }
            2 => {
                // create + data
                let name = format!("n{i}");
                let data: Vec<u8> = (0..(1 + rng.below(3000)))
                    .map(|x| (x as u8).wrapping_add(i as u8))
                    .collect();
                let ino = match rt!(w, &url, w.create(dir, &name, true)) {
                    Ok(x) => x,
                    Err(17) => rt!(w, &url, w.lookup(dir, &name)).map(|x| x.0).unwrap_or(0),
                    Err(e) => {
                        note(&bad, format!("task {t} it {i}: create: {e}"));
                        continue;
                    }
                };
                if let Err(e) = rt!(w, &url, w.write_all(ino, &data)) {
                    note(&bad, format!("task {t} it {i}: write: {e}"));
                    continue;
                }
                match rt!(r, &url, r.lookup(dir, &name)) {
                    Ok((x, a)) if x == ino && a.size == data.len() as u64 => {}
                    other => note(
                        &bad,
                        format!(
                            "task {t} it {i}: STALE lookup of {name}: created ino {ino} size {}, other connection {:?}",
                            data.len(),
                            other.map(|(x, a)| (x, a.size))
                        ),
                    ),
                }
                match rt!(r, &url, r.read_all(ino)) {
                    Ok(d) if d == data => {}
                    other => note(
                        &bad,
                        format!(
                            "task {t} it {i}: STALE content of {name}: other connection {:?} bytes",
                            other.map(|d| d.len())
                        ),
                    ),
                }
                live.push((name, ino, data));
                tick("create");
            }
            3 if !live.is_empty() => {
                // unlink
                let (name, _, _) = live.remove(rng.below(live.len() as u64) as usize);
                match rt!(w, &url, w.unlink(dir, &name)) {
                    Ok(()) | Err(2) => {}
                    Err(e) => {
                        note(&bad, format!("task {t} it {i}: unlink: {e}"));
                        continue;
                    }
                }
                match rt!(r, &url, r.lookup(dir, &name)) {
                    Err(2) => {}
                    other => note(
                        &bad,
                        format!(
                            "task {t} it {i}: STALE: {name} unlinked but other connection sees {:?}",
                            other.map(|x| x.0)
                        ),
                    ),
                }
                tick("unlink");
            }
            4 if !live.is_empty() => {
                // chmod
                let k = rng.below(live.len() as u64) as usize;
                let mode = [0o600u32, 0o644, 0o444, 0o755][rng.below(4) as usize];
                if let Err(e) = rt!(w, &url, w.chmod(live[k].1, mode)) {
                    note(&bad, format!("task {t} it {i}: chmod: {e}"));
                    continue;
                }
                match rt!(r, &url, r.getattr(live[k].1)) {
                    Ok(a) if a.mode & 0o7777 == mode => {}
                    other => note(
                        &bad,
                        format!(
                            "task {t} it {i}: STALE mode: set {mode:o}, other connection {:?}",
                            other.map(|a| a.mode & 0o7777)
                        ),
                    ),
                }
                tick("chmod");
            }
            5 => {
                // mkdir / rmdir
                if dirs.len() > 3 && rng.below(2) == 0 {
                    let name = dirs.remove(0);
                    match rt!(w, &url, w.rmdir(dir, &name)) {
                        Ok(()) | Err(2) => {}
                        Err(e) => {
                            note(&bad, format!("task {t} it {i}: rmdir: {e}"));
                            continue;
                        }
                    }
                    match rt!(r, &url, r.list(dir)) {
                        Ok(l) if !l.contains(&name) => {}
                        other => note(
                            &bad,
                            format!(
                                "task {t} it {i}: STALE listing: {name} removed but other connection lists {:?}",
                                other.map(|l| l.contains(&name))
                            ),
                        ),
                    }
                    tick("rmdir");
                } else {
                    let name = format!("d{i}");
                    match rt!(w, &url, w.mkdir(dir, &name)) {
                        Ok(_) | Err(17) => {}
                        Err(e) => {
                            note(&bad, format!("task {t} it {i}: mkdir: {e}"));
                            continue;
                        }
                    }
                    match rt!(r, &url, r.list(dir)) {
                        Ok(l) if l.contains(&name) => {}
                        other => note(
                            &bad,
                            format!(
                                "task {t} it {i}: STALE listing: {name} created but other connection lists {:?}",
                                other.map(|l| l.len())
                            ),
                        ),
                    }
                    dirs.push(name);
                    tick("mkdir");
                }
            }
            6 if !live.is_empty() => {
                // rename
                let k = rng.below(live.len() as u64) as usize;
                let new = format!("r{i}");
                let old = live[k].0.clone();
                match rt!(w, &url, w.rename(dir, &old, dir, &new, 0)) {
                    Ok(()) => {}
                    Err(2) => {
                        live.remove(k);
                        continue;
                    }
                    Err(e) => {
                        note(&bad, format!("task {t} it {i}: rename: {e}"));
                        continue;
                    }
                }
                match rt!(r, &url, r.lookup(dir, &new)) {
                    Ok((x, _)) if x == live[k].1 => {}
                    other => note(
                        &bad,
                        format!("task {t} it {i}: STALE rename target {new}: {:?}", other.map(|x| x.0)),
                    ),
                }
                match rt!(r, &url, r.lookup(dir, &old)) {
                    Err(2) => {}
                    other => note(
                        &bad,
                        format!(
                            "task {t} it {i}: STALE rename source {old} still visible: {:?}",
                            other.map(|x| x.0)
                        ),
                    ),
                }
                live[k].0 = new;
                tick("rename");
            }
            _ => {}
        }
    }
}

/// Write-skew / lost-update checks for writes that start at a reused read version: N connections race on ONE name or number, the outcomes must be
/// exactly those of a serial execution (one winner, nobody loses an update, no number handed out twice).
async fn races(url: &str, token: &str, vol: &str, root: u64, trials: usize, bad: &Arc<Mutex<Vec<String>>>) {
    let mk = || {
        let (url, token, vol) = (url.to_string(), token.to_string(), vol.to_string());
        async move {
            G {
                c: BloomFsClient::connect(url).await.unwrap(),
                token,
                vol,
                sess: String::new(),
            }
        }
    };
    let mut conns = vec![];
    for _ in 0..4 {
        conns.push(mk().await);
    }
    let mut control = mk().await;
    let note = |s: String| {
        let mut b = bad.lock().unwrap();
        if b.len() < 40 {
            b.push(s);
        }
    };
    let dir = control.mkdir(root, "races").await.unwrap();
    for t in 0..trials {
        // warm: a write right before the race so the reused version is as fresh/stale as it gets in production
        let _ = control.create(dir, &format!("w{t}"), false).await;
        let names = (format!("x{t}"), format!("y{t}"));
        // (a) create excl of the same name
        let mut set = tokio::task::JoinSet::new();
        for c in conns.iter().cloned() {
            let n = names.0.clone();
            let mut c = c;
            set.spawn(async move { c.create(dir, &n, true).await });
        }
        let mut ok = 0;
        let mut inos = BTreeSet::new();
        while let Some(r) = set.join_next().await {
            match r.unwrap() {
                Ok(i) => {
                    ok += 1;
                    inos.insert(i);
                }
                Err(17) => {}
                Err(e) => note(format!("race create {t}: errno {e}")),
            }
        }
        if ok != 1 {
            note(format!(
                "race create excl {t}: {ok} winners (want exactly 1), inos {inos:?}"
            ));
        }
        // (b) mkdir of the same name
        let mut set = tokio::task::JoinSet::new();
        for c in conns.iter().cloned() {
            let n = names.1.clone();
            let mut c = c;
            set.spawn(async move { c.mkdir(dir, &n).await });
        }
        let mut ok = 0;
        while let Some(r) = set.join_next().await {
            match r.unwrap() {
                Ok(_) => ok += 1,
                Err(17) => {}
                Err(e) => note(format!("race mkdir {t}: errno {e}")),
            }
        }
        if ok != 1 {
            note(format!("race mkdir {t}: {ok} winners (want exactly 1)"));
        }
        // (c) unlink the same file from every connection
        let mut set = tokio::task::JoinSet::new();
        for c in conns.iter().cloned() {
            let n = names.0.clone();
            let mut c = c;
            set.spawn(async move { c.unlink(dir, &n).await });
        }
        let (mut ok, mut gone) = (0, 0);
        while let Some(r) = set.join_next().await {
            match r.unwrap() {
                Ok(()) => ok += 1,
                Err(2) => gone += 1,
                Err(e) => note(format!("race unlink {t}: errno {e}")),
            }
        }
        if ok != 1 || gone != 3 {
            note(format!("race unlink {t}: {ok} succeeded, {gone} ENOENT (want 1 and 3)"));
        }
        // (d) rename one source to four different targets
        let src = format!("s{t}");
        let _ = control.create(dir, &src, true).await;
        let mut set = tokio::task::JoinSet::new();
        for (k, c) in conns.iter().cloned().enumerate() {
            let (src, dst) = (src.clone(), format!("d{t}-{k}"));
            let mut c = c;
            set.spawn(async move { c.rename(dir, &src, dir, &dst, 0).await });
        }
        let (mut ok, mut gone) = (0, 0);
        while let Some(r) = set.join_next().await {
            match r.unwrap() {
                Ok(()) => ok += 1,
                Err(2) => gone += 1,
                Err(e) => note(format!("race rename {t}: errno {e}")),
            }
        }
        if ok != 1 || gone != 3 {
            note(format!("race rename {t}: {ok} succeeded, {gone} ENOENT (want 1 and 3)"));
        }
        // (e) ReserveInos from every connection: disjoint ranges
        let mut set = tokio::task::JoinSet::new();
        for c in conns.iter().cloned() {
            let mut c = c;
            set.spawn(async move { c.reserve(64).await });
        }
        let mut all: Vec<u64> = vec![];
        while let Some(r) = set.join_next().await {
            all.extend(r.unwrap());
        }
        let uniq: BTreeSet<u64> = all.iter().copied().collect();
        if uniq.len() != all.len() {
            note(format!(
                "race reserve_inos {t}: {} numbers handed out, only {} distinct",
                all.len(),
                uniq.len()
            ));
        }
        // (f) four Batches creating the SAME inode number under different names: exactly one may win
        let ino = control.reserve(4).await[0];
        let mut set = tokio::task::JoinSet::new();
        for (k, c) in conns.iter().cloned().enumerate() {
            let mut c = c;
            let cid = format!("r{t}-{k}-{}", std::process::id());
            set.spawn(async move {
                let q = BatchReq {
                    ctx: c.ctx(),
                    batch_seq: 1,
                    fence: 1,
                    ops: vec![BatchOp {
                        op: Some(batch_op::Op::Create(CreateNode {
                            rdev: 0,
                            parent: dir,
                            name: format!("b{t}-{k}"),
                            ino,
                            mode: 0o100_644,
                            uid: 0,
                            gid: 0,
                            atime_ns: None,
                            mtime_ns: None,
                            excl: true,
                            data: vec![k as u8],
                            symlink: String::new(),
                        })),
                    }],
                    client_id: cid,
                };
                c.c.batch(c.rq(q)).await.map(|_| ()).map_err(|e| en(&e))
            });
        }
        let mut ok = 0;
        while let Some(r) = set.join_next().await {
            match r.unwrap() {
                Ok(()) => ok += 1,
                Err(17) => {}
                Err(e) => note(format!("race batch {t}: errno {e}")),
            }
        }
        if ok != 1 {
            note(format!("race batch same inode {t}: {ok} winners (want exactly 1)"));
        }
    }
    // (g) lost update on one register under write contention: N tasks append a unique 8-byte record at distinct offsets claimed by an atomic server
    // operation? Not available: use the one real read-modify-write the server has, size growth by Write at EOF through Batch is per-client,
    // so check instead that concurrent writes to DISJOINT offsets of one file all survive.
    let f = control.create(dir, "shared-file", true).await.unwrap();
    let mut set = tokio::task::JoinSet::new();
    for (k, c) in conns.iter().cloned().enumerate() {
        let mut c = c;
        set.spawn(async move {
            let mut retried = 0u32;
            for j in 0..trials.min(100) {
                let off = ((k * 100 + j) * 4096) as u64;
                let mut tries = 0;
                loop {
                    match c.write(f, off, &[(k + 1) as u8; 4096]).await {
                        Ok(()) => break,
                        Err(5) if tries < 100 => {
                            tries += 1;
                            retried += 1;
                            tokio::time::sleep(Duration::from_millis(3 * tries as u64)).await;
                        }
                        Err(e) => {
                            eprintln!("disjoint write {k}/{j}: errno {e} after {tries} retries");
                            break;
                        }
                    }
                }
            }
            retried
        });
    }
    let mut retried_total = 0u32;
    while let Some(r) = set.join_next().await {
        retried_total += r.unwrap();
    }
    println!(
        "  disjoint writes: {retried_total} client retries after a retryable error (write conflicts on the shared inode)"
    );
    let data = control.read_all(f).await.unwrap_or_default();
    for k in 0..4usize {
        for j in 0..trials.min(100) {
            let off = (k * 100 + j) * 4096;
            if data.len() < off + 4096 || data[off..off + 4096].iter().any(|b| *b != (k + 1) as u8) {
                note(format!("race disjoint writes: block {k}/{j} lost or overwritten"));
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let a: Vec<String> = std::env::args().collect();
    let token = std::fs::read_to_string(&a[2])?.trim().to_string();
    let env = |k: &str, d: u64| std::env::var(k).ok().and_then(|s| s.parse().ok()).unwrap_or(d);
    let (seed, iters, tasks) = (env("SEED", 1), env("ITERS", 12_500) as usize, env("TASKS", 4) as usize);
    let vol = std::env::var("VOL").unwrap_or_default();
    let url = a[1].clone();
    let mut g = G {
        c: BloomFsClient::connect(url.clone()).await?,
        token: token.clone(),
        vol: vol.clone(),
        sess: String::new(),
    };
    let root = g
        .mkdir(1, &format!("ryw{}", std::process::id()))
        .await
        .map_err(|e| format!("mkdir: {e}"))?;
    // hammer: keeps the shared read transactions hot, as a client doing its own lookups/getattrs would
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let hot = g
        .create(root, "hot", true)
        .await
        .map_err(|e| format!("create hot: {e}"))?;
    let mut hs = vec![];
    for _ in 0..2 {
        let (mut hg, url2, stop2) = (g.clone(), url.clone(), stop.clone());
        hs.push(tokio::spawn(async move {
            let mut n = 0u64;
            while !stop2.load(std::sync::atomic::Ordering::Relaxed) {
                let _ = rt!(hg, &url2, hg.getattr(hot));
                let _ = rt!(hg, &url2, hg.lookup(1, "nope"));
                n += 2;
            }
            n
        }));
    }
    let (bad, counts) = (
        Arc::new(Mutex::new(vec![])),
        Arc::new(Mutex::new(std::collections::BTreeMap::new())),
    );
    let t0 = std::time::Instant::now();
    println!(
        "RYW: {tasks} tasks x {iters} iterations, write on one connection, read on another, 2 hammer readers; seed {seed}"
    );
    let mut set = tokio::task::JoinSet::new();
    for t in 0..tasks {
        set.spawn(task(
            t,
            url.clone(),
            token.clone(),
            vol.clone(),
            seed,
            iters,
            root,
            bad.clone(),
            counts.clone(),
        ));
    }
    while let Some(r) = set.join_next().await {
        r?;
    }
    let rt = env("RACE_TRIALS", 150) as usize;
    if rt > 0 {
        println!(
            "RACES: {rt} trials of each: create/mkdir/unlink/rename/ReserveInos/Batch-same-ino from 4 connections, disjoint writes"
        );
        races(&url, &token, &vol, root, rt, &bad).await;
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let mut reads = 0;
    for h in hs {
        reads += h.await?;
    }
    let b = bad.lock().unwrap().clone();
    println!(
        "  {} iterations in {:.0}s, op counts {:?}, hammer reads {reads}",
        tasks * iters,
        t0.elapsed().as_secs_f64(),
        counts.lock().unwrap()
    );
    println!("================ {} finding(s)", b.len());
    for x in &b {
        println!("  - {x}");
    }
    let _ = BTreeSet::<u8>::new();
    std::process::exit(i32::from(!b.is_empty()));
}
