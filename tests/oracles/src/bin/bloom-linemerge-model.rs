//! ORACLE for the line-level merge (OPT-IN `MergeReq.lines`), against a server you own (plaintext). One fresh volume per scenario. Scenarios cover: disjoint edits merge to the
//! reference (both scripts applied, and `git merge-file` when git is present), overlapping/touching edits conflict with hunk ranges, ALL-OR-NOTHING (a refused merge leaves main byte-identical),
//! the flag OFF = the whole-file merge ("both modified" and nothing else), not-text refusals (NUL, > 1 MiB, line-ending change, not UTF-8), rename-vs-edit stays refused, mode-only and mode+content,
//! the 1 MiB size cap, paging (300 files both modified), EOF newline, rename-over saves (a new file renamed over the path on one or both sides: merged into the target's inode, refusals,
//! flag off, identical bytes, hard link / symlink shapes unchanged). With a second URL (B = a server with BLOOMD_MERGE_OPTIMISTIC=1, A = the default locked merge) every scenario runs on both and the final trees must be equal.
//! usage: bloom-linemerge-model <urlA> <token-file> [urlB]     env: VOL (volume prefix, default lm), SCEN (comma list), SEED, N (random cases per random scenario, 60)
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
    /// The rename-over save (`sed -i`, many editors, cargo): write `data` to a NEW file `path.tmp` (optionally with `mode`), rename it over `path`. Returns the new inode.
    async fn replace(&mut self, path: &str, data: &[u8], mode: Option<u32>) -> R<u64> {
        let tmp = format!("{path}.tmp");
        let ino = self.put(&tmp, data).await?;
        if let Some(m) = mode {
            self.chmod(&tmp, m).await?;
        }
        self.mv(&tmp, path).await?;
        Ok(ino)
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

    async fn merge_l(&mut self, src: &str, dst: &str, lines: bool) -> Result<MergeResp, Status> {
        self.c
            .merge(self.rq(MergeReq {
                ctx: self.ctx(),
                source: src.into(),
                target: dst.into(),
                strategy: String::new(),
                lines,
                lines_mode: 0,
            }))
            .await
            .map(tonic::Response::into_inner)
    }
    /// lines_mode: 1 = 3-way line merge, 2 = + union of same-point insertions
    async fn merge_m(&mut self, src: &str, dst: &str, mode: u32) -> Result<MergeResp, Status> {
        self.c
            .merge(self.rq(MergeReq {
                ctx: self.ctx(),
                source: src.into(),
                target: dst.into(),
                strategy: String::new(),
                lines: false,
                lines_mode: mode,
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
fn txt(ls: &[String]) -> Vec<u8> {
    ls.concat().into_bytes()
}

fn git_merge(b: &[u8], o: &[u8], t: &[u8]) -> Option<(i32, Vec<u8>)> {
    use std::process::Command;
    let dir = std::env::temp_dir().join(format!("lmm-{}", std::process::id()));
    std::fs::create_dir_all(&dir).ok()?;
    for (n, d) in [("base", b), ("ours", o), ("theirs", t)] {
        std::fs::write(dir.join(n), d).ok()?;
    }
    let out = Command::new("git")
        .current_dir(&dir)
        .args(["merge-file", "-p", "--diff3", "ours", "base", "theirs"])
        .output()
        .ok()?;
    Some((out.status.code().unwrap_or(-1), out.stdout))
}

fn git_union(b: &[u8], o: &[u8], t: &[u8]) -> Option<(i32, Vec<u8>)> {
    use std::process::Command;
    let dir = std::env::temp_dir().join(format!("lmu-{}", std::process::id()));
    std::fs::create_dir_all(&dir).ok()?;
    for (n, d) in [("base", b), ("ours", o), ("theirs", t)] {
        std::fs::write(dir.join(n), d).ok()?;
    }
    let out = Command::new("git")
        .current_dir(&dir)
        .args(["merge-file", "-p", "--union", "ours", "base", "theirs"])
        .output()
        .ok()?;
    Some((out.status.code().unwrap_or(-1), out.stdout))
}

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

/// Build main (ours) / w (theirs) from a base map {path: bytes}; edit with the closures; returns (pre-merge main tree, MergeResp, post-merge main tree).
struct Scen;
impl Scen {
    async fn setup(vol: &str, c: &B, base: &[(&str, Vec<u8>)]) -> B {
        let mut m = B {
            c: c.c.clone(),
            token: c.token.clone(),
            vol: vol.to_string(),
            sess: String::new(),
        };
        for (p, d) in base {
            m.put(p, d).await.unwrap();
        }
        m.commit("main").await.unwrap();
        m.fork("main", "w").await.unwrap();
        m
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let a: Vec<String> = std::env::args().collect();
    if a.len() < 3 {
        eprintln!("usage: bloom-linemerge-model <urlA> <token-file> [urlB]");
        std::process::exit(2);
    }
    let token = std::fs::read_to_string(&a[2])?.trim().to_string();
    let prefix = std::env::var("VOL").unwrap_or_else(|_| "lm".into());
    let seed: u64 = std::env::var("SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0x5EED_1234_ABCD_9876);
    let ncases: usize = std::env::var("N").ok().and_then(|s| s.parse().ok()).unwrap_or(60);
    let only: Option<Vec<String>> = std::env::var("SCEN")
        .ok()
        .map(|s| s.split(',').map(String::from).collect());
    let mut servers = vec![("A", a[1].clone())];
    if let Some(u) = a.get(3) {
        servers.push(("B", u.clone()));
    }
    let run_id = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let mut reports: Vec<Report> = vec![];
    let mut trees: BTreeMap<String, Vec<(String, BTreeMap<String, String>)>> = BTreeMap::new();
    for (sname, url) in &servers {
        let c = B {
            c: BloomFsClient::connect(url.clone()).await?,
            token: token.clone(),
            vol: String::new(),
            sess: String::new(),
        };
        let want = |n: &str| only.as_ref().is_none_or(|v| v.iter().any(|x| x == n));
        let mut rng = Rng(seed);
        macro_rules! scen { ($name:expr, $rep:ident, $vol:ident, $body:block) => {
            if want($name) {
                let $vol = format!("{prefix}-{run_id}-{}-{}", sname.to_lowercase(), $name.replace('_', "-")); // volume ids: letters, digits and - only
                let mut $rep = Report { name: format!("{}:{}", $name, sname), fails: vec![] };
                $body
                reports.push($rep);
            }
        } }
        let lines_of = |p: &str, n: usize| -> Vec<String> { (0..n).map(|k| format!("{p} {k}\n")).collect() };

        // S1: disjoint edits, flag ON: merged == both scripts applied == git merge-file
        scen!("disjoint", rep, vol, {
            let base = lines_of("line", 40);
            let mut o = base.clone();
            let mut t = base.clone();
            o[3] = "ours three\n".into();
            o.insert(10, "ours inserted\n".into());
            t[25] = "theirs 25\n".into();
            t.remove(31);
            let mut exp = base.clone();
            exp[3] = "ours three\n".into();
            exp.insert(10, "ours inserted\n".into());
            exp[26] = "theirs 25\n".into();
            exp.remove(32);
            let mut m = Scen::setup(&vol, &c, &[("/f.txt", txt(&base)), ("/keep.txt", b"k\n".to_vec())]).await;
            let mut w = m.with("w");
            m.put("/f.txt", &txt(&o)).await.unwrap();
            w.put("/f.txt", &txt(&t)).await.unwrap();
            let before = m.tree().await;
            let r = m.merge_l("w", "", true).await;
            match r {
                Ok(r) => {
                    rep.ok(r.applied && r.lines_merged == 1, || {
                        format!(
                            "expected applied with lines_merged=1, got applied={} lines_merged={} conflicts={:?}",
                            r.applied, r.lines_merged, r.conflicts
                        )
                    });
                }
                Err(e) => rep.ok(false, || format!("merge error {e}")),
            }
            let got = m.cat("/f.txt").await.unwrap();
            rep.ok(got == txt(&exp), || {
                format!(
                    "content differs from the reference\nwant {:?}\ngot  {:?}",
                    String::from_utf8_lossy(&txt(&exp)),
                    String::from_utf8_lossy(&got)
                )
            });
            if let Some((code, g)) = git_merge(&txt(&base), &txt(&o), &txt(&t)) {
                rep.ok(code == 0 && g == got, || {
                    format!("git merge-file disagrees (exit {code})")
                });
            }
            let after = m.tree().await;
            rep.ok(before.keys().eq(after.keys()), || "tree paths changed".into());
            trees
                .entry("disjoint".into())
                .or_default()
                .push((sname.to_string(), after));
        });
        // S2: the SAME merge with the flag OFF: the whole-file merge, conflict "both modified", main untouched
        scen!("flag_off", rep, vol, {
            let base = lines_of("line", 40);
            let mut o = base.clone();
            let mut t = base.clone();
            o[3] = "ours\n".into();
            t[30] = "theirs\n".into();
            let mut m = Scen::setup(&vol, &c, &[("/f.txt", txt(&base))]).await;
            let mut w = m.with("w");
            m.put("/f.txt", &txt(&o)).await.unwrap();
            w.put("/f.txt", &txt(&t)).await.unwrap();
            let before = m.tree().await;
            let r = m.merge_l("w", "", false).await.unwrap();
            rep.ok(
                !r.applied && r.lines_merged == 0 && r.conflicts.len() == 1 && r.conflicts[0].reason == "both modified",
                || {
                    format!(
                        "flag off must keep the whole-file conflict: applied={} conflicts={:?}",
                        r.applied, r.conflicts
                    )
                },
            );
            rep.ok(m.tree().await == before, || "main changed by a refused merge".into());
            // explicit lines=false on an absent-field style request is identical (proto default): nothing more to check
        });
        // S3: overlapping edits conflict with hunk ranges; all-or-nothing with a clean sibling file; adjacent lines conflict like git
        scen!("conflict_hunks", rep, vol, {
            let base = lines_of("line", 30);
            let mut o = base.clone();
            let mut t = base.clone();
            o[10] = "ours\n".into();
            t[10] = "theirs\n".into();
            let (mut o2, mut t2) = (base.clone(), base.clone());
            o2[2] = "o\n".into();
            t2[20] = "t\n".into();
            let mut m = Scen::setup(&vol, &c, &[("/bad.txt", txt(&base)), ("/good.txt", txt(&base))]).await;
            let mut w = m.with("w");
            m.put("/bad.txt", &txt(&o)).await.unwrap();
            w.put("/bad.txt", &txt(&t)).await.unwrap();
            m.put("/good.txt", &txt(&o2)).await.unwrap();
            w.put("/good.txt", &txt(&t2)).await.unwrap();
            let before = m.tree().await;
            let r = m.merge_l("w", "", true).await.unwrap();
            rep.ok(
                !r.applied
                    && r.conflicts.len() == 1
                    && r.conflicts[0].reason == "both modified lines: base 11 / ours 11 / theirs 11",
                || format!("conflict report: {:?}", r.conflicts),
            );
            rep.ok(m.tree().await == before, || {
                "ALL-OR-NOTHING violated: main changed although the merge was refused".into()
            });
            let adj = lines_of("a", 12);
            let (mut oa, mut ta) = (adj.clone(), adj.clone());
            oa[5] = "o\n".into();
            ta[6] = "t\n".into();
            let vol2 = format!("{vol}-adj");
            let mut m2 = Scen::setup(&vol2, &c, &[("/f", txt(&adj))]).await;
            let mut w2 = m2.with("w");
            m2.put("/f", &txt(&oa)).await.unwrap();
            w2.put("/f", &txt(&ta)).await.unwrap();
            let r2 = m2.merge_l("w", "", true).await.unwrap();
            rep.ok(
                !r2.applied && r2.conflicts.len() == 1 && r2.conflicts[0].reason.starts_with("both modified lines"),
                || format!("adjacent edits must conflict: {:?}", r2.conflicts),
            );
        });
        // S4: not-text refusals keep the conflict, with the reason
        scen!("not_text", rep, vol, {
            let cases: Vec<(&str, Vec<u8>, Vec<u8>, Vec<u8>, &str)> = vec![
                (
                    "nul",
                    b"a\0\nb\nc\n".to_vec(),
                    b"a\0\nB\nc\n".to_vec(),
                    b"a\0\nb\nC\n".to_vec(),
                    "contains NUL",
                ),
                (
                    "utf8",
                    b"a\nb\nc\n".to_vec(),
                    b"a\nb\xff\nc\n".to_vec(),
                    b"a\nb\nC\n".to_vec(),
                    "not UTF-8",
                ),
                (
                    "eol",
                    b"a\nb\nc\nd\ne\n".to_vec(),
                    b"a\r\nb\r\nc\r\nd\r\ne\r\n".to_vec(),
                    b"a\nb\nc\nd\nE\n".to_vec(),
                    "line-ending style differs",
                ),
                (
                    "mixed",
                    b"a\nb\nc\nd\ne\n".to_vec(),
                    b"a\r\nb\nc\nd\ne\n".to_vec(),
                    b"a\nb\nc\nd\nE\n".to_vec(),
                    "mixed line endings",
                ),
            ];
            for (n, b, o, t, why) in cases {
                let v = format!("{vol}-{n}");
                let mut m = Scen::setup(&v, &c, &[("/f", b.clone())]).await;
                let mut w = m.with("w");
                m.put("/f", &o).await.unwrap();
                w.put("/f", &t).await.unwrap();
                let before = m.tree().await;
                let r = m.merge_l("w", "", true).await.unwrap();
                rep.ok(
                    !r.applied
                        && r.conflicts.len() == 1
                        && r.conflicts[0].reason.contains(why)
                        && r.conflicts[0].reason.starts_with("both modified"),
                    || {
                        format!(
                            "{n}: want conflict containing {why:?}, got applied={} {:?}",
                            r.applied, r.conflicts
                        )
                    },
                );
                rep.ok(m.tree().await == before, || {
                    format!("{n}: main changed by a refused merge")
                });
            }
        });
        // S5: size cap: exactly 1 MiB merges, 1 MiB + 1 B is refused
        scen!("size_cap", rep, vol, {
            let mk = |n: usize| -> Vec<String> {
                let mut v = vec![];
                let mut tot = 0;
                let mut k = 0;
                while tot < n {
                    let l = format!("{k:07} {}\n", "x".repeat(40));
                    tot += l.len();
                    v.push(l);
                    k += 1;
                }
                v
            };
            let base = mk(1 << 20);
            let btxt = txt(&base);
            let cut = btxt.len() - (1 << 20); // trim to <= 1 MiB: drop leading bytes of whole lines
            let mut keep = base.clone();
            let mut sum = btxt.len();
            while sum > (1 << 20) {
                sum -= keep.remove(0).len();
            }
            let _ = cut;
            let mut o = keep.clone();
            let mut t = keep.clone();
            o[3] = "ours short\n".into();
            let n = t.len();
            t[n - 5] = "theirs short\n".into();
            let sz = txt(&keep).len();
            rep.ok(sz <= (1 << 20), || format!("test setup: {sz} bytes"));
            let mut m = Scen::setup(&vol, &c, &[("/big", txt(&keep))]).await;
            let mut w = m.with("w");
            m.put("/big", &txt(&o)).await.unwrap();
            w.put("/big", &txt(&t)).await.unwrap();
            let r = m.merge_l("w", "", true).await.unwrap();
            let mut exp = keep.clone();
            exp[3] = "ours short\n".into();
            let n2 = exp.len();
            exp[n2 - 5] = "theirs short\n".into();
            rep.ok(r.applied && r.lines_merged == 1, || {
                format!(
                    "a file of {sz} bytes must merge: applied={} {:?}",
                    r.applied, r.conflicts
                )
            });
            rep.ok(m.cat("/big").await.unwrap() == txt(&exp), || {
                "1 MiB merge content differs".into()
            });
            // just above the cap
            let mut over = keep.clone();
            while txt(&over).len() <= (1 << 20) {
                over.push("pad\n".into());
            }
            let (mut oo, mut to) = (over.clone(), over.clone());
            oo[1] = "o\n".into();
            let n3 = to.len();
            to[n3 - 3] = "t\n".into();
            let v2 = format!("{vol}-over");
            let mut m2 = Scen::setup(&v2, &c, &[("/big", txt(&over))]).await;
            let mut w2 = m2.with("w");
            m2.put("/big", &txt(&oo)).await.unwrap();
            w2.put("/big", &txt(&to)).await.unwrap();
            let r2 = m2.merge_l("w", "", true).await.unwrap();
            rep.ok(
                !r2.applied && r2.conflicts.iter().any(|c| c.reason.contains("larger than 1 MiB")),
                || {
                    format!(
                        "over the cap must be refused: applied={} {:?}",
                        r2.applied, r2.conflicts
                    )
                },
            );
        });
        // S6: rename on one side + content edit on the other stays refused (also with the flag on); mode-only on one side + text edit on the other merges
        scen!("rename_and_mode", rep, vol, {
            let base = lines_of("line", 30);
            let mut t = base.clone();
            t[20] = "theirs\n".into();
            let mut o = base.clone();
            o[2] = "ours\n".into();
            let mut m = Scen::setup(
                &vol,
                &c,
                &[("/r.txt", txt(&base)), ("/m.txt", txt(&base)), ("/mm.txt", txt(&base))],
            )
            .await;
            let mut w = m.with("w");
            m.mv("/r.txt", "/r2.txt").await.unwrap();
            w.put("/r.txt", &txt(&t)).await.unwrap();
            let r = m.merge_l("w", "", true).await.unwrap();
            rep.ok(
                !r.applied && r.conflicts.iter().any(|c| c.reason == "rename vs edit"),
                || format!("rename vs edit must stay refused: {:?}", r.conflicts),
            );
            // undo the rename conflict source for the mode part: a second volume
            let v2 = format!("{vol}-mode");
            let mut m2 = Scen::setup(&v2, &c, &[("/m.txt", txt(&base)), ("/mm.txt", txt(&base))]).await;
            let mut w2 = m2.with("w");
            m2.chmod("/m.txt", 0o600).await.unwrap();
            w2.put("/m.txt", &txt(&t)).await.unwrap(); // mode on ours, content on theirs (old path)
            m2.chmod("/mm.txt", 0o600).await.unwrap();
            m2.put("/mm.txt", &txt(&o)).await.unwrap();
            w2.put("/mm.txt", &txt(&t)).await.unwrap(); // mode + content on ours, content on theirs (line merge)
            let r2 = m2.merge_l("w", "", true).await.unwrap();
            rep.ok(r2.applied, || {
                format!("mode + text edits must merge: {:?}", r2.conflicts)
            });
            let (am, amm) = (
                m2.getattr("/m.txt").await.unwrap(),
                m2.getattr("/mm.txt").await.unwrap(),
            );
            rep.ok(am.mode & 0o7777 == 0o600 && amm.mode & 0o7777 == 0o600, || {
                format!("mode lost: {:o} {:o}", am.mode & 0o7777, amm.mode & 0o7777)
            });
            let mut exp = base.clone();
            exp[2] = "ours\n".into();
            exp[20] = "theirs\n".into();
            rep.ok(
                m2.cat("/m.txt").await.unwrap() == txt(&t) && m2.cat("/mm.txt").await.unwrap() == txt(&exp),
                || "content of the mode cases differs".into(),
            );
        });
        // S7: paging: 300 text files modified on both sides merge in one request (32 inodes per plan step); EOF newline case
        scen!("paging", rep, vol, {
            let base = lines_of("line", 20);
            let mut basef: Vec<(String, Vec<u8>)> = vec![];
            for k in 0..300 {
                basef.push((format!("/d{}/f{k}.txt", k % 10), txt(&base)));
            }
            let bref: Vec<(&str, Vec<u8>)> = basef.iter().map(|(p, d)| (p.as_str(), d.clone())).collect();
            let mut m = Scen::setup(&vol, &c, &bref).await;
            let mut w = m.with("w");
            for (k, (p, _)) in basef.iter().enumerate() {
                let mut o = base.clone();
                o[1] = format!("ours {k}\n");
                let mut t = base.clone();
                t[15] = format!("theirs {k}\n");
                m.put(p, &txt(&o)).await.unwrap();
                w.put(p, &txt(&t)).await.unwrap();
            }
            let r = m.merge_l("w", "", true).await.unwrap();
            rep.ok(r.applied && r.lines_merged == 300, || {
                format!(
                    "300 files: applied={} lines_merged={} conflicts={}",
                    r.applied, r.lines_merged, r.conflicts_total
                )
            });
            let mut bad = 0;
            for (k, (p, _)) in basef.iter().enumerate() {
                let mut e = base.clone();
                e[1] = format!("ours {k}\n");
                e[15] = format!("theirs {k}\n");
                if m.cat(p).await.unwrap() != txt(&e) {
                    bad += 1;
                }
            }
            rep.ok(bad == 0, || {
                format!("{bad} of 300 merged files differ from the reference")
            });
            let v2 = format!("{vol}-eof");
            let mut m2 = Scen::setup(&v2, &c, &[("/n", b"a\nb\nc".to_vec())]).await;
            let mut w2 = m2.with("w");
            m2.put("/n", b"a\nb\nc\n").await.unwrap();
            w2.put("/n", b"A\nb\nc").await.unwrap();
            let r2 = m2.merge_l("w", "", true).await.unwrap();
            rep.ok(r2.applied && m2.cat("/n").await.unwrap() == b"A\nb\nc\n", || {
                format!("EOF newline merge: applied={} {:?}", r2.applied, r2.conflicts)
            });
        });
        // S8: random cases (clean batch, all-or-nothing batch), each case a file; expectations from the edit scripts and from git merge-file
        scen!("random", rep, vol, {
            let mut cases: Vec<(String, Vec<String>, Vec<String>, Vec<String>, bool)> = vec![]; // (path, base, ours, theirs, expect_clean)
            for k in 0..ncases {
                let n = 10 + rng.below(40);
                let base: Vec<String> = (0..n).map(|q| format!("line {q}\n")).collect();
                let (mut o, mut t) = (base.clone(), base.clone());
                let overlap = rng.below(4) == 0;
                let s1 = 1 + rng.below(n / 3);
                let s2 = if overlap { s1 } else { s1 + 3 + rng.below(n / 3) };
                o[s1] = format!("ours {k}\n");
                t[s2.min(n - 1)] = format!("theirs {k}\n");
                cases.push((format!("/r{k}.txt"), base, o, t, !overlap));
            }
            // batch 1: only the clean ones
            let clean: Vec<_> = cases.iter().filter(|c| c.4).collect();
            let bref: Vec<(&str, Vec<u8>)> = clean.iter().map(|c| (c.0.as_str(), txt(&c.1))).collect();
            let mut m = Scen::setup(&vol, &c, &bref).await;
            let mut w = m.with("w");
            for c in &clean {
                m.put(&c.0, &txt(&c.2)).await.unwrap();
                w.put(&c.0, &txt(&c.3)).await.unwrap();
            }
            let r = m.merge_l("w", "", true).await.unwrap();
            rep.ok(r.applied, || format!("random clean batch refused: {:?}", r.conflicts));
            let mut bad = 0;
            for c in &clean {
                let g = git_merge(&txt(&c.1), &txt(&c.2), &txt(&c.3));
                let got = m.cat(&c.0).await.unwrap();
                let mut e = c.1.clone();
                let (i1, i2) = (
                    c.2.iter().position(|l| l.starts_with("ours")).unwrap(),
                    c.3.iter().position(|l| l.starts_with("theirs")).unwrap(),
                );
                e[i1] = c.2[i1].clone();
                e[i2] = c.3[i2].clone();
                if got != txt(&e) || g.is_some_and(|(code, gb)| code != 0 || gb != got) {
                    bad += 1;
                }
            }
            rep.ok(bad == 0, || {
                format!("{bad} of {} random clean merges differ from reference/git", clean.len())
            });
            // batch 2: all cases (some overlap): refused, and main byte-identical
            let v2 = format!("{vol}-mix");
            let bref2: Vec<(&str, Vec<u8>)> = cases.iter().map(|c| (c.0.as_str(), txt(&c.1))).collect();
            let mut m2 = Scen::setup(&v2, &c, &bref2).await;
            let mut w2 = m2.with("w");
            for c in &cases {
                m2.put(&c.0, &txt(&c.2)).await.unwrap();
                w2.put(&c.0, &txt(&c.3)).await.unwrap();
            }
            let before = m2.tree().await;
            let r2 = m2.merge_l("w", "", true).await.unwrap();
            let expect_conflicts = cases.iter().filter(|c| !c.4).count() as u64;
            rep.ok(
                expect_conflicts == 0 || (!r2.applied && r2.conflicts_total == expect_conflicts),
                || {
                    format!(
                        "mixed batch: expected {expect_conflicts} conflicts, got applied={} total={}",
                        r2.applied, r2.conflicts_total
                    )
                },
            );
            if expect_conflicts > 0 {
                rep.ok(m2.tree().await == before, || {
                    "ALL-OR-NOTHING violated in the mixed batch".into()
                });
            }
        });
        // S9: a WRITER on the target changes the same file (in place, same length) while a line merge runs: the merge must still apply, the final file must hold ALL three edits whatever the interleaving
        // (writer before the swap = overlap = locked redo, writer after = in place on the merged file). On the optimistic server the delays below should hit the overlap window at least once (reported).
        scen!("optimistic_writer", rep, vol, {
            let base = lines_of("line", 30);
            let mut fallbacks = 0;
            let mut optimistic_ok = 0;
            let mut total = 0;
            for delay in [0u64, 20, 40, 70, 100, 150, 220, 320, 450, 650] {
                let v = format!("{vol}-d{delay}");
                let mut files: Vec<(String, Vec<u8>)> = vec![("/d0/f0.txt".to_string(), txt(&base))];
                for k in 1..120 {
                    files.push((format!("/d{}/f{k}.txt", k % 10), txt(&base)));
                }
                let bref: Vec<(&str, Vec<u8>)> = files.iter().map(|(p, d)| (p.as_str(), d.clone())).collect();
                let mut m = Scen::setup(&v, &c, &bref).await;
                let mut w = m.with("w");
                for (k, (p, _)) in files.iter().enumerate() {
                    let mut o = base.clone();
                    o[2] = "OURS 2\n".into();
                    let mut t = base.clone();
                    t[25] = format!("THEIRS {k}\n");
                    m.put(p, &txt(&o)).await.unwrap();
                    w.put(p, &txt(&t)).await.unwrap();
                }
                // in-place edit of line 15 ("line 15\n", 8 bytes at offset 10*7 + 5*8 = 110) of /d0/f0.txt on the target while the merge runs
                let mut mw = m.clone();
                let writer = tokio::spawn(async move {
                    tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
                    mw.write_at("/d0/f0.txt", 110, b"LINE 15\n", false).await
                });
                let r = m.merge_l("w", "", true).await;
                let wres = writer.await.unwrap();
                total += 1;
                match r {
                    Ok(r) => {
                        rep.ok(r.applied, || format!("delay {delay}: merge refused: {:?}", r.conflicts));
                        if r.locked_fallback {
                            fallbacks += 1;
                        }
                        if r.optimistic {
                            optimistic_ok += 1;
                        }
                        rep.ok(r.lines_merged >= 119, || format!("delay {delay}: lines_merged {} (the writer's file may be merged by the redo, the others must be)", r.lines_merged));
                    }
                    Err(e) => rep.ok(false, || format!("delay {delay}: merge error {e}")),
                }
                rep.ok(wres.is_ok(), || format!("delay {delay}: the writer failed: {wres:?}"));
                let mut exp = base.clone();
                exp[2] = "OURS 2\n".into();
                exp[15] = "LINE 15\n".into();
                exp[25] = "THEIRS 0\n".into();
                let got = m.cat("/d0/f0.txt").await.unwrap();
                rep.ok(got == txt(&exp), || {
                    format!(
                        "delay {delay}: /d0/f0.txt lost an edit\nwant {:?}\ngot  {:?}",
                        String::from_utf8_lossy(&txt(&exp)),
                        String::from_utf8_lossy(&got)
                    )
                });
                let mut bad = 0;
                for (k, (p, _)) in files.iter().enumerate().skip(1) {
                    let mut e = base.clone();
                    e[2] = "OURS 2\n".into();
                    e[25] = format!("THEIRS {k}\n");
                    if m.cat(p).await.unwrap() != txt(&e) {
                        bad += 1;
                    }
                }
                rep.ok(bad == 0, || format!("delay {delay}: {bad} other files differ"));
            }
            println!(
                "INFO {sname} optimistic_writer: {total} delays, {optimistic_ok} applied optimistically, {fallbacks} redone locked (overlap hit)"
            );
        });
        // S10: merge latency, flag on vs off (small changelog 30 lines, 100 lines, 5000 lines), 5 rounds each: server-reported elapsed_ms and client wall.
        // on = both sides edit the file (flag on: merged); off = the same scenario (flag off: refused as a conflict, the time to refuse); control = only theirs edits (copy path), on and off.
        scen!("latency", rep, vol, {
            fn p50(v: &mut [u128]) -> u128 {
                v.sort_unstable();
                v[v.len() / 2]
            }
            for (label, n) in [("changelog30", 30usize), ("file100", 100), ("file5000", 5000)] {
                let (mut on_e, mut off_e, mut c_on_e, mut c_off_e) = (vec![], vec![], vec![], vec![]);
                let (mut on_w, mut off_w) = (vec![], vec![]);
                for round in 0..5 {
                    let v = format!("{vol}-{label}-r{round}");
                    let base = lines_of("line", n);
                    let mid = n / 2;
                    let mut m = Scen::setup(&v, &c, &[("/f.txt", txt(&base))]).await;
                    for b in ["t-on", "w-on", "t-off", "w-off", "t-c1", "w-c1", "t-c2", "w-c2"] {
                        m.fork("main", b).await.unwrap();
                    }
                    let edit = |k: usize, v: &str| -> Vec<u8> {
                        let mut l = base.clone();
                        l[k] = format!("{v}\n");
                        txt(&l)
                    };
                    for (t, w) in [("t-on", "w-on"), ("t-off", "w-off")] {
                        m.with(t).put("/f.txt", &edit(1, "ours")).await.unwrap();
                        m.with(w).put("/f.txt", &edit(mid, "theirs")).await.unwrap();
                    }
                    for w in ["w-c1", "w-c2"] {
                        m.with(w).put("/f.txt", &edit(mid, "theirs")).await.unwrap();
                    }
                    for (src, dst, lines, e, wall) in [
                        ("w-on", "t-on", true, &mut on_e, Some(&mut on_w)),
                        ("w-off", "t-off", false, &mut off_e, Some(&mut off_w)),
                        ("w-c1", "t-c1", true, &mut c_on_e, None),
                        ("w-c2", "t-c2", false, &mut c_off_e, None),
                    ] {
                        let t0 = std::time::Instant::now();
                        let r = m.merge_l(src, dst, lines).await.unwrap();
                        e.push(u128::from(r.elapsed_ms));
                        if let Some(w) = wall {
                            w.push(t0.elapsed().as_millis());
                        }
                        if dst == "t-on" {
                            rep.ok(r.applied && r.lines_merged == 1, || {
                                format!("{label}: line merge not applied: {:?}", r.conflicts)
                            });
                        }
                        if dst == "t-off" {
                            rep.ok(
                                !r.applied && r.conflicts.len() == 1 && r.conflicts[0].reason == "both modified",
                                || {
                                    format!(
                                        "{label}: flag off must refuse as a whole-file conflict: {:?}",
                                        r.conflicts
                                    )
                                },
                            );
                        }
                        if dst.starts_with("t-c") {
                            rep.ok(r.applied && r.lines_merged == 0, || {
                                format!(
                                    "{label}: control merge: applied={} lines_merged={}",
                                    r.applied, r.lines_merged
                                )
                            });
                        }
                    }
                }
                println!(
                    "LAT {sname} {label:11} server elapsed_ms p50 (max): line-merge ON {} ({}), same scenario OFF (refusal) {} ({}), control theirs-only ON {} ({}) / OFF {} ({}); client wall p50 ON {} OFF {}",
                    p50(&mut on_e),
                    on_e.iter().max().unwrap(),
                    p50(&mut off_e),
                    off_e.iter().max().unwrap(),
                    p50(&mut c_on_e),
                    c_on_e.iter().max().unwrap(),
                    p50(&mut c_off_e),
                    c_off_e.iter().max().unwrap(),
                    p50(&mut on_w),
                    p50(&mut off_w)
                );
            }
        });
        // S11: union rule (lines_mode 2): the CHANGELOG / __init__ / README append cases. Plain --lines (mode 1) still conflicts, flag off keeps the whole-file reason, union keeps both insertions ours-then-theirs,
        // a file with another overlap still refuses the whole merge (ALL-OR-NOTHING), and the result equals `git merge-file --union` where git's union is faithful.
        scen!("union", rep, vol, {
            let cl = b"# Changelog\n\n- one\n".to_vec();
            let cl_o = b"# Changelog\n\n- one\n- ours two\n".to_vec();
            let cl_t = b"# Changelog\n\n- one\n- theirs two\n- theirs three\n".to_vec();
            let init = b"from .core import Core\n__all__ = [\n    \"Core\",\n]\n".to_vec();
            let init_o =
                b"from .core import Core\nfrom .a import A\n__all__ = [\n    \"Core\",\n    \"A\",\n]\n".to_vec();
            let init_t =
                b"from .core import Core\nfrom .b import B\n__all__ = [\n    \"Core\",\n    \"B\",\n]\n".to_vec();
            let readme = txt(&lines_of("para", 12));
            let (mut ro, mut rt) = (lines_of("para", 12), lines_of("para", 12));
            ro.insert(12, "- module a\n".into());
            rt.insert(12, "- module b\n".into());
            let files = [
                ("/CHANGELOG.md", &cl, &cl_o, &cl_t),
                ("/pkg/__init__.py", &init, &init_o, &init_t),
            ];
            // mode 1 (plain): refused; flag off: the whole-file reason
            for (mode, expect) in [(1u32, "both modified lines"), (0u32, "both modified")] {
                let v = format!("{vol}-m{mode}");
                let mut m = Scen::setup(&v, &c, &[("/CHANGELOG.md", cl.clone())]).await;
                let mut w = m.with("w");
                m.put("/CHANGELOG.md", &cl_o).await.unwrap();
                w.put("/CHANGELOG.md", &cl_t).await.unwrap();
                let before = m.tree().await;
                let r = if mode == 0 {
                    m.merge_l("w", "", false).await
                } else {
                    m.merge_m("w", "", mode).await
                }
                .unwrap();
                rep.ok(
                    !r.applied && r.conflicts.len() == 1 && r.conflicts[0].reason.starts_with(expect),
                    || {
                        format!(
                            "mode {mode}: want conflict {expect:?}, got applied={} {:?}",
                            r.applied, r.conflicts
                        )
                    },
                );
                rep.ok(m.tree().await == before, || {
                    format!("mode {mode}: main changed by a refused merge")
                });
            }
            // mode 2: changelog + __init__ + README all merge in ONE request, ours first
            let v = format!("{vol}-m2");
            let mut m = Scen::setup(
                &v,
                &c,
                &[
                    ("/CHANGELOG.md", cl.clone()),
                    ("/pkg/__init__.py", init.clone()),
                    ("/README.md", readme.clone()),
                ],
            )
            .await;
            let mut w = m.with("w");
            for (p, _, o, t) in files {
                m.put(p, o).await.unwrap();
                w.put(p, t).await.unwrap();
            }
            m.put("/README.md", &txt(&ro)).await.unwrap();
            w.put("/README.md", &txt(&rt)).await.unwrap();
            let r = m.merge_m("w", "", 2).await.unwrap();
            rep.ok(r.applied && r.lines_merged == 3 && r.lines_union >= 2, || {
                format!(
                    "union merge: applied={} lines_merged={} lines_union={} {:?}",
                    r.applied, r.lines_merged, r.lines_union, r.conflicts
                )
            });
            let want_cl = b"# Changelog\n\n- one\n- ours two\n- theirs two\n- theirs three\n".to_vec();
            let got_cl = m.cat("/CHANGELOG.md").await.unwrap();
            rep.ok(got_cl == want_cl, || {
                format!("changelog: {:?}", String::from_utf8_lossy(&got_cl))
            });
            if let Some((code, g)) = git_union(&cl, &cl_o, &cl_t) {
                rep.ok(code >= 0 && g == want_cl, || {
                    format!(
                        "git --union disagrees on the changelog: {:?}",
                        String::from_utf8_lossy(&g)
                    )
                });
            }
            let init_want = b"from .core import Core\nfrom .a import A\nfrom .b import B\n__all__ = [\n    \"Core\",\n    \"A\",\n    \"B\",\n]\n".to_vec();
            let got_init = m.cat("/pkg/__init__.py").await.unwrap();
            rep.ok(got_init == init_want, || {
                format!("__init__: {:?}", String::from_utf8_lossy(&got_init))
            });
            let mut rexp = lines_of("para", 12);
            rexp.push("- module a\n".into());
            rexp.push("- module b\n".into());
            rep.ok(m.cat("/README.md").await.unwrap() == txt(&rexp), || {
                "README module list".into()
            });
            // idempotence: merging the same source again changes nothing (up to date); a fresh fork from main merges to the same text
            let before = m.tree().await;
            let r2 = m.merge_m("w", "", 2).await.unwrap();
            rep.ok(r2.applied && m.tree().await == before, || {
                format!(
                    "re-merge changed main or failed: applied={} {:?}",
                    r2.applied, r2.conflicts
                )
            });
            // ALL-OR-NOTHING: a union-able file next to a same-line conflict refuses the whole merge
            let v = format!("{vol}-aon");
            let base = lines_of("line", 20);
            let (mut bo, mut bt) = (base.clone(), base.clone());
            bo[5] = "ours\n".into();
            bt[5] = "theirs\n".into();
            let mut m = Scen::setup(&v, &c, &[("/CHANGELOG.md", cl.clone()), ("/x.txt", txt(&base))]).await;
            let mut w = m.with("w");
            m.put("/CHANGELOG.md", &cl_o).await.unwrap();
            w.put("/CHANGELOG.md", &cl_t).await.unwrap();
            m.put("/x.txt", &txt(&bo)).await.unwrap();
            w.put("/x.txt", &txt(&bt)).await.unwrap();
            let before = m.tree().await;
            let r3 = m.merge_m("w", "", 2).await.unwrap();
            rep.ok(
                !r3.applied && r3.conflicts.len() == 1 && r3.conflicts[0].reason.starts_with("both modified lines"),
                || format!("union + a real conflict: {:?}", r3.conflicts),
            );
            rep.ok(m.tree().await == before, || {
                "ALL-OR-NOTHING violated by the union merge".into()
            });
            // an insertion next to a replaced line is not a pure same-point insertion: still a conflict in mode 2
            let v = format!("{vol}-touch");
            let b3 = lines_of("l", 10);
            let (mut o3, mut t3) = (b3.clone(), b3.clone());
            o3.insert(5, "new\n".into());
            t3[5] = "replaced\n".into();
            let mut m = Scen::setup(&v, &c, &[("/f", txt(&b3))]).await;
            let mut w = m.with("w");
            m.put("/f", &txt(&o3)).await.unwrap();
            w.put("/f", &txt(&t3)).await.unwrap();
            let r4 = m.merge_m("w", "", 2).await.unwrap();
            rep.ok(!r4.applied, || {
                "an insertion touching a replaced line must conflict even with union".into()
            });
            trees
                .entry("union".into())
                .or_default()
                .push((sname.to_string(), m.tree().await));
        });
        // S12: RENAME-OVER (a file saved by writing a new file and renaming it over the old one). With the flag the three contents merge line by line into the TARGET's inode at the path
        // (ours' new file, or the old file ours edited in place; theirs' new mode lands when ours kept the base mode); overlaps and binary files are refused with the line merge's reasons;
        // flag off: the plain conflicts (`delete vs modify` / `both changed`). The same bytes on both sides resolve with and without the flag. Hard links, symlinks, type changes: unchanged.
        scen!("rename_over", rep, vol, {
            let base = lines_of("line", 30);
            let bl = txt(&base).len() as u64;
            let ed = |k: usize, s: &str| -> Vec<String> {
                let mut l = lines_of("line", 30);
                l[k] = format!("{s}\n");
                l
            };
            let plus = |mut l: Vec<String>, s: &str| -> Vec<u8> {
                l.push(format!("{s}\n"));
                txt(&l)
            };
            for flag in [true, false] {
                let v = format!("{vol}-{}", if flag { "on" } else { "off" });
                let mut m = Scen::setup(
                    &v,
                    &c,
                    &[
                        ("/a.txt", txt(&base)),
                        ("/b.txt", txt(&base)),
                        ("/src/c.rs", txt(&base)),
                    ],
                )
                .await;
                let mut w = m.with("w");
                let b_ino = m.resolve("/b.txt").await.unwrap();
                let a_ino = m.replace("/a.txt", &txt(&ed(3, "ours 3")), None).await.unwrap(); // a: ours replaces, theirs appends in place
                w.write_at("/a.txt", bl, b"theirs tail\n", false).await.unwrap();
                m.write_at("/b.txt", bl, b"ours tail\n", false).await.unwrap(); // b: ours appends in place, theirs replaces with mode 755
                w.replace("/b.txt", &txt(&ed(20, "theirs 20")), Some(0o755))
                    .await
                    .unwrap();
                let c_ino = m.replace("/src/c.rs", &txt(&ed(5, "ours 5")), None).await.unwrap(); // c: both replace
                w.replace("/src/c.rs", &txt(&ed(25, "theirs 25")), None).await.unwrap();
                let before = m.tree().await;
                let r = m.merge_l("w", "", flag).await.unwrap();
                if flag {
                    rep.ok(r.applied && r.lines_merged == 3, || {
                        format!(
                            "rename-over with the flag: applied={} lines_merged={} {:?}",
                            r.applied, r.lines_merged, r.conflicts
                        )
                    });
                    let (wa, wb) = (
                        plus(ed(3, "ours 3"), "theirs tail"),
                        plus(ed(20, "theirs 20"), "ours tail"),
                    );
                    let mut wc = ed(5, "ours 5");
                    wc[25] = "theirs 25\n".into();
                    for (p, want) in [("/a.txt", &wa), ("/b.txt", &wb), ("/src/c.rs", &txt(&wc))] {
                        let got = m.cat(p).await.unwrap();
                        rep.ok(&got == want, || {
                            format!(
                                "{p}: merged content differs\nwant {:?}\ngot  {:?}",
                                String::from_utf8_lossy(want),
                                String::from_utf8_lossy(&got)
                            )
                        });
                    }
                    if let Some((code, g)) = git_merge(&txt(&base), &txt(&ed(5, "ours 5")), &txt(&ed(25, "theirs 25")))
                    {
                        rep.ok(code == 0 && g == txt(&wc), || {
                            format!("git merge-file disagrees on /src/c.rs (exit {code})")
                        });
                    }
                    let inos = (
                        m.resolve("/a.txt").await.unwrap(),
                        m.resolve("/b.txt").await.unwrap(),
                        m.resolve("/src/c.rs").await.unwrap(),
                    );
                    rep.ok(inos == (a_ino, b_ino, c_ino), || {
                        format!(
                            "the merged files must keep the target's inodes: got {inos:?}, want {:?}",
                            (a_ino, b_ino, c_ino)
                        )
                    });
                    let (ma, mb) = (m.getattr("/a.txt").await.unwrap(), m.getattr("/b.txt").await.unwrap());
                    rep.ok(
                        ma.mode & 0o7777 == 0o644 && mb.mode & 0o7777 == 0o755 && ma.nlink == 1 && mb.nlink == 1,
                        || {
                            format!(
                                "modes/nlink after the merge: a {:o}/{} b {:o}/{}",
                                ma.mode & 0o7777,
                                ma.nlink,
                                mb.mode & 0o7777,
                                mb.nlink
                            )
                        },
                    );
                    let after = m.tree().await;
                    rep.ok(before.keys().eq(after.keys()), || {
                        format!("tree paths changed: {:?}", after.keys().collect::<Vec<_>>())
                    });
                    trees
                        .entry("rename_over".into())
                        .or_default()
                        .push((sname.to_string(), after));
                } else {
                    let mut got: Vec<(String, String)> =
                        r.conflicts.iter().map(|c| (c.path.clone(), c.reason.clone())).collect();
                    got.sort();
                    let want: Vec<(String, String)> = [
                        ("/a.txt", "delete vs modify"),
                        ("/b.txt", "delete vs modify"),
                        ("/src/c.rs", "both changed"),
                    ]
                    .iter()
                    .map(|(p, r)| (p.to_string(), r.to_string()))
                    .collect();
                    rep.ok(!r.applied && r.lines_merged == 0 && got == want, || {
                        format!("flag off must keep the plain conflicts: applied={} {got:?}", r.applied)
                    });
                    rep.ok(m.tree().await == before, || {
                        "flag off: main changed by a refused merge".into()
                    });
                }
            }
            // refusals: overlapping edits (both replaced; ours in place + theirs replaced) and a binary file, with the line merge's reasons; ALL-OR-NOTHING
            {
                let v = format!("{vol}-refuse");
                let mut m = Scen::setup(
                    &v,
                    &c,
                    &[
                        ("/d.txt", txt(&base)),
                        ("/e.txt", txt(&base)),
                        ("/f.bin", b"a\0\nb\nc\n".to_vec()),
                    ],
                )
                .await;
                let mut w = m.with("w");
                m.replace("/d.txt", &txt(&ed(10, "ours 10")), None).await.unwrap();
                w.replace("/d.txt", &txt(&ed(10, "theirs 10")), None).await.unwrap();
                m.write_at("/e.txt", 70, b"LINE 10\n", false).await.unwrap();
                w.replace("/e.txt", &txt(&ed(10, "theirs 10")), None).await.unwrap(); // line 11 in place (same length)
                m.replace("/f.bin", b"a\0\nB\nc\n", None).await.unwrap();
                w.replace("/f.bin", b"a\0\nb\nC\n", None).await.unwrap();
                let before = m.tree().await;
                let r = m.merge_l("w", "", true).await.unwrap();
                let mut got: Vec<(String, String)> =
                    r.conflicts.iter().map(|c| (c.path.clone(), c.reason.clone())).collect();
                got.sort();
                let want: Vec<(String, String)> = [
                    ("/d.txt", "both modified lines: base 11 / ours 11 / theirs 11"),
                    ("/e.txt", "both modified lines: base 11 / ours 11 / theirs 11"),
                    ("/f.bin", "both modified (not merged as text: contains NUL (binary))"),
                ]
                .iter()
                .map(|(p, r)| (p.to_string(), r.to_string()))
                .collect();
                rep.ok(!r.applied && got == want, || {
                    format!("rename-over refusals: applied={} {got:?}", r.applied)
                });
                rep.ok(m.tree().await == before, || {
                    "rename-over refusal: main changed (ALL-OR-NOTHING violated)".into()
                });
            }
            // the same bytes on both sides after rename-over: resolved with and without the flag, the target's inode stays
            for flag in [false, true] {
                let v = format!("{vol}-same{}", u8::from(flag));
                let mut m = Scen::setup(&v, &c, &[("/g.txt", txt(&base))]).await;
                let mut w = m.with("w");
                let mine = m.replace("/g.txt", &txt(&ed(7, "same 7")), None).await.unwrap();
                w.replace("/g.txt", &txt(&ed(7, "same 7")), None).await.unwrap();
                let r = m.merge_l("w", "", flag).await.unwrap();
                rep.ok(r.applied && r.lines_merged == 0 && r.conflicts.is_empty(), || {
                    format!(
                        "identical rename-over (flag {flag}): applied={} {:?}",
                        r.applied, r.conflicts
                    )
                });
                rep.ok(
                    m.cat("/g.txt").await.unwrap() == txt(&ed(7, "same 7"))
                        && m.resolve("/g.txt").await.unwrap() == mine,
                    || format!("identical rename-over (flag {flag}): content or inode changed"),
                );
            }
            // not the plain shape, the conflicts stay as without the flag: a hard-linked file replaced on both sides, a symlink renamed over the file (vs a new file / vs an in-place edit)
            {
                let v = format!("{vol}-shape");
                let mut m = B {
                    c: c.c.clone(),
                    token: c.token.clone(),
                    vol: v.clone(),
                    sess: String::new(),
                };
                for p in ["/h.txt", "/s.txt", "/u.txt"] {
                    m.put(p, &txt(&base)).await.unwrap();
                }
                m.ln("/h.txt", "/h2.txt").await.unwrap();
                m.commit("main").await.unwrap();
                m.fork("main", "w").await.unwrap();
                let mut w = m.with("w");
                m.replace("/h.txt", &txt(&ed(1, "ours 1")), None).await.unwrap();
                w.replace("/h.txt", &txt(&ed(15, "theirs 15")), None).await.unwrap();
                for p in ["/s.txt", "/u.txt"] {
                    m.symlink("/lnk.tmp", "elsewhere").await.unwrap();
                    m.mv("/lnk.tmp", p).await.unwrap();
                }
                w.replace("/s.txt", &txt(&ed(15, "theirs 15")), None).await.unwrap();
                w.write_at("/u.txt", bl, b"theirs tail\n", false).await.unwrap();
                let before = m.tree().await;
                let r = m.merge_l("w", "", true).await.unwrap();
                let got: Vec<(String, String)> =
                    r.conflicts.iter().map(|c| (c.path.clone(), c.reason.clone())).collect();
                let has = |p: &str, why: &str| got.iter().any(|c| c.0 == p && c.1 == why);
                rep.ok(
                    !r.applied
                        && r.lines_merged == 0
                        && has("/h.txt", "both changed")
                        && has("/s.txt", "both changed")
                        && has("/u.txt", "delete vs modify"),
                    || format!("hard link / symlink shapes: applied={} {got:?}", r.applied),
                );
                rep.ok(m.tree().await == before, || {
                    "hard link / symlink shapes: main changed by a refused merge".into()
                });
            }
        });
    }
    // A vs B: the same scenario must leave the same tree (locked vs optimistic)
    for (k, v) in &trees {
        if v.len() == 2 {
            reports.push(Report {
                name: format!("{k}:A==B"),
                fails: if v[0].1 == v[1].1 {
                    vec![]
                } else {
                    vec!["locked and optimistic final trees differ".into()]
                },
            });
        }
    }
    let mut failed = 0;
    for r in &reports {
        if r.fails.is_empty() {
            println!("PASS {}", r.name);
        } else {
            failed += 1;
            println!("FAIL {}", r.name);
            for f in &r.fails {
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
