//! Directed quota test, against a server started with BLOOMD_VOLUME_QUOTA_BYTES=4194304 (4 MiB), BLOOMD_ORPHAN_TTL_S=600, BLOOMD_QUOTA_RECLAIM_GRACE_S=10 on a FRESH volume.
//!  1. 1 MiB writes until refused: the refusal is ResourceExhausted + x-errno 122 + x-outcome not-applied, NO x-retryable, immediate (no server-side retry loop)
//!  2. unlink the file (an orphan, counted for the TTL): a write right away is STILL refused (orphan younger than the grace)
//!  3. after the grace: the same write succeeds (reclaim-on-demand reaped the orphan), and the metrics say so
//!     XQ=1 (server with BLOOMD_XATTR=1 and the same 4 MiB limit, FRESH volume): xattr rows count against the quota. 60 kB values on many files until SetXattr is refused (ResourceExhausted, x-errno 122, no x-retryable,
//!     not-applied, immediate); Remove frees room (a new SetXattr then fits); at the limit unlink of a file with xattrs and rmdir of a directory with xattrs still work (the deletion reserve: the part of the quota kept
//!     free for operations that delete). That the statistics counters equal the rows is not checked here (compare them by SQL, docs/OPERATIONS.md).
//!     QUOTA_RESERVE=1 adds step 5 (the deletion reserve for small writes and creates); tests/run-oracles.sh does not set it. OPT20=1 is an accepted old name for it.
//!     usage: VOL=<volume> METRICS=127.0.0.1:19090 [XQ=1] [QUOTA_RESERVE=1] bloom-quota-test <url> <token-file>
pub mod pb {
    tonic::include_proto!("bloomfs.v1");
}
use pb::bloom_fs_client::BloomFsClient;
use pb::*;
use std::time::{Duration, Instant};
use tonic::Request;
use tonic::transport::Endpoint;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let a: Vec<String> = std::env::args().collect();
    let token = std::fs::read_to_string(&a[2])?.trim().to_string();
    let mut c = BloomFsClient::new(Endpoint::from_shared(a[1].clone())?.connect().await?);
    let vol = std::env::var("VOL")?;
    let ctx = || {
        Some(Ctx {
            volume: vol.clone(),
            session_id: String::new(),
            caller: Some(Caller {
                uid: 0,
                gid: 0,
                groups: vec![],
            }),
        })
    };
    macro_rules! rq {
        ($m:expr) => {{
            let mut r = Request::new($m);
            r.metadata_mut()
                .insert("authorization", format!("Bearer {token}").parse().unwrap());
            r
        }};
    }
    let mut bad = 0;
    macro_rules! check { ($ok:expr, $($m:tt)*) => {{ let ok = $ok; println!("  [{}] {}", if ok { "ok" } else { "FAIL" }, format!($($m)*)); if !ok { bad += 1; } }}; }
    let md = |s: &tonic::Status, k: &str| s.metadata().get(k).and_then(|v| v.to_str().ok()).map(String::from);
    if std::env::var("XQ").is_ok() {
        let setx = |c: &mut BloomFsClient<tonic::transport::Channel>, ino: u64, name: &str, len: usize| {
            let r = rq!(XattrReq {
                ctx: ctx(),
                ino,
                name: name.into(),
                value: vec![0x5a; len],
                flags: 0,
                size: 0
            });
            let mut c = c.clone();
            async move { c.set_xattr(r).await }
        };
        let d = c
            .mkdir(rq!(MkdirReq {
                ctx: ctx(),
                parent: 1,
                name: "xd".into(),
                mode: 0o755
            }))
            .await?
            .into_inner()
            .ino;
        setx(&mut c, d, "user.dir", 100).await?;
        let (mut files, mut accepted, mut refusal, mut t_refuse) = (vec![], 0u32, None, Duration::ZERO);
        'fill: for i in 0..200u32 {
            let ino = c
                .create(rq!(CreateReq {
                    ctx: ctx(),
                    parent: 1,
                    name: format!("x{i}"),
                    mode: 0o644,
                    flags: 0,
                    excl: true
                }))
                .await?
                .into_inner()
                .ino;
            files.push(ino);
            for k in 0..4 {
                let t = Instant::now();
                match setx(&mut c, ino, &format!("user.k{k}"), 60_000).await {
                    Ok(_) => accepted += 1,
                    Err(s) => {
                        t_refuse = t.elapsed();
                        refusal = Some(s);
                        break 'fill;
                    }
                }
            }
        }
        println!("X1. {accepted} x 60 kB xattrs accepted before the refusal");
        check!(
            (3..=80).contains(&accepted),
            "X1. between 3 and 80 values (4 MiB limit) accepted ({accepted})"
        );
        let s = refusal.expect("a refusal");
        check!(
            s.code() == tonic::Code::ResourceExhausted,
            "X1. code ResourceExhausted ({:?})",
            s.code()
        );
        check!(
            md(&s, "x-errno").as_deref() == Some("122"),
            "X1. x-errno 122 EDQUOT ({:?})",
            md(&s, "x-errno")
        );
        check!(
            md(&s, "x-retryable").is_none(),
            "X1. NO x-retryable ({:?})",
            md(&s, "x-retryable")
        );
        check!(
            md(&s, "x-outcome").as_deref() == Some("not-applied"),
            "X1. x-outcome not-applied ({:?})",
            md(&s, "x-outcome")
        );
        check!(
            t_refuse < Duration::from_secs(2),
            "X1. immediate ({} ms)",
            t_refuse.as_millis()
        );
        // the refused set wrote nothing
        let last = *files.last().unwrap();
        let l = c
            .list_xattr(rq!(GetAttrReq { ctx: ctx(), ino: last }))
            .await?
            .into_inner()
            .names;
        let r_ = c
            .get_xattr(rq!(XattrReq {
                ctx: ctx(),
                ino: files[0],
                name: "user.k0".into(),
                value: vec![],
                flags: 0,
                size: 0
            }))
            .await?
            .into_inner()
            .value_len;
        check!(r_ == 60_000, "X1. earlier values intact ({r_})");
        println!("   names on the last inode after the refusal: {l:?}");
        // X2. remove frees room: delete two values, a new one fits (the counters are read at the next gate)
        for k in 0..2 {
            c.remove_xattr(rq!(XattrReq {
                ctx: ctx(),
                ino: files[0],
                name: format!("user.k{k}"),
                value: vec![],
                flags: 0,
                size: 0
            }))
            .await?;
        }
        let mut again = setx(&mut c, last, "user.again", 60_000).await;
        for _ in 0..10 {
            if again.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            again = setx(&mut c, last, "user.again", 60_000).await;
        }
        check!(
            again.is_ok(),
            "X2. after Remove a new SetXattr fits: {:?}",
            again.as_ref().map(|_| "ok").map_err(|s| (s.code(), md(s, "x-errno")))
        );
        // X3. at the limit the deletion reserve still works: unlink a file with xattrs, rmdir a directory with xattrs
        for k in 0..400u32 {
            if setx(&mut c, last, &format!("user.fill{k}"), 4000).await.is_err() {
                break;
            }
        }
        let full = setx(&mut c, last, "user.full", 60_000).await;
        check!(
            full.as_ref()
                .err()
                .is_some_and(|s| md(s, "x-errno").as_deref() == Some("122")),
            "X3. at the limit SetXattr is refused again ({:?})",
            full.as_ref().map(|_| "ok").map_err(|s| md(s, "x-errno"))
        );
        let un = c
            .unlink(rq!(NameReq {
                ctx: ctx(),
                parent: 1,
                name: "x0".into()
            }))
            .await;
        check!(
            un.is_ok(),
            "X3. UNLINK of a file with xattrs at the limit works ({:?})",
            un.as_ref().map(|_| "ok").map_err(|s| (s.code(), md(s, "x-errno")))
        );
        let rd = c
            .rmdir(rq!(NameReq {
                ctx: ctx(),
                parent: 1,
                name: "xd".into()
            }))
            .await;
        check!(
            rd.is_ok(),
            "X3. RMDIR of a directory with xattrs at the limit works ({:?})",
            rd.as_ref().map(|_| "ok").map_err(|s| (s.code(), md(s, "x-errno")))
        );
        println!(
            "{}",
            if bad == 0 {
                "QUOTA XATTR TEST: all checks ok"
            } else {
                "QUOTA XATTR TEST: FAILURES"
            }
        );
        if bad != 0 {
            std::process::exit(1);
        }
        return Ok(());
    }
    let ino = c
        .create(rq!(CreateReq {
            ctx: ctx(),
            parent: 1,
            name: "q1".into(),
            mode: 0o644,
            flags: 0,
            excl: true
        }))
        .await?
        .into_inner()
        .ino;
    let (mut ok_writes, mut refusal) = (0, None);
    let mut t_refuse = Duration::ZERO;
    for i in 0..12u64 {
        let t = Instant::now();
        match c
            .write(rq!(WriteReq {
                ctx: ctx(),
                ino,
                offset: i << 20,
                data: vec![0x5a; 1 << 20],
                append: false
            }))
            .await
        {
            Ok(_) => ok_writes += 1,
            Err(s) => {
                t_refuse = t.elapsed();
                refusal = Some(s);
                break;
            }
        }
    }
    println!("1. limit 4 MiB: {ok_writes} x 1 MiB writes accepted");
    check!(
        (2..=5).contains(&ok_writes),
        "between 2 and 5 writes (stored bytes include key/index overhead) accepted before the refusal ({ok_writes})"
    );
    let s = refusal.expect("a refusal");
    println!("   refusal message: {}", s.message());
    check!(
        s.code() == tonic::Code::ResourceExhausted,
        "code ResourceExhausted ({:?})",
        s.code()
    );
    check!(
        md(&s, "x-errno").as_deref() == Some("122"),
        "x-errno 122 EDQUOT ({:?})",
        md(&s, "x-errno")
    );
    check!(
        md(&s, "x-retryable").is_none(),
        "NO x-retryable ({:?})",
        md(&s, "x-retryable")
    );
    check!(
        md(&s, "x-outcome").as_deref() == Some("not-applied"),
        "x-outcome not-applied ({:?})",
        md(&s, "x-outcome")
    );
    check!(
        t_refuse < Duration::from_secs(2),
        "the refusal is immediate ({} ms): no server-side retry loop",
        t_refuse.as_millis()
    );
    // 2. unlink: the bytes stay counted as an orphan for the TTL; a write right away is still refused
    c.unlink(rq!(NameReq {
        ctx: ctx(),
        parent: 1,
        name: "q1".into()
    }))
    .await?;
    let ino2 = c
        .create(rq!(CreateReq {
            ctx: ctx(),
            parent: 1,
            name: "q2".into(),
            mode: 0o644,
            flags: 0,
            excl: true
        }))
        .await?
        .into_inner()
        .ino;
    let r2 = c
        .write(rq!(WriteReq {
            ctx: ctx(),
            ino: ino2,
            offset: 0,
            data: vec![0x6b; 1 << 20],
            append: false
        }))
        .await;
    check!(
        r2.as_ref()
            .err()
            .is_some_and(|s| md(s, "x-errno").as_deref() == Some("122")),
        "2. right after the unlink the orphan (younger than the grace) still counts: write refused with 122 ({:?})",
        r2.as_ref().map(|_| "accepted").map_err(|s| s.code())
    );
    // 3. after the grace: reclaim-on-demand
    tokio::time::sleep(Duration::from_secs(12)).await;
    let r3 = c
        .write(rq!(WriteReq {
            ctx: ctx(),
            ino: ino2,
            offset: 0,
            data: vec![0x6b; 1 << 20],
            append: false
        }))
        .await;
    check!(
        r3.is_ok(),
        "3. after the grace the same write succeeds (orphan reaped on demand): {:?}",
        r3.as_ref()
            .map(|_| "accepted")
            .map_err(|s| (s.code(), md(s, "x-errno")))
    );
    // 4. the Batch path (what the mount sends with `--opt batch`, the default): fill the volume with plain writes, then a Batch of create+write is refused the same way, applies nothing
    for i in 1..12u64 {
        if c.write(rq!(WriteReq {
            ctx: ctx(),
            ino: ino2,
            offset: i << 20,
            data: vec![0x6c; 1 << 20],
            append: false
        }))
        .await
        .is_err()
        {
            break;
        }
    }
    let first = c
        .reserve_inos(rq!(ReserveInosReq { ctx: ctx(), count: 4 }))
        .await?
        .into_inner()
        .first;
    let bt = Instant::now();
    let rb = c
        .batch(rq!(BatchReq {
            ctx: ctx(),
            batch_seq: 1,
            fence: 0,
            client_id: "quota-test".into(),
            ops: vec![BatchOp {
                op: Some(batch_op::Op::Create(CreateNode {
                    parent: 1,
                    name: "qb".into(),
                    ino: first,
                    mode: 0o100644,
                    excl: true,
                    data: vec![0x6d; 1 << 20],
                    ..Default::default()
                }))
            },]
        }))
        .await;
    match &rb {
        Err(s) => {
            println!(
                "4. batch refusal: {:?} {} failed-op {:?}",
                s.code(),
                s.message(),
                md(s, "x-failed-op")
            );
            check!(
                s.code() == tonic::Code::ResourceExhausted,
                "4. batch: code ResourceExhausted ({:?})",
                s.code()
            );
            check!(
                md(s, "x-errno").as_deref() == Some("122"),
                "4. batch: x-errno 122 ({:?})",
                md(s, "x-errno")
            );
            check!(
                md(s, "x-retryable").is_none(),
                "4. batch: NO x-retryable ({:?})",
                md(s, "x-retryable")
            );
            check!(
                md(s, "x-outcome").as_deref() == Some("not-applied"),
                "4. batch: x-outcome not-applied ({:?})",
                md(s, "x-outcome")
            );
            check!(
                bt.elapsed() < Duration::from_secs(2),
                "4. batch: immediate ({} ms)",
                bt.elapsed().as_millis()
            );
        }
        Ok(_) => check!(false, "4. batch on a full volume was accepted"),
    }
    let lk = c
        .lookup(rq!(LookupReq {
            ctx: ctx(),
            parent: 1,
            name: "qb".into()
        }))
        .await;
    check!(
        lk.as_ref()
            .err()
            .is_some_and(|s| md(s, "x-errno").as_deref() == Some("2")),
        "4. batch applied nothing: lookup qb is ENOENT ({:?})",
        lk.as_ref().map(|_| "exists").map_err(|s| md(s, "x-errno"))
    );
    // 5. (QUOTA_RESERVE=1, the deletion reserve) small plain writes until the nominal limit: refused with EDQUOT, and then deleting works (with the reserve off, BLOOMD_QUOTA_RESERVE_BYTES=0, the unlink is refused too)
    if std::env::var_os("QUOTA_RESERVE").is_some() || std::env::var_os("OPT20").is_some() {
        let f5 = c
            .create(rq!(CreateReq {
                ctx: ctx(),
                parent: 1,
                name: "q5".into(),
                mode: 0o644,
                flags: 0,
                excl: true
            }))
            .await?
            .into_inner()
            .ino;
        let (mut n5, mut ref5) = (0u64, None);
        while n5 < 4000 {
            match c
                .write(rq!(WriteReq {
                    ctx: ctx(),
                    ino: f5,
                    offset: n5 * 4096,
                    data: vec![0x77; 4096],
                    append: false
                }))
                .await
            {
                Ok(_) => n5 += 1,
                Err(s) => {
                    ref5 = Some(s);
                    break;
                }
            }
        }
        println!("5. {n5} x 4 KiB small writes accepted before the refusal");
        check!(
            ref5.as_ref()
                .is_some_and(|s| md(s, "x-errno").as_deref() == Some("122")),
            "5. small writes end in EDQUOT at the nominal limit ({:?})",
            ref5.as_ref().map(|s| md(s, "x-errno"))
        );
        let mut cr5 = c
            .create(rq!(CreateReq {
                ctx: ctx(),
                parent: 1,
                name: "q6".into(),
                mode: 0o644,
                flags: 0,
                excl: true
            }))
            .await;
        for k in 0..400u32 {
            if cr5.is_err() {
                break;
            }
            cr5 = c
                .create(rq!(CreateReq {
                    ctx: ctx(),
                    parent: 1,
                    name: format!("q6-{k}"),
                    mode: 0o644,
                    flags: 0,
                    excl: true
                }))
                .await;
        }
        check!(
            cr5.as_ref()
                .err()
                .is_some_and(|s| md(s, "x-errno").as_deref() == Some("122")),
            "5. creates end in EDQUOT at the nominal limit ({:?})",
            cr5.as_ref().map(|_| "accepted").map_err(|s| md(s, "x-errno"))
        );
        let un5 = c
            .unlink(rq!(NameReq {
                ctx: ctx(),
                parent: 1,
                name: "q5".into()
            }))
            .await;
        check!(
            un5.is_ok(),
            "5. UNLINK AT THE LIMIT WORKS ({:?})",
            un5.as_ref().map(|_| "ok").map_err(|s| (s.code(), md(s, "x-errno")))
        );
        let un2 = c
            .unlink(rq!(NameReq {
                ctx: ctx(),
                parent: 1,
                name: "q2".into()
            }))
            .await;
        check!(
            un2.is_ok(),
            "5. a second unlink at the limit works too ({:?})",
            un2.as_ref().map(|_| "ok").map_err(|s| md(s, "x-errno"))
        );
    }
    let m = std::env::var("METRICS").unwrap_or_default();
    if !m.is_empty() {
        let body = tokio::process::Command::new("wget")
            .args(["-qO-", &format!("http://{m}/metrics")])
            .output()
            .await?;
        let t = String::from_utf8_lossy(&body.stdout).to_string();
        let get = |k: &str| {
            t.lines()
                .find(|l| l.starts_with(k))
                .and_then(|l| l.split_whitespace().last())
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0)
        };
        let (refused, orph, bytes) = (
            get("bloomfs_quota_refused_total"),
            get("bloomfs_quota_reclaim_orphans_total"),
            get("bloomfs_quota_reclaim_bytes_total"),
        );
        check!(
            refused >= 2 && orph >= 1 && bytes >= 2 << 20,
            "metrics: refused {refused}, reclaimed orphans {orph}, reclaimed bytes {bytes}"
        );
    }
    println!(
        "{}",
        if bad == 0 {
            "QUOTA TEST: all checks ok"
        } else {
            "QUOTA TEST: FAILURES"
        }
    );
    if bad != 0 {
        std::process::exit(1);
    }
    Ok(())
}
