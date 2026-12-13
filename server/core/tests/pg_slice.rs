// Test code: clippy.toml's allow-unwrap-in-tests only covers #[test] fns and cfg(test) modules, not the helpers of an integration test crate.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::todo,
    clippy::unimplemented
)]
//! End-to-end check of the PostgreSQL backend: the REAL fsops functions (init_volume, create, lookup, rename, unlink, commit_block)
//! run unchanged on `PgStore` against a private PostgreSQL. Prints per-op latency (sequential, one session) and the
//! throughput of N concurrent sessions. Skipped (with a message) unless `BLOOMD_TEST_PG_URL` is set.
//!   BLOOMD_TEST_PG_URL="host=127.0.0.1 port=45433 user=bloom dbname=postgres" cargo test -p bloom-fs-core --test pg_slice --release -- --nocapture
use std::time::Instant;

use bloom_fs_core::fsops::{self, BlockCreate, BlockEntrySpec, ROOT_INO, View};
use bloom_fs_core::model::{CHUNKS_GENERATION, record_metadata};
use bloom_fs_core::pgglue::PgBlockSource;
use bloom_fs_store::{ModelGeneration, PgStore, is_retryable};

type Res<T> = Result<T, bloom_fs_core::error::BloomFsError>;

/// What every server RPC does first: resolve the branch's layer stack inside the transaction. PER_OP_VIEW=0 reuses one view.
async fn vw(s: &PgStore, cached: &View) -> Res<View> {
    if std::env::var("PER_OP_VIEW").is_ok_and(|x| x == "0") {
        Ok(cached.clone())
    } else {
        fsops::branch_view(s, "slice", "main").await
    }
}

fn pct(v: &mut [f64], p: f64) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    if v.is_empty() {
        0.0
    } else {
        v[((v.len() as f64 - 1.0) * p) as usize]
    }
}

async fn open(dsn: &str, schema: &str) -> PgStore {
    let meta = record_metadata().unwrap();
    let generation = ModelGeneration(CHUNKS_GENERATION);
    PgStore::connect(dsn, schema, meta, generation).await.expect("connect")
}

/// one transaction with the retry loop a server would run: BEGIN, body, COMMIT; 40001/40P01 -> again
macro_rules! txn {
    ($s:expr, $body:expr) => {{
        let mut tries = 0u32;
        loop {
            tries += 1;
            $s.begin().await.unwrap();
            let r: Res<_> = async { $body }.await;
            match r {
                Ok(v) => match $s.commit().await {
                    Ok(()) => break (v, tries),
                    Err(e) if is_retryable(&e) && tries < 50 => continue,
                    Err(e) => panic!("commit: {e:?}"),
                },
                Err(e) => {
                    $s.rollback().await.ok();
                    let retry = e.is_retryable();
                    if retry && tries < 50 {
                        continue;
                    }
                    panic!("op failed: {e:?}");
                }
            }
        }
    }};
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vertical_slice() {
    let Some(dsn) = test_dsn() else { return };
    let n: usize = std::env::var("SLICE_OPS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(300);
    let schema = format!("slice_{}", std::process::id());
    fsops::set_fixes(true, true); // BLOOMD_FIX=block,dirtime: what the deployed server runs
    fsops::set_block_source(std::sync::Arc::new(PgBlockSource {
        dsn: dsn.clone(),
        schema: schema.clone(),
        meta: record_metadata().unwrap(),
        generation: ModelGeneration(CHUNKS_GENERATION),
    }));
    let mut s = open(&dsn, &schema).await;
    s.set_ser_for_update(std::env::var("SER_FOR_UPDATE").is_ok());

    // --- init + the view of main
    txn!(s, { fsops::init_volume(&mut s).await });
    let (v, _): (View, _) = txn!(s, { fsops::ref_view(&s, "slice", "main").await });
    assert_eq!(v.stack[0], fsops::ROOT_LAYER);

    // --- correctness walk: create, lookup, rename, lookup, commit_block (create + publish), unlink
    let (i, _) = txn!(s, {
        let v = vw(&s, &v).await?;
        fsops::create(&mut s, &v, ROOT_INO, "a.txt", 0o100644, 0, 0, true).await
    });
    let (l, _) = txn!(s, {
        let v = vw(&s, &v).await?;
        fsops::lookup(&s, &v, ROOT_INO, "a.txt").await
    });
    assert_eq!(l.ino, i.ino);
    txn!(s, {
        let v = vw(&s, &v).await?;
        fsops::rename(&mut s, &v, ROOT_INO, "a.txt", ROOT_INO, "b.txt", false).await
    });
    assert!(fsops::lookup(&s, &v, ROOT_INO, "a.txt").await.is_err(), "old name gone");
    let (l2, _) = txn!(s, {
        let v = vw(&s, &v).await?;
        fsops::lookup(&s, &v, ROOT_INO, "b.txt").await
    });
    assert_eq!(l2.ino, i.ino);
    let ck = fsops::chunk() as u32;
    let sha = vec![0xABu8; 32];
    let spec = |name: &str| BlockEntrySpec {
        ino: 0,
        create: Some(BlockCreate {
            parent: ROOT_INO,
            name: name.into(),
            mode: 0o100644,
            uid: 0,
            gid: 0,
            excl: true,
        }),
        first_chunk: 0,
        block_off: 0,
        len: ck,
        crcs: vec![7],
        publish_size: true,
        new_size: u64::from(ck),
        mtime_ns: 0,
        expect_ctime_ns: 0,
    };
    let ((res, rows), _) = txn!(s, {
        let v = vw(&s, &v).await?;
        fsops::commit_block(&mut s, &v, &sha, 4 << 20, &[spec("blk0")]).await
    });
    assert_eq!(res[0].0, 0, "entry errno 0");
    assert_eq!(rows, 1);
    let (g, _) = txn!(s, { fsops::getattr(&s, &v, res[0].1).await });
    assert_eq!(g.size, i64::from(ck));
    txn!(s, {
        let v = vw(&s, &v).await?;
        fsops::unlink(&mut s, &v, ROOT_INO, "b.txt").await
    });
    println!("correctness walk OK (init, create, lookup, rename, commit_block create+publish, getattr, unlink)");

    if std::env::var_os("PG_TRACE_OPS").is_some() {
        unsafe { std::env::set_var("PG_TRACE", "1") };
        eprintln!("== create");
        txn!(s, {
            let v = vw(&s, &v).await?;
            fsops::create(&mut s, &v, ROOT_INO, "t1", 0o100644, 0, 0, true).await
        });
        eprintln!("== lookup");
        txn!(s, {
            let v = vw(&s, &v).await?;
            fsops::lookup(&s, &v, ROOT_INO, "t1").await
        });
        eprintln!("== rename");
        txn!(s, {
            let v = vw(&s, &v).await?;
            fsops::rename(&mut s, &v, ROOT_INO, "t1", ROOT_INO, "t2", false).await
        });
        eprintln!("== unlink");
        txn!(s, {
            let v = vw(&s, &v).await?;
            fsops::unlink(&mut s, &v, ROOT_INO, "t2").await
        });
        eprintln!("== commit_block(1)");
        let _ = txn!(s, {
            let v = vw(&s, &v).await?;
            fsops::commit_block(&mut s, &v, &sha, 4 << 20, &[spec("t3")]).await
        });
        eprintln!("== branch_view (what a server RPC does first)");
        txn!(s, { fsops::branch_view(&s, "slice", "main").await });
        unsafe { std::env::remove_var("PG_TRACE") };
    }
    // --- sequential latency, one session
    let mut lat: Vec<(&str, Vec<f64>)> = vec![
        ("create", vec![]),
        ("lookup", vec![]),
        ("rename", vec![]),
        ("unlink", vec![]),
        ("commit_block(1 entry)", vec![]),
        ("commit_block(20 entries)", vec![]),
    ];
    for k in 0..n {
        let name = format!("f{k}");
        let t = Instant::now();
        txn!(s, {
            let v = vw(&s, &v).await?;
            fsops::create(&mut s, &v, ROOT_INO, &name, 0o100644, 0, 0, true).await
        });
        lat[0].1.push(t.elapsed().as_secs_f64() * 1e3);
        let t = Instant::now();
        txn!(s, {
            let v = vw(&s, &v).await?;
            fsops::lookup(&s, &v, ROOT_INO, &name).await
        });
        lat[1].1.push(t.elapsed().as_secs_f64() * 1e3);
        let nn = format!("g{k}");
        let t = Instant::now();
        txn!(s, {
            let v = vw(&s, &v).await?;
            fsops::rename(&mut s, &v, ROOT_INO, &name, ROOT_INO, &nn, false).await
        });
        lat[2].1.push(t.elapsed().as_secs_f64() * 1e3);
        let t = Instant::now();
        txn!(s, {
            let v = vw(&s, &v).await?;
            fsops::unlink(&mut s, &v, ROOT_INO, &nn).await
        });
        lat[3].1.push(t.elapsed().as_secs_f64() * 1e3);
        let t = Instant::now();
        let nm = format!("c{k}");
        let ((r, _), _) = txn!(s, {
            let v = vw(&s, &v).await?;
            fsops::commit_block(&mut s, &v, &sha, 4 << 20, &[spec(&nm)]).await
        });
        assert_eq!(r[0].0, 0);
        lat[4].1.push(t.elapsed().as_secs_f64() * 1e3);
    }
    for k in 0..(n / 5).max(5) {
        let es: Vec<BlockEntrySpec> = (0..20).map(|e| spec(&format!("m{k}-{e}"))).collect();
        let t = Instant::now();
        let ((r, _), _) = txn!(s, {
            let v = vw(&s, &v).await?;
            fsops::commit_block(&mut s, &v, &sha, 4 << 20, &es).await
        });
        assert!(r.iter().all(|x| x.0 == 0));
        lat[5].1.push(t.elapsed().as_secs_f64() * 1e3);
    }
    println!("sequential, one session, durable commits, {n} iterations (ms): op p50 / p99");
    for (name, v) in lat.iter_mut() {
        println!("  {name:<26} p50={:.2} p99={:.2}", pct(v, 0.5), pct(v, 0.99));
    }

    // --- concurrent sessions: creates + commit_block(1 entry)
    let sessions: usize = std::env::var("SLICE_SESSIONS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(16);
    let per: usize = n;
    let t0 = Instant::now();
    let mut hs: Vec<std::pin::Pin<Box<dyn std::future::Future<Output = (u64, Vec<f64>)> + '_>>> = Vec::new();
    for w in 0..sessions {
        let (dsn, schema, sha, v) = (dsn.clone(), schema.clone(), sha.clone(), v.clone());
        let fu = false;
        hs.push(Box::pin(async move {
            let mut c = open(&dsn, &schema).await;
            c.set_ser_for_update(fu);
            let mut tries_total = 0u64;
            let mut lat = Vec::new();
            for k in 0..per {
                let t = Instant::now();
                let name = format!("w{w}-{k}");
                let (_, t1) = txn!(c, {
                    let v = vw(&c, &v).await?;
                    fsops::create(&mut c, &v, ROOT_INO, &name, 0o100644, 0, 0, true).await
                });
                tries_total += u64::from(t1 - 1);
                lat.push(t.elapsed().as_secs_f64() * 1e3);
                let t = Instant::now();
                let sp = BlockEntrySpec {
                    ino: 0,
                    create: Some(BlockCreate {
                        parent: ROOT_INO,
                        name: format!("cw{w}-{k}"),
                        mode: 0o100644,
                        uid: 0,
                        gid: 0,
                        excl: true,
                    }),
                    first_chunk: 0,
                    block_off: 0,
                    len: ck,
                    crcs: vec![7],
                    publish_size: true,
                    new_size: u64::from(ck),
                    mtime_ns: 0,
                    expect_ctime_ns: 0,
                };
                let (_, t2) = txn!(c, {
                    let v = vw(&c, &v).await?;
                    fsops::commit_block(&mut c, &v, &sha, 4 << 20, &[sp.clone()]).await
                });
                tries_total += u64::from(t2 - 1);
                lat.push(t.elapsed().as_secs_f64() * 1e3);
            }
            (tries_total, lat)
        }));
    }
    let (mut retries, mut all) = (0u64, Vec::new());
    for (r, l) in futures::future::join_all(hs).await {
        retries += r;
        all.extend(l);
    }
    let wall = t0.elapsed().as_secs_f64();
    println!(
        "{sessions} concurrent sessions x {per} (create + commit_block create) = {} txns in {wall:.1}s: {:.0} txn/s, p50={:.2} p99={:.2} ms, retries={retries}",
        sessions * per * 2,
        (sessions * per * 2) as f64 / wall,
        pct(&mut all.clone(), 0.5),
        pct(&mut all, 0.99)
    );
    // the sum index (maintained by a CTE inside every chunk write and delete) must equal what the rows hold
    let rows_sum: i64 = s
        .client()
        .query_one(
            &format!("SELECT COALESCE(sum(v0), 0)::bigint FROM \"{schema}\".\"chunk\""),
            &[],
        )
        .await
        .unwrap()
        .get(0);
    let idx_sum = fsops::ext_bytes(&s).await.unwrap();
    assert_eq!(idx_sum, rows_sum, "chunk_ext_bytes index = sum of the chunk rows");
    assert!(rows_sum > 0, "the run wrote pointer rows");
    println!("index consistency OK: chunk_ext_bytes = {idx_sum} = sum over the chunk rows");
    // the statistics (size deltas appended by every write and delete, folded) must equal what the tables hold, for every record type
    s.begin().await.unwrap();
    s.fold().await.unwrap();
    s.commit().await.unwrap();
    let mut checked = 0;
    for t in record_metadata().unwrap().types() {
        let name = t.name();
        let truth = s
            .client()
            .query_one(
                &format!(
                    "SELECT count(*)::bigint, COALESCE(sum(octet_length(val)), 0)::bigint FROM \"{schema}\".\"{}\"",
                    name.to_lowercase()
                ),
                &[],
            )
            .await
            .unwrap();
        let (tc, tb): (i64, i64) = (truth.get(0), truth.get(1));
        s.begin().await.unwrap();
        let st = bloom_fs_store::Store::record_statistics_for(&s, name).await.unwrap();
        s.commit().await.unwrap();
        assert_eq!(
            (st.count, st.storage),
            (tc, tb),
            "statistics of {name}: counters vs the table"
        );
        if tc > 0 {
            checked += 1;
        }
    }
    println!("statistics consistency OK: {checked} record types with rows, counters = table contents");
    s.drop_schema().await.unwrap();
}

/// DSN of the PostgreSQL the tests run against (BLOOMD_TEST_PG_URL, a libpq URL or key=value string). Unset: the test is skipped WITH a message, and cargo still counts it as passed (read the output).
fn test_dsn() -> Option<String> {
    let v = std::env::var("BLOOMD_TEST_PG_URL").ok();
    if v.is_none() {
        eprintln!("SKIPPED: BLOOMD_TEST_PG_URL is not set (needs a PostgreSQL, see docs/TESTING.md)");
    }
    v
}
