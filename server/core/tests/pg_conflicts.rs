// Test code: clippy.toml's allow-unwrap-in-tests only covers #[test] fns and cfg(test) modules, not the helpers of an integration test crate.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::todo,
    clippy::unimplemented
)]
//! Conflict semantics of the PG store: serializable reads of the core, enforced by version guards (compare-and-set for a key read then
//! written, a plain insert for a key read as absent, re-validation of the other serializable reads in the commit flight, FOR UPDATE on counters).
//! Skipped unless `BLOOMD_TEST_PG_URL` is set.
//!   BLOOMD_TEST_PG_URL="host=127.0.0.1 port=45433 user=bloom dbname=postgres" cargo test -p bloom-fs-core --test pg_conflicts --release -- --nocapture
use bloom_fs_core::error::BloomFsError;
use bloom_fs_core::fsops::{self, ROOT_INO, View};
use bloom_fs_core::model::{CHUNKS_GENERATION, Dirent, Inode, Layer, record_metadata};
use bloom_fs_core::pgglue::PgBlockSource;
use bloom_fs_store::{ModelGeneration, PgStore, RecordReadMode, Store};

type Res<T> = Result<T, BloomFsError>;

async fn open(dsn: &str, schema: &str) -> PgStore {
    PgStore::connect(
        dsn,
        schema,
        record_metadata().unwrap(),
        ModelGeneration(CHUNKS_GENERATION),
    )
    .await
    .expect("connect")
}

/// BEGIN, body, COMMIT; a retryable failure (40001 / 40P01) redoes the whole body. Returns the result and the number of attempts.
macro_rules! txn {
    ($s:expr, $body:expr) => {{
        let mut tries = 0u32;
        loop {
            tries += 1;
            $s.begin().await.unwrap();
            let r: Res<_> = async { $body }.await;
            match r {
                Ok(v) => match $s.commit().await {
                    Ok(()) => break (Ok(v), tries),
                    Err(e) if e.is_retryable() && tries < 200 => continue,
                    Err(e) => break (Err(BloomFsError::from(e)), tries),
                },
                Err(e) => {
                    $s.rollback().await.ok();
                    if e.is_retryable() && tries < 200 {
                        continue;
                    }
                    break (Err(e), tries);
                }
            }
        }
    }};
}

/// One attempt, no retry: the commit result as it is.
macro_rules! once {
    ($s:expr, $body:expr) => {{
        $s.begin().await.unwrap();
        let r: Res<_> = async { $body }.await;
        match r {
            Ok(v) => $s.commit().await.map(|()| v).map_err(BloomFsError::from),
            Err(e) => {
                $s.rollback().await.ok();
                Err(e)
            }
        }
    }};
}

async fn setup(dsn: &str, tag: &str) -> (String, PgStore, View) {
    let schema = format!("conf_{tag}_{}", std::process::id());
    fsops::set_fixes(true, true);
    // the inode-block source is process-wide (set once): it reserves in a schema of its own that no test drops (bound to the first test's schema, it failed every other test's
    // creates once that test had dropped it)
    let ino_schema = format!("conf_inoblocks_{}", std::process::id());
    // set up once before use (concurrent first setups of one schema can race on CREATE SCHEMA: a lost race is retried, the schema then exists)
    for _ in 0..20 {
        if PgStore::connect(
            dsn,
            &ino_schema,
            record_metadata().unwrap(),
            ModelGeneration(CHUNKS_GENERATION),
        )
        .await
        .is_ok()
        {
            break;
        }
    }
    fsops::set_block_source(std::sync::Arc::new(PgBlockSource {
        dsn: dsn.into(),
        schema: ino_schema,
        meta: record_metadata().unwrap(),
        generation: ModelGeneration(CHUNKS_GENERATION),
    }));
    let mut s = open(dsn, &schema).await;
    let (r, _) = txn!(s, { fsops::init_volume(&mut s).await });
    r.unwrap();
    let (v, _) = txn!(s, { fsops::branch_view(&s, "conf", "main").await });
    (schema, s, v.unwrap())
}

#[tokio::test(flavor = "current_thread")]
async fn lost_update_is_impossible_for_a_row_read_then_written() {
    let Some(dsn) = test_dsn() else { return };
    let (schema, mut s, v) = setup(&dsn, "lost").await;
    let (ino, _) = txn!(s, {
        fsops::create(&mut s, &v, ROOT_INO, "counter-file", 0o100644, 0, 0, true).await
    });
    let ino = ino.unwrap().ino;
    let (sessions, per) = (8usize, 25usize);
    let mut hs: Vec<std::pin::Pin<Box<dyn std::future::Future<Output = u32> + '_>>> = Vec::new();
    for _ in 0..sessions {
        let (dsn, schema) = (dsn.clone(), schema.clone());
        hs.push(Box::pin(async move {
            let mut c = open(&dsn, &schema).await;
            let mut retries = 0;
            for _ in 0..per {
                // read the inode (serializable), add one to its size, write it back: the textbook lost update
                let (_, t) = txn!(c, {
                    let mut i = c
                        .load_record::<Inode>(
                            &Inode::key(fsops::ROOT_LAYER, ino).unwrap(),
                            RecordReadMode::Serializable,
                        )
                        .await?
                        .expect("exists");
                    i.size += 1;
                    c.store_record(&i).await?;
                    Ok::<(), BloomFsError>(())
                });
                retries += t - 1;
            }
            retries
        }));
    }
    let retries: u32 = futures::future::join_all(hs).await.into_iter().sum();
    let (i, _) = txn!(s, {
        s.load_record::<Inode>(
            &Inode::key(fsops::ROOT_LAYER, ino).unwrap(),
            RecordReadMode::Serializable,
        )
        .await
        .map_err(BloomFsError::from)
    });
    let size = i.unwrap().unwrap().size;
    println!(
        "lost update: {sessions} sessions x {per} increments of one inode: size = {size} (expected {}), {retries} conflict retries",
        sessions * per
    );
    assert_eq!(size, (sessions * per) as i64, "no increment may be lost");
    assert!(
        retries > 0,
        "the sessions did conflict (otherwise the test proves nothing)"
    );
    s.drop_schema().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn exactly_one_creator_of_a_name_wins() {
    let Some(dsn) = test_dsn() else { return };
    let (schema, s, v) = setup(&dsn, "excl").await;
    let n = 12usize;
    let mut hs: Vec<std::pin::Pin<Box<dyn std::future::Future<Output = Res<i64>> + '_>>> = Vec::new();
    for _ in 0..n {
        let (dsn, schema, v) = (dsn.clone(), schema.clone(), v.clone());
        hs.push(Box::pin(async move {
            let mut c = open(&dsn, &schema).await;
            let (r, _) = txn!(c, {
                fsops::create(&mut c, &v, ROOT_INO, "the-name", 0o100644, 0, 0, true).await
            });
            r.map(|i| i.ino)
        }));
    }
    let results = futures::future::join_all(hs).await;
    for r in results
        .iter()
        .filter(|r| !matches!(r, Ok(_) | Err(BloomFsError::Errno(17))))
    {
        println!("  unexpected: {r:?}");
    }
    let ok = results.iter().filter(|r| r.is_ok()).count();
    let eexist = results
        .iter()
        .filter(|r| matches!(r, Err(BloomFsError::Errno(17))))
        .count();
    println!("create race on one name: {n} creators -> {ok} created, {eexist} EEXIST");
    assert_eq!((ok, eexist), (1, n - 1));
    s.drop_schema().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn inode_blocks_never_overlap() {
    let Some(dsn) = test_dsn() else { return };
    let (schema, s, _v) = setup(&dsn, "ino").await;
    let mut hs: Vec<std::pin::Pin<Box<dyn std::future::Future<Output = Vec<i64>> + '_>>> = Vec::new();
    for _ in 0..8 {
        let (dsn, schema) = (dsn.clone(), schema.clone());
        hs.push(Box::pin(async move {
            let mut c = open(&dsn, &schema).await;
            let mut firsts = Vec::new();
            for _ in 0..10 {
                let (r, _) = txn!(c, { fsops::reserve_ino_block(&mut c, 1024).await });
                firsts.push(r.unwrap());
            }
            firsts
        }));
    }
    let mut all: Vec<i64> = futures::future::join_all(hs).await.into_iter().flatten().collect();
    all.sort_unstable();
    let distinct = all.windows(2).all(|w| w[1] - w[0] >= 1024);
    println!(
        "inode blocks: {} blocks of 1024 reserved by 8 sessions, all disjoint: {distinct}",
        all.len()
    );
    assert!(distinct, "a block overlapped another");
    s.drop_schema().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn a_row_read_serializable_and_changed_before_commit_fails_the_commit() {
    let Some(dsn) = test_dsn() else { return };
    let (schema, mut a, _v) = setup(&dsn, "frozen").await;
    let mut b = open(&dsn, &schema).await;
    // A reads layer 1 (serializable) and writes something ELSE; B freezes layer 1 in between and commits: A's commit must fail, a read conflict
    a.begin().await.unwrap();
    let l = a
        .load_record::<Layer>(&Layer::key(fsops::ROOT_LAYER).unwrap(), RecordReadMode::Serializable)
        .await
        .unwrap()
        .expect("layer 1");
    assert!(!l.frozen);
    let (r, _) = txn!(b, {
        let mut l = b
            .load_record::<Layer>(&Layer::key(fsops::ROOT_LAYER).unwrap(), RecordReadMode::Serializable)
            .await?
            .unwrap();
        l.frozen = true;
        b.store_record(&l).await?;
        Ok::<(), BloomFsError>(())
    });
    r.unwrap();
    a.store_record(&Dirent {
        layer: 1,
        parent: 1,
        name: "late".into(),
        ino: 99,
        kind: 8,
        whiteout: false,
        mtime_ns: 1,
    })
    .await
    .unwrap();
    let e = a
        .commit()
        .await
        .expect_err("the read of layer 1 is stale: the commit must fail");
    println!("stale serializable read -> commit failed with {e}");
    assert!(e.is_retryable(), "reported as a retryable conflict (40001)");
    a.rollback().await.ok();
    // and nothing of A's write is there
    let seen = b
        .scan_raw_records::<Dirent>(
            &bloom_fs_store::RawScanStartKey::Beginning,
            &bloom_fs_store::RawScanEndKey::End,
            bloom_fs_store::ScanLimit::Count(100),
        )
        .await
        .unwrap();
    assert!(
        seen.iter().all(|d| d.name != "late"),
        "the rolled back write must not be visible"
    );
    b.drop_schema().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn a_key_read_as_absent_and_created_by_someone_else_fails_the_commit() {
    let Some(dsn) = test_dsn() else { return };
    let (schema, mut a, _v) = setup(&dsn, "phantom").await;
    let mut b = open(&dsn, &schema).await;
    let key = Dirent::key(1, 1, "newcomer".to_string()).unwrap();
    a.begin().await.unwrap();
    assert!(
        a.load_record::<Dirent>(&key, RecordReadMode::Serializable)
            .await
            .unwrap()
            .is_none()
    );
    let (r, _) = txn!(b, {
        b.store_record(&Dirent {
            layer: 1,
            parent: 1,
            name: "newcomer".into(),
            ino: 7,
            kind: 8,
            whiteout: false,
            mtime_ns: 1,
        })
        .await
        .map_err(BloomFsError::from)
    });
    r.unwrap();
    a.store_record(&Dirent {
        layer: 1,
        parent: 1,
        name: "other".into(),
        ino: 8,
        kind: 8,
        whiteout: false,
        mtime_ns: 1,
    })
    .await
    .unwrap();
    let e = a
        .commit()
        .await
        .expect_err("the absent key appeared: the commit must fail");
    assert!(e.is_retryable(), "{e}");
    a.rollback().await.ok();
    println!("phantom (absent key appeared) -> commit failed with {e}");
    b.drop_schema().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn snapshot_reads_do_not_conflict() {
    let Some(dsn) = test_dsn() else { return };
    let (schema, mut a, _v) = setup(&dsn, "snap").await;
    let mut b = open(&dsn, &schema).await;
    a.begin().await.unwrap();
    let _ = a
        .load_record::<Layer>(&Layer::key(fsops::ROOT_LAYER).unwrap(), RecordReadMode::Snapshot)
        .await
        .unwrap()
        .expect("layer 1");
    let (r, _) = txn!(b, {
        let mut l = b
            .load_record::<Layer>(&Layer::key(fsops::ROOT_LAYER).unwrap(), RecordReadMode::Serializable)
            .await?
            .unwrap();
        l.frozen = true;
        b.store_record(&l).await?;
        Ok::<(), BloomFsError>(())
    });
    r.unwrap();
    a.store_record(&Dirent {
        layer: 1,
        parent: 1,
        name: "fine".into(),
        ino: 9,
        kind: 8,
        whiteout: false,
        mtime_ns: 1,
    })
    .await
    .unwrap();
    a.commit().await.expect("a snapshot read adds no conflict ");
    println!("snapshot read + concurrent change -> commit ok");
    b.drop_schema().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn a_range_read_is_a_conflict_when_a_row_appears_in_it_and_never_against_itself() {
    use bloom_fs_store::{ElementOwned, RawScanEndKey, RawScanStartKey, ScanLimit};
    let Some(dsn) = test_dsn() else { return };
    let (schema, mut a, _v) = setup(&dsn, "range").await;
    let mut b = open(&dsn, &schema).await;
    let d = |parent: i64, name: &str| Dirent {
        layer: 1,
        parent,
        name: name.into(),
        ino: 50,
        kind: 8,
        whiteout: false,
        mtime_ns: 1,
    };
    // one dirent so the table exists
    let (r, _) = txn!(b, { b.store_record(&d(5, "seed")).await.map_err(BloomFsError::from) });
    r.unwrap();
    let range = || {
        (
            RawScanStartKey::From(vec![ElementOwned::Int(1), ElementOwned::Int(5)]),
            RawScanEndKey::KeyPrefix(vec![ElementOwned::Int(1), ElementOwned::Int(5)]),
        )
    };
    // 1. A lists directory 5, B adds an entry to it, A (writing elsewhere) must fail
    a.begin().await.unwrap();
    let (s0, e0) = range();
    let seen = a
        .scan_raw_records::<Dirent>(&s0, &e0, ScanLimit::Count(100))
        .await
        .unwrap();
    assert_eq!(seen.len(), 1);
    let (r, _) = txn!(b, {
        b.store_record(&d(5, "added-by-b")).await.map_err(BloomFsError::from)
    });
    r.unwrap();
    a.store_record(&d(6, "elsewhere")).await.unwrap();
    let e = a
        .commit()
        .await
        .expect_err("a row appeared in the range A read: the commit must fail");
    assert!(e.is_retryable(), "{e}");
    a.rollback().await.ok();
    // 2. B adds an entry OUTSIDE the range: no conflict
    a.begin().await.unwrap();
    let (s1, e1) = range();
    let seen = a
        .scan_raw_records::<Dirent>(&s1, &e1, ScanLimit::Count(100))
        .await
        .unwrap();
    assert_eq!(seen.len(), 2);
    let (r, _) = txn!(b, {
        b.store_record(&d(9, "other-dir")).await.map_err(BloomFsError::from)
    });
    r.unwrap();
    a.store_record(&d(6, "elsewhere2")).await.unwrap();
    a.commit().await.expect("a change outside the range is no conflict");
    // 3. A lists the directory and then adds an entry to the SAME directory itself: never a conflict with itself
    a.begin().await.unwrap();
    let (s2, e2) = range();
    let seen = a
        .scan_raw_records::<Dirent>(&s2, &e2, ScanLimit::Count(100))
        .await
        .unwrap();
    assert_eq!(seen.len(), 2);
    a.store_record(&d(5, "added-by-a")).await.unwrap();
    a.commit()
        .await
        .expect("a transaction does not conflict with its own write into the range it read");
    println!("range read: appears -> conflict, outside -> ok, own write -> ok");
    b.drop_schema().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn scan_write_scan_does_not_conflict_with_itself_and_a_scanned_row_rewritten_is_compare_and_set() {
    use bloom_fs_store::{ElementOwned, RawScanEndKey, RawScanStartKey, ScanLimit};
    let Some(dsn) = test_dsn() else { return };
    let (schema, mut a, _v) = setup(&dsn, "selfscan").await;
    let mut b = open(&dsn, &schema).await;
    let d = |parent: i64, name: &str, ino: i64| Dirent {
        layer: 1,
        parent,
        name: name.into(),
        ino,
        kind: 8,
        whiteout: false,
        mtime_ns: 1,
    };
    let (r, _) = txn!(b, {
        b.store_record(&d(5, "one", 1)).await?;
        b.store_record(&d(5, "two", 2)).await?;
        Ok::<(), BloomFsError>(())
    });
    r.unwrap();
    let range = || {
        (
            RawScanStartKey::From(vec![ElementOwned::Int(1), ElementOwned::Int(5)]),
            RawScanEndKey::KeyPrefix(vec![ElementOwned::Int(1), ElementOwned::Int(5)]),
        )
    };
    // scan, write into the range (buffered), scan AGAIN (forces the write out), write more, commit: no concurrent change, so it must commit
    a.begin().await.unwrap();
    let (s, e) = range();
    assert_eq!(
        a.scan_raw_records::<Dirent>(&s, &e, ScanLimit::Count(100))
            .await
            .unwrap()
            .len(),
        2
    );
    a.store_record(&d(5, "three", 3)).await.unwrap();
    assert_eq!(
        a.scan_raw_records::<Dirent>(&s, &e, ScanLimit::Count(100))
            .await
            .unwrap()
            .len(),
        3,
        "the second scan sees the own write"
    );
    a.store_record(&d(5, "four", 4)).await.unwrap();
    a.commit()
        .await
        .expect("scan, own write, scan, own write: a transaction never conflicts with itself");
    // a limited scan is only responsible for the range it actually read: a row added AFTER its last key is no conflict
    a.begin().await.unwrap();
    let first = a.scan_raw_records::<Dirent>(&s, &e, ScanLimit::Count(2)).await.unwrap();
    assert_eq!(first.len(), 2);
    let (r, _) = txn!(b, {
        b.store_record(&d(5, "zzz-last", 9)).await.map_err(BloomFsError::from)
    });
    r.unwrap();
    a.store_record(&d(6, "elsewhere", 10)).await.unwrap();
    a.commit()
        .await
        .expect("a row added beyond the last key of a limited scan is outside the range read");
    // a row the scan found and the transaction rewrites is compare-and-set: B changes it first -> A's commit fails
    a.begin().await.unwrap();
    let all = a
        .scan_raw_records::<Dirent>(&s, &e, ScanLimit::Count(100))
        .await
        .unwrap();
    let mut victim = all.iter().find(|x| x.name == "one").cloned().unwrap();
    let (r, _) = txn!(b, {
        let mut x = b
            .load_record::<Dirent>(
                &Dirent::key(1, 5, "one".to_string()).unwrap(),
                RecordReadMode::Serializable,
            )
            .await?
            .unwrap();
        x.ino = 77;
        b.store_record(&x).await?;
        Ok::<(), BloomFsError>(())
    });
    r.unwrap();
    victim.ino = 55;
    a.store_record(&victim).await.unwrap();
    let e = a
        .commit()
        .await
        .expect_err("B changed a row A found by scanning and A rewrites it: that is a conflict");
    assert!(e.is_retryable(), "{e}");
    a.rollback().await.ok();
    println!("scan/write/scan ok; limited scan beyond its last key ok; scanned row rewritten = compare-and-set");
    b.drop_schema().await.unwrap();
}

/// The classic check-then-insert skew (two lock requests that each scan the range, see no conflict, and insert): exactly one of two concurrent commits may succeed.
#[tokio::test(flavor = "current_thread")]
async fn two_check_then_insert_transactions_on_one_range_cannot_both_commit() {
    use bloom_fs_store::{ElementOwned, RawScanEndKey, RawScanStartKey, ScanLimit};
    let Some(dsn) = test_dsn() else { return };
    let (schema, mut a, _v) = setup(&dsn, "skew").await;
    let mut b = open(&dsn, &schema).await;
    let d = |name: &str| Dirent {
        layer: 1,
        parent: 5,
        name: name.into(),
        ino: 1,
        kind: 8,
        whiteout: false,
        mtime_ns: 1,
    };
    let (r, _) = txn!(a, { a.store_record(&d("seed")).await.map_err(BloomFsError::from) });
    r.unwrap();
    let (mut both, mut one) = (0, 0);
    for round in 0..40 {
        let range = || {
            (
                RawScanStartKey::From(vec![ElementOwned::Int(1), ElementOwned::Int(5)]),
                RawScanEndKey::KeyPrefix(vec![ElementOwned::Int(1), ElementOwned::Int(5)]),
            )
        };
        a.begin().await.unwrap();
        b.begin().await.unwrap();
        let (s, e) = range();
        let na = a
            .scan_raw_records::<Dirent>(&s, &e, ScanLimit::Count(1000))
            .await
            .unwrap()
            .len();
        let nb = b
            .scan_raw_records::<Dirent>(&s, &e, ScanLimit::Count(1000))
            .await
            .unwrap()
            .len();
        assert_eq!(na, nb);
        a.store_record(&d(&format!("a{round}"))).await.unwrap();
        b.store_record(&d(&format!("b{round}"))).await.unwrap();
        let (ra, rb) = futures::future::join(a.commit(), b.commit()).await;
        match (ra.is_ok(), rb.is_ok()) {
            (true, true) => both += 1,
            (true, false) | (false, true) => one += 1,
            (false, false) => {}
        }
        for r in [&ra, &rb] {
            if let Err(e) = r {
                assert!(e.is_retryable(), "{e}");
            }
        }
        a.rollback().await.ok();
        b.rollback().await.ok();
    }
    println!("check-then-insert skew: {one} rounds with exactly one winner, {both} rounds where BOTH committed");
    assert_eq!(
        both, 0,
        "two transactions that each scanned the range and inserted into it must not both commit"
    );
    a.drop_schema().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn statistics_follow_inserts_updates_and_deletes() {
    use bloom_fs_store::Store;
    let Some(dsn) = test_dsn() else { return };
    let (schema, mut a, _v) = setup(&dsn, "stats").await;
    let d = |name: &str, ino: i64| Dirent {
        layer: 1,
        parent: 77,
        name: name.into(),
        ino,
        kind: 8,
        whiteout: false,
        mtime_ns: 1,
    };
    async fn stat(a: &PgStore) -> (i64, i64) {
        a.begin().await.unwrap();
        a.fold().await.unwrap();
        let s = a.record_statistics_for("Dirent").await.unwrap();
        a.commit().await.unwrap();
        (s.count, s.storage)
    }
    async fn truth(a: &PgStore, schema: &str) -> (i64, i64) {
        let r = a
            .client()
            .query_one(
                &format!(
                    "SELECT count(*)::bigint, COALESCE(sum(octet_length(val)),0)::bigint FROM \"{schema}\".dirent"
                ),
                &[],
            )
            .await
            .unwrap();
        (r.get(0), r.get(1))
    }
    let base = stat(&a).await;
    let tb = truth(&a, &schema).await;
    assert_eq!(base, tb, "start");
    let (r, _) = txn!(a, { a.store_record(&d("x", 1)).await.map_err(BloomFsError::from) });
    r.unwrap();
    assert_eq!(stat(&a).await, truth(&a, &schema).await, "after a blind insert");
    let (r, _) = txn!(a, { a.store_record(&d("x", 2)).await.map_err(BloomFsError::from) });
    r.unwrap(); // blind update of an existing row
    assert_eq!(stat(&a).await, truth(&a, &schema).await, "after a blind update");
    let (r, _) = txn!(a, {
        let mut x = a
            .load_record::<Dirent>(
                &Dirent::key(1, 77, "x".to_string()).unwrap(),
                RecordReadMode::Serializable,
            )
            .await?
            .unwrap();
        x.ino = 3;
        a.store_record(&x).await?;
        Ok::<(), BloomFsError>(())
    });
    r.unwrap();
    assert_eq!(
        stat(&a).await,
        truth(&a, &schema).await,
        "after a read-modify-write (compare-and-set)"
    );
    let (r, _) = txn!(a, {
        a.store_record(&d("y", 4)).await?;
        a.store_record(&d("y", 5)).await?;
        Ok::<(), BloomFsError>(())
    });
    r.unwrap(); // insert then update in ONE transaction
    assert_eq!(
        stat(&a).await,
        truth(&a, &schema).await,
        "after insert + update in one transaction"
    );
    let (r, _) = txn!(a, { a.delete_record(&d("x", 3)).await.map_err(BloomFsError::from) });
    r.unwrap();
    assert_eq!(stat(&a).await, truth(&a, &schema).await, "after a delete");
    println!(
        "statistics follow insert, blind update, compare-and-set update, insert+update in one transaction, delete"
    );
    a.drop_schema().await.unwrap();
}

/// One connection, a volume dropped and created again under the same schema name (a NEW `PgVolume`, as the server makes after a DeleteVolume): the rows are
/// the new volume's and the connection never hands out a statement it prepared against the dropped tables.
#[tokio::test(flavor = "current_thread")]
async fn a_schema_dropped_and_created_again_gets_new_statements_on_the_same_connection() {
    use bloom_fs_store::{PgCodec, PgConn, PgVolume};
    let Some(dsn) = test_dsn() else { return };
    let schema = format!("conf_recreate_{}", std::process::id());
    let (meta, conn) = (record_metadata().unwrap(), PgConn::connect(&dsn).await.unwrap());
    let codec = std::sync::Arc::new(PgCodec::new(&meta).unwrap());
    let key = Dirent::key(1, 1, "x".to_string()).unwrap();
    let sql = format!("SELECT fp, val, ver FROM \"{schema}\".\"dirent\" WHERE k0=$1 AND k1=$2 AND k2=$3");
    let v1 = PgVolume::new(&schema, meta.clone(), codec.clone(), ModelGeneration(CHUNKS_GENERATION));
    let a = PgStore::bind(conn.clone(), v1.clone());
    let (r, _) = txn!(a, {
        a.store_record(&Dirent {
            layer: 1,
            parent: 1,
            name: "x".into(),
            ino: 5,
            kind: 8,
            whiteout: false,
            mtime_ns: 1,
        })
        .await?;
        Ok::<_, BloomFsError>(
            a.load_record::<Dirent>(&key, RecordReadMode::Snapshot)
                .await?
                .map(|d| d.ino),
        )
    });
    assert_eq!(r.unwrap(), Some(5));
    let st1 = format!("{:?}", conn.stmt(v1.epoch(), &sql).await.unwrap());
    a.drop_schema().await.unwrap();
    let v2 = PgVolume::new(&schema, meta, codec, ModelGeneration(CHUNKS_GENERATION));
    let b = PgStore::bind(conn.clone(), v2.clone());
    let (r, _) = txn!(b, {
        Ok::<_, BloomFsError>(
            b.load_record::<Dirent>(&key, RecordReadMode::Snapshot)
                .await?
                .map(|d| d.ino),
        )
    });
    assert_eq!(r.unwrap(), None, "the new volume is empty");
    let st2 = format!("{:?}", conn.stmt(v2.epoch(), &sql).await.unwrap());
    assert_ne!(st1, st2, "the statement of the dropped volume is not reused");
    println!("schema dropped and created again: same connection, new prepared statement for the same SQL");
    b.drop_schema().await.unwrap();
}

/// The lease election the GC / repack / spiller leaders use: one holder at a time, renewal by the holder, takeover only after expiry, resignation hands it over.
#[tokio::test(flavor = "current_thread")]
async fn lease_election_has_one_leader_until_the_lease_expires() {
    use bloom_fs_store::Catalog;
    let Some(dsn) = test_dsn() else { return };
    let cat_a = Catalog::connect(&dsn).await.unwrap();
    let cat_b = Catalog::connect(&dsn).await.unwrap();
    let name = format!("test-lease-{}", std::process::id());
    assert!(cat_a.lead(&name, "A", 600).await.unwrap(), "A takes the free lease");
    assert!(
        !cat_b.lead(&name, "B", 600).await.unwrap(),
        "B is refused while A holds it"
    );
    assert!(cat_a.lead(&name, "A", 600).await.unwrap(), "A renews its own lease");
    tokio::time::sleep(std::time::Duration::from_millis(700)).await;
    assert!(
        cat_b.lead(&name, "B", 600).await.unwrap(),
        "B takes it after A's lease expired"
    );
    assert!(
        !cat_a.lead(&name, "A", 600).await.unwrap(),
        "A, back too late, is refused"
    );
    // concurrent poll storm: exactly one of eight candidates holds the lease at any instant
    cat_b.resign(&name, "B").await.unwrap();
    let mut hs = Vec::new();
    for i in 0..8 {
        let (dsn, name) = (dsn.clone(), name.clone());
        hs.push(tokio::spawn(async move {
            let c = Catalog::connect(&dsn).await.unwrap();
            c.lead(&name, &format!("C{i}"), 5000).await.unwrap()
        }));
    }
    let winners = futures::future::join_all(hs)
        .await
        .into_iter()
        .filter(|r| *r.as_ref().unwrap())
        .count();
    assert_eq!(winners, 1, "exactly one of eight concurrent candidates wins");
    cat_a
        .client()
        .await
        .unwrap()
        .execute("DELETE FROM bloom_meta.election WHERE name = $1", &[&name])
        .await
        .unwrap();
    println!("lease election: one holder, renewal, takeover after expiry, 1 winner of 8 concurrent candidates");
}

/// The catalog's session outlives its PostgreSQL backend. A restart or a failover of PostgreSQL closes the session (here its backend is terminated, as a
/// restart would): the next catalog calls (listing, registering, quota, the election) open a new session instead of failing with "connection closed"
/// until the server process restarts.
#[tokio::test(flavor = "current_thread")]
async fn the_catalog_opens_a_new_session_when_its_session_is_closed() {
    use bloom_fs_store::Catalog;
    let Some(dsn) = test_dsn() else { return };
    let cat = Catalog::connect(&dsn).await.unwrap();
    let killer = Catalog::connect(&dsn).await.unwrap();
    async fn pid_of(cat: &Catalog) -> i32 {
        let c = cat.client().await.unwrap();
        c.query_one("SELECT pg_backend_pid()", &[]).await.unwrap().get(0)
    }
    let old = pid_of(&cat).await;
    let k = killer.client().await.unwrap();
    assert!(
        k.query_one("SELECT pg_terminate_backend($1)", &[&old])
            .await
            .unwrap()
            .get::<_, bool>(0)
    );
    for _ in 0..250 {
        let n: i64 = k
            .query_one("SELECT count(*) FROM pg_stat_activity WHERE pid = $1", &[&old])
            .await
            .unwrap()
            .get(0);
        if n == 0 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let vol = format!("reopen-{}", std::process::id());
    assert!(cat.volumes().await.is_ok(), "listing after the session closed");
    assert_eq!(cat.ensure_volume(&vol, 3).await.unwrap(), 3, "registering");
    cat.set_quota(&vol, Some(1 << 20)).await.unwrap();
    assert_eq!(cat.quota(&vol).await.unwrap(), Some(1 << 20), "quota");
    let lease = format!("test-reopen-{}", std::process::id());
    assert!(cat.lead(&lease, "A", 600).await.unwrap(), "election");
    cat.resign(&lease, "A").await.unwrap();
    cat.delete_volume(&vol).await.unwrap();
    assert!(!cat.exists(&vol).await.unwrap());
    let new = pid_of(&cat).await;
    assert_ne!(old, new, "a new session (another backend)");
    println!("catalog session terminated: listing, registering, quota, election and delete work on a new session");
}

// ---------------- a freeze (commit) racing a writer of the head it freezes ----------------

/// A fingerprint of every row of layer `l` (inodes, dirents, chunks, xattrs, orphans, with their versions): the same fingerprint = the layer did not change.
async fn layer_rows(s: &PgStore, schema: &str, l: i64) -> String {
    let q = format!(
        "SELECT md5(COALESCE(string_agg(x, ',' ORDER BY x), '')) FROM (\
        SELECT 'i' || k1 || '/' || ver AS x FROM \"{schema}\".inode WHERE k0 = $1 \
        UNION ALL SELECT 'd' || k1 || '/' || k2 || '/' || ver FROM \"{schema}\".dirent WHERE k0 = $1 \
        UNION ALL SELECT 'c' || k1 || '/' || k2 || '/' || ver FROM \"{schema}\".chunk WHERE k0 = $1 \
        UNION ALL SELECT 'x' || k1 || '/' || k2 || '/' || ver FROM \"{schema}\".xattr WHERE k0 = $1 \
        UNION ALL SELECT 'o' || k1 || '/' || ver FROM \"{schema}\".orphan WHERE k0 = $1) q"
    );
    s.client().query_one(&q, &[&l]).await.unwrap().get(0)
}
async fn backend_pid(s: &PgStore) -> i32 {
    s.client()
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0)
}
/// Waits (polling pg_stat_activity from session `w`) until backend `pid` waits for a lock.
async fn wait_for_lock_wait(w: &PgStore, pid: i32) {
    for _ in 0..2000 {
        let r = w
            .client()
            .query_one(
                "SELECT COALESCE((SELECT wait_event_type = 'Lock' FROM pg_stat_activity WHERE pid = $1), false)",
                &[&pid],
            )
            .await
            .unwrap();
        if r.get::<_, bool>(0) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    panic!("backend {pid} never waited for a lock");
}
async fn make_file(s: &mut PgStore, vol: &str, name: &str) -> i64 {
    let (f, _) = txn!(s, {
        let v = fsops::branch_view(&*s, vol, "main").await?;
        fsops::create(s, &v, ROOT_INO, name, 0o100_644, 0, 0, true).await
    });
    f.unwrap().ino
}

/// The ordinary path: a writer read the branch (head L), a commit froze L before the writer committed: the writer's commit fails (its branch read is re-validated FOR SHARE
/// in its commit flight) and L keeps exactly the rows of the commit.
#[tokio::test(flavor = "current_thread")]
async fn a_writer_whose_head_was_frozen_after_it_read_the_branch_must_retry() {
    let Some(dsn) = test_dsn() else { return };
    let (schema, mut a, _v) = setup(&dsn, "frz1").await;
    let mut b = open(&dsn, &schema).await;
    a.begin().await.unwrap();
    let va = fsops::branch_view(&a, &schema, "main").await.unwrap();
    let l = va.top();
    fsops::create(&mut a, &va, ROOT_INO, "late", 0o100_644, 0, 0, true)
        .await
        .unwrap();
    let (r, tries) = txn!(b, { fsops::commit(&mut b, "main", "c", 0).await });
    r.unwrap();
    assert_eq!(
        tries, 1,
        "nothing of the writer was sent: the commit does not wait for it"
    );
    let frozen = layer_rows(&b, &schema, l).await;
    let e = a
        .commit()
        .await
        .expect_err("the head the writer read was frozen meanwhile: its commit must fail");
    assert!(e.is_retryable(), "{e}");
    a.rollback().await.ok();
    assert_eq!(
        layer_rows(&b, &schema, l).await,
        frozen,
        "a frozen layer never changes after its commit"
    );
    b.drop_schema().await.unwrap();
}

/// The writer's writes were SENT before its commit by a scan of a type it had written (what `quota_end` does near the quota: `ext_bytes` scans the Chunk index), so its
/// final flight carries no write. It must still re-validate its branch read: a commit that froze the head meanwhile makes it fail, and the frozen layer does not change.
#[tokio::test(flavor = "current_thread")]
async fn a_writer_whose_writes_were_sent_early_by_a_scan_still_validates_its_branch_read() {
    let Some(dsn) = test_dsn() else { return };
    let (schema, mut a, _v) = setup(&dsn, "frz2").await;
    let mut b = open(&dsn, &schema).await;
    let ino = make_file(&mut a, &schema, "f").await;
    a.begin().await.unwrap();
    let va = fsops::branch_view(&a, &schema, "main").await.unwrap();
    let l = va.top();
    fsops::write(&mut a, &va, ino, 0, b"written while the head is being frozen")
        .await
        .unwrap();
    fsops::ext_bytes(&a).await.unwrap(); // the quota re-check's index scan: every buffered write leaves now
    let (r, tries) = txn!(b, { fsops::commit(&mut b, "main", "c", 0).await });
    r.unwrap();
    assert_eq!(tries, 1, "the writer holds no lock the commit needs");
    let frozen = layer_rows(&b, &schema, l).await;
    let e = a.commit().await.expect_err(
        "the head the writer read was frozen meanwhile: its commit must fail even though its writes were sent early",
    );
    assert!(e.is_retryable(), "{e}");
    a.rollback().await.ok();
    assert_eq!(
        layer_rows(&b, &schema, l).await,
        frozen,
        "a frozen layer never changes after its commit"
    );
    b.drop_schema().await.unwrap();
}

/// The other order: the writer's commit flight took its share lock on the branch row first (it is held at its inode write by a third session), then a commit of the
/// branch starts: the commit WAITS for the writer (no conflict, one attempt), the writer commits, and the commit contains the writer's rows; later writers write into the new head.
#[tokio::test(flavor = "current_thread")]
async fn a_commit_waits_for_a_writer_that_validated_first_and_contains_its_rows() {
    let Some(dsn) = test_dsn() else { return };
    let (schema, mut a, _v) = setup(&dsn, "frz3").await;
    let mut b = open(&dsn, &schema).await;
    let (x, w) = (open(&dsn, &schema).await, open(&dsn, &schema).await);
    let ino = make_file(&mut a, &schema, "f").await;
    let (pa, pb) = (backend_pid(&a).await, backend_pid(&b).await);
    a.begin().await.unwrap();
    let va = fsops::branch_view(&a, &schema, "main").await.unwrap();
    let l = va.top();
    fsops::write(&mut a, &va, ino, 0, b"abc").await.unwrap();
    x.client()
        .batch_execute(&format!(
            "BEGIN; SELECT 1 FROM \"{schema}\".inode WHERE k0 = {l} AND k1 = {ino} FOR UPDATE"
        ))
        .await
        .unwrap();
    let drive = async {
        wait_for_lock_wait(&w, pa).await; // A validated (share lock on the branch row) and waits at its inode write
        let commit_b = async { txn!(b, { fsops::commit(&mut b, "main", "c", 0).await }) };
        let release = async {
            wait_for_lock_wait(&w, pb).await;
            x.client().batch_execute("ROLLBACK").await.unwrap();
        };
        futures::future::join(commit_b, release).await.0
    };
    let (ra, (rb, tries)) = futures::future::join(a.commit(), drive).await;
    ra.expect("the writer validated first: it commits");
    let c = rb.unwrap();
    assert_eq!(tries, 1, "the commit waited for the writer instead of conflicting");
    let (got, _) = txn!(b, {
        let v = fsops::commit_view(&b, &schema, c).await?;
        fsops::read(&b, &v, ino, 0, 3).await
    });
    assert_eq!(got.unwrap().0, b"abc".to_vec(), "the commit contains the writer's rows");
    let frozen = layer_rows(&b, &schema, l).await;
    let (r, _) = txn!(a, {
        let v = fsops::branch_view(&a, &schema, "main").await?;
        assert_ne!(v.top(), l, "a later writer gets the new head");
        fsops::write(&mut a, &v, ino, 0, b"xyz").await
    });
    r.unwrap();
    assert_eq!(
        layer_rows(&b, &schema, l).await,
        frozen,
        "a frozen layer never changes after its commit"
    );
    b.drop_schema().await.unwrap();
}

// ---------------- range reads: own writes, writes sent early, fingerprints, keys seen absent ----------------

fn dir_range(parent: i64) -> (bloom_fs_store::RawScanStartKey, bloom_fs_store::RawScanEndKey) {
    use bloom_fs_store::{ElementOwned, RawScanEndKey, RawScanStartKey};
    (
        RawScanStartKey::From(vec![ElementOwned::Int(1), ElementOwned::Int(parent)]),
        RawScanEndKey::KeyPrefix(vec![ElementOwned::Int(1), ElementOwned::Int(parent)]),
    )
}
fn dent(parent: i64, name: &str, ino: i64) -> Dirent {
    Dirent {
        layer: 1,
        parent,
        name: name.into(),
        ino,
        kind: 8,
        whiteout: false,
        mtime_ns: 1,
    }
}
async fn dent_ino(s: &mut PgStore, parent: i64, name: &str) -> Option<i64> {
    let (r, _) = txn!(s, {
        Ok::<_, BloomFsError>(
            s.load_record::<Dirent>(&Dirent::key(1, parent, name.to_string())?, RecordReadMode::Snapshot)
                .await?,
        )
    });
    r.unwrap().map(|d| d.ino)
}

/// (a) scan, own write into the range, scan again (it sends the write early), own delete, scan again, commit with NOTHING left buffered: no conflict with itself, one attempt.
#[tokio::test(flavor = "current_thread")]
async fn scan_own_write_scan_then_commit_with_nothing_buffered_commits_at_once() {
    use bloom_fs_store::ScanLimit;
    let Some(dsn) = test_dsn() else { return };
    let (_schema, mut a, _v) = setup(&dsn, "rsa").await;
    let (r, _) = txn!(a, {
        a.store_record(&dent(5, "one", 1)).await?;
        a.store_record(&dent(5, "two", 2)).await?;
        Ok::<(), BloomFsError>(())
    });
    r.unwrap();
    let (s, e) = dir_range(5);
    let (r, tries) = txn!(a, {
        assert_eq!(
            a.scan_raw_records::<Dirent>(&s, &e, ScanLimit::Count(100)).await?.len(),
            2
        );
        a.store_record(&dent(5, "three", 3)).await?;
        assert_eq!(
            a.scan_raw_records::<Dirent>(&s, &e, ScanLimit::Count(100)).await?.len(),
            3,
            "the second scan sees the own write"
        );
        a.delete_record(&dent(5, "one", 1)).await?;
        assert_eq!(
            a.scan_raw_records::<Dirent>(&s, &e, ScanLimit::Count(100)).await?.len(),
            2,
            "the third scan sees the own delete"
        );
        Ok::<(), BloomFsError>(())
    });
    r.unwrap();
    assert_eq!(
        tries, 1,
        "a transaction never conflicts with its own writes, also when they were sent before its commit"
    );
    a.drop_schema().await.unwrap();
}

/// (b) the same shape, and another transaction inserts a DIFFERENT key into the range before the commit: the commit must fail (40001), whether the row appeared after the
/// last scan or between the two scans (then the first scan's check catches it).
#[tokio::test(flavor = "current_thread")]
async fn scan_own_write_scan_then_commit_with_nothing_buffered_still_detects_a_concurrent_insert() {
    use bloom_fs_store::ScanLimit;
    let Some(dsn) = test_dsn() else { return };
    let (schema, mut a, _v) = setup(&dsn, "rsb").await;
    let mut b = open(&dsn, &schema).await;
    let (r, _) = txn!(b, {
        b.store_record(&dent(5, "one", 1)).await?;
        b.store_record(&dent(5, "two", 2)).await?;
        Ok::<(), BloomFsError>(())
    });
    r.unwrap();
    let (s, e) = dir_range(5);
    a.begin().await.unwrap();
    assert_eq!(
        a.scan_raw_records::<Dirent>(&s, &e, ScanLimit::Count(100))
            .await
            .unwrap()
            .len(),
        2
    );
    a.store_record(&dent(5, "three", 3)).await.unwrap();
    assert_eq!(
        a.scan_raw_records::<Dirent>(&s, &e, ScanLimit::Count(100))
            .await
            .unwrap()
            .len(),
        3
    );
    let (r, _) = txn!(b, {
        b.store_record(&dent(5, "by-b", 9)).await.map_err(BloomFsError::from)
    });
    r.unwrap();
    let err = a.commit().await.expect_err(
        "a row appeared in the range A read: the commit must fail although A's writes were all sent before it",
    );
    assert!(err.is_retryable(), "{err}");
    a.rollback().await.ok();
    a.begin().await.unwrap();
    assert_eq!(
        a.scan_raw_records::<Dirent>(&s, &e, ScanLimit::Count(100))
            .await
            .unwrap()
            .len(),
        3
    );
    a.store_record(&dent(5, "four", 4)).await.unwrap();
    let (r, _) = txn!(b, {
        b.store_record(&dent(5, "by-b-2", 10)).await.map_err(BloomFsError::from)
    });
    r.unwrap();
    assert_eq!(
        a.scan_raw_records::<Dirent>(&s, &e, ScanLimit::Count(100))
            .await
            .unwrap()
            .len(),
        5,
        "READ COMMITTED: the second scan sees B's row"
    );
    let err = a
        .commit()
        .await
        .expect_err("B's row appeared between A's two scans: the first scan's check must fail the commit");
    assert!(err.is_retryable(), "{err}");
    a.rollback().await.ok();
    b.drop_schema().await.unwrap();
}

/// (c) the quota re-check path: data writes, the Chunk-index scan of `quota_end` (sends them early), another write of the same file (scans the chunks again), the scan
/// again, commit: one attempt, and the data is there.
#[tokio::test(flavor = "current_thread")]
async fn data_writes_interleaved_with_the_quota_index_scan_commit_at_once() {
    let Some(dsn) = test_dsn() else { return };
    let (schema, mut a, _v) = setup(&dsn, "rsc").await;
    let ino = make_file(&mut a, &schema, "big").await;
    let data = vec![7u8; 300_000];
    let (r, tries) = txn!(a, {
        let v = fsops::branch_view(&a, &schema, "main").await?;
        fsops::write(&mut a, &v, ino, 0, &data).await?;
        fsops::ext_bytes(&a).await?;
        fsops::write(&mut a, &v, ino, 100_000, b"overwrite in the middle").await?;
        fsops::ext_bytes(&a).await?;
        Ok::<(), BloomFsError>(())
    });
    r.unwrap();
    assert_eq!(
        tries, 1,
        "a writer does not conflict with its own writes sent early by the quota scan"
    );
    let (got, _) = txn!(a, {
        let v = fsops::branch_view(&a, &schema, "main").await?;
        fsops::read(&a, &v, ino, 99_998, 27).await
    });
    let got = got.unwrap().0;
    assert_eq!(&got[..2], &[7, 7]);
    assert_eq!(&got[2..25], b"overwrite in the middle");
    assert_eq!(&got[25..], &[7, 7]);
    a.drop_schema().await.unwrap();
}

/// The range check is exact (no hash): the range must hold exactly the (key, version) pairs the read returned. Scanned rows are validated by
/// the range check alone (not as point reads), so a version-only change of one row, made behind the store's back, isolates it.
#[tokio::test(flavor = "current_thread")]
async fn the_range_check_compares_exact_keys_and_versions() {
    use bloom_fs_store::ScanLimit;
    let Some(dsn) = test_dsn() else { return };
    let (schema, mut a, _v) = setup(&dsn, "rex").await;
    let mut b = open(&dsn, &schema).await;
    let (r, _) = txn!(b, {
        for n in ["a", "b", "c"] {
            b.store_record(&dent(7, n, 70)).await?;
        }
        Ok::<(), BloomFsError>(())
    });
    r.unwrap();
    let (s, e) = dir_range(7);
    let bump =
        |name: &'static str| format!("UPDATE \"{schema}\".\"dirent\" SET ver = ver + 1 WHERE k1 = 7 AND k2 = '{name}'");
    // 1. one scanned row changes version (same keys, same count): the commit fails
    a.begin().await.unwrap();
    assert_eq!(
        a.scan_raw_records::<Dirent>(&s, &e, ScanLimit::Count(100))
            .await
            .unwrap()
            .len(),
        3
    );
    assert_eq!(b.client().execute(&bump("b"), &[]).await.unwrap(), 1);
    a.store_record(&dent(6, "elsewhere-1", 71)).await.unwrap();
    let err = a
        .commit()
        .await
        .expect_err("a scanned row changed version: the commit must fail");
    assert!(err.is_retryable(), "{err}");
    a.rollback().await.ok();
    // 2. the same read with nothing changed since: the commit succeeds
    a.begin().await.unwrap();
    assert_eq!(
        a.scan_raw_records::<Dirent>(&s, &e, ScanLimit::Count(100))
            .await
            .unwrap()
            .len(),
        3
    );
    a.store_record(&dent(6, "elsewhere-2", 72)).await.unwrap();
    a.commit().await.expect("an unchanged range commits");
    // 3. a read cut by its limit (a, b) is checked up to its last key: a change past it commits, a change inside it fails
    a.begin().await.unwrap();
    assert_eq!(
        a.scan_raw_records::<Dirent>(&s, &e, ScanLimit::Count(2))
            .await
            .unwrap()
            .len(),
        2
    );
    assert_eq!(b.client().execute(&bump("c"), &[]).await.unwrap(), 1);
    a.store_record(&dent(6, "elsewhere-3", 73)).await.unwrap();
    a.commit()
        .await
        .expect("a change past the last key read is outside the range read");
    a.begin().await.unwrap();
    assert_eq!(
        a.scan_raw_records::<Dirent>(&s, &e, ScanLimit::Count(2))
            .await
            .unwrap()
            .len(),
        2
    );
    assert_eq!(b.client().execute(&bump("a"), &[]).await.unwrap(), 1);
    a.store_record(&dent(6, "elsewhere-4", 74)).await.unwrap();
    let err = a
        .commit()
        .await
        .expect_err("a change inside the range read must fail the commit");
    assert!(err.is_retryable(), "{err}");
    a.rollback().await.ok();
    a.drop_schema().await.unwrap();
}

/// (d) another transaction deletes one row of the range and inserts another (both at version 0): the count and the sum of versions are unchanged, the range is not.
#[tokio::test(flavor = "current_thread")]
async fn a_delete_plus_an_insert_in_a_scanned_range_is_a_conflict_even_when_count_and_versions_match() {
    use bloom_fs_store::ScanLimit;
    let Some(dsn) = test_dsn() else { return };
    let (schema, mut a, _v) = setup(&dsn, "rsd").await;
    let mut b = open(&dsn, &schema).await;
    let (r, _) = txn!(b, {
        b.store_record(&dent(5, "a", 1)).await.map_err(BloomFsError::from)
    });
    r.unwrap();
    let (s, e) = dir_range(5);
    a.begin().await.unwrap();
    assert_eq!(
        a.scan_raw_records::<Dirent>(&s, &e, ScanLimit::Count(100))
            .await
            .unwrap()
            .len(),
        1
    );
    let (r, _) = txn!(b, {
        b.delete_record(&dent(5, "a", 1)).await?;
        b.store_record(&dent(5, "b", 2)).await?;
        Ok::<(), BloomFsError>(())
    });
    r.unwrap();
    a.store_record(&dent(6, "elsewhere", 3)).await.unwrap();
    let err = a
        .commit()
        .await
        .expect_err("the range A read changed (a renamed to b): the commit must fail");
    assert!(err.is_retryable(), "{err}");
    a.rollback().await.ok();
    b.drop_schema().await.unwrap();
}

/// (e) a key a scan saw ABSENT, written or deleted later by the same transaction without a point read: another transaction's insert of that key in between is a conflict,
/// never silently overwritten or deleted. A key beyond the last key of a LIMITED scan is outside what it read: a blind write there stays blind.
#[tokio::test(flavor = "current_thread")]
async fn a_key_seen_absent_by_a_scan_is_not_overwritten_or_deleted_when_another_transaction_inserted_it() {
    use bloom_fs_store::ScanLimit;
    let Some(dsn) = test_dsn() else { return };
    let (schema, mut a, _v) = setup(&dsn, "rse").await;
    let mut b = open(&dsn, &schema).await;
    let (r, _) = txn!(b, {
        b.store_record(&dent(7, "seed", 1)).await?;
        b.store_record(&dent(8, "seed", 1)).await?;
        Ok::<(), BloomFsError>(())
    });
    r.unwrap();
    // write
    let (s, e) = dir_range(7);
    a.begin().await.unwrap();
    assert_eq!(
        a.scan_raw_records::<Dirent>(&s, &e, ScanLimit::Count(100))
            .await
            .unwrap()
            .len(),
        1
    );
    let (r, _) = txn!(b, {
        b.store_record(&dent(7, "k", 42)).await.map_err(BloomFsError::from)
    });
    r.unwrap();
    a.store_record(&dent(7, "k", 43)).await.unwrap();
    let err = a
        .commit()
        .await
        .expect_err("A saw k absent, B created it: A's write of k must conflict");
    assert!(err.is_retryable(), "{err}");
    a.rollback().await.ok();
    assert_eq!(dent_ino(&mut b, 7, "k").await, Some(42), "B's row is not overwritten");
    // delete
    let (s, e) = dir_range(8);
    a.begin().await.unwrap();
    assert_eq!(
        a.scan_raw_records::<Dirent>(&s, &e, ScanLimit::Count(100))
            .await
            .unwrap()
            .len(),
        1
    );
    let (r, _) = txn!(b, {
        b.store_record(&dent(8, "k", 44)).await.map_err(BloomFsError::from)
    });
    r.unwrap();
    a.delete_record(&dent(8, "k", 0)).await.unwrap();
    a.store_record(&dent(9, "elsewhere", 5)).await.unwrap();
    let err = a
        .commit()
        .await
        .expect_err("A saw k absent, B created it: A's delete of k must conflict");
    assert!(err.is_retryable(), "{err}");
    a.rollback().await.ok();
    assert_eq!(dent_ino(&mut b, 8, "k").await, Some(44), "B's row is not deleted");
    // beyond the last key of a limited scan: blind (the scan did not read there)
    let (s, e) = dir_range(7);
    a.begin().await.unwrap();
    assert_eq!(
        a.scan_raw_records::<Dirent>(&s, &e, ScanLimit::Count(1)).await.unwrap()[0].name,
        "k"
    );
    let (r, _) = txn!(b, {
        b.store_record(&dent(7, "zz", 46)).await.map_err(BloomFsError::from)
    });
    r.unwrap();
    a.store_record(&dent(7, "zz", 47)).await.unwrap();
    a.commit()
        .await
        .expect("zz is beyond the last key the limited scan read: no conflict, a blind write");
    assert_eq!(dent_ino(&mut b, 7, "zz").await, Some(47));
    b.drop_schema().await.unwrap();
}

/// A duplicate Batch (same session and batch_seq, sent twice at once): the copy that read the seq marker before the first copy committed runs its ops against the first copy's
/// effects and fails (ENOENT). That errno must never be the answer: the recheck of its reads (the marker changed) turns it into a conflict, and the redo answers `replayed`. An
/// errno whose reads still hold stands as it is.
#[tokio::test(flavor = "current_thread")]
async fn a_duplicate_batch_that_read_the_marker_before_the_first_copy_committed_ends_replayed() {
    use bloom_fs_core::model::Session;
    let Some(dsn) = test_dsn() else { return };
    let (schema, mut a, _v) = setup(&dsn, "dupb").await;
    let mut b = open(&dsn, &schema).await;
    make_file(&mut a, &schema, "victim").await;
    let ops = vec![fsops::BatchOp::Unlink {
        parent: ROOT_INO,
        name: "victim".into(),
    }];
    // the duplicate reads the marker (absent) ...
    a.begin().await.unwrap();
    let va = fsops::branch_view(&a, &schema, "main").await.unwrap();
    assert!(
        a.load_record::<Session>(&Session::key("main#c1".into()).unwrap(), RecordReadMode::Serializable)
            .await
            .unwrap()
            .is_none()
    );
    // ... the first copy runs and commits ...
    let (r, _) = txn!(b, {
        let v = fsops::branch_view(&b, &schema, "main").await?;
        fsops::batch(&mut b, &v, "main#c1", 1, 0, &ops, 0).await
    });
    assert!(!r.unwrap().replayed);
    // ... the duplicate's op meets the first copy's effect: this errno is what the server answered before the recheck existed
    let Err(err) = fsops::batch(&mut a, &va, "main#c1", 1, 0, &ops, 0).await else {
        panic!("the duplicate's unlink must find the name gone")
    };
    assert!(matches!(err, BloomFsError::BatchOp { errno: 2, .. }), "{err:?}");
    let re = a
        .recheck_and_rollback()
        .await
        .expect_err("the marker the duplicate read changed: its error must become a conflict");
    assert!(re.is_retryable(), "{re}");
    let (r, tries) = txn!(a, {
        let v = fsops::branch_view(&a, &schema, "main").await?;
        fsops::batch(&mut a, &v, "main#c1", 1, 0, &ops, 0).await
    });
    assert!(r.unwrap().replayed, "the redo sees the marker: replayed");
    assert_eq!(tries, 1);
    // nothing changed: the errno stands (the recheck passes and rolls back)
    a.begin().await.unwrap();
    let va = fsops::branch_view(&a, &schema, "main").await.unwrap();
    let err = fsops::unlink(&mut a, &va, ROOT_INO, "never-there")
        .await
        .expect_err("no such name");
    assert!(matches!(err, BloomFsError::Errno(2)), "{err:?}");
    a.recheck_and_rollback()
        .await
        .expect("nothing the unlink read changed: its errno is the answer");
    b.drop_schema().await.unwrap();
}

/// DSN of the PostgreSQL the tests run against (BLOOMD_TEST_PG_URL, a libpq URL or key=value string). Unset: the test is skipped WITH a message, and cargo still counts it as passed (read the output).
/// A read the store cannot re-check at commit is refused, never silently unchecked: a serializable reverse scan, a serializable index
/// scan. Snapshot reads work in both directions (reverse = descending order).
#[tokio::test(flavor = "current_thread")]
async fn reads_the_commit_cannot_recheck_are_refused_when_serializable() {
    use bloom_fs_store::{
        ElementOwned, RawScanEndKey, RawScanStartKey, RecordError, ScanLimit, ScanProperty, TupleRange,
    };
    let Some(dsn) = test_dsn() else { return };
    let (schema, mut a, _v) = setup(&dsn, "rev").await;
    let (r, _) = txn!(a, {
        for n in ["a", "b", "c"] {
            a.store_record(&dent(9, n, 90)).await?;
        }
        a.store_record(&dent(8, "x", 80)).await?;
        Ok::<(), BloomFsError>(())
    });
    r.unwrap();
    let range = || {
        (
            RawScanStartKey::From(vec![ElementOwned::Int(1), ElementOwned::Int(9)]),
            RawScanEndKey::KeyPrefix(vec![ElementOwned::Int(1), ElementOwned::Int(9)]),
        )
    };
    let names = |v: Vec<(Dirent, i64)>| v.into_iter().map(|(d, _)| d.name).collect::<Vec<_>>();
    a.begin().await.unwrap();
    let (s, e) = range();
    let refused = a
        .scan_raw_records_sized::<Dirent>(
            &s,
            &e,
            ScanLimit::Count(10),
            RecordReadMode::Serializable,
            ScanProperty::Reverse,
        )
        .await;
    assert!(
        matches!(refused, Err(RecordError::UnsupportedRead(_))),
        "serializable reverse scan: {refused:?}"
    );
    let fwd = a
        .scan_raw_records_sized::<Dirent>(
            &s,
            &e,
            ScanLimit::Count(10),
            RecordReadMode::Serializable,
            ScanProperty::Forward,
        )
        .await
        .unwrap();
    assert_eq!(names(fwd), ["a", "b", "c"]);
    let rev = a
        .scan_raw_records_sized::<Dirent>(
            &s,
            &e,
            ScanLimit::Count(2),
            RecordReadMode::Snapshot,
            ScanProperty::Reverse,
        )
        .await
        .unwrap();
    assert_eq!(
        names(rev),
        ["c", "b"],
        "a snapshot reverse scan, limited: the last rows, descending"
    );
    let idx = bloom_fs_core::model::dir_mtime_index();
    let refused = a
        .scan_index(
            &idx,
            &TupleRange::new_empty(),
            ScanLimit::Unbounded,
            ScanProperty::Forward,
            RecordReadMode::Serializable,
        )
        .await;
    assert!(
        matches!(refused, Err(RecordError::UnsupportedRead(_))),
        "serializable index scan: {refused:?}"
    );
    let up = a
        .scan_index(
            &idx,
            &TupleRange::new_empty(),
            ScanLimit::Unbounded,
            ScanProperty::Forward,
            RecordReadMode::Snapshot,
        )
        .await
        .unwrap();
    let down = a
        .scan_index(
            &idx,
            &TupleRange::new_empty(),
            ScanLimit::Unbounded,
            ScanProperty::Reverse,
            RecordReadMode::Snapshot,
        )
        .await
        .unwrap();
    assert!(up.len() >= 2, "one group per directory (8 and 9 at least): {up:?}");
    assert_eq!(
        down.iter().map(|r| r.key.clone()).collect::<Vec<_>>(),
        up.iter().rev().map(|r| r.key.clone()).collect::<Vec<_>>(),
        "reverse = the same groups, descending"
    );
    a.rollback().await.unwrap();
    a.drop_schema().await.unwrap();
}

fn test_dsn() -> Option<String> {
    let v = std::env::var("BLOOMD_TEST_PG_URL").ok();
    if v.is_none() {
        eprintln!("SKIPPED: BLOOMD_TEST_PG_URL is not set (needs a PostgreSQL, see docs/TESTING.md)");
    }
    v
}

fn begin_name(b: &bloom_fs_core::merge::Begin) -> &'static str {
    use bloom_fs_core::merge::Begin;
    match b {
        Begin::UpToDate => "up_to_date",
        Begin::FastForward { .. } => "fast_forward",
        Begin::Job(_) => "three_way",
        Begin::Ambiguous(_) => "ambiguous",
    }
}

/// Merge decision (`merge::begin`): repeating a merge that was already applied is UP TO DATE (nothing committed), never another fast-forward or an empty three-way merge:
/// (1) after a fast-forward whose source deleted a file: the source's new head holds only bookkeeping (orphan rows moved there by the commit, the sweeper's inode tombstones);
/// (2) after a three-way merge: the target's history holds the source's commit. A real write on the source is still merged.
#[tokio::test(flavor = "current_thread")]
async fn a_repeated_merge_is_up_to_date_not_a_new_merge() {
    use bloom_fs_core::merge::{self, Begin};
    use bloom_fs_core::model::{Branch, Orphan};
    let Some(dsn) = test_dsn() else { return };
    let (schema, mut s, _) = setup(&dsn, "redo").await;
    let vol = format!("redo{}", std::process::id()); // the commit / layer caches are per volume name: one of its own
    macro_rules! view {
        ($b:expr) => {
            txn!(s, { fsops::branch_view(&s, &vol, $b).await }).0.unwrap()
        };
    }
    macro_rules! begin {
        () => {
            txn!(s, { merge::begin(&mut s, &vol, "exp", "main", false).await })
                .0
                .unwrap()
        };
    }
    macro_rules! branch {
        ($b:expr) => {
            txn!(s, {
                Ok::<_, BloomFsError>(
                    s.load_record::<Branch>(&Branch::key($b.to_string())?, RecordReadMode::Serializable)
                        .await?
                        .unwrap(),
                )
            })
            .0
            .unwrap()
        };
    }
    let vm = view!("main");
    txn!(s, {
        fsops::create(&mut s, &vm, ROOT_INO, "f", 0o100644, 0, 0, true).await
    })
    .0
    .unwrap();
    txn!(s, { fsops::create_branch(&mut s, "main", "exp").await })
        .0
        .unwrap();
    let ve = view!("exp");
    txn!(s, {
        fsops::create(&mut s, &ve, ROOT_INO, "g", 0o100644, 0, 0, true).await
    })
    .0
    .unwrap();
    txn!(s, { fsops::unlink(&mut s, &ve, ROOT_INO, "f").await }).0.unwrap();
    assert_eq!(
        begin_name(&begin!()),
        "fast_forward",
        "first merge: the target did not move since the fork"
    );
    // what a deletion leaves in the source's NEW head after that commit: the orphan row (moved by the commit) and, once reaped, the sweeper's tombstone of the inode
    let head = branch!("exp").head_layer;
    txn!(s, {
        s.store_record(&Orphan {
            layer: head,
            ino: 4242,
            since_ns: 1,
            size: 0,
        })
        .await?;
        s.store_record(&Inode {
            layer: head,
            ino: 4242,
            mode: 0,
            uid: 0,
            gid: 0,
            size: 0,
            nlink: -1,
            atime_ns: 1,
            mtime_ns: 1,
            ctime_ns: 1,
            crtime_ns: 1,
            generation: 0,
            rdev: 0,
            symlink: String::new(),
        })
        .await?;
        Ok::<_, BloomFsError>(())
    })
    .0
    .unwrap();
    let (bm, be) = (branch!("main"), branch!("exp"));
    for i in 0..3 {
        assert_eq!(
            begin_name(&begin!()),
            "up_to_date",
            "repeat #{i} after a fast-forward (source head: orphan row + tombstone only)"
        );
    }
    assert_eq!(
        (branch!("main").base_commit, branch!("exp").base_commit),
        (bm.base_commit, be.base_commit),
        "an up-to-date merge commits nothing"
    );
    // both sides write: a real three-way merge, applied to the end
    let (vm, ve) = (view!("main"), view!("exp"));
    txn!(s, {
        fsops::create(&mut s, &vm, ROOT_INO, "m", 0o100644, 0, 0, true).await
    })
    .0
    .unwrap();
    txn!(s, {
        fsops::create(&mut s, &ve, ROOT_INO, "e", 0o100644, 0, 0, true).await
    })
    .0
    .unwrap();
    let job = match begin!() {
        Begin::Job(j) => *j,
        b => panic!("both sides changed: a three-way merge expected, got {}", begin_name(&b)),
    };
    let mut pl = merge::Planner::new(job.clone());
    loop {
        let out = txn!(s, { pl.step(&s).await }).0.unwrap();
        if !pl.absorb(out).unwrap() {
            break;
        }
    }
    assert!(pl.conflicts.is_empty(), "no conflict expected");
    let (work, mut pos) = (pl.work.clone(), (0usize, 0i64));
    while pos.0 < work.len() {
        pos = txn!(s, { merge::apply_step(&mut s, &job, &work, pos).await })
            .0
            .unwrap();
    }
    txn!(s, { merge::finish(&mut s, &job).await }).0.unwrap();
    let vm = view!("main");
    assert!(
        txn!(s, { fsops::lookup(&s, &vm, ROOT_INO, "e").await }).0.is_ok(),
        "the source's file arrived"
    );
    for i in 0..3 {
        assert_eq!(
            begin_name(&begin!()),
            "up_to_date",
            "repeat #{i} after a three-way merge"
        );
    }
    // a real change on the source is merged again
    let ve = view!("exp");
    txn!(s, {
        fsops::create(&mut s, &ve, ROOT_INO, "h", 0o100644, 0, 0, true).await
    })
    .0
    .unwrap();
    match begin!() {
        Begin::UpToDate => panic!("a new file on the source is not up to date"),
        Begin::Job(j) => txn!(s, { merge::abort(&mut s, &j).await }).0.unwrap(),
        _ => {}
    }
    let _ = schema;
    s.drop_schema().await.unwrap();
}

/// A target whose own layers hold only BOOKKEEPING since the fork (orphan rows a commit moved into its head, the sweeper's tombstones) has no real change: the merge
/// fast-forwards (it was a three-way merge before), carries those rows into the target's new head, and reports what it brought in `changed` (changed_paths).
#[tokio::test(flavor = "current_thread")]
async fn a_target_with_only_bookkeeping_fast_forwards_with_changed_paths() {
    use bloom_fs_core::merge::{self, Begin};
    use bloom_fs_core::model::{Branch, Orphan};
    let Some(dsn) = test_dsn() else { return };
    let (_schema, mut s, _) = setup(&dsn, "ffbk").await;
    let vol = format!("ffbk{}", std::process::id());
    macro_rules! view {
        ($b:expr) => {
            txn!(s, { fsops::branch_view(&s, &vol, $b).await }).0.unwrap()
        };
    }
    macro_rules! branch {
        ($b:expr) => {
            txn!(s, {
                Ok::<_, BloomFsError>(
                    s.load_record::<Branch>(&Branch::key($b.to_string())?, RecordReadMode::Serializable)
                        .await?
                        .unwrap(),
                )
            })
            .0
            .unwrap()
        };
    }
    txn!(s, { fsops::create_branch(&mut s, "main", "exp").await })
        .0
        .unwrap();
    // main's head after the fork: only an orphan row and a tombstone (what the fork's commit and the sweeper leave when main had deleted a file)
    let head = branch!("main").head_layer;
    txn!(s, {
        s.store_record(&Orphan {
            layer: head,
            ino: 777,
            since_ns: 1,
            size: 0,
        })
        .await?;
        s.store_record(&Inode {
            layer: head,
            ino: 778,
            mode: 0,
            uid: 0,
            gid: 0,
            size: 0,
            nlink: -1,
            atime_ns: 1,
            mtime_ns: 1,
            ctime_ns: 1,
            crtime_ns: 1,
            generation: 0,
            rdev: 0,
            symlink: String::new(),
        })
        .await?;
        Ok::<_, BloomFsError>(())
    })
    .0
    .unwrap();
    let ve = view!("exp");
    txn!(s, {
        fsops::create(&mut s, &ve, ROOT_INO, "a", 0o100644, 0, 0, true).await
    })
    .0
    .unwrap();
    txn!(s, {
        fsops::create(&mut s, &ve, ROOT_INO, "b", 0o100644, 0, 0, true).await
    })
    .0
    .unwrap();
    match txn!(s, { merge::begin(&mut s, &vol, "exp", "main", false).await })
        .0
        .unwrap()
    {
        Begin::FastForward { changed, .. } => assert!(
            changed >= 2,
            "changed_paths counts the 2 new files (names and inodes): {changed}"
        ),
        b => panic!(
            "main has no real change since the fork: a fast-forward expected, got {}",
            begin_name(&b)
        ),
    }
    let new_head = branch!("main").head_layer;
    assert_ne!(new_head, head);
    let (orphan, tomb) = txn!(s, {
        Ok::<_, BloomFsError>((
            s.load_record::<Orphan>(&Orphan::key(new_head, 777)?, RecordReadMode::Serializable)
                .await?
                .is_some(),
            s.load_record::<Inode>(&Inode::key(new_head, 778)?, RecordReadMode::Serializable)
                .await?
                .map(|i| i.nlink),
        ))
    })
    .0
    .unwrap();
    assert!(
        orphan && tomb == Some(-1),
        "the target's orphan row and tombstone moved into its new head: {orphan} {tomb:?}"
    );
    let vm = view!("main");
    assert!(
        txn!(s, { fsops::lookup(&s, &vm, ROOT_INO, "a").await }).0.is_ok(),
        "the source's files are on main"
    );
    s.drop_schema().await.unwrap();
}
