//! Direct transfer to the object store (presigned URLs): the HTTP client against an in-process S3-like fake (PUT / GET with Range / keep-alive, with fault injection).
// test code: clippy.toml's allow-unwrap-in-tests only covers #[test] fns and cfg(test) modules
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::todo,
    clippy::unimplemented
)]
use bloom_fs::direct::*;
mod common;
use common::s3fake::*;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn fast() -> Cfg {
    Cfg {
        backoff: vec![5, 5, 5, 5, 5],
        ..Cfg::default()
    }
}
fn data(n: usize, seed: u8) -> Vec<u8> {
    (0..n)
        .map(|i| {
            (i as u8)
                .wrapping_mul(31)
                .wrapping_add(seed)
                .wrapping_add((i >> 8) as u8)
        })
        .collect()
}
fn url(f: &Fake, k: &str) -> String {
    format!("{}/{k}?X-Amz-Signature=SECRETSIG", f.addr)
}

#[test]
fn put_get_roundtrip_keepalive_and_ranged() {
    let f = fake();
    let t = Arc::new(Transport::new(fast()));
    let d = data(4_200_000, 1);
    t.put(&url(&f, "v/a"), &[], &d).unwrap();
    assert_eq!(f.store.lock().unwrap()["/v/a"], d);
    assert_eq!(t.get(&url(&f, "v/a"), &[], 0, 0).unwrap(), d);
    assert_eq!(t.get(&url(&f, "v/a"), &[], 30_000, 60_000).unwrap(), d[30_000..90_000]);
    assert_eq!(t.get(&url(&f, "v/a"), &[], 4_199_999, 1).unwrap(), d[4_199_999..]);
    assert_eq!(f.conns.load(SeqCst), 1, "one keep-alive connection for 4 requests");
    assert!(t.st.reused.load(SeqCst) >= 3);
    // the object key in the log carries no query (what the fake logs is the request line; the CLIENT never logs it)
}
#[test]
fn retries_transient_statuses_with_the_same_body() {
    let f = fake();
    let t = Transport::new(fast());
    let d = data(100_000, 2);
    *f.f.fail_status.lock().unwrap() = vec![503, 500, 429];
    t.put(&url(&f, "v/b"), &[], &d).unwrap();
    assert_eq!(f.store.lock().unwrap()["/v/b"], d);
    assert_eq!(t.st.retries.load(SeqCst), 3);
    *f.f.fail_status.lock().unwrap() = vec![503; 9];
    let e = t.put(&url(&f, "v/c"), &[], &d).unwrap_err();
    assert_eq!(e.kind, Kind::Transient);
    assert_eq!(t.st.requests.load(SeqCst), 4 + 5, "attempt budget is 5 per call");
    assert!(
        !e.msg.contains("SECRETSIG") && !e.to_string().contains("Signature"),
        "{e}"
    );
}
#[test]
fn expired_and_forbidden_and_missing_are_not_retried() {
    let f = fake();
    let t = Transport::new(fast());
    f.f.expired.store(1, SeqCst);
    let r0 = t.st.requests.load(SeqCst);
    let e = t.put(&url(&f, "v/x"), &[], b"abc").unwrap_err();
    assert_eq!(e.kind, Kind::Expired);
    assert_eq!(t.st.requests.load(SeqCst) - r0, 1);
    let e = t.put(&url(&f, "v/deny"), &[], b"abc").unwrap_err();
    assert_eq!(e.kind, Kind::Permanent);
    assert!(!e.msg.contains("SECRETSIG"));
    let e = t.get(&url(&f, "v/none"), &[], 0, 0).unwrap_err();
    assert_eq!(e.kind, Kind::NotFound);
}
#[test]
fn cut_download_is_resumed_with_a_range() {
    let f = fake();
    let t = Transport::new(fast());
    let d = data(1_000_000, 3);
    t.put(&url(&f, "v/r"), &[], &d).unwrap();
    *f.f.cut_after.lock().unwrap() = Some(400_000);
    assert_eq!(t.get(&url(&f, "v/r"), &[], 0, 0).unwrap(), d);
    assert_eq!(t.st.resumes.load(SeqCst), 1);
    assert!(f.log.lock().unwrap().len() >= 3);
    *f.f.cut_after.lock().unwrap() = Some(10_000);
    assert_eq!(
        t.get(&url(&f, "v/r"), &[], 100_000, 300_000).unwrap(),
        d[100_000..400_000]
    );
    assert_eq!(t.st.resumes.load(SeqCst), 2);
}
#[test]
fn server_that_ignores_range_and_chunked_encoding_work() {
    let f = fake();
    let t = Transport::new(fast());
    let d = data(300_000, 4);
    t.put(&url(&f, "v/n"), &[], &d).unwrap();
    *f.f.no_range.lock().unwrap() = true;
    assert_eq!(t.get(&url(&f, "v/n"), &[], 60_000, 30_000).unwrap(), d[60_000..90_000]);
    assert_eq!(t.get(&url(&f, "v/n"), &[], 0, 0).unwrap(), d);
    *f.f.no_range.lock().unwrap() = false;
    *f.f.chunked.lock().unwrap() = true;
    assert_eq!(t.get(&url(&f, "v/n"), &[], 0, 0).unwrap(), d);
    assert_eq!(t.get(&url(&f, "v/n"), &[], 30_000, 30_000).unwrap(), d[30_000..60_000]);
    // and the pooled connection is still sane after a truncated-by-us read
    *f.f.chunked.lock().unwrap() = false;
    assert_eq!(t.get(&url(&f, "v/n"), &[], 0, 0).unwrap(), d);
}
#[test]
fn stale_pooled_connection_is_replaced_silently() {
    let f = fake();
    let t = Transport::new(fast());
    *f.f.close_after.lock().unwrap() = true; // the server answers and closes while we think it is keep-alive? (Connection: close is honoured)
    t.put(&url(&f, "v/s"), &[], b"one").unwrap();
    t.put(&url(&f, "v/s"), &[], b"two").unwrap();
    assert_eq!(f.store.lock().unwrap()["/v/s"], b"two");
    assert_eq!(
        t.st.retries.load(SeqCst),
        0,
        "no retry counted for a dead idle connection"
    );
}
#[test]
fn verification_catches_a_flipped_bit_and_retries_once() {
    let f = fake();
    let t = Arc::new(Transport::new(fast()));
    let d = data(90_000, 5);
    t.put(&url(&f, "v/h"), &[], &d).unwrap();
    let crcs: Vec<u32> = d.chunks(30_000).map(crc32c).collect();
    let sha = sha256(&d);
    assert_eq!(
        t.get_verified(&url(&f, "v/h"), &[], 0, 0, 30_000, &crcs, Some(&sha))
            .unwrap(),
        d
    );
    *f.f.corrupt.lock().unwrap() = true;
    let e = t
        .get_verified(&url(&f, "v/h"), &[], 0, 0, 30_000, &crcs, Some(&sha))
        .unwrap_err();
    assert_eq!(e.kind, Kind::Corrupt);
    assert_eq!(t.st.corrupt.load(SeqCst), 2, "one fresh download, then give up");
    // ranged slice with crc of just that slice
    *f.f.corrupt.lock().unwrap() = false;
    assert_eq!(
        t.get_verified(&url(&f, "v/h"), &[], 30_000, 30_000, 30_000, &crcs[1..2], None)
            .unwrap(),
        d[30_000..60_000]
    );
    *f.f.corrupt.lock().unwrap() = true;
    assert_eq!(
        t.get_verified(&url(&f, "v/h"), &[], 30_000, 30_000, 30_000, &crcs[1..2], None)
            .unwrap_err()
            .kind,
        Kind::Corrupt
    );
}
#[test]
fn hedged_get_beats_a_slow_first_request() {
    let f = fake();
    let t = Arc::new(Transport::new(Cfg {
        hedge: Duration::from_millis(100),
        ..fast()
    }));
    let d = data(50_000, 6);
    t.put(&url(&f, "v/g"), &[], &d).unwrap();
    f.f.slow_ms.store(1500, SeqCst);
    f.f.slow_n.store(1, SeqCst);
    let t0 = std::time::Instant::now();
    assert_eq!(t.get_hedged(&url(&f, "v/g"), &[], 0, 0).unwrap(), d);
    assert!(t0.elapsed() < Duration::from_millis(1000), "{:?}", t0.elapsed());
    assert_eq!(t.st.hedges.load(SeqCst), 1);
}
#[test]
fn parallel_window_respects_par_and_memory_cap() {
    let f = fake();
    let t = Arc::new(Transport::new(fast()));
    let bufs: Vec<Vec<u8>> = (0..12).map(|i| data(1_000_000, i as u8)).collect();
    let gate = MemGate::new(3_000_000);
    // track the high-water mark of the gate through a watcher thread
    let peak = Arc::new(AtomicU64::new(0));
    let stop = Arc::new(AtomicUsize::new(0));
    let g2 = Arc::new(MemGate::new(3_000_000));
    let _ = &gate;
    let (p2, s2, g3) = (peak.clone(), stop.clone(), g2.clone());
    let w = std::thread::spawn(move || {
        while s2.load(SeqCst) == 0 {
            p2.fetch_max(g3.in_use(), SeqCst);
            std::thread::sleep(Duration::from_millis(1));
        }
    });
    let jobs = bufs
        .iter()
        .enumerate()
        .map(|(i, b)| PutJob {
            url: url(&f, &format!("v/p{i}")),
            headers: vec![],
            data: b,
        })
        .collect();
    let r = put_all(&t, jobs, 6, &g2);
    stop.store(1, SeqCst);
    w.join().unwrap();
    assert!(r.iter().all(|x| x.is_ok()));
    assert!(peak.load(SeqCst) <= 3_000_000, "peak {}", peak.load(SeqCst));
    for (i, b) in bufs.iter().enumerate() {
        assert_eq!(&f.store.lock().unwrap()[&format!("/v/p{i}")], b);
    }
    let gets = (0..12)
        .map(|i| GetJob {
            url: url(&f, &format!("v/p{i}")),
            headers: vec![],
            off: 0,
            len: 0,
            chunk: 30_000,
            crcs: vec![],
            sha: Some(sha256(&bufs[i]).to_vec()),
        })
        .collect();
    let r = get_all(&t, gets, 6, &g2);
    for (i, x) in r.into_iter().enumerate() {
        assert_eq!(x.unwrap(), bufs[i]);
    }
    assert_eq!(g2.in_use(), 0);
}
#[test]
fn expired_url_in_a_window_is_reported_per_job() {
    let f = fake();
    let t = Transport::new(fast());
    let gate = MemGate::new(8_000_000);
    f.f.expired.store(2, SeqCst);
    let jobs = (0..4)
        .map(|i| PutJob {
            url: url(&f, &format!("v/e{i}")),
            headers: vec![],
            data: b"hello",
        })
        .collect();
    let r = put_all(&t, jobs, 1, &gate);
    assert_eq!(
        r.iter()
            .filter(|x| matches!(x, Err(e) if e.kind == Kind::Expired))
            .count(),
        2
    );
    assert_eq!(r.iter().filter(|x| x.is_ok()).count(), 2);
}
#[test]
fn headers_from_the_server_are_sent_verbatim_and_host_is_not_overridable() {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let h = std::thread::spawn(move || {
        let (mut s, _) = l.accept().unwrap();
        let r = read_req(&mut s).unwrap();
        reply(&mut s, 200, "", b"", false);
        r
    });
    let t = Transport::new(fast());
    t.put(
        &format!("http://127.0.0.1:{port}/k?s=1"),
        &[
            ("x-amz-acl".into(), "private".into()),
            ("Content-Length".into(), "3".into()),
            ("Host".into(), "evil".into()),
            ("x-bad\r\nInjected".into(), "1".into()),
        ],
        b"abc",
    )
    .unwrap();
    let (m, p, hd, body) = h.join().unwrap();
    assert_eq!(
        (m.as_str(), p.as_str(), body.as_slice()),
        ("PUT", "/k?s=1", &b"abc"[..])
    );
    assert!(hd.iter().any(|x| x.0 == "x-amz-acl" && x.1 == "private"));
    assert!(!hd.iter().any(|x| x.1 == "evil" || x.0.contains("injected")));
    assert_eq!(hd.iter().filter(|x| x.0 == "content-length").count(), 1);
}
#[test]
#[ignore = "needs outbound https (rustls + webpki-roots path)"]
fn https_live() {
    let t = Transport::new(Cfg::default());
    let b = t.get("https://index.crates.io/config.json", &[], 0, 0).unwrap();
    assert!(String::from_utf8_lossy(&b).contains("dl"));
}
#[test]
fn hedged_put_beats_a_stalled_first_request_and_counts_the_win_and_the_latency() {
    let f = fake();
    let t = Arc::new(Transport::new(Cfg {
        hedge: Duration::from_millis(100),
        ..fast()
    }));
    let d = data(300_000, 7);
    f.f.slow_ms.store(1500, SeqCst);
    f.f.slow_n.store(1, SeqCst);
    let t0 = std::time::Instant::now();
    t.put_hedged(&url(&f, "v/p"), &[], &d).unwrap();
    assert!(t0.elapsed() < Duration::from_millis(1000), "{:?}", t0.elapsed());
    assert_eq!(f.store.lock().unwrap()["/v/p"], d);
    assert_eq!(
        (
            t.st.hedges.load(SeqCst),
            t.st.hedge_wins.load(SeqCst),
            t.st.timeouts.load(SeqCst)
        ),
        (1, 1, 0)
    );
    let l = t.st.lat_put.lock().unwrap().clone();
    assert_eq!(l.len(), 1);
    assert!(l[0] < 1000.0, "{l:?}");
    assert!(
        t.st.lat_line().contains("put_ms(n/p50/p95/p99/p999/max)=1/"),
        "{}",
        t.st.lat_line()
    );
}
#[test]
fn hedged_request_gives_up_at_the_hard_timeout_so_the_caller_can_fall_back() {
    let f = fake();
    let t = Arc::new(Transport::new(Cfg {
        hedge: Duration::from_millis(100),
        hard: Duration::from_millis(700),
        ..fast()
    }));
    let d = data(50_000, 8);
    t.put(&url(&f, "v/q"), &[], &d).unwrap();
    f.f.slow_ms.store(3000, SeqCst);
    f.f.slow_n.store(2, SeqCst); // both copies stall
    let t0 = std::time::Instant::now();
    let e = t.get_hedged(&url(&f, "v/q"), &[], 0, 0).unwrap_err();
    assert!(t0.elapsed() < Duration::from_millis(1500), "{:?}", t0.elapsed());
    assert_eq!(e.kind, Kind::Transient);
    assert!(e.msg.contains("no answer"), "{e}");
    assert_eq!((t.st.hedges.load(SeqCst), t.st.timeouts.load(SeqCst)), (1, 1));
}
#[test]
fn hedge_off_means_one_plain_request_and_no_extra_threads() {
    let f = fake();
    let t = Arc::new(Transport::new(Cfg {
        hedge: Duration::ZERO,
        ..fast()
    }));
    let d = data(50_000, 9);
    t.put_hedged(&url(&f, "v/z"), &[], &d).unwrap();
    assert_eq!(t.get_hedged(&url(&f, "v/z"), &[], 0, 0).unwrap(), d);
    assert_eq!((t.st.hedges.load(SeqCst), f.reqs.load(SeqCst)), (0, 2));
    assert_eq!(
        t.st.lat_put.lock().unwrap().len() + t.st.lat_get.lock().unwrap().len(),
        2
    );
}
#[test]
fn the_hedge_copy_uses_a_new_connection_not_an_idle_pooled_one() {
    let f = fake();
    let t = Arc::new(Transport::new(Cfg {
        hedge: Duration::from_millis(100),
        ..fast()
    }));
    let d = data(50_000, 10);
    t.put(&url(&f, "v/n"), &[], &d).unwrap(); // leaves one idle connection in the pool
    assert_eq!(f.conns.load(SeqCst), 1);
    f.f.slow_ms.store(1500, SeqCst);
    f.f.slow_n.store(1, SeqCst);
    t.get_hedged(&url(&f, "v/n"), &[], 0, 0).unwrap(); // first copy takes the pooled one (stalls), the hedge must connect afresh
    assert_eq!(f.conns.load(SeqCst), 2, "the hedge opened its own connection");
}
