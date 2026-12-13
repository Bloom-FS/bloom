//! Metrics: PostgreSQL transaction counters, per-gRPC-method latency, quota, GC, lock and block-store families.
//! Served as plain HTTP `GET /metrics` on its own port (METRICS_LISTEN), separate from gRPC.
//! NOTE: some families carry a volume label; the port is unauthenticated, so do not expose it publicly.
use crate::poison::MutexExt;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, LazyLock, Mutex};
use std::task::{Context, Poll};
use std::time::Instant;

use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::{Histogram, exponential_buckets};
use prometheus_client::registry::Registry;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct MethodLabels {
    pub method: String,
    pub code: String,
}
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct MethodOnly {
    pub method: String,
}
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct LockLabels {
    pub op: String,
    pub result: String,
}

pub struct Metrics {
    pub registry: Registry,
    pub latency: Family<MethodOnly, Histogram>,
    pub calls: Family<MethodLabels, Counter>,
    pub conflicts_exhausted: Counter,
    pub too_large: Counter,
    pub layers_abandoned: Counter,
    pub merges: Family<Vec<(String, String)>, Counter>,
    /// files of line-level merges (MergeReq.lines) by result: merged, conflict (overlapping hunks), refused (not text / too big / ambiguous alignment)
    pub lines_files: Family<Vec<(String, String)>, Counter>,
    pub orphans: Gauge,
    pub orphan_bytes: Gauge,
    pub volumes: Gauge,
    pub volumes_cap: Gauge,
    pub dangling_entries: Counter,
    pub orphans_created: Counter,
    pub orphans_reaped: Counter,
    pub orphan_fallbacks: Counter,
    pub quota_refused: Counter,
    pub batch_ops: Family<Vec<(String, String)>, Counter>,
    pub build_info: Family<Vec<(String, String)>, Gauge>,
    pub provision_seconds: Family<Vec<(String, String)>, Gauge<f64, std::sync::atomic::AtomicU64>>,
    pub quota_refused_vol: Family<Vec<(String, String)>, Counter>,
    pub quota_usage: Family<Vec<(String, String)>, Gauge>,
    pub quota_limit: Family<Vec<(String, String)>, Gauge>,
    pub quota_reclaims: Counter,
    pub quota_reclaim_bytes: Counter,
    pub lock_calls: Family<LockLabels, Counter>,
    pub batch_merged_ops: Counter,
    pub batch_barrier_ops: Counter,
    pub layer_reads: Family<Vec<(String, String)>, Counter>,
    pub auth_total: Vec<Counter>,
    pub tx: Vec<Counter>,
    /// the shared PostgreSQL connection pool: connections open now
    pub pg_connections: Gauge,
    /// connections opened, waits for one, statements prepared and closed by the LRU
    pub pg_counts: Vec<Counter>,
    pub merge_wait: Histogram,
    pub batch_elapsed: Histogram,
    pub batch_slow: Counter,
    pub batch_overloaded: Counter,
    pub summary_fail: Vec<Counter>,
    pub summary_breaker_open: Gauge,
    pub layer_summaries: Gauge,
    pub layer_summary_entries: Gauge,
    pub locks_held: Gauge,
    pub leases_active: Gauge,
    pub leases_expired: Counter,
    pub lock_expired_conflicts: Counter,
}

pub static METRICS: LazyLock<Arc<Mutex<Metrics>>> = LazyLock::new(|| {
    let mut registry = Registry::default();
    crate::chunkstore::register(&mut registry);
    crate::spiller::register(&mut registry);
    crate::blockstats::register(&mut registry);
    crate::repack::register(&mut registry);
    // 1 ms .. 300 s (BLOOMD_REQUEST_TIMEOUT_S default): a request that hits the timeout still lands in a bucket of its own
    let latency = Family::<MethodOnly, Histogram>::new_with_constructor(|| {
        Histogram::new(
            [
                0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0,
            ]
            .into_iter(),
        )
    });
    let calls = Family::<MethodLabels, Counter>::default();
    let conflicts_exhausted = Counter::default();
    let too_large = Counter::default();
    let layers_abandoned = Counter::default();
    let merges: Family<Vec<(String, String)>, Counter> = Family::default();
    let lines_files: Family<Vec<(String, String)>, Counter> = Family::default();
    registry.register(
        "bloomfs_rpc_duration_seconds",
        "gRPC handler latency by method",
        latency.clone(),
    );
    registry.register(
        "bloomfs_rpc_calls",
        "gRPC calls by method and grpc-status code",
        calls.clone(),
    );
    registry.register("bloomfs_layers_abandoned", "Layers left behind by merges (staging layers of failed merges, replaced empty heads): no branch reaches them, so the branch GC collects them when BLOOMD_GC_SCHEDULER=1 and BLOOMD_BRANCH_GC=1", layers_abandoned.clone());
    registry.register("bloomfs_lines_files", "Files of line-level merges (MergeReq.lines) by result: merged (applied), union (both sides kept, --lines=union), conflict (overlapping hunks, merge refused), refused (not text, over 1 MiB, ambiguous alignment: merge refused)", lines_files.clone());
    registry.register("bloomfs_merges", "Merges by outcome (fast_forward, up_to_date, merged, conflict, optimistic_ok: merged without blocking writers, optimistic_fallback: the optimistic attempt lost a race and the merge ran locked)", merges.clone());
    registry.register(
        "bloomfs_too_large",
        "Requests refused as permanently too large for one store transaction (ResourceExhausted, not retryable)",
        too_large.clone(),
    );
    registry.register(
        "bloomfs_txn_conflicts_exhausted",
        "Calls failed after the transaction retries ran out (40001 / 40P01, BLOOMD_PG_MAX_TRIES)",
        conflicts_exhausted.clone(),
    );
    let lock_calls = Family::<LockLabels, Counter>::default();
    registry.register(
        "bloomfs_lock_calls",
        "Lock RPC calls by op and result (latency is in bloomfs_rpc_duration_seconds by method)",
        lock_calls.clone(),
    );
    let batch_elapsed = Histogram::new(exponential_buckets(0.005, 2.0, 12));
    registry.register(
        "bloomfs_batch_elapsed_seconds",
        "Wall time of a Batch RPC (all attempts), for sizing batches client side",
        batch_elapsed.clone(),
    );
    let (batch_slow, batch_overloaded) = (Counter::default(), Counter::default());
    registry.register(
        "bloomfs_batch_slow",
        "Batches abandoned before the commit because they spent the time budget (x-batch-slow)",
        batch_slow.clone(),
    );
    registry.register("bloomfs_batch_overloaded", "Batches refused because opening the transaction took longer than BLOOMD_BATCH_OPEN_LIMIT_MS (store overloaded)", batch_overloaded.clone());
    let merge_wait = Histogram::new(exponential_buckets(0.001, 2.0, 18));
    registry.register("bloomfs_merge_writer_wait_seconds", "How long a write to a branch waited for a merge into it (locked merge: the whole merge; optimistic: the final swap)", merge_wait.clone());
    let quota_usage: Family<Vec<(String, String)>, Gauge> = Family::default();
    registry.register("bloomfs_quota_usage_bytes", "Volume quota usage seen at the last adding transaction: record storage + external bytes (sum of pointer-row len over ALL layers)", quota_usage.clone());
    let quota_limit: Family<Vec<(String, String)>, Gauge> = Family::default();
    registry.register("bloomfs_quota_limit_bytes", "Volume quota limit from the catalog (writes that add bytes are refused at this limit minus the quota reserve, BLOOMD_QUOTA_RESERVE_BYTES)", quota_limit.clone());
    let quota_refused_vol: Family<Vec<(String, String)>, Counter> = Family::default();
    registry.register("bloomfs_quota_refused_by_volume", "Writes refused by the volume quota (EDQUOT) per volume (CommitBlock, Write, Batch, ...; PrepareUpload pre-check included)", quota_refused_vol.clone());
    let provision_seconds: Family<Vec<(String, String)>, Gauge<f64, std::sync::atomic::AtomicU64>> = Family::default();
    registry.register("bloomfs_provision_seconds", "Seconds the last provision (open, counter repair, init) of the volume took in this process: the cold-start cost of a volume", provision_seconds.clone());
    let build_info: Family<Vec<(String, String)>, Gauge> = Family::default();
    registry.register("bloomfs_build_info", "Which binary answers: sha256 (first 16 hex) of the executable file this process was started from, its path and the crate version; value 1", build_info.clone());
    let batch_ops: Family<Vec<(String, String)>, Counter> = Family::default();
    registry.register("bloomfs_batch_ops", "Ops of every APPLIED (not replayed) Batch by kind (create, mkdir, mknod, symlink, link, write, setattr, unlink, rmdir, rename)", batch_ops.clone());
    let quota_refused: Counter = Counter::default();
    registry.register(
        "bloomfs_quota_refused",
        "Writes refused by the volume quota (EDQUOT, permanent)",
        quota_refused.clone(),
    );
    let quota_reclaims: Counter = Counter::default();
    registry.register(
        "bloomfs_quota_reclaim_orphans",
        "Orphans reaped on demand because a write hit the quota",
        quota_reclaims.clone(),
    );
    let quota_reclaim_bytes: Counter = Counter::default();
    registry.register(
        "bloomfs_quota_reclaim_bytes",
        "Bytes freed by quota-triggered orphan reclaim",
        quota_reclaim_bytes.clone(),
    );
    let mut g = |n: &str, h: &str| {
        let g = Gauge::default();
        registry.register(n, h, g.clone());
        g
    };
    let orphans = g(
        "bloomfs_orphans",
        "Unlinked inodes held for deferred reclaim (this process)",
    );
    let orphan_bytes = g("bloomfs_orphan_bytes", "Logical bytes held by orphans (this process)");
    let volumes = g(
        "bloomfs_volumes",
        "Volumes this process has opened (counted against the cap)",
    );
    let volumes_cap = g(
        "bloomfs_volumes_cap",
        "Cap on volumes per process (BLOOMD_MAX_VOLUMES, default 256)",
    );
    volumes_cap.set(max_volumes() as i64);
    // counters: the client library appends `_total` to the exported name (bloomfs_orphans_created -> bloomfs_orphans_created_total)
    let mut c = |n: &str, h: &str| {
        let c = Counter::default();
        registry.register(n, h, c.clone());
        c
    };
    let dangling_entries = c(
        "bloomfs_dangling_entries",
        "Directory entries skipped by a plus listing because their inode is dead or missing",
    );
    let orphans_created = c(
        "bloomfs_orphans_created",
        "Orphans created (unlinked inodes kept for deferred reclaim)",
    );
    let orphans_reaped = c("bloomfs_orphans_reaped", "Orphans deleted by the sweeper");
    let orphan_fallbacks = c(
        "bloomfs_orphan_fallbacks",
        "Unlinks deleted at once because the orphan byte cap was reached",
    );
    let batch_merged_ops = c(
        "bloomfs_batch_merged_ops",
        "Batch ops the merged executor applied in memory over the rows it prefetched (BLOOMD_BATCH_EXEC=merged)",
    );
    let batch_barrier_ops = c(
        "bloomfs_batch_barrier_ops",
        "Batch ops the merged executor ran one at a time, like the plain RPC (every op that is not part of a run of creates)",
    );
    let auth_total: Vec<Counter> = [
        ("static", "Requests authenticated with the static token"),
        ("signed", "Requests authenticated with a signed token"),
        (
            "denied",
            "Requests refused: token missing, unknown, expired or not valid for the volume",
        ),
    ]
    .iter()
    .map(|(k, h)| c(&format!("bloomfs_auth_{k}"), h))
    .collect();
    let tx: Vec<Counter> = [
        ("commits", "PostgreSQL transactions committed by this process"),
        ("retries", "Transaction attempts redone after a serialization failure or deadlock (40001 / 40P01) or a recheck"),
        ("failed", "Transactions that failed: a store error, retries exhausted (BLOOMD_PG_MAX_TRIES), a commit without an answer, an internal error (a POSIX errno answered to the client is NOT counted here: see bloomfs_tx_errno_total)"),
        ("errno", "Transactions whose body ended with a POSIX errno answered to the client (ENOENT, EEXIST, ENOTEMPTY, EDQUOT, ...): a normal file-system answer, not a failure"),
        ("rechecks", "Write errors redone because a read they depended on had changed before the error was answered (also counted in retries)"),
    ].iter().map(|(k, h)| c(&format!("bloomfs_tx_{k}"), h)).collect();
    let pg_counts: Vec<Counter> = [
        (
            "bloomfs_pg_connections_opened",
            "PostgreSQL connections the shared pool opened (the catalog's own session is not counted)",
        ),
        (
            "bloomfs_pg_connection_waits",
            "Transactions that found no idle connection with the pool at its cap and waited for one",
        ),
        (
            "bloomfs_pg_statements_prepared",
            "Statements prepared on pool connections (a statement cache miss)",
        ),
        (
            "bloomfs_pg_statements_evicted",
            "Prepared statements closed because a connection's statement cache was full (BLOOMD_PG_STMT_CACHE)",
        ),
    ]
    .iter()
    .map(|(n, h)| c(n, h))
    .collect();
    let summary_fail: Vec<Counter> = [
        ("failed", "Layer summary builds that failed or timed out"),
        (
            "retried",
            "Failed layer summary builds started again after the retry delay",
        ),
        ("breaker_opened", "Times 3 failures in a row paused the summary builds"),
    ]
    .iter()
    .map(|(k, h)| c(&format!("bloomfs_layer_summary_{k}"), h))
    .collect();
    let leases_expired = c(
        "bloomfs_leases_expired",
        "Clients whose expired lease had lock rows removed by the sweeper",
    );
    let lock_expired_conflicts = c(
        "bloomfs_lock_expired_conflicts",
        "Dead lock rows removed by a contender",
    );
    let layer_reads: Family<Vec<(String, String)>, Counter> = Family::default();
    registry.register("bloomfs_layer_reads", "Store reads per layer probe by kind (inode, dirent, dir_time, readdir_scan, chunk_scan, xattr) and result (issued, skipped: answered by a layer summary)", layer_reads.clone());
    let mut g = |n: &str, h: &str| {
        let g = Gauge::default();
        registry.register(n, h, g.clone());
        g
    };
    let pg_connections = g(
        "bloomfs_pg_connections",
        "PostgreSQL connections of the shared pool open now, busy or idle (at most BLOOMD_PG_MAX_CONNS - 1; the catalog's session is the other one)",
    );
    let summary_breaker_open = g(
        "bloomfs_layer_summary_breaker_open",
        "1 while the summary circuit breaker is open",
    );
    let layer_summaries = g(
        "bloomfs_layer_summaries",
        "Frozen layers with a built summary (this process)",
    );
    let layer_summary_entries = g("bloomfs_layer_summary_entries", "Entries held by all layer summaries");
    let locks_held = g(
        "bloomfs_locks_held",
        "Lock rows (owner x inode) held by live or not yet swept clients",
    );
    let leases_active = g("bloomfs_leases_active", "Client leases not expired");
    Arc::new(Mutex::new(Metrics {
        batch_ops,
        build_info,
        provision_seconds,
        quota_refused_vol,
        quota_usage,
        quota_limit,
        registry,
        latency,
        calls,
        conflicts_exhausted,
        too_large,
        layers_abandoned,
        merges,
        lines_files,
        orphans,
        orphan_bytes,
        volumes,
        volumes_cap,
        dangling_entries,
        orphans_created,
        orphans_reaped,
        orphan_fallbacks,
        quota_refused,
        quota_reclaims,
        quota_reclaim_bytes,
        lock_calls,
        batch_merged_ops,
        batch_barrier_ops,
        layer_reads,
        auth_total,
        tx,
        pg_connections,
        pg_counts,
        merge_wait,
        batch_elapsed,
        batch_slow,
        batch_overloaded,
        summary_fail,
        summary_breaker_open,
        layer_summaries,
        layer_summary_entries,
        locks_held,
        leases_active,
        leases_expired,
        lock_expired_conflicts,
    }))
});

pub fn layers_abandoned(n: u64) {
    METRICS.lock_unpoisoned().layers_abandoned.inc_by(n);
}
pub fn lines_files(result: &str, n: u64) {
    if n > 0 {
        METRICS
            .lock_unpoisoned()
            .lines_files
            .get_or_create(&vec![("result".to_string(), result.to_string())])
            .inc_by(n);
    }
}
pub fn merge_done(outcome: &str) {
    METRICS
        .lock_unpoisoned()
        .merges
        .get_or_create(&vec![("outcome".to_string(), outcome.to_string())])
        .inc();
}
pub fn merge_write_wait(d: std::time::Duration) {
    METRICS.lock_unpoisoned().merge_wait.observe(d.as_secs_f64());
}
/// Writes refused by the volume quota, and orphans reaped on demand because of it.
/// Publishes the quota gauges of `vol` and warns (at most once a minute per volume) from 80 % of the quota limit, louder from 95 %.
pub fn quota_observe(vol: &str, used: u64, limit: u64) {
    {
        let m = METRICS.lock_unpoisoned();
        let l = vec![("volume".to_string(), vol.to_string())];
        m.quota_usage
            .get_or_create(&l)
            .set(i64::try_from(used).unwrap_or(i64::MAX));
        m.quota_limit
            .get_or_create(&l)
            .set(i64::try_from(limit).unwrap_or(i64::MAX));
    }
    if limit == 0 || used.saturating_mul(100) < limit.saturating_mul(80) {
        return;
    }
    static LAST: LazyLock<Mutex<std::collections::HashMap<String, std::time::Instant>>> =
        LazyLock::new(|| Mutex::new(std::collections::HashMap::new()));
    let mut last = LAST.lock_unpoisoned();
    if last
        .get(vol)
        .is_some_and(|t| t.elapsed() < std::time::Duration::from_secs(60))
    {
        return;
    }
    last.insert(vol.to_string(), std::time::Instant::now());
    let pct = 100.0 * used as f64 / limit as f64;
    if used.saturating_mul(100) >= limit.saturating_mul(95) {
        tracing::error!(target: "bloom_quota", vol, used, limit, pct, "volume quota above 95 %: writes will be refused (EDQUOT) soon");
    } else {
        tracing::warn!(target: "bloom_quota", vol, used, limit, pct, "volume quota above 80 %");
    }
}
pub fn quota_refused_for(vol: &str) {
    METRICS
        .lock_unpoisoned()
        .quota_refused_vol
        .get_or_create(&vec![("volume".to_string(), vol.to_string())])
        .inc();
}
pub fn provision_seconds(vol: &str, s: f64) {
    METRICS
        .lock_unpoisoned()
        .provision_seconds
        .get_or_create(&vec![("volume".to_string(), vol.to_string())])
        .set(s);
    // the log (not the public metrics port) maps a volume to its hashed metrics label
    tracing::info!(vol, metrics_label = %volume_label(vol), "volume opened");
}
pub fn set_build_info(sha: &str, path: &str) {
    METRICS
        .lock_unpoisoned()
        .build_info
        .get_or_create(&vec![
            ("sha256".to_string(), sha.to_string()),
            ("path".to_string(), path.to_string()),
            ("version".to_string(), env!("CARGO_PKG_VERSION").to_string()),
        ])
        .set(1);
}
pub fn batch_op(kind: &str) {
    METRICS
        .lock_unpoisoned()
        .batch_ops
        .get_or_create(&vec![("op".to_string(), kind.to_string())])
        .inc();
}
pub fn quota_refused() {
    METRICS.lock_unpoisoned().quota_refused.inc();
}
pub fn quota_reclaim(orphans: u64, bytes: u64) {
    let m = METRICS.lock_unpoisoned();
    m.quota_reclaims.inc_by(orphans);
    m.quota_reclaim_bytes.inc_by(bytes);
}
pub fn batch_slow() {
    METRICS.lock_unpoisoned().batch_slow.inc();
}
pub fn batch_overloaded() {
    METRICS.lock_unpoisoned().batch_overloaded.inc();
}
/// Wall time of a Batch RPC, all attempts (`bloomfs_batch_elapsed_seconds`); ms per op is its sum over `bloomfs_batch_ops_total`.
pub fn batch_elapsed(d: std::time::Duration) {
    METRICS.lock_unpoisoned().batch_elapsed.observe(d.as_secs_f64());
}
pub fn too_large() {
    METRICS.lock_unpoisoned().too_large.inc();
}
pub fn conflict_exhausted() {
    METRICS.lock_unpoisoned().conflicts_exhausted.inc();
}

/// Brings a counter up to `v`, a process-wide total kept elsewhere (an atomic that only grows).
fn sync(c: &Counter, v: u64) {
    let cur = c.get();
    if v > cur {
        c.inc_by(v - cur);
    }
}

pub fn render() -> String {
    let m = METRICS.lock_unpoisoned();
    let (n, b, c, r, f) = bloom_fs_core::fsops::orphan_stats();
    m.orphans.set(n);
    m.orphan_bytes.set(b);
    sync(&m.orphans_created, c as u64);
    sync(&m.orphans_reaped, r as u64);
    sync(&m.orphan_fallbacks, f as u64);
    let (held, active, expired, ec) = bloom_fs_core::locks::gauges();
    m.locks_held.set(held as i64);
    m.leases_active.set(active as i64);
    sync(&m.leases_expired, expired as u64);
    sync(&m.lock_expired_conflicts, ec as u64);
    for (o, op) in bloom_fs_core::locks::OPS.iter().enumerate() {
        for (r, res) in bloom_fs_core::locks::RESULTS.iter().enumerate() {
            sync(
                &m.lock_calls.get_or_create(&LockLabels {
                    op: (*op).into(),
                    result: (*res).into(),
                }),
                bloom_fs_core::locks::call_count(o, r) as u64,
            );
        }
    }
    for (k, kind) in bloom_fs_core::layersum::KINDS.iter().enumerate() {
        let (i, sk) = bloom_fs_core::layersum::counts(k);
        for (res, v) in [("issued", i), ("skipped", sk)] {
            sync(
                &m.layer_reads.get_or_create(&vec![
                    ("kind".to_string(), (*kind).to_string()),
                    ("result".to_string(), res.to_string()),
                ]),
                v as u64,
            );
        }
    }
    let (a_st, a_sg, a_dn) = crate::authlayer::counts();
    for (i, v) in [a_st, a_sg, a_dn].into_iter().enumerate() {
        sync(&m.auth_total[i], v);
    }
    {
        use crate::backend::{TX_COMMITS, TX_ERRNO, TX_FAILED, TX_RECHECKS, TX_RETRIES};
        for (i, a) in [&TX_COMMITS, &TX_RETRIES, &TX_FAILED, &TX_ERRNO, &TX_RECHECKS]
            .into_iter()
            .enumerate()
        {
            sync(&m.tx[i], a.load(std::sync::atomic::Ordering::Relaxed));
        }
    }
    {
        use bloom_fs_store::pg::{CONNS_CLOSED, CONNS_OPENED, STMTS_EVICTED, STMTS_PREPARED};
        let ld = |a: &AtomicU64| a.load(std::sync::atomic::Ordering::Relaxed);
        let (o, c) = (ld(&CONNS_OPENED), ld(&CONNS_CLOSED));
        m.pg_connections
            .set(i64::try_from(o.saturating_sub(c)).unwrap_or(i64::MAX));
        for (i, v) in [
            o,
            ld(&crate::backend::CONN_WAITS),
            ld(&STMTS_PREPARED),
            ld(&STMTS_EVICTED),
        ]
        .into_iter()
        .enumerate()
        {
            sync(&m.pg_counts[i], v);
        }
    }
    let (sf, sr, sbo, sbn) = bloom_fs_core::layersum::failure_stats();
    for (i, v) in [sf, sr, sbo].into_iter().enumerate() {
        sync(&m.summary_fail[i], v as u64);
    }
    m.summary_breaker_open.set(sbn as i64);
    let (ns, ne) = bloom_fs_core::layersum::summaries();
    m.layer_summaries.set(ns as i64);
    m.layer_summary_entries.set(ne as i64);
    let (mo, bo) = bloom_fs_core::fsops::merged_stats();
    sync(&m.batch_merged_ops, mo as u64);
    sync(&m.batch_barrier_ops, bo as u64);
    let mut s = String::new();
    let _ = prometheus_client::encoding::text::encode(&mut s, &m.registry);
    relabel(s)
}

/// Plain-HTTP /metrics listener (no TLS, no auth).
pub async fn serve(addr: std::net::SocketAddr) -> std::io::Result<()> {
    let l = tokio::net::TcpListener::bind(addr).await?;
    loop {
        let (mut sock, _) = l.accept().await?;
        tokio::spawn(async move {
            let mut buf = [0u8; 1024];
            // a peer that connects and says nothing must not hold a task and a socket forever
            let n = tokio::time::timeout(std::time::Duration::from_secs(5), sock.read(&mut buf))
                .await
                .ok()
                .and_then(Result::ok)
                .unwrap_or(0);
            let ok = buf[..n].starts_with(b"GET /metrics");
            let (status, body) = if ok {
                ("200 OK", render())
            } else {
                ("404 Not Found", String::new())
            };
            let resp = format!(
                "HTTP/1.1 {status}\r\ncontent-type: text/plain; version=0.0.4\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        });
    }
}

tokio::task_local! { /// microseconds this request waited for the write-concurrency permit (summed over its transactions)
pub static PERMIT_WAIT_US: std::cell::Cell<u64>; }
pub fn add_permit_wait(d: std::time::Duration) {
    let _ =
        PERMIT_WAIT_US.try_with(|c| c.set(c.get().saturating_add(u64::try_from(d.as_micros()).unwrap_or(u64::MAX))));
}
pub fn permit_wait_ms() -> u64 {
    PERMIT_WAIT_US.try_with(|c| c.get() / 1000).unwrap_or(0)
}
tokio::task_local! { /// gRPC method of the request being served (for BLOOMD_PHASE_TRACE lines)
pub static METHOD: String; }

/// Tower layer timing every gRPC call (method = last path segment).
#[derive(Clone)]
pub struct TimingLayer;
impl<S> tower::Layer<S> for TimingLayer {
    type Service = Timing<S>;
    fn layer(&self, s: S) -> Timing<S> {
        Timing(s)
    }
}
#[derive(Clone)]
pub struct Timing<S>(S);

impl<S, B> tower::Service<http::Request<B>> for Timing<S>
where
    S: tower::Service<http::Request<B>, Response = http::Response<tonic::body::Body>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    B: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = std::pin::Pin<Box<dyn std::future::Future<Output = Result<S::Response, S::Error>> + Send>>;
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.0.poll_ready(cx)
    }
    fn call(&mut self, req: http::Request<B>) -> Self::Future {
        let method = req.uri().path().rsplit('/').next().unwrap_or("?").to_string();
        let clone = self.0.clone();
        let mut inner = std::mem::replace(&mut self.0, clone);
        let t = Instant::now();
        let scoped = method.clone();
        Box::pin(PERMIT_WAIT_US.scope(
            std::cell::Cell::new(0),
            METHOD.scope(scoped, async move {
                let resp = inner.call(req).await?;
                // Trailers-only errors carry grpc-status in headers; successes report "0".
                let code = resp
                    .headers()
                    .get("grpc-status")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("0")
                    .to_string();
                let m = METRICS.lock_unpoisoned();
                m.latency
                    .get_or_create(&MethodOnly { method: method.clone() })
                    .observe(t.elapsed().as_secs_f64());
                m.calls.get_or_create(&MethodLabels { method, code }).inc();
                Ok(resp)
            }),
        ))
    }
}

/// Labels that name a volume are visible on the unauthenticated metrics port. BLOOMD_METRICS_LABELS=hash (default) replaces the value of every label named exactly
/// `volume` by `v-<12 hex>`: HMAC-SHA256 of the volume id keyed with BLOOMD_METRICS_LABEL_SALT (a fixed default when unset), so the same volume has the same label
/// across restarts and on every server that shares the salt; set a secret salt so that nobody can confirm a guessed id. BLOOMD_METRICS_LABELS=volume keeps the ids.
fn relabel(text: String) -> String {
    static RAW: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    if *RAW.get_or_init(|| std::env::var("BLOOMD_METRICS_LABELS").as_deref() == Ok("volume")) {
        return text;
    }
    let mut out = String::with_capacity(text.len());
    let mut rest = text.as_str();
    // a label set is `{a="..",b=".."}`: the label `volume` starts right after `{` or `,`
    while let Some((i, n)) = ["{volume=\"", ",volume=\""]
        .iter()
        .filter_map(|k| rest.find(k).map(|i| (i, k.len())))
        .min()
    {
        out.push_str(&rest[..i + n]);
        let after = &rest[i + n..];
        let Some(end) = after.find('"') else {
            rest = after;
            break;
        };
        out.push_str(&volume_label(&after[..end]));
        rest = &after[end..];
    }
    out.push_str(rest);
    out
}

/// The metrics label of a volume id (`v-` and 12 hex digits) when volume labels are hashed (the default).
pub fn volume_label(id: &str) -> String {
    static KEY: LazyLock<ring::hmac::Key> = LazyLock::new(|| {
        ring::hmac::Key::new(
            ring::hmac::HMAC_SHA256,
            std::env::var("BLOOMD_METRICS_LABEL_SALT")
                .ok()
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "bloom-metrics-volume-label-v1".to_string())
                .as_bytes(),
        )
    });
    let tag = ring::hmac::sign(&KEY, id.as_bytes());
    let mut s = String::from("v-");
    for b in &tag.as_ref()[..6] {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

/// Cap on the volumes one process opens (`BLOOMD_MAX_VOLUMES`, default 256).
pub fn max_volumes() -> usize {
    static MAXV: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *MAXV.get_or_init(|| {
        std::env::var("BLOOMD_MAX_VOLUMES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(256)
    })
}
/// Publishes the number of volumes opened; warns from 80 percent of the cap so a full cap is never a surprise.
pub fn volumes_opened(n: usize) {
    METRICS.lock_unpoisoned().volumes.set(n as i64);
    let cap = max_volumes();
    if n * 5 >= cap * 4 {
        tracing::warn!(
            volumes = n,
            cap,
            "volume cap: {n} of {cap} volumes opened on this process (80 percent or more); raise BLOOMD_MAX_VOLUMES or spread the volumes before it refuses new ones"
        );
    }
}

/// Publishes the process-wide total of dangling directory entries skipped by plus listings.
pub fn dangling_entries(n: u64) {
    sync(&METRICS.lock_unpoisoned().dangling_entries, n);
}
