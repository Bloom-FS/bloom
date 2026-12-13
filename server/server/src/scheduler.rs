//! The chunk-store GC scheduler (BLOOMD_GC_SCHEDULER=1): every server process runs this loop, ONE of them (the leader of the named election `chunk-gc`) runs the collection cycles.
//! The election is a lease row in the PostgreSQL catalog (fenced leader leases), shared by every server process that is
//! connected to the same database. One participant id per process incarnation (one run of the process), one LocalState, the clock read once
//! before each poll run, the new state adopted only after the run committed.
//! Safety does not rest on the election: every GC transition is a conditional transaction (gc.rs), two collectors overlapping for a moment (a lease that expired mid-cycle) cannot delete a
//! referenced object. The election avoids duplicate scans and S3 traffic, and `alive()` makes a collector that lost its lease stop at the next batch.
//! Environment: BLOOMD_GC_SCHEDULER=1, BLOOMD_GC_APPLY=1 (default 0: the cycle only LOGS what it would do), BLOOMD_GC_INTERVAL_S (600, pause between cycles), BLOOMD_GC_LEASE_S (30),
//! BLOOMD_GC_ONLY (comma separated volume id prefixes the collector may touch, default every volume: set it while testing with APPLY),
//! BLOOMD_GC_GRACE_S (3600, an orphan must be older), BLOOMD_GC_DELAY_S (3600, MARKED must be older before DELETING), BLOOMD_GC_MAX (100 objects per volume per cycle).
use crate::poison::MutexExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::{Duration, Instant};

use crate::backend::{Fleet, LocalState, ParticipantId};
use bloom_fs_core::chunkstore::ChunkStore;

use crate::chunkstore as cs;
use crate::gc::{self, GcParams};

pub const CONTROL_VOLUME: &str = "bloom-control";
pub const ELECTION_PREFIX: &str = "chunk-gc";
const POLL_BUDGET: Duration = Duration::from_secs(10);

#[derive(Clone, Debug)]
pub struct SchedulerConfig {
    pub interval: Duration,
    pub lease: Duration,
    pub params: GcParams,
    /** volume id prefixes the collector may touch; empty = every volume */
    pub only: Vec<String>,
}

#[must_use]
pub fn config_from_env() -> SchedulerConfig {
    let u = |k: &str, d: i64| std::env::var(k).ok().and_then(|v| v.parse::<i64>().ok()).unwrap_or(d);
    SchedulerConfig {
        interval: Duration::from_secs(u("BLOOMD_GC_INTERVAL_S", 600).max(1) as u64),
        lease: Duration::from_secs(u("BLOOMD_GC_LEASE_S", 30).max(5) as u64),
        only: std::env::var("BLOOMD_GC_ONLY")
            .unwrap_or_default()
            .split(',')
            .map(|x| x.trim().to_string())
            .filter(|x| !x.is_empty())
            .collect(),
        params: GcParams {
            apply: std::env::var("BLOOMD_GC_APPLY").as_deref() == Ok("1"),
            max: u("BLOOMD_GC_MAX", 100).max(1) as usize,
            grace_ms: u("BLOOMD_GC_GRACE_S", 3600) * 1000,
            delay_ns: u("BLOOMD_GC_DELAY_S", 3600) * 1_000_000_000,
            branch_grace_ns: u("BLOOMD_BRANCH_GRACE_S", 7 * 86_400) * 1_000_000_000,
            rows_budget: u("BLOOMD_GC_ROWS_PER_CYCLE", 20_000).max(500) as usize,
        },
    }
}

/// The election needs no provisioning on PG (the lease table is part of the catalog); kept so the loops read the same.
pub(crate) async fn ensure_control(_fleet: &Fleet, _lease: Duration) -> Result<(), String> {
    Ok(())
}

pub(crate) enum PollEvent {
    Committed {
        leader: bool,
        lease: Duration,
        valid_until: Option<Duration>,
    },
    Failed,
}

/// One poll of the lease `election_name`: take it if free or expired, renew it if ours. `valid_until` is the lease end on the loop's clock.
pub(crate) async fn poll_once(
    fleet: &Fleet,
    election_name: &str,
    participant: &ParticipantId,
    local: &mut LocalState,
    clock: Instant,
) -> PollEvent {
    let started = clock.elapsed();
    match tokio::time::timeout(POLL_BUDGET, fleet.lead(election_name, participant, local.lease)).await {
        Ok(Ok(leader)) => PollEvent::Committed {
            leader,
            lease: local.lease,
            valid_until: Some(started + local.lease),
        },
        Ok(Err(e)) => {
            tracing::warn!(error = ?e, "gc scheduler: leadership poll failed, keeping the previous state");
            PollEvent::Failed
        }
        Err(_) => {
            tracing::warn!("gc scheduler: leadership poll exceeded its budget, keeping the previous state");
            PollEvent::Failed
        }
    }
}

/// One collection cycle over every registered volume (except the control volume `bloom-control`): mark, verify, delete, finish.
async fn cycle(
    fleet: Arc<Fleet>,
    store: Arc<dyn ChunkStore>,
    cfg: SchedulerConfig,
    alive: Arc<dyn Fn() -> bool + Send + Sync>,
    prev_dead: Arc<std::sync::Mutex<std::collections::HashMap<String, std::collections::BTreeSet<i64>>>>,
) {
    let t0 = Instant::now();
    let mut ids: Vec<String> = match fleet.volume_ids().await {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!(error = %e, "gc cycle: cannot list the volumes");
            cs::count_gc_cycle("list_failed");
            return;
        }
    };
    ids.retain(|i| i != CONTROL_VOLUME && (cfg.only.is_empty() || cfg.only.iter().any(|p| i.starts_with(p.as_str()))));
    let (mut vols, mut marked, mut deleted, mut failed) = (0usize, 0usize, 0usize, 0usize);
    for id in &ids {
        if !alive() {
            tracing::warn!("gc cycle: leadership lost, cycle abandoned");
            cs::count_gc_cycle("abandoned");
            return;
        }
        let a = alive.clone();
        // the store-side branch/layer GC FIRST (BLOOMD_BRANCH_GC=1): the object sweep below then finds the killed layers' pointers gone
        if std::env::var("BLOOMD_BRANCH_GC").as_deref() == Ok("1") {
            let mut prev = prev_dead.lock_unpoisoned().get(id).cloned().unwrap_or_default();
            let a2 = alive.clone();
            match gc::run_layers(&fleet, id, &mut prev, &cfg.params, &move || a2()).await {
                Ok(rep) => {
                    prev_dead.lock_unpoisoned().insert(id.clone(), prev);
                    if !rep.skipped {
                        cs::set_branch_gc_gauges(id, rep.dead_now, rep.pending, rep.dead_branches);
                    }
                    cs::count_branch_events("layers_killed", rep.killed as u64);
                    cs::count_branch_events("layers_swept", rep.layers_done as u64);
                    cs::count_branch_events("rows_swept", rep.swept_rows as u64);
                    if rep.killed + rep.swept_rows + rep.branches > 0 || rep.dead_now > 0 {
                        tracing::info!(volume = %id, apply = cfg.params.apply, report = %rep.lines.join(" | "), "bloom_trace branch-gc: volume");
                    }
                }
                Err(e) => {
                    tracing::warn!(volume = %id, error = %e, "branch gc: volume failed");
                    cs::count_gc_objects("volume_error", 1);
                }
            }
        }
        match gc::run(
            &fleet,
            id,
            &store,
            &["mark", "verify", "delete", "finish"],
            &cfg.params,
            &move || a(),
        )
        .await
        {
            Ok(rep) => {
                if let Some(st) = &rep.stats {
                    cs::set_volume_liveness(
                        id,
                        st.live_bytes,
                        st.dead_bytes,
                        st.orphan_objects as u64,
                        st.orphan_bytes,
                    );
                }
                if rep.skipped && rep.marked == 0 && rep.deleted == 0 {
                    continue;
                }
                vols += 1;
                marked += rep.marked;
                deleted += rep.deleted;
                failed += rep.failed;
                cs::count_gc_objects("marked", rep.marked as u64);
                cs::count_gc_objects("resurrected", rep.resurrected as u64);
                cs::count_gc_objects("deleted", rep.deleted as u64);
                cs::count_gc_objects("failed", rep.failed as u64);
                cs::count_gc_objects("finished", rep.finished as u64);
                cs::count_gc_bytes_marked(rep.marked_bytes);
                tracing::info!(volume = %id, apply = cfg.params.apply, report = %rep.lines.join(" | "), "gc cycle: volume");
            }
            Err(e) => {
                tracing::warn!(volume = %id, error = %e, "gc cycle: volume failed");
                cs::count_gc_objects("volume_error", 1);
            }
        }
    }
    cs::count_gc_cycle("ok");
    tracing::info!(
        volumes_with_work = vols,
        marked,
        deleted,
        failed,
        secs = t0.elapsed().as_secs(),
        apply = cfg.params.apply,
        "gc cycle finished"
    );
}

/// The scheduler loop (never returns): polls the election; the leader runs a cycle every `interval`.
pub async fn run(fleet: Arc<Fleet>, store: Arc<dyn ChunkStore>, cfg: SchedulerConfig) {
    let mut raw = [0u8; 8];
    let _ = ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut raw);
    let participant = match ParticipantId::new(format!("bloom-gc#{}", bloom_fs_core::chunkstore::hex(&raw))) {
        Ok(p) => p,
        Err(e) => {
            tracing::error!(error = %e, "object garbage collector not started: invalid election participant id");
            return;
        }
    };
    // ONE election per OBJECT STORE: collectors that share a store must not run together, collectors of different stores (several servers on one database with their own memory stores, two buckets) must not
    // wait for each other. BLOOMD_GC_GROUP overrides; s3 = bucket + key prefix; mem/dir stores are private to the process, so each is the leader of its own election.
    let group = store_group(&store, &raw);
    let election_name = format!("{ELECTION_PREFIX}-{group}");
    let uses_election = store.name() == "s3";
    tracing::info!(participant = %participant_str(&participant), interval_s = cfg.interval.as_secs(), lease_s = cfg.lease.as_secs(), apply = cfg.params.apply, only = ?cfg.only, election = %election_name, "gc scheduler starting");
    while let Err(e) = ensure_control(&fleet, cfg.lease).await {
        tracing::warn!(error = %e, "gc scheduler: cannot prepare the leader election, retrying");
        tokio::time::sleep(Duration::from_secs(10)).await;
    }
    let clock = Instant::now();
    let mut local = LocalState::with_lease(cfg.lease);
    let valid_until_ms = Arc::new(AtomicI64::new(0));
    let running = Arc::new(AtomicBool::new(false));
    let mut last_end: Option<Instant> = None;
    let prev_dead: Arc<std::sync::Mutex<std::collections::HashMap<String, std::collections::BTreeSet<i64>>>> =
        Arc::default();
    let mut was_leader = false;
    let mut announced = false;
    let mut pause = cfg.lease / 3;
    loop {
        // a mem/dir store is private to this process: nobody else collects it, so there is no election
        if !uses_election {
            valid_until_ms.store(i64::MAX / 2, Ordering::SeqCst);
            cs::set_gc_leader(true);
            if !announced {
                announced = true;
                was_leader = true;
                tracing::info!(
                    "gc scheduler: private {} store, this process is the only collector (no election)",
                    store.name()
                );
            }
        } else {
            match poll_once(&fleet, &election_name, &participant, &mut local, clock).await {
                PollEvent::Committed {
                    leader,
                    lease,
                    valid_until,
                } => {
                    pause = (lease / 3).clamp(Duration::from_secs(1), Duration::from_secs(30));
                    // the leadership is trusted until its lease window ends, minus a safety margin of one poll
                    let until = valid_until
                        .filter(|_| leader)
                        .map_or(0, |v| i64::try_from(v.saturating_sub(pause).as_millis()).unwrap_or(0));
                    valid_until_ms.store(until, Ordering::SeqCst);
                    cs::set_gc_leader(leader);
                    if leader != was_leader || !announced {
                        announced = true;
                        tracing::info!(
                            leader,
                            "gc scheduler: {}",
                            if leader {
                                "this process is the LEADER"
                            } else {
                                "standing by (another process holds the lease)"
                            }
                        );
                        was_leader = leader;
                    }
                }
                PollEvent::Failed => {}
            }
        }
        let lead_now = was_leader
            && valid_until_ms.load(Ordering::SeqCst) > i64::try_from(clock.elapsed().as_millis()).unwrap_or(i64::MAX);
        if lead_now && !running.load(Ordering::SeqCst) && last_end.is_none_or(|t| t.elapsed() >= cfg.interval) {
            running.store(true, Ordering::SeqCst);
            let (f, s, c, r, v) = (
                fleet.clone(),
                store.clone(),
                cfg.clone(),
                running.clone(),
                valid_until_ms.clone(),
            );
            let alive: Arc<dyn Fn() -> bool + Send + Sync> = Arc::new(move || {
                i64::try_from(clock.elapsed().as_millis()).unwrap_or(i64::MAX) < v.load(Ordering::SeqCst)
            });
            let pd = prev_dead.clone();
            tokio::spawn(async move {
                cycle(f, s, c, alive, pd).await;
                r.store(false, Ordering::SeqCst);
            });
            last_end = Some(Instant::now()); // `interval` is measured between cycle STARTS; `running` prevents overlap
        }
        tokio::time::sleep(pause).await;
    }
}
fn participant_str(p: &ParticipantId) -> String {
    format!("{p:?}")
}

/// The election group of a store: ONE per shared object store (s3: bucket + prefix), private per process for mem/dir. BLOOMD_GC_GROUP overrides. Shared by the GC scheduler and the spiller.
pub(crate) fn store_group(store: &Arc<dyn ChunkStore>, raw: &[u8; 8]) -> String {
    let sanitize = |x: String| {
        x.chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '-'
                }
            })
            .collect::<String>()
    };
    std::env::var("BLOOMD_GC_GROUP")
        .ok()
        .filter(|g| !g.is_empty())
        .unwrap_or_else(|| {
            if store.name() == "s3" {
                sanitize(format!(
                    "s3-{}-{}",
                    std::env::var("BLOOMD_CHUNK_BUCKET")
                        .unwrap_or_default()
                        .trim_matches('"'),
                    std::env::var("BLOOMD_CHUNK_PREFIX").unwrap_or_else(|_| "chunks/".into())
                ))
            } else {
                format!("{}-{}", store.name(), bloom_fs_core::chunkstore::hex(raw))
            }
        })
}

/// A leader-elected periodic task (used by the repack job; the spiller has its own copy of this loop): polls the election `<prefix>-<store group>` (mem/dir stores are
/// private: no election) and runs `cycle` every `interval` while this process leads. `cycle` gets the fleet, the store and an `alive()` check that turns false when the lease is lost.
pub(crate) type CycleFn = Arc<
    dyn Fn(
            Arc<Fleet>,
            Arc<dyn ChunkStore>,
            Arc<dyn Fn() -> bool + Send + Sync>,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
        + Send
        + Sync,
>;
pub(crate) async fn run_leader_loop(
    fleet: Arc<Fleet>,
    store: Arc<dyn ChunkStore>,
    lease: Duration,
    interval: Duration,
    election_prefix: &str,
    label: &str,
    cycle: CycleFn,
) {
    let mut raw = [0u8; 8];
    let _ = ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut raw);
    let participant = match ParticipantId::new(format!("{label}#{}", bloom_fs_core::chunkstore::hex(&raw))) {
        Ok(p) => p,
        Err(e) => {
            tracing::error!(label, error = %e, "leader loop not started: invalid election participant id");
            return;
        }
    };
    let election_name = format!("{election_prefix}-{}", store_group(&store, &raw));
    let uses_election = store.name() == "s3";
    tracing::info!(label, election = %election_name, interval_s = interval.as_secs(), "leader loop starting");
    while let Err(e) = ensure_control(&fleet, lease).await {
        tracing::warn!(label, error = %e, "cannot prepare the leader election, retrying");
        tokio::time::sleep(Duration::from_secs(10)).await;
    }
    let clock = Instant::now();
    let mut local = LocalState::with_lease(lease);
    let valid_until_ms = Arc::new(AtomicI64::new(0));
    let running = Arc::new(AtomicBool::new(false));
    let (mut last_start, mut was_leader, mut announced, mut pause) = (None::<Instant>, false, false, lease / 3);
    loop {
        if !uses_election {
            valid_until_ms.store(i64::MAX / 2, Ordering::SeqCst);
            was_leader = true;
            if !announced {
                announced = true;
                tracing::info!(
                    label,
                    "private {} store, this process is the only runner (no election)",
                    store.name()
                );
            }
        } else {
            match poll_once(&fleet, &election_name, &participant, &mut local, clock).await {
                PollEvent::Committed {
                    leader,
                    lease,
                    valid_until,
                } => {
                    pause = (lease / 3).clamp(Duration::from_secs(1), Duration::from_secs(30));
                    let until = valid_until
                        .filter(|_| leader)
                        .map_or(0, |v| i64::try_from(v.saturating_sub(pause).as_millis()).unwrap_or(0));
                    valid_until_ms.store(until, Ordering::SeqCst);
                    if leader != was_leader || !announced {
                        announced = true;
                        tracing::info!(
                            label,
                            leader,
                            "{}",
                            if leader {
                                "this process is the LEADER"
                            } else {
                                "standing by (another process holds the lease)"
                            }
                        );
                        was_leader = leader;
                    }
                }
                PollEvent::Failed => {}
            }
        }
        let lead_now = was_leader
            && valid_until_ms.load(Ordering::SeqCst) > i64::try_from(clock.elapsed().as_millis()).unwrap_or(i64::MAX);
        if lead_now && !running.load(Ordering::SeqCst) && last_start.is_none_or(|t| t.elapsed() >= interval) {
            running.store(true, Ordering::SeqCst);
            let (f, st, r, v, c) = (
                fleet.clone(),
                store.clone(),
                running.clone(),
                valid_until_ms.clone(),
                cycle.clone(),
            );
            let alive: Arc<dyn Fn() -> bool + Send + Sync> = Arc::new(move || {
                i64::try_from(clock.elapsed().as_millis()).unwrap_or(i64::MAX) < v.load(Ordering::SeqCst)
            });
            tokio::spawn(async move {
                c(f, st, alive).await;
                r.store(false, Ordering::SeqCst);
            });
            last_start = Some(Instant::now());
        }
        tokio::time::sleep(if uses_election { pause } else { Duration::from_secs(1) }).await;
    }
}
