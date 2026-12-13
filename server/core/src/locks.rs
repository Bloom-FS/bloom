//! Cross-mount fcntl / flock locks.
//!
//! The table lives in PostgreSQL: `LockSet` rows keyed `(branch, ino, class, client_id, owner)` holding the owner's normalized
//! range list, `ClientLock` rows (the same key re-ordered, client first) for per-client release, and one `Lease` row per client.
//! One short transaction per call, nothing in memory, no waiters (a blocking lock is the client polling `set_lock`).
//! A lock is LIVE while the lease of its client is unexpired: an expired holder never blocks anybody, whether or not the sweeper
//! already removed its rows. Lease rows are never deleted, so a lease epoch is never reused.
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use crate::store::Store;
use bloom_fs_store::{ElementOwned, RawScanEndKey, RawScanStartKey, RecordReadMode, ScanLimit};

use crate::error::{BloomFsError, EINVAL, ENOLCK};
use crate::model::{ClientLock, Lease, LockSet};

type R<T> = Result<T, BloomFsError>;

pub const T_UNLOCK: u8 = 0;
pub const T_READ: u8 = 1;
pub const T_WRITE: u8 = 2;
pub const LC_POSIX: i64 = 0;
pub const LC_FLOCK: i64 = 1;
/// Ranges one owner may hold on one inode (after normalization).
pub const MAX_RANGES: usize = 1024;
const MAX_OWNERS_PER_INO: usize = 4096;

static LEASE_TTL_S: AtomicU64 = AtomicU64::new(20);
pub fn set_lease_ttl_s(s: u64) {
    LEASE_TTL_S.store(s.max(1), Relaxed);
}
#[must_use]
pub fn lease_ttl_s() -> u64 {
    LEASE_TTL_S.load(Relaxed)
}
#[must_use]
pub fn now_ms() -> i64 {
    crate::fsops::now_ns() / 1_000_000
}

// ---- counters for the metrics endpoint: op x result
pub const OPS: [&str; 5] = ["set", "get", "release_owner", "release_client", "renew"];
pub const RESULTS: [&str; 4] = ["ok", "conflict", "lost", "error"];
static CALLS: [AtomicU64; 20] = [const { AtomicU64::new(0) }; 20];
static LEASES_EXPIRED: AtomicU64 = AtomicU64::new(0);
static EXPIRED_CONFLICTS: AtomicU64 = AtomicU64::new(0);
static LOCKS_HELD: AtomicU64 = AtomicU64::new(0);
static LEASES_ACTIVE: AtomicU64 = AtomicU64::new(0);
/// `op` index into `OPS`, `res` index into `RESULTS`.
pub fn note_call(op: usize, res: usize) {
    CALLS[op * 4 + res].fetch_add(1, Relaxed);
}
#[must_use]
pub fn call_count(op: usize, res: usize) -> u64 {
    CALLS[op * 4 + res].load(Relaxed)
}
#[must_use]
pub fn gauges() -> (u64, u64, u64, u64) {
    (
        LOCKS_HELD.load(Relaxed),
        LEASES_ACTIVE.load(Relaxed),
        LEASES_EXPIRED.load(Relaxed),
        EXPIRED_CONFLICTS.load(Relaxed),
    )
}
pub fn set_census(locks: u64, leases: u64) {
    LOCKS_HELD.store(locks, Relaxed);
    LEASES_ACTIVE.store(leases, Relaxed);
}

// ---------------- range algebra (pure)
/// One byte range `[start, end]` (inclusive) of a lock type (`T_READ` / `T_WRITE`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rng {
    pub start: u64,
    pub end: u64,
    pub t: u8,
}

#[must_use]
pub fn encode(r: &[Rng]) -> Vec<u8> {
    let mut b = Vec::with_capacity(r.len() * 17);
    for x in r {
        b.extend_from_slice(&x.start.to_le_bytes());
        b.extend_from_slice(&x.end.to_le_bytes());
        b.push(x.t);
    }
    b
}
#[must_use]
pub fn decode(b: &[u8]) -> Vec<Rng> {
    b.as_chunks::<17>()
        .0
        .iter()
        .map(|c| Rng {
            start: u64::from_le_bytes(std::array::from_fn(|i| c[i])),
            end: u64::from_le_bytes(std::array::from_fn(|i| c[8 + i])),
            t: c[16],
        })
        .collect()
}
/// The first (smallest start) range of `ranges` that overlaps `[s, e]` and conflicts with a lock of type `t` (a write on either side).
#[must_use]
pub fn conflicting(ranges: &[Rng], t: u8, s: u64, e: u64) -> Option<Rng> {
    ranges
        .iter()
        .filter(|r| r.start <= e && s <= r.end && (t == T_WRITE || r.t == T_WRITE))
        .min_by_key(|r| r.start)
        .copied()
}
/// Sets `[s, e]` to type `t` (`T_UNLOCK` removes it): ranges are split at the borders, the new one replaces what was there
/// (an atomic upgrade / downgrade), and adjacent ranges of the same type are coalesced. The list stays sorted and disjoint.
pub fn apply(ranges: &mut Vec<Rng>, t: u8, s: u64, e: u64) {
    let mut out: Vec<Rng> = Vec::with_capacity(ranges.len() + 2);
    for r in ranges.iter() {
        if r.end < s || r.start > e {
            out.push(*r);
            continue;
        }
        if r.start < s {
            out.push(Rng {
                start: r.start,
                end: s - 1,
                t: r.t,
            });
        }
        if r.end > e {
            out.push(Rng {
                start: e + 1,
                end: r.end,
                t: r.t,
            });
        }
    }
    if t != T_UNLOCK {
        out.push(Rng { start: s, end: e, t });
    }
    out.sort_by_key(|r| r.start);
    let mut merged: Vec<Rng> = Vec::with_capacity(out.len());
    for r in out {
        match merged.last_mut() {
            Some(l) if l.t == r.t && l.end.checked_add(1) == Some(r.start) => l.end = r.end,
            _ => merged.push(r),
        }
    }
    *ranges = merged;
}

// ---------------- records
fn bits(owner: u64) -> i64 {
    i64::from_ne_bytes(owner.to_ne_bytes())
}
fn lock_prefix(branch: &str, ino: i64, cls: i64) -> Vec<ElementOwned> {
    vec![
        ElementOwned::String(branch.to_string()),
        ElementOwned::Int(ino),
        ElementOwned::Int(cls),
    ]
}
async fn lease_of(ldb: &impl Store, client: &str, mode: RecordReadMode) -> R<Option<Lease>> {
    Ok(ldb.load_record::<Lease>(&Lease::key(client.to_string())?, mode).await?)
}

/// The caller's own lease must exist, be unexpired and carry `epoch`; it is extended (a blind write, at most every third of the TTL).
async fn check_and_bump(ldb: &mut impl Store, client: &str, epoch: u64, now: i64, bump: bool) -> R<()> {
    let ttl_ms = i64::try_from(lease_ttl_s()).unwrap_or(20) * 1000;
    let Some(l) = lease_of(ldb, client, RecordReadMode::Snapshot).await? else {
        return Err(BloomFsError::LeaseLost("no lease: call RenewLease first".into()));
    };
    if l.expires_ms <= now || l.epoch != i64::try_from(epoch).unwrap_or(-1) {
        return Err(BloomFsError::LeaseLost(format!(
            "lease of {client} expired or epoch {epoch} is not {}",
            l.epoch
        )));
    }
    if bump && l.expires_ms - now < ttl_ms * 2 / 3 {
        ldb.store_record(&Lease {
            expires_ms: now + ttl_ms,
            ..l
        })
        .await?;
    }
    Ok(())
}
fn check_client(client: &str) -> R<()> {
    // the server checks the caller's own id (<= 64 bytes) and may prefix the verified token subject (<= 48 bytes + "/"): 128 bounds the stored key
    if client.is_empty() || client.len() > 128 {
        return Err(BloomFsError::Invalid("client_id must be 1 to 128 bytes".into()));
    }
    Ok(())
}

/// Who blocks a lock request: the range of another live owner.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Holder {
    pub rng: Rng,
    pub client_id: String,
    pub pid: u32,
}
pub struct SetOut {
    pub granted: bool,
    pub conflict: Option<Holder>,
}

/// Finds the smallest conflicting range of the OTHER owners on `(branch, ino, cls)`. A conflicting owner whose lease is dead is
/// removed when `reap` (a writer transaction) and ignored otherwise. Returns (holder, own row if any, rows removed).
async fn scan_conflicts(
    ldb: &mut impl Store,
    branch: &str,
    ino: i64,
    cls: i64,
    client: &str,
    owner: i64,
    t: u8,
    s: u64,
    e: u64,
    now: i64,
    reap: bool,
) -> R<(Option<Holder>, Option<LockSet>, usize)> {
    let start = RawScanStartKey::From(lock_prefix(branch, ino, cls));
    let end = RawScanEndKey::KeyPrefix(lock_prefix(branch, ino, cls));
    let rows = ldb
        .scan_raw_records::<LockSet>(&start, &end, ScanLimit::Count(MAX_OWNERS_PER_INO))
        .await?;
    let (mut best, mut own, mut removed): (Option<Holder>, Option<LockSet>, usize) = (None, None, 0);
    for r in rows {
        if r.client_id == client && r.owner == owner {
            own = Some(r);
            continue;
        }
        let Some(c) = conflicting(&decode(&r.ranges), t, s, e) else {
            continue;
        };
        let live = lease_of(ldb, &r.client_id, RecordReadMode::Serializable)
            .await?
            .is_some_and(|l| l.expires_ms > now);
        if live {
            if best.as_ref().is_none_or(|b| c.start < b.rng.start) {
                best = Some(Holder {
                    rng: c,
                    client_id: r.client_id.clone(),
                    pid: u32::try_from(r.pid).unwrap_or(0),
                });
            }
        } else if reap {
            ldb.delete_record(&ClientLock {
                client_id: r.client_id.clone(),
                branch: r.branch.clone(),
                ino: r.ino,
                cls: r.cls,
                owner: r.owner,
                since_ms: 0,
            })
            .await?;
            ldb.delete_record(&r).await?;
            removed += 1;
            EXPIRED_CONFLICTS.fetch_add(1, Relaxed);
        }
    }
    Ok((best, own, removed))
}

/// `F_SETLK`: grant or refuse (never blocks). `T_UNLOCK` never conflicts.
#[allow(clippy::too_many_arguments)]
pub async fn set_lock(
    ldb: &mut impl Store,
    branch: &str,
    ino: i64,
    client: &str,
    epoch: u64,
    owner: u64,
    cls: i64,
    t: u8,
    start: u64,
    end: u64,
    pid: u32,
) -> R<SetOut> {
    check_client(client)?;
    let (s, e) = if cls == LC_FLOCK { (0, u64::MAX) } else { (start, end) };
    if s > e || t > T_WRITE || !(cls == LC_POSIX || cls == LC_FLOCK) {
        return Err(BloomFsError::Errno(EINVAL));
    }
    let now = now_ms();
    check_and_bump(ldb, client, epoch, now, true).await?;
    let owner = bits(owner);
    let own = if t == T_UNLOCK {
        ldb.load_record::<LockSet>(
            &LockSet::key(branch.to_string(), ino, cls, client.to_string(), owner)?,
            RecordReadMode::Serializable,
        )
        .await?
    } else {
        let (holder, own, _) = scan_conflicts(ldb, branch, ino, cls, client, owner, t, s, e, now, true).await?;
        if let Some(h) = holder {
            return Ok(SetOut {
                granted: false,
                conflict: Some(h),
            });
        }
        own
    };
    let mut ranges = own.as_ref().map(|r| decode(&r.ranges)).unwrap_or_default();
    apply(&mut ranges, t, s, e);
    if ranges.len() > MAX_RANGES {
        return Err(BloomFsError::Errno(ENOLCK));
    }
    let ck = ClientLock {
        client_id: client.to_string(),
        branch: branch.to_string(),
        ino,
        cls,
        owner,
        since_ms: now,
    };
    match (own, ranges.is_empty()) {
        (Some(o), true) => {
            ldb.delete_record(&o).await?;
            ldb.delete_record(&ck).await?;
        }
        (None, true) => {}
        (o, false) => {
            if o.as_ref().is_none_or(|o| o.ranges != encode(&ranges)) {
                ldb.store_record(&LockSet {
                    branch: branch.to_string(),
                    ino,
                    cls,
                    client_id: client.to_string(),
                    owner,
                    pid: i64::from(pid),
                    ranges: encode(&ranges),
                })
                .await?;
            }
            if o.is_none() {
                ldb.store_record(&ck).await?;
            }
        }
    }
    Ok(SetOut {
        granted: true,
        conflict: None,
    })
}

/// `F_GETLK`: the smallest conflicting range of another live owner, if any. Read-only.
#[allow(clippy::too_many_arguments)]
pub async fn get_lock(
    ldb: &mut impl Store,
    branch: &str,
    ino: i64,
    client: &str,
    epoch: u64,
    owner: u64,
    cls: i64,
    t: u8,
    start: u64,
    end: u64,
) -> R<Option<Holder>> {
    check_client(client)?;
    let (s, e) = if cls == LC_FLOCK { (0, u64::MAX) } else { (start, end) };
    if s > e || t == T_UNLOCK || t > T_WRITE || !(cls == LC_POSIX || cls == LC_FLOCK) {
        return Err(BloomFsError::Errno(EINVAL));
    }
    let now = now_ms();
    check_and_bump(ldb, client, epoch, now, false).await?;
    Ok(
        scan_conflicts(ldb, branch, ino, cls, client, bits(owner), t, s, e, now, false)
            .await?
            .0,
    )
}

/// Drops the locks of one owner (`ino` 0 = on every inode of the branch; `cls` None = both classes). One read when there is nothing
/// to drop. Needs no valid lease (it only removes). Returns the rows removed.
pub async fn release_owner(
    ldb: &mut impl Store,
    branch: &str,
    client: &str,
    owner: u64,
    ino: i64,
    cls: Option<i64>,
) -> R<usize> {
    check_client(client)?;
    let mut prefix = vec![
        ElementOwned::String(client.to_string()),
        ElementOwned::String(branch.to_string()),
    ];
    if ino != 0 {
        prefix.push(ElementOwned::Int(ino));
    }
    let rows = ldb
        .scan_raw_records::<ClientLock>(
            &RawScanStartKey::From(prefix.clone()),
            &RawScanEndKey::KeyPrefix(prefix),
            ScanLimit::Count(5000),
        )
        .await?;
    let owner = bits(owner);
    let mut n = 0;
    for c in rows
        .into_iter()
        .filter(|c| c.owner == owner && cls.is_none_or(|k| k == c.cls))
    {
        if let Some(l) = ldb
            .load_record::<LockSet>(
                &LockSet::key(c.branch.clone(), c.ino, c.cls, c.client_id.clone(), c.owner)?,
                RecordReadMode::Serializable,
            )
            .await?
        {
            ldb.delete_record(&l).await?;
        }
        ldb.delete_record(&c).await?;
        n += 1;
    }
    Ok(n)
}

/// One slice of `release_client`: removes up to `limit` rows of the client, returns (removed, more).
pub async fn release_client_page(ldb: &mut impl Store, client: &str, limit: usize) -> R<(usize, bool)> {
    check_client(client)?;
    let prefix = vec![ElementOwned::String(client.to_string())];
    let rows = ldb
        .scan_raw_records::<ClientLock>(
            &RawScanStartKey::From(prefix.clone()),
            &RawScanEndKey::KeyPrefix(prefix),
            ScanLimit::Count(limit + 1),
        )
        .await?;
    let more = rows.len() > limit;
    let mut n = 0;
    for c in rows.into_iter().take(limit) {
        if let Some(l) = ldb
            .load_record::<LockSet>(
                &LockSet::key(c.branch.clone(), c.ino, c.cls, c.client_id.clone(), c.owner)?,
                RecordReadMode::Serializable,
            )
            .await?
        {
            ldb.delete_record(&l).await?;
        }
        ldb.delete_record(&c).await?;
        n += 1;
    }
    Ok((n, more))
}
/// Clean end of a lease (unmount): it expires now but keeps its epoch (so the next lease gets a higher one).
pub async fn end_lease(ldb: &mut impl Store, client: &str) -> R<()> {
    if let Some(l) = lease_of(ldb, client, RecordReadMode::Serializable).await? {
        ldb.store_record(&Lease { expires_ms: 0, ..l }).await?;
    }
    Ok(())
}

pub struct RenewOut {
    pub ttl_s: u64,
    pub epoch: u64,
    pub lost: bool,
    pub pending: bool,
}
/// One transaction of `RenewLease`. A live lease is extended. A missing / expired one is replaced by epoch+1, but only after every
/// stale row of the client was removed (`pending` = more slices to run first, the caller repeats), so no old lock is ever revived.
pub async fn renew_lease(ldb: &mut impl Store, client: &str) -> R<RenewOut> {
    check_client(client)?;
    let now = now_ms();
    let ttl = lease_ttl_s();
    let ttl_ms = i64::try_from(ttl).unwrap_or(20) * 1000;
    let prev = lease_of(ldb, client, RecordReadMode::Serializable).await?;
    if let Some(l) = prev.as_ref().filter(|l| l.expires_ms > now) {
        ldb.store_record(&Lease {
            expires_ms: now + ttl_ms,
            ..l.clone()
        })
        .await?;
        return Ok(RenewOut {
            ttl_s: ttl,
            epoch: u64::try_from(l.epoch).unwrap_or(0),
            lost: false,
            pending: false,
        });
    }
    let (_, more) = release_client_page(ldb, client, 500).await?;
    if more {
        return Ok(RenewOut {
            ttl_s: ttl,
            epoch: 0,
            lost: true,
            pending: true,
        });
    }
    let epoch = prev.as_ref().map_or(1, |l| l.epoch + 1);
    ldb.store_record(&Lease {
        client_id: client.to_string(),
        expires_ms: now + ttl_ms,
        epoch,
        started_ms: now,
    })
    .await?;
    // lost = a lease that ran out by time (not a clean ReleaseClient, which sets expires_ms 0)
    Ok(RenewOut {
        ttl_s: ttl,
        epoch: u64::try_from(epoch).unwrap_or(0),
        lost: prev.is_some_and(|l| l.expires_ms > 0),
        pending: false,
    })
}

// ---------------- sweeper helpers
/// A page of leases after `after` (exclusive).
pub async fn lease_page(ldb: &impl Store, after: Option<String>, limit: usize) -> R<Vec<Lease>> {
    let start = after.map_or(RawScanStartKey::Beginning, |a| {
        RawScanStartKey::From(vec![ElementOwned::String(format!("{a}\u{0}"))])
    });
    Ok(ldb
        .scan_raw_records::<Lease>(&start, &RawScanEndKey::End, ScanLimit::Count(limit))
        .await?)
}
/// Removes up to `limit` rows of `client` if its lease is expired (serializable re-check). Returns (removed, more).
pub async fn reap_expired_client(ldb: &mut impl Store, client: &str, limit: usize) -> R<(usize, bool)> {
    let now = now_ms();
    if lease_of(ldb, client, RecordReadMode::Serializable)
        .await?
        .is_some_and(|l| l.expires_ms > now)
    {
        return Ok((0, false));
    }
    let out = release_client_page(ldb, client, limit).await?;
    if out.0 > 0 && !out.1 {
        LEASES_EXPIRED.fetch_add(1, Relaxed);
    }
    Ok(out)
}
/// Census for the gauges: (rows, live leases) over everything this volume holds (bounded scan).
pub async fn census(ldb: &impl Store) -> R<(u64, u64)> {
    let rows = ldb
        .scan_raw_records::<ClientLock>(
            &RawScanStartKey::Beginning,
            &RawScanEndKey::End,
            ScanLimit::Count(200_000),
        )
        .await?;
    let leases = ldb
        .scan_raw_records::<Lease>(
            &RawScanStartKey::Beginning,
            &RawScanEndKey::End,
            ScanLimit::Count(100_000),
        )
        .await?;
    let now = now_ms();
    Ok((
        rows.len() as u64,
        leases.iter().filter(|l| l.expires_ms > now).count() as u64,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn r(s: u64, e: u64, t: u8) -> Rng {
        Rng { start: s, end: e, t }
    }
    #[test]
    fn split_and_coalesce() {
        let mut v = vec![];
        apply(&mut v, T_READ, 0, 9);
        apply(&mut v, T_READ, 10, 19);
        assert_eq!(v, vec![r(0, 19, T_READ)]);
        apply(&mut v, T_WRITE, 5, 7);
        assert_eq!(v, vec![r(0, 4, T_READ), r(5, 7, T_WRITE), r(8, 19, T_READ)]);
        apply(&mut v, T_UNLOCK, 3, 12);
        assert_eq!(v, vec![r(0, 2, T_READ), r(13, 19, T_READ)]);
        apply(&mut v, T_READ, 3, 12);
        assert_eq!(v, vec![r(0, 19, T_READ)]);
        apply(&mut v, T_UNLOCK, 0, u64::MAX);
        assert!(v.is_empty());
    }
    #[test]
    fn eof_edges() {
        let mut v = vec![];
        apply(&mut v, T_WRITE, 10, u64::MAX);
        apply(&mut v, T_UNLOCK, 20, u64::MAX);
        assert_eq!(v, vec![r(10, 19, T_WRITE)]);
        apply(&mut v, T_WRITE, 20, u64::MAX);
        assert_eq!(v, vec![r(10, u64::MAX, T_WRITE)]);
    }
    #[test]
    fn conflicts() {
        let v = vec![r(0, 4, T_READ), r(10, 20, T_WRITE)];
        assert_eq!(conflicting(&v, T_READ, 0, 100), Some(r(10, 20, T_WRITE)));
        assert_eq!(conflicting(&v, T_WRITE, 3, 3), Some(r(0, 4, T_READ)));
        assert_eq!(conflicting(&v, T_READ, 3, 3), None);
        assert_eq!(conflicting(&v, T_WRITE, 5, 9), None);
    }
    #[test]
    fn roundtrip() {
        let v = vec![r(1, 2, T_READ), r(5, u64::MAX, T_WRITE)];
        assert_eq!(decode(&encode(&v)), v);
    }
}
