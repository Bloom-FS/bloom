//! Domain error: a POSIX errno or a store (PostgreSQL) failure.
use bloom_fs_store::{CodecError, RecordError};

#[derive(Debug, thiserror::Error)]
pub enum BloomFsError {
    /// A store (PostgreSQL) failure: serialization failure and deadlock are retried by the transaction runner, a COMMIT without an answer is `maybe committed`.
    #[error("store error: {0}")]
    Store(#[source] RecordError),
    /// A POSIX errno (ENOENT = 2, ...). Not retryable.
    #[error("errno {0}")]
    Errno(i32),
    /// A `Batch` op failed with a POSIX errno; `index` is the op (reported as `x-failed-op`). Nothing was applied.
    #[error("batch op {index} failed: errno {errno}")]
    BatchOp { index: usize, errno: i32 },
    /// A malformed request (limits, empty oneof, bad sequence start).
    #[error("invalid request: {0}")]
    Invalid(String),
    /// The client's lock lease expired (or was never created / has another epoch): every lock it held is gone.
    #[error("lease lost: {0}")]
    LeaseLost(String),
    /// The target branch is being merged into: retry once the merge ended (retryable).
    #[error("busy: {0}")]
    Busy(String),
    /// The request does not fit one transaction / a configured limit; the same request will always fail (NOT retryable).
    #[error("too large: {0}")]
    TooLarge(String),
    /// A batch whose `batch_seq` is older than the last applied one.
    #[error("stale batch: {0}")]
    Stale(String),
    /// A server-side failure that is not the store's (a panicked or cancelled task): internal, not retryable.
    #[error("internal: {0}")]
    Internal(String),
    /// The batch spent more than its time budget (`BLOOMD_BATCH_BUDGET_MS`) BEFORE the commit was sent: nothing was applied, the client must split it.
    /// `fit_ops` is an estimate of how many of these ops fit the budget (from the measured time per op).
    #[error("batch too slow: {elapsed_ms} ms for {ops_done} ops, budget {budget_ms} ms; about {fit_ops} ops fit")]
    BatchSlow {
        fit_ops: usize,
        elapsed_ms: u64,
        ops_done: usize,
        budget_ms: u64,
        open_ms: u64,
    },
    /// The database is overloaded (opening the transaction took too long): nothing was applied, retry later WITHOUT splitting.
    #[error("overloaded: {0}")]
    Overloaded(String),
}

impl BloomFsError {
    /// The store error under this one, if it is one.
    #[must_use]
    pub fn store_error(&self) -> Option<&RecordError> {
        if let Self::Store(e) = self { Some(e) } else { None }
    }
    /// SQLSTATE of the PostgreSQL error behind this error, if any.
    #[must_use]
    pub fn pg_sqlstate(&self) -> Option<&str> {
        self.store_error()?.sqlstate()
    }
    /// True when the whole transaction must be redone (serialization failure 40001, deadlock 40P01).
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        self.store_error().is_some_and(RecordError::is_retryable)
    }
    /// `(consumed, limit)` of a quota refusal: permanent for the request until space is freed or the quota raised.
    #[must_use]
    pub fn quota_exceeded(&self) -> Option<(u64, u64)> {
        match self.store_error()? {
            RecordError::QuotaExceeded { consumed, limit } => Some((*consumed, *limit)),
            _ => None,
        }
    }
    /// The unknown writer-schema fingerprint behind this error, if any: a permanent data problem, never retryable.
    #[must_use]
    pub fn schema_missing(&self) -> Option<String> {
        match self.store_error()? {
            RecordError::Codec(CodecError::SchemaNotExists(fp)) => Some(fp.clone()),
            _ => None,
        }
    }
}

/// Whether a failed request changed nothing, for the `x-outcome` trailer: `"not-applied"` when the failure happened before the commit was sent (validation, limits, conflicts
/// exhausted, the batch time budget, an overloaded store, any statement error), `"unknown"` when the COMMIT got no answer (connection lost) or in a task that may have run past it.
#[must_use]
pub fn outcome_of(e: &BloomFsError) -> &'static str {
    match e {
        BloomFsError::Internal(_) => "unknown",
        BloomFsError::Store(r) if r.is_maybe_committed() => "unknown",
        _ => "not-applied",
    }
}

impl From<RecordError> for BloomFsError {
    fn from(e: RecordError) -> Self {
        Self::Store(e)
    }
}

pub const EPERM: i32 = 1;
pub const ENOENT: i32 = 2;
pub const EIO: i32 = 5;
pub const EACCES: i32 = 13;
pub const EDQUOT: i32 = 122;
pub const EEXIST: i32 = 17;
pub const ENOTDIR: i32 = 20;
pub const EISDIR: i32 = 21;
pub const EINVAL: i32 = 22;
pub const EFBIG: i32 = 27;
pub const ENOSPC: i32 = 28;
pub const ENAMETOOLONG: i32 = 36;
pub const ENOLCK: i32 = 37;
pub const EMLINK: i32 = 31;
pub const ENOSYS: i32 = 38;
pub const E2BIG: i32 = 7;
pub const ERANGE: i32 = 34;
pub const ENODATA: i32 = 61;
pub const ENOTSUP: i32 = 95;
pub const ENOTEMPTY: i32 = 39;

#[cfg(test)]
mod tests {
    use super::*;

    fn pg(code: &str) -> BloomFsError {
        BloomFsError::from(RecordError::Pg {
            code: code.into(),
            message: "x".into(),
        })
    }

    #[test]
    fn serialization_failures_and_deadlocks_are_retried() {
        for c in ["40001", "40P01"] {
            let e = pg(c);
            assert!(e.is_retryable(), "{c}");
            assert_eq!(e.pg_sqlstate(), Some(c));
            assert_eq!(outcome_of(&e), "not-applied");
        }
        for c in ["23505", "42P01", "08000", "57014"] {
            assert!(!pg(c).is_retryable(), "{c} is not retried by the loop");
        }
    }

    #[test]
    fn domain_errors_are_not_retried() {
        for e in [
            BloomFsError::Errno(2),
            BloomFsError::Invalid("x".into()),
            BloomFsError::Busy("x".into()),
            BloomFsError::TooLarge("x".into()),
            BloomFsError::Stale("x".into()),
            BloomFsError::LeaseLost("x".into()),
            BloomFsError::Internal("x".into()),
        ] {
            assert_eq!(e.pg_sqlstate(), None);
            assert!(!e.is_retryable(), "{e}");
        }
    }

    #[test]
    fn outcome_table() {
        for e in [
            BloomFsError::Errno(2),
            BloomFsError::Invalid("x".into()),
            BloomFsError::Busy("x".into()),
            BloomFsError::TooLarge("x".into()),
            BloomFsError::Stale("x".into()),
            BloomFsError::Overloaded("x".into()),
            BloomFsError::BatchSlow {
                fit_ops: 1,
                elapsed_ms: 1,
                ops_done: 1,
                budget_ms: 1,
                open_ms: 0,
            },
            pg("23505"),
            pg("40001"),
        ] {
            assert_eq!(outcome_of(&e), "not-applied", "{e}");
        }
        assert_eq!(outcome_of(&BloomFsError::Internal("x".into())), "unknown");
        assert_eq!(
            outcome_of(&BloomFsError::from(RecordError::CommitUnknown(
                "connection closed".into()
            ))),
            "unknown"
        );
    }

    #[test]
    fn quota_refusal_is_found() {
        let q = BloomFsError::from(RecordError::QuotaExceeded { consumed: 7, limit: 5 });
        assert_eq!(q.quota_exceeded(), Some((7, 5)));
        assert_eq!(q.pg_sqlstate(), None);
        assert_eq!(outcome_of(&q), "not-applied");
        assert_eq!(pg("40001").quota_exceeded(), None);
        assert_eq!(BloomFsError::Errno(28).quota_exceeded(), None);
    }

    #[test]
    fn a_missing_writer_schema_is_found_and_is_not_applied() {
        let m = BloomFsError::from(RecordError::Codec(CodecError::SchemaNotExists("addd77ca".into())));
        assert_eq!(m.schema_missing().as_deref(), Some("addd77ca"));
        assert_eq!(
            outcome_of(&m),
            "not-applied",
            "the decode fails before any mutation commits"
        );
        assert_eq!(pg("40001").schema_missing(), None);
        assert_eq!(
            BloomFsError::from(RecordError::QuotaExceeded { consumed: 7, limit: 5 }).schema_missing(),
            None
        );
        assert_eq!(BloomFsError::Errno(2).schema_missing(), None);
    }
}
