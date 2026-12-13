//! Store errors. `RecordError` has the variants the core matches on (QuotaExceeded, CannotFindIndex, Codec(SchemaNotExists)) and the PostgreSQL ones.
use crate::key::ElementOwned;

#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    /// A stored row names a writer schema (fingerprint) this binary does not know: a permanent data problem.
    #[error("schema {0} not known to this binary")]
    SchemaNotExists(String),
    #[error("avro: {0}")]
    Avro(String),
}

#[derive(Debug, thiserror::Error)]
pub enum RecordError {
    /// A PostgreSQL failure with its SQLSTATE (`40001` serialization failure and `40P01` deadlock are retried by the transaction runner).
    #[error("postgres [{code}]: {message}")]
    Pg { code: String, message: String },
    /// The COMMIT did not get an answer (connection lost): the transaction may or may not have been applied. Never retried automatically.
    #[error("commit outcome unknown: {0}")]
    CommitUnknown(String),
    #[error("storage quota exceeded: {consumed} of {limit} bytes")]
    QuotaExceeded { consumed: u64, limit: u64 },
    #[error("index {0} not found")]
    CannotFindIndex(String),
    #[error(transparent)]
    Codec(#[from] CodecError),
    #[error("unsupported: {0}")]
    UnsupportedType(String),
    /// A read the store cannot give the asked guarantee for: refused instead of silently weakened. A serializable read must be
    /// re-checked at commit, and only forward record scans are (not reverse scans, not index scans): use a forward scan, or a
    /// snapshot read for a value no write decision depends on.
    #[error("unsupported read: {0}")]
    UnsupportedRead(String),
    #[error("no record type found")]
    NoRecordTypeFound,
    #[error("record not found: {0:?}")]
    RecordNotFound(Vec<ElementOwned>),
    #[error("avro: {0}")]
    GenericAvroError(Box<apache_avro::Error>),
}

impl RecordError {
    /// SQLSTATE of a PostgreSQL error, if this is one.
    #[must_use]
    pub fn sqlstate(&self) -> Option<&str> {
        if let Self::Pg { code, .. } = self {
            Some(code)
        } else {
            None
        }
    }
    /// True for a serialization failure (40001) or a deadlock (40P01): the whole transaction is redone.
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        matches!(self.sqlstate(), Some("40001" | "40P01"))
    }
    /// True when the failure happened where the commit may or may not have been applied.
    #[must_use]
    pub fn is_maybe_committed(&self) -> bool {
        matches!(self, Self::CommitUnknown(_))
    }
}

impl From<apache_avro::Error> for RecordError {
    fn from(e: apache_avro::Error) -> Self {
        Self::GenericAvroError(Box::new(e))
    }
}
impl From<apache_avro::Error> for CodecError {
    fn from(e: apache_avro::Error) -> Self {
        Self::Avro(e.to_string())
    }
}

/// Maps a tokio-postgres error: SQLSTATE kept; an error without one (connection closed, protocol) is a `Pg` error with the code `08000`.
#[must_use]
pub fn pg_error(e: &tokio_postgres::Error) -> RecordError {
    let code = e.code().map_or_else(|| "08000".to_string(), |c| c.code().to_string());
    // the database's own message (tokio-postgres prints just "db error"): what failed and on which object
    let message = e.as_db_error().map_or_else(
        || e.to_string(),
        |d| {
            format!(
                "{}{}",
                d.message(),
                d.detail().map(|x| format!(" ({x})")).unwrap_or_default()
            )
        },
    );
    if std::env::var_os("PG_DEBUG").is_some() {
        eprintln!("store pg error [{code}]: {message}");
    }
    RecordError::Pg { code, message }
}
