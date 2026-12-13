//! Scan vocabulary: bounds, limits, read modes, tuple ranges, index entries, statistics.
use std::time::Duration;

use crate::key::ElementOwned;

/// How a scan starts.
#[derive(Debug, Clone, PartialEq)]
pub enum RawScanStartKey {
    Beginning,
    From(Vec<ElementOwned>),
    After(Vec<ElementOwned>),
}
/// How a scan ends.
#[derive(Debug, Clone, PartialEq)]
pub enum RawScanEndKey {
    End,
    KeyPrefix(Vec<ElementOwned>),
    ElementPrefix(Vec<ElementOwned>),
    Before(Vec<ElementOwned>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanLimit {
    Unbounded,
    Count(usize),
    Time(Duration),
    CountOrTime(usize, Duration),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ScanProperty {
    #[default]
    Forward,
    Reverse,
}

/// PostgreSQL READ COMMITTED adds no read conflict (see the store docs for what the PG store does instead).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadMode {
    Serializable,
    Snapshot,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TupleRangeKeyMode {
    Inclusive,
    Exclusive,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TupleRange {
    pub start: Vec<ElementOwned>,
    pub start_mode: TupleRangeKeyMode,
    pub end: Vec<ElementOwned>,
    pub end_mode: TupleRangeKeyMode,
    pub limit: Option<usize>,
}
impl TupleRange {
    #[must_use]
    pub fn new_empty() -> Self {
        Self {
            start: Vec::new(),
            start_mode: TupleRangeKeyMode::Inclusive,
            end: Vec::new(),
            end_mode: TupleRangeKeyMode::Inclusive,
            limit: None,
        }
    }
    /// Every entry whose key starts with `prefix`.
    #[must_use]
    pub fn new_with_prefix(prefix: Vec<ElementOwned>, limit: Option<usize>) -> Self {
        Self {
            start: prefix.clone(),
            start_mode: TupleRangeKeyMode::Inclusive,
            end: prefix,
            end_mode: TupleRangeKeyMode::Inclusive,
            limit,
        }
    }
}

/// One index entry: the key elements (the group) and the value (8 bytes little endian for sum and max_ever).
#[derive(Debug, Clone, PartialEq)]
pub struct IndexRecord {
    pub key: Vec<ElementOwned>,
    pub value: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Statistics {
    pub count: i64,
    pub storage: i64,
}
