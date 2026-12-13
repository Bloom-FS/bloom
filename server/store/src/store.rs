//! The storage seam: the eight record calls the bloom-fs core makes. The PostgreSQL store implements it; nothing else does.
use std::fmt::Debug;

use async_trait::async_trait;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::codec::CodecDefinition;
use crate::errors::RecordError;
use crate::index::Index;
use crate::key::{ElementOwned, PrimaryKey};
use crate::metadata::ModelGeneration;
use crate::scan::{
    IndexRecord, RawScanEndKey, RawScanStartKey, ReadMode as RecordReadMode, ScanLimit, ScanProperty, Statistics,
    TupleRange,
};

#[async_trait]
pub trait Store: Send + Sync {
    async fn load_record<T: DeserializeOwned + Send + Sync + Debug + PrimaryKey + CodecDefinition>(
        &self,
        pk: &[ElementOwned],
        mode: RecordReadMode,
    ) -> Result<Option<T>, RecordError>;
    /// A serializable forward scan: the range it covered is re-checked at commit (a row added, removed or changed in it fails the commit).
    async fn scan_raw_records<T: DeserializeOwned + Send + Sync + Debug + PrimaryKey + CodecDefinition>(
        &self,
        start: &RawScanStartKey,
        end: &RawScanEndKey,
        limit: ScanLimit,
    ) -> Result<Vec<T>, RecordError>;
    /// Like `scan_raw_records`, with the stored size (bytes of the value) of each row, in either direction. Only a forward scan can be
    /// serializable (re-checked at commit): a serializable reverse scan is refused with [`RecordError::UnsupportedRead`]; a snapshot scan
    /// (either direction) is never re-checked, so no write decision may depend on it.
    async fn scan_raw_records_sized<T: DeserializeOwned + Send + Sync + Debug + PrimaryKey + CodecDefinition>(
        &self,
        start: &RawScanStartKey,
        end: &RawScanEndKey,
        limit: ScanLimit,
        mode: RecordReadMode,
        dir: ScanProperty,
    ) -> Result<Vec<(T, i64)>, RecordError>;
    async fn store_record<T: Serialize + DeserializeOwned + PrimaryKey + CodecDefinition + Sync + Send + Debug>(
        &self,
        data: &T,
    ) -> Result<(), RecordError>;
    async fn delete_record<T: Serialize + DeserializeOwned + PrimaryKey + Sync + Send + Debug + CodecDefinition>(
        &self,
        data: &T,
    ) -> Result<Option<()>, RecordError>;
    /// Aggregated index values per group, in `prop` order. Snapshot only (index scans are never re-checked at commit): a serializable
    /// index scan is refused with [`RecordError::UnsupportedRead`].
    async fn scan_index(
        &self,
        index: &Index,
        range: &TupleRange,
        limit: ScanLimit,
        prop: ScanProperty,
        mode: RecordReadMode,
    ) -> Result<Vec<IndexRecord>, RecordError>;
    async fn record_global_statistics(&self) -> Result<Statistics, RecordError>;
    /// Record count and bytes of one record type.
    async fn record_statistics_for(&self, rt: &str) -> Result<Statistics, RecordError>;
    async fn record_storage_quota(&self) -> Result<Option<u64>, RecordError>;
    /// The model generation stamped in the store when it was opened (`None`: pre-generation store).
    fn stored_data_generation(&self) -> Option<ModelGeneration>;
}
