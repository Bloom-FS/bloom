//! bloom-fs-store: the storage layer of bloom-fs on PostgreSQL.
//!
//! - [`key`], [`codec`], [`metadata`], [`index`], [`scan`], [`errors`]: the record vocabulary and the model registry (Avro schemas, fingerprints, generations).
//! - [`store`]: the `Store` trait (the eight record calls the core makes). [`pg`]: its PostgreSQL implementation.
//! - `#[derive(Record)]` (from `bloom-fs-store-derive`) implements the key, codec and describe traits for a model struct.
#![recursion_limit = "256"]

pub mod catalog;
pub mod codec;
pub mod errors;
pub mod index;
pub mod key;
pub mod metadata;
pub mod pg;
mod poison;
pub mod scan;
pub mod store;

pub use bloom_fs_store_derive::Record;
pub use catalog::{Catalog, schema_of};
pub use codec::{CodecDefinition, CodecKind, encode_schema};
pub use errors::{CodecError, RecordError};
pub use index::{Index as RecordIndex, IndexKind, KeyExpression};
pub use key::{ElementOwned, KeyPart, KeyTuple, PrimaryKey, PrimaryKeyDefinition, format_primary_key};
pub use metadata::{
    DEFAULT_RECORD_DATA_GENERATION, DescribeRecord, Fingerprint, IndexDef, MetadataError, ModelGeneration,
    RecordMetadata, RecordMetadataBuilder, RecordType, SchemaRevision,
};
pub use pg::{PgCodec, PgConn, PgStore, PgVolume, SUM_SHARDS, is_retryable};
pub use scan::{
    IndexRecord as RecordIndexEntry, RawScanEndKey, RawScanStartKey, ReadMode as RecordReadMode, ScanLimit,
    ScanProperty, Statistics as RecordStatistics, TupleRange, TupleRangeKeyMode,
};
pub use store::Store;

/// What the derive's generated tests call to check that a schema parses.
#[doc(hidden)]
pub mod __record_derive {
    pub use crate::codec::encode_schema;
}
