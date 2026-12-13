//! bloom-fs-core: the file system semantics of bloom-fs over the PostgreSQL store (`bloom-fs-store`).
//!
//! - [`model`]: the record types (inode, dirent, chunk, branch, commit, layer, tag, ...) and their Avro schemas;
//! - [`fsops`]: the file system operations, inside the caller's transaction (views over the layer stack, copy-up, whiteouts, Batch);
//! - [`merge`] and [`linemerge`]: three-way merge of branches, optionally line by line;
//! - [`branchgc`]: reachability of layers and commits for the branch GC;
//! - [`layersum`]: per-layer summaries that let a read skip layers;
//! - [`locks`]: cross-mount fcntl / flock locks and client leases;
//! - [`chunkstore`]: the seam to the object store holding file bytes;
//! - [`store`], [`pgglue`]: store helpers and the inode-block source;
//! - [`error`]: the domain error (POSIX errno or a store failure, retried on PG serialization failures).

#![recursion_limit = "256"]

pub mod branchgc;
pub mod chunkstore;
pub mod error;
pub mod fsops;
pub mod layersum;
pub mod linemerge;
pub mod locks;
pub mod merge;
pub mod model;
pub mod pgglue;
mod poison;
pub mod store;
