//! Records: everything keyed by `layer` first. Single Avro codec for all.
use std::sync::{Arc, LazyLock};

use bloom_fs_store::{
    DEFAULT_RECORD_DATA_GENERATION, DescribeRecord, KeyExpression, ModelGeneration, Record, RecordIndex,
    RecordMetadata, RecordType, SchemaRevision,
};
use serde::{Deserialize, Serialize};

#[derive(Record, Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[record(codec = avro, schema = "schemas/inode_v1.avsc")]
pub struct Inode {
    #[record(pk)]
    pub layer: i64,
    #[record(pk)]
    pub ino: i64,
    pub mode: i64,
    pub uid: i64,
    pub gid: i64,
    pub size: i64,
    pub nlink: i64,
    pub atime_ns: i64,
    pub mtime_ns: i64,
    pub ctime_ns: i64,
    pub crtime_ns: i64,
    pub generation: i64,
    pub rdev: i64,
    pub symlink: String,
}

#[derive(Record, Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[record(codec = avro, schema = "schemas/dirent_v1.avsc")]
pub struct Dirent {
    #[record(pk)]
    pub layer: i64,
    #[record(pk)]
    pub parent: i64,
    #[record(pk)]
    pub name: String,
    pub ino: i64,
    pub kind: i64,
    pub whiteout: bool,
    /// Server clock (ns) when this dirent was written. Feeds the `max_ever` directory-time index (never negative).
    pub mtime_ns: i64,
}

/// `max_ever` over `Dirent.mtime_ns`, grouped by `(layer, parent)`: the newest entry change of a directory in one
/// layer, maintained by a blind atomic max (no read, so no conflict between concurrent creators in one directory).
pub const DIR_MTIME_INDEX: &str = "dirent_dir_mtime";
fn dir_mtime_group() -> KeyExpression {
    KeyExpression::Composite(vec![
        KeyExpression::Field("layer".into()),
        KeyExpression::Field("parent".into()),
    ])
}
#[must_use]
pub fn dir_mtime_index() -> RecordIndex {
    RecordIndex::new_max_ever_index_on_field(
        DIR_MTIME_INDEX,
        "Dirent",
        KeyExpression::Field("mtime_ns".into()),
        dir_mtime_group(),
    )
}

#[derive(Record, Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[record(codec = avro, schema = "schemas/chunk_v2.avsc")]
pub struct Chunk {
    #[record(pk)]
    pub layer: i64,
    #[record(pk)]
    pub ino: i64,
    #[record(pk)]
    pub idx: i64,
    /// The bytes of an INLINE chunk; empty for a pointer row (`r#ref` set) and for a hole.
    #[serde(with = "serde_bytes")]
    pub data: Vec<u8>,
    /// Model generation 2: `r#ref.len` for a pointer row, 0 otherwise. Feeds the `chunk_ext_bytes` sum index (the external bytes the volume quota counts).
    #[serde(default)]
    pub ext_len: i64,
    /// Model generation 2: where the bytes live in the chunk store. `None` for an inline chunk.
    #[serde(default, rename = "ref")]
    pub r#ref: Option<ObjRef>,
}

/// A pointer into an extent object of the chunk store: the chunk's bytes are `object[off .. off + len)`, `crc32c` of those bytes. The object key is `<volume>/<sha256 hex>`.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct ObjRef {
    #[serde(with = "serde_bytes")]
    pub sha256: Vec<u8>,
    pub obj_len: i32,
    pub off: i32,
    pub len: i32,
    pub crc32c: i32,
}
impl Chunk {
    /// An inline chunk.
    #[must_use]
    pub fn inline(layer: i64, ino: i64, idx: i64, data: Vec<u8>) -> Self {
        Self {
            layer,
            ino,
            idx,
            data,
            ext_len: 0,
            r#ref: None,
        }
    }
    /// A pointer chunk.
    #[must_use]
    pub fn pointer(layer: i64, ino: i64, idx: i64, r: ObjRef) -> Self {
        Self {
            layer,
            ino,
            idx,
            data: Vec::new(),
            ext_len: i64::from(r.len),
            r#ref: Some(r),
        }
    }
}

/// Branch GC (BLOOMD_BRANCH_GC=1): a SOFT-deleted branch. DeleteBranch writes this row and deletes the `Branch` row in ONE transaction, so every server (old ones included) stops seeing the branch at once,
/// while `head_layer` / `base_commit` stay GC roots until the grace window ends. A separate record type, not a field of `Branch`: a schema revision of the row every server rewrites on every commit
/// and merge would make the Branch rows unreadable for older binaries still deployed. Old binaries never scan this type: they simply see the branch gone.
#[derive(Record, Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[record(codec = avro, schema = "schemas/deadbranch_v1.avsc")]
pub struct DeadBranch {
    #[record(pk)]
    pub name: String,
    pub head_layer: i64,
    pub base_commit: i64,
    pub deleted_at_ns: i64,
}
/// Branch GC work list: a layer whose `Layer` row was deleted (killed) and whose CONTENT rows (Inode, Dirent, Chunk, Xattr, Orphan, directory-time index entries) are still being swept in bounded
/// slices. The row is deleted when nothing is left. Killing the Layer row FIRST makes a merge that races the GC fail (its swap needs the staging layer's row) instead of committing a half-deleted layer.
#[derive(Record, Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[record(codec = avro, schema = "schemas/deadlayer_v1.avsc")]
pub struct DeadLayer {
    #[record(pk)]
    pub layer: i64,
    pub since_ns: i64,
}

/// Object GC state of a chunk-store object (the two-phase mark and sweep). One row per object (hex sha256) that is being collected; NO row = a normal object.
/// MARKED (1): proposed for deletion, nothing references it (verified by a rescan); any commit that wants to reference it clears the mark (resurrect). DELETING (2): the S3 DELETE is being (re)driven,
/// nobody may reference the object any more (CommitExtents/PrepareUpload answer retryable until the row is gone). DELETED (3): the S3 delete is confirmed (HEAD 404), the row is removed by `finish`.
#[derive(Record, Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[record(codec = avro, schema = "schemas/objgc_v1.avsc")]
pub struct ObjGc {
    #[record(pk)]
    pub sha: String,
    pub state: i64,
    pub since_ns: i64,
}
pub const GC_MARKED: i64 = 1;
pub const GC_DELETING: i64 = 2;
pub const GC_DELETED: i64 = 3;

/// The external-bytes sum index (model generation 2): `sum(Chunk.ext_len)` grouped by layer. The volume's external bytes are the sum over its layers.
pub const CHUNK_EXT_INDEX: &str = "chunk_ext_bytes";
/// The model generation that introduces pointer chunks (`chunk_v2`) and the sum index.
pub const CHUNKS_GENERATION: u64 = 2;
#[must_use]
pub fn chunk_ext_index() -> RecordIndex {
    RecordIndex::new_sum_index_on_field(
        CHUNK_EXT_INDEX,
        "Chunk",
        KeyExpression::Field("ext_len".into()),
        KeyExpression::Composite(vec![KeyExpression::Field("layer".into())]),
    )
}

#[derive(Record, Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[record(codec = avro, schema = "schemas/counter_v1.avsc")]
pub struct Counter {
    #[record(pk)]
    pub name: String,
    pub value: i64,
}

/// The built-in model failed its own validation: a defect of this binary (the model tests catch it before a release).
#[derive(Debug, Clone, thiserror::Error)]
#[error("the built-in record model is invalid: {0}")]
pub struct ModelError(String);

static MODEL: LazyLock<Result<Arc<RecordMetadata>, ModelError>> = LazyLock::new(|| {
    let mut b = RecordMetadata::builder();
    b.data_generation(CHUNKS_GENERATION);
    b.register::<Inode>();
    // Dirent and Orphan keep their ORIGINAL writer schemas as reader-only revisions: both schema files were once edited in place, so older rows carry fingerprints
    // of the original schemas (unknown fingerprints fail with "Unable to found schema"); the volume persists no schemas, so the binary must know them.
    // Never edit a shipped schema file again: add `<type>_v2.avsc`, keep v1 registered (the pin test `shipped_schema_fingerprints_are_frozen` fails otherwise).
    let gen1 = ModelGeneration(DEFAULT_RECORD_DATA_GENERATION);
    b.register_raw(
        Dirent::describe()
            .with_schema(SchemaRevision::reader_only(
                include_str!("schemas/dirent_v0.avsc"),
                gen1,
            ))
            .with_index(dir_mtime_index(), gen1),
    );
    // Chunk: v1 (inline only) is the writer at model generation 1, v2 (pointer rows + ext_len) becomes the writer at generation 2, reached only by the explicit
    // `Catalog::bump_generation(2)` of a volume (docs/OPERATIONS.md, "Upgrade rule"): a volume at generation 1 keeps writing v1 bytes that every older binary reads (readers first).
    let gen2 = ModelGeneration(CHUNKS_GENERATION);
    b.register_raw(
        RecordType::new("Chunk", vec!["layer".into(), "ino".into(), "idx".into()], gen1)
            .with_schema(SchemaRevision::new(include_str!("schemas/chunk_v1.avsc"), gen1, gen1))
            .with_schema(SchemaRevision::new(include_str!("schemas/chunk_v2.avsc"), gen2, gen2))
            .with_index(chunk_ext_index(), gen2),
    );
    b.register::<Counter>();
    b.register::<Layer>();
    b.register::<Branch>();
    b.register::<Session>();
    b.register_raw(Orphan::describe().with_schema(SchemaRevision::reader_only(
        include_str!("schemas/orphan_v0.avsc"),
        gen1,
    )));
    b.register::<LockSet>();
    b.register::<ClientLock>();
    b.register::<Lease>();
    b.register::<Commit>();
    b.register::<Tag>();
    b.register::<Xattr>();
    b.register::<ObjGc>();
    b.register::<DeadBranch>();
    b.register::<DeadLayer>();
    b.build().map(Arc::new).map_err(|e| ModelError(e.to_string()))
});

/// The record model of this binary: every record type with its schema revisions and indexes.
pub fn record_metadata() -> Result<Arc<RecordMetadata>, ModelError> {
    MODEL.clone()
}

#[derive(Record, Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[record(codec = avro, schema = "schemas/layer_v1.avsc")]
pub struct Layer {
    #[record(pk)]
    pub layer: i64,
    pub parent: i64,
    pub frozen: bool,
}

#[derive(Record, Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[record(codec = avro, schema = "schemas/branch_v1.avsc")]
pub struct Branch {
    #[record(pk)]
    pub name: String,
    pub head_layer: i64,
    pub base_commit: i64,
    pub state: String,
}

/// An extended attribute of an inode in one layer (`BLOOMD_XATTR=1`). Resolved top-down over the layer stack like every record: the first row for (ino, name) wins, `deleted` hides the name
/// from lower layers. Inode copy-up does not copy these rows (they show through); hard links share them (keyed by the inode).
#[derive(Record, Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[record(codec = avro, schema = "schemas/xattr_v1.avsc")]
pub struct Xattr {
    #[record(pk)]
    pub layer: i64,
    #[record(pk)]
    pub ino: i64,
    #[record(pk)]
    pub name: String,
    #[serde(with = "serde_bytes")]
    pub value: Vec<u8>,
    pub deleted: bool,
}

/// An immutable human name for a commit: no move, no overwrite, deleted only with force. One namespace with branches and `c<N>`.
#[derive(Record, Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[record(codec = avro, schema = "schemas/tag_v1.avsc")]
pub struct Tag {
    #[record(pk)]
    pub name: String,
    pub commit: i64,
    pub message: String,
    pub time_ns: i64,
}

/// Per-session batch bookkeeping: `last_seq` is the last applied `Batch.batch_seq` (replay protection); `fence` is the
/// fence the session was opened with (stored, not enforced).
#[derive(Record, Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[record(codec = avro, schema = "schemas/session_v1.avsc")]
pub struct Session {
    #[record(pk)]
    pub session_id: String,
    pub last_seq: i64,
    pub fence: i64,
}

#[derive(Record, Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[record(codec = avro, schema = "schemas/commit_v1.avsc")]
pub struct Commit {
    #[record(pk)]
    pub id: i64,
    pub layer: i64,
    pub parent1: i64,
    pub parent2: i64,
    pub message: String,
    pub time_ns: i64,
}

/// An inode whose last name was removed while orphan retention is on (`BLOOMD_ORPHAN_TTL_S` > 0). The inode record (nlink 0) and its
/// chunks stay readable by inode number until the sweeper deletes them. Keyed by the layer holding the inode record.
#[derive(Record, Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[record(codec = avro, schema = "schemas/orphan_v1.avsc")]
pub struct Orphan {
    #[record(pk)]
    pub layer: i64,
    #[record(pk)]
    pub ino: i64,
    pub since_ns: i64,
    pub size: i64,
}

/// Cross-mount locks of one owner on one inode (see `locks.rs`): the owner's normalized range list. `owner` is the kernel lock
/// owner (u64 bit-cast to i64). Deleted when the list becomes empty.
#[derive(Record, Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[record(codec = avro, schema = "schemas/lockset_v1.avsc")]
pub struct LockSet {
    #[record(pk)]
    pub branch: String,
    #[record(pk)]
    pub ino: i64,
    #[record(pk)]
    pub cls: i64,
    #[record(pk)]
    pub client_id: String,
    #[record(pk)]
    pub owner: i64,
    pub pid: i64,
    #[serde(with = "serde_bytes")]
    pub ranges: Vec<u8>,
}
/// Per-client index of the `LockSet` rows (release of a client, cleanup after a lease loss, sweeper). Written and deleted with its row.
#[derive(Record, Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[record(codec = avro, schema = "schemas/clientlock_v1.avsc")]
pub struct ClientLock {
    #[record(pk)]
    pub client_id: String,
    #[record(pk)]
    pub branch: String,
    #[record(pk)]
    pub ino: i64,
    #[record(pk)]
    pub cls: i64,
    #[record(pk)]
    pub owner: i64,
    pub since_ms: i64,
}
/// The lease of a client (mount). Never deleted: the epoch must keep growing so a stale holder is always recognised.
#[derive(Record, Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[record(codec = avro, schema = "schemas/lease_v1.avsc")]
pub struct Lease {
    #[record(pk)]
    pub client_id: String,
    pub expires_ms: i64,
    pub epoch: i64,
    pub started_ms: i64,
}

#[cfg(test)]
mod schema_pin_tests {
    use super::record_metadata;
    /// Every schema revision the model knows, with the SHA-256 fingerprint of its Avro canonical form (stored in each row's `fp` column). The old writers are reader-only
    /// revisions. A change of ANY line here is a stored-format decision: a shipped schema is never edited in place (rows written under the old fingerprint become unreadable, as
    /// happened once for Dirent and Orphan); add a new revision and keep the old one registered.
    const PINNED: &[(&str, &str)] = &[
        (
            "Branch",
            "03680bfa8d60e222dcfa102c4f6bd8df07197cd94ec2da390393244aeb25c591",
        ),
        (
            "Xattr",
            "1de48dd479fc8610be2112d549f472a88dc71773f9ca9038ff36c21ede50fcd3",
        ),
        (
            "Chunk",
            "c64a5f5bae7f2ec0ead65f35765f3e8eba0146e9e468dfd60885aebe8daee477",
        ),
        (
            "Chunk",
            "d9d0b91673c12d5dec89661648814682f37ccc8d063d47391a918bfe83e87ccd",
        ),
        (
            "ClientLock",
            "ed74ec66be1ed3af6506d390cf2b8caaa6b60af16a5ce3cb66a86a36f2280f12",
        ),
        (
            "Commit",
            "03c16def686fc0de0f3625570285ce72f4eafee3da6816c12f9e342516b38287",
        ),
        (
            "Counter",
            "a338bf28f9cd59f3f1e4b246b287f865fd789de31c5f941786aa980ecfbab3af",
        ),
        (
            "Dirent",
            "addd77cac1b5a930e43cde58f0144bcf1edfa2369d061ba5b8c3147ffe8cfbce",
        ),
        (
            "Dirent",
            "cb56aacb83c5b763db2b1b86e44b9e9cb71175e9018b35c13d8d157d8b279afb",
        ),
        (
            "Inode",
            "6615fd0d9bda07b69fd9db20a1b98488c321e7a16ace56908a08cdcf3f2d5814",
        ),
        (
            "Layer",
            "9f49301429f700ae5f09f87c07770137526ac9809a90564066cc84086a343ca3",
        ),
        (
            "Lease",
            "f29bd8669266f2a78fd9692ff3d9f249b9553bc611c497aed6ac0aea9f1ec759",
        ),
        (
            "LockSet",
            "38ecf6c4a2bbdab70c370299620442ab0c12facb331ebf0063e166d4cb1f7a1d",
        ),
        (
            "ObjGc",
            "3515108da1584a8762c411c718896c47bbca9d76082dd490e7426e9c62c36f66",
        ),
        (
            "DeadBranch",
            "a3c772f3659724c294091e3981fb3b0f12aa2c9fb3da2c030abf91b27fce8f95",
        ),
        (
            "DeadLayer",
            "5447c70913fbdd93d14559e28aad7f13965de4d26d3b408e05584ee5be9b02f9",
        ),
        (
            "Orphan",
            "697bb5d4e08b613829f7ad8e42c4bf0665c4a4d0d5ee45068d2729f32c6ca573",
        ),
        (
            "Orphan",
            "c8767f3d40d2f5568b8936bf3f4146259070cc5470a54447b99ea77f5c3511c9",
        ),
        (
            "Session",
            "9966cfaf38f1e2531bd532c229b5698cbc5b422c2fcccc26a1c281431b50b061",
        ),
        (
            "Tag",
            "75236bf94662a99a06e9b32a4d0f63b2b735809723f0946e2e2ddf310618ca2a",
        ),
    ];

    #[test]
    fn shipped_schema_fingerprints_are_frozen() {
        let md = record_metadata().unwrap();
        let mut have: Vec<(String, String)> = md
            .types()
            .iter()
            .flat_map(|t| {
                t.schemas()
                    .iter()
                    .map(move |r| (t.name().to_string(), r.fingerprint().as_str().to_string()))
            })
            .collect();
        have.sort();
        let mut want: Vec<(String, String)> = PINNED
            .iter()
            .map(|(n, f)| ((*n).to_string(), (*f).to_string()))
            .collect();
        want.sort();
        assert_eq!(
            have, want,
            "a shipped schema changed or a revision went missing: never edit a schema file in place, add a revision and keep the old one (see the comment on PINNED)"
        );
    }

    /// Chunk keeps chunk_v1 as THE writer at model generation 1 (every older binary reads what a generation-1 volume gets) and chunk_v2 becomes the writer only at
    /// generation 2, reached by the explicit per-volume bump; the external-bytes sum index appears at generation 2 too. Changing any of this is a stored-format decision.
    #[test]
    fn chunk_v2_is_a_generation_2_writer_and_v1_stays_the_generation_1_writer() {
        let md = record_metadata().unwrap();
        assert_eq!(md.data_generation().0, 2, "this binary knows model generation 2");
        let t = md
            .types()
            .iter()
            .find(|t| t.name() == "Chunk")
            .expect("Chunk is registered");
        let v1 = t
            .schemas()
            .iter()
            .find(|r| r.fingerprint().as_str().starts_with("c64a5f5b"))
            .expect("chunk_v1 stays registered");
        let v2 = t
            .schemas()
            .iter()
            .find(|r| r.fingerprint().as_str().starts_with("d9d0b916"))
            .expect("chunk_v2 is registered");
        assert_eq!((v1.added_in().0, v1.writer_from().map(|g| g.0)), (1, Some(1)));
        assert_eq!((v2.added_in().0, v2.writer_from().map(|g| g.0)), (2, Some(2)));
        assert!(
            t.indexes()
                .iter()
                .any(|i| i.index().name == super::chunk_ext_index().name && i.added_in().0 == 2),
            "the sum index is a generation 2 element"
        );
    }

    #[test]
    fn the_original_dirent_and_orphan_writers_are_still_readable() {
        let md = record_metadata().unwrap();
        for (name, fp) in [("Dirent", "addd77cac1b5a930"), ("Orphan", "697bb5d4e08b6138")] {
            let t = md.types().iter().find(|t| t.name() == name).expect("registered");
            assert!(
                t.schemas()
                    .iter()
                    .any(|r| r.fingerprint().as_str().starts_with(fp) && r.writer_from().is_none()),
                "{name}: the {fp} writer must stay as a reader-only revision"
            );
            assert_eq!(
                t.schemas().iter().filter(|r| r.writer_from().is_some()).count(),
                1,
                "{name}: exactly one writer revision"
            );
        }
    }

    /// The `Xattr` record is registered with exactly ONE revision (the first), its writer fingerprint is the one in the test below and in
    /// docs/DATA-MODEL.md, and it is also listed in `PINNED` (so `shipped_schema_fingerprints_are_frozen` covers it). A second revision
    /// needs a new `xattr_v2.avsc` and a deliberate edit of this test (readers first: every binary must know the v2 reader before data moves).
    #[test]
    fn xattr_record_is_registered_with_one_pinned_revision() {
        const XATTR_V1: &str = "1de48dd479fc8610be2112d549f472a88dc71773f9ca9038ff36c21ede50fcd3";
        let md = record_metadata().unwrap();
        let t = md
            .types()
            .iter()
            .find(|t| t.name() == "Xattr")
            .expect("the Xattr record type is registered");
        assert_eq!(t.schemas().len(), 1, "Xattr has exactly one revision");
        assert_eq!(
            t.schemas()[0].fingerprint().as_str(),
            XATTR_V1,
            "Xattr v1 writer fingerprint (frozen)"
        );
        assert!(
            PINNED.iter().any(|(n, f)| *n == "Xattr" && *f == XATTR_V1),
            "Xattr is pinned in PINNED"
        );
    }

    /// An old binary does not know `Xattr`, so it must not be able to mistake the new rows for something else: the record type names the
    /// other types already pinned stay untouched (a new type is purely additive).
    #[test]
    fn adding_xattr_leaves_every_older_type_pinned() {
        let md = record_metadata().unwrap();
        for (n, f) in PINNED.iter().filter(|(n, _)| *n != "Xattr") {
            let t = md
                .types()
                .iter()
                .find(|t| t.name() == *n)
                .unwrap_or_else(|| panic!("{n} still registered"));
            assert!(
                t.schemas().iter().any(|r| r.fingerprint().as_str() == *f),
                "{n}: pinned revision {f} still present"
            );
        }
    }
}
