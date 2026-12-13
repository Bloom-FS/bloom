# Data model

One tenant = one PostgreSQL database. Inside it, schema `bloom_meta` is the server catalog and every volume `<id>` has its own schema `v_<id>`.
The core keeps working on *records*; `PgStore` stores each record as one row of a table named after its record type.

## Catalog: `bloom_meta`
| table | columns | role |
|---|---|---|
| `volumes` | `id text PK, generation bigint, quota bigint NULL, created timestamptz` | which volumes exist; `generation` = the volume's model generation (1 = inline chunks only, 2 = pointer rows + extent-bytes index; it only ever goes up, `Catalog::bump_generation`); `quota` = byte limit (NULL = none; default for a new volume `BLOOMD_VOLUME_QUOTA_BYTES`) |
| `election` | `name text PK, holder text, until timestamptz` | lease rows: one leader per job (object GC, repack, spiller ...) |

## Per-volume tables (`v_<id>`), one per record type
Every table has the primary-key columns of its record (`k0, k1, ...` in declaration order, so a key prefix is an index range scan), then
`fp text` (SHA-256 fingerprint of the Avro writer schema of this row), `val bytea` (the Avro datum), `ver bigint` (row version, +1 on every write: the compare-and-set / validation token). `chunk` has an extra `v0 bigint` (external bytes of the row, for the sum index).

| record / table | primary key | fields | what it is |
|---|---|---|---|
| `inode` | layer, ino | mode, uid, gid, size, nlink, atime/mtime/ctime/crtime ns, generation, rdev, symlink | attributes of an inode as seen from a layer |
| `dirent` | layer, parent, name | ino, kind, whiteout, mtime_ns | a directory entry; `whiteout = true` hides the name from lower layers |
| `chunk` | layer, ino, idx | data (inline bytes), ext_len, ref (ObjRef: sha256, obj_len, off, len, crc32c) | one 30,000-byte chunk of a file: inline data (generation 1) or a pointer into an object of the chunk store (generation 2) |
| `xattr` | layer, ino, name | value, deleted | extended attribute (`BLOOMD_XATTR=1`) |
| `orphan` | layer, ino | since_ns, size | an unlinked inode that may still be open; reaped after `BLOOMD_ORPHAN_TTL_S` |
| `layer` | layer | parent, frozen | one immutable-once-frozen layer of the copy-on-write stack |
| `branch` | name | head_layer, base_commit, state | a branch = a name for a head layer |
| `commit` | id | layer, parent1, parent2, message, time_ns | a commit `c<id>` (parent2 set by merges) |
| `tag` | name | commit, message, time_ns | immutable name for a commit (`BLOOMD_TAGS=1`) |
| `session` | session_id | last_seq, fence | Batch replay protection (`batch_seq` per branch and client) |
| `deadbranch`, `deadlayer` | name / layer | head_layer, base_commit, deleted_at_ns / since_ns | soft-deleted branches (grace window) and layers waiting for sweep (`BLOOMD_BRANCH_GC=1`) |
| `objgc` | sha | state (marked / deleting / deleted), since_ns | object GC state machine for chunk-store objects |
| `counter` | name | value | `ino`, `layer`, `commit`, `block-volume` (write-once marker), `repack-epoch` |
| `lease`, `lockset`, `clientlock` | client_id / branch,ino,cls,client_id,owner / client_id,branch,ino,cls,owner | expires_ms, epoch ...; ranges, pid; since_ms | cross-mount `fcntl` / `flock` locks with lease expiry |

Side tables of indexes and counters (same schema):
| table | columns | role |
|---|---|---|
| `stats` / `stats_delta` | name, cnt, bytes | per-record-type row count and bytes: totals / append-only deltas written in the writing statement. `bloom_fold()` *folds* them: it deletes the delta rows and adds them into the totals |
| `idx_chunk_ext_bytes` | g0 (layer), shard, v | the `chunk_ext_bytes` SUM index (external bytes of pointer rows per layer), append-only deltas, folded; this feeds quota usage |
| `idx_dirent_dir_mtime` | g0 (layer), g1 (parent), shard, v | the `max_ever` index: newest dirent change of a directory per layer, which gives a directory its mtime/ctime without rewriting its inode |
| functions | `bloom_require(boolean)`, `bloom_fold()` | `bloom_require` raises SQLSTATE 40001 when a guard fails; `bloom_fold` folds the deltas into the totals and compacts the index deltas (advisory try-lock: one fold at a time per volume; the server runs it every `BLOOMD_PG_FOLD_MS`) |

Layout and ordering rules (the core relies on them): composite primary keys in the order above; `ReadDir` pages by `(layer, parent, name)`; a view reads one key per layer from the head down, a whiteout stops the descent.

## Record encoding: Avro, and why it was kept
`val` is the Avro binary datum of the record; `fp` is the SHA-256 (hex) of the Avro *canonical form* of the writer schema, read back at decode time to pick the writer schema. Reasons: (1) schema evolution is by *adding revisions*: a shipped schema is never edited in place (rows written under the old fingerprint would become unreadable, hence the reader-only `dirent_v0` and `orphan_v0`); (2) the volume does not persist schemas, the binary must know every fingerprint it may meet.

**Frozen fingerprints.** The unit test `shipped_schema_fingerprints_are_frozen` (`server/core/src/model.rs`) pins these (type, SHA-256 of the canonical schema); it fails if a schema file changes or a revision disappears:

| record | fingerprint |
|---|---|
| Branch | `03680bfa8d60e222dcfa102c4f6bd8df07197cd94ec2da390393244aeb25c591` |
| Xattr | `1de48dd479fc8610be2112d549f472a88dc71773f9ca9038ff36c21ede50fcd3` |
| Chunk | `c64a5f5bae7f2ec0ead65f35765f3e8eba0146e9e468dfd60885aebe8daee477` |
| Chunk | `d9d0b91673c12d5dec89661648814682f37ccc8d063d47391a918bfe83e87ccd` |
| ClientLock | `ed74ec66be1ed3af6506d390cf2b8caaa6b60af16a5ce3cb66a86a36f2280f12` |
| Commit | `03c16def686fc0de0f3625570285ce72f4eafee3da6816c12f9e342516b38287` |
| Counter | `a338bf28f9cd59f3f1e4b246b287f865fd789de31c5f941786aa980ecfbab3af` |
| Dirent | `addd77cac1b5a930e43cde58f0144bcf1edfa2369d061ba5b8c3147ffe8cfbce` |
| Dirent | `cb56aacb83c5b763db2b1b86e44b9e9cb71175e9018b35c13d8d157d8b279afb` |
| Inode | `6615fd0d9bda07b69fd9db20a1b98488c321e7a16ace56908a08cdcf3f2d5814` |
| Layer | `9f49301429f700ae5f09f87c07770137526ac9809a90564066cc84086a343ca3` |
| Lease | `f29bd8669266f2a78fd9692ff3d9f249b9553bc611c497aed6ac0aea9f1ec759` |
| LockSet | `38ecf6c4a2bbdab70c370299620442ab0c12facb331ebf0063e166d4cb1f7a1d` |
| ObjGc | `3515108da1584a8762c411c718896c47bbca9d76082dd490e7426e9c62c36f66` |
| DeadBranch | `a3c772f3659724c294091e3981fb3b0f12aa2c9fb3da2c030abf91b27fce8f95` |
| DeadLayer | `5447c70913fbdd93d14559e28aad7f13965de4d26d3b408e05584ee5be9b02f9` |
| Orphan | `697bb5d4e08b613829f7ad8e42c4bf0665c4a4d0d5ee45068d2729f32c6ca573` |
| Orphan | `c8767f3d40d2f5568b8936bf3f4146259070cc5470a54447b99ea77f5c3511c9` |
| Session | `9966cfaf38f1e2531bd532c229b5698cbc5b422c2fcccc26a1c281431b50b061` |
| Tag | `75236bf94662a99a06e9b32a4d0f63b2b735809723f0946e2e2ddf310618ca2a` |

Chunk has two revisions: `chunk_v1` (inline only) is the writer at model generation 1, `chunk_v2` (pointer rows + `ext_len`) the writer at generation 2, reached only by the explicit per-volume bump (readers first: every binary reads a generation-1 volume; a volume is moved up only deliberately and never down). Dirent and Orphan keep their first revisions as reader-only.

