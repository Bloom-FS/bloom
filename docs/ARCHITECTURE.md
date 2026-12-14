# Architecture

```mermaid
flowchart LR
  subgraph host[Client host]
    APP[applications] --> FUSE[kernel FUSE]
    FUSE --> MC["bloom mount (grpc-fs)<br/>attr cache, write-behind packs,<br/>plan cache, Batch queue, commit queue"]
  end
  MC -- "gRPC bloomfs.v1<br/>TLS or plaintext loopback<br/>Bearer token" --> SRV
  subgraph srv[bloom-server]
    SRV[auth: static or signed token] --> FSOPS["fsops / layered copy-on-write<br/>branches, commits, layers, whiteouts"]
    FSOPS --> BLK["block store: CommitBlock, ReadPlanMany,<br/>quota, expect_ctime"]
    FSOPS --> BG["background: GC, repack, sweepers,<br/>orphans, leases, fold"]
    FSOPS --> PGS["PgStore: transaction runner,<br/>retry 40001/40P01, version guards"]
  end
  PGS -- "tokio-postgres, one shared pool" --> PG[("PostgreSQL<br/>one database per server<br/>one schema per volume<br/>bloom_meta catalog")]
  MC -- "presigned PUT / GET (data never goes through PG or the server)" --> CS[("chunk store<br/>S3 or local directory")]
  BLK -- "HEAD verify, presign" --> CS
```

## The pieces

### Client: `bloom` (client/grpc-fs)
A FUSE file system (fuse-backend-rs) that mounts one volume and one branch as a directory. For block volumes (volumes whose file contents must live in the object store; `--opt ...,blocks`):
- **Write-behind packs.** A *pack* is one object of the chunk store that holds the bytes of many files back to back (4 MiB by default, up to 8 MiB). `write(2)` only adds bytes to the pack being built in memory (0.1 ms per write). The pack is cut when full, at `fsync`, at a barrier (an operation that needs the server up to date first, see the Batch queue below), after 2 s without writes and at exit. It is uploaded with a presigned PUT, then committed with one `CommitBlock` that creates or updates every file entry of the pack in one transaction.
- **Plan cache.** Reads ask `ReadPlanMany` / `ReadPlan` for *where the bytes are* (inline bytes, or object + range + presigned GET). Plans are cached (keyed by fresh ctime and size) and large files get continuation plans of at most 64 MiB.
- **Batch queue.** Namespace operations (create, mkdir, rename, unlink, link, symlink, setattr) are queued and sent as `Batch` RPCs (all or nothing, `batch_seq` replay protection, client-reserved inode numbers from `ReserveInos`). The queue is sent at a *barrier* (`fsync`, unmount, a read of a file with queued changes, an operation that cannot be queued), after a 300 ms timer, or when it is full. Until then the mount answers lookups from its own record of the queued operations.
- **Commit queue.** Packs of one file are committed one after the other, in order; packs of different files run in parallel. Every commit entry carries `expect_ctime_ns` (the ctime the client last saw) so a stale retry cannot overwrite newer data.
- Loud failures: a file whose data the server refused is *errored* (EIO / the refusal errno); the process exits 75 when something was not stored.

### Protocol (proto/bloom_fs.proto, docs/PROTOCOL.md)
One gRPC service. Metadata RPCs mirror FUSE (Lookup, GetAttr, ReadDir, Create, Rename ...). `Batch` groups many ops. The chunk-store RPCs (`ChunkStoreInfo`, `PrepareUpload`, `CommitExtents`, `ReadPlan`, `CommitBlock`, `ReadPlanMany`) move *pointers*; the bytes travel client <-> object store. Failures carry `x-errno`, `x-retryable`, `x-outcome`.

### Server (server/server, server/core)
A bare file name is in `server/server/src/`; a `core/` or `store/` prefix stands for `server/core/src/` or `server/store/src/`.
- **Auth** (`auth.rs`, `authlayer.rs`): a static token file (dev) or signed tokens `bloom2.<payload>.<sig>` (Ed25519, verified only; keys from `BLOOMD_TOKEN_PUBKEYS_FILE`; `bloom-server init` and `bloom-server token mint` create them). A token names a holder and the volumes it may use; the holder prefixes every client id the server stores.
- **fsops** (`core/fsops.rs`): all file system semantics, written against the `Store` trait, one transaction per RPC.
- **Layered copy-on-write** (`core/merge.rs`, `core/branchgc.rs`, `core/layersum.rs`): a volume is a stack of *layers* (immutable once frozen); a *branch* is a name for its writable head layer; a *commit* freezes a head and starts a new one. A view of a branch resolves a path by looking from the head layer down the parents; a deletion in an upper layer is a *whiteout* (an entry that hides the name in the layers below); `Merge` is a three-way merge of two branches (optional line-level merge). Frozen layers get summaries so deep stacks do not cost one probe per layer; *repack* copies the still-referenced bytes out of mostly-dead blocks so the old objects can be deleted.
- **Block store** (`chunkstore.rs`, `blocks.rs`, `blockstats.rs`, `repack.rs`): `PrepareUpload` presigns uploads, `CommitBlock` HEAD-verifies the object, checks that object GC is not deleting it, and writes pointer rows (object sha256, length, offset, per-chunk crc32c) for every entry in one transaction. Volumes matching `BLOOMD_BLOCK_VOLUMES` (*block volumes*) refuse inline file data (errno 95). Quota is enforced inside the writing transaction (EDQUOT, nothing applied).
- **Background jobs** (`gc.rs`, `scheduler.rs`, `repack.rs`, `spiller.rs`, sweepers in `main.rs`): object GC (mark / verify / delete with one leader per chunk store, elected by a lease row), branch GC (soft delete with grace), repack, orphan sweeper (unlinked-but-open inodes), lock-lease sweeper, statistics fold (see Counters below). The spiller (inline rows to object store) is off by default.
- **Metrics** (`metrics.rs`): Prometheus text on `METRICS_LISTEN`, family names `bloomfs_*`.

### Store (server/store): `PgStore`
`Store` is the 8-call trait the core is written against (get / scan / save / delete / index scans / statistics). `PgStore` implements it on one PostgreSQL connection per transaction, taken from a pool shared by every volume:
- **Transaction runner** (`backend.rs`): one pool of connections for every volume, capped by `BLOOMD_PG_MAX_CONNS` (catalog included); a volume runs at most `BLOOMD_PG_CONNS_PER_VOLUME` transactions at once, and one connection is kept for the nested inode-number reservations so they can never wait on a full pool; the body of a transaction is redone when it fails with SQLSTATE `40001` (serialization failure) or `40P01` (deadlock), up to `BLOOMD_PG_MAX_TRIES` with 1-40 ms back-off. Only when the tries are exhausted does the client see `Unavailable` + `x-retryable`.
- **READ COMMITTED with version guards** (not SERIALIZABLE, see below): every row has a `ver` column. A serializable read of the core is recorded; the write of that key becomes a compare-and-set on `ver`; other recorded reads are re-validated in the commit flight (next point).
- **Commit flight** (one pipelined round trip): (1) an advisory lock per scanned range, (2) point reads re-validated `FOR SHARE`, (3) the writes (insert / compare-and-set / row locks), (4) range reads re-validated last (the range must hold exactly the (key, version) pairs the read returned: an exact comparison, no hash), (5) `COMMIT`. A failed check raises `40001` through `bloom_require()`, which aborts the transaction and makes the runner redo it. Writes are buffered in the transaction and its own later reads see them (read-your-writes); every write is ONE statement (index side tables are CTEs in it).
- **Validation invariants** (tests: `server/core/tests/pg_conflicts.rs`):
  - Every write transaction re-validates its recorded reads in its final flight: point reads `FOR SHARE`, ranges by an exact comparison of their (key, version) pairs. This includes a transaction whose writes were all sent earlier by a scan of a type it had written (for example the quota re-check after a data write), so its final flight carries no write. Such a COMMIT is awaited, not fired.
  - The transaction's own keys (everything it wrote or deleted over its life) are left out of the range checks on both sides: a transaction never conflicts with itself.
  - A key the transaction saw absent (a point read, or a scanned range that did not return it, up to the last key of a limited scan) is written as a plain INSERT (a concurrent creator makes it fail with `40001`), and deleting it requires that nothing was deleted.
  - A write RPC whose body ends with a permanent error (an errno) re-validates its recorded reads in one flight ending with ROLLBACK before answering (`PgStore::recheck_and_rollback`, used by `Backend::run_write`). If a read changed, the body is redone like after `40001`, so an errno that only came from a stale read is never answered (a duplicate Batch that read its seq marker before the first copy committed is answered `replayed`). Successful and read-only RPCs pay nothing.
  - Every freeze of a branch head (commit, fork, tag, merge begin and swap) compare-and-sets that branch's `Branch` row in the same transaction. A writer re-validates its `Branch` read `FOR SHARE` in its final flight, so a freeze and a writer of that head are serialized by the row lock: either the writer commits first and its rows are in the commit, or the freeze commits first and the writer retries on the new head. A frozen layer's rows never change afterwards (except repack and the spiller repointing chunk rows to the same bytes). The orphan sweeper, which writes into a layer without reading the branch, re-validates the `Layer` row that `freeze` updates; a merge writes its staging layer, which is no branch's head, only before its own swap freezes it.
- **Counters**: inode / layer / commit counters are rows read `FOR UPDATE` (inode numbers are reserved in blocks of 1024 and by `ReserveInos`). Size and count statistics and the extent-bytes index are *append-only delta rows* (no unique key, so concurrent writers never wait on one another). `bloom_fold()` *folds* them every `BLOOMD_PG_FOLD_MS` (250 ms): it deletes the delta rows and adds them into the totals. Quota and statistics reads are totals + not-yet-folded deltas + the transaction's own growth (cache <= 20 ms). This design was adopted after a deadlock between concurrent writers was measured; `deadlock detected` lines in the PostgreSQL log are a regression signal (docs/TESTING.md).
- **Catalog** (`store/catalog.rs`): `bloom_meta.volumes` (id, model generation, quota), `bloom_meta.election` (lease rows for the GC / repack leaders).

### PostgreSQL and the chunk store
One server process = one PostgreSQL database (to isolate tenants, give each its own database and server); one volume = one schema `v_<volume id>` (21 tables, 20 indexes); the catalog is schema `bloom_meta`. A volume is deleted with `DROP SCHEMA ... CASCADE` and its catalog row, in one transaction (see "Why one schema per volume" below). PostgreSQL holds **metadata and pointer rows only**. File bytes live in the chunk store: S3 (presigned URLs, SigV2/V4) or, for tests and single-host use, a local directory behind a loopback stand-in HTTP listener (`BLOOMD_CHUNK_STORE=dir|mem`).

## Why these choices
- **Why READ COMMITTED with version guards.** The core relies on serializable reads (a key read then written must not have changed). Measured on the same workload (16 sessions creating in one directory): global SERIALIZABLE = 205 txn/s with 3,684 retries (SSI false positives and concurrent-update errors on counter rows); REPEATABLE READ = 595 retries; READ COMMITTED + guards = 0 retries and the best throughput. Row locks are only taken by counters.
- **Why Avro datums in `bytea`.** Schema evolution by added revisions, with the frozen fingerprint test guarding the formats (docs/DATA-MODEL.md).
- **Why data never goes through PG.** It keeps rows small (PostgreSQL holds metadata only) and lets the object store carry the bytes.

## Why one schema per volume
A volume could also be rows of shared tables with a `volume_id` column in every key. Bloom gives each volume its own schema because of what volumes are: long-lived, of very different sizes, write-heavy, deleted as a whole and upgraded one by one.

**What it gives**
- **Deletion is instant.** `DROP SCHEMA ... CASCADE` and the catalog row go in one transaction. With shared tables it would be a `DELETE` of every row of the volume in 21 tables: slow, one WAL record per row, and dead rows left for vacuum.
- **Volumes do not slow each other down.** Each volume has its own small indexes and its own planner statistics. A volume of millions of files does not deepen the indexes or skew the query plans of a volume of a hundred files.
- **Isolation by construction.** A statement only names the tables of its own schema, so no query can forget a `volume_id` condition and read or change another volume. Shared tables would need that condition in every query and index, or row-level security on every statement.
- **Upgrades one volume at a time.** The data model version is per volume (`bloom_meta.volumes.generation`): a release that changes the model moves volumes forward one by one while the others keep serving.
- **Plain operations.** `pg_dump -n v_<id>` backs up or moves one volume; the size of a volume is the size of its schema.

**What it costs, and how Bloom handles it**
- **Catalog size.** Each volume adds 21 tables and 20 indexes, about 0.65 MB for an empty volume. PostgreSQL handles a few thousand schemas per database well. Past tens of thousands of tables, `pg_dump`, autovacuum and the catalog caches of each connection get heavier. Bloom grows past that by spreading volumes over several databases (one server each), not by mixing volumes in shared tables. Partitioning shared tables by volume would not help: every partition is a table again.
- **Connections.** A connection is not tied to a volume: one pool per server serves every volume, and statements name their schema explicitly, so a transaction on any volume takes any idle connection. Each connection keeps a bounded cache of prepared statements, and the number of concurrent transactions of one volume is capped (`BLOOMD_PG_CONNS_PER_VOLUME`) so one busy volume cannot take every connection. This keeps the server inside small connection limits (managed plans of 5 to 45 connections) whatever the number of volumes.
- **Questions across volumes** (`ListVolumes`, totals) are one query per volume. They are administration calls, never on the data path.

**When shared tables would be the better choice:** a very large number of tiny volumes per database (for example one per end user, tens of thousands per database) that never need instant deletion or per-volume upgrades. That is not the workload Bloom is built for.

