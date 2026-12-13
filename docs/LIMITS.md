# Limits, designed deviations, roadmap

## Not yet validated
- **High availability / replication.** One PostgreSQL primary, one server process per database. A synchronous standby was measured once (+1.2 ms per commit locally, about 4 ms at 0.78 ms RTT); failover, replica reads and several servers on one database are untested. A restart of PostgreSQL under a running server was tested: the server opens new connections by itself, and only the calls running during the restart fail. Nothing prevents a second server on the same database yet (roadmap item 1 below); if one runs, a volume deleted through one server stays in the other's caches until it restarts.
- **Scale.** Tested up to about 300k files in one volume (generated load) and a real build tree (about 5,000 files, 4 GB written); not beyond 600k rows per volume. Each volume is a schema of 21 tables and 20 indexes (docs/ARCHITECTURE.md, "Why one schema per volume"); a few thousand volumes per database are expected to be fine, tens of thousands are untested.
- **S3.** Tested functionally against an S3-compatible server (RustFS, SigV4, path-style): uploads and reads through presigned URLs, mounts of block volumes, volume deletion removing the objects. The signing, the listing and the retries have unit tests. Not validated: SigV2 and virtual-host style against a real provider, throughput and latency on a real S3 provider over a network ([BENCHMARKS.md](BENCHMARKS.md) measures an S3-compatible server, RustFS, on the same host), object GC and repack against S3.
- **Single host.** Server, PostgreSQL, the object store and the client shared one host in every measurement ([BENCHMARKS.md](BENCHMARKS.md) describes the machine); no network between client and server beyond loopback (plus one experiment with an added delay to count round trips per operation).
- **Inspection tools.** There are no dedicated inspection tools (inode probe, chunk census, statistics reader, standalone GC). Use `bloom volumes`, `bloom <volume> quota` and `psql` (docs/OPERATIONS.md).

## Designed deviations from POSIX / FUSE
- **Directory `nlink` is always 1**: no parent-inode rewrite on mkdir/rename (`BLOOMD_FIX=dirnlink`, the default). Tools that count subdirectories by nlink must not be used; pjdfstest `rename::updates_link_parent` fails for that reason.
- **`link_count_max` is not enforced by the file system** as pjdfstest probes it (the kernel reports its own limit through `pathconf`); the server refuses above 65,000 links (EMLINK).
- **`close(2)` is not durable in block mode.** Bytes of a closed file stay in the pack the mount is building in memory (one object for the bytes of many files, docs/ARCHITECTURE.md) until the pack is full (4 MiB), the mount has been idle for 2 s (`BLOOM_BLOCK_FLUSH_MS`), `fsync`, a barrier (docs/ARCHITECTURE.md, "Batch queue") or exit. `kill -9` loses the closed-but-staged files whole (empty, never torn); namespace operations stay (no dangling names). `fsync`, `bloom flush` and `bloom umount` are durable: when they return, the data is on the server. A plain `fusermount -u` returns earlier; the mount process still delivers before it exits. Exit status 75 = something was not stored.
- **One writer mount per branch.** A second mount may read; its staleness is bounded by the attribute timeout. Commits carry `expect_ctime_ns` so a stale writer is refused (ESTALE) instead of overwriting.
- **suid/sgid answer cached 1 s** per inode for non-root writers: a set-uid bit set by ANOTHER mount stays up to 1 s after a write by a non-root user.
- **Hard-linked files get attribute timeout 0**, so a rename-over of one name is seen by the next `stat`.
- `--opt locks` together with `--opt blocks` is refused at mount; extended attributes are opt-in on both sides (`BLOOMD_XATTR=1`, `--opt xattr`); rename-over of a multiply-linked special file differs from POSIX; `RENAME_EXCHANGE` is supported by the server, the mount may refuse it.
- `StatFs` returns constants; the quota is enforced on write (EDQUOT, errno 122, loud client exit 75), not reported. `bloom <volume> quota` shows the usage.
- Reads are **READ COMMITTED**: there is no per-transaction snapshot. The core compensates with version guards (docs/ARCHITECTURE.md); a read-only RPC may see a state that is newer than the one it started with, never an uncommitted one.
- **Only forward record scans can be serializable.** The store re-checks at commit the ranges of serializable forward scans only: it refuses a serializable reverse scan or a serializable index scan with an error (`UnsupportedRead`) instead of running it unchecked. Snapshot reads, in either direction, are never re-checked: no write decision may depend on one. Bloom itself uses forward serializable scans, and snapshot index reads only for directory times and the quota.
- A volume's quota and statistics lag by at most about 20 ms (read cache) + 250 ms (fold) + the writing transaction's own growth; the quota reserve (8 MiB, 1/8 of the limit at most) absorbs concurrent overshoot of one in-flight batch per writer.
- **Deleting a volume that is in use**: the next request of a client that still uses the name (a mount, a token that may create it) creates a new, empty volume.

## Known defects and open items
- **Second-mount visibility lag with a parallel build (open, not data loss).** In one run of a Rust build with 4 parallel jobs, a second mount of the same branch could not stat `.rmeta` files that the first mount wrote 80+ s earlier; after unmounting the first mount, all 4,905 files were there with the right sizes. Not reproduced with 2 jobs (2 runs). Whether the ENOENT came from the server or from the client's negative cache was not established.
- A blind write of a key a transaction never read (not by key, not in a range it scanned) is last-writer-wins by design.
- The `spiller` (`BLOOMD_SPILLER=1`, off by default) is compiled in but unmeasured.
- The compose demo (`compose.yaml`) runs plaintext gRPC with one shared static token: a local demo, not a deployment.
- Client unit tests: see docs/TESTING.md for the list of tests that are ignored and why.

## Roadmap (not scheduled)
1. HA: streaming replica + failover runbook; reads on a hot standby; a writer lease so one server per database is enforced.
2. Tenant model: several databases (one per tenant) behind one server process (today one process per database); signed-token claims already name volumes.
3. Quota semantics: exact accounting of orphans and deleted-branch data, StatFs from the quota, per-tenant limits.
4. Object store: measure S3 throughput and latency, run and measure object GC / repack against S3; inspection tools in SQL.
5. Latency: fewer round trips per operation (create 3, lookup 2-3, rename 6, commit_block 5 round trips today), set-based `CommitBlock`.
