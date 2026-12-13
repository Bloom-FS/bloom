# Protocol: bloomfs.v1

Generated from `proto/bloom_fs.proto` by `scripts/gen-protocol-md.py`; the proto file is the source of truth.

## Conventions, errors and retry rules

```text
bloom-fs gRPC protocol, package bloomfs.v1 (one service, BloomFs).

===== Conventions =====
Auth:      `authorization: Bearer <token>` metadata on every call. A token is a static token (dev) or a signed token verified by the server (Ed25519, public keys in BLOOMD_TOKEN_PUBKEYS_FILE),
which names the tenant and the volumes it may touch (see docs/OPERATIONS.md).
Volume:    Ctx.volume names the volume (one PostgreSQL schema). Ctx.session_id selects the branch/session: empty = the implicit writable session on the default branch "main".
Times:     nanoseconds since the unix epoch.
Durable:   every mutating RPC is committed (one PostgreSQL transaction) when it replies OK.

===== Errors =====
A failure is a gRPC status plus trailing metadata:
x-errno      POSIX errno as decimal ASCII ("2" ENOENT, "17" EEXIST, "39" ENOTEMPTY, "20" ENOTDIR, "21" EISDIR, "13" EACCES, "28" ENOSPC, "122" EDQUOT, "5" EIO, "27" EFBIG, "95" ENOTSUP, "116" ESTALE ...)
x-retryable  "1" = the same request may be sent again unchanged (store conflict that exhausted its server-side retries, lost connection, busy target). ABSENT = permanent: do not retry.
x-outcome    "not-applied" = the request changed nothing (validation, limits, quota, conflicts exhausted, time budget); "unknown" = the COMMIT got no answer (connection lost): the
request may or may not have been applied. Single-op RPCs that are not idempotent must be re-read by the caller before a resend; Batch is protected by batch_seq (replay).
x-failed-op  Batch only: zero-based index of the op at fault (nothing is applied).
x-batch-slow / x-batch-fit-ops / x-batch-open-ms / x-batch-elapsed-ms  Batch only: the batch spent its time budget before commit (ResourceExhausted, not applied, NOT retryable as is): split to <= x-batch-fit-ops ops.
Code mapping: ENOENT/ENOTDIR-like -> NotFound or InvalidArgument per errno; EEXIST AlreadyExists; EPERM/EACCES PermissionDenied; EDQUOT/ENOSPC/EFBIG/ENOLCK ResourceExhausted; ENOTSUP/ENOSYS
Unimplemented; ESTALE and "lease lost" FailedPrecondition; busy and store trouble Unavailable (+ x-retryable). The x-errno trailer is authoritative, the code is a hint.
A store serialization failure (SQLSTATE 40001) or deadlock (40P01) is retried INSIDE the server (BLOOMD_PG_MAX_TRIES, default 50); only when those are exhausted does the client see Unavailable + x-retryable.
Permanent store errors (SQLSTATE class 54, a row or statement too big) are ResourceExhausted + x-errno 27, not retryable.
```

## RPCs

| RPC | request -> response | notes |
|---|---|---|
| **session / branching** | | |
| `OpenSession` | `OpenSessionReq` -> `OpenSessionResp` | OpenSession: ref = a branch name, a tag or a commit c<N> (the last two are read-only). RenewSession / CloseSession: keep or end a session (lease_ttl_s). Errors: ENOENT unknown ref, EBUSY (Unavailable + x-retryable) another writer on the branch and on_busy = FAIL; on_busy = FORK opens a fresh branch instead. CreateBranch(from_ref, name): EEXIST name taken (branch, tag, dead branch in grace), EINVAL bad name. Commit(branch, message): freezes the head layer into commit c<N> and opens a new empty head; ids are unique and ordered. Diff: paged (cursor), sorted by path. Merge: see MergeResp (conflicts, limits, retry rules). |
| `RenewSession` | `SessionReq` -> `SessionResp` | Extends the lease of a session. Idempotent; safe to resend. |
| `CloseSession` | `SessionReq` -> `SessionResp` | Ends a session (a writable session releases its branch for other writers). Idempotent. |
| `ListBranches` | `ListBranchesReq` -> `ListBranchesResp` | Live branches with head layer, base commit and state. Read only; safe to resend. |
| `CreateBranch` | `CreateBranchReq` -> `CreateBranchResp` | Fork a branch/tag/commit under a new name. Errors: EEXIST (name used by a branch, tag, or a soft-deleted branch in grace), EINVAL (name: letters, digits . _ - only, 1..64, not starting with a dot, not like c<digits>), ENOENT (from_ref). Not idempotent: after an unknown outcome a resend may answer EEXIST, then ListBranches tells. |
| `Commit` | `CommitReq` -> `CommitResp` | Freeze the head layer of `branch` as commit c<N> and open a new empty head on top. Errors: ENOENT unknown branch. Not idempotent (each success creates a new commit id); after x-outcome unknown, list commits before resending. |
| `DeleteBranch` | `DeleteBranchReq` -> `SessionResp` | Soft delete, see DeleteBranchReq. Unimplemented unless BLOOMD_BRANCH_GC=1. Errors: EPERM (main/default/merge target, or unmerged work without force), EBUSY (retryable: merge running), ENOENT. |
| `UndeleteBranch` | `UndeleteBranchReq` -> `SessionResp` | Bring a soft-deleted branch back within its grace window. ENOENT after the grace, EEXIST when the name was taken meanwhile. |
| `GcStatus` | `GcStatusReq` -> `GcStatusResp` | Branch GC state: pending dead branches with grace remaining, layer and commit counts. Read only. |
| `Diff` | `DiffReq` -> `DiffResp` | Paged list of path changes between two refs (branch, tag, commit). limit 0 = 10000. ResourceExhausted + x-errno 27 when the two trees are too large to compare (no x-retryable). |
| `Merge` | `MergeReq` -> `MergeResp` | Three-way merge of `source` into `target` (all or nothing). See MergeResp for conflicts, limits and retry rules. A tag is never an endpoint. |
| **tags** | | immutable names for commits, ONE namespace with branches and c<N>. A tag is created with BLOOMD_TAGS=1 on the server (off by default: CreateTag and DeleteTag answer Unimplemented, ListTags / ResolveRef always work). |
| `CreateTag` | `CreateTagReq` -> `Tag` | ref = a branch (commits its head atomically, new empty head on top) or a commit c<N> (no new layer); EEXIST for an existing tag or branch name; EINVAL for a bad name |
| `ListTags` | `ListTagsReq` -> `ListTagsResp` | All tags with their commits. Read only. |
| `DeleteTag` | `DeleteTagReq` -> `Empty` | force=true required: without it PermissionDenied + x-errno 1 (EPERM), permanent, x-outcome not-applied, no x-retryable |
| `ResolveRef` | `ResolveRefReq` -> `ResolveRefResp` | Resolve a tag, commit or branch name (see ResolveRefReq). |
| **metadata** | | |
| `Lookup` | `LookupReq` -> `Entry` | Name -> Entry (inode, attributes, cache TTLs) in a directory. ENOENT when absent (a whiteout counts as absent), ENOTDIR. Read only; safe to resend. |
| `GetAttr` | `GetAttrReq` -> `Attr` | Attributes of an inode. ENOENT for an unlinked inode that is no longer open-orphaned. Read only. |
| `SetAttr` | `SetAttrReq` -> `Attr` | chmod/chown/truncate/utimens by mask (see SetAttrReq). Truncate to a smaller size drops chunks; EISDIR for directories, EDQUOT/ENOSPC refuse growth past the quota. Idempotent for the same arguments; safe to resend. |
| `ReadDir` | `ReadDirReq` -> `ReadDirResp` | Paged listing, cookie = last name returned (empty = start); `plus` also returns attributes. Order is by name. Read only. |
| `ReadLink` | `GetAttrReq` -> `ReadLinkResp` | Target of a symlink (ino in a GetAttrReq). EINVAL when not a symlink. |
| `StatFs` | `StatFsReq` -> `StatFsResp` | CONSTANT numbers in this build (1 TiB total and free, 2^28 inodes, bsize 4096, namelen 255): nothing is accounted here; the quota is enforced on writes (EDQUOT), not reported by StatFs. |
| **namespace** | | |
| `Create` | `CreateReq` -> `Entry` | Create a regular file. EEXIST with excl, ENOTDIR, ENOENT (parent removed), EDQUOT. Not idempotent: after an unknown outcome a resend may answer EEXIST. regular file |
| `Mkdir` | `MkdirReq` -> `Entry` | Create a directory (directories report nlink 1 by design). EEXIST, ENOENT, ENOTDIR, EDQUOT. |
| `Symlink` | `SymlinkReq` -> `Entry` | Create a symlink; target must be UTF-8. EEXIST, ENOENT, ENOTDIR. |
| `Mknod` | `MknodReq` -> `Entry` | fifo, socket, char/block device (and regular) by S_IFMT in mode, rdev for devices |
| `Link` | `LinkReq` -> `Entry` | hard link: a new name for an existing non-directory inode |
| `Unlink` | `NameReq` -> `Empty` | Remove a name that is not a directory. ENOENT, EISDIR. An inode still open elsewhere becomes an orphan (reaped after BLOOMD_ORPHAN_TTL_S). Not idempotent (a resend answers ENOENT). |
| `Rmdir` | `NameReq` -> `Empty` | Remove an empty directory. ENOTEMPTY, ENOENT, ENOTDIR. Atomic with respect to concurrent creates in the directory (a create racing the rmdir either loses cleanly or is refused). |
| `Rename` | `RenameReq` -> `Empty` | Atomic rename in ONE transaction (also across directories), flags NOREPLACE / EXCHANGE / WHITEOUT (see RenameReq). Errors: ENOENT, EEXIST (NOREPLACE), ENOTEMPTY, EISDIR/ENOTDIR, EINVAL (loop, bad flag bits). |
| **data** | | |
| `Read` | `ReadReq` -> `ReadResp` | Read up to 1 MiB at an offset. On a block volume the bytes come from plans, use ReadPlan/ReadPlanMany instead (Read still works for inline data). Read only; safe to resend. len <= 1 MiB |
| `Write` | `WriteReq` -> `WriteResp` | data <= 1 MiB, one transaction |
| `WriteBlocks` | `WriteBlocksReq` -> `WriteBlocksResp` | Whole chunk-aligned blocks of a regular file WITHOUT reading or rewriting the inode record (size is published by a later SetAttr(size)); data <= 8 MiB. |
| **open-file tracking** | | (accepted; the server keeps no state: unlinked-while-open files are reaped by the orphan sweeper after BLOOMD_ORPHAN_TTL_S) |
| `Hold` | `GetAttrReq` -> `Empty` | Accepted and ignored (the server keeps no open-file state). Kept for compatibility. |
| `Release` | `GetAttrReq` -> `Empty` | Accepted and ignored. |
| **batching** | | many namespace/data ops in ONE transaction (all or nothing), client-allocated inode numbers |
| `ReserveInos` | `ReserveInosReq` -> `ReserveInosResp` | Reserve a range of inode numbers for client-side creation in a Batch. Unused numbers are wasted, never reused. A resend reserves another range (harmless). |
| `Batch` | `BatchReq` -> `BatchResp` | Ordered ops in ONE transaction, all or nothing. Idempotent by (branch, client_id, batch_seq): replaying the last applied seq answers replayed = true and executes nothing; a different list under an applied seq is FailedPrecondition not-applied; a gap in seq is FailedPrecondition. x-failed-op names the failing op; a time-budget refusal (x-batch-slow) means split the batch. |
| **cross-mount locks** | | (fcntl / flock); lease based, see the lock section below |
| `RenewLease` | `RenewLeaseReq` -> `RenewLeaseResp` | Start or renew the lock lease of a client_id (mount). Call at mount and every ttl_s/3. Idempotent. |
| `SetLock` | `SetLockReq` -> `SetLockResp` | Acquire/convert/release an fcntl or flock range lock (granted = false on conflict, describes the holder). Idempotent state transition. EIO "lease lost" (FailedPrecondition) when the lease expired. |
| `GetLock` | `GetLockReq` -> `GetLockResp` | F_GETLK: the first conflicting lock of ANOTHER owner, or LT_UNLOCK. |
| `ReleaseOwner` | `ReleaseOwnerReq` -> `Empty` | Drop the locks of one owner on one inode (or all inodes with ino 0). |
| `ReleaseClient` | `ReleaseClientReq` -> `Empty` | Clean unmount: drop every lock of the client and end its lease. |
| **extended attributes** | | (BLOOMD_XATTR=1; off: every call answers ENOTSUP) |
| `GetXattr` | `XattrReq` -> `XattrResp` | Value of an xattr; size 0 = probe the length. ENODATA (61), ERANGE. ENOTSUP unless BLOOMD_XATTR=1. |
| `SetXattr` | `XattrReq` -> `Empty` | Set/replace by flags CREATE (1) / REPLACE (2). EEXIST, ENODATA, E2BIG, ERANGE, ENOSPC (limits in the XattrReq comment). |
| `ListXattr` | `GetAttrReq` -> `ListXattrResp` | Names of an inode's xattrs and the byte total listxattr(2) would need. |
| `RemoveXattr` | `XattrReq` -> `Empty` | Remove an xattr; ENODATA when absent. |
| **chunk store** | | file data lives in an object store (S3 presigned URLs, or a local directory served by a stand-in HTTP listener of the server), never in PostgreSQL. ChunkStoreInfo tells what this volume supports; PrepareUpload hands out upload URLs; CommitExtents / CommitBlock publish the pointer rows; ReadPlan / ReadPlanMany return download URLs or inline bytes. Without BLOOMD_CHUNK_STORE, ChunkStoreInfo says enabled = false and the other chunk-store RPCs answer Unimplemented |
| `ChunkStoreInfo` | `ChunkStoreInfoReq` -> `ChunkStoreInfoResp` | What the chunk store supports for THIS volume (limits, block mode, whether inline data is refused). Always answer first; enabled = false means do not use the other chunk-store RPCs. |
| `PrepareUpload` | `PrepareUploadReq` -> `PrepareUploadResp` | Presigned PUT targets for extents or blocks (exists = true: already stored, skip the upload). Read only on PostgreSQL; safe to resend; URLs expire after url_ttl_s (<= 900). Quota pre-check: EDQUOT when the volume is full. |
| `CommitExtents` | `CommitExtentsReq` -> `CommitExtentsResp` | Publish uploaded extents of ONE file as pointer rows (optionally the size). missing = the objects are not all in the store: nothing applied, re-upload and resend the whole commit. Idempotent. |
| `ReadPlan` | `ReadPlanReq` -> `ReadPlanResp` | Where the bytes of [offset, offset+len) are: inline segments, presigned remote segments (Range-GET), or holes. next_offset/eof continue a long plan (window <= read_plan_max_bytes). Read only. |
| **block store** | | a block is an immutable object holding the bytes of many files; the file -> (block, offset) map is PostgreSQL pointer rows. Volumes whose name matches BLOOMD_BLOCK_VOLUMES (block volumes) refuse inline file data |
| `CommitBlock` | `CommitBlockReq` -> `CommitBlockResp` | ONE transaction publishing a whole block (many files). Per entry: BlockEntryResult.status 0 ok or an errno (ENOENT unlinked meanwhile, EEXIST, EISDIR, EINVAL, ESTALE 116 when expect_ctime_ns no longer matches); a failed entry does not stop the others (its bytes stay dead in the block until repack). missing = true: the object is not in the store (or has another length): nothing applied. Idempotent: a retry rewrites identical rows and answers ok; permanent refusals: EDQUOT (not retryable), retryable ones carry x-retryable (transient store trouble) with x-outcome not-applied. |
| `ReadPlanMany` | `ReadPlanManyReq` -> `ReadPlanManyResp` | Plans of up to 256 files in one read transaction (see ReadPlanManyReq). Per-file status; a file that did not fit comes back with eof = false. Read only. |
| **administration** | | (the `bloom` CLI). ListVolumes / GetQuota need a token that covers the volume; DeleteVolume / SetQuota need an admin token (the static token, or a signed token minted with admin = true) |
| `ListVolumes` | `ListVolumesReq` -> `ListVolumesResp` | The volumes of this server's database the caller may see, with their stored bytes and quota. Read only. |
| `DeleteVolume` | `DeleteVolumeReq` -> `DeleteVolumeResp` | Deletes a volume: its data and its catalog row in ONE PostgreSQL transaction, then every object of the volume in the object store; this server forgets the volume. Refuses the server's default volume (FailedPrecondition). NotFound when the volume is neither registered nor has objects left. Safe to resend: a call that deleted the rows but not all objects finishes the objects. |
| `GetQuota` | `GetQuotaReq` -> `QuotaInfo` | The quota of a registered volume: limit, current usage (records + object-store bytes) and nominal limit (limit minus the deletion reserve). NotFound when not registered. Read only. |
| `SetQuota` | `SetQuotaReq` -> `QuotaInfo` | Sets the quota of a registered volume (limit_bytes 0 = no limit) and returns the quota after the change. Applies to every server at its next quota read. |

## Messages with documented semantics

### Common types

#### Ctx

Common header of every request.

| field | type | notes |
|---|---|---|
| `volume` = 1 | `string` |  |
| `session_id` = 2 | `string` | empty => implicit writable session on the default branch |
| `caller` = 3 | `Caller` |  |

#### Attr

Inode attributes. Times are nanoseconds since the unix epoch. kind: FUSE-style type bits live in mode (S_IFMT).

| field | type | notes |
|---|---|---|
| `ino` = 1 | `uint64` |  |
| `mode` = 2 | `uint32` | includes S_IFMT bits |
| `nlink` = 3 | `uint32` |  |
| `uid` = 4 | `uint32` |  |
| `gid` = 5 | `uint32` |  |
| `size` = 6 | `uint64` |  |
| `blocks` = 7 | `uint64` | 512-byte units |
| `atime_ns` = 8 | `int64` |  |
| `mtime_ns` = 9 | `int64` |  |
| `ctime_ns` = 10 | `int64` |  |
| `crtime_ns` = 11 | `int64` |  |
| `generation` = 12 | `uint64` |  |
| `rdev` = 13 | `uint32` |  |

### sessions & branches

#### DeleteBranchReq

DeleteBranch is a SOFT delete (BLOOMD_BRANCH_GC=1, off by default: UNIMPLEMENTED otherwise): the Branch row goes away at once on every server (the name stops resolving, ListBranches omits it) and a DeadBranch row keeps the head layer a GC root for the grace window (BLOOMD_BRANCH_GRACE_S, default 7 days). Refused: main / the default branch (EPERM), a branch being merged into (merging:*) or the source of a running merge (EBUSY, retryable), a branch holding UNMERGED work (layers no other root contains) unless force = true (EPERM, like DeleteTag without force). The name stays reserved (CreateBranch / CreateTag answer EEXIST) until the GC removed the DeadBranch row. UndeleteBranch brings the branch back within the grace window (ENOENT after, EEXIST when the name was taken).

| field | type | notes |
|---|---|---|
| `ctx` = 1 | `Ctx` |  |
| `branch` = 2 | `string` |  |
| `force` = 3 | `bool` |  |

#### DeadBranchInfo

| field | type | notes |
|---|---|---|
| `name` = 1 | `string` |  |
| `head_layer` = 2 | `string` |  |
| `base_commit` = 3 | `string` |  |
| `deleted_at_ns` = 4 | `int64` |  |
| `grace_remaining_s` = 5 | `int64` | 0 = the grace is over, the branch is collectable |

#### GcStatusResp

| field | type | notes |
|---|---|---|
| `branch_gc_enabled` = 1 | `bool` | BLOOMD_BRANCH_GC=1 on the answering server |
| `dead_branches` = 2 | `repeated DeadBranchInfo` |  |
| `layers_total` = 3 | `uint32` |  |
| `layers_live` = 4 | `uint32` |  |
| `layers_dead` = 5 | `uint32` | dead = reachable from no branch head, no soft-deleted branch still in its grace window, no commit root: collectable once seen dead twice |
| `commits_total` = 6 | `uint32` |  |
| `commits_live` = 7 | `uint32` |  |
| `dead_layers_pending` = 8 | `uint32` | layers already killed whose content rows are still being swept |

### tags

names are [A-Za-z0-9._-]{1,64}, not starting with '.', not 'main', not c<digits>; immutable (no move, no overwrite). OpenSession.ref, CreateBranch.from_ref and Diff.ref_a/ref_b accept a tag name (resolved to its commit, read-only); a tag is NEVER a Merge endpoint (source or target: EINVAL, fork it first with CreateBranch from_ref=<tag>) and every write through it is refused (EROFS). OpenSession(ref=<tag>) returns the canonical read-only session id c<commit>.

#### ResolveRefReq

ResolveRef: kind is "tag", "commit" or "branch". For a tag or a commit: commit_id is the stable commit and session_id the canonical read-only session id c<commit> (resolve ONCE at mount start, never drifts). For a branch (a moving ref, NOT frozen by this call): commit_id is its base commit, session_id the branch name and branch_head_layer its current head layer.

| field | type | notes |
|---|---|---|
| `ctx` = 1 | `Ctx` |  |
| `ref` = 2 | `string` |  |

### diff and merge

#### DiffReq

| field | type | notes |
|---|---|---|
| `ctx` = 1 | `Ctx` |  |
| `ref_a` = 2 | `string` |  |
| `ref_b` = 3 | `string` |  |
| `limit` = 4 | `uint32` | page size, 0 = 10000, max 100000 |
| `cursor` = 5 | `string` | DiffResp.next_cursor of the previous page |

#### Change

| field | type | notes |
|---|---|---|
| `path` = 1 | `string` |  |
| `kind` = 2 | `ChangeKind` |  |
| `old_path` = 3 | `string` |  |
| `xattr_names` = 4 | `repeated string` | names of the xattrs that differ (set, changed or removed) between the two refs; filled for XATTR and also for MODIFIED/ADDED entries whose xattrs differ; empty when BLOOMD_XATTR is off |

#### DiffResp

| field | type | notes |
|---|---|---|
| `changes` = 1 | `repeated Change` |  |
| `next_cursor` = 2 | `string` | empty = last page; changes are sorted by path |
| `total` = 3 | `uint64` |  |

#### MergeReq

| field | type | notes |
|---|---|---|
| `ctx` = 1 | `Ctx` |  |
| `source` = 2 | `string` |  |
| `target` = 3 | `string` |  |
| `strategy` = 4 | `string` | "fail" in v1 |
| `lines` = 5 | `bool` | OPT-IN: true = a file modified on BOTH sides is merged line by line (3-way, base = the fork point) when all three versions are text (<= 1 MiB, no NUL, UTF-8, one line-ending style); otherwise, and with the field absent/false, a "both modified" conflict. Also applies to RENAME-OVER (a save that writes a new file and renames it over the old one: sed -i, editors): the fork-point path was a regular file and one or both sides replaced it with a different regular file (each file has exactly one name on every side; the new file did not exist at the fork point). Decided in order: (1) same bytes on both sides -> resolved, also WITHOUT lines (same mode/uid/gid, files <= 16 MiB); (2) theirs (the source) still has the fork-point bytes -> ours (the target) is kept; (3) otherwise the same line merge, limits, union rule and refusals as above. The result keeps the target's file identity (ours' new file if ours replaced it, else the old file); mode/uid/gid are merged against the fork point (different changes on both sides -> "both changed mode" etc.); the later mtime/atime/ctime is kept; nlink and xattrs come from ours. Without lines, case (3) is "both changed" (both sides replaced the file) or "delete vs modify" (one side replaced it, the other edited it in place). Not handled (still conflicts): hard links (more than one name), symlinks, special files, directories, type changes. |
| `lines_mode` = 6 | `uint32` | line merge mode: 0 = off (or `lines`), 1 = 3-way line merge, 2 = line merge + UNION: when both sides only INSERT lines at the same base position and touch no base line, keep both insertions, ours (the target) first then theirs (the source). |

#### MergeResp

MergeResp: `applied` = the target now holds the merge (also true for fast_forwarded and up_to_date). `conflicts` holds the first 100, `conflicts_total` all of them. Errors: ResourceExhausted + x-errno 27 (no x-retryable) = the merge exceeds a limit (500000 changed paths, or a store statement/transaction limit): split it, do not retry. Unavailable + x-retryable = the target or source is being merged by another merge, retry later.

| field | type | notes |
|---|---|---|
| `merge_id` = 1 | `string` |  |
| `applied` = 2 | `bool` |  |
| `conflicts` = 3 | `repeated Conflict` |  |
| `commit_id` = 4 | `string` |  |
| `fast_forwarded` = 5 | `bool` | O(1) re-point: the target had nothing the source lacked |
| `up_to_date` = 6 | `bool` | nothing to merge |
| `conflicts_total` = 7 | `uint64` |  |
| `auto_resolved` = 8 | `uint64` | identical creations, identical edits, same change on both sides |
| `changed_paths` = 9 | `uint64` |  |
| `elapsed_ms` = 10 | `uint64` |  |
| `phases` = 11 | `string` |  |
| `optimistic` = 12 | `bool` | the merge ran WITHOUT locking the target (BLOOMD_MERGE_OPTIMISTIC=1); writers on the target only waited for the final swap |
| `locked_fallback` = 13 | `bool` | an optimistic attempt overlapped with concurrent writes on the target and the merge was redone with the target locked |
| `lines_merged` = 14 | `uint64` | files merged line by line (MergeReq.lines), 0 otherwise |
| `lines_union` = 15 | `uint64` | of those, the files where the union rule kept both sides' insertions at one point (lines_mode 2) |
| `xattr_changes` = 16 | `uint64` | xattr keys merged (set, changed or removed) by the merge |

### metadata

#### SetAttrReq

SetAttr mask bits: 1=mode 2=uid 4=gid 8=size(truncate) 16=atime 32=mtime 64=atime NOW (server clock, UTIME_NOW) 128=mtime NOW; omit a bit = UTIME_OMIT

| field | type | notes |
|---|---|---|
| `ctx` = 1 | `Ctx` |  |
| `ino` = 2 | `uint64` |  |
| `mask` = 3 | `uint32` |  |
| `mode` = 4 | `uint32` |  |
| `uid` = 5 | `uint32` |  |
| `gid` = 6 | `uint32` |  |
| `size` = 7 | `uint64` |  |
| `atime_ns` = 8 | `int64` |  |
| `mtime_ns` = 9 | `int64` |  |

#### ReadDirReq

| field | type | notes |
|---|---|---|
| `ctx` = 1 | `Ctx` |  |
| `ino` = 2 | `uint64` |  |
| `cookie` = 3 | `string` | last name returned, "" = start |
| `limit` = 4 | `uint32` |  |
| `plus` = 5 | `bool` |  |

#### DirEntry

| field | type | notes |
|---|---|---|
| `name` = 1 | `string` |  |
| `ino` = 2 | `uint64` |  |
| `kind` = 3 | `uint32` | DT_* |
| `attr` = 4 | `Attr` | set when plus |

### namespace

#### MknodReq

mode = S_IFMT bits + permissions: S_IFREG, S_IFIFO, S_IFSOCK, S_IFCHR or S_IFBLK (directories use Mkdir, symlinks Symlink). rdev: the device number of S_IFCHR/S_IFBLK, else 0.

| field | type | notes |
|---|---|---|
| `ctx` = 1 | `Ctx` |  |
| `parent` = 2 | `uint64` |  |
| `name` = 3 | `string` |  |
| `mode` = 4 | `uint32` |  |
| `rdev` = 5 | `uint32` |  |

#### LinkReq

Link: EPERM for a directory, EEXIST when new_name exists, ENOENT when ino is gone (an orphan, nlink 0, cannot be linked) or new_parent is removed, EMLINK above 65000 links.

| field | type | notes |
|---|---|---|
| `ctx` = 1 | `Ctx` |  |
| `ino` = 2 | `uint64` |  |
| `new_parent` = 3 | `uint64` |  |
| `new_name` = 4 | `string` |  |

#### RenameReq

| field | type | notes |
|---|---|---|
| `ctx` = 1 | `Ctx` |  |
| `old_parent` = 2 | `uint64` |  |
| `old_name` = 3 | `string` |  |
| `new_parent` = 4 | `uint64` |  |
| `new_name` = 5 | `string` |  |
| `flags` = 6 | `uint32` | 1=NOREPLACE, 2=EXCHANGE (swap two existing entries, same or different parent, inode identity kept; excludes the others), 4=WHITEOUT (rename and, in the same transaction, leave a whiteout at the old name: a character device 0:0 mode 0, as overlayfs uses; allowed with NOREPLACE); any other bit: EINVAL |

### data

#### WriteReq

append = true (O_APPEND): the server IGNORES offset and writes at the CURRENT end of file inside the write transaction (the inode record is read serializably, so concurrent appenders conflict and retry: none lost, none overlapping). WriteResp.offset is where the data went.

| field | type | notes |
|---|---|---|
| `ctx` = 1 | `Ctx` |  |
| `ino` = 2 | `uint64` |  |
| `offset` = 3 | `uint64` |  |
| `data` = 4 | `bytes` |  |
| `append` = 5 | `bool` |  |

#### WriteBlocksReq

WriteBlocks. One transaction replaces WHOLE 30,000-byte chunks of a regular file in the session's head layer, starting at chunk index first_chunk (file offset = first_chunk * 30000). The inode record is only READ (type / orphan check) and NEVER rewritten: size and mtime change ONLY through a later SetAttr(size) (mask 8; growth is sparse). Until that SetAttr, chunks beyond the published size are invisible to readers. - data: at most 8 MiB (recommended 990,000 B = 33 chunks). Every chunk but the last of the file is exactly 30,000 B; a short LAST slice is stored as a short chunk. - idempotent: a resend (same first_chunk, same data) is harmless; disjoint ranges never conflict; the client must not overlap ranges in flight on one inode. - quota is checked per block (overshoot < one block). Errors: EDQUOT = ResourceExhausted + x-errno 122 + x-outcome not-applied, NO x-retryable (permanent); EISDIR / EINVAL (first_chunk < 0, data > 8 MiB, not a regular file) / ENOENT (unlinked): x-errno, permanent; outcome unknown or store trouble = Unavailable + x-retryable (safe to resend: idempotent). A server without WriteBlocks answers Unimplemented (no x-errno): the client falls back to plain Write.

| field | type | notes |
|---|---|---|
| `ctx` = 1 | `Ctx` |  |
| `ino` = 2 | `uint64` |  |
| `first_chunk` = 3 | `uint64` |  |
| `data` = 4 | `bytes` |  |

#### WriteBlocksResp

chunks stored, bytes = data.len(); NO size / attrs (the inode is untouched)

| field | type | notes |
|---|---|---|
| `chunks` = 1 | `uint32` |  |
| `bytes` = 2 | `uint64` |  |

#### WriteResp

| field | type | notes |
|---|---|---|
| `written` = 1 | `uint32` |  |
| `new_size` = 2 | `uint64` |  |
| `offset` = 3 | `uint64` | where the data was written (the old size for an append) |

### xattr

(BLOOMD_XATTR=1; off: every call answers ENOTSUP)

#### XattrReq

Names: `user.*` (regular files and directories only; others EPERM) and `trusted.*` (caller uid 0 in ctx, else EPERM); any other namespace ENOTSUP. Limits: name <= 255 B (ERANGE), value <= 65536 B (E2BIG), at most 128 xattrs and 256 KiB of names+values per inode (ENOSPC), empty name EINVAL. Errors: ENODATA (61) = no such xattr (Get, Remove, Set with REPLACE), EEXIST (17) = Set with CREATE on an existing one.

| field | type | notes |
|---|---|---|
| `ctx` = 1 | `Ctx` |  |
| `ino` = 2 | `uint64` |  |
| `name` = 3 | `string` |  |
| `value` = 4 | `bytes` |  |
| `flags` = 5 | `uint32` | SetXattr: 1 = XATTR_CREATE (EEXIST if present), 2 = XATTR_REPLACE (ENODATA if absent), 0 = either; other bits EINVAL |
| `size` = 6 | `uint32` | GetXattr: the caller's buffer size; 0 = size probe (value_len only, no data); a value longer than a non-zero size is ERANGE |

#### ListXattrResp

| field | type | notes |
|---|---|---|
| `names` = 1 | `repeated string` |  |
| `total_bytes` = 2 | `uint32` | sum of (len + 1) over the names, what listxattr(2) would need |

### ReserveInos / Batch

#### ReserveInosReq

A range of inode numbers for the client to assign to nodes it creates locally. Unused numbers are wasted, never reused.

0 = server default (256); capped at 4096

| field | type | notes |
|---|---|---|
| `ctx` = 1 | `Ctx` |  |
| `count` = 2 | `uint32` |  |

#### ReserveInosResp

[first, first + count)

| field | type | notes |
|---|---|---|
| `first` = 1 | `uint64` |  |
| `count` = 2 | `uint32` |  |

#### BatchReq

Ordered ops, ONE transaction, all or nothing. At most 512 ops and 4 MiB of payload (data + names + targets). Failure: error status with x-errno and x-failed-op (zero-based index of the op at fault); nothing is applied.

| field | type | notes |
|---|---|---|
| `ctx` = 1 | `Ctx` | volume, session, caller; the session must be writable |
| `batch_seq` = 2 | `uint64` | per (branch, client_id), strictly increasing, starts at 1; a replay of the last applied seq is not re-executed |
| `fence` = 3 | `uint64` | from OpenSession; stored, NOT enforced by this protocol version |
| `ops` = 4 | `repeated BatchOp` |  |
| `client_id` = 5 | `string` | identifies the writer (one per mount): batch_seq is counted per (branch, client_id). Empty = one shared counter per branch |

#### BatchOp

| field | type | notes |
|---|---|---|
| `create` = 1 | `CreateNode` (oneof `op`) | file, directory or symlink, by S_IFMT in mode |
| `write` = 2 | `WriteOp` (oneof `op`) |  |
| `setattr` = 3 | `SetAttrOp` (oneof `op`) |  |
| `unlink` = 4 | `NameOp` (oneof `op`) |  |
| `rmdir` = 5 | `NameOp` (oneof `op`) |  |
| `rename` = 6 | `RenameOp` (oneof `op`) |  |
| `link` = 7 | `LinkOp` (oneof `op`) | hard link, same rules as the Link RPC; the result carries the updated attrs (nlink) |

#### CreateNode

| field | type | notes |
|---|---|---|
| `parent` = 1 | `uint64` | an existing inode, or one created earlier in this batch |
| `name` = 2 | `string` |  |
| `ino` = 3 | `uint64` | from ReserveInos: not above the volume counter, and not existing yet |
| `mode` = 4 | `uint32` | S_IFMT bits and permissions |
| `uid` = 5 | `uint32` |  |
| `gid` = 6 | `uint32` |  |
| `atime_ns` = 7 | `optional int64` | absent = server clock at execution |
| `mtime_ns` = 8 | `optional int64` |  |
| `excl` = 9 | `bool` | same meaning as CreateReq.excl |
| `data` = 10 | `bytes` | regular files only: written at offset 0 |
| `symlink` = 11 | `string` | symlinks only: the target |
| `rdev` = 12 | `uint32` | S_IFCHR / S_IFBLK only (mode may also be S_IFIFO / S_IFSOCK here) |

#### WriteOp

| field | type | notes |
|---|---|---|
| `ino` = 1 | `uint64` |  |
| `offset` = 2 | `uint64` |  |
| `data` = 3 | `bytes` |  |
| `append` = 4 | `bool` | offset ignored, written at the current EOF; the result attr.size minus len(data) is the offset |

#### SetAttrOp

mask bits exactly as SetAttrReq

| field | type | notes |
|---|---|---|
| `ino` = 1 | `uint64` |  |
| `mask` = 2 | `uint32` |  |
| `mode` = 3 | `uint32` |  |
| `uid` = 4 | `uint32` |  |
| `gid` = 5 | `uint32` |  |
| `size` = 6 | `uint64` |  |
| `atime_ns` = 7 | `int64` |  |
| `mtime_ns` = 8 | `int64` |  |

#### NameOp

unlink, rmdir

| field | type | notes |
|---|---|---|
| `parent` = 1 | `uint64` |  |
| `name` = 2 | `string` |  |

#### RenameOp

flags as RenameReq (only 1 = NOREPLACE; 2 = EXCHANGE is ENOSYS; any other bit is EINVAL)

| field | type | notes |
|---|---|---|
| `old_parent` = 1 | `uint64` |  |
| `old_name` = 2 | `string` |  |
| `new_parent` = 3 | `uint64` |  |
| `new_name` = 4 | `string` |  |
| `flags` = 5 | `uint32` |  |

#### BatchResp

| field | type | notes |
|---|---|---|
| `results` = 1 | `repeated OpResult` | one per op, in order; EMPTY when replayed is true |
| `replayed` = 2 | `bool` | batch_seq was the last applied one: nothing was executed this time |

#### OpResult

Present (attr set; a message field: has_attr / Option<Attr> is the presence test) for create, setattr, write, link, rename and unlink; unset for rmdir, for an unlink whose inode is deleted at once, and for every op of a replayed batch (results empty). All Attr fields are filled from the inode AFTER the op: create/setattr/write/link = the inode the op names (write: attr.size is the new size; link: nlink incremented, ctime stamped); rename = the MOVED inode (ctime stamped by the rename, size, mtime, nlink; for a directory the directory); unlink = the inode after the name is removed (nlink - 1 and the stamped ctime for a remaining hard link, nlink 0 for the last name).

| field | type | notes |
|---|---|---|
| `attr` = 1 | `Attr` |  |

### cross-mount locks

#### LockInfo

| field | type | notes |
|---|---|---|
| `type` = 1 | `LockType` |  |
| `start` = 2 | `uint64` |  |
| `end` = 3 | `uint64` | inclusive, u64::MAX = to EOF |
| `pid` = 4 | `uint32` |  |
| `client_id` = 5 | `string` |  |

#### RenewLeaseReq

The client must call RenewLease at mount (it gets lease_epoch) and every ttl_s/3 (6 s for the default 20 s). Every lock call carries the epoch it got; if the lease expired meanwhile the server answers EIO "lease lost" (FAILED_PRECONDITION, x-errno 5): the client must then treat ALL its locks as gone (fail-stop: EIO on writes through fds that held locks until they are closed).

| field | type | notes |
|---|---|---|
| `ctx` = 1 | `Ctx` |  |
| `client_id` = 2 | `string` |  |

#### RenewLeaseResp

| field | type | notes |
|---|---|---|
| `ttl_s` = 1 | `uint32` |  |
| `lease_epoch` = 2 | `uint64` |  |
| `lost` = 3 | `bool` | the previous lease had expired: every earlier lock of this client_id is gone |

#### SetLockReq

owner = the kernel lock owner of the FUSE request (u64). For LC_FLOCK the range is ignored (whole file). granted=false is the answer to F_SETLK on a conflict (EAGAIN); `conflict` describes the other holder. type LT_UNLOCK never conflicts. Blocking (SETLKW, flock without LOCK_NB) is done by the CLIENT: repeat SetLock with a 10..50 ms backoff, the server keeps no waiters.

| field | type | notes |
|---|---|---|
| `ctx` = 1 | `Ctx` |  |
| `ino` = 2 | `uint64` |  |
| `client_id` = 3 | `string` |  |
| `lease_epoch` = 4 | `uint64` |  |
| `owner` = 5 | `uint64` |  |
| `cls` = 6 | `LockClass` |  |
| `type` = 7 | `LockType` |  |
| `start` = 8 | `uint64` |  |
| `end` = 9 | `uint64` |  |
| `pid` = 10 | `uint32` |  |

#### GetLockReq

F_GETLK: the first (smallest start) range of ANOTHER owner that would conflict with [start,end]/type; type LT_UNLOCK when none.

| field | type | notes |
|---|---|---|
| `ctx` = 1 | `Ctx` |  |
| `ino` = 2 | `uint64` |  |
| `client_id` = 3 | `string` |  |
| `lease_epoch` = 4 | `uint64` |  |
| `owner` = 5 | `uint64` |  |
| `cls` = 6 | `LockClass` |  |
| `type` = 7 | `LockType` |  |
| `start` = 8 | `uint64` |  |
| `end` = 9 | `uint64` |  |
| `pid` = 10 | `uint32` |  |

#### ReleaseOwnerReq

Drop the POSIX (or flock) locks of one owner on one inode (ino 0 = every inode of that owner). Only send it for an (ino, owner) the client was granted a lock on (client-local table), NOT on every FLUSH. For an owner with no rows it is a single read, no write.

| field | type | notes |
|---|---|---|
| `ctx` = 1 | `Ctx` |  |
| `client_id` = 2 | `string` |  |
| `owner` = 3 | `uint64` |  |
| `ino` = 4 | `uint64` |  |
| `cls` = 5 | `LockClass` |  |
| `all_classes` = 6 | `bool` |  |

#### ReleaseClientReq

clean unmount: every lock of the client is dropped and its lease ends

| field | type | notes |
|---|---|---|
| `ctx` = 1 | `Ctx` |  |
| `client_id` = 2 | `string` |  |

### chunk store

#### Header

an HTTP header the client MUST send verbatim with the request (part of the signature)

| field | type | notes |
|---|---|---|
| `name` = 1 | `string` |  |
| `value` = 2 | `string` |  |

#### ChunkStoreInfoResp

| field | type | notes |
|---|---|---|
| `enabled` = 1 | `bool` | false: do not use the other chunk-store RPCs |
| `chunk_size` = 2 | `uint32` | 30000 (the volume's chunk size; extents are multiples of it) |
| `extent_min_chunks` = 3 | `uint32` | 32 |
| `extent_max_chunks` = 4 | `uint32` | 279 (<= 8 MiB) |
| `extent_pref_chunks` = 5 | `uint32` | 140 |
| `max_extents_per_call` = 6 | `uint32` | 8 (PrepareUpload and CommitExtents) |
| `url_ttl_s` = 7 | `uint32` | <= 900 |
| `scheme` = 8 | `string` | "s3-presigned-v2" \| "s3-presigned-v4" (informational: the URL and headers are authoritative) |
| `read_plan_max_bytes` = 9 | `uint64` | largest window of one ReadPlan (64 MiB) |
| `hash_algo` = 10 | `uint32` | 1 = sha256 (the only one) |
| `blocks_enabled` = 11 | `bool` | ---- block store ---- CommitBlock / ReadPlanMany / PrepareUpload(block=true) are served by this server for THIS volume |
| `block_min_bytes` = 12 | `uint32` | 1 |
| `block_max_bytes` = 13 | `uint32` | 8 MiB |
| `block_pref_bytes` = 14 | `uint32` | 4 MiB, a hint: the preferred block size. The bloom client uses its own pack size (BLOOM_BLOCK_MIB, 4 MiB by default) and flushes a pack (one block) when it is full, after BLOOM_BLOCK_FLUSH_MS without writes (2 s by default), and at fsync, a barrier or unmount (not at close) |
| `max_entries_per_commit` = 15 | `uint32` | 2000 file entries per CommitBlock |
| `data_in_store` = 16 | `bool` | false on a block volume: Write/WriteBlocks with data are REFUSED (x-errno 95), file data must go through blocks |

#### ExtentSpec

block = false: len is a multiple of chunk_size within [min,max] x chunk_size (the CommitExtents extent). block = true (block mode): a BLOCK holding the chunks of many files, len = any byte count in [block_min_bytes, block_max_bytes]; it is committed by CommitBlock, not CommitExtents.

sha256: 32 bytes

| field | type | notes |
|---|---|---|
| `sha256` = 1 | `bytes` |  |
| `len` = 2 | `uint32` |  |
| `block` = 3 | `bool` |  |

#### UploadTarget

| field | type | notes |
|---|---|---|
| `sha256` = 1 | `bytes` | echo, same order as the request |
| `exists` = 2 | `bool` | already stored with this exact length and fresh enough (< 30 min): DO NOT upload, go to CommitExtents |
| `url` = 3 | `string` | presigned, one method, TTL url_ttl_s (empty when exists) |
| `method` = 4 | `string` | "PUT" |
| `headers` = 5 | `repeated Header` | send exactly these |
| `expires_unix_ms` = 6 | `int64` |  |

#### ExtentRef

| field | type | notes |
|---|---|---|
| `sha256` = 1 | `bytes` |  |
| `len` = 2 | `uint32` | bytes of the object |
| `first_chunk` = 3 | `uint64` | the extent covers chunks first_chunk .. first_chunk + len/chunk_size - 1 |
| `chunk_crc32c` = 4 | `repeated fixed32` | one CRC32C per chunk of the extent |

#### CommitExtentsReq

| field | type | notes |
|---|---|---|
| `ctx` = 1 | `Ctx` |  |
| `ino` = 2 | `uint64` |  |
| `extents` = 3 | `repeated ExtentRef` |  |
| `publish_size` = 4 | `bool` | false (default, WriteBlocks style): the inode is only READ; true: also sets size = new_size and mtime in this transaction |
| `new_size` = 5 | `uint64` |  |

#### CommitExtentsResp

| field | type | notes |
|---|---|---|
| `applied` = 1 | `bool` |  |
| `missing` = 2 | `repeated bytes` | sha256 of extents NOT found in S3 or with another length: NOTHING was applied; re-upload and resend the whole commit |
| `chunks` = 3 | `uint32` |  |

#### Remote

| field | type | notes |
|---|---|---|
| `sha256` = 1 | `bytes` |  |
| `obj_len` = 2 | `uint32` |  |
| `obj_off` = 3 | `uint32` | byte offset of this segment inside the object |
| `url` = 4 | `string` |  |
| `method` = 5 | `string` | presigned GET; send "Range: bytes=obj_off-(obj_off+len-1)" (Range is NOT signed) |
| `headers` = 6 | `repeated Header` |  |
| `expires_unix_ms` = 7 | `int64` |  |
| `chunk_crc32c` = 8 | `repeated fixed32` |  |

### block store

#### BlockRef

A BLOCK is an immutable object `<volume>/<sha256>` (1 B .. 8 MiB, 4 MiB preferred) holding byte ranges of MANY files back to back. The map lives in PostgreSQL as ordinary pointer rows of model generation 2 (docs/DATA-MODEL.md) (object sha256, object length, offset in the object, length, crc32c per chunk row), so any server that reads model generation 2 can read a block volume. Upload goes through PrepareUpload(block = true) and a presigned PUT.

| field | type | notes |
|---|---|---|
| `sha256` = 1 | `bytes` |  |
| `len` = 2 | `uint32` |  |

#### BlockEntryCreate

Create the file in the SAME transaction (excl = true: fails with EEXIST per entry, false: an existing regular file of that name is reused). The new inode number comes back in the result.

| field | type | notes |
|---|---|---|
| `parent` = 1 | `uint64` |  |
| `name` = 2 | `string` |  |
| `mode` = 3 | `uint32` |  |
| `uid` = 4 | `uint32` |  |
| `gid` = 5 | `uint32` |  |
| `excl` = 6 | `bool` |  |

#### BlockEntry

One file's bytes inside the block: `len` bytes at `block_off`, covering the chunks first_chunk .. first_chunk + ceil(len / chunk_size) - 1 of the file, in order and back to back (chunk k = block bytes block_off + k * chunk_size, the last chunk of the ENTRY may be shorter than chunk_size ONLY when it is the last chunk of the file: publish_size = true and new_size == first_chunk * chunk_size + len). chunk_crc32c: one per chunk. A big file split over several blocks = several entries (the first may create, the last publishes the size).

| field | type | notes |
|---|---|---|
| `ino` = 1 | `uint64` | an existing regular file; 0 when `create` is set |
| `create` = 2 | `BlockEntryCreate` |  |
| `first_chunk` = 3 | `uint64` |  |
| `block_off` = 4 | `uint32` |  |
| `len` = 5 | `uint32` |  |
| `chunk_crc32c` = 6 | `repeated fixed32` |  |
| `publish_size` = 7 | `bool` | also sets size = new_size (and mtime) in this transaction |
| `new_size` = 8 | `uint64` |  |
| `mtime_ns` = 9 | `int64` | 0 = now (only with publish_size) |
| `expect_ctime_ns` = 10 | `int64` | Precondition against a STALE retry: when non-zero the entry applies only if the inode's ctime_ns equals it (the ctime the client saw: GetAttr, or the ctime_ns of the previous CommitBlock result for this file). If the ctime moved since, the entry is answered ESTALE (116) and nothing is written, UNLESS the rows it would write are ALREADY the current rows (an idempotent retry of an entry that was applied: answered ok, nothing rewritten). Requires publish_size = true (every applied entry bumps the ctime) and an existing inode (not with `create`). 0 = no precondition (blind overwrite). |

#### CommitBlockReq

ONE transaction: the server HEAD-verifies the object (length), checks that object GC is not deleting it (if it is: retryable refusal), then applies every entry. Per-entry failures (ENOENT: unlinked meanwhile, EEXIST, EISDIR, EINVAL) do not stop the other entries; their byte ranges simply stay dead in the block (repack reclaims them). Idempotent: a retry rewrites identical rows. missing = true: the object is not in S3 (or has another length): NOTHING applied, upload again.

| field | type | notes |
|---|---|---|
| `ctx` = 1 | `Ctx` |  |
| `block` = 2 | `BlockRef` |  |
| `entries` = 3 | `repeated BlockEntry` |  |

#### BlockEntryResult

status 0 = ok, else the errno (116 ESTALE = the precondition failed); ino = the file (created or existing); ctime_ns = its ctime after the entry (use it as the next expect_ctime_ns)

| field | type | notes |
|---|---|---|
| `status` = 1 | `uint32` |  |
| `ino` = 2 | `uint64` |  |
| `ctime_ns` = 3 | `int64` |  |

#### ReadPlanManyReq

The plans of up to 256 files in ONE read transaction. For each file the plan starts at `offset` 0 and covers up to per_file_max_bytes (0 = the whole file) and the reply stops adding files at total_max_bytes (0 = 8 MiB of inline bytes); a file that did not fit comes back with its first segments and eof = false (continue with ReadPlan) or not at all (status 0, segments empty, eof = false).

| field | type | notes |
|---|---|---|
| `ctx` = 1 | `Ctx` |  |
| `inos` = 2 | `repeated uint64` |  |
| `per_file_max_bytes` = 3 | `uint64` |  |
| `total_max_bytes` = 4 | `uint64` |  |

### administration

#### VolumeInfo

| field | type | notes |
|---|---|---|
| `volume` = 1 | `string` |  |
| `stored_bytes` = 2 | `int64` | record storage counter (pending statistics deltas added in first); -1 when the volume could not be read (see error) |
| `records` = 3 | `int64` |  |
| `generation` = 4 | `uint64` | model generation |
| `quota_bytes` = 5 | `uint64` | 0 = no limit |
| `error` = 6 | `string` |  |

#### DeleteVolumeResp

| field | type | notes |
|---|---|---|
| `rows_deleted` = 1 | `bool` | false: the volume was no longer registered (an earlier call deleted it) |
| `stored_bytes` = 2 | `int64` | record storage counter before the delete (-1 unknown) |
| `objects_deleted` = 3 | `uint64` |  |
| `objects_failed` = 4 | `uint64` | > 0: resend the call to finish |

#### QuotaInfo

| field | type | notes |
|---|---|---|
| `volume` = 1 | `string` |  |
| `limit_bytes` = 2 | `uint64` | 0 = no limit |
| `record_bytes` = 3 | `int64` | record storage counter |
| `records` = 4 | `int64` |  |
| `external_bytes` = 5 | `int64` | bytes of object-store pointer rows over all layers |
| `usage_bytes` = 6 | `int64` | record_bytes + external_bytes: what the quota compares |
| `nominal_bytes` = 7 | `uint64` | limit minus the deletion reserve; 0 = no limit |

