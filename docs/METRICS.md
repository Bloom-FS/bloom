# Metrics

`bloom-server` exports Prometheus metrics over plain HTTP at `GET /metrics` on the address in `METRICS_LISTEN` (default `0.0.0.0:9090`; `bloom-pg.sh start` uses `127.0.0.1:39711`). Every other path answers 404. Each server process exports its own numbers, which start from zero when it starts: with several replicas, scrape each one and `sum` across instances.

```yaml
scrape_configs:
  - job_name: bloom
    static_configs:
      - targets: ["bloom-1:9090", "bloom-2:9090"]
```

**The endpoint has no TLS and no authentication.** Keep the port on a private network or behind a firewall: anyone who reaches it sees the traffic, the PostgreSQL load and the quota of every volume. For the same reason, labels that name a volume (`volume="..."`) do not show the volume id by default:

| `BLOOMD_METRICS_LABELS` | Volume labels |
|---|---|
| unset or `hash` (default) | `v-` followed by 12 hex digits, for example `volume="v-d44ace4219ec"`: a keyed hash (HMAC-SHA256) of the volume id. The same volume gets the same label after a restart and on every server that uses the same key, so per-volume series can be graphed over time and summed across replicas. The key is `BLOOMD_METRICS_LABEL_SALT`; without it a fixed built-in key is used, and anyone who guesses a volume name can then check whether it exists. **Set a secret salt, the same on every replica**, when the port could be reached by people who should not learn volume names. The server log maps each volume to its label: `volume opened vol="demo" metrics_label=v-d44ace4219ec`. |
| `volume` | the real volume id. Use it only when the metrics port is reachable by trusted systems alone. |

Only a label named exactly `volume` is rewritten.

Reading the names:

- **Counters** carry the `_total` suffix in the samples (the `# TYPE` line shows the name without it). This page lists the name you query, with `_total`.
- Every number that only goes up is a counter: query it with `rate()` or `increase()`, which also handle the restart of a process (its counters start again from zero). Gauges are values that go up and down (connections open now, bytes used).
- **Labelled series appear on their first event.** A metric with labels has no series, and no `# HELP` line either, until something has been counted for one label value (a metric without labels is always there, at 0). An alert on such a metric should use `increase(...) > 0` or add `or vector(0)`, not compare a missing series.
- **Optional features.** Metrics of the object store, the block store and the background jobs exist only when that feature is configured; the "Only with" lines below say which variable turns it on (see [Operations](OPERATIONS.md#server-configuration-environment)). Metrics without labels of a feature that is off stay at 0.

## What to watch

The numbers an operator should graph, with a starting point for an alert. Tune the thresholds to your own baseline.

| What | PromQL | Suggested alert |
|---|---|---|
| Server-side request errors, per method | `sum by (method) (rate(bloomfs_rpc_calls_total{code=~"2\|4\|13\|14"}[5m])) / sum by (method) (rate(bloomfs_rpc_calls_total[5m]))` | above 1 % for 10 minutes. Codes 13 (internal) and 14 (unavailable: database overloaded or unreachable) are the server's problems; 5 (not found) and 6 (already exists) are ordinary filesystem answers, 8 (resource exhausted) is mostly quota. |
| Request latency, per method | `histogram_quantile(0.99, sum by (method, le) (rate(bloomfs_rpc_duration_seconds_bucket[5m])))` | p99 above 1 s for 10 minutes on `Batch`, `Lookup`, `GetAttr`, `ReadDir`, `CommitBlock`. |
| Transaction retry ratio | `rate(bloomfs_tx_retries_total[5m]) / rate(bloomfs_tx_commits_total[5m])` | above 0.1 for 15 minutes: transactions keep colliding (serialization failures or deadlocks), usually many writers in one directory. |
| Requests that ran out of retries | `increase(bloomfs_txn_conflicts_exhausted_total[10m])` | above 0. The client gets an error and must retry the request. |
| Failed transactions | `rate(bloomfs_tx_failed_total[5m]) / rate(bloomfs_tx_commits_total[5m])` | above 0.1 % for 10 minutes. These are real failures (database errors, retries used up, a commit without an answer); ordinary answers such as "no such file" are counted apart in `bloomfs_tx_errno_total`. |
| PostgreSQL connections near the cap | `max_over_time(bloomfs_pg_connections[5m])` and `rate(bloomfs_pg_connection_waits_total[5m])` | connections at `BLOOMD_PG_MAX_CONNS - 1` (59 by default) **and** waits above 0 for 10 minutes: requests queue for a connection. Raise `BLOOMD_PG_MAX_CONNS` (and PostgreSQL's `max_connections`) or add replicas. |
| Database overloaded | `increase(bloomfs_batch_overloaded_total[5m])` | above 0 for 15 minutes: opening a transaction took longer than `BLOOMD_BATCH_OPEN_LIMIT_MS`. |
| Volume close to its quota | `bloomfs_quota_usage_bytes / bloomfs_quota_limit_bytes` | above 0.9. Writes are refused a little before 1.0 (the reserve `BLOOMD_QUOTA_RESERVE_BYTES` is kept back). |
| Quota refusals | `increase(bloomfs_quota_refused_total[10m])` (per volume: `bloomfs_quota_refused_by_volume_total`) | above 0: users are getting "disk quota exceeded". |
| Object store errors and latency | `sum by (op) (rate(bloomfs_chunkstore_requests_total{result=~"transient\|permanent"}[5m]))` and `histogram_quantile(0.99, sum by (op, le) (rate(bloomfs_chunkstore_seconds_bucket[5m])))` | any `permanent` error; `transient` errors above 1 % of requests; p99 above 2 s. |
| Volumes per process near the cap | `bloomfs_volumes / bloomfs_volumes_cap` | above 0.8. At the cap the process refuses to open more volumes (`BLOOMD_MAX_VOLUMES`). |
| Background jobs failing | `increase(bloomfs_gc_cycles_total{result!="ok"}[1h])`, `increase(bloomfs_repack_groups_total{result=~"put_error\|corrupt\|abandoned"}[1h])`, `bloomfs_spill_lag_seconds`, `bloomfs_layer_summary_breaker_open` | GC cycles not `ok` (a few `abandoned` around a deploy are normal); any `corrupt` repack group (an object failed its checksum: investigate); spill lag above 1 hour; the summary breaker open (1) for 15 minutes. With several replicas, `sum(bloomfs_gc_leader)` and `sum(bloomfs_spill_leader)` should be 1 when the job is on. |

## Reference

102 metrics in all. Units are in the name (`_bytes`, `_seconds`, `_ms`) or given in the meaning; the others are plain counts.

### Requests and authentication

Always present.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `bloomfs_rpc_calls_total` | counter | `method` (the gRPC method, for example `Lookup`, `Batch`, `CommitBlock`), `code` (the gRPC status code as a number: `0` ok, `5` not found, `8` resource exhausted, `13` internal, `14` unavailable, `16` unauthenticated, ...) | Requests answered, by method and result. |
| `bloomfs_rpc_duration_seconds` | histogram | `method` | Time to answer a request, in seconds. Buckets from 1 ms to 300 s (the default request timeout). |
| `bloomfs_auth_static_total` | counter | | Requests accepted with the static operator token. |
| `bloomfs_auth_signed_total` | counter | | Requests accepted with a signed token. |
| `bloomfs_auth_denied_total` | counter | | Requests refused because the token was missing, wrong or expired. A steady rate means a misconfigured client or someone guessing. |
| `bloomfs_too_large_total` | counter | | Requests refused because they cannot fit in one database transaction (for example a merge or a diff of too many changes). Retrying does not help; the client must split the work. |
| `bloomfs_build_info` | gauge | `sha256` (first 16 hex digits of the executable's checksum), `path` (the executable as started), `version` | Always 1. Tells which binary answers, for example after a deploy. |

Batches (many file operations sent in one request by the mount):

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `bloomfs_batch_ops_total` | counter | `op`: `create`, `mkdir`, `mknod`, `symlink`, `link`, `write`, `setattr`, `unlink`, `rmdir`, `rename` | Operations applied by batches, by kind. A batch the client re-sent after a lost answer is not counted twice. |
| `bloomfs_batch_elapsed_seconds` | histogram | | Time to apply one batch, all retries included. Buckets from 5 ms, doubling, up to about 10 s. |
| `bloomfs_batch_slow_total` | counter | | Batches given up before the commit because they ran out of their time budget; the client sends smaller batches. |
| `bloomfs_batch_overloaded_total` | counter | | Batches refused because opening the transaction took longer than `BLOOMD_BATCH_OPEN_LIMIT_MS` (default 1500): the database is overloaded. The client retries later. |
| `bloomfs_batch_merged_ops_total` | counter | | Batch operations applied together in memory (runs of file creations). |
| `bloomfs_batch_barrier_ops_total` | counter | | Batch operations applied one at a time (everything that is not part of a run of creations). |

### Transactions and PostgreSQL connections

Always present. A "transaction" is one database transaction run by this process; one request may run several.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `bloomfs_tx_commits_total` | counter | | Transactions committed. |
| `bloomfs_tx_retries_total` | counter | | Transaction attempts started again, mostly after a serialization failure or a deadlock (SQLSTATE 40001 / 40P01). Rechecks below are included. |
| `bloomfs_tx_failed_total` | counter | | Transactions that failed: a database error, retries used up, a commit whose result is unknown, an internal error. Should stay near 0. |
| `bloomfs_tx_errno_total` | counter | | Transactions that ended with an ordinary file-system answer to the client ("no such file", "file exists", "directory not empty", "disk quota exceeded", ...). Not a failure: a busy server always has some. |
| `bloomfs_tx_rechecks_total` | counter | | Writes started again because something they had read changed before their error was answered (the error might have come from stale data). |
| `bloomfs_txn_conflicts_exhausted_total` | counter | | Requests that failed because their transaction kept colliding until `BLOOMD_PG_MAX_TRIES` (default 50) attempts were used up. The client sees an "unavailable, retry" error. |
| `bloomfs_pg_connections` | gauge | | Connections of the shared pool open now, busy or idle. At most `BLOOMD_PG_MAX_CONNS - 1`; the catalog's own session is the remaining one. |
| `bloomfs_pg_connections_opened_total` | counter | | Connections the pool has opened. A fast rise means connections are being closed and reopened (idle timeout `BLOOMD_PG_IDLE_S`, or lost connections). |
| `bloomfs_pg_connection_waits_total` | counter | | Transactions that found every connection busy with the pool at its cap and had to wait for one. |
| `bloomfs_pg_statements_prepared_total` | counter | | SQL statements prepared on a connection (the statement was not in that connection's cache). High after a start, then it should flatten. |
| `bloomfs_pg_statements_evicted_total` | counter | | Prepared statements closed because a connection's statement cache was full (`BLOOMD_PG_STMT_CACHE`). A steady rate means the cache is too small for the number of volumes in use. |

### Quota

Always present; the labelled ones appear once a volume has been written to or refused.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `bloomfs_quota_usage_bytes` | gauge | `volume` | Space the volume uses, in bytes: what it stores in PostgreSQL plus its data in the object store, over all branches and history. Refreshed when a write that adds data commits, so it can lag; `bloom <volume> quota` gives the current figure. |
| `bloomfs_quota_limit_bytes` | gauge | `volume` | The volume's quota, in bytes. |
| `bloomfs_quota_refused_total` | counter | | Writes refused because the volume is over its quota ("disk quota exceeded"; nothing was applied). |
| `bloomfs_quota_refused_by_volume_total` | counter | `volume` | The same, per volume. |
| `bloomfs_quota_reclaim_orphans_total` | counter | | Deleted files whose space was freed early because a write hit the quota. |
| `bloomfs_quota_reclaim_bytes_total` | counter | | Bytes freed that way. |

The server also logs a warning when a volume passes 80 % of its quota, and an error from 95 % (at most once a minute per volume).

### Volumes, deleted files and directory listings

Always present.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `bloomfs_volumes` | gauge | | Volumes this process has opened. |
| `bloomfs_volumes_cap` | gauge | | The most volumes one process opens (`BLOOMD_MAX_VOLUMES`, default 256). |
| `bloomfs_provision_seconds` | gauge | `volume` | Seconds it took this process to open the volume the first time (its cold-start cost). |
| `bloomfs_orphans` | gauge | | Deleted files kept for a while before their space is freed (they may still be open somewhere). |
| `bloomfs_orphan_bytes` | gauge | | Bytes held by those files; they still count against the quota. |
| `bloomfs_orphans_created_total` | counter | | Files that became such orphans. |
| `bloomfs_orphans_reaped_total` | counter | | Orphans removed by the background sweeper. |
| `bloomfs_orphan_fallbacks_total` | counter | | Deletions done at once, without the waiting period, because orphans already held `BLOOMD_ORPHAN_MAX_BYTES`. |
| `bloomfs_dangling_entries_total` | counter | | Directory entries left out of a listing because the file they point to no longer exists. Should stay at 0 or near it. |

### Branches, merges and locks

Always present.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `bloomfs_merges_total` | counter | `outcome`: `fast_forward`, `up_to_date`, `merged`, `conflict`, `optimistic_ok` (merged without holding writers back), `optimistic_fallback` (that attempt lost a race and the merge ran again holding writers back) | Branch merges by result. |
| `bloomfs_lines_files_total` | counter | `result`: `merged`, `union` (both sides kept, `--lines=union`), `conflict` (changes overlap: merge refused), `refused` (not text, over 1 MiB or ambiguous: merge refused) | Files handled by line-by-line merges. |
| `bloomfs_merge_writer_wait_seconds` | histogram | | How long a write to a branch waited for a merge into that branch. Buckets from 1 ms, doubling, up to about 130 s. |
| `bloomfs_layers_abandoned_total` | counter | | Snapshots left behind by merges (from failed merges or replaced empty heads). Nothing refers to them; the branch GC removes them when it is on. |
| `bloomfs_lock_calls_total` | counter | `op`: `set`, `get`, `release_owner`, `release_client`, `renew`; `result`: `ok`, `conflict`, `lost`, `error` | File lock requests by kind and result. All 20 combinations are always present. |
| `bloomfs_locks_held` | gauge | | File locks held now (one per owner and file). |
| `bloomfs_leases_active` | gauge | | Clients whose lease (their claim to their locks) has not expired. |
| `bloomfs_leases_expired_total` | counter | | Clients whose lease expired and whose locks the sweeper removed. |
| `bloomfs_lock_expired_conflicts_total` | counter | | Locks of dead clients removed by another client that wanted the same range. |

### Read shortcuts (layer summaries)

Always present. The server keeps an in-memory summary of each frozen snapshot so that it can skip database reads that cannot find anything.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `bloomfs_layer_reads_total` | counter | `kind`: `inode`, `dirent`, `dir_time`, `readdir_scan`, `chunk_scan`, `xattr`; `result`: `issued` (read from the database), `skipped` (answered by a summary) | Lookups in frozen snapshots. The share skipped is `sum(rate(bloomfs_layer_reads_total{result="skipped"}[5m])) / sum(rate(bloomfs_layer_reads_total[5m]))`. |
| `bloomfs_layer_summaries` | gauge | | Snapshots that have a summary in this process. |
| `bloomfs_layer_summary_entries` | gauge | | Entries held by all summaries (memory use grows with it). |
| `bloomfs_layer_summary_failed_total` | counter | | Summary builds that failed or timed out. |
| `bloomfs_layer_summary_retried_total` | counter | | Failed summary builds started again. |
| `bloomfs_layer_summary_breaker_opened_total` | counter | | Times summary builds were paused after 3 failures in a row. |
| `bloomfs_layer_summary_breaker_open` | gauge | | 1 while summary builds are paused, else 0. Reads still work, without the shortcut. |

### Object store

Only with `BLOOMD_CHUNK_STORE` set (`s3`, `dir` or `mem`). File data is uploaded and downloaded by the clients directly, using short-lived signed URLs the server hands out; the server itself only checks, deletes and (for the background jobs) uploads objects.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `bloomfs_chunkstore_requests_total` | counter | `op`: `head`, `head_attempt`, `get`, `put`, `delete`, `list`; `result`: `ok`, `missing` (the object does not exist), `transient` (retryable error), `permanent` | Requests the server itself made to the object store. |
| `bloomfs_chunkstore_seconds` | histogram | `op` | Time of those requests, in seconds. Buckets from 5 ms, doubling, up to about 10 s. |
| `bloomfs_chunkstore_presigned_total` | counter | `method`: `PUT`, `GET` | Signed URLs handed to clients, by HTTP method. |
| `bloomfs_chunkstore_prepare_total` | counter | `result`: `to_upload`, `exists`, `refused_quota`, `refused_cap`, `store_error`, `commit_applied`, `commit_missing` | Upload requests by outcome: data to upload, already stored, refused (quota, upload cap), object store error; then uploads committed, or committed while the object was missing. |
| `bloomfs_chunkstore_prepare_bytes_total` | counter | | Bytes for which upload URLs were handed out. |
| `bloomfs_chunkstore_presigned_bytes_total` | counter | `volume` | The same per volume: an upper bound of what clients upload to the store through this server. |
| `bloomfs_chunkstore_committed_bytes_total` | counter | `volume` | Bytes whose upload was committed (recorded in the volume). Presigned minus committed is data uploaded but never used (aborted or retried uploads), which the object GC removes. |
| `bloomfs_chunkstore_put_bytes_total` | counter | | Bytes the server uploaded itself (the spiller and the repack job). |

### Block store

Only with the object store on; the client mounts in block mode by default then. `BLOOMD_BLOCK_VOLUMES` makes block mode mandatory for the volumes it names (`*` for all).

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `bloomfs_block_commits_total` | counter | `result`: `applied`, `missing` (the block is not in the object store), `invalid` | Blocks (objects holding the data of several files) committed by clients. |
| `bloomfs_block_entries_total` | counter | `result`: `ok` or `errno_<n>` (the error that refused that file's part, for example `errno_2`) | Files inside committed blocks, by result. A refused part stays as unused space in the block. |
| `bloomfs_block_entry_enoent_total` | counter | `reason`: `retired` (the file was deleted or replaced before the block arrived), `gone` (the file does not exist) | Block parts refused with "no such file". |
| `bloomfs_block_entry_einval_total` | counter | `reason`: `not_regular`, `short_row`, `shrink` | Block parts refused as invalid: not a regular file, would leave a gap, or would shrink the file. |
| `bloomfs_block_rows_total` | counter | | Database rows written to record where block data lives (block volumes store only these in PostgreSQL). |
| `bloomfs_block_bytes_total` | counter | `volume` | Bytes of blocks committed. |
| `bloomfs_block_refused_writes_total` | counter | `volume` | Writes that carried file data directly to the server and were refused because the volume is a block volume. Only with `BLOOMD_BLOCK_VOLUMES`; a steady rate means an old or misconfigured client. |
| `bloomfs_read_plan_many_files_total` | counter | `result`: `ok` or `errno_<n>` | Files for which a client asked where to read the data from. |
| `bloomfs_read_plan_many_segments_total` | counter | | Pieces of data returned in those answers. |

### Background jobs

Each job runs on one replica at a time: the replicas compete for a lease, and the holder is the "leader".

**Object GC** (deletes objects nothing refers to any more). Only with `BLOOMD_GC_SCHEDULER=1` and the object store on; it only measures unless `BLOOMD_GC_APPLY` is set. The per-volume gauges are refreshed by every cycle of the leader.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `bloomfs_gc_leader` | gauge | | 1 when this process runs the GC cycles, 0 when it stands by. |
| `bloomfs_gc_cycles_total` | counter | `result`: `ok`, `list_failed` (the volumes could not be listed), `abandoned` (the lease was lost during the cycle) | GC cycles by outcome. |
| `bloomfs_gc_objects_total` | counter | `action`: `marked`, `resurrected` (in use again), `deleted`, `failed`, `finished`, `volume_error` | Objects handled by the GC. |
| `bloomfs_gc_bytes_marked_total` | counter | | Bytes of objects marked for deletion. |
| `bloomfs_chunkstore_live_bytes` | gauge | `volume` | Bytes of stored objects still in use. |
| `bloomfs_chunkstore_dead_bytes_estimate` | gauge | `volume` | Bytes inside objects in use that nothing refers to any more (an upper estimate; the repack job can free them). |
| `bloomfs_chunkstore_orphan_objects` | gauge | `volume` | Objects nothing refers to (uploaded and never committed, or left by deleted files). |
| `bloomfs_chunkstore_orphan_bytes` | gauge | `volume` | Bytes of those objects. |

**Branch GC** (removes deleted branches after their grace period and the snapshots only they used). Deleting branches needs `BLOOMD_BRANCH_GC=1`; the cleanup runs inside the object GC cycle, so it also needs `BLOOMD_GC_SCHEDULER=1`.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `bloomfs_branch_gc_events_total` | counter | `event`: `deleted`, `undeleted`, `refused` (answered "permission denied"), `refused_other` (any other refusal), `layers_killed`, `layers_swept`, `rows_swept` | Branch deletions and restores asked by users, and snapshots and rows removed by the cleanup. |
| `bloomfs_branch_gc_dead_layers` | gauge | `volume` | Snapshots no branch or tag reaches any more, at the last cleanup. |
| `bloomfs_branch_gc_pending_layers` | gauge | `volume` | Removed snapshots whose rows are still to be deleted. |
| `bloomfs_branch_gc_dead_branches` | gauge | `volume` | Deleted branches still in or past their grace period. |

**Repack** (rewrites blocks that are mostly unused space). Only with `BLOOMD_REPACK=1`; it only measures unless `BLOOMD_REPACK_APPLY` is set.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `bloomfs_repack_groups_total` | counter | `result`: `ok`, `would_repack` (measure only), `put_error`, `corrupt` (data failed its checksum), `abandoned` | Groups of blocks rewritten, by result. |
| `bloomfs_repack_rows_total` | counter | `result`: `moved`, `skipped` (the file changed meanwhile) | Database rows pointed to the new blocks. |
| `bloomfs_repack_bytes_read_total` | counter | | Bytes downloaded from old blocks. |
| `bloomfs_repack_bytes_written_total` | counter | | Bytes uploaded into new blocks. |
| `bloomfs_block_count` | gauge | `volume` | Blocks of the volume, at the last repack cycle. |
| `bloomfs_block_dead_blocks` | gauge | `volume` | Blocks whose unused share is above the repack threshold (`BLOOMD_REPACK_DEAD_PCT`, default 50). |
| `bloomfs_block_reclaimable_bytes` | gauge | `volume` | Unused bytes inside those blocks: what a full repack would free. |

**Spiller** (moves file data written directly into PostgreSQL out to the object store). Only with `BLOOMD_SPILLER=1` and the object store on.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `bloomfs_spill_leader` | gauge | | 1 when this process runs the spiller. |
| `bloomfs_spill_extents_total` | counter | `result`: `ok`, `conflict` (the file changed first), `skipped_gen1`, `put_error`, `abandoned`, `would_spill` (measure only) | Pieces of file data handled, by result. |
| `bloomfs_spill_bytes_total` | counter | `result`: as above, without `would_spill` | Bytes handled, by result. |
| `bloomfs_spill_put_seconds` | histogram | | Time to upload one piece, retries included. Buckets from 50 ms, doubling, up to about 26 s. |
| `bloomfs_spill_inflight` | gauge | | Pieces being moved right now. |
| `bloomfs_spill_eligible_bytes` | gauge | `volume` | Bytes that could be moved now, at the last scan. |
| `bloomfs_spill_lag_extents` | gauge | | Pieces found at the last cycle but not moved yet. |
| `bloomfs_spill_lag_seconds` | gauge | | Seconds since the spiller last had nothing left to do (0 when caught up). |
| `bloomfs_spill_resident_bytes` | gauge | `volume` | File data bytes still held in PostgreSQL. |
| `bloomfs_spill_resident_total_bytes` | gauge | | The sum over volumes. Above its limits, writers are slowed down or refused. |
| `bloomfs_spill_backpressure_total` | counter | `result`: `delayed` (a write waited), `refused` (a write was refused, "resource exhausted") | Writes held back because too much data waits in PostgreSQL. |

## Logs

Metrics are counts; the reasons are in the server log on stderr (see [Operations](OPERATIONS.md#metrics-and-logs)).
