# The client: `bloom`

`bloom` is one binary: a FUSE mount client and the CLI for every user-facing command (branches, tags, volumes, quota), all over gRPC. Linux (needs `/dev/fuse`, and `fusermount3` for non-root users) and macOS (fuse-t by default; macFUSE 5 with FSKit with `BLOOM_MACOS_FUSE=macfuse` at build time).

This page is about the mount: how it behaves, its options and its knobs. Every command (`mount`, `umount`, `flush`, `branch`, `merge`, `tag`, `quota`, ...), how `bloom` finds its server, and the exit codes are in [CLI.md](CLI.md); `bloom help` and `bloom help COMMAND` print the same help without a server.

`bloom umount` first delivers everything the mount still buffers, then unmounts and waits for the mount process to end: when it returns, the data is on the server, so a `commit` or `merge` right after includes it. It exits 75 if something could not be stored (the messages say which file); so do `bloom flush` and a mount run with `--foreground`.

## Mounting a block volume (the validated configuration)
```
bloom $VOLUME mount $DIR [--branch NAME] [--allow-other]          # = --opt attr,setattr,write,neg,batch,blocks
```
The volume must be a block volume: its file contents live in the object store, not in PostgreSQL (its name matches `BLOOMD_BLOCK_VOLUMES` on the server; `*` = every volume) and the branch must exist (`main` always does; a new volume is created by its first writable mount, with or without `--opt` or `--work`; a mount of a tag or a commit never creates one). Without `--opt`, the mount uses this configuration whenever the server has an object store. `--allow-other` makes the kernel enforce modes for other local users (needs `user_allow_other` in `/etc/fuse.conf` or root); without it only the mounting user can use the mount.

| `--opt` | what it does |
|---|---|
| `attr`, `setattr`, `neg` | attribute cache, write-behind of attribute changes, negative lookup cache |
| `write` | write-behind of data |
| `batch` | namespace operations go through the Batch RPC (default) |
| `blocks` | gather the bytes of many files into one *pack* (an object of 4 MiB by default), upload it with a presigned PUT, publish it with `CommitBlock` |
| `locks` | cross-mount `fcntl` / `flock` through the lock RPCs; refused together with `blocks` |
| `xattr` | extended attributes (server needs `BLOOMD_XATTR=1`) |

Other mount flags: `--branch` also takes a tag or a commit `c<N>` (mounted read-only). `--work` is a profile for a private volume with one writer: the Batch queue only (no block mode unless `BLOOM_OPT` asks for it), kernel caches kept for 1 h (`BLOOM_WORK_TTL_MS`), and the mount keeps its own view of the operations it queued after they are sent (`BLOOM_WORK_RETAIN=0` turns that off). `--coherent 1|2|3` (`BLOOM_COHERENT`) trades caching for coherence between several mounts of one volume: 1 = no kernel caching of entries and attributes, cached pages dropped when a file changed; 2 = as 1 plus direct I/O on regular files (no page cache; a shared writable mmap fails); 3 (the default with `--opt locks`) = 2 only for lock-managed and read-write-opened files. `--workers N`: FUSE worker threads (4).

`BLOOM_ATTR_TTL_MS=N` sets how long the kernel reuses a name lookup or a file's attributes (its entry and attribute timeouts): N ms instead of 1 s by default and 1 h with `--work`. Raise it only on a branch with one writer: the mount's own changes update the kernel's caches at once, but another writer's changes are seen up to N ms late. `--coherent 1` and `2` set it to 0. With the default 1 s, a pass that takes longer than that, such as a `find` over a large tree or a `stat` of every file of a large directory, is no faster the second time ([BENCHMARKS.md](BENCHMARKS.md), workloads 1 and 3).

**Lookups answered from a listing.** When a program looks up the names of one directory one by one (`tar`, `cat` of many files, a build opening its inputs), the second such lookup within the 1 s timeout (only lookups that found their name count, since a listing never answers an absent one) makes the mount list the directory instead, with one `ReadDir` page (up to 1,000 entries). For the rest of that second, a name the listing contains is answered from it, and the kernel gets only what is left of the second, so a change by another mount is never seen later than after a server lookup. A name the listing lacks still asks the server; this mount's own pending changes come first; any flush of the pending queue drops the listings; a file this mount wrote through the block store is always asked of the server; a directory with more than 1,000 entries is not listed again for 30 s, nor is one whose last listing answered fewer than 2 lookups before a change dropped it (renames or deletes one by one), so such workloads do not pay one `ReadDir` per operation. The listing also lets the first read of a small file plan its siblings in one call. `BLOOM_LIST_AFTER=N` sets how many lookups start a listing (2; 0 turns it off); `--coherent` turns it off. Batch mounts only, which is the default. The `bloom: STAT` line counts them as `lookup_lists(lists/hits)`.

## Semantics a user must know
- **`close(2)` is not durable in block mode**: bytes stay staged until a pack is full (4 MiB), 2 s idle (`BLOOM_BLOCK_FLUSH_MS`), `fsync`, a barrier (an operation that first sends the queued namespace operations, such as a read of a file with queued changes; see docs/ARCHITECTURE.md, "Batch queue") or exit. `kill -9` loses closed-but-staged files whole (empty, never torn). `fsync`, `umount` and SIGTERM flush.
- **A refused file is never silent**: quota (EDQUOT 122), a refused entry, a failed commit or an unexplained ENOENT make the file *errored* for the mount (getattr/read/open EIO, write the errno, fsync EIO) and the process exits **75**. Retryable refusals (`x-retryable`, `x-outcome: not-applied`, e.g. a transient object-store 503) are repeated 8 times with backoff (~16 s).
- **Single writer per branch**; every commit entry carries the file's last known `ctime` as a precondition. On ESTALE the client resends the entry once if the ctime moved because of this mount's own operations; any other ESTALE is a conflict (the file is not overwritten).
- **Namespace operations** (rename, unlink, rmdir, mkdir, link, symlink, mknod) return when their Batch is acknowledged; they do not wait for uploads of other files.
- **Non-root writers**: the 'no setuid/setgid' answer is remembered 1 s per inode. **Hard-linked files** get attribute timeout 0.
- The size this mount has published is a floor for every reply to the kernel (a slow reply with an older size is corrected).
- Directories report nlink 1; `link_count_max` is not enforced; extended attributes are opt-in. More in docs/LIMITS.md.

## Knobs (all optional environment variables of the mount)
`BLOOM_BLOCK_MIB` pack size (4), `BLOOM_BLOCK_FLUSH_MS` idle cut, `BLOOM_BLOCK_HOLD_MB` (32) bytes of a file held while it is open, `BLOOM_BLOCK_RAND_MB` (32) gather buffer of random writes per file, `BLOOM_BLOCK_CACHE_MB` (128) read cache, `BLOOM_BLOCK_PLAN_TTL_MS` (2000) plan cache, `BLOOM_BLOCK_STRICT_CTIME=1` (no own-ctime retry), `BLOOM_STREAM_MEM` (global gather cap 64 MB), `BLOOM_EXIT_FLUSH_SECS` (60), `BLOOM_STAT_EVERY_S` (`bloom: STAT` line period), `BLOOM_RPC_TRACE=1`, `BLOOM_PIDLOG=1` (diagnostics), `BLOOM_OPT` (same as `--opt`), `BLOOM_COHERENT`.

## What the mount prints
Every line the mount writes (on stderr) starts with `bloom:`, except the lines about the mount command itself, which start with `bloom mount:` (the "mounted on" line, start-up errors, the signal notice and the verbose `READS` / `PREFETCH` / `STREAM` summaries). By default the mount prints only the "mounted on" line, refusals (`bloom: REFUSED ...`), errors and undelivered data at exit (`bloom: EXIT WITH UNDELIVERED DATA ...`, exit status 75). With `BLOOM_VERBOSE=1` it also prints the options (`bloom: options ...`), the object-store mode (`bloom: chunk store: ...`) and the end-of-mount summaries (`bloom mount: READS`, `bloom mount: PREFETCH`, `bloom mount: STREAM`, `bloom: EXIT ...`).
`bloom: STAT ...` periodically (`BLOOM_STAT_EVERY_S`) and `bloom: EXIT ...` at the end: `blk_packs`, `blk_entries`, `blk_put_bytes`, `blk_commit_ms`, `blk_estale_retry` / `blk_estale_conflict`, `blk_commit_refused`, `blk_entry_errs`, `blk_pub_patched`, `blk_zero_attr` (should stay 0), RPC counts and latencies.

**The log file.** A background mount (no `--foreground`) writes every line to its terminal *and* to a log file next to its control socket: `$XDG_RUNTIME_DIR/bloom-<uid>-<hash>.log` (or `/tmp/...`), the socket's name with `.log`, mode 0600. Its first line names the mount process (`bloom mount: log of pid N: ...`). A new mount on the same directory starts a new log and keeps the previous one as `.log.1`; the log stays after the mount ends. A `--foreground` mount keeps no log: its messages stay on its stderr. `BLOOM_VERBOSE=1` adds the log's path to the "mounted on" line.

**Lines that say a file was not stored** name it by its path in the volume (when this mount saw the name: lookup, create, listing, rename), with its inode number; `ino=N` alone when the path is unknown:
```
bloom: REFUSED /data/big.bin (ino=514) errno=122 (commit failed): the file is NOT stored; sticky error for getattr/read/open/write/flush/fsync, exit status 75
bloom: block store: data of 1 file(s) NOT stored: /data/big.bin (ino=514)
bloom: batch seq=42 FAILED errno=28 x-failed-op=Some(3) (/data/new.txt) (12 ops): ...
bloom: batch seq=42: NOT stored: /data/new.txt, /data/old.txt (ino=77)
bloom: EXIT WITH UNDELIVERED DATA: buffered operations could not be sent to the server (the lines above name the files); exiting with status 75
```
The `EXIT WITH UNDELIVERED DATA` line is printed **once**, as the mount's last line, and the process exits **75**. After a failed `bloom flush` / `bloom umount`, the command quotes the last 20 such lines of the log and names it (see [CLI.md, flush](CLI.md#flush)).

**The control socket** (`bloom-<uid>-<hash>.sock`, mode 0600) answers one request per connection: `flush` (`ok` / `failed`), `ping` (`pong`) and `pending`: `pending <bytes> <items>`, what the mount still buffers (open pack and stream bytes, uploads and commits in flight, write buffers, deferred attributes, the Batch queue, and files the server refused or whose write-behind flush failed, which are not stored: a flush answers `failed` while they are known). `pending 0 0` = everything is delivered. `flush` only delivers: a file unlinked while still open keeps its hidden name (not counted by `pending`) until its last close or the mount's exit. An older mount answers `error unknown request`.

**Start-up errors** are printed once (a background mount: by the command, which waits for the mount to be up and exits with its code). An unknown `--branch` exits **5**: `bloom mount: unknown branch, commit or tag 'nope' (bloom demo list shows the branches, bloom demo tags the tags)`.

## Build
See docs/OPERATIONS.md ("Build", "Static client").
