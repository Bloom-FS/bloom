# Benchmarks

What Bloom costs compared with the local disk, measured end to end through the FUSE mount: extracting an archive, a parallel build, metadata operations on 10,000 files, sequential throughput, reading back what was written (cold and warm, on both sides), and Bloom's own operations (commit, branch, diff, merge). Client, server, PostgreSQL and the object store run on **one machine**, so there is no network latency in these figures (see [Setup](#setup)). The figures come from one run of [`scripts/bench.sh --cold`](../scripts/bench.sh) on 2026-12-16, of Bloom 1.1.2 with #29 (commit `7fe7839`, merged as `8b192d6`); see [Method](#method).

## Summary

Median of 3 runs; the ranges are in the sections below. *Bloom / local*: how many times the local-disk time, or for a rate, how many times lower than on the local disk.

**Writing.** Every figure includes making the data durable: `bloom flush` on Bloom, `sync` on the local disk.

| workload | local disk | Bloom, S3 store | Bloom, `dir` store | Bloom / local (S3; `dir`) |
|---|---|---|---|---|
| [1](#1-archive-extraction). Extract the Linux 6.12.121 tree (86,677 files, 1.49 GB) | 3.60 s | 74.3 s | 72.9 s | 21x; 20x |
| [2](#2-parallel-build). Build `client/` with `cargo build -j4` (debug) | 22.5 s | 38.7 s | 35.3 s | 1.7x; 1.6x |
| [3](#3-metadata-10000-files-in-one-directory). Create 10,000 empty files in one directory | 72,464 ops/s | 1,289 ops/s | 1,282 ops/s | 56x; 57x |
| 3. Rename them | 70,922 ops/s | 335 ops/s | 327 ops/s | 212x; 217x |
| 3. Delete them | 100,000 ops/s | 969 ops/s | 967 ops/s | 103x; 103x |
| [4](#4-throughput-one-1-gib-file). Write a 1 GiB file | 740 MB/s | 100 MB/s | 214 MB/s | 7.4x; 3.5x |

**Reading, cold against cold** (the fair comparison for data that is not in memory). Before each read, every cache under it is emptied on both sides: the kernel's page cache, dentries and inodes are dropped, and on Bloom the mount is unmounted and `bloom-server`, PostgreSQL and RustFS are restarted first (see [Method](#method)).

| read | local disk | Bloom, S3 store | Bloom, `dir` store | Bloom / local (S3; `dir`) |
|---|---|---|---|---|
| 1. Walk the extracted tree with `find` | 231 ms | 7.57 s | 7.61 s | 33x; 33x |
| 1. Read every file of the tree back (`tar --compare`) | 14.0 s | 49.5 s | 47.8 s | 3.5x; 3.4x |
| 3. `stat` the 10,000 files | 322,581 ops/s | 44,248 ops/s | 44,843 ops/s | 7.3x; 7.2x |
| 4. Read the 1 GiB file | 1,670 MB/s | 646 MB/s | 788 MB/s | 2.6x; 2.1x |

**Reading, warm against warm** (data just read). The same read repeated at once, on the same mount or the same directory.

| read | local disk | Bloom, S3 store | Bloom, `dir` store | Bloom / local (S3; `dir`) |
|---|---|---|---|---|
| 1. Walk the extracted tree with `find` | 118 ms | 6.82 s | 6.84 s | 58x; 58x |
| 1. Read every file of the tree back (`tar --compare`) | 792 ms | 26.2 s | 25.9 s | 33x; 33x |
| 3. `stat` the 10,000 files | 769,231 ops/s | 52,632 ops/s | 52,632 ops/s | 15x; 15x |
| 4. Read the 1 GiB file | 6,316 MB/s | 6,796 MB/s | 7,304 MB/s | 0.9x; 0.9x |

**Bloom operations.** [5](#5-bloom-operations). Commit, then branch, the volume holding the extracted tree: 21 ms and 17 ms with S3, 20 ms and 18 ms with `dir`.

**In short.** Writing, the build takes under twice its local-disk time (1.7x with S3, 1.6x with `dir`), but work made of many small file-system operations, one after another, costs much more: extracting the kernel tree takes 21x its local time, and creating, renaming and deleting files runs at 1,289 ops/s, 335 ops/s and 969 ops/s with S3, against 72,464 ops/s, 70,922 ops/s and 100,000 ops/s on the local disk. Reading cold, one large file comes back at 646 MB/s with S3 against 1,670 MB/s locally (2.6x), the many small files of the tree take 3.5x the local time to read back, `stat`-ing 10,000 files 7.3x, and walking the tree 33x. Reading warm, the large file comes from the page cache on both sides (0.9x, as fast as the local disk); the small files do not: Bloom's warm read-back is about twice as fast as its cold one but still takes 33x the local time, and a warm walk 58x. Commit and branch take 8 to 21 ms (medians) on both volumes measured (one file, and the 92,504 entries of the tree), and a three-way merge of 100 changed files 130 ms. S3 and `dir` give close figures where no file data moves (extraction, metadata, walks, Bloom operations) and for reading the many small files of the tree back; they differ for the bulk transfers of the 1 GiB file, written and read. All of this is on one host over loopback; the effect of network latency is not measured ([Caveats](#caveats-and-what-is-not-measured)).

**Bloom 1.1.2 with #29.** These figures are for Bloom 1.1.2 with one client change, PR #29: a delete of a file the kernel has just looked up now sends one Batch operation instead of two (before, a rename to a hidden name, then the unlink of that name; [issue #16](https://github.com/Bloom-FS/bloom/issues/16)). Delete is the row it changes, previous version of this page → now (S3; `dir`): 725 ops/s; 700 ops/s → 969 ops/s; 967 ops/s. Part of that difference is the day: the other rows run the same code as the previous version (Bloom 1.0.0 at commit `0fb0d6b`; since then only version numbers and the server's token minting changed), yet nearly all of them are 4 to 26% better here, for example extraction 81.9 s → 74.3 s, rename 279 → 335 ops/s and cold read-back 55.4 s → 49.5 s with S3 (`stat` moved 2 to 7% either way). That is how much this desktop varies from one day to another, more than within one run. What #29 itself is worth was measured on one day, alternating runs of `main` (`4a72854`) and #29: 785 → 970 ops/s for delete with S3 (median of 4 runs each, +24%), with no change in extraction, build, create or rename. Compare figures across versions of this page with that in mind.

## Setup

**One host.** The client (`bloom` mount), `bloom-server`, PostgreSQL and the object store all run on the same machine and talk over loopback: there is no network latency anywhere. A deployment with the server, the database or the object store on other machines pays a network round trip where these runs paid a loopback one, so every Bloom figure here is an upper bound for such a deployment.

| | |
|---|---|
| CPU | Intel Core i5-12600KF, 16 threads |
| memory | 15.5 GiB |
| OS | Ubuntu 23.04 on WSL2, Linux 6.6.87.2-microsoft-standard-WSL2 |
| disk | one ext4 virtual disk (WSL2 `.vhdx`) for everything: the local baseline, the Docker data of PostgreSQL and RustFS, the `dir` object store |
| Docker | 28.2.2, the engine runs inside the same WSL2 distribution |

| software | version |
|---|---|
| Bloom | 1.1.2 with #29, commit `7fe7839` (merged as `8b192d6`); `bloom-server` and `bloom` built with `cargo build --release --locked` (Rust 1.100.1) |
| PostgreSQL | 18.7, image `postgres@sha256:64c8b0d3...`, default settings (`shared_buffers` 128 MB, `fsync` on, `synchronous_commit` on, `max_wal_size` 1 GB) |
| S3 store | RustFS 1.0.7, single node, image `rustfs/rustfs@sha256:69bd3c4d...`, data in the container's volume on the same disk |
| benchmark inputs | `linux-6.12.121.tar` from kernel.org (86,677 files, 5,765 directories, 62 symlinks, 1,489,800,755 bytes); a 1 GiB file of random bytes; `client/` of this repository (2.5 MB, 97 entries) |

PostgreSQL and RustFS run in Docker on the host network, bound to 127.0.0.1. With published ports instead, Docker's userland proxy (`docker-proxy`) would sit on every round trip between the server and PostgreSQL and between the mount and RustFS, a hop no real deployment has.

**Server.** One `bloom-server` with a config file, everything else at its defaults:

```toml
[server]
listen = "127.0.0.1:38930"
metrics_listen = "127.0.0.1:38931"
[database]
dsn = "host=127.0.0.1 port=45440 user=postgres password=... dbname=postgres"
[tls]
plaintext = true
[auth]
static_token = true
token_file = "token"
[object_store]                 # S3 runs; the dir runs use kind = "dir", dir = "objects", listen/public_url 127.0.0.1:38932
kind = "s3"
endpoint = "http://127.0.0.1:39900"
bucket = "bloom-bench"
region = "us-east-1"
access_key_id = "..."
secret_access_key = "..."
path_style = true
signature_version = 4
[volumes]
block_prefixes = ["*"]         # every volume is a block volume
default_quota_bytes = 1099511627776   # 1 TiB: the default 2 GiB is too small for workloads 2 and 4
```

**Mount.** `bloom VOLUME mount DIR` with no option, so the default for a server with an object store: `attr,setattr,write,neg,batch,blocks` (attribute cache, write-behind, negative lookup cache, Batch queue, packs of 4 MiB uploaded with presigned PUTs), 4 FUSE worker threads, no `--work`, no `--coherent`. `BLOOM_VERBOSE=1` is set only so the log records the options; `BLOOM_UMOUNT_WAIT_S=600` only raises how long `bloom umount` waits for the mount process to exit.

**Object stores.** *S3*: the production path; the mount uploads packs to RustFS and reads ranges from it through presigned URLs. *dir*: the server keeps objects in a local directory and serves the same presigned requests on its own HTTP listener (`BLOOMD_CHUNK_STORE=dir`, the store of `scripts/bloom-pg.sh`).

## Method

- **One run.** `scripts/bench.sh --cold` at commit `7fe7839` (#29, merged as `8b192d6`) ran every workload, 1 to 5. Every workload runs 3 times on the local disk, 3 times on Bloom with S3 and 3 times on Bloom with `dir`, each time on a fresh local directory or a fresh volume (deleted after the run). The tables give the **median** and, in parentheses, the **min-max** of the 3 runs. Order: all local runs, then all S3 runs, then all `dir` runs; each store gets a new PostgreSQL container (and a new RustFS container), started empty. Workload 5 runs inside workload 1, on the volume of the extracted tree, after its reads.
- **Timing.** Wall clock (`date +%s.%N`) around the command. A Bloom timing that writes **includes `bloom flush`**, which returns when everything the mount buffers is stored on the server (packs uploaded to the object store, metadata committed in PostgreSQL); a local timing that writes includes `sync`. So both sides measure durable data. Which steps a figure includes is stated in its table.
- **Durability on the local disk** means the data reached the WSL2 virtual disk; whether the Windows host had flushed its own cache is not known. PostgreSQL in the container runs with `fsync` and `synchronous_commit` on; how RustFS syncs its writes was not examined.
- **Reads are measured in three states.**
  - *Cold* (`--cold`, metrics `*_cold`). Before every cold read, on Bloom: `bloom flush`, `bloom umount`; `bloom-server` stopped; the PostgreSQL container restarted, and for the S3 store the RustFS container (`docker restart`); the script waits until PostgreSQL answers a query and RustFS lists the bucket, starts `bloom-server` again and checks that it lists the volume. Then, on both sides, `sync; echo 3 | sudo -n tee /proc/sys/vm/drop_caches >/dev/null`, which empties the kernel's page cache, dentries and inodes for the whole machine. Then Bloom mounts again, and the read is timed. The local disk gets only the `sync` and the drop. A cold Bloom read thus starts with an empty client (kernel caches of the mount, the mount's own read cache), a server with no in-process state, PostgreSQL with empty shared buffers, a freshly started RustFS, and none of their files in the page cache.
  - *Warm* (metrics `*_warm`). The read repeated right after a first one, on the same mount or the same local directory, on both sides.
  - *Fresh mount* (Bloom only). The first read after `bloom umount` and a new mount: the client's caches are empty, but `bloom-server`, PostgreSQL, the object store and the page cache under them are warm, because the data was written a moment earlier. An earlier version of this page compared this state with a warm local disk; that mixed comparison is not used any more. The fresh-mount figures stay in the sections, without a ratio, as a state between cold and warm.
- **Why `bloom-server` is restarted in the cold step.** In a test before the cold step existed, after a PostgreSQL restart a running `bloom-server` kept serving volume operations (mount, read, write, flush, commit), but its catalog calls (`bloom volumes`, `bloom ... quota`, `delete-volume`) failed with `Unavailable: ... connection closed` for the 2 minutes the test waited: the server kept one PostgreSQL session for its catalog for its whole life and never opened another. That defect is fixed in the version measured here: the catalog opens a new session when it finds its session closed (checked by restarting PostgreSQL under a running server: listing, quota, mount, commit and `delete-volume` work at once). The cold step still restarts `bloom-server`, so a cold read also starts with no state in the server process, and checks that the new server lists the volume.
- **Inputs** (the kernel tar, the random file) are read once before each run, so they are read from memory during the timing.
- **Checks.** Each run checks its result: the extracted tree has every file, directory, symlink and byte of the archive, the same names, types, modes, sizes and symlink targets as the local extraction, and `tar --compare` finds no difference in content, size or modification time (after the fresh mount, warm and cold); every walk and `stat` pass sees every entry; each cold step succeeded; the build exits 0 and leaves as many files as on the local disk after a new mount; the metadata phases end empty; the 1 GiB file read back equals the source (`cmp`); `diff` lists exactly the 100 changed files, and the merges leave the expected state. All 303 checks passed.
- **The machine was not otherwise idle**: it also ran other containers (a small Kubernetes cluster among them) and a desktop session during the run; the 1-minute load average was 4.7 when the run started, seconds after the release build of `bloom-server` had ended. No other benchmark ran at the same time.

## 1. Archive extraction

`tar xf linux-6.12.121.tar` into an empty directory or a new volume (the archive was decompressed beforehand and is read from the page cache, so no `xz` time is measured), then `sync` or `bloom flush`. The tree has 86,677 files, 5,765 directories and 62 symlinks, 1,489,800,755 bytes in all; the median file has 3,853 bytes and 82% of the files are under 16 KiB. Then each run reads the tree in the three states: on Bloom it unmounts and mounts again, walks the tree with `find` twice (fresh mount, then warm), checks it against the archive and the local extraction (one more listing pass), reads every file back with `tar --compare` twice (fresh mount, then warm), then once cold for the walk and once cold for the read-back, each after its own cold step. The local disk does the same without the unmount and mount (its first passes are already warm).

| step | local disk | Bloom, S3 | Bloom, `dir` |
|---|---|---|---|
| `tar xf` | 2.31 s (2.18-4.19) | 74.2 s (73.5-79.2) | 72.8 s (72.5-73.6) |
| then `sync` / `bloom flush` | 1.01 s (0.90-1.30) | 147 ms (142-159) | 86 ms (82-88) |
| **extraction, durable** | **3.60 s (3.19-5.09)** | **74.3 s (73.6-79.3)** | **72.9 s (72.5-73.7)** |
| then `bloom umount` | - | 172 ms (171-203) | 169 ms (169-178) |
| walk (`find -printf '%y %s'`): **cold** | **231 ms (221-241)** | **7.57 s (7.56-7.70)** | **7.61 s (7.53-7.71)** |
| walk: **warm** | **118 ms (110-137)** | **6.82 s (6.73-7.49)** | **6.84 s (6.77-6.99)** |
| walk: fresh mount (local: first pass, warm) | 127 ms (119-154) | 7.07 s (6.89-7.71) | 6.83 s (6.79-6.93) |
| read every file back (`tar --compare`): **cold** | **14.0 s (13.7-16.1)** | **49.5 s (49.5-49.7)** | **47.8 s (47.6-48.0)** |
| read back: **warm** | **792 ms (744-854)** | **26.2 s (26.1-27.1)** | **25.9 s (25.8-26.1)** |
| read back: fresh mount, after the walks (local: first pass, warm) | 816 ms (735-832) | 41.8 s (41.8-43.0) | 40.2 s (40.1-40.5) |

- Extracting takes 21x the local time with S3 and 20x with `dir`, about 0.8 ms per entry. That the two stores are this close says the object store is not what limits it.
- No process was saturated during the extraction. CPU use with S3 in run 3, sampled from `/proc` every 10 s (outside `bench.sh`, 7 samples): the mount 75-93% of one core, `tar` 35-45%, PostgreSQL 33-43% (all its processes together), `bloom-server` 20-31%, RustFS 5-25%; the `dir` runs are similar, without RustFS (run 2, 6 samples: the mount 74-93%, `tar` 35-44%, PostgreSQL 39-47%, `bloom-server` 26-33%). `tar` creates one file after another, so this points to the latency of each operation through the mount, the server and PostgreSQL, not to a throughput limit of one component.
- The flush after `tar` takes well under a second: write-behind had already sent almost everything while `tar` ran (a pack goes out when it is full, and after 2 s without writes).
- **Cold**, reading every file back takes 14.0 s on the local disk, 49.5 s with S3 and 47.8 s with `dir`: 0.16 ms, 0.57 ms and 0.55 ms per file. `tar` reads one file after another.
- **Warm**, the local read-back comes from the page cache (792 ms); on Bloom it takes 26.2 s (S3) and 25.9 s (`dir`), about half of the cold time, 0.30 ms per file.
- The walk takes about the same time on Bloom in all three states (6.7 to 7.7 s): the warm pass is only about 10% faster than the cold one. The default mount lets the kernel keep names and attributes for 1 s (`BLOOM_ATTR_TTL_MS`; `--work` keeps them for an hour, not measured here), and a pass over 92,504 entries takes much longer than that. Locally the cold walk takes 231 ms against 118 ms warm: the directories and inodes of the tree are read back in well under a second, from a virtual disk that the Windows host may also cache (see [Caveats](#caveats-and-what-is-not-measured)).
- The read-back on a fresh mount, right after the walks, takes 41.8 s with S3 and 40.2 s with `dir`: between the warm and the cold read-back, as expected, with both stores. Before 1.0.0 a walk made this read-back much slower with S3; #9 removed the cause, a prefetch of whole packs for every listed directory ([issue #7](https://github.com/Bloom-FS/bloom/issues/7)).

## 2. Parallel build

The `client/` directory of this repository (Bloom's own client, 117 crates) is copied into the directory or volume, then `cargo build -j4 --offline` (debug profile) runs in it with `CARGO_TARGET_DIR` inside it too, then `sync` or `bloom flush`. Only the project and the build output are on Bloom: the dependency sources (`~/.cargo`) and the toolchain (`~/.rustup`) stay on the local disk in both cases. An untimed build on the local disk ran first, so the toolchain and the dependency sources are in the page cache for every timed build. The build writes 2,002 files (768,410,364 bytes) into `target/`.

| step | local disk | Bloom, S3 | Bloom, `dir` |
|---|---|---|---|
| `cargo build -j4 --offline` | 21.9 s (21.4-22.4) | 38.7 s (38.4-39.4) | 35.3 s (35.0-35.8) |
| then `sync` / `bloom flush` | 554 ms (529-579) | 18 ms (17-18) | 13 ms (11-13) |
| **build, durable** | **22.5 s (21.9-23.0)** | **38.7 s (38.4-39.4)** | **35.3 s (35.0-35.8)** |
| files in `target/` (Bloom: counted after a fresh mount) | 2,002 | 2,002 | 2,002 |

- The build takes 1.7x (S3) and 1.6x (`dir`) the local time. The ratio is far smaller than for the extraction: a build spends most of its time compiling, not in file-system calls.
- All 6 builds on Bloom succeeded, and each left as many files in `target/` as the local build. Each volume had one mount: the open defect in [LIMITS.md](LIMITS.md) (a second mount of the branch during a 4-job build) is not exercised here.

## 3. Metadata: 10,000 files in one directory

One process makes the system calls in a loop (a few lines of Perl), so the figures measure the file system, not process start-up: `open(O_CREAT)` + `close` of 10,000 new empty files, then `rename` of each, then `unlink` of each. Each phase is timed with the `sync` or `bloom flush` that follows it. Between create and rename, `find DIR -type f -printf '%s\n'` stats every file in the three states: on Bloom after a fresh mount, again at once (warm), then after a cold step (cold); locally twice from the dentry cache (warm), then after the drop (cold).

| phase | local disk | Bloom, S3 | Bloom, `dir` | Bloom, S3: time per operation |
|---|---|---|---|---|
| create | 72,464 ops/s (71,429-74,627) | 1,289 ops/s (1,277-1,295) | 1,282 ops/s (1,275-1,300) | 0.78 ms |
| `stat`: **cold** | **322,581 ops/s (303,030-333,333)** | **44,248 ops/s (42,918-44,248)** | **44,843 ops/s (42,918-45,662)** | 0.02 ms |
| `stat`: **warm** | **769,231 ops/s (769,231-833,333)** | **52,632 ops/s (51,282-52,910)** | **52,632 ops/s (51,814-54,054)** | 0.02 ms |
| `stat`: fresh mount (local: first pass, warm) | 769,231 ops/s | 49,751 ops/s (47,847-50,505) | 50,251 ops/s (48,077-51,282) | 0.02 ms |
| rename | 70,922 ops/s (63,694-76,923) | 335 ops/s (330-343) | 327 ops/s (326-345) | 2.99 ms |
| delete | 100,000 ops/s (92,593-101,010) | 969 ops/s (966-999) | 967 ops/s (953-1,002) | 1.03 ms |

- Create, rename and delete cost 56x, 212x and 103x the local time with S3. No file data is involved, so the object store plays no part: S3 and `dir` give close figures. The flush after each phase is short (Bloom, S3: create 28 ms, rename 6 ms, delete 38 ms): almost nothing was still buffered when the loop ended, so the time is spent in the operations themselves.
- Rename is the slowest; [LIMITS.md](LIMITS.md) counts 6 round trips to the server for a rename today, against 3 for a create (roadmap item 5). [Issue #16](https://github.com/Bloom-FS/bloom/issues/16) breaks a rename of an existing file down: three synchronous calls to the server (a lookup of each name, then the `Rename`), none of them queued in the Batch.
- Delete runs at 969 ops/s with S3, against 725 ops/s on the previous version of this page. Since #29 a delete of a file the kernel has just looked up sends one Batch operation instead of two (a rename to a hidden name, then its unlink). Measured against `main` on the same day, with alternating runs, the gain is 24%; the rest of the difference is the day (see the note after the [Summary](#summary)).
- **Cold**, `stat` runs at 322,581 ops/s locally and 44,248 ops/s on Bloom with S3: 7.3x slower. Since #8 every page of a directory listing carries the attributes of its entries, so `find` gets them from the listing instead of one lookup per file (0.02 ms per file, against 0.63 ms before).
- **Warm**, the local `stat`s come from the dentry cache (769,231 ops/s); on Bloom the second pass runs at 52,632 ops/s with S3, 19% faster than the cold one: 15x slower than the local disk.

## 4. Throughput: one 1 GiB file

`dd if=random-1GiB.bin of=DIR/big.bin bs=1M` (random bytes, so nothing can be compressed or deduplicated; the source is in the page cache), then `sync` or `bloom flush`. Then `dd if=DIR/big.bin of=/dev/null bs=1M` in the three states: on Bloom after `bloom umount` and a new mount, again at once (warm), then after a cold step (cold); locally from the page cache twice (the file was just written), then with `iflag=direct` (`O_DIRECT`, no page cache) for reference, then after the drop (cold). MB = 10^6 bytes.

| | local disk | Bloom, S3 | Bloom, `dir` |
|---|---|---|---|
| write + `sync` / `bloom flush` | 1.45 s (1.38-1.66) | 10.7 s (10.4-10.9) | 5.01 s (4.91-5.05) |
| of which `sync` / `bloom flush` | 1.04 s (0.95-1.08) | 8.06 s (7.71-8.46) | 2.49 s (2.42-2.62) |
| **write throughput, durable** | **740 MB/s (647-779)** | **100 MB/s (98-103)** | **214 MB/s (213-218)** |
| read: **cold** | **1,670 MB/s (1,570-1,683)** | **646 MB/s (629-659)** | **788 MB/s (714-805)** |
| read: **warm** | **6,316 MB/s (6,032-9,256)** | **6,796 MB/s (6,796-8,324)** | **7,304 MB/s (7,064-8,801)** |
| read: fresh mount (local: first read, page cache) | 7,615 MB/s (6,628-10,737) | 730 MB/s (717-735) | 913 MB/s (838-919) |
| read, local, `O_DIRECT` | 1,306 MB/s (1,237-1,309) | - | - |

- On Bloom much of the write time is the flush (8.06 s of 10.7 s with S3, 2.49 s of 5.01 s with `dir`): `dd` returns after a few seconds, then `bloom flush` waits until what the mount still buffers is uploaded and committed. That takes longer with RustFS than with the `dir` store's own listener.
- **Cold**, the file is read at 1,670 MB/s locally (faster than the local `O_DIRECT` read, 1,306 MB/s) and at 646 MB/s with S3 (788 MB/s with `dir`): 2.6x slower with S3, 2.1x with `dir`.
- **Warm**, both sides read at the speed of memory: the second read on the same mount is served from the kernel's page cache, so Bloom (6,796 MB/s with S3) is as fast as the local disk (6,316 MB/s); the difference is within the spread of the local runs (6,032-9,256 MB/s).
- Each run compared the file read back with the source (`cmp`): equal in every run.

## 5. Bloom operations

On the volume of workload 1, which holds the extracted tree (92,504 entries, never committed before), after its reads (so after its cold read-back, on a server and a database restarted a minute or two earlier): commit `main`, create branch `exp`, mount it and list its root, append a line to 100 files of `kernel/` on it and flush, commit it, `diff` it against `main`, merge it back (a fast-forward, since `main` did not change). Then a three-way merge: branch `b2` from `main`, change 100 other files on `b2` and one file of `Documentation/` on `main`, merge `b2` into `main`. For comparison, the same commit and branch on a new volume holding a single file. Each operation is one `bloom` command, timed from start to exit; 3 runs per store, each on its own volume.

| operation | Bloom, S3 | Bloom, `dir` |
|---|---|---|
| `commit main`, tree of 92,504 entries | 21 ms (20-25) | 20 ms (19-20) |
| `commit main`, volume of 1 file | 8 ms | 9 ms |
| `branch main exp`, tree | 17 ms (17-18) | 18 ms (18-19) |
| `branch main exp`, volume of 1 file | 8 ms (8-9) | 9 ms |
| `mount --branch exp` (returns when the mount is ready) | 11 ms (10-11) | 10 ms (10-12) |
| `ls -la` of the root and of the tree's top directory, fresh mount | 11 ms (11-12) | 11 ms (10-17) |
| append a line to 100 files on `exp`, then `bloom flush` | 407 ms (402-425) | 380 ms (373-398) |
| `commit exp` (100 changed files) | 9 ms (8-9) | 8 ms (7-11) |
| `diff main exp` (lists the 100 files) | 676 ms (654-692) | 674 ms (668-680) |
| `merge exp main`, fast-forward | 18 ms (17-20) | 22 ms (19-28) |
| `merge b2 main`, three-way: 100 files changed on `b2`, 1 on `main` | 130 ms (126-136) | 139 ms (129-153) |
| `delete-volume` of the tree's volume, with its branches and objects | 1.55 s (1.54-2.34) | 138 ms (138-139) |

- With S3, commit and branch take 21 ms and 17 ms on the 92,504-entry tree and 8 ms and 8 ms on a volume of one file; the `dir` figures are within 2 ms of these. A few milliseconds more for a tree of 92,504 entries; only these two sizes were measured. Here they follow the restarts of the cold read-back.
- `delete-volume` drops the volume's schema, then deletes every object of the volume from the object store: 1.55 s with S3, 138 ms with `dir`.
- `diff` and the merges were measured with 100 changed files only; how they grow with the number of changes is not measured here.
- After the fast-forward, `diff main exp` reports 0 changes; the three-way merge reports 100 changed paths. Both checked in every run.

## Caveats and what is not measured

- **Network latency.** Everything ran on one host over loopback. Each namespace Batch, `CommitBlock` and read plan is a round trip from the mount to the server, and each server transaction makes round trips to PostgreSQL ([LIMITS.md](LIMITS.md), roadmap item 5, counts create 3, lookup 2-3, rename 6, commit_block 5 round trips today). The workloads that are slow here (extraction, metadata, reading many small files) are made of many such operations one after another, so every millisecond added to a round trip adds up over them. How much a network slows the build and the bulk transfers is not measured.
- **A real S3 service.** RustFS ran on the same machine, on the same disk, with no TLS. A cloud object store has a higher latency per request and its own throughput limits; neither is measured.
- **TLS.** gRPC ran in plaintext on loopback. A deployment uses TLS (`bloom-server init`); its cost is not measured.
- **Many clients.** One mount at a time, one writer. Several mounts of one volume, several volumes written at once, and the server's behaviour under many concurrent clients are not measured.
- **Large directories.** The largest single directory has 10,000 entries (workload 3); the largest tree has 92,504 entries. Directories of 100,000 entries or more, and volumes beyond about 100,000 files, are not measured here ([LIMITS.md](LIMITS.md) lists what was tested otherwise).
- **High availability.** One PostgreSQL primary, no replica, no failover.
- **"Cold" under WSL2.** The ext4 disk of these runs is a virtual disk, a file on the Windows host, and Windows may keep parts of that file in its own memory. "Cold" here means that the Linux caches are empty (page cache, dentries, inodes) and that PostgreSQL and RustFS were restarted with empty buffers; some reads, on both sides, may still have been served from the Windows host's memory rather than from the SSD. A cold read on bare metal, or from a remote object store, can be slower than the cold figures here.
- **How cold.** Bloom's cold state is the coldest there is: a server, a database and an object store that have just been restarted. A long-running deployment reading data it has not touched for a while sits somewhere between the cold and the fresh-mount figures.
- **Long-running effects.** Each run lasts minutes on a fresh volume. Object GC, repack, PostgreSQL vacuum on a volume with a long history, and fragmentation over weeks of use are not measured.
- **Variance.** 3 runs per figure, on a desktop that ran other software. The min-max ranges show the spread within the run; small differences between the S3 and `dir` columns are within it unless the ranges do not overlap. Between days the spread is larger: the same code measured 4 to 26% apart on two days (see the note after the [Summary](#summary)), so a change of code is best measured with runs alternating on one day.
- **The second-mount defect.** [LIMITS.md](LIMITS.md) lists an open defect: a second mount of the same branch could not stat files written by a parallel build on the first mount. These runs use one mount per volume, so they neither reproduce nor exclude it.

## How to reproduce

```sh
(cd server && cargo build --release --locked) && (cd client && cargo build --release --locked -p bloom-fs --bin bloom)
(cd client && cargo fetch --locked)   # workload 2 builds --offline
scripts/bench.sh --cold                # both stores, 3 runs, every workload, with the cold reads (this page)
                                       # or: --store s3|dir --runs N --workloads 1,3,4, and without --cold
```

Prerequisites: Linux with FUSE (`/dev/fuse` and `fusermount3`; no root), Docker, `curl`, `xz`, `perl`, GNU `tar`, the Rust toolchain of `client/rust-toolchain.toml`, about 25 GB free. `--cold` also needs exactly `echo 3 | sudo -n tee /proc/sys/vm/drop_caches` to work without a password, for example with the sudoers rule `USER ALL=(root) NOPASSWD: /usr/bin/tee /proc/sys/vm/drop_caches`; without it, `--cold` stops before starting anything. `scripts/bench.sh --help` lists the options and knobs (ports, images, timeouts).

What it does: downloads `linux-6.12.121.tar.xz` once into its cache directory (`${TMPDIR:-/tmp}/bloom-bench/cache`, or `--dir`), checks its sha256 and decompresses it; writes a 1 GiB random file; runs the local baseline; then for each store starts PostgreSQL and RustFS in Docker (`bloom-bench-pg`, `bloom-bench-rustfs`, images pinned by digest, host network on 127.0.0.1) and `bloom-server`, runs the workloads (with `--cold`, restarting the server and the containers before every cold read), and stops what it started (also on Ctrl-C). It uses its own ports (38930-38932, 39900-39901, 45440) and refuses to start if one is taken or if a container of the same name exists.

Output, in `results-<UTC time>/`: `results.tsv` (one line per measurement or check: store, workload, run, metric, value, unit, note), `summary.txt` and `summary.tsv` (median, min, max, ratio to local), `failed-checks.tsv`, `versions.txt`, `bench.log`, and `logs/` (every step's output, the server's log, the mount log, the container logs).

Duration: this run, every workload, took 37 minutes (3 for the local disk, 17 for S3, 16 for `dir`), 12 of them reading the extracted tree back (`tar --compare`, three times per run); `BENCH_VERIFY_CONTENT=first` reads the tree back only in the first run of each store.
