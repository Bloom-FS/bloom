# Benchmarks

What Bloom costs compared with the local disk, measured end to end through the FUSE mount: extracting an archive, a parallel build, metadata operations on 10,000 files, sequential throughput, and Bloom's own operations (commit, branch, diff, merge). Client, server, PostgreSQL and the object store run on **one machine**, so there is no network latency in these figures (see [Setup](#setup)). Every figure comes from one run of [`scripts/bench.sh`](../scripts/bench.sh) on 2026-12-13, at commit `1f2bfda` (Bloom 1.0.0); the CPU shares in section 1 were sampled during that run.

## Summary

Median of 3 runs; the ranges are in the sections below. *Bloom / local*: how many times the local-disk time, or for a rate, how many times lower than on the local disk. Every figure that writes includes making the data durable: `bloom flush` on Bloom, `sync` on the local disk.

| workload | local disk | Bloom, S3 store | Bloom, `dir` store | Bloom / local (S3; `dir`) |
|---|---|---|---|---|
| [1](#1-archive-extraction). Extract the Linux 6.12.121 tree (86,677 files, 1.49 GB) | 3.31 s | 78.9 s | 80.1 s | 24x; 24x |
| [2](#2-parallel-build). Build `client/` with `cargo build -j4` (debug) | 22.9 s | 43.3 s | 39.5 s | 1.9x; 1.7x |
| [3](#3-metadata-10000-files-in-one-directory). Create 10,000 empty files in one directory | 71,429 ops/s | 1,154 ops/s | 1,177 ops/s | 62x; 61x |
| 3. `stat` them (Bloom: fresh mount; local: warm cache) | 714,286 ops/s | 1,478 ops/s | 1,644 ops/s | 483x; 434x |
| 3. Rename them | 84,034 ops/s | 289 ops/s | 305 ops/s | 290x; 275x |
| 3. Delete them | 104,167 ops/s | 786 ops/s | 776 ops/s | 133x; 134x |
| [4](#4-throughput-one-1-gib-file). Write a 1 GiB file | 808 MB/s | 92.1 MB/s | 172 MB/s | 8.8x; 4.7x |
| 4. Read it (Bloom: fresh mount) | page cache 7,206 MB/s, `O_DIRECT` 1,272 MB/s | 654 MB/s | 798 MB/s | page cache 11x; 9.0x, `O_DIRECT` 1.9x; 1.6x |
| 1. Walk the extracted tree with `find` (Bloom: fresh mount) | 126 ms | 32.5 s | 33.6 s | 258x; 267x |
| 1. Read every file of the tree back (`tar --compare`) | 757 ms | 462 s | 92.6 s | 611x; 122x |
| [5](#5-bloom-operations). Commit, then branch, the volume holding that tree | - | 15 ms, 15 ms | 16 ms, 16 ms | - |

The build takes under twice its local-disk time (1.9x with S3, 1.7x with `dir`). Work made of many small file-system operations, one after another, costs much more: extracting the kernel tree takes 24x its local time; creating, renaming and deleting files runs at 1,154 ops/s, 289 ops/s and 786 ops/s with S3, against 71,429 ops/s, 84,034 ops/s and 104,167 ops/s on the local disk; and reading the extracted tree back costs 5.3 ms per file with S3 (1.1 ms with `dir`). Sequential throughput lies in between: a 1 GiB file is written at 92.1 MB/s with S3 (172 MB/s with `dir`), durable, and read after a fresh mount at 654 MB/s (798 MB/s), against 1,272 MB/s for an `O_DIRECT` read of the local disk. Commit and branch take 9 to 16 ms (medians) on both volumes measured (one file, and the 92,504 entries of the tree), and a three-way merge of 100 changed files 136 ms. S3 and `dir` give the same figures where no file data moves (extraction, metadata, Bloom operations); they differ for bulk writes and for reading many small files. All of this is on one host over loopback; the effect of network latency is not measured ([Caveats](#caveats-and-what-is-not-measured)).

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
| Bloom | 1.0.0, commit `1f2bfda`; `bloom-server` and `bloom` built with `cargo build --release --locked` (Rust 1.100.1) |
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

- **Runs.** Every workload runs 3 times on the local disk, 3 times on Bloom with S3 and 3 times on Bloom with `dir`, each run on a fresh local directory or a fresh volume (deleted after the run). The tables give the **median** and, in parentheses, the **min-max** of the 3 runs. Order: all local runs, then all S3 runs, then all `dir` runs; each store gets a new PostgreSQL container (and a new RustFS container), started empty.
- **Timing.** Wall clock (`date +%s.%N`) around the command. A Bloom timing that writes **includes `bloom flush`**, which returns when everything the mount buffers is stored on the server (packs uploaded to the object store, metadata committed in PostgreSQL); a local timing that writes includes `sync`. So both sides measure durable data. Which steps a figure includes is stated in its table.
- **Durability on the local disk** means the data reached the WSL2 virtual disk; whether the Windows host had flushed its own cache is not known. PostgreSQL in the container runs with `fsync` and `synchronous_commit` on; how RustFS syncs its writes was not examined.
- **Cache state.** The page cache is never dropped (that needs root). "Fresh mount" means `bloom umount` then a new `bloom mount`: the client's caches (kernel attribute and page caches of the mount, the client's read cache) are empty, but PostgreSQL, the object store and the host page cache under them are warm, because the data was written a moment earlier. Local reads and `stat`s come from the page cache and the dentry cache, except the one `O_DIRECT` read row. Inputs (the kernel tar, the random file) are read once before each run, so they are read from memory during the timing.
- **Checks.** Each run checks its result: the extracted tree has every file, directory, symlink and byte of the archive, the same names, types, modes, sizes and symlink targets as the local extraction, and `tar --compare` finds no difference in content, size or modification time; the build exits 0 and leaves as many files as on the local disk after a new mount; the metadata phases see 10,000 files and end empty; the 1 GiB file read back equals the source (`cmp`); `diff` lists exactly the 100 changed files, and the merges leave the expected state. All 195 checks of the run passed.
- **The machine was not otherwise idle**: it also ran other containers (a small Kubernetes cluster among them) and a desktop session; the load average was 2.7 (1-minute average; a short validation run of the script had ended a few seconds before) when the run started. No other benchmark ran at the same time.

## 1. Archive extraction

`tar xf linux-6.12.121.tar` into an empty directory or a new volume (the archive was decompressed beforehand and is read from the page cache, so no `xz` time is measured), then `sync` or `bloom flush`. The tree has 86,677 files, 5,765 directories and 62 symlinks, 1,489,800,755 bytes in all; the median file has 3,853 bytes and 82% of the files are under 16 KiB. On Bloom the run then unmounts, mounts again and walks the tree with `find`, checks it, and reads every file back with `tar --compare` (after the walk and one more listing pass, so the metadata is in the client's cache by then).

| step | local disk | Bloom, S3 | Bloom, `dir` |
|---|---|---|---|
| `tar xf` | 2.28 s (2.28-2.40) | 78.8 s (78.1-79.4) | 80.0 s (78.9-82.0) |
| then `sync` / `bloom flush` | 0.95 s (0.85-1.03) | 174 ms (156-194) | 111 ms (100-147) |
| **extraction, durable** | **3.31 s (3.12-3.35)** | **78.9 s (78.3-79.6)** | **80.1 s (79.0-82.1)** |
| then `bloom umount` | - | 188 ms (187-206) | 193 ms (193-204) |
| walk: `find -printf '%y %s'` over the tree (Bloom: fresh mount; local: warm caches) | 126 ms (125-127) | 32.5 s (32.2-34.4) | 33.6 s (33.5-34.3) |
| read every file back: `tar --compare` | 757 ms (744-772) | 462 s (432-481) | 92.6 s (92.3-92.8) |

- Extracting takes 24x the local time with S3 and 24x with `dir`, about 0.9 ms per entry. That the two stores are this close says the object store is not what limits it.
- No process was saturated during the extraction. CPU use with S3, sampled from `/proc` every 10 s during the same runs (outside `bench.sh`): the mount 80% of one core, `tar` 37%, PostgreSQL 34-41% (all its processes together), `bloom-server` 27-28%, RustFS 13%; the `dir` runs are similar, without RustFS. `tar` creates one file after another, so this points to the latency of each operation through the mount, the server and PostgreSQL, not to a throughput limit of one component.
- The flush after `tar` takes well under a second: write-behind had already sent almost everything while `tar` ran (a pack goes out when it is full, and after 2 s without writes).
- Reading the files back is the slowest part of this workload: 5.3 ms per file with S3, 1.1 ms with `dir`. `tar` reads one file after another. With S3, RustFS was the busiest process (63-64% of one core), then the mount (41-42%), the server (10-11%) and PostgreSQL (8-9%); with `dir`, the mount (about 59%) and the server (42%), which serves the objects itself.
- The walk and the read-back are cold on Bloom (fresh mount) but warm on the local disk (dentry and page cache, the tree was just written), so their ratios overstate the difference to a cold local disk. The extraction itself is comparable: both sides start from an empty directory.

## 2. Parallel build

The `client/` directory of this repository (Bloom's own client, 117 crates) is copied into the directory or volume, then `cargo build -j4 --offline` (debug profile) runs in it with `CARGO_TARGET_DIR` inside it too, then `sync` or `bloom flush`. Only the project and the build output are on Bloom: the dependency sources (`~/.cargo`) and the toolchain (`~/.rustup`) stay on the local disk in both cases. An untimed build on the local disk ran first, so the toolchain and the dependency sources are in the page cache for every timed build. The build writes 2,002 files (767,202,049 bytes) into `target/`.

| step | local disk | Bloom, S3 | Bloom, `dir` |
|---|---|---|---|
| `cargo build -j4 --offline` | 22.4 s (22.3-22.7) | 43.3 s (42.8-44.6) | 39.5 s (38.7-39.6) |
| then `sync` / `bloom flush` | 533 ms (505-537) | 20 ms (19-22) | 14 ms (14-15) |
| **build, durable** | **22.9 s (22.8-23.2)** | **43.3 s (42.8-44.7)** | **39.5 s (38.7-39.6)** |
| files in `target/` (Bloom: counted after a fresh mount) | 2,002 | 2,002 | 2,002 |

- The build takes 1.9x (S3) and 1.7x (`dir`) the local time. The ratio is far smaller than for the extraction: a build spends most of its time compiling, not in file-system calls.
- All 6 builds on Bloom succeeded, and each left as many files in `target/` as the local build. Each volume had one mount: the open defect in [LIMITS.md](LIMITS.md) (a second mount of the branch during a 4-job build) is not exercised here.

## 3. Metadata: 10,000 files in one directory

One process makes the system calls in a loop (a few lines of Perl), so the figures measure the file system, not process start-up: `open(O_CREAT)` + `close` of 10,000 new empty files, then `rename` of each, then `unlink` of each. Each phase is timed with the `sync` or `bloom flush` that follows it. Between create and rename, `find DIR -type f -printf '%s\n'` stats every file: on Bloom after a fresh mount (the client knows none of the files), locally from the warm dentry cache.

| phase | local disk | Bloom, S3 | Bloom, `dir` | Bloom, S3: time per operation |
|---|---|---|---|---|
| create | 71,429 ops/s (68,966-72,993) | 1,154 ops/s (1,096-1,156) | 1,177 ops/s (1,177-1,184) | 0.87 ms |
| `stat` (Bloom: fresh mount) | 714,286 ops/s (666,667-769,231) | 1,478 ops/s (1,458-1,531) | 1,644 ops/s (1,628-1,645) | 0.68 ms |
| rename | 84,034 ops/s (81,967-84,746) | 289 ops/s (277-299) | 305 ops/s (289-311) | 3.46 ms |
| delete | 104,167 ops/s (103,093-105,263) | 786 ops/s (752-787) | 776 ops/s (773-795) | 1.27 ms |

- These are the largest ratios of the suite. No file data is involved, so the object store plays no part: S3 and `dir` give the same figures within their ranges.
- The flush after each phase is short (Bloom, S3: create 29 ms (26-52), rename 6 ms (5-6), delete 19 ms (18-26)): almost nothing was still buffered when the loop ended, so the time is spent in the operations themselves.
- Rename is the slowest. [LIMITS.md](LIMITS.md) counts 6 round trips to the server for a rename today, against 3 for a create (roadmap item 5).

## 4. Throughput: one 1 GiB file

`dd if=random-1GiB.bin of=DIR/big.bin bs=1M` (random bytes, so nothing can be compressed or deduplicated; the source is in the page cache), then `sync` or `bloom flush`. Then, on Bloom, `bloom umount` and a new mount, and `dd if=DIR/big.bin of=/dev/null bs=1M`. On the local disk that read comes from the page cache (the file was just written); a second local read with `iflag=direct` (`O_DIRECT`, no page cache) shows what the virtual disk delivers. MB = 10^6 bytes.

| | local disk | Bloom, S3 | Bloom, `dir` |
|---|---|---|---|
| write + `sync` / `bloom flush` | 1.33 s (1.26-1.87) | 11.7 s (11.1-12.8) | 6.24 s (6.19-6.46) |
| of which `sync` / `bloom flush` | 0.89 s (0.81-1.42) | 8.79 s (8.34-10.03) | 3.48 s (3.40-3.78) |
| **write throughput, durable** | **808 MB/s (575-852)** | **92.1 MB/s (83.9-96.8)** | **172 MB/s (166-174)** |
| read (Bloom: fresh mount; local: page cache) | 7,206 MB/s (7,018-7,615) | 654 MB/s (565-667) | 798 MB/s (713-833) |
| read, local, `O_DIRECT` | 1,272 MB/s (1,247-1,283) | - | - |

- On Bloom most of the time is the flush: `dd` returns after 2.7 to 2.9 s with either store (0.44 s on the local disk), then `bloom flush` waits until what the mount still buffers is uploaded and committed. That takes longer with RustFS than with the `dir` store's own listener.
- The read on Bloom is cold for the client (fresh mount) but not for the object store, whose files were just written and are in the host's page cache. Compare it with the local `O_DIRECT` read rather than the page-cache read.
- Each run compared the file read back with the source (`cmp`): equal in every run.

## 5. Bloom operations

On the volume of workload 1, which holds the extracted tree (92,504 entries, never committed before), after the read-back: commit `main`, create branch `exp`, mount it and list its root, append a line to 100 files of `kernel/` on it and flush, commit it, `diff` it against `main`, merge it back (a fast-forward, since `main` did not change). Then a three-way merge: branch `b2` from `main`, change 100 other files on `b2` and one file of `Documentation/` on `main`, merge `b2` into `main`. For comparison, the same commit and branch on a new volume holding a single file. Each operation is one `bloom` command, timed from start to exit; 3 runs per store, each on its own volume.

| operation | Bloom, S3 | Bloom, `dir` |
|---|---|---|
| `commit main`, tree of 92,504 entries | 15 ms (15-16) | 16 ms (15-18) |
| `commit main`, volume of 1 file | 10 ms (9-10) | 9 ms |
| `branch main exp`, tree | 15 ms (13-19) | 16 ms (13-19) |
| `branch main exp`, volume of 1 file | 10 ms (9-10) | 9 ms (9-10) |
| `mount --branch exp` (returns when the mount is ready) | 10 ms (9-13) | 10 ms (9-11) |
| `ls -la` of the root and of the tree's top directory, fresh mount | 14 ms (14-16) | 18 ms (13-19) |
| append a line to 100 files on `exp`, then `bloom flush` | 565 ms (471-648) | 543 ms (455-550) |
| `commit exp` (100 changed files) | 10 ms (8-10) | 10 ms (9-10) |
| `diff main exp` (lists the 100 files) | 795 ms (736-802) | 752 ms (701-799) |
| `merge exp main`, fast-forward | 21 ms (18-22) | 22 ms (21-22) |
| `merge b2 main`, three-way: 100 files changed on `b2`, 1 on `main` | 136 ms (135-145) | 142 ms (136-144) |
| `delete-volume` of the tree's volume, with its branches and objects | 1.73 s (1.69-1.78) | 193 ms (190-201) |

- With S3, commit and branch take 15 ms each on the 92,504-entry tree and 10 ms each on a volume of one file; the `dir` figures are within 1 ms of these. A few milliseconds more for a tree of 92,504 entries; only these two sizes were measured.
- `delete-volume` drops the volume's schema, then deletes every object of the volume from the object store: 1.73 s with S3, 193 ms with `dir`.
- `diff` and the merges were measured with 100 changed files only; how they grow with the number of changes is not measured here.
- After the fast-forward, `diff main exp` reports 0 changes; the three-way merge reports 100 changed paths. Both checked in every run.

## Caveats and what is not measured

- **Network latency.** Everything ran on one host over loopback. Each namespace Batch, `CommitBlock` and read plan is a round trip from the mount to the server, and each server transaction makes round trips to PostgreSQL ([LIMITS.md](LIMITS.md), roadmap item 5, counts create 3, lookup 2-3, rename 6, commit_block 5 round trips today). The workloads that are slow here (extraction, metadata, reading many small files) are made of many such operations one after another, so every millisecond added to a round trip adds up over them. How much a network slows the build and the bulk transfers is not measured.
- **A real S3 service.** RustFS ran on the same machine, on the same disk, with no TLS. A cloud object store has a higher latency per request and its own throughput limits; neither is measured.
- **TLS.** gRPC ran in plaintext on loopback. A deployment uses TLS (`bloom-server init`); its cost is not measured.
- **Many clients.** One mount at a time, one writer. Several mounts of one volume, several volumes written at once, and the server's behaviour under many concurrent clients are not measured.
- **Large directories.** The largest single directory has 10,000 entries (workload 3); the largest tree has 92,504 entries. Directories of 100,000 entries or more, and volumes beyond about 100,000 files, are not measured here ([LIMITS.md](LIMITS.md) lists what was tested otherwise).
- **High availability.** One PostgreSQL primary, no replica, no failover.
- **Cold storage reads.** The page cache under PostgreSQL and the object store was warm in every read, and the page cache was never dropped. A read that has to go to a cold disk or a remote object store is slower than the "fresh mount" figures here.
- **Long-running effects.** Each run lasts minutes on a fresh volume. Object GC, repack, PostgreSQL vacuum on a volume with a long history, and fragmentation over weeks of use are not measured.
- **Variance.** 3 runs per figure, on a desktop that ran other software. The min-max ranges show the spread that was seen; small differences between the S3 and `dir` columns are within it unless the ranges do not overlap.
- **The second-mount defect.** [LIMITS.md](LIMITS.md) lists an open defect: a second mount of the same branch could not stat files written by a parallel build on the first mount. These runs use one mount per volume, so they neither reproduce nor exclude it.

## How to reproduce

```sh
(cd server && cargo build --release --locked) && (cd client && cargo build --release --locked -p bloom-fs --bin bloom)
(cd client && cargo fetch --locked)   # workload 2 builds --offline
scripts/bench.sh                       # both stores, 3 runs, every workload; or: --store s3|dir --runs N --workloads 1,3,4
```

Prerequisites: Linux with FUSE (`/dev/fuse` and `fusermount3`; no root), Docker, `curl`, `xz`, `perl`, GNU `tar`, the Rust toolchain of `client/rust-toolchain.toml`, about 25 GB free. `scripts/bench.sh --help` lists the options and knobs (ports, images, timeouts).

What it does: downloads `linux-6.12.121.tar.xz` once into its cache directory (`${TMPDIR:-/tmp}/bloom-bench/cache`, or `--dir`), checks its sha256 and decompresses it; writes a 1 GiB random file; runs the local baseline; then for each store starts PostgreSQL and RustFS in Docker (`bloom-bench-pg`, `bloom-bench-rustfs`, images pinned by digest, host network on 127.0.0.1) and `bloom-server`, runs the workloads, and stops what it started (also on Ctrl-C). It uses its own ports (38930-38932, 39900-39901, 45440) and refuses to start if one is taken or if a container of the same name exists.

Output, in `results-<UTC time>/`: `results.tsv` (one line per measurement or check: store, workload, run, metric, value, unit, note), `summary.txt` and `summary.tsv` (median, min, max, ratio to local), `failed-checks.tsv`, `versions.txt`, `bench.log`, and `logs/` (every step's output, the server's log, the mount log, the container logs).

Duration: the run reported here took 57 minutes. Reading the extracted tree back (`tar --compare`, every run) took 28 minutes of it, most of them with S3; `BENCH_VERIFY_CONTENT=first` reads back only the first run of each store.
