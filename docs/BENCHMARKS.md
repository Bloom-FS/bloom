# Benchmarks

What Bloom costs compared with the local disk, measured end to end through the FUSE mount: extracting an archive, a parallel build, metadata operations on 10,000 files, sequential throughput, reading back what was written (cold and warm, on both sides), and Bloom's own operations (commit, branch, diff, merge). Client, server, PostgreSQL and the object store run on **one machine**, so there is no network latency in these figures (see [Setup](#setup)). The figures come from two runs of [`scripts/bench.sh`](../scripts/bench.sh) on 2026-12-13 at commit `1f2bfda` (Bloom 1.0.0): workloads 1, 3 and 4 from a run with `--cold` (*run B*), workloads 2 and 5 from a run without it (*run A*); see [Method](#method).

## Summary

Median of 3 runs; the ranges are in the sections below. *Bloom / local*: how many times the local-disk time, or for a rate, how many times lower than on the local disk.

**Writing.** Every figure includes making the data durable: `bloom flush` on Bloom, `sync` on the local disk.

| workload | local disk | Bloom, S3 store | Bloom, `dir` store | Bloom / local (S3; `dir`) |
|---|---|---|---|---|
| [1](#1-archive-extraction). Extract the Linux 6.12.121 tree (86,677 files, 1.49 GB) | 3.45 s | 79.3 s | 77.3 s | 23x; 22x |
| [2](#2-parallel-build). Build `client/` with `cargo build -j4` (debug) | 22.9 s | 43.3 s | 39.5 s | 1.9x; 1.7x |
| [3](#3-metadata-10000-files-in-one-directory). Create 10,000 empty files in one directory | 70,922 ops/s | 1,159 ops/s | 1,179 ops/s | 61x; 60x |
| 3. Rename them | 69,444 ops/s | 308 ops/s | 315 ops/s | 226x; 220x |
| 3. Delete them | 97,087 ops/s | 781 ops/s | 820 ops/s | 124x; 118x |
| [4](#4-throughput-one-1-gib-file). Write a 1 GiB file | 779 MB/s | 96.1 MB/s | 202 MB/s | 8.1x; 3.9x |

**Reading, cold against cold** (the fair comparison for data that is not in memory). Before each read, every cache under it is emptied on both sides: the kernel's page cache, dentries and inodes are dropped, and on Bloom the mount is unmounted and `bloom-server`, PostgreSQL and RustFS are restarted first (see [Method](#method)).

| read | local disk | Bloom, S3 store | Bloom, `dir` store | Bloom / local (S3; `dir`) |
|---|---|---|---|---|
| 1. Walk the extracted tree with `find` | 244 ms | 34.0 s | 34.5 s | 139x; 142x |
| 1. Read every file of the tree back (`tar --compare`) | 13.8 s | 139 s | 135 s | 10x; 9.7x |
| 3. `stat` the 10,000 files | 322,581 ops/s | 1,594 ops/s | 1,672 ops/s | 202x; 193x |
| 4. Read the 1 GiB file | 1,683 MB/s | 590 MB/s | 700 MB/s | 2.9x; 2.4x |

**Reading, warm against warm** (data just read). The same read repeated at once, on the same mount or the same directory.

| read | local disk | Bloom, S3 store | Bloom, `dir` store | Bloom / local (S3; `dir`) |
|---|---|---|---|---|
| 1. Walk the extracted tree with `find` | 118 ms | 33.8 s | 33.2 s | 287x; 281x |
| 1. Read every file of the tree back (`tar --compare`) | 714 ms | 74.2 s | 72.2 s | 104x; 101x |
| 3. `stat` the 10,000 files | 714,286 ops/s | 1,642 ops/s | 1,711 ops/s | 435x; 417x |
| 4. Read the 1 GiB file | 7,670 MB/s | 6,972 MB/s | 7,111 MB/s | 1.1x; 1.1x |

**Bloom operations.** [5](#5-bloom-operations). Commit, then branch, the volume holding the extracted tree: 15 ms and 15 ms with S3, 16 ms and 16 ms with `dir`.

**In short.** Writing, the build takes under twice its local-disk time (1.9x with S3, 1.7x with `dir`), but work made of many small file-system operations, one after another, costs much more: extracting the kernel tree takes 23x its local time, and creating, renaming and deleting files runs at 1,159 ops/s, 308 ops/s and 781 ops/s with S3, against 70,922 ops/s, 69,444 ops/s and 97,087 ops/s on the local disk. Reading cold, one large file comes back at 590 MB/s with S3 against 1,683 MB/s locally (2.9x), but the many small files of the tree take 10x the local time to read back, and walking or `stat`-ing them 139x and 202x. Reading warm, the large file comes from the page cache on both sides (1.1x); the small files do not: Bloom's warm read-back is about twice as fast as its cold one but still takes 104x the local time, and a warm walk 287x. Commit and branch take 9 to 16 ms (medians) on both volumes measured (one file, and the 92,504 entries of the tree), and a three-way merge of 100 changed files 136 ms. S3 and `dir` give the same figures where no file data moves (extraction, metadata, walks, Bloom operations) and for reading the many small files of the tree back; they differ for the bulk transfers of the 1 GiB file, written and read. All of this is on one host over loopback; the effect of network latency is not measured ([Caveats](#caveats-and-what-is-not-measured)).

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

- **Two runs.** *Run A* ran every workload without `--cold` (`scripts/bench.sh`); *run B* ran workloads 1, 3 and 4 with `--cold` (`scripts/bench.sh --cold --workloads 1,3,4`), on the same machine with the same binaries and images, about 40 minutes after run A ended. Workloads 2 and 5 are reported from run A; workloads 1, 3 and 4 from run B, which measures everything run A measured for them plus the cold and warm reads. In each run every workload runs 3 times on the local disk, 3 times on Bloom with S3 and 3 times on Bloom with `dir`, each time on a fresh local directory or a fresh volume (deleted after the run). The tables give the **median** and, in parentheses, the **min-max** of the 3 runs. Order: all local runs, then all S3 runs, then all `dir` runs; each store gets a new PostgreSQL container (and a new RustFS container), started empty.
- **Timing.** Wall clock (`date +%s.%N`) around the command. A Bloom timing that writes **includes `bloom flush`**, which returns when everything the mount buffers is stored on the server (packs uploaded to the object store, metadata committed in PostgreSQL); a local timing that writes includes `sync`. So both sides measure durable data. Which steps a figure includes is stated in its table.
- **Durability on the local disk** means the data reached the WSL2 virtual disk; whether the Windows host had flushed its own cache is not known. PostgreSQL in the container runs with `fsync` and `synchronous_commit` on; how RustFS syncs its writes was not examined.
- **Reads are measured in three states.**
  - *Cold* (`--cold`, metrics `*_cold`). Before every cold read, on Bloom: `bloom flush`, `bloom umount`; `bloom-server` stopped; the PostgreSQL container restarted, and for the S3 store the RustFS container (`docker restart`); the script waits until PostgreSQL answers a query and RustFS lists the bucket, starts `bloom-server` again and checks that it lists the volume. Then, on both sides, `sync; echo 3 | sudo -n tee /proc/sys/vm/drop_caches >/dev/null`, which empties the kernel's page cache, dentries and inodes for the whole machine. Then Bloom mounts again, and the read is timed. The local disk gets only the `sync` and the drop. A cold Bloom read thus starts with an empty client (kernel caches of the mount, the mount's own read cache), a server with no in-process state, PostgreSQL with empty shared buffers, a freshly started RustFS, and none of their files in the page cache.
  - *Warm* (metrics `*_warm`). The read repeated right after a first one, on the same mount or the same local directory, on both sides.
  - *Fresh mount* (Bloom only). The first read after `bloom umount` and a new mount: the client's caches are empty, but `bloom-server`, PostgreSQL, the object store and the page cache under them are warm, because the data was written a moment earlier. This is the state run A reported against a warm local disk; that mixed comparison is not used any more. The fresh-mount figures stay in the sections, without a ratio, as a state between cold and warm.
- **Why `bloom-server` is restarted in the cold step.** In a test before run B, after a PostgreSQL restart a running `bloom-server` kept serving volume operations (mount, read, write, flush, commit), but its catalog calls (`bloom volumes`, `bloom ... quota`, `delete-volume`) failed with `Unavailable: ... connection closed` for the 2 minutes the test waited: the server kept one PostgreSQL session for its catalog for its whole life and never opened another. That defect is fixed since these runs: the catalog opens a new session when it finds its session closed (checked by restarting PostgreSQL under a running server: listing, quota, mount, commit and `delete-volume` work at once). The cold step still restarts `bloom-server`, so a cold read also starts with no state in the server process, and checks that the new server lists the volume.
- **Inputs** (the kernel tar, the random file) are read once before each run, so they are read from memory during the timing, also in run B.
- **Checks.** Each run checks its result: the extracted tree has every file, directory, symlink and byte of the archive, the same names, types, modes, sizes and symlink targets as the local extraction, and `tar --compare` finds no difference in content, size or modification time (after the fresh mount, warm and cold); every walk and `stat` pass sees every entry; each cold step succeeded; the build exits 0 and leaves as many files as on the local disk after a new mount; the metadata phases end empty; the 1 GiB file read back equals the source (`cmp`); `diff` lists exactly the 100 changed files, and the merges leave the expected state. All 195 checks of run A and all 222 checks of run B passed.
- **The machine was not otherwise idle**: it also ran other containers (a small Kubernetes cluster among them) and a desktop session, during both runs; the 1-minute load average was 2.7 when run A started (a short validation run had ended a few seconds before) and 0.8 when run B started. No other benchmark ran at the same time.

## 1. Archive extraction

`tar xf linux-6.12.121.tar` into an empty directory or a new volume (the archive was decompressed beforehand and is read from the page cache, so no `xz` time is measured), then `sync` or `bloom flush`. The tree has 86,677 files, 5,765 directories and 62 symlinks, 1,489,800,755 bytes in all; the median file has 3,853 bytes and 82% of the files are under 16 KiB. Then each run reads the tree in the three states: on Bloom it unmounts and mounts again, walks the tree with `find` twice (fresh mount, then warm), checks it against the archive and the local extraction (one more listing pass), reads every file back with `tar --compare` twice (fresh mount, then warm), then once cold for the walk and once cold for the read-back, each after its own cold step. The local disk does the same without the unmount and mount (its first passes are already warm).

| step | local disk | Bloom, S3 | Bloom, `dir` |
|---|---|---|---|
| `tar xf` | 2.31 s (2.27-2.65) | 79.2 s (77.7-81.3) | 77.2 s (77.0-79.6) |
| then `sync` / `bloom flush` | 0.80 s (0.79-1.45) | 164 ms (157-166) | 107 ms (99-113) |
| **extraction, durable** | **3.45 s (3.06-3.77)** | **79.3 s (77.9-81.4)** | **77.3 s (77.2-79.7)** |
| then `bloom umount` | - | 184 ms (182-205) | 178 ms (176-207) |
| walk (`find -printf '%y %s'`): **cold** | **244 ms (236-985)** | **34.0 s (31.8-34.5)** | **34.5 s (32.6-36.4)** |
| walk: **warm** | **118 ms (117-118)** | **33.8 s (32.8-34.7)** | **33.2 s (32.0-33.3)** |
| walk: fresh mount (local: first pass, warm) | 127 ms (123-128) | 33.2 s (31.4-36.6) | 33.0 s (32.8-34.2) |
| read every file back (`tar --compare`): **cold** | **13.8 s (13.8-16.2)** | **139 s (133-146)** | **135 s (128-144)** |
| read back: **warm** | **714 ms (710-715)** | **74.2 s (69.4-76.0)** | **72.2 s (70.0-75.4)** |
| read back: fresh mount, after the walks (local: first pass, warm) | 724 ms (709-733) | 503 s (490-503) | 94.1 s (87.7-94.4) |

- Extracting takes 23x the local time with S3 and 22x with `dir`, about 0.9 ms per entry. That the two stores are this close says the object store is not what limits it.
- No process was saturated during the extraction. CPU use with S3 in run A, sampled from `/proc` every 10 s (outside `bench.sh`): the mount 80% of one core, `tar` 37%, PostgreSQL 34-41% (all its processes together), `bloom-server` 27-28%, RustFS 13%; the `dir` runs are similar, without RustFS. `tar` creates one file after another, so this points to the latency of each operation through the mount, the server and PostgreSQL, not to a throughput limit of one component.
- The flush after `tar` takes well under a second: write-behind had already sent almost everything while `tar` ran (a pack goes out when it is full, and after 2 s without writes).
- **Cold**, reading every file back takes 13.8 s on the local disk, 139 s with S3 and 135 s with `dir`: 0.2 ms, 1.6 ms and 1.6 ms per file. `tar` reads one file after another.
- **Warm**, the local read-back comes from the page cache (714 ms); on Bloom it takes 74.2 s (S3) and 72.2 s (`dir`), about half the cold time, still 0.9 ms per file.
- The walk takes about the same time on Bloom in all three states (31 to 37 s): the warm pass gains nothing. The default mount lets the kernel keep names and attributes for 1 s (`BLOOM_ATTR_TTL_MS`; `--work` keeps them for an hour, not measured here), and a pass over 92,504 entries takes much longer than that. Locally the cold walk takes 244 ms against 118 ms warm: the directories and inodes of the tree are read back in well under a second, from a virtual disk that the Windows host may also cache (see [Caveats](#caveats-and-what-is-not-measured)).
- An anomaly: with S3, the read-back on a fresh mount, right after the walks (503 s), is much slower than the cold one (139 s), although less is cached in the cold state; with `dir` the order is the expected one (fresh mount 94.1 s, cold 135 s). A separate test outside these runs (same images and settings, one S3 volume holding the tree, one measurement each; its scripts and output are kept with run B's raw results) isolated it: `tar --compare` on a fresh mount took 133 s, 133 s and, later, 131 s; after a single `find` over the tree on the same mount it took 502 s, and RustFS used 70% of one core instead of 2 to 3%, PostgreSQL 5% instead of about 26% (one `docker stats` sample a minute into each read). So the slowdown follows a walk of the tree on the same mount, and moves the load from PostgreSQL to RustFS; with `dir` no such slowdown shows. Its cause in the client is not investigated yet ([issue #7](https://github.com/Bloom-FS/bloom/issues/7)). The cold rows are not affected: each cold read-back runs on a new mount that has not walked the tree. The warm read-back follows the walks on the same mount, but as a second pass over files just read. The earlier version of this page compared that slow fresh-mount figure with the warm local read-back.

## 2. Parallel build

Run A. The `client/` directory of this repository (Bloom's own client, 117 crates) is copied into the directory or volume, then `cargo build -j4 --offline` (debug profile) runs in it with `CARGO_TARGET_DIR` inside it too, then `sync` or `bloom flush`. Only the project and the build output are on Bloom: the dependency sources (`~/.cargo`) and the toolchain (`~/.rustup`) stay on the local disk in both cases. An untimed build on the local disk ran first, so the toolchain and the dependency sources are in the page cache for every timed build. The build writes 2,002 files (767,202,049 bytes) into `target/`.

| step | local disk | Bloom, S3 | Bloom, `dir` |
|---|---|---|---|
| `cargo build -j4 --offline` | 22.4 s (22.3-22.7) | 43.3 s (42.8-44.6) | 39.5 s (38.7-39.6) |
| then `sync` / `bloom flush` | 533 ms (505-537) | 20 ms (19-22) | 14 ms (14-15) |
| **build, durable** | **22.9 s (22.8-23.2)** | **43.3 s (42.8-44.7)** | **39.5 s (38.7-39.6)** |
| files in `target/` (Bloom: counted after a fresh mount) | 2,002 | 2,002 | 2,002 |

- The build takes 1.9x (S3) and 1.7x (`dir`) the local time. The ratio is far smaller than for the extraction: a build spends most of its time compiling, not in file-system calls.
- All 6 builds on Bloom succeeded, and each left as many files in `target/` as the local build. Each volume had one mount: the open defect in [LIMITS.md](LIMITS.md) (a second mount of the branch during a 4-job build) is not exercised here.

## 3. Metadata: 10,000 files in one directory

One process makes the system calls in a loop (a few lines of Perl), so the figures measure the file system, not process start-up: `open(O_CREAT)` + `close` of 10,000 new empty files, then `rename` of each, then `unlink` of each. Each phase is timed with the `sync` or `bloom flush` that follows it. Between create and rename, `find DIR -type f -printf '%s\n'` stats every file in the three states: on Bloom after a fresh mount, again at once (warm), then after a cold step (cold); locally twice from the dentry cache (warm), then after the drop (cold).

| phase | local disk | Bloom, S3 | Bloom, `dir` | Bloom, S3: time per operation |
|---|---|---|---|---|
| create | 70,922 ops/s (67,114-71,942) | 1,159 ops/s (1,154-1,186) | 1,179 ops/s (1,160-1,211) | 0.86 ms |
| `stat`: **cold** | **322,581 ops/s (312,500-333,333)** | **1,594 ops/s (1,472-1,616)** | **1,672 ops/s (1,626-1,709)** | 0.63 ms |
| `stat`: **warm** | **714,286 ops/s (714,286-769,231)** | **1,642 ops/s (1,578-1,648)** | **1,711 ops/s (1,600-1,713)** | 0.61 ms |
| `stat`: fresh mount (local: first pass, warm) | 714,286 ops/s (714,286-769,231) | 1,512 ops/s (1,437-1,618) | 1,682 ops/s (1,530-1,694) | 0.66 ms |
| rename | 69,444 ops/s (57,804-70,922) | 308 ops/s (274-310) | 315 ops/s (301-325) | 3.25 ms |
| delete | 97,087 ops/s (88,496-99,010) | 781 ops/s (685-797) | 820 ops/s (756-821) | 1.28 ms |

- Create, rename and delete cost 61x to 226x the local time with S3. No file data is involved, so the object store plays no part: S3 and `dir` give the same figures within their ranges. The flush after each phase is short (Bloom, S3: create 17 ms (16-28), rename 6 ms, delete 17 ms (17-18)): almost nothing was still buffered when the loop ended, so the time is spent in the operations themselves. Rename is the slowest; [LIMITS.md](LIMITS.md) counts 6 round trips to the server for a rename today, against 3 for a create (roadmap item 5).
- **Cold**, `stat` runs at 322,581 ops/s locally and 1,594 ops/s on Bloom with S3: 202x slower.
- **Warm**, the local `stat`s come from the dentry cache (714,286 ops/s); on Bloom the second pass is barely faster than the cold one (1,642 ops/s against 1,594 ops/s with S3), for the same reason as the walk of workload 1: it takes 6.09 s, much longer than the 1 s the kernel keeps an attribute.

## 4. Throughput: one 1 GiB file

`dd if=random-1GiB.bin of=DIR/big.bin bs=1M` (random bytes, so nothing can be compressed or deduplicated; the source is in the page cache), then `sync` or `bloom flush`. Then `dd if=DIR/big.bin of=/dev/null bs=1M` in the three states: on Bloom after `bloom umount` and a new mount, again at once (warm), then after a cold step (cold); locally from the page cache twice (the file was just written), then with `iflag=direct` (`O_DIRECT`, no page cache) for reference, then after the drop (cold). MB = 10^6 bytes.

| | local disk | Bloom, S3 | Bloom, `dir` |
|---|---|---|---|
| write + `sync` / `bloom flush` | 1.38 s (1.09-1.92) | 11.2 s (10.9-11.7) | 5.31 s (5.05-5.60) |
| of which `sync` / `bloom flush` | 0.96 s (0.66-1.47) | 8.53 s (8.22-8.69) | 2.55 s (2.50-2.92) |
| **write throughput, durable** | **779 MB/s (559-989)** | **96.1 MB/s (91.9-98.9)** | **202 MB/s (192-213)** |
| read: **cold** | **1,683 MB/s (1,617-1,683)** | **590 MB/s (585-625)** | **700 MB/s (698-766)** |
| read: **warm** | **7,670 MB/s (7,255-8,013)** | **6,972 MB/s (5,238-7,838)** | **7,111 MB/s (5,965-8,324)** |
| read: fresh mount (local: first read, page cache) | 8,874 MB/s (8,134-9,023) | 666 MB/s (616-675) | 805 MB/s (780-821) |
| read, local, `O_DIRECT` | 1,298 MB/s (1,236-1,298) | - | - |

- On Bloom much of the write time is the flush (8.53 s (8.22-8.69) of 11.2 s with S3, 2.55 s (2.50-2.92) of 5.31 s with `dir`): `dd` returns after a few seconds, then `bloom flush` waits until what the mount still buffers is uploaded and committed. That takes longer with RustFS than with the `dir` store's own listener.
- **Cold**, the file is read at 1,683 MB/s locally (faster than the local `O_DIRECT` read, 1,298 MB/s) and at 590 MB/s with S3 (700 MB/s with `dir`): 2.9x slower.
- **Warm**, both sides read at the speed of memory: the second read on the same mount is served from the kernel's page cache, so Bloom (6,972 MB/s) is close to the local disk (7,670 MB/s).
- Each run compared the file read back with the source (`cmp`): equal in every run.

## 5. Bloom operations

Run A. On the volume of workload 1, which holds the extracted tree (92,504 entries, never committed before), after its fresh-mount read-back: commit `main`, create branch `exp`, mount it and list its root, append a line to 100 files of `kernel/` on it and flush, commit it, `diff` it against `main`, merge it back (a fast-forward, since `main` did not change). Then a three-way merge: branch `b2` from `main`, change 100 other files on `b2` and one file of `Documentation/` on `main`, merge `b2` into `main`. For comparison, the same commit and branch on a new volume holding a single file. Each operation is one `bloom` command, timed from start to exit; 3 runs per store, each on its own volume.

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
- **"Cold" under WSL2.** The ext4 disk of these runs is a virtual disk, a file on the Windows host, and Windows may keep parts of that file in its own memory. "Cold" here means that the Linux caches are empty (page cache, dentries, inodes) and that PostgreSQL and RustFS were restarted with empty buffers; some reads, on both sides, may still have been served from the Windows host's memory rather than from the SSD. A cold read on bare metal, or from a remote object store, can be slower than the cold figures here.
- **How cold.** Bloom's cold state is the coldest there is: a server, a database and an object store that have just been restarted. A long-running deployment reading data it has not touched for a while sits somewhere between the cold and the fresh-mount figures.
- **Long-running effects.** Each run lasts minutes on a fresh volume. Object GC, repack, PostgreSQL vacuum on a volume with a long history, and fragmentation over weeks of use are not measured.
- **Variance.** 3 runs per figure, on a desktop that ran other software. The min-max ranges show the spread that was seen; small differences between the S3 and `dir` columns are within it unless the ranges do not overlap.
- **The second-mount defect.** [LIMITS.md](LIMITS.md) lists an open defect: a second mount of the same branch could not stat files written by a parallel build on the first mount. These runs use one mount per volume, so they neither reproduce nor exclude it.

## How to reproduce

```sh
(cd server && cargo build --release --locked) && (cd client && cargo build --release --locked -p bloom-fs --bin bloom)
(cd client && cargo fetch --locked)   # workload 2 builds --offline
scripts/bench.sh                       # run A: both stores, 3 runs, every workload; or: --store s3|dir --runs N --workloads 1,3,4
scripts/bench.sh --cold --workloads 1,3,4   # run B: adds the cold reads
```

Prerequisites: Linux with FUSE (`/dev/fuse` and `fusermount3`; no root), Docker, `curl`, `xz`, `perl`, GNU `tar`, the Rust toolchain of `client/rust-toolchain.toml`, about 25 GB free. `--cold` also needs exactly `echo 3 | sudo -n tee /proc/sys/vm/drop_caches` to work without a password, for example with the sudoers rule `USER ALL=(root) NOPASSWD: /usr/bin/tee /proc/sys/vm/drop_caches`; without it, `--cold` stops before starting anything. `scripts/bench.sh --help` lists the options and knobs (ports, images, timeouts).

What it does: downloads `linux-6.12.121.tar.xz` once into its cache directory (`${TMPDIR:-/tmp}/bloom-bench/cache`, or `--dir`), checks its sha256 and decompresses it; writes a 1 GiB random file; runs the local baseline; then for each store starts PostgreSQL and RustFS in Docker (`bloom-bench-pg`, `bloom-bench-rustfs`, images pinned by digest, host network on 127.0.0.1) and `bloom-server`, runs the workloads (with `--cold`, restarting the server and the containers before every cold read), and stops what it started (also on Ctrl-C). It uses its own ports (38930-38932, 39900-39901, 45440) and refuses to start if one is taken or if a container of the same name exists.

Output, in `results-<UTC time>/`: `results.tsv` (one line per measurement or check: store, workload, run, metric, value, unit, note), `summary.txt` and `summary.tsv` (median, min, max, ratio to local), `failed-checks.tsv`, `versions.txt`, `bench.log`, and `logs/` (every step's output, the server's log, the mount log, the container logs).

Duration: run A took 57 minutes, 28 of them reading the extracted tree back (`tar --compare`, every run, mostly with S3); `BENCH_VERIFY_CONTENT=first` reads back only the first run of each store. Run B took 83 minutes, most of it reading the tree back three times per run with S3 and `dir`.
