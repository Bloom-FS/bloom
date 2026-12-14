# Operations

## Build
```sh
# server, tests, operator bins (Rust 1.100.1, pinned by the rust-toolchain.toml of each workspace)
cd server && cargo build --release --locked            # -> server/target/release/bloom-server (also the token minter: bloom-server token)
# gRPC oracles (the acceptance suite)
cd tests/oracles && cargo build --release --locked
# client (FUSE mount + CLI)
cd client && cargo build --release --locked -p bloom-fs --bin bloom          # dynamic glibc build
```
Building needs `protoc` on the PATH (the gRPC code is generated from `proto/bloom_fs.proto`). Static client: see "Static client" below.
`cargo` needs the crates.io registry once; afterwards `cargo test --locked --offline` works. To keep a source copy for air-gapped builds: `cd server && cargo vendor ../vendor-server` (and the same in `client/`, `tests/oracles/`), then add the `[source]` replacement cargo prints to `.cargo/config.toml`. Vendor directories are not committed.

## Production setup
```sh
bloom-server init /etc/bloom --san files.example.com --dsn "host=db.internal dbname=bloom user=bloom password=..."
bloom-server --config /etc/bloom/bloom.toml
```
`init` (`bloom-server init --help`) writes into the directory, refusing to overwrite anything without `--force` (private files mode 0600):

| file | what it is |
|---|---|
| `ca.pem`, `ca.key` | a small certificate authority (10 years). Clients need `ca.pem`; keep `ca.key` to issue more certificates |
| `tls.crt`, `tls.key` | the server certificate (5 years) for `bloom-server` (the name clients verify), `localhost`, `127.0.0.1`, the host name and every `--san` |
| `signing.pk8`, `keys` | the Ed25519 token signing key and its public key line (`BLOOMD_TOKEN_PUBKEYS_FILE`) |
| `admin.token` | an operator token: every volume, read-write, admin right; expires after `--ttl` (30 days by default) |
| `bloom.toml` | the configuration: TLS, signed tokens only, PostgreSQL, a local object store in `objects/` |

**Config file.** `bloom-server --config FILE` (or `BLOOM_SERVER_CONFIG=FILE`) reads a TOML file that fills in every variable the environment does not set: the environment always wins. Relative paths are relative to the file; an unknown key is an error that names it. Sections: `[server]` (listen, metrics_listen, default_volume), `[database]` (dsn), `[tls]` (cert, key, plaintext), `[auth]` (static_token, token_file, public_keys), `[object_store]`, `[volumes]` (block_prefixes, default_quota_bytes), `[features]` (tags, branch_gc, xattr), and `[env]` for any other variable of the table below, by its name. An S3 object store:
```toml
[object_store]
kind = "s3"
endpoint = "https://s3.example.net"
bucket = "bloom"
region = "us-east-1"
access_key_id = "..."
secret_access_key = "..."
path_style = true            # false = virtual-host style
signature_version = 4        # 2 or 4
# public_endpoint = "..."    # when clients reach the store at another address than the server
```
**Docker.** The `Dockerfile` at the root builds an image with `bloom-server` (`docker build -t bloom-server .`); mount the directory written by `init` and run it with `--config`. `compose.yaml` is a local demo (PostgreSQL, an S3 store, the server; plaintext and a shared demo token, ports on 127.0.0.1 only), not a production setup.

### Access tokens
Mint one token per user or machine with the signing key, on the host that keeps it, and give them the token file and `ca.pem`. `bloom-server token` works offline: the server need not run, and the key never leaves the host (`bloom-server token --help`).
```sh
bloom-server token mint --key /etc/bloom/signing.pk8 --kid k1 --sub alice --volume team-a,team-b --ttl 30d > alice.token
# on alice's machine
export BLOOM_URL=https://files.example.com:8443 BLOOM_CA=/path/to/ca.pem BLOOM_TOKEN_FILE=/path/to/alice.token
bloom team-a mount ~/team-a
```
- `--sub` names the holder (1 to 48 of `A-Z a-z 0-9 . _ -`). `--volume` lists the volumes the token may use, and create; `'*'` means every volume.
- `--mode ro` makes a read-only token. `--admin` adds the administration right (quota set, delete-volume) for the listed volumes, on an `rw` token only.
- `--ttl` is the lifetime: 24h by default, units `s|m|h|d`.
- `bloom-server token show TOKEN|FILE --pubkeys /etc/bloom/keys` prints what a token allows and until when, and whether the server accepts it, or why not.

A token cannot be revoked on its own: keep lifetimes short. Replacing the signing key revokes every token it signed, `admin.token` included (mint a new one with `--volume '*' --admin`). The server re-reads `keys` on SIGHUP, and a file it cannot read leaves the previous keys in place:
```sh
bloom-server token keygen --kid k2 --out /etc/bloom/signing-k2.pk8 --pub /etc/bloom/k2.line
cat /etc/bloom/k2.line >> /etc/bloom/keys && kill -HUP "$(pidof bloom-server)"   # k1 and k2 tokens are accepted
# mint the new tokens with --key /etc/bloom/signing-k2.pk8 --kid k2, then delete the k1 line from keys
kill -HUP "$(pidof bloom-server)"                                                 # k1 tokens are refused
```

## Run locally: no root
```sh
export BLOOMD_PG_HOME=$HOME/bloom-pg-home                      # everything lives here (PG binaries, data dir, objects, pids, token, logs)
scripts/bloom-pg.sh start                                   # installs PostgreSQL 18.4 on first use (`mise`, or BLOOMD_PG_TARBALL=<postgres-*-linux-x86_64.tar.gz>), starts it and the server
eval "$(scripts/bloom-pg.sh env)"                           # the bloom CLI now talks to this server
mkdir -p ~/bloom-demo && bloom demo mount ~/bloom-demo
scripts/bloom-pg.sh status                                  # pids, ports, data size, number of volumes
scripts/bloom-pg.sh stop
```
`start` sets up a ready-to-mount server unless you set the variables yourself: a local object store in `$BLOOMD_PG_HOME/objects` (`BLOOMD_CHUNK_STORE=dir`, served on `127.0.0.1:38720`), every volume a block volume (`BLOOMD_BLOCK_VOLUMES='*'`), tags, branch deletion and extended attributes on. Other defaults (loopback only): PostgreSQL `127.0.0.1:45432`, gRPC `http://127.0.0.1:38711` (plaintext), metrics `127.0.0.1:39711`; override with `BLOOMD_PG_PORT`, `BLOOMD_PORT`, `BLOOMD_METRICS_PORT`, `BLOOMD_OBJECTS_PORT`. The static token is `$BLOOMD_PG_HOME/run/token`.

Smoke test (about a minute): `scripts/smoke.sh` runs the server, `bloom-fs-semantics` and a branch/commit/merge round trip through `bloom`.

## Server configuration (environment)
| variable | default | meaning |
|---|---|---|
| `LISTEN` / `METRICS_LISTEN` | `0.0.0.0:8443` / `0.0.0.0:9090` | gRPC and Prometheus listeners (`bloom-pg.sh` binds 127.0.0.1) |
| `BLOOMD_METRICS_LABELS` / `BLOOMD_METRICS_LABEL_SALT` | `hash` / built-in key | `hash`: metrics show a volume as `v-<12 hex>`, a keyed hash of its id, stable across restarts and servers that share the salt; `volume`: real ids. Set a secret salt, the same on every replica (see [METRICS.md](METRICS.md)) |
| `BLOOMD_PLAINTEXT=1` / `TLS_CERT`, `TLS_KEY` | TLS on, `/etc/bloom-fs/tls.{crt,key}` | plaintext on a loopback address (dev), or PEM files; `BLOOMD_PLAINTEXT=any` also allows a non-loopback address (a container whose port is published on loopback, or behind a TLS-terminating proxy) |
| `TOKEN_FILE`, `BLOOMD_STATIC_TOKEN` | `/etc/bloom-fs/token`, `on` | static bearer token; `off` = only signed tokens |
| `BLOOMD_TOKEN_PUBKEYS_FILE` | unset | signed tokens (`bloom2.`): Ed25519 public keys (kid -> key), see [Access tokens](#access-tokens) (`--admin` adds the administration right) |
| `BLOOMD_PG_DSN` | `host=127.0.0.1 port=5432 user=postgres dbname=postgres` | the database of this server process (one database per server) |
| `BLOOMD_PG_MAX_CONNS` / `BLOOMD_PG_CONNS_PER_VOLUME` / `BLOOMD_PG_IDLE_S` | 60 / 16 / 20 | PostgreSQL connections of the whole process, the catalog's session included (at least 3). Every volume shares one connection pool, and one of its connections is held back for inode-number reservations that start while a transaction is open; transactions of ONE volume in flight at once; seconds before an idle connection is closed |
| `BLOOMD_PG_STMT_CACHE` | 256 | prepared statements kept per connection, the least recently used one closed first (a volume uses about 75 to 160; PostgreSQL holds some 25 to 50 KB per prepared statement) |
| `BLOOMD_PG_MAX_TRIES` | 50 | transaction attempts on 40001 / 40P01 |
| `BLOOMD_PG_FOLD_MS` | 250 | how often `bloom_fold()` adds the append-only statistics and index delta rows into their totals (docs/DATA-MODEL.md) |
| `BLOOMD_PG_BORN_GENERATION` | binary's (2) | model generation (the volume's record-format version, docs/DATA-MODEL.md) of NEW volumes (2 = pointer rows + sum index) |
| `BLOOMD_PG_STATS_TTL_MS` | 20 | cache of quota/statistics reads |
| `BLOOM_FS_VOLUME` | `vol-1` | volume provisioned at start |
| `BLOOMD_VOLUME_QUOTA_BYTES` | 0 -> catalog default 2 GiB per new volume | quota of NEW volumes; change one with `bloom ... <volume> quota set 10G` (admin token) |
| `BLOOMD_QUOTA_RESERVE_BYTES` | 8 MiB | headroom the usage check keeps (capped at 1/8 of the limit) |
| `BLOOMD_QUOTA_RECLAIM_GRACE_S` / `BLOOMD_ORPHAN_TTL_S` / `BLOOMD_ORPHAN_MAX_BYTES` | 10 / 600 / 8 GiB | orphans (unlinked, maybe open) count against the quota until reaped; reclaim-on-demand after the grace |
| `BLOOMD_XATTR`, `BLOOMD_TAGS`, `BLOOMD_BRANCH_GC` (+ `BLOOMD_BRANCH_GRACE_S`) | off | extended attributes, tags (create/delete), branch soft delete (7 days grace) |
| `BLOOMD_LOCK_LEASE_S` | 20 | lock lease TTL |
| `BLOOMD_BLOCK_VOLUMES` | empty | comma list of volume-name prefixes that are block volumes (inline data refused, errno 95) |
| `BLOOMD_CHUNK_STORE` | off | `mem` (tests), `dir` (`BLOOMD_CHUNK_DIR`), `s3` (`BLOOMD_CHUNK_BUCKET`, `_ENDPOINT`, `_PUBLIC_ENDPOINT`, `_REGION`, `_PATH_STYLE`, `_SIGV`, `_ACCESS_KEY_ID`, `_SECRET_ACCESS_KEY`, `_PREFIX`, `_URL_TTL_S`) |
| `BLOOMD_CHUNK_PUBLIC_URL`, `BLOOMD_CHUNK_STANDIN_LISTEN` | required for mem/dir | URL clients use to reach the stand-in listener, and where it listens; `BLOOMD_CHUNK_STANDIN_DELAY_MS` adds latency to every request (to imitate a remote object store) |
| `BLOOMD_GC_SCHEDULER=1`, `BLOOMD_GC_APPLY`, `BLOOMD_GC_INTERVAL_S` (600), `BLOOMD_GC_LEASE_S`, `BLOOMD_GC_GRACE_S`, `BLOOMD_GC_MAX`, `BLOOMD_GC_ONLY` ... | off | object GC (dry run unless APPLY) |
| `BLOOMD_REPACK=1`, `BLOOMD_REPACK_APPLY`, `BLOOMD_REPACK_DEAD_PCT`, `BLOOMD_REPACK_MIN_AGE_S`, `BLOOMD_REPACK_SMALL_BYTES`, `BLOOMD_REPACK_INTERVAL_S`, `BLOOMD_REPACK_LEASE_S` ... | off | repack of mostly-dead blocks |
| `BLOOMD_SPILLER=1`, `BLOOMD_SPILL_*` | off | moves inline chunk rows to the object store; off by default, S3 path not exercised on PostgreSQL |
| `BLOOMD_BATCH_MAX_OPS` / `_MAX_BYTES` / `_BUDGET_MS` / `_EXEC` | 512 / 4 MiB / 3000 / `merged` | Batch limits and executor |
| `BLOOMD_MERGE_OPTIMISTIC` | 0 | merge without locking the target; relies on commit conflicts (40001) |
| `BLOOMD_LAYER_SUMMARY*`, `BLOOMD_FROZEN_CACHE*` | summaries on, cache off | optimisations for branches with many layers (docs/ARCHITECTURE.md) |
| `BLOOMD_REQUEST_TIMEOUT_S`, `BLOOMD_CONN_CONCURRENCY`, `BLOOMD_WRITE_CONCURRENCY`, `BLOOMD_MAX_VOLUMES` | 300, 512, 256, 256 | limits |
| `BLOOMD_FIX` | `block,dirtime,dirnlink` | contention fixes: inode-number pool, lazy directory time index, dir nlink 1. The defaults ARE the design; turning them off is not supported on PG |
| `RUST_LOG` | info | tracing filter |
`BLOOMD_BATCH_OPEN_LIMIT_MS` (default 1500): a Batch whose transaction took longer than this to open is refused as overloaded (retry, do not split). `BLOOMD_TEST_*` knobs are fault-injection for the oracles and tests only.

## Tenants and volumes
- One server process serves **one PostgreSQL database** (`BLOOMD_PG_DSN`); its volumes are the schemas `v_<id>`, and signed tokens decide who may use which volume. "Tenant" is not a concept of the server: for full isolation between tenants (catalog, admin tokens, connection pool), give each one its own database and server process (and databases), each with its own token / keys. There is no cross-database routing in the server.
- A volume is created by its first write or mount (a read of an unknown volume answers "no such volume" and creates nothing), with a token that may create it (static token: any name; signed tokens list the volumes they may use/create, `["*"]` = operator).
- Administration goes through gRPC, with the `bloom` CLI (no direct database access needed):
  - `bloom URL CA TOKEN volumes [--json]`: the volumes the token covers, with stored record bytes, record count, quota and model generation.
  - `bloom URL CA TOKEN <volume> quota [--json]`: limit, usage (records + object-store bytes) and the nominal limit; `quota set 10G` / `quota set none` changes it.
  - `bloom URL CA TOKEN <volume> delete-volume --yes`: deletes the volume's schema and catalog row in one transaction, then every object of the volume in the chunk store; the server forgets the volume. A run that could not delete every object exits 1: run it again to finish. The server's default volume (`BLOOM_FS_VOLUME`) is refused. A later request by a token that may create the volume starts a new, empty one.
- Rights: listing and reading the quota need a token covering the volume; `quota set` and `delete-volume` need an **admin** token: the static token, or a signed `rw` token minted with `bloom-server token mint ... --admin` (only for the volumes it lists; `--volume '*'` for all). Other servers on the same database keep their cached view of a deleted volume until restarted.
- Operator inventory by SQL: `select name, cnt, bytes from "v_<id>".stats` (folded totals; add `stats_delta` for pending), `select count(*) from "v_<id>".inode`, `select * from "v_<id>".orphan`.

## Backup, restore, upgrade
- **Metadata**: ordinary PostgreSQL backup of the database (`pg_dump`, or `pg_basebackup` + WAL archiving). A volume is one schema: `pg_dump -n v_<id> -n bloom_meta`. Restore needs the matching chunk-store objects (below).
- **Data**: the chunk store (S3 bucket or directory) is the other half; back it up with the bucket's own means, and take it *after* the metadata dump on a quiet system, or keep object GC off (`BLOOMD_GC_APPLY` unset) while a backup is in flight: GC only deletes objects no pointer row references. An object referenced by a restored row but missing from the store reads as an I/O error.
- **Not provided / not tested here**: point-in-time restore drills, HA, replication (a synchronous standby was measured once: +1.2 ms per commit locally), online schema migration.
- **Upgrade rule (readers first)**: a binary must be able to read every record fingerprint in the database before any binary writes a new one. Deploy the new binary everywhere, then (only then) move a volume's model generation up (`update bloom_meta.volumes set generation = 2 where id = ...`, never down; the server reads it at provisioning). The frozen-fingerprint test guards that no shipped schema changes. New table definitions are created on connect (`CREATE TABLE IF NOT EXISTS`), never inside a transaction.
- **Static check before a release**: `cd server && cargo test --release --locked` and `tests/run-oracles.sh`.

## Static client
`bloom` is built static so it runs on any Linux host:
```sh
cd client
RUSTFLAGS='-C target-feature=+crt-static' cargo build --release --locked --target x86_64-unknown-linux-gnu -p bloom-fs --bin bloom
```
`scripts/build-static-client.sh gnu` does the same (glibc, static-pie), for the machine's architecture (x86_64 or aarch64; `BLOOM_ARCH=aarch64` names another, which then needs a C cross compiler for `ring`).

**musl (Alpine).** `scripts/build-static-client.sh musl` builds `bloom` for musl systems, and the server builds the same way; both binaries are fully static. The C code of the `ring` crate needs a compiler for the musl target: `musl-gcc` (Debian and Ubuntu package `musl-tools`), or clang, as the release does (on aarch64, `aarch64` in place of `x86_64`):
```sh
CC_x86_64_unknown_linux_musl=clang scripts/build-static-client.sh musl
cd server && CC_x86_64_unknown_linux_musl=clang cargo build --release --locked --target x86_64-unknown-linux-musl --bin bloom-server
```
Each release has them as the `-x86_64-linux-musl` and `-aarch64-linux-musl` archives. On Alpine, `bloom mount` needs `fuse3` (`apk add fuse3`). Measured against the static glibc client on Alpine (same server, same workload), the musl client wrote, extracted and read small files as fast, and read a large file about 15% slower.

## Metrics and logs
Prometheus metrics are served on `METRICS_LISTEN` (`curl http://127.0.0.1:39711/metrics` with `bloom-pg.sh`; unauthenticated, keep the port private). [METRICS.md](METRICS.md) lists every metric and what to graph and alert on. Logs on stderr (`$BLOOMD_PG_HOME/run/server.log`). PostgreSQL log in `$BLOOMD_PG_HOME/run/postgres.log`; `deadlock detected` lines there are a regression signal (see docs/TESTING.md).

## The prebuilt PostgreSQL and `bloom-pg.sh`
The prebuilt PostgreSQL 18.4 binaries (from mise or a tarball) carry their build prefix: `pg_config --sharedir` prints the build path, and they do not find `share/` once moved, so `initdb` fails with `postgres.bki does not exist`. `bloom-pg.sh` repairs this by creating, only when missing, a symlink from each compiled-in directory (`sharedir`, `pkglibdir`, `libdir`) to the unpacked tree. That is the only thing it writes outside `$BLOOMD_PG_HOME`.
