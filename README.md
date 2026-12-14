<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/logo/bloom-logo-dark.svg">
    <img alt="Bloom" src="docs/logo/bloom-logo.svg" width="360">
  </picture>
</p>

# Bloom

**Git-style branches, commits and merges for a whole file system.** Mount a volume like any directory, branch it in an instant, work on the copy, merge it back.

![Bloom in 30 seconds: mount, branch, change, merge](docs/demo.gif)

- **A real file system**: any program reads and writes it through FUSE. A parallel build takes about twice its local-disk time. From cold caches, a large file reads 2 to 3 times slower and many small files about 4 times slower; extracting a large archive takes about 26 times as long, and metadata-heavy work is slower still ([benchmarks](docs/BENCHMARKS.md), on one host with no network latency).
- **Branches are free**: a branch or a commit takes constant time, whatever the size of the tree. Merges are three-way, and can go line by line for text files.
- **Built on what you already run**: metadata in PostgreSQL, file contents in S3 (or a local directory). Every operation is one transaction.

## Try it

**With Docker**: PostgreSQL, an S3 store and the server in one command. The client runs on your machine (Linux with FUSE).

```sh
docker compose up -d --build
(cd client && cargo build --release --locked -p bloom-fs --bin bloom)
export BLOOM_URL=http://127.0.0.1:38711 BLOOM_TOKEN_FILE=$PWD/deploy/demo.token PATH=$PWD/client/target/release:$PATH

mkdir -p ~/bloom-demo && bloom demo mount ~/bloom-demo
```

**Without Docker**: a private PostgreSQL, a local object store and the server, no root needed (PostgreSQL comes from [mise](https://mise.jdx.dev) or a tarball).

```sh
(cd server && cargo build --release --locked) && (cd client && cargo build --release --locked -p bloom-fs --bin bloom)
scripts/bloom-pg.sh start
eval "$(scripts/bloom-pg.sh env)"

mkdir -p ~/bloom-demo && bloom demo mount ~/bloom-demo
```

Building needs Rust and `protoc`.

**From crates.io** (Rust and `protoc` needed as well; `bloom mount` needs FUSE):

```sh
cargo install --locked bloom-fs          # the client: the `bloom` command
cargo install --locked bloom-fs-server   # the server: `bloom-server`, which also mints access tokens
```

**Prebuilt** (Linux x86_64 and aarch64): each [release](https://github.com/Bloom-FS/bloom/releases) has archives of `bloom` and `bloom-server` per architecture: `-<arch>-linux` for glibc systems (`bloom` is static, `bloom-server` needs glibc 2.35 or newer), and `-<arch>-linux-musl`, fully static, for Alpine and other musl systems (`apk add fuse3` for `bloom mount`).

## Use it

```sh
bloom demo branch main experiment              # an instant copy of the whole tree
bloom demo mount ~/exp --branch experiment     # work on it like any directory
bloom umount ~/exp                             # everything written is now stored
bloom demo diff main experiment
bloom demo merge experiment main
bloom demo commit main "release 1"             # an immutable snapshot
bloom demo tag main v1.0
bloom volumes                                  # every volume, its size and quota
```

`bloom help` lists the commands and `bloom help merge` explains one. Every command, its options, its output and its exit codes: [docs/CLI.md](docs/CLI.md).

## Run it in production

```sh
bloom-server init /etc/bloom --san files.example.com --dsn "host=db.internal dbname=bloom user=bloom"
bloom-server --config /etc/bloom/bloom.toml
```

`init` writes a TLS certificate, a token signing key, an admin token and a commented `bloom.toml`. Point its `[object_store]` section at your S3 bucket, then give each user a token (below). With S3 as the object store the server keeps no local state, so it can run under systemd, Docker or Kubernetes and be restarted at any time. Setup, every setting, monitoring, backup and upgrades: [docs/OPERATIONS.md](docs/OPERATIONS.md).

### Give access

Every user or machine needs an access token: who holds it, which volumes it opens, read-write or read-only, and until when. Mint one on the server host with the signing key `init` wrote:

```sh
bloom-server token mint --key /etc/bloom/signing.pk8 --kid k1 --sub alice --volume team-a,team-b --ttl 30d > alice.token
bloom-server token mint --key /etc/bloom/signing.pk8 --kid k1 --sub ci --volume team-a --mode ro --ttl 7d > ci.token
bloom-server token show alice.token      # what a token allows, and until when
```

Give the holder the token file and `/etc/bloom/ca.pem`. On their machine:

```sh
export BLOOM_URL=https://files.example.com:8443 BLOOM_CA=$HOME/ca.pem BLOOM_TOKEN_FILE=$HOME/alice.token
bloom team-a mount ~/team-a
```

`--volume '*'` opens every volume; `--admin` adds the right to set the quota of those volumes and to delete them. A token cannot be revoked on its own, so keep `--ttl` short: replacing the signing key revokes every token it signed ([key rotation](docs/OPERATIONS.md#access-tokens)).

## How it works

Each server uses one PostgreSQL database; each volume is a schema in it. A volume is a stack of layers: a branch points at its top layer, which takes the writes; a commit freezes that layer (it never changes again) and starts a new one on top. A deletion is a whiteout: an entry in the top layer that hides the name in the layers below. Clients send file contents straight to the object store through presigned URLs, so the bytes never pass through the server or the database.

[Architecture](docs/ARCHITECTURE.md) · [CLI](docs/CLI.md) · [Client and mount](docs/CLIENT.md) · [Data model](docs/DATA-MODEL.md) · [Protocol](docs/PROTOCOL.md) · [Limits and semantics](docs/LIMITS.md) · [Metrics](docs/METRICS.md) · [Benchmarks](docs/BENCHMARKS.md) · [Testing](docs/TESTING.md) · [Releasing](docs/RELEASING.md) · [Changelog](CHANGELOG.md)

## License

Bloom is licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT), at your option. Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in Bloom by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.

Third-party code, including the modified fork of fuse-backend-rs in `client/vendor/fuse-backend-rs` (Apache-2.0 AND BSD-3-Clause): [NOTICE](NOTICE).
