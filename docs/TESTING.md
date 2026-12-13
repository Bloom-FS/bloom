# Testing

Nothing here needs network once the crates are in the cargo registry.

## 1. Unit and contract tests
| suite | command |
|---|---|
| core (file system semantics, merge, line merge, locks, branch GC, frozen Avro fingerprints) | `cd server && cargo test --release --locked` |
| server (status mapping by SQLSTATE, auth tokens, chunk store retry/hedging, repack, spiller) | same |
| PG-backed store contract tests (`server/core/tests/pg_conflicts.rs`, `pg_slice.rs`, `pg_rename_over.rs`) | `BLOOMD_TEST_PG_URL="host=127.0.0.1 port=45433 user=bloom dbname=postgres" cargo test --release --locked -p bloom-fs-core --test pg_conflicts --test pg_slice --test pg_rename_over -- --test-threads=1` |
| client (in-process fake server, `client/grpc-fs/tests/batch.rs`, `direct.rs`, CLI tests) | `cd client && cargo test --release --locked -p bloom-fs` |
| no `unwrap()`, `expect()`, `panic!`, `unreachable!`, `todo!` or `unimplemented!` outside tests (clippy, `[workspace.lints.clippy]` in both workspaces) | `cd server && cargo clippy --all-targets --release --locked -- -D clippy::unwrap_used -D clippy::expect_used -D clippy::panic -D clippy::unreachable -D clippy::todo -D clippy::unimplemented`; `cd client && cargo clippy -p bloom-fs --all-targets --release --locked -- -D clippy::unwrap_used -D clippy::expect_used -D clippy::panic -D clippy::unreachable -D clippy::todo -D clippy::unimplemented` |
| formatting (rules in `rustfmt.toml` at the root; the vendored fork keeps rustfmt defaults with its own `rustfmt.toml`) | `cargo fmt --all --check` in `server`, `client` and `tests/oracles` (`cargo fmt --all` fixes it) |

CI (`.github/workflows/ci.yml`) runs all of the above on every push and pull request, the PG contract tests against a `postgres:18` service, and the oracles fs-semantics, branch-model, git-model and linemerge-model against `bloom-server` with a directory object store (no FUSE on hosted runners). `security.yml` runs `cargo deny` (root `deny.toml`) on the three workspaces and a `cargo outdated` report; `release.yml` publishes on a `v*` tag.

Without `BLOOMD_TEST_PG_URL` the PG-backed tests print `SKIPPED: BLOOMD_TEST_PG_URL is not set` and count as passed trivially: read the output.

The PG contract tests are the regression tests of the transaction model: lost update (8 sessions x 25 read-modify-write increments of one inode: exactly 200), create race on one name (12 creators: 1 created, 11 EEXIST), inode blocks never overlap, stale serializable read fails the commit (40001), phantom absent key fails the commit, snapshot reads never conflict, range reads conflict only when a row appears in the range, check-then-insert with exactly one winner, statistics = table contents after insert / update / compare-and-set / delete, lease election (one leader, renewal, takeover).

The frozen Avro fingerprint test (`shipped_schema_fingerprints_are_frozen`) is part of the core suite (docs/DATA-MODEL.md).

Ignored client tests: some need an environment (a real kernel mount, an env var, a live server). Two are known to fail or flake:
- `chunks_off_or_unavailable_means_inline_write_blocks_exactly_as_before`: with ENOTSUP the direct path latches off after the first failed commit, but a second commit is already in flight.
- `s3probe_skips_stored_extents_retries_503_and_reuploads_what_commit_reports_missing`: flaky, the probe file is named by the epoch second.

## 2. gRPC oracle suite (`tests/oracles`, `tests/run-oracles.sh`)
The oracles speak `bloomfs.v1` only, so they are the acceptance suite of any backend. `tests/run-oracles.sh ABCD` runs them in four server configurations (A: xattr + tags; B: lock lease 3 s; C: block volumes + `mem` chunk store; D: 4 MiB quota), about 25 minutes. Output of each oracle goes to `./oracle-out/`; every oracle must exit 0.

| oracle | server config |
|---|---|
| fs-semantics, batch-model, branch-model, rename2-model, link-model, git-model, linemerge, xattr-model, ryw-model, cancel-model, fsx-model, append-model | xattr+tags |
| lock-model | lock lease 3 s |
| blocks-contract, blocks-branch, amp (block-e2e, block-stale, block-short, block-enoent, block-churn, block-soak, chunk-e2e, race-publish, batch-excl, ryw-commit, dir-mtime) | block volumes, mem chunk store |
| quota-test, quota-test-xattr | 4 MiB quota |

Reading the results:
- `bloom-fs-semantics` prints **documented deviations** (not failures; the designed deviations of docs/LIMITS.md: constant `StatFs`, directory nlink 1, ...) and must print `0 FAIL`.
- `bloom-amp ryw-commit` prints per-mode counts of "wrong size" for the PIPELINED control (readdir+ sent together with the commit): a smaller size there is legitimate; the result that matters is `WRONG SIZE with the ack awaited (modes 0-4): 0`.
- `blocks-model` and `amp chunk-e2e/batch-excl/dir-mtime/race-publish/ryw-commit` write inline data, so they run on volumes that are *not* block volumes.
- `bloom-batch-model` has a known open flake ("concurrent duplicate seq"), see docs/LIMITS.md.
- `deadlock detected` lines in the PostgreSQL log are a regression signal.

## 3. Smoke test
`scripts/smoke.sh` (about a minute): starts a private PG + server in a temp dir, runs `bloom-fs-semantics` (500 entries: `0 FAIL`), a `commit / branch / commit / merge / list` round trip through `bloom`, prints the catalog, stops. Expected: `SMOKE OK`.

## 4. Not covered by the automated tests
- A FUSE mount (needs `/dev/fuse`): the client is covered by its in-process tests (fake server with fault injection); `bloom` CLI commands (list, branch, commit, merge) are covered by the smoke test.
- Builds and POSIX suites (pjdfstest, fsx) through a mount.
- S3 as chunk store; HA; scale beyond 600k rows per volume.
