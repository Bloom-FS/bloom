# vendor/

`fuse-backend-rs/` = the crate `bloom-fs-fuse-backend` 1.0.0, Bloom's modified fork of crates.io `fuse-backend-rs 0.12.1` ([cloud-hypervisor/fuse-backend-rs](https://github.com/cloud-hypervisor/fuse-backend-rs), Apache-2.0 AND BSD-3-Clause, see its LICENSE files and NOTICE) with TWO functional changes, listed below: blocking locks reach the filesystem as blocking requests, and a mount can leave out the kernel's `default_permissions` option. The rest is removal of code Bloom does not build and packaging. Used only by the client crate `bloom-fs` (directory `grpc-fs/`) with feature `fuse` (`bloom mount`); its library keeps the name `fuse_backend_rs`.

## Local patches (against crates.io `fuse-backend-rs 0.12.1`)

| Patch | Size | File | Purpose |
|---|---|---|---|
| setlkw | 1 line changed (`self.fs.setlk(` -> `self.fs.setlkw(` in the SETLKW handler) | `src/api/server/sync_io.rs` | The server called the filesystem's non-blocking `setlk` for the blocking SETLKW request, so `fcntl(F_SETLKW)` and blocking `flock` would fail with EAGAIN instead of waiting. Guarded by a failing-without-patch test (`fuse_harness::locks_reach_the_lock_rpcs_and_a_blocking_setlkw_waits_instead_of_failing`). |
| default-permissions | 74 diff lines (about 40 lines added) | `src/transport/fusedev/linux_session.rs` | `FuseSession::set_default_permissions(bool)` (default true = upstream behaviour) and `set_owner_ids(uid, gid)`. A personal mount (no `--allow-other`) leaves out the `default_permissions` mount option so a non-root user can write in the root-owned volume root; `--allow-other` keeps it. `set_owner_ids` lets the tests emulate a non-root user's mount from a process that runs as root. |

Both patches are small, documented, and candidates to send upstream.

## Other changes

- Removed: the code of the `async-io`, `virtiofs`, `vhost-user-fs` and macOS `fuse-t` features (`src/*/async_io.rs`, `src/common/{async_file,async_runtime,mpmc}.rs`, `src/abi/virtio_fs.rs`, `src/transport/virtiofs/`, `src/transport/fusedev/fuse_t_session.rs`) and their module declarations (2 to 5 lines in each of the eight `mod.rs` files), those features and their optional dependencies in `Cargo.toml`, the upstream test targets (`tests/`), `docs/` and the repository files (Makefile, CI, Cargo.lock, changelog).
- Packaging: renamed to `bloom-fs-fuse-backend` 1.0.0 (library name unchanged), fork metadata in `Cargo.toml` (`repository` stays upstream's), a fork section at the top of `README.md`, a `NOTICE`, and `#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, ...)]` in `src/lib.rs`: this is upstream code, exempt from Bloom's workspace rule against `unwrap()`, `expect()` and panics (the attribute wins over `-D clippy::...` on the clippy command line, which clippy applies to every workspace member it compiles).
- Every modified file carries a "Modified by the Bloom authors" header saying what changed (Apache-2.0 section 4(b)).

To compare with upstream: download `https://static.crates.io/crates/fuse-backend-rs/fuse-backend-rs-0.12.1.crate` and `diff -r` it with this directory.
