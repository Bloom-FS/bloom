# bloom-fs-fuse-backend: Bloom's modified fork of fuse-backend-rs

This crate is a **modified fork** of [fuse-backend-rs](https://github.com/cloud-hypervisor/fuse-backend-rs) 0.12.1
(crates.io `fuse-backend-rs`), by the cloud-hypervisor project and its authors, made for the client of
[Bloom](https://crates.io/crates/bloom-fs) (`bloom mount`). It is not affiliated with or endorsed by the upstream project.
It keeps the upstream licenses, Apache-2.0 AND BSD-3-Clause (`LICENSE-APACHE`, `LICENSE-BSD-3-Clause`); see `NOTICE`.
Use upstream `fuse-backend-rs` unless you need the changes below.

Changes against fuse-backend-rs 0.12.1:

1. **Blocking SETLKW** (`src/api/server/sync_io.rs`, one line): the FUSE_SETLKW handler called the filesystem's non-blocking
   `setlk`, so `fcntl(F_SETLKW)` and a blocking `flock` failed with EAGAIN instead of waiting; it now calls `setlkw`.
2. **Optional `default_permissions`** (`src/transport/fusedev/linux_session.rs`, about 40 lines added):
   `FuseSession::set_default_permissions(bool)` (default true, the upstream behaviour) and `set_owner_ids(uid, gid)`, so a
   personal mount can leave out the kernel's `default_permissions` mount option.
3. **Unused features removed**: the code of the `async-io`, `virtiofs`, `vhost-user-fs` and macOS `fuse-t` features
   (`src/*/async_io.rs`, `src/common/{async_file,async_runtime,mpmc}.rs`, `src/abi/virtio_fs.rs`, `src/transport/virtiofs/`,
   `src/transport/fusedev/fuse_t_session.rs`), their module declarations (in `src/abi/mod.rs`, `src/api/filesystem/mod.rs`,
   `src/api/server/mod.rs`, `src/api/vfs/mod.rs`, `src/common/mod.rs`, `src/passthrough/mod.rs`, `src/transport/mod.rs`,
   `src/transport/fusedev/mod.rs`), those features and their optional dependencies in `Cargo.toml`, the upstream test
   targets (`tests/`), `docs/` and the repository files (Makefile, CI, Cargo.lock, changelog).
4. **Packaging**: renamed to `bloom-fs-fuse-backend` 1.0.0 (the library keeps the name `fuse_backend_rs`), manifest
   metadata describing the fork, and a `#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, ...)]` in `src/lib.rs`
   (upstream code, exempt from Bloom's rule against `unwrap()`, `expect()` and panics).

Every modified source file carries a "Modified by the Bloom authors" header saying what changed.

The upstream README follows, unchanged.

---

# Rust FUSE library for server, virtio-fs and vhost-user-fs

![Crates.io](https://img.shields.io/crates/l/fuse-backend-rs)
[![Crates.io](https://img.shields.io/crates/v/fuse-backend-rs)](https://crates.io/crates/fuse-backend-rs)

## Design

The fuse-backend-rs crate is an rust library to implement Fuse daemons based on the
[Linux FUSE device (/dev/fuse)](https://www.kernel.org/doc/html/latest/filesystems/fuse.html)
or the [virtiofs](https://stefanha.github.io/virtio/virtio-fs.html#x1-41500011) draft specification.

Linux FUSE is an userspace filesystem framework, and the /dev/fuse device node is the interface for
userspace filesystem daemons to communicate with the in-kernel fuse driver.

And the virito-fs specification extends the FUSE framework into the virtualization world, which uses
the Virtio protocol to transfer FUSE requests and responses between the Fuse client and server.
With virtio-fs, the Fuse client runs within the guest kernel and the Fuse server runs on the host
userspace or hardware.

So the fuse-rs crate is a library to communicate with the Linux FUSE clients, which includes:
- ABI layer, which defines all data structures shared between linux Fuse framework and Fuse daemons.
- API layer, defines the interfaces for Fuse daemons to implement a userspace file system.
- Transport layer, which supports both the Linux Fuse device and virtio-fs protocol.
- VFS/pseudo_fs, an abstraction layer to support multiple file systems by a single virtio-fs device.
- A sample passthrough file system implementation, which passes through files from daemons to clients. 

![arch](docs/images/fuse-backend-architecture.svg)

## Examples

### Filesystem Drivers
- [Virtual File System](https://github.com/cloud-hypervisor/fuse-backend-rs/tree/master/src/api/vfs)
  for an example of union file system.
- [Pseudo File System](https://github.com/cloud-hypervisor/fuse-backend-rs/blob/master/src/api/pseudo_fs.rs)
  for an example of pseudo file system.
- [Passthrough File System](https://github.com/cloud-hypervisor/fuse-backend-rs/tree/master/src/passthrough)
  for an example of passthrough(stacked) file system.
- [Registry Accelerated File System](https://github.com/dragonflyoss/image-service/tree/master/rafs)
  for an example of readonly file system for container images.

### Fuse Servers
- [Dragonfly Image Service fusedev Server](https://github.com/dragonflyoss/image-service/blob/master/src/bin/nydusd/fusedev.rs)
for an example of implementing a fuse server based on the
[fuse-backend-rs](https://crates.io/crates/fuse-backend-rs) crate.
- [Dragonfly Image Service vhost-user-fs Server](https://github.com/dragonflyoss/image-service/blob/master/src/bin/nydusd/virtiofs.rs)
  for an example of implementing vhost-user-fs server based on the
  [fuse-backend-rs](https://crates.io/crates/fuse-backend-rs) crate.
  
### Fuse Server and Main Service Loop
A sample fuse server based on the Linux Fuse device (/dev/fuse):

```rust
use fuse_backend_rs::api::{server::Server, Vfs, VfsOptions};
use fuse_backend_rs::transport::fusedev::{FuseSession, FuseChannel};

struct FuseServer {
    server: Arc<Server<Arc<Vfs>>>,
    ch: FuseChannel,
}

impl FuseServer {
    fn svc_loop(&self) -> Result<()> {
      // Given error EBADF, it means kernel has shut down this session.
      let _ebadf = std::io::Error::from_raw_os_error(libc::EBADF);
      loop {
        if let Some((reader, writer)) = self
                .ch
                .get_request()
                .map_err(|_| std::io::Error::from_raw_os_error(libc::EINVAL))?
        {
          if let Err(e) = self.server.handle_message(reader, writer, None, None) {
            match e {
              fuse_backend_rs::Error::EncodeMessage(_ebadf) => {
                break;
              }
              _ => {
                error!("Handling fuse message failed");
                continue;
              }
            }
          }
        } else {
          info!("fuse server exits");
          break;
        }
      }
      Ok(())
    }
}
```

## License
This project is licensed under
- [Apache License](http://www.apache.org/licenses/LICENSE-2.0), Version 2.0
- [BSD-3-Clause License](https://opensource.org/licenses/BSD-3-Clause)
