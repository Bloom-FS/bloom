//! fuse-backend-rs adapter (feature `fuse`, used by `bloom mount`): `FuseFs` implements fuse-backend-rs' `FileSystem` on top of the neutral
//! `fsapi::FileSystem` implementation of `GrpcFs`. Types convert 1:1 (same ABI bit values). No behaviour lives here except the INIT flags:
//! the fuse-backend-rs server adds no flags of its own, so `init` returns the full set explicitly: ATOMIC_O_TRUNC (the client truncates at OPEN),
//! BIG_WRITES + MAX_PAGES (1 MiB writes), the locks when enabled, and NOT the writeback cache (our contract is write-through, errors at close).
use crate::GrpcFs;
use crate::fsapi::{self, FileSystem as Neutral};
#[cfg(target_os = "linux")]
use fuse_backend_rs::abi::fuse_abi::WRITE_KILL_PRIV;
use fuse_backend_rs::abi::fuse_abi::{CreateIn, FOPEN_IN_KILL_SUIDGID};
use fuse_backend_rs::api::filesystem as f;
use fuse_backend_rs::api::filesystem::{
    Context, Entry, FileLock, FsOptions, OpenOptions, SetattrValid, ZeroCopyReader, ZeroCopyWriter,
};
use std::ffi::CStr;
use std::io;
use std::sync::Arc;
use std::time::Duration;

/// The filesystem handed to `fuse_backend_rs::api::server::Server::new`.
pub struct FuseFs(pub Arc<GrpcFs>);
impl FuseFs {
    pub fn new(fs: Arc<GrpcFs>) -> FuseFs {
        FuseFs(fs)
    }
}

fn cx(c: &Context) -> fsapi::Context {
    fsapi::Context {
        uid: c.uid,
        gid: c.gid,
        pid: c.pid,
    }
}
fn entry(e: fsapi::Entry) -> Entry {
    Entry {
        inode: e.inode,
        generation: e.generation,
        attr: e.attr,
        attr_flags: e.attr_flags,
        attr_timeout: e.attr_timeout,
        entry_timeout: e.entry_timeout,
    }
}
fn oo(o: fsapi::OpenOptions) -> OpenOptions {
    OpenOptions::from_bits_truncate(o.bits())
}
fn lk(l: FileLock) -> fsapi::LockRange {
    fsapi::LockRange {
        start: l.start,
        end: l.end,
        kind: match l.lock_type {
            0 => fsapi::LockKind::Read,
            1 => fsapi::LockKind::Write,
            _ => fsapi::LockKind::Unlock,
        },
        pid: l.pid,
    }
}
fn lk_back(l: fsapi::LockRange) -> FileLock {
    FileLock {
        start: l.start,
        end: l.end,
        lock_type: l.kind as u32,
        pid: l.pid,
    }
}

impl f::FileSystem for FuseFs {
    type Inode = u64;
    type Handle = u64;
    fn init(&self, capable: FsOptions) -> io::Result<FsOptions> {
        let mine = self.0.init(fsapi::FsOptions::from_bits_truncate(capable.bits()))?;
        let mut want = mine.bits()
            | (fsapi::FsOptions::ATOMIC_O_TRUNC
                | fsapi::FsOptions::BIG_WRITES
                | fsapi::FsOptions::MAX_PAGES
                | fsapi::FsOptions::ASYNC_DIO
                | fsapi::FsOptions::HANDLE_KILLPRIV_V2
                | fsapi::FsOptions::INIT_EXT
                | fsapi::FsOptions::PARALLEL_DIROPS
                | fsapi::FsOptions::ASYNC_READ)
                .bits();
        if self.0.supports_locks() {
            want |= (fsapi::FsOptions::POSIX_LOCKS | fsapi::FsOptions::FLOCK_LOCKS).bits();
        }
        // never WRITEBACK_CACHE: data must reach the server at close/flush with the error at close
        Ok(FsOptions::from_bits_truncate(want))
    }
    fn destroy(&self) {
        self.0.destroy()
    }
    fn getlk(
        &self,
        ctx: &Context,
        inode: u64,
        handle: u64,
        owner: u64,
        lock: FileLock,
        flags: u32,
    ) -> io::Result<FileLock> {
        self.0
            .getlk(cx(ctx), inode, handle, owner, lk(lock), flags)
            .map(lk_back)
    }
    fn setlk(&self, ctx: &Context, inode: u64, handle: u64, owner: u64, lock: FileLock, flags: u32) -> io::Result<()> {
        self.0.setlk(cx(ctx), inode, handle, owner, lk(lock), flags)
    }
    fn setlkw(&self, ctx: &Context, inode: u64, handle: u64, owner: u64, lock: FileLock, flags: u32) -> io::Result<()> {
        self.0.setlkw(cx(ctx), inode, handle, owner, lk(lock), flags)
    }
    fn lookup(&self, ctx: &Context, parent: u64, name: &CStr) -> io::Result<Entry> {
        self.0.lookup(cx(ctx), parent, name).map(entry)
    }
    fn forget(&self, ctx: &Context, inode: u64, count: u64) {
        self.0.forget(cx(ctx), inode, count)
    }
    fn setxattr(&self, ctx: &Context, inode: u64, name: &CStr, value: &[u8], flags: u32) -> io::Result<()> {
        self.0.setxattr(cx(ctx), inode, name, value, flags)
    }
    fn getxattr(&self, ctx: &Context, inode: u64, name: &CStr, size: u32) -> io::Result<f::GetxattrReply> {
        self.0.getxattr(cx(ctx), inode, name, size).map(|r| match r {
            fsapi::XattrBuf::Data(v) => f::GetxattrReply::Value(v),
            fsapi::XattrBuf::Count(n) => f::GetxattrReply::Count(n),
        })
    }
    fn listxattr(&self, ctx: &Context, inode: u64, size: u32) -> io::Result<f::ListxattrReply> {
        self.0.listxattr(cx(ctx), inode, size).map(|r| match r {
            fsapi::XattrBuf::Data(v) => f::ListxattrReply::Names(v),
            fsapi::XattrBuf::Count(n) => f::ListxattrReply::Count(n),
        })
    }
    fn removexattr(&self, ctx: &Context, inode: u64, name: &CStr) -> io::Result<()> {
        self.0.removexattr(cx(ctx), inode, name)
    }
    fn getattr(&self, ctx: &Context, inode: u64, handle: Option<u64>) -> io::Result<(crate::fsapi::stat64, Duration)> {
        self.0.getattr(cx(ctx), inode, handle)
    }
    fn setattr(
        &self,
        ctx: &Context,
        inode: u64,
        attr: crate::fsapi::stat64,
        handle: Option<u64>,
        valid: SetattrValid,
    ) -> io::Result<(crate::fsapi::stat64, Duration)> {
        self.0.setattr(
            cx(ctx),
            inode,
            attr,
            handle,
            fsapi::SetattrValid::from_bits_truncate(valid.bits()),
        )
    }
    fn readlink(&self, ctx: &Context, inode: u64) -> io::Result<Vec<u8>> {
        self.0.readlink(cx(ctx), inode)
    }
    fn symlink(&self, ctx: &Context, linkname: &CStr, parent: u64, name: &CStr) -> io::Result<Entry> {
        self.0
            .symlink(cx(ctx), linkname, parent, name, fsapi::Extensions)
            .map(entry)
    }
    fn mkdir(&self, ctx: &Context, parent: u64, name: &CStr, mode: u32, umask: u32) -> io::Result<Entry> {
        self.0
            .mkdir(cx(ctx), parent, name, mode, umask, fsapi::Extensions)
            .map(entry)
    }
    fn mknod(&self, ctx: &Context, parent: u64, name: &CStr, mode: u32, rdev: u32, umask: u32) -> io::Result<Entry> {
        self.0
            .mknod(cx(ctx), parent, name, mode, rdev, umask, fsapi::Extensions)
            .map(entry)
    }
    fn link(&self, ctx: &Context, inode: u64, newparent: u64, newname: &CStr) -> io::Result<Entry> {
        self.0.link(cx(ctx), inode, newparent, newname).map(entry)
    }
    fn unlink(&self, ctx: &Context, parent: u64, name: &CStr) -> io::Result<()> {
        self.0.unlink(cx(ctx), parent, name)
    }
    fn rmdir(&self, ctx: &Context, parent: u64, name: &CStr) -> io::Result<()> {
        self.0.rmdir(cx(ctx), parent, name)
    }
    fn rename(
        &self,
        ctx: &Context,
        olddir: u64,
        oldname: &CStr,
        newdir: u64,
        newname: &CStr,
        flags: u32,
    ) -> io::Result<()> {
        self.0.rename(cx(ctx), olddir, oldname, newdir, newname, flags)
    }
    fn open(
        &self,
        ctx: &Context,
        inode: u64,
        flags: u32,
        fuse_flags: u32,
    ) -> io::Result<(Option<u64>, OpenOptions, Option<u32>)> {
        self.0
            .open(cx(ctx), inode, fuse_flags & FOPEN_IN_KILL_SUIDGID != 0, flags)
            .map(|(h, o)| (h, oo(o), None))
    }
    fn create(
        &self,
        ctx: &Context,
        parent: u64,
        name: &CStr,
        args: CreateIn,
    ) -> io::Result<(Entry, Option<u64>, OpenOptions, Option<u32>)> {
        self.0
            .create(
                cx(ctx),
                parent,
                name,
                args.mode,
                args.fuse_flags & FOPEN_IN_KILL_SUIDGID != 0,
                args.flags,
                args.umask,
                fsapi::Extensions,
            )
            .map(|(e, h, o)| (entry(e), h, oo(o), None))
    }
    fn read(
        &self,
        ctx: &Context,
        inode: u64,
        handle: u64,
        w: &mut dyn ZeroCopyWriter,
        size: u32,
        offset: u64,
        lock_owner: Option<u64>,
        flags: u32,
    ) -> io::Result<usize> {
        self.0.read(cx(ctx), inode, handle, w, size, offset, lock_owner, flags)
    }
    fn write(
        &self,
        ctx: &Context,
        inode: u64,
        handle: u64,
        r: &mut dyn ZeroCopyReader,
        size: u32,
        offset: u64,
        lock_owner: Option<u64>,
        delayed_write: bool,
        flags: u32,
        fuse_flags: u32,
    ) -> io::Result<usize> {
        // macFUSE's ABI has no FUSE_WRITE_KILL_PRIV, so its kernel never sets the bit
        #[cfg(target_os = "linux")]
        let kill_priv = fuse_flags & WRITE_KILL_PRIV != 0;
        #[cfg(not(target_os = "linux"))]
        let kill_priv = {
            let _ = fuse_flags;
            false
        };
        self.0.write(
            cx(ctx),
            inode,
            handle,
            r,
            size,
            offset,
            lock_owner,
            delayed_write,
            kill_priv,
            flags,
        )
    }
    fn fallocate(&self, ctx: &Context, inode: u64, handle: u64, mode: u32, offset: u64, length: u64) -> io::Result<()> {
        self.0.fallocate(cx(ctx), inode, handle, mode, offset, length)
    }
    fn lseek(&self, ctx: &Context, inode: u64, handle: u64, offset: u64, whence: u32) -> io::Result<u64> {
        self.0.lseek(cx(ctx), inode, handle, offset, whence)
    }
    fn flush(&self, ctx: &Context, inode: u64, handle: u64, lock_owner: u64) -> io::Result<()> {
        self.0.flush(cx(ctx), inode, handle, lock_owner)
    }
    fn fsync(&self, ctx: &Context, inode: u64, datasync: bool, handle: u64) -> io::Result<()> {
        self.0.fsync(cx(ctx), inode, datasync, handle)
    }
    fn fsyncdir(&self, ctx: &Context, inode: u64, datasync: bool, handle: u64) -> io::Result<()> {
        self.0.fsyncdir(cx(ctx), inode, datasync, handle)
    }
    fn release(
        &self,
        ctx: &Context,
        inode: u64,
        flags: u32,
        handle: u64,
        flush: bool,
        flock_release: bool,
        lock_owner: Option<u64>,
    ) -> io::Result<()> {
        self.0
            .release(cx(ctx), inode, flags, handle, flush, flock_release, lock_owner)
    }
    fn access(&self, ctx: &Context, inode: u64, mask: u32) -> io::Result<()> {
        self.0.access(cx(ctx), inode, mask)
    }
    fn statfs(&self, ctx: &Context, inode: u64) -> io::Result<crate::fsapi::statvfs64> {
        self.0.statfs(cx(ctx), inode)
    }
    fn opendir(&self, ctx: &Context, inode: u64, flags: u32) -> io::Result<(Option<u64>, OpenOptions)> {
        self.0.opendir(cx(ctx), inode, flags).map(|(h, o)| (h, oo(o)))
    }
    fn releasedir(&self, ctx: &Context, inode: u64, flags: u32, handle: u64) -> io::Result<()> {
        self.0.releasedir(cx(ctx), inode, flags, handle)
    }
    fn readdir(
        &self,
        ctx: &Context,
        inode: u64,
        handle: u64,
        size: u32,
        offset: u64,
        add_entry: &mut dyn FnMut(f::DirEntry) -> io::Result<usize>,
    ) -> io::Result<()> {
        self.0
            .readdir(cx(ctx), inode, handle, size, offset, |e: fsapi::DirEntry| {
                add_entry(f::DirEntry {
                    ino: e.ino,
                    offset: e.offset,
                    type_: e.type_,
                    name: e.name,
                })
            })
    }
    fn readdirplus(
        &self,
        ctx: &Context,
        inode: u64,
        handle: u64,
        size: u32,
        offset: u64,
        add_entry: &mut dyn FnMut(f::DirEntry, Entry) -> io::Result<usize>,
    ) -> io::Result<()> {
        self.0.readdirplus(
            cx(ctx),
            inode,
            handle,
            size,
            offset,
            |e: fsapi::DirEntry, en: fsapi::Entry| {
                add_entry(
                    f::DirEntry {
                        ino: e.ino,
                        offset: e.offset,
                        type_: e.type_,
                        name: e.name,
                    },
                    entry(en),
                )
            },
        )
    }
}
