//! Neutral file-system API of the client.
//!
//! `GrpcFs` implements this trait; it does not depend on any FUSE library. A thin adapter turns it into the trait of the
//! library that carries the requests: `adapter_fuse` (feature `fuse`, used by `bloom mount`) for fuse-backend-rs. The names, fields,
//! signatures and bit values mirror the FUSE kernel ABI (in the shape of libkrun's `fs::FileSystem`). Linux and macOS: `stat64` and `statvfs64` name the libc structs of each platform.
//! Byte transfer uses plain `io::Read` / `io::Write` (no zero-copy interface).
use bitflags::bitflags;
use std::ffi::CStr;
use std::io;
use std::time::Duration;

// macOS has no stat64/statvfs64 in libc: its stat and statvfs are already 64-bit there.
#[cfg(target_os = "macos")]
pub use libc::{stat as stat64, statvfs as statvfs64};
#[cfg(target_os = "linux")]
pub use libc::{stat64, statvfs64};

/// File-type and setid bits as u32 on every platform: libc's `S_I*` are `mode_t`, u32 on Linux but u16 on macOS.
pub mod mode_bits {
    pub const S_IFMT: u32 = libc::S_IFMT as _;
    pub const S_IFBLK: u32 = libc::S_IFBLK as _;
    pub const S_IFCHR: u32 = libc::S_IFCHR as _;
    pub const S_IFDIR: u32 = libc::S_IFDIR as _;
    pub const S_IFIFO: u32 = libc::S_IFIFO as _;
    pub const S_IFLNK: u32 = libc::S_IFLNK as _;
    pub const S_IFREG: u32 = libc::S_IFREG as _;
    pub const S_IFSOCK: u32 = libc::S_IFSOCK as _;
    pub const S_ISGID: u32 = libc::S_ISGID as _;
    pub const S_ISUID: u32 = libc::S_ISUID as _;

    /// The `st_mode` of a stat as u32: libc's mode_t is u32 on Linux but u16 on macOS.
    #[must_use]
    pub fn of(mode: libc::mode_t) -> u32 {
        mode as _
    }
}

/// The caller of a request (uid, gid, thread group id), as the kernel reports it.
#[derive(Clone, Copy, Debug)]
pub struct Context {
    pub uid: libc::uid_t,
    pub gid: libc::gid_t,
    pub pid: libc::pid_t,
}

/// Result of lookup/create/mkdir/...: the inode, its attributes and how long the kernel may cache them.
#[derive(Clone, Copy)]
pub struct Entry {
    pub inode: u64,
    pub generation: u64,
    pub attr: stat64,
    pub attr_flags: u32,
    pub attr_timeout: Duration,
    pub entry_timeout: Duration,
}

impl Entry {
    /// A negative / attribute-less entry (inode 0).
    pub fn without_attributes() -> Entry {
        Entry {
            inode: 0,
            generation: 0,
            attr: unsafe { std::mem::zeroed() },
            attr_flags: 0,
            attr_timeout: Duration::ZERO,
            entry_timeout: Duration::ZERO,
        }
    }
}

/// One directory entry handed to the `add` callback of readdir / readdirplus.
pub struct DirEntry<'a> {
    pub ino: u64,
    pub offset: u64,
    pub type_: u32,
    pub name: &'a [u8],
}

/// Request extensions (security context, supplementary gid): accepted and ignored by this client.
#[derive(Clone, Default, Debug)]
pub struct Extensions;

/// F_RDLCK / F_WRLCK / F_UNLCK as the Linux kernel numbers them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LockKind {
    Read = 0,
    Write = 1,
    Unlock = 2,
}

/// A byte-range lock request; `end` is inclusive and `u64::MAX >> 1` means "to the end of the file".
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LockRange {
    pub start: u64,
    pub end: u64,
    pub kind: LockKind,
    pub pid: u32,
}

bitflags! {
    /// FUSE INIT flags (bit values of the kernel ABI). Only the ones this client names; adapters may use more.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct FsOptions: u64 {
        const ASYNC_READ = 1 << 0;
        const POSIX_LOCKS = 1 << 1;
        const ATOMIC_O_TRUNC = 1 << 3;
        const BIG_WRITES = 1 << 5;
        const FLOCK_LOCKS = 1 << 10;
        const HAS_IOCTL_DIR = 1 << 11;
        const AUTO_INVAL_DATA = 1 << 12;
        const DO_READDIRPLUS = 1 << 13;
        const READDIRPLUS_AUTO = 1 << 14;
        const ASYNC_DIO = 1 << 15;
        const PARALLEL_DIROPS = 1 << 18;
        const MAX_PAGES = 1 << 22;
        const HANDLE_KILLPRIV_V2 = 1 << 28;
        const INIT_EXT = 1 << 30;
    }
}

bitflags! {
    /// FOPEN_* flags returned by open / create / opendir.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct OpenOptions: u32 {
        const DIRECT_IO = 1;
        const KEEP_CACHE = 2;
        const NONSEEKABLE = 4;
        const CACHE_DIR = 8;
    }
}

bitflags! {
    /// FATTR_* validity bits of setattr.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct SetattrValid: u32 {
        const MODE = 1;
        const UID = 2;
        const GID = 4;
        const SIZE = 8;
        const ATIME = 16;
        const MTIME = 32;
        const ATIME_NOW = 128;
        const MTIME_NOW = 256;
        const CTIME = 1024;
        const KILL_SUIDGID = 2048;
    }
}

/// Reply of getxattr / listxattr: the data, or (for a size probe, `size == 0`) how many bytes the caller must provide.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum XattrBuf {
    Data(Vec<u8>),
    Count(u32),
}

/// The operations the client implements. Inodes and handles are `u64`.
pub trait FileSystem {
    fn init(&self, capable: FsOptions) -> io::Result<FsOptions>;
    fn destroy(&self);
    fn supports_locks(&self) -> bool;
    fn getlk(
        &self,
        ctx: Context,
        inode: u64,
        handle: u64,
        owner: u64,
        lock: LockRange,
        flags: u32,
    ) -> io::Result<LockRange>;
    fn setlk(&self, ctx: Context, inode: u64, handle: u64, owner: u64, lock: LockRange, flags: u32) -> io::Result<()>;
    fn setlkw(&self, ctx: Context, inode: u64, handle: u64, owner: u64, lock: LockRange, flags: u32) -> io::Result<()>;
    fn lookup(&self, ctx: Context, parent: u64, name: &CStr) -> io::Result<Entry>;
    fn forget(&self, ctx: Context, inode: u64, count: u64);
    fn getattr(&self, ctx: Context, inode: u64, handle: Option<u64>) -> io::Result<(stat64, Duration)>;
    fn setattr(
        &self,
        ctx: Context,
        inode: u64,
        attr: stat64,
        handle: Option<u64>,
        valid: SetattrValid,
    ) -> io::Result<(stat64, Duration)>;
    fn readlink(&self, ctx: Context, inode: u64) -> io::Result<Vec<u8>>;
    fn symlink(&self, ctx: Context, linkname: &CStr, parent: u64, name: &CStr, ext: Extensions) -> io::Result<Entry>;
    fn mkdir(
        &self,
        ctx: Context,
        parent: u64,
        name: &CStr,
        mode: u32,
        umask: u32,
        ext: Extensions,
    ) -> io::Result<Entry>;
    fn mknod(
        &self,
        ctx: Context,
        parent: u64,
        name: &CStr,
        mode: u32,
        rdev: u32,
        umask: u32,
        ext: Extensions,
    ) -> io::Result<Entry>;
    fn link(&self, ctx: Context, inode: u64, newparent: u64, newname: &CStr) -> io::Result<Entry>;
    fn unlink(&self, ctx: Context, parent: u64, name: &CStr) -> io::Result<()>;
    fn rmdir(&self, ctx: Context, parent: u64, name: &CStr) -> io::Result<()>;
    fn rename(
        &self,
        ctx: Context,
        olddir: u64,
        oldname: &CStr,
        newdir: u64,
        newname: &CStr,
        flags: u32,
    ) -> io::Result<()>;
    fn open(&self, ctx: Context, inode: u64, kill_priv: bool, flags: u32) -> io::Result<(Option<u64>, OpenOptions)>;
    #[allow(clippy::too_many_arguments)]
    fn create(
        &self,
        ctx: Context,
        parent: u64,
        name: &CStr,
        mode: u32,
        kill_priv: bool,
        flags: u32,
        umask: u32,
        ext: Extensions,
    ) -> io::Result<(Entry, Option<u64>, OpenOptions)>;
    #[allow(clippy::too_many_arguments)]
    fn read<W: io::Write>(
        &self,
        ctx: Context,
        inode: u64,
        handle: u64,
        w: W,
        size: u32,
        offset: u64,
        lock_owner: Option<u64>,
        flags: u32,
    ) -> io::Result<usize>;
    #[allow(clippy::too_many_arguments)]
    fn write<R: io::Read>(
        &self,
        ctx: Context,
        inode: u64,
        handle: u64,
        r: R,
        size: u32,
        offset: u64,
        lock_owner: Option<u64>,
        delayed_write: bool,
        kill_priv: bool,
        flags: u32,
    ) -> io::Result<usize>;
    fn fallocate(&self, ctx: Context, inode: u64, handle: u64, mode: u32, offset: u64, length: u64) -> io::Result<()>;
    fn lseek(&self, ctx: Context, inode: u64, handle: u64, offset: u64, whence: u32) -> io::Result<u64>;
    fn flush(&self, ctx: Context, inode: u64, handle: u64, lock_owner: u64) -> io::Result<()>;
    fn fsync(&self, ctx: Context, inode: u64, datasync: bool, handle: u64) -> io::Result<()>;
    fn fsyncdir(&self, ctx: Context, inode: u64, datasync: bool, handle: u64) -> io::Result<()>;
    #[allow(clippy::too_many_arguments)]
    fn release(
        &self,
        ctx: Context,
        inode: u64,
        flags: u32,
        handle: u64,
        flush: bool,
        flock_release: bool,
        lock_owner: Option<u64>,
    ) -> io::Result<()>;
    fn access(&self, ctx: Context, inode: u64, mask: u32) -> io::Result<()>;
    fn statfs(&self, ctx: Context, inode: u64) -> io::Result<statvfs64>;
    fn opendir(&self, ctx: Context, inode: u64, flags: u32) -> io::Result<(Option<u64>, OpenOptions)>;
    fn releasedir(&self, ctx: Context, inode: u64, flags: u32, handle: u64) -> io::Result<()>;
    fn readdir<F>(&self, ctx: Context, inode: u64, handle: u64, size: u32, offset: u64, add: F) -> io::Result<()>
    where
        F: FnMut(DirEntry) -> io::Result<usize>;
    fn readdirplus<F>(&self, ctx: Context, inode: u64, handle: u64, size: u32, offset: u64, add: F) -> io::Result<()>
    where
        F: FnMut(DirEntry, Entry) -> io::Result<usize>;
    /// Extended attributes (opt-in `--opt xattr`; off = ENOSYS, which the kernel latches per mount and answers as EOPNOTSUPP from then on).
    /// `flags`: XATTR_CREATE 1 / XATTR_REPLACE 2. `size` 0 = probe: `Count`; a value longer than a non-zero `size` = ERANGE.
    fn setxattr(&self, _ctx: Context, _inode: u64, _name: &CStr, _value: &[u8], _flags: u32) -> io::Result<()> {
        Err(io::Error::from_raw_os_error(libc::ENOSYS))
    }
    fn getxattr(&self, _ctx: Context, _inode: u64, _name: &CStr, _size: u32) -> io::Result<XattrBuf> {
        Err(io::Error::from_raw_os_error(libc::ENOSYS))
    }
    fn listxattr(&self, _ctx: Context, _inode: u64, _size: u32) -> io::Result<XattrBuf> {
        Err(io::Error::from_raw_os_error(libc::ENOSYS))
    }
    fn removexattr(&self, _ctx: Context, _inode: u64, _name: &CStr) -> io::Result<()> {
        Err(io::Error::from_raw_os_error(libc::ENOSYS))
    }
}

/// FUSE ABI constants the client names.
pub mod fuse {
    /// `lk_flags` of SETLK / GETLK: the request is a flock, not a POSIX lock.
    pub const LK_FLOCK: u32 = 1;
}
