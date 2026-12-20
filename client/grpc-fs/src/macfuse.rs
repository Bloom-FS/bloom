//! macOS mount through libfuse 3 of macFUSE 5 (FSKit backend). FSKit passes the requests to libfuse over XPC instead of a
//! /dev/fuse descriptor, so fuse-backend-rs has no channel to serve: libfuse's own loop runs the session, and the lowlevel
//! callbacks below call the same `fsapi::FileSystem` that `adapter_fuse.rs` adapts. The bindings are written by hand for the
//! operations this client implements. The structs are the Darwin ones of macFUSE 5 (Darwin extensions enabled, the default);
//! their sizes are checked at compile time, and the `$DARWIN` symbols are the ones that ABI selects.
use crate::GrpcFs;
use crate::fsapi::{self, Extensions, FileSystem, LockKind, LockRange, OpenOptions, SetattrValid, XattrBuf};
use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::sync::Arc;

type Req = *mut c_void;
type Placeholder = Option<unsafe extern "C" fn()>;

/// `struct fuse_darwin_attr`
#[repr(C)]
#[derive(Clone, Copy)]
struct Attr {
    ino: u64,
    mode: u16,
    nlink: u16,
    uid: u32,
    gid: u32,
    rdev: i32,
    atime: libc::timespec,
    mtime: libc::timespec,
    ctime: libc::timespec,
    btime: libc::timespec,
    bkuptime: libc::timespec,
    size: i64,
    blocks: i64,
    blksize: i32,
    flags: u32,
    reserved: [u64; 8],
}

/// `struct fuse_darwin_entry_param`
#[repr(C)]
#[derive(Clone, Copy)]
struct EntryParam {
    ino: u64,
    generation: u64,
    attr: Attr,
    attr_timeout: f64,
    entry_timeout: f64,
}

/// `struct fuse_file_info`: `bits` holds writepage (bit 0), direct_io (1), keep_cache (2), flush (3), nonseekable (4),
/// flock_release (5) and cache_readdir (6), in that order.
#[repr(C)]
struct FileInfo {
    flags: c_int,
    bits: u32,
    _pad: [u32; 2],
    fh: u64,
    lock_owner: u64,
    poll_events: u32,
    backing_id: c_int,
    compat_flags: u64,
    reserved: [u64; 2],
}
const FI_WRITEPAGE: u32 = 1 << 0;
const FI_DIRECT_IO: u32 = 1 << 1;
const FI_KEEP_CACHE: u32 = 1 << 2;
const FI_FLUSH: u32 = 1 << 3;
const FI_FLOCK_RELEASE: u32 = 1 << 5;
const FI_CACHE_READDIR: u32 = 1 << 6;

/// `struct fuse_buf` (48 bytes) and `struct fuse_bufvec` (72 bytes) of libfuse 3.18.3 on Darwin, probed with the installed headers.
#[repr(C)]
struct FuseBuf {
    size: usize,
    flags: c_int,
    mem: *mut c_void,
    fd: c_int,
    pos: i64,
    mem_size: usize,
}

#[repr(C)]
struct FuseBufvec {
    count: usize,
    idx: usize,
    off: usize,
    buf: [FuseBuf; 1],
}

const FUSE_BUF_SPLICE_MOVE: c_int = 1 << 3;

/// Read data goes out through `fuse_reply_data`, not `fuse_reply_buf`: under FSKit libfuse only passes read payloads through
/// the shared reply buffer (fuse_reply_data_mfch), and a plain buffer reply makes the module answer EIO.
unsafe fn reply_data(req: Req, data: &[u8]) {
    let mut bv = FuseBufvec {
        count: 1,
        idx: 0,
        off: 0,
        buf: [FuseBuf {
            size: data.len(),
            flags: 0,
            mem: data.as_ptr() as *mut c_void,
            fd: -1,
            pos: 0,
            mem_size: 0,
        }],
    };
    fuse_reply_data(req, &mut bv, FUSE_BUF_SPLICE_MOVE);
}

/// `struct fuse_ctx`
#[repr(C)]
struct FuseCtx {
    uid: u32,
    gid: u32,
    pid: c_int,
    umask: u32,
}

/// `struct fuse_args`
#[repr(C)]
struct FuseArgs {
    argc: c_int,
    argv: *mut *mut c_char,
    allocated: c_int,
}

/// The prefix of `struct fuse_conn_info` that the init callback reads.
#[repr(C)]
struct ConnInfo {
    proto_major: u32,
    proto_minor: u32,
    max_write: u32,
    max_read: u32,
    max_readahead: u32,
    capable: u32,
}

/// `struct libfuse_version`: `flags` bit 0 is darwin_extensions_enabled.
#[repr(C)]
struct LibfuseVersion {
    major: u32,
    minor: u32,
    hotfix: u32,
    flags: u32,
}

/// `struct fuse_lowlevel_ops` in header order (48 slots; the ones this client does not implement stay NULL).
#[repr(C)]
#[derive(Default)]
struct Ops {
    init: Option<unsafe extern "C" fn(*mut c_void, *mut ConnInfo)>,
    destroy: Option<unsafe extern "C" fn(*mut c_void)>,
    lookup: Option<unsafe extern "C" fn(Req, u64, *const c_char)>,
    forget: Option<unsafe extern "C" fn(Req, u64, u64)>,
    getattr: Option<unsafe extern "C" fn(Req, u64, *mut FileInfo)>,
    setattr: Option<unsafe extern "C" fn(Req, u64, *mut Attr, c_int, *mut FileInfo)>,
    readlink: Option<unsafe extern "C" fn(Req, u64)>,
    mknod: Option<unsafe extern "C" fn(Req, u64, *const c_char, u16, i32)>,
    mkdir: Option<unsafe extern "C" fn(Req, u64, *const c_char, u16)>,
    unlink: Option<unsafe extern "C" fn(Req, u64, *const c_char)>,
    rmdir: Option<unsafe extern "C" fn(Req, u64, *const c_char)>,
    symlink: Option<unsafe extern "C" fn(Req, *const c_char, u64, *const c_char)>,
    rename: Option<unsafe extern "C" fn(Req, u64, *const c_char, u64, *const c_char, u32)>,
    link: Option<unsafe extern "C" fn(Req, u64, u64, *const c_char)>,
    open: Option<unsafe extern "C" fn(Req, u64, *mut FileInfo)>,
    read: Option<unsafe extern "C" fn(Req, u64, usize, i64, *mut FileInfo)>,
    write: Option<unsafe extern "C" fn(Req, u64, *const u8, usize, i64, *mut FileInfo)>,
    flush: Option<unsafe extern "C" fn(Req, u64, *mut FileInfo)>,
    release: Option<unsafe extern "C" fn(Req, u64, *mut FileInfo)>,
    fsync: Option<unsafe extern "C" fn(Req, u64, c_int, *mut FileInfo)>,
    opendir: Option<unsafe extern "C" fn(Req, u64, *mut FileInfo)>,
    readdir: Option<unsafe extern "C" fn(Req, u64, usize, i64, *mut FileInfo)>,
    releasedir: Option<unsafe extern "C" fn(Req, u64, *mut FileInfo)>,
    fsyncdir: Option<unsafe extern "C" fn(Req, u64, c_int, *mut FileInfo)>,
    statfs: Option<unsafe extern "C" fn(Req, u64)>,
    setxattr: Option<unsafe extern "C" fn(Req, u64, *const c_char, *const u8, usize, c_int, u32)>,
    getxattr: Option<unsafe extern "C" fn(Req, u64, *const c_char, usize, u32)>,
    listxattr: Option<unsafe extern "C" fn(Req, u64, usize)>,
    removexattr: Option<unsafe extern "C" fn(Req, u64, *const c_char)>,
    access: Option<unsafe extern "C" fn(Req, u64, c_int)>,
    create: Option<unsafe extern "C" fn(Req, u64, *const c_char, u16, *mut FileInfo)>,
    getlk: Option<unsafe extern "C" fn(Req, u64, *mut FileInfo, *mut libc::flock)>,
    setlk: Option<unsafe extern "C" fn(Req, u64, *mut FileInfo, *mut libc::flock, c_int)>,
    bmap: Placeholder,
    ioctl: Placeholder,
    poll: Placeholder,
    write_buf: Placeholder,
    retrieve_reply: Placeholder,
    forget_multi: Placeholder,
    flock: Option<unsafe extern "C" fn(Req, u64, *mut FileInfo, c_int)>,
    fallocate: Option<unsafe extern "C" fn(Req, u64, c_int, i64, i64, *mut FileInfo)>,
    readdirplus: Placeholder,
    copy_file_range: Placeholder,
    lseek: Option<unsafe extern "C" fn(Req, u64, i64, c_int, *mut FileInfo)>,
    tmpfile: Placeholder,
    setvolname: Placeholder,
    monitor: Placeholder,
    statx: Placeholder,
}

const _: () = assert!(
    std::mem::size_of::<Attr>() == 192
        && std::mem::size_of::<EntryParam>() == 224
        && std::mem::size_of::<FileInfo>() == 64
        && std::mem::size_of::<Ops>() == 384
);

#[link(name = "fuse3")]
extern "C" {
    fn fuse_session_new_versioned(
        args: *mut FuseArgs,
        ops: *const Ops,
        op_size: usize,
        version: *mut LibfuseVersion,
        userdata: *mut c_void,
    ) -> *mut c_void;
    fn fuse_session_mount(se: *mut c_void, mountpoint: *const c_char) -> c_int;
    fn fuse_session_loop_mt_312(se: *mut c_void, config: *mut c_void) -> c_int;
    fn fuse_loop_cfg_create() -> *mut c_void;
    fn fuse_loop_cfg_destroy(config: *mut c_void);
    fn fuse_loop_cfg_set_max_threads(config: *mut c_void, value: u32);
    fn fuse_session_exit(se: *mut c_void);
    fn fuse_session_unmount(se: *mut c_void);
    fn fuse_session_destroy(se: *mut c_void);
    fn fuse_req_ctx(req: Req) -> *const FuseCtx;
    fn fuse_req_userdata(req: Req) -> *mut c_void;
    fn fuse_reply_err(req: Req, errno: c_int) -> c_int;
    fn fuse_reply_none(req: Req);
    fn fuse_reply_data(req: Req, bufv: *mut FuseBufvec, flags: c_int) -> c_int;
    fn fuse_reply_write(req: Req, count: usize) -> c_int;
    fn fuse_reply_xattr(req: Req, count: usize) -> c_int;
    fn fuse_reply_lock(req: Req, lock: *const libc::flock) -> c_int;
    fn fuse_reply_lseek(req: Req, off: i64) -> c_int;
    fn fuse_reply_open(req: Req, fi: *const FileInfo) -> c_int;
    #[link_name = "fuse_reply_entry$DARWIN"]
    fn reply_entry(req: Req, e: *const EntryParam) -> c_int;
    #[link_name = "fuse_reply_create$DARWIN"]
    fn reply_create(req: Req, e: *const EntryParam, fi: *const FileInfo) -> c_int;
    #[link_name = "fuse_reply_attr$DARWIN"]
    fn reply_attr(req: Req, attr: *const Attr, timeout: f64) -> c_int;
    #[link_name = "fuse_reply_statfs$DARWIN"]
    fn reply_statfs(req: Req, st: *const libc::statfs) -> c_int;
    #[link_name = "fuse_add_direntry$DARWIN"]
    fn add_direntry(req: Req, buf: *mut u8, bufsize: usize, name: *const c_char, attr: *const Attr, off: i64) -> usize;
}

fn cstr(s: impl Into<Vec<u8>>) -> io::Result<CString> {
    CString::new(s).map_err(io::Error::other)
}

fn errno(e: &io::Error) -> c_int {
    e.raw_os_error().unwrap_or(libc::EIO)
}

fn ts(sec: i64, nsec: i64) -> libc::timespec {
    libc::timespec {
        tv_sec: sec as _,
        tv_nsec: nsec as _,
    }
}

fn attr_of(st: &libc::stat) -> Attr {
    Attr {
        ino: st.st_ino,
        mode: st.st_mode,
        nlink: st.st_nlink,
        uid: st.st_uid,
        gid: st.st_gid,
        rdev: st.st_rdev,
        atime: ts(st.st_atime, st.st_atime_nsec),
        mtime: ts(st.st_mtime, st.st_mtime_nsec),
        ctime: ts(st.st_ctime, st.st_ctime_nsec),
        btime: ts(st.st_birthtime, st.st_birthtime_nsec),
        bkuptime: ts(0, 0),
        size: st.st_size,
        blocks: st.st_blocks,
        blksize: st.st_blksize,
        flags: st.st_flags,
        reserved: [0; 8],
    }
}

fn stat_of(a: &Attr) -> libc::stat {
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    st.st_ino = a.ino;
    st.st_mode = a.mode;
    st.st_nlink = a.nlink;
    st.st_uid = a.uid;
    st.st_gid = a.gid;
    st.st_rdev = a.rdev;
    st.st_atime = a.atime.tv_sec as _;
    st.st_atime_nsec = a.atime.tv_nsec as _;
    st.st_mtime = a.mtime.tv_sec as _;
    st.st_mtime_nsec = a.mtime.tv_nsec as _;
    st.st_ctime = a.ctime.tv_sec as _;
    st.st_ctime_nsec = a.ctime.tv_nsec as _;
    st.st_birthtime = a.btime.tv_sec as _;
    st.st_birthtime_nsec = a.btime.tv_nsec as _;
    st.st_size = a.size;
    st.st_blocks = a.blocks;
    st.st_blksize = a.blksize;
    st.st_flags = a.flags;
    st
}

fn entry_of(e: fsapi::Entry) -> EntryParam {
    EntryParam {
        ino: e.inode,
        generation: e.generation,
        attr: attr_of(&e.attr),
        attr_timeout: e.attr_timeout.as_secs_f64(),
        entry_timeout: e.entry_timeout.as_secs_f64(),
    }
}

fn lock_of(l: &libc::flock) -> LockRange {
    let start = l.l_start as u64;
    let end = if l.l_len == 0 {
        u64::MAX >> 1
    } else {
        start + l.l_len as u64 - 1
    };
    let kind = match l.l_type as i32 {
        t if t == libc::F_RDLCK as i32 => LockKind::Read,
        t if t == libc::F_WRLCK as i32 => LockKind::Write,
        _ => LockKind::Unlock,
    };
    LockRange {
        start,
        end,
        kind,
        pid: l.l_pid as u32,
    }
}

fn lock_to(l: LockRange) -> libc::flock {
    let mut f: libc::flock = unsafe { std::mem::zeroed() };
    f.l_start = l.start as _;
    f.l_len = if l.end >= u64::MAX >> 1 {
        0
    } else {
        (l.end - l.start + 1) as _
    };
    f.l_pid = l.pid as _;
    f.l_type = match l.kind {
        LockKind::Read => libc::F_RDLCK,
        LockKind::Write => libc::F_WRLCK,
        LockKind::Unlock => libc::F_UNLCK,
    } as _;
    f.l_whence = libc::SEEK_SET as _;
    f
}

unsafe fn ctx(req: Req) -> fsapi::Context {
    let c = &*fuse_req_ctx(req);
    fsapi::Context {
        uid: c.uid,
        gid: c.gid,
        pid: c.pid,
    }
}

unsafe fn fs<'a>(req: Req) -> &'a GrpcFs {
    &*(fuse_req_userdata(req) as *const GrpcFs)
}

unsafe fn fh_of(fi: *mut FileInfo) -> Option<u64> {
    if fi.is_null() { None } else { Some((*fi).fh) }
}

/// The handle of a request whose file info may be NULL (libfuse passes NULL for some fsync calls).
unsafe fn fh_or_zero(fi: *mut FileInfo) -> u64 {
    fh_of(fi).unwrap_or(0)
}

/// Stores the open handle and the FOPEN_* options in the reply's file info.
unsafe fn set_open(fi: *mut FileInfo, handle: Option<u64>, o: OpenOptions) {
    let mut bits = 0;
    if o.contains(OpenOptions::DIRECT_IO) {
        bits |= FI_DIRECT_IO;
    }
    if o.contains(OpenOptions::KEEP_CACHE) {
        bits |= FI_KEEP_CACHE;
    }
    if o.contains(OpenOptions::NONSEEKABLE) {
        bits |= 1 << 4;
    }
    if o.contains(OpenOptions::CACHE_DIR) {
        bits |= FI_CACHE_READDIR;
    }
    (*fi).fh = handle.unwrap_or(0);
    (*fi).bits = bits;
}

unsafe fn fail(req: Req, e: io::Error) {
    fuse_reply_err(req, errno(&e));
}

unsafe fn reply_unit(req: Req, r: io::Result<()>) {
    match r {
        Ok(()) => {
            fuse_reply_err(req, 0);
        }
        Err(e) => fail(req, e),
    }
}

unsafe fn reply_entry_result(req: Req, r: io::Result<fsapi::Entry>) {
    match r {
        Ok(e) => {
            reply_entry(req, &entry_of(e));
        }
        Err(e) => fail(req, e),
    }
}

unsafe fn reply_attr_result(req: Req, r: io::Result<(libc::stat, std::time::Duration)>) {
    match r {
        Ok((st, t)) => {
            reply_attr(req, &attr_of(&st), t.as_secs_f64());
        }
        Err(e) => fail(req, e),
    }
}

unsafe fn reply_xattr_result(req: Req, r: io::Result<XattrBuf>) {
    match r {
        Ok(XattrBuf::Data(v)) => reply_data(req, &v),
        Ok(XattrBuf::Count(n)) => {
            fuse_reply_xattr(req, n as usize);
        }
        Err(e) => {
            fuse_reply_err(req, errno(&e));
        }
    };
}

unsafe extern "C" fn op_init(ud: *mut c_void, conn: *mut ConnInfo) {
    // libfuse keeps the negotiated INIT flags; the neutral init only sees what the kernel offers
    let fs = &*(ud as *const GrpcFs);
    let _ = fs.init(fsapi::FsOptions::from_bits_truncate((*conn).capable as u64));
}

unsafe extern "C" fn op_destroy(ud: *mut c_void) {
    (&*(ud as *const GrpcFs)).destroy();
}

unsafe extern "C" fn op_lookup(req: Req, parent: u64, name: *const c_char) {
    let r = fs(req).lookup(ctx(req), parent, CStr::from_ptr(name));
    reply_entry_result(req, r);
}

unsafe extern "C" fn op_forget(req: Req, ino: u64, n: u64) {
    fs(req).forget(ctx(req), ino, n);
    fuse_reply_none(req);
}

unsafe extern "C" fn op_getattr(req: Req, ino: u64, fi: *mut FileInfo) {
    let r = fs(req).getattr(ctx(req), ino, fh_of(fi));
    reply_attr_result(req, r);
}

unsafe extern "C" fn op_setattr(req: Req, ino: u64, attr: *mut Attr, to_set: c_int, fi: *mut FileInfo) {
    let r = fs(req).setattr(
        ctx(req),
        ino,
        stat_of(&*attr),
        fh_of(fi),
        SetattrValid::from_bits_truncate(to_set as u32),
    );
    reply_attr_result(req, r);
}

unsafe extern "C" fn op_readlink(req: Req, ino: u64) {
    match fs(req).readlink(ctx(req), ino) {
        Ok(v) => reply_data(req, &v),
        Err(e) => {
            fuse_reply_err(req, errno(&e));
        }
    };
}

unsafe extern "C" fn op_mknod(req: Req, parent: u64, name: *const c_char, mode: u16, rdev: i32) {
    let umask = (*fuse_req_ctx(req)).umask;
    let r = fs(req).mknod(
        ctx(req),
        parent,
        CStr::from_ptr(name),
        mode as u32,
        rdev as u32,
        umask,
        Extensions,
    );
    reply_entry_result(req, r);
}

unsafe extern "C" fn op_mkdir(req: Req, parent: u64, name: *const c_char, mode: u16) {
    let umask = (*fuse_req_ctx(req)).umask;
    let r = fs(req).mkdir(ctx(req), parent, CStr::from_ptr(name), mode as u32, umask, Extensions);
    reply_entry_result(req, r);
}

unsafe extern "C" fn op_unlink(req: Req, parent: u64, name: *const c_char) {
    let r = fs(req).unlink(ctx(req), parent, CStr::from_ptr(name));
    reply_unit(req, r);
}

unsafe extern "C" fn op_rmdir(req: Req, parent: u64, name: *const c_char) {
    let r = fs(req).rmdir(ctx(req), parent, CStr::from_ptr(name));
    reply_unit(req, r);
}

unsafe extern "C" fn op_symlink(req: Req, link: *const c_char, parent: u64, name: *const c_char) {
    let r = fs(req).symlink(ctx(req), CStr::from_ptr(link), parent, CStr::from_ptr(name), Extensions);
    reply_entry_result(req, r);
}

unsafe extern "C" fn op_rename(
    req: Req,
    parent: u64,
    name: *const c_char,
    newparent: u64,
    newname: *const c_char,
    flags: u32,
) {
    let r = fs(req).rename(
        ctx(req),
        parent,
        CStr::from_ptr(name),
        newparent,
        CStr::from_ptr(newname),
        flags,
    );
    reply_unit(req, r);
}

unsafe extern "C" fn op_link(req: Req, ino: u64, newparent: u64, newname: *const c_char) {
    let r = fs(req).link(ctx(req), ino, newparent, CStr::from_ptr(newname));
    reply_entry_result(req, r);
}

unsafe extern "C" fn op_open(req: Req, ino: u64, fi: *mut FileInfo) {
    match fs(req).open(ctx(req), ino, false, (*fi).flags as u32) {
        Ok((h, o)) => {
            set_open(fi, h, o);
            fuse_reply_open(req, fi);
        }
        Err(e) => fail(req, e),
    }
}

unsafe extern "C" fn op_create(req: Req, parent: u64, name: *const c_char, mode: u16, fi: *mut FileInfo) {
    let umask = (*fuse_req_ctx(req)).umask;
    match fs(req).create(
        ctx(req),
        parent,
        CStr::from_ptr(name),
        mode as u32,
        false,
        (*fi).flags as u32,
        umask,
        Extensions,
    ) {
        Ok((e, h, o)) => {
            set_open(fi, h, o);
            reply_create(req, &entry_of(e), fi);
        }
        Err(e) => fail(req, e),
    }
}

unsafe extern "C" fn op_read(req: Req, ino: u64, size: usize, off: i64, fi: *mut FileInfo) {
    let mut buf = Vec::with_capacity(size);
    let r = fs(req).read(
        ctx(req),
        ino,
        (*fi).fh,
        &mut buf,
        size as u32,
        off as u64,
        Some((*fi).lock_owner),
        (*fi).flags as u32,
    );
    match r {
        Ok(_) => reply_data(req, &buf),
        Err(e) => fail(req, e),
    }
}

unsafe extern "C" fn op_write(req: Req, ino: u64, data: *const u8, size: usize, off: i64, fi: *mut FileInfo) {
    let data = std::slice::from_raw_parts(data, size);
    let r = fs(req).write(
        ctx(req),
        ino,
        (*fi).fh,
        data,
        size as u32,
        off as u64,
        Some((*fi).lock_owner),
        (*fi).bits & FI_WRITEPAGE != 0,
        false,
        (*fi).flags as u32,
    );
    match r {
        Ok(n) => {
            fuse_reply_write(req, n);
        }
        Err(e) => fail(req, e),
    }
}

unsafe extern "C" fn op_flush(req: Req, ino: u64, fi: *mut FileInfo) {
    let r = fs(req).flush(ctx(req), ino, (*fi).fh, (*fi).lock_owner);
    reply_unit(req, r);
}

unsafe extern "C" fn op_release(req: Req, ino: u64, fi: *mut FileInfo) {
    let r = fs(req).release(
        ctx(req),
        ino,
        (*fi).flags as u32,
        (*fi).fh,
        (*fi).bits & FI_FLUSH != 0,
        (*fi).bits & FI_FLOCK_RELEASE != 0,
        Some((*fi).lock_owner),
    );
    reply_unit(req, r);
}

unsafe extern "C" fn op_fsync(req: Req, ino: u64, datasync: c_int, fi: *mut FileInfo) {
    let r = fs(req).fsync(ctx(req), ino, datasync != 0, fh_or_zero(fi));
    reply_unit(req, r);
}

unsafe extern "C" fn op_fsyncdir(req: Req, ino: u64, datasync: c_int, fi: *mut FileInfo) {
    let r = fs(req).fsyncdir(ctx(req), ino, datasync != 0, fh_or_zero(fi));
    reply_unit(req, r);
}

unsafe extern "C" fn op_opendir(req: Req, ino: u64, fi: *mut FileInfo) {
    match fs(req).opendir(ctx(req), ino, (*fi).flags as u32) {
        Ok((h, o)) => {
            set_open(fi, h, o);
            fuse_reply_open(req, fi);
        }
        Err(e) => fail(req, e),
    }
}

unsafe extern "C" fn op_releasedir(req: Req, ino: u64, fi: *mut FileInfo) {
    let r = fs(req).releasedir(ctx(req), ino, (*fi).flags as u32, (*fi).fh);
    reply_unit(req, r);
}

unsafe extern "C" fn op_readdir(req: Req, ino: u64, size: usize, off: i64, fi: *mut FileInfo) {
    let mut buf = vec![0u8; size];
    let mut used = 0;
    let r = fs(req).readdir(
        ctx(req),
        ino,
        (*fi).fh,
        size as u32,
        off as u64,
        |e: fsapi::DirEntry| {
            let name = CString::new(e.name).map_err(|_| io::Error::from_raw_os_error(libc::EIO))?;
            // the kernel's d_type is the S_IFMT field shifted by 12 (DT_DIR = 4, DT_REG = 8 on Darwin too)
            let attr = Attr {
                mode: (e.type_ << 12) as u16,
                ino: e.ino,
                ..unsafe { std::mem::zeroed() }
            };
            let room = size - used;
            let need = unsafe {
                add_direntry(
                    req,
                    buf.as_mut_ptr().add(used),
                    room,
                    name.as_ptr(),
                    &attr,
                    e.offset as i64,
                )
            };
            if need > room {
                // full: GrpcFs stops at a 0 and the kernel asks again with the offset of the last entry it got
                return Ok(0);
            }
            used += need;
            Ok(need)
        },
    );
    match r {
        Ok(()) => {
            reply_data(req, &buf[..used]);
        }
        Err(e) => fail(req, e),
    }
}

unsafe extern "C" fn op_setxattr(
    req: Req,
    ino: u64,
    name: *const c_char,
    value: *const u8,
    size: usize,
    flags: c_int,
    position: u32,
) {
    if position != 0 {
        fuse_reply_err(req, libc::EINVAL);
        return;
    }
    let value = std::slice::from_raw_parts(value, size);
    let r = fs(req).setxattr(ctx(req), ino, CStr::from_ptr(name), value, flags as u32);
    reply_unit(req, r);
}

unsafe extern "C" fn op_getxattr(req: Req, ino: u64, name: *const c_char, size: usize, position: u32) {
    if position != 0 {
        fuse_reply_err(req, libc::EINVAL);
        return;
    }
    let r = fs(req).getxattr(ctx(req), ino, CStr::from_ptr(name), size as u32);
    reply_xattr_result(req, r);
}

unsafe extern "C" fn op_listxattr(req: Req, ino: u64, size: usize) {
    let r = fs(req).listxattr(ctx(req), ino, size as u32);
    reply_xattr_result(req, r);
}

unsafe extern "C" fn op_removexattr(req: Req, ino: u64, name: *const c_char) {
    let r = fs(req).removexattr(ctx(req), ino, CStr::from_ptr(name));
    reply_unit(req, r);
}

unsafe extern "C" fn op_access(req: Req, ino: u64, mask: c_int) {
    let r = fs(req).access(ctx(req), ino, mask as u32);
    reply_unit(req, r);
}

unsafe extern "C" fn op_statfs(req: Req, ino: u64) {
    match fs(req).statfs(ctx(req), ino) {
        Ok(v) => {
            let mut s: libc::statfs = std::mem::zeroed();
            s.f_bsize = v.f_bsize as _;
            s.f_iosize = v.f_bsize as _;
            s.f_blocks = v.f_blocks as _;
            s.f_bfree = v.f_bfree as _;
            s.f_bavail = v.f_bavail as _;
            s.f_files = v.f_files as _;
            s.f_ffree = v.f_ffree as _;
            reply_statfs(req, &s);
        }
        Err(e) => fail(req, e),
    }
}

unsafe extern "C" fn op_getlk(req: Req, ino: u64, fi: *mut FileInfo, lock: *mut libc::flock) {
    let r = fs(req).getlk(ctx(req), ino, (*fi).fh, (*fi).lock_owner, lock_of(&*lock), 0);
    match r {
        Ok(l) => {
            fuse_reply_lock(req, &lock_to(l));
        }
        Err(e) => fail(req, e),
    }
}

unsafe extern "C" fn op_setlk(req: Req, ino: u64, fi: *mut FileInfo, lock: *mut libc::flock, sleep: c_int) {
    let (f, owner, l) = (fs(req), (*fi).lock_owner, lock_of(&*lock));
    let r = if sleep != 0 {
        f.setlkw(ctx(req), ino, (*fi).fh, owner, l, 0)
    } else {
        f.setlk(ctx(req), ino, (*fi).fh, owner, l, 0)
    };
    reply_unit(req, r);
}

unsafe extern "C" fn op_flock(req: Req, ino: u64, fi: *mut FileInfo, op: c_int) {
    const LOCK_EX: c_int = 2;
    const LOCK_NB: c_int = 4;
    const LOCK_UN: c_int = 8;
    let kind = if op & LOCK_UN != 0 {
        LockKind::Unlock
    } else if op & LOCK_EX != 0 {
        LockKind::Write
    } else {
        LockKind::Read
    };
    let c = ctx(req);
    let l = LockRange {
        start: 0,
        end: u64::MAX >> 1,
        kind,
        pid: c.pid as u32,
    };
    let f = fs(req);
    let r = if op & LOCK_NB != 0 {
        f.setlk(c, ino, (*fi).fh, (*fi).lock_owner, l, fsapi::fuse::LK_FLOCK)
    } else {
        f.setlkw(c, ino, (*fi).fh, (*fi).lock_owner, l, fsapi::fuse::LK_FLOCK)
    };
    reply_unit(req, r);
}

unsafe extern "C" fn op_fallocate(req: Req, ino: u64, mode: c_int, off: i64, len: i64, fi: *mut FileInfo) {
    let r = fs(req).fallocate(ctx(req), ino, (*fi).fh, mode as u32, off as u64, len as u64);
    reply_unit(req, r);
}

unsafe extern "C" fn op_lseek(req: Req, ino: u64, off: i64, whence: c_int, fi: *mut FileInfo) {
    match fs(req).lseek(ctx(req), ino, (*fi).fh, off as u64, whence as u32) {
        Ok(pos) => {
            fuse_reply_lseek(req, pos as i64);
        }
        Err(e) => fail(req, e),
    }
}

/// A mounted session: libfuse's lowlevel session with the Darwin ABI, served by libfuse's own loop.
pub struct Session {
    se: *mut c_void,
    _fs: Arc<GrpcFs>,
}

// libfuse's exit and unmount may be called from another thread while the loop runs (that is the signal path)
unsafe impl Send for Session {}
unsafe impl Sync for Session {}

impl Session {
    pub fn mount(
        mountpoint: &Path,
        fsname: &str,
        subtype: &str,
        readonly: bool,
        allow_other: bool,
        fs: Arc<GrpcFs>,
    ) -> io::Result<Session> {
        let mut opts = format!("backend=fskit,fsname={fsname},subtype={subtype},nodev,nosuid");
        if readonly {
            opts.push_str(",ro");
        }
        if allow_other {
            opts.push_str(",allow_other,default_permissions");
        }
        let strings = [cstr("bloom")?, cstr("-o")?, cstr(opts)?];
        let mut argv: Vec<*mut c_char> = strings.iter().map(|s| s.as_ptr() as *mut c_char).collect();
        argv.push(std::ptr::null_mut());
        let mut args = FuseArgs {
            argc: strings.len() as c_int,
            argv: argv.as_mut_ptr(),
            allocated: 0,
        };

        let mut ops = Ops {
            init: Some(op_init),
            destroy: Some(op_destroy),
            lookup: Some(op_lookup),
            forget: Some(op_forget),
            getattr: Some(op_getattr),
            setattr: Some(op_setattr),
            readlink: Some(op_readlink),
            mknod: Some(op_mknod),
            mkdir: Some(op_mkdir),
            unlink: Some(op_unlink),
            rmdir: Some(op_rmdir),
            symlink: Some(op_symlink),
            rename: Some(op_rename),
            link: Some(op_link),
            open: Some(op_open),
            read: Some(op_read),
            write: Some(op_write),
            flush: Some(op_flush),
            release: Some(op_release),
            fsync: Some(op_fsync),
            opendir: Some(op_opendir),
            readdir: Some(op_readdir),
            releasedir: Some(op_releasedir),
            fsyncdir: Some(op_fsyncdir),
            statfs: Some(op_statfs),
            setxattr: Some(op_setxattr),
            getxattr: Some(op_getxattr),
            listxattr: Some(op_listxattr),
            removexattr: Some(op_removexattr),
            access: Some(op_access),
            create: Some(op_create),
            fallocate: Some(op_fallocate),
            lseek: Some(op_lseek),
            ..Ops::default()
        };
        // the lock operations exist only when the filesystem has locks: libfuse negotiates the lock flags from them
        if fs.supports_locks() {
            ops.getlk = Some(op_getlk);
            ops.setlk = Some(op_setlk);
            ops.flock = Some(op_flock);
        }
        let mut version = LibfuseVersion {
            major: 3,
            minor: 18,
            hotfix: 3,
            flags: 1,
        };
        let userdata = Arc::as_ptr(&fs) as *mut c_void;
        let se =
            unsafe { fuse_session_new_versioned(&mut args, &ops, std::mem::size_of::<Ops>(), &mut version, userdata) };
        if se.is_null() {
            return Err(io::Error::last_os_error());
        }
        let session = Session { se, _fs: fs };
        let mp = cstr(mountpoint.as_os_str().as_bytes())?;
        if unsafe { fuse_session_mount(se, mp.as_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(session)
    }

    /// Serves the mount with up to `threads` request threads until it ends (unmount, or `wake` followed by `umount`).
    pub fn run(&self, threads: u32) -> io::Result<()> {
        let cfg = unsafe { fuse_loop_cfg_create() };
        unsafe { fuse_loop_cfg_set_max_threads(cfg, threads) };
        let r = unsafe { fuse_session_loop_mt_312(self.se, cfg) };
        unsafe { fuse_loop_cfg_destroy(cfg) };
        match r {
            0 => Ok(()),
            r => Err(io::Error::other(format!("fuse_session_loop_mt: {r}"))),
        }
    }

    pub fn wake(&self) {
        unsafe { fuse_session_exit(self.se) }
    }

    pub fn umount(&self) {
        unsafe { fuse_session_unmount(self.se) }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        unsafe {
            fuse_session_unmount(self.se);
            fuse_session_destroy(self.se);
        }
    }
}
