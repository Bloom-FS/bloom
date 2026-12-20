//! macOS mount through the libfuse 2.9 lowlevel API of fuse-t 1.2.9. fuse-t serves the mount over a local NFS server, so there is
//! no kernel extension and no FSKit. Same callbacks as \`macfuse.rs\` (which targets macFUSE 5 through libfuse 3), with the ABI
//! of fuse-t: \`struct stat\` replaces the Darwin attribute struct, and the operations table and \`fuse_file_info\` are bound by
//! hand. Sizes and offsets are checked at compile time against the values probed from fuse-t's headers.
//! Selected at build time by \`BLOOM_MACOS_FUSE\` (see build.rs); the default on macOS.
use crate::GrpcFs;
use crate::fsapi::{self, Extensions, FileSystem, LockKind, LockRange, OpenOptions, SetattrValid, XattrBuf};
use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

type Req = *mut c_void;
type Placeholder = Option<unsafe extern "C" fn()>;

/// \`struct fuse_entry_param\` (176 bytes)
#[repr(C)]
#[derive(Clone, Copy)]
struct EntryParam {
    ino: u64,
    generation: u64,
    attr: libc::stat,
    attr_timeout: f64,
    entry_timeout: f64,
}

/// \`struct fuse_file_info\` (40 bytes). \`bits\` holds direct_io (bit 0), keep_cache (1), flush (2), nonseekable (3) and
/// flock_release (4); \`writepage\` is a separate int.
#[repr(C)]
struct FileInfo {
    flags: c_int,
    fh_old: u64,
    writepage: c_int,
    bits: u32,
    fh: u64,
    lock_owner: u64,
}
const FI_DIRECT_IO: u32 = 1 << 0;
const FI_KEEP_CACHE: u32 = 1 << 1;
const FI_FLUSH: u32 = 1 << 2;
const FI_NONSEEKABLE: u32 = 1 << 3;
const FI_FLOCK_RELEASE: u32 = 1 << 4;

/// \`struct fuse_ctx\`
#[repr(C)]
struct FuseCtx {
    uid: u32,
    gid: u32,
    pid: c_int,
    umask: u32,
}

/// \`struct fuse_args\`
#[repr(C)]
struct FuseArgs {
    argc: c_int,
    argv: *mut *mut c_char,
    allocated: c_int,
}

/// \`struct fuse_conn_info\`: only \`capable\`, at offset 24, is read.
#[repr(C)]
struct ConnInfo {
    _prefix: [u32; 6],
    capable: u32,
}

/// \`struct fuse_lowlevel_ops\` of fuse-t, Apple layout (49 slots). The operations this client does not implement stay NULL.
#[repr(C)]
#[derive(Default)]
struct Ops {
    init: Option<unsafe extern "C" fn(*mut c_void, *mut ConnInfo)>,
    destroy: Option<unsafe extern "C" fn(*mut c_void)>,
    lookup: Option<unsafe extern "C" fn(Req, u64, *const c_char)>,
    forget: Option<unsafe extern "C" fn(Req, u64, u64)>,
    getattr: Option<unsafe extern "C" fn(Req, u64, *mut FileInfo)>,
    setattr: Option<unsafe extern "C" fn(Req, u64, *mut libc::stat, c_int, *mut FileInfo)>,
    readlink: Option<unsafe extern "C" fn(Req, u64)>,
    mknod: Option<unsafe extern "C" fn(Req, u64, *const c_char, u16, i32)>,
    mkdir: Option<unsafe extern "C" fn(Req, u64, *const c_char, u16)>,
    unlink: Option<unsafe extern "C" fn(Req, u64, *const c_char)>,
    rmdir: Option<unsafe extern "C" fn(Req, u64, *const c_char)>,
    symlink: Option<unsafe extern "C" fn(Req, *const c_char, u64, *const c_char)>,
    rename: Option<unsafe extern "C" fn(Req, u64, *const c_char, u64, *const c_char)>,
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
    reserved00: Placeholder,
    reserved01: Placeholder,
    reserved02: Placeholder,
    renamex: Placeholder,
    setvolname: Placeholder,
    exchange: Placeholder,
    getxtimes: Placeholder,
    setattr_x: Placeholder,
}

const _: () = assert!(
    std::mem::size_of::<libc::stat>() == 144
        && std::mem::size_of::<EntryParam>() == 176
        && std::mem::size_of::<FileInfo>() == 40
        && std::mem::size_of::<Ops>() == 392
        && std::mem::size_of::<ConnInfo>() == 28
);

#[link(name = "fuse-t")]
extern "C" {
    fn fuse_lowlevel_new(args: *mut FuseArgs, ops: *const Ops, size: usize, userdata: *mut c_void) -> *mut c_void;
    fn fuse_mount(mountpoint: *const c_char, args: *mut FuseArgs) -> *mut c_void;
    fn fuse_unmount(mountpoint: *const c_char, ch: *mut c_void);
    fn fuse_session_add_chan(se: *mut c_void, ch: *mut c_void);
    fn fuse_session_remove_chan(ch: *mut c_void);
    fn fuse_session_loop(se: *mut c_void) -> c_int;
    fn fuse_session_loop_mt(se: *mut c_void) -> c_int;
    fn fuse_session_exit(se: *mut c_void);
    fn fuse_session_destroy(se: *mut c_void);
    fn fuse_req_ctx(req: Req) -> *const FuseCtx;
    fn fuse_req_userdata(req: Req) -> *mut c_void;
    fn fuse_reply_err(req: Req, errno: c_int) -> c_int;
    fn fuse_reply_none(req: Req);
    fn fuse_reply_buf(req: Req, buf: *const c_void, size: usize) -> c_int;
    fn fuse_reply_write(req: Req, count: usize) -> c_int;
    fn fuse_reply_xattr(req: Req, count: usize) -> c_int;
    fn fuse_reply_lock(req: Req, lock: *const libc::flock) -> c_int;
    fn fuse_reply_open(req: Req, fi: *const FileInfo) -> c_int;
    fn fuse_reply_entry(req: Req, e: *const EntryParam) -> c_int;
    fn fuse_reply_create(req: Req, e: *const EntryParam, fi: *const FileInfo) -> c_int;
    fn fuse_reply_attr(req: Req, attr: *const libc::stat, timeout: f64) -> c_int;
    fn fuse_reply_statfs(req: Req, st: *const libc::statvfs) -> c_int;
    fn fuse_add_direntry(
        req: Req,
        buf: *mut c_char,
        bufsize: usize,
        name: *const c_char,
        attr: *const libc::stat,
        off: i64,
    ) -> usize;
}

fn cstr(s: impl Into<Vec<u8>>) -> io::Result<CString> {
    CString::new(s).map_err(io::Error::other)
}

fn errno(e: &io::Error) -> c_int {
    e.raw_os_error().unwrap_or(libc::EIO)
}

fn entry_of(e: fsapi::Entry) -> EntryParam {
    EntryParam {
        ino: e.inode,
        generation: e.generation,
        attr: e.attr,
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
        bits |= FI_NONSEEKABLE;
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
            fuse_reply_entry(req, &entry_of(e));
        }
        Err(e) => fail(req, e),
    }
}

unsafe fn reply_attr_result(req: Req, r: io::Result<(libc::stat, std::time::Duration)>) {
    match r {
        Ok((st, t)) => {
            fuse_reply_attr(req, &st, t.as_secs_f64());
        }
        Err(e) => fail(req, e),
    }
}

unsafe fn reply_xattr_result(req: Req, r: io::Result<XattrBuf>) {
    match r {
        Ok(XattrBuf::Data(v)) => fuse_reply_buf(req, v.as_ptr().cast(), v.len()),
        Ok(XattrBuf::Count(n)) => fuse_reply_xattr(req, n as usize),
        Err(e) => fuse_reply_err(req, errno(&e)),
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

unsafe extern "C" fn op_setattr(req: Req, ino: u64, attr: *mut libc::stat, to_set: c_int, fi: *mut FileInfo) {
    let r = fs(req).setattr(
        ctx(req),
        ino,
        *attr,
        fh_of(fi),
        SetattrValid::from_bits_truncate(to_set as u32),
    );
    reply_attr_result(req, r);
}

unsafe extern "C" fn op_readlink(req: Req, ino: u64) {
    match fs(req).readlink(ctx(req), ino) {
        Ok(v) => fuse_reply_buf(req, v.as_ptr().cast(), v.len()),
        Err(e) => fuse_reply_err(req, errno(&e)),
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

unsafe extern "C" fn op_rename(req: Req, parent: u64, name: *const c_char, newparent: u64, newname: *const c_char) {
    // fuse-t's 2.9 rename carries no flags (RENAME_* arrive through renamex, which this client does not implement)
    let r = fs(req).rename(
        ctx(req),
        parent,
        CStr::from_ptr(name),
        newparent,
        CStr::from_ptr(newname),
        0,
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
            fuse_reply_create(req, &entry_of(e), fi);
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
        Ok(_) => {
            fuse_reply_buf(req, buf.as_ptr().cast(), buf.len());
        }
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
        (*fi).writepage != 0,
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
            let mut st: libc::stat = unsafe { std::mem::zeroed() };
            st.st_ino = e.ino;
            st.st_mode = (e.type_ << 12) as u16;
            let room = size - used;
            let need = unsafe {
                fuse_add_direntry(
                    req,
                    buf.as_mut_ptr().add(used).cast(),
                    room,
                    name.as_ptr(),
                    &st,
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
            fuse_reply_buf(req, buf.as_ptr().cast(), used);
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
            let mut s: libc::statvfs = std::mem::zeroed();
            s.f_bsize = v.f_bsize as _;
            s.f_frsize = v.f_bsize as _;
            s.f_blocks = v.f_blocks as _;
            s.f_bfree = v.f_bfree as _;
            s.f_bavail = v.f_bavail as _;
            s.f_files = v.f_files as _;
            s.f_ffree = v.f_ffree as _;
            fuse_reply_statfs(req, &s);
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

/// A mounted session: fuse-t's lowlevel session with its own loop, over a channel that fuse-t mounts through NFS.
pub struct Session {
    se: *mut c_void,
    ch: *mut c_void,
    mountpoint: CString,
    mounted: AtomicBool,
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
        let mut opts = format!("fsname={fsname},subtype={subtype},nodev,nosuid");
        if readonly {
            opts.push_str(",ro");
        }
        if allow_other {
            opts.push_str(",allow_other,default_permissions");
        }
        let prog = cstr("bloom")?;
        let dash_o = cstr("-o")?;
        let opts = cstr(opts)?;
        // the session takes no options of its own; the mount takes the -o string
        let mut ll_argv = [prog.as_ptr() as *mut c_char, std::ptr::null_mut()];
        let mut ll_args = FuseArgs {
            argc: 1,
            argv: ll_argv.as_mut_ptr(),
            allocated: 0,
        };
        let mut mnt_argv = [
            prog.as_ptr() as *mut c_char,
            dash_o.as_ptr() as *mut c_char,
            opts.as_ptr() as *mut c_char,
            std::ptr::null_mut(),
        ];
        let mut mnt_args = FuseArgs {
            argc: 3,
            argv: mnt_argv.as_mut_ptr(),
            allocated: 0,
        };

        let ops = Ops {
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
            ..Ops::default()
        };
        let mut ops = ops;
        // the lock operations exist only when the filesystem has locks: libfuse negotiates the lock flags from them
        if fs.supports_locks() {
            ops.getlk = Some(op_getlk);
            ops.setlk = Some(op_setlk);
            ops.flock = Some(op_flock);
        }
        let userdata = Arc::as_ptr(&fs) as *mut c_void;
        let se = unsafe { fuse_lowlevel_new(&mut ll_args, &ops, std::mem::size_of::<Ops>(), userdata) };
        if se.is_null() {
            return Err(io::Error::other("fuse_lowlevel_new failed"));
        }
        let mp = cstr(mountpoint.as_os_str().as_bytes())?;
        let ch = unsafe { fuse_mount(mp.as_ptr(), &mut mnt_args) };
        if ch.is_null() {
            let e = io::Error::last_os_error();
            unsafe { fuse_session_destroy(se) };
            return Err(e);
        }
        unsafe { fuse_session_add_chan(se, ch) };
        Ok(Session {
            se,
            ch,
            mountpoint: mp,
            mounted: AtomicBool::new(true),
            _fs: fs,
        })
    }

    /// Serves the mount until it ends (unmount, or \`wake\` followed by \`umount\`). More than one thread uses libfuse's MT loop.
    pub fn run(&self, threads: u32) -> io::Result<()> {
        let r = unsafe {
            if threads > 1 {
                fuse_session_loop_mt(self.se)
            } else {
                fuse_session_loop(self.se)
            }
        };
        match r {
            0 => Ok(()),
            r => Err(io::Error::other(format!("fuse_session_loop: {r}"))),
        }
    }

    pub fn wake(&self) {
        unsafe { fuse_session_exit(self.se) }
    }

    pub fn umount(&self) {
        if self.mounted.swap(false, Ordering::SeqCst) {
            unsafe {
                fuse_session_remove_chan(self.ch);
                fuse_unmount(self.mountpoint.as_ptr(), self.ch);
            }
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.umount();
        unsafe { fuse_session_destroy(self.se) };
    }
}
