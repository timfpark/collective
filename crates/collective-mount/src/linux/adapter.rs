//! FUSE translation only. All requests that can return names, attributes
//! or data pass through the same owner and delivery gate as the double.

use std::ffi::OsStr;
use std::io::{self, Write};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use collective_fs::draft::directory::EntryKind;
use fuser::{
    AccessFlags, CopyFileRangeFlags, Errno, FallocateFlags, FileAttr, FileHandle, FileType,
    Filesystem, FopenFlags, Generation, INodeNo, InitFlags, KernelConfig, LockOwner, Mode,
    Notifier, OpenFlags, Owner, RenameFlags, ReplyAttr, ReplyCopyFileRange, ReplyCreate, ReplyData,
    ReplyDirectory, ReplyDirectoryPlus, ReplyEmpty, ReplyEntry, ReplyOpen, ReplyStatfs, ReplyWrite,
    ReplyXattr, Request, RequestId, SecurityContext, SetAttr, WriteFlags, XattrFlags,
};
use rustix::fs::OFlags;

use crate::view::MISS_TTL;
use crate::{Attributes, Error, Invalidation, MAX_READ, MAX_READAHEAD, Operation, Reply, View};

const TTL: Duration = Duration::from_secs(1);

pub(super) struct Adapter {
    pub view: Arc<View>,
    pub gid: u32,
}

fn errno(error: Error) -> Errno {
    match error {
        Error::Absent | Error::NotJoined => Errno::ENOENT,
        Error::Unavailable => Errno::EHOSTUNREACH,
        Error::Corrupt | Error::Malformed | Error::Invalidation => Errno::EIO,
        Error::Unsupported => Errno::EOPNOTSUPP,
        Error::Invalid => Errno::EINVAL,
        Error::TooLong => Errno::ENAMETOOLONG,
        Error::Overflow => Errno::EOVERFLOW,
        Error::IsDirectory => Errno::EISDIR,
        Error::NotDirectory => Errno::ENOTDIR,
        Error::ReadOnly => Errno::EROFS,
        Error::Denied => Errno::EACCES,
        Error::Busy => Errno::EAGAIN,
        Error::TimedOut => Errno::ETIMEDOUT,
        Error::Interrupted => Errno::EINTR,
        Error::Stale => Errno::ESTALE,
    }
}

pub(super) fn invalidate(notifier: &Notifier, event: Invalidation) -> io::Result<()> {
    let result = match event {
        Invalidation::Entry(parent, name) => notifier.inval_entry(INodeNo(parent), name.as_ref()),
        Invalidation::Inode(id) => notifier.inval_inode(INodeNo(id), 0, -1),
    };
    match result {
        // FORGET or a prior eviction can win the race.
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        other => other,
    }
}

fn file_type(kind: EntryKind) -> FileType {
    match kind {
        EntryKind::File => FileType::RegularFile,
        EntryKind::Directory => FileType::Directory,
    }
}

impl Adapter {
    fn call(&self, req: &Request, op: Operation<'_>, deliver: impl FnOnce(crate::Result<Reply>)) {
        let Some(uid) = req.uid() else {
            return deliver(Err(Error::Denied));
        };
        self.view.dispatch_from(
            uid,
            req.request_id().0,
            req.pid() != std::process::id(),
            op,
            deliver,
        );
    }

    fn attr(&self, attr: Attributes) -> FileAttr {
        let dir = attr.kind == EntryKind::Directory;
        FileAttr {
            ino: INodeNo(attr.node),
            size: attr.size,
            blocks: attr.size.div_ceil(512),
            atime: UNIX_EPOCH,
            mtime: UNIX_EPOCH,
            ctime: UNIX_EPOCH,
            crtime: UNIX_EPOCH,
            kind: file_type(attr.kind),
            perm: if dir { 0o500 } else { 0o400 },
            nlink: if dir { 2 } else { 1 },
            uid: self.view.uid,
            gid: self.gid,
            rdev: 0,
            blksize: 4096,
            flags: 0,
        }
    }

    fn open_node(
        &self,
        req: &Request,
        node: INodeNo,
        kind: EntryKind,
        flags: OpenFlags,
        reply: ReplyOpen,
    ) {
        let flags = OFlags::from_bits_retain(flags.0 as u32);
        let writing = flags
            .intersects(OFlags::ACCMODE | OFlags::APPEND | OFlags::CREATE | OFlags::TRUNC)
            || flags.contains(OFlags::TMPFILE);
        self.call(
            req,
            Operation::Open {
                node: node.0,
                kind,
                writing,
            },
            |result| match result {
                Ok(Reply::Opened(id)) => {
                    // Cached reads (including page faults) on an immutable inode.
                    // Never opt into direct I/O, writeback or cached readdir lists.
                    let flags = if kind == EntryKind::File {
                        FopenFlags::FOPEN_KEEP_CACHE | FopenFlags::FOPEN_NOFLUSH
                    } else {
                        FopenFlags::empty()
                    };
                    reply.opened(FileHandle(id), flags);
                }
                Err(error) => reply.error(errno(error)),
                _ => unreachable!(),
            },
        );
    }

    fn close(&self, ino: INodeNo, fh: FileHandle, reply: ReplyEmpty) {
        // Linux sends RELEASE and RELEASEDIR with nocreds, like FORGET.
        // They can only discard an exact handle, never authorize a read.
        match self.view.release(ino.0, fh.0) {
            Ok(()) => reply.ok(),
            Err(error) => reply.error(errno(error)),
        }
    }
}

// Route even probes that need no data through the account and rate checks.
macro_rules! refuse {
    ($op:ident; $($method:ident($($arg:ty),*) => $reply:ty;)*) => {$(
        fn $method(&self, req: &Request, $(_: $arg,)* reply: $reply) {
            self.call(req, Operation::$op, |result| reply.error(errno(result.unwrap_err())));
        }
    )*};
}

impl Filesystem for Adapter {
    fn init(&mut self, _: &Request, config: &mut KernelConfig) -> io::Result<()> {
        config
            .remove_capabilities(InitFlags::FUSE_DO_READDIRPLUS | InitFlags::FUSE_READDIRPLUS_AUTO);
        config
            .set_max_write(MAX_READ)
            .map_err(|_| io::Error::other("FUSE page limit"))?;
        config
            .set_max_background(self.view.limits.concurrency as u16)
            .map_err(|_| io::Error::other("FUSE background limit"))?;
        let mut ahead = self.view.limits.max_readahead(MAX_READAHEAD);
        // fuser rejects zero; Linux 6.8 divides this byte count by PAGE_SIZE.
        // A one-byte ceiling negotiates zero pages for the no-read-ahead arm.
        if let Err(ceiling) = config.set_max_readahead(ahead.max(1)) {
            ahead = self.view.limits.max_readahead(ceiling);
            config
                .set_max_readahead(ahead)
                .map_err(|_| io::Error::other("FUSE read-ahead limit"))?;
        }
        if self.view.limits.read_ahead && ahead < 4096 {
            return Err(io::Error::other("kernel declined read-ahead"));
        }
        if let Some(trace) = &mut self.view.lock().trace {
            trace.negotiated_read_ahead = Some(ahead);
        }
        writeln!(
            io::stderr(),
            "FUSE max_read={MAX_READ} max_readahead={ahead} READDIRPLUS=off"
        )
    }

    fn interrupt(&self, _: &Request, id: RequestId) -> Result<(), Errno> {
        if self.view.interrupt(id.0) {
            Ok(())
        } else {
            Err(Errno::EAGAIN)
        }
    }

    fn lookup(&self, req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        self.call(
            req,
            Operation::Lookup {
                parent: parent.0,
                name: name.as_bytes(),
            },
            |result| match result {
                Ok(Reply::Attributes(attr)) => {
                    reply.entry(&TTL, &self.attr(attr), Generation(attr.node))
                }
                Err(Error::Absent) => {
                    // A zero node ID is a cacheable negative entry, never an empty file.
                    let absent = Attributes {
                        node: 0,
                        kind: EntryKind::File,
                        size: 0,
                    };
                    reply.entry(&MISS_TTL, &self.attr(absent), Generation(0));
                }
                Err(error) => reply.error(errno(error)),
                _ => unreachable!(),
            },
        );
    }

    fn forget(&self, _: &Request, ino: INodeNo, count: u64) {
        self.view.forget(ino.0, count);
    }

    fn getattr(&self, req: &Request, ino: INodeNo, fh: Option<FileHandle>, reply: ReplyAttr) {
        self.call(
            req,
            Operation::Attr {
                node: ino.0,
                handle: fh.map(|h| h.0),
            },
            |result| match result {
                Ok(Reply::Attributes(attr)) => reply.attr(&TTL, &self.attr(attr)),
                Err(error) => reply.error(errno(error)),
                _ => unreachable!(),
            },
        );
    }

    fn access(&self, req: &Request, ino: INodeNo, mask: AccessFlags, reply: ReplyEmpty) {
        let op = if mask.contains(AccessFlags::W_OK) {
            Operation::Mutation
        } else {
            Operation::Attr {
                node: ino.0,
                handle: None,
            }
        };
        self.call(req, op, |result| match result {
            Ok(Reply::Attributes(attr))
                if attr.kind == EntryKind::File && mask.contains(AccessFlags::X_OK) =>
            {
                reply.error(Errno::EACCES)
            }
            Ok(_) => reply.ok(),
            Err(error) => reply.error(errno(error)),
        });
    }

    fn statfs(&self, req: &Request, ino: INodeNo, reply: ReplyStatfs) {
        self.call(
            req,
            Operation::Attr {
                node: ino.0,
                handle: None,
            },
            |result| match result {
                Ok(_) => reply.statfs(0, 0, 0, 0, 0, 4096, 255, 4096),
                Err(error) => reply.error(errno(error)),
            },
        );
    }

    fn open(&self, req: &Request, ino: INodeNo, flags: OpenFlags, _: bool, reply: ReplyOpen) {
        self.open_node(req, ino, EntryKind::File, flags, reply);
    }

    fn opendir(&self, req: &Request, ino: INodeNo, flags: OpenFlags, reply: ReplyOpen) {
        self.open_node(req, ino, EntryKind::Directory, flags, reply);
    }

    fn readdir(
        &self,
        req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        mut reply: ReplyDirectory,
    ) {
        self.call(
            req,
            Operation::List {
                node: ino.0,
                handle: fh.0,
                position: offset,
            },
            |result| {
                let result = result.and_then(|entry| {
                    let Reply::Directory(list) = entry else {
                        unreachable!()
                    };
                    // Names and declared kinds only. LOOKUP assigns a real inode.
                    list.fill(|name, kind, cookie| {
                        !reply.add(INodeNo(u64::MAX), cookie, file_type(kind), name)
                    })
                });
                match result {
                    Ok(()) => reply.ok(),
                    Err(error) => reply.error(errno(error)),
                }
            },
        );
    }

    fn read(
        &self,
        req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        size: u32,
        _: OpenFlags,
        _: Option<LockOwner>,
        reply: ReplyData,
    ) {
        self.call(
            req,
            Operation::Read {
                node: ino.0,
                handle: fh.0,
                offset,
                count: size,
            },
            |result| match result {
                Ok(Reply::Bytes(bytes)) => reply.data(&bytes),
                Err(error) => reply.error(errno(error)),
                _ => unreachable!(),
            },
        );
    }

    fn release(
        &self,
        _: &Request,
        ino: INodeNo,
        fh: FileHandle,
        _: OpenFlags,
        _: Option<LockOwner>,
        _: bool,
        reply: ReplyEmpty,
    ) {
        self.close(ino, fh, reply);
    }

    fn releasedir(
        &self,
        _: &Request,
        ino: INodeNo,
        fh: FileHandle,
        _: OpenFlags,
        reply: ReplyEmpty,
    ) {
        self.close(ino, fh, reply);
    }

    refuse! { Mutation;
        setattr(INodeNo, SetAttr, Option<FileHandle>, bool) => ReplyAttr;
        mknod(INodeNo, &OsStr, FileType, Mode, Mode, u32, Owner, &[SecurityContext<'_>]) => ReplyEntry;
        mkdir(INodeNo, &OsStr, Mode, Mode, Owner, &[SecurityContext<'_>]) => ReplyEntry;
        unlink(INodeNo, &OsStr) => ReplyEmpty;
        rmdir(INodeNo, &OsStr) => ReplyEmpty;
        symlink(INodeNo, &OsStr, &Path, Owner, &[SecurityContext<'_>]) => ReplyEntry;
        rename(INodeNo, &OsStr, INodeNo, &OsStr, RenameFlags, Option<Owner>) => ReplyEmpty;
        link(INodeNo, INodeNo, &OsStr) => ReplyEntry;
        write(INodeNo, FileHandle, u64, &[u8], WriteFlags, OpenFlags, Option<LockOwner>) => ReplyWrite;
        setxattr(INodeNo, &OsStr, &[u8], XattrFlags, u32, bool) => ReplyEmpty;
        removexattr(INodeNo, &OsStr) => ReplyEmpty;
        create(INodeNo, &OsStr, Mode, Mode, OpenFlags, bool, Owner, &[SecurityContext<'_>]) => ReplyCreate;
        tmpfile(INodeNo, Mode, Mode, OpenFlags, bool, Owner, &[SecurityContext<'_>]) => ReplyCreate;
        fallocate(INodeNo, FileHandle, u64, u64, FallocateFlags) => ReplyEmpty;
        copy_file_range(INodeNo, FileHandle, u64, INodeNo, FileHandle, u64, u64, CopyFileRangeFlags) => ReplyCopyFileRange;
    }
    refuse! { Unsupported;
        readlink(INodeNo) => ReplyData;
        readdirplus(INodeNo, FileHandle, u64) => ReplyDirectoryPlus;
        getxattr(INodeNo, &OsStr, u32) => ReplyXattr;
        listxattr(INodeNo, u32) => ReplyXattr;
    }
}
