//! Only a fresh child of the OS account runtime directory. Pin both
//! directories. Never recursively remove a tree, force or lazily unmount.

use std::fs::{self, File};
use std::io::{self, IoSliceMut};
use std::mem::MaybeUninit;
use std::os::fd::{AsFd, AsRawFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::process::{Command, Stdio};
use std::time::Duration;

use rustix::fs::{
    Access, AtFlags, Dir, FileType, Mode, OFlags, ResolveFlags, access, fstat, mkdirat, open,
    openat2, stat, unlinkat,
};
use rustix::net::{RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, recvmsg};
use rustix::process::{getegid, geteuid, getgid, getuid};

use crate::MAX_READ;
use crate::receipt::{self, Receipt};

const HELPER: &str = "/usr/bin/fusermount3";
const DIRECTORY: OFlags = OFlags::RDONLY
    .union(OFlags::CLOEXEC)
    .union(OFlags::DIRECTORY)
    .union(OFlags::NOFOLLOW);

pub(super) fn environment() -> io::Result<u32> {
    let uid = geteuid();
    let release = fs::read_to_string("/etc/os-release")?;
    let kernel = fs::read_to_string("/proc/sys/kernel/osrelease")?;
    if uid.is_root()
        || uid != getuid()
        || getegid() != getgid()
        || !release
            .lines()
            .any(|l| matches!(l, "ID=ubuntu" | "ID=\"ubuntu\""))
        || !release
            .lines()
            .any(|l| matches!(l, "VERSION_ID=24.04" | "VERSION_ID=\"24.04\""))
        || !kernel.starts_with("6.8.")
    {
        return Err(io::Error::other(
            "requires an ordinary account on approved Ubuntu 24.04, Linux 6.8",
        ));
    }
    if FileType::from_raw_mode(stat("/dev/fuse")?.st_mode) != FileType::CharacterDevice {
        return Err(io::Error::other("missing FUSE device"));
    }
    access("/dev/fuse", Access::READ_OK | Access::WRITE_OK)?;
    for tool in [HELPER, "/usr/bin/findmnt"] {
        let info = stat(tool)?;
        if info.st_uid != 0
            || info.st_mode & 0o022 != 0
            || FileType::from_raw_mode(info.st_mode) != FileType::RegularFile
        {
            return Err(io::Error::other("untrusted system tool"));
        }
        let version = Command::new(tool).env_clear().arg("--version").output()?;
        if !version.status.success()
            || (tool == HELPER && !version.stdout.starts_with(b"fusermount3 version: 3."))
        {
            return Err(io::Error::other(
                "requires existing fusermount3 and findmnt",
            ));
        }
    }
    Ok(uid.as_raw())
}

fn account(uid: u32) -> io::Result<File> {
    let mut dir = open("/", DIRECTORY, Mode::empty())?;
    for name in ["run", "user", &uid.to_string()] {
        let stat = fstat(&dir)?;
        if stat.st_uid != 0 || stat.st_mode & 0o022 != 0 {
            return Err(io::Error::other("untrusted runtime ancestor"));
        }
        dir = openat2(
            &dir,
            name,
            DIRECTORY,
            Mode::empty(),
            ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS,
        )?;
    }
    private(&dir, uid)?;
    Ok(dir.into())
}

fn private(file: &impl AsFd, uid: u32) -> io::Result<()> {
    let stat = fstat(file)?;
    if stat.st_uid != uid || stat.st_mode & 0o7777 != 0o700 {
        return Err(io::Error::other("expected an account-owned 0700 directory"));
    }
    Ok(())
}

fn same(a: &File, b: &File) -> io::Result<()> {
    let (a, b) = (fstat(a)?, fstat(b)?);
    if (a.st_dev, a.st_ino) != (b.st_dev, b.st_ino) {
        return Err(io::Error::other("UNKNOWN: directory replaced"));
    }
    Ok(())
}

fn child(parent: &File, name: &str) -> io::Result<File> {
    Ok(openat2(
        parent,
        name,
        DIRECTORY,
        Mode::empty(),
        ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS | ResolveFlags::NO_XDEV,
    )?
    .into())
}

pub(super) struct Point {
    uid: u32,
    parent: File,
    dir: File,
    name: String,
    pub path: String,
}

impl Point {
    pub fn create(uid: u32) -> io::Result<Self> {
        let parent = account(uid)?;
        let mut nonce = [0u8; 16];
        getrandom::fill(&mut nonce)
            .map_err(|_| io::Error::other("cannot allocate a trial name"))?;
        let name = format!("collective-trial-{:032x}", u128::from_le_bytes(nonce));
        let path = format!("/run/user/{uid}/{name}");
        mkdirat(&parent, name.as_str(), Mode::RWXU)?;
        let dir = child(&parent, &name)
            .map_err(|_| io::Error::other(format!("UNKNOWN: inspect {path}")))?;
        Ok(Self {
            uid,
            parent,
            dir,
            name,
            path,
        })
    }

    pub fn receipt(&self, expected: Option<u64>) -> io::Result<Option<Receipt>> {
        same(&self.parent, &account(self.uid)?)?;
        receipt::find(
            &fs::read_to_string("/proc/self/mountinfo")?,
            &self.path,
            &self.name,
            self.uid,
            expected,
        )
    }

    pub fn check_empty(&self) -> io::Result<()> {
        if self.receipt(None)?.is_some() {
            return Err(io::Error::other("mount still present"));
        }
        let current = child(&self.parent, &self.name)?;
        same(&self.dir, &current)?;
        private(&current, self.uid)?;
        for entry in Dir::read_from(&current)? {
            if !matches!(entry?.file_name().to_bytes(), b"." | b"..") {
                return Err(io::Error::other("temporary directory not empty"));
            }
        }
        Ok(())
    }

    /// Use the FUSE 3 helper's file-descriptor handoff with Session::from_fd.
    /// Giving fuser a path would also give its drop guard an unchecked
    /// last-ditch lazy unmount. The child starts in the *held* directory.
    pub fn attach(&self) -> io::Result<OwnedFd> {
        self.check_empty()?;
        let (rx, tx) = UnixStream::pair()?;
        rx.set_read_timeout(Some(Duration::from_secs(5)))?;
        let options = format!(
            "ro,nodev,nosuid,noexec,noatime,default_permissions,max_read={MAX_READ},subtype=collective-trial,fsname={}",
            self.name
        );
        let result = Command::new(HELPER)
            .env_clear()
            .env("_FUSE_COMMFD", "1")
            .current_dir(format!("/proc/self/fd/{}", self.dir.as_raw_fd()))
            .stdin(Stdio::null())
            .stdout(Stdio::from(OwnedFd::from(tx)))
            .args(["-o", &options, "--", "."])
            .status()?;
        if !result.success() {
            return Err(io::Error::other("FUSE 3 user mount refused"));
        }
        let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
        let mut buf = RecvAncillaryBuffer::new(&mut space);
        let mut byte = [0];
        let msg = recvmsg(
            &rx,
            &mut [IoSliceMut::new(&mut byte)],
            &mut buf,
            RecvFlags::CMSG_CLOEXEC,
        )?;
        if msg.bytes != 1 {
            return Err(io::Error::other("missing FUSE handoff"));
        }
        let mut messages = buf.drain();
        if let Some(RecvAncillaryMessage::ScmRights(mut fds)) = messages.next()
            && let Some(fd) = fds.next()
            && fds.next().is_none()
            && messages.next().is_none()
            && fstat(&fd)?.st_rdev == stat("/dev/fuse")?.st_rdev
        {
            return Ok(fd);
        }
        Err(io::Error::other("invalid FUSE handoff"))
    }

    pub fn detach(&self, id: u64) -> io::Result<()> {
        if self.receipt(Some(id))?.is_none() {
            return Err(io::Error::other("UNKNOWN: mount disappeared"));
        }
        let status = Command::new(HELPER)
            .env_clear()
            .current_dir(format!("/proc/self/fd/{}", self.parent.as_raw_fd()))
            .args(["-u", "--", self.name.as_str()])
            .status()?;
        if self.receipt(Some(id))?.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "UNKNOWN: mount still present",
            ));
        }
        if !status.success() {
            return Err(io::Error::other(
                "UNKNOWN: helper could not confirm unmount",
            ));
        }
        self.check_empty()
    }

    pub fn remove(self) -> io::Result<()> {
        self.check_empty()?;
        unlinkat(&self.parent, self.name.as_str(), AtFlags::REMOVEDIR)?;
        Ok(())
    }
}
