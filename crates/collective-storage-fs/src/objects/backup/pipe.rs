//! The only input for a recovery key. Capture the inherited descriptor
//! before starting any workers, but consume its contents only in the owner.

use std::fs::File;
use std::io::{self, ErrorKind, Read};
use std::os::fd::RawFd;
use std::time::Duration;

use alkali::{mem::FullAccess, symmetric::cipher_stream};
use collective_runtime::CancellationToken;
use collective_storage::ProtectionError;
use rustix::fs::{self, FileType, Mode, OFlags, fstat};
use subtle::ConstantTimeEq;
use zeroize::Zeroizing;

use crate::Result;
use crate::keys::{Locked, disable_dumps};

/// A checked, close-on-exec read handle. Not a key, a path or a socket.
pub struct BackupPipe(File);

#[cfg(target_os = "linux")]
fn duplicate(fd: RawFd) -> io::Result<File> {
    // Opening a proc fd can *change* its access mode. Check the original
    // first, and require a kernel pipe rather than a named filesystem FIFO.
    let info = std::fs::read_to_string(format!("/proc/self/fdinfo/{fd}"))?;
    let flags = info
        .lines()
        .find_map(|line| line.strip_prefix("flags:"))
        .and_then(|s| u32::from_str_radix(s.trim(), 8).ok())
        .ok_or(ErrorKind::InvalidInput)?;
    if OFlags::from_bits_retain(flags).intersects(OFlags::ACCMODE | OFlags::PATH) {
        return Err(ErrorKind::InvalidInput.into());
    }
    let name = format!("/proc/self/fd/{fd}");
    let link = std::fs::read_link(&name)?;
    if !link.as_os_str().as_encoded_bytes().starts_with(b"pipe:[") {
        return Err(ErrorKind::InvalidInput.into());
    }
    let file: File = fs::open(
        &name,
        OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )?
    .into();
    let stat = fstat(&file)?;
    if fs::fstatfs(&file)?.f_type != 0x5049_5045 // PIPEFS_MAGIC
        || stat.st_mode & 0o077 != 0
        || link.as_os_str() != format!("pipe:[{}]", stat.st_ino).as_str()
    {
        return Err(ErrorKind::InvalidInput.into());
    }
    Ok(file)
}

#[cfg(target_os = "macos")]
fn duplicate(fd: RawFd) -> io::Result<File> {
    // Darwin's /dev/fd duplicates the open file description. Anonymous
    // pipes have no backing device or directory entry, unlike a FIFO.
    let file: File = fs::open(
        format!("/dev/fd/{fd}"),
        OFlags::RDONLY | OFlags::CLOEXEC,
        Mode::empty(),
    )?
    .into();
    let stat = fstat(&file)?;
    if stat.st_dev != 0 || stat.st_nlink != 0 {
        return Err(ErrorKind::InvalidInput.into());
    }
    Ok(file)
}

#[cfg(target_os = "linux")]
fn shares_stdio(_file: &File, stat: &fs::Stat, _flags: OFlags) -> io::Result<bool> {
    Ok([
        fstat(io::stdin())?,
        fstat(io::stdout())?,
        fstat(io::stderr())?,
    ]
    .iter()
    .any(|other| other.st_dev == stat.st_dev && other.st_ino == stat.st_ino))
}

#[cfg(target_os = "macos")]
fn shares_stdio(file: &File, _stat: &fs::Stat, flags: OFlags) -> io::Result<bool> {
    // XNU pipe_stat/soo_stat can leave (st_dev, st_ino) zeroed on pipes and
    // sockets. Because Darwin /dev/fd duplicates the open file description,
    // toggling O_NONBLOCK reveals whether this handle aliases stdio.
    static PROBE: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _guard = PROBE.lock().unwrap_or_else(|e| e.into_inner());
    let stdio_nonblock = || -> io::Result<[bool; 3]> {
        Ok([
            fs::fcntl_getfl(io::stdin())?.contains(OFlags::NONBLOCK),
            fs::fcntl_getfl(io::stdout())?.contains(OFlags::NONBLOCK),
            fs::fcntl_getfl(io::stderr())?.contains(OFlags::NONBLOCK),
        ])
    };
    let before = stdio_nonblock()?;
    let toggled = flags ^ OFlags::NONBLOCK;
    fs::fcntl_setfl(file, toggled)?;
    let shared = match stdio_nonblock() {
        Ok(after) => before != after,
        Err(err) => {
            let _ = fs::fcntl_setfl(file, flags);
            return Err(err);
        }
    };
    if shared {
        let _ = fs::fcntl_setfl(file, flags);
    } else if flags.contains(OFlags::NONBLOCK) {
        fs::fcntl_setfl(file, flags | OFlags::NONBLOCK)?;
    }
    Ok(shared)
}

impl BackupPipe {
    /// Duplicate an inherited, account-owned anonymous pipe. The launcher
    /// must close the original before running any child processes.
    pub fn duplicate_inherited(fd: RawFd) -> io::Result<Self> {
        if fd <= 2 {
            return Err(ErrorKind::InvalidInput.into());
        }
        let file = duplicate(fd)?;
        rustix::io::fcntl_setfd(&file, rustix::io::FdFlags::CLOEXEC)?;
        let stat = fstat(&file)?;
        let flags = fs::fcntl_getfl(&file)?;
        if FileType::from_raw_mode(stat.st_mode) != FileType::Fifo
            || stat.st_uid != rustix::process::geteuid().as_raw()
            || flags & OFlags::ACCMODE != OFlags::RDONLY
            || shares_stdio(&file, &stat, flags)?
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        fs::fcntl_setfl(&file, flags | OFlags::NONBLOCK)?;
        Ok(Self(file))
    }

    pub(super) fn read_key(
        self,
        cancel: &CancellationToken,
    ) -> Result<Locked<cipher_stream::Key<FullAccess>>> {
        self.read_checked(cancel, || Ok(()))
    }

    pub(super) fn read_checked(
        mut self,
        cancel: &CancellationToken,
        recheck: impl Fn() -> Result<()>,
    ) -> Result<Locked<cipher_stream::Key<FullAccess>>> {
        disable_dumps()?;
        let mut key = Locked::empty(cipher_stream::Key::new_empty())?;
        let mut trailing = Zeroizing::new([0; 1]);
        let mut remaining = &mut key.key[..];
        loop {
            if cancel.is_cancelled() {
                return Err(ProtectionError::Cancelled.into());
            }
            let done = remaining.is_empty();
            match self.0.read(if done { &mut *trailing } else { remaining }) {
                Ok(0) if done => break,
                Ok(0) => return Err(ProtectionError::InvalidBackupKey.into()),
                Ok(_) if done => return Err(ProtectionError::InvalidBackupKey.into()),
                Ok(n) => remaining = &mut remaining[n..],
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    recheck()?;
                    std::thread::sleep(Duration::from_millis(100));
                }
                Err(_) => return Err(ProtectionError::InvalidBackupKey.into()),
            }
        }
        if bool::from(key.key.as_ref().ct_eq(&[0; 32])) {
            return Err(ProtectionError::InvalidBackupKey.into());
        }
        Ok(key)
    }
}
