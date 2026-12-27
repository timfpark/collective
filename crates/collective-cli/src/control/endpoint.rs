//! Filesystem Unix sockets on Linux and macOS. The caller supplies a
//! dedicated local directory; neither client nor server discovers a host.

use std::fs::{self, File, Metadata, Permissions, TryLockError};
use std::io::{self, ErrorKind};
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};

use rustix::process::geteuid;
use tokio::net::{UnixListener, UnixStream};
use tokio::time::timeout;

use super::DEADLINE;

pub(super) const NAME: &str = "control.sock";

/// Only a missing final component under checked ancestors is an absent
/// directory. Never follow a link or repair an existing directory's mode.
pub(crate) fn directory(dir: &Path, create: bool) -> io::Result<Option<File>> {
    if !dir.is_absolute() {
        return Err(ErrorKind::InvalidInput.into());
    }
    let uid = geteuid().as_raw();
    let mut path = PathBuf::new();
    for part in dir.components() {
        if part == Component::ParentDir {
            return Err(ErrorKind::InvalidInput.into());
        }
        path.push(part);
        if path == dir && create {
            match fs::DirBuilder::new().mode(0o700).create(&path) {
                Ok(()) => {}
                Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error),
            }
        }
        let meta = match fs::symlink_metadata(&path) {
            Err(error) if path == dir && error.kind() == ErrorKind::NotFound && !create => {
                return Ok(None);
            }
            result => result?,
        };
        // A sticky temporary directory protects entries owned by us or root.
        // No other account may redirect a component underneath us.
        let trusted = if path == dir {
            meta.uid() == uid && meta.mode() & 0o777 == 0o700
        } else {
            (meta.uid() == uid || meta.uid() == 0)
                && (meta.mode() & 0o022 == 0 || meta.mode() & 0o1000 != 0)
        };
        if !meta.is_dir() || !trusted {
            return Err(ErrorKind::PermissionDenied.into());
        }
        if path == dir {
            let file = File::open(&path)?;
            check_same(&file.metadata()?, identity(&meta))?;
            return Ok(Some(file));
        }
    }
    Err(ErrorKind::InvalidInput.into())
}

/// Exclusive directory lock that explicitly unlocks on release so a concurrent
/// fork briefly retaining a copy of the descriptor cannot hold the lock open.
pub(crate) struct Lease(Option<File>);

impl Lease {
    pub(crate) fn try_lock(file: File) -> Result<Self, (File, TryLockError)> {
        match file.try_lock() {
            Ok(()) => Ok(Self(Some(file))),
            Err(error) => Err((file, error)),
        }
    }

    fn unlock(&mut self) -> io::Result<()> {
        match self.0.take() {
            Some(file) => file.unlock(),
            None => Ok(()),
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if let Some(file) = self.0.take() {
            let _ = file.unlock();
        }
    }
}

/// Called under the account lock. A lease without its socket, or a socket
/// without its lease (including after a crash), is not proof of absence.
pub(crate) fn occupied(dir: &Path) -> io::Result<bool> {
    let Some(file) = directory(dir, false)? else {
        return Ok(false);
    };
    let lease = match Lease::try_lock(file) {
        Ok(lease) => Some(lease),
        Err((_, TryLockError::WouldBlock)) => None,
        Err((_, TryLockError::Error(error))) => return Err(error),
    };
    let locked = lease.is_none();
    match private_socket(&dir.join(NAME)) {
        Ok(_) if locked => Ok(true),
        Err(error) if !locked && error.kind() == ErrorKind::NotFound => Ok(false),
        _ => Err(ErrorKind::InvalidData.into()),
    }
}

fn owned_socket(path: &Path) -> io::Result<Metadata> {
    let meta = fs::symlink_metadata(path)?;
    if !meta.file_type().is_socket() || meta.uid() != geteuid().as_raw() || meta.nlink() != 1 {
        return Err(ErrorKind::PermissionDenied.into());
    }
    Ok(meta)
}

fn private_socket(path: &Path) -> io::Result<Metadata> {
    let meta = owned_socket(path)?;
    if meta.mode() & 0o777 != 0o600 {
        return Err(ErrorKind::PermissionDenied.into());
    }
    Ok(meta)
}

fn identity(meta: &Metadata) -> (u64, u64) {
    (meta.dev(), meta.ino())
}

fn check_same(current: &Metadata, expected: (u64, u64)) -> io::Result<()> {
    if identity(current) != expected {
        return Err(io::Error::other("Local control endpoint changed"));
    }
    Ok(())
}

pub(super) fn check_peer(stream: &UnixStream) -> io::Result<()> {
    if stream.peer_cred()?.uid() != geteuid().as_raw() {
        return Err(ErrorKind::PermissionDenied.into());
    }
    Ok(())
}

pub(crate) async fn connect(dir: &Path) -> io::Result<UnixStream> {
    directory(dir, false)?.ok_or(ErrorKind::NotFound)?;
    let path = dir.join(NAME);
    let expected = identity(&private_socket(&path)?);
    let stream = UnixStream::connect(&path).await?;
    check_peer(&stream)?;
    check_same(&private_socket(&path)?, expected)?;
    Ok(stream)
}

pub(crate) struct Server {
    pub(super) listener: UnixListener,
    lease: Lease,
    path: PathBuf,
    bound: Option<(u64, u64)>,
}

impl Server {
    /// Hold the directory lock from before stale-socket inspection until
    /// after cleanup. A refused connection alone never authorizes takeover.
    pub(crate) async fn bind(dir: &Path, recover_stale: bool) -> io::Result<Self> {
        let file = directory(dir, true)?.ok_or(ErrorKind::NotFound)?;
        let lease = match Lease::try_lock(file) {
            Ok(lease) => lease,
            Err((_, TryLockError::WouldBlock)) => return Err(ErrorKind::AddrInUse.into()),
            Err((_, TryLockError::Error(error))) => return Err(error),
        };
        let path = dir.join(NAME);
        match private_socket(&path) {
            Ok(_) if !recover_stale => return Err(ErrorKind::AddrInUse.into()),
            Ok(stale) => {
                match timeout(DEADLINE, UnixStream::connect(&path)).await? {
                    Ok(_) => return Err(ErrorKind::AddrInUse.into()),
                    Err(error) if error.kind() == ErrorKind::ConnectionRefused => {}
                    Err(error) => return Err(error),
                }
                check_same(&private_socket(&path)?, identity(&stale))?;
                fs::remove_file(&path)?;
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let listener = UnixListener::bind(&path)?;
        let bound = owned_socket(&path)?;
        let server = Self {
            listener,
            lease,
            path,
            bound: Some(identity(&bound)),
        };
        fs::set_permissions(&server.path, Permissions::from_mode(0o600))?;
        Ok(server)
    }

    pub(crate) fn close(mut self) -> io::Result<()> {
        self.cleanup()
    }

    fn cleanup(&mut self) -> io::Result<()> {
        if let Some(bound) = self.bound.take() {
            // Also clean up if setting the initial permissions failed.
            check_same(&owned_socket(&self.path)?, bound)?;
            fs::remove_file(&self.path)?;
            // A concurrent fork can briefly retain a copy of this file
            // descriptor. Release the lock explicitly before acknowledging.
            self.lease.unlock()?;
        }
        Ok(())
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Err(error) = self.cleanup() {
            eprintln!("Cannot remove local control socket ({})", error.kind());
        }
    }
}
