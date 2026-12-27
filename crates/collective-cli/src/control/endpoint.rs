//! Filesystem Unix sockets on Linux and macOS. The caller supplies a
//! dedicated local directory; neither client nor server discovers a host.

use std::fs::{self, File, Metadata, Permissions, TryLockError};
use std::io::{self, ErrorKind};
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};

use rustix::process::geteuid;
use tokio::net::{UnixListener, UnixStream};
use tokio::time::timeout;

use super::DEADLINE;

pub(super) const NAME: &str = "control.sock";

fn socket_path(dir: &Path) -> io::Result<PathBuf> {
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
        let meta = fs::symlink_metadata(&path)?;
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
    }
    Ok(path.join(NAME))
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

fn check_same(current: &Metadata, expected: &Metadata) -> io::Result<()> {
    if (current.dev(), current.ino()) != (expected.dev(), expected.ino()) {
        return Err(io::Error::other("Local control socket changed"));
    }
    Ok(())
}

pub(super) fn check_peer(stream: &UnixStream) -> io::Result<()> {
    if stream.peer_cred()?.uid() != geteuid().as_raw() {
        return Err(ErrorKind::PermissionDenied.into());
    }
    Ok(())
}

pub(super) async fn connect(dir: &Path) -> io::Result<UnixStream> {
    let path = socket_path(dir)?;
    let expected = private_socket(&path)?;
    let stream = UnixStream::connect(&path).await?;
    check_peer(&stream)?;
    check_same(&private_socket(&path)?, &expected)?;
    Ok(stream)
}

pub(crate) struct Server {
    pub(super) listener: UnixListener,
    _lease: File,
    path: PathBuf,
    bound: Option<Metadata>,
}

impl Server {
    /// Hold the directory lock from before stale-socket inspection until
    /// after cleanup. A refused connection alone never authorizes takeover.
    pub(crate) async fn bind(dir: &Path) -> io::Result<Self> {
        let path = socket_path(dir)?;
        let lease = File::open(dir)?;
        match lease.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Err(ErrorKind::AddrInUse.into()),
            Err(TryLockError::Error(error)) => return Err(error),
        }
        match private_socket(&path) {
            Ok(stale) => {
                match timeout(DEADLINE, UnixStream::connect(&path)).await? {
                    Ok(_) => return Err(ErrorKind::AddrInUse.into()),
                    Err(error) if error.kind() == ErrorKind::ConnectionRefused => {}
                    Err(error) => return Err(error),
                }
                check_same(&private_socket(&path)?, &stale)?;
                fs::remove_file(&path)?;
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let listener = UnixListener::bind(&path)?;
        let bound = owned_socket(&path)?;
        let server = Self {
            listener,
            _lease: lease,
            path,
            bound: Some(bound),
        };
        fs::set_permissions(&server.path, Permissions::from_mode(0o600))?;
        Ok(server)
    }

    pub(super) fn cleanup(&mut self) -> io::Result<()> {
        if let Some(bound) = self.bound.take() {
            // Also clean up if setting the initial permissions failed.
            check_same(&owned_socket(&self.path)?, &bound)?;
            fs::remove_file(&self.path)?;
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
