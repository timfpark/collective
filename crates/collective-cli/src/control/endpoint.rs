//! Filesystem Unix sockets on Linux and macOS. The caller supplies a
//! dedicated local directory; neither client nor server discovers a host.

mod lease;

use std::fs::{self, File, Metadata, Permissions};
use std::io::{self, ErrorKind};
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};

use rustix::fs::{AtFlags, unlinkat};
use rustix::process::geteuid;
use tokio::net::{UnixListener, UnixStream};
use tokio::time::timeout;

use super::DEADLINE;
pub(crate) use lease::Lease;

pub(super) const NAME: &str = "control.sock";

/// Open a checked directory without locking it. Only a missing final
/// component under checked ancestors is an absent directory. Never follow
/// a link or repair an existing directory's mode.
pub(crate) fn directory(dir: &Path, create: bool) -> io::Result<Option<Lease>> {
    let Some(meta) = directory_metadata(dir, create)? else {
        return Ok(None);
    };
    let file = File::open(dir)?;
    check_same(&file.metadata()?, identity(&meta))?;
    #[cfg(test)]
    super::tests::duplicate_lease(&file);
    Ok(Some(Lease::new(file)))
}

fn directory_metadata(dir: &Path, create: bool) -> io::Result<Option<Metadata>> {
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
            meta.uid() == uid && meta.mode() & 0o7777 == 0o700
        } else {
            (meta.uid() == uid || meta.uid() == 0)
                && (meta.mode() & 0o022 == 0 || meta.mode() & 0o1000 != 0)
        };
        if !meta.is_dir() || !trusted {
            return Err(ErrorKind::PermissionDenied.into());
        }
        if path == dir {
            return Ok(Some(meta));
        }
    }
    Err(ErrorKind::InvalidInput.into())
}

impl Lease {
    pub(crate) fn verify(&self, dir: &Path) -> io::Result<()> {
        let current = directory_metadata(dir, false)?.ok_or(ErrorKind::NotFound)?;
        check_same(&current, identity(&self.file.metadata()?))
    }
}

pub(crate) enum Endpoint<'a> {
    Absent,
    Leased,
    Unleased(Unleased<'a>),
}

pub(crate) struct Unleased<'a> {
    dir: &'a Path,
    lease: Lease,
    socket: Metadata,
}

/// Probe once under the account gate. Keep the owner lease across any
/// subsequent refusal check; a leased directory without a socket is unknown.
pub(crate) fn probe(dir: &Path) -> io::Result<Endpoint<'_>> {
    let Some(mut lease) = directory(dir, false)? else {
        return Ok(Endpoint::Absent);
    };
    let busy = !lease.try_lock()?;
    match private_socket(&dir.join(NAME)) {
        Ok(_) if busy => Ok(Endpoint::Leased),
        Ok(socket) => Ok(Endpoint::Unleased(Unleased { dir, lease, socket })),
        Err(error) if !busy && error.kind() == ErrorKind::NotFound => {
            lease.release()?;
            Ok(Endpoint::Absent)
        }
        _ => Err(ErrorKind::InvalidData.into()),
    }
}

pub(crate) fn occupied(dir: &Path) -> io::Result<bool> {
    match probe(dir)? {
        Endpoint::Absent => Ok(false),
        Endpoint::Leased => Ok(true),
        Endpoint::Unleased(_) => Err(ErrorKind::InvalidData.into()),
    }
}

impl Unleased<'_> {
    /// Only explicit recovery may remove a refused socket. Recheck both
    /// locked paths and the socket, then unlink relative to the held directory.
    pub(crate) async fn recover_stale(mut self, gate: &Lease) -> io::Result<()> {
        let path = self.dir.join(NAME);
        match timeout(DEADLINE, UnixStream::connect(&path)).await? {
            Ok(_) => return Err(ErrorKind::AddrInUse.into()),
            Err(error) if error.kind() == ErrorKind::ConnectionRefused => {}
            Err(error) => return Err(error),
        }
        gate.verify(self.dir.parent().ok_or(ErrorKind::InvalidInput)?)?;
        self.lease.verify(self.dir)?;
        let current = private_socket(&path)?;
        check_same(&current, identity(&self.socket))?;
        // Unlike the open directories, a removed socket can reuse an inode.
        if current.ctime() != self.socket.ctime()
            || current.ctime_nsec() != self.socket.ctime_nsec()
        {
            return Err(ErrorKind::InvalidData.into());
        }
        unlinkat(&self.lease.file, NAME, AtFlags::empty())?;
        self.lease.release()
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
    if meta.mode() & 0o7777 != 0o600 {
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
    lease: Option<Lease>,
    path: PathBuf,
    bound: (u64, u64),
}

impl Server {
    /// Bind only an empty slot and hold its lease through teardown.
    pub(crate) fn bind(dir: &Path) -> io::Result<Self> {
        let mut lease = directory(dir, true)?.ok_or(ErrorKind::NotFound)?;
        if !lease.try_lock()? {
            return Err(ErrorKind::AddrInUse.into());
        }
        let path = dir.join(NAME);
        match private_socket(&path) {
            Ok(_) => return Err(ErrorKind::AddrInUse.into()),
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let listener = UnixListener::bind(&path)?;
        let bound = owned_socket(&path)?;
        let server = Self {
            listener,
            lease: Some(lease),
            path,
            bound: identity(&bound),
        };
        fs::set_permissions(&server.path, Permissions::from_mode(0o600))?;
        Ok(server)
    }

    pub(crate) fn close(mut self) -> io::Result<()> {
        self.cleanup()
    }

    fn cleanup(&mut self) -> io::Result<()> {
        if let Some(mut lease) = self.lease.take() {
            // Also clean up if setting the initial permissions failed.
            check_same(&owned_socket(&self.path)?, self.bound)?;
            fs::remove_file(&self.path)?;
            lease.release()?;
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
