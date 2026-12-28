//! Only the enrolled executable on an explicit, account-private session bus.

use std::path::{Path, PathBuf};

use collective_storage::ProtectionError::{Unavailable, Unsupported};
use zbus::{Connection, zvariant::ObjectPath};

use super::{Access, child};

/// In-memory enrollment by the owning account, not data from a store header.
/// Supplying this asserts that the dedicated KeePassXC vault is password
/// protected, saved locally and not synchronized. Secret Service cannot
/// attest those properties. Do not supply a vault filename or a password.
pub struct LinuxEnrollment {
    /// Exactly one `unix:path=/...` session bus address.
    pub bus_address: String,
    /// Canonical path of the trusted installed `keepassxc` executable.
    pub executable: PathBuf,
    /// The collection's direct D-Bus object path, never an alias.
    pub collection_path: String,
    /// Exact, nonempty database label visible while unlocked.
    pub collection_label: String,
}

impl LinuxEnrollment {
    pub(super) fn socket(&self) -> Access<&Path> {
        if self.bus_address.is_empty() {
            return Err(Unavailable);
        }
        let path = self
            .bus_address
            .strip_prefix("unix:path=")
            .ok_or(Unsupported)?;
        if !path.starts_with('/')
            || !path
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"/_-.".contains(&b))
            || path
                .split('/')
                .skip(1)
                .any(|part| matches!(part, "" | "." | ".."))
        {
            return Err(Unsupported);
        }
        Ok(Path::new(path))
    }

    pub(super) fn validate(&self) -> Access<()> {
        let exe = &self.executable;
        if !exe.is_absolute()
            || exe.file_name().is_none_or(|name| name != "keepassxc")
            || exe.starts_with("/app")
            || exe
                .iter()
                .any(|part| part == "flatpak" || part.as_encoded_bytes().starts_with(b".mount_"))
        {
            return Err(Unsupported);
        }
        let path = &self.collection_path;
        let name = child("/org/freedesktop/secrets/collection", path)?;
        if ObjectPath::try_from(path.as_str()).is_err()
            || name.eq_ignore_ascii_case("session")
            || name.eq_ignore_ascii_case("default")
            || self.collection_label.trim().is_empty()
            || self.collection_label.eq_ignore_ascii_case("session")
        {
            return Err(Unsupported);
        }
        Ok(())
    }
}

pub(super) trait Login: Send + Sync {
    fn connect(&self, socket: &Path) -> Access<Connection>;
    fn executable(&self, pid: u32) -> Access<PathBuf>;
}

#[cfg(target_os = "linux")]
pub(super) struct LocalLogin;

#[cfg(target_os = "linux")]
impl Login for LocalLogin {
    fn connect(&self, socket: &Path) -> Access<Connection> {
        let stream = local_stream(socket)?;
        super::bus::wait(
            zbus::connection::Builder::async_io_unix_stream(stream)
                .auth_mechanism(zbus::AuthMechanism::External)
                .build(),
        )
    }

    fn executable(&self, pid: u32) -> Access<PathBuf> {
        use std::fs;
        use std::os::unix::fs::MetadataExt;

        let proc = format!("/proc/{pid}/exe");
        let path = fs::read_link(&proc).map_err(|_| Unsupported)?;
        if path.as_os_str().as_encoded_bytes().ends_with(b" (deleted)")
            || fs::canonicalize(&path)
                .map_err(|_| Unsupported)?
                .as_os_str()
                != path.as_os_str()
        {
            return Err(Unsupported);
        }
        let running = fs::metadata(proc).map_err(|_| Unsupported)?;
        let installed = fs::metadata(&path).map_err(|_| Unsupported)?;
        if !installed.is_file()
            || running.dev() != installed.dev()
            || running.ino() != installed.ino()
        {
            return Err(Unsupported);
        }
        Ok(path)
    }
}

#[cfg(target_os = "linux")]
fn local_stream(path: &Path) -> Access<std::os::unix::net::UnixStream> {
    use std::os::fd::AsRawFd;
    use std::os::unix::net::UnixStream;

    use rustix::fs::{AtFlags, FileType, fstat, statat};
    use rustix::net::sockopt::socket_peercred;
    use rustix::net::{
        AddressFamily, SocketAddrUnix, SocketFlags, SocketType, connect, socket_with,
    };
    use rustix::process::geteuid;

    let parent =
        crate::private::open_anchor(path.parent().ok_or(Unsupported)?).map_err(|_| Unavailable)?;
    let dir = fstat(&parent).map_err(|_| Unavailable)?;
    let uid = geteuid();
    if dir.st_uid != uid.as_raw() || dir.st_mode & 0o7777 != 0o700 {
        return Err(Unsupported);
    }
    let name = path.file_name().ok_or(Unsupported)?;
    let socket = || statat(&parent, name, AtFlags::SYMLINK_NOFOLLOW).map_err(|_| Unavailable);
    let before = socket()?;
    // systemd can create a 0666 socket. The containing directory, not
    // the socket mode, restricts access. Dial relative to the checked fd.
    if before.st_uid != uid.as_raw() || FileType::from_raw_mode(before.st_mode) != FileType::Socket
    {
        return Err(Unsupported);
    }
    let anchored = PathBuf::from(format!("/proc/self/fd/{}", parent.as_raw_fd())).join(name);
    let addr = SocketAddrUnix::new(anchored).map_err(|_| Unsupported)?;
    let fd = socket_with(
        AddressFamily::UNIX,
        SocketType::STREAM,
        SocketFlags::NONBLOCK | SocketFlags::CLOEXEC,
        None,
    )
    .map_err(|_| Unavailable)?;
    connect(&fd, &addr).map_err(|_| Unavailable)?;
    let stream = UnixStream::from(fd);
    let after = socket()?;
    if socket_peercred(&stream).map_err(|_| Unavailable)?.uid != uid
        || before.st_dev != after.st_dev
        || before.st_ino != after.st_ino
    {
        return Err(Unsupported);
    }
    Ok(stream)
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn session_socket_requires_a_private_parent_but_not_a_private_socket_mode() {
    use std::fs::{Permissions, set_permissions};
    use std::os::unix::fs::{PermissionsExt, symlink};
    use std::os::unix::net::UnixListener;

    let dir = tempfile::Builder::new()
        .permissions(Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let path = dir.path().canonicalize().unwrap().join("bus");
    let _listener = UnixListener::bind(&path).unwrap();
    set_permissions(&path, Permissions::from_mode(0o666)).unwrap();
    local_stream(&path).unwrap();
    let alias = dir.path().join("alias");
    symlink(&path, &alias).unwrap();
    assert_eq!(local_stream(&alias).unwrap_err(), Unsupported);
    set_permissions(dir.path(), Permissions::from_mode(0o755)).unwrap();
    assert_eq!(local_stream(&path).unwrap_err(), Unsupported);
}
