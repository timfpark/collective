//! Only the enrolled executable on an explicit, account-private session bus.

use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};

use collective_storage::ProtectionError::{Denied, Unavailable, Unsupported};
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

fn is_unsupported_executable_path(exe: &Path) -> bool {
    exe.starts_with("/app")
        || exe
            .iter()
            .any(|part| part == "flatpak" || part.as_encoded_bytes().starts_with(b".mount_"))
}

fn matches_enrolled(candidate: &Path, enrolled: &Path) -> bool {
    if candidate.as_os_str() == enrolled.as_os_str() {
        return true;
    }
    // Nix Qt wrappers exec `<store>/bin/.keepassxc-wrapped` beside the enrolled `keepassxc`.
    enrolled.starts_with("/nix/store/")
        && candidate.parent() == enrolled.parent()
        && candidate
            .file_name()
            .is_some_and(|name| name == ".keepassxc-wrapped")
}

/// Observed identity of the `org.freedesktop.secrets` owner process.
#[derive(Debug, Eq, PartialEq)]
pub(super) enum OwnerProcess {
    /// `/proc/<pid>/exe` was readable and matched a canonical regular file on
    /// disk with matching `(dev, ino)` and no ` (deleted)` suffix (for example
    /// Snap or debug builds).
    Executable(PathBuf),
    /// `/proc/<pid>/exe` returned `PermissionDenied`, expected for upstream
    /// non-Snap KeePassXC release builds that call `prctl(PR_SET_DUMPABLE, 0)`.
    NonDumpable(NonDumpableProcess),
}

#[derive(Debug, Eq, PartialEq)]
pub(super) struct NonDumpableProcess {
    /// `Name:` from `/proc/<pid>/status`.
    pub comm: String,
    /// `[ruid, euid, suid, fsuid]` from `/proc/<pid>/status` `Uid:`.
    pub uids: [u32; 4],
    /// `NSpid:` entries from `/proc/<pid>/status`, if present.
    pub ns_pids: Option<Vec<u32>>,
    /// First NUL-terminated element of `/proc/<pid>/cmdline`.
    pub argv0: Vec<u8>,
    /// Canonicalized `argv0` if `argv0` was an absolute path present on disk.
    pub resolved_argv0: Option<PathBuf>,
    /// Contents of `/proc/<pid>/cgroup`, if present.
    pub cgroup: String,
    /// Whether `enrollment.executable` exists as a canonical executable file.
    pub enrolled_installed: bool,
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
            || is_unsupported_executable_path(exe)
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

    pub(super) fn verify_process(&self, pid: u32, uid: u32, process: &OwnerProcess) -> Access<()> {
        match process {
            OwnerProcess::Executable(path) => {
                if path.as_os_str().as_encoded_bytes().ends_with(b" (deleted)")
                    || is_unsupported_executable_path(path)
                    || !matches_enrolled(path, &self.executable)
                {
                    return Err(Unsupported);
                }
                Ok(())
            }
            OwnerProcess::NonDumpable(info) => {
                if info.uids != [uid; 4] {
                    return Err(Denied);
                }
                if !info.enrolled_installed {
                    return Err(Unsupported);
                }
                if let Some(ns_pids) = &info.ns_pids
                    && ns_pids.as_slice() != [pid]
                {
                    return Err(Unsupported);
                }
                let cgroup_lower = info.cgroup.to_ascii_lowercase();
                if cgroup_lower.contains("flatpak") || cgroup_lower.contains("appimage") {
                    return Err(Unsupported);
                }
                let valid_comm = info.comm == "keepassxc"
                    || (self.executable.starts_with("/nix/store/")
                        && info.comm == ".keepassxc-wrap");
                if !valid_comm || info.argv0.is_empty() || info.argv0.ends_with(b" (deleted)") {
                    return Err(Unsupported);
                }
                if !info.argv0.contains(&b'/') {
                    if info.argv0 != b"keepassxc" {
                        return Err(Unsupported);
                    }
                    return Ok(());
                }
                if !info.argv0.starts_with(b"/") {
                    return Err(Unsupported);
                }
                let raw_argv0 = Path::new(OsStr::from_bytes(&info.argv0));
                if is_unsupported_executable_path(raw_argv0) {
                    return Err(Unsupported);
                }
                let Some(resolved) = &info.resolved_argv0 else {
                    return Err(Unsupported);
                };
                if is_unsupported_executable_path(resolved)
                    || !matches_enrolled(resolved, &self.executable)
                {
                    return Err(Unsupported);
                }
                Ok(())
            }
        }
    }
}

fn parse_proc_status(contents: &str) -> Access<(String, [u32; 4], Option<Vec<u32>>)> {
    let mut name = None;
    let mut uids = None;
    let mut ns_pids = None;
    for line in contents.lines() {
        if let Some(rest) = line.strip_prefix("Name:") {
            let trimmed = rest.trim();
            if trimmed.is_empty() || name.replace(trimmed.to_owned()).is_some() {
                return Err(Unsupported);
            }
        } else if let Some(rest) = line.strip_prefix("Uid:") {
            let parsed: Vec<u32> = rest
                .split_ascii_whitespace()
                .map(|part| part.parse::<u32>().map_err(|_| Unsupported))
                .collect::<Access<_>>()?;
            let array: [u32; 4] = parsed.try_into().map_err(|_| Unsupported)?;
            if uids.replace(array).is_some() {
                return Err(Unsupported);
            }
        } else if let Some(rest) = line.strip_prefix("NSpid:") {
            let parsed: Vec<u32> = rest
                .split_ascii_whitespace()
                .map(|part| part.parse::<u32>().map_err(|_| Unsupported))
                .collect::<Access<_>>()?;
            if parsed.is_empty() || ns_pids.replace(parsed).is_some() {
                return Err(Unsupported);
            }
        }
    }
    Ok((name.ok_or(Unsupported)?, uids.ok_or(Unsupported)?, ns_pids))
}

fn parse_argv0(cmdline: &[u8]) -> &[u8] {
    cmdline.split(|&b| b == 0).next().unwrap_or(&[])
}

fn is_canonical_executable_file(path: &Path) -> bool {
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    let Ok(canonical) = fs::canonicalize(path) else {
        return false;
    };
    if canonical.as_os_str() != path.as_os_str() {
        return false;
    }
    let Ok(meta) = fs::metadata(&canonical) else {
        return false;
    };
    meta.is_file() && (meta.permissions().mode() & 0o111 != 0)
}

pub(super) trait Login: Send + Sync {
    fn connect(&self, socket: &Path) -> Access<Connection>;
    fn process(&self, pid: u32, enrollment: &LinuxEnrollment) -> Access<OwnerProcess>;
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

    fn process(&self, pid: u32, enrollment: &LinuxEnrollment) -> Access<OwnerProcess> {
        use std::fs;
        use std::io::ErrorKind;
        use std::os::unix::fs::MetadataExt;

        let proc_dir = format!("/proc/{pid}");
        let exe_path = format!("{proc_dir}/exe");
        match fs::read_link(&exe_path) {
            Ok(path) => {
                if path.as_os_str().as_encoded_bytes().ends_with(b" (deleted)")
                    || fs::canonicalize(&path)
                        .map_err(|_| Unsupported)?
                        .as_os_str()
                        != path.as_os_str()
                {
                    return Err(Unsupported);
                }
                let running = fs::metadata(&exe_path).map_err(|_| Unsupported)?;
                let installed = fs::metadata(&path).map_err(|_| Unsupported)?;
                if !installed.is_file()
                    || running.dev() != installed.dev()
                    || running.ino() != installed.ino()
                {
                    return Err(Unsupported);
                }
                Ok(OwnerProcess::Executable(path))
            }
            Err(error) if error.kind() == ErrorKind::NotFound => Err(Unavailable),
            Err(error) if error.kind() == ErrorKind::PermissionDenied => {
                let status = fs::read_to_string(format!("{proc_dir}/status")).map_err(|err| {
                    if err.kind() == ErrorKind::NotFound {
                        Unavailable
                    } else {
                        Unsupported
                    }
                })?;
                let (comm, uids, ns_pids) = parse_proc_status(&status)?;
                let cmdline = fs::read(format!("{proc_dir}/cmdline")).map_err(|err| {
                    if err.kind() == ErrorKind::NotFound {
                        Unavailable
                    } else {
                        Unsupported
                    }
                })?;
                let argv0 = parse_argv0(&cmdline).to_vec();
                let resolved_argv0 = if argv0.starts_with(b"/") {
                    fs::canonicalize(Path::new(OsStr::from_bytes(&argv0))).ok()
                } else {
                    None
                };
                let cgroup = match fs::read_to_string(format!("{proc_dir}/cgroup")) {
                    Ok(text) => text,
                    Err(err) if err.kind() == ErrorKind::NotFound => String::new(),
                    Err(_) => return Err(Unsupported),
                };
                let enrolled_installed = is_canonical_executable_file(&enrollment.executable);
                Ok(OwnerProcess::NonDumpable(NonDumpableProcess {
                    comm,
                    uids,
                    ns_pids,
                    argv0,
                    resolved_argv0,
                    cgroup,
                    enrolled_installed,
                }))
            }
            Err(_) => Err(Unsupported),
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    fn enrollment(exe: &str) -> LinuxEnrollment {
        LinuxEnrollment {
            bus_address: "unix:path=/run/user/1000/bus".into(),
            executable: exe.into(),
            collection_path: "/org/freedesktop/secrets/collection/local".into(),
            collection_label: "Local vault".into(),
        }
    }

    fn non_dumpable(uid: u32, pid: u32, exe: &str) -> NonDumpableProcess {
        NonDumpableProcess {
            comm: "keepassxc".into(),
            uids: [uid; 4],
            ns_pids: Some(vec![pid]),
            argv0: exe.as_bytes().to_vec(),
            resolved_argv0: Some(PathBuf::from(exe)),
            cgroup: "0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-org.keepassxc.KeePassXC.scope\n".into(),
            enrolled_installed: true,
        }
    }

    #[test]
    fn parses_proc_status_and_cmdline_and_checks_installed_binary() {
        let status = "Name:\tkeepassxc\nState:\tS (sleeping)\nPid:\t73\nUid:\t1000\t1000\t1000\t1000\nNSpid:\t73\n";
        assert_eq!(
            parse_proc_status(status),
            Ok(("keepassxc".into(), [1000; 4], Some(vec![73])))
        );
        assert_eq!(
            parse_proc_status("Name:\tkeepassxc\nUid:\t1000\t1000\t1000\t1000\nNSpid:\t73\t2\n"),
            Ok(("keepassxc".into(), [1000; 4], Some(vec![73, 2])))
        );
        assert_eq!(parse_proc_status("Name:\tkeepassxc\n"), Err(Unsupported));
        assert_eq!(
            parse_argv0(b"/usr/bin/keepassxc\0--minimized\0"),
            b"/usr/bin/keepassxc"
        );
        assert_eq!(parse_argv0(b""), b"");

        use std::fs::{File, Permissions, set_permissions};
        use std::os::unix::fs::{PermissionsExt, symlink};
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().canonicalize().unwrap().join("keepassxc");
        File::create(&bin).unwrap();
        set_permissions(&bin, Permissions::from_mode(0o644)).unwrap();
        assert!(!is_canonical_executable_file(&bin));
        set_permissions(&bin, Permissions::from_mode(0o755)).unwrap();
        assert!(is_canonical_executable_file(&bin));
        let link = dir.path().canonicalize().unwrap().join("keepassxc-link");
        symlink(&bin, &link).unwrap();
        assert!(!is_canonical_executable_file(&link));
    }

    #[test]
    fn verifies_non_dumpable_native_and_nix_keepassxc_and_rejects_impostors() {
        let native = enrollment("/usr/bin/keepassxc");
        let uid = 1000;
        let pid = 73;

        // Native release build invoked by full path, symlink, or bare PATH name.
        assert_eq!(
            native.verify_process(
                pid,
                uid,
                &OwnerProcess::NonDumpable(non_dumpable(uid, pid, "/usr/bin/keepassxc"))
            ),
            Ok(())
        );
        let mut bare = non_dumpable(uid, pid, "/usr/bin/keepassxc");
        bare.argv0 = b"keepassxc".to_vec();
        bare.resolved_argv0 = None;
        assert_eq!(
            native.verify_process(pid, uid, &OwnerProcess::NonDumpable(bare)),
            Ok(())
        );
        let mut merged_usr = non_dumpable(uid, pid, "/usr/bin/keepassxc");
        merged_usr.argv0 = b"/bin/keepassxc".to_vec();
        assert_eq!(
            native.verify_process(pid, uid, &OwnerProcess::NonDumpable(merged_usr)),
            Ok(())
        );

        // Nix release build wrapped into `.keepassxc-wrapped`.
        let nix_exe = "/nix/store/aaaa-keepassxc-2.7.9/bin/keepassxc";
        let nix_wrapped = "/nix/store/aaaa-keepassxc-2.7.9/bin/.keepassxc-wrapped";
        let nix = enrollment(nix_exe);
        let mut nix_proc = non_dumpable(uid, pid, nix_exe);
        nix_proc.comm = ".keepassxc-wrap".into();
        nix_proc.argv0 = b"/run/current-system/sw/bin/keepassxc".to_vec();
        nix_proc.resolved_argv0 = Some(PathBuf::from(nix_exe));
        assert_eq!(
            nix.verify_process(pid, uid, &OwnerProcess::NonDumpable(nix_proc)),
            Ok(())
        );
        assert_eq!(
            nix.verify_process(
                pid,
                uid,
                &OwnerProcess::Executable(PathBuf::from(nix_wrapped))
            ),
            Ok(())
        );

        // Reject `.keepassxc-wrap` outside `/nix/store/`.
        let mut fake_nix = non_dumpable(uid, pid, "/usr/bin/keepassxc");
        fake_nix.comm = ".keepassxc-wrap".into();
        assert_eq!(
            native.verify_process(pid, uid, &OwnerProcess::NonDumpable(fake_nix)),
            Err(Unsupported)
        );

        // Reject setuid / cross-UID non-dumpable process.
        let mut setuid = non_dumpable(uid, pid, "/usr/bin/keepassxc");
        setuid.uids = [uid, 0, 0, 0];
        assert_eq!(
            native.verify_process(pid, uid, &OwnerProcess::NonDumpable(setuid)),
            Err(Denied)
        );

        // Reject missing installed enrolled executable.
        let mut uninstalled = non_dumpable(uid, pid, "/usr/bin/keepassxc");
        uninstalled.enrolled_installed = false;
        assert_eq!(
            native.verify_process(pid, uid, &OwnerProcess::NonDumpable(uninstalled)),
            Err(Unsupported)
        );

        // Reject other Secret Service providers, Flatpak/child PID namespace, AppImage, wrong path, relative argv0.
        let mutations: [&dyn Fn(&mut NonDumpableProcess); 8] = [
            &|p| p.comm = "gnome-keyring-d".into(),
            &|p| p.ns_pids = Some(vec![pid, 2]),
            &|p| {
                p.cgroup = "0::/user.slice/app-flatpak-org.keepassxc.KeePassXC.scope\n".into();
            },
            &|p| p.argv0 = b"/app/bin/keepassxc".to_vec(),
            &|p| {
                p.argv0 = b"/tmp/.mount_kp/usr/bin/keepassxc".to_vec();
            },
            &|p| p.argv0 = b"./keepassxc".to_vec(),
            &|p| {
                p.resolved_argv0 = Some(PathBuf::from("/usr/local/bin/keepassxc"));
            },
            &|p| p.resolved_argv0 = None,
        ];
        for mutate in mutations {
            let mut proc = non_dumpable(uid, pid, "/usr/bin/keepassxc");
            mutate(&mut proc);
            assert_eq!(
                native.verify_process(pid, uid, &OwnerProcess::NonDumpable(proc)),
                Err(Unsupported)
            );
        }
    }
}
