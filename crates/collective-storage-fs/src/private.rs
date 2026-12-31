//! Capability-relative access, including for staging and backup locations.
//! Never repair a suspect location or create an absent parent on reopen.

mod location;
pub use location::{PrivateLocation, account_home};

use std::fs::File;
use std::io::{self, ErrorKind};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use nix::sys::statfs;
use rustix::fs::{self, AtFlags, FileType, Mode, OFlags, Stat, fstat, statat};
use rustix::process::geteuid;

/// An open account directory with a checked chain back to a trusted anchor.
/// Use only generic engine names or opaque selectors under it. A returned
/// file is a capability; use it directly, not a reconstructed pathname.
#[derive(Clone)]
pub struct PrivateDirectory(Arc<Directory>);

struct Directory {
    file: File,
    location: Location,
}

enum Location {
    Anchor(PathBuf),
    Child(PrivateDirectory, String),
}

impl PrivateDirectory {
    /// Match an existing absolute path to an independently trusted, open
    /// directory on the expected mount. Never obtain `trusted` by blindly
    /// opening the supplied path: an unmounted volume may expose another
    /// directory there. No symlinks, including in the anchor path.
    pub fn anchor(path: &Path, trusted: &File) -> io::Result<Self> {
        if !path.is_absolute() || path.components().any(|part| part == Component::ParentDir) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let file = open_anchor(path)?;
        same_directory(trusted, &file)?;
        validate(&file, FileType::Directory)?;
        Ok(Self(Arc::new(Directory {
            file,
            location: Location::Anchor(path.into()),
        })))
    }

    /// Revalidate ancestor identities and access before relying on a handle.
    pub fn recheck(&self) -> io::Result<()> {
        self.reopen().map(drop)
    }

    /// A nonempty directory cannot be proposed as unused. This observation
    /// never authorizes creation: check again under the account lock.
    pub fn is_empty(&self) -> io::Result<bool> {
        let parent = self.reopen()?;
        for entry in fs::Dir::read_from(&parent)? {
            if !matches!(entry?.file_name().to_bytes(), b"." | b"..") {
                return Ok(false);
            }
        }
        self.recheck()?;
        Ok(true)
    }

    /// An independent open file description, including for an owner's lock.
    pub(crate) fn reopen(&self) -> io::Result<File> {
        let current = match &self.0.location {
            Location::Anchor(path) => open_anchor(path)?,
            Location::Child(parent, name) => {
                parent.recheck()?;
                open_at(&parent.0.file, name, FileType::Directory, false)?
            }
        };
        same_directory(&self.0.file, &current)?;
        validate(&self.0.file, FileType::Directory)?;
        Ok(current)
    }

    fn original(&self) -> PathBuf {
        match &self.0.location {
            Location::Anchor(path) => path.clone(),
            Location::Child(parent, name) => parent.original().join(name),
        }
    }

    /// SQLite's native VFS needs a pathname. Use only the original checked
    /// chain, with NOFOLLOW and a retained descriptor checked across the open.
    pub(crate) fn sqlite_path(&self, name: &str, file: &File) -> io::Result<PathBuf> {
        self.recheck_file(name, file)?;
        Ok(self.original().join(name))
    }

    /// Create exactly one new `0700` directory. Existing entries are errors.
    pub fn create_dir(&self, name: &str) -> io::Result<Self> {
        check_name(name)?;
        self.recheck()?;
        fs::mkdirat(&self.0.file, name, Mode::RWXU)?;
        self.open_dir(name)
    }

    pub fn open_dir(&self, name: &str) -> io::Result<Self> {
        let file = self.child(name, FileType::Directory, false)?;
        Ok(Self(Arc::new(Directory {
            file,
            location: Location::Child(self.clone(), name.into()),
        })))
    }

    /// Create a `0600` file exclusively, never replacing or truncating.
    pub fn create_file(&self, name: &str) -> io::Result<File> {
        self.child(name, FileType::RegularFile, true)
    }

    /// Open an existing single-link file for reading and writing.
    pub fn open_file(&self, name: &str) -> io::Result<File> {
        self.child(name, FileType::RegularFile, false)
    }

    /// Check a retained descriptor against its original name before reuse.
    pub fn recheck_file(&self, name: &str, file: &File) -> io::Result<()> {
        check_name(name)?;
        self.recheck()?;
        self.check_entry(name, &validate(file, FileType::RegularFile)?)
    }

    /// Make a new private file and its directory entry durable before use.
    pub fn sync_file(&self, name: &str, file: &File) -> crate::Result<()> {
        use crate::objects::{io_error, sync};

        self.recheck_file(name, file).map_err(io_error)?;
        sync(file)?;
        sync(&self.reopen().map_err(io_error)?)?;
        self.recheck_file(name, file).map_err(io_error)
    }

    fn child(&self, name: &str, kind: FileType, create: bool) -> io::Result<File> {
        check_name(name)?;
        self.recheck()?;
        let parent = &self.0.file;
        let before = if create {
            None
        } else {
            let entry = statat(parent, name, AtFlags::SYMLINK_NOFOLLOW)?;
            check_mode(&entry, kind)?;
            Some(entry)
        };
        let file = open_at(parent, name, kind, create)?;
        let opened = validate(&file, kind)?;
        if let Some(entry) = before {
            same_node(&entry, &opened)?;
        }
        self.check_entry(name, &opened)?;
        self.recheck()?;
        Ok(file)
    }

    fn check_entry(&self, name: &str, opened: &Stat) -> io::Result<()> {
        let parent = &self.0.file;
        if opened.st_dev != fstat(parent)?.st_dev {
            return Err(ErrorKind::CrossesDevices.into());
        }
        #[cfg(target_os = "linux")]
        if mount_id(parent, name)? != mount_id(parent, "")? {
            return Err(ErrorKind::CrossesDevices.into());
        }
        same_node(opened, &statat(parent, name, AtFlags::SYMLINK_NOFOLLOW)?)
    }
}

fn check_name(name: &str) -> io::Result<()> {
    if matches!(name, "" | "." | "..") || name.contains(['/', '\0']) {
        return Err(ErrorKind::InvalidInput.into());
    }
    Ok(())
}

pub(crate) fn open_anchor(path: &Path) -> io::Result<File> {
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC;
    #[cfg(target_os = "linux")]
    let fd = fs::openat2(
        fs::CWD,
        path,
        flags,
        Mode::empty(),
        fs::ResolveFlags::NO_SYMLINKS,
    )?;
    #[cfg(target_os = "macos")]
    let fd = fs::open(path, flags | OFlags::NOFOLLOW_ANY, Mode::empty())?;
    Ok(fd.into())
}

fn open_at(parent: &File, name: &str, kind: FileType, create: bool) -> io::Result<File> {
    let mut flags = OFlags::CLOEXEC | OFlags::NOFOLLOW;
    flags |= if kind == FileType::Directory {
        OFlags::DIRECTORY | OFlags::RDONLY
    } else {
        OFlags::RDWR | OFlags::NONBLOCK | OFlags::NOCTTY
    };
    let mut mode = Mode::empty();
    if create {
        flags |= OFlags::CREATE | OFlags::EXCL;
        mode = Mode::RUSR | Mode::WUSR;
    }
    #[cfg(target_os = "linux")]
    let fd = fs::openat2(
        parent,
        name,
        flags,
        mode,
        fs::ResolveFlags::BENEATH | fs::ResolveFlags::NO_XDEV | fs::ResolveFlags::NO_SYMLINKS,
    )?;
    #[cfg(target_os = "macos")]
    let fd = fs::openat(parent, name, flags, mode)?;
    Ok(fd.into())
}

fn same_node(expected: &Stat, actual: &Stat) -> io::Result<()> {
    if expected.st_dev != actual.st_dev
        || expected.st_ino != actual.st_ino
        || expected.st_nlink != actual.st_nlink
        || expected.st_uid != actual.st_uid
        || expected.st_mode != actual.st_mode
    {
        return Err(ErrorKind::PermissionDenied.into());
    }
    Ok(())
}

fn same_directory(expected: &File, actual: &File) -> io::Result<()> {
    same_node(&fstat(expected)?, &fstat(actual)?)?;
    #[cfg(target_os = "linux")]
    if mount_id(expected, "")? != mount_id(actual, "")? {
        return Err(ErrorKind::CrossesDevices.into());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn mount_id(file: &File, name: &str) -> io::Result<u64> {
    let mask = fs::StatxFlags::MNT_ID;
    let info = fs::statx(
        file,
        name,
        AtFlags::EMPTY_PATH | AtFlags::SYMLINK_NOFOLLOW,
        mask,
    )?;
    if info.stx_mask & mask.bits() == 0 {
        return Err(ErrorKind::Unsupported.into());
    }
    Ok(info.stx_mnt_id)
}

fn check_mode(stat: &Stat, kind: FileType) -> io::Result<()> {
    let mode = if kind == FileType::Directory {
        0o700
    } else {
        0o600
    };
    if stat.st_uid != geteuid().as_raw()
        || FileType::from_raw_mode(stat.st_mode) != kind
        || stat.st_mode & 0o7777 != mode
        || stat.st_nlink == 0
        || (kind == FileType::RegularFile && stat.st_nlink != 1)
    {
        return Err(ErrorKind::PermissionDenied.into());
    }
    Ok(())
}

fn validate(file: &File, kind: FileType) -> io::Result<Stat> {
    let stat = fstat(file)?;
    check_mode(&stat, kind)?;
    check_mount(file)?;
    check_acl(file, kind)?;
    Ok(stat)
}

#[cfg(target_os = "macos")]
fn check_mount(file: &File) -> io::Result<()> {
    use nix::libc::{MNT_IGNORE_OWNERSHIP, MNT_LOCAL, MNT_RDONLY, MNT_UNION};

    let flags = fs::fstatfs(file)?.f_flags;
    if statfs::fstatfs(file)?.filesystem_type_name() != "apfs"
        || flags & MNT_LOCAL as u32 == 0
        || flags & (MNT_RDONLY | MNT_UNION | MNT_IGNORE_OWNERSHIP) as u32 != 0
    {
        return Err(ErrorKind::Unsupported.into());
    }
    Ok(())
}

#[cfg(target_os = "macos")]
fn check_acl(file: &File, _: FileType) -> io::Result<()> {
    use std::os::fd::AsFd;
    if !calcifer_macos_acl::read_acl(file.as_fd())?.is_empty() {
        return Err(ErrorKind::PermissionDenied.into());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn check_mount(file: &File) -> io::Result<()> {
    let info = statfs::fstatfs(file)?;
    if !matches!(
        info.filesystem_type(),
        statfs::EXT4_SUPER_MAGIC | statfs::BTRFS_SUPER_MAGIC
    ) || info.flags().contains(nix::sys::statvfs::FsFlags::ST_RDONLY)
    {
        return Err(ErrorKind::Unsupported.into());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn check_acl(file: &File, kind: FileType) -> io::Result<()> {
    let require_absent = |name: &str| -> io::Result<()> {
        match fs::fgetxattr_query(file, name) {
            Err(rustix::io::Errno::NODATA) => Ok(()),
            Err(error) => Err(error.into()),
            Ok(_) => Err(ErrorKind::PermissionDenied.into()),
        }
    };
    require_absent("system.posix_acl_access")?;
    if kind == FileType::Directory {
        require_absent("system.posix_acl_default")?;
    }
    Ok(())
}
