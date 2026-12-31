//! No-follow opens shared with the caller's snapshot importer.

use std::fs::File;
use std::io::{self, ErrorKind};
use std::path::Path;

use rustix::fs::{self, FileType, Mode, OFlags};

/// Reject links in the caller's path too, including before a trailing slash.
pub fn open_root(path: &Path) -> io::Result<File> {
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC;
    #[cfg(target_os = "linux")]
    let root = fs::openat2(
        fs::CWD,
        path,
        flags,
        Mode::empty(),
        fs::ResolveFlags::NO_SYMLINKS,
    )?;
    #[cfg(target_os = "macos")]
    let root = fs::open(path, flags | OFlags::NOFOLLOW_ANY, Mode::empty())?;
    Ok(root.into())
}

/// Open one checked component. Compare its identity and kind to the
/// no-follow stat before using it.
pub fn open_child(parent: &File, name: &str, kind: FileType) -> io::Result<File> {
    if matches!(name, "" | "." | "..") || name.contains(['/', '\0']) {
        return Err(ErrorKind::InvalidInput.into());
    }
    let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW;
    let flags = match kind {
        FileType::Directory => flags | OFlags::DIRECTORY,
        // A substitution between statat and openat must not block on a FIFO.
        FileType::RegularFile => flags | OFlags::NONBLOCK | OFlags::NOCTTY,
        _ => {
            return Err(io::Error::new(
                ErrorKind::Unsupported,
                "unsupported directory entry",
            ));
        }
    };
    #[cfg(target_os = "linux")]
    let child = fs::openat2(
        parent,
        name,
        flags,
        Mode::empty(),
        fs::ResolveFlags::BENEATH | fs::ResolveFlags::NO_XDEV,
    )?;
    #[cfg(target_os = "macos")]
    let child = fs::openat(parent, name, flags, Mode::empty())?;
    Ok(child.into())
}
