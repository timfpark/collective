//! Read-only, local input for the public draft preview (ADRs 0018 and 0019).
//! Only a completed capture reaches session code, never a live filesystem handle.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, ErrorKind, Read};
use std::path::{Path, PathBuf};

use collective_fs::draft::directory::{MAX_ENTRIES, validate_name};
use collective_fs::draft::file::MAX_FILE_BYTES;
use collective_fs::draft::snapshot::{Snapshot, SnapshotEntry, SnapshotLimits, build_snapshot};
use collective_fs::draft::{MAX_PATH_BYTES, MAX_PATH_COMPONENTS};
use collective_object::{FormatPolicy, ObjectError};
use rustix::fs::{self, AtFlags, Dir, FileType, Mode, OFlags, Stat, fstat, statat};

use crate::session::STORE_BYTES;

pub(crate) const LIMITS: SnapshotLimits = SnapshotLimits {
    max_entries: 4_096,
    max_content_bytes: STORE_BYTES,
};

/// Verified relative names in display order. `None` denotes a directory,
/// distinct from a file whose contents are empty.
pub(crate) type Entries = BTreeMap<String, Option<Vec<u8>>>;

pub(crate) struct Capture {
    pub path: PathBuf,
    pub entries: Entries,
    pub snapshot: Snapshot,
}

/// Capture all names (including dotfiles), kinds and file bytes beneath `path`.
/// The selected directory's own name and OS metadata are not part of the edition.
/// Count every name and file byte before deduplication, then require the encoded
/// batch to fit one preview store. Nothing is stored, published or served here.
///
/// Use a quiescent directory. A second bounded pass checks the inventory and
/// bytes, but cannot provide an atomic filesystem snapshot against writers.
pub fn import_directory(path: &Path) -> io::Result<Snapshot> {
    Ok(capture(path)?.snapshot)
}

pub(crate) fn capture(path: &Path) -> io::Result<Capture> {
    let root = open_root(path)?;
    let original = fstat(&root)?;
    // Resolve the display name only after checking the caller's original
    // path without following links. Never import through a resolved alias.
    let resolved = path.canonicalize()?;
    unchanged(&original, &fstat(open_root(&resolved)?)?)?;
    let inputs = collect(&root, LIMITS)?;
    let entries = verify(&root, inputs)?;
    unchanged(&original, &fstat(open_root(path)?)?)?;
    let snapshot = build(&entries)?;
    Ok(Capture {
        path: resolved,
        entries,
        snapshot,
    })
}

/// The owner applies the same public format and budgets to an attached
/// capture as the caller did before showing it for confirmation.
pub(crate) fn build(inputs: &Entries) -> io::Result<Snapshot> {
    let entries: Vec<_> = inputs
        .iter()
        .map(|(path, input)| match input {
            Some(bytes) => SnapshotEntry::File { path, bytes },
            None => SnapshotEntry::Directory { path },
        })
        .collect();
    let snapshot = build_snapshot(&entries, LIMITS, FormatPolicy::AllowDraft).map_err(invalid)?;
    let stored: u64 = snapshot
        .objects()
        .iter()
        .map(|object| object.raw_bytes().len() as u64)
        .sum();
    if stored > STORE_BYTES {
        return Err(io::Error::new(
            ErrorKind::FileTooLarge,
            "encoded snapshot exceeds the preview store",
        ));
    }
    Ok(snapshot)
}

pub(crate) fn open_root(path: &Path) -> io::Result<File> {
    // Reject links in the caller's path too, including before a trailing slash.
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

/// `name` must be one validated component, never a path.
pub(crate) fn open_child(parent: &File, name: &str, kind: FileType) -> io::Result<File> {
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

struct Input {
    stat: Stat,
    bytes: Option<Vec<u8>>,
}

struct DirNode {
    parent: Option<usize>,
    name: String,
    stat: Stat,
}

struct PendingDir {
    node: usize,
    path: String,
    depth: usize,
}

struct DirEntry {
    name: String,
    ino: u64,
    path: String,
}

enum DirHandle<'a> {
    Root(&'a File),
    Owned(File),
}

impl DirHandle<'_> {
    fn as_file(&self) -> &File {
        match self {
            Self::Root(file) => file,
            Self::Owned(file) => file,
        }
    }
}

fn collect(root: &File, mut limits: SnapshotLimits) -> io::Result<BTreeMap<String, Input>> {
    let mut inputs = BTreeMap::new();
    walk(root, &mut limits, &mut |path, input| {
        if inputs.insert(path, input).is_some() {
            return Err(changed());
        }
        Ok(())
    })?;
    Ok(inputs)
}

fn verify(root: &File, mut inputs: BTreeMap<String, Input>) -> io::Result<Entries> {
    let mut remaining = LIMITS;
    let mut verified = Entries::new();
    walk(root, &mut remaining, &mut |path, input| {
        let previous = inputs.remove(&path).ok_or_else(changed)?;
        unchanged(&previous.stat, &input.stat)?;
        if previous.bytes != input.bytes {
            return Err(changed());
        }
        verified.insert(path, previous.bytes);
        Ok(())
    })?;
    if !inputs.is_empty() {
        return Err(changed());
    }
    Ok(verified)
}

fn walk(
    root: &File,
    remaining: &mut SnapshotLimits,
    visit: &mut impl FnMut(String, Input) -> io::Result<()>,
) -> io::Result<()> {
    let mut dirs: Vec<DirNode> = Vec::new();
    let mut pending: Vec<PendingDir> = Vec::new();
    let mut current = Some((None::<usize>, String::new(), 0usize, DirHandle::Root(root)));

    while let Some((current_node, prefix, depth, parent)) = current.take() {
        let directory = fstat(parent.as_file())?;
        if let Some(node) = current_node {
            unchanged(&dirs[node].stat, &directory)?;
        }
        // Drain and close the directory stream before opening children so deep
        // trees keep a small constant number of open file descriptors.
        let entries = read_entries(parent.as_file(), &prefix, depth, remaining)?;
        let mut next_dir: Option<(PendingDir, File)> = None;

        for entry in entries {
            // The joined path is only for the builder. Ask the OS about one
            // checked name at a time, relative to its already-open parent.
            let stat = statat(parent.as_file(), &entry.name, AtFlags::SYMLINK_NOFOLLOW)?;
            if stat.st_dev != directory.st_dev {
                return Err(ErrorKind::CrossesDevices.into());
            }
            if stat.st_ino != entry.ino {
                return Err(changed());
            }
            let kind = FileType::from_raw_mode(stat.st_mode);
            let child = open_child(parent.as_file(), &entry.name, kind)?;
            unchanged(&stat, &fstat(&child)?)?;
            if kind.is_dir() {
                unchanged(
                    &stat,
                    &statat(parent.as_file(), &entry.name, AtFlags::SYMLINK_NOFOLLOW)?,
                )?;
                let node = dirs.len();
                dirs.push(DirNode {
                    parent: current_node,
                    name: entry.name,
                    stat,
                });
                visit(entry.path.clone(), Input { stat, bytes: None })?;
                let queued = PendingDir {
                    node,
                    path: entry.path,
                    depth: depth + 1,
                };
                if let Some((previous, previous_file)) = next_dir.replace((queued, child)) {
                    drop(previous_file);
                    pending.push(previous);
                }
            } else {
                let bytes = read_file(&child, stat.st_size, remaining)?;
                drop(child);
                unchanged(
                    &stat,
                    &statat(parent.as_file(), &entry.name, AtFlags::SYMLINK_NOFOLLOW)?,
                )?;
                visit(
                    entry.path,
                    Input {
                        stat,
                        bytes: Some(bytes),
                    },
                )?;
            }
        }

        unchanged(&directory, &fstat(parent.as_file())?)?;
        drop(parent);

        if let Some((next, file)) = next_dir {
            current = Some((
                Some(next.node),
                next.path,
                next.depth,
                DirHandle::Owned(file),
            ));
        } else if let Some(next) = pending.pop() {
            let file = open_dir(root, &dirs, next.node)?;
            current = Some((
                Some(next.node),
                next.path,
                next.depth,
                DirHandle::Owned(file),
            ));
        }
    }
    Ok(())
}

fn read_entries(
    parent: &File,
    prefix: &str,
    depth: usize,
    remaining: &mut SnapshotLimits,
) -> io::Result<Vec<DirEntry>> {
    let mut entries = Vec::new();
    for entry in Dir::read_from(parent)? {
        let entry = entry?;
        let name = entry
            .file_name()
            .to_str()
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "directory name is not UTF-8"))?;
        if matches!(name, "." | "..") {
            continue;
        }
        if entries.len() == MAX_ENTRIES || remaining.max_entries == 0 {
            return Err(io::Error::new(ErrorKind::InvalidData, "too many entries"));
        }
        remaining.max_entries -= 1;
        validate_name(name).map_err(invalid)?;
        let path = if prefix.is_empty() {
            name.to_owned()
        } else {
            format!("{prefix}/{name}")
        };
        if depth == MAX_PATH_COMPONENTS || path.len() > MAX_PATH_BYTES {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "snapshot path too long",
            ));
        }
        entries.push(DirEntry {
            name: name.to_owned(),
            ino: entry.ino(),
            path,
        });
    }
    Ok(entries)
}

fn open_dir(root: &File, dirs: &[DirNode], mut node: usize) -> io::Result<File> {
    let mut chain = Vec::new();
    loop {
        chain.push(node);
        match dirs[node].parent {
            Some(parent) => node = parent,
            None => break,
        }
    }
    let mut ids = chain.into_iter().rev();
    let first = ids.next().ok_or_else(changed)?;
    let mut cur = step_dir(root, &dirs[first])?;
    for id in ids {
        cur = step_dir(&cur, &dirs[id])?;
    }
    Ok(cur)
}

fn step_dir(parent: &File, entry: &DirNode) -> io::Result<File> {
    let parent_dev = fstat(parent)?.st_dev;
    let stat = statat(parent, &entry.name, AtFlags::SYMLINK_NOFOLLOW)?;
    if stat.st_dev != parent_dev {
        return Err(ErrorKind::CrossesDevices.into());
    }
    unchanged(&entry.stat, &stat)?;
    let child = open_child(parent, &entry.name, FileType::Directory)?;
    unchanged(&entry.stat, &fstat(&child)?)?;
    Ok(child)
}

fn read_file(file: &File, size: i64, remaining: &mut SnapshotLimits) -> io::Result<Vec<u8>> {
    let size = u64::try_from(size).map_err(|_| changed())?;
    if size > MAX_FILE_BYTES || size > remaining.max_content_bytes {
        return Err(io::Error::new(
            ErrorKind::FileTooLarge,
            "snapshot content too large",
        ));
    }
    remaining.max_content_bytes -= size;
    let mut bytes = Vec::with_capacity(size as usize + 1);
    file.take(size + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 != size {
        return Err(changed());
    }
    Ok(bytes)
}

fn unchanged(before: &Stat, after: &Stat) -> io::Result<()> {
    if before.st_dev != after.st_dev
        || before.st_ino != after.st_ino
        || before.st_mode != after.st_mode
        || before.st_size != after.st_size
        || before.st_mtime != after.st_mtime
        || before.st_mtime_nsec != after.st_mtime_nsec
        || before.st_ctime != after.st_ctime
        || before.st_ctime_nsec != after.st_ctime_nsec
    {
        return Err(changed());
    }
    Ok(())
}

fn changed() -> io::Error {
    io::Error::new(ErrorKind::InvalidData, "source changed during import")
}

fn invalid(error: ObjectError) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, error)
}

#[cfg(test)]
mod tests;
