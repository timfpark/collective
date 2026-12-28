//! Read-only, local input for public snapshots and working-folder review
//! (ADRs 0018, 0019 and 0023).
//! Only a completed capture reaches session code, never a live filesystem handle.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::fs::File;
use std::io::{self, ErrorKind, Read};
use std::os::unix::ffi::OsStrExt;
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
    let scan = Scan::read(&root, &include_all).map_err(|error| error.source)?;
    let entries = scan
        .inputs
        .into_iter()
        .map(|(path, input)| (path, input.bytes))
        .collect::<Entries>();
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
pub(crate) fn build<'a>(
    inputs: impl IntoIterator<Item = (&'a String, &'a Option<Vec<u8>>)>,
) -> io::Result<Snapshot> {
    let entries: Vec<_> = inputs
        .into_iter()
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

/// Keep the source identities with the reviewed bytes, outside the snapshot.
pub(crate) struct Scan {
    root: Stat,
    inputs: BTreeMap<String, Input>,
}

/// The path is for local review only. The public preview still reports just
/// the underlying error, never a rejected name.
#[derive(Debug)]
pub(crate) struct ScanError {
    pub path: PathBuf,
    pub source: io::Error,
}

fn at<E: Into<io::Error>>(path: impl AsRef<Path>) -> impl FnOnce(E) -> ScanError {
    move |source| ScanError {
        path: path.as_ref().to_owned(),
        source: source.into(),
    }
}

type Include<'a> = dyn Fn(&str, &Stat) -> io::Result<bool> + 'a;

fn include_all(_: &str, _: &Stat) -> io::Result<bool> {
    Ok(true)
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

impl Scan {
    pub(crate) fn read(root: &File, include: &Include<'_>) -> Result<Self, ScanError> {
        let scan = Self::collect(root, LIMITS, include)?;
        scan.verify(root, include)?;
        Ok(scan)
    }

    fn collect(
        root: &File,
        limits: SnapshotLimits,
        include: &Include<'_>,
    ) -> Result<Self, ScanError> {
        let mut scan = Self {
            root: fstat(root).map_err(at(""))?,
            inputs: BTreeMap::new(),
        };
        walk(root, limits, include, |path, input| {
            if scan.inputs.insert(path.to_owned(), input).is_some() {
                return Err(changed());
            }
            Ok(())
        })?;
        Ok(scan)
    }

    pub(crate) fn entries(&self) -> impl Iterator<Item = (&String, &Option<Vec<u8>>)> {
        self.inputs.iter().map(|(path, input)| (path, &input.bytes))
    }

    /// Reopen every included entry from the bound root, never by a display path.
    /// No metadata or length match is sufficient to skip the byte comparison.
    pub(crate) fn verify(&self, root: &File, include: &Include<'_>) -> Result<(), ScanError> {
        let mut pending: BTreeMap<_, _> = self
            .inputs
            .iter()
            .map(|(path, input)| (path.as_str(), input))
            .collect();
        walk(root, LIMITS, include, |path, input| {
            let previous = pending.remove(path).ok_or_else(changed)?;
            unchanged(&previous.stat, &input.stat)?;
            if previous.bytes != input.bytes {
                return Err(changed());
            }
            Ok(())
        })?;
        if let Some((path, _)) = pending.first_key_value() {
            return Err(at(path)(changed()));
        }
        unchanged(&self.root, &fstat(root).map_err(at(""))?).map_err(at(""))
    }
}

fn walk(
    root: &File,
    mut remaining: SnapshotLimits,
    include: &Include<'_>,
    mut visit: impl FnMut(&str, Input) -> io::Result<()>,
) -> Result<(), ScanError> {
    let mut dirs: Vec<DirNode> = Vec::new();
    let mut pending: Vec<PendingDir> = Vec::new();
    let mut current = Some((None::<usize>, String::new(), 0usize, DirHandle::Root(root)));

    while let Some((current_node, prefix, depth, parent)) = current.take() {
        let directory = fstat(parent.as_file()).map_err(at(&prefix))?;
        if let Some(node) = current_node {
            unchanged(&dirs[node].stat, &directory).map_err(at(&prefix))?;
        }
        // Drain and close the directory stream before opening children so deep
        // trees keep a small constant number of open file descriptors.
        let entries = read_entries(parent.as_file(), &prefix, depth, &mut remaining)?;
        let mut next_dir: Option<(PendingDir, File)> = None;

        for entry in entries {
            let Some((input, child)) = read_entry(
                parent.as_file(),
                &directory,
                &entry,
                include,
                &mut remaining,
            )
            .map_err(at(&entry.path))?
            else {
                continue;
            };
            let stat = input.stat;
            visit(&entry.path, input).map_err(at(&entry.path))?;
            if let Some(child) = child {
                let node = dirs.len();
                dirs.push(DirNode {
                    parent: current_node,
                    name: entry.name,
                    stat,
                });
                let queued = PendingDir {
                    node,
                    path: entry.path,
                    depth: depth + 1,
                };
                if let Some((previous, previous_file)) = next_dir.replace((queued, child)) {
                    drop(previous_file);
                    pending.push(previous);
                }
            }
        }

        let after = fstat(parent.as_file()).map_err(at(&prefix))?;
        unchanged(&directory, &after).map_err(at(&prefix))?;
        drop(parent);

        if let Some((next, file)) = next_dir {
            current = Some((
                Some(next.node),
                next.path,
                next.depth,
                DirHandle::Owned(file),
            ));
        } else if let Some(next) = pending.pop() {
            let file = open_dir(root, &dirs, next.node).map_err(at(&next.path))?;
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

fn read_entry(
    parent: &File,
    directory: &Stat,
    entry: &DirEntry,
    include: &Include<'_>,
    remaining: &mut SnapshotLimits,
) -> io::Result<Option<(Input, Option<File>)>> {
    // The joined path is for scope and display only. Open one checked name
    // relative to its parent, and never open an excluded subtree.
    let stat = statat(parent, &entry.name, AtFlags::SYMLINK_NOFOLLOW)?;
    if stat.st_dev != directory.st_dev {
        return Err(ErrorKind::CrossesDevices.into());
    }
    if stat.st_ino != entry.ino {
        return Err(changed());
    }
    if !include(&entry.path, &stat)? {
        return Ok(None);
    }
    let kind = FileType::from_raw_mode(stat.st_mode);
    let child = open_child(parent, &entry.name, kind)?;
    unchanged(&stat, &fstat(&child)?)?;
    let bytes = if kind.is_dir() {
        None
    } else {
        Some(read_file(&child, stat.st_size, remaining)?)
    };
    unchanged(
        &stat,
        &statat(parent, &entry.name, AtFlags::SYMLINK_NOFOLLOW)?,
    )?;
    Ok(Some((
        Input { stat, bytes },
        kind.is_dir().then_some(child),
    )))
}

fn read_entries(
    parent: &File,
    prefix: &str,
    depth: usize,
    remaining: &mut SnapshotLimits,
) -> Result<Vec<DirEntry>, ScanError> {
    let mut entries = Vec::new();
    let mut names = BTreeSet::new();
    for entry in Dir::read_from(parent).map_err(at(prefix))? {
        let entry = entry.map_err(at(prefix))?;
        let name = entry.file_name().to_str().map_err(|_| {
            let name = OsStr::from_bytes(entry.file_name().to_bytes());
            at(Path::new(prefix).join(name))(io::Error::new(
                ErrorKind::InvalidData,
                "directory name is not UTF-8",
            ))
        })?;
        if matches!(name, "." | "..") {
            continue;
        }
        let path = if prefix.is_empty() {
            name.to_owned()
        } else {
            format!("{prefix}/{name}")
        };
        if entries.len() == MAX_ENTRIES || remaining.max_entries == 0 {
            return Err(at(path)(io::Error::new(
                ErrorKind::InvalidData,
                "too many entries",
            )));
        }
        remaining.max_entries -= 1;
        validate_name(name).map_err(invalid).map_err(at(&path))?;
        // Check collisions before exclusions can hide one of the names.
        if !names.insert(name.to_ascii_lowercase()) {
            return Err(at(path)(io::Error::new(
                ErrorKind::InvalidData,
                "duplicate or case-colliding directory names",
            )));
        }
        if depth == MAX_PATH_COMPONENTS || path.len() > MAX_PATH_BYTES {
            return Err(at(path)(io::Error::new(
                ErrorKind::InvalidData,
                "snapshot path too long",
            )));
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
        || before.st_nlink != after.st_nlink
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
