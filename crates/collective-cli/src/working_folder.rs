//! Caller-side working folders (ADR 0023). The registry is supplied in memory;
//! neither a session nor a file in the content tree can select a folder.

use std::fs::File;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};

use collective_fs::draft::path_components;
use rustix::fs::{AtFlags, FileType, Stat, fstat, statat};

use crate::import::{open_child, open_root};

pub mod review;

#[derive(Debug)]
pub enum Error {
    UnsafePath,
    ConflictingExclusions,
    Overlap {
        existing: PathBuf,
        proposed: PathBuf,
    },
    Ambiguous {
        first: PathBuf,
        second: PathBuf,
    },
    Changed(PathBuf),
    Outside(PathBuf),
    BaseChanged(PathBuf),
    ExcludedInBase(PathBuf),
    Cancelled,
    Inaccessible {
        path: PathBuf,
        source: io::Error,
    },
}

fn inaccessible(path: &Path) -> impl FnOnce(io::Error) -> Error + '_ {
    move |source| Error::Inaccessible {
        path: path.to_owned(),
        source,
    }
}

type Identity = (u64, u64);

fn identity(file: &File) -> io::Result<Identity> {
    let meta = file.metadata()?;
    Ok((meta.dev(), meta.ino()))
}

/// A physical location and a live handle. Keeping the handle prevents inode
/// reuse after deletion; reopening the location detects an unmount or swap.
#[derive(Debug)]
pub struct Directory {
    path: PathBuf,
    file: File,
    id: Identity,
}

impl Directory {
    /// Capture in the calling process, not in a host. Check the OS-resolved
    /// name against `.` itself, without consulting the shell's logical PWD.
    pub fn current() -> Result<Self, Error> {
        let dot = Path::new(".");
        let here = open_root(dot).map_err(inaccessible(dot))?;
        let path = std::env::current_dir().map_err(inaccessible(dot))?;
        let directory = Self::open(&path)?;
        if directory.id != identity(&here).map_err(inaccessible(dot))? {
            return Err(Error::Changed(path));
        }
        Ok(directory)
    }

    fn open(path: &Path) -> Result<Self, Error> {
        if !path.is_absolute()
            || path.components().any(|part| part == Component::ParentDir)
            || path.components().collect::<PathBuf>().as_os_str() != path.as_os_str()
        {
            return Err(Error::UnsafePath);
        }
        let file = open_root(path).map_err(inaccessible(path))?;
        Ok(Self {
            path: path.to_owned(),
            id: identity(&file).map_err(inaccessible(path))?,
            file,
        })
    }

    fn verify(&self) -> Result<(), Error> {
        if Self::open(&self.path)?.id != self.id {
            return Err(Error::Changed(self.path.clone()));
        }
        Ok(())
    }

    fn encloses(&self, other: &Self) -> bool {
        other.path.starts_with(&self.path) || other.id == self.id
    }

    fn inspect(&self, relative: &str, account: &Self) -> Result<Option<Identity>, Error> {
        let names = path_components(relative).map_err(|_| Error::UnsafePath)?;
        inspect_descendant(&self.file, &account.file, names).map_err(|source| Error::Inaccessible {
            path: self.path.join(relative),
            source,
        })
    }
}

/// Return the directory identity if present. A regular file or a name that
/// doesn't exist yet is valid for an exclusion, but never for the caller.
/// Don't open leaf files, follow links or cross filesystems.
fn inspect_descendant<'a>(
    root: &File,
    account: &File,
    names: impl Iterator<Item = &'a str>,
) -> io::Result<Option<Identity>> {
    let device = fstat(root)?.st_dev;
    let protected = fstat(account)?;
    let mut parent = root.try_clone()?;
    let mut names = names.peekable();
    while let Some(name) = names.next() {
        let entry = match statat(&parent, name, AtFlags::SYMLINK_NOFOLLOW) {
            Err(rustix::io::Errno::NOENT) => return Ok(None),
            result => result?,
        };
        if entry.st_dev != device {
            return Err(io::ErrorKind::CrossesDevices.into());
        }
        let kind = working_kind(&entry, &protected)?;
        if kind == FileType::RegularFile && names.peek().is_none() {
            return Ok(None);
        }
        if !kind.is_dir() {
            return Err(io::ErrorKind::Unsupported.into());
        }
        let child = open_child(&parent, name, kind)?;
        let opened = fstat(&child)?;
        if opened.st_dev != device || opened.st_ino != entry.st_ino {
            return Err(io::Error::other("directory changed during lookup"));
        }
        parent = child;
    }
    identity(&parent).map(Some)
}

fn working_kind(entry: &Stat, protected: &Stat) -> io::Result<FileType> {
    // The account directory could have moved since the location checks.
    if entry.st_dev == protected.st_dev && entry.st_ino == protected.st_ino {
        return Err(io::Error::other("path enters account storage"));
    }
    match FileType::from_raw_mode(entry.st_mode) {
        FileType::Directory => Ok(FileType::Directory),
        FileType::RegularFile if entry.st_nlink == 1 => Ok(FileType::RegularFile),
        _ => Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "links and special files cannot be saved",
        )),
    }
}

#[derive(Debug)]
struct Binding {
    root: Directory,
    exclusions: Vec<String>,
}

/// Disposable, independent of the account's session registry. The caller
/// supplies the resolved, existing account-state directory to keep out of every tree.
pub struct Registry {
    account: Directory,
    bindings: Vec<Binding>,
}

impl Registry {
    pub fn new(account: &Path) -> Result<Self, Error> {
        Ok(Self {
            account: Directory::open(account)?,
            bindings: Vec::new(),
        })
    }

    /// Bind the entire caller directory, never a reader alias or a subtree
    /// chosen by an exclusion. Install nothing until all checks succeed.
    pub fn bind(&mut self, caller: Directory, exclusions: &[&str]) -> Result<(), Error> {
        caller.verify()?;
        for other in std::iter::once(&self.account).chain(self.bindings.iter().map(|b| &b.root)) {
            other.verify()?;
            if other.encloses(&caller) || caller.encloses(other) {
                return Err(Error::Overlap {
                    existing: other.path.clone(),
                    proposed: caller.path,
                });
            }
        }
        for (i, &path) in exclusions.iter().enumerate() {
            let _ = path_components(path).map_err(|_| Error::UnsafePath)?;
            if exclusions[..i].iter().any(|prior| conflict(prior, path)) {
                return Err(Error::ConflictingExclusions);
            }
            caller.inspect(path, &self.account)?;
        }
        self.account.verify()?;
        caller.verify()?;
        self.bindings.push(Binding {
            root: caller,
            exclusions: exclusions.iter().map(|&path| path.to_owned()).collect(),
        });
        Ok(())
    }

    /// Only `Ok(None)` means outside. Recheck the registered locations, not
    /// every parent of the caller: a moved root may now enclose the caller
    /// under an entirely different name. An inconsistent registry is an error.
    pub fn resolve(&self, caller: &Directory) -> Result<Option<WorkingFolder<'_>>, Error> {
        caller.verify()?;
        self.account.verify()?;
        let mut candidate = None;
        for binding in &self.bindings {
            binding.root.verify()?;
            if binding.root.encloses(caller)
                && let Some(first) = candidate.replace(binding)
            {
                return Err(Error::Ambiguous {
                    first: first.root.path.clone(),
                    second: binding.root.path.clone(),
                });
            }
        }
        let Some(binding) = candidate else {
            return Ok(None);
        };
        let root = &binding.root;
        let relative = caller
            .path
            .strip_prefix(&root.path)
            .map_err(|_| Error::Changed(root.path.clone()))?
            .to_str()
            .ok_or(Error::UnsafePath)?;
        let actual = if relative.is_empty() {
            Some(root.id)
        } else {
            root.inspect(relative, &self.account)?
        };
        if actual != Some(caller.id) || self.account.encloses(caller) {
            return Err(Error::Changed(caller.path.clone()));
        }
        Ok(Some(WorkingFolder {
            binding,
            account: &self.account,
            relative_dir: relative.to_owned(),
        }))
    }
}

/// Duplicate, redundant and case-colliding components are ambiguous at
/// setup. Case folding is never used to decide whether to exclude a name.
fn conflict(a: &str, b: &str) -> bool {
    for (left, right) in a.split('/').zip(b.split('/')) {
        if left != right {
            return left.eq_ignore_ascii_case(right);
        }
    }
    true
}

#[derive(Debug)]
pub struct WorkingFolder<'a> {
    binding: &'a Binding,
    account: &'a Directory,
    /// The caller's directory relative to the root, empty at the root.
    pub relative_dir: String,
}

impl WorkingFolder<'_> {
    /// For display, not a path to concatenate with untrusted names.
    pub fn root(&self) -> &Path {
        &self.binding.root.path
    }

    pub fn exclusions(&self) -> &[String] {
        &self.binding.exclusions
    }

    /// Check a live source name from the root, not the caller's subdirectory.
    /// Validate the entire input but never descend past an excluded name.
    /// This checks scope, not existence or permission to open a file later.
    pub fn is_excluded(&self, path: &str) -> Result<bool, Error> {
        let _ = path_components(path).map_err(|_| Error::UnsafePath)?;
        let excluded = self.exclusion(path);
        self.account.verify()?;
        self.binding.root.verify()?;
        self.binding
            .root
            .inspect(excluded.unwrap_or(path), self.account)?;
        Ok(excluded.is_some())
    }

    fn exclusion(&self, path: &str) -> Option<&str> {
        self.exclusions()
            .iter()
            .find(|p| Path::new(path).starts_with(p))
            .map(String::as_str)
    }
}

#[cfg(test)]
mod tests;
