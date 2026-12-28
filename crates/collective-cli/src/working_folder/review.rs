//! Read-only, whole-folder proposals (ADR 0023). Drop a proposal to decline.
//! Only revalidation returns the frozen batch, never bytes from a later scan.

mod base;

use std::collections::BTreeMap;
use std::{fmt, io};

use collective_fs::draft::file::MAX_INLINE_BYTES;
use collective_fs::draft::snapshot::Snapshot;
use collective_object::Cid;
use collective_runtime::CancellationToken;
use rustix::fs::{Stat, fstat};

use super::{Directory, Error, Registry, WorkingFolder, inaccessible, working_kind};
use crate::import::{self, Entries, Scan, ScanError};

pub use base::{Base, BaseError};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Entry {
    Directory,
    File { bytes: usize },
}

impl Entry {
    fn describe(contents: Option<&[u8]>) -> Self {
        match contents {
            Some(bytes) => Self::File { bytes: bytes.len() },
            None => Self::Directory,
        }
    }
}

impl fmt::Display for Entry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Directory => f.write_str("directory"),
            Self::File { bytes } => write!(f, "{bytes} B"),
        }
    }
}

/// Directories describe the name itself. Changes to their children have
/// their own rows, including when an entire directory disappears.
pub enum Change {
    Added(Entry),
    Unchanged(Entry),
    Removed(Entry),
    Changed {
        before: Entry,
        after: Entry,
        comparison: Option<String>,
    },
}

struct Source<'a> {
    registry: &'a Registry,
    folder: WorkingFolder<'a>,
    caller: &'a Directory,
    protected: Stat,
    cancel: CancellationToken,
}

impl Source<'_> {
    fn check(&self) -> Result<(), Error> {
        let current = self.registry.review_folder(self.caller)?;
        if current.root() != self.folder.root() {
            return Err(Error::Changed(self.folder.root().to_owned()));
        }
        if self.cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        Ok(())
    }

    fn include(&self, path: &str, stat: &Stat) -> io::Result<bool> {
        if self.cancel.is_cancelled() {
            return Err(io::ErrorKind::Interrupted.into());
        }
        working_kind(stat, &self.protected)?;
        Ok(self.folder.exclusion(path).is_none())
    }

    fn failure(&self, error: ScanError) -> Error {
        if self.cancel.is_cancelled() {
            return Error::Cancelled;
        }
        Error::Inaccessible {
            path: self.folder.root().join(error.path),
            source: error.source,
        }
    }
}

/// Borrows the original registration, exclusions and caller's live directory
/// handle for the entire review. No session or working file holds this state.
pub struct Review<'a> {
    source: Source<'a>,
    expected_base: Option<Cid>,
    changes: BTreeMap<String, Change>,
    scan: Scan,
    snapshot: Snapshot,
}

impl Registry {
    fn review_folder(&self, caller: &Directory) -> Result<WorkingFolder<'_>, Error> {
        match self.resolve(caller) {
            Ok(Some(folder)) => Ok(folder),
            Ok(None) => Err(Error::Outside(caller.path.clone())),
            Err(Error::UnsafePath) => Err(Error::Inaccessible {
                path: caller.path.clone(),
                source: io::Error::new(io::ErrorKind::InvalidInput, "unsafe working-folder path"),
            }),
            Err(error) => Err(error),
        }
    }

    /// Blocking filesystem work. Supply the last verified edition for this
    /// binding, not a cached listing or a previous command's proposal.
    pub fn review<'a>(
        &'a self,
        caller: &'a Directory,
        base: Base,
        cancel: CancellationToken,
    ) -> Result<Review<'a>, Error> {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let folder = self.review_folder(caller)?;
        // A base from this fixed scope cannot contain an excluded boundary.
        // Neither silently drop it nor carry private data into a public tree.
        for path in folder.exclusions() {
            if base.entries.contains_key(path) {
                return Err(Error::ExcludedInBase(folder.root().join(path)));
            }
        }
        let source = Source {
            registry: self,
            folder,
            caller,
            protected: fstat(&self.account.file)
                .map_err(|e| inaccessible(&self.account.path)(e.into()))?,
            cancel,
        };
        let scan = Scan::read(&source.folder.binding.root.file, &|path, stat| {
            source.include(path, stat)
        })
        .map_err(|e| source.failure(e))?;
        let snapshot = import::build(scan.entries()).map_err(inaccessible(source.folder.root()))?;
        let changes = compare(base.entries, &scan);
        source.check()?;
        Ok(Review {
            source,
            expected_base: base.commit,
            changes,
            scan,
            snapshot,
        })
    }
}

impl Review<'_> {
    pub fn folder(&self) -> &WorkingFolder<'_> {
        &self.source.folder
    }

    pub fn expected_base(&self) -> Option<&Cid> {
        self.expected_base.as_ref()
    }

    pub fn changes(&self) -> &BTreeMap<String, Change> {
        &self.changes
    }

    /// Supply a fresh base under the owner's save gate. Compare the commit,
    /// not just the data root: a different commit may name the same files.
    /// This is not an OS lock. Edits after verification stay pending.
    pub fn revalidate(self, current: Base) -> Result<Snapshot, Error> {
        self.source.check()?;
        if current.commit != self.expected_base {
            return Err(Error::BaseChanged(self.folder().root().to_owned()));
        }
        self.scan
            .verify(&self.folder().binding.root.file, &|path, stat| {
                self.source.include(path, stat)
            })
            .map_err(|e| self.source.failure(e))?;
        self.source.check()?;
        Ok(self.snapshot)
    }
}

fn compare(mut base: Entries, scan: &Scan) -> BTreeMap<String, Change> {
    let mut changes = BTreeMap::new();
    for (path, contents) in scan.entries() {
        let after = Entry::describe(contents.as_deref());
        let change = match base.remove(path) {
            None => Change::Added(after),
            Some(previous) if previous == *contents => Change::Unchanged(after),
            Some(previous) => Change::Changed {
                before: Entry::describe(previous.as_deref()),
                after,
                comparison: previous
                    .as_deref()
                    .zip(contents.as_deref())
                    .and_then(|(old, new)| comparison(old, new)),
            },
        };
        changes.insert(path.clone(), change);
    }
    for (path, contents) in base {
        changes.insert(path, Change::Removed(Entry::describe(contents.as_deref())));
    }
    changes
}

fn comparison(old: &[u8], new: &[u8]) -> Option<String> {
    fn text(bytes: &[u8]) -> Option<&str> {
        if bytes.len() > MAX_INLINE_BYTES {
            return None;
        }
        str::from_utf8(bytes).ok().filter(|s| {
            s.chars()
                .all(|c| !c.is_control() || matches!(c, '\n' | '\r' | '\t'))
        })
    }

    // Keep the first difference visible, even at the end of a long line.
    // Quote fragments to distinguish whitespace and keep controls off the terminal.
    let (old, new) = (text(old)?, text(new)?);
    let common = old
        .chars()
        .zip(new.chars())
        .take_while(|(a, b)| a == b)
        .count();
    let skip = common.saturating_sub(24);
    let fragment = |s: &str| {
        let mut chars = s.chars().skip(skip);
        let sample: String = chars.by_ref().take(64).collect();
        let start = if skip == 0 { "" } else { "..." };
        let end = if chars.next().is_some() { "..." } else { "" };
        format!("{start}{sample:?}{end}")
    };
    Some(format!("{} -> {}", fragment(old), fragment(new)))
}

impl fmt::Display for Review<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Folder: {:?} | ", self.folder().root())?;
        match self.expected_base() {
            Some(commit) => writeln!(f, "Last saved: {commit}")?,
            None => writeln!(f, "No editions yet")?,
        }
        for (path, change) in self.changes() {
            match change {
                Change::Added(entry) => writeln!(f, "Added: {path} ({entry})")?,
                Change::Unchanged(entry) => writeln!(f, "Unchanged: {path} ({entry})")?,
                Change::Removed(entry) => writeln!(f, "Removed: {path} ({entry})")?,
                Change::Changed {
                    before,
                    after,
                    comparison,
                } => {
                    write!(f, "Changed: {path} ({before} -> {after}")?;
                    if let Some(text) = comparison {
                        write!(f, "; {text}")?;
                    }
                    writeln!(f, ")")?;
                }
            }
        }
        if self.folder().exclusions().is_empty() {
            writeln!(f, "Excluded: nothing")?;
        }
        for path in self.folder().exclusions() {
            writeln!(f, "Excluded: {path}")?;
        }
        Ok(())
    }
}
