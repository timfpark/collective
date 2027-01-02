//! Read-only, whole-folder proposals (ADR 0023). Drop a proposal to decline.
//! Only revalidation returns the frozen batch, never bytes from a later scan.

mod base;

use std::collections::BTreeMap;
use std::{fmt, io};

use collective_fs::public_v1::build::{Batch, Input, SnapshotLimits, build_snapshot};
use collective_object::Cid;
use collective_runtime::CancellationToken;
use rustix::fs::Stat;

use super::{Directory, Error, Registry, WorkingFolder};
use crate::import::{Entries, Scan, ScanError, ScanLimits};

pub use base::{Base, BaseError};

// Review budgets are per tree, not format limits or encoded storage charges.
pub(crate) const LIMITS: SnapshotLimits = SnapshotLimits {
    max_entries: 4_096,
    max_content_bytes: 16 << 20,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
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
    cancel: CancellationToken,
}

impl Source<'_> {
    fn check(&self) -> Result<(), Error> {
        let current = self.registry.require(self.caller)?;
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
        self.folder.includes_entry(path, stat)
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
    changes: BTreeMap<String, Change>,
    frozen: Frozen,
}

/// The owner keeps the original catalog and directory handles alongside
/// these bytes while the caller decides, without holding the write gate.
pub(crate) struct Frozen {
    expected_base: Option<Cid>,
    scan: Scan,
    snapshot: Batch,
}

pub trait ReviewFolder {
    /// Blocking filesystem work. Supply the last verified edition for this
    /// binding, not a cached listing or a previous command's proposal.
    fn review<'a>(
        &'a self,
        caller: &'a Directory,
        base: Base,
        cancel: CancellationToken,
    ) -> Result<Review<'a>, Error>;
}

impl ReviewFolder for Registry {
    fn review<'a>(
        &'a self,
        caller: &'a Directory,
        base: Base,
        cancel: CancellationToken,
    ) -> Result<Review<'a>, Error> {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let folder = self.require(caller)?;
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
            cancel,
        };
        let limits = ScanLimits {
            included: LIMITS,
            directory: LIMITS.max_entries + source.folder.exclusions().len(),
        };
        let scan = Scan::read(source.folder.root_handle(), limits, &|path, stat| {
            source.include(path, stat)
        })
        .map_err(|e| source.failure(e))?;
        let paths: Vec<_> = scan
            .entries()
            .map(|(path, file)| (path, file.as_deref()))
            .collect();
        let entries: Vec<_> = paths
            .iter()
            .map(|(path, file)| match file {
                Some(_) => Input::File {
                    path,
                    buffers: file.as_slice(),
                },
                None => Input::Directory { path },
            })
            .collect();
        let snapshot = build_snapshot(&entries, LIMITS).map_err(|_| Error::Inaccessible {
            path: source.folder.root().to_owned(),
            source: io::Error::new(io::ErrorKind::InvalidData, "invalid public v1 snapshot"),
        })?;
        let changes = compare(base.entries, &scan);
        source.check()?;
        Ok(Review {
            source,
            changes,
            frozen: Frozen {
                expected_base: base.commit,
                scan,
                snapshot,
            },
        })
    }
}

impl Review<'_> {
    pub fn folder(&self) -> &WorkingFolder<'_> {
        &self.source.folder
    }

    pub fn expected_base(&self) -> Option<&Cid> {
        self.frozen.expected_base.as_ref()
    }

    pub fn changes(&self) -> &BTreeMap<String, Change> {
        &self.changes
    }

    pub(crate) fn freeze(self) -> Frozen {
        self.frozen
    }

    /// Supply a fresh base under the owner's save gate. Compare the commit,
    /// not just the data root: a different commit may name the same files.
    /// This is not an OS lock. Edits after verification stay pending.
    pub fn revalidate(self, current: Base) -> Result<Batch, Error> {
        self.frozen.revalidate(
            self.source.registry,
            self.source.caller,
            current,
            self.source.cancel,
        )
    }
}

impl Frozen {
    pub(crate) fn root(&self) -> &Cid {
        &self.snapshot.root
    }

    pub(crate) fn revalidate(
        self,
        registry: &Registry,
        caller: &Directory,
        current: Base,
        cancel: CancellationToken,
    ) -> Result<Batch, Error> {
        let source = Source {
            registry,
            folder: registry.require(caller)?,
            caller,
            cancel,
        };
        source.check()?;
        if current.commit != self.expected_base {
            return Err(Error::BaseChanged(source.folder.root().to_owned()));
        }
        self.scan
            .verify(source.folder.root_handle(), &|path, stat| {
                source.include(path, stat)
            })
            .map_err(|e| source.failure(e))?;
        source.check()?;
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
        if bytes.len() > 4_096 {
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
