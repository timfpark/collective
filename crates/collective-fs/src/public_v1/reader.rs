//! One immutable selection, one bare-CID source. Each operation gets its
//! own declaration table and traversal budget, shared across path components.

mod directory;
mod edit;
mod parts;

use std::collections::{BTreeMap, btree_map::Entry};
use std::ops::Range;

use collective_object::{Cid, ObjectBounds, ObjectError, ObjectRef};

use super::build::SnapshotLimits;
use super::{Child, Entity, EntryKind, Error, POLICY, SchemaSet, Span, malformed, path_components};
use crate::RequiredRefs;
pub use directory::Listing;
use directory::Pages;
pub use edit::Edit;
use parts::Parts;

/// A retained byte mismatch is not a serving-peer fault. The lookup's own
/// error type preserves unavailability and transport failures separately.
pub enum Bytes<B> {
    Local(B),
    Peer(B),
}

/// Per operation, including repeated occurrences. Work charges one unit
/// per attempted open and one per outgoing declaration, followed or not.
#[derive(Clone, Copy)]
pub struct Limits {
    pub max_objects: u64,
    pub max_bytes: u64,
    pub max_work: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ReadError<E> {
    InvalidPath,
    NotDirectory,
    NotFile,
    InvalidRange,
    NameAbsent,
    Fetch { cid: Cid, source: E },
    CorruptLocalData { cid: Cid, source: ObjectError },
    Entity { cid: Cid, source: Error },
    ResourceLimit,
    InvalidListing,
    Build(Error),
}

impl<E> ReadError<E> {
    fn at(cid: &Cid, source: Error) -> Self {
        Self::Entity {
            cid: cid.clone(),
            source,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Target {
    pub kind: EntryKind,
    pub cid: Cid,
}

/// Every path below the selected root. `None` is a directory, including
/// empty ones; an empty byte vector is an empty regular file.
pub type Snapshot = BTreeMap<String, Option<Vec<u8>>>;

#[derive(Debug)]
pub struct SnapshotError<E> {
    /// Root-relative path being checked. The empty path denotes the root.
    pub path: String,
    pub source: ReadError<E>,
}

struct Capture {
    remaining: SnapshotLimits,
    path: String,
    entries: Snapshot,
}

pub struct Reader<F> {
    root: Cid,
    limits: Limits,
    fetch: F,
    schemas: SchemaSet,
}

impl<F, B, E> Reader<F>
where
    F: AsyncFnMut(&Cid) -> Result<Bytes<B>, E>,
    B: AsRef<[u8]>,
{
    pub fn new(root: Cid, limits: Limits, fetch: F) -> Self {
        Self {
            root,
            limits,
            fetch,
            schemas: SchemaSet::V1,
        }
    }

    #[cfg(test)]
    pub(super) fn with_schemas(mut self, schemas: SchemaSet) -> Self {
        self.schemas = schemas;
        self
    }

    fn walk(&mut self) -> Walk<'_, F> {
        Walk {
            root: &self.root,
            fetch: &mut self.fetch,
            remaining: self.limits,
            schemas: self.schemas,
            claims: BTreeMap::new(),
        }
    }

    /// Check the name proof, not the final named child. Only a complete
    /// negative proof yields `None`. The empty path checks the root page.
    pub async fn lookup(&mut self, path: &str) -> Result<Option<Target>, ReadError<E>> {
        let mut walk = self.walk();
        if path.is_empty() {
            Pages::new(walk.root).visit(&mut walk, None).await?;
        }
        match walk.locate(path).await {
            Ok(target) => Ok(Some(target)),
            Err(ReadError::NameAbsent) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Consume through `Ok(None)` for a complete directory check. No
    /// named child is opened by iteration.
    pub async fn list(&mut self, path: &str) -> Result<Listing<'_, F>, ReadError<E>> {
        let mut walk = self.walk();
        let target = walk.locate(path).await?;
        if target.kind != EntryKind::Directory {
            return Err(ReadError::NotDirectory);
        }
        Ok(Listing::new(walk, &target.cid))
    }

    pub async fn read_file(&mut self, path: &str) -> Result<Vec<u8>, ReadError<E>> {
        self.walk().read(Some(path), None).await
    }

    pub async fn read_range(
        &mut self,
        path: &str,
        range: Range<u64>,
    ) -> Result<Vec<u8>, ReadError<E>> {
        self.walk().read(Some(path), Some(range)).await
    }

    /// Explicit file selection for a caller that already has a file CID.
    /// Never fall back to this interpretation on a directory failure.
    pub async fn read_file_root(&mut self, range: Range<u64>) -> Result<Vec<u8>, ReadError<E>> {
        self.walk().read(None, Some(range)).await
    }

    /// Verify every included path and occurrence, without assembling file
    /// contents in memory. Point, window and range reads do not imply this.
    pub async fn verify_tree(&mut self) -> Result<(), ReadError<E>> {
        let mut walk = self.walk();
        walk.verify_directory(walk.root, 0, 0, None).await
    }

    /// Materialize a complete verified tree, or nothing. In addition to
    /// traversal limits, charge names and file lengths on every occurrence
    /// before descending, even for repeated references to the same CID.
    pub async fn read_snapshot(
        &mut self,
        limits: SnapshotLimits,
    ) -> Result<Snapshot, SnapshotError<E>> {
        let mut walk = self.walk();
        let mut capture = Capture {
            remaining: limits,
            path: String::new(),
            entries: Snapshot::new(),
        };
        walk.verify_directory(walk.root, 0, 0, Some(&mut capture))
            .await
            .map_err(|source| SnapshotError {
                path: capture.path,
                source,
            })?;
        Ok(capture.entries)
    }
}

#[derive(PartialEq, Eq)]
enum Claim {
    Named(EntryKind),
    Page(u64, Span),
    Part(u64, Child),
}

impl Claim {
    // An index may itself be shared as a shorter tree's root. A leaf
    // page or data part, unlike an index, cannot also be a named child.
    fn kind(&self) -> Option<EntryKind> {
        match self {
            Self::Named(kind) => Some(*kind),
            Self::Page(0, _) | Self::Part(0, _) => None,
            Self::Page(..) => Some(EntryKind::Directory),
            Self::Part(..) => Some(EntryKind::File),
        }
    }
}

struct Walk<'a, F> {
    root: &'a Cid,
    fetch: &'a mut F,
    remaining: Limits,
    schemas: SchemaSet,
    claims: BTreeMap<Cid, Claim>,
}

fn charge<E>(remaining: &mut u64, cost: u64) -> Result<(), ReadError<E>> {
    *remaining = remaining
        .checked_sub(cost)
        .ok_or(ReadError::ResourceLimit)?;
    Ok(())
}

impl<F, B, E> Walk<'_, F>
where
    F: AsyncFnMut(&Cid) -> Result<Bytes<B>, E>,
    B: AsRef<[u8]>,
{
    async fn open(
        &mut self,
        cid: &Cid,
        check_role: impl FnOnce(&Entity) -> Result<(), Error>,
    ) -> Result<Entity, ReadError<E>> {
        charge(&mut self.remaining.max_objects, 1)?;
        charge(&mut self.remaining.max_work, 1)?;
        let invalid = |source| ReadError::at(cid, source);
        cid.check_verifiable(POLICY)
            .map_err(|source| invalid(Error::Object { step: 1, source }))?;
        if self.remaining.max_bytes == 0 {
            return Err(ReadError::ResourceLimit);
        }
        let fetched = (self.fetch)(cid).await.map_err(|source| ReadError::Fetch {
            cid: cid.clone(),
            source,
        })?;
        let (bytes, local) = match &fetched {
            Bytes::Local(raw) => (raw.as_ref(), true),
            Bytes::Peer(raw) => (raw.as_ref(), false),
        };
        if bytes.len() <= ObjectBounds::PUBLIC_V1.max_raw_object_bytes {
            charge(&mut self.remaining.max_bytes, bytes.len() as u64)?;
        }
        let entity = Entity::decode(&ObjectRef::public(cid.clone()), bytes, self.schemas).map_err(
            |error| match error {
                Error::Object { source, .. } if local && source.is_peer_fault() => {
                    ReadError::CorruptLocalData {
                        cid: cid.clone(),
                        source,
                    }
                }
                other => invalid(other),
            },
        )?;
        check_role(&entity).map_err(invalid)?;
        charge(
            &mut self.remaining.max_work,
            entity.required_refs().count() as u64,
        )?;
        self.remember(&entity).map_err(invalid)?;
        Ok(entity)
    }

    fn declare(&mut self, cid: &Cid, claim: Claim) -> Result<(), Error> {
        match self.claims.entry(cid.clone()) {
            Entry::Vacant(slot) => {
                slot.insert(claim);
            }
            Entry::Occupied(mut slot) => match (slot.get(), &claim) {
                (prior, current) if prior == current => {}
                (Claim::Named(kind), current) if current.kind() == Some(*kind) => {
                    slot.insert(claim);
                }
                (prior, Claim::Named(kind)) if prior.kind() == Some(*kind) => {}
                _ => return Err(malformed("conflicting declarations for one CID")),
            },
        }
        Ok(())
    }

    fn remember(&mut self, entity: &Entity) -> Result<(), Error> {
        match entity {
            Entity::Directory(entries) | Entity::Leaf(entries) => {
                for entry in entries {
                    self.declare(entry.child.cid(), Claim::Named(entry.kind))?;
                }
            }
            Entity::DirectoryIndex { height, spans } => {
                for span in spans {
                    self.declare(span.child.cid(), Claim::Page(height - 1, span.clone()))?;
                }
            }
            Entity::Manifest(file) => {
                for part in &file.children {
                    self.declare(
                        part.child.cid(),
                        Claim::Part(file.height.saturating_sub(1), part.clone()),
                    )?;
                }
            }
            Entity::Data(_) | Entity::Inline(_) => {}
        }
        Ok(())
    }

    async fn locate(&mut self, path: &str) -> Result<Target, ReadError<E>> {
        let mut target = Target {
            kind: EntryKind::Directory,
            cid: self.root.clone(),
        };
        if !path.is_empty() {
            for name in path_components(path).map_err(|_| ReadError::InvalidPath)? {
                if target.kind != EntryKind::Directory {
                    return Err(ReadError::NotDirectory);
                }
                target = Pages::new(&target.cid).find(self, name).await?;
            }
        }
        Ok(target)
    }
}
