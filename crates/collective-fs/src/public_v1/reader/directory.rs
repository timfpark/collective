use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use collective_object::{Cid, ObjectError};

use super::super::{
    COMPONENTS, DIRECTORY_ENTRIES, DirectoryEntry, Entity, EntryKind, Error, LEAF_ENTRIES,
    PATH_BYTES, Span, add, malformed,
};
use super::{Bytes, Capture, Parts, ReadError, Target, Walk, charge};

enum Page {
    Root(Cid),
    Child { height: u64, span: Span, start: u64 },
}

impl Page {
    fn cid(&self) -> &Cid {
        match self {
            Self::Root(cid) => cid,
            Self::Child { span, .. } => span.child.cid(),
        }
    }

    fn check(&self, entity: &Entity) -> Result<(), Error> {
        match (self, entity) {
            (Self::Root(_), Entity::Directory(_)) => Ok(()),
            (Self::Root(_), Entity::DirectoryIndex { spans, .. }) => {
                let names = spans.iter().try_fold(0, |sum, s| add(sum, s.names))?;
                if spans.len() < 2 || names <= DIRECTORY_ENTRIES.max {
                    return Err(malformed("redundant directory index"));
                }
                Ok(())
            }
            (
                Self::Child {
                    height: 0, span, ..
                },
                Entity::Leaf(entries),
            ) => {
                if entries.len() as u64 != span.names
                    || entries[0].name != span.first
                    || entries.last().expect("nonempty leaf").name != span.last
                {
                    return Err(malformed("leaf contradicts span"));
                }
                Ok(())
            }
            (
                Self::Child { height, span, .. },
                Entity::DirectoryIndex {
                    height: actual,
                    spans,
                },
            ) if *height != 0 => {
                // Matching the parent's count also forces full packing
                // everywhere except the inherited global right edge.
                if height != actual
                    || spans.iter().try_fold(0, |sum, s| add(sum, s.names))? != span.names
                    || spans[0].first != span.first
                    || spans.last().expect("nonempty index").last != span.last
                {
                    return Err(malformed("index contradicts span"));
                }
                Ok(())
            }
            _ => Err(ObjectError::WrongEntityType.into()),
        }
    }
}

// Outside a committed interval, the nearest edges prove absence.
// In a gap this selects two paths, in left-to-right order.
fn proof(spans: &[Span], name: &str) -> Range<usize> {
    let i = spans.partition_point(|s| s.last.as_str() < name);
    if i == spans.len() {
        return i - 1..i;
    }
    let start = if name < spans[i].first.as_str() {
        i.saturating_sub(1)
    } else {
        i
    };
    start..i + 1
}

pub(super) struct Pages {
    pending: Vec<Page>,
    seen: BTreeSet<Cid>,
    positions: BTreeMap<String, u64>,
    source: Cid,
    entries: std::vec::IntoIter<DirectoryEntry>,
}

impl Pages {
    pub(super) fn new(root: &Cid) -> Self {
        Self {
            pending: vec![Page::Root(root.clone())],
            seen: BTreeSet::from([root.clone()]),
            positions: BTreeMap::new(),
            source: root.clone(),
            entries: Vec::new().into_iter(),
        }
    }

    fn record(&mut self, name: &str, position: u64) -> Result<(), Error> {
        // Parent and child can describe the same position. Page::check
        // has already compared their exact spellings.
        if self
            .positions
            .insert(name.to_ascii_lowercase(), position)
            .is_some_and(|old| old != position)
        {
            return Err(malformed("case collision across directory pages"));
        }
        Ok(())
    }

    pub(super) async fn visit<F, B, E>(
        &mut self,
        walk: &mut Walk<'_, F>,
        key: Option<&str>,
    ) -> Result<(), ReadError<E>>
    where
        F: AsyncFnMut(&Cid) -> Result<Bytes<B>, E>,
        B: AsRef<[u8]>,
    {
        let page = self.pending.pop().expect("pending directory page");
        let cid = page.cid();
        let entity = walk.open(cid, |entity| page.check(entity)).await?;
        let invalid = |source| ReadError::at(cid, source);
        let mut position = match &page {
            Page::Root(_) => 0,
            Page::Child { start, .. } => *start,
        };
        match entity {
            Entity::DirectoryIndex { height, spans } => {
                let selected = key.map_or(0..spans.len(), |name| proof(&spans, name));
                let base = self.pending.len();
                for (i, span) in spans.into_iter().enumerate() {
                    if !self.seen.insert(span.child.cid().clone()) {
                        return Err(invalid(malformed("repeated page in directory")));
                    }
                    let start = position;
                    position = add(start, span.names).map_err(invalid)?;
                    self.record(&span.first, start).map_err(invalid)?;
                    self.record(&span.last, position - 1).map_err(invalid)?;
                    if selected.contains(&i) {
                        self.pending.push(Page::Child {
                            height: height - 1,
                            span,
                            start,
                        });
                    }
                }
                self.pending[base..].reverse();
            }
            Entity::Directory(entries) | Entity::Leaf(entries) => {
                for (i, entry) in entries.iter().enumerate() {
                    self.record(&entry.name, add(position, i as u64).map_err(invalid)?)
                        .map_err(invalid)?;
                }
                self.source = cid.clone();
                self.entries = entries.into_iter();
            }
            _ => unreachable!("checked page role"),
        }
        Ok(())
    }

    pub(super) async fn find<F, B, E>(
        mut self,
        walk: &mut Walk<'_, F>,
        name: &str,
    ) -> Result<Target, ReadError<E>>
    where
        F: AsyncFnMut(&Cid) -> Result<Bytes<B>, E>,
        B: AsRef<[u8]>,
    {
        while !self.pending.is_empty() {
            self.visit(walk, Some(name)).await?;
            if let Some(entry) = self.entries.find(|e| e.name == name) {
                return Ok(Target {
                    kind: entry.kind,
                    cid: entry.child.into_cid(),
                });
            }
        }
        Err(ReadError::NameAbsent)
    }

    pub(super) async fn next<F, B, E>(
        &mut self,
        walk: &mut Walk<'_, F>,
    ) -> Result<Option<DirectoryEntry>, ReadError<E>>
    where
        F: AsyncFnMut(&Cid) -> Result<Bytes<B>, E>,
        B: AsRef<[u8]>,
    {
        while self.entries.len() == 0 && !self.pending.is_empty() {
            self.visit(walk, None).await?;
        }
        Ok(self.entries.next())
    }
}

pub struct Listing<'a, F> {
    walk: Walk<'a, F>,
    pages: Pages,
    invalid: bool,
}

impl<'a, F, B, E> Listing<'a, F>
where
    F: AsyncFnMut(&Cid) -> Result<Bytes<B>, E>,
    B: AsRef<[u8]>,
{
    pub(super) fn new(walk: Walk<'a, F>, root: &Cid) -> Self {
        Self {
            walk,
            pages: Pages::new(root),
            invalid: false,
        }
    }

    /// Return up to 32 entries. An error or cancellation invalidates
    /// even the preceding windows; it is not an end marker.
    pub async fn next(&mut self) -> Result<Option<Vec<DirectoryEntry>>, ReadError<E>> {
        if self.invalid {
            return Err(ReadError::InvalidListing);
        }
        self.invalid = true;
        let mut window = Vec::new();
        while window.len() < LEAF_ENTRIES.max as usize {
            let Some(entry) = self.pages.next(&mut self.walk).await? else {
                break;
            };
            window.push(entry);
        }
        self.invalid = false;
        Ok((!window.is_empty()).then_some(window))
    }
}

impl<F, B, E> Walk<'_, F>
where
    F: AsyncFnMut(&Cid) -> Result<Bytes<B>, E>,
    B: AsRef<[u8]>,
{
    pub(super) async fn verify_directory(
        &mut self,
        root: &Cid,
        depth: u64,
        bytes: u64,
        mut capture: Option<&mut Capture>,
    ) -> Result<(), ReadError<E>> {
        let mut stack = vec![(Pages::new(root), depth, bytes)];
        while let Some((pages, depth, bytes)) = stack.last_mut() {
            if let Some(tree) = capture.as_deref_mut() {
                tree.path.truncate(*bytes as usize);
            }
            let Some(entry) = pages.next(self).await? else {
                stack.pop();
                continue;
            };
            let invalid = |source| ReadError::at(&pages.source, source);
            let depth = COMPONENTS.check(*depth + 1).map_err(invalid)?;
            let bytes = PATH_BYTES
                .check(*bytes + u64::from(depth > 1) + entry.name.len() as u64)
                .map_err(invalid)?;
            if let Some(tree) = capture.as_deref_mut() {
                if !tree.path.is_empty() {
                    tree.path.push('/');
                }
                tree.path.push_str(&entry.name);
                tree.remaining.max_entries = tree
                    .remaining
                    .max_entries
                    .checked_sub(1)
                    .ok_or(ReadError::ResourceLimit)?;
            }
            let cid = entry.child.cid();
            match entry.kind {
                EntryKind::Directory => {
                    if let Some(tree) = capture.as_deref_mut() {
                        tree.entries.insert(tree.path.clone(), None);
                    }
                    stack.push((Pages::new(cid), depth, bytes));
                }
                EntryKind::File => {
                    let mut file = Parts::open(self, cid, None).await?;
                    if let Some(tree) = capture.as_deref_mut() {
                        charge(&mut tree.remaining.max_content_bytes, file.range.end)?;
                        let contents = file.collect(self).await?;
                        tree.entries.insert(tree.path.clone(), Some(contents));
                    } else {
                        while file.next(self).await?.is_some() {}
                    }
                }
            }
        }
        Ok(())
    }
}
