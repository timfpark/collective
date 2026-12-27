//! A bounded history witness, not a new stored format. The fixture has one
//! logical level of names. An ordinary draft directory indexes checked pages
//! by their first name. Page boundaries are physical, not path components.

use std::ops::Range;

use collective_fs::draft::directory::{Directory, DirectoryEntry, EntryKind};
use collective_fs::draft::file::{Data, File, FilePart, MAX_INLINE_BYTES};
use collective_object::ObjectRef;

use super::{DRAFT, Error, Graph, Node, Objects, Profile, write};

pub(super) const TARGET: usize = 768 * 1024;
pub(super) const CAPACITY: usize = 3;

fn part(store: &mut Objects, bytes: &[u8]) -> Result<FilePart, Error> {
    Ok(FilePart {
        length: bytes.len() as u64,
        child: write(store, &Data::new(bytes)?)?,
    })
}

pub(super) fn entry(
    store: &mut Objects,
    name: String,
    node: Node,
) -> Result<DirectoryEntry, Error> {
    let (kind, child) = match node {
        Node::Directory => (
            EntryKind::Directory,
            write(store, &Directory::new(vec![])?)?,
        ),
        Node::File(content) => {
            let bytes = content.range(0..content.len());
            let file = if bytes.len() <= MAX_INLINE_BYTES {
                File::inline(&bytes)?
            } else {
                let parts = bytes
                    .chunks(TARGET)
                    .map(|b| part(store, b))
                    .collect::<Result<_, _>>()?;
                File::from_parts(parts)?
            };
            (EntryKind::File, write(store, &file)?)
        }
    };
    Ok(DirectoryEntry { name, kind, child })
}

/// Negative control: rewrite only the affected old part, keeping the other
/// references exactly as stored. The fixture edits fit within one data object.
pub(super) fn splice_part(
    old: &Graph,
    store: &mut Objects,
    reference: &ObjectRef,
    range: Range<usize>,
    patch: Vec<u8>,
) -> Result<ObjectRef, Error> {
    let file = old.file(reference)?;
    let mut parts = file.parts().to_vec();
    let mut start = 0;
    for previous in &mut parts {
        let end = start + usize::try_from(previous.length)?;
        if start <= range.start && range.start < end && range.end <= end {
            let data = previous.decode_data(old.raw(&previous.child)?, DRAFT)?;
            let mut bytes = data.as_bytes().to_vec();
            bytes.splice(range.start - start..range.end - start, patch);
            *previous = part(store, &bytes)?;
            return write(store, &File::from_parts(parts)?);
        }
        start = end;
    }
    Err("local control requires an edit inside one previous part".into())
}

pub(super) fn index(
    store: &mut Objects,
    profile: Profile,
    entries: &[DirectoryEntry],
    previous_width: Option<usize>,
) -> Result<Directory, Error> {
    // Only the split control balances a previously single, overflowing
    // page. Fresh imports pack from the left. Deletion can merge back to one.
    let width = if profile == Profile::SplitPage
        && previous_width == Some(CAPACITY)
        && entries.len() == CAPACITY + 1
    {
        entries.len().div_ceil(2)
    } else {
        CAPACITY
    };
    let mut pages = Vec::new();
    for chunk in entries.chunks(width) {
        pages.push(DirectoryEntry {
            name: chunk[0].name.clone(),
            kind: EntryKind::Directory,
            child: write(store, &Directory::new(chunk.to_vec())?)?,
        });
    }
    Ok(Directory::new(pages)?)
}

pub(super) fn listing(graph: &Graph, index: &Directory) -> Result<Directory, Error> {
    let mut entries = Vec::new();
    for fence in index.entries() {
        let page = graph.directory(&fence.child)?;
        if fence.kind != EntryKind::Directory
            || page.entries().len() > CAPACITY
            || page.entries().first().map(|e| &e.name) != Some(&fence.name)
        {
            return Err(format!("invalid page at {}", fence.name).into());
        }
        entries.extend_from_slice(page.entries());
    }
    // Never let the directory constructor repair out-of-order pages.
    if !entries.is_sorted_by(|a, b| a.name < b.name) {
        return Err("overlapping or unordered pages".into());
    }
    Ok(Directory::new(entries)?)
}
