//! Reopen and repack just the affected directories. A byte splice streams
//! the previous file through the same splitter as a clean import.

use std::ops::Range;

use collective_object::{Cid, ObjectRef};

use super::super::build::{Batch, Writer};
use super::super::file::FileBuilder;
use super::super::{
    DIRECTORY_NAMES, DirectoryEntry, EntryKind, PATH_BYTES, add, malformed, path_components,
    validate_name,
};
use super::{Bytes, Pages, Parts, ReadError, Reader, Walk};

pub enum Edit<'a> {
    AddFile(&'a [&'a [u8]]),
    AddDirectory,
    Remove,
    /// A new single name in the same directory, never an overwrite.
    Rename(&'a str),
    ReplaceFile(&'a [&'a [u8]]),
    Splice {
        range: Range<u64>,
        insert: &'a [&'a [u8]],
    },
}

impl<F, B, E> Reader<F>
where
    F: AsyncFnMut(&Cid) -> Result<Bytes<B>, E>,
    B: AsRef<[u8]>,
{
    /// Return a new root and a batch to retain alongside the original.
    /// No read or edit mutates the selection or publishes a partial batch.
    pub async fn edit(&mut self, path: &str, edit: Edit<'_>) -> Result<Batch, ReadError<E>> {
        let mut components: Vec<_> = path_components(path)
            .map_err(|_| ReadError::InvalidPath)?
            .collect();
        let name = components.pop().expect("validated nonempty path");
        if let Edit::Rename(to) = &edit {
            validate_name(to).map_err(|_| ReadError::InvalidPath)?;
            PATH_BYTES
                .check((path.len() - name.len() + to.len()) as u64)
                .map_err(|_| ReadError::InvalidPath)?;
        }

        let mut walk = self.walk();
        let mut parents = Vec::new();
        let mut directory = walk.root.clone();
        for component in components {
            let entries = walk.entries(&directory).await?;
            let i = entries
                .binary_search_by(|entry| entry.name.as_str().cmp(component))
                .map_err(|_| ReadError::NameAbsent)?;
            if entries[i].kind != EntryKind::Directory {
                return Err(ReadError::NotDirectory);
            }
            directory = entries[i].child.cid().clone();
            parents.push((entries, i));
        }
        let mut entries = walk.entries(&directory).await?;
        let position = entries.binary_search_by(|entry| entry.name.as_str().cmp(name));
        let mut writer = Writer::default();
        match edit {
            Edit::AddFile(_) | Edit::AddDirectory => {
                if position.is_ok() {
                    return Err(ReadError::Build(malformed("entry already exists")));
                }
                DIRECTORY_NAMES
                    .check(entries.len() as u64 + 1)
                    .map_err(ReadError::Build)?;
                let (kind, cid) = if let Edit::AddFile(buffers) = edit {
                    (EntryKind::File, writer.file(buffers))
                } else {
                    (EntryKind::Directory, writer.directory(Vec::new()))
                };
                entries.push(DirectoryEntry {
                    name: name.to_owned(),
                    kind,
                    child: ObjectRef::public(cid.map_err(ReadError::Build)?),
                });
            }
            Edit::Remove => {
                entries.remove(position.map_err(|_| ReadError::NameAbsent)?);
            }
            Edit::Rename(to) => {
                let entry = &mut entries[position.map_err(|_| ReadError::NameAbsent)?];
                if entry.kind == EntryKind::Directory && to.len() > name.len() {
                    walk.verify_directory(
                        entry.child.cid(),
                        parents.len() as u64 + 1,
                        (path.len() - name.len() + to.len()) as u64,
                        None,
                    )
                    .await?;
                }
                entry.name = to.to_owned();
            }
            Edit::ReplaceFile(_) | Edit::Splice { .. } => {
                let entry = &mut entries[position.map_err(|_| ReadError::NameAbsent)?];
                if entry.kind != EntryKind::File {
                    return Err(ReadError::NotFile);
                }
                let cid = match edit {
                    Edit::ReplaceFile(buffers) => writer.file(buffers).map_err(ReadError::Build)?,
                    Edit::Splice { range, insert } => {
                        walk.splice(&mut writer, entry.child.cid(), range, insert)
                            .await?
                    }
                    _ => unreachable!(),
                };
                entry.child = ObjectRef::public(cid);
            }
        }
        let mut root = writer.directory(entries).map_err(ReadError::Build)?;
        while let Some((mut entries, i)) = parents.pop() {
            entries[i].child = ObjectRef::public(root);
            root = writer.directory(entries).map_err(ReadError::Build)?;
        }
        Ok(writer.finish(root))
    }
}

impl<F, B, E> Walk<'_, F>
where
    F: AsyncFnMut(&Cid) -> Result<Bytes<B>, E>,
    B: AsRef<[u8]>,
{
    async fn entries(&mut self, directory: &Cid) -> Result<Vec<DirectoryEntry>, ReadError<E>> {
        let mut pages = Pages::new(directory);
        let mut entries = Vec::new();
        while let Some(entry) = pages.next(self).await? {
            entries.push(entry);
        }
        Ok(entries)
    }

    async fn splice(
        &mut self,
        writer: &mut Writer,
        cid: &Cid,
        range: Range<u64>,
        insert: &[&[u8]],
    ) -> Result<Cid, ReadError<E>> {
        let mut old = Parts::open(self, cid, None).await?;
        if range.start > range.end || range.end > old.range.end {
            return Err(ReadError::InvalidRange);
        }
        let mut file = FileBuilder::new(writer);
        let mut insert = insert.iter();
        let mut offset = 0;
        while let Some(bytes) = old.next(self).await? {
            let len = bytes.len() as u64;
            let end = add(offset, len).map_err(ReadError::Build)?;
            let prefix = range.start.saturating_sub(offset).min(len) as usize;
            let suffix = range.end.saturating_sub(offset).min(len) as usize;
            file.push(&bytes[..prefix]).map_err(ReadError::Build)?;
            if range.start <= end {
                for buffer in insert.by_ref() {
                    file.push(buffer).map_err(ReadError::Build)?;
                }
            }
            file.push(&bytes[suffix..]).map_err(ReadError::Build)?;
            offset = end;
        }
        // An empty old file has no occurrences.
        for buffer in insert {
            file.push(buffer).map_err(ReadError::Build)?;
        }
        file.finish().map_err(ReadError::Build)
    }
}
