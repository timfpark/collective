//! Only the authenticated file schema selects the decoder. Neither the path,
//! the expected length nor the writer's index cache reaches a timed reader.

use std::sync::Arc;

use collective_fs::EntityError;
use collective_fs::draft::catalog::Reader;
use collective_fs::draft::directory::{DirectoryEntry, EntryKind};
use collective_fs::draft::file_index::{Grouping, IndexNode, SCHEMA};
use collective_fs::draft::reader::{ReadError, Reader as FileReader};
use collective_object::{Cid, ObjectError, ObjectRef};
use collective_storage::LocalStoreError;

use super::{CUTOFF, Error, FileRoot, FileSchema, Graph, Layout, Op};
use crate::filesystem::DRAFT;
use crate::filesystem::corpus::{Answer, ready};

impl FileRoot {
    pub fn decode_combined(reference: &ObjectRef, raw: &[u8]) -> Result<Self, EntityError> {
        match FileSchema::Inline16KiB.decode(reference, raw, DRAFT) {
            Ok(file) if file.inline_bytes().is_some() => return Ok(Self::File(file)),
            Ok(_) => {}
            Err(EntityError::UnsupportedSchema {
                namespace_uuid,
                entity_type,
                schema_version,
                ..
            }) if namespace_uuid == SCHEMA.namespace_uuid
                && entity_type == SCHEMA.entity_type
                && schema_version == SCHEMA.schema_version =>
            {
                let index = IndexNode::decode_root(reference, raw, Grouping::Anchored, DRAFT)?;
                if index.byte_len() > CUTOFF as u64 {
                    return Ok(Self::Index(index));
                }
            }
            Err(error) => return Err(error),
        }
        Err(ObjectError::MalformedEncoding {
            detail: "noncanonical combined file representation",
        }
        .into())
    }
}

pub(in crate::filesystem::corpus) async fn answer<F, E>(
    root: ObjectRef,
    path: &str,
    op: &Op,
    mut fetch: F,
) -> Result<Answer, Error>
where
    F: AsyncFnMut(&Cid) -> Result<Arc<[u8]>, E> + Clone,
    E: std::error::Error + Send + Sync + 'static,
{
    let mut reader = Reader::new(Layout::Ordered, root.clone(), DRAFT, fetch.clone())?;
    if let Op::List(limit) = op {
        let mut cursor = reader.list(path).await?;
        let mut names = Vec::new();
        while let Some(window) = cursor.next().await? {
            names.extend(
                window
                    .iter()
                    .map(|e| (e.name.clone(), e.kind == EntryKind::Directory)),
            );
            if limit.is_some_and(|n| names.len() >= n) {
                break;
            }
        }
        return Ok(Answer::listing(names.into_iter(), *limit));
    }
    let Some(entry) = reader.lookup(path).await? else {
        return if matches!(op, Op::Lookup) {
            Ok(Answer::Absent)
        } else {
            Err(format!("missing combined file {path}").into())
        };
    };
    if entry.kind != EntryKind::File {
        return Err(format!("expected a combined file at {path}").into());
    }
    let cid = entry.child.cid();
    let raw = fetch(cid).await.map_err(|source| ReadError::Fetch {
        cid: cid.clone(),
        source,
    })?;
    let file =
        FileRoot::decode_combined(&entry.child, &raw).map_err(|source| ReadError::<E>::Entity {
            cid: cid.clone(),
            source,
        })?;
    let length = match &file {
        FileRoot::File(file) => file.byte_len(),
        FileRoot::Index(index) => index.byte_len(),
    };
    let range = match op {
        Op::Lookup => return Ok(Answer::File(length)),
        Op::Range(r, _) => r.start as u64..r.end as u64,
        Op::Read => 0..length,
        Op::List(_) => unreachable!(),
    };
    Ok(Answer::Bytes(match file {
        FileRoot::File(file) => file
            .inline_bytes()
            .ok_or("expected inline file")?
            .get(range.start as usize..range.end as usize)
            .ok_or(ReadError::<E>::InvalidRange { range, length })?
            .to_vec(),
        FileRoot::Index(index) => {
            FileReader::new(root, DRAFT, fetch)?
                .read_indexed_root(&entry.child, index, Some(range))
                .await?
        }
    }))
}

/// The audit uses a complete traversal of each stored directory, independent
/// of the point lookup or first-window algorithm being measured.
pub(in crate::filesystem::corpus) struct Directory {
    pub entries: Vec<DirectoryEntry>,
    pub pages: Vec<Cid>,
}

impl Directory {
    pub fn load(graph: &Graph, root: &ObjectRef) -> Result<Self, Error> {
        let mut pages = Vec::new();
        let mut entries = Vec::new();
        ready(async {
            let mut reader = Reader::new(Layout::Ordered, root.clone(), DRAFT, async |cid| {
                pages.push(cid.clone());
                graph
                    .objects
                    .get(cid)
                    .cloned()
                    .ok_or(LocalStoreError::UnavailableLocally)
            })?;
            let mut cursor = reader.list("").await?;
            while let Some(window) = cursor.next().await? {
                entries.extend_from_slice(window);
            }
            Ok(())
        })?;
        Ok(Self { entries, pages })
    }
}
