//! Only the authenticated file schema selects the decoder. Neither the path,
//! the expected length nor the writer's index cache reaches a timed reader.

use std::sync::Arc;

use collective_fs::EntityError;
use collective_fs::draft::catalog::{Layout, Reader};
use collective_fs::draft::directory::{DirectoryEntry, EntryKind};
use collective_fs::draft::file::{Data, FilePart};
use collective_fs::draft::file_index::{FANOUT, Grouping, IndexNode, SCHEMA};
use collective_fs::draft::reader::{DataReader, PageSource, ReadError, Reader as FileReader};
use collective_object::{Cid, ObjectError, ObjectRef};
use collective_storage::LocalStoreError;

use super::{CUTOFF, Error, FileRoot, FileSchema, Graph, Manifest, Op, Profile};
use crate::filesystem::DRAFT;
use crate::filesystem::corpus::{Answer, personal_web, ready};

impl FileRoot {
    pub fn decode_ordered(
        policy: Manifest,
        reference: &ObjectRef,
        raw: &[u8],
    ) -> Result<Self, EntityError> {
        match FileSchema::Inline16KiB.decode(reference, raw, DRAFT) {
            Ok(file) if file.inline_bytes().is_some() || policy != Manifest::Indexed => {
                return Ok(Self::File(file));
            }
            Ok(_) => {}
            Err(EntityError::UnsupportedSchema {
                namespace_uuid,
                entity_type,
                schema_version,
                ..
            }) if policy != Manifest::Flat
                && namespace_uuid == SCHEMA.namespace_uuid
                && entity_type == SCHEMA.entity_type
                && schema_version == SCHEMA.schema_version =>
            {
                let index = IndexNode::decode_root(reference, raw, Grouping::Anchored, DRAFT)?;
                // A seek cannot count unopened grandchildren. Reject a root
                // that cannot exceed the flat limit even at full fanout;
                // Graph::file_layout checks the exact count before timing.
                let maximum = FANOUT.pow(u32::from(index.height()));
                if index.byte_len() > CUTOFF as u64 && policy.indexed(index.byte_len(), maximum) {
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
    profile: Profile,
    root: ObjectRef,
    path: &str,
    op: &Op,
    fetch: F,
) -> Result<Answer, Error>
where
    F: AsyncFnMut(&Cid) -> Result<Arc<[u8]>, E> + Clone,
    E: std::error::Error + Send + Sync + 'static,
{
    answer_with_pages(profile, root, path, op, fetch, None).await
}

pub(in crate::filesystem::corpus) async fn answer_with_pages<E>(
    profile: Profile,
    root: ObjectRef,
    path: &str,
    op: &Op,
    mut fetch: impl PageSource<Bytes = Arc<[u8]>, Error = E> + Clone,
    first_window: Option<&mut (dyn FnMut() + Send)>,
) -> Result<Answer, Error>
where
    E: std::error::Error + Send + Sync + 'static,
{
    let layout = match profile {
        Profile::Flat => Layout::Flat,
        _ => profile.catalog_layout().ok_or("missing catalog layout")?,
    };
    let mut reader = Reader::from_page_source(layout, root.clone(), DRAFT, fetch.clone())?;
    if let Op::List(limit) = op {
        let mut cursor = reader.list(path).await?;
        let mut names = Vec::new();
        while let Some(window) = if limit.is_none() {
            cursor.next_for_full_listing().await?
        } else {
            cursor.next().await?
        } {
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
    if matches!(profile, Profile::Catalog(_)) && matches!(op, Op::Lookup) {
        return Ok(match entry.kind {
            EntryKind::Directory => Answer::Directory,
            EntryKind::File => Answer::FileReference {
                name: entry.name,
                cid: entry.child.cid().to_text(),
            },
        });
    }
    if entry.kind != EntryKind::File {
        return Err(format!("expected a combined file at {path}").into());
    }
    let cid = entry.child.cid();
    let raw = fetch.fetch_page(cid, &[]).await?;
    let file = match profile {
        Profile::Combined(_, policy) => FileRoot::decode_ordered(policy, &entry.child, &raw),
        _ => profile.decode_file(&entry.child, &raw).map(FileRoot::File),
    }
    .map_err(|source| ReadError::<E>::Entity {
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
    match file {
        FileRoot::Index(index) => {
            if first_window.is_some() {
                return Err("personal-web playback requires a flat file manifest".into());
            }
            let mut files = FileReader::from_page_source(root, DRAFT, fetch)?;
            Ok(Answer::Bytes(
                files
                    .read_indexed_root(&entry.child, index, Some(range))
                    .await?,
            ))
        }
        FileRoot::File(file) => {
            let mut parts = Parts { profile, fetch };
            if let Some(first_window) = first_window {
                return personal_web::read(&mut parts, &file, path, first_window).await;
            }
            Ok(Answer::Bytes(
                file.read_verified_range(Some(range), &mut parts).await?,
            ))
        }
    }
}

struct Parts<F> {
    profile: Profile,
    fetch: F,
}

impl<F: PageSource> DataReader for Parts<F> {
    type Error = F::Error;

    async fn read_data(&mut self, part: &FilePart) -> Result<Data, ReadError<F::Error>> {
        let cid = part.child.cid();
        let raw = self.fetch.fetch_page(cid, &[]).await?;
        self.profile
            .decode_part(part, raw.as_ref())
            .map_err(|source| ReadError::Entity {
                cid: cid.clone(),
                source,
            })
    }
}

/// The audit uses a complete traversal of each stored directory, independent
/// of the point lookup or first-window algorithm being measured.
pub(in crate::filesystem::corpus) struct Directory {
    pub entries: Vec<DirectoryEntry>,
    pub pages: Vec<Cid>,
}

impl Directory {
    pub fn load(graph: &Graph, root: &ObjectRef) -> Result<Self, Error> {
        let layout = graph
            .profile
            .catalog_layout()
            .ok_or("missing catalog layout")?;
        let mut pages = Vec::new();
        let mut entries = Vec::new();
        ready(async {
            let mut reader = Reader::new(layout, root.clone(), DRAFT, async |cid| {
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
