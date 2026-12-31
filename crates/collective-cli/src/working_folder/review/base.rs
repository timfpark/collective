//! A missing commit, directory, file or data part is never an empty base.

use std::collections::BTreeSet;

use collective_fs::EntityError;
use collective_fs::draft::directory::{Directory, EntryKind};
use collective_fs::draft::file::File;
use collective_fs::draft::path_components;
use collective_host::{LocalReader, ReadError};
use collective_object::{Cid, FormatPolicy, ObjectRef};

use crate::import::{Entries, LIMITS};
use crate::session::STORE_BYTES;

const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;

/// One freshly verified, plaintext edition. Only the account's record of
/// *no saved edition* permits `empty`, never a failed lookup of that record.
pub struct Base {
    pub(super) commit: Option<Cid>,
    pub(super) entries: Entries,
}

/// Paths start at the saved directory; `.` denotes the commit or root.
#[derive(Debug)]
pub enum BaseError {
    Read {
        path: String,
        source: Box<ReadError>,
    },
    Invalid {
        path: String,
        source: EntityError,
    },
    Limit {
        path: String,
        detail: &'static str,
    },
}

fn read_error(path: &str) -> impl FnOnce(ReadError) -> BaseError + '_ {
    move |source| BaseError::Read {
        path: path.to_owned(),
        source: Box::new(source),
    }
}

fn invalid<E: Into<EntityError>>(path: &str) -> impl FnOnce(E) -> BaseError + '_ {
    move |source| BaseError::Invalid {
        path: path.to_owned(),
        source: source.into(),
    }
}

impl Base {
    pub fn empty() -> Self {
        Self {
            commit: None,
            entries: Entries::new(),
        }
    }

    /// Use `host.local_reader_with_cancel` for the commit and every object
    /// below it. Verify even files absent from the working tree. Count names
    /// and decoded bytes per occurrence, but stored bytes once per CID.
    pub async fn read(local: &LocalReader<'_>, commit: &Cid) -> Result<Self, BaseError> {
        let saved = local
            .read_commit(&ObjectRef::public(commit.clone()))
            .await
            .map_err(read_error("."))?;
        let mut seen = BTreeSet::new();
        let mut stored = STORE_BYTES;
        let mut fetch = async |path: &str, reference: &ObjectRef| {
            let object = local
                .fetch_object_bytes(reference.cid())
                .await
                .map_err(read_error(path))?;
            if seen.insert(object.cid) {
                stored = stored
                    .checked_sub(object.raw_bytes.len() as u64)
                    .ok_or_else(|| BaseError::Limit {
                        path: path.to_owned(),
                        detail: "encoded snapshot exceeds the preview store",
                    })?;
            }
            Ok::<_, BaseError>(object.raw_bytes)
        };

        let mut remaining = LIMITS;
        let mut entries = Entries::new();
        let mut pending = vec![(
            ".".to_owned(),
            EntryKind::Directory,
            saved.commit.data_root().clone(),
        )];
        while let Some((path, kind, reference)) = pending.pop() {
            let raw = fetch(&path, &reference).await?;
            match kind {
                EntryKind::Directory => {
                    let dir = Directory::decode(&reference, &raw, DRAFT).map_err(invalid(&path))?;
                    for entry in dir.entries() {
                        let child = if path == "." {
                            entry.name.clone()
                        } else {
                            format!("{path}/{}", entry.name)
                        };
                        let _ = path_components(&child).map_err(invalid(&child))?;
                        if remaining.max_entries == 0 {
                            return Err(BaseError::Limit {
                                path: child,
                                detail: "too many entries",
                            });
                        }
                        remaining.max_entries -= 1;
                        pending.push((child, entry.kind, entry.child.clone()));
                    }
                    if path != "." {
                        entries.insert(path, None);
                    }
                }
                EntryKind::File => {
                    let file = File::decode(&reference, &raw, DRAFT).map_err(invalid(&path))?;
                    if file.byte_len() > remaining.max_content_bytes {
                        return Err(BaseError::Limit {
                            path,
                            detail: "snapshot content too large",
                        });
                    }
                    remaining.max_content_bytes -= file.byte_len();
                    let mut bytes = Vec::with_capacity(file.byte_len() as usize);
                    if let Some(inline) = file.inline_bytes() {
                        bytes.extend_from_slice(inline);
                    } else {
                        for part in file.parts() {
                            let raw = fetch(&path, &part.child).await?;
                            let data = part.decode_data(&raw, DRAFT).map_err(invalid(&path))?;
                            bytes.extend_from_slice(data.as_bytes());
                        }
                    }
                    entries.insert(path, Some(bytes));
                }
            }
        }
        Ok(Self {
            commit: Some(saved.cid),
            entries,
        })
    }
}
