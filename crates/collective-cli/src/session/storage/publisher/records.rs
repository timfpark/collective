//! All names and values here are local protected metadata. A retained
//! policy or a provider locator is not an active folder binding.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use collective_fs::draft::path_components;
use collective_object::public_collection::{Key, decode_collection_id};
use collective_object::{
    Cid, CollectionId, CommitBounds, FormatPolicy::DurableOnly, ObjectBounds, decode_commit_object,
};
use collective_storage::{LocalStore, MetadataNamespace};
use collective_storage_fs::signing::{DailyKey, Lookup, Role};
use collective_working_folder::{
    Catalog, Directory, Error as FolderError,
    catalog::{FOLDERS, MetadataPut},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use super::super::args::valid_path;
use super::{Failure, Request, Result};

pub(super) const POLICIES: MetadataNamespace = MetadataNamespace::COLLECTION_POLICIES;
pub(super) const DISPUTES: MetadataNamespace = MetadataNamespace::COLLECTION_EQUIVOCATIONS;
pub(super) const HEADS: MetadataNamespace = MetadataNamespace::COLLECTION_HEADS;
pub(super) const BINDINGS: MetadataNamespace =
    MetadataNamespace::from_static("publisher.bindings.v1");
pub(super) const REPLACEMENTS: MetadataNamespace =
    MetadataNamespace::from_static("publisher.replacements.v1");
const KEYS: MetadataNamespace = MetadataNamespace::from_static("publisher.keys.v1");

pub(super) async fn get<T: DeserializeOwned>(
    store: &dyn LocalStore,
    namespace: &MetadataNamespace,
    id: &CollectionId,
) -> Result<Option<T>> {
    store
        .get_metadata(namespace, id.as_canonical_bytes())
        .await?
        .map(|raw| serde_json::from_slice(&raw).map_err(|_| Failure::Corrupt))
        .transpose()
}

pub(super) fn put(
    namespace: MetadataNamespace,
    id: &CollectionId,
    value: &impl Serialize,
) -> Result<MetadataPut> {
    let bytes = serde_json::to_vec(value).map_err(|_| Failure::Corrupt)?;
    Ok(MetadataPut {
        namespace,
        key: id.as_canonical_bytes().to_vec(),
        value: bytes.into(),
    })
}

pub(super) async fn stage(store: &dyn LocalStore, put: MetadataPut) -> Result<()> {
    Ok(store
        .put_metadata(&put.namespace, &put.key, put.value)
        .await?)
}

fn folder_error(error: FolderError) -> Failure {
    match error {
        FolderError::Storage(error) => error.into(),
        _ => Failure::SavedSelection,
    }
}

/// The path is a canonical name in the saved tree, never a path opened
/// relative to the live folder. `.` denotes the entire saved directory.
pub(super) fn valid_selection(path: &str) -> bool {
    path == "." || path_components(path).is_ok()
}

#[derive(Clone, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Scope {
    store: [u8; 16],
    folder: Vec<u8>,
    subtree: String,
}

#[derive(PartialEq, Eq)]
pub(super) struct Source {
    pub scope: Scope,
    edition: u64,
    revision: u64,
    tip: Cid,
    pub commit: Cid,
    pub root: Cid,
}

impl Source {
    pub async fn read(
        account: &Path,
        store_id: [u8; 16],
        store: &dyn LocalStore,
        request: &Request,
    ) -> Result<Self> {
        if !valid_path(&request.folder)
            || !valid_selection(&request.subtree)
            || request.edition == 0
        {
            return Err(Failure::SavedSelection);
        }
        let caller = Directory::open(&request.folder).map_err(folder_error)?;
        let catalog = Catalog::open(account, store).await.map_err(folder_error)?;
        let folder = catalog.registry().require(&caller).map_err(folder_error)?;
        if folder.root() != request.folder
            || folder
                .exclusions()
                .iter()
                .any(|path| Path::new(&request.subtree).starts_with(path))
        {
            return Err(Failure::SavedSelection);
        }
        let history = catalog.history(&caller).map_err(folder_error)?;
        let last = history
            .receipts()
            .next_back()
            .ok_or(Failure::SavedSelection)?;
        let cid = history
            .edition(request.edition)
            .map_err(|_| Failure::SavedSelection)?;
        let raw = store.get_object(cid).await?;
        let (_, commit) = decode_commit_object(
            cid,
            &raw,
            None,
            &ObjectBounds::PUBLIC_V1,
            &CommitBounds::PUBLIC_V1,
            DurableOnly,
        )
        .map_err(|_| Failure::Corrupt)?;
        Ok(Self {
            scope: Scope {
                store: store_id,
                folder: history.key().as_bytes().to_vec(),
                subtree: request.subtree.clone(),
            },
            edition: request.edition,
            revision: last
                .expected_revision
                .checked_add(1)
                .ok_or(Failure::Corrupt)?,
            tip: last.edition.commit.clone(),
            commit: cid.clone(),
            root: commit.data_root().cid().clone(),
        })
    }
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    pub scope: Scope,
    pub publisher: Key,
    pub governor: Key,
    pub offline: Key,
}

/// One authoritative row per collection. Check the inverse in the same
/// flushed inventory, under the owner's gate, without a second index.
pub(super) async fn binding(
    store: &dyn LocalStore,
    scope: &Scope,
    id: Option<&CollectionId>,
) -> Result<Option<Binding>> {
    let mut selected = None;
    let mut seen = BTreeSet::new();
    for key in store.list_metadata_keys(&BINDINGS).await? {
        let other = decode_collection_id(&key, DurableOnly).map_err(|_| Failure::Corrupt)?;
        let row: Binding = get(store, &BINDINGS, &other)
            .await?
            .ok_or(Failure::Corrupt)?;
        if row.scope.store != scope.store
            || !valid_selection(&row.scope.subtree)
            || store
                .get_metadata(&FOLDERS, &row.scope.folder)
                .await?
                .is_none()
            || !seen.insert(row.scope.clone())
        {
            return Err(Failure::Corrupt);
        }
        if (row.scope == *scope) != (Some(&other) == id) {
            return Err(Failure::PublisherConflict);
        }
        if row.scope == *scope {
            selected = Some(row);
        }
    }
    Ok(selected)
}

pub(super) async fn lookup(
    store: &dyn LocalStore,
    role: Role,
    key: &Key,
) -> Result<Option<Lookup>> {
    let Some(record) = store.get_metadata(&KEYS, key).await? else {
        return Ok(None);
    };
    let (&tag, bytes) = record.split_first().ok_or(Failure::Corrupt)?;
    if tag != role as u8 {
        return Err(Failure::Authority);
    }
    Ok(Some(bytes.try_into().map_err(|_| Failure::Corrupt)?))
}

pub(super) async fn vacant(store: &dyn LocalStore, key: &Key) -> Result<()> {
    if store.get_metadata(&KEYS, key).await?.is_some() {
        return Err(Failure::Authority);
    }
    Ok(())
}

pub(super) async fn reserve_key(store: &dyn LocalStore, key: &DailyKey) -> Result<()> {
    vacant(store, &key.public()).await?;
    let mut bytes = vec![key.role() as u8];
    bytes.extend_from_slice(&key.lookup());
    Ok(store
        .put_metadata(&KEYS, &key.public(), Arc::from(bytes))
        .await?)
}
