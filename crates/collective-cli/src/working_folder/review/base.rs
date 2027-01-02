//! A missing commit, directory, file or data part is never an empty base.

use std::sync::Arc;

use collective_fs::public_v1::reader::{Bytes, Limits, Reader, SnapshotError};
use collective_host::{LocalReader, ReadError};
use collective_object::{
    Cid, CommitBounds, FormatPolicy::DurableOnly, ObjectBounds, ObjectError, decode_commit_object,
};
use collective_storage::{LocalStore, LocalStoreError};

use super::LIMITS;
use crate::import::Entries;

// Allow framing and interior pages in addition to the file budget. Even
// counting repeats, a 16 MiB tree has at most 256 non-tail data parts.
const WALK: Limits = Limits {
    max_objects: 16_384,
    max_bytes: 32 << 20,
    max_work: 32_768,
};

/// One freshly verified, plaintext edition. Only the account's record of
/// *no saved edition* permits `empty`, never a failed lookup of that record.
pub struct Base {
    pub(super) commit: Option<Cid>,
    pub(super) entries: Entries,
}

#[derive(Debug)]
pub enum BaseError<E = ReadError> {
    ReadCommit(E),
    InvalidCommit(ObjectError),
    Tree(Box<SnapshotError<E>>),
}

impl Base {
    pub fn empty() -> Self {
        Self {
            commit: None,
            entries: Entries::new(),
        }
    }

    /// A host must supply its local-only view, never a network fallback.
    pub async fn read(local: &LocalReader<'_>, commit: &Cid) -> Result<Self, BaseError> {
        Self::load(commit, async |cid: &Cid| {
            Ok(local.fetch_object_bytes(cid).await?.raw_bytes)
        })
        .await
    }

    /// The account owner holds the protected store directly, not a Host.
    pub(crate) async fn read_store(
        store: &dyn LocalStore,
        commit: &Cid,
    ) -> Result<Self, BaseError<LocalStoreError>> {
        Self::load(commit, async |cid: &Cid| store.get_object(cid).await).await
    }

    async fn load<E>(
        commit: &Cid,
        mut fetch: impl AsyncFnMut(&Cid) -> Result<Arc<[u8]>, E>,
    ) -> Result<Self, BaseError<E>> {
        commit
            .check_verifiable(DurableOnly)
            .map_err(BaseError::InvalidCommit)?;
        let raw = fetch(commit).await.map_err(BaseError::ReadCommit)?;
        let (_, saved) = decode_commit_object(
            commit,
            &raw,
            None,
            &ObjectBounds::PUBLIC_V1,
            &CommitBounds::PUBLIC_V1,
            DurableOnly,
        )
        .map_err(BaseError::InvalidCommit)?;
        let mut reader = Reader::new(saved.data_root().cid().clone(), WALK, async |cid: &Cid| {
            fetch(cid).await.map(Bytes::Local)
        });
        let entries = reader
            .read_snapshot(LIMITS)
            .await
            .map_err(|error| BaseError::Tree(Box::new(error)))?;
        Ok(Self {
            commit: Some(commit.clone()),
            entries,
        })
    }
}
