//! Account-local history (ADRs 0023, 0025, 0026). The caller supplies the
//! protected store already opened under the exclusive account lock, and
//! the same trusted account directory. Serialize each operation at the
//! owner's write gate. No path, label or recovery record enters an object.

mod records;
#[cfg(test)]
mod tests;

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

use collective_object::{
    Cid, CommitAuthor, CommitBounds, EncodedObject, FormatPolicy, ObjectBounds,
    decode_commit_object, verify_and_decode_envelope,
};
use collective_runtime::CryptoRng;
use collective_storage::protection::TemporaryValue;
use collective_storage::{
    GcRetention, GcSweepPlanner, LOCAL_COMMITS_NAMESPACE, LocalStore, LocalStoreError,
    MetadataNamespace, PendingLocalCommitTip, VerifiedGeneration, encode_pending_local_commit_tip,
};
use zeroize::Zeroize;

use super::{Directory, Error, Registry};
pub use records::{BindingRecord, FolderKey, metadata_retention};
use records::{corrupt, decode_tip};

pub const FOLDERS: MetadataNamespace = MetadataNamespace::from_static("working.folders");
pub const EDITIONS: MetadataNamespace = MetadataNamespace::from_static("working.editions");
pub(super) const MAX_EXCLUSIONS: usize = 4_096;

/// A number belongs to one folder, not a position in a history walk.
#[derive(Clone, PartialEq, Eq)]
pub struct Edition {
    pub number: u64,
    pub commit: Cid,
}

/// The label row doubles as the durable receipt. The folder key scopes the
/// operation. Its previous saved commit is also its expected bare pending tip.
#[derive(Clone, PartialEq, Eq)]
pub struct Receipt {
    pub operation: [u8; 16],
    pub expected_revision: u64,
    pub previous: Option<Edition>,
    pub edition: Edition,
}

/// Keep this exact request across confirmation and a possibly lost reply.
pub struct SaveRequest {
    expected: BindingRecord,
    receipt: Receipt,
    verified: Option<VerifiedGeneration>,
}

/// One protected metadata put for the owner's existing write batch.
pub struct MetadataPut {
    pub namespace: MetadataNamespace,
    pub key: Vec<u8>,
    pub value: Arc<[u8]>,
}

/// Stage the pin and all three puts with the verified object batch. Never
/// flush a subset. The coordinator owns reservation, cancellation, isolation
/// of failed batches and the single flush, not this catalog.
#[must_use]
pub struct SaveMutations {
    pub pin: Cid,
    pub puts: [MetadataPut; 3],
}

pub struct History {
    binding: BindingRecord,
    receipts: BTreeMap<u64, Receipt>,
    verified: Option<VerifiedGeneration>,
}

impl History {
    pub fn key(&self) -> FolderKey {
        self.binding.key
    }

    /// The binding revision is independent of the local edition number.
    pub fn revision(&self) -> u64 {
        self.binding.revision
    }

    pub fn saved_base(&self) -> Option<&Edition> {
        self.binding.base.as_ref()
    }

    /// A never-assigned number is not a broken retained reference. Damaged
    /// retained rows stop [`Catalog::open`] instead of creating such gaps.
    pub fn edition(&self, number: u64) -> Result<&Cid, LocalStoreError> {
        self.receipts
            .get(&number)
            .map(|row| &row.edition.commit)
            .ok_or(LocalStoreError::UnavailableLocally)
    }

    pub fn receipts(&self) -> impl DoubleEndedIterator<Item = &Receipt> {
        self.receipts.values()
    }

    pub fn next_number(&self) -> Result<u64, Error> {
        self.saved_base()
            .map_or(0, |base| base.number)
            .checked_add(1)
            .ok_or(Error::InvalidEditionNumber)
    }

    /// Bind a fresh operation ID to the exact reviewed state, number and
    /// proposed public v1 commit. Numbers may skip forward but never fill a
    /// gap. The coordinator normally proposes [`Self::next_number`].
    pub fn propose(
        &self,
        operation: [u8; 16],
        number: u64,
        commit: &EncodedObject,
    ) -> Result<SaveRequest, Error> {
        if number < self.next_number()? {
            return Err(Error::InvalidEditionNumber);
        }
        if self.receipts().any(|row| row.operation == operation) {
            return Err(Error::OperationConflict);
        }
        verify_commit(commit.cid(), commit.raw_bytes(), self.saved_base())
            .map_err(|_| Error::InvalidCommit)?;
        Ok(SaveRequest {
            expected: self.binding.clone(),
            verified: self.verified.clone(),
            receipt: Receipt {
                operation,
                expected_revision: self.binding.revision,
                previous: self.binding.base.clone(),
                edition: Edition {
                    number,
                    commit: commit.cid().clone(),
                },
            },
        })
    }

    /// After reopening, return the verified save, even if the folder has
    /// advanced again. `None` means the exact old state is still selected.
    /// Neither an unrelated winner nor a reused ID authorizes replay.
    pub fn outcome(&self, request: &SaveRequest) -> Result<Option<&Edition>, Error> {
        if self.binding.scope != request.expected.scope || self.key() != request.expected.key {
            return Err(self.changed());
        }
        if let Some(row) = self
            .receipts()
            .find(|r| r.operation == request.receipt.operation)
        {
            if *row != request.receipt {
                return Err(Error::OperationConflict);
            }
            return Ok(Some(&row.edition));
        }
        if self.binding != request.expected {
            return Err(self.changed());
        }
        Ok(None)
    }

    fn changed(&self) -> Error {
        Error::BaseChanged(self.binding.scope.path.clone())
    }
}

/// A checked view of one flushed account generation. Do not cache it across
/// mutations. A registry created solely for draft review cannot write history.
pub struct Catalog {
    registry: Registry,
    histories: BTreeMap<FolderKey, History>,
}

impl Catalog {
    /// Reconstruct only from authenticated metadata. Reopen every registered
    /// location, including those that no longer lexically enclose the caller.
    /// Always verify all retained graphs, including after an uncertain save.
    pub async fn open(account: &Path, store: &dyn LocalStore) -> Result<Self, Error> {
        Self::load(account, store, None).await
    }

    async fn load(
        account: &Path,
        store: &dyn LocalStore,
        reviewed: Option<&VerifiedGeneration>,
    ) -> Result<Self, Error> {
        let generation = store.verified_generation().await?;
        // Only preparation can supply evidence from a completed open. An
        // unchanged inventory says nothing about live directory locations.
        let reuse = reviewed
            .zip(generation.as_ref())
            .is_some_and(|(old, now)| old.matches(now));
        let mut registry = Registry::new(account)?;
        let mut histories = BTreeMap::new();
        for key in store.list_metadata_keys(&FOLDERS).await? {
            let value = TemporaryValue(required(store, &FOLDERS, &key).await?);
            let binding = BindingRecord::decode(&key, &value.0)?;
            drop(value);
            let root = binding.scope.reopen()?;
            let exclusions: Vec<_> = binding
                .scope
                .exclusions
                .iter()
                .map(String::as_str)
                .collect();
            registry.bind(root, &exclusions)?;
            let history = History {
                binding,
                receipts: BTreeMap::new(),
                verified: generation.clone(),
            };
            if histories.insert(history.key(), history).is_some() {
                return Err(corrupt().into());
            }
        }
        for key in store.list_metadata_keys(&EDITIONS).await? {
            let value = TemporaryValue(required(store, &EDITIONS, &key).await?);
            let (folder, receipt) = Receipt::decode(&key, &value.0)?;
            let history = histories.get_mut(&folder).ok_or_else(corrupt)?;
            if history
                .receipts
                .insert(receipt.edition.number, receipt)
                .is_some()
            {
                return Err(corrupt().into());
            }
        }
        for key in store.list_metadata_keys(&LOCAL_COMMITS_NAMESPACE).await? {
            if FolderKey::reserved(&key) && !histories.contains_key(&FolderKey::decode(&key)?) {
                return Err(corrupt().into());
            }
        }
        let mut roots = (!reuse).then(BTreeSet::new);
        for history in histories.values() {
            history.verify(store, roots.as_mut()).await?;
        }
        if let Some(roots) = roots {
            verify_data(store, &roots).await?;
        }
        Ok(Self {
            registry,
            histories,
        })
    }

    pub fn registry(&self) -> &Registry {
        &self.registry
    }

    /// Take the checked locations for a provisional binding and review.
    /// This view cannot change history or authorize a later registration.
    pub fn into_registry(self) -> Registry {
        self.registry
    }

    pub fn history(&self, caller: &Directory) -> Result<&History, Error> {
        let folder = self.registry.require(caller)?;
        self.histories
            .values()
            .find(|history| history.binding.scope.path == folder.root())
            .ok_or_else(|| corrupt().into())
    }

    /// Register one whole folder on a clean store. Hold ownership through
    /// this single-record flush. Supply a dedicated OS-seeded stream.
    pub async fn register(
        account: &Path,
        store: &mut dyn LocalStore,
        caller: Directory,
        exclusions: &[&str],
        rng: &mut dyn CryptoRng,
    ) -> Result<FolderKey, Error> {
        let current = Self::open(account, store).await?;
        current.registry.check_registration(&caller, exclusions)?;
        let key = FolderKey::new(rng);
        if current.histories.contains_key(&key) {
            return Err(Error::FolderKeyInUse);
        }
        let binding = BindingRecord::new(key, &caller, exclusions)?;
        let put = binding.put();
        store
            .put_metadata(&put.namespace, &put.key, put.value)
            .await?;
        store.flush().await?;
        Ok(key)
    }

    /// Under the owner's write gate, **before** staging any objects, reread
    /// the current binding, receipts, pins and tip. Reuse the graph check
    /// only if the same owner reauthenticates the exact reviewed generation.
    /// Keep the gate until the entire batch has flushed or been isolated.
    /// Returns only mutations; this does not save or acknowledge an edition.
    pub async fn prepare_save(
        account: &Path,
        store: &dyn LocalStore,
        caller: &Directory,
        request: &SaveRequest,
    ) -> Result<SaveMutations, Error> {
        let current = Self::load(account, store, request.verified.as_ref()).await?;
        let history = current.history(caller)?;
        if history.outcome(request)?.is_some() {
            return Err(Error::OperationConflict);
        }
        let mut binding = history.binding.clone();
        binding.revision = binding
            .revision
            .checked_add(1)
            .ok_or(Error::InvalidEditionNumber)?;
        binding.base = Some(request.receipt.edition.clone());
        let pin = request.receipt.edition.commit.clone();
        let tip = PendingLocalCommitTip::new(pin.clone(), None);
        Ok(SaveMutations {
            pin,
            puts: [
                request.receipt.put(binding.key),
                binding.put(),
                MetadataPut {
                    namespace: LOCAL_COMMITS_NAMESPACE,
                    key: binding.key.as_bytes().to_vec(),
                    value: encode_pending_local_commit_tip(&tip).into(),
                },
            ],
        })
    }
}

async fn required(
    store: &dyn LocalStore,
    ns: &MetadataNamespace,
    key: &[u8],
) -> Result<Arc<[u8]>, LocalStoreError> {
    store.get_metadata(ns, key).await?.ok_or_else(corrupt)
}

impl History {
    async fn verify(
        &self,
        store: &dyn LocalStore,
        mut roots: Option<&mut BTreeSet<Cid>>,
    ) -> Result<(), LocalStoreError> {
        let mut revision = 1u64;
        let mut previous = None;
        let mut operations = BTreeSet::new();
        for row in self.receipts() {
            let cid = &row.edition.commit;
            if row.expected_revision != revision
                || row.previous.as_ref() != previous
                || !operations.insert(row.operation)
                || !store.is_pinned(cid).await?
            {
                return Err(corrupt());
            }
            if let Some(roots) = roots.as_deref_mut() {
                let raw = retained(store, cid).await?;
                roots.insert(verify_commit(cid, &raw.0, previous)?);
            }
            previous = Some(&row.edition);
            revision = revision.checked_add(1).ok_or_else(corrupt)?;
        }
        let key = self.key();
        let tip = store
            .get_metadata(&LOCAL_COMMITS_NAMESPACE, key.as_bytes())
            .await?
            .map(|raw| decode_tip(key.as_bytes(), &TemporaryValue(raw).0))
            .transpose()?;
        if revision != self.binding.revision
            || previous != self.saved_base()
            || tip.as_ref().map(|t| &t.commit_cid) != previous.map(|base| &base.commit)
        {
            return Err(corrupt());
        }
        Ok(())
    }
}

async fn retained(store: &dyn LocalStore, cid: &Cid) -> Result<TemporaryValue, LocalStoreError> {
    match store.get_object(cid).await {
        Err(LocalStoreError::UnavailableLocally) => Err(corrupt()),
        other => other.map(TemporaryValue),
    }
}

fn verify_commit(
    cid: &Cid,
    raw: &[u8],
    previous: Option<&Edition>,
) -> Result<Cid, LocalStoreError> {
    let (decoded, commit) = decode_commit_object(
        cid,
        raw,
        None,
        &ObjectBounds::PUBLIC_V1,
        &CommitBounds::PUBLIC_V1,
        FormatPolicy::DurableOnly,
    )
    .map_err(|_| corrupt())?;
    let (envelope, _, mut entity) = decoded.into_parts();
    envelope.into_parts().2.zeroize();
    entity.zeroize();
    let (data, parents, _, mut message, author) = commit.into_parts();
    message.zeroize();
    if let Some(CommitAuthor::AdvisoryLabel(mut label)) = author {
        label.zeroize();
    }
    if !parents
        .iter()
        .map(|parent| parent.cid())
        .eq(previous.map(|e| &e.commit))
    {
        return Err(corrupt());
    }
    let root = data.cid();
    root.check_verifiable(FormatPolicy::DurableOnly)
        .map_err(|_| corrupt())?;
    Ok(root.clone())
}

/// Verify the union of the promised graphs once, not every arbitrary pin in
/// the store. A commit's parent mention cannot establish retention.
async fn verify_data(store: &dyn LocalStore, roots: &BTreeSet<Cid>) -> Result<(), LocalStoreError> {
    let bounds = ObjectBounds::PUBLIC_V1;
    let policy = FormatPolicy::DurableOnly;
    let mut walk = GcSweepPlanner::new(roots, &[], bounds, policy);
    while let Some(cid) = walk.next_lookup() {
        let raw = retained(store, &cid).await?;
        let envelope =
            verify_and_decode_envelope(&cid, &raw.0, &bounds, policy).map_err(|_| corrupt())?;
        drop(raw);
        let recorded = walk.record_envelope(&cid, Ok(Some(Cow::Borrowed(&envelope))));
        envelope.into_parts().2.zeroize();
        recorded.map_err(|_| corrupt())?;
    }
    if !walk.finish(&[]).is_reachability_complete() {
        return Err(corrupt());
    }
    Ok(())
}
