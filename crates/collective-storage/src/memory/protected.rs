//! Opt-in, single-owner crash model. The ordinary memory snapshots remain
//! the logical accounting oracle. Before using one, compare the entire
//! committed image with the opened records. This deliberately favors simple
//! checks on small test cases over modeling an engine's cache or paging.

use std::collections::btree_map::Entry;
use std::sync::Arc;

use collective_object::FormatPolicy;

use super::{MemoryLocalStore, MemoryStoreState, StoreSnapshot};
use crate::{
    CheckpointId, LocalStore, LocalStoreError, ProtectionError, RecordContext, RecordKey,
    RecoveryOutcome, SealedInventory, StoreIdentity, StoreKeyProvider, StoreProtection,
    StoreRecord,
};

/// Lose the reply at the next matching boundary. An ordinary flush selects
/// its batch atomically. A new key generation needs a separate header switch
/// *after* flushing and verifying the replacement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProtectionCut {
    BeforeCreate,
    AfterCreate,
    BeforeFlush,
    AfterFlush,
    BeforeSwitch,
    AfterSwitch,
    BeforeRetire,
    AfterRetire,
}

/// Test owner for a [`MemoryLocalStore`] paired with a protection provider.
/// Only [`Self::store`] exposes data, so the ordinary double's diagnostic
/// shortcuts cannot bypass the gate. This is not a durable store.
pub struct ProtectedMemoryStore {
    memory: Arc<MemoryLocalStore>,
}

impl ProtectedMemoryStore {
    /// Start closed. Neither construction nor reading provisions a key.
    #[must_use]
    pub fn new(budget_bytes: u64, provider: Arc<dyn StoreKeyProvider>) -> Self {
        Self::with_policy(budget_bytes, provider, FormatPolicy::AllowDraft)
    }

    /// Choose one CID profile before first use. Reopening and rotating
    /// verify with that same profile; neither tries an alternate encoding.
    #[must_use]
    pub fn with_policy(
        budget_bytes: u64,
        provider: Arc<dyn StoreKeyProvider>,
        policy: FormatPolicy,
    ) -> Self {
        let protection = ProtectionState {
            provider,
            policy,
            session: Session::Closed,
            selected: None,
            spare: None,
            cut: None,
        };
        Self {
            memory: Arc::new(MemoryLocalStore::with_state(
                budget_bytes,
                Some(Box::new(protection)),
            )),
        }
    }

    /// All handles share the owner's lease and recovery fence. Dropping the
    /// owner closes access even if callers keep a handle.
    #[must_use]
    pub fn store(&self) -> Arc<dyn LocalStore> {
        self.memory.clone()
    }

    fn control<T>(
        &self,
        operation: impl FnOnce(&mut ProtectionState, &mut StoreSnapshot, &mut StoreSnapshot) -> T,
    ) -> T {
        let mut state = self
            .memory
            .state
            .lock()
            .expect("memory local store lock poisoned");
        let MemoryStoreState {
            protection,
            live,
            durable,
            ..
        } = &mut *state;
        operation(
            protection.as_deref_mut().expect("protected memory store"),
            live,
            durable,
        )
    }

    pub fn inject_cut(&self, cut: ProtectionCut) {
        self.control(|state, _, _| state.cut = Some(cut));
    }

    /// Confirm first use. Never overwrite a previous or interrupted creation.
    pub fn create(&self) -> Result<CheckpointId, LocalStoreError> {
        self.control(|state, _, durable| {
            if matches!(state.session, Session::Unknown) {
                return Err(LocalStoreError::OutcomeUnknown);
            }
            if state.selected.is_some() || state.spare.is_some() {
                return Err(LocalStoreError::Busy);
            }
            state.install(durable)
        })
    }

    /// Flush pending edits, then rebuild every row under a fresh generation.
    pub fn rotate(&self) -> Result<CheckpointId, LocalStoreError> {
        self.control(|state, live, durable| {
            state.verify(durable)?;
            if live != durable {
                state.flush(live, durable)?;
            }
            state.install(durable)
        })
    }

    /// Lose the lease and all volatile work, never the recovery fence.
    pub fn simulate_crash(&self) {
        self.control(|state, live, durable| {
            state.close();
            *live = durable.clone();
        });
    }

    /// Discard staging and reopen only the authenticated decision. First use
    /// can finish a verified pair, but a lone key requires external recovery.
    pub fn recover(&self) -> Result<RecoveryOutcome, LocalStoreError> {
        self.control(|state, live, durable| {
            state.close();
            if state.selected.is_none() {
                if state.spare.is_none() {
                    state.provider.verify_uninitialized()?;
                    state.session = Session::Closed;
                    return Ok(RecoveryOutcome::NotCreated);
                }
                state.switch(durable)?;
            }
            let id = state.reopen_selected(durable)?;
            *live = durable.clone();
            Ok(RecoveryOutcome::Selected(id))
        })
    }
}

impl Drop for ProtectedMemoryStore {
    fn drop(&mut self) {
        self.control(|state, _, _| state.close());
    }
}

impl StoreSnapshot {
    fn records(&self) -> impl Iterator<Item = StoreRecord> {
        let objects = self.objects.iter().map(|(cid, bytes)| StoreRecord {
            key: RecordKey::Object(cid.clone()),
            value: Arc::clone(bytes),
        });
        let metadata = self.metadata.iter().flat_map(|(ns, entries)| {
            entries.iter().map(move |(key, value)| StoreRecord {
                key: RecordKey::Metadata(ns.clone(), key.clone()),
                value: Arc::clone(value),
            })
        });
        let pins = self.pins.iter().map(|cid| StoreRecord {
            key: RecordKey::Pin(cid.clone()),
            value: Arc::from([]),
        });
        objects.chain(metadata).chain(pins)
    }
}

struct Image {
    id: CheckpointId,
    inventory: SealedInventory,
    proof: Arc<[u8]>,
}

impl Image {
    fn seal(
        protection: &dyn StoreProtection,
        id: CheckpointId,
        snapshot: &StoreSnapshot,
    ) -> Result<Self, LocalStoreError> {
        protection.recheck()?;
        if protection.identity() != id.identity {
            return Err(ProtectionError::CannotVerifyStore.into());
        }
        let mut inventory = SealedInventory::new();
        for record in snapshot.records() {
            protection.recheck()?;
            let token = protection.lookup_token(&record.key)?;
            let Entry::Vacant(slot) = inventory.entry(token) else {
                return Err(ProtectionError::LookupCollision.into());
            };
            let context = RecordContext {
                checkpoint: id,
                purpose: record.key.purpose(),
                token,
            };
            slot.insert(protection.seal(context, &record)?);
        }
        let proof = protection.seal_checkpoint(id, &inventory)?;
        protection.recheck()?;
        Ok(Self {
            id,
            inventory,
            proof,
        })
    }

    fn verify(
        &self,
        protection: &dyn StoreProtection,
        snapshot: &StoreSnapshot,
        policy: FormatPolicy,
    ) -> Result<(), LocalStoreError> {
        protection.recheck()?;
        if protection.identity() != self.id.identity {
            return Err(ProtectionError::CannotVerifyStore.into());
        }
        protection.verify_checkpoint(self.id, &self.inventory, &self.proof)?;
        if self.inventory.len()
            != snapshot.objects.len() + snapshot.metadata_entry_count() + snapshot.pins.len()
        {
            return Err(LocalStoreError::CorruptLocalData(
                "incomplete inventory".into(),
            ));
        }
        for expected in snapshot.records() {
            protection.recheck()?;
            let token = protection.lookup_token(&expected.key)?;
            let sealed = self
                .inventory
                .get(&token)
                .ok_or_else(|| LocalStoreError::CorruptLocalData("missing inventory row".into()))?;
            let context = RecordContext {
                checkpoint: self.id,
                purpose: expected.key.purpose(),
                token,
            };
            let opened = protection.open(context, sealed)?;
            if opened.key != expected.key {
                return Err(ProtectionError::LookupCollision.into());
            }
            if let RecordKey::Object(cid) = &opened.key {
                cid.verify_raw_bytes_with_policy(&opened.value, policy)
                    .map_err(|_| {
                        LocalStoreError::CorruptLocalData(
                            "opened object failed CID verification".into(),
                        )
                    })?;
            }
            if opened.value != expected.value {
                return Err(LocalStoreError::CorruptLocalData(
                    "record value mismatch".into(),
                ));
            }
        }
        protection.recheck()
    }
}

enum Session {
    Closed,
    Open(Box<dyn StoreProtection>),
    Unknown,
}

/// Unselected staging before a switch, obsolete generation afterwards.
enum Spare {
    KeyOnly(StoreIdentity),
    Sealed(Image),
}

pub(super) struct ProtectionState {
    provider: Arc<dyn StoreKeyProvider>,
    pub(super) policy: FormatPolicy,
    session: Session,
    selected: Option<Image>,
    spare: Option<Spare>,
    cut: Option<ProtectionCut>,
}

impl ProtectionState {
    fn close(&mut self) {
        if !matches!(self.session, Session::Unknown) {
            self.session = Session::Closed;
        }
    }

    fn failed(&mut self, error: &LocalStoreError) {
        if matches!(error, LocalStoreError::OutcomeUnknown) {
            self.session = Session::Unknown;
        } else {
            self.close();
        }
    }

    fn boundary(&mut self, point: ProtectionCut) -> Result<(), LocalStoreError> {
        if self.cut == Some(point) {
            self.cut = None;
            self.session = Session::Unknown;
            return Err(LocalStoreError::OutcomeUnknown);
        }
        Ok(())
    }

    fn with_session<T>(
        &mut self,
        operation: impl FnOnce(&dyn StoreProtection, &Image) -> Result<T, LocalStoreError>,
    ) -> Result<T, LocalStoreError> {
        let protection = match &self.session {
            Session::Open(protection) => protection,
            Session::Closed => return Err(ProtectionError::Locked.into()),
            Session::Unknown => return Err(LocalStoreError::OutcomeUnknown),
        };
        let image = self
            .selected
            .as_ref()
            .expect("open store has a selected image");
        let result = operation(protection.as_ref(), image);
        if let Err(error) = &result
            && !matches!(
                error,
                LocalStoreError::Protection(ProtectionError::LookupCollision)
            )
        {
            self.failed(error);
        }
        result
    }

    pub(super) fn verify(&mut self, durable: &StoreSnapshot) -> Result<(), LocalStoreError> {
        let policy = self.policy;
        self.with_session(|protection, image| image.verify(protection, durable, policy))
    }

    pub(super) fn check_lookup(
        &mut self,
        key: &RecordKey,
        live: &StoreSnapshot,
        durable: &StoreSnapshot,
    ) -> Result<(), LocalStoreError> {
        self.with_session(|protection, _| {
            let token = protection.lookup_token(key)?;
            for row in live.records().chain(durable.records()) {
                if row.key != *key && protection.lookup_token(&row.key)? == token {
                    return Err(ProtectionError::LookupCollision.into());
                }
            }
            protection.recheck()
        })
    }

    pub(super) fn flush(
        &mut self,
        live: &StoreSnapshot,
        durable: &mut StoreSnapshot,
    ) -> Result<(), LocalStoreError> {
        let policy = self.policy;
        let next = self.with_session(|protection, image| {
            let revision = image.id.revision.checked_add(1).ok_or_else(|| {
                LocalStoreError::CorruptLocalData("checkpoint revision exhausted".into())
            })?;
            let id = CheckpointId {
                revision,
                ..image.id
            };
            let next = Image::seal(protection, id, live)?;
            next.verify(protection, live, policy)?;
            Ok(next)
        })?;
        self.boundary(ProtectionCut::BeforeFlush)?;
        self.selected = Some(next);
        *durable = live.clone();
        self.boundary(ProtectionCut::AfterFlush)
    }

    fn install(&mut self, durable: &StoreSnapshot) -> Result<CheckpointId, LocalStoreError> {
        let previous = self.selected.as_ref().map(|image| image.id);
        self.boundary(ProtectionCut::BeforeCreate)?;
        let fresh = self
            .provider
            .provision(previous.map(|id| id.identity))
            .inspect_err(|error| self.failed(error))?;
        self.session = Session::Unknown;
        let identity = fresh.identity();
        if let Some(old) = previous
            && (identity.store != old.identity.store
                || identity.generation == old.identity.generation)
        {
            return Err(ProtectionError::CannotVerifyStore.into());
        }
        self.spare = Some(Spare::KeyOnly(identity));
        self.boundary(ProtectionCut::AfterCreate)?;
        let id = CheckpointId {
            identity,
            revision: previous.map_or(0, |id| id.revision),
        };
        let image = Image::seal(fresh.as_ref(), id, durable)?;
        drop(fresh);
        self.boundary(ProtectionCut::BeforeFlush)?;
        self.spare = Some(Spare::Sealed(image));
        self.boundary(ProtectionCut::AfterFlush)?;
        self.switch(durable)?;
        self.reopen_selected(durable)
    }

    fn switch(&mut self, durable: &StoreSnapshot) -> Result<(), LocalStoreError> {
        let Some(Spare::Sealed(candidate)) = &self.spare else {
            return Err(ProtectionError::IncompleteCreation.into());
        };
        let persisted = self.provider.unlock(candidate.id.identity)?;
        candidate.verify(persisted.as_ref(), durable, self.policy)?;
        self.boundary(ProtectionCut::BeforeSwitch)?;
        let Some(Spare::Sealed(new)) = self.spare.take() else {
            unreachable!("verified candidate")
        };
        self.spare = self.selected.replace(new).map(Spare::Sealed);
        self.boundary(ProtectionCut::AfterSwitch)
    }

    fn reopen_selected(
        &mut self,
        durable: &StoreSnapshot,
    ) -> Result<CheckpointId, LocalStoreError> {
        let image = self.selected.as_ref().expect("selected store generation");
        let id = image.id;
        let protection = self.provider.unlock(id.identity)?;
        image.verify(protection.as_ref(), durable, self.policy)?;
        if let Some(spare) = &self.spare {
            let obsolete = match spare {
                Spare::KeyOnly(identity) => *identity,
                Spare::Sealed(old) => old.id.identity,
            };
            self.boundary(ProtectionCut::BeforeRetire)?;
            self.provider.retire(obsolete)?;
            self.boundary(ProtectionCut::AfterRetire)?;
            self.spare = None;
        }
        protection.recheck()?;
        self.session = Session::Open(protection);
        Ok(id)
    }
}
