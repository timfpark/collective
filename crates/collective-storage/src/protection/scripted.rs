//! Deterministic test doubles only. A seal is an opaque ticket into an
//! in-memory table, **not encryption**. The table remembers the exact input
//! and context so the double can reject substitution without a toy cipher.
//! No ticket, fixture key or checkpoint can be used on disk.

use std::collections::{BTreeMap, VecDeque, btree_map::Entry};
use std::sync::{Arc, Mutex, MutexGuard};

use collective_runtime::{ChaCha20Rng, DeterministicRngExt};

use super::{
    CheckpointId, LookupToken, RecordContext, RecordKey, SealedInventory, StoreIdentity,
    StoreKeyProvider, StoreProtection, StoreRecord,
};
use crate::{LocalStoreError, ProtectionError};

/// Fixed scenario stream for identifiers, test key labels and fresh tickets.
pub struct ScriptedEntropy {
    stream: ChaCha20Rng,
    fail_after: Option<usize>,
}

impl ScriptedEntropy {
    #[must_use]
    pub fn new(scenario_seed: u64) -> Self {
        Self {
            stream: ChaCha20Rng::from_seed_u64(scenario_seed),
            fail_after: None,
        }
    }

    fn draw<const N: usize>(&mut self) -> Result<[u8; N], LocalStoreError> {
        if let Some(remaining) = self.fail_after {
            self.fail_after = remaining.checked_sub(1);
            if remaining == 0 {
                return Err(ProtectionError::EntropyUnavailable.into());
            }
        }
        Ok(self.stream.fill_array())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyAccess {
    Unlocked,
    Locked,
    Denied,
    Unavailable,
    Missing,
    Wrong,
    Busy,
}

impl KeyAccess {
    fn check(self) -> Result<(), LocalStoreError> {
        match self {
            Self::Unlocked => Ok(()),
            Self::Locked => Err(ProtectionError::Locked.into()),
            Self::Denied => Err(ProtectionError::Denied.into()),
            Self::Unavailable => Err(ProtectionError::Unavailable.into()),
            Self::Missing => Err(ProtectionError::MissingKey.into()),
            Self::Wrong => Err(ProtectionError::CannotVerifyStore.into()),
            Self::Busy => Err(LocalStoreError::Busy),
        }
    }
}

enum Ticket {
    Record(RecordContext, StoreRecord),
    Checkpoint(CheckpointId, SealedInventory),
}

struct TestKey {
    label: u64,
    tickets: BTreeMap<[u8; 24], Ticket>,
}

struct ProviderState {
    entropy: ScriptedEntropy,
    items: BTreeMap<StoreIdentity, TestKey>,
    access: KeyAccess,
    epoch: u64,
    rechecks: VecDeque<KeyAccess>,
    collision: Option<(RecordKey, RecordKey)>,
    reject_record: bool,
    reject_checkpoint: bool,
}

impl ProviderState {
    fn set_access(&mut self, access: KeyAccess) {
        if access != self.access {
            self.epoch += 1;
            self.access = access;
        }
    }

    fn token(&self, identity: StoreIdentity, key: &RecordKey) -> LookupToken {
        let key = match &self.collision {
            Some((alias, original)) if key == alias => original,
            _ => key,
        };
        let label = self.items[&identity].label;
        let mut stream = match key {
            RecordKey::Object(cid) => {
                ChaCha20Rng::for_host_subsystem(label, cid.as_canonical_bytes(), "object")
            }
            RecordKey::Pin(cid) => {
                ChaCha20Rng::for_host_subsystem(label, cid.as_canonical_bytes(), "pin")
            }
            RecordKey::Metadata(ns, key) => {
                ChaCha20Rng::for_host_subsystem(label, key, &format!("metadata:{ns}"))
            }
            RecordKey::Control(key) => ChaCha20Rng::for_host_subsystem(label, key, "control"),
        };
        LookupToken(stream.fill_array())
    }

    fn issue(
        &mut self,
        identity: StoreIdentity,
        ticket: Ticket,
    ) -> Result<Arc<[u8]>, LocalStoreError> {
        let handle = self.entropy.draw()?;
        let item = self
            .items
            .get_mut(&identity)
            .ok_or(ProtectionError::MissingKey)?;
        let Entry::Vacant(slot) = item.tickets.entry(handle) else {
            return Err(ProtectionError::EntropyUnavailable.into());
        };
        slot.insert(ticket);
        Ok(Arc::from(handle))
    }
}

/// One simulated account. Clones share provider state, including revocation
/// of already-issued capabilities. A scenario seed is not a key input.
#[derive(Clone)]
pub struct ScriptedKeyProvider(Arc<Mutex<ProviderState>>);

impl ScriptedKeyProvider {
    #[must_use]
    pub fn new(entropy: ScriptedEntropy) -> Self {
        Self(Arc::new(Mutex::new(ProviderState {
            entropy,
            items: BTreeMap::new(),
            access: KeyAccess::Unlocked,
            epoch: 0,
            rechecks: VecDeque::new(),
            collision: None,
            reject_record: false,
            reject_checkpoint: false,
        })))
    }

    fn state(&self) -> MutexGuard<'_, ProviderState> {
        self.0.lock().expect("scripted key provider lock poisoned")
    }

    /// Change access immediately. Restoring service never revives an old lease.
    pub fn set_access(&self, access: KeyAccess) {
        self.state().set_access(access);
    }

    /// Consume one state per explicit `recheck`, retaining the last state.
    pub fn script_rechecks(&self, steps: impl IntoIterator<Item = KeyAccess>) {
        self.state().rechecks.extend(steps);
    }

    /// Fail one entropy request after this many successful draws.
    pub fn fail_entropy_after(&self, draws: usize) {
        self.state().entropy.fail_after = Some(draws);
    }

    pub fn reject_next_record(&self) {
        self.state().reject_record = true;
    }

    pub fn reject_next_checkpoint(&self) {
        self.state().reject_checkpoint = true;
    }

    /// Force two distinct names to address the same row.
    pub fn collide(&self, alias: RecordKey, original: RecordKey) {
        self.state().collision = Some((alias, original));
    }

    fn capability(&self, identity: StoreIdentity, epoch: u64) -> Box<dyn StoreProtection> {
        Box::new(ScriptedProtection {
            provider: self.clone(),
            identity,
            epoch,
        })
    }
}

impl StoreKeyProvider for ScriptedKeyProvider {
    fn verify_uninitialized(&self) -> Result<(), LocalStoreError> {
        let state = self.state();
        state.access.check()?;
        if !state.items.is_empty() {
            return Err(ProtectionError::IncompleteCreation.into());
        }
        Ok(())
    }

    fn provision(
        &self,
        previous: Option<StoreIdentity>,
    ) -> Result<Box<dyn StoreProtection>, LocalStoreError> {
        let mut state = self.state();
        state.access.check()?;
        let store = match previous {
            Some(old) if state.items.contains_key(&old) => old.store,
            Some(_) => return Err(ProtectionError::MissingKey.into()),
            None if !state.items.is_empty() => return Err(LocalStoreError::Busy),
            None => state.entropy.draw()?,
        };
        let identity = StoreIdentity {
            format_version: 1,
            store,
            generation: state.entropy.draw()?,
        };
        let label = u64::from_le_bytes(state.entropy.draw()?);
        let Entry::Vacant(slot) = state.items.entry(identity) else {
            return Err(ProtectionError::EntropyUnavailable.into());
        };
        slot.insert(TestKey {
            label,
            tickets: BTreeMap::new(),
        });
        Ok(self.capability(identity, state.epoch))
    }

    fn unlock(&self, identity: StoreIdentity) -> Result<Box<dyn StoreProtection>, LocalStoreError> {
        let state = self.state();
        state.access.check()?;
        if !state.items.contains_key(&identity) {
            return Err(ProtectionError::MissingKey.into());
        }
        Ok(self.capability(identity, state.epoch))
    }

    fn retire(&self, obsolete: StoreIdentity) -> Result<(), LocalStoreError> {
        let mut state = self.state();
        state.access.check()?;
        state.items.remove(&obsolete);
        Ok(())
    }
}

struct ScriptedProtection {
    provider: ScriptedKeyProvider,
    identity: StoreIdentity,
    epoch: u64,
}

impl ScriptedProtection {
    fn checked(&self) -> Result<MutexGuard<'_, ProviderState>, LocalStoreError> {
        let state = self.provider.state();
        state.access.check()?;
        if self.epoch != state.epoch {
            return Err(ProtectionError::Locked.into());
        }
        if !state.items.contains_key(&self.identity) {
            return Err(ProtectionError::MissingKey.into());
        }
        Ok(state)
    }
}

impl StoreProtection for ScriptedProtection {
    fn identity(&self) -> StoreIdentity {
        self.identity
    }

    fn recheck(&self) -> Result<(), LocalStoreError> {
        {
            let mut state = self.provider.state();
            if let Some(access) = state.rechecks.pop_front() {
                state.set_access(access);
            }
        }
        self.checked().map(drop)
    }

    fn lookup_token(&self, key: &RecordKey) -> Result<LookupToken, LocalStoreError> {
        Ok(self.checked()?.token(self.identity, key))
    }

    fn seal(
        &self,
        context: RecordContext,
        record: &StoreRecord,
    ) -> Result<Arc<[u8]>, LocalStoreError> {
        let mut state = self.checked()?;
        if context.checkpoint.identity != self.identity
            || context.purpose != record.key.purpose()
            || context.token != state.token(self.identity, &record.key)
        {
            return Err(ProtectionError::CannotVerifyStore.into());
        }
        state.issue(self.identity, Ticket::Record(context, record.clone()))
    }

    fn open(&self, expected: RecordContext, sealed: &[u8]) -> Result<StoreRecord, LocalStoreError> {
        let mut state = self.checked()?;
        if !std::mem::take(&mut state.reject_record)
            && let Some(Ticket::Record(context, record)) =
                state.items[&self.identity].tickets.get(sealed)
            && expected == *context
        {
            return Ok(record.clone());
        }
        Err(LocalStoreError::CorruptLocalData(
            "record authentication failed".into(),
        ))
    }

    fn seal_checkpoint(
        &self,
        id: CheckpointId,
        inventory: &SealedInventory,
    ) -> Result<Arc<[u8]>, LocalStoreError> {
        let mut state = self.checked()?;
        if id.identity != self.identity {
            return Err(ProtectionError::CannotVerifyStore.into());
        }
        state.issue(self.identity, Ticket::Checkpoint(id, inventory.clone()))
    }

    fn verify_checkpoint(
        &self,
        expected: CheckpointId,
        inventory: &SealedInventory,
        proof: &[u8],
    ) -> Result<(), LocalStoreError> {
        let mut state = self.checked()?;
        if !std::mem::take(&mut state.reject_checkpoint)
            && let Some(Ticket::Checkpoint(id, committed)) =
                state.items[&self.identity].tickets.get(proof)
            && expected == *id
        {
            if inventory != committed {
                return Err(LocalStoreError::CorruptLocalData(
                    "checkpoint inventory mismatch".into(),
                ));
            }
            return Ok(());
        }
        Err(ProtectionError::CannotVerifyStore.into())
    }
}
