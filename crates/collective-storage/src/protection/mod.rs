//! Account-store protection below [`crate::LocalStore`] (ADRs 0025, 0026).
//!
//! The exclusive owner injects a capability, not key bytes. The adapter
//! supplies the *expected* context from the selected generation and location,
//! never from an untrusted row. These are local operations, not an edition
//! codec, a disk format or a way to decrypt application content.

pub mod scripted;

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use collective_object::Cid;
use zeroize::Zeroize;

use crate::{LocalStoreError, MetadataNamespace};

/// Public selectors. A header containing these is only a hint until verified.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct StoreIdentity {
    pub format_version: u32,
    pub store: [u8; 16],
    pub generation: [u8; 16],
}

/// Ordinary saves advance the revision, not the storage key generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CheckpointId {
    pub identity: StoreIdentity,
    pub revision: u64,
}

/// Recovery observes the durable decision, never a caller's choice of which
/// side to replay. An unverified or indeterminate outcome is an error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecoveryOutcome {
    /// Only a known new location with neither item nor staged store.
    NotCreated,
    Selected(CheckpointId),
}

/// Full opaque lookup name. Never substitute a CID, public hash or prefix.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct LookupToken(pub [u8; 32]);

impl fmt::Debug for LookupToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LookupToken(<redacted>)")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordPurpose {
    Object,
    Metadata,
    Pin,
    Control,
}

/// Logical name kept *inside* the sealed record, not in associated data.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum RecordKey {
    Object(Cid),
    Metadata(MetadataNamespace, Box<[u8]>),
    Pin(Cid),
    Control(Box<[u8]>),
}

impl RecordKey {
    #[must_use]
    pub const fn purpose(&self) -> RecordPurpose {
        match self {
            Self::Object(_) => RecordPurpose::Object,
            Self::Metadata(..) => RecordPurpose::Metadata,
            Self::Pin(_) => RecordPurpose::Pin,
            Self::Control(_) => RecordPurpose::Control,
        }
    }
}

/// Exact logical bytes. The adapter checks the opened name against the
/// requested one and verifies object values against their bare CID.
#[derive(Clone, PartialEq, Eq)]
pub struct StoreRecord {
    pub key: RecordKey,
    pub value: Arc<[u8]>,
}

/// A temporary opened value. Wipe the allocation when this is its last
/// owner, including on early returns. Never modify shared store contents.
#[derive(Clone, PartialEq, Eq)]
pub struct TemporaryValue(pub Arc<[u8]>);

impl TemporaryValue {
    /// Transfer ownership of the bytes to a reader, not a scratch buffer.
    pub fn into_bytes(self) -> Arc<[u8]> {
        self.0.clone()
    }
}

impl Drop for TemporaryValue {
    fn drop(&mut self) {
        if let Some(bytes) = Arc::get_mut(&mut self.0) {
            bytes.zeroize();
        }
    }
}

/// Associated data for one record, including the revision that sealed it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecordContext {
    pub checkpoint: CheckpointId,
    pub purpose: RecordPurpose,
    pub token: LookupToken,
}

/// One inventory (or inventory page), in token order. Reject duplicate
/// tokens before insertion. Enumerate logical names in canonical order only
/// after authentication, never in this order.
pub type SealedInventory = BTreeMap<LookupToken, Arc<[u8]>>;

/// Authority for exactly one account-store generation. All operations must
/// reject revoked access. Keep generation keys, derived keys and nonce
/// generation inside the provider. Dropping the capability releases access.
pub trait StoreProtection: Send + Sync {
    /// Fixed for this capability's lifetime, including across normal saves.
    fn identity(&self) -> StoreIdentity;

    /// Recheck ownership and provider access before each operation and
    /// during long work. After loss, stop and require a fresh unlock.
    fn recheck(&self) -> Result<(), LocalStoreError>;

    /// Blind the unambiguously framed purpose, namespace and canonical
    /// logical key. A token match alone never authorizes an overwrite.
    fn lookup_token(&self, key: &RecordKey) -> Result<LookupToken, LocalStoreError>;

    /// Seal both name and value, binding every context field. Use fresh
    /// randomness even on retry; fail closed on entropy failure.
    fn seal(
        &self,
        context: RecordContext,
        record: &StoreRecord,
    ) -> Result<Arc<[u8]>, LocalStoreError>;

    /// Release nothing until authentication succeeds. A bad record tag is
    /// [`LocalStoreError::CorruptLocalData`], not a lookup miss.
    fn open(&self, expected: RecordContext, sealed: &[u8]) -> Result<StoreRecord, LocalStoreError>;

    /// Authenticate the header and every token-to-exact-sealed-bytes binding.
    fn seal_checkpoint(
        &self,
        id: CheckpointId,
        inventory: &SealedInventory,
    ) -> Result<Arc<[u8]>, LocalStoreError>;

    /// Authenticate the expected identity and revision before relying on
    /// any row, absence, retention claim or recovery decision. Reject omitted,
    /// additional, stale or substituted rows, including on an empty lookup.
    fn verify_checkpoint(
        &self,
        expected: CheckpointId,
        inventory: &SealedInventory,
        proof: &[u8],
    ) -> Result<(), LocalStoreError>;
}

/// Owner-only generation lifecycle. Hold the same account lock across
/// generation changes. Neither an unlock failure nor a read implies creation.
pub trait StoreKeyProvider: Send + Sync {
    /// Confirm that a known new location has no matching provider item.
    /// An inaccessible provider or orphaned item is not an empty store.
    fn verify_uninitialized(&self) -> Result<(), LocalStoreError>;

    /// Explicitly provision a fresh item, never replacing an existing one.
    /// `None` is confirmed first use and must recheck for an existing item;
    /// `Some` rotates the named store.
    fn provision(
        &self,
        previous: Option<StoreIdentity>,
    ) -> Result<Box<dyn StoreProtection>, LocalStoreError>;

    /// Only for a confirmed restore to a new, empty account under lock.
    /// Create an independent store and generation alongside unrelated items.
    /// Never replace a collision or relax ordinary first-use checks.
    fn provision_restore(&self) -> Result<Box<dyn StoreProtection>, LocalStoreError> {
        Err(crate::ProtectionError::Unsupported.into())
    }

    /// Reacquire the exact persisted item, never a cached or alternate key.
    fn unlock(&self, identity: StoreIdentity) -> Result<Box<dyn StoreProtection>, LocalStoreError>;

    /// Remove an obsolete item only after verifying the selected generation.
    /// Repeating confirmed cleanup after a crash must be safe.
    fn retire(&self, obsolete: StoreIdentity) -> Result<(), LocalStoreError>;
}
