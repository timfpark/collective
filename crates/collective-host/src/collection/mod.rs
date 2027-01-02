//! ADR 0013 living collections. The store, not a caller's snapshot, is
//! authoritative. Each decision reads the current state under the same write
//! permit as its flush. No collection is added to unscoped root discovery.

mod audit;
mod conflict;
mod error;
mod head;
mod policy;
mod publish;
pub mod wire;

use std::collections::BTreeSet;

use collective_object::{
    Cid, CollectionBounds, CollectionId, ConflictBounds, GovernancePublicKey,
    HeadConflictClassification, HeadFreshness, HeadPosition, PolicyAnchor,
    PolicyConflictClassification, PolicyEndorsement, PublisherPublicKey, SignedHead,
    VerifiedPolicyChain,
};
use collective_storage::{LocalStoreError, MetadataNamespace};

use crate::host::{Host, MetadataMutation};

pub use audit::{ConflictAudit, ResolutionWarning};
pub use conflict::{
    ConflictAccess, HeadResolution, ReaderRoster, ResolutionOptions, RosterResolver,
    SupersededConflict,
};
pub use error::{CollectionStateError, HeadRejection};
pub use publish::{HeadDurability, HeadFlushConfirmation};

const BOUNDS: CollectionBounds = CollectionBounds::DRAFT_DEFAULT;
const CONFLICT_BOUNDS: ConflictBounds = ConflictBounds::DRAFT_DEFAULT;
const HEADS: MetadataNamespace = MetadataNamespace::COLLECTION_HEADS;
const CONFLICTS: MetadataNamespace = MetadataNamespace::COLLECTION_EQUIVOCATIONS;
const POLICIES: MetadataNamespace = MetadataNamespace::COLLECTION_POLICIES;

/// Role-separated signature checks over the canonical transcripts supplied
/// by `collective-object`. Implementations must be deterministic and clock-free.
pub trait CollectionVerifier: Send + Sync {
    fn verify_governance(
        &self,
        key: &GovernancePublicKey,
        transcript: &[u8],
        signature: &[u8],
    ) -> bool;
    fn verify_publisher(
        &self,
        key: &PublisherPublicKey,
        transcript: &[u8],
        signature: &[u8],
    ) -> bool;
}

/// A reverified local snapshot. Policy advancement does not erase heads from
/// earlier epochs; the last readable edition can outlive a key rotation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CollectionState {
    /// `as_anchor()` identifies the accepted policy by both sequence and CID.
    pub policy_chain: VerifiedPolicyChain,
    /// Merged certificates in chain order, starting at epoch 1.
    pub endorsements: Vec<PolicyEndorsement>,
    pub latest_verified_head: Option<SignedHead>,
    pub active_readable_head: Option<SignedHead>,
    /// The operator-confirmed branch prefix, not a replaceable peer hint.
    pub trusted_policy: Option<PolicyAnchor>,
    /// A verified divergence stops all automatic advancement.
    pub governance_conflict: Option<PolicyConflictClassification>,
    pub quarantined_governors: BTreeSet<GovernancePublicKey>,
    /// Offenders in the active policy epoch, including late proofs.
    pub quarantined_publishers: BTreeSet<PublisherPublicKey>,
    /// Unresolved candidates at the current position, never a replacement
    /// for the last readable head. Only equivocation freezes the epoch.
    pub head_conflict: Option<HeadConflictClassification>,
    /// All pending reader audits, not just the most recent supersession.
    pub superseded: Vec<SupersededConflict>,
}

impl CollectionState {
    /// The rollback floor is the position of the persisted signed body, not
    /// that of the last target this reader could open.
    #[must_use]
    pub fn local_head_pos(&self) -> Option<HeadPosition> {
        self.latest_verified_head.as_ref().map(SignedHead::position)
    }
}

impl Host {
    /// Reload and reverify the chain, certificates and both heads without
    /// fetching any targets or contacting peers.
    pub async fn collection_state(
        &self,
        id: &CollectionId,
        verifier: &dyn CollectionVerifier,
    ) -> Result<CollectionState, CollectionStateError> {
        let _permit = self.acquire_storage_write_permit().await?;
        self.load_collection_locked(id, verifier).await
    }

    async fn load_collection_locked(
        &self,
        id: &CollectionId,
        verifier: &dyn CollectionVerifier,
    ) -> Result<CollectionState, CollectionStateError> {
        let mut state = self.load_policies_locked(id, verifier).await?;
        self.load_heads_locked(&mut state, verifier).await?;
        self.load_conflicts_locked(&mut state, verifier).await?;
        Ok(state)
    }

    /// Evaluate a display-only deadline separately from signature checks.
    /// `None` means a deadline exists but the injected clock has no Unix
    /// epoch. Never interpret monotonic uptime as a Unix timestamp.
    #[must_use]
    pub fn head_freshness(&self, head: &SignedHead) -> Option<HeadFreshness> {
        if head.valid_until().is_none() {
            return Some(HeadFreshness::Unbounded);
        }
        let now = self.clock().display_wall_time()?.unix_secs();
        Some(head.evaluate_freshness(u64::try_from(now).unwrap_or(u64::MAX)))
    }

    /// Explicitly assign or replace a device-local label for a known
    /// collection. Never call this implicitly on an untrusted link hint.
    pub async fn set_collection_petname(
        &self,
        name: &str,
        id: &CollectionId,
    ) -> Result<(), CollectionStateError> {
        check_petname(name)?;
        id.check_verifiable(self.config.policy)?;
        let _permit = self.acquire_storage_write_permit().await?;
        let anchor = self.policy_anchor_locked(id).await?;
        let op = put(
            MetadataNamespace::COLLECTION_PETNAMES,
            name.as_bytes().to_vec(),
            id.as_canonical_bytes().to_vec(),
            &anchor.accepted_policy_cid,
        );
        self.write_pin_metadata_and_flush_locked(&[], &[], &[op])
            .await?;
        Ok(())
    }

    /// Resolve a local label without consulting peers or accepting name hints.
    pub async fn resolve_collection_petname(
        &self,
        name: &str,
    ) -> Result<Option<CollectionId>, CollectionStateError> {
        check_petname(name)?;
        let _permit = self.acquire_storage_write_permit().await?;
        let Some(bytes) = self
            .store
            .get_metadata(&MetadataNamespace::COLLECTION_PETNAMES, name.as_bytes())
            .await?
        else {
            return Ok(None);
        };
        let id = CollectionId::from_canonical_bytes(&bytes)
            .map_err(|_| corrupt("invalid local collection petname binding"))?;
        id.check_verifiable(self.config.policy)?;
        Ok(Some(id))
    }
}

fn check_petname(name: &str) -> Result<(), CollectionStateError> {
    if name.trim().is_empty() || name.chars().any(char::is_control) {
        return Err(CollectionStateError::InvalidPetname);
    }
    Ok(())
}

fn put(namespace: MetadataNamespace, key: Vec<u8>, value: Vec<u8>, cid: &Cid) -> MetadataMutation {
    MetadataMutation::Put {
        namespace,
        key,
        value: value.into(),
        audit_cid: cid.clone(),
    }
}

fn delete(namespace: MetadataNamespace, key: Vec<u8>, cid: &Cid) -> MetadataMutation {
    MetadataMutation::Delete {
        namespace,
        key,
        audit_cid: cid.clone(),
    }
}

fn corrupt(detail: &str) -> CollectionStateError {
    LocalStoreError::CorruptLocalData(detail.to_owned()).into()
}
