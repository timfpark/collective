//! Publication is an explicit transition, never a side effect of saving a
//! commit. The scoped advertiser receives only a durably installed signed head.

use std::collections::BTreeSet;

use collective_object::{
    CollectionId, DRAFT_ACCESS_ENVELOPE_ENTITY_TYPE, HeadHash, ObjectRef, SignedHead,
    compute_signed_head_hash, decode_access_envelope,
};
use collective_transport::{PeerId, TransportError};

use crate::commit::{LOCAL_COMMITS_NAMESPACE, decode_pending_local_commit_tip};
use crate::host::{MetadataMutation, map_local_decode_error};
use crate::{AccessGrantResolver, CommitHistoryWalk, Host};

use super::{CollectionState, CollectionStateError, CollectionVerifier, HeadRejection};

/// Evidence from a scoped publication adapter that `peer` confirmed a
/// durable flush of this exact head and target, not just receipt of a hint.
/// The canonical body hash binds the collection, position and target CID.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeadFlushConfirmation {
    pub peer: PeerId,
    pub head_hash: HeadHash,
}

/// Publication never implies that peers hold the entire edition DAG.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HeadDurability {
    /// The local flush succeeded. A subsequent delivery failure does not undo it.
    LocalOnly {
        advertisement_error: Option<TransportError>,
    },
    /// Distinct other hosts that confirmed the head and target.
    Confirmed { peers: BTreeSet<PeerId> },
}

impl Host {
    /// Publish an authorized, already signed successor. The caller first
    /// feeds scoped peer observations through `accept_policy_chain` and
    /// `accept_head`. Recheck the latest policy, predecessor hash, next
    /// sequence and pending tip under the write permit before consuming it.
    ///
    /// `tip_key` selects the exact pending record saved by `write_commit`;
    /// `None` is permitted only for a heartbeat over the existing target.
    /// `resolver` opens a wrapped commit; no capabilities cross the advertising
    /// boundary. A new epoch starts at its policy minimum over the last clean
    /// readable head, even if the prior publisher exhausted its sequence.
    ///
    /// `advertise` runs outside the permit, strictly after flush. Return only
    /// authenticated durable confirmations, or an empty list for advisory
    /// delivery. Never infer a durable copy from an announcement or local pin.
    pub async fn publish_head(
        &self,
        id: &CollectionId,
        head: &SignedHead,
        tip_key: Option<&[u8]>,
        verifier: &dyn CollectionVerifier,
        resolver: Option<&dyn AccessGrantResolver>,
        advertise: impl AsyncFnOnce(&SignedHead) -> Result<Vec<HeadFlushConfirmation>, TransportError>,
    ) -> Result<HeadDurability, CollectionStateError> {
        let head_hash = {
            let _permit = self.acquire_storage_write_permit().await?;
            let state = self.load_collection_locked(id, verifier).await?;
            let verified = self.check_head(&state, head, verifier)?;
            let previous = self.publication_predecessor(&state, head)?;
            let mut ops = Vec::new();
            if let Some(key) = tip_key {
                let raw = self
                    .store
                    .get_metadata(&LOCAL_COMMITS_NAMESPACE, key)
                    .await?
                    .ok_or(HeadRejection::PendingTipMismatch)?;
                let tip = decode_pending_local_commit_tip(&raw)?;
                if tip.target_cid() != head.target_cid() {
                    return Err(HeadRejection::PendingTipMismatch.into());
                }
                let walk = self
                    .local_head_target(head, resolver, previous.is_some())
                    .await?;
                if tip.commit_cid != walk.entries[0].cid || tip.envelope_cid != walk.envelope_cid {
                    return Err(HeadRejection::PendingTipMismatch.into());
                }
                if let Some(prev) = previous {
                    self.check_publication_ancestry(prev, &walk).await?;
                }
                ops.push(MetadataMutation::Delete {
                    namespace: LOCAL_COMMITS_NAMESPACE,
                    key: key.to_vec(),
                    audit_cid: tip.commit_cid,
                });
            } else {
                if previous.map(SignedHead::target_cid) != Some(head.target_cid()) {
                    return Err(HeadRejection::PendingTipMismatch.into());
                }
                self.local_head_target(head, resolver, false).await?;
            }

            ops.push(self.latest_head_mutation(head)?);
            ops.push(self.active_head_mutation(head)?);
            self.write_pin_metadata_and_flush_locked(
                &[],
                std::slice::from_ref(head.target_cid()),
                &ops,
            )
            .await?;
            verified.head_hash
        };

        let receipts = match advertise(head).await {
            Ok(receipts) => receipts,
            Err(err) => {
                return Ok(HeadDurability::LocalOnly {
                    advertisement_error: Some(err),
                });
            }
        };
        let peers: BTreeSet<_> = receipts
            .into_iter()
            .filter(|receipt| &receipt.peer != self.peer_id() && receipt.head_hash == head_hash)
            .map(|receipt| receipt.peer)
            .collect();
        if peers.is_empty() {
            Ok(HeadDurability::LocalOnly {
                advertisement_error: None,
            })
        } else {
            Ok(HeadDurability::Confirmed { peers })
        }
    }

    fn publication_predecessor<'a>(
        &self,
        state: &'a CollectionState,
        head: &SignedHead,
    ) -> Result<Option<&'a SignedHead>, CollectionStateError> {
        let same_epoch = state
            .latest_verified_head
            .as_ref()
            .filter(|prev| prev.policy_seq() == head.policy_seq());
        if same_epoch.is_some() && state.head_conflict.is_some() {
            return Err(HeadRejection::Conflict.into());
        }
        let previous = same_epoch.or(state.active_readable_head.as_ref());
        let next = match same_epoch {
            Some(prev) => prev.seq().checked_add(1),
            None => Some(state.policy_chain.active_policy().min_head_seq()),
        };
        let expected_hash = previous
            .map(|prev| {
                compute_signed_head_hash(
                    prev,
                    state.policy_chain.active_hash_algorithm(),
                    self.config.policy,
                )
            })
            .transpose()?;
        if Some(head.seq()) != next || head.prev_head_hash() != expected_hash.as_ref() {
            return Err(HeadRejection::NotNext.into());
        }
        Ok(previous)
    }

    async fn check_publication_ancestry(
        &self,
        previous: &SignedHead,
        walk: &CommitHistoryWalk,
    ) -> Result<(), CollectionStateError> {
        let target = previous.target_cid();
        if walk.contains_commit(target) {
            return Ok(());
        }
        // A wrapped predecessor names E, but the parent in a commit is C.
        // Verify E's public binding without requiring the retired reader key.
        let outer = self
            .local_collection_object(&ObjectRef::public(target.clone()), walk.telemetry)
            .await?;
        if outer.entity_bytes().first() != Some(&DRAFT_ACCESS_ENVELOPE_ENTITY_TYPE) {
            return Err(HeadRejection::NotDescendant.into());
        }
        let invalid = |err| map_local_decode_error(target, err, walk.telemetry);
        let envelope = decode_access_envelope(
            outer.entity_bytes(),
            &self.config.bounds,
            self.config.policy,
        )
        .map_err(invalid)?;
        envelope.validate_at_depth(1).map_err(invalid)?;
        outer
            .verify_required_links(envelope.required_links().iter())
            .map_err(invalid)?;
        let base = envelope.target_cid();
        if walk.entries.iter().any(|entry| {
            &entry.cid == base
                || entry
                    .commit
                    .parents()
                    .iter()
                    .any(|parent| parent.cid() == base)
        }) {
            Ok(())
        } else {
            Err(HeadRejection::NotDescendant.into())
        }
    }
}
