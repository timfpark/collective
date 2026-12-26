//! Position-scoped publisher evidence and atomic supersession.

use collective_object::{
    Cid, CollectionError, CollectionId, EquivocationProof, HeadConflictClassification,
    HeadPosition, SignedHead, VerifiedPolicyChain, classify_head_conflict, decode_signed_head,
    encode_signed_head, encode_signed_head_body, verify_equivocation_proof,
};

use crate::{Host, host::MetadataMutation};

use super::super::{
    BOUNDS, CONFLICT_BOUNDS, CONFLICTS, CollectionState, CollectionStateError, CollectionVerifier,
    HEADS, HeadRejection, corrupt, put,
};
use super::{SupersededConflict, decode_records, encode_records};

fn position_key(id: &CollectionId, position: HeadPosition) -> Vec<u8> {
    [
        id.as_canonical_bytes(),
        &position.policy_seq.to_be_bytes(),
        &position.seq.to_be_bytes(),
    ]
    .concat()
}

// An operator can select the other governance branch at this same epoch.
pub(in crate::collection) fn conflict_key(head: &SignedHead) -> Vec<u8> {
    let mut key = position_key(head.collection_id(), head.position());
    key.extend_from_slice(head.policy_cid().as_canonical_bytes());
    key
}

impl Host {
    /// Verify and retain a proof even if its position has already been
    /// superseded. This never changes the rollback floor or selects a winner.
    pub async fn accept_equivocation_proof(
        &self,
        id: &CollectionId,
        proof: &EquivocationProof,
        verifier: &dyn CollectionVerifier,
    ) -> Result<(), CollectionStateError> {
        let _permit = self.acquire_storage_write_permit().await?;
        let state = self.load_collection_locked(id, verifier).await?;
        verify_equivocation_proof(
            proof,
            &state.policy_chain,
            &BOUNDS,
            &CONFLICT_BOUNDS,
            self.config.policy,
            |key, body, sig| verifier.verify_publisher(key, body, sig),
        )?;
        self.merge_observations_locked(
            &state,
            &[proof.head_a().clone(), proof.head_b().clone()],
            verifier,
        )
        .await?;
        Ok(())
    }

    pub(in crate::collection) fn advance_head_mutations(
        &self,
        state: &CollectionState,
        head: &SignedHead,
    ) -> Result<Vec<MetadataMutation>, CollectionError> {
        let mut ops = vec![self.latest_head_mutation(head)?];
        if let Some(HeadConflictClassification::Concurrent { candidates, .. }) =
            &state.head_conflict
        {
            ops.push(put(
                HEADS,
                conflict_key(&candidates[0].head),
                encode_signed_head(head, &BOUNDS, self.config.policy)?,
                head.target_cid(),
            ));
        }
        Ok(ops)
    }

    pub(in crate::collection) async fn merge_head_locked(
        &self,
        state: &CollectionState,
        incoming: &SignedHead,
        verifier: &dyn CollectionVerifier,
    ) -> Result<(), CollectionStateError> {
        if self
            .merge_observations_locked(state, std::slice::from_ref(incoming), verifier)
            .await?
        {
            return Err(HeadRejection::Conflict.into());
        }
        Ok(())
    }

    pub(in crate::collection) async fn retain_late_signatures_locked(
        &self,
        state: &CollectionState,
        head: &SignedHead,
        verifier: &dyn CollectionVerifier,
    ) -> Result<(), CollectionStateError> {
        // Rollback rejection is not permission to discard evidence about a
        // retained body. Never add a new candidate to an already closed set.
        if state.on_accepted_branch(head)
            && state.superseded.iter().any(|record| {
                record.candidates.iter().any(|c| {
                    c.head.position() == head.position()
                        && encode_signed_head_body(&c.head) == encode_signed_head_body(head)
                })
            })
        {
            self.merge_observations_locked(state, std::slice::from_ref(head), verifier)
                .await?;
        }
        Ok(())
    }

    async fn merge_observations_locked(
        &self,
        state: &CollectionState,
        incoming: &[SignedHead],
        verifier: &dyn CollectionVerifier,
    ) -> Result<bool, CollectionStateError> {
        let first = &incoming[0];
        let current = state.latest_verified_head.as_ref().filter(|head| {
            head.position() == first.position() && head.policy_cid() == first.policy_cid()
        });
        let mut ops = Vec::new();
        let (key, mut heads) = self
            .retained_heads_locked(first.collection_id(), first.position(), first.policy_cid())
            .await?;
        if heads.is_empty()
            && let Some(head) = current
        {
            heads.push(head.clone());
        }
        heads.extend_from_slice(incoming);
        let merged = self.classify_heads(&state.policy_chain, &heads, verifier)?;
        if let Some(current) = current {
            let body = encode_signed_head_body(current);
            let retained = merged
                .candidates()
                .iter()
                .find(|c| encode_signed_head_body(&c.head) == body)
                .ok_or_else(|| corrupt("missing current head after signer merge"))?;
            if retained.head != *current {
                ops.push(self.latest_head_mutation(&retained.head)?);
                if state.active_readable_head.as_ref() == Some(current) {
                    ops.push(self.active_head_mutation(&retained.head)?);
                }
            }
        }
        let conflict = !matches!(merged, HeadConflictClassification::Equivalent { .. });
        if conflict {
            // A directly supplied proof can introduce two additional bodies.
            if merged.candidates().len() > CONFLICT_BOUNDS.max_head_candidates + 2 {
                return Err(HeadRejection::EpochFrozen.into());
            }
            let bytes = encode_records(
                merged
                    .candidates()
                    .iter()
                    .map(|c| encode_signed_head(&c.head, &BOUNDS, self.config.policy)),
            )?;
            ops.push(put(CONFLICTS, key, bytes, first.target_cid()));
        }
        if !ops.is_empty() {
            self.write_pin_metadata_and_flush_locked(&[], &[], &ops)
                .await?;
        }
        Ok(conflict)
    }

    /// Direct proofs may precede or outlive the local head at this position.
    pub(in crate::collection) async fn retained_heads_locked(
        &self,
        id: &CollectionId,
        position: HeadPosition,
        policy_cid: &Cid,
    ) -> Result<(Vec<u8>, Vec<SignedHead>), CollectionStateError> {
        let legacy = position_key(id, position);
        let key = [legacy.as_slice(), policy_cid.as_canonical_bytes()].concat();
        if let Some(bytes) = self.store.get_metadata(&CONFLICTS, &key).await? {
            return Ok((key, self.decode_candidates(&bytes)?));
        }
        if let Some(bytes) = self.store.get_metadata(&CONFLICTS, &legacy).await? {
            let old = self.decode_candidates(&bytes)?;
            if old[0].policy_cid() == policy_cid {
                return Ok((legacy, old));
            }
        }
        Ok((key, Vec::new()))
    }

    fn decode_candidates(&self, bytes: &[u8]) -> Result<Vec<SignedHead>, CollectionStateError> {
        let heads = decode_records(bytes, CONFLICT_BOUNDS.max_head_candidates + 2, |record| {
            decode_signed_head(record, &BOUNDS, self.config.policy)
        })?;
        if heads.len() < 2 {
            return Err(corrupt("insufficient head conflict candidates"));
        }
        Ok(heads)
    }

    pub(super) async fn restore_head_evidence_locked(
        &self,
        state: &mut CollectionState,
        key: &[u8],
        bytes: &[u8],
        verifier: &dyn CollectionVerifier,
    ) -> Result<(), CollectionStateError> {
        let heads = self.decode_candidates(bytes)?;
        let first = &heads[0];
        let canonical_key = conflict_key(first);
        let legacy = key == position_key(first.collection_id(), first.position());
        if !legacy && key != canonical_key {
            return Err(corrupt("head conflict at wrong position"));
        }
        let chain = self.historical_chain_locked(state, first, verifier).await?;
        let conflict = self.classify_heads(&chain, &heads, verifier)?;
        if conflict.candidates().len() != heads.len() {
            return Err(corrupt("duplicate stored head candidates"));
        }
        let equivocated = matches!(conflict, HeadConflictClassification::Equivocation { .. });
        if let HeadConflictClassification::Equivocation { offending_keys, .. } = &conflict
            && first.policy_cid() == state.policy_chain.active_policy_cid()
        {
            state
                .quarantined_publishers
                .extend(offending_keys.iter().cloned());
        }
        if let Some(latest) = &state.latest_verified_head
            && latest.position() == first.position()
            && latest.policy_cid() == first.policy_cid()
        {
            if !heads.contains(latest) || state.head_conflict.is_some() {
                return Err(corrupt("invalid candidate set for verified head"));
            }
            state.head_conflict = Some(conflict);
            return Ok(());
        }
        let successor = self.store.get_metadata(&HEADS, &canonical_key).await?;
        let known_successor = successor.is_some();
        let superseded_by = match successor {
            Some(bytes) => decode_signed_head(&bytes, &BOUNDS, self.config.policy)?,
            None if equivocated || !state.on_accepted_branch(first) => return Ok(()),
            // Older stores retained the candidates but not the first successor.
            None if legacy => state
                .latest_verified_head
                .clone()
                .ok_or_else(|| corrupt("conflict without verified head"))?,
            None => return Err(corrupt("missing supersession record")),
        };
        if superseded_by.position() <= first.position() {
            return Err(corrupt("invalid superseding head position"));
        }
        let chain = self
            .historical_chain_locked(state, &superseded_by, verifier)
            .await?;
        self.classify_heads(&chain, std::slice::from_ref(&superseded_by), verifier)?;
        state.superseded.push(SupersededConflict {
            candidates: conflict.candidates().to_vec(),
            superseded_by,
            known_successor,
            key: key.to_vec(),
            equivocated,
        });
        Ok(())
    }

    pub(in crate::collection) fn classify_heads(
        &self,
        chain: &VerifiedPolicyChain,
        heads: &[SignedHead],
        verifier: &dyn CollectionVerifier,
    ) -> Result<HeadConflictClassification, CollectionError> {
        classify_head_conflict(
            heads,
            chain,
            &BOUNDS,
            &CONFLICT_BOUNDS,
            self.config.policy,
            |key, body, sig| verifier.verify_publisher(key, body, sig),
        )
    }
}
