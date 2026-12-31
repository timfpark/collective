//! Governance forks are hard stops, including for higher authorized suffixes.

use collective_object::{
    Cid, CollectionId, GovernanceForkConflict, PolicyAnchor, PolicyChainStep,
    PolicyConflictClassification, PolicyEndorsement, PolicyEquivocationProof,
    decode_policy_endorsement, encode_policy_endorsement, verify_governance_fork_conflict,
    verify_policy_equivocation_proof,
};

use crate::{Host, host::MetadataMutation};

use super::super::{
    BOUNDS, CONFLICT_BOUNDS, CONFLICTS, CollectionState, CollectionStateError, CollectionVerifier,
    HEADS, corrupt, delete,
    policy::{anchor_mutation, epoch_key, trust_key},
    put,
};
use super::{decode_records, encode_records};

impl Host {
    /// Accept independently supplied governance evidence without selecting
    /// either branch. The local chain need only contain the shared parent.
    pub async fn accept_policy_equivocation_proof(
        &self,
        id: &CollectionId,
        proof: &PolicyEquivocationProof,
        raw_a: &[u8],
        raw_b: &[u8],
        verifier: &dyn CollectionVerifier,
    ) -> Result<(), CollectionStateError> {
        let _permit = self.acquire_storage_write_permit().await?;
        let state = self.load_collection_locked(id, verifier).await?;
        verify_policy_equivocation_proof(
            proof,
            raw_a,
            raw_b,
            &state.policy_chain,
            &self.config.bounds,
            &BOUNDS,
            &CONFLICT_BOUNDS,
            self.config.policy,
            |key, body, sig| verifier.verify_governance(key, body, sig),
        )?;
        let steps = [
            PolicyChainStep {
                raw_policy_bytes: raw_a,
                endorsement: proof.endorsement_a(),
            },
            PolicyChainStep {
                raw_policy_bytes: raw_b,
                endorsement: proof.endorsement_b(),
            },
        ];
        self.record_fork_locked(&state, &steps, verifier).await
    }

    /// Verify all records in endorsement order, even if the accepted tip is
    /// already beyond the fork. Invalid or noncanonical records cannot freeze it.
    pub async fn accept_governance_fork_conflict(
        &self,
        id: &CollectionId,
        fork: &GovernanceForkConflict,
        records: &[&[u8]],
        verifier: &dyn CollectionVerifier,
    ) -> Result<(), CollectionStateError> {
        let _permit = self.acquire_storage_write_permit().await?;
        let state = self.load_collection_locked(id, verifier).await?;
        verify_governance_fork_conflict(
            fork,
            records,
            &state.policy_chain,
            &self.config.bounds,
            &BOUNDS,
            &CONFLICT_BOUNDS,
            self.config.policy,
            |key, body, sig| verifier.verify_governance(key, body, sig),
        )?;
        let steps: Vec<_> = records
            .iter()
            .zip(fork.endorsements())
            .map(|(raw, endorsement)| PolicyChainStep {
                raw_policy_bytes: raw,
                endorsement,
            })
            .collect();
        self.record_fork_locked(&state, &steps, verifier).await
    }

    async fn record_fork_locked(
        &self,
        state: &CollectionState,
        steps: &[PolicyChainStep<'_>],
        verifier: &dyn CollectionVerifier,
    ) -> Result<(), CollectionStateError> {
        let mut ops = Vec::new();
        self.retain_rivals_locked(state, steps, verifier, &mut ops)
            .await?;
        let objects = steps
            .iter()
            .map(|s| (s.endorsement.policy_cid(), s.raw_policy_bytes));
        let pins: Vec<_> = objects.clone().map(|(cid, _)| cid.clone()).collect();
        self.write_verified_and_flush_locked(objects, &pins, &ops, &[])
            .await?;
        Ok(())
    }

    /// Pin a steward-confirmed candidate at the earliest unresolved divergence.
    /// Only a local operator may make this out-of-band trust decision. It binds
    /// the entire prefix permanently; neither replay nor a longer rival suffix
    /// can change the choice or trigger the same freeze again.
    ///
    /// Choosing the other branch drops the rejected suffix from the rollback
    /// floor, **not** the offline readable edition or its verification path.
    pub async fn trust_policy(
        &self,
        id: &CollectionId,
        policy_cid: &Cid,
        verifier: &dyn CollectionVerifier,
    ) -> Result<PolicyAnchor, CollectionStateError> {
        let _permit = self.acquire_storage_write_permit().await?;
        let state = self.load_collection_locked(id, verifier).await?;
        let fork = state
            .governance_conflict
            .as_ref()
            .ok_or(CollectionStateError::NoConflict)?;
        let chosen = fork
            .candidates()
            .iter()
            .find(|c| &c.policy_cid == policy_cid)
            .ok_or(CollectionStateError::UntrustedPolicy)?;
        let epoch = chosen.record.policy_seq();
        let pin = PolicyAnchor::new(epoch, policy_cid.clone());
        let mut ops = vec![anchor_mutation(trust_key(id), &pin)];
        let mut through = epoch;
        if state
            .policy_chain
            .entry_at(epoch)
            .is_none_or(|p| &p.policy_cid != policy_cid)
        {
            // A directly verified fork may involve two as-yet unaccepted
            // successors of the current anchor.
            through = state.policy_chain.active_policy_seq() + 1;
            if epoch == through {
                state.check_publisher_recovery(&chosen.record)?;
            }
            ops.push(self.certificate_mutation(&chosen.endorsement)?);
            ops.push(anchor_mutation(id.as_canonical_bytes().to_vec(), &pin));
            if state
                .local_head_pos()
                .is_some_and(|pos| pos.policy_seq >= epoch)
            {
                // The policy floor alone applies until this branch has a
                // verified head. Never reopen an old readable conflict.
                ops.push(delete(HEADS, id.as_canonical_bytes().to_vec(), policy_cid));
            }
        }
        for seq in epoch..=through {
            ops.push(delete(CONFLICTS, epoch_key(id, seq), policy_cid));
        }
        if let Some(cert) = self.legacy_rival_locked(id).await?
            && (epoch..=through).contains(&cert.policy_seq())
        {
            ops.push(delete(
                CONFLICTS,
                id.as_canonical_bytes().to_vec(),
                policy_cid,
            ));
        }
        self.write_pin_metadata_and_flush_locked(&[], std::slice::from_ref(policy_cid), &ops)
            .await?;
        Ok(pin)
    }

    async fn legacy_rival_locked(
        &self,
        id: &CollectionId,
    ) -> Result<Option<PolicyEndorsement>, CollectionStateError> {
        self.store
            .get_metadata(&CONFLICTS, id.as_canonical_bytes())
            .await?
            .as_deref()
            .map(|bytes| decode_policy_endorsement(bytes, &BOUNDS, self.config.policy))
            .transpose()
            .map_err(Into::into)
    }

    fn decode_rivals(&self, bytes: &[u8]) -> Result<Vec<PolicyEndorsement>, CollectionStateError> {
        decode_records(bytes, CONFLICT_BOUNDS.max_policy_candidates * 2, |record| {
            decode_policy_endorsement(record, &BOUNDS, self.config.policy)
        })
    }

    pub(in crate::collection) async fn retain_rivals_locked(
        &self,
        state: &CollectionState,
        incoming: &[PolicyChainStep<'_>],
        verifier: &dyn CollectionVerifier,
        ops: &mut Vec<MetadataMutation>,
    ) -> Result<(), CollectionStateError> {
        let id = state.policy_chain.collection_id();
        let epoch = incoming[0].endorsement.policy_seq();
        if epoch >= BOUNDS.max_policy_chain_len as u64
            || state
                .trusted_policy
                .as_ref()
                .is_some_and(|pin| epoch <= pin.accepted_policy_seq)
        {
            return Err(CollectionStateError::UntrustedPolicy);
        }
        let key = epoch_key(id, epoch);
        let mut rivals = Vec::new();
        if let Some(bytes) = self.store.get_metadata(&CONFLICTS, &key).await? {
            rivals = self.decode_rivals(&bytes)?;
        } else if let Some(cert) = self.legacy_rival_locked(id).await?
            && cert.policy_seq() == epoch
        {
            ops.push(delete(
                CONFLICTS,
                id.as_canonical_bytes().to_vec(),
                cert.policy_cid(),
            ));
            rivals.push(cert);
        }
        let fork = self
            .classify_fork_locked(state, epoch, &rivals, incoming, verifier)
            .await?;
        // At most one full disjoint set plus one directly supplied fork
        // that establishes overlap with it.
        if fork.candidates().len() > CONFLICT_BOUNDS.max_policy_candidates * 2 {
            return Err(CollectionStateError::GovernanceFrozen);
        }
        let accepted = state
            .endorsements
            .iter()
            .find(|cert| cert.policy_seq() == epoch);
        if let Some(old) = accepted
            && let Some(merged) = fork
                .candidates()
                .iter()
                .find(|c| &c.policy_cid == old.policy_cid())
            && merged.endorsement != *old
        {
            ops.push(self.certificate_mutation(&merged.endorsement)?);
        }
        let records = fork
            .candidates()
            .iter()
            .filter(|c| Some(&c.policy_cid) != accepted.map(PolicyEndorsement::policy_cid))
            .map(|c| encode_policy_endorsement(&c.endorsement, &BOUNDS, self.config.policy));
        ops.push(put(
            CONFLICTS,
            key,
            encode_records(records)?,
            incoming[0].endorsement.policy_cid(),
        ));
        Ok(())
    }

    /// Recheck only the requested epoch, never enumerate unrelated evidence
    /// on behalf of a peer.
    pub(in crate::collection) async fn load_fork_at_locked(
        &self,
        state: &mut CollectionState,
        epoch: u64,
        verifier: &dyn CollectionVerifier,
    ) -> Result<(), CollectionStateError> {
        let id = state.policy_chain.collection_id();
        if let Some(bytes) = self
            .store
            .get_metadata(&CONFLICTS, &epoch_key(id, epoch))
            .await?
        {
            self.restore_fork_locked(state, &epoch.to_be_bytes(), &bytes, verifier)
                .await?;
        } else if let Some(bytes) = self
            .store
            .get_metadata(&CONFLICTS, id.as_canonical_bytes())
            .await?
        {
            self.restore_fork_locked(state, &[], &bytes, verifier)
                .await?;
        }
        Ok(())
    }

    pub(super) async fn restore_fork_locked(
        &self,
        state: &mut CollectionState,
        suffix: &[u8],
        bytes: &[u8],
        verifier: &dyn CollectionVerifier,
    ) -> Result<(), CollectionStateError> {
        let rivals = if suffix.is_empty() {
            vec![decode_policy_endorsement(
                bytes,
                &BOUNDS,
                self.config.policy,
            )?]
        } else {
            self.decode_rivals(bytes)?
        };
        let epoch = rivals
            .first()
            .ok_or_else(|| corrupt("empty governance conflict"))?
            .policy_seq();
        if !suffix.is_empty() && suffix != epoch.to_be_bytes() {
            return Err(corrupt("governance conflict at wrong epoch"));
        }
        let fork = self
            .classify_fork_locked(state, epoch, &rivals, &[], verifier)
            .await?;
        let accepted = state.policy_chain.entry_at(epoch).is_some();
        if fork.candidates().len() < 2
            || fork.candidates().len() != rivals.len() + usize::from(accepted)
        {
            return Err(corrupt("duplicate governance conflict candidate"));
        }
        if let PolicyConflictClassification::Equivocation { offending_keys, .. } = &fork {
            state
                .quarantined_governors
                .extend(offending_keys.iter().cloned());
        }
        if state
            .governance_conflict
            .as_ref()
            .is_none_or(|old| old.candidates()[0].record.policy_seq() > epoch)
        {
            state.governance_conflict = Some(fork);
        }
        Ok(())
    }

    async fn classify_fork_locked(
        &self,
        state: &CollectionState,
        epoch: u64,
        rivals: &[PolicyEndorsement],
        incoming: &[PolicyChainStep<'_>],
        verifier: &dyn CollectionVerifier,
    ) -> Result<PolicyConflictClassification, CollectionStateError> {
        let accepted = state
            .endorsements
            .iter()
            .find(|cert| cert.policy_seq() == epoch);
        let certs = accepted.into_iter().chain(rivals);
        let mut records = Vec::new();
        for cert in certs.clone() {
            records.push(self.store.get_object(cert.policy_cid()).await?);
        }
        let steps: Vec<_> = records
            .iter()
            .zip(certs)
            .map(|(raw, endorsement)| PolicyChainStep {
                raw_policy_bytes: raw,
                endorsement,
            })
            .chain(incoming.iter().copied())
            .collect();
        Ok(self.classify_policies(&state.policy_chain, &steps, verifier)?)
    }
}
