//! `collection.policies[id]` anchors the chain. Keys suffixed by the epoch
//! hold the genesis CID at zero and canonical detached certificates thereafter.
//! The immutable objects themselves remain in the ordinary CID store.

use collective_object::{
    Cid, CollectionError, CollectionId, PolicyAnchor, PolicyChainInput, PolicyChainStep,
    PolicyConflictClassification, VerifiedPolicyChain, classify_policy_conflict,
    decode_policy_endorsement, decode_uvarint, encode_policy_endorsement, encode_uvarint,
    verify_policy_chain,
};
use collective_storage::MetadataNamespace;

use crate::Host;

use super::{
    BOUNDS, CONFLICT_BOUNDS, CollectionState, CollectionStateError, CollectionVerifier, corrupt,
    put,
};

const POLICIES: MetadataNamespace = MetadataNamespace::COLLECTION_POLICIES;
const FORKS: MetadataNamespace = MetadataNamespace::COLLECTION_EQUIVOCATIONS;

fn epoch_key(id: &CollectionId, epoch: u64) -> Vec<u8> {
    [id.as_canonical_bytes(), &epoch.to_be_bytes()].concat()
}

impl Host {
    /// Verify the complete incoming chain before comparing any branch or
    /// committing any signature. Even a verified shorter prefix can contribute
    /// new signatures, but never replace the accepted anchor.
    pub async fn accept_policy_chain(
        &self,
        id: &CollectionId,
        input: PolicyChainInput<'_>,
        verifier: &dyn CollectionVerifier,
    ) -> Result<PolicyAnchor, CollectionStateError> {
        let incoming = self.verify_chain(id, input, None, verifier)?;
        let _permit = self.acquire_storage_write_permit().await?;
        let mut ops = Vec::new();
        let mut objects = Vec::new();
        let mut pins = Vec::new();
        let mut rejection = None;
        let mut retained = 0;

        match self.load_policies_locked(id, verifier).await {
            Ok(local) => {
                retained = local.policy_chain.entries().len();
                if local.governance_conflict.is_some() {
                    rejection = Some(CollectionStateError::GovernanceFrozen);
                } else if incoming.active_policy_seq() < local.policy_chain.active_policy_seq() {
                    rejection = Some(
                        CollectionError::PolicyRollback {
                            incoming_policy_seq: incoming.active_policy_seq(),
                            accepted_policy_seq: local.policy_chain.active_policy_seq(),
                        }
                        .into(),
                    );
                }

                for (old, &step) in local.endorsements.iter().zip(input.successors) {
                    if old == step.endorsement {
                        continue;
                    }
                    let cid = step.endorsement.policy_cid();
                    if old.policy_cid() != cid {
                        // The first divergence has a shared, authenticated parent.
                        // Persist the competing step, never the rival suffix.
                        if local.governance_conflict.is_none() {
                            objects.push((cid, step.raw_policy_bytes));
                            pins.push(cid.clone());
                            ops.push(put(
                                FORKS,
                                id.as_canonical_bytes().to_vec(),
                                encode_policy_endorsement(
                                    step.endorsement,
                                    &BOUNDS,
                                    self.config.policy,
                                )?,
                                cid,
                            ));
                        }
                        rejection = Some(CollectionStateError::GovernanceFrozen);
                        break;
                    }

                    let merged = self.classify_policies(
                        &local.policy_chain,
                        PolicyChainStep {
                            endorsement: old,
                            ..step
                        },
                        step,
                        verifier,
                    )?;
                    let PolicyConflictClassification::Equivalent { candidate } = merged else {
                        return Err(corrupt("conflicting policies for one policy CID"));
                    };
                    if candidate.endorsement != *old {
                        ops.push(put(
                            POLICIES,
                            epoch_key(id, old.policy_seq()),
                            encode_policy_endorsement(
                                &candidate.endorsement,
                                &BOUNDS,
                                self.config.policy,
                            )?,
                            cid,
                        ));
                    }
                }
            }
            Err(CollectionStateError::UnknownCollection) => {
                if self
                    .store
                    .get_metadata(&POLICIES, &epoch_key(id, 0))
                    .await?
                    .is_some()
                {
                    return Err(corrupt("missing policy anchor for an existing chain"));
                }
            }
            Err(err) => return Err(err),
        }

        if rejection.is_none() && incoming.entries().len() > retained {
            if retained == 0 {
                let genesis = &incoming.entries()[0].policy_cid;
                objects.push((genesis, input.genesis_raw_bytes));
                ops.push(put(
                    POLICIES,
                    epoch_key(id, 0),
                    genesis.as_canonical_bytes().to_vec(),
                    genesis,
                ));
            }
            for step in input.successors.iter().skip(retained.saturating_sub(1)) {
                let cert = step.endorsement;
                objects.push((cert.policy_cid(), step.raw_policy_bytes));
                ops.push(put(
                    POLICIES,
                    epoch_key(id, cert.policy_seq()),
                    encode_policy_endorsement(cert, &BOUNDS, self.config.policy)?,
                    cert.policy_cid(),
                ));
            }
            let tip = incoming.active_policy_cid();
            let mut anchor = Vec::new();
            encode_uvarint(incoming.active_policy_seq(), &mut anchor);
            anchor.extend_from_slice(tip.as_canonical_bytes());
            ops.push(put(POLICIES, id.as_canonical_bytes().to_vec(), anchor, tip));
            pins.push(tip.clone());
        }

        if !ops.is_empty() {
            self.write_verified_and_flush_locked(objects.iter().copied(), &pins, &ops, &[])
                .await?;
        }
        if let Some(err) = rejection {
            return Err(err);
        }
        Ok(incoming.as_anchor())
    }

    pub(super) async fn policy_anchor_locked(
        &self,
        id: &CollectionId,
    ) -> Result<PolicyAnchor, CollectionStateError> {
        let bytes = self
            .store
            .get_metadata(&POLICIES, id.as_canonical_bytes())
            .await?
            .ok_or(CollectionStateError::UnknownCollection)?;
        let (seq, rest) =
            decode_uvarint(&bytes).map_err(|_| corrupt("invalid policy anchor sequence"))?;
        if seq >= BOUNDS.max_policy_chain_len as u64 {
            return Err(corrupt("policy anchor exceeds chain bound"));
        }
        let cid =
            Cid::from_canonical_bytes(rest).map_err(|_| corrupt("invalid policy anchor CID"))?;
        Ok(PolicyAnchor::new(seq, cid))
    }

    pub(super) async fn load_policies_locked(
        &self,
        id: &CollectionId,
        verifier: &dyn CollectionVerifier,
    ) -> Result<CollectionState, CollectionStateError> {
        id.check_verifiable(self.config.policy)?;
        let anchor = self.policy_anchor_locked(id).await?;
        let genesis = self
            .store
            .get_metadata(&POLICIES, &epoch_key(id, 0))
            .await?
            .ok_or_else(|| corrupt("missing genesis policy CID"))?;
        let genesis_cid = Cid::from_canonical_bytes(&genesis)
            .map_err(|_| corrupt("invalid genesis policy CID"))?;
        let genesis_raw = self.store.get_object(&genesis_cid).await?;
        let mut endorsements = Vec::new();
        let mut records = Vec::new();
        for epoch in 1..=anchor.accepted_policy_seq {
            let bytes = self
                .store
                .get_metadata(&POLICIES, &epoch_key(id, epoch))
                .await?
                .ok_or_else(|| corrupt("missing policy endorsement"))?;
            let cert = decode_policy_endorsement(&bytes, &BOUNDS, self.config.policy)?;
            records.push(self.store.get_object(cert.policy_cid()).await?);
            endorsements.push(cert);
        }
        let steps: Vec<_> = records
            .iter()
            .zip(&endorsements)
            .map(|(raw, endorsement)| PolicyChainStep {
                raw_policy_bytes: raw,
                endorsement,
            })
            .collect();
        let chain = self.verify_chain(
            id,
            PolicyChainInput::new(&genesis_raw, &steps),
            Some(&anchor),
            verifier,
        )?;
        if chain.entries()[0].policy_cid != genesis_cid {
            return Err(corrupt(
                "genesis policy CID does not match its authenticated format",
            ));
        }

        let governance_conflict = if let Some(bytes) = self
            .store
            .get_metadata(&FORKS, id.as_canonical_bytes())
            .await?
        {
            let rival = decode_policy_endorsement(&bytes, &BOUNDS, self.config.policy)?;
            let accepted = steps
                .iter()
                .find(|step| step.endorsement.policy_seq() == rival.policy_seq())
                .ok_or_else(|| corrupt("governance conflict outside the accepted chain"))?;
            if rival.policy_cid() == accepted.endorsement.policy_cid() {
                return Err(corrupt("governance conflict lacks a distinct policy"));
            }
            let raw = self.store.get_object(rival.policy_cid()).await?;
            Some(self.classify_policies(
                &chain,
                *accepted,
                PolicyChainStep {
                    raw_policy_bytes: &raw,
                    endorsement: &rival,
                },
                verifier,
            )?)
        } else {
            None
        };
        Ok(CollectionState {
            policy_chain: chain,
            endorsements,
            governance_conflict,
            latest_verified_head: None,
            active_readable_head: None,
            head_conflict: None,
        })
    }

    fn verify_chain(
        &self,
        id: &CollectionId,
        input: PolicyChainInput<'_>,
        anchor: Option<&PolicyAnchor>,
        verifier: &dyn CollectionVerifier,
    ) -> Result<VerifiedPolicyChain, CollectionError> {
        verify_policy_chain(
            id,
            input,
            anchor,
            &self.config.bounds,
            &BOUNDS,
            self.config.policy,
            |key, body, sig| verifier.verify_governance(key, body, sig),
        )
    }

    fn classify_policies(
        &self,
        chain: &VerifiedPolicyChain,
        accepted: PolicyChainStep<'_>,
        incoming: PolicyChainStep<'_>,
        verifier: &dyn CollectionVerifier,
    ) -> Result<PolicyConflictClassification, CollectionError> {
        classify_policy_conflict(
            accepted.endorsement.policy_seq(),
            &[accepted, incoming],
            chain,
            &self.config.bounds,
            &BOUNDS,
            &CONFLICT_BOUNDS,
            self.config.policy,
            |key, body, sig| verifier.verify_governance(key, body, sig),
        )
    }
}
