//! `collection.policies[id]` anchors the chain. Detached certificates are
//! addressed by policy CID so an operator can change branches without losing
//! the verification path for a prior readable edition or outstanding audit.

use std::borrow::Cow;

use collective_object::{
    Cid, CollectionError, CollectionId, PolicyAnchor, PolicyChainInput, PolicyChainStep,
    PolicyConflictClassification, PolicyEndorsement, PolicyRecord, SignedHead, VerifiedPolicyChain,
    classify_policy_conflict, decode_policy_endorsement, decode_uvarint, encode_policy_endorsement,
    encode_uvarint, verify_and_decode_envelope,
};

use crate::{Host, PublishError, host::MetadataMutation};

use super::{
    BOUNDS, CONFLICT_BOUNDS, CONFLICTS, CollectionState, CollectionStateError, CollectionVerifier,
    HeadRejection, POLICIES, corrupt, put,
};

pub(super) fn epoch_key(id: &CollectionId, epoch: u64) -> Vec<u8> {
    [id.as_canonical_bytes(), &epoch.to_be_bytes()].concat()
}

fn certificate_key(id: &CollectionId, cid: &Cid) -> Vec<u8> {
    [id.as_canonical_bytes(), cid.as_canonical_bytes()].concat()
}

pub(super) fn trust_key(id: &CollectionId) -> Vec<u8> {
    [id.as_canonical_bytes(), &[1]].concat()
}

pub(super) fn anchor_mutation(key: Vec<u8>, anchor: &PolicyAnchor) -> MetadataMutation {
    let mut bytes = Vec::new();
    encode_uvarint(anchor.accepted_policy_seq, &mut bytes);
    bytes.extend_from_slice(anchor.accepted_policy_cid.as_canonical_bytes());
    put(POLICIES, key, bytes, &anchor.accepted_policy_cid)
}

fn decode_anchor(bytes: &[u8]) -> Result<PolicyAnchor, CollectionStateError> {
    let (seq, rest) =
        decode_uvarint(bytes).map_err(|_| corrupt("invalid policy anchor sequence"))?;
    if seq >= BOUNDS.max_policy_chain_len as u64 {
        return Err(corrupt("policy anchor exceeds chain bound"));
    }
    let cid = Cid::from_canonical_bytes(rest).map_err(|_| corrupt("invalid policy anchor CID"))?;
    Ok(PolicyAnchor::new(seq, cid))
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

        match self.load_collection_locked(id, verifier).await {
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

                let mut rival = None;
                for (old, &step) in local.endorsements.iter().zip(input.successors) {
                    if old == step.endorsement {
                        continue;
                    }
                    let cid = step.endorsement.policy_cid();
                    if old.policy_cid() != cid {
                        if local
                            .trusted_policy
                            .as_ref()
                            .is_some_and(|pin| old.policy_seq() <= pin.accepted_policy_seq)
                        {
                            rejection = Some(CollectionStateError::UntrustedPolicy);
                            break;
                        }
                        rival = Some(step);
                        rejection = Some(CollectionStateError::GovernanceFrozen);
                        break;
                    }

                    let merged = self.classify_policies(
                        &local.policy_chain,
                        &[
                            PolicyChainStep {
                                endorsement: old,
                                ..step
                            },
                            step,
                        ],
                        verifier,
                    )?;
                    let PolicyConflictClassification::Equivalent { candidate } = merged else {
                        return Err(corrupt("conflicting policies for one policy CID"));
                    };
                    if candidate.endorsement != *old {
                        ops.push(self.certificate_mutation(&candidate.endorsement)?);
                    }
                }
                // A direct proof can freeze the next epoch before we have
                // accepted either branch. Keep merging evidence, not suffixes.
                if rival.is_none()
                    && local.governance_conflict.is_some()
                    && incoming
                        .entry_at(local.policy_chain.active_policy_seq())
                        .is_some_and(|entry| {
                            &entry.policy_cid == local.policy_chain.active_policy_cid()
                        })
                    && self
                        .store
                        .get_metadata(&CONFLICTS, &epoch_key(id, retained as u64))
                        .await?
                        .is_some()
                {
                    rival = input.successors.get(local.endorsements.len()).copied();
                }
                if let Some(step) = rival {
                    self.retain_rivals_locked(&local, &[step], verifier, &mut ops)
                        .await?;
                    let cid = step.endorsement.policy_cid();
                    objects.push((cid, step.raw_policy_bytes));
                    pins.push(cid.clone());
                } else if rejection.is_none()
                    && let Some(next) = incoming.entries().get(retained)
                {
                    rejection = local.check_publisher_recovery(&next.record).err();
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
                ops.push(self.certificate_mutation(cert)?);
            }
            let tip = incoming.active_policy_cid();
            ops.push(anchor_mutation(
                id.as_canonical_bytes().to_vec(),
                &incoming.as_anchor(),
            ));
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

    pub(super) fn certificate_mutation(
        &self,
        cert: &PolicyEndorsement,
    ) -> Result<MetadataMutation, CollectionError> {
        Ok(put(
            POLICIES,
            certificate_key(cert.collection_id(), cert.policy_cid()),
            encode_policy_endorsement(cert, &BOUNDS, self.config.policy)?,
            cert.policy_cid(),
        ))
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
        decode_anchor(&bytes)
    }

    pub(super) async fn load_policies_locked(
        &self,
        id: &CollectionId,
        verifier: &dyn CollectionVerifier,
    ) -> Result<CollectionState, CollectionStateError> {
        id.check_verifiable(self.config.policy)?;
        let anchor = self.policy_anchor_locked(id).await?;
        let (policy_chain, endorsements) = self.load_chain_locked(id, &anchor, verifier).await?;
        let trusted_policy = self
            .store
            .get_metadata(&POLICIES, &trust_key(id))
            .await?
            .as_deref()
            .map(decode_anchor)
            .transpose()?;
        if let Some(pin) = &trusted_policy
            && policy_chain
                .entry_at(pin.accepted_policy_seq)
                .map(|entry| &entry.policy_cid)
                != Some(&pin.accepted_policy_cid)
        {
            return Err(corrupt(
                "accepted chain does not contain the trusted policy",
            ));
        }
        Ok(CollectionState {
            policy_chain,
            endorsements,
            trusted_policy,
            governance_conflict: None,
            quarantined_governors: Default::default(),
            quarantined_publishers: Default::default(),
            latest_verified_head: None,
            active_readable_head: None,
            head_conflict: None,
            superseded: Vec::new(),
        })
    }

    pub(super) async fn historical_chain_locked<'a>(
        &self,
        state: &'a CollectionState,
        head: &SignedHead,
        verifier: &dyn CollectionVerifier,
    ) -> Result<Cow<'a, VerifiedPolicyChain>, CollectionStateError> {
        if state.on_accepted_branch(head) {
            return Ok(Cow::Borrowed(&state.policy_chain));
        }
        if state.trusted_policy.is_none() || head.policy_seq() >= BOUNDS.max_policy_chain_len as u64
        {
            return Err(corrupt("historical head outside the accepted chain"));
        }
        let anchor = PolicyAnchor::new(head.policy_seq(), head.policy_cid().clone());
        let (chain, _) = self
            .load_chain_locked(state.policy_chain.collection_id(), &anchor, verifier)
            .await?;
        Ok(Cow::Owned(chain))
    }

    async fn load_chain_locked(
        &self,
        id: &CollectionId,
        anchor: &PolicyAnchor,
        verifier: &dyn CollectionVerifier,
    ) -> Result<(VerifiedPolicyChain, Vec<PolicyEndorsement>), CollectionStateError> {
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
        let mut cid = anchor.accepted_policy_cid.clone();
        for epoch in (1..=anchor.accepted_policy_seq).rev() {
            let bytes = match self
                .store
                .get_metadata(&POLICIES, &certificate_key(id, &cid))
                .await?
            {
                Some(bytes) => bytes,
                // Earlier local stores keyed certificates by epoch alone.
                None => self
                    .store
                    .get_metadata(&POLICIES, &epoch_key(id, epoch))
                    .await?
                    .ok_or_else(|| corrupt("missing policy endorsement"))?,
            };
            let cert = decode_policy_endorsement(&bytes, &BOUNDS, self.config.policy)?;
            let raw = self.store.get_object(&cid).await?;
            let envelope =
                verify_and_decode_envelope(&cid, &raw, &self.config.bounds, self.config.policy)
                    .map_err(PublishError::Object)?;
            let [prev] = envelope.links() else {
                return Err(corrupt("invalid policy predecessor link"));
            };
            cid = prev.clone();
            records.push(raw);
            endorsements.push(cert);
        }
        records.reverse();
        endorsements.reverse();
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
            Some(anchor),
            verifier,
        )?;
        if chain.entries()[0].policy_cid != genesis_cid {
            return Err(corrupt(
                "genesis policy CID does not match its authenticated format",
            ));
        }

        Ok((chain, endorsements))
    }

    fn verify_chain(
        &self,
        id: &CollectionId,
        input: PolicyChainInput<'_>,
        anchor: Option<&PolicyAnchor>,
        verifier: &dyn CollectionVerifier,
    ) -> Result<VerifiedPolicyChain, CollectionError> {
        self.config.policy_record_format.verify_policy_chain(
            id,
            input,
            anchor,
            &self.config.bounds,
            &BOUNDS,
            self.config.policy,
            |key, body, sig| verifier.verify_governance(key, body, sig),
        )
    }

    pub(super) fn classify_policies(
        &self,
        chain: &VerifiedPolicyChain,
        steps: &[PolicyChainStep<'_>],
        verifier: &dyn CollectionVerifier,
    ) -> Result<PolicyConflictClassification, CollectionError> {
        classify_policy_conflict(
            steps[0].endorsement.policy_seq(),
            steps,
            chain,
            &self.config.bounds,
            &BOUNDS,
            &CONFLICT_BOUNDS,
            self.config.policy,
            |key, body, sig| verifier.verify_governance(key, body, sig),
        )
    }
}

impl CollectionState {
    pub(super) fn check_publisher_recovery(
        &self,
        next: &PolicyRecord,
    ) -> Result<(), CollectionStateError> {
        if !self.quarantined_publishers.is_empty()
            && (next.min_head_seq() != 1
                || next
                    .publisher_keys()
                    .iter()
                    .any(|key| self.quarantined_publishers.contains(key)))
        {
            return Err(HeadRejection::EpochFrozen.into());
        }
        Ok(())
    }

    pub(super) fn on_accepted_branch(&self, head: &SignedHead) -> bool {
        self.policy_chain
            .entry_at(head.policy_seq())
            .is_some_and(|entry| &entry.policy_cid == head.policy_cid())
    }
}
