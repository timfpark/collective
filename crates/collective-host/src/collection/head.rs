//! Keep the verified floor and the readable pointer in separate rows. Only
//! the second operation depends on the availability of any target bytes.

use std::sync::Arc;

use collective_object::{
    Cid, CollectionError, CollectionId, DecodedObject, HeadOrdering, HeadPosition, ObjectRef,
    SignedHead, VerifiedSignedHead, decode_signed_head, encode_signed_head, verify_signed_head,
};
use collective_storage::LocalStoreError;

use crate::host::{MetadataMutation, map_local_decode_error};
use crate::{
    AccessGrantResolver, CommitHistoryWalk, HistoryWalkOptions, Host, ReadError, ReadTelemetry,
};

use super::{
    BOUNDS, CollectionState, CollectionStateError, CollectionVerifier, ConflictAccess,
    ConflictAudit, HEADS, HeadRejection, corrupt, put,
};

fn active_key(id: &CollectionId) -> Vec<u8> {
    [id.as_canonical_bytes(), &[1]].concat()
}

impl Host {
    /// Authenticate a head against the current durable policy and immediately
    /// flush its rollback floor. Does not try to read or promote the target.
    /// Equal bodies merge signatures. A distinct body at the same position
    /// returns `Conflict` **after** retaining the candidates for resolution.
    pub async fn accept_head(
        &self,
        id: &CollectionId,
        head: &SignedHead,
        verifier: &dyn CollectionVerifier,
    ) -> Result<HeadOrdering, CollectionStateError> {
        let _permit = self.acquire_storage_write_permit().await?;
        let state = self.load_collection_locked(id, verifier).await?;
        let verified = match self.check_head(&state, head, verifier) {
            Err(err @ CollectionStateError::Head(HeadRejection::Rollback { .. })) => {
                self.retain_late_signatures_locked(&state, head, verifier)
                    .await?;
                return Err(err);
            }
            result => result?,
        };
        match verified.ordering {
            HeadOrdering::Advances => {
                let ops = self.advance_head_mutations(&state, head)?;
                self.write_pin_metadata_and_flush_locked(&[], &[], &ops)
                    .await?;
            }
            HeadOrdering::Equal => self.merge_head_locked(&state, head, verifier).await?,
        }
        Ok(verified.ordering)
    }

    /// Open the latest target from local storage, pin it and flush the
    /// readable pointer. Supply a resolver for an access-envelope target,
    /// or `None` for a public commit. Fetch missing objects through the
    /// collection's own peer scope before retrying. Never fall back to the
    /// host's unscoped peer list or promote a superseded head.
    ///
    /// If an audit yields warnings, keep the prior readable pointer and
    /// surface them. Use [`Self::promote_readable_head_with_audits`] to supply
    /// editor credentials and handle advisory warnings alongside a promotion.
    pub async fn promote_readable_head(
        &self,
        id: &CollectionId,
        verifier: &dyn CollectionVerifier,
        resolver: Option<&dyn AccessGrantResolver>,
    ) -> Result<SignedHead, CollectionStateError> {
        let access = ConflictAccess {
            grants: resolver,
            ..Default::default()
        };
        self.promote_with_review(id, verifier, access, false)
            .await
            .map(|(head, _)| head)
    }

    /// Promote a readable edition and return every outstanding audit for
    /// display. Warnings are advisory here; promotion never acknowledges them.
    pub async fn promote_readable_head_with_audits(
        &self,
        id: &CollectionId,
        verifier: &dyn CollectionVerifier,
        access: ConflictAccess<'_>,
    ) -> Result<(SignedHead, Vec<ConflictAudit>), CollectionStateError> {
        self.promote_with_review(id, verifier, access, true).await
    }

    async fn promote_with_review(
        &self,
        id: &CollectionId,
        verifier: &dyn CollectionVerifier,
        access: ConflictAccess<'_>,
        return_audits: bool,
    ) -> Result<(SignedHead, Vec<ConflictAudit>), CollectionStateError> {
        let _permit = self.acquire_storage_write_permit().await?;
        let state = self.load_collection_locked(id, verifier).await?;
        let head = state
            .latest_verified_head
            .as_ref()
            .ok_or(HeadRejection::NoVerifiedHead)?;
        self.check_head(&state, head, verifier)?;
        if state.head_conflict.is_some() {
            return Err(HeadRejection::Conflict.into());
        }
        if !state.quarantined_publishers.is_empty() {
            return Err(HeadRejection::EpochFrozen.into());
        }
        let mut audits = Vec::new();
        for conflict in &state.superseded {
            audits.push(self.audit_locked(conflict, access).await?);
        }
        if !return_audits {
            let warnings: Vec<_> = audits
                .iter()
                .flat_map(|audit| audit.warnings().iter().cloned())
                .collect();
            if !warnings.is_empty() {
                return Err(CollectionStateError::ResolutionWarnings(warnings));
            }
        }
        self.local_head_target(head, access.grants, false).await?;
        let op = self.active_head_mutation(head)?;
        self.write_pin_metadata_and_flush_locked(
            &[],
            std::slice::from_ref(head.target_cid()),
            &[op],
        )
        .await?;
        Ok((head.clone(), audits))
    }

    pub(super) fn check_head(
        &self,
        state: &CollectionState,
        head: &SignedHead,
        verifier: &dyn CollectionVerifier,
    ) -> Result<VerifiedSignedHead, CollectionStateError> {
        if state.governance_conflict.is_some() {
            return Err(CollectionStateError::GovernanceFrozen);
        }
        let verified = match verify_signed_head(
            head,
            &state.policy_chain,
            state.local_head_pos(),
            &BOUNDS,
            self.config.policy,
            |key, body, sig| verifier.verify_publisher(key, body, sig),
        ) {
            Err(CollectionError::HeadSeqBelowPolicyMin { min_head_seq, .. }) => {
                let floor = HeadPosition::new(head.policy_seq(), min_head_seq);
                return Err(HeadRejection::Rollback {
                    incoming: head.position(),
                    floor: state.local_head_pos().map_or(floor, |pos| pos.max(floor)),
                }
                .into());
            }
            result => result?,
        };
        if verified.ordering == HeadOrdering::Advances && !state.quarantined_publishers.is_empty() {
            return Err(HeadRejection::EpochFrozen.into());
        }
        Ok(verified)
    }

    pub(super) async fn load_heads_locked(
        &self,
        state: &mut CollectionState,
        verifier: &dyn CollectionVerifier,
    ) -> Result<(), CollectionStateError> {
        let id = state.policy_chain.collection_id();
        let latest = self
            .store
            .get_metadata(&HEADS, id.as_canonical_bytes())
            .await?;
        let active = self.store.get_metadata(&HEADS, &active_key(id)).await?;
        if let Some(bytes) = latest {
            let latest = decode_signed_head(&bytes, &BOUNDS, self.config.policy)?;
            self.classify_heads(&state.policy_chain, std::slice::from_ref(&latest), verifier)?;
            state.latest_verified_head = Some(latest);
        }
        if let Some(active) = active {
            let active = decode_signed_head(&active, &BOUNDS, self.config.policy)?;
            if state.latest_verified_head.as_ref() != Some(&active) {
                // A branch switch can discard the former rollback floor.
                // Its readable body remains verifiable, but never authoritative.
                let predates_pin = state
                    .trusted_policy
                    .as_ref()
                    .is_some_and(|pin| active.policy_seq() < pin.accepted_policy_seq);
                if state.on_accepted_branch(&active)
                    && state
                        .local_head_pos()
                        .map_or(!predates_pin, |pos| active.position() >= pos)
                {
                    return Err(corrupt("readable head conflicts with verified floor"));
                }
                let chain = self
                    .historical_chain_locked(state, &active, verifier)
                    .await?;
                self.classify_heads(&chain, std::slice::from_ref(&active), verifier)?;
            }
            state.active_readable_head = Some(active);
        }
        Ok(())
    }

    pub(super) fn latest_head_mutation(
        &self,
        head: &SignedHead,
    ) -> Result<MetadataMutation, CollectionError> {
        Ok(put(
            HEADS,
            head.collection_id().as_canonical_bytes().to_vec(),
            encode_signed_head(head, &BOUNDS, self.config.policy)?,
            head.target_cid(),
        ))
    }

    pub(super) fn active_head_mutation(
        &self,
        head: &SignedHead,
    ) -> Result<MetadataMutation, CollectionError> {
        Ok(put(
            HEADS,
            active_key(head.collection_id()),
            encode_signed_head(head, &BOUNDS, self.config.policy)?,
            head.target_cid(),
        ))
    }

    /// Local walks do not enter the cache write path or reacquire the permit.
    pub(super) async fn local_head_target(
        &self,
        head: &SignedHead,
        resolver: Option<&dyn AccessGrantResolver>,
        check_ancestry: bool,
    ) -> Result<CommitHistoryWalk, ReadError> {
        let mut options = HistoryWalkOptions::new();
        if !check_ancestry {
            options = options.with_max_depth(0);
        }
        let target = head.target_cid();
        let walk = match resolver {
            Some(resolver) => {
                self.walk_commit_history_via_envelope(target, resolver, &options)
                    .await?
            }
            None => {
                self.walk_commit_history(&ObjectRef::public(target.clone()), &options)
                    .await?
            }
        };
        self.local_collection_object(walk.entries[0].commit.data_root(), walk.telemetry)
            .await?;
        Ok(walk)
    }

    pub(super) async fn local_collection_object(
        &self,
        reference: &ObjectRef,
        telemetry: ReadTelemetry,
    ) -> Result<DecodedObject, ReadError> {
        let raw = self
            .local_collection_bytes(reference.cid(), telemetry)
            .await?;
        self.config
            .history_format
            .decode_data_root(reference, &raw, &self.config.bounds, self.config.policy)
            .map_err(|err| map_local_decode_error(reference.cid(), err, telemetry))
    }

    pub(super) async fn local_collection_bytes(
        &self,
        cid: &Cid,
        telemetry: ReadTelemetry,
    ) -> Result<Arc<[u8]>, ReadError> {
        self.store
            .get_object(cid)
            .await
            .map_err(|source| match source {
                LocalStoreError::UnavailableLocally => ReadError::UnavailableLocally {
                    cid: cid.clone(),
                    telemetry,
                },
                source => ReadError::LocalStore {
                    cid: cid.clone(),
                    source,
                    telemetry,
                },
            })
    }
}
