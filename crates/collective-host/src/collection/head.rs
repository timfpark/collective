//! Keep the verified floor and the readable pointer in separate rows. Only
//! the second operation depends on the availability of any target bytes.

use collective_object::{
    CollectionError, CollectionId, DecodedObject, HeadConflictClassification, HeadOrdering,
    HeadPosition, ObjectRef, SignedHead, VerifiedSignedHead, classify_head_conflict,
    decode_object_for_ref, decode_signed_head, decode_uvarint, encode_signed_head,
    encode_signed_head_body, encode_uvarint, verify_signed_head,
};
use collective_storage::{LocalStoreError, MetadataNamespace};

use crate::host::{MetadataMutation, map_local_decode_error};
use crate::{
    AccessGrantResolver, CommitHistoryWalk, HistoryWalkOptions, Host, ReadError, ReadTelemetry,
};

use super::{
    BOUNDS, CONFLICT_BOUNDS, CollectionState, CollectionStateError, CollectionVerifier,
    HeadRejection, corrupt, put,
};

const HEADS: MetadataNamespace = MetadataNamespace::COLLECTION_HEADS;
const CONFLICTS: MetadataNamespace = MetadataNamespace::COLLECTION_EQUIVOCATIONS;

fn active_key(id: &CollectionId) -> Vec<u8> {
    [id.as_canonical_bytes(), &[1]].concat()
}

fn conflict_key(head: &SignedHead) -> Vec<u8> {
    [
        head.collection_id().as_canonical_bytes(),
        &head.policy_seq().to_be_bytes(),
        &head.seq().to_be_bytes(),
    ]
    .concat()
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
        let verified = self.check_head(&state, head, verifier)?;
        match verified.ordering {
            HeadOrdering::Advances => {
                let op = self.latest_head_mutation(head)?;
                self.write_pin_metadata_and_flush_locked(&[], &[], &[op])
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
    pub async fn promote_readable_head(
        &self,
        id: &CollectionId,
        verifier: &dyn CollectionVerifier,
        resolver: Option<&dyn AccessGrantResolver>,
    ) -> Result<SignedHead, CollectionStateError> {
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
        self.local_head_target(head, resolver, false).await?;
        let op = self.active_head_mutation(head)?;
        self.write_pin_metadata_and_flush_locked(
            &[],
            std::slice::from_ref(head.target_cid()),
            &[op],
        )
        .await?;
        Ok(head.clone())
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
        if verified.ordering == HeadOrdering::Advances
            && matches!(
                state.head_conflict,
                Some(HeadConflictClassification::Equivocation { .. })
            )
            && state
                .local_head_pos()
                .is_some_and(|pos| pos.policy_seq == head.policy_seq())
        {
            return Err(HeadRejection::EpochFrozen.into());
        }
        Ok(verified)
    }

    async fn merge_head_locked(
        &self,
        state: &CollectionState,
        incoming: &SignedHead,
        verifier: &dyn CollectionVerifier,
    ) -> Result<(), CollectionStateError> {
        let current = state
            .latest_verified_head
            .as_ref()
            .ok_or(HeadRejection::NoVerifiedHead)?;
        let mut heads = match &state.head_conflict {
            Some(conflict) => conflict
                .candidates()
                .iter()
                .map(|c| c.head.clone())
                .collect(),
            None => vec![current.clone()],
        };
        heads.push(incoming.clone());
        let merged = self.classify_heads(state, &heads, verifier)?;
        let body = encode_signed_head_body(current);
        let retained = merged
            .candidates()
            .iter()
            .find(|candidate| encode_signed_head_body(&candidate.head) == body)
            .ok_or_else(|| corrupt("missing current head after signer merge"))?;
        let mut ops = Vec::new();
        if retained.head != *current {
            ops.push(self.latest_head_mutation(&retained.head)?);
            if state.active_readable_head.as_ref() == Some(current) {
                ops.push(self.active_head_mutation(&retained.head)?);
            }
        }
        let conflict = !matches!(merged, HeadConflictClassification::Equivalent { .. });
        if conflict && state.head_conflict.as_ref() != Some(&merged) {
            // Keep every body, not only the pair selected for a wire proof.
            // A final overlapping candidate can exceed the disjoint bound by one.
            if merged.candidates().len() > CONFLICT_BOUNDS.max_head_candidates + 1 {
                return Err(HeadRejection::EpochFrozen.into());
            }
            let mut bytes = Vec::new();
            for candidate in merged.candidates() {
                let record = encode_signed_head(&candidate.head, &BOUNDS, self.config.policy)?;
                encode_uvarint(record.len() as u64, &mut bytes);
                bytes.extend_from_slice(&record);
            }
            ops.push(put(
                CONFLICTS,
                conflict_key(current),
                bytes,
                current.target_cid(),
            ));
        }
        if !ops.is_empty() {
            self.write_pin_metadata_and_flush_locked(&[], &[], &ops)
                .await?;
        }
        if conflict {
            return Err(HeadRejection::Conflict.into());
        }
        Ok(())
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
        let Some(latest) = latest else {
            if active.is_some() {
                return Err(corrupt("readable head without a verified floor"));
            }
            return Ok(());
        };
        let latest = decode_signed_head(&latest, &BOUNDS, self.config.policy)?;
        // Historical heads remain verifiable under their own policy entries.
        // Never apply today's rollback floor to yesterday's readable body.
        if let Some(bytes) = self
            .store
            .get_metadata(&CONFLICTS, &conflict_key(&latest))
            .await?
        {
            let mut rest = bytes.as_ref();
            let mut heads = Vec::new();
            while !rest.is_empty() {
                if heads.len() > CONFLICT_BOUNDS.max_head_candidates {
                    return Err(corrupt("too many retained head candidates"));
                }
                let (len, tail) =
                    decode_uvarint(rest).map_err(|_| corrupt("invalid head candidate length"))?;
                let (record, tail) = usize::try_from(len)
                    .ok()
                    .and_then(|len| tail.split_at_checked(len))
                    .ok_or_else(|| corrupt("truncated head candidate"))?;
                heads.push(decode_signed_head(record, &BOUNDS, self.config.policy)?);
                rest = tail;
            }
            if heads.len() < 2 || !heads.contains(&latest) {
                return Err(corrupt("invalid candidate set for verified head"));
            }
            let conflict = self.classify_heads(state, &heads, verifier)?;
            if conflict.candidates().len() != heads.len() {
                return Err(corrupt("duplicate stored head candidates"));
            }
            state.head_conflict = Some(conflict);
        } else {
            self.classify_heads(state, std::slice::from_ref(&latest), verifier)?;
        }
        if let Some(active) = active {
            let active = decode_signed_head(&active, &BOUNDS, self.config.policy)?;
            if active != latest {
                if active.position() >= latest.position() {
                    return Err(corrupt("readable head conflicts with verified floor"));
                }
                self.classify_heads(state, std::slice::from_ref(&active), verifier)?;
            }
            state.active_readable_head = Some(active);
        }
        state.latest_verified_head = Some(latest);
        Ok(())
    }

    fn classify_heads(
        &self,
        state: &CollectionState,
        heads: &[SignedHead],
        verifier: &dyn CollectionVerifier,
    ) -> Result<HeadConflictClassification, CollectionError> {
        classify_head_conflict(
            heads,
            &state.policy_chain,
            &BOUNDS,
            &CONFLICT_BOUNDS,
            self.config.policy,
            |key, body, sig| verifier.verify_publisher(key, body, sig),
        )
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
        let cid = reference.cid();
        let raw = self
            .store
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
            })?;
        decode_object_for_ref(reference, &raw, &self.config.bounds, self.config.policy)
            .map_err(|err| map_local_decode_error(cid, err, telemetry))
    }
}
