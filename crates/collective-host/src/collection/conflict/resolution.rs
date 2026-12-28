//! Prepare one successor over the entire verified candidate set. Nothing is
//! published, signed or added to root discovery by an offline merge.

use std::collections::{BTreeMap, BTreeSet};

use collective_object::{
    Cid, CollectionId, CompressionCodec, EncodedObject, HeadConflictClassification, HeadHash,
    ObjectKey, ObjectRef, SignedHead, SignedHeadParams, VerifiedHeadCandidate,
};

use crate::{
    Commit, CommitParentRef, DEFAULT_MAX_HISTORY_INDEX_WALK_PAGES, EnrollmentHistoryPolicy,
    EnrollmentOptions, HistoryWalkOptions, Host, ObjectEncryption, PublishAccessEnvelope,
    PublishError, ReadTelemetry, commit::build_local_tip_mutations, peer::validate_cid_verifiable,
};

use super::super::{
    BOUNDS, CollectionState, CollectionStateError, CollectionVerifier, HeadRejection,
};
use super::{ConflictAccess, ReaderRoster};

use CollectionStateError::InvalidResolution;

/// Local editor decisions. A single target needs only the defaults.
#[derive(Default)]
pub struct ResolutionOptions {
    /// Required for different commit tips: the application, not the host,
    /// merges data. For a single tip only an eager re-encryption may replace it.
    pub merged_data_root: Option<ObjectRef>,
    /// Intended membership and matching encrypted grants for a private merge.
    /// Explicit revocations take precedence over concurrent enrollments.
    pub membership: Option<(ReaderRoster, PublishAccessEnvelope)>,
    pub message: String,
}

/// Local preparation receipt. Sign the returned parameters externally and
/// pass the signed body and this receipt to [`Host::publish_head_resolution`].
/// Keep the intermediate commits available alongside the final commit: they
/// are payload ancestors, not visible children of the new edition.
#[derive(Clone, Debug)]
pub struct HeadResolution {
    params: SignedHeadParams,
    candidate_hashes: Vec<HeadHash>,
    commit_cid: Cid,
    stages: Vec<Cid>,
    new_commit: bool,
    pending: bool,
}

impl HeadResolution {
    /// The complete reconciled body, with `publisher_signatures` still empty.
    pub fn head_params(&self) -> SignedHeadParams {
        self.params.clone()
    }

    pub const fn commit_cid(&self) -> &Cid {
        &self.commit_cid
    }

    pub fn staging_commits(&self) -> &[Cid] {
        &self.stages
    }

    pub fn commits_written(&self) -> usize {
        self.stages.len() + usize::from(self.new_commit)
    }

    pub(in crate::collection) fn check(
        &self,
        host: &Host,
        candidates: &[VerifiedHeadCandidate],
        signed: &SignedHead,
    ) -> Result<Option<&[u8]>, CollectionStateError> {
        let mut expected = self.head_params();
        expected.publisher_signatures = signed.publisher_signatures().to_vec();
        if candidates
            .iter()
            .map(|c| &c.head_hash)
            .ne(&self.candidate_hashes)
            || &SignedHead::new(expected, &BOUNDS, host.config.policy)? != signed
        {
            return Err(CollectionStateError::StaleResolution);
        }
        Ok(self
            .pending
            .then(|| self.params.target_cid.as_canonical_bytes()))
    }
}

impl CollectionState {
    pub(in crate::collection) fn concurrent_candidates(
        &self,
    ) -> Result<&[VerifiedHeadCandidate], CollectionStateError> {
        if self.governance_conflict.is_some() {
            return Err(CollectionStateError::GovernanceFrozen);
        }
        if !self.quarantined_publishers.is_empty() {
            return Err(HeadRejection::EpochFrozen.into());
        }
        match &self.head_conflict {
            Some(HeadConflictClassification::Concurrent { candidates, .. }) => Ok(candidates),
            _ => Err(CollectionStateError::NoConflict),
        }
    }
}

struct Inputs {
    tips: BTreeMap<Cid, ObjectRef>,
    metadata_only: bool,
    revoking: bool,
}

struct Merge {
    root: ObjectRef,
    encryption: ObjectEncryption,
    objects: Vec<EncodedObject>,
    stages: Vec<Cid>,
    excluded_keys: Vec<ObjectKey>,
}

impl Merge {
    fn commit(
        &mut self,
        host: &Host,
        parents: Vec<CommitParentRef>,
        message: &str,
    ) -> Result<ObjectRef, CollectionStateError> {
        let commit = Commit::new_with_format(
            host.config.history_format,
            self.root.clone(),
            parents,
            None,
            message,
            None,
            &host.config.commit_bounds,
        )
        .map_err(PublishError::Object)?;
        // A restarted deterministic source can replay earlier draws. Never
        // release an old capability, including through a new staging commit.
        for _ in 0..=self.excluded_keys.len() {
            let (encoded, reference) = host
                .encode_commit(&commit, CompressionCodec::NONE, self.encryption)
                .map_err(PublishError::Object)?;
            if let Some(key) = reference.key() {
                if self.excluded_keys.contains(key) {
                    continue;
                }
                self.excluded_keys.push(key.clone());
            }
            self.objects.push(encoded);
            return Ok(reference);
        }
        Err(InvalidResolution("could not mint a fresh commit key"))
    }

    fn fold(
        &mut self,
        host: &Host,
        mut parents: Vec<CommitParentRef>,
        message: &str,
    ) -> Result<ObjectRef, CollectionStateError> {
        let fanout = host.config.commit_bounds.max_commit_parents;
        while parents.len() > fanout {
            let mut next = Vec::new();
            for chunk in parents.chunks(fanout) {
                if let [single] = chunk {
                    next.push(single.clone());
                    continue;
                }
                let stage = self.commit(host, chunk.to_vec(), message)?;
                self.stages.push(stage.cid().clone());
                // Even when withholding prior history, the *new* private
                // stages must be readable through the resolving envelope.
                next.push(parent_ref(stage, true));
            }
            parents = next;
        }
        self.commit(host, parents, message)
    }
}

fn parent_ref(reference: ObjectRef, share_key: bool) -> CommitParentRef {
    match reference {
        ObjectRef::Keyed { cid, key } if share_key => CommitParentRef::keyed(cid, key),
        other => CommitParentRef::bare(other.into_cid()),
    }
}

impl Host {
    async fn resolution_inputs(
        &self,
        candidates: &[VerifiedHeadCandidate],
        access: ConflictAccess<'_>,
        options: &ResolutionOptions,
    ) -> Result<Inputs, CollectionStateError> {
        let targets: BTreeSet<_> = candidates.iter().map(|c| c.head.target_cid()).collect();
        let metadata_only = targets.len() == 1;
        let mut tips = BTreeMap::new();
        let mut revoking = false;
        for cid in targets {
            let target = self.conflict_target(cid).await?;
            let reference = target.reference(access).map_err(PublishError::Object)?;
            if let Some(envelope) = target.envelope
                && !metadata_only
            {
                let (new, _) = options.membership.as_ref().ok_or(InvalidResolution(
                    "private merge requires an explicit roster",
                ))?;
                let old = access.roster(&envelope).map_err(PublishError::Object)?;
                if !new.valid() || new.drops_revocation(&old) || new.drops_enrollment(&old) {
                    return Err(InvalidResolution("unreconciled revocation or enrollment"));
                }
                revoking |= !old.members.is_subset(&new.members);
            }
            if let Some(old) = tips.insert(target.commit_cid, reference.clone())
                && old != reference
            {
                return Err(InvalidResolution("inconsistent grants for the same commit"));
            }
        }
        Ok(Inputs {
            tips,
            metadata_only,
            revoking,
        })
    }

    /// Prepare a metadata-only successor, a reconciled envelope, or a bounded
    /// tree of distinct-parent commits. Verify every input locally, then flush
    /// the complete batch with only the final pending tip. A changed candidate
    /// set must be reconciled again before publication.
    pub async fn prepare_head_resolution(
        &self,
        id: &CollectionId,
        verifier: &dyn CollectionVerifier,
        access: ConflictAccess<'_>,
        options: &ResolutionOptions,
    ) -> Result<HeadResolution, CollectionStateError> {
        let _permit = self.acquire_storage_write_permit().await?;
        let state = self.load_collection_locked(id, verifier).await?;
        let candidates = state.concurrent_candidates()?;
        let first = &candidates[0].head;
        let active_policy_cid = state.policy_chain.active_policy_cid();
        let same_epoch = first.policy_cid() == active_policy_cid;
        let (policy_seq, policy_cid, seq) = if same_epoch {
            (
                first.policy_seq(),
                first.policy_cid().clone(),
                first.seq().checked_add(1).ok_or(HeadRejection::NotNext)?,
            )
        } else {
            (
                state.policy_chain.active_policy_seq(),
                active_policy_cid.clone(),
                state.policy_chain.active_policy().min_head_seq(),
            )
        };
        self.config
            .commit_bounds
            .validate()
            .map_err(PublishError::Object)?;
        let Inputs {
            tips,
            metadata_only,
            revoking,
        } = self.resolution_inputs(candidates, access, options).await?;
        let initial = tips
            .values()
            .next()
            .ok_or(CollectionStateError::NoConflict)?;
        let private = initial.is_keyed();
        if tips.values().any(|r| r.is_keyed() != private)
            || options.membership.is_some() != (private && !metadata_only)
        {
            return Err(InvalidResolution(
                "resolution cannot change the collection's access mode",
            ));
        }
        let multiple = tips.len() > 1;
        let share = access.grant_keyed_history && !revoking;
        let guard = EnrollmentOptions::new(if share {
            EnrollmentHistoryPolicy::grant_all_reachable_keyed_history()
        } else {
            EnrollmentHistoryPolicy::withhold_all_author_bare_parent(None, &options.message, None)
        });
        let mut fresh = multiple || revoking;
        let mut root = None;
        let mut excluded_keys = Vec::new();
        for reference in tips.values() {
            let walk = self
                .walk_commit_history(reference, &HistoryWalkOptions::new().with_max_depth(0))
                .await?;
            let commit = &walk.entries[0].commit;
            excluded_keys.extend(reference.key().cloned());
            excluded_keys.extend(commit.data_root().key().cloned());
            excluded_keys.extend(
                commit
                    .parents()
                    .iter()
                    .filter_map(CommitParentRef::key)
                    .cloned(),
            );
            if private && !metadata_only && !revoking && (!multiple || share) {
                fresh |= self
                    .check_enrollment_history(reference, commit, &guard)
                    .await?
                    .is_some();
            }
            if !multiple {
                root = Some(commit.data_root().clone());
            }
            if commit.data_root().is_keyed()
                && options
                    .merged_data_root
                    .as_ref()
                    .is_some_and(ObjectRef::is_public)
            {
                return Err(InvalidResolution("cannot downgrade encrypted data"));
            }
        }
        if !multiple
            && let Some(replacement) = &options.merged_data_root
            && (!revoking || !replacement.is_keyed())
        {
            return Err(InvalidResolution(
                "single-tip reconciliation must preserve the data root",
            ));
        }
        let root = options
            .merged_data_root
            .clone()
            .or(root)
            .ok_or(InvalidResolution(
                "multiple tips require an application-merged data root",
            ))?;
        self.local_collection_object(&root, ReadTelemetry::default())
            .await?;
        excluded_keys.extend(root.key().cloned());
        let mut merge = Merge {
            root,
            encryption: if private {
                ObjectEncryption::Keyed
            } else {
                ObjectEncryption::Public
            },
            objects: Vec::new(),
            stages: Vec::new(),
            excluded_keys,
        };
        let resolved = if fresh {
            let graph = self
                .tip_graph(&tips.keys().cloned().collect(), &tips, false)
                .await?;
            let parents = graph
                .maximal
                .into_iter()
                .map(|cid| parent_ref(tips[&cid].clone(), share))
                .collect();
            merge.fold(self, parents, &options.message)?
        } else {
            initial.clone()
        };
        let target_cid = if let Some((expected, spec)) = &options.membership {
            let (encoded, published) = self
                .encode_access_envelope(&resolved, spec)
                .map_err(PublishError::Object)?;
            if access
                .roster(&published.envelope)
                .map_err(PublishError::Object)?
                != *expected
            {
                return Err(InvalidResolution(
                    "new envelope does not grant the reconciled roster",
                ));
            }
            merge.objects.push(encoded);
            published.cid
        } else if metadata_only {
            first.target_cid().clone()
        } else {
            resolved.cid().clone()
        };

        let history_index = self
            .merge_history_indexes(candidates, &mut merge.objects)
            .await?;
        let mut pins = merge.stages.clone();
        pins.push(target_cid.clone());
        pins.extend(history_index.iter().cloned());
        let (_, ops) = build_local_tip_mutations(
            resolved.cid(),
            private.then_some(&target_cid),
            &[],
            !metadata_only,
            Some(target_cid.as_canonical_bytes()),
        );
        self.write_pin_metadata_and_flush_locked(&merge.objects, &pins, &ops)
            .await?;

        let issued_at = candidates.iter().filter_map(|c| c.head.issued_at()).max();
        let valid_until = candidates
            .iter()
            .filter_map(|c| c.head.valid_until())
            .max()
            .map(|deadline| deadline.max(issued_at.unwrap_or_default()));
        let prev_head_hash = if same_epoch {
            first
                .prev_head_hash()
                .filter(|prev| {
                    candidates
                        .iter()
                        .all(|c| c.head.prev_head_hash() == Some(*prev))
                })
                .cloned()
        } else {
            None
        };
        Ok(HeadResolution {
            params: SignedHeadParams {
                head_version: first.head_version(),
                collection_id: id.clone(),
                policy_seq,
                policy_cid,
                seq,
                target_cid,
                prev_head_hash,
                history_index,
                issued_at,
                valid_until,
                publisher_signatures: Vec::new(),
            },
            candidate_hashes: candidates.iter().map(|c| c.head_hash.clone()).collect(),
            commit_cid: resolved.into_cid(),
            stages: merge.stages,
            new_commit: fresh,
            pending: !metadata_only,
        })
    }

    async fn merge_history_indexes(
        &self,
        candidates: &[VerifiedHeadCandidate],
        objects: &mut Vec<EncodedObject>,
    ) -> Result<Option<Cid>, CollectionStateError> {
        let indexes: BTreeSet<_> = candidates
            .iter()
            .filter_map(|c| c.head.history_index())
            .collect();
        let Some(&first) = indexes.first() else {
            return Ok(None);
        };
        if indexes.len() == 1 {
            self.archived_entries(first).await?;
            return Ok(Some(first.clone()));
        }
        let size = self
            .config
            .commit_bounds
            .max_history_index_entries
            .min(self.config.bounds.max_links.saturating_sub(1));
        let mut entries = BTreeSet::new();
        for index in indexes {
            entries.extend(self.archived_entries(index).await?);
            if size == 0 || entries.len().div_ceil(size) > DEFAULT_MAX_HISTORY_INDEX_WALK_PAGES {
                return Err(InvalidResolution("merged archive exceeds history bounds"));
            }
        }
        let entries: Vec<_> = entries.into_iter().collect();
        for cid in &entries {
            validate_cid_verifiable(cid, self.config.policy).map_err(PublishError::Object)?;
        }
        let (pages, indexes) = self
            .encode_history_pages(&entries, size, None, CompressionCodec::NONE)
            .map_err(PublishError::Object)?;
        objects.extend(pages);
        Ok(Some(indexes[0].cid.clone()))
    }
}
