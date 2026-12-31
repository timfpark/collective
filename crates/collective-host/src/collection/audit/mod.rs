//! Authorized, strictly local review of a retained supersession. Blind head
//! acceptance and successful target reads are not audit acknowledgments.

mod ancestry;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use collective_object::{Cid, HeadHash, SignedHead, VerifiedHeadCandidate};

use crate::Host;

use super::{
    CONFLICTS, CollectionStateError, CollectionVerifier, ConflictAccess, HEADS, SupersededConflict,
    conflict::conflict_key, delete,
};
use ancestry::TargetReview;

/// One omitted or locally unverifiable part of a particular signed body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolutionWarning {
    pub head_hash: HeadHash,
    pub target_cid: Cid,
    /// Unknown when the candidate's envelope itself could not be verified.
    pub commit_cid: Option<Cid>,
    pub field: &'static str,
    pub reason: String,
}

impl fmt::Display for ResolutionWarning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "CONFLICT RESOLUTION WARNING: head_hash={} target_cid={} commit_cid=",
            self.head_hash, self.target_cid
        )?;
        match &self.commit_cid {
            Some(cid) => write!(f, "{cid}")?,
            None => f.write_str("unknown")?,
        }
        write!(f, " {}: {}", self.field, self.reason)
    }
}

/// The exact audited evidence is also the receipt for explicit acknowledgment.
#[must_use = "display all conflict resolution warnings before acknowledging an audit"]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConflictAudit {
    record: SupersededConflict,
    warnings: Vec<ResolutionWarning>,
}

impl ConflictAudit {
    pub fn warnings(&self) -> &[ResolutionWarning] {
        &self.warnings
    }

    pub const fn conflict(&self) -> &SupersededConflict {
        &self.record
    }
}

impl fmt::Display for ConflictAudit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for warning in &self.warnings {
            writeln!(f, "{warning}")?;
        }
        Ok(())
    }
}

impl Host {
    /// Check the actual superseding body, even if a later head has since
    /// advanced. Missing local proof is a warning, never evidence of success.
    pub async fn audit_conflict_resolution(
        &self,
        conflict: &SupersededConflict,
        verifier: &dyn CollectionVerifier,
        access: ConflictAccess<'_>,
    ) -> Result<ConflictAudit, CollectionStateError> {
        let _permit = self.acquire_storage_write_permit().await?;
        let id = conflict.superseded_by.collection_id();
        let state = self.load_collection_locked(id, verifier).await?;
        if !state.superseded.contains(conflict) {
            return Err(CollectionStateError::StaleResolution);
        }
        self.audit_locked(conflict, access).await
    }

    pub(super) async fn audit_locked(
        &self,
        conflict: &SupersededConflict,
        access: ConflictAccess<'_>,
    ) -> Result<ConflictAudit, CollectionStateError> {
        let mut warnings = self
            .review_resolution_locked(&conflict.candidates, &conflict.superseded_by, access)
            .await?;
        if !conflict.known_successor {
            warnings.extend(conflict.candidates.iter().map(|c| ResolutionWarning {
                head_hash: c.head_hash.clone(),
                target_cid: c.head.target_cid().clone(),
                commit_cid: None,
                field: "superseded_by",
                reason:
                    "original successor not retained; only the current floor was checked".into(),
            }));
        }
        Ok(ConflictAudit {
            record: conflict.clone(),
            warnings,
        })
    }

    pub(super) async fn review_resolution_locked(
        &self,
        candidates: &[VerifiedHeadCandidate],
        successor: &SignedHead,
        access: ConflictAccess<'_>,
    ) -> Result<Vec<ResolutionWarning>, CollectionStateError> {
        let targets = candidates
            .iter()
            .map(|c| c.head.target_cid().clone())
            .collect();
        let reviews = self.review_targets(targets, successor, access).await?;
        let indexes = self.review_archives(candidates, successor).await?;

        let mut warnings = Vec::new();
        for candidate in candidates {
            let head = &candidate.head;
            let TargetReview {
                commit_cid,
                findings,
            } = &reviews[head.target_cid()];
            let mut warn = |field, reason| {
                warnings.push(ResolutionWarning {
                    head_hash: candidate.head_hash.clone(),
                    target_cid: head.target_cid().clone(),
                    commit_cid: commit_cid.clone(),
                    field,
                    reason,
                })
            };
            for (field, reason) in findings {
                warn(*field, reason.clone());
            }
            if successor.issued_at() < head.issued_at() {
                warn("issued_at", "omitted or regressed issuance time".into());
            }
            if successor.valid_until() < head.valid_until() {
                warn(
                    "valid_until",
                    "omitted or regressed freshness deadline".into(),
                );
            }
            if let Some(reason) = indexes.get(&head.history_index()) {
                warn("history_index", reason.clone());
            }
        }
        Ok(warnings)
    }

    async fn review_archives<'a>(
        &self,
        candidates: &'a [VerifiedHeadCandidate],
        successor: &SignedHead,
    ) -> Result<BTreeMap<Option<&'a Cid>, String>, CollectionStateError> {
        // Keep only the resolving archive and one candidate chain in memory.
        let indexes: BTreeSet<_> = candidates.iter().map(|c| c.head.history_index()).collect();
        let mut warnings = BTreeMap::new();
        let new = match successor.history_index() {
            None => None,
            Some(cid) => match self.archived_entries(cid).await {
                Ok(entries) => Some(entries),
                Err(CollectionStateError::Target(err)) if err.is_cancelled() => {
                    return Err(err.into());
                }
                Err(err) => {
                    let reason = format!("resolving archive {cid} unverifiable: {err}");
                    return Ok(indexes
                        .into_iter()
                        .map(|old| (old, reason.clone()))
                        .collect());
                }
            },
        };
        for index in indexes.into_iter().flatten() {
            if Some(index) == successor.history_index() {
                continue;
            }
            let reason = match self.archived_entries(index).await {
                Err(CollectionStateError::Target(err)) if err.is_cancelled() => {
                    return Err(err.into());
                }
                Err(err) => format!("candidate archive {index} unverifiable: {err}"),
                Ok(old) => match &new {
                    None => format!("archival index {index} omitted"),
                    Some(entries) if !old.is_subset(entries) => {
                        format!("editions from {index} omitted")
                    }
                    Some(_) => continue,
                },
            };
            warnings.insert(Some(index), reason);
        }
        Ok(warnings)
    }

    /// Release only this reader-reviewed set. A late signature invalidates
    /// the receipt; even an acknowledged audit never erases a security proof.
    pub async fn acknowledge_conflict_audit(
        &self,
        audit: &ConflictAudit,
        verifier: &dyn CollectionVerifier,
    ) -> Result<(), CollectionStateError> {
        let _permit = self.acquire_storage_write_permit().await?;
        let record = &audit.record;
        let id = record.superseded_by.collection_id();
        let state = self.load_collection_locked(id, verifier).await?;
        if !state.superseded.contains(record) {
            return Err(CollectionStateError::StaleResolution);
        }

        let cid = record.superseded_by.target_cid();
        let mut ops = vec![delete(HEADS, conflict_key(&record.candidates[0].head), cid)];
        if !record.equivocated {
            ops.push(delete(CONFLICTS, record.key.clone(), cid));
        }
        self.write_pin_metadata_and_flush_locked(&[], &[], &ops)
            .await?;
        Ok(())
    }
}
