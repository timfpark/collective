//! Local editor capabilities, separate from the blind evidence store.

use std::collections::{BTreeMap, BTreeSet};

use collective_object::{
    AccessEnvelope, Cid, DRAFT_ACCESS_ENVELOPE_ENTITY_TYPE, ObjectError, ObjectRef,
    decode_access_envelope, decode_commit, verify_commit_codec, verify_commit_links,
};

use crate::{
    AccessGrantResolver, HistoryIndexWalkOptions, HistoryWalkOptions, Host, ReadError,
    ReadTelemetry, host::map_local_decode_error,
};

use super::super::CollectionStateError;

/// An authorized editor's view of a roster. Identifiers are opaque local
/// handles, stable only for this review. Never put them in host metadata,
/// warnings or signed heads. Revocations are explicit (for example, relative
/// to the last agreed roster): absence alone cannot distinguish a removal
/// from a concurrent enrollment.
#[derive(Clone, PartialEq, Eq)]
pub struct ReaderRoster {
    pub members: BTreeSet<u64>,
    pub revoked: BTreeSet<u64>,
}

impl ReaderRoster {
    pub(super) fn valid(&self) -> bool {
        !self.members.is_empty() && self.members.is_disjoint(&self.revoked)
    }

    pub(in crate::collection) fn drops_revocation(&self, old: &Self) -> bool {
        !old.revoked.is_subset(&self.revoked)
    }

    pub(in crate::collection) fn drops_enrollment(&self, old: &Self) -> bool {
        old.members
            .difference(&self.members)
            .any(|id| !self.revoked.contains(id))
    }
}

/// Decrypt and authenticate the editor roster, including its agreement with
/// the actual grants. Return an error if changes relative to the common base
/// cannot be established. No roster schema is defined by the host.
pub trait RosterResolver: Send + Sync {
    fn resolve_roster(&self, envelope: &AccessEnvelope) -> Result<ReaderRoster, ObjectError>;
}

/// Supply only local credentials. Public collections require neither;
/// private roster reconciliation needs an authorized editor's view.
#[derive(Clone, Copy, Default)]
pub struct ConflictAccess<'a> {
    pub grants: Option<&'a dyn AccessGrantResolver>,
    pub rosters: Option<&'a dyn RosterResolver>,
    /// Opt in only when every resulting reader may inherit all keyed history.
    /// Revocation always overrides this and cuts pre-existing capabilities.
    pub grant_keyed_history: bool,
}

impl ConflictAccess<'_> {
    pub(in crate::collection) fn roster(
        &self,
        envelope: &AccessEnvelope,
    ) -> Result<ReaderRoster, ObjectError> {
        if envelope.roster().is_none() {
            return Err(ObjectError::MissingPermission);
        }
        let roster = self
            .rosters
            .ok_or(ObjectError::MissingPermission)?
            .resolve_roster(envelope)?;
        if !roster.valid() {
            return Err(ObjectError::MalformedEncoding {
                detail: "empty or contradictory reader roster",
            });
        }
        Ok(roster)
    }
}

pub(in crate::collection) struct ConflictTarget {
    pub commit_cid: Cid,
    pub envelope: Option<AccessEnvelope>,
}

impl ConflictTarget {
    pub(in crate::collection) fn reference(
        &self,
        access: ConflictAccess<'_>,
    ) -> Result<ObjectRef, ObjectError> {
        let Some(envelope) = &self.envelope else {
            return Ok(ObjectRef::public(self.commit_cid.clone()));
        };
        let reference = access
            .grants
            .ok_or(ObjectError::MissingPermission)?
            .resolve_envelope(envelope)?
            .ok_or(ObjectError::MissingPermission)?;
        if !reference.is_keyed() || reference.cid() != &self.commit_cid {
            return Err(ObjectError::MalformedEncoding {
                detail: "invalid grant for conflict target",
            });
        }
        Ok(reference)
    }
}

/// Only remove a tip from the merge frontier when a verified path from
/// another candidate proves it redundant. A retired ancestor is not a path.
pub(in crate::collection) struct TipGraph {
    pub maximal: BTreeSet<Cid>,
    pub ancestors: BTreeMap<Cid, BTreeSet<Cid>>,
}

impl Host {
    pub(in crate::collection) async fn conflict_target(
        &self,
        target: &Cid,
    ) -> Result<ConflictTarget, ReadError> {
        let telemetry = ReadTelemetry::default();
        let outer = self
            .local_collection_object(&ObjectRef::public(target.clone()), telemetry)
            .await?;
        let invalid = |err| map_local_decode_error(target, err, telemetry);
        if outer.entity_bytes().first() == Some(&DRAFT_ACCESS_ENVELOPE_ENTITY_TYPE) {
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
            return Ok(ConflictTarget {
                commit_cid: envelope.target_cid().clone(),
                envelope: Some(envelope),
            });
        }
        let commit = decode_commit(
            outer.entity_bytes(),
            &self.config.bounds,
            &self.config.commit_bounds,
            self.config.policy,
        )
        .map_err(invalid)?;
        verify_commit_codec(&outer.codec_header(), &commit).map_err(invalid)?;
        verify_commit_links(outer.envelope(), &commit).map_err(invalid)?;
        Ok(ConflictTarget {
            commit_cid: target.clone(),
            envelope: None,
        })
    }

    pub(in crate::collection) async fn tip_graph(
        &self,
        tips: &BTreeSet<Cid>,
        refs: &BTreeMap<Cid, ObjectRef>,
        allow_unavailable: bool,
    ) -> Result<TipGraph, ReadError> {
        let mut maximal = tips.clone();
        let mut ancestors = BTreeMap::new();
        if tips.len() > 1 {
            let options = HistoryWalkOptions::new().with_extra_commit_keys(
                refs.iter()
                    .filter_map(|(cid, r)| Some((cid.clone(), r.key()?.clone()))),
            );
            for (cid, reference) in refs {
                let walk = match self.walk_commit_history(reference, &options).await {
                    Ok(walk) => walk,
                    Err(ReadError::UnavailableLocally { .. }) if allow_unavailable => continue,
                    Err(err) => return Err(err),
                };
                let mut covered = BTreeSet::new();
                for parent in walk.entries.iter().flat_map(|entry| entry.commit.parents()) {
                    if tips.contains(parent.cid()) {
                        maximal.remove(parent.cid());
                        covered.insert(parent.cid().clone());
                    }
                }
                ancestors.insert(cid.clone(), covered);
            }
        }
        Ok(TipGraph { maximal, ancestors })
    }

    pub(in crate::collection) async fn archived_entries(
        &self,
        index: &Cid,
    ) -> Result<BTreeSet<Cid>, CollectionStateError> {
        let walk = self
            .walk_history_index(index, &HistoryIndexWalkOptions::new())
            .await?;
        if let Some((cid, _)) = walk.stopped_prev_index {
            return Err(ReadError::UnavailableLocally {
                cid,
                telemetry: walk.telemetry,
            }
            .into());
        }
        if walk.truncated {
            return Err(CollectionStateError::InvalidResolution(
                "history index exceeds the local walk limit",
            ));
        }
        Ok(walk.entries.into_iter().collect())
    }
}
