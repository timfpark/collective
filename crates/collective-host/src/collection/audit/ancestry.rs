//! Audit each distinct target once, then attach the findings to *every*
//! retained signed body that names it, including metadata-only variants.

use std::collections::{BTreeMap, BTreeSet};

use collective_object::{Cid, ObjectError, ObjectRef, SignedHead};

use crate::{CommitHistoryWalk, HistoryWalkOptions, Host, ReadError};

use super::super::{
    CollectionStateError, ConflictAccess, ReaderRoster,
    conflict::{ConflictTarget, TipGraph},
};

#[derive(Default)]
pub(super) struct TargetReview {
    pub commit_cid: Option<Cid>,
    pub findings: Vec<(&'static str, String)>,
}

impl TargetReview {
    fn warn(&mut self, field: &'static str, reason: impl ToString) {
        self.findings.push((field, reason.to_string()));
    }

    fn check_roster(
        &mut self,
        old: Result<ReaderRoster, ObjectError>,
        new: Option<&Result<ReaderRoster, ObjectError>>,
    ) -> bool {
        match (old, new) {
            (Err(err), _) => self.warn("roster", format!("candidate roster unverifiable: {err}")),
            (_, Some(Err(err))) => {
                self.warn("roster", format!("resolving roster unverifiable: {err}"))
            }
            (_, None) => self.warn("roster", "missing resolving envelope"),
            (Ok(old), Some(Ok(new))) => {
                if new.drops_revocation(&old) {
                    self.warn(
                        "roster.revocations",
                        "revocation dropped or reader reinstated",
                    );
                }
                if new.drops_enrollment(&old) {
                    self.warn(
                        "roster.enrollments",
                        "enrollment omitted without explicit revocation",
                    );
                }
                return !old.members.is_subset(&new.members);
            }
        }
        false
    }
}

impl Host {
    pub(super) async fn review_targets(
        &self,
        targets: BTreeSet<Cid>,
        successor: &SignedHead,
        access: ConflictAccess<'_>,
    ) -> Result<BTreeMap<Cid, TargetReview>, CollectionStateError> {
        let metadata_only = targets.len() == 1;
        let unchanged = metadata_only && targets.contains(successor.target_cid());
        let next = self.conflict_target(successor.target_cid()).await;
        let next_roster = next
            .as_ref()
            .ok()
            .and_then(|t| t.envelope.as_ref())
            .filter(|_| !unchanged)
            .map(|e| access.roster(e));
        let mut reviews = BTreeMap::new();
        let mut refs = BTreeMap::new();
        let mut tips = BTreeSet::new();
        let mut revoking = false;
        for cid in targets {
            let mut review = TargetReview::default();
            if metadata_only && &cid != successor.target_cid() {
                review.warn("target_cid", "metadata-only resolution changed the target");
            }
            match self.conflict_target(&cid).await {
                Err(err) if err.is_cancelled() => return Err(err.into()),
                Err(err) => {
                    review.warn("target_cid", &err);
                    review.warn("commit_ancestry", "candidate binding unverifiable");
                    if access.grants.is_some() || next.as_ref().is_ok_and(|t| t.envelope.is_some())
                    {
                        review.warn("access_envelope", &err);
                        review.warn("roster", "candidate envelope unverifiable");
                    }
                }
                Ok(target) => {
                    let tip = &target.commit_cid;
                    tips.insert(tip.clone());
                    review.commit_cid = Some(tip.clone());
                    if let Some(envelope) = &target.envelope
                        && !unchanged
                    {
                        revoking |=
                            review.check_roster(access.roster(envelope), next_roster.as_ref());
                    }
                    match target.reference(access) {
                        Ok(reference) => {
                            if let Some(old) = refs.insert(tip.clone(), reference.clone())
                                && old != reference
                            {
                                review.warn("access_envelope", "different grants for one commit");
                            }
                        }
                        // A verified E -> C binding and a bare edge to C suffice
                        // to prove inclusion without granting old history.
                        Err(ObjectError::MissingPermission) => {}
                        Err(err) => review.warn("access_envelope", err),
                    }
                }
            }
            reviews.insert(cid, review);
        }

        let unknown = reviews.values().filter(|r| r.commit_cid.is_none()).count();
        let proof = self
            .resolving_ancestry(&tips, &refs, unknown, next, access)
            .await;
        if let Err(err) = &proof
            && err.is_cancelled()
        {
            return Err(err.clone().into());
        }
        for review in reviews.values_mut() {
            let Some(tip) = review.commit_cid.clone() else {
                continue;
            };
            match &proof {
                Err(err) => review.warn("commit_ancestry", format!("unverifiable: {err}")),
                Ok(proof) => {
                    if !proof.covered.contains(&tip) {
                        review.warn("commit_ancestry", &proof.missing);
                    } else if !metadata_only
                        && unknown == 0
                        && tips.len() == 1
                        && proof.root != tip
                        && !proof.single_bare_parent
                    {
                        review.warn(
                            "commit_ancestry",
                            "membership change must have one bare parent",
                        );
                    }
                    if !unchanged
                        && (revoking || !access.grant_keyed_history)
                        && (proof.shared.contains(&tip)
                            || (proof.root == tip && (revoking || proof.root_has_keys)))
                    {
                        review.warn(
                            "roster.history",
                            "pre-existing commit capability not withheld",
                        );
                    }
                }
            }
        }
        Ok(reviews)
    }

    async fn resolving_ancestry(
        &self,
        tips: &BTreeSet<Cid>,
        refs: &BTreeMap<Cid, ObjectRef>,
        unknown: usize,
        next: Result<ConflictTarget, ReadError>,
        access: ConflictAccess<'_>,
    ) -> Result<Coverage, ReadError> {
        let next = next?;
        self.config
            .commit_bounds
            .validate()
            .map_err(|source| ReadError::Object {
                cid: next.commit_cid.clone(),
                source,
                telemetry: Default::default(),
            })?;
        let reference = next.reference(access).map_err(|source| ReadError::Object {
            cid: next.commit_cid,
            source,
            telemetry: Default::default(),
        })?;
        let graph = self.tip_graph(tips, refs, true).await?;
        // A verified parent edge proves the last hop. Never walk beyond
        // ceil(log_fanout(|M|)) edges into a purported staging tree.
        let fanout = self.config.commit_bounds.max_commit_parents;
        // An unreadable target already gets its own warning. It may be
        // another maximal tip, so don't undercount hops for the known tips.
        let mut width = graph.maximal.len() + unknown;
        let mut depth = 0;
        while width > fanout {
            width = width.div_ceil(fanout);
            depth += 1;
        }
        let options = HistoryWalkOptions::new().with_max_depth(depth);
        let walk = self.walk_commit_history(&reference, &options).await?;
        let mut proof = Coverage::from_walk(tips, &graph, walk);
        if let Some(key) = reference.key() {
            for (tip, old) in refs {
                if tip != reference.cid() && old.key() == Some(key) {
                    proof.shared.insert(tip.clone());
                }
            }
        }
        Ok(proof)
    }
}

struct Coverage {
    root: Cid,
    root_has_keys: bool,
    single_bare_parent: bool,
    covered: BTreeSet<Cid>,
    shared: BTreeSet<Cid>,
    missing: String,
}

impl Coverage {
    fn from_walk(tips: &BTreeSet<Cid>, graph: &TipGraph, walk: CommitHistoryWalk) -> Self {
        let root = &walk.entries[0];
        let mut covered = BTreeSet::from([root.cid.clone()]);
        let mut shared = BTreeSet::new();
        for entry in &walk.entries {
            if tips.contains(&entry.cid) && entry.depth > 0 {
                continue;
            }
            for parent in entry.commit.parents() {
                if tips.contains(parent.cid()) {
                    covered.insert(parent.cid().clone());
                    if parent.is_keyed() {
                        shared.insert(parent.cid().clone());
                    }
                }
            }
        }
        let mut pending: Vec<_> = covered.iter().cloned().collect();
        while let Some(cid) = pending.pop() {
            if let Some(ancestors) = graph.ancestors.get(&cid) {
                for ancestor in ancestors {
                    if covered.insert(ancestor.clone()) {
                        pending.push(ancestor.clone());
                    }
                }
            }
        }
        let missing = walk
            .stopped_parents
            .iter()
            .find(|p| !tips.contains(&p.cid))
            .map_or_else(
                || "tip omitted from bounded merge ancestry".to_owned(),
                |p| format!("staging commit {} unverifiable: {:?}", p.cid, p.reason),
            );
        Self {
            root: root.cid.clone(),
            root_has_keys: root.commit.has_keyed_parents(),
            single_bare_parent: matches!(root.commit.parents(), [parent] if parent.is_bare()),
            covered,
            shared,
            missing,
        }
    }
}
