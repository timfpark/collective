//! Reclamation requires a complete, verified walk. A release in the live
//! batch alone cannot authorize destruction of the previous generation.

#[cfg(test)]
mod tests;

use std::borrow::Cow;
use std::collections::BTreeSet;

use collective_object::{Cid, FormatPolicy, ObjectBounds, verify_and_decode_envelope};
use collective_storage::{
    GcReachabilityBlocker, GcRetention, GcSweepPlan, GcSweepPlanner, LocalStoreError,
    MetadataNamespace, RecordKey, StorageUsage, validate_delete_allowed,
};
use zeroize::Zeroize;

use super::{Session, check_cid, corrupt};
use crate::Result;

fn unclassified_metadata() -> LocalStoreError {
    LocalStoreError::Io("reclamation requires classification of account metadata".into())
}

/// Non-mutating reclamation refusal that leaves the verified session intact.
pub(super) enum Step<T> {
    Done(T),
    Refused(LocalStoreError),
}

impl<T> Step<T> {
    pub(super) fn into_result(self) -> Result<T> {
        match self {
            Self::Done(value) => Ok(value),
            Self::Refused(error) => Err(error),
        }
    }
}

/// The host owns the formats of tips, history, placements and other
/// opaque metadata. Project each authenticated record to bare claims, not
/// precomputed deletion candidates. Return an empty list only for known
/// non-retaining records; reject unknown layouts and incomplete inventories.
///
/// Called under the store gate; do not reenter the store. Hold the host
/// write gate for the entire operation so active claims cannot race a sweep.
pub trait RetentionSource: Send + Sync {
    fn metadata(
        &self,
        namespace: &MetadataNamespace,
        key: &[u8],
        value: &[u8],
    ) -> Result<Vec<GcRetention>>;

    /// Other active placements, read reservations and in-flight writes.
    fn active(&self) -> Result<Vec<GcRetention>>;
}

impl Session {
    fn mark(&self, source: Option<&dyn RetentionSource>) -> Result<Step<GcSweepPlan>> {
        self.verify_rows()?;
        let mut claims = match source {
            Some(source) => source.active()?,
            None => Vec::new(),
        };
        let mut pins = BTreeSet::new();
        let mut stored = Vec::new();
        let added = self
            .live
            .pages
            .iter()
            .filter(|(token, _)| !self.flushed.pages.contains_key(token));
        for page in self.flushed.pages.values().chain(added.map(|(_, p)| p)) {
            match &page.key {
                RecordKey::Object(cid) => stored.push(cid.clone()),
                RecordKey::Pin(cid) => {
                    pins.insert(cid.clone());
                }
                RecordKey::Metadata(ns, key) => {
                    let Some(source) = source else {
                        return Ok(Step::Refused(unclassified_metadata()));
                    };
                    let (old, live) = self.versions(&page.key)?;
                    let changed = old != live;
                    for value in old.iter().chain(live.iter().filter(|_| changed)) {
                        let roots = source.metadata(ns, key, &value.0)?;
                        if (*ns == MetadataNamespace::COLLECTION_LOCAL_COMMITS
                            || *ns == MetadataNamespace::COLLECTION_HISTORY_PINS)
                            && !roots.iter().any(|r| matches!(r, GcRetention::Root(_)))
                        {
                            return Err(corrupt());
                        }
                        claims.extend(roots);
                    }
                }
                RecordKey::Control(_) => return Err(corrupt()),
            }
        }
        for claim in &claims {
            match claim {
                GcRetention::BoundedGraph {
                    entry_roots,
                    stop_boundaries,
                } if entry_roots.is_empty()
                    || entry_roots.iter().any(|cid| stop_boundaries.contains(cid)) =>
                {
                    return Err(corrupt());
                }
                GcRetention::ExactCids(cids) => {
                    for cid in cids {
                        check_cid(cid)?;
                        let (old, live) = self.versions(&RecordKey::Object(cid.clone()))?;
                        if old.is_none() && live.is_none() {
                            return Err(LocalStoreError::UnavailableLocally);
                        }
                    }
                }
                _ => {}
            }
        }
        let bounds = ObjectBounds::PUBLIC_V1;
        let policy = FormatPolicy::DurableOnly;
        let mut planner = GcSweepPlanner::new(&pins, &claims, bounds, policy);
        while let Some(cid) = planner.next_lookup() {
            let (old, live) = self.versions(&RecordKey::Object(cid.clone()))?;
            let value = live.or(old).ok_or(LocalStoreError::UnavailableLocally)?;
            let envelope = verify_and_decode_envelope(&cid, &value.0, &bounds, policy)
                .map_err(|_| corrupt())?;
            let result = planner.record_envelope(&cid, Ok(Some(Cow::Borrowed(&envelope))));
            envelope.into_parts().2.zeroize();
            result.map_err(|_| corrupt())?;
        }
        let plan = planner.finish(&stored);
        if !plan.can_sweep() {
            return Err(match plan.first_blocker {
                Some(GcReachabilityBlocker::UnavailableObject { .. }) => {
                    LocalStoreError::UnavailableLocally
                }
                _ => corrupt(),
            });
        }
        Ok(Step::Done(plan))
    }

    pub(super) fn check_delete(
        &self,
        cid: &Cid,
        source: Option<&dyn RetentionSource>,
    ) -> Result<Step<()>> {
        check_cid(cid)?;
        validate_delete_allowed(cid, &self.live.pins())?;
        validate_delete_allowed(cid, &self.flushed.pins())?;
        if self.get(&RecordKey::Object(cid.clone()))?.is_some() {
            match self.mark(source)? {
                Step::Done(plan) => validate_delete_allowed(cid, &plan.live_cids)?,
                Step::Refused(error) => return Ok(Step::Refused(error)),
            }
        }
        Ok(Step::Done(()))
    }

    pub(super) fn check_deletions(&self, source: Option<&dyn RetentionSource>) -> Result<Step<()>> {
        let mut removed = self
            .flushed
            .pages
            .iter()
            .filter_map(|(token, page)| match &page.key {
                RecordKey::Object(cid) if !self.live.pages.contains_key(token) => Some(cid),
                _ => None,
            })
            .peekable();
        if removed.peek().is_some() {
            let plan = match self.mark(source)? {
                Step::Done(plan) => plan,
                Step::Refused(error) => return Ok(Step::Refused(error)),
            };
            for cid in removed {
                validate_delete_allowed(cid, &plan.live_cids)?;
            }
        }
        Ok(Step::Done(()))
    }

    pub(super) fn collect(
        &mut self,
        source: Option<&dyn RetentionSource>,
    ) -> Result<Step<StorageUsage>> {
        if self.dirty() {
            return Err(LocalStoreError::Busy);
        }
        let plan = match self.mark(source)? {
            Step::Done(plan) => plan,
            Step::Refused(error) => return Ok(Step::Refused(error)),
        };
        if plan.sweep_cids.is_empty() {
            return self.usage().map(Step::Done);
        }
        cut!(AfterMark);
        let sweep = || -> Result<Step<()>> {
            self.check()?;
            self.stage_sweep(plan.sweep_cids)?;
            if let Step::Refused(error) = self.check_deletions(source)? {
                return Ok(Step::Refused(error));
            }
            self.flush()?;
            Ok(Step::Done(()))
        };
        match sweep() {
            Ok(Step::Done(())) => {}
            Ok(Step::Refused(error)) => {
                self.discard_batch();
                return Ok(Step::Refused(error));
            }
            Err(error) => {
                self.discard_batch();
                return Err(error);
            }
        }
        self.usage()
            .map(Step::Done)
            .map_err(|_| LocalStoreError::OutcomeUnknown)
    }
}
