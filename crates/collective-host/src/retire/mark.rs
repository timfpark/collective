//! Host-wide retention marking. Callers hold `storage_write_gate` through
//! inspection and mutation, and commit deletes with `begin_object_deletions`
//! to catch synchronous cache reservations made during inspection.

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::pin::pin;

use collective_object::{Cid, FormatPolicy, ObjectBounds, ObjectError, verify_and_decode_envelope};
use collective_runtime::{CancellationToken, Either, select_biased};
use collective_storage::{GcPlanError, GcRetention, GcSweepPlanner, LocalStore, LocalStoreError};

use crate::replication::HostControlState;
use crate::shard::state::{ShardHostState, ShardRuntime};

use super::retention::{PartialHoldingEntry, decode_partial_holdings, load_history_pins_locked};
use super::types::{RetireError, RetireMode, RetireOptions, retire_error_from_blocker};

pub(crate) struct RetentionContext<'a> {
    pub(crate) store: &'a dyn LocalStore,
    pub(crate) control_state: &'a HostControlState,
    pub(crate) shard_state: &'a ShardHostState,
    pub(crate) bounds: ObjectBounds,
    pub(crate) policy: FormatPolicy,
    pub(crate) cancel: &'a CancellationToken,
}

impl ShardRuntime {
    pub(crate) fn retention_context<'a>(
        &'a self,
        cancel: &'a CancellationToken,
    ) -> RetentionContext<'a> {
        RetentionContext {
            store: self.store.as_ref(),
            control_state: &self.control_state,
            shard_state: &self.shard_state,
            bounds: self.bounds,
            policy: self.policy,
            cancel,
        }
    }
}

pub(super) struct RetentionMark {
    pub(super) planner: GcSweepPlanner,
    pub(super) roots_to_unpin: Vec<Cid>,
    pub(super) unclaimed_holdings: Vec<PartialHoldingEntry>,
    pub(super) tracked_complete: bool,
}

impl RetireError {
    /// Best-effort cleanup leaves writes for a later GC when reachability
    /// cannot be established. Storage failures must still reach the caller.
    pub(crate) fn cleanup_store_error(self) -> Option<LocalStoreError> {
        match self {
            Self::LocalStore(error) => Some(error),
            Self::ShutDown
            | Self::UnknownRetainedChildren { .. }
            | Self::UnavailableRetainedObject { .. }
            | Self::UnverifiableRetainedCid { .. }
            | Self::Object { .. } => None,
            Self::RetiredRootsFull { .. } | Self::IncompleteRollback { .. } => {
                unreachable!("retention inspection does not mutate storage or tracking")
            }
        }
    }
}

impl RetentionContext<'_> {
    /// Release and rollback have their own candidate lists. They need the
    /// same live set as GC, but must never sweep unrelated objects or metadata.
    pub(crate) async fn protected_objects_locked(
        &self,
        shard_objects: BTreeSet<Cid>,
        retained_roots: &[Cid],
    ) -> Result<BTreeSet<Cid>, RetireError> {
        let options = RetireOptions::collect_unreferenced()
            .with_retained_roots(retained_roots.iter().cloned());
        let mark = self
            .mark_host_retention_locked(shard_objects, &[], &options)
            .await?;
        Ok(mark.planner.finish(&[]).live_cids)
    }

    /// Seed `exact_cids` with the surviving inventories, active admissions,
    /// and cache guards. These are not roots to traverse past shard cuts.
    pub(super) async fn mark_host_retention_locked(
        &self,
        mut exact_cids: BTreeSet<Cid>,
        retired_roots: &[Cid],
        options: &RetireOptions,
    ) -> Result<RetentionMark, RetireError> {
        let fail_closed = options.mode == RetireMode::CollectUnreferenced;
        let mut surviving_pins = match select_biased(
            pin!(self.cancel.cancelled()),
            pin!(self.store.pinned_cids()),
        )
        .await
        {
            Either::First(()) => return Err(RetireError::ShutDown),
            Either::Second(res) => res?,
        };
        let roots_to_unpin = retired_roots
            .iter()
            .filter(|cid| surviving_pins.remove(*cid))
            .cloned()
            .collect();

        let mut retentions = Vec::new();
        for tip in self.load_pending_local_commit_tips_locked().await? {
            retentions.push(GcRetention::root(tip.commit_cid));
            if let Some(envelope) = tip.envelope_cid {
                retentions.push(GcRetention::root(envelope));
            }
        }
        for (_, cid) in load_history_pins_locked(self.store, self.cancel).await? {
            retentions.push(GcRetention::root(cid));
        }

        let untracking = if options.untrack_roots {
            retired_roots
        } else {
            &[]
        };
        exact_cids.extend(
            self.control_state
                .in_flight_pass_writes_outside_roots(untracking),
        );

        // Tracked roots may not have arrived yet. Walk what is locally
        // present, including detached subtrees whose ancestors were skipped.
        // Required pins and tips still get a strict, independent walk below.
        let mut tracked = self.control_state.tracked_roots_snapshot();
        tracked.retain(|cid| !untracking.contains(cid));
        let mut holdings = self.control_state.tracked_root_holdings_for_roots(&tracked);
        let mut unclaimed_holdings = Vec::new();
        for entry in self.load_partial_holdings_locked().await? {
            if tracked.binary_search(&entry.root_cid).is_ok() {
                holdings.extend(decode_partial_holdings(&entry.raw_value)?);
            } else {
                unclaimed_holdings.push(entry);
            }
        }
        tracked.retain(|cid| !surviving_pins.contains(cid));
        let tracked_complete = self
            .mark_local_tracked_cids(&tracked, &holdings, &mut exact_cids, fail_closed)
            .await?;
        retentions.push(GcRetention::ExactCids(exact_cids));
        retentions.extend(
            options
                .retained_roots
                .iter()
                .cloned()
                .map(GcRetention::root),
        );
        retentions.extend(options.retentions.iter().cloned());

        let mut planner =
            GcSweepPlanner::new(&surviving_pins, &retentions, self.bounds, self.policy);
        while let Some(cid) = planner.next_lookup() {
            if fail_closed && let Some(blocker) = planner.first_blocker() {
                return Err(retire_error_from_blocker(blocker.clone()));
            }
            let outcome = match select_biased(
                pin!(self.cancel.cancelled()),
                pin!(self.store.get_object(&cid)),
            )
            .await
            {
                Either::First(()) => return Err(RetireError::ShutDown),
                Either::Second(Ok(raw)) => {
                    match verify_and_decode_envelope(&cid, &raw, &self.bounds, self.policy) {
                        Ok(envelope) => Ok(Some(Cow::Owned(envelope))),
                        Err(ObjectError::CidMismatch { expected, actual }) => {
                            return Err(RetireError::LocalStore(
                                LocalStoreError::CorruptLocalData(format!(
                                    "local object CID mismatch: expected {expected}, actual {actual}"
                                )),
                            ));
                        }
                        Err(err) => Err(err),
                    }
                }
                Either::Second(Err(LocalStoreError::UnavailableLocally)) => Ok(None),
                Either::Second(Err(err)) => return Err(RetireError::LocalStore(err)),
            };
            planner
                .record_envelope(&cid, outcome)
                .map_err(|GcPlanError { at, error }| RetireError::Object {
                    cid: at,
                    source: error,
                })?;
        }
        if fail_closed && let Some(blocker) = planner.first_blocker() {
            return Err(retire_error_from_blocker(blocker.clone()));
        }

        Ok(RetentionMark {
            planner,
            roots_to_unpin,
            unclaimed_holdings,
            tracked_complete,
        })
    }
}
