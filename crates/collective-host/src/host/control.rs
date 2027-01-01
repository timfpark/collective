//! Stage 2 root tracking, replication control, and diagnostics.

use collective_object::Cid;
use collective_runtime::CancellationToken;
use collective_storage::{CompletenessStatus, LocalStoreError};

use crate::replication::{
    AnnounceRootOutcome, CompletenessCheckError, HostProtocolStateDiagnostics,
    ReconciliationReport, ReplicationCancel, ReplicationError, ReplicationObserver,
    ReplicationStats, evaluate_durable_completeness,
};

use super::Host;

impl Host {
    /// Attach a local diagnostic sink before starting the background loop.
    /// Returns false if the running loop already shares the engine.
    #[must_use]
    pub fn observe_replication(&mut self, observer: Box<ReplicationObserver>) -> bool {
        let Some(engine) = std::sync::Arc::get_mut(&mut self.replication_engine) else {
            return false;
        };
        engine.observer = Some(observer);
        true
    }

    /// Install a diagnostic-only deferral before startup. The ordinary
    /// replication observer remains output-only, even during a trial.
    #[cfg(feature = "replication-trial")]
    #[must_use]
    pub fn set_diagnostic_deferral(
        &mut self,
        deferral: Box<dyn crate::replication::DiagnosticDeferral>,
    ) -> bool {
        let Some(engine) = std::sync::Arc::get_mut(&mut self.replication_engine) else {
            return false;
        };
        if engine.repair_trial.is_some() {
            return false;
        }
        engine.deferral = Some(deferral);
        true
    }

    /// Install a bounded repair trial before startup, never alongside the
    /// diagnostic that knows why peers are absent.
    #[cfg(feature = "replication-trial")]
    #[must_use]
    pub fn set_repair_trial(&mut self, trial: Box<dyn crate::replication::RepairTrial>) -> bool {
        let Some(engine) = std::sync::Arc::get_mut(&mut self.replication_engine) else {
            return false;
        };
        if engine.deferral.is_some() {
            return false;
        }
        engine.repair_trial = Some(trial);
        true
    }

    /// Explicitly track bare `root_cid` for Stage 2 replication, repair, and
    /// `OP_LIST_ROOTS` advertisement, waking the background reconciliation loop
    /// when newly added.
    ///
    /// Acts as an explicit local opt-in: when accepted, clears any prior local
    /// retirement suppression recorded for `root_cid` (leaving suppression
    /// intact if rejected due to full capacity or an unverifiable CID).
    ///
    /// Returns `true` if `root_cid` is now tracked (or was already tracked),
    /// or `false` if `root_cid` is unverifiable under the active
    /// [`collective_object::FormatPolicy`] or the configured `max_tracked_roots` ceiling is full.
    pub fn track_root(&self, root_cid: Cid) -> bool {
        self.control_state.track_root(root_cid, true)
    }

    /// Stop tracking bare `root_cid` (and clear any volunteer flag for it)
    /// without adding a local retirement-suppression entry.
    ///
    /// To both release tracking and suppress automatic re-admission from peer
    /// lists and inbound announcements, retire the root via
    /// [`Self::retire_root`] / [`Self::retire_roots`].
    ///
    /// Returns `true` if `root_cid` was previously tracked.
    pub fn untrack_root(&self, root_cid: &Cid) -> bool {
        self.control_state.untrack_root(root_cid)
    }

    /// Return all currently tracked bare root [`Cid`]s in canonical sorted
    /// unsigned-byte lexicographic order.
    #[must_use]
    pub fn tracked_roots(&self) -> Vec<Cid> {
        self.control_state.tracked_roots_snapshot()
    }

    /// Return the enforced tracked-root capacity ceiling for this host
    /// (`<= MAX_TRACKED_ROOTS_LIMIT`), guaranteeing every accepted tracked
    /// root is advertised in `OP_LIST_ROOTS`.
    #[must_use]
    pub fn max_tracked_roots(&self) -> usize {
        self.control_state.max_tracked_roots()
    }

    /// Return all deliberately retired bare root [`Cid`]s currently held in
    /// this host's bounded local re-admission suppression table in canonical
    /// sorted unsigned-byte lexicographic order.
    ///
    /// Suppressed roots are ignored during peer `OP_LIST_ROOTS` discovery and
    /// rejected on inbound `OP_ANNOUNCE_ROOT` hints until an explicit local
    /// opt-in (`track_root`, `volunteer_root`, `announce_root`, or
    /// auto-tracked publication). Existing suppression entries are never
    /// silently evicted; deliberate retirement fails with
    /// [`crate::RetireError::RetiredRootsFull`] if the configured `max_retired_roots`
    /// budget cannot accommodate the deduplicated batch.
    #[must_use]
    pub fn retired_roots(&self) -> Vec<Cid> {
        self.control_state.retired_roots_snapshot()
    }

    /// Return the enforced capacity ceiling for this host's local
    /// retirement-suppression table.
    #[must_use]
    pub fn max_retired_roots(&self) -> usize {
        self.control_state.max_retired_roots()
    }

    /// Explicitly volunteer spare local storage capacity for bare `root_cid`
    /// (also adding `root_cid` to [`Self::tracked_roots`], clearing any prior
    /// local retirement suppression when accepted, and waking the background
    /// reconciliation loop).
    ///
    /// Volunteered roots are pulled and flushed to durable storage within
    /// budget even when `>= k_target` remote peers already hold copies.
    ///
    /// Returns `true` if accepted, or `false` if unverifiable or at capacity.
    pub fn volunteer_root(&self, root_cid: Cid) -> bool {
        self.control_state.volunteer_root(root_cid, true)
    }

    /// Remove spare-capacity volunteering for `root_cid` while leaving it in
    /// [`Self::tracked_roots`].
    ///
    /// Returns `true` if `root_cid` was previously volunteered.
    pub fn unvolunteer_root(&self, root_cid: &Cid) -> bool {
        self.control_state.unvolunteer_root(root_cid)
    }

    /// Return all currently volunteered bare root [`Cid`]s in canonical sorted
    /// unsigned-byte lexicographic order.
    #[must_use]
    pub fn volunteered_roots(&self) -> Vec<Cid> {
        self.control_state.volunteered_roots_snapshot()
    }

    /// Explicitly track bare `root_cid` locally (clearing any prior local
    /// retirement suppression when accepted) and broadcast advisory
    /// `OP_ANNOUNCE_ROOT(root_cid)` notifications to all configured remote
    /// peers so online hosts promptly discover flushed new editions (e.g.
    /// `R2`, `C2`, or outer `E2`) and pull only missing objects (ADR 0006,
    /// ADR 0008, ADR 0013).
    ///
    /// # Errors
    ///
    /// Returns [`ReplicationError::ShutDown`] if the host is shut down,
    /// [`ReplicationError::Object`] if `root_cid` is unverifiable under the
    /// active [`collective_object::FormatPolicy`], [`ReplicationError::TrackedRootsFull`] if the
    /// tracked-root table is full (without clearing retirement suppression or
    /// broadcasting), or [`ReplicationError::Cancelled`] on cancellation.
    pub async fn announce_root(
        &self,
        root_cid: &Cid,
    ) -> Result<AnnounceRootOutcome, ReplicationError> {
        if self.is_shut_down() {
            return Err(ReplicationError::ShutDown);
        }
        let cancel = ReplicationCancel::host_only(self.tasks.cancellation_token().child_token());
        self.replication_engine
            .announce_root(root_cid, &cancel)
            .await
    }

    /// Track and announce bare `root_cid` bound to both [`Host::shutdown`] and
    /// an explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ReplicationError`] variants as
    /// [`Self::announce_root`].
    pub async fn announce_root_with_cancel(
        &self,
        root_cid: &Cid,
        caller_cancel: CancellationToken,
    ) -> Result<AnnounceRootOutcome, ReplicationError> {
        if self.is_shut_down() {
            return Err(ReplicationError::ShutDown);
        }
        let cancel = ReplicationCancel::combined(
            self.tasks.cancellation_token().child_token(),
            caller_cancel,
        );
        self.replication_engine
            .announce_root(root_cid, &cancel)
            .await
    }

    /// Execute one synchronous Stage 2 blind Merkle DAG replication and repair
    /// pass across tracked roots (and peer root discovery when enabled),
    /// serialized against any running background pass.
    ///
    /// # Errors
    ///
    /// Returns [`ReplicationError::ShutDown`], [`ReplicationError::Cancelled`],
    /// [`ReplicationError::Object`], or [`ReplicationError::LocalStore`].
    pub async fn reconcile_once(&self) -> Result<ReconciliationReport, ReplicationError> {
        if self.is_shut_down() {
            return Err(ReplicationError::ShutDown);
        }
        let cancel = ReplicationCancel::host_only(self.tasks.cancellation_token().child_token());
        self.replication_engine.reconcile_once(&cancel).await
    }

    /// Execute one Stage 2 replication and repair pass bound to both
    /// [`Host::shutdown`] and an explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ReplicationError`] variants as
    /// [`Self::reconcile_once`].
    pub async fn reconcile_once_with_cancel(
        &self,
        caller_cancel: CancellationToken,
    ) -> Result<ReconciliationReport, ReplicationError> {
        if self.is_shut_down() {
            return Err(ReplicationError::ShutDown);
        }
        let cancel = ReplicationCancel::combined(
            self.tasks.cancellation_token().child_token(),
            caller_cancel,
        );
        self.replication_engine.reconcile_once(&cancel).await
    }

    /// Evaluate whether this host currently holds a verified, **crash-durable
    /// (flushed)** complete copy of the Merkle DAG rooted at bare `root_cid`,
    /// walking strictly visible [`collective_object::ObjectEnvelope::links`] without decryption
    /// keys (ADR 0003, ADR 0005, ADR 0009).
    ///
    /// Returns [`CompletenessStatus::UnknownChildren`] whenever an intact
    /// reachable object declares an unfamiliar [`collective_object::EnvelopeVersion`] (refusing
    /// to claim a complete copy per ADR 0003).
    ///
    /// # Errors
    ///
    /// Returns [`LocalStoreError`] on local I/O failure.
    pub async fn root_completeness(
        &self,
        root_cid: &Cid,
    ) -> Result<CompletenessStatus, LocalStoreError> {
        match evaluate_durable_completeness(
            &*self.store,
            root_cid,
            &self.config.bounds,
            self.config.policy,
            None,
        )
        .await
        {
            Ok(status) => Ok(status),
            Err(CompletenessCheckError::LocalStore(err)) => Err(err),
            Err(CompletenessCheckError::Cancelled) => {
                unreachable!("root_completeness does not pass a cancellation token")
            }
        }
    }

    /// Return exact deterministic per-host in-memory protocol state
    /// diagnostics (`state_bytes`, `index_entries`) for ADR 0008 Hosting Cost
    /// reporting.
    #[must_use]
    pub fn protocol_state_diagnostics(&self) -> HostProtocolStateDiagnostics {
        let known = self.known_peers();
        self.control_state.diagnostics(&known)
    }

    /// Return cumulative Stage 2 replication and repair telemetry recorded on
    /// this host.
    #[must_use]
    pub fn replication_stats(&self) -> ReplicationStats {
        self.control_state.stats_snapshot()
    }

    /// Return the most recent non-cancellation [`ReplicationError`] recorded
    /// by a manual or background reconciliation pass, or `None` if no pass has
    /// failed since the last successful pass.
    #[must_use]
    pub fn last_replication_error(&self) -> Option<ReplicationError> {
        self.control_state.last_error_snapshot()
    }
}
