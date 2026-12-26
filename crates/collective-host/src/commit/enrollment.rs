//! ADR 0013 history-withholding reader enrollment guard on [`Host`].
//!
//! Enforces the exact ADR 0013 membership-only update rule for private and
//! capability-encrypted committed editions (`E_k -> C_k -> R_k`):
//! - Rewrapping `E_k -> E_k'` over existing `(C_k, K_{C_k})` is permitted
//!   **only** when every transitively reachable [`CommitParentRef::Keyed`]
//!   ancestor of `C_k` is authorized for newly enrolled readers (trivially
//!   true when `C_k` has no `Keyed` parents, or when the collection's access
//!   policy explicitly grants all reachable keyed history).
//! - When pre-join history must be withheld and any transitively reachable
//!   [`CommitParentRef::Keyed`] ancestor is unauthorized — or an intermediate
//!   `Keyed` ancestor cannot be inspected locally (failing closed) — the guard
//!   either:
//!   1. Authors a fresh encrypted [`Commit`] `C_{k+1}` (under a fresh random
//!      `K_{C_{k+1}}`, `compression = none`) over the **unchanged** `data_root`
//!      `R_k` with `parents = [CommitParentRef::Bare { cid: C_k }]` and wraps
//!      `(C_{k+1}, K_{C_{k+1}})` in `E_{k+1}`; **or**
//!   2. Rejects enrollment with
//!      [`EnrollmentError::HistoryWithholdingRequired`], leaving `LocalStore`
//!      untouched.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::pin::pin;

use collective_object::{
    Cid, Commit, CommitAuthor, CommitParentRef, CompressionCodec, ObjectError, ObjectKey,
    ObjectRef, decode_access_envelope_object, decode_commit_object_for_parent_ref,
    decode_commit_object_for_ref, decode_object_for_ref,
};
use collective_runtime::{Either, select_biased};
use collective_storage::LocalStoreError;

use crate::commit::{
    CommitOptions, DEFAULT_MAX_HISTORY_WALK_COMMITS, PendingLocalCommitTip, PublishedCommit,
    build_local_tip_mutations,
};
use crate::host::{
    AccessGrantResolver, Host, ObjectEncryption, PublishAccessEnvelope, PublishError,
    PublishedAccessEnvelope, RollbackFailure, dedup_cids,
};
use crate::peer::validate_cid_verifiable;

/// Action taken by the ADR 0013 history-withholding enrollment guard when at
/// least one transitively reachable [`CommitParentRef::Keyed`] ancestor of
/// `C_k` is unauthorized (or cannot be inspected locally).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UnauthorizedHistoryAction {
    /// Reject enrollment without mutating `LocalStore`, returning
    /// [`EnrollmentError::HistoryWithholdingRequired`].
    Reject,
    /// Author a fresh encrypted [`Commit`] `C_{k+1}` (under a fresh random
    /// `K_{C_{k+1}}`, `compression = none`) over the unchanged `data_root`
    /// `R_k` with `parents = [CommitParentRef::Bare { cid: C_k }]`, wrap
    /// `(C_{k+1}, K_{C_{k+1}})` in `E_{k+1}`, pin and record the pending local
    /// tip, and flush atomically.
    AuthorBareParentCommit {
        /// Optional strictly advisory timestamp for `C_{k+1}` (never read from
        /// host wall clock).
        committed_at: Option<u64>,
        /// Bounded UTF-8 commit message for `C_{k+1}`.
        message: String,
        /// Optional author attribution for `C_{k+1}`.
        author: Option<CommitAuthor>,
    },
}

/// Policy governing whether newly enrolled readers may inherit historical
/// [`CommitParentRef::Keyed`] capabilities reachable from `C_k` (ADR 0013).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EnrollmentHistoryPolicy {
    /// Newly enrolled readers are explicitly authorized to read every retained
    /// keyed commit ancestor transitively reachable from `C_k`.
    ///
    /// Permits direct membership-only rewrapping (`E_k -> E_k'`) without
    /// altering `C_k` or `R_k` even when historical ancestors are locally
    /// unretained, while still validating locally retained keyed ancestors
    /// against confidentiality downgrades and codec/integrity faults and
    /// failing closed with [`EnrollmentError::InspectionLimitExceeded`] if
    /// `max_ancestors_checked` is exhausted before all reachable keyed
    /// ancestors are validated or confirmed unavailable locally.
    GrantAllReachableKeyedHistory,
    /// Newly enrolled readers are authorized to read **only** keyed historical
    /// commits listed in `authorized_ancestors` (an empty set withholds all
    /// pre-join keyed history).
    ///
    /// Fails closed whenever any transitively reachable
    /// [`CommitParentRef::Keyed`] ancestor is absent from
    /// `authorized_ancestors` or cannot be inspected locally within
    /// `max_ancestors_checked`.
    WithholdUnauthorizedHistory {
        /// Explicit allowlist of historical commit CIDs whose keyed
        /// capabilities are authorized for newly enrolled readers.
        authorized_ancestors: BTreeSet<Cid>,
        /// Enforcement action when an unauthorized or unverified keyed
        /// ancestor is found.
        on_unauthorized: UnauthorizedHistoryAction,
    },
}

impl EnrollmentHistoryPolicy {
    /// Explicitly authorize newly enrolled readers to access all transitively
    /// reachable keyed commit history from `C_k`.
    #[must_use]
    pub const fn grant_all_reachable_keyed_history() -> Self {
        Self::GrantAllReachableKeyedHistory
    }

    /// Withhold all pre-join keyed commit history and **reject** enrollment if
    /// `C_k` carries any [`CommitParentRef::Keyed`] parent.
    #[must_use]
    pub const fn withhold_all_reject() -> Self {
        Self::WithholdUnauthorizedHistory {
            authorized_ancestors: BTreeSet::new(),
            on_unauthorized: UnauthorizedHistoryAction::Reject,
        }
    }

    /// Withhold all pre-join keyed commit history and automatically author a
    /// fresh encrypted `Bare`-parent commit `C_{k+1}` over unchanged `R_k`
    /// whenever `C_k` carries any [`CommitParentRef::Keyed`] parent.
    #[must_use]
    pub fn withhold_all_author_bare_parent(
        committed_at: Option<u64>,
        message: impl Into<String>,
        author: Option<CommitAuthor>,
    ) -> Self {
        Self::WithholdUnauthorizedHistory {
            authorized_ancestors: BTreeSet::new(),
            on_unauthorized: UnauthorizedHistoryAction::AuthorBareParentCommit {
                committed_at,
                message: message.into(),
                author,
            },
        }
    }

    /// Allow membership-only rewrapping only if every transitively reachable
    /// [`CommitParentRef::Keyed`] ancestor belongs to `authorized_ancestors`;
    /// otherwise apply `on_unauthorized`.
    #[must_use]
    pub fn withhold_unless_authorized(
        authorized_ancestors: impl IntoIterator<Item = Cid>,
        on_unauthorized: UnauthorizedHistoryAction,
    ) -> Self {
        Self::WithholdUnauthorizedHistory {
            authorized_ancestors: authorized_ancestors.into_iter().collect(),
            on_unauthorized,
        }
    }
}

/// Options controlling [`Host::enroll_commit_readers`] and
/// [`Host::enroll_commit_readers_via_envelope`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EnrollmentOptions {
    /// Policy governing historical [`CommitParentRef::Keyed`] capabilities
    /// reachable from `C_k`. Defaults to
    /// [`EnrollmentHistoryPolicy::withhold_all_reject`] (fail-closed by
    /// default).
    pub history_policy: EnrollmentHistoryPolicy,
    /// Optional override for pinning the stored outer envelope (and commit)
    /// CID. When `None`, inherits [`crate::HostConfig::pin_published_roots`].
    pub pin_roots: Option<bool>,
    /// Whether to record the pending local tip in
    /// [`crate::commit::LOCAL_COMMITS_NAMESPACE`] (`collection.local_commits`)
    /// atomically on flush (defaults to `true`).
    pub record_local_tip: bool,
    /// Optional explicit scope key under
    /// [`crate::commit::LOCAL_COMMITS_NAMESPACE`].
    pub local_tip_key: Option<Vec<u8>>,
    /// Hard upper bound on transitively reachable `Keyed` ancestors inspected
    /// before failing closed (defaults to
    /// [`DEFAULT_MAX_HISTORY_WALK_COMMITS`]).
    pub max_ancestors_checked: usize,
}

impl Default for EnrollmentOptions {
    fn default() -> Self {
        Self::new(EnrollmentHistoryPolicy::withhold_all_reject())
    }
}

impl EnrollmentOptions {
    /// Construct [`EnrollmentOptions`] with an explicit
    /// [`EnrollmentHistoryPolicy`].
    #[must_use]
    pub const fn new(history_policy: EnrollmentHistoryPolicy) -> Self {
        Self {
            history_policy,
            pin_roots: None,
            record_local_tip: true,
            local_tip_key: None,
            max_ancestors_checked: DEFAULT_MAX_HISTORY_WALK_COMMITS,
        }
    }

    /// Explicitly enable or disable pinning of the stored envelope/commit
    /// root(s).
    #[must_use]
    pub const fn with_pin_roots(mut self, pin: bool) -> Self {
        self.pin_roots = Some(pin);
        self
    }

    /// Enable or disable pending-local-tip recording in
    /// [`crate::commit::LOCAL_COMMITS_NAMESPACE`].
    #[must_use]
    pub const fn with_record_local_tip(mut self, record: bool) -> Self {
        self.record_local_tip = record;
        self
    }

    /// Set the explicit scope key used under
    /// [`crate::commit::LOCAL_COMMITS_NAMESPACE`] (implicitly enables
    /// `record_local_tip`).
    #[must_use]
    pub fn with_local_tip_key(mut self, key: impl Into<Vec<u8>>) -> Self {
        self.record_local_tip = true;
        self.local_tip_key = Some(key.into());
        self
    }

    /// Set the maximum number of transitively reachable `Keyed` ancestors
    /// inspected before failing closed.
    #[must_use]
    pub const fn with_max_ancestors_checked(mut self, limit: usize) -> Self {
        self.max_ancestors_checked = limit;
        self
    }
}

/// Durable outcome returned by [`Host::enroll_commit_readers`] and
/// [`Host::enroll_commit_readers_via_envelope`] after `LocalStore::flush()`
/// succeeds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EnrollmentOutcome {
    /// Safe membership-only rewrap (`E_k -> E_k'`): neither `C_k` nor `R_k`
    /// changed CID; only the new `AccessEnvelope` `E_k'` was written.
    Rewrapped {
        /// Unchanged keyed [`Commit`] reference `(C_k, K_{C_k})`.
        commit_ref: ObjectRef,
        /// Validated unchanged [`Commit`] entity `C_k`.
        commit: Commit,
        /// Newly stored [`PublishedAccessEnvelope`] `E_k'` wrapping `C_k`.
        access_envelope: PublishedAccessEnvelope,
        /// Pending local tip recorded in `collection.local_commits`, if
        /// enabled.
        pending_tip: Option<(Vec<u8>, PendingLocalCommitTip)>,
        /// Number of objects written (`1`).
        objects_written: usize,
        /// Raw stored bytes of `E_k'` written to `LocalStore`.
        bytes_written: u64,
    },
    /// History-withholding fresh commit (`E_{k+1} -> C_{k+1} -> R_k`): authored
    /// a fresh encrypted commit `C_{k+1}` under a new random `K_{C_{k+1}}`
    /// pointing to the unchanged `data_root` `R_k` with
    /// `parents = [CommitParentRef::Bare { cid: C_k }]`, wrapped in `E_{k+1}`.
    FreshBareParentCommit {
        /// Bare [`Cid`] of the superseded commit `C_k` (referenced strictly via
        /// [`CommitParentRef::Bare`] in `C_{k+1}`).
        previous_commit_cid: Cid,
        /// Newly persisted `C_{k+1}` and its wrapping `E_{k+1}` (`2` objects).
        published: PublishedCommit,
    },
}

impl EnrollmentOutcome {
    /// Return the active keyed commit [`ObjectRef`] (`C_k` on rewrap, or
    /// `C_{k+1}` on fresh commit).
    #[must_use]
    pub const fn commit_ref(&self) -> &ObjectRef {
        match self {
            Self::Rewrapped { commit_ref, .. } => commit_ref,
            Self::FreshBareParentCommit { published, .. } => &published.commit_ref,
        }
    }

    /// Return the active validated [`Commit`] (`C_k` or `C_{k+1}`).
    #[must_use]
    pub const fn commit(&self) -> &Commit {
        match self {
            Self::Rewrapped { commit, .. } => commit,
            Self::FreshBareParentCommit { published, .. } => &published.commit,
        }
    }

    /// Return the newly stored outer [`PublishedAccessEnvelope`] (`E_k'` or
    /// `E_{k+1}`).
    #[must_use]
    pub fn access_envelope(&self) -> &PublishedAccessEnvelope {
        match self {
            Self::Rewrapped {
                access_envelope, ..
            } => access_envelope,
            Self::FreshBareParentCommit { published, .. } => published
                .access_envelope
                .as_ref()
                .expect("FreshBareParentCommit always writes an AccessEnvelope"),
        }
    }

    /// Return the outer bare target [`Cid`] (`E_k'` or `E_{k+1}`).
    #[must_use]
    pub fn target_cid(&self) -> &Cid {
        &self.access_envelope().cid
    }

    /// Return `true` if membership was updated via rewrapping `E_k -> E_k'`
    /// without authoring a new commit.
    #[must_use]
    pub const fn is_rewrapped(&self) -> bool {
        matches!(self, Self::Rewrapped { .. })
    }

    /// Return `true` if a fresh `Bare`-parent commit `C_{k+1}` was authored to
    /// withhold unauthorized keyed history.
    #[must_use]
    pub const fn is_fresh_commit(&self) -> bool {
        matches!(self, Self::FreshBareParentCommit { .. })
    }

    /// Return the number of newly stored objects (`1` for rewrap, `2` for
    /// fresh commit + envelope).
    #[must_use]
    pub const fn objects_written(&self) -> usize {
        match self {
            Self::Rewrapped {
                objects_written, ..
            } => *objects_written,
            Self::FreshBareParentCommit { published, .. } => published.objects_written,
        }
    }

    /// Return the total raw stored bytes written to `LocalStore`.
    #[must_use]
    pub const fn bytes_written(&self) -> u64 {
        match self {
            Self::Rewrapped { bytes_written, .. } => *bytes_written,
            Self::FreshBareParentCommit { published, .. } => published.bytes_written,
        }
    }
}

/// Typed error returned by [`Host::enroll_commit_readers`] and
/// [`Host::enroll_commit_readers_via_envelope`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EnrollmentError {
    /// The host has been shut down.
    ShutDown,
    /// ADR 0013 history-withholding guard rejected direct rewrapping `E_k ->
    /// E_k'` because at least one transitively reachable
    /// [`CommitParentRef::Keyed`] ancestor is unauthorized or could not be
    /// inspected locally (`LocalStore` was left untouched).
    HistoryWithholdingRequired {
        /// Bare [`Cid`] of `C_k` whose rewrap was blocked.
        commit_cid: Cid,
        /// Canonically sorted bare [`Cid`]s of transitively reachable `Keyed`
        /// ancestors absent from `authorized_ancestors`.
        unauthorized_keyed_ancestors: Vec<Cid>,
        /// Canonically sorted bare [`Cid`]s of authorized `Keyed` ancestors
        /// whose own parents could not be inspected locally (unavailable or
        /// exceeded `max_ancestors_checked`, failing closed).
        unverified_keyed_ancestors: Vec<Cid>,
    },
    /// Ancestor validation stopped before completing because
    /// [`EnrollmentOptions::max_ancestors_checked`] was exhausted under
    /// [`EnrollmentHistoryPolicy::GrantAllReachableKeyedHistory`], leaving
    /// unchecked `Keyed` ancestors that could not be verified against
    /// confidentiality downgrades or codec faults (`LocalStore` was left
    /// untouched).
    InspectionLimitExceeded {
        /// Bare [`Cid`] of `C_k` whose rewrap was blocked.
        commit_cid: Cid,
        /// Hard ancestor inspection bound that was reached.
        max_ancestors_checked: usize,
        /// Canonically sorted bare [`Cid`]s of queued `Keyed` ancestors skipped
        /// without lookup after exhausting `max_ancestors_checked`.
        unchecked_keyed_ancestors: Vec<Cid>,
    },
    /// Validation, decoding, permission, key-in-plaintext, confidentiality
    /// downgrade, or encoding failed on object `cid`.
    Object {
        /// Bare [`Cid`] associated with the failure.
        cid: Cid,
        /// Underlying [`ObjectError`].
        source: ObjectError,
    },
    /// Local storage lookup, write, pin, metadata update, or flush failed (all
    /// newly inserted state cleanly rolled back).
    LocalStore(LocalStoreError),
    /// Persisting or flushing failed and one or more rollback cleanup steps
    /// also failed.
    IncompleteRollback {
        /// Original [`LocalStoreError`].
        source: LocalStoreError,
        /// Failed cleanup steps.
        cleanup_errors: Vec<RollbackFailure>,
    },
}

impl fmt::Display for EnrollmentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ShutDown => f.write_str("cannot enroll readers: host is shut down"),
            Self::HistoryWithholdingRequired {
                commit_cid,
                unauthorized_keyed_ancestors,
                unverified_keyed_ancestors,
            } => write!(
                f,
                "cannot rewrap commit {commit_cid} without withholding pre-join history: {} unauthorized and {} unverified keyed ancestor(s)",
                unauthorized_keyed_ancestors.len(),
                unverified_keyed_ancestors.len()
            ),
            Self::InspectionLimitExceeded {
                commit_cid,
                max_ancestors_checked,
                unchecked_keyed_ancestors,
            } => write!(
                f,
                "cannot validate keyed ancestors of commit {commit_cid}: inspection budget {max_ancestors_checked} exhausted with {} unchecked keyed ancestor(s)",
                unchecked_keyed_ancestors.len()
            ),
            Self::Object { cid, source } => {
                write!(
                    f,
                    "commit enrollment object validation error at {cid}: {source}"
                )
            }
            Self::LocalStore(err) => write!(f, "local store error during reader enrollment: {err}"),
            Self::IncompleteRollback {
                source,
                cleanup_errors,
            } => write!(
                f,
                "local store error during reader enrollment ({source}); rollback incomplete with {} cleanup failure(s)",
                cleanup_errors.len()
            ),
        }
    }
}

impl std::error::Error for EnrollmentError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ShutDown
            | Self::HistoryWithholdingRequired { .. }
            | Self::InspectionLimitExceeded { .. } => None,
            Self::Object { source, .. } => Some(source),
            Self::LocalStore(err) | Self::IncompleteRollback { source: err, .. } => Some(err),
        }
    }
}

struct AncestorInspection {
    unauthorized: Vec<Cid>,
    unavailable: Vec<Cid>,
    budget_exhausted: Vec<Cid>,
}

fn map_local_enrollment_decode(cid: &Cid, source: ObjectError) -> EnrollmentError {
    match source {
        ObjectError::CidMismatch { expected, actual } => {
            EnrollmentError::LocalStore(LocalStoreError::CorruptLocalData(format!(
                "local object CID mismatch: expected {expected}, actual {actual}"
            )))
        }
        other => EnrollmentError::Object {
            cid: cid.clone(),
            source: other,
        },
    }
}

fn map_publish_error(cid: &Cid, err: PublishError) -> EnrollmentError {
    match err {
        PublishError::ShutDown => EnrollmentError::ShutDown,
        PublishError::Object(source) => EnrollmentError::Object {
            cid: cid.clone(),
            source,
        },
        PublishError::LocalStore(err) => EnrollmentError::LocalStore(err),
        PublishError::IncompleteRollback {
            source,
            cleanup_errors,
        } => EnrollmentError::IncompleteRollback {
            source,
            cleanup_errors,
        },
        PublishError::TrackedRootsFull { .. } => {
            unreachable!("offline enrollment never auto-tracks roots")
        }
    }
}

impl Host {
    /// Strictly offline ADR 0013 guarded reader enrollment (`0` peer traffic,
    /// zero wall-clock reads, zero automatic `OP_LIST_ROOTS` advertisement):
    ///
    /// Inspects `commit_ref` (`C_k`) locally and enforces
    /// [`EnrollmentOptions::history_policy`] across every transitively
    /// reachable [`CommitParentRef::Keyed`] ancestor of `C_k`:
    /// - If safe to rewrap, writes only a new `AccessEnvelope` `E_k'` wrapping
    ///   the unchanged `(C_k, K_{C_k})` (`R_k` and `C_k` stay unchanged).
    /// - Otherwise applies [`UnauthorizedHistoryAction`]: either rejects with
    ///   [`EnrollmentError::HistoryWithholdingRequired`] (leaving `LocalStore`
    ///   untouched) or authors a fresh encrypted commit `C_{k+1}` under a new
    ///   random `K_{C_{k+1}}` (`compression = none`) pointing to the unchanged
    ///   `data_root` `R_k` with `parents = [CommitParentRef::Bare { cid: C_k }]`
    ///   and wraps it in `E_{k+1}`.
    ///
    /// # Errors
    ///
    /// Returns [`EnrollmentError`] on shutdown, blocked history withholding,
    /// non-keyed commit, confidentiality downgrade, invalid commit/envelope,
    /// or `LocalStore` failure.
    pub async fn enroll_commit_readers(
        &self,
        commit_ref: &ObjectRef,
        new_envelope: PublishAccessEnvelope,
        options: &EnrollmentOptions,
    ) -> Result<EnrollmentOutcome, EnrollmentError> {
        if self.is_shut_down() {
            return Err(EnrollmentError::ShutDown);
        }
        let _write_permit = self
            .acquire_storage_write_permit()
            .await
            .map_err(|err| map_publish_error(commit_ref.cid(), err))?;
        self.enroll_commit_readers_locked(commit_ref, new_envelope, options)
            .await
    }

    /// Strictly offline ADR 0013 guarded reader enrollment starting from an
    /// existing `AccessEnvelope` CID (`E_k`) unwrapped locally via `resolver`.
    ///
    /// # Errors
    ///
    /// Returns the same [`EnrollmentError`] variants as
    /// [`Self::enroll_commit_readers`] (including
    /// [`ObjectError::MissingPermission`] if `resolver` cannot unwrap `E_k`).
    pub async fn enroll_commit_readers_via_envelope(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        new_envelope: PublishAccessEnvelope,
        options: &EnrollmentOptions,
    ) -> Result<EnrollmentOutcome, EnrollmentError> {
        if self.is_shut_down() {
            return Err(EnrollmentError::ShutDown);
        }
        validate_cid_verifiable(envelope_cid, self.config.policy).map_err(|source| {
            EnrollmentError::Object {
                cid: envelope_cid.clone(),
                source,
            }
        })?;

        let _write_permit = self
            .acquire_storage_write_permit()
            .await
            .map_err(|err| map_publish_error(envelope_cid, err))?;
        let host_cancel = self.tasks.cancellation_token();
        let raw_env = match select_biased(
            pin!(host_cancel.cancelled()),
            pin!(self.store.get_object(envelope_cid)),
        )
        .await
        {
            Either::First(()) => return Err(EnrollmentError::ShutDown),
            Either::Second(res) => res.map_err(EnrollmentError::LocalStore)?,
        };

        let (_, envelope) = decode_access_envelope_object(
            envelope_cid,
            &raw_env,
            1,
            &self.config.bounds,
            self.config.policy,
        )
        .map_err(|source| map_local_enrollment_decode(envelope_cid, source))?;

        let commit_ref = match resolver.resolve_envelope(&envelope).map_err(|source| {
            EnrollmentError::Object {
                cid: envelope_cid.clone(),
                source,
            }
        })? {
            Some(r) => {
                if !r.is_keyed() {
                    return Err(EnrollmentError::Object {
                        cid: envelope_cid.clone(),
                        source: ObjectError::MalformedEncoding {
                            detail: "access envelope resolver returned non-keyed ObjectRef",
                        },
                    });
                }
                if r.cid() != envelope.target_cid() {
                    return Err(EnrollmentError::Object {
                        cid: envelope_cid.clone(),
                        source: ObjectError::MalformedEncoding {
                            detail: "access envelope resolver returned ObjectRef for wrong target CID",
                        },
                    });
                }
                r
            }
            None => {
                return Err(EnrollmentError::Object {
                    cid: envelope_cid.clone(),
                    source: ObjectError::MissingPermission,
                });
            }
        };

        self.enroll_commit_readers_locked(&commit_ref, new_envelope, options)
            .await
    }

    async fn enroll_commit_readers_locked(
        &self,
        commit_ref: &ObjectRef,
        new_envelope: PublishAccessEnvelope,
        options: &EnrollmentOptions,
    ) -> Result<EnrollmentOutcome, EnrollmentError> {
        self.config
            .commit_bounds
            .validate()
            .map_err(|source| EnrollmentError::Object {
                cid: commit_ref.cid().clone(),
                source,
            })?;
        validate_cid_verifiable(commit_ref.cid(), self.config.policy).map_err(|source| {
            EnrollmentError::Object {
                cid: commit_ref.cid().clone(),
                source,
            }
        })?;
        if !commit_ref.is_keyed() {
            return Err(EnrollmentError::Object {
                cid: commit_ref.cid().clone(),
                source: ObjectError::MalformedEncoding {
                    detail: "reader enrollment requires an encrypted keyed Commit ObjectRef",
                },
            });
        }

        // 1. Load and verify C_k strictly from LocalStore (Steps 1-6,
        //    rejecting confidentiality downgrades via ReferenceCodecMismatch).
        let host_cancel = self.tasks.cancellation_token();
        let raw_commit = match select_biased(
            pin!(host_cancel.cancelled()),
            pin!(self.store.get_object(commit_ref.cid())),
        )
        .await
        {
            Either::First(()) => return Err(EnrollmentError::ShutDown),
            Either::Second(res) => res.map_err(EnrollmentError::LocalStore)?,
        };
        let (_decoded_commit, commit) = decode_commit_object_for_ref(
            commit_ref,
            &raw_commit,
            &self.config.bounds,
            &self.config.commit_bounds,
            self.config.policy,
        )
        .map_err(|source| map_local_enrollment_decode(commit_ref.cid(), source))?;

        // Verify data_root R_k is locally retained and passes Step 1-5 decode
        // (including confidentiality-downgrade rejection).
        validate_cid_verifiable(commit.data_root().cid(), self.config.policy).map_err(
            |source| EnrollmentError::Object {
                cid: commit.data_root().cid().clone(),
                source,
            },
        )?;
        let raw_data_root = match select_biased(
            pin!(host_cancel.cancelled()),
            pin!(self.store.get_object(commit.data_root().cid())),
        )
        .await
        {
            Either::First(()) => return Err(EnrollmentError::ShutDown),
            Either::Second(res) => res.map_err(EnrollmentError::LocalStore)?,
        };
        decode_object_for_ref(
            commit.data_root(),
            &raw_data_root,
            &self.config.bounds,
            self.config.policy,
        )
        .map_err(|source| map_local_enrollment_decode(commit.data_root().cid(), source))?;

        // 2. Validate locally retained keyed ancestors (including
        //    confidentiality-downgrade checks under GrantAllReachableKeyedHistory)
        //    and enforce ADR 0013's transitive history-withholding guard.
        let need_fresh_commit = self
            .check_enrollment_history(commit_ref, &commit, options)
            .await?;

        // 3a. Safe membership-only rewrap: E_k -> E_k' (C_k and R_k unchanged).
        let Some(action) = need_fresh_commit else {
            let (encoded_env, published_env) = self
                .encode_access_envelope(commit_ref, &new_envelope)
                .map_err(|source| EnrollmentError::Object {
                    cid: commit_ref.cid().clone(),
                    source,
                })?;

            let pin_roots = options.pin_roots.unwrap_or(self.config.pin_published_roots);
            let roots_to_pin = if pin_roots {
                dedup_cids([commit_ref.cid().clone(), published_env.cid.clone()])
            } else {
                Vec::new()
            };

            let (pending_tip, metadata_ops) = build_local_tip_mutations(
                commit_ref.cid(),
                Some(&published_env.cid),
                &[],
                options.record_local_tip,
                options.local_tip_key.as_deref(),
            );

            let bytes_written = encoded_env.raw_bytes().len() as u64;
            self.write_pin_metadata_and_flush_locked(&[encoded_env], &roots_to_pin, &metadata_ops)
                .await
                .map_err(|err| map_publish_error(&published_env.cid, err))?;

            return Ok(EnrollmentOutcome::Rewrapped {
                commit_ref: commit_ref.clone(),
                commit,
                access_envelope: published_env,
                pending_tip,
                objects_written: 1,
                bytes_written,
            });
        };

        // 3b. History-withholding fresh commit C_{k+1} over unchanged R_k with
        //     parents = [Bare(C_k)] under a fresh random K_{C_{k+1}}, wrapped
        //     in E_{k+1}.
        let UnauthorizedHistoryAction::AuthorBareParentCommit {
            committed_at,
            message,
            author,
        } = action
        else {
            unreachable!("Reject returned early above");
        };

        let fresh_commit = Commit::new(
            commit.data_root().clone(),
            vec![CommitParentRef::bare(commit_ref.cid().clone())],
            *committed_at,
            message.clone(),
            author.clone(),
            &self.config.commit_bounds,
        )
        .map_err(|source| EnrollmentError::Object {
            cid: commit_ref.cid().clone(),
            source,
        })?;

        let commit_opts = CommitOptions {
            encryption: Some(ObjectEncryption::Keyed),
            compression: CompressionCodec::NONE,
            access_envelope: Some(new_envelope),
            pin_roots: options.pin_roots,
            record_local_tip: options.record_local_tip,
            local_tip_key: options.local_tip_key.clone(),
            eager_revocation: false,
        };
        let published = self
            .persist_commit_locked(fresh_commit, ObjectEncryption::Keyed, &commit_opts)
            .await
            .map_err(|err| map_publish_error(commit_ref.cid(), err))?;

        Ok(EnrollmentOutcome::FreshBareParentCommit {
            previous_commit_cid: commit_ref.cid().clone(),
            published,
        })
    }

    /// Shared by enrollment and conflict resolution before releasing an
    /// existing capability to a reconciled roster. Caller holds the write gate.
    pub(crate) async fn check_enrollment_history<'a>(
        &self,
        commit_ref: &ObjectRef,
        commit: &Commit,
        options: &'a EnrollmentOptions,
    ) -> Result<Option<&'a UnauthorizedHistoryAction>, EnrollmentError> {
        let authorized_ancestors = match &options.history_policy {
            EnrollmentHistoryPolicy::GrantAllReachableKeyedHistory => None,
            EnrollmentHistoryPolicy::WithholdUnauthorizedHistory {
                authorized_ancestors,
                ..
            } => Some(authorized_ancestors),
        };
        let inspection = self
            .inspect_transitive_keyed_ancestors(
                commit_ref,
                commit,
                authorized_ancestors,
                options.max_ancestors_checked,
            )
            .await?;

        match &options.history_policy {
            EnrollmentHistoryPolicy::GrantAllReachableKeyedHistory => {
                if !inspection.budget_exhausted.is_empty() {
                    return Err(EnrollmentError::InspectionLimitExceeded {
                        commit_cid: commit_ref.cid().clone(),
                        max_ancestors_checked: options.max_ancestors_checked,
                        unchecked_keyed_ancestors: inspection.budget_exhausted,
                    });
                }
                Ok(None)
            }
            EnrollmentHistoryPolicy::WithholdUnauthorizedHistory {
                on_unauthorized, ..
            } => {
                let unverified: Vec<Cid> = inspection
                    .unavailable
                    .into_iter()
                    .chain(inspection.budget_exhausted)
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect();
                if inspection.unauthorized.is_empty() && unverified.is_empty() {
                    return Ok(None);
                }
                match on_unauthorized {
                    UnauthorizedHistoryAction::Reject => {
                        Err(EnrollmentError::HistoryWithholdingRequired {
                            commit_cid: commit_ref.cid().clone(),
                            unauthorized_keyed_ancestors: inspection.unauthorized,
                            unverified_keyed_ancestors: unverified,
                        })
                    }
                    action @ UnauthorizedHistoryAction::AuthorBareParentCommit { .. } => {
                        Ok(Some(action))
                    }
                }
            }
        }
    }

    async fn inspect_transitive_keyed_ancestors(
        &self,
        start_ref: &ObjectRef,
        start_commit: &Commit,
        authorized_ancestors: Option<&BTreeSet<Cid>>,
        max_ancestors_checked: usize,
    ) -> Result<AncestorInspection, EnrollmentError> {
        let mut seen_keys: BTreeMap<Cid, ObjectKey> = BTreeMap::new();
        if let Some(start_key) = start_ref.key() {
            seen_keys.insert(start_ref.cid().clone(), start_key.clone());
        }
        let mut queue: VecDeque<CommitParentRef> = start_commit
            .parents()
            .iter()
            .filter(|p| p.is_keyed())
            .cloned()
            .collect();
        let mut unauthorized: BTreeSet<Cid> = BTreeSet::new();
        let mut unavailable: BTreeSet<Cid> = BTreeSet::new();
        let mut budget_exhausted: BTreeSet<Cid> = BTreeSet::new();
        let mut inspected: usize = 0;

        let is_authorized = |cid: &Cid| -> bool {
            authorized_ancestors.is_none_or(|allowed| allowed.contains(cid))
        };

        let host_cancel = self.tasks.cancellation_token();

        while let Some(parent_ref) = queue.pop_front() {
            let parent_cid = parent_ref.cid().clone();
            let parent_key = parent_ref
                .key()
                .expect("queue only contains CommitParentRef::Keyed");
            if let Some(prev_key) = seen_keys.get(&parent_cid) {
                if prev_key != parent_key {
                    return Err(EnrollmentError::Object {
                        cid: parent_cid,
                        source: ObjectError::DecryptionFailed,
                    });
                }
                continue;
            }
            seen_keys.insert(parent_cid.clone(), parent_key.clone());

            validate_cid_verifiable(&parent_cid, self.config.policy).map_err(|source| {
                EnrollmentError::Object {
                    cid: parent_cid.clone(),
                    source,
                }
            })?;

            // Enforce the inspection budget before every ancestor lookup and
            // decode, including unauthorized ancestors.
            if inspected >= max_ancestors_checked {
                if is_authorized(&parent_cid) {
                    budget_exhausted.insert(parent_cid);
                } else {
                    unauthorized.insert(parent_cid);
                }
                while let Some(remaining) = queue.pop_front() {
                    let rem_cid = remaining.cid().clone();
                    let rem_key = remaining
                        .key()
                        .expect("queue only contains CommitParentRef::Keyed");
                    if let Some(prev_key) = seen_keys.get(&rem_cid) {
                        if prev_key != rem_key {
                            return Err(EnrollmentError::Object {
                                cid: rem_cid,
                                source: ObjectError::DecryptionFailed,
                            });
                        }
                        continue;
                    }
                    seen_keys.insert(rem_cid.clone(), rem_key.clone());
                    validate_cid_verifiable(&rem_cid, self.config.policy).map_err(|source| {
                        EnrollmentError::Object {
                            cid: rem_cid.clone(),
                            source,
                        }
                    })?;
                    if is_authorized(&rem_cid) {
                        budget_exhausted.insert(rem_cid);
                    } else {
                        unauthorized.insert(rem_cid);
                    }
                }
                break;
            }
            inspected = inspected.saturating_add(1);

            let lookup = match select_biased(
                pin!(host_cancel.cancelled()),
                pin!(self.store.get_object(&parent_cid)),
            )
            .await
            {
                Either::First(()) => return Err(EnrollmentError::ShutDown),
                Either::Second(res) => res,
            };

            match lookup {
                Ok(raw) => {
                    let (_, ancestor_commit) = decode_commit_object_for_parent_ref(
                        &parent_ref,
                        &raw,
                        &self.config.bounds,
                        &self.config.commit_bounds,
                        self.config.policy,
                    )
                    .map_err(|source| map_local_enrollment_decode(&parent_cid, source))?;
                    if is_authorized(&parent_cid) {
                        for grandparent in ancestor_commit.parents() {
                            if grandparent.is_keyed() {
                                queue.push_back(grandparent.clone());
                            }
                        }
                    } else {
                        unauthorized.insert(parent_cid);
                    }
                }
                Err(LocalStoreError::UnavailableLocally) => {
                    if is_authorized(&parent_cid) {
                        // Confirmed absent from LocalStore: permitted under
                        // GrantAllReachableKeyedHistory, fail-closed under
                        // WithholdUnauthorizedHistory.
                        unavailable.insert(parent_cid);
                    } else {
                        unauthorized.insert(parent_cid);
                    }
                }
                Err(err) => return Err(EnrollmentError::LocalStore(err)),
            }
        }

        Ok(AncestorInspection {
            unauthorized: unauthorized.into_iter().collect(),
            unavailable: unavailable.into_iter().collect(),
            budget_exhausted: budget_exhausted.into_iter().collect(),
        })
    }
}
