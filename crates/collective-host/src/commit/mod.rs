//! Schema-agnostic ADR 0013 immutable commit history orchestration, bounded
//! cycle-safe history walking, opt-in blind archival [`HistoryIndex`]
//! helpers, and history-withholding reader enrollment guards on [`Host`]
//! (ADRs 0001, 0002, 0003, 0009, 0010, 0012, and 0013).
//!
//! All commit operations preserve strict local-first, offline, blind-host, and
//! determinism invariants:
//! - **Exact visible-link invariant:** every stored [`Commit`] object exposes
//!   strictly `links == [data_root.cid()]`; historical `parents` live solely
//!   inside the opaque commit payload so retiring obsolete editions never
//!   breaks completeness of the current commit or leaks retired keys.
//! - **Strictly offline commit saves:** [`Host::write_commit`],
//!   [`Host::commit_edition`], [`Host::commit_eager_revocation`], and
//!   [`Host::enroll_commit_readers`] issue zero peer requests, perform zero
//!   wall-clock reads, pin roots when configured, record bare-CID pending
//!   local tips in [`LOCAL_COMMITS_NAMESPACE`] (`collection.local_commits`),
//!   flush atomically with rollback, and never auto-track or advertise roots
//!   in `OP_LIST_ROOTS` until explicit publication.
//! - **Private & capability-encrypted `E_i -> C_i -> R_i` composition:**
//!   encrypted commits mint fresh random per-commit keys (`K_Ci`) from the
//!   host's injected crypto RNG, default to `compression = none`, reject keys
//!   in plaintext (`ObjectError::KeyInPlaintext`), reject keyed-to-plaintext
//!   confidentiality downgrades (`ObjectError::ReferenceCodecMismatch`) on
//!   both `data_root` and [`CommitParentRef::Keyed`] parents, and enforce
//!   ADR 0013's transitive history-withholding enrollment guard.

pub mod enrollment;
pub mod history_index;
pub mod walk;

use std::collections::BTreeSet;
use std::pin::pin;
use std::sync::Arc;

use collective_object::{
    Cid, CompressionCodec, DecodedObject, EncodedObject, ObjectError, ObjectKey, ObjectRef,
    encode_commit_object,
};
use collective_runtime::{CancellationToken, Either, select_biased};
use collective_storage::{LocalStoreError, MetadataNamespace};

use crate::host::{
    AccessGrantResolver, Host, MetadataMutation, ObjectEncryption, PublishAccessEnvelope,
    PublishError, PublishedAccessEnvelope, RawSource, ReadCancel, ReadError, ReadState,
    ReadTelemetry, dedup_cids, map_local_decode_error, map_local_publish_decode_error,
    push_unique_object, sum_object_bytes,
};
use crate::peer::validate_cid_verifiable;

pub use collective_object::{
    AuthorVerificationStatus, Commit, CommitAuthor, CommitBounds, CommitParentRef, HistoryFormat,
    HistoryIndex,
};
pub use enrollment::{
    EnrollmentError, EnrollmentHistoryPolicy, EnrollmentOptions, EnrollmentOutcome,
    UnauthorizedHistoryAction,
};
pub use history_index::{
    DEFAULT_MAX_HISTORY_INDEX_WALK_PAGES, HistoryIndexOptions, HistoryIndexPageEntry,
    HistoryIndexReadOutcome, HistoryIndexWalk, HistoryIndexWalkOptions, PublishedHistoryIndex,
    PublishedHistoryIndexChain,
};
pub use walk::{
    CommitHistoryEntry, CommitHistoryWalk, CommitLoader, DEFAULT_MAX_HISTORY_WALK_COMMITS,
    FnCommitLoader, HistoryParentStopReason, HistoryWalkOptions, LoadedCommit, StoppedParentCommit,
    walk_commit_history_with_loader,
};

/// Standardized ADR 0013 [`MetadataNamespace`] storing pending offline local
/// commit tips (`collection.local_commits`, strictly bare [`Cid`] values with
/// zero `ObjectKey` bytes).
pub const LOCAL_COMMITS_NAMESPACE: MetadataNamespace = MetadataNamespace::COLLECTION_LOCAL_COMMITS;

const PENDING_TIP_WIRE_VERSION_V1: u8 = 0x01;
const PENDING_TIP_ENVELOPE_ABSENT: u8 = 0x00;
const PENDING_TIP_ENVELOPE_PRESENT: u8 = 0x01;

/// Bare-[`Cid`] pending local commit tip persisted inside
/// [`LOCAL_COMMITS_NAMESPACE`] (`collection.local_commits`) during offline
/// commits (ADR 0013).
///
/// Stores strictly bare [`Cid`] values — never [`collective_object::ObjectKey`]
/// or [`ObjectRef::Keyed`] capabilities — preserving the blind-storage boundary
/// (ADR 0003, ADR 0010, ADR 0012).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingLocalCommitTip {
    /// Bare [`Cid`] of the locally committed immutable [`Commit`] (`C_i`).
    pub commit_cid: Cid,
    /// Optional bare [`Cid`] of the wrapping [`collective_object::AccessEnvelope`]
    /// (`E_i`) when the committed edition was wrapped for private or
    /// capability-encrypted readers.
    pub envelope_cid: Option<Cid>,
}

impl PendingLocalCommitTip {
    /// Construct a [`PendingLocalCommitTip`] from bare commit and optional
    /// envelope CIDs.
    #[must_use]
    pub const fn new(commit_cid: Cid, envelope_cid: Option<Cid>) -> Self {
        Self {
            commit_cid,
            envelope_cid,
        }
    }

    /// Return the outer bare target [`Cid`] (`E_i` if wrapped, otherwise
    /// `C_i`).
    #[must_use]
    pub const fn target_cid(&self) -> &Cid {
        match &self.envelope_cid {
            Some(env_cid) => env_cid,
            None => &self.commit_cid,
        }
    }
}

pub(crate) fn encode_pending_local_commit_tip(tip: &PendingLocalCommitTip) -> Vec<u8> {
    let env_cap = tip
        .envelope_cid
        .as_ref()
        .map_or(0, |cid| cid.as_canonical_bytes().len());
    let mut out = Vec::with_capacity(2 + tip.commit_cid.as_canonical_bytes().len() + env_cap);
    out.push(PENDING_TIP_WIRE_VERSION_V1);
    out.extend_from_slice(tip.commit_cid.as_canonical_bytes());
    match &tip.envelope_cid {
        None => out.push(PENDING_TIP_ENVELOPE_ABSENT),
        Some(env_cid) => {
            out.push(PENDING_TIP_ENVELOPE_PRESENT);
            out.extend_from_slice(env_cid.as_canonical_bytes());
        }
    }
    out
}

pub(crate) fn decode_pending_local_commit_tip(
    bytes: &[u8],
) -> Result<PendingLocalCommitTip, LocalStoreError> {
    let (&version, rest) = bytes.split_first().ok_or_else(|| {
        LocalStoreError::CorruptLocalData("empty pending local commit tip metadata".into())
    })?;
    if version != PENDING_TIP_WIRE_VERSION_V1 {
        return Err(LocalStoreError::CorruptLocalData(format!(
            "unsupported pending local commit tip version 0x{version:02x}"
        )));
    }
    let (commit_cid, rest) = Cid::decode_prefix(rest).map_err(|err| {
        LocalStoreError::CorruptLocalData(format!(
            "invalid commit CID in pending local commit tip metadata: {err}"
        ))
    })?;
    let (&env_flag, rest) = rest.split_first().ok_or_else(|| {
        LocalStoreError::CorruptLocalData(
            "truncated envelope presence flag in pending local commit tip metadata".into(),
        )
    })?;
    let (envelope_cid, remaining) = match env_flag {
        PENDING_TIP_ENVELOPE_ABSENT => (None, rest),
        PENDING_TIP_ENVELOPE_PRESENT => {
            let (env_cid, tail) = Cid::decode_prefix(rest).map_err(|err| {
                LocalStoreError::CorruptLocalData(format!(
                    "invalid envelope CID in pending local commit tip metadata: {err}"
                ))
            })?;
            (Some(env_cid), tail)
        }
        other => {
            return Err(LocalStoreError::CorruptLocalData(format!(
                "invalid envelope presence flag 0x{other:02x} in pending local commit tip metadata"
            )));
        }
    };
    if !remaining.is_empty() {
        return Err(LocalStoreError::CorruptLocalData(
            "trailing bytes in pending local commit tip metadata".into(),
        ));
    }
    Ok(PendingLocalCommitTip {
        commit_cid,
        envelope_cid,
    })
}

/// Options controlling [`Host::write_commit`], [`Host::commit_edition`], and
/// [`Host::commit_eager_revocation`].
#[derive(Clone, Debug)]
pub struct CommitOptions {
    /// Encryption mode for the `Commit` object itself.
    ///
    /// When `None` (default), selects [`ObjectEncryption::Keyed`] if
    /// [`Commit::has_keyed_refs`] is `true` (either `data_root` or any parent
    /// is keyed), and [`ObjectEncryption::Public`] otherwise. Explicitly
    /// requesting [`ObjectEncryption::Public`] for a commit carrying keyed
    /// references is hard-rejected with [`ObjectError::KeyInPlaintext`].
    pub encryption: Option<ObjectEncryption>,
    /// Payload compression stage applied to the stored `Commit` object.
    ///
    /// Defaults to [`CompressionCodec::NONE`] per ADR 0010 and ADR 0013.
    pub compression: CompressionCodec,
    /// Optional recipient-anonymous [`collective_object::AccessEnvelope`]
    /// (`E_i`) wrapping the keyed commit `(C_i, K_Ci)` (ADR 0010, ADR 0013).
    /// Rejected if the commit is not encrypted.
    pub access_envelope: Option<PublishAccessEnvelope>,
    /// Optional override for pinning the stored commit CID (and any stored
    /// `AccessEnvelope` CID). When `None`, inherits
    /// [`crate::HostConfig::pin_published_roots`].
    pub pin_roots: Option<bool>,
    /// Whether to persist the pending local tip inside
    /// [`LOCAL_COMMITS_NAMESPACE`] (`collection.local_commits`) atomically
    /// with the commit flush (defaults to `true` per ADR 0013).
    pub record_local_tip: bool,
    /// Optional explicit metadata key under [`LOCAL_COMMITS_NAMESPACE`] (for
    /// example, a local collection petname or collection scope key).
    ///
    /// When `None` (default), keys the entry by the new commit's canonical
    /// bare CID bytes and removes any direct parent CID key previously
    /// recorded in [`LOCAL_COMMITS_NAMESPACE`] within the same atomic flush.
    pub local_tip_key: Option<Vec<u8>>,
    /// When `true`, enforces ADR 0013's eager-revocation rule that every
    /// parent commit reference must be [`CommitParentRef::Bare`] (zero retired
    /// parent keys carried into the new commit).
    pub eager_revocation: bool,
}

impl Default for CommitOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl CommitOptions {
    /// Construct default [`CommitOptions`]:
    /// - encryption derived from [`Commit::has_keyed_refs`],
    /// - `compression = CompressionCodec::NONE` (ADR 0010 / ADR 0013 default),
    /// - no access envelope,
    /// - inherits [`crate::HostConfig::pin_published_roots`],
    /// - `record_local_tip = true`,
    /// - `eager_revocation = false`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            encryption: None,
            compression: CompressionCodec::NONE,
            access_envelope: None,
            pin_roots: None,
            record_local_tip: true,
            local_tip_key: None,
            eager_revocation: false,
        }
    }

    /// Override the commit object's [`ObjectEncryption`] mode.
    #[must_use]
    pub const fn with_encryption(mut self, encryption: ObjectEncryption) -> Self {
        self.encryption = Some(encryption);
        self
    }

    /// Override the commit object's [`CompressionCodec`] (defaults to
    /// [`CompressionCodec::NONE`]).
    #[must_use]
    pub const fn with_compression(mut self, compression: CompressionCodec) -> Self {
        self.compression = compression;
        self
    }

    /// Attach a recipient-anonymous [`collective_object::AccessEnvelope`]
    /// wrapping the keyed commit [`ObjectRef`].
    #[must_use]
    pub fn with_access_envelope(mut self, envelope: PublishAccessEnvelope) -> Self {
        self.access_envelope = Some(envelope);
        self
    }

    /// Explicitly enable or disable pinning of the stored commit CID (and any
    /// stored `AccessEnvelope` CID).
    #[must_use]
    pub const fn with_pin_roots(mut self, pin: bool) -> Self {
        self.pin_roots = Some(pin);
        self
    }

    /// Enable or disable recording the pending local tip in
    /// [`LOCAL_COMMITS_NAMESPACE`] (`collection.local_commits`).
    #[must_use]
    pub const fn with_record_local_tip(mut self, record: bool) -> Self {
        self.record_local_tip = record;
        self
    }

    /// Set the explicit scope key used under [`LOCAL_COMMITS_NAMESPACE`] when
    /// recording the pending local commit tip (implicitly sets
    /// `record_local_tip = true`).
    #[must_use]
    pub fn with_local_tip_key(mut self, key: impl Into<Vec<u8>>) -> Self {
        self.record_local_tip = true;
        self.local_tip_key = Some(key.into());
        self
    }

    /// Enforce ADR 0013's eager-revocation invariant rejecting any
    /// [`CommitParentRef::Keyed`] parent reference.
    #[must_use]
    pub const fn with_eager_revocation(mut self, eager: bool) -> Self {
        self.eager_revocation = eager;
        self
    }
}

/// Durable result returned by [`Host::write_commit`],
/// [`Host::commit_edition`], and [`Host::commit_eager_revocation`] after
/// [`collective_storage::LocalStore::flush`] succeeds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedCommit {
    /// Reference to the stored immutable [`Commit`] object
    /// ([`ObjectRef::Public`] or [`ObjectRef::Keyed`]).
    pub commit_ref: ObjectRef,
    /// Validated ADR 0013 [`Commit`] entity.
    pub commit: Commit,
    /// Optional stored [`collective_object::AccessEnvelope`] (`E_i`) wrapping
    /// `commit_ref`.
    pub access_envelope: Option<PublishedAccessEnvelope>,
    /// Pending local commit tip `(key, tip)` recorded in
    /// [`LOCAL_COMMITS_NAMESPACE`] when [`CommitOptions::record_local_tip`]
    /// was enabled, or `None` otherwise.
    pub pending_tip: Option<(Vec<u8>, PendingLocalCommitTip)>,
    /// Number of distinct objects written to `LocalStore` (`1`, or `2` with an
    /// `AccessEnvelope`).
    pub objects_written: usize,
    /// Total raw stored object bytes written to `LocalStore`.
    pub bytes_written: u64,
}

impl PublishedCommit {
    /// Return the outer bare target [`Cid`] (`E_i` if wrapped, otherwise
    /// `C_i`).
    #[must_use]
    pub fn target_cid(&self) -> &Cid {
        self.access_envelope
            .as_ref()
            .map_or(self.commit_ref.cid(), |env| &env.cid)
    }
}

/// Verified and decoded [`Commit`] outcome returned by [`Host::read_commit`]
/// and [`Host::read_commit_via_envelope`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitReadOutcome {
    /// Verified bare [`Cid`] of the `Commit` object.
    pub cid: Cid,
    /// Validated ADR 0013 [`Commit`] entity.
    pub commit: Commit,
    /// `true` if the stored `Commit` object declared encryption (`encryption
    /// != none`), `false` if plaintext.
    pub encrypted: bool,
    /// Verified [`collective_object::AccessEnvelope`] CID when opened via an
    /// access envelope, or `None` otherwise.
    pub envelope_cid: Option<Cid>,
    /// Read telemetry accumulated while retrieving this commit (and envelope).
    pub telemetry: ReadTelemetry,
}

impl CommitReadOutcome {
    /// Verify this commit's optional [`CommitAuthor::Signed`] assertion over
    /// the canonical domain-separated transcript via `verifier`.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::InvalidSignature`] if `author` is
    /// [`CommitAuthor::Signed`] and `verifier` returns `false`.
    pub fn verify_author_signature<F>(
        &self,
        verifier: F,
    ) -> Result<AuthorVerificationStatus, ObjectError>
    where
        F: FnOnce(&[u8], &[u8], &[u8]) -> bool,
    {
        self.commit.verify_author_signature(verifier)
    }
}

pub(crate) fn build_local_tip_mutations(
    commit_cid: &Cid,
    envelope_cid: Option<&Cid>,
    superseded_parent_cids: &[Cid],
    record_local_tip: bool,
    local_tip_key: Option<&[u8]>,
) -> (
    Option<(Vec<u8>, PendingLocalCommitTip)>,
    Vec<MetadataMutation>,
) {
    if !record_local_tip {
        return (None, Vec::new());
    }
    let tip = PendingLocalCommitTip::new(commit_cid.clone(), envelope_cid.cloned());
    let encoded_tip: Arc<[u8]> = Arc::from(encode_pending_local_commit_tip(&tip));
    let mut ops = Vec::new();
    let key = match local_tip_key {
        Some(explicit) => explicit.to_vec(),
        None => {
            let mut seen_parents = BTreeSet::new();
            for parent_cid in superseded_parent_cids {
                if parent_cid != commit_cid && seen_parents.insert(parent_cid) {
                    ops.push(MetadataMutation::Delete {
                        namespace: LOCAL_COMMITS_NAMESPACE,
                        key: parent_cid.as_canonical_bytes().to_vec(),
                        audit_cid: parent_cid.clone(),
                    });
                }
            }
            commit_cid.as_canonical_bytes().to_vec()
        }
    };
    ops.push(MetadataMutation::Put {
        namespace: LOCAL_COMMITS_NAMESPACE,
        key: key.clone(),
        value: encoded_tip,
        audit_cid: commit_cid.clone(),
    });
    (Some((key, tip)), ops)
}

impl Host {
    /// Encode one validated ADR 0013 [`Commit`] into a content-addressed
    /// [`EncodedObject`] and trusted [`ObjectRef`] whose host-visible `links`
    /// equal strictly `[commit.data_root().cid()]` — never `parents`
    /// (ADR 0003, ADR 0010, ADR 0013).
    ///
    /// Uses fresh random per-commit key and nonce bytes from the host's
    /// injected crypto RNG when `encryption == ObjectEncryption::Keyed`.
    /// Hard-rejects unencrypted commits carrying any keyed `data_root` or
    /// [`CommitParentRef::Keyed`] parent with [`ObjectError::KeyInPlaintext`].
    ///
    /// Does not write to `LocalStore`.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError`] on policy, key-in-plaintext, bounds, or codec
    /// violations.
    pub fn encode_commit(
        &self,
        commit: &Commit,
        compression: CompressionCodec,
        encryption: ObjectEncryption,
    ) -> Result<(EncodedObject, ObjectRef), ObjectError> {
        self.config
            .history_format
            .check_supported(commit.format())?;
        self.encode_with_mode(encryption == ObjectEncryption::Keyed, |enc| {
            encode_commit_object(
                commit,
                compression,
                enc,
                &self.config.bounds,
                &self.config.commit_bounds,
                self.config.policy,
            )
        })
    }

    /// Strictly offline ADR 0013 immutable commit save (`0` peer bytes, zero
    /// wall-clock reads):
    /// - validates `commit` against [`crate::HostConfig::commit_bounds`],
    /// - enforces hard key-in-plaintext rejection ([`ObjectError::KeyInPlaintext`])
    ///   and optional eager-revocation `Bare`-only parent rules,
    /// - verifies locally that `commit.data_root()` exists in `LocalStore` and
    ///   decodes cleanly without a confidentiality downgrade
    ///   ([`ObjectError::ReferenceCodecMismatch`]),
    /// - verifies any locally retained [`CommitParentRef::Keyed`] parent
    ///   against confidentiality downgrades or wrong keys (while permitting
    ///   retired/unretained parents offline),
    /// - encodes `Commit` (`links == [data_root.cid()]`, fresh random `K_Ci`
    ///   and default `compression = none` when encrypted),
    /// - optionally wraps a keyed commit `(C_i, K_Ci)` in a recipient-anonymous
    ///   `AccessEnvelope` (`E_i -> C_i -> R_i`),
    /// - writes, pins (when configured), records the bare-CID pending local
    ///   tip in [`LOCAL_COMMITS_NAMESPACE`] (`collection.local_commits`), and
    ///   calls `LocalStore::flush()` atomically with rollback on failure.
    ///
    /// Per ADR 0013, saving a commit locally is strictly distinct from online
    /// publication: this method never reserves tracked-root slots, never adds
    /// `C_i` or `E_i` to `tracked_roots` / `OP_LIST_ROOTS`, and never advances
    /// a mutable head. Use [`Self::publish_head`] for a living collection.
    /// [`Self::publish_dag`], [`Self::publish_access_envelope`], and
    /// [`Self::track_root`] / [`Self::announce_root`] publish or track bare
    /// roots independently of signed heads.
    ///
    /// # Errors
    ///
    /// - [`PublishError::ShutDown`] if the host has been shut down.
    /// - [`PublishError::Object`] on invalid bounds, key-in-plaintext,
    ///   keyed-to-plaintext downgrade, eager-revocation keyed parent, or
    ///   access-envelope misconfiguration.
    /// - [`PublishError::LocalStore`] / [`PublishError::IncompleteRollback`]
    ///   if `data_root` is unavailable/corrupt locally or persisting/flushing
    ///   fails.
    pub async fn write_commit(
        &self,
        commit: Commit,
        options: &CommitOptions,
    ) -> Result<PublishedCommit, PublishError> {
        if self.is_shut_down() {
            return Err(PublishError::ShutDown);
        }
        self.config.commit_bounds.validate()?;
        commit.validate(&self.config.commit_bounds)?;
        validate_cid_verifiable(commit.data_root().cid(), self.config.policy)?;

        let encryption = options.encryption.unwrap_or(if commit.has_keyed_refs() {
            ObjectEncryption::Keyed
        } else {
            ObjectEncryption::Public
        });
        if encryption == ObjectEncryption::Public && commit.has_keyed_refs() {
            return Err(PublishError::Object(ObjectError::KeyInPlaintext));
        }
        if options.eager_revocation && commit.has_keyed_parents() {
            return Err(PublishError::Object(ObjectError::MalformedEncoding {
                detail: "eager revocation commits must use Bare parent references only",
            }));
        }
        for parent in commit.parents() {
            if parent.is_keyed() {
                validate_cid_verifiable(parent.cid(), self.config.policy)?;
            }
        }

        // Coordinate local data_root/parent verification, encoding, pinning,
        // pending-tip metadata recording, and flushing under the write gate so
        // concurrent rollbacks or retirements cannot race (100% offline).
        let _write_permit = self.acquire_storage_write_permit().await?;
        let host_cancel = self.tasks.cancellation_token();
        let existing_root_bytes = match select_biased(
            pin!(host_cancel.cancelled()),
            pin!(self.store.get_object(commit.data_root().cid())),
        )
        .await
        {
            Either::First(()) => return Err(PublishError::ShutDown),
            Either::Second(res) => res?,
        };
        self.config
            .history_format
            .decode_data_root(
                commit.data_root(),
                &existing_root_bytes,
                &self.config.bounds,
                self.config.policy,
            )
            .map_err(map_local_publish_decode_error)?;

        // If any CommitParentRef::Keyed parent is locally retained, verify it
        // immediately so keyed-to-plaintext downgrades or mismatched keys are
        // rejected on write without ever issuing peer traffic.
        for parent in commit.parents() {
            if !parent.is_keyed() {
                continue;
            }
            let lookup = match select_biased(
                pin!(host_cancel.cancelled()),
                pin!(self.store.get_object(parent.cid())),
            )
            .await
            {
                Either::First(()) => return Err(PublishError::ShutDown),
                Either::Second(res) => res,
            };
            match lookup {
                Ok(parent_raw) => {
                    self.decode_commit_bytes(parent.cid(), &parent_raw, parent.key())
                        .map_err(map_local_publish_decode_error)?;
                }
                Err(LocalStoreError::UnavailableLocally) => {}
                Err(err) => return Err(PublishError::LocalStore(err)),
            }
        }

        self.persist_commit_locked(commit, encryption, options)
            .await
    }

    pub(crate) async fn persist_commit_locked(
        &self,
        commit: Commit,
        encryption: ObjectEncryption,
        options: &CommitOptions,
    ) -> Result<PublishedCommit, PublishError> {
        let (encoded_commit, commit_ref) =
            self.encode_commit(&commit, options.compression, encryption)?;
        let mut objects = vec![encoded_commit];
        let mut seen: BTreeSet<Cid> = [commit_ref.cid().clone()].into_iter().collect();

        let published_envelope = match &options.access_envelope {
            None => None,
            Some(spec) => {
                let (encoded_env, published_env) =
                    self.encode_access_envelope(&commit_ref, spec)?;
                push_unique_object(&mut objects, &mut seen, encoded_env);
                Some(published_env)
            }
        };

        let pin_roots = options.pin_roots.unwrap_or(self.config.pin_published_roots);
        let mut roots_to_pin = Vec::new();
        if pin_roots {
            roots_to_pin.push(commit_ref.cid().clone());
            if let Some(env) = &published_envelope {
                roots_to_pin.push(env.cid.clone());
            }
        }
        let roots_to_pin = dedup_cids(roots_to_pin);

        let superseded_parents: Vec<Cid> =
            commit.parents().iter().map(|p| p.cid().clone()).collect();
        let (pending_tip, metadata_ops) = build_local_tip_mutations(
            commit_ref.cid(),
            published_envelope.as_ref().map(|env| &env.cid),
            &superseded_parents,
            options.record_local_tip,
            options.local_tip_key.as_deref(),
        );

        let objects_written = objects.len();
        let bytes_written = sum_object_bytes(&objects);
        self.write_pin_metadata_and_flush_locked(&objects, &roots_to_pin, &metadata_ops)
            .await?;

        Ok(PublishedCommit {
            commit_ref,
            commit,
            access_envelope: published_envelope,
            pending_tip,
            objects_written,
            bytes_written,
        })
    }

    /// Convenience offline commit helper constructing an ADR 0013 [`Commit`]
    /// from `(parents, data_root, message)` with `committed_at = None` and
    /// `author = None`, then delegating to [`Self::write_commit`].
    ///
    /// For commits carrying an explicit advisory `committed_at` timestamp or
    /// [`CommitAuthor`] (including [`Commit::sign_author`]), construct a
    /// [`Commit`] directly and pass it to [`Self::write_commit`].
    ///
    /// # Errors
    ///
    /// Returns the same [`PublishError`] variants as [`Self::write_commit`].
    pub async fn commit_edition(
        &self,
        parents: Vec<CommitParentRef>,
        data_root: ObjectRef,
        message: impl Into<String>,
        options: &CommitOptions,
    ) -> Result<PublishedCommit, PublishError> {
        if self.is_shut_down() {
            return Err(PublishError::ShutDown);
        }
        let commit = Commit::new_with_format(
            self.config.history_format,
            data_root,
            parents,
            None,
            message,
            None,
            &self.config.commit_bounds,
        )?;
        self.write_commit(commit, options).await
    }

    /// Strictly offline ADR 0013 eager-revocation commit helper: converts
    /// every `retired_parents` entry strictly to [`CommitParentRef::Bare`]
    /// (carrying zero retired decryption keys), requires a keyed
    /// `reencrypted_data_root`, enforces encrypted commit storage under a fresh
    /// random key (`K_Ci`), and delegates to [`Self::write_commit`].
    ///
    /// # Errors
    ///
    /// Returns [`PublishError::Object`] if `reencrypted_data_root` is not
    /// keyed, `options.encryption` explicitly requests
    /// [`ObjectEncryption::Public`], or commit validation fails; otherwise
    /// returns the same [`PublishError`] variants as [`Self::write_commit`].
    pub async fn commit_eager_revocation(
        &self,
        retired_parents: impl IntoIterator<Item = Cid>,
        reencrypted_data_root: ObjectRef,
        committed_at: Option<u64>,
        message: impl Into<String>,
        author: Option<CommitAuthor>,
        options: &CommitOptions,
    ) -> Result<PublishedCommit, PublishError> {
        if self.is_shut_down() {
            return Err(PublishError::ShutDown);
        }
        if !reencrypted_data_root.is_keyed() {
            return Err(PublishError::Object(ObjectError::MalformedEncoding {
                detail: "eager revocation requires a keyed re-encrypted data_root ObjectRef",
            }));
        }
        if options.encryption == Some(ObjectEncryption::Public) {
            return Err(PublishError::Object(ObjectError::KeyInPlaintext));
        }
        let parents: Vec<CommitParentRef> = retired_parents
            .into_iter()
            .map(CommitParentRef::bare)
            .collect();
        let commit = Commit::new_with_format(
            self.config.history_format,
            reencrypted_data_root,
            parents,
            committed_at,
            message,
            author,
            &self.config.commit_bounds,
        )?;
        let mut effective_options = options.clone();
        effective_options.encryption = Some(ObjectEncryption::Keyed);
        effective_options.eager_revocation = true;
        self.write_commit(commit, &effective_options).await
    }

    /// Local-first verified ADR 0013 [`Commit`] read executing Steps 1–6
    /// (verifying hard key-in-plaintext rejection and exact visible
    /// `links == [commit.data_root().cid()]` before opportunistic caching).
    ///
    /// # Errors
    ///
    /// Returns [`ReadError`] on unavailability, peer exhaustion, Step 1–6
    /// validation failure (including `KeyInPlaintext`, `ReferenceCodecMismatch`,
    /// or `LinkMismatch` if a parent leaked into visible `links`), local
    /// storage error, or cancellation.
    pub async fn read_commit(&self, reference: &ObjectRef) -> Result<CommitReadOutcome, ReadError> {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        self.read_commit_inner(reference, None, &cancel, &mut ReadState::default())
            .await
    }

    /// Local-first verified ADR 0013 [`Commit`] read bound to both
    /// [`Host::shutdown`] and an explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ReadError`] variants as [`Self::read_commit`].
    pub async fn read_commit_with_cancel(
        &self,
        reference: &ObjectRef,
        caller_cancel: CancellationToken,
    ) -> Result<CommitReadOutcome, ReadError> {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        self.read_commit_inner(reference, None, &cancel, &mut ReadState::default())
            .await
    }

    /// Local-first verified ADR 0013 [`Commit`] read opened via an
    /// `AccessEnvelope` (`E_i -> C_i -> R_i`, ADR 0010, ADR 0013).
    ///
    /// # Errors
    ///
    /// Returns [`ReadError`] on envelope or commit failure, missing
    /// permission, confidentiality downgrade, local storage error, or
    /// cancellation.
    pub async fn read_commit_via_envelope(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
    ) -> Result<CommitReadOutcome, ReadError> {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        let mut state = ReadState::default();
        let (commit_ref, _env) = self
            .fetch_and_unwrap_envelope(envelope_cid, resolver, &cancel, &mut state)
            .await?;
        self.read_commit_inner(&commit_ref, Some(envelope_cid.clone()), &cancel, &mut state)
            .await
    }

    /// Local-first verified ADR 0013 [`Commit`] read via an `AccessEnvelope`
    /// CID bound to both [`Host::shutdown`] and an explicit caller
    /// [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ReadError`] variants as
    /// [`Self::read_commit_via_envelope`].
    pub async fn read_commit_via_envelope_with_cancel(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        caller_cancel: CancellationToken,
    ) -> Result<CommitReadOutcome, ReadError> {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        let mut state = ReadState::default();
        let (commit_ref, _env) = self
            .fetch_and_unwrap_envelope(envelope_cid, resolver, &cancel, &mut state)
            .await?;
        self.read_commit_inner(&commit_ref, Some(envelope_cid.clone()), &cancel, &mut state)
            .await
    }

    /// Look up one pending offline local commit tip recorded under `key` in
    /// [`LOCAL_COMMITS_NAMESPACE`] (`collection.local_commits`).
    ///
    /// Serialized with the host's storage transaction gate so concurrent
    /// callers never observe uncommitted or rolled-back tips.
    ///
    /// # Errors
    ///
    /// Returns [`LocalStoreError`] on storage I/O, host shutdown, or corrupt
    /// metadata bytes.
    pub async fn pending_local_commit(
        &self,
        key: &[u8],
    ) -> Result<Option<PendingLocalCommitTip>, LocalStoreError> {
        let _write_permit = self
            .acquire_storage_write_permit()
            .await
            .map_err(|_| LocalStoreError::Io("host is shut down".to_owned()))?;
        let host_cancel = self.tasks.cancellation_token();
        let raw = match select_biased(
            pin!(host_cancel.cancelled()),
            pin!(self.store.get_metadata(&LOCAL_COMMITS_NAMESPACE, key)),
        )
        .await
        {
            Either::First(()) => return Err(LocalStoreError::Io("host is shut down".to_owned())),
            Either::Second(res) => res?,
        };
        match raw {
            None => Ok(None),
            Some(raw) => decode_pending_local_commit_tip(&raw).map(Some),
        }
    }

    /// List all pending offline local commit tips recorded in
    /// [`LOCAL_COMMITS_NAMESPACE`] (`collection.local_commits`) in
    /// deterministic canonical unsigned-byte lexicographic key order.
    ///
    /// Holds the host's storage transaction gate across the entire listing so
    /// concurrent commits or clears cannot interleave keys and values from
    /// different transactions or expose uncommitted rolled-back tips.
    ///
    /// # Errors
    ///
    /// Returns [`LocalStoreError`] on storage I/O, host shutdown, or corrupt
    /// metadata bytes.
    pub async fn pending_local_commits(
        &self,
    ) -> Result<Vec<(Vec<u8>, PendingLocalCommitTip)>, LocalStoreError> {
        let _write_permit = self
            .acquire_storage_write_permit()
            .await
            .map_err(|_| LocalStoreError::Io("host is shut down".to_owned()))?;
        let host_cancel = self.tasks.cancellation_token();
        let keys = match select_biased(
            pin!(host_cancel.cancelled()),
            pin!(self.store.list_metadata_keys(&LOCAL_COMMITS_NAMESPACE)),
        )
        .await
        {
            Either::First(()) => return Err(LocalStoreError::Io("host is shut down".to_owned())),
            Either::Second(res) => res?,
        };
        let mut out = Vec::with_capacity(keys.len());
        for key in keys {
            let raw = match select_biased(
                pin!(host_cancel.cancelled()),
                pin!(self.store.get_metadata(&LOCAL_COMMITS_NAMESPACE, &key)),
            )
            .await
            {
                Either::First(()) => {
                    return Err(LocalStoreError::Io("host is shut down".to_owned()));
                }
                Either::Second(res) => res?,
            };
            if let Some(raw) = raw {
                let tip = decode_pending_local_commit_tip(&raw)?;
                out.push((key.to_vec(), tip));
            }
        }
        Ok(out)
    }

    /// Clear a recorded pending offline local commit tip under `key` in
    /// [`LOCAL_COMMITS_NAMESPACE`] and flush atomically (with rollback on
    /// flush error). Returns `true` if an entry existed and was removed.
    ///
    /// # Errors
    ///
    /// Returns [`PublishError::ShutDown`], [`PublishError::LocalStore`], or
    /// [`PublishError::IncompleteRollback`].
    pub async fn clear_pending_local_commit(&self, key: &[u8]) -> Result<bool, PublishError> {
        if self.is_shut_down() {
            return Err(PublishError::ShutDown);
        }
        let _write_permit = self.acquire_storage_write_permit().await?;
        let existing = self
            .store
            .get_metadata(&LOCAL_COMMITS_NAMESPACE, key)
            .await?;
        let Some(raw) = existing else {
            return Ok(false);
        };
        let audit_cid = decode_pending_local_commit_tip(&raw)
            .map_or_else(|_| Cid::from_draft_sha256(key), |tip| tip.commit_cid);
        let ops = [MetadataMutation::Delete {
            namespace: LOCAL_COMMITS_NAMESPACE,
            key: key.to_vec(),
            audit_cid,
        }];
        self.write_pin_metadata_and_flush_locked(&[], &[], &ops)
            .await?;
        Ok(true)
    }

    pub(crate) async fn read_commit_inner(
        &self,
        reference: &ObjectRef,
        envelope_cid: Option<Cid>,
        cancel: &ReadCancel,
        state: &mut ReadState,
    ) -> Result<CommitReadOutcome, ReadError> {
        let LoadedCommit { encrypted, commit } =
            self.load_commit(reference, true, cancel, state).await?;
        self.flush_cached_reads(reference.cid(), cancel, state)
            .await?;
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }
        Ok(CommitReadOutcome {
            cid: reference.cid().clone(),
            commit,
            encrypted,
            envelope_cid,
            telemetry: state.telemetry,
        })
    }

    fn decode_commit_bytes(
        &self,
        cid: &Cid,
        raw_bytes: &[u8],
        key: Option<&ObjectKey>,
    ) -> Result<(DecodedObject, Commit), ObjectError> {
        self.config.history_format.decode_commit_object(
            cid,
            raw_bytes,
            key,
            &self.config.bounds,
            &self.config.commit_bounds,
            self.config.policy,
        )
    }

    async fn load_commit(
        &self,
        reference: &ObjectRef,
        allow_remote_fetch: bool,
        cancel: &ReadCancel,
        state: &mut ReadState,
    ) -> Result<LoadedCommit, ReadError> {
        let cid = reference.cid();
        let (decoded, commit) = self
            .load_history_object(cid, allow_remote_fetch, cancel, state, |raw| {
                self.decode_commit_bytes(cid, raw, reference.key())
            })
            .await?;
        Ok(LoadedCommit {
            encrypted: decoded.codec_header().is_encrypted(),
            commit,
        })
    }

    // Both walks and direct reads must check the complete entity and its
    // links before caching, without widening the generic DAG reader.
    async fn load_history_object<T>(
        &self,
        cid: &Cid,
        allow_remote_fetch: bool,
        cancel: &ReadCancel,
        state: &mut ReadState,
        decode: impl FnOnce(&[u8]) -> Result<(DecodedObject, T), ObjectError>,
    ) -> Result<(DecodedObject, T), ReadError> {
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }
        self.config
            .commit_bounds
            .validate()
            .map_err(|source| ReadError::Object {
                cid: cid.clone(),
                source,
                telemetry: state.telemetry,
            })?;
        let raw = if allow_remote_fetch {
            self.resolve_raw_object(cid, cancel, state).await?
        } else {
            validate_cid_verifiable(cid, self.config.policy)
                .map_err(|source| map_local_decode_error(cid, source, state.telemetry))?;
            match select_biased(pin!(cancel.cancelled()), pin!(self.store.get_object(cid))).await {
                Either::First(()) => {
                    return Err(ReadError::Cancelled {
                        telemetry: state.telemetry,
                    });
                }
                Either::Second(Ok(bytes)) => {
                    state.telemetry.local_hits = state.telemetry.local_hits.saturating_add(1);
                    RawSource::Local(bytes)
                }
                Either::Second(Err(LocalStoreError::UnavailableLocally)) => {
                    return Err(ReadError::UnavailableLocally {
                        cid: cid.clone(),
                        telemetry: state.telemetry,
                    });
                }
                Either::Second(Err(source)) => {
                    return Err(ReadError::LocalStore {
                        cid: cid.clone(),
                        source,
                        telemetry: state.telemetry,
                    });
                }
            }
        };
        let (decoded, entity) = match &raw {
            RawSource::Local(bytes) => decode(bytes)
                .map_err(|source| map_local_decode_error(cid, source, state.telemetry))?,
            RawSource::Remote(bytes) => decode(bytes).map_err(|source| ReadError::Object {
                cid: cid.clone(),
                source,
                telemetry: state.telemetry,
            })?,
        };
        self.record_verified_links(cid.clone(), decoded.links());
        if let RawSource::Remote(bytes) = raw {
            self.cache_remote_arc(cid, Arc::from(bytes.as_ref()), cancel, state)
                .await?;
        }
        Ok((decoded, entity))
    }
}
