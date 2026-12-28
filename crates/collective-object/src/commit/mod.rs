//! Pure `#![no_std]` + `alloc` ADR 0013 immutable history layer:
//! schema-agnostic [`Commit`], [`CommitParentRef`], [`CommitAuthor`], and
//! opt-in blind archival [`HistoryIndex`] types, canonical draft wire codecs,
//! and pure link/codec/signature validators.
//!
//! Governs the pure contract half of ADR 0013 (without wall-clock reads,
//! ambient randomness, or production signature-scheme lock-in):
//!
//! - **Exact visible-link invariant ([`verify_commit_links`]):** every
//!   [`Commit`] object's host-visible [`ObjectEnvelope::links`] equals strictly
//!   `[data_root.cid()]` — historical `parents` never appear in visible links.
//! - **Hard key-in-plaintext rejection ([`verify_commit_codec`]):** unencrypted
//!   commits (`encryption = none`) must never carry [`ObjectRef::Keyed`]
//!   `data_root` or [`CommitParentRef::Keyed`] parents.
//! - **Opt-in blind archival [`HistoryIndex`]:** unencrypted (`encryption =
//!   none`) immutable index carrying `1..=max_history_index_entries` distinct
//!   bare CIDs and an optional `prev_index` absent from `entries`, with exact
//!   visible `links == canonical_sort(entries ∪ prev_index)`.
//! - **Self-contained optional author signature:** [`CommitAuthor::Signed`]
//!   binds a canonical domain-separated transcript verified through an explicit
//!   caller-supplied callback.
//!
//! [`HistoryFormat::Legacy`] preserves the original `0x87` and `0x88` tags.
//! Opt into [`HistoryFormat::NamespacedV1`] for ADR 0016 objects and mixed
//! histories. Neither draft is allowed under [`crate::FormatPolicy::DurableOnly`].

mod format;
pub mod wire;

use alloc::collections::BTreeSet;
use alloc::string::String;
use alloc::vec::Vec;
use core::fmt;

use zeroize::Zeroize;

use crate::access::{ObjectKey, ObjectRef};
use crate::cid::Cid;
use crate::codec::PayloadCodecHeader;
use crate::envelope::{ObjectEnvelope, canonicalize_links};
use crate::error::{BoundKind, ObjectError};

pub use format::{
    COMMIT_V1, HISTORY_INDEX_V1, HeadTarget, HistoryFormat, decode_head_target_object,
};
pub use wire::{
    COMMIT_AUTHOR_SIGNING_DOMAIN, COMMIT_AUTHOR_TAG_ADVISORY_LABEL, COMMIT_AUTHOR_TAG_NONE,
    COMMIT_AUTHOR_TAG_SIGNED, COMMIT_PARENT_REF_TAG_BARE, COMMIT_PARENT_REF_TAG_KEYED,
    COMMITTED_AT_ABSENT, COMMITTED_AT_PRESENT, DRAFT_COMMIT_ENTITY_TYPE,
    DRAFT_COMMIT_SCHEMA_VERSION_V1, DRAFT_HISTORY_INDEX_ENTITY_TYPE,
    DRAFT_HISTORY_INDEX_SCHEMA_VERSION_V1, HISTORY_INDEX_PREV_ABSENT, HISTORY_INDEX_PREV_PRESENT,
    MIN_COMMIT_PARENT_REF_LEN, NAMESPACED_COMMIT_AUTHOR_SIGNING_DOMAIN,
    commit_author_signing_transcript, decode_commit, decode_commit_object,
    decode_commit_object_for_parent_ref, decode_commit_object_for_ref, decode_commit_parent_ref,
    decode_commit_parent_ref_prefix, decode_history_index, decode_history_index_object,
    encode_commit, encode_commit_object, encode_commit_parent_ref, encode_commit_parent_ref_into,
    encode_history_index, encode_history_index_object,
};

/// Normative bounds enforced on [`Commit`] and [`HistoryIndex`] payloads
/// (`draft-commit-v0`, ADR 0013).
///
/// Kept separate from [`crate::ObjectBounds`] so object-level framing ceilings
/// remain untouched while commit-layer bounds are independently configurable.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct CommitBounds {
    /// Maximum number of distinct parent commit references (`>= 2` per ADR 0013).
    pub max_commit_parents: usize,
    /// Maximum UTF-8 byte length of `Commit.message`.
    pub max_commit_message_bytes: usize,
    /// Maximum UTF-8 byte length of `CommitAuthor::AdvisoryLabel`.
    pub max_author_label_bytes: usize,
    /// Maximum byte length of `CommitAuthor::Signed.public_key`.
    pub max_author_public_key_bytes: usize,
    /// Maximum byte length of `CommitAuthor::Signed.signature`.
    pub max_author_signature_bytes: usize,
    /// Maximum number of distinct bare CIDs in `HistoryIndex.entries` (`>= 1`).
    pub max_history_index_entries: usize,
}

impl CommitBounds {
    /// Minimum permissible `max_commit_parents` per ADR 0013 so multi-parent
    /// merges and bounded staged conflict merges are always expressible.
    pub const MIN_COMMIT_PARENTS_LIMIT: usize = 2;

    /// Unstable Stage 2 draft default bounds for `draft-commit-v0`.
    pub const DRAFT_DEFAULT: Self = Self {
        max_commit_parents: 16,
        max_commit_message_bytes: 4_096,
        max_author_label_bytes: 256,
        max_author_public_key_bytes: 256,
        max_author_signature_bytes: 512,
        max_history_index_entries: 1_024,
    };

    /// Validates that these bounds satisfy ADR 0013 structural minimums
    /// (`max_commit_parents >= 2` and `max_history_index_entries >= 1`).
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] if any structural minimum is
    /// violated.
    pub const fn validate(&self) -> Result<(), ObjectError> {
        if self.max_commit_parents < Self::MIN_COMMIT_PARENTS_LIMIT {
            return Err(ObjectError::MalformedEncoding {
                detail: "CommitBounds.max_commit_parents must be at least 2",
            });
        }
        if self.max_history_index_entries == 0 {
            return Err(ObjectError::MalformedEncoding {
                detail: "CommitBounds.max_history_index_entries must be at least 1",
            });
        }
        Ok(())
    }
}

/// Tagged historical parent commit reference stored strictly inside a
/// [`Commit`] payload — never in host-visible [`ObjectEnvelope::links`]
/// (ADR 0003, ADR 0010, ADR 0013).
///
/// Key material inside [`Self::Keyed`] is held in a zeroize-on-drop,
/// constant-time-comparable [`ObjectKey`] whose [`fmt::Debug`] and
/// [`fmt::Display`] always print `[REDACTED]`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CommitParentRef {
    /// Cryptographic ancestry reference carrying zero key bytes.
    ///
    /// Mandatory on unencrypted commits, under eager revocation, and when
    /// withholding pre-join history from newly enrolled readers.
    Bare { cid: Cid },
    /// Optional encrypted-commit-only historical capability pairing the parent
    /// commit's [`Cid`] with its symmetric decryption [`ObjectKey`].
    ///
    /// Strictly forbidden inside unencrypted commits (`encryption = none`).
    Keyed { cid: Cid, key: ObjectKey },
}

impl CommitParentRef {
    /// Constructs a bare (zero-key) historical parent commit reference.
    #[must_use]
    pub const fn bare(cid: Cid) -> Self {
        Self::Bare { cid }
    }

    /// Constructs a keyed historical parent commit capability (valid only
    /// inside encrypted commits).
    #[must_use]
    pub const fn keyed(cid: Cid, key: ObjectKey) -> Self {
        Self::Keyed { cid, key }
    }

    /// Explicitly returns the bare parent commit [`Cid`].
    #[must_use]
    pub const fn cid(&self) -> &Cid {
        match self {
            Self::Bare { cid } | Self::Keyed { cid, .. } => cid,
        }
    }

    /// Returns the optional decryption [`ObjectKey`] for [`Self::Keyed`], or
    /// `None` for [`Self::Bare`].
    #[must_use]
    pub const fn key(&self) -> Option<&ObjectKey> {
        match self {
            Self::Bare { .. } => None,
            Self::Keyed { key, .. } => Some(key),
        }
    }

    /// Returns `true` if this parent reference is [`Self::Bare`].
    #[must_use]
    pub const fn is_bare(&self) -> bool {
        matches!(self, Self::Bare { .. })
    }

    /// Returns `true` if this parent reference is [`Self::Keyed`].
    #[must_use]
    pub const fn is_keyed(&self) -> bool {
        matches!(self, Self::Keyed { .. })
    }

    /// Consumes this reference and returns only its bare [`Cid`], dropping and
    /// zeroizing any attached [`ObjectKey`].
    #[must_use]
    pub fn into_cid(self) -> Cid {
        match self {
            Self::Bare { cid } => cid,
            Self::Keyed { cid, key } => {
                drop(key);
                cid
            }
        }
    }

    /// Converts this parent reference to the corresponding [`ObjectRef`] for
    /// capability-checked decoding via [`crate::decode_object_for_ref`],
    /// preserving ADR 0010 confidentiality-downgrade rejection on `Keyed`.
    #[must_use]
    pub fn to_object_ref(&self) -> ObjectRef {
        match self {
            Self::Bare { cid } => ObjectRef::public(cid.clone()),
            Self::Keyed { cid, key } => ObjectRef::keyed(cid.clone(), key.clone()),
        }
    }
}

impl fmt::Display for CommitParentRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bare { cid } => write!(f, "Bare({cid})"),
            Self::Keyed { cid, .. } => write!(f, "Keyed({cid}, [REDACTED])"),
        }
    }
}

/// Optional author attribution inside a [`Commit`] payload (ADR 0013).
///
/// Kept inside the opaque commit payload (encrypted on private collections,
/// never exposed to blind storage hosts).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CommitAuthor {
    /// Unsigned human-readable advisory label (non-empty bounded UTF-8).
    AdvisoryLabel(String),
    /// Self-contained cryptographic author assertion signing the canonical
    /// domain-separated commit transcript via an external signature scheme
    /// (zero production crypto lock-in).
    Signed {
        public_key: Vec<u8>,
        signature: Vec<u8>,
    },
}

impl CommitAuthor {
    /// Constructs a validated non-empty [`Self::AdvisoryLabel`].
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] if `label` is empty.
    pub fn advisory_label(label: impl Into<String>) -> Result<Self, ObjectError> {
        let label = label.into();
        if label.is_empty() {
            return Err(ObjectError::MalformedEncoding {
                detail: "commit author advisory label must not be empty",
            });
        }
        Ok(Self::AdvisoryLabel(label))
    }

    /// Constructs a validated [`Self::Signed`] with non-empty `public_key` and
    /// `signature`.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] if `public_key` or
    /// `signature` is empty.
    pub fn signed(public_key: Vec<u8>, signature: Vec<u8>) -> Result<Self, ObjectError> {
        if public_key.is_empty() {
            return Err(ObjectError::MalformedEncoding {
                detail: "commit author public key must not be empty",
            });
        }
        if signature.is_empty() {
            return Err(ObjectError::MalformedEncoding {
                detail: "commit author signature must not be empty",
            });
        }
        Ok(Self::Signed {
            public_key,
            signature,
        })
    }

    /// Validates non-emptiness and normative byte bounds under `bounds`.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] for empty fields or
    /// [`ObjectError::BoundsExceeded`] if any byte ceiling is exceeded.
    pub fn validate(&self, bounds: &CommitBounds) -> Result<(), ObjectError> {
        match self {
            Self::AdvisoryLabel(label) => {
                if label.is_empty() {
                    return Err(ObjectError::MalformedEncoding {
                        detail: "commit author advisory label must not be empty",
                    });
                }
                if label.len() > bounds.max_author_label_bytes {
                    return Err(ObjectError::BoundsExceeded {
                        kind: BoundKind::CommitAuthorLabelBytes,
                        actual: label.len(),
                        limit: bounds.max_author_label_bytes,
                    });
                }
            }
            Self::Signed {
                public_key,
                signature,
            } => {
                if public_key.is_empty() {
                    return Err(ObjectError::MalformedEncoding {
                        detail: "commit author public key must not be empty",
                    });
                }
                if public_key.len() > bounds.max_author_public_key_bytes {
                    return Err(ObjectError::BoundsExceeded {
                        kind: BoundKind::CommitAuthorPublicKeyBytes,
                        actual: public_key.len(),
                        limit: bounds.max_author_public_key_bytes,
                    });
                }
                if signature.is_empty() {
                    return Err(ObjectError::MalformedEncoding {
                        detail: "commit author signature must not be empty",
                    });
                }
                if signature.len() > bounds.max_author_signature_bytes {
                    return Err(ObjectError::BoundsExceeded {
                        kind: BoundKind::CommitAuthorSignatureBytes,
                        actual: signature.len(),
                        limit: bounds.max_author_signature_bytes,
                    });
                }
            }
        }
        Ok(())
    }
}

/// Outcome of verifying a [`Commit`]'s optional [`CommitAuthor`] attribution.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AuthorVerificationStatus {
    /// Commit carries no author (`author = None`).
    Anonymous,
    /// Commit carries an unsigned advisory label (`CommitAuthor::AdvisoryLabel`).
    AdvisoryLabel,
    /// Commit carries a [`CommitAuthor::Signed`] whose signature verified over
    /// the canonical domain-separated transcript.
    SignedVerified,
}

/// Schema-agnostic immutable ADR 0013 `Commit` entity chaining an edition's
/// `data_root` to zero or more historical parent commits.
///
/// Exact ADR 0013 payload fields (explicitly **no** `collection_id` and **no**
/// arbitrary metadata bag):
/// - `data_root: ObjectRef`
/// - `parents: Vec<CommitParentRef>` (`0..=max_commit_parents`, writer-ordered,
///   distinct CIDs, and strictly disjoint from `data_root.cid()`)
/// - `committed_at: Option<u64>` (strictly advisory; zero wall-clock reads)
/// - `message: String` (bounded UTF-8; may be empty)
/// - `author: Option<CommitAuthor>`
///
/// **Visible-link invariant:** A stored `Commit` object's host-visible
/// [`ObjectEnvelope::links`] is strictly `[data_root.cid()]` — never `parents`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Commit {
    format: HistoryFormat,
    data_root: ObjectRef,
    parents: Vec<CommitParentRef>,
    committed_at: Option<u64>,
    message: String,
    author: Option<CommitAuthor>,
}

impl Commit {
    /// Constructs and validates an original-format [`Commit`] against `bounds`.
    ///
    /// Preserves the writer's exact `parents` order while rejecting duplicate
    /// parent CIDs (even across mixed `Bare`/`Keyed` variants) and rejecting
    /// any parent whose CID equals `data_root.cid()` (regardless of reference
    /// variant) so no historical parent can ever appear in visible `links`.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] on invalid bounds, duplicate
    /// parent CIDs, a parent CID aliasing `data_root.cid()`, or empty author
    /// fields, or [`ObjectError::BoundsExceeded`] if any normative bound is
    /// exceeded.
    pub fn new(
        data_root: ObjectRef,
        parents: Vec<CommitParentRef>,
        committed_at: Option<u64>,
        message: impl Into<String>,
        author: Option<CommitAuthor>,
        bounds: &CommitBounds,
    ) -> Result<Self, ObjectError> {
        Self::new_with_format(
            HistoryFormat::Legacy,
            data_root,
            parents,
            committed_at,
            message,
            author,
            bounds,
        )
    }

    /// Select the stored layout **before** signing. The same selection governs
    /// encoding, signing and verification, including after a mixed-history read.
    /// Field validation and errors are the same as for [`Self::new`].
    pub fn new_with_format(
        format: HistoryFormat,
        data_root: ObjectRef,
        parents: Vec<CommitParentRef>,
        committed_at: Option<u64>,
        message: impl Into<String>,
        author: Option<CommitAuthor>,
        bounds: &CommitBounds,
    ) -> Result<Self, ObjectError> {
        let commit = Self {
            format,
            data_root,
            parents,
            committed_at,
            message: message.into(),
            author,
        };
        commit.validate(bounds)?;
        Ok(commit)
    }

    /// Constructs a validated genesis [`Commit`] (`parents = []`).
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] or
    /// [`ObjectError::BoundsExceeded`] if validation fails.
    pub fn genesis(
        data_root: ObjectRef,
        committed_at: Option<u64>,
        message: impl Into<String>,
        author: Option<CommitAuthor>,
        bounds: &CommitBounds,
    ) -> Result<Self, ObjectError> {
        Self::new(data_root, Vec::new(), committed_at, message, author, bounds)
    }

    /// Signs this commit's canonical domain-separated transcript for
    /// `public_key` using caller-supplied `signer`, attaching
    /// [`CommitAuthor::Signed`] and zeroizing the temporary transcript buffer.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] or
    /// [`ObjectError::BoundsExceeded`] if `bounds`, `public_key`, or the
    /// produced `signature` fail validation.
    pub fn sign_author<F>(
        mut self,
        public_key: Vec<u8>,
        signer: F,
        bounds: &CommitBounds,
    ) -> Result<Self, ObjectError>
    where
        F: FnOnce(&[u8]) -> Vec<u8>,
    {
        bounds.validate()?;
        if public_key.is_empty() {
            return Err(ObjectError::MalformedEncoding {
                detail: "commit author public key must not be empty",
            });
        }
        if public_key.len() > bounds.max_author_public_key_bytes {
            return Err(ObjectError::BoundsExceeded {
                kind: BoundKind::CommitAuthorPublicKeyBytes,
                actual: public_key.len(),
                limit: bounds.max_author_public_key_bytes,
            });
        }
        let mut transcript = self.author_signing_transcript(&public_key)?;
        let signature = signer(&transcript);
        transcript.zeroize();
        let author = CommitAuthor::signed(public_key, signature)?;
        author.validate(bounds)?;
        self.author = Some(author);
        self.validate(bounds)?;
        Ok(self)
    }

    /// Re-validates all structural invariants and bounds on this [`Commit`].
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] or
    /// [`ObjectError::BoundsExceeded`].
    pub fn validate(&self, bounds: &CommitBounds) -> Result<(), ObjectError> {
        bounds.validate()?;
        if self.parents.len() > bounds.max_commit_parents {
            return Err(ObjectError::BoundsExceeded {
                kind: BoundKind::CommitParents,
                actual: self.parents.len(),
                limit: bounds.max_commit_parents,
            });
        }
        let mut seen_parents = BTreeSet::new();
        for parent in &self.parents {
            if parent.cid() == self.data_root.cid() {
                return Err(ObjectError::MalformedEncoding {
                    detail: "commit parent CID must not equal data_root CID",
                });
            }
            if !seen_parents.insert(parent.cid()) {
                return Err(ObjectError::MalformedEncoding {
                    detail: "commit parents must have distinct CIDs",
                });
            }
        }
        if self.message.len() > bounds.max_commit_message_bytes {
            return Err(ObjectError::BoundsExceeded {
                kind: BoundKind::CommitMessageBytes,
                actual: self.message.len(),
                limit: bounds.max_commit_message_bytes,
            });
        }
        if let Some(author) = &self.author {
            author.validate(bounds)?;
        }
        Ok(())
    }

    /// Enforces ADR 0013's hard key-in-plaintext rule: if `header` declares
    /// `encryption = none`, neither `data_root` nor any entry in `parents` may
    /// carry symmetric [`ObjectKey`] bytes.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::KeyInPlaintext`] if `header` is unencrypted and
    /// [`Self::has_keyed_refs`] is `true`.
    pub fn validate_outer_codec(&self, header: &PayloadCodecHeader) -> Result<(), ObjectError> {
        if !header.is_encrypted() && self.has_keyed_refs() {
            Err(ObjectError::KeyInPlaintext)
        } else {
            Ok(())
        }
    }

    /// The layout of this commit, independent of its parents and data root.
    #[must_use]
    pub const fn format(&self) -> HistoryFormat {
        self.format
    }

    /// Returns the edition data DAG root reference.
    #[must_use]
    pub const fn data_root(&self) -> &ObjectRef {
        &self.data_root
    }

    /// Returns the writer-ordered list of distinct parent commit references.
    #[must_use]
    pub fn parents(&self) -> &[CommitParentRef] {
        &self.parents
    }

    /// Returns the optional strictly advisory UTC timestamp (never read from
    /// any host wall clock).
    #[must_use]
    pub const fn committed_at(&self) -> Option<u64> {
        self.committed_at
    }

    /// Returns the bounded UTF-8 commit summary message (may be empty).
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }

    /// Returns the optional commit author attribution.
    #[must_use]
    pub const fn author(&self) -> Option<&CommitAuthor> {
        self.author.as_ref()
    }

    /// Returns `true` if `data_root` is [`ObjectRef::Keyed`] or any parent is
    /// [`CommitParentRef::Keyed`].
    #[must_use]
    pub fn has_keyed_refs(&self) -> bool {
        self.data_root.is_keyed() || self.has_keyed_parents()
    }

    /// Returns `true` if any parent reference is [`CommitParentRef::Keyed`].
    #[must_use]
    pub fn has_keyed_parents(&self) -> bool {
        self.parents.iter().any(CommitParentRef::is_keyed)
    }

    /// Returns the exact single host-visible [`Cid`] link required for this
    /// commit (`[data_root.cid()]` — never `parents`, per ADR 0003 and
    /// ADR 0013).
    #[must_use]
    pub fn required_links(&self) -> [Cid; 1] {
        [self.data_root.cid().clone()]
    }

    /// Builds the canonical domain-separated [`CommitAuthor::Signed`] signing
    /// transcript binding the full entity prefix (including the UUID for
    /// namespaced commits), data root, ordered parents, time, message and key.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] if `public_key` is empty.
    pub fn author_signing_transcript(&self, public_key: &[u8]) -> Result<Vec<u8>, ObjectError> {
        commit_author_signing_transcript(self, public_key)
    }

    /// Returns the canonical domain-separated signing transcript for the
    /// embedded [`CommitAuthor::Signed::public_key`], or `None` if `author` is
    /// absent or [`CommitAuthor::AdvisoryLabel`].
    #[must_use]
    pub fn signed_author_transcript(&self) -> Option<Vec<u8>> {
        match &self.author {
            Some(CommitAuthor::Signed { public_key, .. }) => {
                self.author_signing_transcript(public_key).ok()
            }
            _ => None,
        }
    }

    /// Verifies this commit's optional [`CommitAuthor::Signed`] signature over
    /// the canonical domain-separated transcript via the caller-supplied
    /// `verifier(public_key, transcript, signature) -> bool` callback.
    ///
    /// Zeroizes the temporary transcript buffer immediately after `verifier`
    /// returns. Never invokes `verifier` when `author` is `None` or
    /// [`CommitAuthor::AdvisoryLabel`].
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::InvalidSignature`] (post-CID writer fault) if
    /// `author` is [`CommitAuthor::Signed`] and `verifier` returns `false`.
    pub fn verify_author_signature<F>(
        &self,
        verifier: F,
    ) -> Result<AuthorVerificationStatus, ObjectError>
    where
        F: FnOnce(&[u8], &[u8], &[u8]) -> bool,
    {
        match &self.author {
            None => Ok(AuthorVerificationStatus::Anonymous),
            Some(CommitAuthor::AdvisoryLabel(_)) => Ok(AuthorVerificationStatus::AdvisoryLabel),
            Some(CommitAuthor::Signed {
                public_key,
                signature,
            }) => {
                let mut transcript = self.author_signing_transcript(public_key)?;
                let ok = verifier(public_key, &transcript, signature);
                transcript.zeroize();
                if ok {
                    Ok(AuthorVerificationStatus::SignedVerified)
                } else {
                    Err(ObjectError::InvalidSignature)
                }
            }
        }
    }

    /// Consumes this commit and returns
    /// `(data_root, parents, committed_at, message, author)`.
    /// Save [`Self::format`] first if reconstructing a signed commit.
    #[must_use]
    pub fn into_parts(
        self,
    ) -> (
        ObjectRef,
        Vec<CommitParentRef>,
        Option<u64>,
        String,
        Option<CommitAuthor>,
    ) {
        (
            self.data_root,
            self.parents,
            self.committed_at,
            self.message,
            self.author,
        )
    }
}

/// Optional immutable blind archival `HistoryIndex` entity (ADR 0013).
///
/// Stored strictly as an unencrypted (`encryption = none`) object whose
/// host-visible [`ObjectEnvelope::links`] equal
/// `canonical_sort(entries ∪ prev_index)`. Supports both flat rolling windows
/// (`prev_index = None`) and paged archival chains (`prev_index = Some(H_prev)`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryIndex {
    format: HistoryFormat,
    entries: Vec<Cid>,
    prev_index: Option<Cid>,
}

impl HistoryIndex {
    /// Constructs and validates an original-format [`HistoryIndex`] against `bounds`.
    ///
    /// Enforces:
    /// - `1 <= entries.len() <= bounds.max_history_index_entries`.
    /// - All `entries` CIDs are strictly distinct (preserving writer order).
    /// - If `prev_index` is `Some(prev)`, `prev` does not appear in `entries`.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] or
    /// [`ObjectError::BoundsExceeded`].
    pub fn new(
        entries: Vec<Cid>,
        prev_index: Option<Cid>,
        bounds: &CommitBounds,
    ) -> Result<Self, ObjectError> {
        Self::new_with_format(HistoryFormat::Legacy, entries, prev_index, bounds)
    }

    /// Select this page's layout without prescribing the layout of any target
    /// or previous page. The same bounds and disjointness checks as [`Self::new`] apply.
    pub fn new_with_format(
        format: HistoryFormat,
        entries: Vec<Cid>,
        prev_index: Option<Cid>,
        bounds: &CommitBounds,
    ) -> Result<Self, ObjectError> {
        let index = Self {
            format,
            entries,
            prev_index,
        };
        index.validate(bounds)?;
        Ok(index)
    }

    /// Constructs a validated flat rolling-window [`HistoryIndex`]
    /// (`prev_index = None`).
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] or
    /// [`ObjectError::BoundsExceeded`].
    pub fn rolling_window(entries: Vec<Cid>, bounds: &CommitBounds) -> Result<Self, ObjectError> {
        Self::new(entries, None, bounds)
    }

    /// Constructs a validated paged archival [`HistoryIndex`] chaining to
    /// `prev_index`.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] or
    /// [`ObjectError::BoundsExceeded`].
    pub fn paged(
        entries: Vec<Cid>,
        prev_index: Cid,
        bounds: &CommitBounds,
    ) -> Result<Self, ObjectError> {
        Self::new(entries, Some(prev_index), bounds)
    }

    /// Re-validates all structural invariants and bounds on this
    /// [`HistoryIndex`].
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] or
    /// [`ObjectError::BoundsExceeded`].
    pub fn validate(&self, bounds: &CommitBounds) -> Result<(), ObjectError> {
        bounds.validate()?;
        if self.entries.is_empty() {
            return Err(ObjectError::MalformedEncoding {
                detail: "HistoryIndex must contain at least one entry",
            });
        }
        if self.entries.len() > bounds.max_history_index_entries {
            return Err(ObjectError::BoundsExceeded {
                kind: BoundKind::HistoryIndexEntries,
                actual: self.entries.len(),
                limit: bounds.max_history_index_entries,
            });
        }
        let mut seen = BTreeSet::new();
        for cid in &self.entries {
            if !seen.insert(cid) {
                return Err(ObjectError::MalformedEncoding {
                    detail: "HistoryIndex entries must have distinct CIDs",
                });
            }
        }
        if let Some(prev) = &self.prev_index
            && seen.contains(prev)
        {
            return Err(ObjectError::MalformedEncoding {
                detail: "HistoryIndex prev_index must not appear in entries",
            });
        }
        Ok(())
    }

    /// Validates that a `HistoryIndex`'s outer object declares
    /// `encryption = none` per ADR 0013.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] if `header.is_encrypted()`.
    pub const fn validate_outer_codec(header: &PayloadCodecHeader) -> Result<(), ObjectError> {
        if header.is_encrypted() {
            Err(ObjectError::MalformedEncoding {
                detail: "HistoryIndex outer object must declare encryption = none",
            })
        } else {
            Ok(())
        }
    }

    /// The layout of this page, independent of any earlier page.
    #[must_use]
    pub const fn format(&self) -> HistoryFormat {
        self.format
    }

    /// Returns the writer-ordered distinct archived edition target CIDs
    /// (`C_i` for public collections; `E_i` for private/capability-encrypted
    /// collections).
    #[must_use]
    pub fn entries(&self) -> &[Cid] {
        &self.entries
    }

    /// Returns the optional preceding archival index page CID.
    #[must_use]
    pub const fn prev_index(&self) -> Option<&Cid> {
        self.prev_index.as_ref()
    }

    /// Returns the exact canonically sorted, duplicate-free host-visible
    /// `links` required for this `HistoryIndex`:
    /// `canonical_sort(entries ∪ prev_index)`.
    #[must_use]
    pub fn required_links(&self) -> Vec<Cid> {
        canonicalize_links(
            self.entries
                .iter()
                .cloned()
                .chain(self.prev_index.iter().cloned()),
        )
    }

    /// Consumes this index and returns `(entries, prev_index)`.
    #[must_use]
    pub fn into_parts(self) -> (Vec<Cid>, Option<Cid>) {
        (self.entries, self.prev_index)
    }
}

/// Pure Step 6 validator for [`Commit`] visible links (ADR 0003, ADR 0013):
/// verifies that `envelope.links()` equals strictly `[commit.data_root().cid()]`
/// (parents must never appear in visible `links`).
///
/// # Errors
///
/// Returns [`ObjectError::LinkMismatch`] listing any missing or extra CIDs in
/// canonical sorted order.
pub fn verify_commit_links(envelope: &ObjectEnvelope, commit: &Commit) -> Result<(), ObjectError> {
    envelope.verify_required_links(core::iter::once(commit.data_root().cid()))
}

/// Pure codec validator for [`Commit`] (ADR 0010, ADR 0013): hard-rejects
/// unencrypted commits (`encryption = none`) carrying [`ObjectRef::Keyed`]
/// `data_root` or any [`CommitParentRef::Keyed`] parent.
///
/// # Errors
///
/// Returns [`ObjectError::KeyInPlaintext`] if `header` is unencrypted and
/// `commit` carries any symmetric decryption key.
pub fn verify_commit_codec(
    header: &PayloadCodecHeader,
    commit: &Commit,
) -> Result<(), ObjectError> {
    commit.validate_outer_codec(header)
}

/// Pure Step 6 validator for [`HistoryIndex`] visible links (ADR 0013):
/// verifies that `envelope.links()` equals strictly
/// `canonical_sort(entries ∪ prev_index)`.
///
/// # Errors
///
/// Returns [`ObjectError::LinkMismatch`] listing any missing or extra CIDs in
/// canonical sorted order.
pub fn verify_history_index_links(
    envelope: &ObjectEnvelope,
    index: &HistoryIndex,
) -> Result<(), ObjectError> {
    let required = index.required_links();
    envelope.verify_required_links(required.iter())
}

/// Pure codec validator for [`HistoryIndex`] (ADR 0013): requires
/// `encryption = none` on the outer stored object.
///
/// # Errors
///
/// Returns [`ObjectError::MalformedEncoding`] if `header.is_encrypted()`.
pub const fn verify_history_index_codec(header: &PayloadCodecHeader) -> Result<(), ObjectError> {
    HistoryIndex::validate_outer_codec(header)
}

/// Convenience wrapper around [`Commit::verify_author_signature`].
///
/// # Errors
///
/// Returns [`ObjectError::InvalidSignature`] if `commit` carries a
/// [`CommitAuthor::Signed`] author and `verifier` returns `false`.
pub fn verify_commit_author_signature<F>(
    commit: &Commit,
    verifier: F,
) -> Result<AuthorVerificationStatus, ObjectError>
where
    F: FnOnce(&[u8], &[u8], &[u8]) -> bool,
{
    commit.verify_author_signature(verifier)
}

#[cfg(test)]
mod tests;
