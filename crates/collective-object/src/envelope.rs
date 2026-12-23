//! Host-readable object envelopes and visible link invariants (ADR 0003, ADR 0009).
//!
//! Every stored object consists of a minimal visible envelope (`envelope_version`
//! and canonically sorted, duplicate-free bare `links`) followed by an opaque
//! `payload_section` that hosts never interpret.

use alloc::collections::BTreeSet;
use alloc::vec::Vec;
use core::cmp::Ordering;
use core::fmt;

use crate::access::ObjectRef;
use crate::cid::Cid;
use crate::error::{BoundKind, LinkOrderViolation, ObjectBounds, ObjectError};
use crate::id::{FormatPolicy, is_draft_id, is_durable_id};

/// Host-readable object envelope version identifier (ADR 0003, ADR 0009).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EnvelopeVersion(u8);

impl EnvelopeVersion {
    /// Unstable Stage 1 simulation envelope version (draft namespace `0x80..=0xFE`).
    ///
    /// Rejected by durable readers and never promoted in place to a durable ID.
    pub const DRAFT_V1: Self = Self(0x81);

    /// Wraps a raw numeric envelope version identifier.
    #[must_use]
    pub const fn from_u8(raw: u8) -> Self {
        Self(raw)
    }

    /// Returns the raw numeric envelope version identifier.
    #[must_use]
    pub const fn as_u8(self) -> u8 {
        self.0
    }

    /// Returns `true` if this identifier lies in the unstable/draft namespace.
    #[must_use]
    pub const fn is_draft(self) -> bool {
        is_draft_id(self.0)
    }

    /// Returns `true` if this identifier lies in the frozen durable namespace.
    #[must_use]
    pub const fn is_durable(self) -> bool {
        is_durable_id(self.0)
    }

    /// Returns `true` if this build understands how to parse links for this version.
    #[must_use]
    pub const fn is_supported(self) -> bool {
        matches!(self, Self::DRAFT_V1)
    }
}

impl fmt::Debug for EnvelopeVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::DRAFT_V1 => f.write_str("EnvelopeVersion::DRAFT_V1"),
            Self(raw) => write!(f, "EnvelopeVersion(0x{raw:02x})"),
        }
    }
}

/// Validates that `links` is strictly sorted in unsigned-byte lexicographic
/// order of each CID's canonical binary encoding and contains no duplicates
/// (ADR 0003, ADR 0009).
///
/// Hosts must reject non-canonical link lists rather than repairing them.
///
/// # Errors
///
/// Returns [`ObjectError::UnsortedOrDuplicateLinks`] at the first violating index.
pub fn validate_canonical_links(links: &[Cid]) -> Result<(), ObjectError> {
    for (index, window) in links.windows(2).enumerate() {
        let pair_index = index + 1;
        match window[0].cmp(&window[1]) {
            Ordering::Less => {}
            Ordering::Equal => {
                return Err(ObjectError::UnsortedOrDuplicateLinks {
                    index: pair_index,
                    kind: LinkOrderViolation::Duplicate,
                });
            }
            Ordering::Greater => {
                return Err(ObjectError::UnsortedOrDuplicateLinks {
                    index: pair_index,
                    kind: LinkOrderViolation::Unsorted,
                });
            }
        }
    }
    Ok(())
}

/// Builds a canonically sorted, duplicate-free `Vec<Cid>` for application
/// writers constructing an [`ObjectEnvelope`] (ADR 0003).
#[must_use]
pub fn canonicalize_links(links: impl IntoIterator<Item = Cid>) -> Vec<Cid> {
    let mut sorted: Vec<Cid> = links.into_iter().collect();
    sorted.sort();
    sorted.dedup();
    sorted
}

/// Extracts bare [`Cid`] values from required [`ObjectRef`] child references
/// via explicit `.cid()` calls and returns them in canonical sorted,
/// duplicate-free order for visible envelope `links` (ADR 0003, ADR 0010).
#[must_use]
pub fn canonical_links_from_refs<'a>(refs: impl IntoIterator<Item = &'a ObjectRef>) -> Vec<Cid> {
    canonicalize_links(refs.into_iter().map(|r| r.cid().clone()))
}

/// Host-readable portion of an immutable stored object paired with its opaque
/// payload section (ADR 0003, ADR 0009).
///
/// Invariants guaranteed for every constructed `ObjectEnvelope`:
/// - `version` is supported (an unfamiliar `envelope_version` fails with
///   [`ObjectError::UnknownEnvelopeVersion`] and never produces an envelope with
///   empty links).
/// - `links` is strictly sorted in unsigned-byte lexicographic order of each
///   CID's canonical binary encoding and contains no duplicates.
/// - `payload_section` is kept strictly opaque; hosts never parse or validate it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectEnvelope {
    version: EnvelopeVersion,
    links: Vec<Cid>,
    payload_section: Vec<u8>,
}

impl ObjectEnvelope {
    /// Constructs and validates an [`ObjectEnvelope`] under [`FormatPolicy::AllowDraft`].
    ///
    /// Checks `version` first so unfamiliar envelope versions always yield
    /// [`ObjectError::UnknownEnvelopeVersion`] (intact bytes, unknown children —
    /// never empty links), then enforces strict canonical sorting and uniqueness
    /// on `links`.
    ///
    /// # Errors
    ///
    /// - [`ObjectError::UnknownEnvelopeVersion`] if `version` is unsupported.
    /// - [`ObjectError::UnsortedOrDuplicateLinks`] if `links` is unsorted or has duplicates.
    pub fn new(
        version: EnvelopeVersion,
        links: Vec<Cid>,
        payload_section: Vec<u8>,
    ) -> Result<Self, ObjectError> {
        validate_envelope_version(version, FormatPolicy::AllowDraft)?;
        validate_canonical_links(&links)?;
        Ok(Self {
            version,
            links,
            payload_section,
        })
    }

    /// Constructs and validates an [`ObjectEnvelope`] with explicit normative
    /// bounds and [`FormatPolicy`] enforcement (ADR 0009 Step 2).
    ///
    /// # Errors
    ///
    /// - [`ObjectError::UnknownEnvelopeVersion`] if `version` is unsupported or
    ///   disallowed under `policy`.
    /// - [`ObjectError::BoundsExceeded`] if `links.len()` exceeds `bounds.max_links`
    ///   or `payload_section.len()` exceeds `bounds.max_raw_object_bytes`.
    /// - [`ObjectError::UnsortedOrDuplicateLinks`] if `links` is non-canonical.
    pub fn new_with_policy(
        version: EnvelopeVersion,
        links: Vec<Cid>,
        payload_section: Vec<u8>,
        bounds: &ObjectBounds,
        policy: FormatPolicy,
    ) -> Result<Self, ObjectError> {
        validate_envelope_version(version, policy)?;
        if links.len() > bounds.max_links {
            return Err(ObjectError::BoundsExceeded {
                kind: BoundKind::LinkCount,
                actual: links.len(),
                limit: bounds.max_links,
            });
        }
        if payload_section.len() > bounds.max_raw_object_bytes {
            return Err(ObjectError::BoundsExceeded {
                kind: BoundKind::RawObjectBytes,
                actual: payload_section.len(),
                limit: bounds.max_raw_object_bytes,
            });
        }
        validate_canonical_links(&links)?;
        Ok(Self {
            version,
            links,
            payload_section,
        })
    }

    /// Re-verifies this envelope's invariants under [`FormatPolicy::AllowDraft`].
    ///
    /// # Errors
    ///
    /// Returns an [`ObjectError`] if any envelope invariant fails.
    pub fn validate(&self) -> Result<(), ObjectError> {
        validate_envelope_version(self.version, FormatPolicy::AllowDraft)?;
        validate_canonical_links(&self.links)
    }

    /// Re-verifies this envelope's invariants against explicit `bounds` and `policy`.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::UnknownEnvelopeVersion`], [`ObjectError::BoundsExceeded`],
    /// or [`ObjectError::UnsortedOrDuplicateLinks`].
    pub fn validate_with_policy(
        &self,
        bounds: &ObjectBounds,
        policy: FormatPolicy,
    ) -> Result<(), ObjectError> {
        validate_envelope_version(self.version, policy)?;
        if self.links.len() > bounds.max_links {
            return Err(ObjectError::BoundsExceeded {
                kind: BoundKind::LinkCount,
                actual: self.links.len(),
                limit: bounds.max_links,
            });
        }
        if self.payload_section.len() > bounds.max_raw_object_bytes {
            return Err(ObjectError::BoundsExceeded {
                kind: BoundKind::RawObjectBytes,
                actual: self.payload_section.len(),
                limit: bounds.max_raw_object_bytes,
            });
        }
        validate_canonical_links(&self.links)
    }

    /// Returns the object envelope format version.
    #[must_use]
    pub const fn version(&self) -> EnvelopeVersion {
        self.version
    }

    /// Returns the canonically sorted, duplicate-free bare child CIDs.
    #[must_use]
    pub fn links(&self) -> &[Cid] {
        &self.links
    }

    /// Returns the opaque payload section bytes (starting with the unencrypted
    /// payload codec header, never interpreted by hosts).
    #[must_use]
    pub fn payload_section(&self) -> &[u8] {
        &self.payload_section
    }

    /// Consumes the envelope and returns `(version, links, payload_section)`.
    #[must_use]
    pub fn into_parts(self) -> (EnvelopeVersion, Vec<Cid>, Vec<u8>) {
        (self.version, self.links, self.payload_section)
    }

    /// Cross-checks that `self.links()` matches the exact set of required child
    /// CIDs declared by a decoded application entity (ADR 0003, ADR 0009 Step 6).
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::LinkMismatch`] listing any missing or extra CIDs
    /// in canonical sorted order.
    pub fn verify_required_links<'a>(
        &self,
        required_cids: impl IntoIterator<Item = &'a Cid>,
    ) -> Result<(), ObjectError> {
        let required: BTreeSet<&Cid> = required_cids.into_iter().collect();
        let visible: BTreeSet<&Cid> = self.links.iter().collect();

        let missing: Vec<Cid> = required
            .difference(&visible)
            .map(|cid| (*cid).clone())
            .collect();
        let extra: Vec<Cid> = visible
            .difference(&required)
            .map(|cid| (*cid).clone())
            .collect();

        if missing.is_empty() && extra.is_empty() {
            Ok(())
        } else {
            Err(ObjectError::LinkMismatch { missing, extra })
        }
    }

    /// Cross-checks that `self.links()` matches the bare CIDs of all required
    /// [`ObjectRef`] child references inside a decoded entity (ADR 0003, ADR 0010).
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::LinkMismatch`] listing any missing or extra CIDs.
    pub fn verify_required_refs<'a>(
        &self,
        required_refs: impl IntoIterator<Item = &'a ObjectRef>,
    ) -> Result<(), ObjectError> {
        self.verify_required_links(required_refs.into_iter().map(ObjectRef::cid))
    }
}

fn validate_envelope_version(
    version: EnvelopeVersion,
    policy: FormatPolicy,
) -> Result<(), ObjectError> {
    if !version.is_supported() || (!policy.allows_draft() && version.is_draft()) {
        return Err(ObjectError::UnknownEnvelopeVersion { version });
    }
    Ok(())
}
