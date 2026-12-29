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
use crate::id::{FormatPolicy, RESERVED_MAX, RESERVED_ZERO, is_draft_id, is_durable_id};

/// Encoded byte length of the `envelope_version` prefix field (`u8`).
pub const ENVELOPE_VERSION_LEN: usize = 1;

/// Minimum encoded byte length required to frame the variable-length link list
/// (at least one byte for a link count or list delimiter before the opaque
/// payload section). Actual wire codecs may use wider framing.
pub const MIN_LINK_COUNT_FRAMING_LEN: usize = 1;

/// Host-readable object envelope version identifier (ADR 0003, ADR 0009).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EnvelopeVersion(u8);

impl EnvelopeVersion {
    /// Frozen public-object-v1 envelope.
    pub const V1: Self = Self(0x01);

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
        matches!(self, Self::V1 | Self::DRAFT_V1)
    }
}

impl fmt::Debug for EnvelopeVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::V1 => f.write_str("EnvelopeVersion::V1"),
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
        validate_next_link(&window[0], &window[1], index + 1)?;
    }
    Ok(())
}

pub(crate) fn validate_next_link(prev: &Cid, next: &Cid, index: usize) -> Result<(), ObjectError> {
    let kind = match prev.cmp(next) {
        Ordering::Less => return Ok(()),
        Ordering::Equal => LinkOrderViolation::Duplicate,
        Ordering::Greater => LinkOrderViolation::Unsorted,
    };
    Err(ObjectError::UnsortedOrDuplicateLinks { index, kind })
}

pub(crate) fn check_link_ids(
    links: &[Cid],
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<(), ObjectError> {
    bounds.link_count(links.len() as u64, policy)?;
    if policy == FormatPolicy::DurableOnly {
        for link in links {
            link.validate_public_reference()?;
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
    // The wire reader checks version, bounds, CID policy and adjacent pairs
    // as it consumes them, before copying the opaque remainder.
    pub(crate) fn from_parsed_parts(
        version: EnvelopeVersion,
        links: Vec<Cid>,
        payload_section: Vec<u8>,
    ) -> Self {
        Self {
            version,
            links,
            payload_section,
        }
    }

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
    /// Enforces `bounds.max_links` and checks that the envelope's minimum
    /// encoded byte size ([`Self::min_encoded_len`]: 1-byte `envelope_version`,
    /// at least 1 byte of link-list framing, all canonical child CID bytes, and
    /// `payload_section.len()`) fits within `bounds.max_raw_object_bytes`.
    /// Callers with an exact wire-encoded length should additionally verify
    /// with [`Self::validate_with_encoded_len`].
    ///
    /// # Errors
    ///
    /// - [`ObjectError::UnknownEnvelopeVersion`] if `version` is unsupported or
    ///   disallowed under `policy`.
    /// - [`ObjectError::BoundsExceeded`] if `links.len()` exceeds `bounds.max_links`
    ///   or the minimum encoded object size exceeds `bounds.max_raw_object_bytes`.
    /// - [`ObjectError::UnsortedOrDuplicateLinks`] if `links` is non-canonical.
    pub fn new_with_policy(
        version: EnvelopeVersion,
        links: Vec<Cid>,
        payload_section: Vec<u8>,
        bounds: &ObjectBounds,
        policy: FormatPolicy,
    ) -> Result<Self, ObjectError> {
        validate_envelope_parts_with_policy(
            version,
            &links,
            &payload_section,
            None,
            bounds,
            policy,
        )?;
        Ok(Self {
            version,
            links,
            payload_section,
        })
    }

    /// Returns the lower bound on this envelope's canonical raw encoded byte
    /// length, accounting for [`ENVELOPE_VERSION_LEN`],
    /// [`MIN_LINK_COUNT_FRAMING_LEN`], every child CID's canonical byte length,
    /// and `payload_section.len()`, or `None` on `usize` overflow.
    ///
    /// Concrete wire codecs may add wider link-count framing overhead; pass the
    /// exact wire length to [`Self::validate_with_encoded_len`] when available.
    #[must_use]
    pub fn min_encoded_len(&self) -> Option<usize> {
        min_encoded_len_for_parts(&self.links, &self.payload_section)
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

    /// Re-verifies this envelope's invariants against explicit `bounds` and `policy`,
    /// enforcing `bounds.max_links` and [`Self::min_encoded_len`] against
    /// `bounds.max_raw_object_bytes`.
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
        validate_envelope_parts_with_policy(
            self.version,
            &self.links,
            &self.payload_section,
            None,
            bounds,
            policy,
        )
    }

    /// Re-verifies this envelope's invariants against explicit `bounds`,
    /// `policy`, and the exact wire-encoded `encoded_len` in bytes.
    ///
    /// # Errors
    ///
    /// - [`ObjectError::UnknownEnvelopeVersion`] if `version` is unsupported or
    ///   disallowed under `policy`.
    /// - [`ObjectError::MalformedEncoding`] if `encoded_len` is smaller than
    ///   [`Self::min_encoded_len`].
    /// - [`ObjectError::BoundsExceeded`] if `links.len()` exceeds
    ///   `bounds.max_links` or `encoded_len` exceeds `bounds.max_raw_object_bytes`.
    /// - [`ObjectError::UnsortedOrDuplicateLinks`] if `links` is non-canonical.
    pub fn validate_with_encoded_len(
        &self,
        encoded_len: usize,
        bounds: &ObjectBounds,
        policy: FormatPolicy,
    ) -> Result<(), ObjectError> {
        validate_envelope_parts_with_policy(
            self.version,
            &self.links,
            &self.payload_section,
            Some(encoded_len),
            bounds,
            policy,
        )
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
        let required: BTreeSet<_> = required_cids.into_iter().collect();
        if self.version == EnvelopeVersion::V1 {
            for cid in &required {
                cid.validate_public_reference()?;
            }
        }
        compare_links(&self.links, required)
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
        let mut required = BTreeSet::new();
        for reference in required_refs {
            if self.version == EnvelopeVersion::V1 {
                reference.validate_public()?;
            }
            required.insert(reference.cid());
        }
        compare_links(&self.links, required)
    }
}

fn compare_links(links: &[Cid], required: BTreeSet<&Cid>) -> Result<(), ObjectError> {
    let visible: BTreeSet<&Cid> = links.iter().collect();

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

fn min_encoded_len_for_parts(links: &[Cid], payload_section: &[u8]) -> Option<usize> {
    let mut total = ENVELOPE_VERSION_LEN.checked_add(MIN_LINK_COUNT_FRAMING_LEN)?;
    for cid in links {
        total = total.checked_add(cid.as_canonical_bytes().len())?;
    }
    total.checked_add(payload_section.len())
}

fn validate_envelope_parts_with_policy(
    version: EnvelopeVersion,
    links: &[Cid],
    payload_section: &[u8],
    encoded_len: Option<usize>,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<(), ObjectError> {
    validate_envelope_version(version, policy)?;
    check_link_ids(links, bounds, policy)?;
    let min_encoded = if policy == FormatPolicy::DurableOnly {
        crate::wire::envelope_parts_encoded_len(links, payload_section.len())
    } else {
        min_encoded_len_for_parts(links, payload_section)
    }
    .ok_or(ObjectError::BoundsExceeded {
        kind: BoundKind::RawObjectBytes,
        actual: usize::MAX,
        limit: bounds.max_raw_object_bytes,
    })?;
    let effective_len = match encoded_len {
        Some(len) if len < min_encoded => {
            return Err(ObjectError::MalformedEncoding {
                detail: "declared encoded object length is smaller than minimum envelope size",
            });
        }
        Some(len) => len,
        None => min_encoded,
    };
    bounds.check_encoded_size(effective_len, policy)?;
    validate_canonical_links(links)
}

pub(crate) fn validate_envelope_version(
    version: EnvelopeVersion,
    policy: FormatPolicy,
) -> Result<(), ObjectError> {
    if policy == FormatPolicy::DurableOnly
        && matches!(version.as_u8(), RESERVED_ZERO | RESERVED_MAX)
    {
        return Err(ObjectError::MalformedEncoding {
            detail: "reserved envelope version",
        });
    }
    if !version.is_supported() || version.is_draft() != policy.allows_draft() {
        return Err(ObjectError::UnknownEnvelopeVersion { version });
    }
    Ok(())
}
