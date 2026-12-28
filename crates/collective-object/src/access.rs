//! Read access-control reference types and access envelopes (ADR 0010).
//!
//! Host, storage, and transport crates accept only bare [`Cid`] values.
//! [`ObjectKey`], [`ObjectRef`], and [`AccessEnvelope`] stay isolated inside
//! `collective-object` and application entity payloads so decryption keys never
//! leak into host records, logs, or visible object links.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::cmp::Ordering;
use core::fmt;

use subtle::ConstantTimeEq;
use zeroize::{Zeroize, ZeroizeOnDrop};

use crate::cid::Cid;
use crate::codec::PayloadCodecHeader;
use crate::entity::{CORE_NAMESPACE_UUID, CoreFormat, Schema};
use crate::envelope::{canonicalize_links, validate_canonical_links};
use crate::error::{BoundKind, ObjectError};

/// Exact identity in `draft-namespaced-access-envelope-v0`.
pub const ACCESS_ENVELOPE_V1: Schema<'static> = Schema {
    namespace_uuid: CORE_NAMESPACE_UUID,
    entity_type: "access-envelope",
    schema_version: 1,
};

/// Opaque symmetric object decryption key (ADR 0010).
///
/// Security invariants:
/// - `Debug` and `Display` always redact key bytes (never leaking key material
///   into logs, traces, or error messages).
/// - Memory is zeroized on drop via `zeroize` without any `unsafe` code in this
///   crate (`#[forbid(unsafe_code)]`).
/// - Equality uses constant-time byte comparison via `subtle::ConstantTimeEq`.
/// - No implicit `Deref`, `AsRef`, or `From`/`Into` coercions expose raw bytes.
pub struct ObjectKey {
    bytes: Box<[u8]>,
}

impl ObjectKey {
    /// Recommended symmetric key length in bytes (256-bit key).
    pub const RECOMMENDED_LEN: usize = 32;

    /// Maximum supported symmetric key length in bytes.
    pub const MAX_LEN: usize = u8::MAX as usize;

    /// Constructs an [`ObjectKey`] from a fixed 32-byte array, zeroizing the
    /// local array copy after moving key bytes into the owned buffer.
    #[must_use]
    pub fn from_array(mut bytes: [u8; Self::RECOMMENDED_LEN]) -> Self {
        let boxed = Box::<[u8]>::from(bytes.as_slice());
        bytes.zeroize();
        Self { bytes: boxed }
    }

    /// Constructs an [`ObjectKey`] by copying key bytes from a slice.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] if `bytes` is empty, or
    /// [`ObjectError::BoundsExceeded`] if `bytes.len() > Self::MAX_LEN`.
    pub fn from_slice(bytes: &[u8]) -> Result<Self, ObjectError> {
        validate_key_len(bytes.len())?;
        Ok(Self {
            bytes: Box::from(bytes),
        })
    }

    /// Constructs an [`ObjectKey`] from an owned `Vec<u8>`.
    ///
    /// Avoids leaving unzeroized copies behind: if `bytes` has spare capacity
    /// (which would cause `into_boxed_slice` to reallocate) or fails validation,
    /// the original buffer is explicitly zeroized before being dropped.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] if `bytes` is empty, or
    /// [`ObjectError::BoundsExceeded`] if `bytes.len() > Self::MAX_LEN`.
    pub fn from_vec(mut bytes: Vec<u8>) -> Result<Self, ObjectError> {
        if let Err(err) = validate_key_len(bytes.len()) {
            bytes.zeroize();
            return Err(err);
        }
        if bytes.capacity() == bytes.len() {
            Ok(Self {
                bytes: bytes.into_boxed_slice(),
            })
        } else {
            let boxed = Box::<[u8]>::from(bytes.as_slice());
            bytes.zeroize();
            Ok(Self { bytes: boxed })
        }
    }

    /// Explicitly accesses the raw symmetric key bytes for cryptographic operations.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Returns the length of this key in bytes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    /// Returns `true` if the key has length 0 (always `false` for valid keys).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    pub(crate) fn zeroize_in_place(&mut self) {
        self.bytes.zeroize();
    }
}

fn validate_key_len(len: usize) -> Result<(), ObjectError> {
    if len == 0 {
        return Err(ObjectError::MalformedEncoding {
            detail: "object key must not be empty",
        });
    }
    if len > ObjectKey::MAX_LEN {
        return Err(ObjectError::BoundsExceeded {
            kind: BoundKind::KeyBytes,
            actual: len,
            limit: ObjectKey::MAX_LEN,
        });
    }
    Ok(())
}

impl Clone for ObjectKey {
    fn clone(&self) -> Self {
        Self {
            bytes: Box::from(self.bytes.as_ref()),
        }
    }
}

impl PartialEq for ObjectKey {
    fn eq(&self, other: &Self) -> bool {
        bool::from(self.bytes.as_ref().ct_eq(other.bytes.as_ref()))
    }
}

impl Eq for ObjectKey {}

impl Drop for ObjectKey {
    fn drop(&mut self) {
        self.zeroize_in_place();
    }
}

impl ZeroizeOnDrop for ObjectKey {}

impl fmt::Debug for ObjectKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ObjectKey([REDACTED])")
    }
}

impl fmt::Display for ObjectKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

/// Tagged child reference stored strictly inside application entity payloads
/// (ADR 0003, ADR 0010).
///
/// Exposes an explicit [`.cid()`](Self::cid) accessor for constructing visible
/// envelope `links` and fetching raw bytes from host storage/transport without
/// any implicit coercions that could smuggle keys across crate boundaries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ObjectRef {
    /// Reference to an unencrypted object (`encryption = none`, 0 key bytes).
    Public { cid: Cid },
    /// Read capability referencing an encrypted object (`encryption != none`).
    Keyed { cid: Cid, key: ObjectKey },
}

impl ObjectRef {
    /// Constructs a public (unencrypted) object reference.
    #[must_use]
    pub const fn public(cid: Cid) -> Self {
        Self::Public { cid }
    }

    /// Constructs a keyed (encrypted) read-capability object reference.
    #[must_use]
    pub const fn keyed(cid: Cid, key: ObjectKey) -> Self {
        Self::Keyed { cid, key }
    }

    /// Explicitly returns the bare [`Cid`] referenced by either variant.
    #[must_use]
    pub const fn cid(&self) -> &Cid {
        match self {
            Self::Public { cid } | Self::Keyed { cid, .. } => cid,
        }
    }

    /// Returns the symmetric [`ObjectKey`] for [`Self::Keyed`], or `None` for
    /// [`Self::Public`].
    #[must_use]
    pub const fn key(&self) -> Option<&ObjectKey> {
        match self {
            Self::Public { .. } => None,
            Self::Keyed { key, .. } => Some(key),
        }
    }

    /// Returns `true` if this reference is [`Self::Public`].
    #[must_use]
    pub const fn is_public(&self) -> bool {
        matches!(self, Self::Public { .. })
    }

    /// Returns `true` if this reference is [`Self::Keyed`].
    #[must_use]
    pub const fn is_keyed(&self) -> bool {
        matches!(self, Self::Keyed { .. })
    }

    /// Consumes this reference and returns only its bare [`Cid`], dropping and
    /// zeroizing any attached [`ObjectKey`].
    #[must_use]
    pub fn into_cid(self) -> Cid {
        match self {
            Self::Public { cid } => cid,
            Self::Keyed { cid, key } => {
                drop(key);
                cid
            }
        }
    }
}

impl fmt::Display for ObjectRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Public { cid } => write!(f, "Public({cid})"),
            Self::Keyed { cid, .. } => write!(f, "Keyed({cid}, [REDACTED])"),
        }
    }
}

/// Opaque recipient-anonymous wrapped grant slot inside an [`AccessEnvelope`]
/// (ADR 0010).
///
/// Reveals no recipient identity or static public key. Ordered canonically in
/// unsigned-byte lexicographic order of its opaque bytes.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AccessSlot {
    bytes: Box<[u8]>,
}

impl AccessSlot {
    /// Constructs a validated non-empty opaque [`AccessSlot`].
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] if `bytes` is empty.
    pub fn new(bytes: Vec<u8>) -> Result<Self, ObjectError> {
        if bytes.is_empty() {
            return Err(ObjectError::MalformedEncoding {
                detail: "access envelope slot must not be empty",
            });
        }
        Ok(Self {
            bytes: bytes.into_boxed_slice(),
        })
    }

    /// Constructs a validated non-empty opaque [`AccessSlot`] from a byte slice.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] if `bytes` is empty.
    pub fn from_slice(bytes: &[u8]) -> Result<Self, ObjectError> {
        if bytes.is_empty() {
            return Err(ObjectError::MalformedEncoding {
                detail: "access envelope slot must not be empty",
            });
        }
        Ok(Self {
            bytes: Box::from(bytes),
        })
    }

    /// Returns the opaque wrapped grant bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Returns the slot length in bytes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    /// Returns `true` if the slot has length 0 (always `false` for valid slots).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    /// Consumes the slot and returns its owned opaque bytes without copying.
    #[must_use]
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes.into_vec()
    }
}

/// Validates that `slots` are strictly sorted in unsigned-byte lexicographic
/// order of their opaque bytes with no duplicates (ADR 0010).
///
/// # Errors
///
/// Returns [`ObjectError::MalformedEncoding`] if any adjacent pair is unsorted
/// or duplicated.
pub fn validate_canonical_slots(slots: &[AccessSlot]) -> Result<(), ObjectError> {
    for window in slots.windows(2) {
        match window[0].cmp(&window[1]) {
            Ordering::Less => {}
            Ordering::Equal => {
                return Err(ObjectError::MalformedEncoding {
                    detail: "access envelope slots contain duplicate entries",
                });
            }
            Ordering::Greater => {
                return Err(ObjectError::MalformedEncoding {
                    detail: "access envelope slots are not sorted in canonical byte order",
                });
            }
        }
    }
    Ok(())
}

/// Immutable, content-addressed, recipient-anonymous access envelope (lockbox)
/// wrapping an edition or delegation root (ADR 0010).
///
/// Stored as an ordinary object whose outer `payload_codec` uses
/// `encryption = none` and whose visible envelope `links` equal
/// [`Self::required_links`]. Subgroup/role envelope nesting is capped at
/// [`Self::MAX_NESTING_DEPTH`] (`2`: edition envelope -> subgroup envelope ->
/// reader key).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccessEnvelope {
    format: CoreFormat,
    target_cid: Cid,
    slots: Vec<AccessSlot>,
    subgroup_links: Vec<Cid>,
    roster: Option<Vec<u8>>,
}

impl AccessEnvelope {
    /// Maximum allowed envelope nesting depth per ADR 0010:
    /// level 1 (edition/delegation envelope) -> level 2 (subgroup/role envelope).
    pub const MAX_NESTING_DEPTH: usize = 2;

    /// Constructs and validates an [`AccessEnvelope`] in the original layout.
    ///
    /// Enforces:
    /// - `slots` are strictly sorted and duplicate-free in unsigned-byte order.
    /// - `subgroup_links` are strictly sorted and duplicate-free in canonical
    ///   CID order and do not contain `target_cid`.
    /// - `roster`, if `Some`, is non-empty.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] for non-canonical slots,
    /// self-referencing `subgroup_links`, or an empty `Some(roster)`; returns
    /// [`ObjectError::UnsortedOrDuplicateLinks`] for non-canonical `subgroup_links`.
    pub fn new(
        target_cid: Cid,
        slots: Vec<AccessSlot>,
        subgroup_links: Vec<Cid>,
        roster: Option<Vec<u8>>,
    ) -> Result<Self, ObjectError> {
        Self::new_with_format(
            CoreFormat::Legacy,
            target_cid,
            slots,
            subgroup_links,
            roster,
        )
    }

    /// Like [`Self::new`], selecting the envelope layout independently of the
    /// wrapped object and any subgroup envelopes.
    pub fn new_with_format(
        format: CoreFormat,
        target_cid: Cid,
        slots: Vec<AccessSlot>,
        subgroup_links: Vec<Cid>,
        roster: Option<Vec<u8>>,
    ) -> Result<Self, ObjectError> {
        validate_canonical_slots(&slots)?;
        validate_canonical_links(&subgroup_links)?;
        if subgroup_links.binary_search(&target_cid).is_ok() {
            return Err(ObjectError::MalformedEncoding {
                detail: "access envelope subgroup_links must not include target_cid",
            });
        }
        if roster.as_ref().is_some_and(Vec::is_empty) {
            return Err(ObjectError::MalformedEncoding {
                detail: "access envelope encrypted roster must not be empty when present",
            });
        }
        Ok(Self {
            format,
            target_cid,
            slots,
            subgroup_links,
            roster,
        })
    }

    /// The original layout of this envelope, preserved on re-encoding.
    #[must_use]
    pub const fn format(&self) -> CoreFormat {
        self.format
    }

    /// Sorts and deduplicates opaque anonymous [`AccessSlot`] entries in
    /// canonical unsigned-byte lexicographic order for envelope writers.
    #[must_use]
    pub fn canonicalize_slots(slots: impl IntoIterator<Item = AccessSlot>) -> Vec<AccessSlot> {
        let mut sorted: Vec<AccessSlot> = slots.into_iter().collect();
        sorted.sort();
        sorted.dedup();
        sorted
    }

    /// Checks that an envelope nesting level is within `1..=MAX_NESTING_DEPTH`
    /// (`<= 2` per ADR 0010).
    ///
    /// # Errors
    ///
    /// - [`ObjectError::MalformedEncoding`] if `depth == 0`.
    /// - [`ObjectError::BoundsExceeded`] with [`BoundKind::AccessEnvelopeDepth`]
    ///   if `depth > Self::MAX_NESTING_DEPTH`.
    pub const fn check_nesting_depth(depth: usize) -> Result<(), ObjectError> {
        if depth == 0 {
            return Err(ObjectError::MalformedEncoding {
                detail: "access envelope nesting depth must be at least 1",
            });
        }
        if depth > Self::MAX_NESTING_DEPTH {
            return Err(ObjectError::BoundsExceeded {
                kind: BoundKind::AccessEnvelopeDepth,
                actual: depth,
                limit: Self::MAX_NESTING_DEPTH,
            });
        }
        Ok(())
    }

    /// Validates that this envelope is legal at 1-based nesting `depth`
    /// (`1` = edition/delegation envelope, `2` = subgroup/role envelope).
    ///
    /// A level-2 subgroup envelope must not declare further `subgroup_links`,
    /// because traversing them would reach depth 3 and violate ADR 0010's
    /// `depth <= 2` cap.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] if `depth == 0`, or
    /// [`ObjectError::BoundsExceeded`] if `depth > 2` or if `depth == 2` and
    /// `subgroup_links` is non-empty.
    pub fn validate_at_depth(&self, depth: usize) -> Result<(), ObjectError> {
        Self::check_nesting_depth(depth)?;
        if !self.subgroup_links.is_empty() && depth >= Self::MAX_NESTING_DEPTH {
            return Err(ObjectError::BoundsExceeded {
                kind: BoundKind::AccessEnvelopeDepth,
                actual: depth.saturating_add(1),
                limit: Self::MAX_NESTING_DEPTH,
            });
        }
        Ok(())
    }

    /// Validates this envelope at `current_depth` and returns the next child
    /// envelope depth (`Some(current_depth + 1)`) if `subgroup_links` is
    /// non-empty, or `None` if there are no child subgroup envelopes.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] or [`ObjectError::BoundsExceeded`]
    /// if traversing subgroup envelopes would exceed [`Self::MAX_NESTING_DEPTH`].
    pub fn child_envelope_depth(&self, current_depth: usize) -> Result<Option<usize>, ObjectError> {
        self.validate_at_depth(current_depth)?;
        if self.subgroup_links.is_empty() {
            Ok(None)
        } else {
            Ok(Some(current_depth + 1))
        }
    }

    /// Validates that an access envelope's outer object uses `encryption = none`
    /// per ADR 0010 (access envelopes are ordinary unencrypted objects whose
    /// slots carry their own recipient-anonymous wrapping).
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] if `header.is_encrypted()`.
    pub const fn validate_outer_codec(header: &PayloadCodecHeader) -> Result<(), ObjectError> {
        if header.is_encrypted() {
            Err(ObjectError::MalformedEncoding {
                detail: "access envelope outer object must declare encryption = none",
            })
        } else {
            Ok(())
        }
    }

    /// Returns the target edition or subtree root CID protected by this envelope.
    #[must_use]
    pub const fn target_cid(&self) -> &Cid {
        &self.target_cid
    }

    /// Returns the canonically sorted opaque anonymous wrapped grant slots.
    #[must_use]
    pub fn slots(&self) -> &[AccessSlot] {
        &self.slots
    }

    /// Returns the canonically sorted optional subgroup/role envelope CIDs.
    #[must_use]
    pub fn subgroup_links(&self) -> &[Cid] {
        &self.subgroup_links
    }

    /// Returns the optional encrypted editor/reader roster bytes.
    #[must_use]
    pub fn roster(&self) -> Option<&[u8]> {
        self.roster.as_deref()
    }

    /// Returns the canonically sorted, duplicate-free list of visible object
    /// `links` required for this access envelope (`target_cid` union
    /// `subgroup_links`, per ADR 0003 and ADR 0010).
    #[must_use]
    pub fn required_links(&self) -> Vec<Cid> {
        canonicalize_links(
            core::iter::once(self.target_cid.clone()).chain(self.subgroup_links.iter().cloned()),
        )
    }

    /// Consumes the envelope and returns
    /// `(target_cid, slots, subgroup_links, roster)`.
    #[must_use]
    pub fn into_parts(self) -> (Cid, Vec<AccessSlot>, Vec<Cid>, Option<Vec<u8>>) {
        (
            self.target_cid,
            self.slots,
            self.subgroup_links,
            self.roster,
        )
    }
}
