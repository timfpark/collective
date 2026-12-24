#![no_std]

//! Pure `#![no_std]` + `alloc` stored-object and access-control reference
//! contract for Collective.
//!
//! Governs the core immutable-edition data model across ADRs 0002, 0003, 0004,
//! 0007, 0009, and 0010:
//!
//! - [`Cid`]: self-describing content identifier over raw stored object bytes.
//! - [`ObjectEnvelope`]: host-readable versioned envelope with canonically
//!   sorted, duplicate-free visible links and an opaque payload section.
//! - [`PayloadCodecHeader`]: three-stage composable payload codec header
//!   (`serialization`, `compression`, `encryption`) with an isolated draft
//!   namespace for Stage 1 simulation.
//! - [`ObjectKey`], [`ObjectRef`], and [`AccessEnvelope`]: redacted,
//!   zeroize-on-drop symmetric keys, tagged entity payload capabilities, and
//!   recipient-anonymous access envelopes.
//! - [`ObjectError`]: typed error hierarchy separating Step 1 serving-peer
//!   faults ([`ObjectError::CidMismatch`], [`ObjectError::RawObjectTooLarge`])
//!   from unverifiable CIDs and post-CID writer/codec/permission faults.

extern crate alloc;

pub mod access;
pub mod cid;
pub mod codec;
pub mod envelope;
pub mod error;
pub mod id;

pub use access::{AccessEnvelope, AccessSlot, ObjectKey, ObjectRef, validate_canonical_slots};
pub use cid::{CID_HEADER_LEN, Cid, CidVersion, HashAlgorithm, MAX_DIGEST_LEN, SHA256_DIGEST_LEN};
pub use codec::{
    CompressionCodec, EncryptionCodec, PayloadCodecHeader, PayloadCodecVersion, SerializationCodec,
};
pub use envelope::{
    ENVELOPE_VERSION_LEN, EnvelopeVersion, MIN_LINK_COUNT_FRAMING_LEN, ObjectEnvelope,
    canonical_links_from_refs, canonicalize_links, validate_canonical_links,
};
pub use error::{
    BoundKind, CodecStage, FaultAttribution, LinkOrderViolation, ObjectBounds, ObjectError,
    UnsupportedCodecReason,
};
pub use id::{
    DRAFT_ID_MAX, DRAFT_ID_MIN, DURABLE_ID_MAX, DURABLE_ID_MIN, FormatPolicy, RESERVED_MAX,
    RESERVED_ZERO, is_draft_id, is_durable_id,
};

#[cfg(test)]
mod tests;
