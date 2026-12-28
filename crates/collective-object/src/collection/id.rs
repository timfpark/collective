//! Self-certifying [`CollectionId`], [`GenesisCidFormat`], [`PolicyVersion`],
//! [`PolicyFormatSpec`], and format/version policy validators (ADR 0009,
//! ADR 0013, ADR 0016).

use alloc::borrow::Cow;
use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;
use core::cmp::Ordering;
use core::fmt;
use core::hash::{Hash, Hasher};
use core::str::FromStr;

use subtle::ConstantTimeEq;

use crate::cid::{CidVersion, HashAlgorithm, MAX_DIGEST_LEN, compute_digest_parts};
use crate::codec::{PayloadCodecVersion, SerializationCodec};
use crate::collection::error::{
    CollectionBoundKind, CollectionError, CollectionFormatField, PolicySchemaMismatch,
    UnsupportedFormatReason,
};
use crate::envelope::EnvelopeVersion;
use crate::id::{FormatPolicy, RESERVED_MAX, RESERVED_ZERO, is_draft_id, is_durable_id};
use crate::{CORE_NAMESPACE_UUID, CoreFormat, ObjectError, Schema};

/// Fixed length in bytes of the `CollectionId` binary header
/// (`collection_id_version || hash_algorithm || digest_len`).
pub const COLLECTION_ID_HEADER_LEN: usize = 3;

/// Minimum canonical binary length of a self-delimiting [`CollectionId`].
pub const MIN_COLLECTION_ID_WIRE_LEN: usize = COLLECTION_ID_HEADER_LEN + 1;

/// Canonical text prefix distinguishing [`CollectionId`] from [`crate::Cid`].
pub const COLLECTION_ID_TEXT_PREFIX: &str = "col-";

/// Domain-separation prefix (ASCII + trailing NUL) hashed before exact raw
/// `GenesisPolicy` bytes to derive [`CollectionId`].
pub const COLLECTION_ID_HASH_DOMAIN: &[u8] = b"collective-draft-collection-id-v1\x00";

/// Fixed canonical binary length of [`GenesisCidFormat`]
/// (`cid_version || hash_algorithm`).
pub const GENESIS_CID_FORMAT_WIRE_LEN: usize = 2;

/// Fixed length of the legacy [`PolicyFormatSpec`]. Namespaced pins vary in length.
pub const POLICY_FORMAT_SPEC_WIRE_LEN: usize = 6;

/// The only supported namespaced policy decoder.
pub const POLICY_RECORD_V1: Schema<'static> = Schema {
    namespace_uuid: CORE_NAMESPACE_UUID,
    entity_type: "policy-record",
    schema_version: 1,
};

/// Version identifier for [`CollectionId`] (`draft-collection-v0`).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CollectionIdVersion(u8);

impl CollectionIdVersion {
    /// Unstable Stage 2 draft `CollectionId` version (`0x81`, draft namespace).
    pub const DRAFT_V1: Self = Self(0x81);

    /// Wraps a raw numeric version byte.
    #[must_use]
    pub const fn from_u8(raw: u8) -> Self {
        Self(raw)
    }

    /// Returns the raw numeric version byte.
    #[must_use]
    pub const fn as_u8(self) -> u8 {
        self.0
    }

    /// Returns `true` if this identifier lies in the unstable draft namespace.
    #[must_use]
    pub const fn is_draft(self) -> bool {
        is_draft_id(self.0)
    }

    /// Returns `true` if this identifier lies in the frozen durable namespace.
    #[must_use]
    pub const fn is_durable(self) -> bool {
        is_durable_id(self.0)
    }

    /// Returns `true` if this build implements verification for this version.
    #[must_use]
    pub const fn is_supported(self) -> bool {
        matches!(self, Self::DRAFT_V1)
    }
}

impl fmt::Debug for CollectionIdVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::DRAFT_V1 => f.write_str("CollectionIdVersion::DRAFT_V1"),
            Self(raw) => write!(f, "CollectionIdVersion(0x{raw:02x})"),
        }
    }
}

/// Self-certifying living collection identifier (ADR 0013).
///
/// Distinct from [`crate::Cid`] at both the Rust type level and text-encoding
/// level (`"col-<lowercase-hex>"`), derived as a domain-separated hash over
/// exact raw `GenesisPolicy` (`policy_seq == 0`) stored object bytes.
#[derive(Clone)]
pub struct CollectionId {
    canonical_bytes: Box<[u8]>,
}

impl CollectionId {
    /// Derives a [`CollectionId`] by computing the domain-separated hash
    /// `Hash(hash_algorithm, COLLECTION_ID_HASH_DOMAIN || raw_genesis_bytes)`.
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError::MalformedEncoding`] on reserved sentinel IDs
    /// or [`CollectionError::UnsupportedFormat`] if `version` or
    /// `hash_algorithm` is unsupported or disallowed under `policy`.
    pub fn from_genesis_policy_bytes(
        version: CollectionIdVersion,
        hash_algorithm: HashAlgorithm,
        raw_genesis_bytes: &[u8],
        policy: FormatPolicy,
    ) -> Result<Self, CollectionError> {
        check_collection_id_version(version, policy)?;
        check_hash_algorithm_supported(hash_algorithm, policy)?;
        let digest = compute_digest_parts(
            hash_algorithm,
            &[COLLECTION_ID_HASH_DOMAIN, raw_genesis_bytes],
        )
        .map_err(|_| CollectionError::UnsupportedFormat {
            field: CollectionFormatField::HashAlgorithm,
            id: hash_algorithm.as_u8(),
            reason: UnsupportedFormatReason::Unknown,
        })?;
        Ok(Self::from_validated_parts(version, hash_algorithm, &digest))
    }

    /// Constructs a [`CollectionId`] from explicit parts, validating canonical
    /// length and sentinel invariants while preserving unrecognized non-sentinel
    /// identifiers for forward compatibility.
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError::MalformedEncoding`] or
    /// [`CollectionError::BoundsExceeded`].
    pub fn from_parts(
        version: CollectionIdVersion,
        hash_algorithm: HashAlgorithm,
        digest: &[u8],
    ) -> Result<Self, CollectionError> {
        validate_collection_id_parts(version, hash_algorithm, digest)?;
        Ok(Self::from_validated_parts(version, hash_algorithm, digest))
    }

    /// Parses one self-delimiting [`CollectionId`] prefix from `bytes`,
    /// returning `(collection_id, remaining)`.
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError::MalformedEncoding`] on truncation, reserved
    /// sentinels, empty digest, or canonical digest-length mismatch.
    pub fn decode_prefix(bytes: &[u8]) -> Result<(Self, &[u8]), CollectionError> {
        if bytes.len() < COLLECTION_ID_HEADER_LEN {
            return Err(CollectionError::MalformedEncoding {
                detail: "CollectionId binary encoding shorter than 3-byte header",
            });
        }
        let version = CollectionIdVersion::from_u8(bytes[0]);
        let hash_algorithm = HashAlgorithm::from_u8(bytes[1]);
        let digest_len = usize::from(bytes[2]);
        let expected_len = COLLECTION_ID_HEADER_LEN + digest_len;
        if bytes.len() < expected_len {
            return Err(CollectionError::MalformedEncoding {
                detail: "CollectionId binary bytes truncated before declared digest length",
            });
        }
        let id_bytes = &bytes[..expected_len];
        validate_collection_id_parts(
            version,
            hash_algorithm,
            &id_bytes[COLLECTION_ID_HEADER_LEN..],
        )?;
        Ok((
            Self {
                canonical_bytes: Box::from(id_bytes),
            },
            &bytes[expected_len..],
        ))
    }

    /// Parses a standalone canonical binary [`CollectionId`], rejecting trailing bytes.
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError::MalformedEncoding`] on syntax errors or trailing bytes.
    pub fn from_canonical_bytes(bytes: &[u8]) -> Result<Self, CollectionError> {
        let (id, remaining) = Self::decode_prefix(bytes)?;
        if !remaining.is_empty() {
            return Err(CollectionError::MalformedEncoding {
                detail: "trailing bytes after CollectionId canonical encoding",
            });
        }
        Ok(id)
    }

    /// Formats this [`CollectionId`] as `"col-" || lowercase_hex(canonical_bytes)`.
    #[must_use]
    pub fn to_text(&self) -> String {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut out =
            String::with_capacity(COLLECTION_ID_TEXT_PREFIX.len() + self.canonical_bytes.len() * 2);
        out.push_str(COLLECTION_ID_TEXT_PREFIX);
        for &byte in self.canonical_bytes.as_ref() {
            out.push(HEX[usize::from(byte >> 4)] as char);
            out.push(HEX[usize::from(byte & 0x0F)] as char);
        }
        out
    }

    /// Parses a canonical [`CollectionId`] from `"col-<lowercase-hex>"`.
    ///
    /// Rejects bare hex [`crate::Cid`] strings, uppercase prefixes or hex
    /// digits, whitespace, and invalid binary payloads.
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError::MalformedEncoding`] on any text or binary violation.
    pub fn from_text(text: &str) -> Result<Self, CollectionError> {
        let Some(hex) = text.strip_prefix(COLLECTION_ID_TEXT_PREFIX) else {
            return Err(CollectionError::MalformedEncoding {
                detail: "CollectionId text encoding must start with lowercase `col-` prefix",
            });
        };
        let max_hex_len = (COLLECTION_ID_HEADER_LEN + MAX_DIGEST_LEN) * 2;
        if hex.len() < MIN_COLLECTION_ID_WIRE_LEN * 2
            || hex.len() > max_hex_len
            || !hex.len().is_multiple_of(2)
        {
            return Err(CollectionError::MalformedEncoding {
                detail: "CollectionId text encoding has invalid hex length",
            });
        }
        let raw = hex.as_bytes();
        let mut bytes = Vec::with_capacity(raw.len() / 2);
        let mut i = 0;
        while i < raw.len() {
            let hi = decode_lower_hex_nibble(raw[i])?;
            let lo = decode_lower_hex_nibble(raw[i + 1])?;
            bytes.push((hi << 4) | lo);
            i += 2;
        }
        Self::from_canonical_bytes(&bytes)
    }

    /// Returns the `CollectionId` version byte.
    #[must_use]
    pub fn version(&self) -> CollectionIdVersion {
        CollectionIdVersion::from_u8(self.canonical_bytes[0])
    }

    /// Returns the cryptographic hash algorithm identifier.
    #[must_use]
    pub fn hash_algorithm(&self) -> HashAlgorithm {
        HashAlgorithm::from_u8(self.canonical_bytes[1])
    }

    /// Returns the raw digest bytes.
    #[must_use]
    pub fn digest(&self) -> &[u8] {
        &self.canonical_bytes[COLLECTION_ID_HEADER_LEN..]
    }

    /// Returns the self-delimiting canonical binary encoding.
    #[must_use]
    pub fn as_canonical_bytes(&self) -> &[u8] {
        &self.canonical_bytes
    }

    /// Returns `true` if either version or hash algorithm lies in the draft namespace.
    #[must_use]
    pub fn is_draft(&self) -> bool {
        self.version().is_draft() || self.hash_algorithm().is_draft()
    }

    /// Checks that this [`CollectionId`]'s version and hash algorithm are
    /// supported and permitted under `policy`.
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError::UnsupportedFormat`] if unsupported or
    /// disallowed under `policy`.
    pub fn check_verifiable(&self, policy: FormatPolicy) -> Result<(), CollectionError> {
        check_collection_id_version(self.version(), policy)?;
        check_hash_algorithm_supported(self.hash_algorithm(), policy)?;
        Ok(())
    }

    /// Verifies exact raw `GenesisPolicy` stored-object bytes against this
    /// [`CollectionId`] within `max_raw_object_bytes` using constant-time digest
    /// comparison.
    ///
    /// # Errors
    ///
    /// - [`CollectionError::UnsupportedFormat`] (`PolicyGap`) if version or hash
    ///   algorithm is unsupported or disallowed under `policy`.
    /// - [`CollectionError::RawRecordTooLarge`] (`Peer`) if `raw_genesis_bytes`
    ///   exceeds `max_raw_object_bytes`.
    /// - [`CollectionError::GenesisBindingMismatch`] (`Peer`) if the recomputed
    ///   domain-separated digest differs.
    pub fn verify_genesis_policy_bytes(
        &self,
        raw_genesis_bytes: &[u8],
        max_raw_object_bytes: usize,
        policy: FormatPolicy,
    ) -> Result<(), CollectionError> {
        self.check_verifiable(policy)?;
        if raw_genesis_bytes.len() > max_raw_object_bytes {
            return Err(CollectionError::RawRecordTooLarge {
                actual: raw_genesis_bytes.len(),
                limit: max_raw_object_bytes,
            });
        }
        let computed = Self::from_genesis_policy_bytes(
            self.version(),
            self.hash_algorithm(),
            raw_genesis_bytes,
            policy,
        )?;
        if bool::from(self.digest().ct_eq(computed.digest())) {
            Ok(())
        } else {
            Err(CollectionError::GenesisBindingMismatch {
                expected: self.clone(),
                actual: computed,
            })
        }
    }

    fn from_validated_parts(
        version: CollectionIdVersion,
        hash_algorithm: HashAlgorithm,
        digest: &[u8],
    ) -> Self {
        let mut buf = Vec::with_capacity(COLLECTION_ID_HEADER_LEN + digest.len());
        buf.push(version.as_u8());
        buf.push(hash_algorithm.as_u8());
        buf.push(digest.len() as u8);
        buf.extend_from_slice(digest);
        Self {
            canonical_bytes: buf.into_boxed_slice(),
        }
    }
}

impl PartialEq for CollectionId {
    fn eq(&self, other: &Self) -> bool {
        self.canonical_bytes == other.canonical_bytes
    }
}

impl Eq for CollectionId {}

impl PartialOrd for CollectionId {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for CollectionId {
    fn cmp(&self, other: &Self) -> Ordering {
        self.canonical_bytes
            .as_ref()
            .cmp(other.canonical_bytes.as_ref())
    }
}

impl Hash for CollectionId {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.canonical_bytes.hash(state);
    }
}

impl fmt::Display for CollectionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(COLLECTION_ID_TEXT_PREFIX)?;
        for byte in self.canonical_bytes.as_ref() {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl FromStr for CollectionId {
    type Err = CollectionError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::from_text(s)
    }
}

impl fmt::Debug for CollectionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CollectionId")
            .field("version", &self.version())
            .field("hash_algorithm", &self.hash_algorithm())
            .field("text", &self.to_text())
            .finish()
    }
}

/// Authenticated `(cid_version, hash_algorithm)` pair stored inside
/// `GenesisPolicy` (`policy_seq == 0`) pinning the unique canonical `Cid(P_0)`
/// (ADR 0013).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct GenesisCidFormat {
    pub cid_version: CidVersion,
    pub hash_algorithm: HashAlgorithm,
}

impl GenesisCidFormat {
    /// Draft v1 SHA-256 genesis CID format.
    pub const DRAFT_V1_SHA256: Self = Self {
        cid_version: CidVersion::DRAFT_V1,
        hash_algorithm: HashAlgorithm::DRAFT_SHA256,
    };

    /// Draft v1 SHA-512 genesis CID format.
    pub const DRAFT_V1_SHA512: Self = Self {
        cid_version: CidVersion::DRAFT_V1,
        hash_algorithm: HashAlgorithm::DRAFT_SHA512,
    };

    /// Encodes to the canonical 2-byte representation.
    #[must_use]
    pub const fn to_bytes(self) -> [u8; GENESIS_CID_FORMAT_WIRE_LEN] {
        [self.cid_version.as_u8(), self.hash_algorithm.as_u8()]
    }

    /// Decodes from 2 raw bytes without checking runtime support.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; GENESIS_CID_FORMAT_WIRE_LEN]) -> Self {
        Self {
            cid_version: CidVersion::from_u8(bytes[0]),
            hash_algorithm: HashAlgorithm::from_u8(bytes[1]),
        }
    }

    /// Checks non-sentinel syntax (`!= 0x00` and `!= 0xFF`) and policy draft rules.
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError::MalformedEncoding`] or
    /// [`CollectionError::UnsupportedFormat`].
    pub fn validate_syntax(self, policy: FormatPolicy) -> Result<(), CollectionError> {
        check_scheduled_id(
            CollectionFormatField::CidVersion,
            self.cid_version.as_u8(),
            policy,
        )?;
        check_scheduled_id(
            CollectionFormatField::HashAlgorithm,
            self.hash_algorithm.as_u8(),
            policy,
        )?;
        Ok(())
    }

    /// Validates that both `cid_version` and `hash_algorithm` are supported and
    /// permitted under `policy`.
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError::MalformedEncoding`] or
    /// [`CollectionError::UnsupportedFormat`].
    pub fn validate_supported(self, policy: FormatPolicy) -> Result<(), CollectionError> {
        check_cid_version_supported(self.cid_version, policy)?;
        check_hash_algorithm_supported(self.hash_algorithm, policy)?;
        Ok(())
    }
}

/// A validated, owned schema pin. A future name must survive beyond the
/// buffer containing the policy that scheduled it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PolicySchema {
    namespace_uuid: [u8; 16],
    entity_type: Cow<'static, str>,
    schema_version: u64,
}

impl PolicySchema {
    const V1: Self = Self {
        namespace_uuid: POLICY_RECORD_V1.namespace_uuid,
        entity_type: Cow::Borrowed(POLICY_RECORD_V1.entity_type),
        schema_version: POLICY_RECORD_V1.schema_version,
    };

    /// Check prefix syntax, not decoder support.
    pub fn new(schema: Schema<'_>) -> Result<Self, CollectionError> {
        schema.validate().map_err(map_schema_error)?;
        if schema == POLICY_RECORD_V1 {
            return Ok(Self::V1);
        }
        Ok(Self {
            namespace_uuid: schema.namespace_uuid,
            entity_type: Cow::Owned(schema.entity_type.into()),
            schema_version: schema.schema_version,
        })
    }

    #[must_use]
    pub fn as_schema(&self) -> Schema<'_> {
        Schema {
            namespace_uuid: self.namespace_uuid,
            entity_type: &self.entity_type,
            schema_version: self.schema_version,
        }
    }
}

impl fmt::Display for PolicySchema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{:032x}/{} v{}",
            u128::from_be_bytes(self.namespace_uuid),
            self.entity_type,
            self.schema_version
        )
    }
}

pub(super) fn map_schema_error(err: ObjectError) -> CollectionError {
    match err {
        ObjectError::MalformedEncoding { detail } => CollectionError::MalformedEncoding { detail },
        _ => CollectionError::MalformedEncoding {
            detail: "invalid policy schema prefix",
        },
    }
}

/// Policy identity in the enclosing record's layout. A legacy byte can
/// never stand in for a namespaced version or select a different layout.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PolicyVersion {
    Legacy(u8),
    Namespaced(PolicySchema),
}

impl PolicyVersion {
    /// Original one-byte policy version.
    pub const DRAFT_V1: Self = Self::Legacy(0x81);

    /// Explicit opt-in to the core `policy-record` v1 schema.
    pub const NAMESPACED_V1: Self = Self::Namespaced(PolicySchema::V1);

    /// Wraps a legacy version byte, regardless of its numeric value.
    #[must_use]
    pub const fn from_u8(raw: u8) -> Self {
        Self::Legacy(raw)
    }

    #[must_use]
    pub const fn format(&self) -> CoreFormat {
        match self {
            Self::Legacy(_) => CoreFormat::Legacy,
            Self::Namespaced(_) => CoreFormat::NamespacedV1,
        }
    }

    /// Only legacy version bytes are format identifiers. The draft range
    /// for a namespaced policy applies to its serialization, not its version.
    #[must_use]
    pub const fn is_draft(&self) -> bool {
        matches!(self, Self::Legacy(id) if is_draft_id(*id))
    }

    #[must_use]
    pub const fn is_durable(&self) -> bool {
        matches!(self, Self::Legacy(id) if is_durable_id(*id))
    }

    #[must_use]
    pub fn is_supported(&self) -> bool {
        self == &Self::DRAFT_V1 || self == &Self::NAMESPACED_V1
    }

    pub(super) fn validate_supported(&self, policy: FormatPolicy) -> Result<(), CollectionError> {
        match self {
            Self::Legacy(id) => check_version_id(
                CollectionFormatField::PolicyVersion,
                *id,
                self.is_supported(),
                self.is_draft(),
                "policy_version 0x00 or 0xFF is reserved",
                policy,
            ),
            Self::Namespaced(schema) => {
                check_scheduled_id(
                    CollectionFormatField::SerializationCodec,
                    self.format().serialization().as_u8(),
                    policy,
                )?;
                if !self.is_supported() {
                    return Err(CollectionError::UnsupportedSchema(Box::new(schema.clone())));
                }
                Ok(())
            }
        }
    }

    pub(super) fn check_actual(&self, actual: &Self) -> Result<(), CollectionError> {
        if self == actual {
            return Ok(());
        }
        Err(match (self, actual) {
            (Self::Legacy(expected), Self::Legacy(actual)) => CollectionError::NonCanonicalFormat {
                field: CollectionFormatField::PolicyVersion,
                expected: *expected,
                actual: *actual,
            },
            (Self::Namespaced(expected), Self::Namespaced(actual)) => {
                CollectionError::NonCanonicalSchema(Box::new(PolicySchemaMismatch {
                    expected: expected.clone(),
                    actual: actual.clone(),
                }))
            }
            _ => CollectionError::NonCanonicalFormat {
                field: CollectionFormatField::SerializationCodec,
                expected: self.format().serialization().as_u8(),
                actual: actual.format().serialization().as_u8(),
            },
        })
    }
}

/// Authenticated per-position format specification stored in
/// `PolicyRecord(k).next_policy_format` governing the exact canonical encoding
/// and CID of `PolicyRecord(k + 1)` (ADR 0013).
///
/// Compression and encryption are unconditionally `NONE` (`0x00`) for every
/// `PolicyRecord`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PolicyFormatSpec {
    pub cid_version: CidVersion,
    pub hash_algorithm: HashAlgorithm,
    pub envelope_version: EnvelopeVersion,
    pub payload_codec_version: PayloadCodecVersion,
    pub serialization_codec: SerializationCodec,
    pub policy_version: PolicyVersion,
}

impl PolicyFormatSpec {
    /// Draft v1 policy format using `draft-sha256` (`0x81`, 32-byte digest).
    pub const DRAFT_V1_SHA256: Self = Self {
        cid_version: CidVersion::DRAFT_V1,
        hash_algorithm: HashAlgorithm::DRAFT_SHA256,
        envelope_version: EnvelopeVersion::DRAFT_V1,
        payload_codec_version: PayloadCodecVersion::DRAFT_V1,
        serialization_codec: SerializationCodec::DRAFT_CANONICAL_V1,
        policy_version: PolicyVersion::DRAFT_V1,
    };

    /// Draft v1 policy format using `draft-sha512` (`0x84`, 64-byte digest) for
    /// two-epoch `H1 -> H2` hash migration (ADR 0013).
    pub const DRAFT_V1_SHA512: Self = Self {
        cid_version: CidVersion::DRAFT_V1,
        hash_algorithm: HashAlgorithm::DRAFT_SHA512,
        envelope_version: EnvelopeVersion::DRAFT_V1,
        payload_codec_version: PayloadCodecVersion::DRAFT_V1,
        serialization_codec: SerializationCodec::DRAFT_CANONICAL_V1,
        policy_version: PolicyVersion::DRAFT_V1,
    };

    /// Namespaced core `policy-record` v1 with draft SHA-256.
    pub const NAMESPACED_V1_SHA256: Self = Self {
        serialization_codec: SerializationCodec::DRAFT_NAMESPACED_V1,
        policy_version: PolicyVersion::NAMESPACED_V1,
        ..Self::DRAFT_V1_SHA256
    };

    /// Namespaced core `policy-record` v1 with draft SHA-512.
    pub const NAMESPACED_V1_SHA512: Self = Self {
        hash_algorithm: HashAlgorithm::DRAFT_SHA512,
        ..Self::NAMESPACED_V1_SHA256
    };

    /// Encodes the pin in its enclosing record's layout.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.append_to(&mut out);
        out
    }

    /// Decodes a legacy 6-byte pin without checking runtime support.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; POLICY_FORMAT_SPEC_WIRE_LEN]) -> Self {
        let [cid, hash, envelope, codec, serialization, version] = bytes;
        Self::from_parts(
            [cid, hash, envelope, codec, serialization],
            PolicyVersion::from_u8(version),
        )
    }

    pub(super) const fn from_parts(bytes: [u8; 5], policy_version: PolicyVersion) -> Self {
        Self {
            cid_version: CidVersion::from_u8(bytes[0]),
            hash_algorithm: HashAlgorithm::from_u8(bytes[1]),
            envelope_version: EnvelopeVersion::from_u8(bytes[2]),
            payload_codec_version: PayloadCodecVersion::from_u8(bytes[3]),
            serialization_codec: SerializationCodec::from_u8(bytes[4]),
            policy_version,
        }
    }

    /// Returns `true` if any format identifier lies in the draft namespace.
    #[must_use]
    pub const fn has_draft_identifiers(&self) -> bool {
        self.cid_version.is_draft()
            || self.hash_algorithm.is_draft()
            || self.envelope_version.is_draft()
            || self.payload_codec_version.is_draft()
            || self.serialization_codec.is_draft()
            || self.policy_version.is_draft()
    }

    /// Validates a scheduled `next_policy_format` inside `PolicyRecord(k)`:
    /// rejects reserved `0x00`/`0xFF` sentinels and disallowed draft IDs under
    /// `DurableOnly`, while permitting unrecognized future IDs so un-upgraded
    /// hosts can still accept `PolicyRecord(k)` (ADR 0013).
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError::MalformedEncoding`] or
    /// [`CollectionError::UnsupportedFormat`].
    pub fn validate_scheduled(&self, policy: FormatPolicy) -> Result<(), CollectionError> {
        check_scheduled_id(
            CollectionFormatField::CidVersion,
            self.cid_version.as_u8(),
            policy,
        )?;
        check_scheduled_id(
            CollectionFormatField::HashAlgorithm,
            self.hash_algorithm.as_u8(),
            policy,
        )?;
        check_scheduled_id(
            CollectionFormatField::EnvelopeVersion,
            self.envelope_version.as_u8(),
            policy,
        )?;
        check_scheduled_id(
            CollectionFormatField::PayloadCodecVersion,
            self.payload_codec_version.as_u8(),
            policy,
        )?;
        check_scheduled_id(
            CollectionFormatField::SerializationCodec,
            self.serialization_codec.as_u8(),
            policy,
        )?;
        match &self.policy_version {
            PolicyVersion::Legacy(id) => {
                check_scheduled_id(CollectionFormatField::PolicyVersion, *id, policy)
            }
            PolicyVersion::Namespaced(schema) => {
                schema.as_schema().validate().map_err(map_schema_error)
            }
        }
    }

    /// Check the authenticated schedule before inspecting the next record.
    /// Neither chain can switch serializations, even on an upgraded reader.
    pub fn validate_supported(&self, policy: FormatPolicy) -> Result<(), CollectionError> {
        self.validate_scheduled(policy)?;
        check_cid_version_supported(self.cid_version, policy)?;
        check_hash_algorithm_supported(self.hash_algorithm, policy)?;
        check_envelope_version_supported(self.envelope_version, policy)?;
        check_payload_codec_version_supported(self.payload_codec_version, policy)?;
        check_serialization_codec_supported(
            self.serialization_codec,
            &[self.policy_version.format().serialization()],
            policy,
        )?;
        self.policy_version.validate_supported(policy)
    }
}

// --- Shared format & version validation helpers ---

pub(crate) const fn check_not_sentinel(
    raw: u8,
    detail: &'static str,
) -> Result<(), CollectionError> {
    if raw == RESERVED_ZERO || raw == RESERVED_MAX {
        return Err(CollectionError::MalformedEncoding { detail });
    }
    Ok(())
}

pub(crate) const fn check_version_id(
    field: CollectionFormatField,
    raw: u8,
    supported: bool,
    draft: bool,
    sentinel_detail: &'static str,
    policy: FormatPolicy,
) -> Result<(), CollectionError> {
    if raw == RESERVED_ZERO || raw == RESERVED_MAX {
        return Err(CollectionError::MalformedEncoding {
            detail: sentinel_detail,
        });
    }
    if !supported {
        return Err(CollectionError::UnsupportedFormat {
            field,
            id: raw,
            reason: UnsupportedFormatReason::Unknown,
        });
    }
    if !policy.allows_draft() && draft {
        return Err(CollectionError::UnsupportedFormat {
            field,
            id: raw,
            reason: UnsupportedFormatReason::DraftNotAllowed,
        });
    }
    Ok(())
}

const fn check_scheduled_id(
    field: CollectionFormatField,
    raw: u8,
    policy: FormatPolicy,
) -> Result<(), CollectionError> {
    if raw == RESERVED_ZERO || raw == RESERVED_MAX {
        return Err(CollectionError::MalformedEncoding {
            detail: "reserved format identifier 0x00 or 0xFF in format spec",
        });
    }
    if !policy.allows_draft() && is_draft_id(raw) {
        return Err(CollectionError::UnsupportedFormat {
            field,
            id: raw,
            reason: UnsupportedFormatReason::DraftNotAllowed,
        });
    }
    Ok(())
}

pub(crate) const fn check_collection_id_version(
    version: CollectionIdVersion,
    policy: FormatPolicy,
) -> Result<(), CollectionError> {
    check_version_id(
        CollectionFormatField::CollectionIdVersion,
        version.as_u8(),
        version.is_supported(),
        version.is_draft(),
        "CollectionId version 0x00 or 0xFF is reserved",
        policy,
    )
}

pub(crate) const fn check_cid_version_supported(
    version: CidVersion,
    policy: FormatPolicy,
) -> Result<(), CollectionError> {
    check_version_id(
        CollectionFormatField::CidVersion,
        version.as_u8(),
        version.is_supported(),
        version.is_draft(),
        "CID version 0x00 or 0xFF is reserved",
        policy,
    )
}

pub(crate) const fn check_hash_algorithm_supported(
    algorithm: HashAlgorithm,
    policy: FormatPolicy,
) -> Result<(), CollectionError> {
    check_version_id(
        CollectionFormatField::HashAlgorithm,
        algorithm.as_u8(),
        algorithm.is_supported(),
        algorithm.is_draft(),
        "hash algorithm 0x00 or 0xFF is reserved",
        policy,
    )
}

pub(crate) const fn check_envelope_version_supported(
    version: EnvelopeVersion,
    policy: FormatPolicy,
) -> Result<(), CollectionError> {
    check_version_id(
        CollectionFormatField::EnvelopeVersion,
        version.as_u8(),
        version.is_supported(),
        version.is_draft(),
        "envelope version 0x00 or 0xFF is reserved",
        policy,
    )
}

pub(crate) const fn check_payload_codec_version_supported(
    version: PayloadCodecVersion,
    policy: FormatPolicy,
) -> Result<(), CollectionError> {
    check_version_id(
        CollectionFormatField::PayloadCodecVersion,
        version.as_u8(),
        version.is_supported(),
        version.is_draft(),
        "payload codec version 0x00 or 0xFF is reserved",
        policy,
    )
}

pub(crate) fn check_serialization_codec_supported(
    codec: SerializationCodec,
    allowed: &[SerializationCodec],
    policy: FormatPolicy,
) -> Result<(), CollectionError> {
    check_version_id(
        CollectionFormatField::SerializationCodec,
        codec.as_u8(),
        allowed.contains(&codec),
        codec.is_draft(),
        "serialization codec 0x00 or 0xFF is reserved",
        policy,
    )
}

fn validate_collection_id_parts(
    version: CollectionIdVersion,
    hash_algorithm: HashAlgorithm,
    digest: &[u8],
) -> Result<(), CollectionError> {
    check_not_sentinel(
        version.as_u8(),
        "CollectionId version 0x00 or 0xFF is reserved",
    )?;
    check_not_sentinel(
        hash_algorithm.as_u8(),
        "CollectionId hash algorithm 0x00 or 0xFF is reserved",
    )?;
    if digest.is_empty() {
        return Err(CollectionError::MalformedEncoding {
            detail: "CollectionId digest must not be empty",
        });
    }
    if digest.len() > MAX_DIGEST_LEN {
        return Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::DigestBytes,
            actual: digest.len(),
            limit: MAX_DIGEST_LEN,
        });
    }
    if hash_algorithm
        .digest_len()
        .is_some_and(|expected| digest.len() != expected)
    {
        return Err(CollectionError::MalformedEncoding {
            detail: "CollectionId digest length does not match hash algorithm canonical length",
        });
    }
    Ok(())
}

fn decode_lower_hex_nibble(byte: u8) -> Result<u8, CollectionError> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        _ => Err(CollectionError::MalformedEncoding {
            detail: "CollectionId text encoding must use canonical lowercase hexadecimal digits",
        }),
    }
}
