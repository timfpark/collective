//! Composable payload codec headers (ADR 0009).
//!
//! Each stored object's opaque payload section begins with an unencrypted,
//! canonically encoded [`PayloadCodecHeader`] naming a `payload_codec_version`
//! plus three fixed-order reader stage slots:
//!
//! 1. **Serialization** (required)
//! 2. **Compression** (optional: `NONE` or one registered lossless algorithm)
//! 3. **Encryption** (optional: `NONE` or one registered key-committing AEAD)
//!
//! Writers apply `serialize -> compress -> encrypt`; readers apply the exact
//! reverse (`decrypt -> decompress -> deserialize`). Writer-only settings
//! (compression level, key generation policy, encoder defaults), entity schema
//! versions, and decryption keys never appear in `PayloadCodecHeader`.

use core::fmt;

use crate::access::ObjectRef;
use crate::error::{CodecStage, ObjectError, UnsupportedCodecReason};
use crate::id::{FormatPolicy, RESERVED_ZERO, is_draft_id, is_durable_id};

/// Version identifier for the payload codec header itself (ADR 0009).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PayloadCodecVersion(u8);

impl PayloadCodecVersion {
    /// Unstable Stage 1 simulation payload codec header version (draft namespace).
    pub const DRAFT_V1: Self = Self(0x81);

    /// Wraps a raw numeric payload codec version identifier.
    #[must_use]
    pub const fn from_u8(raw: u8) -> Self {
        Self(raw)
    }

    /// Returns the raw numeric payload codec version identifier.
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

    /// Returns `true` if this build recognizes this payload codec header version.
    #[must_use]
    pub const fn is_supported(self) -> bool {
        matches!(self, Self::DRAFT_V1)
    }
}

impl fmt::Debug for PayloadCodecVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::DRAFT_V1 => f.write_str("PayloadCodecVersion::DRAFT_V1"),
            Self(raw) => write!(f, "PayloadCodecVersion(0x{raw:02x})"),
        }
    }
}

/// Role-typed canonical serialization stage identifier (required; ADR 0009).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SerializationCodec(u8);

impl SerializationCodec {
    /// Unstable Stage 1 draft canonical serializer identifier (draft namespace).
    pub const DRAFT_CANONICAL_V1: Self = Self(0x81);

    /// Draft namespaced entity serialization (ADR 0016), shared across applications.
    pub const DRAFT_NAMESPACED_V1: Self = Self(0x82);

    /// Wraps a raw numeric serialization codec identifier.
    #[must_use]
    pub const fn from_u8(raw: u8) -> Self {
        Self(raw)
    }

    /// Returns the raw numeric serialization codec identifier.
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

    /// Returns `true` if this build supports this serialization algorithm.
    #[must_use]
    pub const fn is_supported(self) -> bool {
        matches!(self, Self::DRAFT_CANONICAL_V1 | Self::DRAFT_NAMESPACED_V1)
    }
}

impl fmt::Debug for SerializationCodec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::DRAFT_CANONICAL_V1 => f.write_str("SerializationCodec::DRAFT_CANONICAL_V1"),
            Self::DRAFT_NAMESPACED_V1 => f.write_str("SerializationCodec::DRAFT_NAMESPACED_V1"),
            Self(raw) => write!(f, "SerializationCodec(0x{raw:02x})"),
        }
    }
}

/// Role-typed lossless compression stage identifier (optional; ADR 0009).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CompressionCodec(u8);

impl CompressionCodec {
    /// No compression (`0x00`); valid under both draft and durable policies.
    pub const NONE: Self = Self(RESERVED_ZERO);

    /// Unstable Stage 1 draft compression identifier (draft namespace).
    pub const DRAFT_V1: Self = Self(0x81);

    /// Wraps a raw numeric compression codec identifier.
    #[must_use]
    pub const fn from_u8(raw: u8) -> Self {
        Self(raw)
    }

    /// Returns the raw numeric compression codec identifier.
    #[must_use]
    pub const fn as_u8(self) -> u8 {
        self.0
    }

    /// Returns `true` when compression is disabled (`NONE`).
    #[must_use]
    pub const fn is_none(self) -> bool {
        self.0 == RESERVED_ZERO
    }

    /// Returns `true` when a compression algorithm is declared.
    #[must_use]
    pub const fn is_compressed(self) -> bool {
        !self.is_none()
    }

    /// Returns `true` if this identifier lies in the unstable/draft namespace.
    #[must_use]
    pub const fn is_draft(self) -> bool {
        is_draft_id(self.0)
    }

    /// Returns `true` if this identifier lies in the frozen durable namespace
    /// (excluding the universal [`Self::NONE`] sentinel).
    #[must_use]
    pub const fn is_durable(self) -> bool {
        is_durable_id(self.0)
    }

    /// Returns `true` if this build supports decoding this compression stage.
    #[must_use]
    pub const fn is_supported(self) -> bool {
        matches!(self, Self::NONE | Self::DRAFT_V1)
    }
}

impl fmt::Debug for CompressionCodec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::NONE => f.write_str("CompressionCodec::NONE"),
            Self::DRAFT_V1 => f.write_str("CompressionCodec::DRAFT_V1"),
            Self(raw) => write!(f, "CompressionCodec(0x{raw:02x})"),
        }
    }
}

/// Role-typed key-committing AEAD encryption stage identifier (optional; ADR 0009).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EncryptionCodec(u8);

impl EncryptionCodec {
    /// No encryption (`0x00`); valid under both draft and durable policies.
    pub const NONE: Self = Self(RESERVED_ZERO);

    /// Unstable Stage 1 placeholder key-committing AEAD identifier (draft namespace).
    pub const DRAFT_AEAD_V1: Self = Self(0x81);

    /// Wraps a raw numeric encryption codec identifier.
    #[must_use]
    pub const fn from_u8(raw: u8) -> Self {
        Self(raw)
    }

    /// Returns the raw numeric encryption codec identifier.
    #[must_use]
    pub const fn as_u8(self) -> u8 {
        self.0
    }

    /// Returns `true` when encryption is disabled (`NONE`).
    #[must_use]
    pub const fn is_none(self) -> bool {
        self.0 == RESERVED_ZERO
    }

    /// Returns `true` when encryption is enabled (`!= NONE`).
    #[must_use]
    pub const fn is_encrypted(self) -> bool {
        !self.is_none()
    }

    /// Returns `true` if this identifier lies in the unstable/draft namespace.
    #[must_use]
    pub const fn is_draft(self) -> bool {
        is_draft_id(self.0)
    }

    /// Returns `true` if this identifier lies in the frozen durable namespace
    /// (excluding the universal [`Self::NONE`] sentinel).
    #[must_use]
    pub const fn is_durable(self) -> bool {
        is_durable_id(self.0)
    }

    /// Returns `true` if this build supports decrypting this encryption stage.
    #[must_use]
    pub const fn is_supported(self) -> bool {
        matches!(self, Self::NONE | Self::DRAFT_AEAD_V1)
    }
}

impl fmt::Debug for EncryptionCodec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::NONE => f.write_str("EncryptionCodec::NONE"),
            Self::DRAFT_AEAD_V1 => f.write_str("EncryptionCodec::DRAFT_AEAD_V1"),
            Self(raw) => write!(f, "EncryptionCodec(0x{raw:02x})"),
        }
    }
}

/// Canonical three-stage payload codec header stored unencrypted at the start
/// of an object's opaque payload section (ADR 0009).
///
/// Only reversible reader-visible stage identifiers belong here; writer-only
/// choices, application entity schema versions, and access keys stay outside.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PayloadCodecHeader {
    version: PayloadCodecVersion,
    serialization: SerializationCodec,
    compression: CompressionCodec,
    encryption: EncryptionCodec,
}

impl PayloadCodecHeader {
    /// Fixed canonical byte length of a v1 payload codec header:
    /// `[version, serialization, compression, encryption]`.
    pub const WIRE_LEN: usize = 4;

    /// Constructs and validates a [`PayloadCodecHeader`] under
    /// [`FormatPolicy::AllowDraft`].
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] if a required identifier is
    /// reserved (`0x00`), or [`ObjectError::UnsupportedCodec`] if any stage or
    /// version identifier is not supported.
    pub fn new(
        version: PayloadCodecVersion,
        serialization: SerializationCodec,
        compression: CompressionCodec,
        encryption: EncryptionCodec,
    ) -> Result<Self, ObjectError> {
        Self::new_with_policy(
            version,
            serialization,
            compression,
            encryption,
            FormatPolicy::AllowDraft,
        )
    }

    /// Constructs and validates a [`PayloadCodecHeader`] under an explicit
    /// [`FormatPolicy`].
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] or
    /// [`ObjectError::UnsupportedCodec`] if validation fails.
    pub fn new_with_policy(
        version: PayloadCodecVersion,
        serialization: SerializationCodec,
        compression: CompressionCodec,
        encryption: EncryptionCodec,
        policy: FormatPolicy,
    ) -> Result<Self, ObjectError> {
        let header = Self::from_raw_parts(version, serialization, compression, encryption);
        header.validate(policy)?;
        Ok(header)
    }

    /// Constructs a [`PayloadCodecHeader`] without checking stage support so a
    /// reader can inspect an unfamiliar header and report the exact unsupported
    /// stage via [`Self::validate`] (ADR 0009 Step 3).
    #[must_use]
    pub const fn from_raw_parts(
        version: PayloadCodecVersion,
        serialization: SerializationCodec,
        compression: CompressionCodec,
        encryption: EncryptionCodec,
    ) -> Self {
        Self {
            version,
            serialization,
            compression,
            encryption,
        }
    }

    /// Decodes the 4-byte fixed header prefix without validating stage support.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; Self::WIRE_LEN]) -> Self {
        Self::from_raw_parts(
            PayloadCodecVersion::from_u8(bytes[0]),
            SerializationCodec::from_u8(bytes[1]),
            CompressionCodec::from_u8(bytes[2]),
            EncryptionCodec::from_u8(bytes[3]),
        )
    }

    /// Encodes the header to its canonical 4-byte wire representation.
    #[must_use]
    pub const fn to_bytes(self) -> [u8; Self::WIRE_LEN] {
        [
            self.version.as_u8(),
            self.serialization.as_u8(),
            self.compression.as_u8(),
            self.encryption.as_u8(),
        ]
    }

    /// Returns the payload codec header version.
    #[must_use]
    pub const fn version(&self) -> PayloadCodecVersion {
        self.version
    }

    /// Returns the required serialization stage identifier.
    #[must_use]
    pub const fn serialization(&self) -> SerializationCodec {
        self.serialization
    }

    /// Returns the optional compression stage identifier.
    #[must_use]
    pub const fn compression(&self) -> CompressionCodec {
        self.compression
    }

    /// Returns the optional key-committing AEAD encryption stage identifier.
    #[must_use]
    pub const fn encryption(&self) -> EncryptionCodec {
        self.encryption
    }

    /// Returns `true` if `compression != CompressionCodec::NONE`.
    #[must_use]
    pub const fn is_compressed(&self) -> bool {
        self.compression.is_compressed()
    }

    /// Returns `true` if `encryption != EncryptionCodec::NONE`.
    #[must_use]
    pub const fn is_encrypted(&self) -> bool {
        self.encryption.is_encrypted()
    }

    /// Returns `true` if any field uses an unstable/draft identifier (ADR 0009).
    #[must_use]
    pub const fn has_draft_identifiers(&self) -> bool {
        self.version.is_draft()
            || self.serialization.is_draft()
            || self.compression.is_draft()
            || self.encryption.is_draft()
    }

    /// Runs Step 3 of ADR 0009: verifies every version and stage identifier is
    /// syntactically valid, supported by this build, and allowed under `policy`.
    ///
    /// # Errors
    ///
    /// - [`ObjectError::MalformedEncoding`] if `version` or required `serialization`
    ///   uses the reserved `0x00` sentinel.
    /// - [`ObjectError::UnsupportedCodec`] naming the exact failing stage and reason.
    pub fn validate(&self, policy: FormatPolicy) -> Result<(), ObjectError> {
        self.validate_for_serialization(self.serialization, policy)
    }

    /// A reader must support the declared layout before it asks for a key.
    pub(crate) fn validate_for_serialization(
        &self,
        expected: SerializationCodec,
        policy: FormatPolicy,
    ) -> Result<(), ObjectError> {
        self.validate_for_serializations(&[expected], policy)
    }

    pub(crate) fn validate_for_serializations(
        &self,
        supported: &[SerializationCodec],
        policy: FormatPolicy,
    ) -> Result<(), ObjectError> {
        if self.version.as_u8() == RESERVED_ZERO {
            return Err(ObjectError::MalformedEncoding {
                detail: "payload codec version 0x00 is reserved",
            });
        }
        if !self.version.is_supported() {
            return Err(ObjectError::UnsupportedCodec {
                stage: CodecStage::PayloadCodecVersion,
                id: self.version.as_u8(),
                reason: UnsupportedCodecReason::Unknown,
            });
        }
        if !policy.allows_draft() && self.version.is_draft() {
            return Err(ObjectError::UnsupportedCodec {
                stage: CodecStage::PayloadCodecVersion,
                id: self.version.as_u8(),
                reason: UnsupportedCodecReason::DraftNotAllowed,
            });
        }

        if self.serialization.as_u8() == RESERVED_ZERO {
            return Err(ObjectError::MalformedEncoding {
                detail: "serialization codec identifier 0x00 is reserved",
            });
        }
        if !supported.contains(&self.serialization) || !self.serialization.is_supported() {
            return Err(ObjectError::UnsupportedCodec {
                stage: CodecStage::Serialization,
                id: self.serialization.as_u8(),
                reason: UnsupportedCodecReason::Unknown,
            });
        }
        if !policy.allows_draft() && self.serialization.is_draft() {
            return Err(ObjectError::UnsupportedCodec {
                stage: CodecStage::Serialization,
                id: self.serialization.as_u8(),
                reason: UnsupportedCodecReason::DraftNotAllowed,
            });
        }

        if !self.compression.is_supported() {
            return Err(ObjectError::UnsupportedCodec {
                stage: CodecStage::Compression,
                id: self.compression.as_u8(),
                reason: UnsupportedCodecReason::Unknown,
            });
        }
        if !policy.allows_draft() && self.compression.is_draft() {
            return Err(ObjectError::UnsupportedCodec {
                stage: CodecStage::Compression,
                id: self.compression.as_u8(),
                reason: UnsupportedCodecReason::DraftNotAllowed,
            });
        }

        if !self.encryption.is_supported() {
            return Err(ObjectError::UnsupportedCodec {
                stage: CodecStage::Encryption,
                id: self.encryption.as_u8(),
                reason: UnsupportedCodecReason::Unknown,
            });
        }
        if !policy.allows_draft() && self.encryption.is_draft() {
            return Err(ObjectError::UnsupportedCodec {
                stage: CodecStage::Encryption,
                id: self.encryption.as_u8(),
                reason: UnsupportedCodecReason::DraftNotAllowed,
            });
        }

        Ok(())
    }

    /// Runs the ADR 0009 Step 4 / ADR 0010 key-supply agreement check:
    ///
    /// - `encryption == NONE` with `has_key == false` -> `Ok(())`
    /// - `encryption == NONE` with `has_key == true` -> `Err(ReferenceCodecMismatch)`
    ///   (prevents silent confidentiality downgrade)
    /// - `encryption != NONE` with `has_key == false` -> `Err(MissingPermission)`
    /// - `encryption != NONE` with `has_key == true` -> `Ok(())`
    ///
    /// Call [`Self::validate`] first so unsupported codec stages are reported
    /// before checking key permission (ADR 0009).
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::ReferenceCodecMismatch`] or
    /// [`ObjectError::MissingPermission`].
    pub const fn check_key_agreement(&self, has_key: bool) -> Result<(), ObjectError> {
        match (self.encryption.is_encrypted(), has_key) {
            (false, false) | (true, true) => Ok(()),
            (false, true) => Err(ObjectError::ReferenceCodecMismatch),
            (true, false) => Err(ObjectError::MissingPermission),
        }
    }

    /// Cross-checks an [`ObjectRef`] against this header's encryption stage
    /// per ADR 0010.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::ReferenceCodecMismatch`] if `reference` is
    /// [`ObjectRef::Keyed`] for an unencrypted object, or
    /// [`ObjectError::MissingPermission`] if `reference` is [`ObjectRef::Public`]
    /// for an encrypted object.
    pub const fn check_object_ref(&self, reference: &ObjectRef) -> Result<(), ObjectError> {
        self.check_key_agreement(reference.is_keyed())
    }

    /// Runs Step 3 ([`Self::validate`]) followed strictly by Step 4
    /// ([`Self::check_key_agreement`]) per ADR 0009.
    ///
    /// # Errors
    ///
    /// Reports codec/policy failures before key-permission or downgrade failures.
    pub fn validate_for_read(
        &self,
        policy: FormatPolicy,
        has_key: bool,
    ) -> Result<(), ObjectError> {
        self.validate(policy)?;
        self.check_key_agreement(has_key)
    }

    /// Runs Step 3 ([`Self::validate`]) followed strictly by Step 4
    /// ([`Self::check_object_ref`]) per ADR 0009 and ADR 0010.
    ///
    /// # Errors
    ///
    /// Reports codec/policy failures before key-permission or downgrade failures.
    pub fn validate_for_object_ref(
        &self,
        policy: FormatPolicy,
        reference: &ObjectRef,
    ) -> Result<(), ObjectError> {
        self.validate_for_read(policy, reference.is_keyed())
    }
}
