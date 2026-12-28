//! Self-describing content identifiers (ADR 0002, ADR 0009).
//!
//! A [`Cid`] identifies raw stored object bytes and the cryptographic hash
//! algorithm used to verify them — never payload codec metadata or decryption
//! keys. Its canonical binary encoding is self-delimiting:
//!
//! ```text
//! [cid_version: u8, hash_algorithm: u8, digest_len: u8, digest: [u8; digest_len]]
//! ```
//!
//! Ordering (`Ord`), equality (`Eq`), and hashing (`Hash`) operate directly over
//! these canonical bytes in unsigned-byte lexicographic order so visible link
//! lists sort identically across implementations and mixed hash algorithms.

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;
use core::cmp::Ordering;
use core::fmt;
use core::hash::{Hash, Hasher};
use core::str::FromStr;

use sha2::{Digest, Sha256, Sha512};
use subtle::ConstantTimeEq;

use crate::error::{BoundKind, ObjectBounds, ObjectError};
use crate::id::{FormatPolicy, RESERVED_ZERO, is_draft_id, is_durable_id};

/// Length in bytes of the fixed self-delimiting CID header (`version`,
/// `hash_algorithm`, `digest_len`).
pub const CID_HEADER_LEN: usize = 3;

/// Minimum valid canonical binary length of a self-delimiting CID
/// (3-byte header plus at least 1 digest byte).
pub const MIN_CID_WIRE_LEN: usize = CID_HEADER_LEN + 1;

/// Maximum canonical digest length representable in a self-delimiting CID.
pub const MAX_DIGEST_LEN: usize = u8::MAX as usize;

/// Canonical digest length in bytes for SHA-256.
pub const SHA256_DIGEST_LEN: usize = 32;

/// Canonical digest length in bytes for SHA-512.
pub const SHA512_DIGEST_LEN: usize = 64;

/// Self-describing CID format version identifier (ADR 0009).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CidVersion(u8);

impl CidVersion {
    /// Unstable Stage 1 simulation CID version (draft namespace `0x80..=0xFE`).
    ///
    /// Rejected by durable readers and never promoted in place to a durable ID.
    pub const DRAFT_V1: Self = Self(0x81);

    /// Wraps a raw numeric CID version identifier.
    #[must_use]
    pub const fn from_u8(raw: u8) -> Self {
        Self(raw)
    }

    /// Returns the raw numeric CID version identifier.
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

    /// Returns `true` if this build implements verification for this CID version.
    #[must_use]
    pub const fn is_supported(self) -> bool {
        matches!(self, Self::DRAFT_V1)
    }
}

impl fmt::Debug for CidVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::DRAFT_V1 => f.write_str("CidVersion::DRAFT_V1"),
            Self(raw) => write!(f, "CidVersion(0x{raw:02x})"),
        }
    }
}

/// Self-describing cryptographic hash algorithm identifier (ADR 0009).
///
/// Each registered hash algorithm fixes both the hash function and exactly one
/// canonical digest length to prevent variable-length truncation or aliasing.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HashAlgorithm(u8);

impl HashAlgorithm {
    /// Unstable Stage 1 simulation SHA-256 (32-byte digest; draft namespace).
    ///
    /// Rejected by durable readers and never promoted in place to a durable ID.
    pub const DRAFT_SHA256: Self = Self(0x81);

    /// Unstable Stage 2 simulation SHA-512 (64-byte digest; draft namespace).
    ///
    /// Assigned `0x84` (leaving `0x82` and `0x83` unrecognized for foreign-hash
    /// and un-upgraded-host conformance tests) to support real cryptographic
    /// mixed-hash linking and two-epoch `H1 -> H2` policy hash migrations
    /// (ADR 0009, ADR 0013). Rejected by durable readers and never promoted in
    /// place.
    pub const DRAFT_SHA512: Self = Self(0x84);

    /// Wraps a raw numeric hash algorithm identifier.
    #[must_use]
    pub const fn from_u8(raw: u8) -> Self {
        Self(raw)
    }

    /// Returns the raw numeric hash algorithm identifier.
    #[must_use]
    pub const fn as_u8(self) -> u8 {
        self.0
    }

    /// Returns the single canonical digest length for recognized algorithms, or
    /// `None` if this build does not recognize the algorithm.
    #[must_use]
    pub const fn digest_len(self) -> Option<usize> {
        match self {
            Self::DRAFT_SHA256 => Some(SHA256_DIGEST_LEN),
            Self::DRAFT_SHA512 => Some(SHA512_DIGEST_LEN),
            _ => None,
        }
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

    /// Returns `true` if this build implements hashing for this algorithm.
    #[must_use]
    pub const fn is_supported(self) -> bool {
        matches!(self, Self::DRAFT_SHA256 | Self::DRAFT_SHA512)
    }
}

impl fmt::Debug for HashAlgorithm {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::DRAFT_SHA256 => f.write_str("HashAlgorithm::DRAFT_SHA256"),
            Self::DRAFT_SHA512 => f.write_str("HashAlgorithm::DRAFT_SHA512"),
            Self(raw) => write!(f, "HashAlgorithm(0x{raw:02x})"),
        }
    }
}

/// Self-describing content identifier over raw stored object bytes (ADR 0009).
///
/// Hosts, storage stores, and network protocols use bare `Cid` values only.
/// `Cid` never carries payload codec metadata or decryption keys.
#[derive(Clone)]
pub struct Cid {
    /// Canonical self-delimiting binary encoding:
    /// `[cid_version, hash_algorithm, digest_len, digest...]`.
    canonical_bytes: Box<[u8]>,
}

impl Cid {
    /// Computes a [`Cid`] by hashing `raw_bytes` with the specified `version`
    /// and `hash_algorithm`.
    ///
    /// Operates strictly over raw stored object bytes — never over decoded
    /// structures (ADR 0002, ADR 0004, ADR 0009).
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::UnsupportedCidVersion`] if `version` is not
    /// supported, or [`ObjectError::UnsupportedHashAlgorithm`] if
    /// `hash_algorithm` is not supported.
    pub fn from_raw_bytes(
        version: CidVersion,
        hash_algorithm: HashAlgorithm,
        raw_bytes: &[u8],
    ) -> Result<Self, ObjectError> {
        if !version.is_supported() {
            return Err(ObjectError::UnsupportedCidVersion { version });
        }
        let digest = compute_digest(hash_algorithm, raw_bytes)?;
        Ok(Self::from_validated_parts(version, hash_algorithm, &digest))
    }

    /// Computes a Stage 1 draft SHA-256 [`Cid`] over `raw_bytes`.
    #[must_use]
    pub fn from_draft_sha256(raw_bytes: &[u8]) -> Self {
        let digest = Sha256::digest(raw_bytes);
        Self::from_validated_parts(
            CidVersion::DRAFT_V1,
            HashAlgorithm::DRAFT_SHA256,
            digest.as_slice(),
        )
    }

    /// Computes a Stage 2 draft SHA-512 [`Cid`] over `raw_bytes`.
    #[must_use]
    pub fn from_draft_sha512(raw_bytes: &[u8]) -> Self {
        let digest = Sha512::digest(raw_bytes);
        Self::from_validated_parts(
            CidVersion::DRAFT_V1,
            HashAlgorithm::DRAFT_SHA512,
            digest.as_slice(),
        )
    }

    /// Constructs a [`Cid`] from explicit parts, validating canonical invariants.
    ///
    /// Unrecognized `version` or `hash_algorithm` identifiers are preserved so
    /// older hosts can parse, sort-check, and skip over unfamiliar child CIDs
    /// inside visible link lists (ADR 0009). Whenever `hash_algorithm` is
    /// recognized (regardless of whether `version` is supported), `digest.len()`
    /// must equal the algorithm's single canonical digest length.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] if `version` or
    /// `hash_algorithm` is reserved (`0x00`), if `digest` is empty, or if a
    /// recognized algorithm's canonical digest length does not match. Returns
    /// [`ObjectError::BoundsExceeded`] if `digest.len() > MAX_DIGEST_LEN`.
    pub fn from_parts(
        version: CidVersion,
        hash_algorithm: HashAlgorithm,
        digest: &[u8],
    ) -> Result<Self, ObjectError> {
        validate_cid_parts(version, hash_algorithm, digest)?;
        Ok(Self::from_validated_parts(version, hash_algorithm, digest))
    }

    /// Parses and validates a single self-delimiting [`Cid`] prefix from
    /// `bytes`, returning the parsed CID and the remaining unconsumed slice.
    ///
    /// Unrecognized `cid_version` or `hash_algorithm` identifiers are preserved
    /// so older hosts can parse, sort-check, and skip over unfamiliar child
    /// CIDs inside visible link lists (ADR 0009).
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] if `bytes` is truncated, uses
    /// reserved `0x00` identifiers, declares an empty digest, or mismatches a
    /// recognized algorithm's canonical digest length.
    pub fn decode_prefix(bytes: &[u8]) -> Result<(Self, &[u8]), ObjectError> {
        if bytes.len() < CID_HEADER_LEN {
            return Err(ObjectError::MalformedEncoding {
                detail: "CID canonical encoding shorter than 3-byte header",
            });
        }
        let version = CidVersion::from_u8(bytes[0]);
        let hash_algorithm = HashAlgorithm::from_u8(bytes[1]);
        let digest_len = usize::from(bytes[2]);
        let expected_len = CID_HEADER_LEN + digest_len;
        if bytes.len() < expected_len {
            return Err(ObjectError::MalformedEncoding {
                detail: "CID canonical bytes truncated before declared digest length",
            });
        }
        let cid_bytes = &bytes[..expected_len];
        let digest = &cid_bytes[CID_HEADER_LEN..];
        validate_cid_parts(version, hash_algorithm, digest)?;
        Ok((
            Self {
                canonical_bytes: Box::from(cid_bytes),
            },
            &bytes[expected_len..],
        ))
    }

    /// Parses and validates a [`Cid`] from its self-delimiting canonical binary
    /// encoding `[cid_version, hash_algorithm, digest_len, digest...]`.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] if the slice is truncated,
    /// has trailing bytes, uses reserved `0x00` identifiers, declares an empty
    /// digest, or mismatches a known algorithm's canonical digest length.
    pub fn from_canonical_bytes(bytes: &[u8]) -> Result<Self, ObjectError> {
        let (cid, remaining) = Self::decode_prefix(bytes)?;
        if !remaining.is_empty() {
            return Err(ObjectError::MalformedEncoding {
                detail: "trailing bytes after CID canonical encoding",
            });
        }
        Ok(cid)
    }

    /// Formats this [`Cid`] in the draft canonical lowercase hexadecimal text
    /// encoding (strict base16 over [`Self::as_canonical_bytes`]).
    #[must_use]
    pub fn to_text(&self) -> String {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut out = String::with_capacity(self.canonical_bytes.len() * 2);
        for &byte in self.canonical_bytes.as_ref() {
            out.push(HEX[usize::from(byte >> 4)] as char);
            out.push(HEX[usize::from(byte & 0x0F)] as char);
        }
        out
    }

    /// Parses a [`Cid`] from the draft canonical lowercase hexadecimal text
    /// encoding.
    ///
    /// Only lowercase ASCII hex digits (`0-9`, `a-f`) with no prefix or
    /// whitespace are accepted; uppercase letters, odd lengths, and malformed
    /// binary CIDs are rejected.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::MalformedEncoding`] if `text` is not canonical
    /// lowercase hexadecimal or fails binary CID validation.
    pub fn from_text(text: &str) -> Result<Self, ObjectError> {
        Self::from_canonical_bytes(&Self::decode_text_bytes(text)?)
    }

    pub(crate) fn decode_text_bytes(text: &str) -> Result<Vec<u8>, ObjectError> {
        let max_text_len = (CID_HEADER_LEN + MAX_DIGEST_LEN) * 2;
        if text.len() < MIN_CID_WIRE_LEN * 2
            || text.len() > max_text_len
            || !text.len().is_multiple_of(2)
        {
            return Err(ObjectError::MalformedEncoding {
                detail: "CID text encoding has invalid hex length",
            });
        }
        let raw = text.as_bytes();
        let mut bytes = Vec::with_capacity(raw.len() / 2);
        let mut i = 0;
        while i < raw.len() {
            let hi = decode_lower_hex_nibble(raw[i])?;
            let lo = decode_lower_hex_nibble(raw[i + 1])?;
            bytes.push((hi << 4) | lo);
            i += 2;
        }
        Ok(bytes)
    }

    /// Returns the CID format version.
    #[must_use]
    pub fn version(&self) -> CidVersion {
        CidVersion::from_u8(self.canonical_bytes[0])
    }

    /// Returns the CID hash algorithm identifier.
    #[must_use]
    pub fn hash_algorithm(&self) -> HashAlgorithm {
        HashAlgorithm::from_u8(self.canonical_bytes[1])
    }

    /// Returns the raw cryptographic digest bytes.
    #[must_use]
    pub fn digest(&self) -> &[u8] {
        &self.canonical_bytes[CID_HEADER_LEN..]
    }

    /// Returns the self-delimiting canonical binary encoding of this CID.
    #[must_use]
    pub fn as_canonical_bytes(&self) -> &[u8] {
        &self.canonical_bytes
    }

    /// Returns `true` if either `cid_version` or `hash_algorithm` belongs to the
    /// unstable/draft namespace (ADR 0009).
    #[must_use]
    pub fn is_draft(&self) -> bool {
        self.version().is_draft() || self.hash_algorithm().is_draft()
    }

    /// Verifies `raw_bytes` against this [`Cid`] using supported algorithms
    /// (including Stage 1 draft identifiers).
    ///
    /// # Errors
    ///
    /// - [`ObjectError::UnsupportedCidVersion`] if `self.version()` is unsupported.
    /// - [`ObjectError::UnsupportedHashAlgorithm`] if `self.hash_algorithm()` is unsupported.
    /// - [`ObjectError::CidMismatch`] (peer fault) if the recomputed digest differs.
    pub fn verify_raw_bytes(&self, raw_bytes: &[u8]) -> Result<(), ObjectError> {
        self.verify_raw_bytes_with_policy(raw_bytes, FormatPolicy::AllowDraft)
    }

    /// Verifies `raw_bytes` against this [`Cid`] under the given [`FormatPolicy`].
    ///
    /// Under [`FormatPolicy::DurableOnly`], unstable/draft CID versions and hash
    /// algorithms are rejected as unverifiable before hashing.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::UnsupportedCidVersion`],
    /// [`ObjectError::UnsupportedHashAlgorithm`], or [`ObjectError::CidMismatch`].
    pub fn verify_raw_bytes_with_policy(
        &self,
        raw_bytes: &[u8],
        policy: FormatPolicy,
    ) -> Result<(), ObjectError> {
        let (version, algorithm) = self.check_verifiable(policy)?;
        self.verify_checked_raw_bytes(version, algorithm, raw_bytes)
    }

    /// Executes Step 1 of the ADR 0009 verification pipeline: checks CID version
    /// and hash algorithm support under `policy`, enforces `bounds.max_raw_object_bytes`
    /// before hashing, and verifies the hash over `raw_bytes`.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::UnsupportedCidVersion`],
    /// [`ObjectError::UnsupportedHashAlgorithm`],
    /// [`ObjectError::RawObjectTooLarge`] (pre-verification peer fault), or
    /// [`ObjectError::CidMismatch`] (peer fault).
    pub fn verify_raw_bytes_within_bounds(
        &self,
        raw_bytes: &[u8],
        bounds: &ObjectBounds,
        policy: FormatPolicy,
    ) -> Result<(), ObjectError> {
        let (version, algorithm) = self.check_verifiable(policy)?;
        if raw_bytes.len() > bounds.max_raw_object_bytes {
            return Err(ObjectError::RawObjectTooLarge {
                actual: raw_bytes.len(),
                limit: bounds.max_raw_object_bytes,
            });
        }
        self.verify_checked_raw_bytes(version, algorithm, raw_bytes)
    }

    fn check_verifiable(
        &self,
        policy: FormatPolicy,
    ) -> Result<(CidVersion, HashAlgorithm), ObjectError> {
        let version = self.version();
        if !version.is_supported() || (!policy.allows_draft() && version.is_draft()) {
            return Err(ObjectError::UnsupportedCidVersion { version });
        }
        let algorithm = self.hash_algorithm();
        if !algorithm.is_supported() || (!policy.allows_draft() && algorithm.is_draft()) {
            return Err(ObjectError::UnsupportedHashAlgorithm { algorithm });
        }
        Ok((version, algorithm))
    }

    fn verify_checked_raw_bytes(
        &self,
        version: CidVersion,
        algorithm: HashAlgorithm,
        raw_bytes: &[u8],
    ) -> Result<(), ObjectError> {
        let computed = compute_digest(algorithm, raw_bytes)?;
        if bool::from(self.digest().ct_eq(&computed)) {
            Ok(())
        } else {
            let actual = Self::from_validated_parts(version, algorithm, &computed);
            Err(ObjectError::CidMismatch {
                expected: self.clone(),
                actual,
            })
        }
    }

    fn from_validated_parts(
        version: CidVersion,
        hash_algorithm: HashAlgorithm,
        digest: &[u8],
    ) -> Self {
        let mut buf = Vec::with_capacity(CID_HEADER_LEN + digest.len());
        buf.push(version.as_u8());
        buf.push(hash_algorithm.as_u8());
        buf.push(digest.len() as u8);
        buf.extend_from_slice(digest);
        Self {
            canonical_bytes: buf.into_boxed_slice(),
        }
    }
}

fn validate_cid_parts(
    version: CidVersion,
    hash_algorithm: HashAlgorithm,
    digest: &[u8],
) -> Result<(), ObjectError> {
    if version.as_u8() == RESERVED_ZERO {
        return Err(ObjectError::MalformedEncoding {
            detail: "CID version 0x00 is reserved",
        });
    }
    if hash_algorithm.as_u8() == RESERVED_ZERO {
        return Err(ObjectError::MalformedEncoding {
            detail: "hash algorithm 0x00 is reserved",
        });
    }
    if digest.is_empty() {
        return Err(ObjectError::MalformedEncoding {
            detail: "CID digest must not be empty",
        });
    }
    if digest.len() > MAX_DIGEST_LEN {
        return Err(ObjectError::BoundsExceeded {
            kind: BoundKind::DigestBytes,
            actual: digest.len(),
            limit: MAX_DIGEST_LEN,
        });
    }
    if hash_algorithm
        .digest_len()
        .is_some_and(|expected_len| digest.len() != expected_len)
    {
        return Err(ObjectError::MalformedEncoding {
            detail: "CID digest length does not match hash algorithm canonical length",
        });
    }
    Ok(())
}

pub(crate) fn compute_digest_parts(
    algorithm: HashAlgorithm,
    parts: &[&[u8]],
) -> Result<Vec<u8>, ObjectError> {
    match algorithm {
        HashAlgorithm::DRAFT_SHA256 => {
            let mut hasher = Sha256::new();
            for part in parts {
                hasher.update(part);
            }
            Ok(hasher.finalize().to_vec())
        }
        HashAlgorithm::DRAFT_SHA512 => {
            let mut hasher = Sha512::new();
            for part in parts {
                hasher.update(part);
            }
            Ok(hasher.finalize().to_vec())
        }
        _ => Err(ObjectError::UnsupportedHashAlgorithm { algorithm }),
    }
}

fn compute_digest(algorithm: HashAlgorithm, raw_bytes: &[u8]) -> Result<Vec<u8>, ObjectError> {
    compute_digest_parts(algorithm, &[raw_bytes])
}

impl PartialEq for Cid {
    fn eq(&self, other: &Self) -> bool {
        self.canonical_bytes == other.canonical_bytes
    }
}

impl Eq for Cid {}

impl PartialOrd for Cid {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Cid {
    fn cmp(&self, other: &Self) -> Ordering {
        self.canonical_bytes
            .as_ref()
            .cmp(other.canonical_bytes.as_ref())
    }
}

impl Hash for Cid {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.canonical_bytes.hash(state);
    }
}

impl fmt::Display for Cid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.canonical_bytes.as_ref() {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl FromStr for Cid {
    type Err = ObjectError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::from_text(s)
    }
}

fn decode_lower_hex_nibble(byte: u8) -> Result<u8, ObjectError> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        _ => Err(ObjectError::MalformedEncoding {
            detail: "CID text encoding must use canonical lowercase hexadecimal digits",
        }),
    }
}

impl fmt::Debug for Cid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        struct HexSlice<'a>(&'a [u8]);
        impl fmt::Debug for HexSlice<'_> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("\"")?;
                for byte in self.0 {
                    write!(f, "{byte:02x}")?;
                }
                f.write_str("\"")
            }
        }

        f.debug_struct("Cid")
            .field("version", &self.version())
            .field("hash_algorithm", &self.hash_algorithm())
            .field("digest", &HexSlice(self.digest()))
            .finish()
    }
}
