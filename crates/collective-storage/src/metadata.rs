//! Validated namespace identifiers for mutable host-local metadata (ADR 0002,
//! ADR 0005, ADR 0006, ADR 0013).
//!
//! Mutable local host records (pin records, shard stop-sets, placement state,
//! peer routing records, working drafts) live in namespaced key-value storage
//! completely separate from immutable content-addressed edition objects.

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

/// Maximum byte length accepted for a [`MetadataNamespace`].
pub const MAX_METADATA_NAMESPACE_BYTES: usize = 64;

/// Error returned when constructing a [`MetadataNamespace`] from a
/// non-canonical string.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InvalidMetadataNamespace {
    /// Metadata namespaces must not be empty.
    Empty,
    /// Metadata namespace exceeded [`MAX_METADATA_NAMESPACE_BYTES`].
    TooLong {
        /// Actual byte length supplied.
        len: usize,
        /// Maximum permitted byte length.
        max: usize,
    },
    /// Namespace contained characters outside canonical lowercase ASCII
    /// `[a-z0-9._-]`, did not start with `[a-z0-9]`, or contained `..`.
    InvalidFormat,
}

impl fmt::Display for InvalidMetadataNamespace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("metadata namespace must not be empty"),
            Self::TooLong { len, max } => write!(
                f,
                "metadata namespace length {len} exceeds maximum {max} bytes"
            ),
            Self::InvalidFormat => f.write_str(
                "metadata namespace must start with [a-z0-9], contain only [a-z0-9._-], and avoid '..'",
            ),
        }
    }
}

impl std::error::Error for InvalidMetadataNamespace {}

const fn validate_namespace_bytes(bytes: &[u8]) -> Result<(), InvalidMetadataNamespace> {
    if bytes.is_empty() {
        return Err(InvalidMetadataNamespace::Empty);
    }
    if bytes.len() > MAX_METADATA_NAMESPACE_BYTES {
        return Err(InvalidMetadataNamespace::TooLong {
            len: bytes.len(),
            max: MAX_METADATA_NAMESPACE_BYTES,
        });
    }
    let first = bytes[0];
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return Err(InvalidMetadataNamespace::InvalidFormat);
    }
    let mut i = 0;
    let mut prev_dot = false;
    while i < bytes.len() {
        let b = bytes[i];
        let valid =
            b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'.' || b == b'-' || b == b'_';
        if !valid {
            return Err(InvalidMetadataNamespace::InvalidFormat);
        }
        if b == b'.' && prev_dot {
            return Err(InvalidMetadataNamespace::InvalidFormat);
        }
        prev_dot = b == b'.';
        i += 1;
    }
    Ok(())
}

#[derive(Clone)]
enum NamespaceRepr {
    Static(&'static str),
    Owned(Arc<str>),
}

/// Canonical identifier partitioning mutable host-local key-value records
/// inside a [`crate::LocalStore`].
///
/// Namespaces use compact lowercase ASCII tokens (`[a-z0-9][a-z0-9._-]*`, up
/// to [`MAX_METADATA_NAMESPACE_BYTES`] bytes, forbidding `..`) so disk-backed
/// stores can map namespaces safely to directories or database prefixes without
/// path-traversal or case-folding ambiguity.
#[derive(Clone)]
pub struct MetadataNamespace(NamespaceRepr);

impl MetadataNamespace {
    /// Maximum byte length of a [`MetadataNamespace`].
    pub const MAX_LEN: usize = MAX_METADATA_NAMESPACE_BYTES;

    /// Standardized ADR 0013 namespace storing verified governance policy
    /// chain metadata and detached `PolicyEndorsement` certificates
    /// (`collection.policies`).
    pub const COLLECTION_POLICIES: Self = Self::from_static("collection.policies");

    /// Standardized ADR 0013 namespace storing the latest verified head
    /// (rollback floor) and separate active readable head (`collection.heads`).
    pub const COLLECTION_HEADS: Self = Self::from_static("collection.heads");

    /// Standardized ADR 0013 namespace storing persisted head/policy
    /// equivocation and governance-fork conflict records
    /// (`collection.equivocations`).
    pub const COLLECTION_EQUIVOCATIONS: Self = Self::from_static("collection.equivocations");

    /// Standardized ADR 0013 namespace storing pending offline local commit
    /// tips (strictly bare [`collective_object::Cid`] pointers, never
    /// decryption keys).
    pub const COLLECTION_LOCAL_COMMITS: Self = Self::from_static("collection.local_commits");

    /// Standardized ADR 0013 namespace mapping local human-friendly petnames
    /// to self-certifying collection identifiers (`collection.petnames`).
    pub const COLLECTION_PETNAMES: Self = Self::from_static("collection.petnames");

    /// Standardized ADR 0013 namespace storing opt-in archived history and
    /// `HistoryIndex` root pins (strictly bare [`collective_object::Cid`]
    /// values, never decryption keys).
    pub const COLLECTION_HISTORY_PINS: Self = Self::from_static("collection.history_pins");

    /// Construct a compile-time validated [`MetadataNamespace`] from a static
    /// string literal.
    ///
    /// # Panics
    ///
    /// Panics at compile time (when called in a `const` context) or runtime if
    /// `value` is empty, longer than [`Self::MAX_LEN`], or non-canonical.
    #[must_use]
    pub const fn from_static(value: &'static str) -> Self {
        match validate_namespace_bytes(value.as_bytes()) {
            Ok(()) => Self(NamespaceRepr::Static(value)),
            Err(InvalidMetadataNamespace::Empty) => {
                panic!("metadata namespace must not be empty")
            }
            Err(InvalidMetadataNamespace::TooLong { .. }) => {
                panic!("metadata namespace exceeds maximum length")
            }
            Err(InvalidMetadataNamespace::InvalidFormat) => {
                panic!("metadata namespace must match [a-z0-9][a-z0-9._-]* without '..'")
            }
        }
    }

    /// Validate and construct a [`MetadataNamespace`] from an owned or borrowed
    /// string.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidMetadataNamespace`] if `value` is empty, longer than
    /// [`Self::MAX_LEN`], or contains non-canonical characters.
    pub fn try_new(value: impl Into<Arc<str>>) -> Result<Self, InvalidMetadataNamespace> {
        let value = value.into();
        validate_namespace_bytes(value.as_bytes())?;
        Ok(Self(NamespaceRepr::Owned(value)))
    }

    /// Validate and construct a [`MetadataNamespace`], panicking on invalid
    /// input.
    ///
    /// # Panics
    ///
    /// Panics if `value` fails [`Self::try_new`].
    #[must_use]
    pub fn new(value: impl Into<Arc<str>>) -> Self {
        Self::try_new(value).expect("invalid metadata namespace")
    }

    /// Borrow the canonical namespace string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match &self.0 {
            NamespaceRepr::Static(s) => s,
            NamespaceRepr::Owned(s) => s.as_ref(),
        }
    }

    /// Return the byte length of this namespace identifier.
    #[must_use]
    pub fn len(&self) -> usize {
        self.as_str().len()
    }

    /// Return `true` if this namespace is empty (always `false` for valid
    /// instances).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.as_str().is_empty()
    }
}

impl AsRef<str> for MetadataNamespace {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl PartialEq for MetadataNamespace {
    fn eq(&self, other: &Self) -> bool {
        self.as_str() == other.as_str()
    }
}

impl Eq for MetadataNamespace {}

impl PartialOrd for MetadataNamespace {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for MetadataNamespace {
    fn cmp(&self, other: &Self) -> Ordering {
        self.as_str().cmp(other.as_str())
    }
}

impl Hash for MetadataNamespace {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_str().hash(state);
    }
}

impl fmt::Display for MetadataNamespace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl fmt::Debug for MetadataNamespace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MetadataNamespace({:?})", self.as_str())
    }
}

impl TryFrom<&str> for MetadataNamespace {
    type Error = InvalidMetadataNamespace;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::try_new(Arc::<str>::from(value))
    }
}

impl TryFrom<String> for MetadataNamespace {
    type Error = InvalidMetadataNamespace;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::try_new(Arc::<str>::from(value))
    }
}
