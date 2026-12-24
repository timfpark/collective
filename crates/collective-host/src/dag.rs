//! Schema-agnostic draft Merkle DAG node container ([`DagNode`]) and minimal
//! immutable [`Commit`] record with explicit canonical binary wire codecs
//! (ADRs 0002, 0003, 0004, 0009, and 0010).
//!
//! Both entity types live strictly in the unstable draft identifier namespace
//! (`0x80..=0xFE`), are rejected under [`FormatPolicy::DurableOnly`], use
//! explicit definite-length canonical byte layouts (zero derived serialization
//! traits), and embed zero application domain semantics (no files,
//! directories, books, or pages).
//!
//! Per ADR 0003 and ADR 0010:
//! - [`DagNode::Branch`] derives visible object `links` solely from its
//!   required child [`ObjectRef`] bare CIDs via [`canonical_links_from_refs`].
//! - [`Commit`] derives visible object `links` solely from its current edition
//!   `root` bare [`Cid`]. Its optional historical `parent` commit mention is
//!   stored as a bare [`Cid`] inside the entity payload and **never** placed
//!   in visible `links`, so hosts can retire obsolete editions independently
//!   without pulling historical DAGs into a complete copy of the current
//!   edition or leaking prior decryption keys across revocation boundaries.
//! - Encoding an unencrypted (`WriteEncryption::None`) [`DagNode`] or
//!   [`Commit`] carrying [`ObjectRef::Keyed`] capabilities is rejected to
//!   prevent accidental plaintext key exposure.

use std::collections::BTreeMap;
use std::fmt;

use collective_object::{
    BoundKind, Cid, CompressionCodec, DecodedObject, EncodedObject, FormatPolicy, MIN_CID_WIRE_LEN,
    ObjectBounds, ObjectError, ObjectRef, WriteEncryption, canonical_links_from_refs,
    decode_object_ref_prefix, decode_uvarint, encode_object, encode_object_ref_into,
    encode_uvarint, uvarint_encoded_len,
};

/// Unstable draft entity-type identifier for [`DagNode`] payloads
/// (`0x80..=0xFE` draft namespace; distinct from `AccessEnvelope = 0x81` and
/// Stage 1 fixture entities `0x82..=0x84`).
pub const DRAFT_DAG_NODE_ENTITY_TYPE: u8 = 0x85;

/// Unstable draft schema version v1 for [`DagNode`] payloads.
pub const DRAFT_DAG_NODE_SCHEMA_VERSION_V1: u8 = 0x81;

/// Canonical variant tag for [`DagNode::Leaf`].
pub const DAG_NODE_TAG_LEAF: u8 = 0x00;

/// Canonical variant tag for [`DagNode::Branch`].
pub const DAG_NODE_TAG_BRANCH: u8 = 0x01;

/// Unstable draft entity-type identifier for [`Commit`] payloads
/// (`0x80..=0xFE` draft namespace).
pub const DRAFT_COMMIT_ENTITY_TYPE: u8 = 0x86;

/// Unstable draft schema version v1 for [`Commit`] payloads.
pub const DRAFT_COMMIT_SCHEMA_VERSION_V1: u8 = 0x81;

/// Canonical presence flag indicating an absent optional parent commit CID.
pub const COMMIT_PARENT_ABSENT: u8 = 0x00;

/// Canonical presence flag indicating a present optional parent commit CID.
pub const COMMIT_PARENT_PRESENT: u8 = 0x01;

/// Minimum wire byte length of one [`DagNode::Branch`] child entry:
/// 1-byte `key_len` `uvarint` + 0-byte key + 1-byte `ObjectRef` tag +
/// [`MIN_CID_WIRE_LEN`].
const MIN_DAG_BRANCH_ENTRY_BYTES: usize = 1 + 1 + MIN_CID_WIRE_LEN;

/// Schema-agnostic canonical draft Merkle DAG tree node carrying either opaque
/// leaf bytes or canonically ordered opaque byte keys mapped to required child
/// [`ObjectRef`] capabilities (ADRs 0002, 0003, 0009, and 0010).
///
/// Canonical wire layout (`draft-dag-node-v1`):
/// ```text
/// dag_node_payload := entity_type (u8 = 0x85)
///                  || schema_version (u8 = 0x81)
///                  || variant_tag (u8: 0x00 = Leaf, 0x01 = Branch)
///                  || variant_body
///
/// leaf_body   := data_len (uvarint) || data[data_len]
/// branch_body := child_count (uvarint)
///             || (key_len (uvarint) || key[key_len] || child_ref (object_ref))*[child_count]
/// ```
///
/// Inside `branch_body`, keys must appear in strictly ascending unsigned-byte
/// lexicographic order (no unsorted or duplicate keys).
///
/// Its [`fmt::Debug`] implementation redacts opaque [`Self::Leaf`] bytes to
/// their byte length (consistent with [`DecodedObject`]) while delegating
/// [`Self::Branch`] values to [`ObjectRef`]'s redacted [`fmt::Debug`].
#[derive(Clone, PartialEq, Eq)]
pub enum DagNode {
    /// Opaque leaf payload with zero required child links.
    Leaf(Vec<u8>),
    /// Schema-agnostic interior branch mapping opaque byte keys to required
    /// child [`ObjectRef`] capabilities.
    Branch(BTreeMap<Vec<u8>, ObjectRef>),
}

impl fmt::Debug for DagNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Leaf(data) => f
                .debug_struct("Leaf")
                .field("data_len", &data.len())
                .finish(),
            Self::Branch(children) => f.debug_tuple("Branch").field(children).finish(),
        }
    }
}

impl DagNode {
    /// Construct a [`DagNode::Leaf`] from opaque bytes.
    #[must_use]
    pub fn leaf(data: impl Into<Vec<u8>>) -> Self {
        Self::Leaf(data.into())
    }

    /// Construct an empty [`DagNode::Branch`].
    #[must_use]
    pub const fn empty_branch() -> Self {
        Self::Branch(BTreeMap::new())
    }

    /// Construct a [`DagNode::Branch`] from an iterator of `(key, child_ref)`
    /// entries.
    #[must_use]
    pub fn branch<K, I>(entries: I) -> Self
    where
        K: Into<Vec<u8>>,
        I: IntoIterator<Item = (K, ObjectRef)>,
    {
        let mut map = BTreeMap::new();
        for (key, child_ref) in entries {
            map.insert(key.into(), child_ref);
        }
        Self::Branch(map)
    }

    /// Insert or replace a child entry on a [`DagNode::Branch`] builder.
    ///
    /// If `self` is a [`DagNode::Leaf`], converts it into a single-entry
    /// [`DagNode::Branch`].
    #[must_use]
    pub fn with_child(mut self, key: impl Into<Vec<u8>>, child_ref: ObjectRef) -> Self {
        match &mut self {
            Self::Branch(children) => {
                children.insert(key.into(), child_ref);
            }
            Self::Leaf(_) => {
                let mut children = BTreeMap::new();
                children.insert(key.into(), child_ref);
                self = Self::Branch(children);
            }
        }
        self
    }

    /// Return `true` if this node is [`Self::Leaf`].
    #[must_use]
    pub const fn is_leaf(&self) -> bool {
        matches!(self, Self::Leaf(_))
    }

    /// Return `true` if this node is [`Self::Branch`].
    #[must_use]
    pub const fn is_branch(&self) -> bool {
        matches!(self, Self::Branch(_))
    }

    /// Borrow opaque leaf bytes if this node is [`Self::Leaf`].
    #[must_use]
    pub fn as_leaf(&self) -> Option<&[u8]> {
        match self {
            Self::Leaf(data) => Some(data),
            Self::Branch(_) => None,
        }
    }

    /// Borrow the child map if this node is [`Self::Branch`].
    #[must_use]
    pub const fn as_branch(&self) -> Option<&BTreeMap<Vec<u8>, ObjectRef>> {
        match self {
            Self::Branch(children) => Some(children),
            Self::Leaf(_) => None,
        }
    }

    /// Mutably borrow the child map if this node is [`Self::Branch`].
    #[must_use]
    pub const fn as_branch_mut(&mut self) -> Option<&mut BTreeMap<Vec<u8>, ObjectRef>> {
        match self {
            Self::Branch(children) => Some(children),
            Self::Leaf(_) => None,
        }
    }

    /// Look up the child [`ObjectRef`] for `key` if this node is a
    /// [`Self::Branch`].
    #[must_use]
    pub fn child(&self, key: impl AsRef<[u8]>) -> Option<&ObjectRef> {
        self.as_branch()?.get(key.as_ref())
    }

    /// Return `true` if this node is a [`Self::Branch`] carrying at least one
    /// [`ObjectRef::Keyed`] child capability.
    #[must_use]
    pub fn has_keyed_children(&self) -> bool {
        match self {
            Self::Leaf(_) => false,
            Self::Branch(children) => children.values().any(ObjectRef::is_keyed),
        }
    }

    /// Return the canonically sorted, duplicate-free bare [`Cid`] visible
    /// links required by this node.
    #[must_use]
    pub fn required_links(&self) -> Vec<Cid> {
        match self {
            Self::Leaf(_) => Vec::new(),
            Self::Branch(children) => canonical_links_from_refs(children.values()),
        }
    }
}

/// Minimal canonical draft generic immutable commit record chaining an
/// optional historical parent commit mention to the current edition root
/// (ADRs 0002, 0003, 0004, 0009, and 0010).
///
/// Canonical wire layout (`draft-commit-v1`):
/// ```text
/// commit_payload := entity_type (u8 = 0x86)
///                || schema_version (u8 = 0x81)
///                || parent_flag (u8: 0x00 = absent, 0x01 = present)
///                || [parent_cid (cid_bytes)]   // iff parent_flag == 0x01
///                || root_ref (object_ref)
/// ```
///
/// **ADR 0003 visible-links invariant:** `parent` is an optional historical
/// bare-[`Cid`] mention kept strictly inside the entity payload and **never**
/// placed in visible [`collective_object::ObjectEnvelope::links`]. Only
/// `root.cid()` appears in visible `links`, so retiring older commits or
/// editions never breaks completeness of the current commit and never leaks
/// historical decryption keys across forward-revocation boundaries (ADR 0010).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Commit {
    parent: Option<Cid>,
    root: ObjectRef,
}

impl Commit {
    /// Construct a [`Commit`] with an optional historical `parent` commit CID
    /// mention and required current edition `root` reference.
    #[must_use]
    pub const fn new(parent: Option<Cid>, root: ObjectRef) -> Self {
        Self { parent, root }
    }

    /// Construct an initial [`Commit`] (`parent = None`) pointing to `root`.
    #[must_use]
    pub const fn initial(root: ObjectRef) -> Self {
        Self { parent: None, root }
    }

    /// Construct a successor [`Commit`] mentioning `parent` (strictly outside
    /// visible `links`) and linking to `root`.
    #[must_use]
    pub const fn child(parent: Cid, root: ObjectRef) -> Self {
        Self {
            parent: Some(parent),
            root,
        }
    }

    /// Borrow the optional historical parent commit bare [`Cid`] mention.
    #[must_use]
    pub const fn parent(&self) -> Option<&Cid> {
        self.parent.as_ref()
    }

    /// Borrow the required current edition root [`ObjectRef`].
    #[must_use]
    pub const fn root(&self) -> &ObjectRef {
        &self.root
    }

    /// Consume this commit and return `(parent, root)`.
    #[must_use]
    pub fn into_parts(self) -> (Option<Cid>, ObjectRef) {
        (self.parent, self.root)
    }

    /// Return the single required visible [`Cid`] link (`[root.cid()]`).
    ///
    /// Per ADR 0003, `parent` is intentionally excluded from visible links.
    #[must_use]
    pub fn required_links(&self) -> [Cid; 1] {
        [self.root.cid().clone()]
    }
}

fn check_decompressed_bound(bytes: &[u8], bounds: &ObjectBounds) -> Result<(), ObjectError> {
    if bytes.len() > bounds.max_decompressed_bytes {
        return Err(ObjectError::BoundsExceeded {
            kind: BoundKind::DecompressedBytes,
            actual: bytes.len(),
            limit: bounds.max_decompressed_bytes,
        });
    }
    Ok(())
}

fn decode_entity_header<'a>(
    bytes: &'a [u8],
    expected_type: u8,
    expected_version: u8,
    policy: FormatPolicy,
    unexpected_type_detail: &'static str,
    unsupported_version_detail: &'static str,
    draft_disallowed_detail: &'static str,
) -> Result<&'a [u8], ObjectError> {
    if bytes.len() < 2 {
        return Err(ObjectError::MalformedEncoding {
            detail: "entity payload shorter than entity type and schema version header",
        });
    }
    if bytes[0] != expected_type {
        return Err(ObjectError::MalformedEncoding {
            detail: unexpected_type_detail,
        });
    }
    if bytes[1] != expected_version {
        return Err(ObjectError::MalformedEncoding {
            detail: unsupported_version_detail,
        });
    }
    if !policy.allows_draft() {
        return Err(ObjectError::MalformedEncoding {
            detail: draft_disallowed_detail,
        });
    }
    Ok(&bytes[2..])
}

fn encode_bytes_field(data: &[u8], out: &mut Vec<u8>) {
    encode_uvarint(data.len() as u64, out);
    out.extend_from_slice(data);
}

fn decode_bytes_field<'a>(
    input: &'a [u8],
    truncated_detail: &'static str,
) -> Result<(&'a [u8], &'a [u8]), ObjectError> {
    let (len_u64, rest) = decode_uvarint(input)?;
    if len_u64 > rest.len() as u64 {
        return Err(ObjectError::MalformedEncoding {
            detail: truncated_detail,
        });
    }
    let len = len_u64 as usize;
    Ok((&rest[..len], &rest[len..]))
}

/// Encode a [`DagNode`] into its canonical `draft-dag-node-v1` entity payload
/// bytes.
#[must_use]
pub fn encode_dag_node(node: &DagNode) -> Vec<u8> {
    match node {
        DagNode::Leaf(data) => {
            let mut out =
                Vec::with_capacity(3 + uvarint_encoded_len(data.len() as u64) + data.len());
            out.push(DRAFT_DAG_NODE_ENTITY_TYPE);
            out.push(DRAFT_DAG_NODE_SCHEMA_VERSION_V1);
            out.push(DAG_NODE_TAG_LEAF);
            encode_bytes_field(data, &mut out);
            out
        }
        DagNode::Branch(children) => {
            let mut out = Vec::new();
            out.push(DRAFT_DAG_NODE_ENTITY_TYPE);
            out.push(DRAFT_DAG_NODE_SCHEMA_VERSION_V1);
            out.push(DAG_NODE_TAG_BRANCH);
            encode_uvarint(children.len() as u64, &mut out);
            for (key, child_ref) in children {
                encode_bytes_field(key, &mut out);
                encode_object_ref_into(child_ref, &mut out);
            }
            out
        }
    }
}

/// Decode and validate a [`DagNode`] from its canonical `draft-dag-node-v1`
/// entity payload bytes, enforcing `bounds`, `policy`, strict canonical
/// ascending child-key order, and zero trailing bytes.
///
/// # Errors
///
/// Returns [`ObjectError::BoundsExceeded`] or [`ObjectError::MalformedEncoding`]
/// on any bound, policy, canonicality, or framing violation.
pub fn decode_dag_node(
    bytes: &[u8],
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<DagNode, ObjectError> {
    check_decompressed_bound(bytes, bounds)?;
    let rest = decode_entity_header(
        bytes,
        DRAFT_DAG_NODE_ENTITY_TYPE,
        DRAFT_DAG_NODE_SCHEMA_VERSION_V1,
        policy,
        "unexpected DagNode entity type identifier",
        "unsupported DagNode schema version identifier",
        "draft DagNode entity rejected under durable format policy",
    )?;

    let (&tag, body) = rest.split_first().ok_or(ObjectError::MalformedEncoding {
        detail: "DagNode payload missing variant tag",
    })?;

    match tag {
        DAG_NODE_TAG_LEAF => {
            let (data, remaining) =
                decode_bytes_field(body, "DagNode leaf length extends past end of input")?;
            if !remaining.is_empty() {
                return Err(ObjectError::MalformedEncoding {
                    detail: "trailing bytes after DagNode leaf payload",
                });
            }
            Ok(DagNode::Leaf(data.to_vec()))
        }
        DAG_NODE_TAG_BRANCH => {
            let (child_count_u64, mut remaining) = decode_uvarint(body)?;
            if child_count_u64 > (remaining.len() / MIN_DAG_BRANCH_ENTRY_BYTES) as u64 {
                return Err(ObjectError::MalformedEncoding {
                    detail: "declared DagNode branch child count extends past end of input",
                });
            }
            let child_count = child_count_u64 as usize;
            let mut children = BTreeMap::new();
            let mut prev_key: Option<&[u8]> = None;

            for _ in 0..child_count {
                let (key, after_key) = decode_bytes_field(
                    remaining,
                    "DagNode branch key length extends past end of input",
                )?;
                if let Some(prev) = prev_key
                    && key <= prev
                {
                    return Err(ObjectError::MalformedEncoding {
                        detail: "DagNode branch keys must be strictly ascending and unique",
                    });
                }
                prev_key = Some(key);
                let (child_ref, after_ref) = decode_object_ref_prefix(after_key)?;
                children.insert(key.to_vec(), child_ref);
                remaining = after_ref;
            }

            if !remaining.is_empty() {
                return Err(ObjectError::MalformedEncoding {
                    detail: "trailing bytes after DagNode branch payload",
                });
            }

            let link_count = canonical_links_from_refs(children.values()).len();
            if link_count > bounds.max_links {
                return Err(ObjectError::BoundsExceeded {
                    kind: BoundKind::LinkCount,
                    actual: link_count,
                    limit: bounds.max_links,
                });
            }

            Ok(DagNode::Branch(children))
        }
        _ => Err(ObjectError::MalformedEncoding {
            detail: "unknown DagNode variant tag byte",
        }),
    }
}

/// Encode a [`DagNode`] into a complete content-addressed [`EncodedObject`]
/// whose visible `links` equal [`DagNode::required_links`].
///
/// Rejects unencrypted (`WriteEncryption::None`) branches carrying
/// [`ObjectRef::Keyed`] children so symmetric decryption keys cannot leak into
/// plaintext (ADR 0010).
///
/// # Errors
///
/// Returns [`ObjectError`] on policy, key-exposure, compression, or bounds
/// violations.
pub fn encode_dag_node_object(
    node: &DagNode,
    compression: CompressionCodec,
    encryption: WriteEncryption<'_>,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<EncodedObject, ObjectError> {
    if !policy.allows_draft() {
        return Err(ObjectError::MalformedEncoding {
            detail: "draft DagNode entity rejected under durable format policy",
        });
    }
    if matches!(encryption, WriteEncryption::None) && node.has_keyed_children() {
        return Err(ObjectError::MalformedEncoding {
            detail: "unencrypted DagNode cannot carry keyed child ObjectRef capabilities",
        });
    }
    let links = node.required_links();
    let payload = encode_dag_node(node);
    encode_object(&links, &payload, compression, encryption, bounds, policy)
}

/// Execute Step 6 decoding on a verified [`DecodedObject`] for a [`DagNode`]:
/// parses the canonical payload, rejects unencrypted branches carrying
/// [`ObjectRef::Keyed`] child capabilities (ADR 0010), and cross-checks
/// visible `links` against [`DagNode::required_links`].
///
/// # Errors
///
/// Returns [`ObjectError::MalformedEncoding`], [`ObjectError::BoundsExceeded`],
/// or [`ObjectError::LinkMismatch`].
pub fn decode_dag_node_object(
    decoded: &DecodedObject,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<DagNode, ObjectError> {
    let node = decode_dag_node(decoded.entity_bytes(), bounds, policy)?;
    if decoded.codec_header().encryption().is_none() && node.has_keyed_children() {
        return Err(ObjectError::MalformedEncoding {
            detail: "unencrypted DagNode cannot carry keyed child ObjectRef capabilities",
        });
    }
    match &node {
        DagNode::Leaf(_) => decoded.verify_required_links(std::iter::empty::<&Cid>())?,
        DagNode::Branch(children) => decoded.verify_required_refs(children.values())?,
    }
    Ok(node)
}

/// Encode a [`Commit`] into its canonical `draft-commit-v1` entity payload
/// bytes.
#[must_use]
pub fn encode_commit(commit: &Commit) -> Vec<u8> {
    let parent_cap = commit
        .parent
        .as_ref()
        .map_or(0, |cid| cid.as_canonical_bytes().len());
    let mut out = Vec::with_capacity(3 + parent_cap + 64);
    out.push(DRAFT_COMMIT_ENTITY_TYPE);
    out.push(DRAFT_COMMIT_SCHEMA_VERSION_V1);
    match &commit.parent {
        None => out.push(COMMIT_PARENT_ABSENT),
        Some(parent_cid) => {
            out.push(COMMIT_PARENT_PRESENT);
            out.extend_from_slice(parent_cid.as_canonical_bytes());
        }
    }
    encode_object_ref_into(&commit.root, &mut out);
    out
}

/// Decode and validate a [`Commit`] from its canonical `draft-commit-v1`
/// entity payload bytes, enforcing `bounds`, `policy`, canonical parent
/// presence flag, and zero trailing bytes.
///
/// # Errors
///
/// Returns [`ObjectError::BoundsExceeded`] or [`ObjectError::MalformedEncoding`]
/// on any bound, policy, or framing violation.
pub fn decode_commit(
    bytes: &[u8],
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<Commit, ObjectError> {
    check_decompressed_bound(bytes, bounds)?;
    let rest = decode_entity_header(
        bytes,
        DRAFT_COMMIT_ENTITY_TYPE,
        DRAFT_COMMIT_SCHEMA_VERSION_V1,
        policy,
        "unexpected Commit entity type identifier",
        "unsupported Commit schema version identifier",
        "draft Commit entity rejected under durable format policy",
    )?;

    let (&parent_flag, after_flag) = rest.split_first().ok_or(ObjectError::MalformedEncoding {
        detail: "Commit payload missing parent presence flag",
    })?;

    let (parent, after_parent) = match parent_flag {
        COMMIT_PARENT_ABSENT => (None, after_flag),
        COMMIT_PARENT_PRESENT => {
            let (parent_cid, tail) = Cid::decode_prefix(after_flag)?;
            (Some(parent_cid), tail)
        }
        _ => {
            return Err(ObjectError::MalformedEncoding {
                detail: "invalid Commit parent presence flag",
            });
        }
    };

    let (root, remaining) = decode_object_ref_prefix(after_parent)?;
    if !remaining.is_empty() {
        return Err(ObjectError::MalformedEncoding {
            detail: "trailing bytes after Commit payload",
        });
    }

    Ok(Commit::new(parent, root))
}

/// Encode a [`Commit`] into a complete content-addressed [`EncodedObject`]
/// whose visible `links` equal `[commit.root().cid()]` — strictly excluding
/// `commit.parent()` per ADR 0003.
///
/// Rejects unencrypted (`WriteEncryption::None`) commits whose `root` is
/// [`ObjectRef::Keyed`] so the edition root's decryption key cannot leak into
/// plaintext (ADR 0010).
///
/// # Errors
///
/// Returns [`ObjectError`] on policy, key-exposure, compression, or bounds
/// violations.
pub fn encode_commit_object(
    commit: &Commit,
    compression: CompressionCodec,
    encryption: WriteEncryption<'_>,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<EncodedObject, ObjectError> {
    if !policy.allows_draft() {
        return Err(ObjectError::MalformedEncoding {
            detail: "draft Commit entity rejected under durable format policy",
        });
    }
    if matches!(encryption, WriteEncryption::None) && commit.root.is_keyed() {
        return Err(ObjectError::MalformedEncoding {
            detail: "unencrypted Commit cannot carry a keyed root ObjectRef",
        });
    }
    let links = commit.required_links();
    let payload = encode_commit(commit);
    encode_object(&links, &payload, compression, encryption, bounds, policy)
}

/// Execute Step 6 decoding on a verified [`DecodedObject`] for a [`Commit`]:
/// parses the canonical payload, rejects unencrypted commits carrying a keyed
/// root [`ObjectRef::Keyed`] capability (ADR 0010), and verifies that visible
/// `links` equal `[commit.root().cid()]` (rejecting any writer that leaked
/// `parent` into visible `links` with [`ObjectError::LinkMismatch`]).
///
/// # Errors
///
/// Returns [`ObjectError::MalformedEncoding`], [`ObjectError::BoundsExceeded`],
/// or [`ObjectError::LinkMismatch`].
pub fn decode_commit_object(
    decoded: &DecodedObject,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<Commit, ObjectError> {
    let commit = decode_commit(decoded.entity_bytes(), bounds, policy)?;
    if decoded.codec_header().encryption().is_none() && commit.root.is_keyed() {
        return Err(ObjectError::MalformedEncoding {
            detail: "unencrypted Commit cannot carry a keyed root ObjectRef",
        });
    }
    decoded.verify_required_refs(std::iter::once(&commit.root))?;
    Ok(commit)
}
