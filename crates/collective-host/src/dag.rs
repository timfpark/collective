//! Schema-agnostic draft Merkle DAG node container ([`DagNode`]) with explicit
//! canonical binary wire codecs (ADRs 0002, 0003, 0004, 0009, 0010, and 0016).
//!
//! [`DagNode`] lives strictly in the unstable draft identifier namespace
//! (`0x80..=0xFE`), is rejected under [`FormatPolicy::DurableOnly`], uses an
//! explicit definite-length canonical byte layout (zero derived serialization
//! traits), and embeds zero application domain semantics (no files,
//! directories, books, or pages).
//! The original layout remains the default. [`CoreFormat::NamespacedV1`]
//! writes [`DAG_NODE_V1`] and reads either layout, independently at each hop.
//!
//! Per ADR 0003 and ADR 0010:
//! - [`DagNode::Branch`] derives visible object `links` solely from its
//!   required child [`ObjectRef`] bare CIDs via [`canonical_links_from_refs`].
//! - Encoding an unencrypted (`WriteEncryption::None`) [`DagNode`] carrying
//!   [`ObjectRef::Keyed`] capabilities is rejected to prevent accidental
//!   plaintext key exposure.
//!
//! Immutable commit history (`Commit`, `HistoryIndex`) lives in
//! [`collective_object::commit`] and [`crate::commit`] per ADR 0013.

use std::collections::BTreeMap;
use std::fmt;

use collective_object::{
    BoundKind, CORE_NAMESPACE_UUID, Cid, CidVersion, CodecStage, CompressionCodec, CoreFormat,
    DecodedObject, EncodedObject, FormatPolicy, MIN_CID_WIRE_LEN, ObjectBounds, ObjectError,
    ObjectRef, Schema, SerializationCodec, UnsupportedCodecReason, WriteEncryption,
    canonical_links_from_refs, decode_object_ref_prefix, decode_uvarint, encode_object_ref_into,
    encode_object_with_serialization, encode_uvarint, uvarint_encoded_len,
};

/// Identity of the opt-in `draft-namespaced-dag-node-v0` entity.
pub const DAG_NODE_V1: Schema<'static> = Schema {
    namespace_uuid: CORE_NAMESPACE_UUID,
    entity_type: "dag-node",
    schema_version: 1,
};

/// Unstable draft entity-type identifier for [`DagNode`] payloads
/// (`0x80..=0xFE` draft namespace; distinct from `AccessEnvelope = 0x81`,
/// Stage 1 fixture entities `0x82..=0x84`, and ADR 0013 commit/history types
/// `0x87..=0x88`).
pub const DRAFT_DAG_NODE_ENTITY_TYPE: u8 = 0x85;

/// Unstable draft schema version v1 for [`DagNode`] payloads.
pub const DRAFT_DAG_NODE_SCHEMA_VERSION_V1: u8 = 0x81;

/// Canonical variant tag for [`DagNode::Leaf`].
pub const DAG_NODE_TAG_LEAF: u8 = 0x00;

/// Canonical variant tag for [`DagNode::Branch`].
pub const DAG_NODE_TAG_BRANCH: u8 = 0x01;

/// Minimum wire byte length of one [`DagNode::Branch`] child entry:
/// 1-byte `key_len` `uvarint` + 0-byte key + 1-byte `ObjectRef` tag +
/// [`MIN_CID_WIRE_LEN`].
const MIN_DAG_BRANCH_ENTRY_BYTES: usize = 1 + 1 + MIN_CID_WIRE_LEN;

/// Schema-agnostic canonical draft Merkle DAG tree node carrying either opaque
/// leaf bytes or canonically ordered opaque byte keys mapped to required child
/// [`ObjectRef`] capabilities (ADRs 0002, 0003, 0009, and 0010).
///
/// The original `draft-dag-node-v1` layout is below. In the namespaced
/// draft, the [`DAG_NODE_V1`] prefix replaces the first two bytes only.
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

    fn check_key_visibility(&self, format: CoreFormat, encrypted: bool) -> Result<(), ObjectError> {
        if !encrypted && self.has_keyed_children() {
            return Err(match format {
                CoreFormat::Legacy => ObjectError::MalformedEncoding {
                    detail: "unencrypted DagNode cannot carry keyed child ObjectRef capabilities",
                },
                CoreFormat::NamespacedV1 => ObjectError::KeyInPlaintext,
            });
        }
        Ok(())
    }

    pub(crate) fn checked_payload(
        &self,
        format: CoreFormat,
        encrypted: bool,
        policy: FormatPolicy,
    ) -> Result<Vec<u8>, ObjectError> {
        if !policy.allows_draft() {
            return Err(match format {
                CoreFormat::Legacy => ObjectError::MalformedEncoding {
                    detail: "draft DagNode entity rejected under durable format policy",
                },
                CoreFormat::NamespacedV1 => ObjectError::UnsupportedCidVersion {
                    version: CidVersion::DRAFT_V1,
                },
            });
        }
        self.check_key_visibility(format, encrypted)?;
        Ok(encode_payload(self, format))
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
    encode_payload(node, CoreFormat::Legacy)
}

fn encode_payload(node: &DagNode, format: CoreFormat) -> Vec<u8> {
    let mut out = Vec::new();
    match format {
        CoreFormat::Legacy => {
            out.extend_from_slice(&[DRAFT_DAG_NODE_ENTITY_TYPE, DRAFT_DAG_NODE_SCHEMA_VERSION_V1]);
        }
        CoreFormat::NamespacedV1 => DAG_NODE_V1
            .encode_prefix(&mut out)
            .expect("valid dag-node schema"),
    }
    match node {
        DagNode::Leaf(data) => {
            out.reserve(1 + uvarint_encoded_len(data.len() as u64) + data.len());
            out.push(DAG_NODE_TAG_LEAF);
            encode_bytes_field(data, &mut out);
        }
        DagNode::Branch(children) => {
            out.push(DAG_NODE_TAG_BRANCH);
            encode_uvarint(children.len() as u64, &mut out);
            for (key, child_ref) in children {
                encode_bytes_field(key, &mut out);
                encode_object_ref_into(child_ref, &mut out);
            }
        }
    }
    out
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
    decode_fields(rest, bounds)
}

fn decode_fields(rest: &[u8], bounds: &ObjectBounds) -> Result<DagNode, ObjectError> {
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

/// Encode a [`DagNode`] in the original layout with visible `links` equal
/// to [`DagNode::required_links`]. Use [`encode_dag_node_object_with_format`]
/// to select the namespaced layout.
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
    encode_dag_node_object_with_format(
        CoreFormat::Legacy,
        node,
        compression,
        encryption,
        bounds,
        policy,
    )
}

/// Write one node using the selected draft. The same choice determines the
/// entity prefix and the serialization authenticated by the object codec.
pub fn encode_dag_node_object_with_format(
    format: CoreFormat,
    node: &DagNode,
    compression: CompressionCodec,
    encryption: WriteEncryption<'_>,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<EncodedObject, ObjectError> {
    let payload =
        node.checked_payload(format, !matches!(encryption, WriteEncryption::None), policy)?;
    encode_object_with_serialization(
        &node.required_links(),
        &payload,
        format.serialization(),
        compression,
        encryption,
        bounds,
        policy,
    )
}

/// Execute Step 6 decoding on a verified [`DecodedObject`] in the original layout:
/// parses the canonical payload, rejects unencrypted branches carrying
/// [`ObjectRef::Keyed`] child capabilities (ADR 0010), and cross-checks
/// visible `links` against [`DagNode::required_links`].
///
/// # Errors
///
/// Rejects other serializations with [`ObjectError::UnsupportedCodec`].
/// Use [`decode_dag_node_object_with_format`] for a mixed tree.
pub fn decode_dag_node_object(
    decoded: &DecodedObject,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<DagNode, ObjectError> {
    decode_verified_node(None, decoded, bounds, policy)
}

/// Verify the reference against the received bytes and complete all six
/// checks. A namespaced reader can also open an original citation.
pub fn decode_dag_node_for_ref(
    format: CoreFormat,
    reference: &ObjectRef,
    raw_bytes: &[u8],
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<(DecodedObject, DagNode), ObjectError> {
    let decoded = format.decode_data_root(reference, raw_bytes, bounds, policy)?;
    let node =
        decode_dag_node_object_with_format(format, reference.cid(), &decoded, bounds, policy)?;
    Ok((decoded, node))
}

/// Step 6 for a traversal callback. Pass the CID verified at this hop, not
/// the edition root: an unsupported schema identifies this exact object.
pub fn decode_dag_node_object_with_format(
    format: CoreFormat,
    cid: &Cid,
    decoded: &DecodedObject,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<DagNode, ObjectError> {
    let namespaced_cid = (format == CoreFormat::NamespacedV1).then_some(cid);
    decode_verified_node(namespaced_cid, decoded, bounds, policy)
}

fn decode_verified_node(
    namespaced_cid: Option<&Cid>,
    decoded: &DecodedObject,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<DagNode, ObjectError> {
    let header = decoded.codec_header();
    let bytes = decoded.entity_bytes();
    let (format, node) = match (header.serialization(), namespaced_cid) {
        (SerializationCodec::DRAFT_CANONICAL_V1, _) => {
            (CoreFormat::Legacy, decode_dag_node(bytes, bounds, policy)?)
        }
        (SerializationCodec::DRAFT_NAMESPACED_V1, Some(cid)) => {
            header.validate(policy)?;
            check_decompressed_bound(bytes, bounds)?;
            let fields = DAG_NODE_V1.fields(cid, bytes)?;
            (CoreFormat::NamespacedV1, decode_fields(fields, bounds)?)
        }
        (other, _) => {
            return Err(ObjectError::UnsupportedCodec {
                stage: CodecStage::Serialization,
                id: other.as_u8(),
                reason: UnsupportedCodecReason::Unknown,
            });
        }
    };
    node.check_key_visibility(format, header.is_encrypted())?;
    match &node {
        DagNode::Leaf(_) => decoded.verify_required_links(std::iter::empty::<&Cid>())?,
        DagNode::Branch(children) => decoded.verify_required_refs(children.values())?,
    }
    Ok(node)
}
