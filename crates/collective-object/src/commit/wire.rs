//! Explicit canonical binary wire codecs, signing transcript encoder, and
//! six-step helpers for `draft-commit-v0`, `draft-namespaced-commit-v0`
//! and `draft-namespaced-history-index-v0` (ADRs 0009, 0013 and 0016).
//!
//! The original decoders stay pinned to serialization `0x81`. Use
//! [`HistoryFormat::NamespacedV1`] to also read `0x82`.

use alloc::string::String;
use alloc::vec::Vec;

use zeroize::Zeroize;

use crate::access::{ObjectKey, ObjectRef};
use crate::cid::{Cid, CidVersion, MIN_CID_WIRE_LEN};
use crate::codec::{CompressionCodec, SerializationCodec};
use crate::commit::{
    COMMIT_V1, Commit, CommitAuthor, CommitBounds, CommitParentRef, HISTORY_INDEX_V1,
    HistoryFormat, HistoryIndex, verify_commit_codec, verify_commit_links,
    verify_history_index_codec, verify_history_index_links,
};
use crate::error::{BoundKind, ObjectBounds, ObjectError};
use crate::id::FormatPolicy;
use crate::pipeline::{
    DecodedObject, EncodedObject, WriteEncryption, decode_object_with_serializations,
    decompress_stage, encode_object_with_serialization, verify_and_decode_envelope,
};
use crate::wire::{
    OBJECT_REF_TAG_PUBLIC, decode_object_ref_prefix, decode_payload_codec_header, decode_uvarint,
    encode_object_ref_into, encode_uvarint, uvarint_encoded_len,
};

/// Unstable draft entity-type identifier for ADR 0013 [`Commit`] payloads
/// (`0x80..=0xFE` draft namespace; distinct from `AccessEnvelope = 0x81`,
/// Stage 1 library fixtures `0x82..=0x84`, `DagNode = 0x85`, and legacy
/// `collective-host` temporary commit `0x86`).
pub const DRAFT_COMMIT_ENTITY_TYPE: u8 = 0x87;

/// Unstable draft schema-version identifier for ADR 0013 [`Commit`] payloads.
pub const DRAFT_COMMIT_SCHEMA_VERSION_V1: u8 = 0x81;

/// Unstable draft entity-type identifier for ADR 0013 [`HistoryIndex`] payloads
/// (`0x80..=0xFE` draft namespace).
pub const DRAFT_HISTORY_INDEX_ENTITY_TYPE: u8 = 0x88;

/// Unstable draft schema-version identifier for ADR 0013 [`HistoryIndex`]
/// payloads.
pub const DRAFT_HISTORY_INDEX_SCHEMA_VERSION_V1: u8 = 0x81;

/// Canonical wire tag for [`CommitParentRef::Bare`] (zero key bytes follow).
pub const COMMIT_PARENT_REF_TAG_BARE: u8 = 0x00;

/// Canonical wire tag for [`CommitParentRef::Keyed`]
/// (`cid || uvarint(key_len) || key_bytes`).
pub const COMMIT_PARENT_REF_TAG_KEYED: u8 = 0x01;

/// Canonical presence flag indicating `Commit.committed_at == None`.
pub const COMMITTED_AT_ABSENT: u8 = 0x00;

/// Canonical presence flag indicating `Commit.committed_at == Some(u64_be)`.
pub const COMMITTED_AT_PRESENT: u8 = 0x01;

/// Canonical tag indicating `Commit.author == None`.
pub const COMMIT_AUTHOR_TAG_NONE: u8 = 0x00;

/// Canonical tag indicating `CommitAuthor::AdvisoryLabel`.
pub const COMMIT_AUTHOR_TAG_ADVISORY_LABEL: u8 = 0x01;

/// Canonical tag indicating `CommitAuthor::Signed`.
pub const COMMIT_AUTHOR_TAG_SIGNED: u8 = 0x02;

/// Canonical presence flag indicating `HistoryIndex.prev_index == None`.
pub const HISTORY_INDEX_PREV_ABSENT: u8 = 0x00;

/// Canonical presence flag indicating `HistoryIndex.prev_index == Some(Cid)`.
pub const HISTORY_INDEX_PREV_PRESENT: u8 = 0x01;

/// Minimum wire byte length of one encoded [`CommitParentRef`]
/// (1-byte tag + [`MIN_CID_WIRE_LEN`]).
pub const MIN_COMMIT_PARENT_REF_LEN: usize = 1 + MIN_CID_WIRE_LEN;

/// Domain-separation prefix (ASCII + trailing NUL) for the canonical
/// [`CommitAuthor::Signed`] transcript (`spec/formats/draft-commit-v0.md`).
pub const COMMIT_AUTHOR_SIGNING_DOMAIN: &[u8] = b"collective-draft-commit-author-v1\x00";

/// Domain for `draft-namespaced-commit-v0`, distinct from the legacy transcript.
pub const NAMESPACED_COMMIT_AUTHOR_SIGNING_DOMAIN: &[u8] =
    b"collective-draft-namespaced-commit-author-v1\x00";

/// Appends the canonical `draft-commit-v0` binary encoding of a
/// [`CommitParentRef`] to `out`:
/// - `Bare { cid }`: `[0x00] || cid_bytes`
/// - `Keyed { cid, key }`: `[0x01] || cid_bytes || uvarint(key.len()) || key_bytes`
pub fn encode_commit_parent_ref_into(reference: &CommitParentRef, out: &mut Vec<u8>) {
    match reference {
        CommitParentRef::Bare { cid } => {
            out.push(COMMIT_PARENT_REF_TAG_BARE);
            out.extend_from_slice(cid.as_canonical_bytes());
        }
        CommitParentRef::Keyed { cid, key } => {
            out.push(COMMIT_PARENT_REF_TAG_KEYED);
            out.extend_from_slice(cid.as_canonical_bytes());
            encode_uvarint(key.len() as u64, out);
            out.extend_from_slice(key.as_bytes());
        }
    }
}

/// Encodes a [`CommitParentRef`] to its canonical `draft-commit-v0` byte
/// sequence.
#[must_use]
pub fn encode_commit_parent_ref(reference: &CommitParentRef) -> Vec<u8> {
    let cap = match reference {
        CommitParentRef::Bare { cid } => 1 + cid.as_canonical_bytes().len(),
        CommitParentRef::Keyed { cid, key } => {
            1 + cid.as_canonical_bytes().len() + uvarint_encoded_len(key.len() as u64) + key.len()
        }
    };
    let mut out = Vec::with_capacity(cap);
    encode_commit_parent_ref_into(reference, &mut out);
    out
}

/// Decodes one canonical [`CommitParentRef`] prefix from `bytes`, returning
/// `(reference, remaining)`.
///
/// # Errors
///
/// - [`ObjectError::MalformedEncoding`] on empty input, unknown tag, truncated
///   CID or key, non-canonical key length, or zero-length key.
/// - [`ObjectError::BoundsExceeded`] with [`BoundKind::KeyBytes`] if the
///   declared key length exceeds [`ObjectKey::MAX_LEN`].
pub fn decode_commit_parent_ref_prefix(
    bytes: &[u8],
) -> Result<(CommitParentRef, &[u8]), ObjectError> {
    let (&tag, rest) = bytes.split_first().ok_or(ObjectError::MalformedEncoding {
        detail: "CommitParentRef encoding is empty",
    })?;
    match tag {
        COMMIT_PARENT_REF_TAG_BARE => {
            let (cid, remaining) = Cid::decode_prefix(rest)?;
            Ok((CommitParentRef::bare(cid), remaining))
        }
        COMMIT_PARENT_REF_TAG_KEYED => {
            let (cid, rest) = Cid::decode_prefix(rest)?;
            let (key_len_u64, rest) = decode_uvarint(rest)?;
            if key_len_u64 == 0 {
                return Err(ObjectError::MalformedEncoding {
                    detail: "object key must not be empty",
                });
            }
            if key_len_u64 > ObjectKey::MAX_LEN as u64 {
                return Err(ObjectError::BoundsExceeded {
                    kind: BoundKind::KeyBytes,
                    actual: usize::try_from(key_len_u64).unwrap_or(usize::MAX),
                    limit: ObjectKey::MAX_LEN,
                });
            }
            let key_len = key_len_u64 as usize;
            if rest.len() < key_len {
                return Err(ObjectError::MalformedEncoding {
                    detail: "CommitParentRef key bytes truncated before declared length",
                });
            }
            let key = ObjectKey::from_slice(&rest[..key_len])?;
            Ok((CommitParentRef::keyed(cid, key), &rest[key_len..]))
        }
        _ => Err(ObjectError::MalformedEncoding {
            detail: "unknown CommitParentRef tag byte",
        }),
    }
}

/// Decodes a standalone canonical [`CommitParentRef`], rejecting trailing bytes.
///
/// # Errors
///
/// Returns [`ObjectError::MalformedEncoding`] or
/// [`ObjectError::BoundsExceeded`].
pub fn decode_commit_parent_ref(bytes: &[u8]) -> Result<CommitParentRef, ObjectError> {
    let (reference, remaining) = decode_commit_parent_ref_prefix(bytes)?;
    if !remaining.is_empty() {
        return Err(ObjectError::MalformedEncoding {
            detail: "trailing bytes after CommitParentRef encoding",
        });
    }
    Ok(reference)
}

fn append_commit_fields_before_author(commit: &Commit, out: &mut Vec<u8>) {
    match commit.format() {
        HistoryFormat::Legacy => {
            out.push(DRAFT_COMMIT_ENTITY_TYPE);
            out.push(DRAFT_COMMIT_SCHEMA_VERSION_V1);
        }
        HistoryFormat::NamespacedV1 => COMMIT_V1.encode_prefix(out).expect("valid commit schema"),
    }
    encode_object_ref_into(commit.data_root(), out);

    encode_uvarint(commit.parents().len() as u64, out);
    for parent in commit.parents() {
        encode_commit_parent_ref_into(parent, out);
    }

    match commit.committed_at() {
        None => out.push(COMMITTED_AT_ABSENT),
        Some(ts) => {
            out.push(COMMITTED_AT_PRESENT);
            out.extend_from_slice(&ts.to_be_bytes());
        }
    }

    let message = commit.message().as_bytes();
    encode_uvarint(message.len() as u64, out);
    out.extend_from_slice(message);
}

/// Builds the canonical domain-separated [`CommitAuthor::Signed`] transcript
/// covering the commit's exact schema prefix, data root, ordered parents,
/// committed time, message and length-prefixed public key.
///
/// # Errors
///
/// Returns [`ObjectError::MalformedEncoding`] if `public_key` is empty.
pub fn commit_author_signing_transcript(
    commit: &Commit,
    public_key: &[u8],
) -> Result<Vec<u8>, ObjectError> {
    if public_key.is_empty() {
        return Err(ObjectError::MalformedEncoding {
            detail: "commit author public key must not be empty",
        });
    }
    let domain = match commit.format() {
        HistoryFormat::Legacy => COMMIT_AUTHOR_SIGNING_DOMAIN,
        HistoryFormat::NamespacedV1 => NAMESPACED_COMMIT_AUTHOR_SIGNING_DOMAIN,
    };
    let mut out = Vec::with_capacity(domain.len() + 64 + commit.message().len() + public_key.len());
    out.extend_from_slice(domain);
    append_commit_fields_before_author(commit, &mut out);
    encode_uvarint(public_key.len() as u64, &mut out);
    out.extend_from_slice(public_key);
    Ok(out)
}

/// Encode the canonical entity for [`Commit::format`]. Use
/// [`encode_commit_object`] to enforce the outer encryption and link rules.
#[must_use]
pub fn encode_commit(commit: &Commit) -> Vec<u8> {
    let mut out = Vec::new();
    append_commit_fields_before_author(commit, &mut out);

    match commit.author() {
        None => out.push(COMMIT_AUTHOR_TAG_NONE),
        Some(CommitAuthor::AdvisoryLabel(label)) => {
            out.push(COMMIT_AUTHOR_TAG_ADVISORY_LABEL);
            let label_bytes = label.as_bytes();
            encode_uvarint(label_bytes.len() as u64, &mut out);
            out.extend_from_slice(label_bytes);
        }
        Some(CommitAuthor::Signed {
            public_key,
            signature,
        }) => {
            out.push(COMMIT_AUTHOR_TAG_SIGNED);
            encode_uvarint(public_key.len() as u64, &mut out);
            out.extend_from_slice(public_key);
            encode_uvarint(signature.len() as u64, &mut out);
            out.extend_from_slice(signature);
        }
    }

    out
}

/// Decodes and validates a [`Commit`] from its canonical `draft-commit-v0`
/// serialized entity payload bytes, enforcing `object_bounds`, `commit_bounds`,
/// `policy`, distinct parent CIDs disjoint from `data_root.cid()` (preserving
/// writer order), valid UTF-8, and zero trailing bytes.
///
/// # Errors
///
/// - [`ObjectError::BoundsExceeded`] on decompressed payload, parent count,
///   message, key, or author field bound violations.
/// - [`ObjectError::MalformedEncoding`] on invalid bounds, draft rejection
///   under [`FormatPolicy::DurableOnly`], wrong entity type or schema version,
///   non-canonical `uvarint`, duplicate parent CIDs, a parent CID aliasing
///   `data_root.cid()`, invalid UTF-8, bad flags or tags, truncation, or
///   trailing bytes.
pub fn decode_commit(
    bytes: &[u8],
    object_bounds: &ObjectBounds,
    commit_bounds: &CommitBounds,
    policy: FormatPolicy,
) -> Result<Commit, ObjectError> {
    commit_bounds.validate()?;
    if bytes.len() > object_bounds.max_decompressed_bytes {
        return Err(ObjectError::BoundsExceeded {
            kind: BoundKind::DecompressedBytes,
            actual: bytes.len(),
            limit: object_bounds.max_decompressed_bytes,
        });
    }
    if bytes.len() < 2 {
        return Err(ObjectError::MalformedEncoding {
            detail: "Commit payload shorter than entity type and schema version header",
        });
    }
    if bytes[0] != DRAFT_COMMIT_ENTITY_TYPE {
        return Err(ObjectError::MalformedEncoding {
            detail: "unexpected Commit entity type identifier",
        });
    }
    if bytes[1] != DRAFT_COMMIT_SCHEMA_VERSION_V1 {
        return Err(ObjectError::MalformedEncoding {
            detail: "unsupported Commit schema version identifier",
        });
    }
    if !policy.allows_draft() {
        return Err(ObjectError::MalformedEncoding {
            detail: "draft Commit entity rejected under durable format policy",
        });
    }

    decode_commit_fields(HistoryFormat::Legacy, &bytes[2..], commit_bounds)
}

fn decode_commit_fields(
    format: HistoryFormat,
    fields: &[u8],
    commit_bounds: &CommitBounds,
) -> Result<Commit, ObjectError> {
    let (data_root, rest) = decode_object_ref_prefix(fields)?;

    let (parent_count_u64, mut remaining) = decode_uvarint(rest)?;
    if parent_count_u64 > commit_bounds.max_commit_parents as u64 {
        return Err(ObjectError::BoundsExceeded {
            kind: BoundKind::CommitParents,
            actual: usize::try_from(parent_count_u64).unwrap_or(usize::MAX),
            limit: commit_bounds.max_commit_parents,
        });
    }
    let parent_count = parent_count_u64 as usize;
    let safe_parent_cap = parent_count.min(remaining.len() / MIN_COMMIT_PARENT_REF_LEN);
    let mut parents = Vec::with_capacity(safe_parent_cap);
    for _ in 0..parent_count {
        let (parent, after_parent) = decode_commit_parent_ref_prefix(remaining)?;
        parents.push(parent);
        remaining = after_parent;
    }

    let (&ts_flag, remaining) = remaining
        .split_first()
        .ok_or(ObjectError::MalformedEncoding {
            detail: "truncated Commit committed_at presence flag",
        })?;
    let (committed_at, remaining) = match ts_flag {
        COMMITTED_AT_ABSENT => (None, remaining),
        COMMITTED_AT_PRESENT => {
            if remaining.len() < 8 {
                return Err(ObjectError::MalformedEncoding {
                    detail: "truncated Commit committed_at timestamp",
                });
            }
            let ts_bytes: [u8; 8] = remaining[..8]
                .try_into()
                .expect("checked length >= 8 for u64_be");
            (Some(u64::from_be_bytes(ts_bytes)), &remaining[8..])
        }
        _ => {
            return Err(ObjectError::MalformedEncoding {
                detail: "invalid Commit committed_at presence flag",
            });
        }
    };

    let (message_len_u64, remaining) = decode_uvarint(remaining)?;
    if message_len_u64 > commit_bounds.max_commit_message_bytes as u64 {
        return Err(ObjectError::BoundsExceeded {
            kind: BoundKind::CommitMessageBytes,
            actual: usize::try_from(message_len_u64).unwrap_or(usize::MAX),
            limit: commit_bounds.max_commit_message_bytes,
        });
    }
    let message_len = message_len_u64 as usize;
    if remaining.len() < message_len {
        return Err(ObjectError::MalformedEncoding {
            detail: "Commit message length extends past end of input",
        });
    }
    let message_str = core::str::from_utf8(&remaining[..message_len]).map_err(|_| {
        ObjectError::MalformedEncoding {
            detail: "Commit message is not valid UTF-8",
        }
    })?;
    let message = String::from(message_str);
    let remaining = &remaining[message_len..];

    let (&author_tag, remaining) =
        remaining
            .split_first()
            .ok_or(ObjectError::MalformedEncoding {
                detail: "truncated Commit author tag",
            })?;
    let (author, remaining) = match author_tag {
        COMMIT_AUTHOR_TAG_NONE => (None, remaining),
        COMMIT_AUTHOR_TAG_ADVISORY_LABEL => {
            let (label_len_u64, after_len) = decode_uvarint(remaining)?;
            if label_len_u64 == 0 {
                return Err(ObjectError::MalformedEncoding {
                    detail: "commit author advisory label must not be empty",
                });
            }
            if label_len_u64 > commit_bounds.max_author_label_bytes as u64 {
                return Err(ObjectError::BoundsExceeded {
                    kind: BoundKind::CommitAuthorLabelBytes,
                    actual: usize::try_from(label_len_u64).unwrap_or(usize::MAX),
                    limit: commit_bounds.max_author_label_bytes,
                });
            }
            let label_len = label_len_u64 as usize;
            if after_len.len() < label_len {
                return Err(ObjectError::MalformedEncoding {
                    detail: "Commit author label length extends past end of input",
                });
            }
            let label_str = core::str::from_utf8(&after_len[..label_len]).map_err(|_| {
                ObjectError::MalformedEncoding {
                    detail: "Commit author advisory label is not valid UTF-8",
                }
            })?;
            (
                Some(CommitAuthor::AdvisoryLabel(String::from(label_str))),
                &after_len[label_len..],
            )
        }
        COMMIT_AUTHOR_TAG_SIGNED => {
            let (pk_len_u64, after_pk_len) = decode_uvarint(remaining)?;
            if pk_len_u64 == 0 {
                return Err(ObjectError::MalformedEncoding {
                    detail: "commit author public key must not be empty",
                });
            }
            if pk_len_u64 > commit_bounds.max_author_public_key_bytes as u64 {
                return Err(ObjectError::BoundsExceeded {
                    kind: BoundKind::CommitAuthorPublicKeyBytes,
                    actual: usize::try_from(pk_len_u64).unwrap_or(usize::MAX),
                    limit: commit_bounds.max_author_public_key_bytes,
                });
            }
            let pk_len = pk_len_u64 as usize;
            if after_pk_len.len() < pk_len {
                return Err(ObjectError::MalformedEncoding {
                    detail: "Commit author public key length extends past end of input",
                });
            }
            let public_key = after_pk_len[..pk_len].to_vec();
            let after_pk = &after_pk_len[pk_len..];

            let (sig_len_u64, after_sig_len) = decode_uvarint(after_pk)?;
            if sig_len_u64 == 0 {
                return Err(ObjectError::MalformedEncoding {
                    detail: "commit author signature must not be empty",
                });
            }
            if sig_len_u64 > commit_bounds.max_author_signature_bytes as u64 {
                return Err(ObjectError::BoundsExceeded {
                    kind: BoundKind::CommitAuthorSignatureBytes,
                    actual: usize::try_from(sig_len_u64).unwrap_or(usize::MAX),
                    limit: commit_bounds.max_author_signature_bytes,
                });
            }
            let sig_len = sig_len_u64 as usize;
            if after_sig_len.len() < sig_len {
                return Err(ObjectError::MalformedEncoding {
                    detail: "Commit author signature length extends past end of input",
                });
            }
            let signature = after_sig_len[..sig_len].to_vec();
            (
                Some(CommitAuthor::Signed {
                    public_key,
                    signature,
                }),
                &after_sig_len[sig_len..],
            )
        }
        _ => {
            return Err(ObjectError::MalformedEncoding {
                detail: "unknown Commit author tag byte",
            });
        }
    };

    if !remaining.is_empty() {
        return Err(ObjectError::MalformedEncoding {
            detail: "trailing bytes after Commit payload",
        });
    }

    Commit::new_with_format(
        format,
        data_root,
        parents,
        committed_at,
        message,
        author,
        commit_bounds,
    )
}

/// Encodes a [`Commit`] as a complete content-addressed [`EncodedObject`] whose
/// host-visible `links` equal strictly `[commit.data_root().cid()]` — never
/// `parents` (ADR 0003, ADR 0013).
///
/// Hard-rejects unencrypted (`WriteEncryption::None`) commits carrying
/// [`ObjectRef::Keyed`] `data_root` or any [`CommitParentRef::Keyed`] parent
/// with [`ObjectError::KeyInPlaintext`]. Encrypted commits should default to
/// `CompressionCodec::NONE` per ADR 0010 and ADR 0013.
///
/// # Errors
///
/// Returns [`ObjectError`] on policy, key-in-plaintext, bounds, or codec
/// failures.
pub fn encode_commit_object(
    commit: &Commit,
    compression: CompressionCodec,
    encryption: WriteEncryption<'_>,
    object_bounds: &ObjectBounds,
    commit_bounds: &CommitBounds,
    policy: FormatPolicy,
) -> Result<EncodedObject, ObjectError> {
    commit_bounds.validate()?;
    commit.validate(commit_bounds)?;
    if !policy.allows_draft() {
        return Err(ObjectError::UnsupportedCidVersion {
            version: CidVersion::DRAFT_V1,
        });
    }
    if matches!(encryption, WriteEncryption::None) && commit.has_keyed_refs() {
        return Err(ObjectError::KeyInPlaintext);
    }

    let links = commit.required_links();
    let mut entity_bytes = encode_commit(commit);
    let result = encode_object_with_serialization(
        &links,
        &entity_bytes,
        commit.format().serialization(),
        compression,
        encryption,
        object_bounds,
        policy,
    );
    if commit.has_keyed_refs() {
        entity_bytes.zeroize();
    }
    result
}

/// Executes all six ADR 0009 steps for the original commit layout:
///
/// - Steps 1–5 via the [object pipeline](crate::pipeline) (raw-byte CID verification, envelope
///   parse, codec validation, reference/codec agreement + AEAD decryption,
///   bounded decompression).
/// - Step 6: decode canonical [`Commit`], enforce hard key-in-plaintext
///   rejection ([`verify_commit_codec`]), and verify exact visible
///   `links == [data_root.cid()]` ([`verify_commit_links`]).
///
/// Call [`Commit::verify_author_signature`] afterward to verify an optional
/// [`CommitAuthor::Signed`] assertion via an explicit signature verifier.
///
/// # Errors
///
/// Returns [`ObjectError`] with exact ADR 0009 fault attribution.
pub fn decode_commit_object(
    expected_cid: &Cid,
    raw_bytes: &[u8],
    key: Option<&ObjectKey>,
    object_bounds: &ObjectBounds,
    commit_bounds: &CommitBounds,
    policy: FormatPolicy,
) -> Result<(DecodedObject, Commit), ObjectError> {
    HistoryFormat::Legacy.decode_commit_object(
        expected_cid,
        raw_bytes,
        key,
        object_bounds,
        commit_bounds,
        policy,
    )
}

/// Convenience wrapper around [`decode_commit_object`] taking a tagged
/// [`ObjectRef`], automatically enforcing ADR 0010 confidentiality-downgrade
/// rejection when `reference` is [`ObjectRef::Keyed`].
///
/// # Errors
///
/// Returns the same [`ObjectError`] variants as [`decode_commit_object`].
pub fn decode_commit_object_for_ref(
    reference: &ObjectRef,
    raw_bytes: &[u8],
    object_bounds: &ObjectBounds,
    commit_bounds: &CommitBounds,
    policy: FormatPolicy,
) -> Result<(DecodedObject, Commit), ObjectError> {
    decode_commit_object(
        reference.cid(),
        raw_bytes,
        reference.key(),
        object_bounds,
        commit_bounds,
        policy,
    )
}

/// Convenience wrapper around [`decode_commit_object`] taking a tagged
/// [`CommitParentRef`], automatically rejecting confidentiality downgrades
/// ([`ObjectError::ReferenceCodecMismatch`]) when a [`CommitParentRef::Keyed`]
/// points to an unencrypted parent commit object (ADR 0013 Rule 4).
///
/// # Errors
///
/// Returns the same [`ObjectError`] variants as [`decode_commit_object`].
pub fn decode_commit_object_for_parent_ref(
    parent_ref: &CommitParentRef,
    raw_bytes: &[u8],
    object_bounds: &ObjectBounds,
    commit_bounds: &CommitBounds,
    policy: FormatPolicy,
) -> Result<(DecodedObject, Commit), ObjectError> {
    decode_commit_object(
        parent_ref.cid(),
        raw_bytes,
        parent_ref.key(),
        object_bounds,
        commit_bounds,
        policy,
    )
}

/// Encode the canonical entity for [`HistoryIndex::format`]. Namespaced
/// pages carry a public reference tag for every required child.
#[must_use]
pub fn encode_history_index(index: &HistoryIndex) -> Vec<u8> {
    let mut out = Vec::new();
    match index.format() {
        HistoryFormat::Legacy => {
            out.push(DRAFT_HISTORY_INDEX_ENTITY_TYPE);
            out.push(DRAFT_HISTORY_INDEX_SCHEMA_VERSION_V1);
        }
        HistoryFormat::NamespacedV1 => HISTORY_INDEX_V1
            .encode_prefix(&mut out)
            .expect("valid history-index schema"),
    }

    let append_ref = |cid: &Cid, out: &mut Vec<u8>| {
        if index.format() == HistoryFormat::NamespacedV1 {
            out.push(OBJECT_REF_TAG_PUBLIC);
        }
        out.extend_from_slice(cid.as_canonical_bytes());
    };
    encode_uvarint(index.entries().len() as u64, &mut out);
    for cid in index.entries() {
        append_ref(cid, &mut out);
    }

    match index.prev_index() {
        None => out.push(HISTORY_INDEX_PREV_ABSENT),
        Some(prev_cid) => {
            out.push(HISTORY_INDEX_PREV_PRESENT);
            append_ref(prev_cid, &mut out);
        }
    }

    out
}

/// Decodes and validates a [`HistoryIndex`] from its canonical
/// `draft-commit-v0` serialized entity payload bytes, enforcing
/// `object_bounds`, `commit_bounds`, `policy`, distinct `entries`, `prev_index`
/// disjointness from `entries`, and zero trailing bytes.
///
/// # Errors
///
/// - [`ObjectError::BoundsExceeded`] on decompressed payload, entry count, or
///   visible link count bound violations.
/// - [`ObjectError::MalformedEncoding`] on invalid bounds, draft rejection
///   under [`FormatPolicy::DurableOnly`], wrong entity type or schema version,
///   empty entries, duplicate entries, `prev_index` appearing in `entries`,
///   non-canonical `uvarint`, bad flag, truncation, or trailing bytes.
pub fn decode_history_index(
    bytes: &[u8],
    object_bounds: &ObjectBounds,
    commit_bounds: &CommitBounds,
    policy: FormatPolicy,
) -> Result<HistoryIndex, ObjectError> {
    commit_bounds.validate()?;
    if bytes.len() > object_bounds.max_decompressed_bytes {
        return Err(ObjectError::BoundsExceeded {
            kind: BoundKind::DecompressedBytes,
            actual: bytes.len(),
            limit: object_bounds.max_decompressed_bytes,
        });
    }
    if bytes.len() < 2 {
        return Err(ObjectError::MalformedEncoding {
            detail: "HistoryIndex payload shorter than entity type and schema version header",
        });
    }
    if bytes[0] != DRAFT_HISTORY_INDEX_ENTITY_TYPE {
        return Err(ObjectError::MalformedEncoding {
            detail: "unexpected HistoryIndex entity type identifier",
        });
    }
    if bytes[1] != DRAFT_HISTORY_INDEX_SCHEMA_VERSION_V1 {
        return Err(ObjectError::MalformedEncoding {
            detail: "unsupported HistoryIndex schema version identifier",
        });
    }
    if !policy.allows_draft() {
        return Err(ObjectError::MalformedEncoding {
            detail: "draft HistoryIndex entity rejected under durable format policy",
        });
    }

    decode_history_index_fields(
        HistoryFormat::Legacy,
        &bytes[2..],
        object_bounds,
        commit_bounds,
    )
}

fn decode_history_ref(format: HistoryFormat, bytes: &[u8]) -> Result<(Cid, &[u8]), ObjectError> {
    match format {
        HistoryFormat::Legacy => Cid::decode_prefix(bytes),
        HistoryFormat::NamespacedV1 => match decode_object_ref_prefix(bytes)? {
            (ObjectRef::Public { cid }, rest) => Ok((cid, rest)),
            (ObjectRef::Keyed { .. }, _) => Err(ObjectError::KeyInPlaintext),
        },
    }
}

fn decode_history_index_fields(
    format: HistoryFormat,
    fields: &[u8],
    object_bounds: &ObjectBounds,
    commit_bounds: &CommitBounds,
) -> Result<HistoryIndex, ObjectError> {
    let (entry_count_u64, mut remaining) = decode_uvarint(fields)?;
    if entry_count_u64 == 0 {
        return Err(ObjectError::MalformedEncoding {
            detail: "HistoryIndex must contain at least one entry",
        });
    }
    if entry_count_u64 > commit_bounds.max_history_index_entries as u64 {
        return Err(ObjectError::BoundsExceeded {
            kind: BoundKind::HistoryIndexEntries,
            actual: usize::try_from(entry_count_u64).unwrap_or(usize::MAX),
            limit: commit_bounds.max_history_index_entries,
        });
    }
    if entry_count_u64 > object_bounds.max_links as u64 {
        return Err(ObjectError::BoundsExceeded {
            kind: BoundKind::LinkCount,
            actual: usize::try_from(entry_count_u64).unwrap_or(usize::MAX),
            limit: object_bounds.max_links,
        });
    }
    let entry_count = entry_count_u64 as usize;
    let min_entry_len = MIN_CID_WIRE_LEN + usize::from(format == HistoryFormat::NamespacedV1);
    let safe_entry_cap = entry_count.min(remaining.len() / min_entry_len);
    let mut entries = Vec::with_capacity(safe_entry_cap);
    for _ in 0..entry_count {
        let (cid, after_cid) = decode_history_ref(format, remaining)?;
        entries.push(cid);
        remaining = after_cid;
    }

    let (&prev_flag, remaining) =
        remaining
            .split_first()
            .ok_or(ObjectError::MalformedEncoding {
                detail: "truncated HistoryIndex prev_index presence flag",
            })?;
    let (prev_index, remaining) = match prev_flag {
        HISTORY_INDEX_PREV_ABSENT => (None, remaining),
        HISTORY_INDEX_PREV_PRESENT => {
            let total_links = entry_count
                .checked_add(1)
                .ok_or(ObjectError::BoundsExceeded {
                    kind: BoundKind::LinkCount,
                    actual: usize::MAX,
                    limit: object_bounds.max_links,
                })?;
            if total_links > object_bounds.max_links {
                return Err(ObjectError::BoundsExceeded {
                    kind: BoundKind::LinkCount,
                    actual: total_links,
                    limit: object_bounds.max_links,
                });
            }
            let (prev_cid, after_prev) = decode_history_ref(format, remaining)?;
            (Some(prev_cid), after_prev)
        }
        _ => {
            return Err(ObjectError::MalformedEncoding {
                detail: "invalid HistoryIndex prev_index presence flag",
            });
        }
    };

    if !remaining.is_empty() {
        return Err(ObjectError::MalformedEncoding {
            detail: "trailing bytes after HistoryIndex payload",
        });
    }

    HistoryIndex::new_with_format(format, entries, prev_index, commit_bounds)
}

/// Encodes a [`HistoryIndex`] as an unencrypted (`encryption = none`) stored
/// [`EncodedObject`] whose visible `links` equal
/// `canonical_sort(entries ∪ prev_index)` (ADR 0013).
///
/// # Errors
///
/// Returns [`ObjectError`] if bounds, invariants, or format policy checks fail.
pub fn encode_history_index_object(
    index: &HistoryIndex,
    compression: CompressionCodec,
    object_bounds: &ObjectBounds,
    commit_bounds: &CommitBounds,
    policy: FormatPolicy,
) -> Result<EncodedObject, ObjectError> {
    commit_bounds.validate()?;
    index.validate(commit_bounds)?;
    let links = index.required_links();
    let entity_bytes = encode_history_index(index);
    encode_object_with_serialization(
        &links,
        &entity_bytes,
        index.format().serialization(),
        compression,
        WriteEncryption::None,
        object_bounds,
        policy,
    )
}

/// Executes all six ADR 0009 steps for the original `HistoryIndex` layout:
///
/// - Step 1: raw-byte CID verification within `object_bounds.max_raw_object_bytes`.
/// - Step 2: host-readable `ObjectEnvelope` parse.
/// - Step 3: `PayloadCodecHeader` parse and policy/support validation.
/// - Outer codec check: `encryption` must be `none` (checked immediately after
///   Step 3 so outer-encrypted indexes fail with `MalformedEncoding` rather
///   than `MissingPermission`, consistent with [`crate::decode_access_envelope_object`]).
/// - Step 5: bounded decompression within `object_bounds.max_decompressed_bytes`.
/// - Step 6: canonical `HistoryIndex` decode and exact visible-link check
///   (`links == canonical_sort(entries ∪ prev_index)`).
///
/// # Errors
///
/// Returns [`ObjectError`] with exact ADR 0009 fault attribution.
pub fn decode_history_index_object(
    expected_cid: &Cid,
    raw_bytes: &[u8],
    object_bounds: &ObjectBounds,
    commit_bounds: &CommitBounds,
    policy: FormatPolicy,
) -> Result<(DecodedObject, HistoryIndex), ObjectError> {
    HistoryFormat::Legacy.decode_history_index_object(
        expected_cid,
        raw_bytes,
        object_bounds,
        commit_bounds,
        policy,
    )
}

impl HistoryFormat {
    /// Verify one commit using its declared serialization and exact identity.
    /// Call [`Commit::verify_author_signature`] on the returned value to check
    /// a signed assertion with the corresponding transcript, never a fallback.
    pub fn decode_commit_object(
        self,
        expected_cid: &Cid,
        raw_bytes: &[u8],
        key: Option<&ObjectKey>,
        object_bounds: &ObjectBounds,
        commit_bounds: &CommitBounds,
        policy: FormatPolicy,
    ) -> Result<(DecodedObject, Commit), ObjectError> {
        commit_bounds.validate()?;
        let decoded = decode_object_with_serializations(
            expected_cid,
            raw_bytes,
            key,
            self.supported(),
            object_bounds,
            policy,
        )?;
        let bytes = decoded.entity_bytes();
        let commit = match decoded.codec_header().serialization() {
            SerializationCodec::DRAFT_CANONICAL_V1 => {
                decode_commit(bytes, object_bounds, commit_bounds, policy)?
            }
            SerializationCodec::DRAFT_NAMESPACED_V1 => decode_commit_fields(
                Self::NamespacedV1,
                COMMIT_V1.fields(expected_cid, bytes)?,
                commit_bounds,
            )?,
            _ => unreachable!("serialization checked at step 3"),
        };
        verify_commit_codec(&decoded.codec_header(), &commit)?;
        verify_commit_links(decoded.envelope(), &commit)?;
        Ok((decoded, commit))
    }

    /// Verify one page and all its visible links without fetching any entries.
    /// Reject encrypted pages immediately after the codec check, before keys.
    pub fn decode_history_index_object(
        self,
        expected_cid: &Cid,
        raw_bytes: &[u8],
        object_bounds: &ObjectBounds,
        commit_bounds: &CommitBounds,
        policy: FormatPolicy,
    ) -> Result<(DecodedObject, HistoryIndex), ObjectError> {
        commit_bounds.validate()?;
        let envelope = verify_and_decode_envelope(expected_cid, raw_bytes, object_bounds, policy)?;
        let (header, payload) = decode_payload_codec_header(envelope.payload_section())?;
        header.validate_for_serializations(self.supported(), policy)?;
        verify_history_index_codec(&header)?;
        let bytes = decompress_stage(
            header.compression(),
            payload,
            object_bounds.max_decompressed_bytes,
        )?;
        let index = match header.serialization() {
            SerializationCodec::DRAFT_CANONICAL_V1 => {
                decode_history_index(&bytes, object_bounds, commit_bounds, policy)?
            }
            SerializationCodec::DRAFT_NAMESPACED_V1 => decode_history_index_fields(
                Self::NamespacedV1,
                HISTORY_INDEX_V1.fields(expected_cid, &bytes)?,
                object_bounds,
                commit_bounds,
            )?,
            _ => unreachable!("serialization checked at step 3"),
        };
        verify_history_index_links(&envelope, &index)?;
        Ok((DecodedObject::from_parts(envelope, header, bytes), index))
    }
}
