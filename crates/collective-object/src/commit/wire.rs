//! Explicit canonical binary wire codecs, signing transcript encoder, and
//! six-step helpers for `public-history-v1` and the separate namespaced drafts.

use alloc::string::String;
use alloc::vec::Vec;

use zeroize::Zeroize;

use crate::access::{ObjectKey, ObjectRef};
use crate::cid::{Cid, MIN_CID_WIRE_LEN};
use crate::codec::CompressionCodec;
use crate::commit::format::PublicHistory;
use crate::commit::{
    COMMIT_V1, Commit, CommitAuthor, CommitBounds, CommitParentRef, HISTORY_INDEX_V1, HistoryIndex,
    PUBLIC_COMMIT_V1, PUBLIC_HISTORY_INDEX_V1, verify_commit_codec, verify_commit_links,
    verify_history_index_codec, verify_history_index_links,
};
use crate::entity::Schema;
use crate::error::{BoundKind, ObjectBounds, ObjectError, check_bound};
use crate::id::FormatPolicy;
use crate::pipeline::{
    DecodedObject, EncodedObject, WriteEncryption, decode_object, decompress_stage, encode_object,
    verify_and_decode_envelope,
};
use crate::wire::{
    append_keyless_ref, decode_keyless_ref, decode_object_ref_prefix, decode_payload_codec_header,
    decode_public_ref_prefix, decode_uvarint, encode_object_ref_into, encode_uvarint,
    uvarint_encoded_len,
};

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
/// [`CommitAuthor::Signed`] transcript (`spec/formats/draft-namespaced-commit-v0.md`).
pub const NAMESPACED_COMMIT_AUTHOR_SIGNING_DOMAIN: &[u8] =
    b"collective-draft-namespaced-commit-author-v1\x00";

/// Appends the canonical `draft-namespaced-commit-v0` binary encoding of a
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

/// Encodes a [`CommitParentRef`] to its canonical `draft-namespaced-commit-v0` byte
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

fn append_commit_fields_before_author(commit: &Commit, schema: Schema<'_>, out: &mut Vec<u8>) {
    schema.encode_prefix(out).expect("valid commit schema");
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
    let domain = NAMESPACED_COMMIT_AUTHOR_SIGNING_DOMAIN;
    let mut out = Vec::with_capacity(domain.len() + 64 + commit.message().len() + public_key.len());
    out.extend_from_slice(domain);
    append_commit_fields_before_author(commit, COMMIT_V1, &mut out);
    encode_uvarint(public_key.len() as u64, &mut out);
    out.extend_from_slice(public_key);
    Ok(out)
}

/// Encode the draft [`Commit`] entity only. Use [`encode_commit_object`]
/// to select public v1 and enforce the outer codec and link rules.
#[must_use]
pub fn encode_commit(commit: &Commit) -> Vec<u8> {
    encode_commit_entity(commit, COMMIT_V1)
}

fn encode_commit_entity(commit: &Commit, schema: Schema<'_>) -> Vec<u8> {
    let mut out = Vec::new();
    append_commit_fields_before_author(commit, schema, &mut out);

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

/// Decodes and validates a [`Commit`] from the verified object's
/// serialized entity payload bytes, enforcing `object_bounds`, `commit_bounds`,
/// `policy`, distinct parent CIDs disjoint from `data_root.cid()` (preserving
/// writer order), valid UTF-8, and zero trailing bytes.
///
/// # Errors
///
/// - [`ObjectError::BoundsExceeded`] on decompressed payload, parent count,
///   message, key, or author field bound violations.
/// - [`ObjectError::UnsupportedSchema`] on a well-formed but unknown identity.
/// - [`ObjectError::MalformedEncoding`] on invalid bounds, draft rejection
///   under [`FormatPolicy::DurableOnly`],
///   non-canonical `uvarint`, duplicate parent CIDs, a parent CID aliasing
///   `data_root.cid()`, invalid UTF-8, bad flags or tags, truncation, or
///   trailing bytes.
pub fn decode_commit(
    cid: &Cid,
    bytes: &[u8],
    object_bounds: &ObjectBounds,
    commit_bounds: &CommitBounds,
    policy: FormatPolicy,
) -> Result<Commit, ObjectError> {
    if policy == FormatPolicy::DurableOnly {
        return PublicHistory::decode(cid, bytes, None, object_bounds, commit_bounds)?
            .into_commit();
    }
    commit_bounds.validate()?;
    if bytes.len() > object_bounds.max_decompressed_bytes {
        return Err(ObjectError::BoundsExceeded {
            kind: BoundKind::DecompressedBytes,
            actual: bytes.len(),
            limit: object_bounds.max_decompressed_bytes,
        });
    }
    decode_commit_fields(COMMIT_V1.fields(cid, bytes)?, commit_bounds, policy)
}

pub(super) fn decode_commit_fields(
    fields: &[u8],
    commit_bounds: &CommitBounds,
    policy: FormatPolicy,
) -> Result<Commit, ObjectError> {
    let (data_root, rest) = match policy {
        FormatPolicy::DurableOnly => decode_public_ref_prefix(fields)?,
        FormatPolicy::AllowDraft => decode_object_ref_prefix(fields)?,
    };

    let (parent_count_u64, mut remaining) = decode_uvarint(rest)?;
    let parent_count = check_bound(
        parent_count_u64,
        BoundKind::CommitParents,
        commit_bounds.max_commit_parents,
        CommitBounds::PUBLIC_V1.max_commit_parents,
        policy,
    )?;
    if parent_count > remaining.len() / MIN_COMMIT_PARENT_REF_LEN {
        return Err(ObjectError::MalformedEncoding {
            detail: "truncated commit parents",
        });
    }
    let mut parents = Vec::with_capacity(parent_count);
    for _ in 0..parent_count {
        let (parent, after_parent) = match policy {
            FormatPolicy::DurableOnly => {
                let (parent, tail) = decode_public_ref_prefix(remaining)?;
                (CommitParentRef::bare(parent.into_cid()), tail)
            }
            FormatPolicy::AllowDraft => decode_commit_parent_ref_prefix(remaining)?,
        };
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
        COMMITTED_AT_PRESENT if policy.allows_draft() => {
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
    let message_len = check_bound(
        message_len_u64,
        BoundKind::CommitMessageBytes,
        commit_bounds.max_commit_message_bytes,
        CommitBounds::PUBLIC_V1.max_commit_message_bytes,
        policy,
    )?;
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
        COMMIT_AUTHOR_TAG_ADVISORY_LABEL if policy.allows_draft() => {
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
        COMMIT_AUTHOR_TAG_SIGNED if policy.allows_draft() => {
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

    Commit::new(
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
/// Public v1 requires an absent timestamp and author, a public data root
/// and bare parents. It never drops metadata to make a draft fit.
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
    let schema = match policy {
        FormatPolicy::DurableOnly => {
            commit.data_root().cid().check_public_identifiers()?;
            if commit.has_keyed_refs() {
                return Err(ObjectError::KeyInPlaintext);
            }
            if commit.committed_at().is_some() || commit.author().is_some() {
                return Err(ObjectError::MalformedEncoding {
                    detail: "public commit time and author must be absent",
                });
            }
            commit.validate(&CommitBounds::PUBLIC_V1)?;
            for parent in commit.parents() {
                parent.cid().check_public_identifiers()?;
            }
            PUBLIC_COMMIT_V1
        }
        FormatPolicy::AllowDraft => COMMIT_V1,
    };
    commit.validate(commit_bounds)?;
    if matches!(encryption, WriteEncryption::None) && commit.has_keyed_refs() {
        return Err(ObjectError::KeyInPlaintext);
    }

    let links = commit.required_links();
    let mut entity_bytes = encode_commit_entity(commit, schema);
    let result = encode_object(
        &links,
        &entity_bytes,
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

/// Executes all six ADR 0009 steps for a commit:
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
    let decoded = decode_object(expected_cid, raw_bytes, key, object_bounds, policy)?;
    if policy == FormatPolicy::DurableOnly {
        let commit = PublicHistory::decode(
            expected_cid,
            decoded.entity_bytes(),
            Some(decoded.envelope()),
            object_bounds,
            commit_bounds,
        )?
        .into_commit()?;
        return Ok((decoded, commit));
    }
    let commit = decode_commit(
        expected_cid,
        decoded.entity_bytes(),
        object_bounds,
        commit_bounds,
        policy,
    )?;
    verify_commit_codec(&decoded.codec_header(), &commit)?;
    verify_commit_links(decoded.envelope(), &commit)?;
    Ok((decoded, commit))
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

/// Encode the draft [`HistoryIndex`] entity only. Use
/// [`encode_history_index_object`] for public v1.
#[must_use]
pub fn encode_history_index(index: &HistoryIndex) -> Vec<u8> {
    encode_history_entity(index, HISTORY_INDEX_V1)
}

fn encode_history_entity(index: &HistoryIndex, schema: Schema<'_>) -> Vec<u8> {
    let mut out = Vec::new();
    schema
        .encode_prefix(&mut out)
        .expect("valid history-index schema");

    encode_uvarint(index.entries().len() as u64, &mut out);
    for cid in index.entries() {
        append_keyless_ref(cid, &mut out);
    }

    match index.prev_index() {
        None => out.push(HISTORY_INDEX_PREV_ABSENT),
        Some(prev_cid) => {
            out.push(HISTORY_INDEX_PREV_PRESENT);
            append_keyless_ref(prev_cid, &mut out);
        }
    }

    out
}

/// Decodes and validates a [`HistoryIndex`] from the verified object's
/// serialized entity payload bytes, enforcing
/// `object_bounds`, `commit_bounds`, `policy`, distinct `entries`, `prev_index`
/// disjointness from `entries`, and zero trailing bytes.
///
/// # Errors
///
/// - [`ObjectError::BoundsExceeded`] on decompressed payload, entry count, or
///   visible link count bound violations.
/// - [`ObjectError::UnsupportedSchema`] on a well-formed but unknown identity.
/// - [`ObjectError::MalformedEncoding`] on invalid bounds, draft rejection
///   under [`FormatPolicy::DurableOnly`],
///   empty entries, duplicate entries, `prev_index` appearing in `entries`,
///   non-canonical `uvarint`, bad flag, truncation, or trailing bytes.
pub fn decode_history_index(
    cid: &Cid,
    bytes: &[u8],
    object_bounds: &ObjectBounds,
    commit_bounds: &CommitBounds,
    policy: FormatPolicy,
) -> Result<HistoryIndex, ObjectError> {
    if policy == FormatPolicy::DurableOnly {
        return PublicHistory::decode(cid, bytes, None, object_bounds, commit_bounds)?.into_index();
    }
    commit_bounds.validate()?;
    if bytes.len() > object_bounds.max_decompressed_bytes {
        return Err(ObjectError::BoundsExceeded {
            kind: BoundKind::DecompressedBytes,
            actual: bytes.len(),
            limit: object_bounds.max_decompressed_bytes,
        });
    }
    let fields = HISTORY_INDEX_V1.fields(cid, bytes)?;
    decode_history_index_fields(fields, object_bounds, commit_bounds, policy)
}

pub(super) fn decode_history_index_fields(
    fields: &[u8],
    object_bounds: &ObjectBounds,
    commit_bounds: &CommitBounds,
    policy: FormatPolicy,
) -> Result<HistoryIndex, ObjectError> {
    let (entry_count_u64, mut remaining) = decode_uvarint(fields)?;
    if entry_count_u64 == 0 {
        return Err(ObjectError::MalformedEncoding {
            detail: "HistoryIndex must contain at least one entry",
        });
    }
    let entry_count = check_bound(
        entry_count_u64,
        BoundKind::HistoryIndexEntries,
        commit_bounds.max_history_index_entries,
        CommitBounds::PUBLIC_V1.max_history_index_entries,
        policy,
    )?;
    object_bounds.link_count(entry_count_u64, policy)?;
    if entry_count > remaining.len() / (1 + MIN_CID_WIRE_LEN) {
        return Err(ObjectError::MalformedEncoding {
            detail: "truncated history entries",
        });
    }
    let mut entries = Vec::with_capacity(entry_count);
    for _ in 0..entry_count {
        let (cid, after_cid) = decode_index_ref(remaining, policy)?;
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
            object_bounds.link_count(total_links as u64, policy)?;
            let (prev_cid, after_prev) = decode_index_ref(remaining, policy)?;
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

    HistoryIndex::new(entries, prev_index, commit_bounds)
}

fn decode_index_ref(bytes: &[u8], policy: FormatPolicy) -> Result<(Cid, &[u8]), ObjectError> {
    match policy {
        FormatPolicy::AllowDraft => decode_keyless_ref(bytes),
        FormatPolicy::DurableOnly => {
            let (reference, tail) = decode_public_ref_prefix(bytes)?;
            Ok((reference.into_cid(), tail))
        }
    }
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
    let schema = match policy {
        FormatPolicy::DurableOnly => {
            index.validate(&CommitBounds::PUBLIC_V1)?;
            for cid in index.entries().iter().chain(index.prev_index()) {
                cid.check_public_identifiers()?;
            }
            PUBLIC_HISTORY_INDEX_V1
        }
        FormatPolicy::AllowDraft => HISTORY_INDEX_V1,
    };
    index.validate(commit_bounds)?;
    let links = index.required_links();
    let entity_bytes = encode_history_entity(index, schema);
    encode_object(
        &links,
        &entity_bytes,
        compression,
        WriteEncryption::None,
        object_bounds,
        policy,
    )
}

/// Executes all six ADR 0009 steps for a `HistoryIndex`:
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
    if policy == FormatPolicy::DurableOnly {
        let decoded = decode_object(expected_cid, raw_bytes, None, object_bounds, policy)?;
        let index = PublicHistory::decode(
            expected_cid,
            decoded.entity_bytes(),
            Some(decoded.envelope()),
            object_bounds,
            commit_bounds,
        )?
        .into_index()?;
        return Ok((decoded, index));
    }
    let envelope = verify_and_decode_envelope(expected_cid, raw_bytes, object_bounds, policy)?;
    let (header, payload) = decode_payload_codec_header(envelope.payload_section())?;
    header.validate(policy)?;
    verify_history_index_codec(&header)?;
    let bytes = decompress_stage(
        header.compression(),
        payload,
        object_bounds.max_decompressed_bytes,
    )?;
    let index = decode_history_index(expected_cid, &bytes, object_bounds, commit_bounds, policy)?;
    verify_history_index_links(&envelope, &index)?;
    Ok((DecodedObject::from_parts(envelope, header, bytes), index))
}
